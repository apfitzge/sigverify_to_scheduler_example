use agave_scheduling_utils::thread_aware_account_locks::{
    ThreadAwareAccountLocks, ThreadId, ThreadSet,
};
use clap::Parser;
use rts_alloc::Allocator;
use scheduler_worker_types::{SchedulerToWorkerMessage, TransactionItem, WorkerToSchdulerMessage};
use shaq::mpmc::Consumer as MpmcConsumer;
use shaq::spsc::{Consumer as SpscConsumer, Producer as SpscProducer};
use sigverify_scheduler_types::{
    CoreSchedulerStatusMessage, SIGVERIFY_FAILED_SIGNATURE, SigverifySchedulerMessage,
};
use slot_verification_types::{
    SLOT_DUMP, SLOT_LENGTH, SlotReplayCompleteMessage, SlotVerificationMessage,
};
use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, BinaryHeap};
use std::error::Error;
use std::fs::File;
use std::mem::size_of;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use transaction_view::TransactionView;

#[derive(Debug, Parser)]
#[command(name = "scheduler")]
struct Args {
    #[arg(long)]
    uds_path: PathBuf,

    #[arg(long)]
    config: Option<PathBuf>,
}

#[derive(Clone, Copy)]
#[allow(dead_code)]
enum ReceiptBehavior {
    QueueByPriority,
    DropAllOnReceipt,
}

const RECEIPT_BEHAVIOR: ReceiptBehavior = ReceiptBehavior::QueueByPriority;
const INPUT_BATCH_SIZE: usize = 64;
const DISPATCH_BATCH_SIZE_PER_WORKER: usize = 64;
const QUEUE_CAPACITY_TXS: usize = 500_000;
const BASE_FEE: u64 = 2_500;
const MAX_SCHEDULE_SELECTED_TXS: usize = 4 * 1024;
const MAX_DRAIN_BATCHES: usize = MAX_SCHEDULE_SELECTED_TXS / INPUT_BATCH_SIZE;
const MAX_SCHEDULE_ITERATIONS: usize = 8 * 1024;

#[derive(Clone, Copy)]
struct TransactionRegion {
    offset: u64,
    length: u16,
}

impl From<&SigverifySchedulerMessage> for TransactionRegion {
    fn from(value: &SigverifySchedulerMessage) -> Self {
        Self {
            offset: value.packet_offset,
            length: value.packet_length,
        }
    }
}

#[derive(Clone, Copy)]
struct QueuedTx {
    priority_key: u128,
    region: TransactionRegion,
}

impl PartialEq for QueuedTx {
    fn eq(&self, other: &Self) -> bool {
        self.priority_key == other.priority_key
    }
}

impl Eq for QueuedTx {}

impl PartialOrd for QueuedTx {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for QueuedTx {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.priority_key.cmp(&other.priority_key)
    }
}

type PriorityQueue = BinaryHeap<QueuedTx>;
type ReplaySlotQueues = BTreeMap<u64, BTreeMap<u64, TransactionRegion>>;

#[derive(Default)]
struct SchedulerStats {
    packets_seen_per_slot: u64,
    seen_message_bytes_per_slot: u64,
    packets_sent_per_slot: u64,
    packets_dropped_per_slot: u64,
    lock_conflict_deferred_per_slot: u64,
    batches_sent_per_slot: u64,
    batches_received_back_per_slot: u64,
}

struct SchedulerScratch {
    input_batch: Vec<TransactionRegion>,
    worker_batches: Vec<Vec<QueuedTx>>,
    deferred: Vec<QueuedTx>,
}

impl SchedulerScratch {
    fn new(num_workers: usize) -> Self {
        Self {
            input_batch: Vec::with_capacity(INPUT_BATCH_SIZE),
            worker_batches: (0..num_workers)
                .map(|_| Vec::with_capacity(DISPATCH_BATCH_SIZE_PER_WORKER))
                .collect(),
            deferred: Vec::with_capacity(DISPATCH_BATCH_SIZE_PER_WORKER * num_workers),
        }
    }

    fn clear(&mut self) {
        self.input_batch.clear();
        self.deferred.clear();
        for batch in &mut self.worker_batches {
            batch.clear();
        }
    }
}

#[derive(Clone, Copy)]
struct ReplayQueuedTx {
    index: u64,
    region: TransactionRegion,
}

#[derive(Default, Clone, Copy)]
struct ReplaySlotProgress {
    expected_txs: Option<u64>,
    seen_txs: u64,
    scheduled_txs: u64,
    completed_txs: u64,
    completion_status: Option<u16>,
    completion_sent: bool,
}

fn terminate_replay_slot(
    allocator: &Allocator,
    replay_slot_queues: &mut ReplaySlotQueues,
    replay_slot_progress: &mut BTreeMap<u64, ReplaySlotProgress>,
    slot: u64,
    status: u16,
) {
    if let Some(queued) = replay_slot_queues.remove(&slot) {
        for region in queued.into_values() {
            unsafe { allocator.free_offset(region.offset as usize) };
        }
    }
    let progress = replay_slot_progress.entry(slot).or_default();
    progress.completion_status = Some(match progress.completion_status {
        Some(existing) => existing.max(status),
        None => status,
    });
}

fn recv_handoff(stream_fd: RawFd) -> Result<(usize, Vec<OwnedFd>), Box<dyn Error>> {
    const MAX_HANDFOFF_FDS: usize = 4096;
    const SCHEDULER_PAYLOAD_LEN: usize = 12;
    let mut payload = [0u8; SCHEDULER_PAYLOAD_LEN];
    let mut iov = libc::iovec {
        iov_base: payload.as_mut_ptr().cast(),
        iov_len: payload.len(),
    };

    let control_len = unsafe {
        libc::CMSG_SPACE((MAX_HANDFOFF_FDS * std::mem::size_of::<RawFd>()) as u32) as usize
    };
    let mut control = vec![0u8; control_len];

    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = (&mut iov as *mut libc::iovec).cast();
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = control.len();

    let received = unsafe { libc::recvmsg(stream_fd, &mut msg, 0) };
    if received < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if received == 0 {
        return Err("UDS closed before fd transfer".into());
    }
    if (received as usize) < SCHEDULER_PAYLOAD_LEN {
        return Err(format!(
            "scheduler handoff payload too short: expected {SCHEDULER_PAYLOAD_LEN} bytes, got {received}"
        )
        .into());
    }
    if &payload[..4] != b"SCHD" {
        return Err("invalid scheduler handoff payload magic".into());
    }
    let num_workers = u64::from_le_bytes(payload[4..12].try_into().expect("slice len checked"));
    let num_workers = usize::try_from(num_workers).map_err(|_| "num_workers does not fit usize")?;
    if num_workers == 0 {
        return Err("num_workers in handoff payload must be greater than zero".into());
    }

    let mut fds = Vec::new();
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                let cmsg_payload_len =
                    ((*cmsg).cmsg_len as usize).saturating_sub(libc::CMSG_LEN(0) as usize);
                let num_fds = cmsg_payload_len / std::mem::size_of::<RawFd>();
                let data = libc::CMSG_DATA(cmsg).cast::<RawFd>();
                for i in 0..num_fds {
                    let fd = *data.add(i);
                    fds.push(OwnedFd::from_raw_fd(fd));
                }
            }
            cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
        }
    }

    let expected_fds = 5 + num_workers + num_workers;
    if fds.len() < expected_fds {
        return Err(format!(
            "expected at least {expected_fds} fds for num_workers={num_workers}, got {}",
            fds.len()
        )
        .into());
    }
    fds.truncate(expected_fds);
    Ok((num_workers, fds))
}

fn connect_uds(path: &PathBuf) -> Result<UnixStream, Box<dyn Error>> {
    let start = std::time::Instant::now();
    let timeout = Duration::from_secs(5);
    loop {
        match UnixStream::connect(path) {
            Ok(stream) => return Ok(stream),
            Err(err) => {
                if start.elapsed() >= timeout {
                    return Err(err.into());
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn transaction_view_from_message(
    allocator: &Allocator,
    region: &TransactionRegion,
) -> TransactionView {
    let packet_ptr = unsafe { allocator.ptr_from_offset(region.offset as usize) };
    let packet_len = region.length as usize;
    let packet_bytes = unsafe { std::slice::from_raw_parts(packet_ptr.as_ptr(), packet_len) };
    TransactionView::from_bytes(packet_bytes)
}

fn select_thread_round_robin(
    schedulable_threads: ThreadSet,
    round_robin_worker: &mut usize,
    worker_batches: &[Vec<QueuedTx>],
    num_workers: usize,
) -> ThreadId {
    select_thread_by_load(
        schedulable_threads,
        round_robin_worker,
        worker_batches,
        num_workers,
    )
}

fn select_thread_by_load<T>(
    schedulable_threads: ThreadSet,
    round_robin_worker: &mut usize,
    worker_batches: &[Vec<T>],
    num_workers: usize,
) -> ThreadId {
    let mut best_thread: Option<(ThreadId, usize)> = None;
    for offset in 0..num_workers {
        let candidate = (*round_robin_worker + offset) % num_workers;
        if !schedulable_threads.contains(candidate) {
            continue;
        }

        let candidate_load = worker_batches[candidate].len();
        match best_thread {
            Some((_, best_load)) if candidate_load >= best_load => {}
            _ => {
                best_thread = Some((candidate, candidate_load));
            }
        }
    }

    if let Some((selected, _)) = best_thread {
        *round_robin_worker = (selected + 1) % num_workers;
        return selected;
    }

    let selected = schedulable_threads
        .contained_threads_iter()
        .next()
        .expect("thread selector requires non-empty schedulable set");
    *round_robin_worker = (selected + 1) % num_workers;
    selected
}

fn handle_received_packet(
    allocator: &Allocator,
    region: TransactionRegion,
    priority_queue: &mut PriorityQueue,
    next_priority_index: &mut u64,
    stats: &mut SchedulerStats,
) {
    match RECEIPT_BEHAVIOR {
        ReceiptBehavior::QueueByPriority => {
            let tx_view = transaction_view_from_message(allocator, &region);
            let priority_fee = tx_view.priority_fee();
            let cu_limit = tx_view.compute_unit_limit() as u64;
            let priority = BASE_FEE.saturating_add(priority_fee) / cu_limit;
            let priority_key = ((priority as u128) << 64) | (*next_priority_index as u128);
            *next_priority_index = next_priority_index.wrapping_sub(1);
            queue_push_with_capacity(
                allocator,
                priority_queue,
                stats,
                QueuedTx {
                    priority_key,
                    region,
                },
            );
        }
        ReceiptBehavior::DropAllOnReceipt => {
            unsafe { allocator.free_offset(region.offset as usize) };
            stats.packets_dropped_per_slot += 1;
        }
    }
}

#[inline(never)]
fn queue_push_with_capacity(
    allocator: &Allocator,
    priority_queue: &mut PriorityQueue,
    stats: &mut SchedulerStats,
    queued_tx: QueuedTx,
) {
    if priority_queue.len() < QUEUE_CAPACITY_TXS {
        priority_queue.push(queued_tx);
        return;
    }

    unsafe { allocator.free_offset(queued_tx.region.offset as usize) };
    stats.packets_dropped_per_slot += 1;
}

fn drain_input(
    sigverify_scheduler_queue: &MpmcConsumer<SigverifySchedulerMessage>,
    allocator: &Allocator,
    priority_queue: &mut PriorityQueue,
    replay_slot_queues: &mut ReplaySlotQueues,
    replay_slot_progress: &mut BTreeMap<u64, ReplaySlotProgress>,
    next_priority_index: &mut u64,
    scratch: &mut SchedulerScratch,
    stats: &mut SchedulerStats,
) {
    let mut drained_batches = 0usize;
    while drained_batches < MAX_DRAIN_BATCHES {
        let Some(batch_iter) = sigverify_scheduler_queue.try_read_batch(INPUT_BATCH_SIZE) else {
            break;
        };
        scratch.input_batch.clear();
        for packet in batch_iter {
            stats.packets_seen_per_slot += 1;
            stats.seen_message_bytes_per_slot += packet.packet_length as u64;
            if packet.slot != u64::MAX {
                if (packet.flags & SIGVERIFY_FAILED_SIGNATURE) != 0 {
                    // Signature verification failed in sigverify for replay traffic.
                    // Stop scheduling this slot and only drain in-flight work.
                    terminate_replay_slot(
                        allocator,
                        replay_slot_queues,
                        replay_slot_progress,
                        packet.slot,
                        2,
                    );
                    unsafe { allocator.free_offset(packet.packet_offset as usize) };
                    stats.packets_dropped_per_slot += 1;
                    continue;
                }
                let progress = replay_slot_progress.entry(packet.slot).or_default();
                if progress.completion_status.is_some() {
                    unsafe { allocator.free_offset(packet.packet_offset as usize) };
                    stats.packets_dropped_per_slot += 1;
                } else {
                    progress.seen_txs += 1;
                    replay_slot_queues
                        .entry(packet.slot)
                        .or_default()
                        .insert(packet.index, TransactionRegion::from(&packet));
                }
            } else {
                scratch.input_batch.push(TransactionRegion::from(&packet));
            }
        }

        drained_batches += 1;
        if scratch.input_batch.is_empty() {
            continue;
        }
        for region in scratch.input_batch.drain(..) {
            handle_received_packet(
                allocator,
                region,
                priority_queue,
                next_priority_index,
                stats,
            );
        }
    }
}

fn dispatch_replay_worker_batch(
    allocator: &Allocator,
    batch: &mut Vec<ReplayQueuedTx>,
    worker_index: usize,
    scheduler_to_worker_queues: &mut [SpscProducer<SchedulerToWorkerMessage>],
    thread_aware_locks: &mut ThreadAwareAccountLocks,
    replay_slot_queues: &mut ReplaySlotQueues,
    slot: u64,
    stats: &mut SchedulerStats,
) -> bool {
    if batch.is_empty() {
        return true;
    }

    let alloc_size = batch.len() * size_of::<TransactionItem>();
    let Some(alloc_ptr) = allocator.allocate(alloc_size as u32) else {
        for replay_tx in batch.drain(..) {
            let tx_view = transaction_view_from_message(allocator, &replay_tx.region);
            thread_aware_locks.unlock_accounts(
                tx_view.write_locks(),
                std::iter::empty(),
                worker_index,
            );
            replay_slot_queues
                .entry(slot)
                .or_default()
                .insert(replay_tx.index, replay_tx.region);
        }
        return false;
    };

    let tx_items = alloc_ptr.cast::<TransactionItem>().as_ptr();
    for (i, replay_tx) in batch.iter().enumerate() {
        unsafe {
            tx_items.add(i).write(TransactionItem {
                transaction_offset: replay_tx.region.offset,
                transaction_length: replay_tx.region.length,
            });
        }
    }

    let batch_offset = unsafe { allocator.offset(alloc_ptr) };
    let message = SchedulerToWorkerMessage {
        flags: 0,
        slot,
        num_transactions: batch.len() as u8,
        transaction_batch_offset: batch_offset as u64,
    };
    let producer = &mut scheduler_to_worker_queues[worker_index];
    producer.sync();
    match producer.try_write(message) {
        Ok(()) => {
            producer.commit();
            stats.packets_sent_per_slot += batch.len() as u64;
            stats.batches_sent_per_slot += 1;
            batch.clear();
            true
        }
        Err(_returned) => {
            unsafe { allocator.free_offset(batch_offset) };
            for replay_tx in batch.drain(..) {
                let tx_view = transaction_view_from_message(allocator, &replay_tx.region);
                thread_aware_locks.unlock_accounts(
                    tx_view.write_locks(),
                    std::iter::empty(),
                    worker_index,
                );
                replay_slot_queues
                    .entry(slot)
                    .or_default()
                    .insert(replay_tx.index, replay_tx.region);
            }
            false
        }
    }
}

fn schedule_replay_slot_queued(
    allocator: &Allocator,
    num_workers: usize,
    replay_slot_queues: &mut ReplaySlotQueues,
    thread_aware_locks: &mut ThreadAwareAccountLocks,
    round_robin_worker: &mut usize,
    scheduler_to_worker_queues: &mut [SpscProducer<SchedulerToWorkerMessage>],
    stats: &mut SchedulerStats,
    replay_slot_progress: &mut BTreeMap<u64, ReplaySlotProgress>,
) {
    if replay_slot_queues.is_empty() {
        return;
    }

    let Some((&slot, _)) = replay_slot_queues.iter().next() else {
        return;
    };
    let mut replay_worker_batches: Vec<Vec<ReplayQueuedTx>> = (0..num_workers)
        .map(|_| Vec::with_capacity(DISPATCH_BATCH_SIZE_PER_WORKER))
        .collect();
    let mut selected_txs = 0usize;
    while selected_txs < MAX_SCHEDULE_SELECTED_TXS {
        let replay_tx = {
            let Some(slot_queue) = replay_slot_queues.get_mut(&slot) else {
                break;
            };
            let Some((index, region)) = slot_queue.pop_first() else {
                replay_slot_queues.remove(&slot);
                break;
            };
            ReplayQueuedTx { index, region }
        };

        if replay_slot_queues
            .get(&slot)
            .is_some_and(BTreeMap::is_empty)
        {
            replay_slot_queues.remove(&slot);
        }

        let tx_view = transaction_view_from_message(allocator, &replay_tx.region);
        let maybe_thread = thread_aware_locks
            .try_lock_accounts(
                tx_view.write_locks(),
                std::iter::empty(),
                ThreadSet::any(num_workers),
                |schedulable_threads| {
                    select_thread_by_load(
                        schedulable_threads,
                        round_robin_worker,
                        &replay_worker_batches,
                        num_workers,
                    )
                },
            )
            .ok();

        let Some(thread_id) = maybe_thread else {
            replay_slot_queues
                .entry(slot)
                .or_default()
                .insert(replay_tx.index, replay_tx.region);
            stats.lock_conflict_deferred_per_slot += 1;
            // Preserve strict in-slot index order: do not schedule larger indexes after conflict.
            break;
        };

        let worker_batch = &mut replay_worker_batches[thread_id];
        worker_batch.push(replay_tx);
        if worker_batch.len() == DISPATCH_BATCH_SIZE_PER_WORKER {
            let batch_len = worker_batch.len();
            if !dispatch_replay_worker_batch(
                allocator,
                worker_batch,
                thread_id,
                scheduler_to_worker_queues,
                thread_aware_locks,
                replay_slot_queues,
                slot,
                stats,
            ) {
                // Queue-full or allocation failure: stop and retry later.
                break;
            }
            replay_slot_progress.entry(slot).or_default().scheduled_txs += batch_len as u64;
        }
        selected_txs += 1;
    }

    for (worker_index, batch) in replay_worker_batches.iter_mut().enumerate() {
        if batch.is_empty() {
            continue;
        }
        let batch_len = batch.len();
        if dispatch_replay_worker_batch(
            allocator,
            batch,
            worker_index,
            scheduler_to_worker_queues,
            thread_aware_locks,
            replay_slot_queues,
            slot,
            stats,
        ) {
            replay_slot_progress.entry(slot).or_default().scheduled_txs += batch_len as u64;
        } else {
            break;
        }
    }
}

fn schedule_queued(
    allocator: &Allocator,
    num_workers: usize,
    priority_queue: &mut PriorityQueue,
    thread_aware_locks: &mut ThreadAwareAccountLocks,
    round_robin_worker: &mut usize,
    scheduler_to_worker_queues: &mut [SpscProducer<SchedulerToWorkerMessage>],
    scratch: &mut SchedulerScratch,
    stats: &mut SchedulerStats,
) {
    if priority_queue.is_empty() {
        return;
    }

    scratch.clear();
    let mut selected_txs = 0usize;
    let mut iterations = 0usize;
    let mut allocation_failed = false;

    while selected_txs < MAX_SCHEDULE_SELECTED_TXS
        && iterations < MAX_SCHEDULE_ITERATIONS
        && !priority_queue.is_empty()
    {
        iterations += 1;
        let Some(queued_tx) = priority_queue.pop() else {
            break;
        };

        let tx_view = transaction_view_from_message(allocator, &queued_tx.region);
        let maybe_thread = thread_aware_locks
            .try_lock_accounts(
                tx_view.write_locks(),
                std::iter::empty(),
                ThreadSet::any(num_workers),
                |schedulable_threads| {
                    select_thread_round_robin(
                        schedulable_threads,
                        round_robin_worker,
                        &scratch.worker_batches,
                        num_workers,
                    )
                },
            )
            .ok();

        if let Some(thread_id) = maybe_thread {
            let worker_batch = &mut scratch.worker_batches[thread_id];
            worker_batch.push(queued_tx);
            selected_txs += 1;

            if worker_batch.len() == DISPATCH_BATCH_SIZE_PER_WORKER {
                if !dispatch_worker_batch(
                    allocator,
                    worker_batch,
                    thread_id,
                    scheduler_to_worker_queues,
                    priority_queue,
                    &mut scratch.deferred,
                    thread_aware_locks,
                    stats,
                ) {
                    allocation_failed = true;
                    break;
                }
            }
        } else {
            scratch.deferred.push(queued_tx);
            stats.lock_conflict_deferred_per_slot += 1;
        }
    }

    if allocation_failed {
        for (worker_index, batch) in scratch.worker_batches.iter_mut().enumerate() {
            unlock_and_defer_batch(
                allocator,
                batch,
                worker_index,
                &mut scratch.deferred,
                thread_aware_locks,
            );
        }
    } else {
        for (worker_index, batch) in scratch.worker_batches.iter_mut().enumerate() {
            let _ = dispatch_worker_batch(
                allocator,
                batch,
                worker_index,
                scheduler_to_worker_queues,
                priority_queue,
                &mut scratch.deferred,
                thread_aware_locks,
                stats,
            );
        }
    }

    for queued_tx in scratch.deferred.drain(..) {
        priority_queue.push(queued_tx);
    }
}

fn unlock_and_defer_batch(
    allocator: &Allocator,
    batch: &mut Vec<QueuedTx>,
    worker_index: usize,
    deferred: &mut Vec<QueuedTx>,
    thread_aware_locks: &mut ThreadAwareAccountLocks,
) {
    for queued_tx in batch.drain(..) {
        let tx_view = transaction_view_from_message(allocator, &queued_tx.region);
        thread_aware_locks.unlock_accounts(tx_view.write_locks(), std::iter::empty(), worker_index);
        deferred.push(queued_tx);
    }
}

fn dispatch_worker_batch(
    allocator: &Allocator,
    batch: &mut Vec<QueuedTx>,
    worker_index: usize,
    scheduler_to_worker_queues: &mut [SpscProducer<SchedulerToWorkerMessage>],
    priority_queue: &mut PriorityQueue,
    deferred: &mut Vec<QueuedTx>,
    thread_aware_locks: &mut ThreadAwareAccountLocks,
    stats: &mut SchedulerStats,
) -> bool {
    if batch.is_empty() {
        return true;
    }

    let alloc_size = batch.len() * size_of::<TransactionItem>();
    let Some(alloc_ptr) = allocator.allocate(alloc_size as u32) else {
        unlock_and_defer_batch(allocator, batch, worker_index, deferred, thread_aware_locks);
        return false;
    };

    let tx_items = alloc_ptr.cast::<TransactionItem>().as_ptr();
    for (i, queued_tx) in batch.iter().enumerate() {
        unsafe {
            tx_items.add(i).write(TransactionItem {
                transaction_offset: queued_tx.region.offset,
                transaction_length: queued_tx.region.length,
            });
        }
    }

    let batch_offset = unsafe { allocator.offset(alloc_ptr) };
    let message = SchedulerToWorkerMessage {
        flags: 0,
        slot: u64::MAX,
        num_transactions: batch.len() as u8,
        transaction_batch_offset: batch_offset as u64,
    };

    let producer = &mut scheduler_to_worker_queues[worker_index];
    producer.sync();
    match producer.try_write(message) {
        Ok(()) => {
            producer.commit();
            stats.packets_sent_per_slot += batch.len() as u64;
            stats.batches_sent_per_slot += 1;
            batch.clear();
            true
        }
        Err(_returned) => {
            for queued_tx in batch.drain(..) {
                let tx_view = transaction_view_from_message(allocator, &queued_tx.region);
                thread_aware_locks.unlock_accounts(
                    tx_view.write_locks(),
                    std::iter::empty(),
                    worker_index,
                );
                priority_queue.push(queued_tx);
            }
            unsafe { allocator.free_offset(batch_offset) };
            true
        }
    }
}

fn process_worker_responses(
    allocator: &Allocator,
    worker_to_scheduler_queues: &mut [SpscConsumer<WorkerToSchdulerMessage>],
    thread_aware_locks: &mut ThreadAwareAccountLocks,
    stats: &mut SchedulerStats,
    replay_slot_progress: &mut BTreeMap<u64, ReplaySlotProgress>,
) {
    for (worker_index, consumer) in worker_to_scheduler_queues.iter_mut().enumerate() {
        consumer.sync();
        let mut consumed_any = false;
        while let Some(response_ref) = consumer.try_read() {
            let response = *response_ref;
            consumed_any = true;
            stats.batches_received_back_per_slot += 1;
            if response.slot != u64::MAX {
                replay_slot_progress
                    .entry(response.slot)
                    .or_default()
                    .completed_txs += response.num_transactions as u64;
            }

            let batch_ptr =
                unsafe { allocator.ptr_from_offset(response.transaction_batch_offset as usize) };
            let tx_items_ptr = batch_ptr.cast::<TransactionItem>().as_ptr();
            for i in 0..response.num_transactions as usize {
                let item = unsafe { *tx_items_ptr.add(i) };
                let tx_ptr = unsafe { allocator.ptr_from_offset(item.transaction_offset as usize) };
                let tx_bytes = unsafe {
                    std::slice::from_raw_parts(tx_ptr.as_ptr(), item.transaction_length as usize)
                };
                let tx_view = TransactionView::from_bytes(tx_bytes);
                thread_aware_locks.unlock_accounts(
                    tx_view.write_locks(),
                    std::iter::empty(),
                    worker_index,
                );
                unsafe { allocator.free_offset(item.transaction_offset as usize) };
            }

            unsafe { allocator.free_offset(response.transaction_batch_offset as usize) };
        }
        if consumed_any {
            consumer.finalize();
        }
    }
}

fn print_slot_stats(
    allocator: &Allocator,
    queued_txs: usize,
    stats: &mut SchedulerStats,
    slot: u64,
    replay_progress: ReplaySlotProgress,
) {
    println!(
        "[SCHEDULER] slot={}, packets_seen_per_slot={}, seen_message_bytes_per_slot={}, packets_sent_per_slot={}, packets_dropped_per_slot={}, lock_conflict_deferred_per_slot={}, queued_txs={}, batches_sent_per_slot={}, batches_received_back_per_slot={}, replay_expected_txs={:?}, replay_seen_txs={}, replay_scheduled_txs={}, replay_completed_txs={}, outstanding_allocation_bytes={}",
        slot,
        stats.packets_seen_per_slot,
        stats.seen_message_bytes_per_slot,
        stats.packets_sent_per_slot,
        stats.packets_dropped_per_slot,
        stats.lock_conflict_deferred_per_slot,
        queued_txs,
        stats.batches_sent_per_slot,
        stats.batches_received_back_per_slot,
        replay_progress.expected_txs,
        replay_progress.seen_txs,
        replay_progress.scheduled_txs,
        replay_progress.completed_txs,
        allocator.outstanding_allocation_bytes()
    );
    *stats = SchedulerStats::default();
}

fn drain_core_status_queue(
    core_scheduler_status_queue: &MpmcConsumer<CoreSchedulerStatusMessage>,
    latest_status: &mut Option<CoreSchedulerStatusMessage>,
) {
    while let Some(batch_iter) = core_scheduler_status_queue.try_read_batch(usize::MAX) {
        for status in batch_iter {
            *latest_status = Some(status);
        }
    }
}

fn drain_slot_verification_queue(
    slot_verification_queue: &mut SpscConsumer<SlotVerificationMessage>,
    allocator: &Allocator,
    replay_slot_queues: &mut ReplaySlotQueues,
    replay_slot_progress: &mut BTreeMap<u64, ReplaySlotProgress>,
) {
    slot_verification_queue.sync();
    let mut consumed_any = false;
    while let Some(message_ref) = slot_verification_queue.try_read() {
        let message = *message_ref;
        consumed_any = true;
        if message.message_kind == SLOT_LENGTH {
            replay_slot_progress
                .entry(message.slot)
                .or_default()
                .expected_txs = Some(message.data);
        } else if message.message_kind == SLOT_DUMP {
            terminate_replay_slot(
                allocator,
                replay_slot_queues,
                replay_slot_progress,
                message.slot,
                1,
            );
        }
    }
    if consumed_any {
        slot_verification_queue.finalize();
    }
}

fn maybe_send_replay_complete(
    slot_replay_complete_queue: &mut SpscProducer<SlotReplayCompleteMessage>,
    replay_slot_progress: &mut BTreeMap<u64, ReplaySlotProgress>,
) {
    for (&slot, progress) in replay_slot_progress.iter_mut() {
        if progress.completion_sent {
            continue;
        }

        let maybe_status = if let Some(status) = progress.completion_status {
            (progress.completed_txs >= progress.scheduled_txs).then_some(status)
        } else {
            let Some(expected) = progress.expected_txs else {
                continue;
            };
            (progress.completed_txs >= expected).then_some(0u16)
        };
        let Some(status) = maybe_status else {
            continue;
        };

        slot_replay_complete_queue.sync();
        let message = SlotReplayCompleteMessage { slot, status };
        if slot_replay_complete_queue.try_write(message).is_ok() {
            slot_replay_complete_queue.commit();
            progress.completion_sent = true;
        }
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let _ = args.config.as_ref();

    let stream = connect_uds(&args.uds_path)?;
    let (num_workers, mut fds) = recv_handoff(stream.as_raw_fd())?;

    let allocator_file = File::from(fds.remove(0));
    let sigverify_scheduler_queue_file = File::from(fds.remove(0));
    let core_scheduler_status_queue_file = File::from(fds.remove(0));
    let slot_verification_queue_file = File::from(fds.remove(0));
    let slot_replay_complete_queue_file = File::from(fds.remove(0));
    let scheduler_to_worker_files: Vec<File> = fds.drain(0..num_workers).map(File::from).collect();
    let worker_to_scheduler_files: Vec<File> = fds.into_iter().map(File::from).collect();

    let allocator = Allocator::join(&allocator_file)?;
    let sigverify_scheduler_queue = unsafe {
        MpmcConsumer::<SigverifySchedulerMessage>::join(&sigverify_scheduler_queue_file)?
    };
    let core_scheduler_status_queue = unsafe {
        MpmcConsumer::<CoreSchedulerStatusMessage>::join(&core_scheduler_status_queue_file)?
    };
    let mut slot_verification_queue =
        unsafe { SpscConsumer::<SlotVerificationMessage>::join(&slot_verification_queue_file)? };
    let mut slot_replay_complete_queue = unsafe {
        SpscProducer::<SlotReplayCompleteMessage>::join(&slot_replay_complete_queue_file)?
    };
    let mut scheduler_to_worker_queues: Vec<SpscProducer<SchedulerToWorkerMessage>> =
        scheduler_to_worker_files
            .iter()
            .map(|f| unsafe { SpscProducer::<SchedulerToWorkerMessage>::join(f) })
            .collect::<Result<Vec<_>, _>>()?;
    let mut worker_to_scheduler_queues: Vec<SpscConsumer<WorkerToSchdulerMessage>> =
        worker_to_scheduler_files
            .iter()
            .map(|f| unsafe { SpscConsumer::<WorkerToSchdulerMessage>::join(f) })
            .collect::<Result<Vec<_>, _>>()?;

    let shutdown_requested = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&shutdown_requested))?;

    let mut stats = SchedulerStats::default();
    let mut round_robin_worker = 0usize;
    let mut priority_queue: PriorityQueue = BinaryHeap::with_capacity(QUEUE_CAPACITY_TXS);
    let mut replay_slot_queues: ReplaySlotQueues = BTreeMap::new();
    let mut replay_slot_progress: BTreeMap<u64, ReplaySlotProgress> = BTreeMap::new();
    let mut next_priority_index: u64 = u64::MAX;
    let mut thread_aware_locks = ThreadAwareAccountLocks::new(num_workers);
    let mut scratch = SchedulerScratch::new(num_workers);
    let mut latest_core_status: Option<CoreSchedulerStatusMessage> = None;
    let mut observed_status_slot: Option<u64> = None;

    while !shutdown_requested.load(Ordering::Relaxed) {
        allocator.clean_remote_free_lists();
        drain_core_status_queue(&core_scheduler_status_queue, &mut latest_core_status);
        drain_slot_verification_queue(
            &mut slot_verification_queue,
            &allocator,
            &mut replay_slot_queues,
            &mut replay_slot_progress,
        );
        let is_leader = latest_core_status
            .map(|status| status.leader_status != 0)
            .unwrap_or(false);
        if let Some(status) = latest_core_status {
            match observed_status_slot {
                None => observed_status_slot = Some(status.slot),
                Some(previous_slot) if previous_slot != status.slot => {
                    let replay_len: usize = replay_slot_queues.values().map(BTreeMap::len).sum();
                    print_slot_stats(
                        &allocator,
                        priority_queue.len() + replay_len,
                        &mut stats,
                        previous_slot,
                        replay_slot_progress
                            .get(&previous_slot)
                            .copied()
                            .unwrap_or_default(),
                    );
                    observed_status_slot = Some(status.slot);
                }
                Some(_) => {}
            }
        }
        drain_input(
            &sigverify_scheduler_queue,
            &allocator,
            &mut priority_queue,
            &mut replay_slot_queues,
            &mut replay_slot_progress,
            &mut next_priority_index,
            &mut scratch,
            &mut stats,
        );
        schedule_replay_slot_queued(
            &allocator,
            num_workers,
            &mut replay_slot_queues,
            &mut thread_aware_locks,
            &mut round_robin_worker,
            &mut scheduler_to_worker_queues,
            &mut stats,
            &mut replay_slot_progress,
        );
        if is_leader {
            schedule_queued(
                &allocator,
                num_workers,
                &mut priority_queue,
                &mut thread_aware_locks,
                &mut round_robin_worker,
                &mut scheduler_to_worker_queues,
                &mut scratch,
                &mut stats,
            );
        }
        process_worker_responses(
            &allocator,
            &mut worker_to_scheduler_queues,
            &mut thread_aware_locks,
            &mut stats,
            &mut replay_slot_progress,
        );
        maybe_send_replay_complete(&mut slot_replay_complete_queue, &mut replay_slot_progress);
        std::hint::spin_loop();
    }
    Ok(())
}
