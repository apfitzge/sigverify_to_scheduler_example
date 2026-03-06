use agave_scheduling_utils::thread_aware_account_locks::{
    ThreadAwareAccountLocks, ThreadId, ThreadSet,
};
use clap::Parser;
use rts_alloc::Allocator;
use scheduler_worker_types::{SchedulerToWorkerMessage, TransactionItem, WorkerToSchdulerMessage};
use shaq::mpmc::Consumer as MpmcConsumer;
use shaq::spsc::{Consumer as SpscConsumer, Producer as SpscProducer};
use sigverify_scheduler_types::{CoreSchedulerStatusMessage, SigverifySchedulerMessage};
use slot_verification_types::SlotVerificationMessage;
use std::cmp::Ordering as CmpOrdering;
use std::collections::BinaryHeap;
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

    let expected_fds = 4 + num_workers + num_workers;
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
            scratch.input_batch.push(TransactionRegion::from(&packet));
        }
        if scratch.input_batch.is_empty() {
            break;
        }

        drained_batches += 1;
        stats.packets_seen_per_slot += scratch.input_batch.len() as u64;
        for region in scratch.input_batch.drain(..) {
            stats.seen_message_bytes_per_slot += region.length as u64;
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
) {
    for (worker_index, consumer) in worker_to_scheduler_queues.iter_mut().enumerate() {
        consumer.sync();
        let mut consumed_any = false;
        while let Some(response_ref) = consumer.try_read() {
            let response = *response_ref;
            consumed_any = true;
            stats.batches_received_back_per_slot += 1;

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
    priority_queue_len: usize,
    stats: &mut SchedulerStats,
    slot: u64,
) {
    println!(
        "[SCHEDULER] slot={}, packets_seen_per_slot={}, seen_message_bytes_per_slot={}, packets_sent_per_slot={}, packets_dropped_per_slot={}, lock_conflict_deferred_per_slot={}, queued_txs={}, batches_sent_per_slot={}, batches_received_back_per_slot={}, outstanding_allocation_bytes={}",
        slot,
        stats.packets_seen_per_slot,
        stats.seen_message_bytes_per_slot,
        stats.packets_sent_per_slot,
        stats.packets_dropped_per_slot,
        stats.lock_conflict_deferred_per_slot,
        priority_queue_len,
        stats.batches_sent_per_slot,
        stats.batches_received_back_per_slot,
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

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let _ = args.config.as_ref();

    let stream = connect_uds(&args.uds_path)?;
    let (num_workers, mut fds) = recv_handoff(stream.as_raw_fd())?;

    let allocator_file = File::from(fds.remove(0));
    let sigverify_scheduler_queue_file = File::from(fds.remove(0));
    let core_scheduler_status_queue_file = File::from(fds.remove(0));
    let slot_verification_queue_file = File::from(fds.remove(0));
    let scheduler_to_worker_files: Vec<File> = fds.drain(0..num_workers).map(File::from).collect();
    let worker_to_scheduler_files: Vec<File> = fds.into_iter().map(File::from).collect();

    let allocator = Allocator::join(&allocator_file)?;
    let sigverify_scheduler_queue = unsafe {
        MpmcConsumer::<SigverifySchedulerMessage>::join(&sigverify_scheduler_queue_file)?
    };
    let core_scheduler_status_queue = unsafe {
        MpmcConsumer::<CoreSchedulerStatusMessage>::join(&core_scheduler_status_queue_file)?
    };
    let mut _slot_verification_queue =
        unsafe { SpscConsumer::<SlotVerificationMessage>::join(&slot_verification_queue_file)? };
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
    let mut next_priority_index: u64 = u64::MAX;
    let mut thread_aware_locks = ThreadAwareAccountLocks::new(num_workers);
    let mut scratch = SchedulerScratch::new(num_workers);
    let mut latest_core_status: Option<CoreSchedulerStatusMessage> = None;
    let mut observed_status_slot: Option<u64> = None;

    while !shutdown_requested.load(Ordering::Relaxed) {
        allocator.clean_remote_free_lists();
        drain_core_status_queue(&core_scheduler_status_queue, &mut latest_core_status);
        let is_leader = latest_core_status
            .map(|status| status.leader_status != 0)
            .unwrap_or(false);
        if let Some(status) = latest_core_status {
            match observed_status_slot {
                None => observed_status_slot = Some(status.slot),
                Some(previous_slot) if previous_slot != status.slot => {
                    print_slot_stats(&allocator, priority_queue.len(), &mut stats, previous_slot);
                    observed_status_slot = Some(status.slot);
                }
                Some(_) => {}
            }
        }
        drain_input(
            &sigverify_scheduler_queue,
            &allocator,
            &mut priority_queue,
            &mut next_priority_index,
            &mut scratch,
            &mut stats,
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
        );
        std::hint::spin_loop();
    }
    Ok(())
}
