use agave_scheduling_utils::thread_aware_account_locks::{
    ThreadAwareAccountLocks, ThreadId, ThreadSet,
};
use clap::Parser;
use rts_alloc::Allocator;
use scheduler_worker_types::{SchedulerToWorkerMessage, TransactionItem, WorkerToSchdulerMessage};
use shaq::mpmc::Consumer as MpmcConsumer;
use shaq::spsc::{Consumer as SpscConsumer, Producer as SpscProducer};
use sigverify_scheduler_types::SigverifySchedulerMessage;
use std::collections::BTreeMap;
use std::error::Error;
use std::fs::File;
use std::mem::size_of;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use transaction_view::TransactionView;

#[derive(Debug, Parser)]
#[command(name = "scheduler")]
struct Args {
    #[arg(long)]
    uds_path: PathBuf,

    #[arg(long)]
    config: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct TransactionPriorityId {
    priority: u64,
    index: u64,
}

impl TransactionPriorityId {
    const MAX: Self = Self {
        priority: u64::MAX,
        index: u64::MAX,
    };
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
const MAX_DRAIN_BATCHES: usize = 4 * 1024;
const MAX_SCHEDULE_DURATION: Duration = Duration::from_millis(1);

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

type PriorityQueue = BTreeMap<TransactionPriorityId, TransactionRegion>;

#[derive(Default)]
struct SchedulerStats {
    packets_seen_per_sec: u64,
    packets_sent_per_sec: u64,
    packets_dropped_per_sec: u64,
    batches_sent_per_sec: u64,
    batches_received_back_per_sec: u64,
}

struct SchedulerScratch {
    input_batch: Vec<TransactionRegion>,
    worker_batches: Vec<Vec<(TransactionPriorityId, TransactionRegion)>>,
    selected_keys: Vec<TransactionPriorityId>,
}

impl SchedulerScratch {
    fn new(num_workers: usize) -> Self {
        Self {
            input_batch: Vec::with_capacity(INPUT_BATCH_SIZE),
            worker_batches: (0..num_workers)
                .map(|_| Vec::with_capacity(DISPATCH_BATCH_SIZE_PER_WORKER))
                .collect(),
            selected_keys: Vec::with_capacity(DISPATCH_BATCH_SIZE_PER_WORKER * num_workers),
        }
    }

    fn clear(&mut self) {
        self.input_batch.clear();
        for batch in &mut self.worker_batches {
            batch.clear();
        }
        self.selected_keys.clear();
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

    let expected_fds = 2 + num_workers + num_workers;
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
    num_workers: usize,
) -> ThreadId {
    for offset in 0..num_workers {
        let candidate = (*round_robin_worker + offset) % num_workers;
        if schedulable_threads.contains(candidate) {
            *round_robin_worker = (candidate + 1) % num_workers;
            return candidate;
        }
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
    queued_txs: &mut usize,
    next_priority_index: &mut u64,
    min_key_cache: &mut TransactionPriorityId,
    stats: &mut SchedulerStats,
) {
    match RECEIPT_BEHAVIOR {
        ReceiptBehavior::QueueByPriority => {
            let tx_view = transaction_view_from_message(allocator, &region);
            let priority_fee = tx_view.priority_fee();
            let cu_limit = tx_view.compute_unit_limit() as u64;
            let priority = BASE_FEE.saturating_add(priority_fee) / cu_limit;
            let priority_id = TransactionPriorityId {
                priority,
                index: *next_priority_index,
            };
            *next_priority_index = next_priority_index.wrapping_sub(1);
            queue_push_with_capacity(
                allocator,
                priority_queue,
                queued_txs,
                min_key_cache,
                stats,
                priority_id,
                region,
            );
        }
        ReceiptBehavior::DropAllOnReceipt => {
            unsafe { allocator.free_offset(region.offset as usize) };
            stats.packets_dropped_per_sec += 1;
        }
    }
}

#[inline(never)]
fn queue_push_with_capacity(
    allocator: &Allocator,
    priority_queue: &mut PriorityQueue,
    queued_txs: &mut usize,
    min_key_cache: &mut TransactionPriorityId,
    stats: &mut SchedulerStats,
    priority_id: TransactionPriorityId,
    region: TransactionRegion,
) {
    if *queued_txs < QUEUE_CAPACITY_TXS {
        priority_queue.insert(priority_id, region);
        *queued_txs += 1;
        if priority_id < *min_key_cache {
            *min_key_cache = priority_id;
        }
        if *queued_txs >= QUEUE_CAPACITY_TXS {
            *min_key_cache = priority_queue
                .first_key_value()
                .map(|(k, _)| *k)
                .unwrap_or(TransactionPriorityId::MAX);
        }
        return;
    }

    let min_key = *min_key_cache;

    if priority_id > min_key {
        if let Some(dropped_tx) = priority_queue.remove(&min_key) {
            unsafe { allocator.free_offset(dropped_tx.offset as usize) };
            stats.packets_dropped_per_sec += 1;
        }
        priority_queue.insert(priority_id, region);
        *min_key_cache = priority_queue
            .first_key_value()
            .map(|(k, _)| *k)
            .unwrap_or(TransactionPriorityId::MAX);
    } else {
        unsafe { allocator.free_offset(region.offset as usize) };
        stats.packets_dropped_per_sec += 1;
    }
}

fn drain_input(
    sigverify_scheduler_queue: &MpmcConsumer<SigverifySchedulerMessage>,
    allocator: &Allocator,
    priority_queue: &mut PriorityQueue,
    queued_txs: &mut usize,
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
        stats.packets_seen_per_sec += scratch.input_batch.len() as u64;
        let mut min_key_cache = if *queued_txs >= QUEUE_CAPACITY_TXS {
            priority_queue
                .first_key_value()
                .map(|(k, _)| *k)
                .unwrap_or(TransactionPriorityId::MAX)
        } else {
            TransactionPriorityId::MAX
        };
        for region in scratch.input_batch.drain(..) {
            handle_received_packet(
                allocator,
                region,
                priority_queue,
                queued_txs,
                next_priority_index,
                &mut min_key_cache,
                stats,
            );
        }
    }
}

fn schedule_queued(
    allocator: &Allocator,
    num_workers: usize,
    priority_queue: &mut PriorityQueue,
    queued_txs: &mut usize,
    thread_aware_locks: &mut ThreadAwareAccountLocks,
    round_robin_worker: &mut usize,
    scheduler_to_worker_queues: &mut [SpscProducer<SchedulerToWorkerMessage>],
    shutdown_requested: &AtomicBool,
    scratch: &mut SchedulerScratch,
    stats: &mut SchedulerStats,
) {
    if *queued_txs == 0 {
        return;
    }

    scratch.clear();
    let schedule_deadline = Instant::now() + MAX_SCHEDULE_DURATION;
    let mut selected_txs = 0usize;
    let max_selected_txs = DISPATCH_BATCH_SIZE_PER_WORKER * num_workers;
    let scan_budget = *queued_txs;
    let mut scanned_txs = 0usize;

    for (priority_id, tx) in priority_queue.iter().rev() {
        if selected_txs >= max_selected_txs
            || scanned_txs >= scan_budget
            || Instant::now() >= schedule_deadline
        {
            break;
        }
        scanned_txs += 1;

        let tx_view = transaction_view_from_message(allocator, tx);
        let maybe_thread = thread_aware_locks
            .try_lock_accounts(
                tx_view.write_locks(),
                std::iter::empty(),
                ThreadSet::any(num_workers),
                |schedulable_threads| {
                    select_thread_round_robin(schedulable_threads, round_robin_worker, num_workers)
                },
            )
            .ok();

        if let Some(thread_id) = maybe_thread {
            if scratch.worker_batches[thread_id].len() < DISPATCH_BATCH_SIZE_PER_WORKER {
                scratch.worker_batches[thread_id].push((*priority_id, *tx));
                scratch.selected_keys.push(*priority_id);
                selected_txs += 1;
            } else {
                thread_aware_locks.unlock_accounts(
                    tx_view.write_locks(),
                    std::iter::empty(),
                    thread_id,
                );
            }
        }
    }

    for priority_id in scratch.selected_keys.iter().copied() {
        if priority_queue.remove(&priority_id).is_some() {
            *queued_txs -= 1;
        }
    }

    for (worker_index, batch) in scratch.worker_batches.iter_mut().enumerate() {
        if batch.is_empty() {
            continue;
        }

        if Instant::now() >= schedule_deadline {
            for (priority_id, tx) in batch.drain(..) {
                let tx_view = transaction_view_from_message(allocator, &tx);
                thread_aware_locks.unlock_accounts(
                    tx_view.write_locks(),
                    std::iter::empty(),
                    worker_index,
                );
                priority_queue.insert(priority_id, tx);
                *queued_txs += 1;
            }
            continue;
        }

        let alloc_size = batch.len() * size_of::<TransactionItem>();
        let alloc_ptr = loop {
            if Instant::now() >= schedule_deadline {
                break None;
            }
            if let Some(ptr) = allocator.allocate(alloc_size as u32) {
                break Some(ptr);
            }
            allocator.clean_remote_free_lists();
            if shutdown_requested.load(Ordering::Relaxed) {
                break None;
            }
            std::hint::spin_loop();
        };

        let Some(alloc_ptr) = alloc_ptr else {
            for (priority_id, tx) in batch.drain(..) {
                let tx_view = transaction_view_from_message(allocator, &tx);
                thread_aware_locks.unlock_accounts(
                    tx_view.write_locks(),
                    std::iter::empty(),
                    worker_index,
                );
                priority_queue.insert(priority_id, tx);
                *queued_txs += 1;
            }
            continue;
        };

        let tx_items = alloc_ptr.cast::<TransactionItem>().as_ptr();
        for (i, (_, packet)) in batch.iter().enumerate() {
            unsafe {
                tx_items.add(i).write(TransactionItem {
                    transaction_offset: packet.offset,
                    transaction_length: packet.length,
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
                stats.packets_sent_per_sec += batch.len() as u64;
                stats.batches_sent_per_sec += 1;
            }
            Err(_returned) => {
                for (priority_id, tx) in batch {
                    let tx_view = transaction_view_from_message(allocator, tx);
                    thread_aware_locks.unlock_accounts(
                        tx_view.write_locks(),
                        std::iter::empty(),
                        worker_index,
                    );
                    priority_queue.insert(*priority_id, *tx);
                    *queued_txs += 1;
                }
                unsafe { allocator.free_offset(batch_offset) };
            }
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
            stats.batches_received_back_per_sec += 1;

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

fn maybe_print_stats(
    next_stats: &mut Instant,
    allocator: &Allocator,
    queued_txs: usize,
    stats: &mut SchedulerStats,
) {
    let now = Instant::now();
    if now < *next_stats {
        return;
    }

    println!(
        "[SCHEDULER] packets_seen_per_sec={}, packets_sent_per_sec={}, packets_dropped_per_sec={}, queued_txs={}, batches_sent_per_sec={}, batches_received_back_per_sec={}, outstanding_allocation_bytes={}",
        stats.packets_seen_per_sec,
        stats.packets_sent_per_sec,
        stats.packets_dropped_per_sec,
        queued_txs,
        stats.batches_sent_per_sec,
        stats.batches_received_back_per_sec,
        allocator.outstanding_allocation_bytes()
    );
    *stats = SchedulerStats::default();
    *next_stats = now + Duration::from_secs(1);
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let _ = args.config.as_ref();

    let stream = connect_uds(&args.uds_path)?;
    let (num_workers, mut fds) = recv_handoff(stream.as_raw_fd())?;

    let allocator_file = File::from(fds.remove(0));
    let sigverify_scheduler_queue_file = File::from(fds.remove(0));
    let scheduler_to_worker_files: Vec<File> = fds.drain(0..num_workers).map(File::from).collect();
    let worker_to_scheduler_files: Vec<File> = fds.into_iter().map(File::from).collect();

    let allocator = Allocator::join(&allocator_file)?;
    let sigverify_scheduler_queue = unsafe {
        MpmcConsumer::<SigverifySchedulerMessage>::join(&sigverify_scheduler_queue_file)?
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

    let mut next_stats = Instant::now() + Duration::from_secs(1);
    let mut stats = SchedulerStats::default();
    let mut round_robin_worker = 0usize;
    let mut priority_queue: PriorityQueue = BTreeMap::new();
    let mut queued_txs: usize = 0;
    let mut next_priority_index: u64 = u64::MAX;
    let mut thread_aware_locks = ThreadAwareAccountLocks::new(num_workers);
    let mut scratch = SchedulerScratch::new(num_workers);

    while !shutdown_requested.load(Ordering::Relaxed) {
        allocator.clean_remote_free_lists();
        drain_input(
            &sigverify_scheduler_queue,
            &allocator,
            &mut priority_queue,
            &mut queued_txs,
            &mut next_priority_index,
            &mut scratch,
            &mut stats,
        );
        schedule_queued(
            &allocator,
            num_workers,
            &mut priority_queue,
            &mut queued_txs,
            &mut thread_aware_locks,
            &mut round_robin_worker,
            &mut scheduler_to_worker_queues,
            &shutdown_requested,
            &mut scratch,
            &mut stats,
        );
        process_worker_responses(
            &allocator,
            &mut worker_to_scheduler_queues,
            &mut thread_aware_locks,
            &mut stats,
        );
        maybe_print_stats(&mut next_stats, &allocator, queued_txs, &mut stats);

        std::hint::spin_loop();
    }
    Ok(())
}
