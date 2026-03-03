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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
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
                let cmsg_payload_len = ((*cmsg).cmsg_len as usize)
                    .saturating_sub(libc::CMSG_LEN(0) as usize);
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
    packet: &SigverifySchedulerMessage,
) -> TransactionView {
    let packet_ptr = unsafe { allocator.ptr_from_offset(packet.packet_offset as usize) };
    let packet_len = packet.packet_length as usize;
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

fn main() -> Result<(), Box<dyn Error>> {
    const INPUT_BATCH_SIZE: usize = 16;
    const DISPATCH_BATCH_SIZE: usize = 16;
    const QUEUE_CAPACITY_TXS: usize = 500_000;
    const BASE_FEE: u64 = 2_500;
    const MAX_SCHEDULE_DURATION: Duration = Duration::from_millis(1);

    let args = Args::parse();
    let _ = args.config.as_ref();

    let stream = connect_uds(&args.uds_path)?;
    let (num_workers, mut fds) = recv_handoff(stream.as_raw_fd())?;

    let allocator_file = File::from(fds.remove(0));
    let sigverify_scheduler_queue_file = File::from(fds.remove(0));
    let scheduler_to_worker_files: Vec<File> = fds
        .drain(0..num_workers)
        .map(File::from)
        .collect();
    let worker_to_scheduler_files: Vec<File> = fds.into_iter().map(File::from).collect();

    let allocator = Allocator::join(&allocator_file)?;
    let sigverify_scheduler_queue =
        unsafe { MpmcConsumer::<SigverifySchedulerMessage>::join(&sigverify_scheduler_queue_file)? };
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
    let mut round_robin_worker = 0usize;
    let mut packets_seen_per_sec: u64 = 0;
    let mut packets_sent_per_sec: u64 = 0;
    let mut packets_dropped_per_sec: u64 = 0;
    let mut batches_sent_per_sec: u64 = 0;
    let mut batches_received_back_per_sec: u64 = 0;
    let mut priority_queue: BTreeMap<TransactionPriorityId, SigverifySchedulerMessage> =
        BTreeMap::new();
    let mut queued_txs: usize = 0;
    let mut next_priority_index: u64 = u64::MAX;
    let mut thread_aware_locks = ThreadAwareAccountLocks::new(num_workers);

    while !shutdown_requested.load(Ordering::Relaxed) {
        allocator.clean_remote_free_lists();

        if let Some(batch_iter) = sigverify_scheduler_queue.try_read_batch(INPUT_BATCH_SIZE) {
            let input_batch: Vec<SigverifySchedulerMessage> = batch_iter.collect();
            if !input_batch.is_empty() {
                packets_seen_per_sec += input_batch.len() as u64;
                for packet in input_batch {
                    let tx_view = transaction_view_from_message(&allocator, &packet);
                    let priority_fee = tx_view.priority_fee().unwrap_or(0);
                    let cu_limit = tx_view.compute_unit_limit().unwrap_or(1).max(1) as u64;
                    let priority = BASE_FEE.saturating_add(priority_fee) / cu_limit;
                    let priority_id = TransactionPriorityId {
                        priority,
                        index: next_priority_index,
                    };
                    priority_queue.insert(priority_id, packet);
                    next_priority_index = next_priority_index.wrapping_sub(1);
                    queued_txs += 1;
                }

                while queued_txs > QUEUE_CAPACITY_TXS {
                    let Some(lowest_key) = priority_queue.first_key_value().map(|(k, _)| *k)
                    else {
                        break;
                    };
                    if let Some(dropped_tx) = priority_queue.remove(&lowest_key) {
                        unsafe { allocator.free_offset(dropped_tx.packet_offset as usize) };
                        queued_txs -= 1;
                        packets_dropped_per_sec += 1;
                    }
                }
            }
        }

        if queued_txs > 0 {
            let schedule_deadline = Instant::now() + MAX_SCHEDULE_DURATION;
            let mut worker_batches: Vec<Vec<(TransactionPriorityId, SigverifySchedulerMessage)>> =
                (0..num_workers)
                    .map(|_| Vec::with_capacity(DISPATCH_BATCH_SIZE))
                    .collect();
            let mut deferred: Vec<(TransactionPriorityId, SigverifySchedulerMessage)> = Vec::new();
            let mut selected_txs = 0usize;
            let scan_budget = queued_txs;
            let mut scanned_txs = 0usize;

            while selected_txs < DISPATCH_BATCH_SIZE
                && scanned_txs < scan_budget
                && queued_txs > 0
                && Instant::now() < schedule_deadline
            {
                scanned_txs += 1;
                let Some(highest_priority_id) = priority_queue.last_key_value().map(|(k, _)| *k)
                else {
                    break;
                };
                let Some(tx) = priority_queue.remove(&highest_priority_id) else {
                    continue;
                };
                queued_txs -= 1;

                let tx_view = transaction_view_from_message(&allocator, &tx);
                let maybe_thread = thread_aware_locks
                    .try_lock_accounts(
                        tx_view.write_locks(),
                        std::iter::empty(),
                        ThreadSet::any(num_workers),
                        |schedulable_threads| {
                            select_thread_round_robin(
                                schedulable_threads,
                                &mut round_robin_worker,
                                num_workers,
                            )
                        },
                    )
                    .ok();

                if let Some(thread_id) = maybe_thread {
                    worker_batches[thread_id].push((highest_priority_id, tx));
                    selected_txs += 1;
                } else {
                    deferred.push((highest_priority_id, tx));
                }
            }

            for (priority_id, tx) in deferred {
                priority_queue.insert(priority_id, tx);
                queued_txs += 1;
            }

            for (worker_index, batch) in worker_batches.into_iter().enumerate() {
                if batch.is_empty() {
                    continue;
                }

                if Instant::now() >= schedule_deadline {
                    for (priority_id, tx) in batch {
                        let tx_view = transaction_view_from_message(&allocator, &tx);
                        thread_aware_locks.unlock_accounts(
                            tx_view.write_locks(),
                            std::iter::empty(),
                            worker_index,
                        );
                        priority_queue.insert(priority_id, tx);
                        queued_txs += 1;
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
                    for (priority_id, tx) in batch {
                        let tx_view = transaction_view_from_message(&allocator, &tx);
                        thread_aware_locks.unlock_accounts(
                            tx_view.write_locks(),
                            std::iter::empty(),
                            worker_index,
                        );
                        priority_queue.insert(priority_id, tx);
                        queued_txs += 1;
                    }
                    continue;
                };

                let tx_items = alloc_ptr.cast::<TransactionItem>().as_ptr();
                for (i, (_, packet)) in batch.iter().enumerate() {
                    unsafe {
                        tx_items.add(i).write(TransactionItem {
                            transaction_offset: packet.packet_offset,
                            transaction_length: packet.packet_length,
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
                        packets_sent_per_sec += batch.len() as u64;
                        batches_sent_per_sec += 1;
                    }
                    Err(_returned) => {
                        for (priority_id, tx) in &batch {
                            let tx_view = transaction_view_from_message(&allocator, tx);
                            thread_aware_locks.unlock_accounts(
                                tx_view.write_locks(),
                                std::iter::empty(),
                                worker_index,
                            );
                            priority_queue.insert(*priority_id, *tx);
                            queued_txs += 1;
                        }
                        unsafe { allocator.free_offset(batch_offset) };
                    }
                }
            }
        }

        for (worker_index, consumer) in worker_to_scheduler_queues.iter_mut().enumerate() {
            consumer.sync();
            let mut consumed_any = false;
            while let Some(response_ref) = consumer.try_read() {
                let response = *response_ref;
                consumed_any = true;
                batches_received_back_per_sec += 1;

                // Free original packet allocations referenced by this batch.
                let batch_ptr = unsafe { allocator.ptr_from_offset(response.transaction_batch_offset as usize) };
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

                // Free the batch allocation itself.
                unsafe { allocator.free_offset(response.transaction_batch_offset as usize) };
            }
            if consumed_any {
                consumer.finalize();
            }
        }

        let now = Instant::now();
        if now >= next_stats {
            println!(
                "[SCHEDULER] packets_seen_per_sec={}, packets_sent_per_sec={}, packets_dropped_per_sec={}, queued_txs={}, batches_sent_per_sec={}, batches_received_back_per_sec={}, outstanding_allocation_bytes={}",
                packets_seen_per_sec,
                packets_sent_per_sec,
                packets_dropped_per_sec,
                queued_txs,
                batches_sent_per_sec,
                batches_received_back_per_sec,
                allocator.outstanding_allocation_bytes()
            );
            packets_seen_per_sec = 0;
            packets_sent_per_sec = 0;
            packets_dropped_per_sec = 0;
            batches_sent_per_sec = 0;
            batches_received_back_per_sec = 0;
            next_stats = now + Duration::from_secs(1);
        }

        std::hint::spin_loop();
    }
    Ok(())
}
