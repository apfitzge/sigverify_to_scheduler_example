use affinity::{get_allowed_cpu_ids, pin_current_thread_to_cpu, select_worker_cpu_ids};
use clap::Parser;
use ed25519_dalek::{Signature, VerifyingKey};
use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::FreeOnlyAllocator;
use serde::Deserialize;
use shaq::mpmc::{Consumer as MpmcConsumer, Producer as MpmcProducer};
use sigverify_scheduler_types::{SIGVERIFY_FAILED_SIGNATURE, SigverifySchedulerMessage};
use std::error::Error;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;
use transaction_view::TransactionView;

#[derive(Debug, Parser)]
#[command(name = "sigverify")]
struct Args {
    #[arg(long)]
    uds_path: PathBuf,

    #[arg(long)]
    config: Option<PathBuf>,
}

#[derive(Debug, Deserialize, Clone)]
struct SigverifyRuntimeConfig {
    #[serde(default = "default_num_threads")]
    num_threads: usize,
}

fn default_num_threads() -> usize {
    2
}

impl Default for SigverifyRuntimeConfig {
    fn default() -> Self {
        Self {
            num_threads: default_num_threads(),
        }
    }
}

fn recv_fds(stream_fd: RawFd) -> Result<Vec<OwnedFd>, Box<dyn Error>> {
    let mut payload = [0u8; 1];
    let mut iov = libc::iovec {
        iov_base: payload.as_mut_ptr().cast(),
        iov_len: payload.len(),
    };

    let control_len =
        unsafe { libc::CMSG_SPACE((4 * std::mem::size_of::<RawFd>()) as u32) as usize };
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

    if fds.len() < 4 {
        return Err(format!("expected at least 4 fds, got {}", fds.len()).into());
    }
    fds.truncate(4);
    Ok(fds)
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

fn load_runtime_config(
    config_path: Option<&PathBuf>,
) -> Result<SigverifyRuntimeConfig, Box<dyn Error>> {
    let Some(path) = config_path else {
        return Ok(SigverifyRuntimeConfig::default());
    };

    let contents = std::fs::read_to_string(path)?;
    let config: SigverifyRuntimeConfig = toml::from_str(&contents)?;
    if config.num_threads == 0 {
        return Err("num_threads must be greater than zero".into());
    }
    Ok(config)
}

fn dup_fd(fd: RawFd) -> Result<OwnedFd, Box<dyn Error>> {
    let duped = unsafe { libc::dup(fd) };
    if duped < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(duped) })
}

fn verify_packet_signature(packet_bytes: &[u8]) -> bool {
    let tx_view = TransactionView::from_bytes(packet_bytes);
    let pubkey_bytes = tx_view.from_pubkey();
    let verifying_key = match VerifyingKey::from_bytes(pubkey_bytes) {
        Ok(key) => key,
        Err(_) => return false,
    };
    let signature_bytes = tx_view.signature();
    let signature = Signature::from_bytes(signature_bytes);
    let message_bytes = tx_view.message_bytes();
    verifying_key
        .verify_strict(message_bytes, &signature)
        .is_ok()
}

fn process_ingress_batch(
    allocator: &FreeOnlyAllocator,
    scheduler_queue: &MpmcProducer<SigverifySchedulerMessage>,
    source_batch: &[IngressSigverifyMessage],
    must_send: bool,
    outgoing_batch: &mut Vec<SigverifySchedulerMessage>,
    passed_txs: &AtomicU64,
    rejected_txs: &AtomicU64,
    dropped_due_scheduler_capacity: &AtomicU64,
    shutdown_requested: &AtomicBool,
) -> bool {
    let mut did_work = false;
    outgoing_batch.clear();

    for message in source_batch {
        let packet_ptr = unsafe { allocator.ptr_from_offset(message.packet_offset as usize) };
        let packet_len = message.packet_length as usize;
        let packet_bytes = unsafe { std::slice::from_raw_parts(packet_ptr.as_ptr(), packet_len) };
        let verified = verify_packet_signature(packet_bytes);

        if !verified {
            rejected_txs.fetch_add(1, Ordering::Relaxed);
            if must_send {
                outgoing_batch.push(SigverifySchedulerMessage {
                    flags: message.flags | SIGVERIFY_FAILED_SIGNATURE,
                    src_addr: message.src_addr,
                    packet_offset: message.packet_offset,
                    packet_length: message.packet_length,
                    slot: message.slot,
                    index: message.index,
                });
            } else {
                unsafe { allocator.free_offset(message.packet_offset as usize) };
            }
            continue;
        }

        let outgoing = SigverifySchedulerMessage {
            flags: message.flags,
            src_addr: message.src_addr,
            packet_offset: message.packet_offset,
            packet_length: message.packet_length,
            slot: message.slot,
            index: message.index,
        };
        outgoing_batch.push(outgoing);
    }

    if must_send && !outgoing_batch.is_empty() {
        let mut sent_must_deliver = 0u64;
        for message in outgoing_batch.iter() {
            while !shutdown_requested.load(Ordering::Relaxed) {
                if scheduler_queue.try_write_slice(std::slice::from_ref(message)) {
                    sent_must_deliver += 1;
                    did_work = true;
                    break;
                }
                std::hint::spin_loop();
            }
            if shutdown_requested.load(Ordering::Relaxed) {
                break;
            }
        }
        if sent_must_deliver > 0 {
            passed_txs.fetch_add(sent_must_deliver, Ordering::Relaxed);
        }
    }

    if !must_send && !outgoing_batch.is_empty() {
        if scheduler_queue.try_write_slice(outgoing_batch) {
            passed_txs.fetch_add(outgoing_batch.len() as u64, Ordering::Relaxed);
            did_work = true;
        } else {
            dropped_due_scheduler_capacity
                .fetch_add(outgoing_batch.len() as u64, Ordering::Relaxed);
            for message in outgoing_batch.iter() {
                unsafe { allocator.free_offset(message.packet_offset as usize) };
            }
        }
    }

    did_work
}

fn run_sigverify_thread(
    worker_cpu_id: usize,
    allocator_fd: OwnedFd,
    ingress_queue_fd: OwnedFd,
    replay_queue_fd: OwnedFd,
    scheduler_queue_fd: OwnedFd,
    passed_txs: Arc<AtomicU64>,
    rejected_txs: Arc<AtomicU64>,
    dropped_due_scheduler_capacity: Arc<AtomicU64>,
    shutdown_requested: Arc<AtomicBool>,
) -> Result<(), Box<dyn Error>> {
    const BATCH_SIZE: usize = 64;
    pin_current_thread_to_cpu(worker_cpu_id)?;

    let allocator_file = File::from(allocator_fd);
    let ingress_queue_file = File::from(ingress_queue_fd);
    let replay_queue_file = File::from(replay_queue_fd);
    let scheduler_queue_file = File::from(scheduler_queue_fd);

    let allocator = FreeOnlyAllocator::join(&allocator_file)?;
    let ingress_queue =
        unsafe { MpmcConsumer::<IngressSigverifyMessage>::join(&ingress_queue_file)? };
    let replay_queue =
        unsafe { MpmcConsumer::<IngressSigverifyMessage>::join(&replay_queue_file)? };
    let scheduler_queue =
        unsafe { MpmcProducer::<SigverifySchedulerMessage>::join(&scheduler_queue_file)? };

    let mut outgoing_batch = Vec::with_capacity(BATCH_SIZE);
    let mut batch = Vec::with_capacity(BATCH_SIZE);
    while !shutdown_requested.load(Ordering::Relaxed) {
        batch.clear();
        if let Some(batch_iter) = replay_queue.try_read_batch(BATCH_SIZE) {
            batch.extend(batch_iter);
        }

        let did_work = if !batch.is_empty() {
            process_ingress_batch(
                &allocator,
                &scheduler_queue,
                &batch,
                true,
                &mut outgoing_batch,
                passed_txs.as_ref(),
                rejected_txs.as_ref(),
                dropped_due_scheduler_capacity.as_ref(),
                shutdown_requested.as_ref(),
            )
        } else {
            batch.clear();
            if let Some(batch_iter) = ingress_queue.try_read_batch(BATCH_SIZE) {
                batch.extend(batch_iter);
            }
            if batch.is_empty() {
                false
            } else {
                process_ingress_batch(
                    &allocator,
                    &scheduler_queue,
                    &batch,
                    false,
                    &mut outgoing_batch,
                    passed_txs.as_ref(),
                    rejected_txs.as_ref(),
                    dropped_due_scheduler_capacity.as_ref(),
                    shutdown_requested.as_ref(),
                )
            }
        };
        if !did_work {
            std::hint::spin_loop();
        }
    }

    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let runtime_config = load_runtime_config(args.config.as_ref())?;
    let allowed_cpu_ids = get_allowed_cpu_ids()?;
    let worker_cpu_ids = select_worker_cpu_ids(runtime_config.num_threads, &allowed_cpu_ids)?;

    let stream = connect_uds(&args.uds_path)?;
    let fds = recv_fds(stream.as_raw_fd())?;

    let mut fds_iter = fds.into_iter();
    let allocator_fd = fds_iter.next().ok_or("missing allocator fd")?;
    let ingress_queue_fd = fds_iter.next().ok_or("missing ingress queue fd")?;
    let replay_queue_fd = fds_iter.next().ok_or("missing replay queue fd")?;
    let scheduler_queue_fd = fds_iter
        .next()
        .ok_or("missing sigverify->scheduler queue fd")?;

    let shutdown_requested = Arc::new(AtomicBool::new(false));
    let passed_txs = Arc::new(AtomicU64::new(0));
    let rejected_txs = Arc::new(AtomicU64::new(0));
    let dropped_due_scheduler_capacity = Arc::new(AtomicU64::new(0));
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&shutdown_requested))?;

    let mut handles: Vec<JoinHandle<Result<(), String>>> =
        Vec::with_capacity(runtime_config.num_threads);
    for thread_index in 0..runtime_config.num_threads {
        let worker_shutdown = Arc::clone(&shutdown_requested);
        let worker_passed_txs = Arc::clone(&passed_txs);
        let worker_rejected_txs = Arc::clone(&rejected_txs);
        let worker_dropped_due_scheduler_capacity = Arc::clone(&dropped_due_scheduler_capacity);
        let thread_allocator_fd = dup_fd(allocator_fd.as_raw_fd())?;
        let thread_ingress_queue_fd = dup_fd(ingress_queue_fd.as_raw_fd())?;
        let thread_replay_queue_fd = dup_fd(replay_queue_fd.as_raw_fd())?;
        let thread_scheduler_queue_fd = dup_fd(scheduler_queue_fd.as_raw_fd())?;
        let worker_cpu_id = worker_cpu_ids[thread_index];

        handles.push(std::thread::spawn(move || {
            run_sigverify_thread(
                worker_cpu_id,
                thread_allocator_fd,
                thread_ingress_queue_fd,
                thread_replay_queue_fd,
                thread_scheduler_queue_fd,
                worker_passed_txs,
                worker_rejected_txs,
                worker_dropped_due_scheduler_capacity,
                worker_shutdown,
            )
            .map_err(|err| err.to_string())
        }));
    }

    while !shutdown_requested.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_secs(1));
        let passed = passed_txs.swap(0, Ordering::Relaxed);
        let rejected = rejected_txs.swap(0, Ordering::Relaxed);
        let dropped_due_capacity = dropped_due_scheduler_capacity.swap(0, Ordering::Relaxed);
        let total = passed.saturating_add(rejected);
        println!(
            "[SIGVERIFY] total_txs_per_sec={}, passed_txs_per_sec={}, rejected_txs_per_sec={}, dropped_txs_due_scheduler_queue_capacity_per_sec={}",
            total, passed, rejected, dropped_due_capacity
        );
    }

    for handle in handles {
        let thread_result = handle
            .join()
            .map_err(|_| "sigverify worker thread panicked".to_string())?;
        if let Err(err) = thread_result {
            return Err(err.into());
        }
    }
    Ok(())
}
