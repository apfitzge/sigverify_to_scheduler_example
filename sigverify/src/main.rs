use clap::Parser;
use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::FreeOnlyAllocator;
use shaq::mpmc::{Consumer as MpmcConsumer, Producer as MpmcProducer};
use sigverify_scheduler_types::SigverifySchedulerMessage;
use std::error::Error;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Parser)]
#[command(name = "sigverify")]
struct Args {
    #[arg(long)]
    uds_path: PathBuf,

    #[arg(long)]
    _config: Option<PathBuf>,
}

fn recv_fds(stream_fd: RawFd) -> Result<Vec<OwnedFd>, Box<dyn Error>> {
    let mut payload = [0u8; 1];
    let mut iov = libc::iovec {
        iov_base: payload.as_mut_ptr().cast(),
        iov_len: payload.len(),
    };

    let control_len = unsafe { libc::CMSG_SPACE((3 * std::mem::size_of::<RawFd>()) as u32) as usize };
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

    if fds.len() < 3 {
        return Err(format!("expected at least 3 fds, got {}", fds.len()).into());
    }
    fds.truncate(3);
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

fn main() -> Result<(), Box<dyn Error>> {
    const BATCH_SIZE: usize = 8;

    let args = Args::parse();

    let stream = connect_uds(&args.uds_path)?;
    let fds = recv_fds(stream.as_raw_fd())?;

    let mut fds_iter = fds.into_iter();
    let allocator_file = File::from(fds_iter.next().ok_or("missing allocator fd")?);
    let ingress_queue_file = File::from(fds_iter.next().ok_or("missing ingress queue fd")?);
    let scheduler_queue_file =
        File::from(fds_iter.next().ok_or("missing sigverify->scheduler queue fd")?);

    let allocator = FreeOnlyAllocator::join(&allocator_file)?;
    let ingress_queue = unsafe { MpmcConsumer::<IngressSigverifyMessage>::join(&ingress_queue_file)? };
    let scheduler_queue =
        unsafe { MpmcProducer::<SigverifySchedulerMessage>::join(&scheduler_queue_file)? };

    let shutdown_requested = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&shutdown_requested))?;

    println!("sigverify started");
    let mut outgoing_batch = Vec::with_capacity(BATCH_SIZE);
    let mut pending_write = Vec::with_capacity(BATCH_SIZE);
    let mut passed_txs_per_sec: u64 = 0;
    let mut rejected_txs_per_sec: u64 = 0;
    let mut next_stats_print = Instant::now() + Duration::from_secs(1);
    let mut did_work = false;
    while !shutdown_requested.load(Ordering::Relaxed) {
        let now = Instant::now();
        if now >= next_stats_print {
            println!(
                "[SIGVERIFY] passed_txs_per_sec={}, rejected_txs_per_sec={}",
                passed_txs_per_sec, rejected_txs_per_sec
            );
            passed_txs_per_sec = 0;
            rejected_txs_per_sec = 0;
            next_stats_print = now + Duration::from_secs(1);
        }

        // First, flush any pending scheduler writes from previous iteration.
        if !pending_write.is_empty() {
            if scheduler_queue.try_write_slice(&pending_write) {
                passed_txs_per_sec += pending_write.len() as u64;
                pending_write.clear();
                did_work = true;
            } else if !shutdown_requested.load(Ordering::Relaxed) {
                std::hint::spin_loop();
                continue;
            }
        }

        outgoing_batch.clear();
        if let Some(batch_iter) = ingress_queue.try_read_batch(BATCH_SIZE) {
            for message in batch_iter {
                let packet_ptr = unsafe { allocator.ptr_from_offset(message.packet_offset as usize) };
                let first_byte = unsafe { *packet_ptr.as_ptr() };

                if first_byte > 200 {
                    unsafe { allocator.free_offset(message.packet_offset as usize) };
                    rejected_txs_per_sec += 1;
                    continue;
                }

                outgoing_batch.push(SigverifySchedulerMessage {
                    flags: message.flags,
                    src_addr: message.src_addr,
                    packet_offset: message.packet_offset,
                    packet_length: message.packet_length,
                });
            }
        }

        if !outgoing_batch.is_empty() {
            if scheduler_queue.try_write_slice(&outgoing_batch) {
                passed_txs_per_sec += outgoing_batch.len() as u64;
                did_work = true;
            } else {
                pending_write.clear();
                pending_write.extend_from_slice(&outgoing_batch);
                if shutdown_requested.load(Ordering::Relaxed) {
                    for message in &pending_write {
                        unsafe { allocator.free_offset(message.packet_offset as usize) };
                    }
                    pending_write.clear();
                } else {
                    std::hint::spin_loop();
                }
            }
        }

        if !did_work {
            std::hint::spin_loop();
        }
        did_work = false;
    }
    println!("sigverify shutting down");

    Ok(())
}
