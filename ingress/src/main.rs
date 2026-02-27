use clap::Parser;
use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::Allocator;
use shaq::mpmc::Producer as MpmcProducer;
use std::error::Error;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Parser)]
#[command(name = "ingress")]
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

    let control_len = unsafe { libc::CMSG_SPACE((2 * std::mem::size_of::<RawFd>()) as u32) as usize };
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

    if fds.len() < 2 {
        return Err(format!("expected at least 2 fds, got {}", fds.len()).into());
    }
    fds.truncate(2);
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
    const PACKET_SIZE: u32 = 4096;
    const BATCH_SIZE: usize = 64;
    const TICK: Duration = Duration::from_micros(1000);

    let args = Args::parse();

    let stream = connect_uds(&args.uds_path)?;
    let fds = recv_fds(stream.as_raw_fd())?;

    let mut fds_iter = fds.into_iter();
    let allocator_file = File::from(fds_iter.next().ok_or("missing allocator fd")?);
    let queue_file = File::from(fds_iter.next().ok_or("missing ingress queue fd")?);

    let allocator = Allocator::join(&allocator_file)?;
    let queue = unsafe { MpmcProducer::<IngressSigverifyMessage>::join(&queue_file)? };

    let shutdown_requested = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&shutdown_requested))?;

    println!("ingress started");
    let mut next_tick = Instant::now() + TICK;
    let mut next_maintenance = Instant::now() + Duration::from_secs(1);
    let mut fill_value: u8 = 0;
    let mut allocated_ptrs = Vec::with_capacity(BATCH_SIZE);
    let mut messages = Vec::with_capacity(BATCH_SIZE);
    while !shutdown_requested.load(Ordering::Relaxed) {
        allocator.clean_remote_free_lists();

        let now = Instant::now();
        if now >= next_maintenance {
            println!(
                "ingress allocator outstanding_allocation_bytes={}",
                allocator.outstanding_allocation_bytes()
            );
            next_maintenance = now + Duration::from_secs(1);
        }

        while Instant::now() < next_tick {
            std::hint::spin_loop();
        }

        allocated_ptrs.clear();
        messages.clear();
        for _ in 0..BATCH_SIZE {
            let Some(ptr) = allocator.allocate(PACKET_SIZE) else {
                allocator.clean_remote_free_lists();
                break;
            };

            unsafe {
                ptr.as_ptr().write_bytes(fill_value, PACKET_SIZE as usize);
            }
            fill_value = fill_value.wrapping_add(1);
            let offset = unsafe { allocator.offset(ptr) };

            messages.push(IngressSigverifyMessage {
                flags: 0,
                src_addr: [0u8; 16],
                packet_offset: offset as u64,
                packet_length: PACKET_SIZE as u16,
            });
            allocated_ptrs.push(ptr);
        }

        if !messages.is_empty() {
            if !queue.try_write_slice(&messages) {
                // Queue had insufficient capacity for this batch; free all new allocations.
                for &ptr in &allocated_ptrs {
                    unsafe { allocator.free(ptr) };
                }
            }
        }

        // Keep a steady cadence; if we lag behind, do not "catch up" with burst loops.
        let now = Instant::now();
        if now >= next_tick {
            next_tick = now + TICK;
        } else {
            next_tick += TICK;
        }
    }
    println!("ingress shutting down");

    Ok(())
}
