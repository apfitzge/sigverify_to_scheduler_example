use clap::Parser;
use std::error::Error;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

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
    let args = Args::parse();

    let stream = connect_uds(&args.uds_path)?;
    let fds = recv_fds(stream.as_raw_fd())?;
    println!(
        "sigverify received shared fds: allocator_fd={}, ingress_queue_fd={}, sigverify_scheduler_queue_fd={}",
        fds[0].as_raw_fd(),
        fds[1].as_raw_fd(),
        fds[2].as_raw_fd()
    );

    let shutdown_requested = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&shutdown_requested))?;

    println!("sigverify started");
    while !shutdown_requested.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(200));
    }
    println!("sigverify shutting down");

    Ok(())
}
