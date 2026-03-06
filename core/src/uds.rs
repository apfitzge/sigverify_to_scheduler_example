use crate::process::{ProcessStatus, TrackedProcess, refresh_process_exit};
use std::error::Error;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub struct UdsListenerGuard {
    listener: UnixListener,
    path: PathBuf,
}

impl Drop for UdsListenerGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

impl UdsListenerGuard {
    pub fn bind(path: &Path) -> Result<Self, Box<dyn Error>> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if path.exists() {
            std::fs::remove_file(path)?;
        }

        let listener = UnixListener::bind(path)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            listener,
            path: path.to_path_buf(),
        })
    }

    pub fn listener(&self) -> &UnixListener {
        &self.listener
    }
}

pub fn dispatch_initial_fds(
    listener: &UnixListener,
    processes: &mut [TrackedProcess],
    allocator_fd: RawFd,
    ingress_queue_fd: RawFd,
    replay_sigverify_queue_fd: RawFd,
    sigverify_scheduler_queue_fd: RawFd,
    core_scheduler_status_queue_fd: RawFd,
    slot_verification_queue_fd: RawFd,
    slot_replay_complete_queue_fd: RawFd,
    scheduler_to_worker_queue_fds: &[RawFd],
    worker_to_scheduler_queue_fds: &[RawFd],
    num_workers: usize,
) -> Result<(), Box<dyn Error>> {
    let start = Instant::now();
    let timeout = Duration::from_secs(10);

    loop {
        for process in processes.iter_mut() {
            refresh_process_exit(process)?;
            if !process.fds_sent && matches!(process.status, ProcessStatus::Exited(_)) {
                return Err(format!("process {} exited before fd handoff", process.name).into());
            }
        }

        let pending = processes.iter().any(|p| !p.fds_sent);
        if !pending {
            return Ok(());
        }

        match listener.accept() {
            Ok((stream, _addr)) => {
                let pid = peer_pid(stream.as_raw_fd())?;
                let Some(process) = processes.iter_mut().find(|p| p.pid == pid && !p.fds_sent)
                else {
                    continue;
                };

                match process.name {
                    "ingress" => {
                        send_fds(stream.as_raw_fd(), &[allocator_fd, ingress_queue_fd], &[1])?;
                    }
                    "sigverify" => {
                        send_fds(
                            stream.as_raw_fd(),
                            &[
                                allocator_fd,
                                ingress_queue_fd,
                                replay_sigverify_queue_fd,
                                sigverify_scheduler_queue_fd,
                            ],
                            &[1],
                        )?;
                    }
                    "scheduler" => {
                        let mut fds = Vec::with_capacity(
                            5 + scheduler_to_worker_queue_fds.len()
                                + worker_to_scheduler_queue_fds.len(),
                        );
                        fds.push(allocator_fd);
                        fds.push(sigverify_scheduler_queue_fd);
                        fds.push(core_scheduler_status_queue_fd);
                        fds.push(slot_verification_queue_fd);
                        fds.push(slot_replay_complete_queue_fd);
                        fds.extend_from_slice(scheduler_to_worker_queue_fds);
                        fds.extend_from_slice(worker_to_scheduler_queue_fds);
                        let payload = scheduler_handoff_payload(num_workers);
                        send_fds(stream.as_raw_fd(), &fds, &payload)?;
                    }
                    _ => continue,
                }
                process.fds_sent = true;
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                if start.elapsed() >= timeout {
                    return Err("timed out waiting for process UDS connections".into());
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(err) => return Err(err.into()),
        }
    }
}

fn peer_pid(stream_fd: RawFd) -> Result<libc::pid_t, Box<dyn Error>> {
    let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    let rc = unsafe {
        libc::getsockopt(
            stream_fd,
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut cred as *mut libc::ucred).cast(),
            &mut len,
        )
    };
    if rc < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(cred.pid)
}

fn scheduler_handoff_payload(num_workers: usize) -> [u8; 12] {
    let mut payload = [0u8; 12];
    payload[..4].copy_from_slice(b"SCHD");
    payload[4..12].copy_from_slice(&(num_workers as u64).to_le_bytes());
    payload
}

fn send_fds(stream_fd: RawFd, fds: &[RawFd], payload: &[u8]) -> Result<(), Box<dyn Error>> {
    if fds.is_empty() {
        return Err("cannot send empty fd list".into());
    }
    if payload.is_empty() {
        return Err("cannot send empty payload".into());
    }

    let mut payload = payload.to_vec();
    let mut iov = libc::iovec {
        iov_base: payload.as_mut_ptr().cast(),
        iov_len: payload.len(),
    };

    let fds_bytes_len = std::mem::size_of_val(fds);
    let control_len = unsafe { libc::CMSG_SPACE(fds_bytes_len as u32) as usize };
    let mut control = vec![0u8; control_len];

    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = (&mut iov as *mut libc::iovec).cast();
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = control.len();

    unsafe {
        let cmsg = libc::CMSG_FIRSTHDR(&msg);
        if cmsg.is_null() {
            return Err("failed to create SCM_RIGHTS control header".into());
        }
        (*cmsg).cmsg_level = libc::SOL_SOCKET;
        (*cmsg).cmsg_type = libc::SCM_RIGHTS;
        (*cmsg).cmsg_len = libc::CMSG_LEN(fds_bytes_len as u32) as usize;
        std::ptr::copy_nonoverlapping(
            fds.as_ptr().cast::<u8>(),
            libc::CMSG_DATA(cmsg),
            fds_bytes_len,
        );
        msg.msg_controllen = (*cmsg).cmsg_len;
    }

    let sent = unsafe { libc::sendmsg(stream_fd, &msg, 0) };
    if sent < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if sent == 0 {
        return Err("sendmsg sent 0 bytes".into());
    }
    Ok(())
}
