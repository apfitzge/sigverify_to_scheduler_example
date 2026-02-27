use std::error::Error;
use std::ffi::{CString, c_char};
use std::os::fd::RawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

unsafe extern "C" {
    static mut environ: *mut *mut c_char;
}

pub struct TrackedProcess {
    pub name: &'static str,
    pub pid: libc::pid_t,
    pub pidfd: RawFd,
    pub status: ProcessStatus,
    pub fds_sent: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ProcessStatus {
    Running,
    Exited(i32),
}

pub enum MonitorOutcome {
    Shutdown,
    Restart { crashed_processes: Vec<&'static str> },
}

impl Drop for TrackedProcess {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.pidfd);
        }
    }
}

pub fn posix_spawn_process(
    name: &'static str,
    binary: &str,
    args: &[String],
    capture_stdio: bool,
) -> Result<TrackedProcess, Box<dyn Error>> {
    let exec_path = resolve_binary_path(binary)?;
    let exec_path_c = CString::new(exec_path.as_os_str().as_bytes())?;

    let mut argv_storage = Vec::with_capacity(args.len() + 1);
    argv_storage.push(CString::new(binary.as_bytes())?);
    for arg in args {
        argv_storage.push(CString::new(arg.as_bytes())?);
    }

    let mut argv: Vec<*mut c_char> = argv_storage
        .iter()
        .map(|arg| arg.as_ptr() as *mut c_char)
        .collect();
    argv.push(ptr::null_mut());

    let mut file_actions: libc::posix_spawn_file_actions_t = unsafe { std::mem::zeroed() };
    let mut file_actions_ptr: *const libc::posix_spawn_file_actions_t = ptr::null();
    let mut file_actions_initialized = false;
    let mut rc: i32;
    if !capture_stdio {
        let devnull = CString::new("/dev/null")?;
        rc = unsafe { libc::posix_spawn_file_actions_init(&mut file_actions) };
        if rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rc).into());
        }
        file_actions_initialized = true;
        file_actions_ptr = &file_actions;

        for (fd, flags) in [
            (libc::STDIN_FILENO, libc::O_RDONLY),
            (libc::STDOUT_FILENO, libc::O_WRONLY),
            (libc::STDERR_FILENO, libc::O_WRONLY),
        ] {
            rc = unsafe {
                libc::posix_spawn_file_actions_addopen(
                    &mut file_actions,
                    fd,
                    devnull.as_ptr(),
                    flags,
                    0,
                )
            };
            if rc != 0 {
                unsafe { libc::posix_spawn_file_actions_destroy(&mut file_actions) };
                return Err(std::io::Error::from_raw_os_error(rc).into());
            }
        }
    }

    let mut pid: libc::pid_t = 0;
    rc = unsafe {
        libc::posix_spawn(
            &mut pid,
            exec_path_c.as_ptr(),
            file_actions_ptr,
            ptr::null(),
            argv.as_mut_ptr(),
            environ,
        )
    };
    if file_actions_initialized {
        unsafe { libc::posix_spawn_file_actions_destroy(&mut file_actions) };
    }
    if rc != 0 {
        return Err(std::io::Error::from_raw_os_error(rc).into());
    }

    let pidfd = pidfd_open(pid)?;
    println!(
        "spawned {}: pid={}, binary={}, args={:?}",
        name,
        pid,
        exec_path.display(),
        args
    );
    Ok(TrackedProcess {
        name,
        pid,
        pidfd,
        status: ProcessStatus::Running,
        fds_sent: false,
    })
}

pub fn refresh_process_exit(process: &mut TrackedProcess) -> Result<(), Box<dyn Error>> {
    if matches!(process.status, ProcessStatus::Exited(_)) {
        return Ok(());
    }

    let mut wait_status: libc::c_int = 0;
    let rc = unsafe { libc::waitpid(process.pid, &mut wait_status, libc::WNOHANG) };
    if rc == process.pid {
        process.status = ProcessStatus::Exited(wait_status);
        return Ok(());
    }
    if rc == 0 {
        return Ok(());
    }
    let err = std::io::Error::last_os_error();
    if err.raw_os_error() == Some(libc::ECHILD) {
        return Ok(());
    }
    Err(err.into())
}

pub fn monitor_processes(
    shutdown_requested: Arc<AtomicBool>,
    restart_requested: Arc<AtomicBool>,
    processes: &mut [TrackedProcess],
) -> Result<MonitorOutcome, Box<dyn Error>> {
    let epoll_fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
    if epoll_fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }

    for (index, process) in processes.iter().enumerate() {
        let mut event = libc::epoll_event {
            events: libc::EPOLLIN as u32,
            u64: index as u64,
        };
        let rc =
            unsafe { libc::epoll_ctl(epoll_fd, libc::EPOLL_CTL_ADD, process.pidfd, &mut event) };
        if rc < 0 {
            unsafe {
                libc::close(epoll_fd);
            }
            return Err(std::io::Error::last_os_error().into());
        }
    }

    let mut shutdown_started = false;
    let mut force_kill_sent = false;
    let mut shutdown_deadline = Instant::now();
    let mut last_statuses: Vec<Option<ProcessStatus>> = vec![None; processes.len()];
    let mut events = vec![libc::epoll_event { events: 0, u64: 0 }; processes.len().max(1)];
    let mut outcome = MonitorOutcome::Restart {
        crashed_processes: Vec::new(),
    };

    let result = (|| -> Result<MonitorOutcome, Box<dyn Error>> {
        loop {
            if !shutdown_started {
                let reason = if shutdown_requested.load(Ordering::Relaxed) {
                    println!("core received SIGINT, shutting down tracked processes");
                    outcome = MonitorOutcome::Shutdown;
                    Some("SIGINT")
                } else if restart_requested.load(Ordering::Relaxed) {
                    println!("core received SIGUSR1, restarting child processes");
                    outcome = MonitorOutcome::Restart {
                        crashed_processes: Vec::new(),
                    };
                    Some("SIGUSR1")
                } else if any_process_exited(processes) {
                    let crashed_processes = exited_process_names(processes);
                    println!("child process exited; restarting all child processes");
                    outcome = MonitorOutcome::Restart { crashed_processes };
                    Some("child_exit")
                } else {
                    None
                };

                if reason.is_some() {
                    for process in processes.iter() {
                        if matches!(process.status, ProcessStatus::Running) {
                            let _ = pidfd_send_signal(process.pidfd, libc::SIGINT);
                        }
                    }
                    shutdown_started = true;
                    shutdown_deadline = Instant::now() + Duration::from_secs(3);
                }
            }

            if shutdown_started && !force_kill_sent && Instant::now() >= shutdown_deadline {
                for process in processes.iter() {
                    if matches!(process.status, ProcessStatus::Running) {
                        let _ = pidfd_send_signal(process.pidfd, libc::SIGKILL);
                    }
                }
                force_kill_sent = true;
            }

            let ready = unsafe {
                libc::epoll_wait(epoll_fd, events.as_mut_ptr(), events.len() as i32, 1000)
            };
            if ready < 0 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                return Err(err.into());
            }

            for event in events.iter().take(ready as usize) {
                let index = event.u64 as usize;
                if let Some(process) = processes.get_mut(index) {
                    refresh_process_exit(process)?;
                }
            }
            for process in processes.iter_mut() {
                refresh_process_exit(process)?;
            }

            for (index, process) in processes.iter().enumerate() {
                let status_changed =
                    !matches!(last_statuses[index], Some(prev) if prev == process.status);
                if status_changed {
                    println!(
                        "process status: name={}, pid={}, status={}",
                        process.name,
                        process.pid,
                        process_status_text(process)
                    );
                    last_statuses[index] = Some(process.status);
                }
            }

            if all_processes_exited(processes) {
                break;
            }
        }

        Ok(outcome)
    })();

    unsafe {
        libc::close(epoll_fd);
    }
    result
}

fn resolve_binary_path(binary: &str) -> Result<PathBuf, Box<dyn Error>> {
    let candidate = Path::new(binary);
    if binary.contains('/') {
        if !candidate.exists() {
            return Err(format!("binary path does not exist: {binary}").into());
        }
        return Ok(candidate.to_path_buf());
    }

    let Some(path_var) = std::env::var_os("PATH") else {
        return Err(format!("PATH is not set; cannot resolve binary name: {binary}").into());
    };
    for dir in std::env::split_paths(&path_var) {
        let path = dir.join(binary);
        if !path.exists() {
            continue;
        }
        let metadata = match std::fs::metadata(&path) {
            Ok(metadata) => metadata,
            Err(_) => continue,
        };
        if !metadata.is_file() {
            continue;
        }
        let mode = metadata.permissions().mode();
        if mode & 0o111 != 0 {
            return Ok(path);
        }
    }

    Err(format!("binary not found in PATH: {binary}").into())
}

fn pidfd_open(pid: libc::pid_t) -> Result<RawFd, Box<dyn Error>> {
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) } as RawFd;
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(fd)
}

fn pidfd_send_signal(pidfd: RawFd, signal: libc::c_int) -> Result<(), Box<dyn Error>> {
    let rc = unsafe { libc::syscall(libc::SYS_pidfd_send_signal, pidfd, signal, 0, 0) };
    if rc == 0 {
        return Ok(());
    }
    let err = std::io::Error::last_os_error();
    if err.raw_os_error() == Some(libc::ESRCH) {
        return Ok(());
    }
    Err(err.into())
}

fn format_wait_status(wait_status: i32) -> String {
    if libc::WIFEXITED(wait_status) {
        return format!("code={}", libc::WEXITSTATUS(wait_status));
    }
    if libc::WIFSIGNALED(wait_status) {
        return format!("signal={}", libc::WTERMSIG(wait_status));
    }
    "unknown".to_string()
}

fn process_status_text(process: &TrackedProcess) -> String {
    match process.status {
        ProcessStatus::Running => "running".to_string(),
        ProcessStatus::Exited(wait_status) => {
            format!("exited ({})", format_wait_status(wait_status))
        }
    }
}

fn all_processes_exited(processes: &[TrackedProcess]) -> bool {
    processes
        .iter()
        .all(|p| matches!(p.status, ProcessStatus::Exited(_)))
}

fn any_process_exited(processes: &[TrackedProcess]) -> bool {
    processes
        .iter()
        .any(|p| matches!(p.status, ProcessStatus::Exited(_)))
}

fn exited_process_names(processes: &[TrackedProcess]) -> Vec<&'static str> {
    processes
        .iter()
        .filter_map(|process| match process.status {
            ProcessStatus::Exited(_) => Some(process.name),
            ProcessStatus::Running => None,
        })
        .collect()
}
