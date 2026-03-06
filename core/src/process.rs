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

const AFFINITY_SET_BYTES: usize = 128;
const AFFINITY_MAX_BITS: usize = AFFINITY_SET_BYTES * 8;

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

#[derive(Clone, Copy)]
pub enum RestartCause {
    Sigusr1,
    ChildExit,
}

pub enum MonitorOutcome {
    Shutdown,
    Restart {
        crashed_processes: Vec<&'static str>,
        cause: RestartCause,
        detected_at: Instant,
    },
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

pub fn apply_process_affinity_mask(pid: libc::pid_t, mask: &str) -> Result<(), Box<dyn Error>> {
    let set = parse_affinity_mask(mask)?;
    let rc = unsafe {
        libc::sched_setaffinity(
            pid,
            AFFINITY_SET_BYTES,
            set.as_ptr().cast::<libc::cpu_set_t>(),
        )
    };
    if rc < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

pub fn apply_current_thread_affinity_mask(mask: &str) -> Result<(), Box<dyn Error>> {
    apply_process_affinity_mask(0, mask)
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
    let mut shutdown_due_to_sigint = false;
    let mut force_kill_sent = false;
    let mut shutdown_deadline = Instant::now();
    let mut last_statuses: Vec<Option<ProcessStatus>> = vec![None; processes.len()];
    let mut pending_status_print = false;
    let mut status_print_deadline: Option<Instant> = None;
    let mut events = vec![libc::epoll_event { events: 0, u64: 0 }; processes.len().max(1)];
    let mut outcome = MonitorOutcome::Restart {
        crashed_processes: Vec::new(),
        cause: RestartCause::Sigusr1,
        detected_at: Instant::now(),
    };

    let result = (|| -> Result<MonitorOutcome, Box<dyn Error>> {
        loop {
            if !shutdown_started {
                let reason = if shutdown_requested.load(Ordering::Relaxed) {
                    outcome = MonitorOutcome::Shutdown;
                    shutdown_due_to_sigint = true;
                    Some("SIGINT")
                } else if restart_requested.load(Ordering::Relaxed) {
                    outcome = MonitorOutcome::Restart {
                        crashed_processes: Vec::new(),
                        cause: RestartCause::Sigusr1,
                        detected_at: Instant::now(),
                    };
                    Some("SIGUSR1")
                } else if any_process_exited(processes) {
                    let crashed_processes = exited_process_names(processes);
                    outcome = MonitorOutcome::Restart {
                        crashed_processes,
                        cause: RestartCause::ChildExit,
                        detected_at: Instant::now(),
                    };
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

            let now = Instant::now();
            let wait_timeout_ms = if let Some(deadline) = status_print_deadline {
                if deadline <= now {
                    0
                } else {
                    let millis = deadline.duration_since(now).as_millis();
                    i32::try_from(millis).unwrap_or(i32::MAX)
                }
            } else {
                1000
            };

            let ready = unsafe {
                libc::epoll_wait(
                    epoll_fd,
                    events.as_mut_ptr(),
                    events.len() as i32,
                    wait_timeout_ms,
                )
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

            let mut any_status_changed = false;
            for (index, process) in processes.iter().enumerate() {
                let status_changed =
                    !matches!(last_statuses[index], Some(prev) if prev == process.status);
                if status_changed {
                    last_statuses[index] = Some(process.status);
                    any_status_changed = true;
                }
            }
            if any_status_changed {
                pending_status_print = true;
                status_print_deadline = Some(Instant::now() + Duration::from_millis(50));
            }

            if pending_status_print
                && status_print_deadline.is_some_and(|deadline| Instant::now() >= deadline)
                && !shutdown_due_to_sigint
            {
                println!(
                    "[CORE] process_statuses: {}",
                    process_status_summary(processes)
                );
                pending_status_print = false;
                status_print_deadline = None;
            }

            if all_processes_exited(processes) {
                if pending_status_print || shutdown_due_to_sigint {
                    println!(
                        "[CORE] process_statuses: {}",
                        process_status_summary(processes)
                    );
                }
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

fn process_status_summary(processes: &[TrackedProcess]) -> String {
    processes
        .iter()
        .map(|process| {
            format!(
                "{}(pid={}):{}",
                process.name,
                process.pid,
                process_status_text(process)
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn parse_affinity_mask(mask: &str) -> Result<[u8; AFFINITY_SET_BYTES], Box<dyn Error>> {
    let trimmed = mask.trim();
    if trimmed.is_empty() {
        return Err("core_affinity_mask must not be empty".into());
    }

    let mut set = [0u8; AFFINITY_SET_BYTES];
    if trimmed.contains(',') || trimmed.contains('-') {
        parse_cpu_list_mask(trimmed, &mut set)?;
    } else {
        parse_numeric_mask(trimmed, &mut set)?;
    }
    Ok(set)
}

fn parse_cpu_list_mask(
    mask: &str,
    set: &mut [u8; AFFINITY_SET_BYTES],
) -> Result<(), Box<dyn Error>> {
    for part in mask.split(',') {
        let token = part.trim();
        if token.is_empty() {
            continue;
        }
        if let Some((start, end)) = token.split_once('-') {
            let start: usize = start.trim().parse()?;
            let end: usize = end.trim().parse()?;
            if end < start {
                return Err(format!("invalid cpu range in core_affinity_mask: {token}").into());
            }
            for cpu in start..=end {
                set_cpu_bit(set, cpu)?;
            }
        } else {
            let cpu: usize = token.parse()?;
            set_cpu_bit(set, cpu)?;
        }
    }
    Ok(())
}

fn parse_numeric_mask(
    mask: &str,
    set: &mut [u8; AFFINITY_SET_BYTES],
) -> Result<(), Box<dyn Error>> {
    if let Some(hex) = mask.strip_prefix("0x").or_else(|| mask.strip_prefix("0X")) {
        parse_hex_mask(hex, set)
    } else if mask.bytes().all(|b| b.is_ascii_digit()) {
        let value: u128 = mask.parse()?;
        for bit in 0..128 {
            if ((value >> bit) & 1) != 0 {
                set_cpu_bit(set, bit)?;
            }
        }
        Ok(())
    } else {
        parse_hex_mask(mask, set)
    }
}

fn parse_hex_mask(hex: &str, set: &mut [u8; AFFINITY_SET_BYTES]) -> Result<(), Box<dyn Error>> {
    if hex.is_empty() {
        return Err("hex core_affinity_mask must not be empty".into());
    }

    let mut bit_base = 0usize;
    for ch in hex.chars().rev() {
        let nibble = ch
            .to_digit(16)
            .ok_or_else(|| format!("invalid hex digit in core_affinity_mask: {ch}"))?;
        for nibble_bit in 0..4 {
            if ((nibble >> nibble_bit) & 1) != 0 {
                set_cpu_bit(set, bit_base + nibble_bit as usize)?;
            }
        }
        bit_base += 4;
    }
    Ok(())
}

fn set_cpu_bit(set: &mut [u8; AFFINITY_SET_BYTES], cpu: usize) -> Result<(), Box<dyn Error>> {
    if cpu >= AFFINITY_MAX_BITS {
        return Err(format!(
            "core_affinity_mask cpu index {} exceeds max supported {}",
            cpu,
            AFFINITY_MAX_BITS - 1
        )
        .into());
    }
    let byte_index = cpu / 8;
    let bit_index = cpu % 8;
    set[byte_index] |= 1u8 << bit_index;
    Ok(())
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
