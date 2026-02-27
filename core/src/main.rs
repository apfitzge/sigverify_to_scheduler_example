use clap::Parser;
use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::Allocator;
use scheduler_worker_types::{SchedulerToWorkerMessage, WorkerToSchdulerMessage};
use serde::Deserialize;
use shaq::mpmc::{Producer as MpmcProducer, minimum_file_size as mpmc_minimum_file_size};
use shaq::spsc::{
    Consumer as SpscConsumer, Producer as SpscProducer, minimum_file_size as spsc_minimum_file_size,
};
use sigverify_scheduler_types::SigverifySchedulerMessage;
use std::error::Error;
use std::ffi::{CString, c_char};
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

unsafe extern "C" {
    static mut environ: *mut *mut c_char;
}

#[derive(Debug, Parser)]
#[command(name = "core")]
#[command(about = "Core orchestrator process")]
struct Args {
    #[arg(long)]
    config: PathBuf,
}

#[derive(Debug, Deserialize)]
struct Config {
    uds_path: PathBuf,
    allocator_size: usize,
    ingress: IngressConfig,
    sigverify: SigverifyConfig,
    #[serde(alias = "scheduelr")]
    scheduler: SchedulerConfig,
}

#[derive(Debug, Deserialize)]
struct IngressConfig {
    binary: String,
    #[serde(default)]
    config_path: Option<PathBuf>,
    #[serde(default = "default_capture_stdio")]
    capture_stdio: bool,
    output_queue_size: usize,
}

#[derive(Debug, Deserialize)]
struct SigverifyConfig {
    binary: String,
    #[serde(default)]
    config_path: Option<PathBuf>,
    #[serde(default = "default_capture_stdio")]
    capture_stdio: bool,
    output_queue_size: usize,
}

#[derive(Debug, Deserialize)]
struct SchedulerConfig {
    binary: String,
    #[serde(default)]
    config_path: Option<PathBuf>,
    #[serde(default = "default_capture_stdio")]
    capture_stdio: bool,
    num_workers: usize,
    output_queue_size: usize,
    response_queue_size: usize,
}

struct AllocatorRegion {
    file: File,
    _allocator: Allocator,
}

struct IngressSigverifyQueueRegion {
    file: File,
    _producer: MpmcProducer<IngressSigverifyMessage>,
    capacity_elements: usize,
    file_size_bytes: usize,
}

struct SigverifySchedulerQueueRegion {
    file: File,
    _producer: MpmcProducer<SigverifySchedulerMessage>,
    capacity_elements: usize,
    file_size_bytes: usize,
}

struct SchedulerWorkerQueueSet<T> {
    _queues: Vec<SpscQueueRegion<T>>,
    count: usize,
    capacity_elements: usize,
    file_size_bytes: usize,
}

struct SpscQueueRegion<T> {
    file: File,
    _producer: SpscProducer<T>,
}

impl<T> SpscQueueRegion<T> {
    fn fd(&self) -> RawFd {
        self.file.as_raw_fd()
    }
}

impl<T> SchedulerWorkerQueueSet<T> {
    fn fds(&self) -> Vec<RawFd> {
        self._queues.iter().map(SpscQueueRegion::fd).collect()
    }
}

struct InternalWorker {
    _index: usize,
    handle: JoinHandle<()>,
}

struct TrackedProcess {
    name: &'static str,
    pid: libc::pid_t,
    pidfd: RawFd,
    status: ProcessStatus,
    fds_sent: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProcessStatus {
    Running,
    Exited(i32),
}

struct UdsListenerGuard {
    listener: UnixListener,
    path: PathBuf,
}

impl Drop for TrackedProcess {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.pidfd);
        }
    }
}

impl Drop for UdsListenerGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

impl UdsListenerGuard {
    fn bind(path: &Path) -> Result<Self, Box<dyn Error>> {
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
}

impl AllocatorRegion {
    fn create(allocator_file_size: usize) -> Result<Self, Box<dyn Error>> {
        const ALLOCATOR_MEMFD_NAME: &str = "core-allocator";
        const ALLOCATOR_MIN_WORKERS: u32 = 128;
        const ALLOCATOR_SLAB_SIZE: u32 = 2 * 1024 * 1024;

        let file = create_memfd(ALLOCATOR_MEMFD_NAME)?;
        let allocator = unsafe {
            Allocator::create(
                &file,
                allocator_file_size,
                ALLOCATOR_MIN_WORKERS,
                ALLOCATOR_SLAB_SIZE,
            )?
        };

        Ok(Self {
            file,
            _allocator: allocator,
        })
    }
}

impl IngressSigverifyQueueRegion {
    fn create(requested_elements: usize) -> Result<Self, Box<dyn Error>> {
        const INGRESS_SIGVERIFY_QUEUE_MEMFD_NAME: &str = "core-ingress-sigverify-mpmc";

        let capacity_elements =
            normalize_queue_capacity(requested_elements, "ingress.output_queue_size")?;
        let file_size_bytes = mpmc_minimum_file_size::<IngressSigverifyMessage>(capacity_elements);

        let file = create_memfd(INGRESS_SIGVERIFY_QUEUE_MEMFD_NAME)?;
        let producer =
            unsafe { MpmcProducer::<IngressSigverifyMessage>::create(&file, file_size_bytes)? };

        Ok(Self {
            file,
            _producer: producer,
            capacity_elements,
            file_size_bytes,
        })
    }
}

impl SigverifySchedulerQueueRegion {
    fn create(requested_elements: usize) -> Result<Self, Box<dyn Error>> {
        const SIGVERIFY_SCHEDULER_QUEUE_MEMFD_NAME: &str = "core-sigverify-scheduler-mpmc";

        let capacity_elements =
            normalize_queue_capacity(requested_elements, "sigverify.output_queue_size")?;
        let file_size_bytes =
            mpmc_minimum_file_size::<SigverifySchedulerMessage>(capacity_elements);

        let file = create_memfd(SIGVERIFY_SCHEDULER_QUEUE_MEMFD_NAME)?;
        let producer =
            unsafe { MpmcProducer::<SigverifySchedulerMessage>::create(&file, file_size_bytes)? };

        Ok(Self {
            file,
            _producer: producer,
            capacity_elements,
            file_size_bytes,
        })
    }
}

impl SchedulerWorkerQueueSet<SchedulerToWorkerMessage> {
    fn create_scheduler_to_worker(
        queue_count: usize,
        requested_elements: usize,
    ) -> Result<Self, Box<dyn Error>> {
        const MEMFD_NAME_PREFIX: &str = "core-scheduler-worker-s2w-spsc";
        create_spsc_queue_set(
            MEMFD_NAME_PREFIX,
            queue_count,
            requested_elements,
            "scheduler.output_queue_size",
        )
    }
}

impl SchedulerWorkerQueueSet<WorkerToSchdulerMessage> {
    fn create_worker_to_scheduler(
        queue_count: usize,
        requested_elements: usize,
    ) -> Result<Self, Box<dyn Error>> {
        const MEMFD_NAME_PREFIX: &str = "core-scheduler-worker-w2s-spsc";
        create_spsc_queue_set(
            MEMFD_NAME_PREFIX,
            queue_count,
            requested_elements,
            "scheduler.response_queue_size",
        )
    }
}

fn create_spsc_queue_set<T>(
    memfd_name_prefix: &str,
    queue_count: usize,
    requested_elements: usize,
    config_field_name: &'static str,
) -> Result<SchedulerWorkerQueueSet<T>, Box<dyn Error>> {
    if queue_count == 0 {
        return Err("scheduler.num_workers must be greater than zero".into());
    }

    let capacity_elements = normalize_queue_capacity(requested_elements, config_field_name)?;
    let file_size_bytes = spsc_minimum_file_size::<T>(capacity_elements);

    let mut queues = Vec::with_capacity(queue_count);
    for queue_index in 0..queue_count {
        let memfd_name = format!("{memfd_name_prefix}-{queue_index}");
        let file = create_memfd(&memfd_name)?;
        let producer = unsafe { SpscProducer::<T>::create(&file, file_size_bytes)? };
        queues.push(SpscQueueRegion {
            file,
            _producer: producer,
        });
    }

    Ok(SchedulerWorkerQueueSet {
        _queues: queues,
        count: queue_count,
        capacity_elements,
        file_size_bytes,
    })
}

fn normalize_queue_capacity(
    requested_elements: usize,
    field_name: &'static str,
) -> Result<usize, Box<dyn Error>> {
    if requested_elements == 0 {
        return Err(format!("{field_name} must be greater than zero").into());
    }

    requested_elements
        .checked_next_power_of_two()
        .ok_or_else(|| format!("{field_name} is too large").into())
}

fn load_config(path: &Path) -> Result<Config, Box<dyn Error>> {
    let config_contents = std::fs::read_to_string(path)?;
    let config = toml::from_str(&config_contents)?;
    Ok(config)
}

fn create_memfd(name: &str) -> Result<File, Box<dyn Error>> {
    let c_name = CString::new(name)?;
    let fd = unsafe { libc::memfd_create(c_name.as_ptr(), libc::MFD_CLOEXEC) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }

    let file = unsafe { File::from_raw_fd(fd) };
    Ok(file)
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

fn default_capture_stdio() -> bool {
    true
}

fn posix_spawn_process(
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
        "spawned {}: pid={}, exec_path={}",
        name,
        pid,
        exec_path.display()
    );
    Ok(TrackedProcess {
        name,
        pid,
        pidfd,
        status: ProcessStatus::Running,
        fds_sent: false,
    })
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

fn refresh_process_exit(process: &mut TrackedProcess) -> Result<(), Box<dyn Error>> {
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

fn send_fds(stream_fd: RawFd, fds: &[RawFd]) -> Result<(), Box<dyn Error>> {
    if fds.is_empty() {
        return Err("cannot send empty fd list".into());
    }

    let mut payload: [u8; 1] = [1];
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

fn dup_fd(fd: RawFd) -> Result<OwnedFd, Box<dyn Error>> {
    let duped = unsafe { libc::dup(fd) };
    if duped < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let owned = unsafe { OwnedFd::from_raw_fd(duped) };
    Ok(owned)
}

fn spawn_internal_workers(
    num_workers: usize,
    scheduler_to_worker_queue_fds: &[RawFd],
    worker_to_scheduler_queue_fds: &[RawFd],
    shutdown_requested: Arc<AtomicBool>,
) -> Result<Vec<InternalWorker>, Box<dyn Error>> {
    if scheduler_to_worker_queue_fds.len() != num_workers {
        return Err("scheduler->worker queue fd count does not match num_workers".into());
    }
    if worker_to_scheduler_queue_fds.len() != num_workers {
        return Err("worker->scheduler queue fd count does not match num_workers".into());
    }

    let mut workers = Vec::with_capacity(num_workers);
    for worker_index in 0..num_workers {
        let scheduler_to_worker_fd = dup_fd(scheduler_to_worker_queue_fds[worker_index])?;
        let worker_to_scheduler_fd = dup_fd(worker_to_scheduler_queue_fds[worker_index])?;
        let shutdown = Arc::clone(&shutdown_requested);

        let handle = std::thread::spawn(move || {
            let scheduler_to_worker_file = File::from(scheduler_to_worker_fd);
            let worker_to_scheduler_file = File::from(worker_to_scheduler_fd);
            let mut scheduler_to_worker =
                unsafe { SpscConsumer::<SchedulerToWorkerMessage>::join(&scheduler_to_worker_file) }
                    .expect("internal worker failed to join scheduler_to_worker queue");
            let mut worker_to_scheduler =
                unsafe { SpscProducer::<WorkerToSchdulerMessage>::join(&worker_to_scheduler_file) }
                    .expect("internal worker failed to join worker_to_scheduler queue");

            println!(
                "internal worker started: index={}, scheduler_to_worker_fd={}, worker_to_scheduler_fd={}",
                worker_index,
                scheduler_to_worker_file.as_raw_fd(),
                worker_to_scheduler_file.as_raw_fd()
            );
            while !shutdown.load(Ordering::Relaxed) {
                scheduler_to_worker.sync();
                let mut consumed_any = false;
                let mut produced_any = false;
                while let Some(message_ref) = scheduler_to_worker.try_read() {
                    let message = *message_ref;
                    consumed_any = true;

                    let mut response = WorkerToSchdulerMessage {
                        num_transactions: message.num_transactions,
                        transaction_batch_offset: message.transaction_batch_offset,
                        responses_offset: 0,
                    };

                    loop {
                        worker_to_scheduler.sync();
                        match worker_to_scheduler.try_write(response) {
                            Ok(()) => {
                                produced_any = true;
                                break;
                            }
                            Err(returned) => {
                                response = returned;
                                if shutdown.load(Ordering::Relaxed) {
                                    break;
                                }
                                std::hint::spin_loop();
                            }
                        }
                    }
                }
                if produced_any {
                    worker_to_scheduler.commit();
                }
                if consumed_any {
                    scheduler_to_worker.finalize();
                } else {
                    std::hint::spin_loop();
                }
            }
            println!("internal worker shutting down: index={}", worker_index);
        });

        workers.push(InternalWorker {
            _index: worker_index,
            handle,
        });
    }

    Ok(workers)
}

fn dispatch_initial_fds(
    listener: &UnixListener,
    processes: &mut [TrackedProcess],
    allocator_fd: RawFd,
    ingress_queue_fd: RawFd,
    sigverify_scheduler_queue_fd: RawFd,
    scheduler_to_worker_queue_fds: &[RawFd],
    worker_to_scheduler_queue_fds: &[RawFd],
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
                        send_fds(stream.as_raw_fd(), &[allocator_fd, ingress_queue_fd])?;
                    }
                    "sigverify" => {
                        send_fds(
                            stream.as_raw_fd(),
                            &[allocator_fd, ingress_queue_fd, sigverify_scheduler_queue_fd],
                        )?;
                    }
                    "scheduler" => {
                        let mut fds = Vec::with_capacity(
                            2 + scheduler_to_worker_queue_fds.len() + worker_to_scheduler_queue_fds.len(),
                        );
                        fds.push(allocator_fd);
                        fds.push(sigverify_scheduler_queue_fd);
                        fds.extend_from_slice(scheduler_to_worker_queue_fds);
                        fds.extend_from_slice(worker_to_scheduler_queue_fds);
                        send_fds(stream.as_raw_fd(), &fds)?;
                    }
                    _ => continue,
                }
                process.fds_sent = true;
                println!("sent fds to {}: pid={}", process.name, process.pid);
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

enum MonitorOutcome {
    Shutdown,
    Restart,
}

fn monitor_processes(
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
    let mut outcome = MonitorOutcome::Restart;

    let result = (|| -> Result<MonitorOutcome, Box<dyn Error>> {
        loop {
            if !shutdown_started {
                let reason = if shutdown_requested.load(Ordering::Relaxed) {
                    println!("core received SIGINT, shutting down tracked processes");
                    outcome = MonitorOutcome::Shutdown;
                    Some("SIGINT")
                } else if restart_requested.load(Ordering::Relaxed) {
                    println!("core received SIGUSR1, restarting child processes");
                    outcome = MonitorOutcome::Restart;
                    Some("SIGUSR1")
                } else if any_process_exited(processes) {
                    println!("child process exited; restarting all child processes");
                    outcome = MonitorOutcome::Restart;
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
                let status_changed = !matches!(last_statuses[index], Some(prev) if prev == process.status);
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

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let shutdown_requested = Arc::new(AtomicBool::new(false));
    let restart_requested = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&shutdown_requested))?;
    signal_hook::flag::register(signal_hook::consts::SIGUSR1, Arc::clone(&restart_requested))?;

    loop {
        if shutdown_requested.load(Ordering::Relaxed) {
            break;
        }
        restart_requested.store(false, Ordering::Relaxed);

        let config = load_config(&args.config)?;
        let worker_shutdown = Arc::new(AtomicBool::new(false));

        let outcome = {
            let uds_listener = UdsListenerGuard::bind(&config.uds_path)?;

            let allocator_region = AllocatorRegion::create(config.allocator_size)?;
            let ingress_sigverify_queue_region =
                IngressSigverifyQueueRegion::create(config.ingress.output_queue_size)?;
            let sigverify_scheduler_queue_region =
                SigverifySchedulerQueueRegion::create(config.sigverify.output_queue_size)?;
            let scheduler_to_worker_queues =
                SchedulerWorkerQueueSet::<SchedulerToWorkerMessage>::create_scheduler_to_worker(
                    config.scheduler.num_workers,
                    config.scheduler.output_queue_size,
                )?;
            let worker_to_scheduler_queues =
                SchedulerWorkerQueueSet::<WorkerToSchdulerMessage>::create_worker_to_scheduler(
                    config.scheduler.num_workers,
                    config.scheduler.response_queue_size,
                )?;

            println!("allocator: file_size={}", config.allocator_size);
            println!(
                "ingress->sigverify queue: capacity_elements={}, file_size={}",
                ingress_sigverify_queue_region.capacity_elements,
                ingress_sigverify_queue_region.file_size_bytes
            );
            println!(
                "sigverify->scheduler queue: capacity_elements={}, file_size={}",
                sigverify_scheduler_queue_region.capacity_elements,
                sigverify_scheduler_queue_region.file_size_bytes
            );
            println!(
                "scheduler->worker queues: count={}, capacity_elements={}, file_size={}",
                scheduler_to_worker_queues.count,
                scheduler_to_worker_queues.capacity_elements,
                scheduler_to_worker_queues.file_size_bytes
            );
            println!(
                "worker->scheduler queues: count={}, capacity_elements={}, file_size={}",
                worker_to_scheduler_queues.count,
                worker_to_scheduler_queues.capacity_elements,
                worker_to_scheduler_queues.file_size_bytes
            );

            let mut ingress_args = vec![
                "--uds-path".to_string(),
                config.uds_path.to_string_lossy().into_owned(),
            ];
            if let Some(config_path) = &config.ingress.config_path {
                ingress_args.push("--config".to_string());
                ingress_args.push(config_path.to_string_lossy().into_owned());
            }

            let mut sigverify_args = vec![
                "--uds-path".to_string(),
                config.uds_path.to_string_lossy().into_owned(),
            ];
            if let Some(config_path) = &config.sigverify.config_path {
                sigverify_args.push("--config".to_string());
                sigverify_args.push(config_path.to_string_lossy().into_owned());
            }

            let mut scheduler_args = vec![
                "--uds-path".to_string(),
                config.uds_path.to_string_lossy().into_owned(),
                "--num-workers".to_string(),
                config.scheduler.num_workers.to_string(),
            ];
            if let Some(config_path) = &config.scheduler.config_path {
                scheduler_args.push("--config".to_string());
                scheduler_args.push(config_path.to_string_lossy().into_owned());
            }

            let scheduler_to_worker_queue_fds = scheduler_to_worker_queues.fds();
            let worker_to_scheduler_queue_fds = worker_to_scheduler_queues.fds();
            let internal_workers = spawn_internal_workers(
                config.scheduler.num_workers,
                &scheduler_to_worker_queue_fds,
                &worker_to_scheduler_queue_fds,
                Arc::clone(&worker_shutdown),
            )?;

            let mut processes = vec![
                posix_spawn_process(
                    "ingress",
                    &config.ingress.binary,
                    &ingress_args,
                    config.ingress.capture_stdio,
                )?,
                posix_spawn_process(
                    "sigverify",
                    &config.sigverify.binary,
                    &sigverify_args,
                    config.sigverify.capture_stdio,
                )?,
                posix_spawn_process(
                    "scheduler",
                    &config.scheduler.binary,
                    &scheduler_args,
                    config.scheduler.capture_stdio,
                )?,
            ];

            let generation_result = (|| -> Result<MonitorOutcome, Box<dyn Error>> {
                dispatch_initial_fds(
                    &uds_listener.listener,
                    &mut processes,
                    allocator_region.file.as_raw_fd(),
                    ingress_sigverify_queue_region.file.as_raw_fd(),
                    sigverify_scheduler_queue_region.file.as_raw_fd(),
                    &scheduler_to_worker_queue_fds,
                    &worker_to_scheduler_queue_fds,
                )?;

                monitor_processes(
                    Arc::clone(&shutdown_requested),
                    Arc::clone(&restart_requested),
                    &mut processes,
                )
            })();

            worker_shutdown.store(true, Ordering::Relaxed);
            for worker in internal_workers {
                worker
                    .handle
                    .join()
                    .map_err(|_| "internal worker thread panicked")?;
            }

            generation_result?
        };

        match outcome {
            MonitorOutcome::Shutdown => break,
            MonitorOutcome::Restart => {
                if shutdown_requested.load(Ordering::Relaxed) {
                    break;
                }
                println!("restarting generation with fresh config and memory regions");
            }
        }
    }

    Ok(())
}
