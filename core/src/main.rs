use clap::Parser;
use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::Allocator;
use scheduler_worker_types::{SchedulerToWorkerMessage, WorkerToSchdulerMessage};
use serde::Deserialize;
use shaq::mpmc::{minimum_file_size as mpmc_minimum_file_size, Producer as MpmcProducer};
use shaq::spsc::{minimum_file_size as spsc_minimum_file_size, Producer as SpscProducer};
use sigverify_scheduler_types::SigverifySchedulerMessage;
use std::error::Error;
use std::ffi::{c_char, CString};
use std::fs::File;
use std::os::fd::{FromRawFd, RawFd};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

unsafe extern "C" {
    static mut environ: *mut *mut c_char;
}

#[derive(Debug, Parser)]
#[command(name = "core")]
#[command(about = "Core orchestrator process")]
struct Args {
    /// Path to orchestrator TOML config.
    #[arg(long)]
    config: PathBuf,
}

#[derive(Debug, Deserialize)]
struct Config {
    allocator_size: usize,
    ingress: IngressConfig,
    sigverify: SigverifyConfig,
    #[serde(alias = "scheduelr")]
    scheduler: SchedulerConfig,
}

#[derive(Debug, Deserialize)]
struct IngressConfig {
    binary: String,
    output_queue_size: usize,
}

#[derive(Debug, Deserialize)]
struct SigverifyConfig {
    #[serde(rename = "binary")]
    _binary: String,
    output_queue_size: usize,
}

#[derive(Debug, Deserialize)]
struct SchedulerConfig {
    #[serde(rename = "binary")]
    _binary: String,
    num_workers: usize,
    output_queue_size: usize,
    response_queue_size: usize,
}

struct AllocatorRegion {
    _file: File,
    _allocator: Allocator,
}

struct IngressSigverifyQueueRegion {
    _file: File,
    _producer: MpmcProducer<IngressSigverifyMessage>,
    capacity_elements: usize,
    file_size_bytes: usize,
}

struct SigverifySchedulerQueueRegion {
    _file: File,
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
    _file: File,
    _producer: SpscProducer<T>,
}

struct TrackedProcess {
    name: &'static str,
    pid: libc::pid_t,
    pidfd: RawFd,
    status: ProcessStatus,
}

#[derive(Clone, Copy)]
enum ProcessStatus {
    Running,
    Exited(i32),
}

impl Drop for TrackedProcess {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.pidfd);
        }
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
            _file: file,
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
            _file: file,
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
            _file: file,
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
            _file: file,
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

fn posix_spawn_process(name: &'static str, binary: &str) -> Result<TrackedProcess, Box<dyn Error>> {
    let binary_path = resolve_binary_path(binary)?;
    let c_path = CString::new(binary_path.to_string_lossy().as_bytes())?;
    let mut pid: libc::pid_t = 0;
    let mut argv: [*mut c_char; 2] = [c_path.as_ptr() as *mut c_char, ptr::null_mut()];
    let rc = unsafe {
        libc::posix_spawn(
            &mut pid,
            c_path.as_ptr(),
            ptr::null(),
            ptr::null(),
            argv.as_mut_ptr(),
            environ,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::from_raw_os_error(rc).into());
    }

    let pidfd = pidfd_open(pid)?;
    println!("spawned {}: pid={}", name, pid);
    Ok(TrackedProcess {
        name,
        pid,
        pidfd,
        status: ProcessStatus::Running,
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
        ProcessStatus::Exited(wait_status) => format!("exited ({})", format_wait_status(wait_status)),
    }
}

fn all_processes_exited(processes: &[TrackedProcess]) -> bool {
    processes
        .iter()
        .all(|p| matches!(p.status, ProcessStatus::Exited(_)))
}

fn monitor_processes(
    shutdown_requested: Arc<AtomicBool>,
    processes: &mut [TrackedProcess],
) -> Result<(), Box<dyn Error>> {
    let epoll_fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
    if epoll_fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }

    let mut epoll_closed = false;
    let result = (|| -> Result<(), Box<dyn Error>> {
        for (index, process) in processes.iter().enumerate() {
            let mut event = libc::epoll_event {
                events: libc::EPOLLIN as u32,
                u64: index as u64,
            };
            let rc =
                unsafe { libc::epoll_ctl(epoll_fd, libc::EPOLL_CTL_ADD, process.pidfd, &mut event) };
            if rc < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
        }

        let mut shutdown_started = false;
        let mut force_kill_sent = false;
        let mut shutdown_deadline = Instant::now();
        let mut events = vec![libc::epoll_event { events: 0, u64: 0 }; processes.len().max(1)];

        loop {
            if shutdown_requested.load(Ordering::Relaxed) && !shutdown_started {
                println!("core received SIGINT, shutting down tracked processes");
                for process in processes.iter() {
                    if matches!(process.status, ProcessStatus::Running) {
                        let _ = pidfd_send_signal(process.pidfd, libc::SIGINT);
                    }
                }
                shutdown_started = true;
                shutdown_deadline = Instant::now() + Duration::from_secs(3);
            }

            if shutdown_started && !force_kill_sent && Instant::now() >= shutdown_deadline {
                for process in processes.iter() {
                    if matches!(process.status, ProcessStatus::Running) {
                        let _ = pidfd_send_signal(process.pidfd, libc::SIGKILL);
                    }
                }
                force_kill_sent = true;
            }

            let timeout_ms = 1000;
            let ready = unsafe {
                libc::epoll_wait(
                    epoll_fd,
                    events.as_mut_ptr(),
                    events.len() as i32,
                    timeout_ms,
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

            for process in processes.iter() {
                println!(
                    "process status: name={}, pid={}, status={}",
                    process.name,
                    process.pid,
                    process_status_text(process)
                );
            }

            if all_processes_exited(processes) {
                break;
            }
        }

        Ok(())
    })();

    if !epoll_closed {
        unsafe {
            libc::close(epoll_fd);
        }
        epoll_closed = true;
    }

    let _ = epoll_closed;
    result
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let config = load_config(&args.config)?;

    let _allocator_region = AllocatorRegion::create(config.allocator_size)?;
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
        ingress_sigverify_queue_region.capacity_elements, ingress_sigverify_queue_region.file_size_bytes
    );
    println!(
        "sigverify->scheduler queue: capacity_elements={}, file_size={}",
        sigverify_scheduler_queue_region.capacity_elements, sigverify_scheduler_queue_region.file_size_bytes
    );
    println!(
        "scheduler->worker queues: count={}, capacity_elements={}, file_size={}",
        scheduler_to_worker_queues.count, scheduler_to_worker_queues.capacity_elements, scheduler_to_worker_queues.file_size_bytes
    );
    println!(
        "worker->scheduler queues: count={}, capacity_elements={}, file_size={}",
        worker_to_scheduler_queues.count, worker_to_scheduler_queues.capacity_elements, worker_to_scheduler_queues.file_size_bytes
    );

    let shutdown_requested = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&shutdown_requested))?;

    let ingress = posix_spawn_process("ingress", &config.ingress.binary)?;
    let mut processes = vec![ingress];
    monitor_processes(shutdown_requested, &mut processes)?;

    Ok(())
}
