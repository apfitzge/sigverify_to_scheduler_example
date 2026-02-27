use clap::Parser;
mod process;
mod shmem;
use process::{
    MonitorOutcome, ProcessStatus, TrackedProcess, monitor_processes, posix_spawn_process,
    refresh_process_exit,
};
use scheduler_worker_types::{SchedulerToWorkerMessage, WorkerToSchdulerMessage};
use serde::Deserialize;
use shaq::spsc::{Consumer as SpscConsumer, Producer as SpscProducer};
use shmem::{
    AllocatorRegion, IngressSigverifyQueueRegion, SchedulerWorkerQueueSet,
    SigverifySchedulerQueueRegion,
};
use std::error::Error;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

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

struct InternalWorker {
    _index: usize,
    handle: JoinHandle<()>,
}

struct UdsListenerGuard {
    listener: UnixListener,
    path: PathBuf,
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


fn load_config(path: &Path) -> Result<Config, Box<dyn Error>> {
    let config_contents = std::fs::read_to_string(path)?;
    let config = toml::from_str(&config_contents)?;
    Ok(config)
}

fn default_capture_stdio() -> bool {
    true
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
