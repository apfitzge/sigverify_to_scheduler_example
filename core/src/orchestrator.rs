use crate::process::{
    MonitorOutcome, apply_current_thread_affinity_mask, apply_process_affinity_mask,
    monitor_processes, posix_spawn_process,
};
use crate::shmem::{
    AllocatorRegion, IngressSigverifyQueueRegion, SchedulerWorkerQueueSet,
    SigverifySchedulerQueueRegion,
};
use crate::uds::{UdsListenerGuard, dispatch_initial_fds};
use scheduler_worker_types::{SchedulerToWorkerMessage, WorkerToSchdulerMessage};
use serde::Deserialize;
use shaq::spsc::{Consumer as SpscConsumer, Producer as SpscProducer};
use std::error::Error;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Instant;

#[derive(Debug, Deserialize)]
struct Config {
    uds_path: PathBuf,
    allocator_size: usize,
    ingress: IngressConfig,
    sigverify: SigverifyConfig,
    #[serde(alias = "scheduelr")]
    scheduler: SchedulerConfig,
    #[serde(default)]
    workers: WorkersConfig,
}

#[derive(Debug, Deserialize)]
struct IngressConfig {
    primary: ProcessLaunchConfig,
    #[serde(default)]
    fallback: Option<ProcessLaunchConfig>,
    #[serde(default)]
    core_affinity_mask: Option<String>,
    #[serde(default = "default_capture_stdio")]
    capture_stdio: bool,
    output_queue_size: usize,
}

#[derive(Debug, Deserialize)]
struct SigverifyConfig {
    primary: ProcessLaunchConfig,
    #[serde(default)]
    fallback: Option<ProcessLaunchConfig>,
    #[serde(default)]
    core_affinity_mask: Option<String>,
    #[serde(default = "default_capture_stdio")]
    capture_stdio: bool,
    output_queue_size: usize,
}

#[derive(Debug, Deserialize)]
struct SchedulerConfig {
    primary: ProcessLaunchConfig,
    #[serde(default)]
    fallback: Option<ProcessLaunchConfig>,
    #[serde(default)]
    core_affinity_mask: Option<String>,
    #[serde(default = "default_capture_stdio")]
    capture_stdio: bool,
    output_queue_size: usize,
    response_queue_size: usize,
}

#[derive(Debug, Deserialize, Default)]
struct WorkersConfig {
    num_workers: usize,
    #[serde(default)]
    core_affinity_mask: Option<String>,
    #[serde(default)]
    worker_delay_ns: u64,
}

#[derive(Debug, Deserialize)]
struct ProcessLaunchConfig {
    binary: String,
    #[serde(default)]
    config_path: Option<PathBuf>,
}

struct InternalWorker {
    _index: usize,
    handle: JoinHandle<()>,
}

struct GenerationResources {
    uds_listener: UdsListenerGuard,
    allocator_region: AllocatorRegion,
    ingress_sigverify_queue_region: IngressSigverifyQueueRegion,
    sigverify_scheduler_queue_region: SigverifySchedulerQueueRegion,
    scheduler_to_worker_queues: SchedulerWorkerQueueSet<SchedulerToWorkerMessage>,
    worker_to_scheduler_queues: SchedulerWorkerQueueSet<WorkerToSchdulerMessage>,
}

struct ProcessArgs {
    ingress: Vec<String>,
    sigverify: Vec<String>,
    scheduler: Vec<String>,
}

#[derive(Default)]
struct BinarySelection {
    ingress_use_fallback: bool,
    sigverify_use_fallback: bool,
    scheduler_use_fallback: bool,
}

pub fn run_orchestration_loop(
    config_path: &Path,
    shutdown_requested: Arc<AtomicBool>,
    restart_requested: Arc<AtomicBool>,
) -> Result<(), Box<dyn Error>> {
    let mut binary_selection = BinarySelection::default();

    while !shutdown_requested.load(Ordering::Relaxed) {
        restart_requested.store(false, Ordering::Relaxed);

        let config = load_config(config_path)?;
        let outcome = run_generation(
            &config,
            &binary_selection,
            &shutdown_requested,
            &restart_requested,
        )?;
        update_binary_selection_from_outcome(&mut binary_selection, &outcome);
        if should_break_after_generation(outcome, &shutdown_requested) {
            break;
        }
    }

    Ok(())
}

fn run_generation(
    config: &Config,
    binary_selection: &BinarySelection,
    shutdown_requested: &Arc<AtomicBool>,
    restart_requested: &Arc<AtomicBool>,
) -> Result<MonitorOutcome, Box<dyn Error>> {
    let resources = create_generation_resources(config)?;
    log_region_sizes(config, &resources);

    let process_args = build_process_args(config, binary_selection);
    let scheduler_to_worker_queue_fds = resources.scheduler_to_worker_queues.fds();
    let worker_to_scheduler_queue_fds = resources.worker_to_scheduler_queues.fds();

    let worker_shutdown = Arc::new(AtomicBool::new(false));
    let internal_workers = spawn_internal_workers(
        config.workers.num_workers,
        &scheduler_to_worker_queue_fds,
        &worker_to_scheduler_queue_fds,
        config.workers.core_affinity_mask.as_deref(),
        config.workers.worker_delay_ns,
        Arc::clone(&worker_shutdown),
    )?;

    let outcome = (|| -> Result<MonitorOutcome, Box<dyn Error>> {
        let mut processes = spawn_processes(config, binary_selection, &process_args)?;
        dispatch_initial_fds(
            resources.uds_listener.listener(),
            &mut processes,
            resources.allocator_region.file.as_raw_fd(),
            resources.ingress_sigverify_queue_region.file.as_raw_fd(),
            resources.sigverify_scheduler_queue_region.file.as_raw_fd(),
            &scheduler_to_worker_queue_fds,
            &worker_to_scheduler_queue_fds,
        )?;

        monitor_processes(
            Arc::clone(shutdown_requested),
            Arc::clone(restart_requested),
            &mut processes,
        )
    })();

    shutdown_and_join_workers(worker_shutdown, internal_workers)?;
    outcome
}

fn create_generation_resources(config: &Config) -> Result<GenerationResources, Box<dyn Error>> {
    Ok(GenerationResources {
        uds_listener: UdsListenerGuard::bind(&config.uds_path)?,
        allocator_region: AllocatorRegion::create(config.allocator_size)?,
        ingress_sigverify_queue_region: IngressSigverifyQueueRegion::create(
            config.ingress.output_queue_size,
        )?,
        sigverify_scheduler_queue_region: SigverifySchedulerQueueRegion::create(
            config.sigverify.output_queue_size,
        )?,
        scheduler_to_worker_queues:
            SchedulerWorkerQueueSet::<SchedulerToWorkerMessage>::create_scheduler_to_worker(
                config.workers.num_workers,
                config.scheduler.output_queue_size,
            )?,
        worker_to_scheduler_queues:
            SchedulerWorkerQueueSet::<WorkerToSchdulerMessage>::create_worker_to_scheduler(
                config.workers.num_workers,
                config.scheduler.response_queue_size,
            )?,
    })
}

fn log_region_sizes(config: &Config, resources: &GenerationResources) {
    println!("allocator: file_size={}", config.allocator_size);
    println!(
        "ingress->sigverify queue: capacity_elements={}, file_size={}",
        resources.ingress_sigverify_queue_region.capacity_elements,
        resources.ingress_sigverify_queue_region.file_size_bytes
    );
    println!(
        "sigverify->scheduler queue: capacity_elements={}, file_size={}",
        resources.sigverify_scheduler_queue_region.capacity_elements,
        resources.sigverify_scheduler_queue_region.file_size_bytes
    );
    println!(
        "scheduler->worker queues: count={}, capacity_elements={}, file_size={}",
        resources.scheduler_to_worker_queues.count,
        resources.scheduler_to_worker_queues.capacity_elements,
        resources.scheduler_to_worker_queues.file_size_bytes
    );
    println!(
        "worker->scheduler queues: count={}, capacity_elements={}, file_size={}",
        resources.worker_to_scheduler_queues.count,
        resources.worker_to_scheduler_queues.capacity_elements,
        resources.worker_to_scheduler_queues.file_size_bytes
    );
}

fn build_process_args(config: &Config, binary_selection: &BinarySelection) -> ProcessArgs {
    let ingress_launch = selected_launch_config(
        &config.ingress.primary,
        config.ingress.fallback.as_ref(),
        binary_selection.ingress_use_fallback,
    );
    let sigverify_launch = selected_launch_config(
        &config.sigverify.primary,
        config.sigverify.fallback.as_ref(),
        binary_selection.sigverify_use_fallback,
    );
    let scheduler_launch = selected_launch_config(
        &config.scheduler.primary,
        config.scheduler.fallback.as_ref(),
        binary_selection.scheduler_use_fallback,
    );

    ProcessArgs {
        ingress: build_args(&config.uds_path, ingress_launch.config_path.as_ref(), None),
        sigverify: build_args(&config.uds_path, sigverify_launch.config_path.as_ref(), None),
        scheduler: build_args(
            &config.uds_path,
            scheduler_launch.config_path.as_ref(),
            Some(config.workers.num_workers),
        ),
    }
}

fn build_args(uds_path: &Path, config_path: Option<&PathBuf>, num_workers: Option<usize>) -> Vec<String> {
    let mut args = vec!["--uds-path".to_string(), uds_path.to_string_lossy().into_owned()];
    if let Some(num_workers) = num_workers {
        args.push("--num-workers".to_string());
        args.push(num_workers.to_string());
    }
    if let Some(config_path) = config_path {
        args.push("--config".to_string());
        args.push(config_path.to_string_lossy().into_owned());
    }
    args
}

fn spawn_processes(
    config: &Config,
    binary_selection: &BinarySelection,
    process_args: &ProcessArgs,
) -> Result<Vec<crate::process::TrackedProcess>, Box<dyn Error>> {
    let ingress_launch = selected_launch_config(
        &config.ingress.primary,
        config.ingress.fallback.as_ref(),
        binary_selection.ingress_use_fallback,
    );
    let sigverify_launch = selected_launch_config(
        &config.sigverify.primary,
        config.sigverify.fallback.as_ref(),
        binary_selection.sigverify_use_fallback,
    );
    let scheduler_launch = selected_launch_config(
        &config.scheduler.primary,
        config.scheduler.fallback.as_ref(),
        binary_selection.scheduler_use_fallback,
    );

    let ingress = posix_spawn_process(
        "ingress",
        &ingress_launch.binary,
        &process_args.ingress,
        config.ingress.capture_stdio,
    )?;
    if let Some(mask) = config.ingress.core_affinity_mask.as_deref() {
        apply_process_affinity_mask(ingress.pid, mask)?;
    }

    let sigverify = posix_spawn_process(
        "sigverify",
        &sigverify_launch.binary,
        &process_args.sigverify,
        config.sigverify.capture_stdio,
    )?;
    if let Some(mask) = config.sigverify.core_affinity_mask.as_deref() {
        apply_process_affinity_mask(sigverify.pid, mask)?;
    }

    let scheduler = posix_spawn_process(
        "scheduler",
        &scheduler_launch.binary,
        &process_args.scheduler,
        config.scheduler.capture_stdio,
    )?;
    if let Some(mask) = config.scheduler.core_affinity_mask.as_deref() {
        apply_process_affinity_mask(scheduler.pid, mask)?;
    }

    Ok(vec![ingress, sigverify, scheduler])
}

fn shutdown_and_join_workers(
    worker_shutdown: Arc<AtomicBool>,
    internal_workers: Vec<InternalWorker>,
) -> Result<(), Box<dyn Error>> {
    worker_shutdown.store(true, Ordering::Relaxed);
    for worker in internal_workers {
        worker
            .handle
            .join()
            .map_err(|_| "internal worker thread panicked")?;
    }
    Ok(())
}

fn should_break_after_generation(
    outcome: MonitorOutcome,
    shutdown_requested: &Arc<AtomicBool>,
) -> bool {
    match outcome {
        MonitorOutcome::Shutdown => true,
        MonitorOutcome::Restart { .. } => {
            if shutdown_requested.load(Ordering::Relaxed) {
                return true;
            }
            println!("restarting generation with fresh config and memory regions");
            false
        }
    }
}

fn update_binary_selection_from_outcome(
    binary_selection: &mut BinarySelection,
    outcome: &MonitorOutcome,
) {
    let MonitorOutcome::Restart { crashed_processes } = outcome else {
        return;
    };

    for process_name in crashed_processes {
        match *process_name {
            "ingress" => binary_selection.ingress_use_fallback = true,
            "sigverify" => binary_selection.sigverify_use_fallback = true,
            "scheduler" => binary_selection.scheduler_use_fallback = true,
            _ => {}
        }
    }
}

fn selected_launch_config<'a>(
    primary: &'a ProcessLaunchConfig,
    fallback: Option<&'a ProcessLaunchConfig>,
    use_fallback: bool,
) -> &'a ProcessLaunchConfig {
    if use_fallback {
        fallback.unwrap_or(primary)
    } else {
        primary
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
    worker_core_affinity_mask: Option<&str>,
    worker_delay_ns: u64,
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
        let affinity_mask = worker_core_affinity_mask.map(str::to_string);
        let response_delay_ns = worker_delay_ns;
        let shutdown = Arc::clone(&shutdown_requested);

        let handle = std::thread::spawn(move || {
            if let Some(mask) = affinity_mask.as_deref() {
                if let Err(err) = apply_current_thread_affinity_mask(mask) {
                    eprintln!(
                        "failed to apply worker affinity: index={}, mask={}, error={}",
                        worker_index, mask, err
                    );
                }
            }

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

                    if response_delay_ns > 0 {
                        let delay_start = Instant::now();
                        while delay_start.elapsed().as_nanos() < response_delay_ns as u128 {
                            std::hint::spin_loop();
                        }
                    }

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
