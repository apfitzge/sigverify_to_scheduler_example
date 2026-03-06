use crate::core_status_sender::{CoreStatusRecoveryState, spawn_core_scheduler_status_sender};
use crate::internal_workers::spawn_internal_workers;
use crate::process::{
    MonitorOutcome, RestartCause, apply_process_affinity_mask, monitor_processes,
    posix_spawn_process,
};
use crate::shmem::{
    AllocatorRegion, CoreSchedulerStatusQueueRegion, IngressSigverifyQueueRegion,
    ReplaySigverifyQueueRegion, SchedulerWorkerQueueSet, SigverifySchedulerQueueRegion,
    SlotReplayCompleteQueueRegion, SlotVerificationQueueRegion,
};
use crate::uds::{UdsListenerGuard, dispatch_initial_fds};
use scheduler_worker_types::{SchedulerToWorkerMessage, WorkerToSchdulerMessage};
use serde::Deserialize;
use std::error::Error;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Instant;

#[derive(Debug, Deserialize)]
struct Config {
    uds_path: PathBuf,
    #[serde(alias = "tpu_allocator_size")]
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

struct GenerationResources {
    uds_listener: UdsListenerGuard,
    allocator_region: AllocatorRegion,
    ingress_sigverify_queue_region: IngressSigverifyQueueRegion,
    replay_sigverify_queue_region: ReplaySigverifyQueueRegion,
    sigverify_scheduler_queue_region: SigverifySchedulerQueueRegion,
    core_scheduler_status_queue_region: CoreSchedulerStatusQueueRegion,
    slot_verification_queue_region: SlotVerificationQueueRegion,
    slot_replay_complete_queue_region: SlotReplayCompleteQueueRegion,
    scheduler_to_worker_queues: SchedulerWorkerQueueSet<SchedulerToWorkerMessage>,
    worker_to_scheduler_queues: SchedulerWorkerQueueSet<WorkerToSchdulerMessage>,
}

struct ProcessArgs {
    ingress: Vec<String>,
    sigverify: Vec<String>,
    scheduler: Vec<String>,
}

struct GenerationChangeInfo {
    cause: RestartCause,
    crashed_processes: Vec<&'static str>,
    detected_at: Instant,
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
    let mut pending_generation_change: Option<GenerationChangeInfo> = None;
    let mut generation_id: u64 = 0;
    let mut core_status_recovery_state = CoreStatusRecoveryState::default();

    while !shutdown_requested.load(Ordering::Relaxed) {
        restart_requested.store(false, Ordering::Relaxed);
        generation_id += 1;

        let config = load_config(config_path)?;
        let outcome = run_generation(
            &config,
            &binary_selection,
            generation_id,
            pending_generation_change.take(),
            &mut core_status_recovery_state,
            &shutdown_requested,
            &restart_requested,
        )?;
        update_binary_selection_from_outcome(&mut binary_selection, &outcome);
        match outcome {
            MonitorOutcome::Shutdown => break,
            MonitorOutcome::Restart {
                crashed_processes,
                cause,
                detected_at,
            } => {
                if shutdown_requested.load(Ordering::Relaxed) {
                    break;
                }
                pending_generation_change = Some(GenerationChangeInfo {
                    cause,
                    crashed_processes,
                    detected_at,
                });
            }
        }
    }

    Ok(())
}

fn run_generation(
    config: &Config,
    binary_selection: &BinarySelection,
    generation_id: u64,
    generation_change: Option<GenerationChangeInfo>,
    core_status_recovery_state: &mut CoreStatusRecoveryState,
    shutdown_requested: &Arc<AtomicBool>,
    restart_requested: &Arc<AtomicBool>,
) -> Result<MonitorOutcome, Box<dyn Error>> {
    let resources = create_generation_resources(config)?;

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
    let core_status_shutdown = Arc::new(AtomicBool::new(false));
    let core_status_sender = spawn_core_scheduler_status_sender(
        resources
            .core_scheduler_status_queue_region
            .file
            .as_raw_fd(),
        resources.allocator_region.file.as_raw_fd(),
        resources.replay_sigverify_queue_region.file.as_raw_fd(),
        resources.slot_verification_queue_region.file.as_raw_fd(),
        resources.slot_replay_complete_queue_region.file.as_raw_fd(),
        std::mem::take(core_status_recovery_state),
        Arc::clone(&core_status_shutdown),
    )?;

    let outcome = (|| -> Result<MonitorOutcome, Box<dyn Error>> {
        let mut processes = spawn_processes(config, binary_selection, &process_args)?;
        dispatch_initial_fds(
            resources.uds_listener.listener(),
            &mut processes,
            resources.allocator_region.file.as_raw_fd(),
            resources.ingress_sigverify_queue_region.file.as_raw_fd(),
            resources.replay_sigverify_queue_region.file.as_raw_fd(),
            resources.sigverify_scheduler_queue_region.file.as_raw_fd(),
            resources
                .core_scheduler_status_queue_region
                .file
                .as_raw_fd(),
            resources.slot_verification_queue_region.file.as_raw_fd(),
            resources.slot_replay_complete_queue_region.file.as_raw_fd(),
            &scheduler_to_worker_queue_fds,
            &worker_to_scheduler_queue_fds,
            config.workers.num_workers,
        )?;
        if let Some(change) = generation_change.as_ref() {
            println!(
                "[CORE] generation_changed: generation={}, cause={}, crashed_processes={}, detection_to_ready_ms={}",
                generation_id,
                restart_cause_text(change.cause),
                crashed_processes_text(&change.crashed_processes),
                change.detected_at.elapsed().as_millis()
            );
        }

        monitor_processes(
            Arc::clone(shutdown_requested),
            Arc::clone(restart_requested),
            &mut processes,
        )
    })();

    core_status_shutdown.store(true, Ordering::Relaxed);
    *core_status_recovery_state = core_status_sender
        .join()
        .map_err(|_| "core status sender thread panicked")?;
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
        replay_sigverify_queue_region: ReplaySigverifyQueueRegion::create(
            config.sigverify.output_queue_size,
        )?,
        sigverify_scheduler_queue_region: SigverifySchedulerQueueRegion::create(
            config.sigverify.output_queue_size,
        )?,
        core_scheduler_status_queue_region: CoreSchedulerStatusQueueRegion::create(
            config.scheduler.output_queue_size,
        )?,
        slot_verification_queue_region: SlotVerificationQueueRegion::create(
            config.scheduler.output_queue_size,
        )?,
        slot_replay_complete_queue_region: SlotReplayCompleteQueueRegion::create(
            config.scheduler.output_queue_size,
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
        ingress: build_args(&config.uds_path, ingress_launch.config_path.as_ref()),
        sigverify: build_args(&config.uds_path, sigverify_launch.config_path.as_ref()),
        scheduler: build_args(&config.uds_path, scheduler_launch.config_path.as_ref()),
    }
}

fn build_args(uds_path: &Path, config_path: Option<&PathBuf>) -> Vec<String> {
    let mut args = vec![
        "--uds-path".to_string(),
        uds_path.to_string_lossy().into_owned(),
    ];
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
    internal_workers: Vec<JoinHandle<()>>,
) -> Result<(), Box<dyn Error>> {
    worker_shutdown.store(true, Ordering::Relaxed);
    for worker_handle in internal_workers {
        worker_handle
            .join()
            .map_err(|_| "internal worker thread panicked")?;
    }
    Ok(())
}

fn update_binary_selection_from_outcome(
    binary_selection: &mut BinarySelection,
    outcome: &MonitorOutcome,
) {
    let MonitorOutcome::Restart {
        crashed_processes, ..
    } = outcome
    else {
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

fn restart_cause_text(cause: RestartCause) -> &'static str {
    match cause {
        RestartCause::Sigusr1 => "sigusr1",
        RestartCause::ChildExit => "child_exit",
    }
}

fn crashed_processes_text(crashed_processes: &[&'static str]) -> String {
    if crashed_processes.is_empty() {
        return "none".to_string();
    }
    crashed_processes.join(",")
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
