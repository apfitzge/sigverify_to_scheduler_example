use clap::Parser;
use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::Allocator;
use scheduler_worker_types::{SchedulerToWorkerMessage, WorkerToSchdulerMessage};
use serde::Deserialize;
use shaq::mpmc::{minimum_file_size as mpmc_minimum_file_size, Producer as MpmcProducer};
use shaq::spsc::{minimum_file_size as spsc_minimum_file_size, Producer as SpscProducer};
use sigverify_scheduler_types::SigverifySchedulerMessage;
use std::error::Error;
use std::ffi::CString;
use std::fs::File;
use std::os::fd::FromRawFd;
use std::path::Path;
use std::path::PathBuf;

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
    binary: String,
    output_queue_size: usize,
}

#[derive(Debug, Deserialize)]
struct SchedulerConfig {
    binary: String,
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

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let config = load_config(&args.config)?;

    let _allocator_region = AllocatorRegion::create(config.allocator_size)?;
    let ingress_sigverify_queue_region =
        IngressSigverifyQueueRegion::create(config.ingress.output_queue_size)?;
    let sigverify_scheduler_queue_region =
        SigverifySchedulerQueueRegion::create(config.sigverify.output_queue_size)?;
    let scheduler_to_worker_queues = SchedulerWorkerQueueSet::<SchedulerToWorkerMessage>::create_scheduler_to_worker(
        config.scheduler.num_workers,
        config.scheduler.output_queue_size,
    )?;
    let worker_to_scheduler_queues =
        SchedulerWorkerQueueSet::<WorkerToSchdulerMessage>::create_worker_to_scheduler(
            config.scheduler.num_workers,
            config.scheduler.response_queue_size,
        )?;

    println!(
        "binaries: ingress={}, sigverify={}, scheduler={}",
        config.ingress.binary, config.sigverify.binary, config.scheduler.binary
    );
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

    Ok(())
}
