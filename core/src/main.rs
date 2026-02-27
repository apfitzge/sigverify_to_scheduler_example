use clap::Parser;
use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::Allocator;
use shaq::mpmc::{Producer as MpmcProducer, minimum_file_size as mpmc_minimum_file_size};
use shaq::spsc::{Producer as SpscProducer, minimum_file_size as spsc_minimum_file_size};
use scheduler_worker_types::{SchedulerToWorkerMessage, WorkerToSchdulerMessage};
use sigverify_scheduler_types::SigverifySchedulerMessage;
use std::error::Error;
use std::ffi::CString;
use std::fs::File;
use std::os::fd::FromRawFd;

#[derive(Debug, Parser)]
#[command(name = "core")]
#[command(about = "Core orchestrator process")]
struct Args {
    /// Allocator backing region size in bytes.
    #[arg(long, default_value_t = 64 * 1024 * 1024)]
    allocator_file_size: usize,

    /// ingress->sigverify MPMC queue size in number of elements.
    #[arg(long, default_value_t = 1_048_576)]
    ingress_sigverify_queue_elements: usize,

    /// sigverify->scheduler MPMC queue size in number of elements.
    #[arg(long, default_value_t = 1_048_576)]
    sigverify_scheduler_queue_elements: usize,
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
    fn create(args: &Args) -> Result<Self, Box<dyn Error>> {
        const ALLOCATOR_MEMFD_NAME: &str = "core-allocator";
        const ALLOCATOR_MIN_WORKERS: u32 = 128;
        const ALLOCATOR_SLAB_SIZE: u32 = 2 * 1024 * 1024;

        let file = create_memfd(ALLOCATOR_MEMFD_NAME)?;
        let allocator = unsafe {
            Allocator::create(
                &file,
                args.allocator_file_size,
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
    fn create(args: &Args) -> Result<Self, Box<dyn Error>> {
        const INGRESS_SIGVERIFY_QUEUE_MEMFD_NAME: &str = "core-ingress-sigverify-mpmc";

        let requested_elements = args.ingress_sigverify_queue_elements;
        let capacity_elements =
            normalize_queue_capacity(requested_elements, "ingress-sigverify-queue-elements")?;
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
    fn create(args: &Args) -> Result<Self, Box<dyn Error>> {
        const SIGVERIFY_SCHEDULER_QUEUE_MEMFD_NAME: &str = "core-sigverify-scheduler-mpmc";

        let requested_elements = args.sigverify_scheduler_queue_elements;
        let capacity_elements =
            normalize_queue_capacity(requested_elements, "sigverify-scheduler-queue-elements")?;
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
    fn create_scheduler_to_worker(queue_count: usize) -> Result<Self, Box<dyn Error>> {
        const QUEUE_ELEMENTS: usize = 4096;
        const MEMFD_NAME_PREFIX: &str = "core-scheduler-worker-s2w-spsc";

        create_spsc_queue_set(MEMFD_NAME_PREFIX, queue_count, QUEUE_ELEMENTS)
    }
}

impl SchedulerWorkerQueueSet<WorkerToSchdulerMessage> {
    fn create_worker_to_scheduler(queue_count: usize) -> Result<Self, Box<dyn Error>> {
        const QUEUE_ELEMENTS: usize = 4096;
        const MEMFD_NAME_PREFIX: &str = "core-scheduler-worker-w2s-spsc";

        create_spsc_queue_set(MEMFD_NAME_PREFIX, queue_count, QUEUE_ELEMENTS)
    }
}

fn create_spsc_queue_set<T>(
    memfd_name_prefix: &str,
    queue_count: usize,
    requested_elements: usize,
) -> Result<SchedulerWorkerQueueSet<T>, Box<dyn Error>> {
    let capacity_elements = normalize_queue_capacity(requested_elements, "scheduler-worker-queue")?;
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
    arg_name: &'static str,
) -> Result<usize, Box<dyn Error>> {
    if requested_elements == 0 {
        return Err(format!("{arg_name} must be greater than zero").into());
    }

    requested_elements
        .checked_next_power_of_two()
        .ok_or_else(|| format!("{arg_name} is too large").into())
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
    let _allocator_region = AllocatorRegion::create(&args)?;
    let ingress_sigverify_queue_region = IngressSigverifyQueueRegion::create(&args)?;
    let sigverify_scheduler_queue_region = SigverifySchedulerQueueRegion::create(&args)?;

    println!(
        "allocator: file_size={}",
        args.allocator_file_size
    );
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

    Ok(())
}
