use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::Allocator;
use scheduler_worker_types::{SchedulerToWorkerMessage, WorkerToSchdulerMessage};
use shaq::mpmc::{Producer as MpmcProducer, minimum_file_size as mpmc_minimum_file_size};
use shaq::spsc::{Producer as SpscProducer, minimum_file_size as spsc_minimum_file_size};
use sigverify_scheduler_types::{CoreSchedulerStatusMessage, SigverifySchedulerMessage};
use slot_verification_types::{SlotReplayCompleteMessage, SlotVerificationMessage};
use std::error::Error;
use std::ffi::CString;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, RawFd};

pub struct AllocatorRegion {
    pub file: File,
    _allocator: Allocator,
}

pub struct IngressSigverifyQueueRegion {
    pub file: File,
    _producer: MpmcProducer<IngressSigverifyMessage>,
}

pub struct ReplaySigverifyQueueRegion {
    pub file: File,
    _producer: MpmcProducer<IngressSigverifyMessage>,
}

pub struct SigverifySchedulerQueueRegion {
    pub file: File,
    _producer: MpmcProducer<SigverifySchedulerMessage>,
}

pub struct CoreSchedulerStatusQueueRegion {
    pub file: File,
    _producer: MpmcProducer<CoreSchedulerStatusMessage>,
}

pub struct SlotVerificationQueueRegion {
    pub file: File,
    _producer: SpscProducer<SlotVerificationMessage>,
}

pub struct SlotReplayCompleteQueueRegion {
    pub file: File,
    _producer: SpscProducer<SlotReplayCompleteMessage>,
}

pub struct SchedulerWorkerQueueSet<T> {
    _queues: Vec<SpscQueueRegion<T>>,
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
    pub fn fds(&self) -> Vec<RawFd> {
        self._queues.iter().map(SpscQueueRegion::fd).collect()
    }
}

impl AllocatorRegion {
    pub fn create(allocator_file_size: usize) -> Result<Self, Box<dyn Error>> {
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

        Ok(AllocatorRegion {
            file,
            _allocator: allocator,
        })
    }
}

impl IngressSigverifyQueueRegion {
    pub fn create(requested_elements: usize) -> Result<Self, Box<dyn Error>> {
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
        })
    }
}

impl ReplaySigverifyQueueRegion {
    pub fn create(requested_elements: usize) -> Result<Self, Box<dyn Error>> {
        const REPLAY_SIGVERIFY_QUEUE_MEMFD_NAME: &str = "core-replay-sigverify-mpmc";

        let capacity_elements =
            normalize_queue_capacity(requested_elements, "sigverify.output_queue_size")?;
        let file_size_bytes = mpmc_minimum_file_size::<IngressSigverifyMessage>(capacity_elements);

        let file = create_memfd(REPLAY_SIGVERIFY_QUEUE_MEMFD_NAME)?;
        let producer =
            unsafe { MpmcProducer::<IngressSigverifyMessage>::create(&file, file_size_bytes)? };

        Ok(Self {
            file,
            _producer: producer,
        })
    }
}

impl SigverifySchedulerQueueRegion {
    pub fn create(requested_elements: usize) -> Result<Self, Box<dyn Error>> {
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
        })
    }
}

impl CoreSchedulerStatusQueueRegion {
    pub fn create(requested_elements: usize) -> Result<Self, Box<dyn Error>> {
        const CORE_SCHEDULER_STATUS_QUEUE_MEMFD_NAME: &str = "core-scheduler-status-mpmc";

        let capacity_elements =
            normalize_queue_capacity(requested_elements, "scheduler.output_queue_size")?;
        let file_size_bytes =
            mpmc_minimum_file_size::<CoreSchedulerStatusMessage>(capacity_elements);

        let file = create_memfd(CORE_SCHEDULER_STATUS_QUEUE_MEMFD_NAME)?;
        let producer =
            unsafe { MpmcProducer::<CoreSchedulerStatusMessage>::create(&file, file_size_bytes)? };

        Ok(Self {
            file,
            _producer: producer,
        })
    }
}

impl SlotVerificationQueueRegion {
    pub fn create(requested_elements: usize) -> Result<Self, Box<dyn Error>> {
        const SLOT_VERIFICATION_QUEUE_MEMFD_NAME: &str = "core-slot-verification-spsc";

        let capacity_elements =
            normalize_queue_capacity(requested_elements, "scheduler.output_queue_size")?;
        let file_size_bytes = spsc_minimum_file_size::<SlotVerificationMessage>(capacity_elements);

        let file = create_memfd(SLOT_VERIFICATION_QUEUE_MEMFD_NAME)?;
        let producer =
            unsafe { SpscProducer::<SlotVerificationMessage>::create(&file, file_size_bytes)? };

        Ok(Self {
            file,
            _producer: producer,
        })
    }
}

impl SlotReplayCompleteQueueRegion {
    pub fn create(requested_elements: usize) -> Result<Self, Box<dyn Error>> {
        const SLOT_REPLAY_COMPLETE_QUEUE_MEMFD_NAME: &str = "core-slot-replay-complete-spsc";

        let capacity_elements =
            normalize_queue_capacity(requested_elements, "scheduler.output_queue_size")?;
        let file_size_bytes =
            spsc_minimum_file_size::<SlotReplayCompleteMessage>(capacity_elements);

        let file = create_memfd(SLOT_REPLAY_COMPLETE_QUEUE_MEMFD_NAME)?;
        let producer =
            unsafe { SpscProducer::<SlotReplayCompleteMessage>::create(&file, file_size_bytes)? };

        Ok(Self {
            file,
            _producer: producer,
        })
    }
}

impl SchedulerWorkerQueueSet<SchedulerToWorkerMessage> {
    pub fn create_scheduler_to_worker(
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
    pub fn create_worker_to_scheduler(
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
        return Err("workers.num_workers must be greater than zero".into());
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

    Ok(SchedulerWorkerQueueSet { _queues: queues })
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

fn create_memfd(name: &str) -> Result<File, Box<dyn Error>> {
    let c_name = CString::new(name)?;
    let fd = unsafe { libc::memfd_create(c_name.as_ptr(), libc::MFD_CLOEXEC) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }

    let file = unsafe { File::from_raw_fd(fd) };
    Ok(file)
}
