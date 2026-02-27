use clap::Parser;
use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::Allocator;
use shaq::mpmc::{Producer as MpmcProducer, minimum_file_size as mpmc_minimum_file_size};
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
}

struct AllocatorRegion {
    _file: File,
    _allocator: Allocator,
}

struct IngressSigverifyQueueRegion {
    _file: File,
    _producer: MpmcProducer<IngressSigverifyMessage>,
    requested_elements: usize,
    capacity_elements: usize,
    file_size_bytes: usize,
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
        let capacity_elements = normalize_mpmc_capacity(requested_elements)?;
        let file_size_bytes = mpmc_minimum_file_size::<IngressSigverifyMessage>(capacity_elements);

        let file = create_memfd(INGRESS_SIGVERIFY_QUEUE_MEMFD_NAME)?;
        let producer =
            unsafe { MpmcProducer::<IngressSigverifyMessage>::create(&file, file_size_bytes)? };

        Ok(Self {
            _file: file,
            _producer: producer,
            requested_elements,
            capacity_elements,
            file_size_bytes,
        })
    }
}

fn normalize_mpmc_capacity(requested_elements: usize) -> Result<usize, Box<dyn Error>> {
    if requested_elements == 0 {
        return Err("ingress-sigverify-queue-elements must be greater than zero".into());
    }

    requested_elements
        .checked_next_power_of_two()
        .ok_or_else(|| "ingress-sigverify-queue-elements is too large".into())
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

    println!(
        "allocator initialized: memfd_name=core-allocator, file_size={}, min_workers=128, slab_size={}",
        args.allocator_file_size,
        2 * 1024 * 1024
    );
    println!(
        "ingress->sigverify queue initialized: memfd_name=core-ingress-sigverify-mpmc, requested_elements={}, capacity_elements={}, file_size={}, item_type=u64",
        ingress_sigverify_queue_region.requested_elements,
        ingress_sigverify_queue_region.capacity_elements,
        ingress_sigverify_queue_region.file_size_bytes
    );

    Ok(())
}
