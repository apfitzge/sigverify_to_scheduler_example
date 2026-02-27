use clap::Parser;
use rts_alloc::Allocator;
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
}

struct AllocatorRegion {
    _file: File,
    _allocator: Allocator,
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

    println!(
        "allocator initialized: memfd_name=core-allocator, file_size={}, min_workers=128, slab_size={}",
        args.allocator_file_size,
        2 * 1024 * 1024
    );

    Ok(())
}
