use clap::Parser;
use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::Allocator;
use shaq::mpmc::Producer as MpmcProducer;
use serde::Deserialize;
use std::error::Error;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

#[derive(Debug, Parser)]
#[command(name = "ingress")]
struct Args {
    #[arg(long)]
    uds_path: PathBuf,

    #[arg(long)]
    config: Option<PathBuf>,
}

#[derive(Debug, Deserialize, Clone)]
struct IngressRuntimeConfig {
    #[serde(default = "default_cadence_interval_ns")]
    cadence_interval_ns: u64,
    #[serde(default = "default_num_threads")]
    num_threads: usize,
}

fn default_cadence_interval_ns() -> u64 {
    1_000_000
}

fn default_num_threads() -> usize {
    1
}

impl Default for IngressRuntimeConfig {
    fn default() -> Self {
        Self {
            cadence_interval_ns: default_cadence_interval_ns(),
            num_threads: default_num_threads(),
        }
    }
}

fn recv_fds(stream_fd: RawFd) -> Result<Vec<OwnedFd>, Box<dyn Error>> {
    let mut payload = [0u8; 1];
    let mut iov = libc::iovec {
        iov_base: payload.as_mut_ptr().cast(),
        iov_len: payload.len(),
    };

    let control_len = unsafe { libc::CMSG_SPACE((2 * std::mem::size_of::<RawFd>()) as u32) as usize };
    let mut control = vec![0u8; control_len];

    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = (&mut iov as *mut libc::iovec).cast();
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = control.len();

    let received = unsafe { libc::recvmsg(stream_fd, &mut msg, 0) };
    if received < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if received == 0 {
        return Err("UDS closed before fd transfer".into());
    }

    let mut fds = Vec::new();
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                let cmsg_payload_len = ((*cmsg).cmsg_len as usize)
                    .saturating_sub(libc::CMSG_LEN(0) as usize);
                let num_fds = cmsg_payload_len / std::mem::size_of::<RawFd>();
                let data = libc::CMSG_DATA(cmsg).cast::<RawFd>();
                for i in 0..num_fds {
                    let fd = *data.add(i);
                    fds.push(OwnedFd::from_raw_fd(fd));
                }
            }
            cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
        }
    }

    if fds.len() < 2 {
        return Err(format!("expected at least 2 fds, got {}", fds.len()).into());
    }
    fds.truncate(2);
    Ok(fds)
}

fn connect_uds(path: &PathBuf) -> Result<UnixStream, Box<dyn Error>> {
    let start = std::time::Instant::now();
    let timeout = Duration::from_secs(5);
    loop {
        match UnixStream::connect(path) {
            Ok(stream) => return Ok(stream),
            Err(err) => {
                if start.elapsed() >= timeout {
                    return Err(err.into());
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn load_runtime_config(config_path: Option<&PathBuf>) -> Result<IngressRuntimeConfig, Box<dyn Error>> {
    let Some(path) = config_path else {
        return Ok(IngressRuntimeConfig::default());
    };

    let contents = std::fs::read_to_string(path)?;
    let config: IngressRuntimeConfig = toml::from_str(&contents)?;
    if config.num_threads == 0 {
        return Err("num_threads must be greater than zero".into());
    }
    if config.cadence_interval_ns == 0 {
        return Err("cadence_interval_ns must be greater than zero".into());
    }
    Ok(config)
}

fn dup_fd(fd: RawFd) -> Result<OwnedFd, Box<dyn Error>> {
    let duped = unsafe { libc::dup(fd) };
    if duped < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(duped) })
}

fn run_ingress_thread(
    thread_index: usize,
    allocator_fd: OwnedFd,
    queue_fd: OwnedFd,
    cadence_interval_ns: u64,
    sent_messages: Arc<AtomicU64>,
    outstanding_allocations_by_thread: Arc<Vec<AtomicU64>>,
    shutdown_requested: Arc<AtomicBool>,
) -> Result<(), Box<dyn Error>> {
    const PACKET_SIZE: u32 = 4096;
    const BATCH_SIZE: usize = 64;
    let tick = Duration::from_nanos(cadence_interval_ns);

    let allocator_file = File::from(allocator_fd);
    let queue_file = File::from(queue_fd);
    let allocator = Allocator::join(&allocator_file)?;
    let queue = unsafe { MpmcProducer::<IngressSigverifyMessage>::join(&queue_file)? };

    let mut next_tick = Instant::now() + tick;
    let mut fill_value: u8 = 0;
    let mut allocated_ptrs = Vec::with_capacity(BATCH_SIZE);
    let mut messages = Vec::with_capacity(BATCH_SIZE);

    while !shutdown_requested.load(Ordering::Relaxed) {
        allocator.clean_remote_free_lists();
        outstanding_allocations_by_thread[thread_index]
            .store(allocator.outstanding_allocation_bytes() as u64, Ordering::Relaxed);

        while Instant::now() < next_tick {
            std::hint::spin_loop();
        }

        allocated_ptrs.clear();
        messages.clear();
        for _ in 0..BATCH_SIZE {
            let Some(ptr) = allocator.allocate(PACKET_SIZE) else {
                allocator.clean_remote_free_lists();
                break;
            };

            unsafe {
                ptr.as_ptr().write_bytes(fill_value, PACKET_SIZE as usize);
            }
            fill_value = fill_value.wrapping_add(1);
            let offset = unsafe { allocator.offset(ptr) };

            messages.push(IngressSigverifyMessage {
                flags: 0,
                src_addr: [0u8; 16],
                packet_offset: offset as u64,
                packet_length: PACKET_SIZE as u16,
            });
            allocated_ptrs.push(ptr);
        }

        if !messages.is_empty() && !queue.try_write_slice(&messages) {
            for &ptr in &allocated_ptrs {
                unsafe { allocator.free(ptr) };
            }
        } else if !messages.is_empty() {
            sent_messages.fetch_add(messages.len() as u64, Ordering::Relaxed);
        }

        let now = Instant::now();
        if now >= next_tick {
            next_tick = now + tick;
        } else {
            next_tick += tick;
        }
    }
    outstanding_allocations_by_thread[thread_index].store(0, Ordering::Relaxed);

    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let runtime_config = load_runtime_config(args.config.as_ref())?;

    let stream = connect_uds(&args.uds_path)?;
    let fds = recv_fds(stream.as_raw_fd())?;

    let mut fds_iter = fds.into_iter();
    let allocator_fd = fds_iter.next().ok_or("missing allocator fd")?;
    let queue_fd = fds_iter.next().ok_or("missing ingress queue fd")?;

    let shutdown_requested = Arc::new(AtomicBool::new(false));
    let sent_messages = Arc::new(AtomicU64::new(0));
    let outstanding_allocations_by_thread = Arc::new(
        (0..runtime_config.num_threads)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>(),
    );
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&shutdown_requested))?;

    let mut handles: Vec<JoinHandle<Result<(), String>>> =
        Vec::with_capacity(runtime_config.num_threads);
    for thread_index in 0..runtime_config.num_threads {
        let worker_shutdown = Arc::clone(&shutdown_requested);
        let worker_sent_messages = Arc::clone(&sent_messages);
        let worker_outstanding_allocations = Arc::clone(&outstanding_allocations_by_thread);
        let thread_allocator_fd = dup_fd(allocator_fd.as_raw_fd())?;
        let thread_queue_fd = dup_fd(queue_fd.as_raw_fd())?;
        let cadence_interval_ns = runtime_config.cadence_interval_ns;
        handles.push(std::thread::spawn(move || {
            run_ingress_thread(
                thread_index,
                thread_allocator_fd,
                thread_queue_fd,
                cadence_interval_ns,
                worker_sent_messages,
                worker_outstanding_allocations,
                worker_shutdown,
            )
            .map_err(|err| err.to_string())
        }));
    }

    while !shutdown_requested.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_secs(1));
        let per_sec = sent_messages.swap(0, Ordering::Relaxed);
        let outstanding_allocations_bytes: u64 = outstanding_allocations_by_thread
            .iter()
            .map(|v| v.load(Ordering::Relaxed))
            .sum();
        println!(
            "[INGRESS] sent_messages_per_sec={}, outstanding_allocation_bytes={}",
            per_sec, outstanding_allocations_bytes
        );
    }

    for handle in handles {
        let thread_result = handle
            .join()
            .map_err(|_| "ingress worker thread panicked".to_string())?;
        if let Err(err) = thread_result {
            return Err(err.into());
        }
    }
    Ok(())
}
