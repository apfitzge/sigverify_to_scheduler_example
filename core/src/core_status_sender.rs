use shaq::mpmc::Producer as MpmcProducer;
use sigverify_scheduler_types::CoreSchedulerStatusMessage;
use std::error::Error;
use std::fs::File;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub fn spawn_core_scheduler_status_sender(
    core_scheduler_status_queue_fd: RawFd,
    shutdown_requested: Arc<AtomicBool>,
) -> Result<JoinHandle<()>, Box<dyn Error>> {
    const SLOT_DURATION_MS: u128 = 400;
    const PUSH_INTERVAL: Duration = Duration::from_millis(100);

    let queue_fd = dup_fd(core_scheduler_status_queue_fd)?;
    let handle = std::thread::spawn(move || {
        let queue_file = File::from(queue_fd);
        let queue = unsafe { MpmcProducer::<CoreSchedulerStatusMessage>::join(&queue_file) }
            .expect("core status sender failed to join core->scheduler status queue");
        let start = Instant::now();

        while !shutdown_requested.load(Ordering::Relaxed) {
            let elapsed_ms = start.elapsed().as_millis();
            let slot = (elapsed_ms / SLOT_DURATION_MS) as u64;
            let slot_elapsed_ms = elapsed_ms % SLOT_DURATION_MS;
            let percent = ((slot_elapsed_ms * 100) / SLOT_DURATION_MS) as u8;
            let leader_status = ((slot / 4) % 2) as u8;

            let message = [CoreSchedulerStatusMessage {
                slot,
                percent,
                leader_status,
            }];
            let _ = queue.try_write_slice(&message);

            std::thread::sleep(PUSH_INTERVAL);
        }
    });

    Ok(handle)
}

fn dup_fd(fd: RawFd) -> Result<OwnedFd, Box<dyn Error>> {
    let duped = unsafe { libc::dup(fd) };
    if duped < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(duped) })
}
