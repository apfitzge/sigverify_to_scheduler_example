use crate::process::apply_current_thread_affinity_mask;
use scheduler_worker_types::{SchedulerToWorkerMessage, WorkerToSchdulerMessage};
use shaq::spsc::{Consumer as SpscConsumer, Producer as SpscProducer};
use std::error::Error;
use std::fs::File;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Instant;

pub fn spawn_internal_workers(
    num_workers: usize,
    scheduler_to_worker_queue_fds: &[RawFd],
    worker_to_scheduler_queue_fds: &[RawFd],
    worker_core_affinity_mask: Option<&str>,
    worker_delay_ns: u64,
    shutdown_requested: Arc<AtomicBool>,
) -> Result<Vec<JoinHandle<()>>, Box<dyn Error>> {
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
            let mut scheduler_to_worker = unsafe {
                SpscConsumer::<SchedulerToWorkerMessage>::join(&scheduler_to_worker_file)
            }
            .expect("internal worker failed to join scheduler_to_worker queue");
            let mut worker_to_scheduler =
                unsafe { SpscProducer::<WorkerToSchdulerMessage>::join(&worker_to_scheduler_file) }
                    .expect("internal worker failed to join worker_to_scheduler queue");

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
                        slot: message.slot,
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
        });

        workers.push(handle);
    }

    Ok(workers)
}

fn dup_fd(fd: RawFd) -> Result<OwnedFd, Box<dyn Error>> {
    let duped = unsafe { libc::dup(fd) };
    if duped < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(duped) })
}
