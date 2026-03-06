use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::Allocator;
use shaq::mpmc::Producer as MpmcProducer;
use shaq::spsc::Producer as SpscProducer;
use sigverify_scheduler_types::CoreSchedulerStatusMessage;
use slot_verification_types::{SLOT_LENGTH, SlotVerificationMessage};
use std::error::Error;
use std::fs::File;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use transaction_generator::build_default_transfer_template;

pub fn spawn_core_scheduler_status_sender(
    core_scheduler_status_queue_fd: RawFd,
    allocator_fd: RawFd,
    ingress_sigverify_queue_fd: RawFd,
    slot_verification_queue_fd: RawFd,
    shutdown_requested: Arc<AtomicBool>,
) -> Result<JoinHandle<()>, Box<dyn Error>> {
    const PREPARED_TXS_PER_NON_LEADER_SLOT: usize = 16 * 1024;
    const SLOT_DURATION_MS: u128 = 400;
    const PUSH_INTERVAL: Duration = Duration::from_millis(100);

    let status_queue_fd = dup_fd(core_scheduler_status_queue_fd)?;
    let allocator_fd = dup_fd(allocator_fd)?;
    let ingress_sigverify_queue_fd = dup_fd(ingress_sigverify_queue_fd)?;
    let slot_verification_queue_fd = dup_fd(slot_verification_queue_fd)?;
    let handle = std::thread::spawn(move || {
        let status_queue_file = File::from(status_queue_fd);
        let status_queue =
            unsafe { MpmcProducer::<CoreSchedulerStatusMessage>::join(&status_queue_file) }
                .expect("core status sender failed to join core->scheduler status queue");
        let ingress_sigverify_queue_file = File::from(ingress_sigverify_queue_fd);
        let ingress_sigverify_queue =
            unsafe { MpmcProducer::<IngressSigverifyMessage>::join(&ingress_sigverify_queue_file) }
                .expect("core status sender failed to join ingress->sigverify queue");
        let slot_verification_queue_file = File::from(slot_verification_queue_fd);
        let mut slot_verification_queue =
            unsafe { SpscProducer::<SlotVerificationMessage>::join(&slot_verification_queue_file) }
                .expect("core status sender failed to join slot-verification queue");
        let allocator_file = File::from(allocator_fd);
        let allocator =
            Allocator::join(&allocator_file).expect("core status sender failed to join allocator");
        let template = build_default_transfer_template()
            .expect("core status sender failed to build default transfer template");
        let mut prepared_offsets: Vec<usize> = Vec::with_capacity(PREPARED_TXS_PER_NON_LEADER_SLOT);
        let mut prepared_slot: Option<u64> = None;
        let start = Instant::now();

        while !shutdown_requested.load(Ordering::Relaxed) {
            let elapsed_ms = start.elapsed().as_millis();
            let slot = (elapsed_ms / SLOT_DURATION_MS) as u64;
            let slot_elapsed_ms = elapsed_ms % SLOT_DURATION_MS;
            let percent = ((slot_elapsed_ms * 100) / SLOT_DURATION_MS) as u8;
            let leader_status = ((slot / 4) % 2) as u8;
            let is_leader = leader_status != 0;

            if is_leader {
                if !prepared_offsets.is_empty() {
                    for offset in prepared_offsets.drain(..) {
                        unsafe { allocator.free_offset(offset) };
                    }
                }
                prepared_slot = None;
            } else if prepared_slot != Some(slot) {
                if !prepared_offsets.is_empty() {
                    for offset in prepared_offsets.drain(..) {
                        unsafe { allocator.free_offset(offset) };
                    }
                }

                while prepared_offsets.len() < PREPARED_TXS_PER_NON_LEADER_SLOT {
                    allocator.clean_remote_free_lists();
                    let packet_length = template.serialized_tx.len();
                    let Some(ptr) = allocator.allocate(packet_length as u32) else {
                        break;
                    };
                    let tx_slice = unsafe {
                        let tx_ptr = ptr.as_ptr();
                        std::slice::from_raw_parts_mut(tx_ptr, packet_length)
                    };
                    tx_slice.copy_from_slice(&template.serialized_tx);
                    let offset = unsafe { allocator.offset(ptr) };
                    prepared_offsets.push(offset);
                }
                prepared_slot = Some(slot);
                if !prepared_offsets.is_empty() {
                    let mut messages = Vec::with_capacity(prepared_offsets.len());
                    for (index, offset) in prepared_offsets.iter().enumerate() {
                        messages.push(IngressSigverifyMessage {
                            flags: 0,
                            src_addr: [0u8; 16],
                            packet_offset: *offset as u64,
                            packet_length: template.serialized_tx.len() as u16,
                            slot,
                            index: index as u64,
                        });
                    }

                    if ingress_sigverify_queue.try_write_slice(&messages) {
                        slot_verification_queue.sync();
                        let slot_verification = SlotVerificationMessage {
                            slot,
                            message_kind: SLOT_LENGTH,
                            data: messages.len() as u64,
                        };
                        if slot_verification_queue.try_write(slot_verification).is_ok() {
                            slot_verification_queue.commit();
                        }
                        prepared_offsets.clear();
                    } else {
                        for offset in prepared_offsets.drain(..) {
                            unsafe { allocator.free_offset(offset) };
                        }
                    }
                }
            }

            let message = [CoreSchedulerStatusMessage {
                slot,
                percent,
                leader_status,
            }];
            let _ = status_queue.try_write_slice(&message);

            std::thread::sleep(PUSH_INTERVAL);
        }

        for offset in prepared_offsets {
            unsafe { allocator.free_offset(offset) };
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
