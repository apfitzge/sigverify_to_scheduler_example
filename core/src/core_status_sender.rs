use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::Allocator;
use shaq::mpmc::Producer as MpmcProducer;
use shaq::spsc::{Consumer as SpscConsumer, Producer as SpscProducer};
use sigverify_scheduler_types::CoreSchedulerStatusMessage;
use slot_verification_types::{SLOT_LENGTH, SlotReplayCompleteMessage, SlotVerificationMessage};
use std::cmp;
use std::collections::HashMap;
use std::error::Error;
use std::fs::File;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use transaction_generator::build_default_transfer_template;

const PREPARED_TXS_PER_NON_LEADER_SLOT: usize = 16 * 1024;
const SLOT_DURATION_MS: u128 = 400;
const STATUS_PUSH_MIN_INTERVAL: Duration = Duration::from_millis(20);

struct SenderRuntime {
    status_queue: MpmcProducer<CoreSchedulerStatusMessage>,
    ingress_sigverify_queue: MpmcProducer<IngressSigverifyMessage>,
    slot_verification_queue: SpscProducer<SlotVerificationMessage>,
    allocator: Allocator,
    template_bytes: Vec<u8>,
    prepared_offsets: Vec<usize>,
    prepared_slot: Option<u64>,
}

pub fn spawn_core_scheduler_status_sender(
    core_scheduler_status_queue_fd: RawFd,
    allocator_fd: RawFd,
    ingress_sigverify_queue_fd: RawFd,
    slot_verification_queue_fd: RawFd,
    slot_replay_complete_queue_fd: RawFd,
    shutdown_requested: Arc<AtomicBool>,
) -> Result<JoinHandle<()>, Box<dyn Error>> {
    let status_queue_fd = dup_fd(core_scheduler_status_queue_fd)?;
    let allocator_fd = dup_fd(allocator_fd)?;
    let ingress_sigverify_queue_fd = dup_fd(ingress_sigverify_queue_fd)?;
    let slot_verification_queue_fd = dup_fd(slot_verification_queue_fd)?;
    let slot_replay_complete_queue_fd = dup_fd(slot_replay_complete_queue_fd)?;
    let handle = std::thread::spawn(move || {
        let mut runtime = create_runtime(
            status_queue_fd,
            allocator_fd,
            ingress_sigverify_queue_fd,
            slot_verification_queue_fd,
        );
        let slot_replay_complete_queue_file = File::from(slot_replay_complete_queue_fd);
        let mut slot_replay_complete_queue = unsafe {
            SpscConsumer::<SlotReplayCompleteMessage>::join(&slot_replay_complete_queue_file)
        }
        .expect("core status sender failed to join slot-replay-complete queue");
        let mut slot_send_started_at: HashMap<u64, Instant> = HashMap::new();
        let start = Instant::now();
        let mut last_status_sent_slot: Option<u64> = None;
        let mut last_status_sent_at = Instant::now() - STATUS_PUSH_MIN_INTERVAL;

        while !shutdown_requested.load(Ordering::Relaxed) {
            let status = current_status(start);
            let slot = status.slot;
            let leader_status = status.leader_status;
            let is_leader = leader_status != 0;

            if is_leader {
                reset_prepared(&mut runtime);
            } else if runtime.prepared_slot != Some(slot) {
                reset_prepared(&mut runtime);
                prepare_slot_transactions(&mut runtime, slot);
                if !runtime.prepared_offsets.is_empty()
                    && flush_prepared_to_sigverify(&mut runtime, slot)
                {
                    println!(
                        "[CORE] replay_sent: slot={}, txs={}",
                        slot,
                        runtime.prepared_offsets.len()
                    );
                    publish_slot_length(&mut runtime, slot);
                    slot_send_started_at.insert(slot, Instant::now());
                    runtime.prepared_offsets.clear();
                } else {
                    println!(
                        "[CORE] replay_send_failed: slot={}, prepared_txs={}",
                        slot,
                        runtime.prepared_offsets.len()
                    );
                    reset_prepared(&mut runtime);
                }
            }

            consume_slot_replay_complete(
                &mut slot_replay_complete_queue,
                &mut slot_send_started_at,
            );
            let now = Instant::now();
            let should_send_status = last_status_sent_slot != Some(slot)
                || now.duration_since(last_status_sent_at) >= STATUS_PUSH_MIN_INTERVAL;
            if should_send_status {
                let _ = runtime.status_queue.try_write_slice(&[status]);
                last_status_sent_slot = Some(slot);
                last_status_sent_at = now;
            } else {
                std::hint::spin_loop();
            }
        }

        reset_prepared(&mut runtime);
    });

    Ok(handle)
}

fn consume_slot_replay_complete(
    slot_replay_complete_queue: &mut SpscConsumer<SlotReplayCompleteMessage>,
    slot_send_started_at: &mut HashMap<u64, Instant>,
) {
    slot_replay_complete_queue.sync();
    let mut consumed_any = false;
    while let Some(message_ref) = slot_replay_complete_queue.try_read() {
        let message = *message_ref;
        consumed_any = true;
        let elapsed_ms = slot_send_started_at
            .remove(&message.slot)
            .map(|started| started.elapsed().as_millis())
            .unwrap_or(0);
        println!(
            "[CORE] replay_complete: slot={}, status={}, send_to_complete_ms={}",
            message.slot, message.status, elapsed_ms
        );
    }
    if consumed_any {
        slot_replay_complete_queue.finalize();
    }
}

fn create_runtime(
    status_queue_fd: OwnedFd,
    allocator_fd: OwnedFd,
    ingress_sigverify_queue_fd: OwnedFd,
    slot_verification_queue_fd: OwnedFd,
) -> SenderRuntime {
    let status_queue_file = File::from(status_queue_fd);
    let status_queue =
        unsafe { MpmcProducer::<CoreSchedulerStatusMessage>::join(&status_queue_file) }
            .expect("core status sender failed to join core->scheduler status queue");
    let ingress_sigverify_queue_file = File::from(ingress_sigverify_queue_fd);
    let ingress_sigverify_queue =
        unsafe { MpmcProducer::<IngressSigverifyMessage>::join(&ingress_sigverify_queue_file) }
            .expect("core status sender failed to join ingress->sigverify queue");
    let slot_verification_queue_file = File::from(slot_verification_queue_fd);
    let slot_verification_queue =
        unsafe { SpscProducer::<SlotVerificationMessage>::join(&slot_verification_queue_file) }
            .expect("core status sender failed to join slot-verification queue");
    let allocator_file = File::from(allocator_fd);
    let allocator =
        Allocator::join(&allocator_file).expect("core status sender failed to join allocator");
    let template = build_default_transfer_template()
        .expect("core status sender failed to build default transfer template");

    SenderRuntime {
        status_queue,
        ingress_sigverify_queue,
        slot_verification_queue,
        allocator,
        template_bytes: template.serialized_tx,
        prepared_offsets: Vec::with_capacity(PREPARED_TXS_PER_NON_LEADER_SLOT),
        prepared_slot: None,
    }
}

fn current_status(start: Instant) -> CoreSchedulerStatusMessage {
    let elapsed_ms = start.elapsed().as_millis();
    let slot = (elapsed_ms / SLOT_DURATION_MS) as u64;
    let slot_elapsed_ms = elapsed_ms % SLOT_DURATION_MS;
    let percent = ((slot_elapsed_ms * 100) / SLOT_DURATION_MS) as u8;
    let leader_status = ((slot / 4) % 2) as u8;
    CoreSchedulerStatusMessage {
        slot,
        percent,
        leader_status,
    }
}

fn reset_prepared(runtime: &mut SenderRuntime) {
    for offset in runtime.prepared_offsets.drain(..) {
        unsafe { runtime.allocator.free_offset(offset) };
    }
    runtime.prepared_slot = None;
}

fn prepare_slot_transactions(runtime: &mut SenderRuntime, slot: u64) {
    let packet_length = runtime.template_bytes.len();
    while runtime.prepared_offsets.len() < PREPARED_TXS_PER_NON_LEADER_SLOT {
        runtime.allocator.clean_remote_free_lists();
        let Some(ptr) = runtime.allocator.allocate(packet_length as u32) else {
            break;
        };
        let tx_slice = unsafe {
            let tx_ptr = ptr.as_ptr();
            std::slice::from_raw_parts_mut(tx_ptr, packet_length)
        };
        tx_slice.copy_from_slice(&runtime.template_bytes);
        let offset = unsafe { runtime.allocator.offset(ptr) };
        runtime.prepared_offsets.push(offset);
    }
    runtime.prepared_slot = Some(slot);
}

fn flush_prepared_to_sigverify(runtime: &mut SenderRuntime, slot: u64) -> bool {
    let packet_length = cmp::min(runtime.template_bytes.len(), u16::MAX as usize) as u16;
    let mut messages = Vec::with_capacity(runtime.prepared_offsets.len());
    for (index, offset) in runtime.prepared_offsets.iter().enumerate() {
        messages.push(IngressSigverifyMessage {
            flags: 0,
            src_addr: [0u8; 16],
            packet_offset: *offset as u64,
            packet_length,
            slot,
            index: index as u64,
        });
    }
    runtime.ingress_sigverify_queue.try_write_slice(&messages)
}

fn publish_slot_length(runtime: &mut SenderRuntime, slot: u64) {
    runtime.slot_verification_queue.sync();
    let slot_verification = SlotVerificationMessage {
        slot,
        message_kind: SLOT_LENGTH,
        data: runtime.prepared_offsets.len() as u64,
    };
    if runtime
        .slot_verification_queue
        .try_write(slot_verification)
        .is_ok()
    {
        runtime.slot_verification_queue.commit();
    }
}

fn dup_fd(fd: RawFd) -> Result<OwnedFd, Box<dyn Error>> {
    let duped = unsafe { libc::dup(fd) };
    if duped < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(duped) })
}
