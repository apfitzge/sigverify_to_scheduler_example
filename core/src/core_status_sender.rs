use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::Allocator;
use shaq::mpmc::Producer as MpmcProducer;
use shaq::spsc::{Consumer as SpscConsumer, Producer as SpscProducer};
use sigverify_scheduler_types::CoreSchedulerStatusMessage;
use slot_verification_types::{
    SLOT_DUMP, SLOT_LENGTH, SlotReplayCompleteMessage, SlotVerificationMessage,
};
use std::cmp::min;
use std::collections::BTreeMap;
use std::error::Error;
use std::fs::File;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use transaction_generator::build_default_transfer_template;

const PREPARED_TXS_PER_NON_LEADER_SLOT: usize = 16 * 1024;
const REPLAY_SEND_CHUNK_SIZE: usize = 256;
const SLOT_DURATION_MS: u128 = 400;
const STATUS_PUSH_MIN_INTERVAL: Duration = Duration::from_millis(20);
const SLOT_DUMP_INTERVAL: u64 = 16;
const REPLAY_INVALID_SIGNATURE_INTERVAL: u64 = 8;
const REPLAY_INVALID_SIGNATURE_TX_INDEX: u64 = 8_192 - 1;

#[derive(Default)]
pub struct CoreStatusRecoveryState {
    pub next_slot: u64,
    pub inflight_slots: BTreeMap<u64, SlotReplayState>,
}

#[derive(Clone, Copy)]
pub struct SlotReplayState {
    pub num_transactions: u64,
    pub sent_this_generation: bool,
}

impl Default for SlotReplayState {
    fn default() -> Self {
        Self {
            num_transactions: PREPARED_TXS_PER_NON_LEADER_SLOT as u64,
            sent_this_generation: false,
        }
    }
}

struct SenderRuntime {
    status_queue: MpmcProducer<CoreSchedulerStatusMessage>,
    replay_sigverify_queue: MpmcProducer<IngressSigverifyMessage>,
    slot_verification_queue: SpscProducer<SlotVerificationMessage>,
    allocator: Allocator,
    template_bytes: Vec<u8>,
    recovery: CoreStatusRecoveryState,
}

pub fn spawn_core_scheduler_status_sender(
    core_scheduler_status_queue_fd: RawFd,
    allocator_fd: RawFd,
    replay_sigverify_queue_fd: RawFd,
    slot_verification_queue_fd: RawFd,
    slot_replay_complete_queue_fd: RawFd,
    recovery: CoreStatusRecoveryState,
    shutdown_requested: Arc<AtomicBool>,
) -> Result<JoinHandle<CoreStatusRecoveryState>, Box<dyn Error>> {
    let status_queue_fd = dup_fd(core_scheduler_status_queue_fd)?;
    let allocator_fd = dup_fd(allocator_fd)?;
    let replay_sigverify_queue_fd = dup_fd(replay_sigverify_queue_fd)?;
    let slot_verification_queue_fd = dup_fd(slot_verification_queue_fd)?;
    let slot_replay_complete_queue_fd = dup_fd(slot_replay_complete_queue_fd)?;

    let handle = std::thread::spawn(move || {
        let mut runtime = create_runtime(
            status_queue_fd,
            allocator_fd,
            replay_sigverify_queue_fd,
            slot_verification_queue_fd,
            recovery,
        );
        let slot_replay_complete_queue_file = File::from(slot_replay_complete_queue_fd);
        let mut slot_replay_complete_queue = unsafe {
            SpscConsumer::<SlotReplayCompleteMessage>::join(&slot_replay_complete_queue_file)
        }
        .expect("core status sender failed to join slot-replay-complete queue");

        let mut slot_send_started_at: BTreeMap<u64, Instant> = BTreeMap::new();
        let mut slot_start = Instant::now();
        let mut current_slot = runtime.recovery.next_slot;
        let mut last_enqueued_slot: Option<u64> = None;
        for slot_state in runtime.recovery.inflight_slots.values_mut() {
            slot_state.sent_this_generation = false;
        }

        let mut last_status_sent_slot: Option<u64> = None;
        let mut last_status_sent_at = Instant::now() - STATUS_PUSH_MIN_INTERVAL;

        while !shutdown_requested.load(Ordering::Relaxed) {
            let now = Instant::now();
            while now.duration_since(slot_start).as_millis() >= SLOT_DURATION_MS {
                current_slot = current_slot.wrapping_add(1);
                slot_start += Duration::from_millis(SLOT_DURATION_MS as u64);
            }
            runtime.recovery.next_slot = current_slot;

            let elapsed_in_slot_ms = now.duration_since(slot_start).as_millis();
            let percent = ((elapsed_in_slot_ms * 100) / SLOT_DURATION_MS) as u8;
            let leader_status = ((current_slot / 4) % 2) as u8;
            let is_leader = leader_status != 0;

            if last_enqueued_slot != Some(current_slot) {
                if !is_leader {
                    runtime
                        .recovery
                        .inflight_slots
                        .entry(current_slot)
                        .or_default();
                }
                last_enqueued_slot = Some(current_slot);
            }

            try_send_unsent_inflight_slots(&mut runtime, &mut slot_send_started_at);
            consume_slot_replay_complete(
                &mut runtime,
                &mut slot_replay_complete_queue,
                &mut slot_send_started_at,
            );

            let status = CoreSchedulerStatusMessage {
                slot: current_slot,
                percent,
                leader_status,
            };
            let should_send_status = last_status_sent_slot != Some(current_slot)
                || now.duration_since(last_status_sent_at) >= STATUS_PUSH_MIN_INTERVAL;
            if should_send_status {
                let _ = runtime.status_queue.try_write_slice(&[status]);
                last_status_sent_slot = Some(current_slot);
                last_status_sent_at = now;
            } else {
                std::hint::spin_loop();
            }
        }

        runtime.recovery
    });

    Ok(handle)
}

fn create_runtime(
    status_queue_fd: OwnedFd,
    allocator_fd: OwnedFd,
    replay_sigverify_queue_fd: OwnedFd,
    slot_verification_queue_fd: OwnedFd,
    recovery: CoreStatusRecoveryState,
) -> SenderRuntime {
    let status_queue_file = File::from(status_queue_fd);
    let status_queue =
        unsafe { MpmcProducer::<CoreSchedulerStatusMessage>::join(&status_queue_file) }
            .expect("core status sender failed to join core->scheduler status queue");

    let replay_sigverify_queue_file = File::from(replay_sigverify_queue_fd);
    let replay_sigverify_queue =
        unsafe { MpmcProducer::<IngressSigverifyMessage>::join(&replay_sigverify_queue_file) }
            .expect("core status sender failed to join replay->sigverify queue");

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
        replay_sigverify_queue,
        slot_verification_queue,
        allocator,
        template_bytes: template.serialized_tx,
        recovery,
    }
}

fn try_send_unsent_inflight_slots(
    runtime: &mut SenderRuntime,
    slot_send_started_at: &mut BTreeMap<u64, Instant>,
) {
    let unsent_slots: Vec<u64> = runtime
        .recovery
        .inflight_slots
        .iter()
        .filter_map(|(slot, state)| (!state.sent_this_generation).then_some(*slot))
        .collect();

    for slot in unsent_slots {
        let tx_count = runtime
            .recovery
            .inflight_slots
            .get(&slot)
            .map(|s| s.num_transactions)
            .unwrap_or(0);
        if tx_count == 0 {
            continue;
        }

        if try_send_slot_to_sigverify(runtime, slot, tx_count) {
            if let Some(state) = runtime.recovery.inflight_slots.get_mut(&slot) {
                state.sent_this_generation = true;
            }
            println!("[CORE] replay_sent: slot={}, txs={}", slot, tx_count);
            publish_slot_length(runtime, slot, tx_count);
            if slot % SLOT_DUMP_INTERVAL == 0 {
                publish_slot_dump(runtime, slot);
            }
            slot_send_started_at.insert(slot, Instant::now());
        } else {
            println!("[CORE] replay_send_failed: slot={}, txs={}", slot, tx_count);
            break;
        }
    }
}

fn try_send_slot_to_sigverify(runtime: &mut SenderRuntime, slot: u64, tx_count: u64) -> bool {
    let packet_length = runtime.template_bytes.len();
    let packet_length_u16 = min(packet_length, u16::MAX as usize) as u16;
    let mut base_index = 0u64;

    while base_index < tx_count {
        let chunk_len = min((tx_count - base_index) as usize, REPLAY_SEND_CHUNK_SIZE);
        let mut chunk_offsets: Vec<usize> = Vec::with_capacity(chunk_len);
        let mut chunk_messages: Vec<IngressSigverifyMessage> = Vec::with_capacity(chunk_len);

        for i in 0..chunk_len {
            let index = base_index + i as u64;
            runtime.allocator.clean_remote_free_lists();
            let Some(ptr) = runtime.allocator.allocate(packet_length as u32) else {
                for offset in chunk_offsets {
                    unsafe { runtime.allocator.free_offset(offset) };
                }
                return false;
            };

            let tx_slice = unsafe {
                let tx_ptr = ptr.as_ptr();
                std::slice::from_raw_parts_mut(tx_ptr, packet_length)
            };
            tx_slice.copy_from_slice(&runtime.template_bytes);
            maybe_corrupt_replay_signature(slot, index, tx_slice);
            let offset = unsafe { runtime.allocator.offset(ptr) };
            chunk_offsets.push(offset);
            chunk_messages.push(IngressSigverifyMessage {
                flags: 0,
                src_addr: [0u8; 16],
                packet_offset: offset as u64,
                packet_length: packet_length_u16,
                slot,
                index,
            });
        }

        if !runtime
            .replay_sigverify_queue
            .try_write_slice(&chunk_messages)
        {
            for offset in chunk_offsets {
                unsafe { runtime.allocator.free_offset(offset) };
            }
            return false;
        }

        base_index += chunk_len as u64;
    }

    true
}

fn publish_slot_length(runtime: &mut SenderRuntime, slot: u64, tx_count: u64) {
    publish_slot_verification_message(runtime, slot, SLOT_LENGTH, tx_count);
}

fn publish_slot_dump(runtime: &mut SenderRuntime, slot: u64) {
    println!("[CORE] replay_dump_requested: slot={}", slot);
    publish_slot_verification_message(runtime, slot, SLOT_DUMP, 0);
}

fn publish_slot_verification_message(
    runtime: &mut SenderRuntime,
    slot: u64,
    message_kind: u8,
    data: u64,
) {
    runtime.slot_verification_queue.sync();
    let slot_verification = SlotVerificationMessage {
        slot,
        message_kind,
        data,
    };
    if runtime
        .slot_verification_queue
        .try_write(slot_verification)
        .is_ok()
    {
        runtime.slot_verification_queue.commit();
    }
}

fn maybe_corrupt_replay_signature(slot: u64, index: u64, tx_bytes: &mut [u8]) {
    if slot % REPLAY_INVALID_SIGNATURE_INTERVAL != 0 || index != REPLAY_INVALID_SIGNATURE_TX_INDEX {
        return;
    }
    // Solana wire format for one-signature tx starts with compact-u16 sig count
    // byte, followed by 64 signature bytes.
    if tx_bytes.len() < 65 {
        return;
    }
    tx_bytes[1..65].fill(0);
    println!(
        "[CORE] replay_injected_invalid_signature: slot={}, index={}",
        slot, index
    );
}

fn consume_slot_replay_complete(
    runtime: &mut SenderRuntime,
    slot_replay_complete_queue: &mut SpscConsumer<SlotReplayCompleteMessage>,
    slot_send_started_at: &mut BTreeMap<u64, Instant>,
) {
    slot_replay_complete_queue.sync();
    let mut consumed_any = false;
    while let Some(message_ref) = slot_replay_complete_queue.try_read() {
        let message = *message_ref;
        consumed_any = true;
        runtime.recovery.inflight_slots.remove(&message.slot);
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

fn dup_fd(fd: RawFd) -> Result<OwnedFd, Box<dyn Error>> {
    let duped = unsafe { libc::dup(fd) };
    if duped < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(duped) })
}
