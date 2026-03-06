//! Shared types for core-status -> scheduler replay verification communication.

#[repr(C)]
#[derive(Clone, Copy)]
pub struct SlotVerificationMessage {
    pub slot: u64,
    pub message_kind: u8,
    pub data: u64,
}

/// [`SlotVerificationMessage::message_kind`] indicating we pass the slot
/// and the number of transactions in the slot.
///
/// [`SlotVerificationMessage::data`] will have the number of transactions.
pub const SLOT_LENGTH: u8 = 0;

/// [`SlotVerificationMessage::message_kind`] indicating scheduler should stop
/// scheduling queued replay transactions for the slot and only wait for already
/// in-flight work to complete.
pub const SLOT_DUMP: u8 = 1;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct SlotReplayCompleteMessage {
    pub slot: u64,
    pub status: u16,
}
