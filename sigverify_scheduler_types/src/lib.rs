//! Shared types for sigverify -> scheduler communication.
//!
#[repr(C)]
#[derive(Clone, Copy)]
pub struct SigverifySchedulerMessage {
    /// See [`tpu_message_flags`] for details.
    pub flags: u8,
    /// The source address of the transaction.
    /// IPv6-mapped IPv4 addresses: `::ffff:a.b.c.d`
    /// where a.b.c.d is the IPv4 address.
    /// See <https://datatracker.ietf.org/doc/html/rfc4291#section-2.5.5.2>.
    pub src_addr: [u8; 16],

    /// Offset of packet in allocator region.
    pub packet_offset: u64,
    /// Length of packet in allocator region.
    pub packet_length: u16,
    /// Optional slot tag for this packet. `u64::MAX` means unset.
    pub slot: u64,
    /// Optional per-source transaction index. `u64::MAX` means unset.
    pub index: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct CoreSchedulerStatusMessage {
    pub slot: u64,
    pub percent: u8,
    pub leader_status: u8,
}

/// [`SigverifySchedulerMessage::flags`] bit indicating sigverify rejected the
/// transaction's signature. This is only propagated for replay traffic so
/// scheduler can terminate that slot.
pub const SIGVERIFY_FAILED_SIGNATURE: u8 = 1 << 0;
