//! Shared types for scheduler <-> worker communication.

#[repr(C)]
#[derive(Clone, Copy)]
pub struct SchedulerToWorkerMessage {
    /// Flags for handling execution differently
    pub flags: u16,
    /// Source slot for this work item. `u64::MAX` means normal TPU path.
    pub slot: u64,
    /// Number of transactions in the batch
    pub num_transactions: u8,
    /// Offset of transaction slice - each element is [`TransactionItem`]
    pub transaction_batch_offset: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct TransactionItem {
    /// Transaction offset in allocator
    pub transaction_offset: u64,
    /// Length of transaction
    pub transaction_length: u16,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct WorkerToSchdulerMessage {
    /// Source slot for this work item. `u64::MAX` means normal TPU path.
    pub slot: u64,
    /// Number of transactions in the batch
    pub num_transactions: u8,
    /// Offset of transaction slice - each element is [`TransactionItem`]
    pub transaction_batch_offset: u64,
    /// Offset of response slice - each element is [`TransactionResponse`]
    pub responses_offset: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct TransactionResponse {}
