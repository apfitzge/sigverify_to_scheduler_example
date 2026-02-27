//! Shared types for scheduler <-> worker communication.

pub struct SchedulerToWorkerMessage {
    /// Flags for handling execution differently
    pub flags: u16,
    /// Number of transactions in the batch
    pub num_transactions: u8,
    /// Offset of transaction slice - each element is [`TransactionItem`]
    pub transaction_batch_offset: u64,
}

pub struct TransactionItem {
    /// Transaction offset in allocator
    pub transaction_offset: u64,
    /// Length of transaction
    pub transaction_length: u16,
}

pub struct WorkerToSchdulerMessage {
    /// Number of transactions in the batch
    pub num_transactions: u8,
    /// Offset of transaction slice - each element is [`TransactionItem`]
    pub transaction_batch_offset: u64,
    /// Offset of response slice - each element is [`TransactionResponse`]
    pub responses_offset: u64,
}

pub struct TransactionResponse {}
