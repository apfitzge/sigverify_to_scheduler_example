use solana_address::Address;
use solana_hash::Hash;
use solana_instruction::{AccountMeta, Instruction};
use solana_keypair::{Keypair, Signer};
use solana_message::{VersionedMessage, v1};
use solana_system_interface::program as system_program;
use solana_transaction::versioned::VersionedTransaction;
use transaction_view::{FROM_OFFSET, SIGNATURE_SIZE, TO_OFFSET, TransactionView};

const COMPUTE_UNIT_LIMIT: u32 = 150;
const PRIORITY_FEE_XOR_MASK: u64 = 0x9E37_79B9_7F4A_7C15;
const PRIORITY_FEE_ROTATE_BITS: u32 = 17;

pub struct TransferTemplate {
    pub serialized_tx: Vec<u8>,
}

pub fn destination_address(counter: u64) -> Address {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&counter.to_le_bytes());
    Address::new_from_array(bytes)
}

pub fn build_transfer_template(
    from_keypair: &Keypair,
    to_address: Address,
    recent_blockhash: &Hash,
) -> Result<TransferTemplate, Box<dyn std::error::Error>> {
    let initial_compute_unit_price = priority_fee_for_counter(0);
    let instruction = build_system_transfer_instruction(from_keypair.pubkey(), to_address, 1);
    let message = v1::Message::try_compile_with_config(
        &from_keypair.pubkey(),
        &[instruction],
        recent_blockhash.clone(),
        v1::TransactionConfig::empty()
            .with_compute_unit_limit(COMPUTE_UNIT_LIMIT)
            .with_priority_fee(initial_compute_unit_price),
    )?;
    let transaction =
        VersionedTransaction::try_new(VersionedMessage::V1(message), &[from_keypair])?;
    let serialized_tx = wincode::serialize(&transaction)?;
    let packet_length = serialized_tx.len();
    if packet_length > u16::MAX as usize {
        return Err("serialized transaction exceeds u16 packet length".into());
    }
    if packet_length < SIGNATURE_SIZE {
        return Err("serialized transaction too small for trailing signature".into());
    }

    let tx_view = TransactionView::from_bytes(&serialized_tx);
    if tx_view.to_pubkey() != to_address.as_array() {
        return Err(format!(
            "to_offset assertion failed: expected key at offset {}",
            TO_OFFSET
        )
        .into());
    }
    if tx_view.from_pubkey() != from_keypair.pubkey().as_array() {
        return Err(format!(
            "from_offset assertion failed: expected key at offset {}",
            FROM_OFFSET
        )
        .into());
    }

    Ok(TransferTemplate { serialized_tx })
}

pub fn build_default_transfer_template() -> Result<TransferTemplate, Box<dyn std::error::Error>> {
    let from_keypair = Keypair::new();
    let recent_blockhash = Hash::new_from_array([7u8; 32]);
    build_transfer_template(&from_keypair, destination_address(0), &recent_blockhash)
}

pub fn priority_fee_for_counter(counter: u64) -> u64 {
    counter.rotate_left(PRIORITY_FEE_ROTATE_BITS) ^ counter ^ PRIORITY_FEE_XOR_MASK
}

fn build_system_transfer_instruction(from: Address, to: Address, lamports: u64) -> Instruction {
    // SystemInstruction::Transfer bincode payload:
    // u32 enum discriminant (2) + u64 lamports (little-endian)
    let mut data = Vec::with_capacity(12);
    data.extend_from_slice(&2u32.to_le_bytes());
    data.extend_from_slice(&lamports.to_le_bytes());

    Instruction {
        program_id: system_program::id(),
        accounts: vec![AccountMeta::new(from, true), AccountMeta::new(to, false)],
        data,
    }
}
