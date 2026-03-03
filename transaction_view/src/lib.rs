use solana_pubkey::Pubkey;

pub const PUBKEY_SIZE: usize = 32;
pub const FROM_OFFSET: usize = 42;
pub const TO_OFFSET: usize = FROM_OFFSET + PUBKEY_SIZE;
pub const SIGNATURE_SIZE: usize = 64;
pub const PRIORITY_FEE_OFFSET: usize = 138;
pub const COMPUTE_UNIT_LIMIT_OFFSET: usize = PRIORITY_FEE_OFFSET + 8;

pub struct TransactionView {
    first_byte: *const u8,
    len: usize,
}

impl TransactionView {
    pub fn from_bytes(bytes: &[u8]) -> Self {
        Self {
            first_byte: bytes.as_ptr(),
            len: bytes.len(),
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    fn read_array<const N: usize>(&self, offset: usize) -> Option<&[u8; N]> {
        let end = offset.checked_add(N)?;
        if end > self.len {
            return None;
        }
        // Bounds are checked above; pointer is assumed valid for the view lifetime.
        Some(unsafe { &*self.first_byte.add(offset).cast::<[u8; N]>() })
    }

    pub fn from_pubkey(&self) -> Option<&[u8; PUBKEY_SIZE]> {
        self.read_array::<PUBKEY_SIZE>(FROM_OFFSET)
    }

    pub fn to_pubkey(&self) -> Option<&[u8; PUBKEY_SIZE]> {
        self.read_array::<PUBKEY_SIZE>(TO_OFFSET)
    }

    pub fn priority_fee(&self) -> Option<u64> {
        let bytes = self.read_array::<8>(PRIORITY_FEE_OFFSET)?;
        Some(u64::from_le_bytes(*bytes))
    }

    pub fn compute_unit_limit(&self) -> Option<u32> {
        let bytes = self.read_array::<4>(COMPUTE_UNIT_LIMIT_OFFSET)?;
        Some(u32::from_le_bytes(*bytes))
    }

    pub fn write_locks(&self) -> impl Iterator<Item = &Pubkey> + Clone + '_ {
        debug_assert!(self.len >= TO_OFFSET + PUBKEY_SIZE);
        let first_byte = self.first_byte;
        (0..2).map(move |idx| {
            // SAFETY: callers use this only for transactions that match the expected
            // fixed layout where FROM/TO pubkeys are at constant offsets.
            unsafe {
                first_byte
                    .byte_add(FROM_OFFSET)
                    .byte_add(PUBKEY_SIZE * idx)
                    .cast::<Pubkey>()
                    .as_ref()
                    .unwrap_unchecked()
            }
        })
    }

    pub fn signature_offset(&self) -> Option<usize> {
        self.len.checked_sub(SIGNATURE_SIZE)
    }

    pub fn message_bytes(&self) -> Option<&[u8]> {
        let signature_offset = self.signature_offset()?;
        // Length is checked above; pointer is assumed valid for the view lifetime.
        Some(unsafe { std::slice::from_raw_parts(self.first_byte, signature_offset) })
    }

    pub fn signature(&self) -> Option<&[u8; SIGNATURE_SIZE]> {
        let signature_offset = self.signature_offset()?;
        self.read_array::<SIGNATURE_SIZE>(signature_offset)
    }
}

pub struct TransactionViewMut {
    first_byte: *mut u8,
    len: usize,
}

impl TransactionViewMut {
    pub fn from_bytes(bytes: &mut [u8]) -> Self {
        Self {
            first_byte: bytes.as_mut_ptr(),
            len: bytes.len(),
        }
    }

    pub fn as_view(&self) -> TransactionView {
        TransactionView {
            first_byte: self.first_byte.cast_const(),
            len: self.len,
        }
    }

    fn write_array<const N: usize>(&mut self, offset: usize, value: &[u8; N]) -> bool {
        let end = match offset.checked_add(N) {
            Some(end) => end,
            None => return false,
        };
        if end > self.len {
            return false;
        }
        // Bounds are checked above; pointer is assumed valid for the view lifetime.
        unsafe {
            self.first_byte
                .add(offset)
                .cast::<[u8; N]>()
                .write_unaligned(*value);
        }
        true
    }

    unsafe fn write_array_unchecked<const N: usize>(&mut self, offset: usize, value: &[u8; N]) {
        unsafe {
            self.first_byte
                .add(offset)
                .cast::<[u8; N]>()
                .write_unaligned(*value);
        }
    }

    pub fn set_from_pubkey(&mut self, pubkey: &[u8; PUBKEY_SIZE]) -> bool {
        self.write_array::<PUBKEY_SIZE>(FROM_OFFSET, pubkey)
    }

    pub unsafe fn set_from_pubkey_unchecked(&mut self, pubkey: &[u8; PUBKEY_SIZE]) {
        unsafe { self.write_array_unchecked::<PUBKEY_SIZE>(FROM_OFFSET, pubkey) };
    }

    pub fn set_to_pubkey(&mut self, pubkey: &[u8; PUBKEY_SIZE]) -> bool {
        self.write_array::<PUBKEY_SIZE>(TO_OFFSET, pubkey)
    }

    pub unsafe fn set_to_pubkey_unchecked(&mut self, pubkey: &[u8; PUBKEY_SIZE]) {
        unsafe { self.write_array_unchecked::<PUBKEY_SIZE>(TO_OFFSET, pubkey) };
    }

    pub fn set_priority_fee(&mut self, priority_fee: u64) -> bool {
        self.write_array::<8>(PRIORITY_FEE_OFFSET, &priority_fee.to_le_bytes())
    }

    pub unsafe fn set_priority_fee_unchecked(&mut self, priority_fee: u64) {
        unsafe { self.write_array_unchecked::<8>(PRIORITY_FEE_OFFSET, &priority_fee.to_le_bytes()) };
    }

    pub fn message_bytes(&self) -> Option<&[u8]> {
        let signature_offset = self.len.checked_sub(SIGNATURE_SIZE)?;
        // Length is checked above; pointer is assumed valid for the view lifetime.
        Some(unsafe { std::slice::from_raw_parts(self.first_byte.cast_const(), signature_offset) })
    }

    pub unsafe fn message_bytes_unchecked(&self) -> &[u8] {
        let signature_offset = self.len - SIGNATURE_SIZE;
        unsafe { std::slice::from_raw_parts(self.first_byte.cast_const(), signature_offset) }
    }

    pub fn set_signature(&mut self, signature: &[u8; SIGNATURE_SIZE]) -> bool {
        let signature_offset = match self.as_view().signature_offset() {
            Some(offset) => offset,
            None => return false,
        };
        self.write_array::<SIGNATURE_SIZE>(signature_offset, signature)
    }

    pub unsafe fn set_signature_unchecked(&mut self, signature: &[u8; SIGNATURE_SIZE]) {
        let signature_offset = self.len - SIGNATURE_SIZE;
        unsafe { self.write_array_unchecked::<SIGNATURE_SIZE>(signature_offset, signature) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_address::Address;
    use solana_hash::Hash;
    use solana_instruction::{AccountMeta, Instruction};
    use solana_keypair::{Keypair, Signer};
    use solana_message::{VersionedMessage, v1};
    use solana_system_interface::program as system_program;
    use solana_transaction::versioned::VersionedTransaction;
    use std::error::Error;

    const COMPUTE_UNIT_LIMIT: u32 = 150;
    const PRIORITY_FEE_XOR_MASK: u64 = 0x9E37_79B9_7F4A_7C15;
    const PRIORITY_FEE_ROTATE_BITS: u32 = 17;

    #[test]
    fn transfer_template_offsets_are_correct() -> Result<(), Box<dyn Error>> {
        let from = Keypair::new();
        let to = destination_address(42);
        let recent_blockhash = Hash::new_from_array([9u8; 32]);
        let tx_bytes = build_transfer_template(&from, to, &recent_blockhash)?;
        let tx_view = TransactionView::from_bytes(&tx_bytes);

        assert!(tx_view.len() > SIGNATURE_SIZE);
        assert_eq!(tx_view.to_pubkey(), Some(to.as_array()));
        assert_eq!(tx_view.from_pubkey(), Some(from.pubkey().as_array()));
        assert_eq!(tx_view.priority_fee(), Some(priority_fee_for_counter(0)));
        assert_eq!(tx_view.compute_unit_limit(), Some(COMPUTE_UNIT_LIMIT));

        let message_bytes = tx_view
            .message_bytes()
            .expect("message bytes should exclude trailing signature");
        let expected_signature = from.sign_message(message_bytes);
        let expected_signature_bytes: &[u8; SIGNATURE_SIZE] = expected_signature
            .as_ref()
            .try_into()
            .expect("ed25519 signatures should always be 64 bytes");
        assert_eq!(
            tx_view.signature(),
            Some(expected_signature_bytes),
            "trailing 64 bytes should be the message signature"
        );

        Ok(())
    }

    fn destination_address(counter: u64) -> Address {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&counter.to_le_bytes());
        Address::new_from_array(bytes)
    }

    fn priority_fee_for_counter(counter: u64) -> u64 {
        counter.rotate_left(PRIORITY_FEE_ROTATE_BITS) ^ counter ^ PRIORITY_FEE_XOR_MASK
    }

    fn build_system_transfer_instruction(from: Address, to: Address, lamports: u64) -> Instruction {
        let mut data = Vec::with_capacity(12);
        data.extend_from_slice(&2u32.to_le_bytes());
        data.extend_from_slice(&lamports.to_le_bytes());

        Instruction {
            program_id: system_program::id(),
            accounts: vec![AccountMeta::new(from, true), AccountMeta::new(to, false)],
            data,
        }
    }

    fn build_transfer_template(
        from_keypair: &Keypair,
        to_address: Address,
        recent_blockhash: &Hash,
    ) -> Result<Vec<u8>, Box<dyn Error>> {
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

        if serialized_tx.len() < SIGNATURE_SIZE {
            return Err("serialized transaction too small for trailing signature".into());
        }
        Ok(serialized_tx)
    }
}
