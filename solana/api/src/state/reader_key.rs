use tape_solana::*;
use tape_crypto::address::Address;

use super::AccountType;

/// Encoded byte length of an ML-KEM-768 encapsulation key (FIPS 203).
pub const MLKEM768_EK_BYTES: usize = 1184;

/// Algorithm identifier for ML-KEM-768 reader encapsulation keys.
pub const READER_KEY_ALG_MLKEM768: u64 = 1;

/// On-chain post-quantum encapsulation key registered by a reader.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct ReaderKey {
    /// Reader identity that owns this key and signs updates/close.
    pub reader: Address,

    /// Account that paid rent for this PDA and receives the refund on close.
    pub rent_payer: Address,

    /// Key encapsulation algorithm (`READER_KEY_ALG_MLKEM768 = 1`).
    pub alg: u64,

    /// Unix timestamp of the last registration or update.
    pub updated_at: i64,

    /// ML-KEM-768 encapsulation key bytes (1,184 B = 37 * 32 B, 8-byte aligned).
    pub ml_kem_ek: [u8; MLKEM768_EK_BYTES],
}

tape_solana::state!(AccountType, ReaderKey);

#[cfg(test)]
mod tests {
    use core::mem::size_of;
    use super::*;

    #[test]
    fn reader_key_layout_and_discriminator() {
        assert_eq!(AccountType::ReaderKey as u8, 12);
        assert_eq!(size_of::<ReaderKey>(), 1264);
        assert_eq!(ReaderKey::get_size(), 1272);
        assert_eq!(size_of::<ReaderKey>() % 8, 0);

        let reader_key = ReaderKey {
            reader: Address::new([1u8; 32]),
            rent_payer: Address::new([2u8; 32]),
            alg: READER_KEY_ALG_MLKEM768,
            updated_at: 1_900_000_000,
            ml_kem_ek: [0xAB; MLKEM768_EK_BYTES],
        };

        let packed = reader_key.pack();
        assert_eq!(packed.len(), 1272);
        assert_eq!(packed[0], AccountType::ReaderKey as u8);

        let unpacked = ReaderKey::unpack_with_discriminator(&packed).expect("unpack");
        assert_eq!(*unpacked, reader_key);
    }
}
