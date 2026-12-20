use tape_core::types::Tail;
use tape_crypto::address::Address;
use tape_solana::*;

use super::AccountType;
use crate::dynamic::DynamicState;

/// Encoded length of an ML-KEM-768 encapsulation key.
pub const MLKEM768_EK_BYTES: usize = 1184;

/// Encoded length of an X25519 public key.
pub const X25519_PK_BYTES: usize = 32;

/// Encoded length of a hybrid ML-KEM-768 and X25519 reader key.
pub const MLKEM768_X25519_EK_BYTES: usize = MLKEM768_EK_BYTES + X25519_PK_BYTES;

/// Algorithm identifier for ML-KEM-768 reader encapsulation keys.
pub const READER_ALG_MLKEM768: u64 = 1;

/// Algorithm identifier for hybrid ML-KEM-768 and X25519 reader keys.
pub const READER_ALG_MLKEM768_X25519: u64 = 2;

/// On-chain post-quantum encapsulation key registered by a reader.
///
/// The variable-length encapsulation key bytes live in the trailing `[u8]`
/// region sized by `key`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct Reader {
    /// Reader identity that owns this key and signs updates/close.
    pub reader: Address,

    /// Key encapsulation algorithm (also bound into the PDA seed).
    pub alg: u64,

    /// Unix timestamp of the last registration or update.
    pub updated_at: i64,

    /// Trailing reader public key bytes.
    pub key: Tail<u8>,
}

tape_solana::state!(AccountType, Reader);

impl DynamicState for Reader {
    type Entry = u8;

    fn tail(&self) -> &Tail<u8> {
        &self.key
    }

    fn tail_mut(&mut self) -> &mut Tail<u8> {
        &mut self.key
    }
}

/// Return the exact expected key byte length for a supported algorithm.
#[inline(always)]
pub const fn reader_key_len_for_alg(alg: u64) -> Option<usize> {
    match alg {
        READER_ALG_MLKEM768 => Some(MLKEM768_EK_BYTES),
        READER_ALG_MLKEM768_X25519 => Some(MLKEM768_X25519_EK_BYTES),
        _ => None,
    }
}


#[cfg(test)]
mod tests {
    use core::mem::size_of;
    use super::*;

    #[test]
    fn reader_layout_and_discriminator() {
        assert_eq!(AccountType::Reader as u8, 12);
        assert_eq!(size_of::<Reader>(), 64);
        assert_eq!(size_of::<Reader>() % 8, 0);
        assert_eq!(Reader::size_for_capacity(0), 72);
        assert_eq!(Reader::size_for_capacity(MLKEM768_EK_BYTES as u64), 1256);
        assert_eq!(
            Reader::size_for_capacity(MLKEM768_X25519_EK_BYTES as u64),
            72 + 1216
        );

        assert_eq!(reader_key_len_for_alg(0), None);
        assert_eq!(
            reader_key_len_for_alg(READER_ALG_MLKEM768),
            Some(MLKEM768_EK_BYTES)
        );
        assert_eq!(
            reader_key_len_for_alg(READER_ALG_MLKEM768_X25519),
            Some(MLKEM768_X25519_EK_BYTES)
        );
        assert_eq!(reader_key_len_for_alg(3), None);

        let ek = vec![0xAB; MLKEM768_EK_BYTES];
        let reader = Reader {
            reader: Address::new([1u8; 32]),
            alg: READER_ALG_MLKEM768,
            updated_at: 1_900_000_000,
            key: Tail::new(ek.len() as u64, ek.len() as u64),
        };

        let packed = reader.pack_with(&ek);
        assert_eq!(packed.len(), 1256);
        assert_eq!(packed[0], AccountType::Reader as u8);

        let (unpacked, key_bytes) = Reader::read_bytes(&packed).expect("read_bytes");
        assert_eq!(*unpacked, reader);
        assert_eq!(key_bytes, ek.as_slice());

        // Hybrid ML-KEM-768 and X25519 keys pack and unpack cleanly.
        let hybrid_ek = vec![0xBC; MLKEM768_X25519_EK_BYTES];
        let hybrid = Reader {
            reader: Address::new([3u8; 32]),
            alg: READER_ALG_MLKEM768_X25519,
            updated_at: 1_900_000_002,
            key: Tail::new(hybrid_ek.len() as u64, hybrid_ek.len() as u64),
        };
        let packed_hybrid = hybrid.pack_with(&hybrid_ek);
        assert_eq!(packed_hybrid.len(), 72 + MLKEM768_X25519_EK_BYTES);
        let (unpacked_hybrid, hybrid_bytes) =
            Reader::read_bytes(&packed_hybrid).expect("read_bytes hybrid");
        assert_eq!(*unpacked_hybrid, hybrid);
        assert_eq!(hybrid_bytes, hybrid_ek.as_slice());

        // Larger future keys also pack and unpack cleanly.
        let future_ek = vec![0xCD; 1568];
        let future = Reader {
            reader: Address::new([2u8; 32]),
            alg: 3,
            updated_at: 1_900_000_001,
            key: Tail::new(future_ek.len() as u64, future_ek.len() as u64),
        };
        let packed_future = future.pack_with(&future_ek);
        assert_eq!(packed_future.len(), 72 + 1568);
        let (unpacked_future, future_bytes) =
            Reader::read_bytes(&packed_future).expect("read_bytes future");
        assert_eq!(*unpacked_future, future);
        assert_eq!(future_bytes, future_ek.as_slice());
    }
}
