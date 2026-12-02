//! Signed message and vote hash for a standby vote

use bytemuck::{bytes_of, try_from_bytes, Pod, Zeroable};
use tape_crypto::hash::hashv;
use tape_crypto::{Address, Hash};

use crate::types::{EpochNumber, SpoolIndex};

/// Domain separation tag for standby vote signatures
pub const STANDBY_DOMAIN_TAG: &[u8; 8] = b"STANDBY\0";

/// Domain separation tag for standby vote hashes
pub const STANDBY_HASH_TAG: &[u8; 8] = b"STANDBYH";

/// Size of the standby vote message in bytes
///
/// 8 (domain) + 8 (epoch) + 32 (nonce) + 32 (standby) + 8 (spool) = 88 bytes.
pub const STANDBY_MESSAGE_SIZE: usize = 88;

/// Message format for standby vote BLS signatures
#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Pod, Zeroable)]
pub struct StandbyVoteMessage {
    /// Epoch the vote is cast in
    pub epoch: EpochNumber,

    /// Voting epoch's nonce, binding the signature to one specific epoch
    pub nonce: Hash,

    /// Standby node address
    pub standby: Address,

    /// Live spool the standby stands by for
    pub spool: SpoolIndex,
}

impl StandbyVoteMessage {
    /// Create a standby vote message
    pub const fn new(
        epoch: EpochNumber,
        nonce: Hash,
        standby: Address,
        spool: SpoolIndex,
    ) -> Self {
        Self {
            epoch,
            nonce,
            standby,
            spool,
        }
    }

    /// Serialize the message with its domain tag prefix
    pub fn to_bytes(&self) -> [u8; STANDBY_MESSAGE_SIZE] {
        let mut buf = [0u8; STANDBY_MESSAGE_SIZE];
        buf[0..8].copy_from_slice(STANDBY_DOMAIN_TAG);
        buf[8..].copy_from_slice(bytes_of(self));
        buf
    }

    /// Deserialize a standby vote message from its tagged bytes
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != STANDBY_MESSAGE_SIZE {
            return None;
        }

        if &bytes[0..8] != STANDBY_DOMAIN_TAG {
            return None;
        }

        try_from_bytes::<Self>(&bytes[8..]).copied().ok()
    }
}

/// Hash the standby address and live spool into the vote hash
///
/// Each (standby, spool) pair produces its own hash, which seeds its Vote account.
pub fn standby_vote_hash(standby: Address, spool: SpoolIndex) -> Hash {
    hashv(&[STANDBY_HASH_TAG, standby.as_ref(), &spool.pack()])
}

#[cfg(test)]
mod tests {
    use super::*;

    // message serializes to 88 bytes and parses back with every field intact
    #[test]
    fn roundtrip() {
        let epoch = EpochNumber(12345);
        let nonce = Hash([0xAB; 32]);
        let standby = Address::new([0xCD; 32]);
        let spool = SpoolIndex(42);

        let msg = StandbyVoteMessage::new(epoch, nonce, standby, spool);
        let bytes = msg.to_bytes();

        assert_eq!(bytes.len(), STANDBY_MESSAGE_SIZE);

        let recovered = StandbyVoteMessage::from_bytes(&bytes).expect("valid standby message");
        assert_eq!(recovered, msg);
    }

    // domain tag, epoch, nonce, standby and spool occupy fixed offsets
    #[test]
    fn byte_layout() {
        let epoch = EpochNumber(0x0102030405060708);
        let nonce = Hash([0x42; 32]);
        let standby = Address::new([0x99; 32]);
        let spool = SpoolIndex(0x1112131415161718);

        let bytes = StandbyVoteMessage::new(epoch, nonce, standby, spool).to_bytes();

        assert_eq!(&bytes[0..8], b"STANDBY\0");
        assert_eq!(&bytes[8..16], &[0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01]);
        assert_eq!(&bytes[16..48], &[0x42; 32]);
        assert_eq!(&bytes[48..80], &[0x99; 32]);
        assert_eq!(&bytes[80..88], &[0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12, 0x11]);
    }

    // a mismatched domain tag is refused
    #[test]
    fn bad_tag() {
        let mut bytes = [0u8; STANDBY_MESSAGE_SIZE];
        bytes[0..8].copy_from_slice(b"EVICT\0\0\0");

        assert!(StandbyVoteMessage::from_bytes(&bytes).is_none());
    }

    // slices shorter or longer than 88 bytes are refused
    #[test]
    fn wrong_length() {
        assert!(StandbyVoteMessage::from_bytes(&[0u8; STANDBY_MESSAGE_SIZE - 1]).is_none());
        assert!(StandbyVoteMessage::from_bytes(&[0u8; STANDBY_MESSAGE_SIZE + 1]).is_none());
    }

    // the vote hash moves when the standby or the spool changes
    #[test]
    fn vote_hash_inputs() {
        let standby = Address::new([0x11; 32]);
        let other_standby = Address::new([0x22; 32]);
        let spool = SpoolIndex(3);

        let vote_hash = standby_vote_hash(standby, spool);

        assert_eq!(vote_hash, standby_vote_hash(standby, spool));
        assert_ne!(vote_hash, standby_vote_hash(other_standby, spool));
        assert_ne!(vote_hash, standby_vote_hash(standby, SpoolIndex(4)));
    }
}
