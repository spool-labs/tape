use bytemuck::{Pod, Zeroable, bytes_of, try_from_bytes};
use tape_crypto::Hash;
use tape_crypto::hash::hashv;

use crate::system::NodePreferences;
use crate::types::EpochNumber;

use super::{
    ASSIGNMENT_VOTE_DOMAIN_TAG, ASSIGNMENT_VOTE_FORMAT_VERSION, ASSIGNMENT_VOTE_HASH_TAG,
    ASSIGNMENT_VOTE_MESSAGE_SIZE,
};

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Pod, Zeroable)]
pub struct AssignmentVoteMessage {
    /// The epoch the assignment is for (next epoch from the signer's perspective).
    pub epoch: EpochNumber,

    /// Epoch nonce recorded by `commit_epoch`.
    pub nonce: Hash,

    /// Hash over the assignment root and the settings result.
    pub vote_hash: Hash,

    /// Signed message format version.
    pub format_version: u64,
}

impl AssignmentVoteMessage {
    pub const fn new(epoch: EpochNumber, nonce: Hash, vote_hash: Hash) -> Self {
        Self {
            epoch,
            nonce,
            vote_hash,
            format_version: ASSIGNMENT_VOTE_FORMAT_VERSION,
        }
    }

    pub fn to_bytes(&self) -> [u8; ASSIGNMENT_VOTE_MESSAGE_SIZE] {
        let mut buf = [0u8; ASSIGNMENT_VOTE_MESSAGE_SIZE];
        buf[0..8].copy_from_slice(ASSIGNMENT_VOTE_DOMAIN_TAG);
        buf[8..].copy_from_slice(bytes_of(self));
        buf
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != ASSIGNMENT_VOTE_MESSAGE_SIZE {
            return None;
        }
        if &bytes[0..8] != ASSIGNMENT_VOTE_DOMAIN_TAG {
            return None;
        }
        try_from_bytes::<Self>(&bytes[8..]).copied().ok()
    }
}

/// Hash the assignment root and the settings result into the vote hash.
///
/// An assignment proposal is keyed by the vote hash and the groups sign it,
/// so the root and the settings land in one vote.
pub fn hash_assignment_vote(root: &Hash, settings: &NodePreferences) -> Hash {
    hashv(&[ASSIGNMENT_VOTE_HASH_TAG, root.as_ref(), bytes_of(settings)])
}

#[cfg(test)]
mod tests {
    use super::*;

    const VOTE_HASH: &str = "B6V8grA83p3CDvKrDA8XLKTTQhtCUw2PVHofhkvVtNQH";

    #[test]
    fn roundtrip() {
        let msg =
            AssignmentVoteMessage::new(EpochNumber(42), Hash::from([7; 32]), Hash::from([9; 32]));
        let bytes = msg.to_bytes();
        let recovered = AssignmentVoteMessage::from_bytes(&bytes).expect("roundtrip");
        assert_eq!(recovered, msg);
    }

    // the vote hash moves with the root and with any one setting
    #[test]
    fn vote_hash_inputs() {
        let root = Hash::from([3; 32]);
        let settings = NodePreferences { spool_groups: 4, ..NodePreferences::zeroed() };
        let vote_hash = hash_assignment_vote(&root, &settings);

        assert_eq!(vote_hash, hash_assignment_vote(&root, &settings));
        assert_ne!(vote_hash, root);
        assert_ne!(vote_hash, hash_assignment_vote(&Hash::from([4; 32]), &settings));

        let other = NodePreferences { challenge_cadence: 1, ..settings };
        assert_ne!(vote_hash, hash_assignment_vote(&root, &other));
    }

    // the vote hash is pinned, since every node and the program must agree on it
    #[test]
    fn vote_hash_pinned() {
        let root = Hash::from([3; 32]);
        let settings = NodePreferences { spool_groups: 4, ..NodePreferences::zeroed() };

        let vote_hash = hash_assignment_vote(&root, &settings);

        assert_eq!(vote_hash.to_string(), VOTE_HASH);
    }
}
