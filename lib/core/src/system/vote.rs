use bytemuck::bytes_of;
use num_enum::{IntoPrimitive, TryFromPrimitive};
use tape_crypto::hash::hashv;
use tape_crypto::{Address, Hash};

use crate::system::{NodePreferences, ASSIGNMENT_VOTE_HASH_TAG};
use crate::types::{EpochNumber, SpoolIndex};

/// Domain separation tag for standby vote hashes.
pub const STANDBY_HASH_TAG: &[u8; 8] = b"STANDBYH";

/// Domain separation tag for track invalidation vote hashes.
pub const INVALIDATE_HASH_TAG: &[u8; 8] = b"INVALTRK";

/// Domain separation tag for snapshot vote hashes.
pub const SNAPSHOT_VOTE_HASH_TAG: &[u8; 8] = b"SNAPVOTE";

#[repr(u64)]
#[derive(
    Clone,
    Copy,
    Debug,
    Eq,
    PartialEq,
    Hash,
    IntoPrimitive,
    TryFromPrimitive,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "wincode", derive(wincode_derive::SchemaRead, wincode_derive::SchemaWrite))]
pub enum VoteKind {
    Unknown = 0,
    Snapshot = 1,
    Assignment = 2,
    Eviction = 3,
    Standby = 4,
    Invalidate = 5,
}

/// Durable identity for a candidate proposal.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "wincode", derive(wincode_derive::SchemaRead, wincode_derive::SchemaWrite))]
pub struct VoteCandidate {
    pub kind: VoteKind,
    pub voting_epoch: EpochNumber,
    pub target_epoch: EpochNumber,
    pub hash: Hash,
}

/// Hash the assignment root and the settings result into the vote hash.
///
/// An assignment proposal is keyed by the vote hash and the groups sign it,
/// so the root and the settings land in one vote.
pub fn hash_assignment_vote(root: &Hash, settings: &NodePreferences) -> Hash {
    hashv(&[ASSIGNMENT_VOTE_HASH_TAG, root.as_ref(), bytes_of(settings)])
}

/// Hash the snapshot hash and payout root into the snapshot vote hash.
pub fn hash_snapshot_vote(snapshot_hash: Hash, payout_root: Hash) -> Hash {
    hashv(&[
        SNAPSHOT_VOTE_HASH_TAG,
        snapshot_hash.as_ref(),
        payout_root.as_ref(),
    ])
}

/// Encode the target node's address as the eviction vote hash.
pub fn eviction_vote_hash(node: Address) -> Hash {
    Hash(node.to_bytes())
}

/// Recover the target node's address from an eviction vote hash.
pub fn eviction_vote_node(hash: Hash) -> Address {
    Address::new(hash.0)
}

/// Hash the standby address and live spool into the vote hash.
///
/// Each (standby, spool) pair produces its own hash, which seeds its `Proposal` account.
pub fn standby_vote_hash(standby: Address, spool: SpoolIndex) -> Hash {
    hashv(&[STANDBY_HASH_TAG, standby.as_ref(), &spool.pack()])
}

/// Hash a track hash into the invalidation vote hash.
pub fn invalidation_vote_hash(track_hash: Hash) -> Hash {
    hashv(&[INVALIDATE_HASH_TAG, track_hash.as_ref()])
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;

    use crate::types::SOL;

    use super::*;

    #[test]
    fn assignment_vote_hash_inputs() {
        let root = Hash::from([3; 32]);
        let settings = NodePreferences {
            spool_groups: 4,
            ..NodePreferences::zeroed()
        };
        let vote_hash = hash_assignment_vote(&root, &settings);

        assert_eq!(vote_hash, hash_assignment_vote(&root, &settings));
        assert_ne!(vote_hash, root);
        assert_ne!(
            vote_hash,
            hash_assignment_vote(&Hash::from([4; 32]), &settings)
        );

        let other = NodePreferences {
            block_fee: SOL(1_000),
            ..settings
        };
        assert_ne!(vote_hash, hash_assignment_vote(&root, &other));
    }

    #[test]
    fn snapshot_vote_hash_inputs() {
        let snap = Hash::from([1; 32]);
        let payout = Hash::from([2; 32]);
        let h = hash_snapshot_vote(snap, payout);

        assert_eq!(h, hash_snapshot_vote(snap, payout));
        assert_ne!(h, hash_snapshot_vote(Hash::from([9; 32]), payout));
        assert_ne!(h, hash_snapshot_vote(snap, Hash::from([9; 32])));
    }

    #[test]
    fn eviction_and_standby_and_invalidation_hashes() {
        let node = Address::new([0xAA; 32]);
        assert_eq!(eviction_vote_node(eviction_vote_hash(node)), node);

        let s1 = standby_vote_hash(node, SpoolIndex(3));
        assert_eq!(s1, standby_vote_hash(node, SpoolIndex(3)));
        assert_ne!(s1, standby_vote_hash(node, SpoolIndex(4)));

        let t1 = invalidation_vote_hash(Hash::from([0x11; 32]));
        assert_eq!(t1, invalidation_vote_hash(Hash::from([0x11; 32])));
        assert_ne!(t1, invalidation_vote_hash(Hash::from([0x22; 32])));
    }
}
