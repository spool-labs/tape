use bytemuck::{Pod, Zeroable, bytes_of};
use tape_crypto::Hash;
use tape_crypto::address::Address;
use tape_crypto::merkle::{hash_leaf, verify_proof};

use crate::erasure::MAX_GROUP_SIZE;
use crate::spooler::GroupIndex;
use crate::types::StorageUnits;

use super::ASSIGNMENT_TREE_HEIGHT;

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Pod, Zeroable)]
pub struct AssignmentGroupPayload {
    /// Group index within the target epoch.
    pub group: GroupIndex,

    /// Node account address of each spool's holder.
    pub members: [Address; MAX_GROUP_SIZE],

    /// Uniform size assigned to every spool in this group.
    pub size: StorageUnits,

    /// Blacklisted size for each assigned spool owner in this group.
    pub blacklisted: [StorageUnits; MAX_GROUP_SIZE],
}

impl AssignmentGroupPayload {
    pub const fn new(
        group: GroupIndex,
        members: [Address; MAX_GROUP_SIZE],
        size: StorageUnits,
        blacklisted: [StorageUnits; MAX_GROUP_SIZE],
    ) -> Self {
        Self {
            group,
            members,
            size,
            blacklisted,
        }
    }

    pub const fn group(&self) -> GroupIndex {
        self.group
    }

    pub fn hash(&self) -> Hash {
        hash_assignment_group_payload(self)
    }
}

/// Leaf hash for an assignment group payload.
pub fn hash_assignment_group_payload(payload: &AssignmentGroupPayload) -> Hash {
    hash_leaf(bytes_of(payload))
}

/// Verify a compact assignment payload against the canonical assignment hash.
pub fn verify_assignment_group_payload(
    root: &Hash,
    payload: &AssignmentGroupPayload,
    proof: &[Hash; ASSIGNMENT_TREE_HEIGHT],
) -> bool {
    verify_proof(
        bytes_of(payload),
        root,
        proof,
        payload.group.0,
        ASSIGNMENT_TREE_HEIGHT,
    )
}

#[cfg(test)]
mod tests {
    use core::mem::size_of;

    use super::*;

    const PAYLOAD_SIZE: usize = 816;

    fn members() -> [Address; MAX_GROUP_SIZE] {
        core::array::from_fn(|position| Address::new([position as u8 + 1; 32]))
    }

    // group 8, members 20 x 32, size 8 and blacklisted 20 x 8, with no padding
    #[test]
    fn payload_size() {
        assert_eq!(size_of::<AssignmentGroupPayload>(), PAYLOAD_SIZE);
    }

    #[test]
    fn payload_hash_deterministic() {
        let payload = AssignmentGroupPayload::new(
            GroupIndex(3),
            members(),
            StorageUnits::mb(100),
            [StorageUnits::zero(); MAX_GROUP_SIZE],
        );

        assert_eq!(payload.hash(), payload.hash());
    }

    #[test]
    fn payload_hash_sensitive_to_input() {
        let payload1 = AssignmentGroupPayload::new(
            GroupIndex(3),
            members(),
            StorageUnits::mb(100),
            [StorageUnits::zero(); MAX_GROUP_SIZE],
        );
        let mut payload2 = payload1;
        payload2.members[0] = Address::new([99; 32]);

        assert_ne!(payload1.hash(), payload2.hash());

        let mut payload3 = payload1;
        payload3.blacklisted[0] = StorageUnits::mb(1);

        assert_ne!(payload1.hash(), payload3.hash());
    }
}
