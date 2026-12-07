use bytemuck::{bytes_of, Pod, Zeroable};
#[cfg(feature = "wincode")]
use wincode_derive::{SchemaRead, SchemaWrite};

use tape_crypto::address::Address;
use tape_crypto::merkle::{hash_leaf, verify_proof};
use tape_crypto::Hash;

use crate::erasure::MAX_GROUP_SIZE;
use crate::spooler::GroupIndex;
use crate::types::network::NetworkAddress;
use crate::types::tls::NetworkTlsPubkey;
use crate::types::StorageUnits;

/// Domain separation tag for the assignment vote hash.
pub const ASSIGNMENT_VOTE_HASH_TAG: &[u8; 8] = b"VOTEHASH";

/// Assignment Merkle tree height. Supports up to 65,536 groups.
pub const ASSIGNMENT_TREE_HEIGHT: usize = 16;

/// A group's entry for one spool: its holder, hot vote authority, and the
/// network address and TLS key that reach the holder.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Pod, Zeroable)]
#[cfg_attr(feature = "wincode", derive(SchemaRead, SchemaWrite))]
pub struct Spool {
    pub node: Address,
    pub vote_authority: Address,
    pub network_address: NetworkAddress,
    pub network_tls: NetworkTlsPubkey,
}

impl Spool {
    pub fn new(
        node: Address,
        vote_authority: Address,
        network_address: NetworkAddress,
        network_tls: NetworkTlsPubkey,
    ) -> Self {
        Spool {
            node,
            vote_authority,
            network_address,
            network_tls,
        }
    }
}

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

    const SPOOL_SIZE: usize = 160;
    const PAYLOAD_SIZE: usize = 816;

    fn members() -> [Address; MAX_GROUP_SIZE] {
        core::array::from_fn(|position| Address::new([position as u8 + 1; 32]))
    }

    // a spool entry is four byte arrays with no padding
    #[test]
    fn spool_size() {
        assert_eq!(size_of::<Spool>(), SPOOL_SIZE);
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
