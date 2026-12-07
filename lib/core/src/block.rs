use bytemuck::Zeroable;
use tape_crypto::address::Address;
use tape_crypto::hash::{hashv, Hash};
use tape_crypto::merkle::{verify_proof_hash, MAX_MERKLE_TREE_HEIGHT};

use crate::types::{Coin, SOL};

/// Default target number of coded tracks per group in a certification block.
pub const DEFAULT_BLOCK_SIZE: u64 = 100;

/// Maximum target number of coded tracks per group in a certification block.
pub const MAX_BLOCK_SIZE: u64 = 2_048;

/// Maximum number of coded tracks for a single group in one certification block.
pub const MAX_GROUP_BLOCK_TRACKS: usize = 4_096;

/// Maximum bitmap size in bytes (`MAX_GROUP_BLOCK_TRACKS / 8`).
pub const MAX_BLOCK_BITMAP_BYTES: usize = 512;

/// Default upload window in slots before a block freezes.
pub const DEFAULT_UPLOAD_WINDOW: u64 = 600;

/// Maximum upload window in slots before a block freezes.
pub const MAX_UPLOAD_WINDOW: u64 = 3_600;

/// Default grace period (in slots after `AdvanceEpoch`) for previous-epoch block close-out.
pub const DEFAULT_CLOSE_GRACE_SLOTS: u64 = 30;

/// Localnet grace period (in slots after `AdvanceEpoch`) for previous-epoch block close-out.
pub const LOCALNET_CLOSE_GRACE_SLOTS: u64 = 10;

/// Simnet grace period (in slots after `AdvanceEpoch`) for previous-epoch block close-out.
pub const SIMNET_CLOSE_GRACE_SLOTS: u64 = 4;

/// Default SOL fee per coded non-system track collected into a `FeeVault`.
pub const DEFAULT_BLOCK_FEE: Coin<SOL> = SOL(1_000);

/// Maximum SOL fee per coded non-system track.
pub const MAX_BLOCK_FEE: Coin<SOL> = SOL(1_000_000);

/// Number of persistent `FeeVault` PDAs (`0..FEE_VAULT_COUNT`).
pub const FEE_VAULT_COUNT: u8 = 16;

const PAYOUT_LEAF_TAG: &[u8] = b"tape/payout-leaf/v1";

/// Domain-separated Merkle leaf hash for a canonical block-fee payout entry.
pub fn hash_payout_leaf(node: Address, amount: Coin<SOL>) -> Hash {
    hashv(&[PAYOUT_LEAF_TAG, node.as_ref(), &amount.0.to_le_bytes()])
}

/// Verify a payout Merkle proof built with [`tape_crypto::merkle::MerkleLeafTree`]
/// over [`hash_payout_leaf`] leaves against `root`.
pub fn verify_payout_proof(
    root: Hash,
    node: Address,
    amount: Coin<SOL>,
    leaf_index: u64,
    proof: &[Hash],
) -> bool {
    if root == Hash::zeroed() || proof.len() > MAX_MERKLE_TREE_HEIGHT {
        return false;
    }
    if proof.len() < 64 && leaf_index >= (1u64 << proof.len()) {
        return false;
    }
    let leaf = hash_payout_leaf(node, amount);
    verify_proof_hash(leaf, &root, proof, leaf_index, proof.len())
}

#[cfg(test)]
mod tests {
    use tape_crypto::merkle::MerkleLeafTree;

    use super::*;

    #[test]
    fn block_constants_invariants() {
        assert!(DEFAULT_BLOCK_SIZE >= 1 && DEFAULT_BLOCK_SIZE <= MAX_BLOCK_SIZE);
        assert_eq!(MAX_GROUP_BLOCK_TRACKS, MAX_BLOCK_BITMAP_BYTES * 8);
        assert!(MAX_BLOCK_SIZE as usize <= MAX_GROUP_BLOCK_TRACKS);
        assert!(DEFAULT_UPLOAD_WINDOW >= 1 && DEFAULT_UPLOAD_WINDOW <= MAX_UPLOAD_WINDOW);
        assert!(SIMNET_CLOSE_GRACE_SLOTS <= LOCALNET_CLOSE_GRACE_SLOTS);
        assert!(LOCALNET_CLOSE_GRACE_SLOTS <= DEFAULT_CLOSE_GRACE_SLOTS);
        assert!(DEFAULT_BLOCK_FEE <= MAX_BLOCK_FEE);
        assert_eq!(FEE_VAULT_COUNT, 16);
    }

    #[test]
    fn payout_merkle_proof_roundtrip() {
        for count in [1usize, 2, 3, 7, 20, 64] {
            let entries: Vec<(Address, Coin<SOL>)> = (0..count)
                .map(|i| {
                    let mut addr = [0u8; 32];
                    addr[..8].copy_from_slice(&(i as u64 + 1).to_le_bytes());
                    (Address::new(addr), SOL((i as u64 + 1) * 1_000))
                })
                .collect();
            let leaves: Vec<Hash> = entries
                .iter()
                .map(|&(node, amt)| hash_payout_leaf(node, amt))
                .collect();
            let height = count.next_power_of_two().trailing_zeros() as usize;
            let tree = MerkleLeafTree::new(&leaves, height).expect("payout tree");
            let root = tree.root();

            for (i, &(node, amt)) in entries.iter().enumerate() {
                let proof = tree.proof_at(i).expect("proof");
                assert!(verify_payout_proof(root, node, amt, i as u64, &proof));
                assert!(!verify_payout_proof(
                    root,
                    node,
                    SOL(amt.0 + 1),
                    i as u64,
                    &proof
                ));
                assert!(!verify_payout_proof(
                    root,
                    Address::new([0xFF; 32]),
                    amt,
                    i as u64,
                    &proof
                ));
                assert!(!verify_payout_proof(Hash::zeroed(), node, amt, i as u64, &proof));
                if height == 0 {
                    assert!(!verify_payout_proof(root, node, amt, 1, &proof));
                }
            }
        }
    }
}
