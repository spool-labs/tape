//! Deterministic per-epoch block-fee payout computation and Merkle proof builder.

use std::collections::{BTreeMap, BTreeSet};

use bytemuck::Zeroable;
use tape_core::block::hash_payout_leaf;
use tape_core::spooler::GroupIndex;
use tape_core::types::coin::{Coin, SOL};
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_crypto::merkle::MerkleLeafTree;
use tape_crypto::Hash;
use tape_store::ops::BlockOps;
use tape_store::TapeStore;
use tape_store_api::Store;

use crate::core::error::NodeError;

/// Canonical payout breakdown for one sealed epoch, committed in `VoteSnapshot`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EpochPayouts {
    pub payout_root: Hash,
    pub entries: Vec<(Address, Coin<SOL>)>,
}

/// Compute deterministic block-fee payouts for `epoch`.
///
/// For every `BlockCut` of `epoch` and every group `g` with tracks in that block,
/// splits `group_tracks * block_fee` equally among the distinct valid submitters
/// recorded in `BlockBitmapCol` for `(block_number, g)` (with any integer
/// remainder assigned to the lowest `Address`).
pub fn compute_epoch_payouts<Db: Store>(
    store: &TapeStore<Db>,
    epoch: EpochNumber,
    block_fee: Coin<SOL>,
) -> Result<EpochPayouts, NodeError> {
    let blocks = store
        .iter_blocks_for_epoch(epoch)
        .map_err(|e| NodeError::Store(format!("iter_blocks_for_epoch: {e}")))?;

    let mut earnings: BTreeMap<Address, u64> = BTreeMap::new();

    for (block_number, cut) in blocks {
        let track_entries = store
            .iter_track_heights_in_range(cut.start_height, cut.end_height)
            .map_err(|e| NodeError::Store(format!("iter_track_heights_in_range: {e}")))?;

        let mut group_counts: BTreeMap<GroupIndex, u64> = BTreeMap::new();
        for (_, entry) in track_entries {
            *group_counts.entry(entry.group).or_insert(0) += 1;
        }

        for (group, group_tracks) in group_counts {
            if group_tracks == 0 {
                continue;
            }
            let bitmaps = store
                .iter_block_bitmaps(block_number, group)
                .map_err(|e| NodeError::Store(format!("iter_block_bitmaps: {e}")))?;

            let submitters: BTreeSet<Address> =
                bitmaps.into_iter().map(|(_, rec)| rec.node).collect();
            if submitters.is_empty() {
                continue;
            }

            let pool = group_tracks.saturating_mul(block_fee.0);
            if pool == 0 {
                continue;
            }

            let count = submitters.len() as u64;
            let base = pool / count;
            let rem = pool % count;

            for (idx, node) in submitters.into_iter().enumerate() {
                let share = base + if idx == 0 { rem } else { 0 };
                if share > 0 {
                    let slot = earnings.entry(node).or_insert(0);
                    *slot = slot.saturating_add(share);
                }
            }
        }
    }

    let entries: Vec<(Address, Coin<SOL>)> = earnings
        .into_iter()
        .filter(|&(_, amount)| amount > 0)
        .map(|(node, amount)| (node, SOL(amount)))
        .collect();

    if entries.is_empty() {
        return Ok(EpochPayouts {
            payout_root: Hash::zeroed(),
            entries,
        });
    }

    let payout_root = build_payout_tree(&entries)?.root();

    Ok(EpochPayouts {
        payout_root,
        entries,
    })
}

/// Build the deterministic payout Merkle tree over sorted `(node, amount)` entries.
pub fn build_payout_tree(entries: &[(Address, Coin<SOL>)]) -> Result<MerkleLeafTree, NodeError> {
    let leaves: Vec<Hash> = entries
        .iter()
        .map(|&(node, amount)| hash_payout_leaf(node, amount))
        .collect();
    let height = entries.len().next_power_of_two().trailing_zeros() as usize;
    MerkleLeafTree::new(&leaves, height)
        .map_err(|e| NodeError::Store(format!("build payout merkle tree: {e:?}")))
}

/// Look up `target`'s payout entry and return `(leaf_index, amount, proof)` for `ClaimBlockFees`.
pub fn build_payout_proof(
    entries: &[(Address, Coin<SOL>)],
    target: Address,
) -> Result<Option<(u64, Coin<SOL>, Vec<Hash>)>, NodeError> {
    let Some(index) = entries.iter().position(|&(node, _)| node == target) else {
        return Ok(None);
    };
    let (_, amount) = entries[index];
    let tree = build_payout_tree(entries)?;
    let proof = tree
        .proof_at(index)
        .map_err(|e| NodeError::Store(format!("payout proof_at({index}): {e:?}")))?;
    Ok(Some((index as u64, amount, proof)))
}

#[cfg(test)]
mod tests {
    use tape_core::block::verify_payout_proof;
    use tape_core::types::SlotNumber;
    use tape_store::types::{BlockBitmapRecord, BlockCut, TrackHeightEntry};
    use tape_store_memory::MemoryStore;

    use super::*;

    fn test_store() -> TapeStore<MemoryStore> {
        TapeStore::new(MemoryStore::new())
    }

    fn addr(byte: u8) -> Address {
        Address::new([byte; 32])
    }

    // deterministic fee split + Merkle proof verification
    #[test]
    fn epoch_payouts() {
        let store = test_store();
        let epoch = EpochNumber(5);

        // Block 0: 3 tracks in group 0, 1 track in group 1 (height 0..4)
        for h in 0..3u64 {
            store
                .put_track_height(
                    h,
                    TrackHeightEntry {
                        track: addr(10 + h as u8),
                        group: GroupIndex(0),
                        write_slot: SlotNumber(100 + h),
                        epoch,
                    },
                )
                .unwrap();
        }
        store
            .put_track_height(
                3,
                TrackHeightEntry {
                    track: addr(20),
                    group: GroupIndex(1),
                    write_slot: SlotNumber(103),
                    epoch,
                },
            )
            .unwrap();
        store
            .put_block_cut(
                0,
                BlockCut {
                    epoch,
                    start_height: 0,
                    end_height: 4,
                    freeze_slot: SlotNumber(110),
                },
            )
            .unwrap();

        // Block 1: 2 tracks in group 0 (height 4..6)
        for h in 4..6u64 {
            store
                .put_track_height(
                    h,
                    TrackHeightEntry {
                        track: addr(30 + h as u8),
                        group: GroupIndex(0),
                        write_slot: SlotNumber(120 + h),
                        epoch,
                    },
                )
                .unwrap();
        }
        store
            .put_block_cut(
                1,
                BlockCut {
                    epoch,
                    start_height: 4,
                    end_height: 6,
                    freeze_slot: SlotNumber(130),
                },
            )
            .unwrap();

        // Block 2 belongs to another epoch and must be ignored.
        store
            .put_track_height(
                6,
                TrackHeightEntry {
                    track: addr(40),
                    group: GroupIndex(0),
                    write_slot: SlotNumber(200),
                    epoch: EpochNumber(6),
                },
            )
            .unwrap();
        store
            .put_block_cut(
                2,
                BlockCut {
                    epoch: EpochNumber(6),
                    start_height: 6,
                    end_height: 7,
                    freeze_slot: SlotNumber(210),
                },
            )
            .unwrap();
        store
            .put_block_bitmap(
                2,
                GroupIndex(0),
                0,
                BlockBitmapRecord {
                    node: addr(9),
                    bitmap: vec![0x01],
                },
            )
            .unwrap();

        let node_a = addr(1); // lowest address
        let node_b = addr(2);
        let node_c = addr(3);

        // Block 0, Group 0 (3 tracks * 100 = 300 lamports): submitted by A, B, C -> 100 each
        for (spool, node) in [(0u8, node_a), (1, node_b), (2, node_c)] {
            store
                .put_block_bitmap(
                    0,
                    GroupIndex(0),
                    spool,
                    BlockBitmapRecord {
                        node,
                        bitmap: vec![0b111],
                    },
                )
                .unwrap();
        }

        // Block 0, Group 1 (1 track * 100 = 100 lamports): submitted by B and C -> 50 each
        for (spool, node) in [(0u8, node_b), (1, node_c)] {
            store
                .put_block_bitmap(
                    0,
                    GroupIndex(1),
                    spool,
                    BlockBitmapRecord {
                        node,
                        bitmap: vec![0b1],
                    },
                )
                .unwrap();
        }

        // Block 1, Group 0 (2 tracks * 100 = 200 lamports): submitted by A, B, C
        // 200 / 3 = 66 rem 2 -> A (lowest) gets 68, B gets 66, C gets 66
        for (spool, node) in [(0u8, node_c), (1, node_a), (2, node_b)] {
            store
                .put_block_bitmap(
                    1,
                    GroupIndex(0),
                    spool,
                    BlockBitmapRecord {
                        node,
                        bitmap: vec![0b11],
                    },
                )
                .unwrap();
        }

        // Earnings:
        // A = 100 + 68 = 168
        // B = 100 + 50 + 66 = 216
        // C = 100 + 50 + 66 = 216
        // Total = 600.
        let payouts = compute_epoch_payouts(&store, epoch, SOL(100)).unwrap();
        assert_eq!(
            payouts.entries,
            vec![(node_a, SOL(168)), (node_b, SOL(216)), (node_c, SOL(216))]
        );
        assert_ne!(payouts.payout_root, Hash::zeroed());

        // Verify Merkle proofs for every entry.
        for &(node, expected_amt) in &payouts.entries {
            let (leaf_index, amt, proof) = build_payout_proof(&payouts.entries, node)
                .unwrap()
                .expect("entry proof");
            assert_eq!(amt, expected_amt);
            assert!(verify_payout_proof(
                payouts.payout_root,
                node,
                amt,
                leaf_index,
                &proof
            ));
        }

        // Non-earner returns None.
        assert!(build_payout_proof(&payouts.entries, addr(99))
            .unwrap()
            .is_none());
    }

    #[test]
    fn empty_epoch_payouts() {
        let store = test_store();
        let payouts = compute_epoch_payouts(&store, EpochNumber(1), SOL(1_000)).unwrap();
        assert_eq!(payouts.payout_root, Hash::zeroed());
        assert!(payouts.entries.is_empty());
    }
}
