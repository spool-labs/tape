use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use tape_core::block::MAX_BLOCK_PARENTS;
use tape_core::spooler::{GroupFold, GroupIndex, VirtualGroup};
use tape_core::types::EpochNumber;
use tape_crypto::Hash;
#[cfg(feature = "wincode")]
use wincode_derive::{SchemaRead, SchemaWrite};

use crate::engine::is_causal_parent;
use crate::types::{BlockRecord, BlockStore};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "wincode", derive(SchemaRead, SchemaWrite))]
pub struct EpochLineage {
    pub group_count: u64,
    pub group_tips: Vec<Vec<Hash>>,
}

/// Return the finalized DAG tips for a given epoch and group, 
/// sorted by turn, slot, and hash.
pub fn finalized_dag_tips<S: BlockStore>(
    store: &S,
    epoch: EpochNumber,
    group: GroupIndex,
) -> Result<Vec<Hash>, S::Error> {
    let finalized: Vec<(Hash, BlockRecord)> = store
        .iter_group_blocks(epoch, group)?
        .into_iter()
        .filter(|(_, rec)| rec.finalized)
        .collect();

    if finalized.is_empty() {
        return Ok(Vec::new());
    }

    let by_id: HashMap<Hash, &BlockRecord> =
        finalized.iter().map(|(id, rec)| (*id, rec)).collect();

    let mut has_fin_child: HashSet<Hash> = HashSet::new();
    for (_, child) in &finalized {
        for &p in &child.parents {
            if by_id
                .get(&p)
                .is_some_and(|p_rec| is_causal_parent(child, p_rec))
            {
                has_fin_child.insert(p);
            }
        }
    }

    let mut tips: Vec<(Hash, &BlockRecord)> = finalized
        .iter()
        .filter(|(id, _)| !has_fin_child.contains(id))
        .map(|(id, rec)| (*id, rec))
        .collect();

    tips.sort_by_key(|(id, rec)| (Reverse(rec.turn), Reverse(rec.slot.0), Reverse(*id)));
    tips.truncate(MAX_BLOCK_PARENTS);

    Ok(tips.into_iter().map(|(id, _)| id).collect())
}

/// Seal the epoch's finalized DAG tips, carrying forward folded predecessors
/// for any group with zero finalized blocks.
pub fn seal_epoch_lineage<S: BlockStore>(
    store: &S,
    epoch: EpochNumber,
    group_count: u64,
    prev_lineage: Option<&EpochLineage>,
) -> Result<EpochLineage, S::Error> {
    let count = usize::try_from(group_count).unwrap_or(0);
    let mut group_tips = Vec::with_capacity(count);
    for g in 0..group_count {
        let group = GroupIndex(g);
        let tips = finalized_dag_tips(store, epoch, group)?;
        if !tips.is_empty() {
            group_tips.push(tips);
        } else {
            group_tips.push(fold_cross_epoch_parents(prev_lineage, group_count, group));
        }
    }
    Ok(EpochLineage {
        group_count,
        group_tips,
    })
}

/// Deterministically fold predecessor finalized tips from the prior epoch into
/// the expected cross-epoch `parents[]` for `(next_live, group)`.
pub fn fold_cross_epoch_parents(
    prev_lineage: Option<&EpochLineage>,
    next_live: u64,
    group: GroupIndex,
) -> Vec<Hash> {
    let Some(prev) = prev_lineage else {
        return Vec::new();
    };
    let prev_live = prev.group_count;
    if prev_live == 0 || next_live == 0 || group.0 >= next_live {
        return Vec::new();
    }

    let slices: Vec<&[Hash]> = if next_live >= prev_live {
        let Some(prev_fold) = GroupFold::new(prev_live) else {
            return Vec::new();
        };
        let pred_g = prev_fold.live_group(VirtualGroup(group.0)).0 as usize;
        prev.group_tips
            .get(pred_g)
            .map(|v| vec![v.as_slice()])
            .unwrap_or_default()
    } else {
        let Some(next_fold) = GroupFold::new(next_live) else {
            return Vec::new();
        };
        let mut pred_slices = Vec::new();
        for old_g in 0..prev_live {
            if next_fold.live_group(VirtualGroup(old_g)) == group {
                if let Some(tips) = prev.group_tips.get(old_g as usize) {
                    pred_slices.push(tips.as_slice());
                }
            }
        }
        pred_slices
    };

    let max_depth = slices.iter().map(|s| s.len()).max().unwrap_or(0);
    let mut out = Vec::with_capacity(MAX_BLOCK_PARENTS);
    let mut seen = HashSet::with_capacity(MAX_BLOCK_PARENTS);
    let zero = Hash::default();

    'outer: for depth in 0..max_depth {
        for slice in &slices {
            if let Some(&h) = slice.get(depth) {
                if h == zero || !seen.insert(h) {
                    continue;
                }
                out.push(h);
                if out.len() >= MAX_BLOCK_PARENTS {
                    break 'outer;
                }
            }
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use tape_core::types::{SlotNumber, SpoolMask};
    use tape_crypto::Address;

    use super::*;
    use crate::memory::MemoryBlockStore;
    use crate::types::BlockStore;

    fn hash(tag: u8) -> Hash {
        Hash::from([tag; 32])
    }

    fn put_block(
        store: &mut MemoryBlockStore,
        epoch: u64,
        group: u64,
        id: Hash,
        turn: u64,
        slot: u64,
        seq: u32,
        parents: Vec<Hash>,
        finalized: bool,
    ) {
        let rec = BlockRecord {
            parents,
            leader_spool: 0,
            leader_node: Address::new([1; 32]),
            turn,
            slot: SlotNumber(slot),
            seq,
            receipts_root: Hash::default(),
            tracks: Vec::new(),
            descendant_leaders: SpoolMask::from_spool(0),
            finalized,
        };
        store
            .put_block(EpochNumber(epoch), GroupIndex(group), id, &rec)
            .unwrap();
    }

    #[test]
    fn steady_lineage() {
        let mut store = MemoryBlockStore::new();
        let b1 = hash(1);
        let b2 = hash(2);
        let b3_unfin = hash(3);
        put_block(&mut store, 1, 0, b1, 1, 100, 0, vec![], true);
        put_block(&mut store, 1, 0, b2, 2, 110, 0, vec![b1], true);
        put_block(&mut store, 1, 0, b3_unfin, 3, 120, 0, vec![b2], false);

        let e1 = seal_epoch_lineage(&store, EpochNumber(1), 1, None).unwrap();
        assert_eq!(e1.group_count, 1);
        assert_eq!(e1.group_tips, vec![vec![b2]]);
        assert_eq!(
            fold_cross_epoch_parents(Some(&e1), 1, GroupIndex(0)),
            vec![b2]
        );
    }

    #[test]
    fn split_lineage() {
        let h0 = hash(10);
        let e1 = EpochLineage {
            group_count: 1,
            group_tips: vec![vec![h0]],
        };
        assert_eq!(
            fold_cross_epoch_parents(Some(&e1), 2, GroupIndex(0)),
            vec![h0]
        );
        assert_eq!(
            fold_cross_epoch_parents(Some(&e1), 2, GroupIndex(1)),
            vec![h0]
        );

        let ha = hash(20);
        let hb = hash(21);
        let e2 = EpochLineage {
            group_count: 2,
            group_tips: vec![vec![ha], vec![hb]],
        };
        assert_eq!(
            fold_cross_epoch_parents(Some(&e2), 4, GroupIndex(0)),
            vec![ha]
        );
        assert_eq!(
            fold_cross_epoch_parents(Some(&e2), 4, GroupIndex(1)),
            vec![hb]
        );
        assert_eq!(
            fold_cross_epoch_parents(Some(&e2), 4, GroupIndex(2)),
            vec![ha]
        );
        assert_eq!(
            fold_cross_epoch_parents(Some(&e2), 4, GroupIndex(3)),
            vec![hb]
        );
    }

    #[test]
    fn shrink_lineage() {
        let e3 = EpochLineage {
            group_count: 4,
            group_tips: vec![
                vec![hash(1)],
                vec![hash(2)],
                vec![hash(3)],
                vec![hash(4)],
            ],
        };
        assert_eq!(
            fold_cross_epoch_parents(Some(&e3), 2, GroupIndex(0)),
            vec![hash(1), hash(3)]
        );
        assert_eq!(
            fold_cross_epoch_parents(Some(&e3), 2, GroupIndex(1)),
            vec![hash(2), hash(4)]
        );

        let e_wide = EpochLineage {
            group_count: 16,
            group_tips: (1..=16u8).map(|i| vec![hash(i)]).collect(),
        };
        let folded = fold_cross_epoch_parents(Some(&e_wide), 1, GroupIndex(0));
        assert_eq!(folded.len(), MAX_BLOCK_PARENTS);
        assert_eq!(
            folded,
            (1..=8u8).map(hash).collect::<Vec<_>>()
        );
    }

    #[test]
    fn idle_carry_forward() {
        let mut store = MemoryBlockStore::new();
        let e1_empty = seal_epoch_lineage(&store, EpochNumber(1), 1, None).unwrap();
        assert_eq!(e1_empty.group_tips, vec![vec![]]);

        let t1 = hash(11);
        put_block(&mut store, 1, 0, t1, 1, 100, 0, vec![], true);
        let e1 = seal_epoch_lineage(&store, EpochNumber(1), 1, None).unwrap();
        let e2 = seal_epoch_lineage(&store, EpochNumber(2), 2, Some(&e1)).unwrap();
        assert_eq!(e2.group_tips, vec![vec![t1], vec![t1]]);

        let e3 = seal_epoch_lineage(&store, EpochNumber(3), 2, Some(&e2)).unwrap();
        assert_eq!(e3.group_tips, vec![vec![t1], vec![t1]]);
    }

    #[test]
    fn split_idle_shrink() {
        let store = MemoryBlockStore::new();
        let t0 = hash(7);
        let e1 = EpochLineage {
            group_count: 1,
            group_tips: vec![vec![t0]],
        };
        let e2 = seal_epoch_lineage(&store, EpochNumber(2), 2, Some(&e1)).unwrap();
        assert_eq!(e2.group_tips, vec![vec![t0], vec![t0]]);

        let parents = fold_cross_epoch_parents(Some(&e2), 1, GroupIndex(0));
        assert_eq!(parents, vec![t0]);
    }

    #[test]
    fn multi_tip_merge() {
        let mut store = MemoryBlockStore::new();
        let base = hash(1);
        let tip_old = hash(2);
        let tip_new = hash(3);
        let tip_tie_lo = hash(4);
        let tip_tie_hi = hash(5);

        put_block(&mut store, 1, 0, base, 1, 100, 0, vec![], true);
        put_block(&mut store, 1, 0, tip_old, 2, 110, 9, vec![base], true);
        put_block(&mut store, 1, 0, tip_new, 4, 130, 0, vec![base], true);
        put_block(&mut store, 1, 0, tip_tie_lo, 3, 120, 5, vec![base], true);
        put_block(&mut store, 1, 0, tip_tie_hi, 3, 120, 1, vec![base], true);

        let tips = finalized_dag_tips(&store, EpochNumber(1), GroupIndex(0)).unwrap();
        assert_eq!(tips, vec![tip_new, tip_tie_hi, tip_tie_lo, tip_old]);

        let e_prev = EpochLineage {
            group_count: 4,
            group_tips: vec![
                vec![hash(10), hash(11)],
                vec![hash(20)],
                vec![hash(30), hash(31), hash(32)],
                vec![hash(40)],
            ],
        };
        assert_eq!(
            fold_cross_epoch_parents(Some(&e_prev), 2, GroupIndex(0)),
            vec![hash(10), hash(30), hash(11), hash(31), hash(32)]
        );
    }

    #[test]
    fn tip_cap_limit() {
        let mut store = MemoryBlockStore::new();
        for i in 1..=12u8 {
            put_block(
                &mut store,
                1,
                0,
                hash(i),
                u64::from(i),
                100 + u64::from(i),
                0,
                vec![],
                true,
            );
        }
        let tips = finalized_dag_tips(&store, EpochNumber(1), GroupIndex(0)).unwrap();
        assert_eq!(tips.len(), MAX_BLOCK_PARENTS);
        assert_eq!(tips[0], hash(12));
        assert_eq!(tips[7], hash(5));

        let e_zero = EpochLineage {
            group_count: 2,
            group_tips: vec![
                vec![Hash::default(), hash(1), hash(2), hash(3), hash(4), hash(5)],
                vec![hash(6), hash(7), hash(8), hash(9), hash(10)],
            ],
        };
        let folded = fold_cross_epoch_parents(Some(&e_zero), 1, GroupIndex(0));
        assert_eq!(folded.len(), MAX_BLOCK_PARENTS);
        assert!(!folded.contains(&Hash::default()));
        assert_eq!(
            folded,
            vec![
                hash(6),
                hash(1),
                hash(7),
                hash(2),
                hash(8),
                hash(3),
                hash(9),
                hash(4)
            ]
        );

        assert!(fold_cross_epoch_parents(None, 1, GroupIndex(0)).is_empty());
        assert!(fold_cross_epoch_parents(Some(&EpochLineage::default()), 1, GroupIndex(0)).is_empty());
        assert!(fold_cross_epoch_parents(Some(&e_zero), 0, GroupIndex(0)).is_empty());
    }
}
