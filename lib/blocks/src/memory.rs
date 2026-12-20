use std::collections::HashMap;
use std::convert::Infallible;

use tape_core::spooler::GroupIndex;
use tape_core::types::EpochNumber;
use tape_crypto::Hash;

use crate::types::{BlockRecord, BlockStore};

/// In-memory [`BlockStore`] implementation for unit tests and lightweight replayers.
#[derive(Clone, Debug, Default)]
pub struct MemoryBlockStore {
    blocks: HashMap<(EpochNumber, GroupIndex, Hash), BlockRecord>,
    turns: HashMap<(EpochNumber, GroupIndex, u64), Hash>,
}

impl MemoryBlockStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Prune all block state for `epoch`.
    pub fn prune_epoch(&mut self, epoch: EpochNumber) {
        self.blocks.retain(|(e, _, _), _| *e != epoch);
        self.turns.retain(|(e, _, _), _| *e != epoch);
    }
}

impl BlockStore for MemoryBlockStore {
    type Error = Infallible;

    fn get_block(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: &Hash,
    ) -> Result<Option<BlockRecord>, Self::Error> {
        Ok(self.blocks.get(&(epoch, group, *block_id)).cloned())
    }

    fn put_block(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        record: &BlockRecord,
    ) -> Result<(), Self::Error> {
        self.blocks.insert((epoch, group, block_id), record.clone());
        Ok(())
    }

    fn get_turn_block(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
    ) -> Result<Option<Hash>, Self::Error> {
        Ok(self.turns.get(&(epoch, group, turn)).copied())
    }

    fn put_turn_block(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
        block_id: Hash,
    ) -> Result<(), Self::Error> {
        self.turns.insert((epoch, group, turn), block_id);
        Ok(())
    }

    fn iter_group_blocks(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
    ) -> Result<Vec<(Hash, BlockRecord)>, Self::Error> {
        Ok(self
            .blocks
            .iter()
            .filter(|((e, g, _), _)| *e == epoch && *g == group)
            .map(|((_, _, id), rec)| (*id, rec.clone()))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use tape_core::block::{compute_block_id, BlockTrackEntry};
    use tape_core::spooler::GroupIndex;
    use tape_core::types::{EpochNumber, SlotNumber, SpoolMask};
    use tape_crypto::{Address, Hash};

    use crate::{
        compute_receipts_root, has_unfinalized_tracks, ingest_block, score_group_epoch,
        tracks_in_ancestors, unfinalized_tips, BlockInput, BlockStore, MemoryBlockStore,
    };

    const EPOCH: EpochNumber = EpochNumber(1);
    const GROUP: GroupIndex = GroupIndex(0);
    const FINALITY: u8 = 7;

    fn node_addr(spool: u8) -> Address {
        Address::new([spool + 1; 32])
    }

    fn track_entry(id: u8) -> BlockTrackEntry {
        BlockTrackEntry::new(Address::new([id; 32]), SpoolMask::first_n(14))
    }

    fn make_block(
        turn: u64,
        slot: u64,
        leader_spool: u8,
        parents: Vec<Hash>,
        tracks: Vec<BlockTrackEntry>,
    ) -> BlockInput {
        let receipts_root = if tracks.is_empty() {
            Hash::default()
        } else {
            Hash::from([0xAA; 32])
        };
        let leader_node = node_addr(leader_spool);
        let block_id = compute_block_id(
            EPOCH,
            GROUP,
            turn,
            leader_spool,
            &leader_node,
            &receipts_root,
            &parents,
            &tracks,
        );
        BlockInput {
            block_id,
            epoch: EPOCH,
            group: GROUP,
            turn,
            slot: SlotNumber(slot),
            seq: 0,
            leader_spool,
            leader_node,
            receipts_root,
            parents,
            tracks,
        }
    }

    // Seven distinct leaders finalize a block and split score 40/60.
    #[test]
    fn finality_and_scoring() {
        let mut store = MemoryBlockStore::new();
        let t_a = track_entry(10);

        let b1 = make_block(1, 100, 0, vec![], vec![t_a]);
        let out = ingest_block(&mut store, &b1, FINALITY).unwrap();
        assert!(out.accepted);
        assert!(out.certified_tracks.is_empty());
        assert_eq!(out.updated_depths, vec![(t_a.track, 1)]);
        assert!(has_unfinalized_tracks(&store, EPOCH, GROUP, |_, _| true).unwrap());

        let mut prev = b1.block_id;
        for step in 1..6u8 {
            let b = make_block(1 + u64::from(step), 100 + u64::from(step) * 10, step, vec![prev], vec![]);
            let out = ingest_block(&mut store, &b, FINALITY).unwrap();
            assert!(out.accepted);
            assert!(out.certified_tracks.is_empty());
            assert_eq!(out.updated_depths, vec![(t_a.track, step + 1)]);
            prev = b.block_id;
        }

        // 7th distinct leader finalizes b1 and certifies t_a!
        let b7 = make_block(7, 160, 6, vec![prev], vec![]);
        let out = ingest_block(&mut store, &b7, FINALITY).unwrap();
        assert!(out.accepted);
        assert_eq!(out.finalized_blocks, vec![b1.block_id]);
        assert_eq!(out.certified_tracks, vec![t_a.track]);

        // Active-tail rule: no unfinalized tracks remain -> idle silence!
        assert!(!has_unfinalized_tracks(&store, EPOCH, GROUP, |_, _| true).unwrap());

        let score = score_group_epoch(&store, EPOCH, GROUP).unwrap();
        assert_eq!(score.certified_tracks, 1);
        assert_eq!(score.total_points, 10);
        assert_eq!(score.points_by_node.get(&node_addr(0)), Some(&4));
        for s in 1..=6u8 {
            assert_eq!(score.points_by_node.get(&node_addr(s)), Some(&1));
        }
    }

    // Multi-parent merge defeats fee stealing by two Byzantine leaders.
    #[test]
    fn multi_parent_merge_scoring() {
        let mut store = MemoryBlockStore::new();
        let t_a = track_entry(42);

        // Turn 1: Honest L0 posts B1 [Track A] at slot 100.
        let b1 = make_block(1, 100, 0, vec![], vec![t_a]);
        ingest_block(&mut store, &b1, FINALITY).unwrap();

        // Turn 2 & 3: Malicious L1 ignores B1, duplicates Track A in B2 (slot 110);
        // malicious L2 extends B2 with empty B3 (slot 120).
        let b2 = make_block(2, 110, 1, vec![], vec![t_a]);
        let b3 = make_block(3, 120, 2, vec![b2.block_id], vec![]);
        ingest_block(&mut store, &b2, FINALITY).unwrap();
        ingest_block(&mut store, &b3, FINALITY).unwrap();

        // Turn 4: Honest L3 sees BOTH valid tips [B1, B3] and creates a Git-style merge block!
        let tips = unfinalized_tips(&store, EPOCH, GROUP, |_, _| true).unwrap();
        assert_eq!(tips, vec![b1.block_id, b3.block_id]);
        assert!(tracks_in_ancestors(&store, EPOCH, GROUP, &tips)
            .unwrap()
            .contains(&t_a.track));

        let b4 = make_block(4, 130, 3, tips, vec![]);
        ingest_block(&mut store, &b4, FINALITY).unwrap();

        // Immediately collapses back to 1 tip [B4].
        assert_eq!(
            unfinalized_tips(&store, EPOCH, GROUP, |_, _| true).unwrap(),
            vec![b4.block_id]
        );

        // Turns 5..9: Five more honest leaders finalize both B2 and B1.
        let mut prev = b4.block_id;
        for (idx, spool) in (4..=8u8).enumerate() {
            let b = make_block(5 + idx as u64, 140 + (idx as u64) * 10, spool, vec![prev], vec![]);
            ingest_block(&mut store, &b, FINALITY).unwrap();
            prev = b.block_id;
        }

        // Scoring: B1 (slot 100) wins canonical proposer (+4); thief B2 (slot 110) gets 0!
        let score = score_group_epoch(&store, EPOCH, GROUP).unwrap();
        assert_eq!(score.certified_tracks, 1);
        assert_eq!(score.total_points, 10);
        assert_eq!(score.points_by_node.get(&node_addr(0)), Some(&4)); // honest L0 won!
        assert_eq!(score.points_by_node.get(&node_addr(1)), None); // thief L1 got 0!
    }

    // An invalid branch ignored by honest nodes stalls below finality at 6.
    #[test]
    fn invalid_branch_ignored() {
        let mut store = MemoryBlockStore::new();
        let t_fake = track_entry(99);

        let mut invalid: HashSet<Hash> = HashSet::new();
        let mut prev = None;
        // 6 Byzantine leaders build a chain on an invalid block.
        for s in 0..6u8 {
            let parents = prev.into_iter().collect();
            let tracks = if s == 0 { vec![t_fake] } else { vec![] };
            let b = make_block(1 + u64::from(s), 100 + u64::from(s) * 10, s, parents, tracks);
            if s == 0 {
                invalid.insert(b.block_id);
            }
            let out = ingest_block(&mut store, &b, FINALITY).unwrap();
            assert!(out.certified_tracks.is_empty());
            prev = Some(b.block_id);
        }

        // Honest nodes exclude the invalid root AND all its descendants!
        let tips = unfinalized_tips(&store, EPOCH, GROUP, |id, _| !invalid.contains(id)).unwrap();
        assert!(tips.is_empty());
        assert!(
            !has_unfinalized_tracks(&store, EPOCH, GROUP, |id, _| !invalid.contains(id)).unwrap()
        );
    }

    // Same-turn equivocation keeps only the first block.
    #[test]
    fn same_turn_equivocation() {
        let mut store = MemoryBlockStore::new();
        let b1 = make_block(5, 100, 3, vec![], vec![track_entry(1)]);
        let b2 = make_block(5, 101, 3, vec![], vec![track_entry(2)]);

        assert!(ingest_block(&mut store, &b1, FINALITY).unwrap().accepted);
        assert!(!ingest_block(&mut store, &b2, FINALITY).unwrap().accepted);
    }

    // Recycling an already-certified track must not wake the active-tail rule,
    // while packing a mix containing at least one uncertified track still must.
    #[test]
    fn recycled_track_idle() {
        let mut store = MemoryBlockStore::new();
        let t_cert = track_entry(1);
        let t_new = track_entry(2);

        // Finalize block 1 containing `t_cert` across 7 distinct leaders.
        let mut prev = None;
        for s in 0..7u8 {
            let parents = prev.into_iter().collect();
            let tracks = if s == 0 { vec![t_cert] } else { vec![] };
            let b = make_block(1 + u64::from(s), 100 + u64::from(s) * 10, s, parents, tracks);
            ingest_block(&mut store, &b, FINALITY).unwrap();
            prev = Some(b.block_id);
        }
        assert!(!has_unfinalized_tracks(&store, EPOCH, GROUP, |_, _| true).unwrap());

        // Byzantine leader recycles already-certified `t_cert` during quiet idle.
        let b_recycle = make_block(20, 300, 8, vec![prev.unwrap()], vec![t_cert]);
        ingest_block(&mut store, &b_recycle, FINALITY).unwrap();
        assert!(
            !has_unfinalized_tracks(&store, EPOCH, GROUP, |_, _| true).unwrap(),
            "recycled certified track must not trigger empty confirmation blocks"
        );

        // A block containing a genuinely uncertified track alongside `t_cert` still wakes confirmers.
        let b_mixed = make_block(21, 310, 9, vec![b_recycle.block_id], vec![t_cert, t_new]);
        ingest_block(&mut store, &b_mixed, FINALITY).unwrap();
        assert!(
            has_unfinalized_tracks(&store, EPOCH, GROUP, |_, _| true).unwrap(),
            "uncertified track must still wake confirming leaders"
        );
    }

    #[test]
    fn future_parent_ignored() {
        let mut store = MemoryBlockStore::new();
        let t_a = track_entry(55);

        let b2 = make_block(2, 110, 1, vec![], vec![t_a]);
        let b1 = make_block(1, 100, 0, vec![b2.block_id], vec![]);

        assert!(ingest_block(&mut store, &b1, 2).unwrap().accepted);
        assert!(ingest_block(&mut store, &b2, 2).unwrap().accepted);

        let b1_rec = store.get_block(EPOCH, GROUP, &b1.block_id).unwrap().unwrap();
        assert_eq!(b1_rec.parents, vec![b2.block_id]);

        assert_eq!(
            unfinalized_tips(&store, EPOCH, GROUP, |_, _| true).unwrap(),
            vec![b1.block_id, b2.block_id]
        );
        assert_eq!(
            unfinalized_tips(&store, EPOCH, GROUP, |id, _| *id != b2.block_id).unwrap(),
            vec![b1.block_id]
        );
        assert!(!tracks_in_ancestors(&store, EPOCH, GROUP, &[b1.block_id])
            .unwrap()
            .contains(&t_a.track));

        let b3 = make_block(3, 120, 2, vec![b1.block_id], vec![]);
        let out3 = ingest_block(&mut store, &b3, 2).unwrap();
        assert_eq!(out3.finalized_blocks, vec![b1.block_id]);
        assert!(out3.certified_tracks.is_empty());

        let b2_rec = store.get_block(EPOCH, GROUP, &b2.block_id).unwrap().unwrap();
        assert!(!b2_rec.finalized);
        assert_eq!(b2_rec.leader_count(), 1);

        let b4 = make_block(4, 130, 3, vec![b2.block_id], vec![]);
        let out4 = ingest_block(&mut store, &b4, 2).unwrap();
        assert_eq!(out4.finalized_blocks, vec![b2.block_id]);
        assert_eq!(out4.certified_tracks, vec![t_a.track]);

        let score = score_group_epoch(&store, EPOCH, GROUP).unwrap();
        assert_eq!(score.certified_tracks, 1);
        assert_eq!(score.points_by_node.get(&node_addr(1)), Some(&4));
        assert_eq!(score.points_by_node.get(&node_addr(3)), Some(&1));
        assert_eq!(score.points_by_node.get(&node_addr(0)), None);
        assert_eq!(score.points_by_node.get(&node_addr(2)), None);
    }

    // Receipts root commits to the exact ordered set of signatures.
    #[test]
    fn receipts_root_ordering() {
        let t = track_entry(7);
        let r1 = compute_receipts_root(&[t], |_, s| Some(if s == 0 { b"sig-a" } else { b"sig-b" }));
        let r2 = compute_receipts_root(&[t], |_, s| Some(if s == 0 { b"sig-X" } else { b"sig-b" }));
        assert!(r1.is_some());
        assert_ne!(r1, r2);
        assert_eq!(
            compute_receipts_root(&[], |_, _| None::<&[u8]>),
            Some(Hash::default())
        );
        assert_eq!(compute_receipts_root(&[t], |_, _| None::<&[u8]>), None);
    }
}
