use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use tape_core::spooler::GroupIndex;
use tape_core::types::{EpochNumber, SpoolMask};
use tape_crypto::{Address, Hash};

use crate::engine::is_causal_parent;
use crate::types::{BlockRecord, BlockStore};

/// Points awarded to a certified track's canonical (earliest-slot) finalized proposer.
pub const PROPOSER_POINTS: u64 = 4;

/// Points awarded to each of the first `MAX_CONFIRMERS` distinct confirming descendant leaders.
pub const CONFIRMER_POINTS: u64 = 1;

/// Number of confirming descendant leaders awarded `CONFIRMER_POINTS` per certified track.
pub const MAX_CONFIRMERS: usize = 6;

/// Deterministic epoch-end certification score for one `(epoch, group)`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GroupScore {
    /// Total finalized block points earned by each node address.
    pub points_by_node: BTreeMap<Address, u64>,
    /// Sum of all points in `points_by_node`.
    pub total_points: u64,
    /// Number of unique certified tracks scored in this group.
    pub certified_tracks: u64,
    /// Number of finalized blocks in this group.
    pub finalized_blocks: u64,
}

/// Deterministically score all finalized blocks for `(epoch, group)` from Solana replay alone.
///
/// Three rules:
/// 1. Only finalized blocks (`finalized == true`) qualify.
/// 2. Ordered by `(slot, seq, block_id)`, the first finalized block containing track `T`
///    is `T`'s canonical proposer (`+4` points); duplicates of `T` earn `0`.
/// 3. The first `6` distinct confirming descendant spool leaders of `T`'s canonical block
///    (ordered by `(slot, seq, block_id)`, excluding the proposer's spool) each earn `+1` point.
pub fn score_group_epoch<S: BlockStore>(
    store: &S,
    epoch: EpochNumber,
    group: GroupIndex,
) -> Result<GroupScore, S::Error> {
    let all_blocks = store.iter_group_blocks(epoch, group)?;

    let by_id: HashMap<Hash, &BlockRecord> =
        all_blocks.iter().map(|(id, rec)| (*id, rec)).collect();

    // Build child adjacency list across all ingested blocks so empty confirmation
    // tail blocks (which stop once the last track-bearing block reaches finality)
    // are credited as confirming descendants of the finalized block they confirmed.
    let mut children: HashMap<Hash, Vec<Hash>> = HashMap::new();
    for (id, rec) in &all_blocks {
        let mut seen_parents: HashSet<Hash> = HashSet::with_capacity(rec.parents.len());
        for &parent in &rec.parents {
            if !seen_parents.insert(parent) {
                continue;
            }
            if by_id
                .get(&parent)
                .is_some_and(|p_rec| is_causal_parent(rec, p_rec))
            {
                children.entry(parent).or_default().push(*id);
            }
        }
    }

    let mut finalized: Vec<(Hash, &BlockRecord)> = all_blocks
        .iter()
        .filter(|(_, rec)| rec.finalized)
        .map(|(id, rec)| (*id, rec))
        .collect();
    finalized.sort_by_key(|(id, rec)| (rec.slot.0, rec.seq, *id));

    let mut score = GroupScore {
        finalized_blocks: finalized.len() as u64,
        ..GroupScore::default()
    };
    let mut credited_tracks: HashSet<Address> = HashSet::new();

    for (block_id, rec) in &finalized {
        let mut new_track_count = 0u64;
        for entry in &rec.tracks {
            if credited_tracks.insert(entry.track) {
                new_track_count += 1;
            }
        }
        if new_track_count == 0 {
            continue;
        }

        score.certified_tracks += new_track_count;

        // Rule 2 & 3a: canonical proposer earns 4 points per newly certified track.
        let proposer_pts = new_track_count * PROPOSER_POINTS;
        *score.points_by_node.entry(rec.leader_node).or_insert(0) += proposer_pts;
        score.total_points += proposer_pts;

        // Rule 3b: collect all finalized descendants of `block_id`, sort canonically,
        // and award 1 point per track to the first 6 distinct confirming spool leaders.
        let mut desc_visited: HashSet<Hash> = HashSet::new();
        let mut queue: VecDeque<Hash> = VecDeque::new();
        if let Some(direct) = children.get(block_id) {
            for &c in direct {
                if desc_visited.insert(c) {
                    queue.push_back(c);
                }
            }
        }
        let mut descendants: Vec<(u64, u32, Hash)> = Vec::new();
        while let Some(desc_id) = queue.pop_front() {
            if let Some(desc_rec) = by_id.get(&desc_id) {
                descendants.push((desc_rec.slot.0, desc_rec.seq, desc_id));
            }
            if let Some(next_children) = children.get(&desc_id) {
                for &c in next_children {
                    if desc_visited.insert(c) {
                        queue.push_back(c);
                    }
                }
            }
        }
        descendants.sort();

        let mut seen_spools = SpoolMask::from_spool(rec.leader_spool);
        let mut awarded = 0usize;
        for (_, _, desc_id) in descendants {
            if awarded >= MAX_CONFIRMERS {
                break;
            }
            let Some(desc_rec) = by_id.get(&desc_id) else {
                continue;
            };
            if !seen_spools.insert(desc_rec.leader_spool) {
                continue;
            }
            awarded += 1;
            let confirmer_pts = new_track_count * CONFIRMER_POINTS;
            *score.points_by_node.entry(desc_rec.leader_node).or_insert(0) += confirmer_pts;
            score.total_points += confirmer_pts;
        }
    }

    Ok(score)
}
