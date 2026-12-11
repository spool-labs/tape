use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use tape_core::block::MAX_BLOCK_PARENTS;
use tape_core::erasure::MAX_GROUP_SIZE;
use tape_core::spooler::GroupIndex;
use tape_core::types::{EpochNumber, SpoolMask};
use tape_crypto::{Address, Hash};

use crate::types::{BlockInput, BlockRecord, BlockStore, IngestOutcome};

/// Ingest a `BlockProposed` event into `store`, update unfinalized ancestors'
/// distinct-leader masks, and return newly finalized blocks and certified tracks.
///
/// Rules:
/// - Idempotent on duplicate `block_id`.
/// - First-block-per-`(epoch, group, turn)` wins (same-turn equivocation ignored).
/// - Raw `block.parents` are preserved; non-causal or external parents are skipped during traversal.
/// - Ancestor traversal stops at already-finalized blocks (O(1) bounded work).
pub fn ingest_block<S: BlockStore>(
    store: &mut S,
    block: &BlockInput,
    finality_leaders: u8,
) -> Result<IngestOutcome, S::Error> {
    if usize::from(block.leader_spool) >= MAX_GROUP_SIZE {
        return Ok(IngestOutcome::ignored(block.block_id));
    }

    // Idempotent duplicate block check.
    if store
        .get_block(block.epoch, block.group, &block.block_id)?
        .is_some()
    {
        return Ok(IngestOutcome::ignored(block.block_id));
    }

    // First-block-per-turn equivocation guard.
    if store
        .get_turn_block(block.epoch, block.group, block.turn)?
        .is_some()
    {
        return Ok(IngestOutcome::ignored(block.block_id));
    }

    let threshold = finality_leaders.max(1);
    let self_finalized = 1 >= threshold;

    let record = BlockRecord {
        parents: block.parents.clone(),
        leader_spool: block.leader_spool,
        leader_node: block.leader_node,
        turn: block.turn,
        slot: block.slot,
        seq: block.seq,
        receipts_root: block.receipts_root,
        tracks: block.tracks.clone(),
        descendant_leaders: SpoolMask::from_spool(block.leader_spool),
        finalized: self_finalized,
    };

    store.put_block(block.epoch, block.group, block.block_id, &record)?;
    store.put_turn_block(block.epoch, block.group, block.turn, block.block_id)?;

    let mut depth_map: BTreeMap<Address, u8> = BTreeMap::new();
    let mut finalized_blocks = Vec::new();
    let mut certified_tracks = Vec::new();

    for entry in &record.tracks {
        depth_map.insert(entry.track, 1);
    }
    if self_finalized {
        finalized_blocks.push(block.block_id);
        for entry in &record.tracks {
            certified_tracks.push(entry.track);
        }
    }

    // Walk unfinalized causal ancestors upward, adding `leader_bit` to their masks.
    let mut queue: VecDeque<Hash> = VecDeque::new();
    let mut seen_parents: HashSet<Hash> = HashSet::with_capacity(record.parents.len());
    for &p in &record.parents {
        if !seen_parents.insert(p) {
            continue;
        }
        if let Some(p_rec) = store.get_block(block.epoch, block.group, &p)? {
            if is_causal_parent(&record, &p_rec) {
                queue.push_back(p);
            }
        }
    }
    let mut visited: HashSet<Hash> = HashSet::new();

    while let Some(anc_id) = queue.pop_front() {
        if !visited.insert(anc_id) {
            continue;
        }
        let Some(mut anc) = store.get_block(block.epoch, block.group, &anc_id)? else {
            continue;
        };
        if anc.finalized {
            continue;
        }
        if !anc.descendant_leaders.insert(block.leader_spool) {
            continue;
        }
        let depth = anc.leader_count();
        let just_finalized = depth >= threshold;
        if just_finalized {
            anc.finalized = true;
            finalized_blocks.push(anc_id);
            for entry in &anc.tracks {
                certified_tracks.push(entry.track);
            }
        }
        for entry in &anc.tracks {
            depth_map
                .entry(entry.track)
                .and_modify(|d| *d = (*d).max(depth))
                .or_insert(depth);
        }

        store.put_block(block.epoch, block.group, anc_id, &anc)?;

        let mut seen_anc_parents: HashSet<Hash> = HashSet::with_capacity(anc.parents.len());
        for &p in &anc.parents {
            if visited.contains(&p) || !seen_anc_parents.insert(p) {
                continue;
            }
            if let Some(p_rec) = store.get_block(block.epoch, block.group, &p)? {
                if is_causal_parent(&anc, &p_rec) {
                    queue.push_back(p);
                }
            }
        }
    }

    Ok(IngestOutcome {
        accepted: true,
        block_id: block.block_id,
        updated_depths: depth_map.into_iter().collect(),
        finalized_blocks,
        certified_tracks,
    })
}

/// Return true iff parent is a causal ancestor of child 
/// (i.e. parent precedes child in turn, slot, and seq).
#[inline]
pub(crate) fn is_causal_parent(child: &BlockRecord, parent: &BlockRecord) -> bool {
    parent.turn < child.turn && (parent.slot.0, parent.seq) < (child.slot.0, child.seq)
}

/// Compute the set of locally valid blocks whose entire unfinalized ancestor
/// chain is also locally valid (ensuring honest nodes never merge an invalid
/// branch transitively).
fn valid_block_map<S: BlockStore>(
    store: &S,
    epoch: EpochNumber,
    group: GroupIndex,
    is_locally_valid: impl Fn(&Hash, &BlockRecord) -> bool,
) -> Result<(HashMap<Hash, BlockRecord>, HashSet<Hash>), S::Error> {
    let mut blocks: Vec<(Hash, BlockRecord)> = store.iter_group_blocks(epoch, group)?;
    blocks.sort_by_key(|(id, b)| (b.slot.0, b.seq, *id));

    let mut valid_ids: HashSet<Hash> = HashSet::new();
    let mut by_id: HashMap<Hash, BlockRecord> = HashMap::with_capacity(blocks.len());

    // Topological order is guaranteed by `(slot, seq)` since parents always land earlier.
    for (id, rec) in blocks {
        let self_ok = rec.finalized || is_locally_valid(&id, &rec);
        let parents_ok = rec.parents.iter().all(|p| {
            !by_id.get(p).is_some_and(|p_rec| is_causal_parent(&rec, p_rec))
                || valid_ids.contains(p)
        });
        if self_ok && parents_ok {
            valid_ids.insert(id);
        }
        by_id.insert(id, rec);
    }

    Ok((by_id, valid_ids))
}

/// Return the locally valid tips for `(epoch, group)` to reference as `parents`
/// in the next leader block (multi-parent merge, capped at `MAX_BLOCK_PARENTS`).
///
/// Only returns tips that are valid (or already finalized) and have no valid child yet.
pub fn unfinalized_tips<S: BlockStore>(
    store: &S,
    epoch: EpochNumber,
    group: GroupIndex,
    is_locally_valid: impl Fn(&Hash, &BlockRecord) -> bool,
) -> Result<Vec<Hash>, S::Error> {
    let (by_id, valid_ids) = valid_block_map(store, epoch, group, is_locally_valid)?;

    // Any valid block referenced as a parent by another valid block is not a tip.
    let mut has_valid_child: HashSet<Hash> = HashSet::new();
    for id in &valid_ids {
        if let Some(rec) = by_id.get(id) {
            for &p in &rec.parents {
                if by_id
                    .get(&p)
                    .is_some_and(|p_rec| is_causal_parent(rec, p_rec))
                {
                    has_valid_child.insert(p);
                }
            }
        }
    }

    let mut tips: Vec<(u64, u32, Hash)> = valid_ids
        .iter()
        .filter(|id| !has_valid_child.contains(*id))
        .filter_map(|id| by_id.get(id).map(|rec| (rec.slot.0, rec.seq, *id)))
        .collect();
    tips.sort();

    // Prefer keeping unfinalized tips first if ever above MAX_BLOCK_PARENTS.
    if tips.len() > MAX_BLOCK_PARENTS {
        let (unfin, fin): (Vec<_>, Vec<_>) = tips
            .into_iter()
            .partition(|(_, _, id)| by_id.get(id).is_some_and(|r| !r.finalized));
        let mut combined = unfin;
        combined.extend(fin);
        combined.truncate(MAX_BLOCK_PARENTS);
        return Ok(combined.into_iter().map(|(_, _, id)| id).collect());
    }

    Ok(tips.into_iter().map(|(_, _, id)| id).collect())
}

/// Active-tail rule: returns `true` iff there exists at least one locally valid,
/// unfinalized block in `(epoch, group)` that contains at least one track not yet
/// certified by any finalized block in `(epoch, group)`.
///
/// Prevents both empty-block farming and certified-track recycling during idle
/// periods while ensuring quiet uncertified tracks wake up confirming leaders
/// until depth `finality_leaders` is reached.
pub fn has_unfinalized_tracks<S: BlockStore>(
    store: &S,
    epoch: EpochNumber,
    group: GroupIndex,
    is_locally_valid: impl Fn(&Hash, &BlockRecord) -> bool,
) -> Result<bool, S::Error> {
    let (by_id, valid_ids) = valid_block_map(store, epoch, group, is_locally_valid)?;
    let already_certified: HashSet<Address> = by_id
        .values()
        .filter(|rec| rec.finalized)
        .flat_map(|rec| rec.tracks.iter().map(|entry| entry.track))
        .collect();
    Ok(valid_ids.iter().any(|id| {
        by_id.get(id).is_some_and(|rec| {
            !rec.finalized
                && rec
                    .tracks
                    .iter()
                    .any(|entry| !already_certified.contains(&entry.track))
        })
    }))
}

/// Return all tracks already included in `tips` and their unfinalized ancestors so
/// honest leaders do not duplicate in-flight tracks.
pub fn tracks_in_ancestors<S: BlockStore>(
    store: &S,
    epoch: EpochNumber,
    group: GroupIndex,
    tips: &[Hash],
) -> Result<HashSet<Address>, S::Error> {
    let mut tracks = HashSet::new();
    let mut queue: VecDeque<Hash> = tips.iter().copied().collect();
    let mut visited: HashSet<Hash> = HashSet::new();

    while let Some(id) = queue.pop_front() {
        if !visited.insert(id) {
            continue;
        }
        let Some(rec) = store.get_block(epoch, group, &id)? else {
            continue;
        };
        if rec.finalized {
            continue;
        }
        for entry in &rec.tracks {
            tracks.insert(entry.track);
        }
        let mut seen_parents: HashSet<Hash> = HashSet::with_capacity(rec.parents.len());
        for &p in &rec.parents {
            if visited.contains(&p) || !seen_parents.insert(p) {
                continue;
            }
            if let Some(p_rec) = store.get_block(epoch, group, &p)? {
                if is_causal_parent(&rec, &p_rec) {
                    queue.push_back(p);
                }
            }
        }
    }

    Ok(tracks)
}
