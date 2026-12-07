//! Build the canonical next-epoch assignment candidate.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_core::encoding::ErasureCode;
use tape_core::erasure::MAX_GROUP_SIZE;
use tape_core::spooler::{GroupIndex, VirtualGroup};
use tape_core::system::{
    AssignmentGroupPayload, ASSIGNMENT_TREE_HEIGHT, BlacklistEntry, NodePreferences,
    hash_assignment_group_payload, hash_assignment_vote,
};
use tape_core::types::{EpochNumber, SpoolCount, StorageUnits};
use tape_crypto::merkle::MerkleLeafTree;
use tape_crypto::{Address, Hash};
use tape_protocol::{Api, ProtocolState};
use tape_spooler::{migrate_spools, sainte_lague_allocate, StakedNode};
use tape_store::TapeStore;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::context::NodeContext;
use crate::core::error::NodeError;
use crate::features::blacklist::{BlacklistEntries, blacklist_entries_for_assignment};
use crate::features::assignment::size::{ActiveTrackFootprint, GroupWeights, group_weights};
use crate::features::assignment::tally::{collect_votes, tally_preferences, TallyError};

#[derive(Debug, Clone)]
pub struct AssignmentCandidate {
    pub voting_epoch: EpochNumber,
    pub target_epoch: EpochNumber,
    pub nonce: Hash,
    /// The assignment root over one payload per target group
    pub root: Hash,
    /// The settings result of the tally
    pub settings: NodePreferences,
    /// The vote hash over the root and the settings, which the groups sign
    pub hash: Hash,
    pub groups: Vec<GroupCandidate>,
}

#[derive(Debug, Clone)]
pub struct GroupCandidate {
    pub group: GroupIndex,
    pub payload: AssignmentGroupPayload,
    pub proof: [Hash; ASSIGNMENT_TREE_HEIGHT],
}

// Build on a blocking worker so assignment work does not pin the async runtime.
pub async fn build_assignment<Db, Cluster, Blockchain>(
    ctx: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    state: Arc<ProtocolState>,
    cancel: &CancellationToken,
) -> Result<Option<AssignmentCandidate>, NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let store = ctx.store.clone();
    let profile = ctx.params().profile;
    let task = tokio::task::spawn_blocking(move || {
        build_assignment_blocking(store.as_ref(), &state, profile)
    });

    tokio::select! {
        result = task => result
            .map_err(|e| NodeError::Store(format!("build_assignment task join: {e}")))?,
        _ = cancel.cancelled() =>
            Ok(None),
    }
}

// Assemble the candidate from a state whose joined set holds every join the
// commit closed. The assignment manager calls this only once
// `has_closed_joins` is set. From then on the joined set, its active set and
// every vote in the tally are fixed, so every node builds the same candidate.
//
// The spooler works on a packed layout: n holders per group with no gaps. The
// chain's arrays are MAX_GROUP_SIZE wide, with positions at or past n left
// zeroed, so owners are packed on the way in and payloads padded on the way out.
pub fn build_assignment_blocking<Db: Store>(
    store: &TapeStore<Db>,
    state: &ProtocolState,
    profile: ErasureCode,
) -> Result<Option<AssignmentCandidate>, NodeError> {
    let Some(next_epoch) = state.next_epoch.as_ref() else {
        return Ok(None);
    };

    // The joined set in the order, cut at the cap. Only these nodes can be
    // given spools.
    let mut members = Vec::new();
    for joined in state.next_joined.get_active() {
        members.push(StakedNode { node: joined.node, stake: joined.stake });
    }
    // A group puts each of its n spools on its own member.
    if members.len() < usize::from(profile.n()) {
        return Ok(None);
    }

    let bounds = state
        .system
        .get_preference_bounds()
        .map_err(|e| NodeError::Store(format!("assignment preference bounds: {e:?}")))?;
    let votes = collect_votes(state);
    let current = state.current.epoch.preferences;
    let settings = match tally_preferences(&votes, current, bounds.floor) {
        Ok(settings) => settings,
        Err(TallyError::ZeroWeight) => {
            warn!(epoch = %next_epoch.id, "assignment: no current holder joined the next epoch");
            return Ok(None);
        }
    };

    // The next epoch's group count, above or below the current one, and the
    // virtual groups each of its groups will carry.
    let Some(target) = state.fold_next() else {
        return Ok(None);
    };
    let target_groups = usize::try_from(target.live())
        .map_err(|_| NodeError::Store("assignment target_group_count overflow".into()))?;
    if target_groups > (1usize << ASSIGNMENT_TREE_HEIGHT) {
        return Err(NodeError::Store(format!(
            "assignment target_group_count {target_groups} exceeds tree capacity"
        )));
    }

    let weights = match group_weights(store, state.epoch(), next_epoch.id, target, profile)
        .map_err(|e| NodeError::Store(format!("assignment size calculation: {e}")))?
    {
        GroupWeights::Ready(weights) => weights,
        GroupWeights::Pending { track } => {
            warn!(%track, "assignment: skipping the round until the track's blob metadata lands");
            return Ok(None);
        }
    };

    let mut addresses = Vec::with_capacity(members.len());
    let mut stakes = Vec::with_capacity(members.len());
    for member in &members {
        addresses.push(member.node);
        stakes.push(member.stake);
    }
    let total_spools = SpoolCount((target_groups * usize::from(profile.n())) as u64);
    let counts = sainte_lague_allocate(&stakes, total_spools, profile)
        .map_err(|e| NodeError::Store(format!("assignment spooler: {e:?}")))?;

    let mut owners = current_owners(state, &weights.sizes, profile);
    place_standbys(state, &members, &counts, &mut owners, profile);
    let assignment = migrate_spools(
        target_groups,
        &owners,
        &addresses,
        &counts,
        &next_epoch.nonce,
        profile,
    )
    .map_err(|e| NodeError::Store(format!("assignment spooler: {e:?}")))?;

    let Some(blacklisted) = blacklist_weights(
        store,
        &members,
        &assignment,
        target_groups,
        state.epoch(),
        next_epoch.id,
        &weights.tracks,
        profile,
    )? else {
        return Ok(None);
    };

    let payloads = group_payloads(
        next_epoch.id,
        &assignment,
        &weights.sizes,
        &blacklisted,
        profile,
    )?;

    let (root, groups) = group_candidates(payloads)?;
    let hash = hash_assignment_vote(&root, &settings);
    debug!(
        epoch = %next_epoch.id,
        %hash,
        %root,
        tracks = weights.tracks.len(),
        bytes = weights.sizes.iter().map(|size| size.0).sum::<u64>(),
        blacklisted = blacklisted.iter().flatten().map(|units| units.0).sum::<u64>(),
        members = members.len(),
        "assignment: candidate built"
    );

    Ok(Some(AssignmentCandidate {
        voting_epoch: state.epoch(),
        target_epoch: next_epoch.id,
        nonce: next_epoch.nonce,
        root,
        settings,
        hash,
        groups,
    }))
}

// Pack who holds each target group's data now into the spooler input format:
// the first n spools of every group, back to back. A group's zeroed positions
// past n are left out, so the spooler has no empty slot there to fill.
//
// The holder of target group t at position p is whoever holds stored spool
// (t, p) today. For a group that is live now that is its own owner, so a group
// that stays live keeps its nodes when the count drops. For a group that is
// new next epoch it is the owner in the group carrying it today, so a group
// split off with data starts where that data already sits and nothing is
// copied. A new group with no data has nothing to keep in place, so it starts
// empty and gets a fresh fill on nodes of its own.
fn current_owners(
    state: &ProtocolState,
    sizes: &[StorageUnits],
    profile: ErasureCode,
) -> Vec<Option<Address>> {
    let width = usize::from(profile.n());
    let live_groups = state.current.epoch.total_groups;
    let mut owners = vec![None; sizes.len() * width];

    for (target, size) in sizes.iter().enumerate() {
        let group = VirtualGroup(target as u64);
        if group.0 >= live_groups && *size == StorageUnits::zero() {
            continue;
        }

        for position in 0..width {
            owners[target * width + position] = state.spool_owner(group.spool_at(position));
        }
    }

    owners
}

// Hand each position freed by an eviction to the first voted standby with
// room under its stake target and no other spool in that target group.
//
// Counting a standby's own target groups keeps its total at or below its
// target, so the spooler's seeded retention keeps every position it takes.
// Positions with no eligible standby keep the evicted owner, which the
// spooler drops since evicted nodes leave the active set.
fn place_standbys(
    state: &ProtocolState,
    members: &[StakedNode],
    counts: &[SpoolCount],
    owners: &mut [Option<Address>],
    profile: ErasureCode,
) {
    let Some(fold_now) = state.fold() else {
        return;
    };
    let width = usize::from(profile.n());
    if width == 0 {
        return;
    }
    let target_groups = owners.len() / width;

    let mut member_index = BTreeMap::new();
    for (index, member) in members.iter().enumerate() {
        member_index.insert(member.node, index);
    }

    let mut held = vec![SpoolCount(0); members.len()];
    for target in 0..target_groups {
        let start = target * width;
        let group_owners = &owners[start..start + width];
        for (position, slot) in group_owners.iter().enumerate() {
            let Some(owner) = *slot else {
                continue;
            };
            if group_owners[..position].contains(&Some(owner)) {
                continue;
            }
            if let Some(&index) = member_index.get(&owner) {
                held[index].0 += 1;
            }
        }
    }

    for target in 0..target_groups {
        let start = target * width;
        for position in 0..width {
            let Some(owner) = owners[start + position] else {
                continue;
            };
            if !state.is_evicted(owner) {
                continue;
            }

            let live_spool = fold_now.live_spool(VirtualGroup(target as u64).spool_at(position));
            for standby in state.get_standbys(live_spool) {
                let Some(&index) = member_index.get(&standby.node) else {
                    continue;
                };
                let Some(&count) = counts.get(index) else {
                    continue;
                };
                if held[index] >= count {
                    continue;
                }
                if owners[start..start + width].contains(&Some(standby.node)) {
                    continue;
                }

                owners[start + position] = Some(standby.node);
                held[index].0 += 1;
                break;
            }
        }
    }
}

// Convert spooler output into payloads the program can verify. The packed
// assignment holds n nodes per group. A payload's arrays are MAX_GROUP_SIZE
// wide, and positions at or past n stay zero.
fn group_payloads(
    target_epoch: EpochNumber,
    assignment: &[Address],
    sizes: &[StorageUnits],
    blacklisted_by_group: &[[StorageUnits; MAX_GROUP_SIZE]],
    profile: ErasureCode,
) -> Result<Vec<AssignmentGroupPayload>, NodeError> {
    let width = usize::from(profile.n());
    let mut payloads = Vec::with_capacity(assignment.len() / width);

    for (group_index, chunk) in assignment.chunks_exact(width).enumerate() {
        let group = GroupIndex(group_index as u64);
        let size = *sizes.get(group_index).ok_or_else(|| {
            NodeError::Store(format!(
                "assignment size missing for target epoch {} group {}",
                target_epoch.0, group.0
            ))
        })?;

        let blacklisted = *blacklisted_by_group.get(group_index).ok_or_else(|| {
            NodeError::Store(format!(
                "assignment blacklisted weights missing for target epoch {} group {}",
                target_epoch.0, group.0
            ))
        })?;

        let mut members = [Address::default(); MAX_GROUP_SIZE];
        for (offset, node) in chunk.iter().enumerate() {
            if blacklisted[offset] > size {
                return Err(NodeError::Store(format!(
                    "assignment blacklisted weight {} exceeds assigned size {} for node {node} group {}",
                    blacklisted[offset].0, size.0, group.0,
                )));
            }
            members[offset] = *node;
        }

        payloads.push(AssignmentGroupPayload::new(group, members, size, blacklisted));
    }

    Ok(payloads)
}

// Hash payloads and attach a Merkle proof to each group.
fn group_candidates(
    payloads: Vec<AssignmentGroupPayload>,
) -> Result<(Hash, Vec<GroupCandidate>), NodeError> {
    let leaves = payloads
        .iter()
        .map(hash_assignment_group_payload)
        .collect::<Vec<_>>();
    // One fold serves the root and every group proof.
    let tree = MerkleLeafTree::new(&leaves, ASSIGNMENT_TREE_HEIGHT)
        .map_err(|e| NodeError::Store(format!("assignment tree: {e:?}")))?;
    let root = tree.root();

    let mut groups = Vec::with_capacity(payloads.len());
    for (index, payload) in payloads.into_iter().enumerate() {
        if payload.group.0 as usize != index {
            return Err(NodeError::Store(format!(
                "assignment group {} is not the {index}th leaf",
                payload.group.0
            )));
        }

        let proof = tree
            .proof_at_n::<ASSIGNMENT_TREE_HEIGHT>(index)
            .map_err(|e| NodeError::Store(format!("assignment proof: {e:?}")))?;

        groups.push(GroupCandidate {
            group: payload.group,
            payload,
            proof,
        });
    }

    Ok((root, groups))
}

// Sum blacklisted active track weight for each assigned spool owner.
fn blacklist_weights<Db: Store>(
    store: &TapeStore<Db>,
    members: &[StakedNode],
    assignment: &[Address],
    target_groups: usize,
    voting_epoch: EpochNumber,
    target_epoch: EpochNumber,
    active_tracks: &[ActiveTrackFootprint],
    profile: ErasureCode,
) -> Result<Option<Vec<[StorageUnits; MAX_GROUP_SIZE]>>, NodeError> {
    let mut entries: HashMap<Address, HashSet<BlacklistEntry>> = HashMap::new();
    for member in members {
        match blacklist_entries_for_assignment(store, member.node, voting_epoch, target_epoch)? {
            BlacklistEntries::Ready(node_entries) => {
                entries.insert(member.node, node_entries);
            }
            BlacklistEntries::Pending { .. } => return Ok(None),
        }
    }

    // Bucketed by the group that carries each track in the target epoch, the
    // same sets the sizes were summed over.
    let mut tracks = vec![Vec::<ActiveTrackFootprint>::new(); target_groups];
    for track in active_tracks {
        let group_index = usize::try_from(track.group.0)
            .map_err(|_| NodeError::Store("active track's group index overflow".into()))?;
        if group_index >= target_groups {
            return Err(NodeError::Store(format!(
                "active track's group {} exceeds target group count {target_groups}",
                track.group.0
            )));
        }
        tracks[group_index].push(*track);
    }

    let width = usize::from(profile.n());
    let mut blacklisted = vec![[StorageUnits::zero(); MAX_GROUP_SIZE]; target_groups];
    for (group_index, chunk) in assignment.chunks_exact(width).enumerate() {
        for (offset, node) in chunk.iter().enumerate() {
            let Some(entries) = entries.get(node) else {
                continue;
            };

            let mut amount = StorageUnits::zero();
            for track in &tracks[group_index] {
                let track_entry = BlacklistEntry::track(track.track);
                let tape_entry = BlacklistEntry::tape(track.tape);
                if entries.contains(&track_entry) || entries.contains(&tape_entry) {
                    amount = amount.checked_add(track.footprint).ok_or_else(|| {
                        NodeError::Store(format!(
                            "blacklisted weight overflow for node {node} group {group_index}"
                        ))
                    })?;
                }
            }
            blacklisted[group_index][offset] = amount;
        }
    }

    Ok(Some(blacklisted))
}

#[cfg(test)]
mod tests {
    use core::mem::size_of;

    use bytemuck::{Zeroable, bytes_of};
    use tape_store_memory::MemoryStore;
    use tape_api::program::tapedrive::{blacklist_pda, TrackAddress};
    use tape_core::snapshot::replay::ReplayableEvent;
    use tape_core::track::data::BlobData;
    use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags, TrackState, ValueKind};
    use tape_core::types::coin::TAPE;
    use tape_core::types::{EpochDuration, SlotNumber, TapeNumber, TrackNumber};
    use tape_protocol::{EpochBundle, Joined};
    use tape_store::ops::{ObjectInfoOps, TapeOps, TrackDataOps, TrackOps};
    use tape_store::types::{ObjectInfo, TapeInfo};

    use super::*;
    use crate::features::store::apply::{apply_event, ApplyParams, DeletePolicy};
    use tape_api::instruction::{build_vote_assignment_ix, VoteAssignment};
    use tape_api::state::{Epoch, Group, System};
    use tape_core::encoding::{RSParams, TAPENET_PROFILE};
    use tape_core::system::verify_assignment_group_payload;
    use tape_core::thresholds::TrustModel;
    use tape_spooler::migrate_sainte_lague;

    /// Spools in a tapenet group.
    const WIDTH: usize = TAPENET_PROFILE.n() as usize;

    fn test_store() -> TapeStore<MemoryStore> {
        TapeStore::new(MemoryStore::new())
    }

    fn member(node: Address) -> StakedNode {
        StakedNode { node, stake: TAPE(1_000) }
    }

    fn active_track(
        track: Address,
        tape: Address,
        group: GroupIndex,
        footprint: u64,
    ) -> ActiveTrackFootprint {
        ActiveTrackFootprint {
            track,
            tape,
            group,
            footprint: StorageUnits::from_bytes(footprint),
        }
    }

    fn put_blacklist_tape(
        store: &TapeStore<MemoryStore>,
        node: Address,
        end_epoch: EpochNumber,
    ) -> Address {
        let blacklist = blacklist_pda(node).0;
        store
            .put_tape(
                blacklist,
                TapeInfo {
                    id: TapeNumber(1),
                    flags: 0,
                    end_epoch,
                    next_track_number: TrackNumber(0),
                    tree_start: TrackNumber(0),
                    authority: Address::default(),
                    delegate: Address::default(),
                    rewind_count: 0,
                    encryption_index: 0,
                },
            )
            .unwrap();
        blacklist
    }

    fn put_blacklist_entry(
        store: &TapeStore<MemoryStore>,
        blacklist: Address,
        number: u64,
        epoch: EpochNumber,
        entry: BlacklistEntry,
    ) {
        let track_number = TrackNumber(number);
        let entry_hash = entry.key();
        let state = CompressedTrack {
            tape: blacklist,
            tape_number: TapeNumber(1),
            key_hash: entry_hash,
            track_number,
            key_kind: KeyKind::System as u8,
            value_kind: ValueKind::Inline as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(size_of::<BlacklistEntry>() as u64),
            group: VirtualGroup(0),
            value_hash: entry_hash,
        };
        let track_address = state.address();

        store.put_track(track_address, state).unwrap();
        store
            .put_track_data(track_address, BlobData::Inline(bytes_of(&entry).to_vec()))
            .unwrap();
        store
            .put_object_info(
                track_address,
                ObjectInfo::Valid {
                    track_address,
                    registered_epoch: epoch,
                    certified_epoch: Some(epoch),
                    slot: tape_core::types::SlotNumber(epoch.0),
                },
            )
            .unwrap();
    }

    fn payload(group: u64, size: u64) -> AssignmentGroupPayload {
        AssignmentGroupPayload::new(
            GroupIndex(group),
            [Address::from([group as u8 + 1; 32]); MAX_GROUP_SIZE],
            StorageUnits::from_bytes(size),
            [StorageUnits::from_bytes(0); MAX_GROUP_SIZE],
        )
    }

    // a 3 of 4 network packs four owners a group for the spooler and pads the
    // payload it votes on back out to the chain's array width
    #[test]
    fn small_network_layout() {
        let profile = ErasureCode::ReedSolomon(RSParams::new(3, 1));
        let nodes: Vec<Address> = (0..4).map(|_| Address::new_unique()).collect();

        let mut groups = Vec::new();
        for id in 0..2u64 {
            let mut group = Group { id: GroupIndex(id), ..Group::zeroed() };
            for (position, node) in nodes.iter().enumerate() {
                group.spools[position].node = *node;
            }
            groups.push(group);
        }
        let epoch = Epoch { total_groups: 2, ..Epoch::zeroed() };
        let state = ProtocolState::new(System::zeroed(), EpochBundle::new(epoch, groups));

        let sizes = [StorageUnits::from_bytes(64); 2];
        let owners = current_owners(&state, &sizes, profile);
        let expected: Vec<Option<Address>> = nodes.iter().chain(&nodes).copied().map(Some).collect();
        assert_eq!(owners, expected);

        let assignment: Vec<Address> = owners.into_iter().flatten().collect();
        let blacklisted = [[StorageUnits::zero(); MAX_GROUP_SIZE]; 2];
        let payloads = group_payloads(EpochNumber(5), &assignment, &sizes, &blacklisted, profile)
            .expect("payloads");

        assert_eq!(payloads.len(), 2);
        for payload in &payloads {
            assert_eq!(payload.members[..4], nodes[..]);
            assert!(payload.members[4..].iter().all(|node| *node == Address::default()));
        }
    }

    const NARROW: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));
    const NARROW_WIDTH: usize = 4;
    /// The narrow network's cap, with room for every node the tests join.
    const NARROW_CAP: u64 = 64;
    /// The first holder's stake. Each later holder has one unit less, so the
    /// order of the next epoch's active set is the holders' own order.
    const TOP_STAKE: u64 = 1_000_000;

    /// A 3 of 4 network of `live` groups, each held by four nodes of its own.
    fn narrow_state(live: u64) -> (ProtocolState, Vec<Vec<Address>>) {
        narrow_state_capped(live, NARROW_CAP)
    }

    /// The same network with at most `cap` nodes in the next epoch's active set.
    fn narrow_state_capped(live: u64, cap: u64) -> (ProtocolState, Vec<Vec<Address>>) {
        let mut groups = Vec::new();
        let mut holders = Vec::new();
        for id in 0..live {
            let nodes: Vec<Address> = (0..NARROW_WIDTH).map(|_| Address::new_unique()).collect();
            let mut group = Group { id: GroupIndex(id), ..Group::zeroed() };
            for (position, node) in nodes.iter().enumerate() {
                group.spools[position].node = *node;
            }
            groups.push(group);
            holders.push(nodes);
        }

        let system = System {
            committee_size: cap,
            live_group_count: live,
            max_epoch_duration: EpochDuration(u64::MAX),
            profile: NARROW.into(),
            trust_model: TrustModel::Permissionless.into(),
            ..System::zeroed()
        };
        let epoch = Epoch { total_groups: live, ..Epoch::zeroed() };
        let state = ProtocolState::new(system, EpochBundle::new(epoch, groups));

        (state, holders)
    }

    /// The settings every holder votes for
    fn vote(groups: u64) -> NodePreferences {
        NodePreferences {
            committee_size: NARROW_CAP,
            spool_groups: groups,
            ..NodePreferences::zeroed()
        }
    }

    fn holders_of(owners: &[Option<Address>], group: usize) -> Vec<Option<Address>> {
        owners[group * NARROW_WIDTH..(group + 1) * NARROW_WIDTH].to_vec()
    }

    fn all(nodes: &[Address]) -> Vec<Option<Address>> {
        nodes.iter().copied().map(Some).collect()
    }

    // groups that stay live keep their nodes when the count drops, and the
    // spooler leaves them there
    #[test]
    fn shrink_keeps_survivors() {
        let (state, holders) = narrow_state(4);
        let sizes = [StorageUnits::from_bytes(64); 2];

        let owners = current_owners(&state, &sizes, NARROW);

        assert_eq!(owners.len(), 2 * NARROW_WIDTH);
        assert_eq!(holders_of(&owners, 0), all(&holders[0]));
        assert_eq!(holders_of(&owners, 1), all(&holders[1]));

        let committee: Vec<StakedNode> = holders
            .iter()
            .flatten()
            .map(|node| member(*node))
            .collect();
        let assignment = migrate_sainte_lague(2, &owners, &committee, &Hash::default(), NARROW)
            .expect("assignment");

        let kept: Vec<Address> = holders[0].iter().chain(&holders[1]).copied().collect();
        assert_eq!(assignment, kept);
    }

    // a new group with data starts on the nodes that hold that data, and one
    // with none is left open for a fresh fill
    #[test]
    fn new_group_inherits_with_bytes() {
        let (state, holders) = narrow_state(2);
        let bytes = StorageUnits::from_bytes(64);
        let sizes = [bytes, bytes, bytes, StorageUnits::zero()];

        let owners = current_owners(&state, &sizes, NARROW);

        // Group 2 is carried by group 0 while two groups are live.
        assert_eq!(holders_of(&owners, 0), all(&holders[0]));
        assert_eq!(holders_of(&owners, 1), all(&holders[1]));
        assert_eq!(holders_of(&owners, 2), all(&holders[0]));
        assert_eq!(holders_of(&owners, 3), vec![None; NARROW_WIDTH]);
    }

    /// Join every current holder to the next epoch and give that epoch a nonce.
    fn with_next_epoch(mut state: ProtocolState, holders: &[Vec<Address>], target: u64) -> ProtocolState {
        state.system.target_group_count = target;
        state.current.epoch.id = EpochNumber(10);
        state.next_epoch = Some(Epoch {
            id: EpochNumber(11),
            nonce: Hash::from([9u8; 32]),
            ..Zeroable::zeroed()
        });

        for (index, node) in holders.iter().flatten().enumerate() {
            let joined = Joined {
                node: *node,
                stake: TAPE(TOP_STAKE - index as u64),
                preferences: vote(target),
            };
            state.apply_join(EpochNumber(11), joined);
        }
        state
    }

    /// A certified inline track of `bytes` in a virtual group, old enough to count.
    const USER_TAPE_NUMBER: TapeNumber = TapeNumber(7);

    fn put_counted_track(
        store: &TapeStore<MemoryStore>,
        tape: Address,
        group: u64,
        bytes: u64,
    ) -> Address {
        let state = CompressedTrack {
            tape,
            tape_number: USER_TAPE_NUMBER,
            key_hash: Hash::new_unique(),
            track_number: TrackNumber(group),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Inline as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(bytes),
            group: VirtualGroup(group),
            value_hash: Hash::new_unique(),
        };
        let track = state.address();

        store.put_track(track, state).unwrap();
        store
            .put_object_info(
                track,
                ObjectInfo::Valid {
                    track_address: track,
                    registered_epoch: EpochNumber(8),
                    certified_epoch: Some(EpochNumber(8)),
                    slot: tape_core::types::SlotNumber(8),
                },
            )
            .unwrap();

        track
    }

    fn user_tape(store: &TapeStore<MemoryStore>) -> Address {
        let tape = Address::new_unique();
        store
            .put_tape(
                tape,
                TapeInfo {
                    id: USER_TAPE_NUMBER,
                    flags: 0,
                    end_epoch: EpochNumber(50),
                    next_track_number: TrackNumber(0),
                    tree_start: TrackNumber(0),
                    authority: Address::default(),
                    delegate: Address::default(),
                    rewind_count: 0,
                    encryption_index: 0,
                },
            )
            .unwrap();
        tape
    }

    /// The nodes a candidate seats in a group, in position order.
    fn seated(candidate: &AssignmentCandidate, group: usize) -> Vec<Address> {
        candidate.groups[group].payload.members[..NARROW_WIDTH].to_vec()
    }

    // with more nodes joined than the cap admits, the nodes past the cap in
    // the order are given no spool
    #[test]
    fn cap_cuts_active_set() {
        let store = test_store();
        let (state, holders) = narrow_state_capped(1, NARROW_WIDTH as u64);
        let state = with_next_epoch(state, &holders, 1);
        let newcomers = [Address::new_unique(), Address::new_unique()];
        for node in newcomers {
            let joined = Joined {
                node,
                stake: TAPE(2 * TOP_STAKE),
                preferences: vote(1),
            };
            state.apply_join(EpochNumber(11), joined);
        }

        let candidate = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        // Six joined and four are active: the newcomers and the two holders
        // with the most stake.
        let members = seated(&candidate, 0);
        assert_eq!(state.next_joined.len(), 6);
        assert!(members.contains(&newcomers[0]));
        assert!(members.contains(&newcomers[1]));
        assert!(members.contains(&holders[0][0]));
        assert!(members.contains(&holders[0][1]));
        assert!(!members.contains(&holders[0][2]));
        assert!(!members.contains(&holders[0][3]));
    }

    // a newcomer with a holder's stake and a lower address stays past the
    // cap, and every holder keeps its spool
    #[test]
    fn tie_keeps_holder() {
        let store = test_store();
        let (state, holders) = narrow_state_capped(1, NARROW_WIDTH as u64);
        let state = with_next_epoch(state, &holders, 1);
        // No unique address is this low.
        let mut low = [0u8; 32];
        low[31] = 1;
        let newcomer = Address::from(low);
        let last = state.next_joined.get(holders[0][3]).expect("joined");
        state.apply_join(EpochNumber(11), Joined { node: newcomer, ..last });

        let candidate = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert!(!state.next_joined.is_active(newcomer));
        assert_eq!(seated(&candidate, 0), holders[0]);
    }

    // the candidate's vote hash covers its root and the settings the holders
    // voted, and the data of the vote sent for it hashes back to that hash
    #[test]
    fn vote_hash_round_trip() {
        let store = test_store();
        let (state, holders) = narrow_state(2);
        let state = with_next_epoch(state, &holders, 2);

        let candidate = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(candidate.settings.spool_groups, 2);
        assert_eq!(candidate.settings.committee_size, NARROW_CAP);
        assert_eq!(candidate.hash, hash_assignment_vote(&candidate.root, &candidate.settings));
        assert_ne!(candidate.hash, candidate.root);

        let ix = build_vote_assignment_ix(
            Address::new_unique(),
            Address::new_unique(),
            candidate.voting_epoch,
            candidate.hash,
            GroupIndex(0),
            0,
            candidate.root,
            candidate.settings,
        );
        let sent = VoteAssignment::try_from_bytes(&ix.data[1..]).expect("vote data");

        assert_eq!(sent.hash, candidate.hash);
        assert_eq!(hash_assignment_vote(&sent.root, &sent.settings), sent.hash);
    }

    // a holder that votes another way moves the settings and with them the
    // vote hash, while the root stays
    #[test]
    fn settings_move_hash() {
        let store = test_store();
        let (state, holders) = narrow_state(2);
        let state = with_next_epoch(state, &holders, 2);
        let before = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        // Every holder now asks for a longest reservation of 52 epochs.
        for joined in state.next_joined.get_active() {
            let preferences = NodePreferences { max_reservation_epochs: 52, ..joined.preferences };
            state.apply_join(EpochNumber(11), Joined { preferences, ..joined });
        }
        let after = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(after.settings.max_reservation_epochs, 52);
        assert_eq!(after.root, before.root);
        assert_ne!(after.hash, before.hash);
    }

    // with no current holder joined to the next epoch the tally has no vote,
    // and no candidate is built
    #[test]
    fn no_votes() {
        let store = test_store();
        let (state, _) = narrow_state(1);
        let state = with_next_epoch(state, &[], 1);
        for _ in 0..NARROW_WIDTH {
            let joined = Joined {
                node: Address::new_unique(),
                stake: TAPE(TOP_STAKE),
                preferences: vote(1),
            };
            state.apply_join(EpochNumber(11), joined);
        }

        let candidate = build_assignment_blocking(&store, &state, NARROW).expect("build");

        assert!(candidate.is_none());
    }

    // four groups going to two: the survivors keep their nodes, each weighs
    // what it carries, and the same inputs give the same root
    #[test]
    fn fewer_groups() {
        let store = test_store();
        let tape = user_tape(&store);
        put_counted_track(&store, tape, 0, 10);
        put_counted_track(&store, tape, 1, 100);
        put_counted_track(&store, tape, 2, 7);
        put_counted_track(&store, tape, 3, 40);

        let (state, holders) = narrow_state(4);
        let state = with_next_epoch(state, &holders, 2);

        let candidate = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        // Virtual group 2 folds onto group 0 and virtual group 3 onto group 1.
        assert_eq!(candidate.groups.len(), 2);
        assert_eq!(candidate.groups[0].payload.size, StorageUnits::from_bytes(17));
        assert_eq!(candidate.groups[1].payload.size, StorageUnits::from_bytes(140));
        assert_eq!(seated(&candidate,0), holders[0]);
        assert_eq!(seated(&candidate,1), holders[1]);

        let again = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");
        assert_eq!(candidate.hash, again.hash);
    }

    // a delete that lands in the voting epoch leaves the candidate as it was
    #[test]
    fn delete_in_voting_epoch() {
        let store = test_store();
        let tape = user_tape(&store);
        put_counted_track(&store, tape, 0, 10);
        let deleted = put_counted_track(&store, tape, 1, 100);

        let (state, holders) = narrow_state(2);
        let state = with_next_epoch(state, &holders, 2);

        let before = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        apply_event(
            &store,
            SlotNumber(100),
            None,
            &ReplayableEvent::DeleteTrack { track: deleted, epoch: EpochNumber(10) },
            ApplyParams::for_profile(NARROW),
            DeletePolicy::NextEpoch,
        )
        .expect("delete applied");

        let after = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(after.groups[1].payload.size, StorageUnits::from_bytes(100));
        assert_eq!(before.hash, after.hash);
    }

    // a delete from an earlier epoch takes the track out of the candidate
    #[test]
    fn delete_before_voting_epoch() {
        let store = test_store();
        let tape = user_tape(&store);
        put_counted_track(&store, tape, 0, 10);
        let deleted = put_counted_track(&store, tape, 1, 100);

        let (state, holders) = narrow_state(2);
        let state = with_next_epoch(state, &holders, 2);

        apply_event(
            &store,
            SlotNumber(100),
            None,
            &ReplayableEvent::DeleteTrack { track: deleted, epoch: EpochNumber(9) },
            ApplyParams::for_profile(NARROW),
            DeletePolicy::NextEpoch,
        )
        .expect("delete applied");

        let candidate = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(candidate.groups[1].payload.size, StorageUnits::zero());
    }

    // an invalidate that lands in the voting epoch leaves the candidate as it
    // was, and so does a delete that follows it
    #[test]
    fn invalidate_in_voting_epoch() {
        let store = test_store();
        let tape = user_tape(&store);
        put_counted_track(&store, tape, 0, 10);
        let invalidated = put_counted_track(&store, tape, 1, 100);

        let (state, holders) = narrow_state(2);
        let state = with_next_epoch(state, &holders, 2);

        let before = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        let events = [
            ReplayableEvent::InvalidateTrack { track: invalidated, epoch: EpochNumber(10) },
            ReplayableEvent::DeleteTrack { track: invalidated, epoch: EpochNumber(10) },
        ];
        for event in events {
            apply_event(
                &store,
                SlotNumber(100),
                None,
                &event,
                ApplyParams::for_profile(NARROW),
                DeletePolicy::NextEpoch,
            )
                .expect("event applied");

            let after = build_assignment_blocking(&store, &state, NARROW)
                .expect("build")
                .expect("a candidate");

            assert_eq!(after.groups[1].payload.size, StorageUnits::from_bytes(100));
            assert_eq!(before.hash, after.hash);
        }
    }

    // an invalidate from an earlier epoch takes the track out of the candidate
    #[test]
    fn invalidate_before_voting_epoch() {
        let store = test_store();
        let tape = user_tape(&store);
        put_counted_track(&store, tape, 0, 10);
        let invalidated = put_counted_track(&store, tape, 1, 100);

        let (state, holders) = narrow_state(2);
        let state = with_next_epoch(state, &holders, 2);

        apply_event(
            &store,
            SlotNumber(100),
            None,
            &ReplayableEvent::InvalidateTrack { track: invalidated, epoch: EpochNumber(9) },
            ApplyParams::for_profile(NARROW),
            DeletePolicy::NextEpoch,
        )
        .expect("invalidate applied");

        let candidate = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(candidate.groups[1].payload.size, StorageUnits::zero());
    }

    fn close_user_tape(tape: Address, epoch: EpochNumber) -> ReplayableEvent {
        ReplayableEvent::CloseTape { tape, id: USER_TAPE_NUMBER, epoch }
    }

    /// A rewind of the user tape past the two tracks the tests below write.
    fn rewind_user_tape(tape: Address, epoch: EpochNumber) -> ReplayableEvent {
        ReplayableEvent::RewindTape {
            tape,
            id: USER_TAPE_NUMBER,
            epoch,
            tree_start: TrackNumber(2),
            rewind_count: 1,
        }
    }

    const TAPE_REMOVALS: [fn(Address, EpochNumber) -> ReplayableEvent; 2] =
        [close_user_tape, rewind_user_tape];

    // a close or a rewind that lands in the voting epoch leaves the candidate as it was
    #[test]
    fn removal_in_voting_epoch() {
        for removal in TAPE_REMOVALS {
            let store = test_store();
            let tape = user_tape(&store);
            put_counted_track(&store, tape, 0, 10);
            put_counted_track(&store, tape, 1, 100);

            let (state, holders) = narrow_state(2);
            let state = with_next_epoch(state, &holders, 2);

            let before = build_assignment_blocking(&store, &state, NARROW)
                .expect("build")
                .expect("a candidate");

            let removal = removal(tape, EpochNumber(10));
            apply_event(
                &store,
                SlotNumber(100),
                None,
                &removal,
                ApplyParams::for_profile(NARROW),
                DeletePolicy::NextEpoch,
            )
                .expect("removal applied");

            let after = build_assignment_blocking(&store, &state, NARROW)
                .expect("build")
                .expect("a candidate");

            assert_eq!(after.groups[0].payload.size, StorageUnits::from_bytes(10));
            assert_eq!(after.groups[1].payload.size, StorageUnits::from_bytes(100));
            assert_eq!(before.hash, after.hash);
        }
    }

    // a close or a rewind from an earlier epoch takes the tape's tracks out of the candidate
    #[test]
    fn removal_before_voting_epoch() {
        for removal in TAPE_REMOVALS {
            let store = test_store();
            let tape = user_tape(&store);
            put_counted_track(&store, tape, 0, 10);
            put_counted_track(&store, tape, 1, 100);

            let (state, holders) = narrow_state(2);
            let state = with_next_epoch(state, &holders, 2);

            let removal = removal(tape, EpochNumber(9));
            apply_event(
                &store,
                SlotNumber(100),
                None,
                &removal,
                ApplyParams::for_profile(NARROW),
                DeletePolicy::NextEpoch,
            )
                .expect("removal applied");

            let candidate = build_assignment_blocking(&store, &state, NARROW)
                .expect("build")
                .expect("a candidate");

            assert_eq!(candidate.groups[0].payload.size, StorageUnits::zero());
            assert_eq!(candidate.groups[1].payload.size, StorageUnits::zero());
        }
    }

    // two groups doubling to four: each new group starts on the nodes that
    // hold its data, so nothing is copied
    #[test]
    fn doubling_copies_nothing() {
        let store = test_store();
        let tape = user_tape(&store);
        put_counted_track(&store, tape, 0, 10);
        put_counted_track(&store, tape, 1, 100);
        put_counted_track(&store, tape, 2, 7);
        put_counted_track(&store, tape, 3, 40);

        let (state, holders) = narrow_state(2);
        let state = with_next_epoch(state, &holders, 4);

        let candidate = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(candidate.groups.len(), 4);
        assert_eq!(candidate.groups[0].payload.size, StorageUnits::from_bytes(10));
        assert_eq!(candidate.groups[2].payload.size, StorageUnits::from_bytes(7));
        assert_eq!(candidate.groups[3].payload.size, StorageUnits::from_bytes(40));

        // Virtual group 2 was carried by group 0 and virtual group 3 by group 1.
        assert_eq!(seated(&candidate,0), holders[0]);
        assert_eq!(seated(&candidate,1), holders[1]);
        assert_eq!(seated(&candidate,2), holders[0]);
        assert_eq!(seated(&candidate,3), holders[1]);
    }

    // a live group with no data keeps its nodes all the same
    #[test]
    fn empty_live_group_keeps_nodes() {
        let (state, holders) = narrow_state(2);
        let sizes = [StorageUnits::zero(); 2];

        let owners = current_owners(&state, &sizes, NARROW);

        assert_eq!(holders_of(&owners, 1), all(&holders[1]));
    }

    // Every group proof has to verify against the root the same call returned,
    // through the same function finalize_group runs on chain rather than through
    // the primitive under it. `verify_assignment_group_payload` derives the leaf
    // and the index from the payload itself, so a proof built at the wrong index
    // fails here where a hand-passed index would have hidden it.
    #[test]
    fn group_proofs_verify_against_the_root() {
        for count in 1..=8u64 {
            let payloads: Vec<_> = (0..count).map(|g| payload(g, 1024 * (g + 1))).collect();
            let (root, groups) = group_candidates(payloads).expect("candidates build");

            assert_eq!(groups.len() as u64, count);
            for (index, candidate) in groups.iter().enumerate() {
                assert_eq!(candidate.group, GroupIndex(index as u64));
                assert!(
                    verify_assignment_group_payload(&root, &candidate.payload, &candidate.proof),
                    "group {index} of {count} failed to verify"
                );
            }

            // A proof from another group must not verify, or the check above
            // would pass on any proof at all.
            if let [first, second, ..] = groups.as_slice() {
                assert!(!verify_assignment_group_payload(
                    &root,
                    &first.payload,
                    &second.proof
                ));
            }
        }
    }

    #[test]
    fn dedupes_track_and_tape() {
        let store = test_store();
        let node = Address::new_unique();
        let other = Address::new_unique();
        let tape = Address::new_unique();
        let track_a = Address::new_unique();
        let track_b = Address::new_unique();
        let target_epoch = EpochNumber(10);
        let blacklist = put_blacklist_tape(&store, node, EpochNumber(20));

        put_blacklist_entry(&store, blacklist, 0, EpochNumber(8), BlacklistEntry::track(track_a));
        put_blacklist_entry(&store, blacklist, 1, EpochNumber(8), BlacklistEntry::tape(tape));

        let active_tracks = vec![
            active_track(track_a, tape, GroupIndex(0), 100),
            active_track(track_b, tape, GroupIndex(0), 200),
        ];
        let mut assignment = vec![other; WIDTH];
        assignment[0] = node;
        let committee = vec![member(node), member(other)];

        let blacklisted = blacklist_weights(
            &store,
            &committee,
            &assignment,
            1,
            EpochNumber(10),
            target_epoch,
            &active_tracks,
            TAPENET_PROFILE,
        )
        .unwrap()
        .unwrap();

        assert_eq!(blacklisted[0][0], StorageUnits::from_bytes(300));
        assert_eq!(blacklisted[0][1], StorageUnits::zero());
    }

    #[test]
    fn expired_tape_zero() {
        let store = test_store();
        let node = Address::new_unique();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let target_epoch = EpochNumber(10);
        let blacklist = put_blacklist_tape(&store, node, target_epoch);

        put_blacklist_entry(&store, blacklist, 0, EpochNumber(8), BlacklistEntry::track(track));

        let active_tracks = vec![active_track(track, tape, GroupIndex(0), 100)];
        let assignment = vec![node; WIDTH];
        let committee = vec![member(node)];

        let blacklisted = blacklist_weights(
            &store,
            &committee,
            &assignment,
            1,
            EpochNumber(10),
            target_epoch,
            &active_tracks,
            TAPENET_PROFILE,
        )
        .unwrap()
        .unwrap();

        assert_eq!(blacklisted[0][0], StorageUnits::zero());
    }

    #[test]
    fn missing_data_defers() {
        let store = test_store();
        let node = Address::new_unique();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let target_epoch = EpochNumber(10);
        let blacklist = put_blacklist_tape(&store, node, EpochNumber(20));
        let track_number = TrackNumber(0);
        let entry = BlacklistEntry::track(track);
        let state = CompressedTrack {
            tape: blacklist,
            tape_number: TapeNumber(1),
            key_hash: entry.key(),
            track_number,
            key_kind: KeyKind::System as u8,
            value_kind: ValueKind::Inline as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(size_of::<BlacklistEntry>() as u64),
            group: VirtualGroup(0),
            value_hash: entry.key(),
        };
        let track_address = state.address();

        store.put_track(track_address, state).unwrap();
        store
            .put_object_info(
                track_address,
                ObjectInfo::Valid {
                    track_address,
                    registered_epoch: EpochNumber(8),
                    certified_epoch: Some(EpochNumber(8)),
                    slot: tape_core::types::SlotNumber(8),
                },
            )
            .unwrap();

        let active_tracks = vec![active_track(track, tape, GroupIndex(0), 100)];
        let assignment = vec![node; WIDTH];
        let committee = vec![member(node)];

        let blacklisted = blacklist_weights(
            &store,
            &committee,
            &assignment,
            1,
            EpochNumber(10),
            target_epoch,
            &active_tracks,
            TAPENET_PROFILE,
        )
        .unwrap();

        assert!(blacklisted.is_none());
    }

    #[test]
    fn current_epoch_skipped() {
        let store = test_store();
        let node = Address::new_unique();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let target_epoch = EpochNumber(10);
        let blacklist = put_blacklist_tape(&store, node, EpochNumber(20));

        put_blacklist_entry(&store, blacklist, 0, EpochNumber(10), BlacklistEntry::track(track));

        let active_tracks = vec![active_track(track, tape, GroupIndex(0), 100)];
        let assignment = vec![node; WIDTH];
        let committee = vec![member(node)];

        let blacklisted = blacklist_weights(
            &store,
            &committee,
            &assignment,
            1,
            EpochNumber(10),
            target_epoch,
            &active_tracks,
            TAPENET_PROFILE,
        )
        .unwrap()
        .unwrap();

        assert_eq!(blacklisted[0][0], StorageUnits::zero());
    }

    fn join_node(state: &ProtocolState, node: Address, stake: u64, target: u64) {
        let joined = Joined {
            node,
            stake: TAPE(stake),
            preferences: vote(target),
        };
        state.apply_join(EpochNumber(11), joined);
    }

    // two standbys split three freed positions by stake and the spooler keeps all three
    #[test]
    fn pool_slack() {
        let store = test_store();
        let (state, holders) = narrow_state(3);
        let state = with_next_epoch(state, &holders, 3);
        let larger = Address::new_unique();
        let smaller = Address::new_unique();
        join_node(&state, larger, 2 * TOP_STAKE, 3);
        join_node(&state, smaller, TOP_STAKE, 3);

        let freed = [
            (holders[0][0], GroupIndex(0).spool_at(0)),
            (holders[1][1], GroupIndex(1).spool_at(1)),
            (holders[2][2], GroupIndex(2).spool_at(2)),
        ];
        for (evicted, spool) in freed {
            state.apply_eviction(EpochNumber(11), evicted);
            state.apply_standby(EpochNumber(10), smaller, spool);
            state.apply_standby(EpochNumber(10), larger, spool);
        }

        let candidate = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(seated(&candidate, 0)[0], larger);
        assert_eq!(seated(&candidate, 1)[1], larger);
        assert_eq!(seated(&candidate, 2)[2], smaller);
        assert_eq!(seated(&candidate, 0)[1..], holders[0][1..]);
        assert_eq!(seated(&candidate, 1)[0], holders[1][0]);
        assert_eq!(seated(&candidate, 1)[2..], holders[1][2..]);
        assert_eq!(seated(&candidate, 2)[..2], holders[2][..2]);
        assert_eq!(seated(&candidate, 2)[3], holders[2][3]);
    }

    // a standby whose own groups meet its target leaves the freed position to the fill
    #[test]
    fn pool_no_room() {
        let store = test_store();
        let (state, holders) = narrow_state(2);
        let state = with_next_epoch(state, &holders, 2);
        let standby = holders[1][0];
        let filler = Address::new_unique();
        join_node(&state, filler, TOP_STAKE, 2);
        state.apply_eviction(EpochNumber(11), holders[0][0]);
        state.apply_standby(EpochNumber(10), standby, GroupIndex(0).spool_at(0));

        let candidate = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(seated(&candidate, 0)[0], filler);
        assert_eq!(seated(&candidate, 1)[0], standby);
        assert!(!seated(&candidate, 0).contains(&standby));
    }

    // a standby that already holds a spool in the freed group is passed over
    #[test]
    fn pool_one_group() {
        let store = test_store();
        let (state, holders) = narrow_state(2);
        let state = with_next_epoch(state, &holders, 2);
        let in_group = holders[0][1];
        let backup = Address::new_unique();
        join_node(&state, in_group, 4 * TOP_STAKE, 2);
        join_node(&state, backup, TOP_STAKE, 2);
        state.apply_eviction(EpochNumber(11), holders[0][0]);
        state.apply_eviction(EpochNumber(11), holders[1][0]);
        state.apply_standby(EpochNumber(10), in_group, GroupIndex(0).spool_at(0));
        state.apply_standby(EpochNumber(10), backup, GroupIndex(0).spool_at(0));

        let candidate = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(seated(&candidate, 0)[0], backup);
        assert_eq!(seated(&candidate, 0)[1], in_group);
        assert_eq!(seated(&candidate, 1)[0], in_group);
    }

    // a standby past the committee cap is skipped for the next active standby
    #[test]
    fn pool_outside_active() {
        let store = test_store();
        let (state, holders) = narrow_state_capped(2, 8);
        let state = with_next_epoch(state, &holders, 2);
        let filler = Address::new_unique();
        let active_standby = Address::new_unique();
        let outside_standby = Address::new_unique();
        state.apply_eviction(EpochNumber(11), holders[0][0]);
        state.apply_eviction(EpochNumber(11), holders[1][0]);
        join_node(&state, filler, 800_000, 2);
        join_node(&state, active_standby, 700_000, 2);
        join_node(&state, outside_standby, 600_000, 2);
        state.apply_standby(EpochNumber(10), outside_standby, GroupIndex(0).spool_at(0));
        state.apply_standby(EpochNumber(10), active_standby, GroupIndex(0).spool_at(0));

        let candidate = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert!(!state.next_joined.is_active(outside_standby));
        assert_eq!(seated(&candidate, 0)[0], active_standby);
        assert_eq!(seated(&candidate, 1)[0], filler);
    }

    // a holder that simply missed joining frees nothing for a standby
    #[test]
    fn pool_not_evicted() {
        let store = test_store();
        let (state, holders) = narrow_state(2);
        let state = with_next_epoch(state, &[], 2);
        for (group_index, group) in holders.iter().enumerate() {
            for (position, node) in group.iter().enumerate() {
                if position == 0 {
                    continue;
                }
                let stake = TOP_STAKE - (group_index * NARROW_WIDTH + position) as u64;
                join_node(&state, *node, stake, 2);
            }
        }
        let other = Address::from([1u8; 32]);
        let standby = Address::from([255u8; 32]);
        join_node(&state, other, TOP_STAKE, 2);
        join_node(&state, standby, TOP_STAKE, 2);

        let without_vote = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        state.apply_standby(EpochNumber(10), standby, GroupIndex(0).spool_at(0));
        let before_evict = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(before_evict.root, without_vote.root);
        assert_eq!(seated(&before_evict, 0)[0], other);
        assert_eq!(seated(&before_evict, 1)[0], standby);

        state.apply_eviction(EpochNumber(11), holders[0][0]);
        let after_evict = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(seated(&after_evict, 0)[0], standby);
    }

    // a group split frees both halves of an evicted position and one standby takes both
    #[test]
    fn pool_split() {
        let store = test_store();
        let tape = user_tape(&store);
        put_counted_track(&store, tape, 0, 10);
        put_counted_track(&store, tape, 1, 100);
        put_counted_track(&store, tape, 2, 7);
        put_counted_track(&store, tape, 3, 40);

        let (state, holders) = narrow_state(2);
        let state = with_next_epoch(state, &holders, 4);
        let other = Address::from([1u8; 32]);
        let standby = Address::from([255u8; 32]);
        join_node(&state, other, TOP_STAKE, 4);
        join_node(&state, standby, TOP_STAKE, 4);
        state.apply_eviction(EpochNumber(11), holders[0][0]);
        state.apply_eviction(EpochNumber(11), holders[1][0]);
        state.apply_standby(EpochNumber(10), standby, GroupIndex(0).spool_at(0));

        let candidate = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(seated(&candidate, 0)[0], standby);
        assert_eq!(seated(&candidate, 2)[0], standby);
        assert_eq!(seated(&candidate, 1)[0], other);
        assert_eq!(seated(&candidate, 3)[0], other);
    }

    // a freed position in a retiring group frees nothing when the group count drops
    #[test]
    fn pool_halving() {
        let store = test_store();
        let tape = user_tape(&store);
        put_counted_track(&store, tape, 0, 10);
        put_counted_track(&store, tape, 1, 100);
        put_counted_track(&store, tape, 2, 7);
        put_counted_track(&store, tape, 3, 40);

        let (state, holders) = narrow_state(4);
        let state = with_next_epoch(state, &holders, 2);
        let standby = Address::new_unique();
        join_node(&state, standby, TOP_STAKE + 100, 2);
        state.apply_eviction(EpochNumber(11), holders[2][0]);

        let without_vote = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        state.apply_standby(EpochNumber(10), standby, GroupIndex(2).spool_at(0));
        let with_vote = build_assignment_blocking(&store, &state, NARROW)
            .expect("build")
            .expect("a candidate");

        assert_eq!(with_vote.root, without_vote.root);
        assert_eq!(seated(&with_vote, 0), holders[0]);
        assert_eq!(seated(&with_vote, 1)[3], standby);
    }

    // the same standby votes and evictions in opposite arrival orders build the same root
    #[test]
    fn pool_order_free() {
        let store = test_store();
        let (base, holders) = narrow_state(3);
        let state_a = with_next_epoch(base, &holders, 3);
        let mut state_b = ProtocolState::new(state_a.system, state_a.current.clone());
        state_b = with_next_epoch(state_b, &holders, 3);

        let first = Address::new_unique();
        let second = Address::new_unique();
        let third = Address::new_unique();
        for state in [&state_a, &state_b] {
            join_node(state, first, 2 * TOP_STAKE, 3);
            join_node(state, second, TOP_STAKE, 3);
            join_node(state, third, TOP_STAKE, 3);
        }

        let evictions = [holders[0][0], holders[1][1], holders[2][2]];
        let standby_votes = [
            (first, GroupIndex(0).spool_at(0)),
            (second, GroupIndex(0).spool_at(0)),
            (third, GroupIndex(0).spool_at(0)),
            (first, GroupIndex(1).spool_at(1)),
            (second, GroupIndex(1).spool_at(1)),
            (third, GroupIndex(2).spool_at(2)),
            (second, GroupIndex(2).spool_at(2)),
        ];

        for node in evictions {
            state_a.apply_eviction(EpochNumber(11), node);
        }
        for (standby, spool) in standby_votes {
            state_a.apply_standby(EpochNumber(10), standby, spool);
        }

        for (standby, spool) in standby_votes.into_iter().rev() {
            state_b.apply_standby(EpochNumber(10), standby, spool);
        }
        for node in evictions.into_iter().rev() {
            state_b.apply_eviction(EpochNumber(11), node);
        }

        let candidate_a = build_assignment_blocking(&store, &state_a, NARROW)
            .expect("build a")
            .expect("candidate a");
        let candidate_b = build_assignment_blocking(&store, &state_b, NARROW)
            .expect("build b")
            .expect("candidate b");

        assert_eq!(candidate_a.root, candidate_b.root);
        assert_eq!(candidate_a.hash, candidate_b.hash);
        assert_eq!(seated(&candidate_a, 0)[0], first);
    }
}
