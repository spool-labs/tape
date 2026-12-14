use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytemuck::Zeroable;
use tape_api::state::{Epoch, Group, System};
use tape_core::erasure::MAX_GROUP_SIZE;
use tape_core::snapshot::replay::{ReplayableEvent, SnapshotEntry};
use tape_core::spooler::{GroupFold, GroupIndex, VirtualGroup, VIRTUAL_GROUP_COUNT};
use tape_core::system::{EpochPhase, Spool};
use tape_core::types::network::NetworkAddress;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_core::types::{BitmapRead, BitmapWrite, EpochNumber, SpoolCount, SpoolIndex};
use tape_crypto::Address;

use crate::state::joined::{Joined, JoinedSet};
use crate::state::standby::StandbyPool;

/// On-chain state for one epoch, normalized for off-chain protocol use.
///
/// The holders are indexed from the groups once, so the two never disagree.
/// A clone shares both until `mark_synced` changes a group.
#[derive(Debug, Clone)]
pub struct EpochBundle {
    pub epoch: Epoch,
    groups: Arc<Vec<Group>>,
    holders: Arc<BTreeMap<Address, Holder>>,
}

/// A node that holds a spool in one epoch, as that epoch's Group accounts list it
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Holder {
    /// The Node account's address
    pub node: Address,

    /// The node's vote authority in the first group that lists it
    pub vote_authority: Address,

    /// The node's network address in the first group that lists it
    pub network_address: NetworkAddress,

    /// The node's TLS key in the first group that lists it
    pub network_tls: NetworkTlsPubkey,

    /// The node holds this many live spools in the epoch, which is its weight
    /// in the settings tally
    pub spools: SpoolCount,
}

/// Snapshot of on-chain protocol state.
///
/// This is address-first. `NodeId` remains useful for logs and local node
/// metadata, but peer routing and spool ownership are keyed by node account
/// `Address`.
///
/// A node is a member of the current or the previous epoch when it holds a
/// spool in that epoch's Group accounts. The next epoch has no groups yet, so
/// its members are the active set of `next_joined`.
///
/// `has_closed_joins` is true once `next_joined` holds every join the commit
/// closed. A node sets it when it handles the commit's block. A fetched
/// state starts without it in any phase, since its joins are still to come
/// from the node's events.
#[derive(Debug, Clone)]
pub struct ProtocolState {
    pub system: System,
    pub current: EpochBundle,
    pub previous: Option<EpochBundle>,
    pub next_epoch: Option<Epoch>,
    pub next_joined: Arc<JoinedSet>,
    pub standbys: Arc<StandbyPool>,
    pub has_closed_joins: bool,
    pub candidate_epoch: Option<Epoch>,
    pub verified_at: Freshness,
}

/// When a snapshot was last verified against the chain.
///
/// Interior mutability, because verification re-confirms the snapshot already
/// in hand: a holder marks it fresh in place rather than swapping in a copy
/// that differs only by a timestamp.
#[derive(Debug, Default)]
pub struct Freshness(AtomicU64);

impl Clone for Freshness {
    fn clone(&self) -> Self {
        Self(AtomicU64::new(self.0.load(Ordering::Relaxed)))
    }
}

impl Default for EpochBundle {
    fn default() -> Self {
        Self::new(Epoch::zeroed(), Vec::new())
    }
}

impl Default for ProtocolState {
    fn default() -> Self {
        Self::new(System::zeroed(), EpochBundle::default())
    }
}

impl ProtocolState {
    /// Build the state of one epoch, with no node joined to the next one yet
    ///
    /// The next epoch's active set is cut at the system's committee size,
    /// which is the cap while that epoch's assignment is built.
    pub fn new(system: System, current: EpochBundle) -> Self {
        Self {
            system,
            current,
            previous: None,
            next_epoch: None,
            next_joined: Arc::new(JoinedSet::new(system.committee_size)),
            standbys: Arc::new(StandbyPool::new()),
            has_closed_joins: false,
            candidate_epoch: None,
            verified_at: Freshness::default(),
        }
    }

    /// Age since this state was last verified against the chain.
    ///
    /// State that was never verified is infinitely old, so a default snapshot
    /// can never pass a freshness check.
    pub fn age(&self) -> Duration {
        match self.verified_at.0.load(Ordering::Relaxed) {
            0 => Duration::MAX,
            verified => Duration::from_millis(monotonic_ms().saturating_sub(verified)),
        }
    }

    /// Mark this state as freshly verified against the chain.
    pub fn touch(&self) {
        self.verified_at.0.store(monotonic_ms(), Ordering::Relaxed);
    }

    /// Drop the freshness mark, forcing the next reader to verify against the chain.
    pub fn invalidate(&self) {
        self.verified_at.0.store(0, Ordering::Relaxed);
    }

    /// The current epoch number.
    pub fn epoch(&self) -> EpochNumber {
        self.current.epoch.id
    }

    /// The current epoch phase.
    pub fn phase(&self) -> EpochPhase {
        EpochPhase::try_from(self.current.epoch.state.phase).unwrap_or(EpochPhase::Unknown)
    }

    /// The current epoch's nonce, used for group assignments
    pub fn nonce(&self) -> tape_crypto::Hash {
        self.current.epoch.nonce
    }

    /// Find a node that holds a spool in the current epoch.
    pub fn find_holder(&self, node: Address) -> Option<&Holder> {
        self.current.find_holder(node)
    }

    /// Find a node that held a spool in the previous epoch.
    pub fn find_holder_prev(&self, node: Address) -> Option<&Holder> {
        self.previous.as_ref()?.find_holder(node)
    }

    /// True if `node` holds a spool in the current or the previous epoch, or
    /// is in the next epoch's active set.
    pub fn is_committee_peer(&self, node: Address) -> bool {
        self.find_holder(node).is_some()
            || self.find_holder_prev(node).is_some()
            || self.next_joined.is_active(node)
    }

    /// Record a join event. True when it joined the node to the next epoch,
    /// which is the only epoch a join can still change.
    ///
    /// The set orders a node that holds a spool in the current epoch ahead of
    /// an equal stake that holds none. This call reads that from the current
    /// epoch's holders, so a state's set is filled through it.
    pub fn apply_join(&self, epoch: EpochNumber, joined: Joined) -> bool {
        if epoch != self.epoch().next() {
            return false;
        }
        let is_holder = self.find_holder(joined.node).is_some();
        self.next_joined.insert(joined, is_holder);
        true
    }

    /// Record an eviction event. True when the eviction is new for the next
    /// epoch.
    pub fn apply_eviction(&self, epoch: EpochNumber, node: Address) -> bool {
        epoch == self.epoch().next() && self.next_joined.remove(node)
    }

    /// Record a landed standby vote. True when the vote is new for the current
    /// epoch.
    pub fn apply_standby(&self, epoch: EpochNumber, standby: Address, spool: SpoolIndex) -> bool {
        epoch == self.epoch() && self.standbys.insert(standby, spool)
    }

    /// True when the node was evicted from the next epoch
    pub fn is_evicted(&self, node: Address) -> bool {
        self.next_joined.is_evicted(node)
    }

    /// The standbys voted for live spool `spool` that are in the next epoch's
    /// active set, ordered by join stake descending then address ascending
    pub fn get_standbys(&self, spool: SpoolIndex) -> Vec<Joined> {
        let mut active = Vec::new();
        for node in self.standbys.standbys_for_spool(spool) {
            if !self.next_joined.is_active(node) {
                continue;
            }
            if let Some(joined) = self.next_joined.get(node) {
                active.push(joined);
            }
        }
        active.sort_by(|left, right| {
            right
                .stake
                .cmp(&left.stake)
                .then(left.node.as_bytes().cmp(right.node.as_bytes()))
        });
        active
    }

    /// The live spools voted for `node`, sorted, or empty when `node` is
    /// outside the next epoch's active set
    pub fn get_standby_spools(&self, node: Address) -> Vec<SpoolIndex> {
        if !self.next_joined.is_active(node) {
            return Vec::new();
        }
        self.standbys.spools_for_standby(node)
    }

    /// Replay the current epoch's stored events into the next epoch's
    /// joined set and the current epoch's standby pool, in block order
    ///
    /// A fetched state has no joins, evictions or standbys. A node that comes
    /// up fetches its state, then calls this once with its event log for the
    /// current epoch.
    pub fn replay_events(&self, entries: &[SnapshotEntry]) {
        for entry in entries {
            for record in &entry.records {
                self.replay_event(&record.event);
            }
        }
    }

    /// Where each virtual group lives in the current epoch, once a group is live.
    pub fn fold(&self) -> Option<GroupFold> {
        self.current.fold()
    }

    /// Where each virtual group lived in the previous epoch.
    pub fn fold_prev(&self) -> Option<GroupFold> {
        self.previous.as_ref()?.fold()
    }

    /// Where each virtual group lived as of `epoch`, current or previous
    pub fn fold_at(&self, epoch: EpochNumber) -> Option<GroupFold> {
        Some(self.groups_at(epoch)?.fold)
    }

    /// Where each virtual group will live at the next epoch's group count.
    pub fn fold_next(&self) -> Option<GroupFold> {
        GroupFold::new(self.system.target_group_count)
    }

    /// The live group that carries a virtual group in the current epoch.
    pub fn live_group(&self, group: VirtualGroup) -> Option<GroupIndex> {
        self.current_groups()?.live_group(group)
    }

    /// A live group's own virtual group, or nothing for a group that isn't
    /// live in the current epoch.
    pub fn virtual_group(&self, group: GroupIndex) -> Option<VirtualGroup> {
        self.fold()?.virtual_group(group)
    }

    /// A live group's own virtual group as of `epoch`, current or previous
    pub fn virtual_group_at(&self, epoch: EpochNumber, group: GroupIndex) -> Option<VirtualGroup> {
        self.fold_at(epoch)?.virtual_group(group)
    }

    /// List the stored spools a live spool carries in the current epoch, its own first.
    pub fn carried_spools(&self, spool: SpoolIndex) -> Vec<SpoolIndex> {
        self.fold()
            .map(|fold| fold.carried_spools(spool))
            .unwrap_or_default()
    }

    /// Find a current-epoch group account by index.
    pub fn group(&self, group: GroupIndex) -> Option<&Group> {
        group_inner(self.current.groups(), group)
    }

    /// Find a previous-epoch group account by index.
    pub fn group_prev(&self, group: GroupIndex) -> Option<&Group> {
        group_inner(self.previous.as_ref()?.groups(), group)
    }

    /// Find the current-epoch assignment that holds a stored spool.
    pub fn spool(&self, spool: SpoolIndex) -> Option<&Spool> {
        self.current_groups()?.spool(spool)
    }

    /// Find the previous-epoch assignment that held a stored spool.
    pub fn spool_prev(&self, spool: SpoolIndex) -> Option<&Spool> {
        self.previous_groups()?.spool(spool)
    }

    /// Iterate a virtual group's stored spools with their current-epoch assignments.
    pub fn spools_in_group(
        &self,
        group: VirtualGroup,
    ) -> Option<impl Iterator<Item = (SpoolIndex, &Spool)> + '_> {
        self.current_groups()?.spools_in_group(group)
    }

    /// Iterate a virtual group's stored spools with their previous-epoch assignments.
    pub fn spools_in_group_prev(
        &self,
        group: VirtualGroup,
    ) -> Option<impl Iterator<Item = (SpoolIndex, &Spool)> + '_> {
        self.previous_groups()?.spools_in_group(group)
    }

    /// Find the stored spool of a virtual group that a node holds in the current epoch.
    pub fn spool_for_node_in_group(
        &self,
        group: VirtualGroup,
        node: Address,
    ) -> Option<(SpoolIndex, &Spool)> {
        self.current_groups()?.spool_for_node_in_group(group, node)
    }

    /// Find the stored spool of a virtual group that a node held in the previous epoch.
    pub fn spool_for_node_in_group_prev(
        &self,
        group: VirtualGroup,
        node: Address,
    ) -> Option<(SpoolIndex, &Spool)> {
        self.previous_groups()?.spool_for_node_in_group(group, node)
    }

    /// Which node holds this stored spool in the current epoch?
    pub fn spool_owner(&self, spool: SpoolIndex) -> Option<Address> {
        self.spool(spool)
            .and_then(|spool| assigned_node(spool.node))
    }

    /// Which node held this stored spool in the previous epoch?
    pub fn spool_owner_prev(&self, spool: SpoolIndex) -> Option<Address> {
        self.spool_prev(spool)
            .and_then(|spool| assigned_node(spool.node))
    }

    /// All stored spools a node carries in the current epoch: one per track
    /// group folded onto each live spool it is assigned.
    pub fn member_spools(&self, node: Address) -> Vec<SpoolIndex> {
        self.current_groups()
            .map(|groups| groups.member_spools(node))
            .unwrap_or_default()
    }

    /// All stored spools a node carried in the previous epoch.
    pub fn member_spools_prev(&self, node: Address) -> Vec<SpoolIndex> {
        self.previous_groups()
            .map(|groups| groups.member_spools(node))
            .unwrap_or_default()
    }

    /// The live spools assigned to a node in the current epoch, as the chain counts them.
    pub fn member_live_spools(&self, node: Address) -> Vec<SpoolIndex> {
        self.current_groups()
            .map(|groups| groups.member_live_spools(node))
            .unwrap_or_default()
    }

    /// Map each stored spool of a virtual group to the node that holds it.
    pub fn group_peers(&self, group: VirtualGroup) -> Vec<(SpoolIndex, Address)> {
        group_peers_inner(self.spools_in_group(group))
    }

    /// Map each stored spool of a virtual group to the node that held it in the previous epoch.
    pub fn group_peers_prev(&self, group: VirtualGroup) -> Vec<(SpoolIndex, Address)> {
        group_peers_inner(self.spools_in_group_prev(group))
    }

    /// Every node that may hold a virtual group's data: this epoch's holders,
    /// then last epoch's.
    ///
    /// A node that held the group last epoch keeps serving it for one more,
    /// which covers a reader while the new holders pull.
    pub fn group_peers_with_prev(&self, group: VirtualGroup) -> Vec<(SpoolIndex, Address)> {
        let mut peers = self.group_peers(group);
        for peer in self.group_peers_prev(group) {
            if !peers.contains(&peer) {
                peers.push(peer);
            }
        }
        peers
    }

    /// Count unique nodes that hold a virtual group in the current epoch.
    pub fn group_member_count(&self, group: VirtualGroup) -> usize {
        self.current_groups()
            .map(|groups| groups.member_count(group))
            .unwrap_or_default()
    }

    /// Count unique nodes that held a virtual group in the previous epoch.
    pub fn group_member_count_prev(&self, group: VirtualGroup) -> usize {
        self.previous_groups()
            .map(|groups| groups.member_count(group))
            .unwrap_or_default()
    }

    fn replay_event(&self, event: &ReplayableEvent) {
        match event {
            ReplayableEvent::JoinCommittee { node, stake, preferences, activation_epoch, .. } => {
                let joined = Joined { node: *node, stake: *stake, preferences: *preferences };
                self.apply_join(*activation_epoch, joined);
            }
            ReplayableEvent::NodeEvicted { node, target_epoch } => {
                self.apply_eviction(*target_epoch, *node);
            }
            ReplayableEvent::StandbyVoted { standby, spool, epoch } => {
                self.apply_standby(*epoch, *standby, *spool);
            }
            ReplayableEvent::Track(_)
            | ReplayableEvent::BlockProposed { .. }
            | ReplayableEvent::DeleteTrack { .. }
            | ReplayableEvent::InvalidateTrack { .. }
            | ReplayableEvent::AdvanceEpoch { .. }
            | ReplayableEvent::SyncSpool { .. }
            | ReplayableEvent::ReserveTape { .. }
            | ReplayableEvent::CloseTape { .. }
            | ReplayableEvent::ExtendTape { .. }
            | ReplayableEvent::RegisterNode { .. }
            | ReplayableEvent::SnapshotFinalized { .. }
            | ReplayableEvent::AssignmentFinalized { .. }
            | ReplayableEvent::StakeDeposited { .. }
            | ReplayableEvent::StakeUnlockRequested { .. }
            | ReplayableEvent::StakeWithdrawn { .. }
            | ReplayableEvent::VoteProposed { .. }
            | ReplayableEvent::VoteRecorded { .. }
            | ReplayableEvent::SetTapeDelegate { .. }
            | ReplayableEvent::RewindTape { .. }
            | ReplayableEvent::RenewTape { .. }
            | ReplayableEvent::PermissionCreated(_)
            | ReplayableEvent::PermissionClosed(_)
            | ReplayableEvent::TapeKeyRotated { .. }
            | ReplayableEvent::SetNodeName { .. }
            | ReplayableEvent::SetNodeNetworkAddress { .. }
            | ReplayableEvent::SetNodeNetworkTls { .. }
            | ReplayableEvent::SetNodeVoteAuthority { .. }
            | ReplayableEvent::SetNodeAuthority { .. }
            | ReplayableEvent::SetNodeCommissionRate { .. }
            | ReplayableEvent::SetNodePreference { .. } => {}
        }
    }

    fn current_groups(&self) -> Option<EpochGroups<'_>> {
        EpochGroups::of(&self.current)
    }

    fn previous_groups(&self) -> Option<EpochGroups<'_>> {
        EpochGroups::of(self.previous.as_ref()?)
    }

    /// The groups as of `epoch`, or nothing once the state no longer holds it
    fn groups_at(&self, epoch: EpochNumber) -> Option<EpochGroups<'_>> {
        if epoch == self.epoch() {
            return self.current_groups();
        }
        match &self.previous {
            Some(previous) if previous.epoch.id == epoch => self.previous_groups(),
            Some(_) | None => None,
        }
    }
}

impl EpochBundle {
    /// Build one epoch's bundle and index the holders its groups list
    pub fn new(epoch: Epoch, groups: Vec<Group>) -> Self {
        let holders = index_holders(&groups);
        Self {
            epoch,
            groups: Arc::new(groups),
            holders: Arc::new(holders),
        }
    }

    /// The epoch's Group accounts.
    pub fn groups(&self) -> &[Group] {
        &self.groups
    }

    /// Every node that holds a spool in this epoch, in address order.
    pub fn holders(&self) -> impl Iterator<Item = &Holder> + '_ {
        self.holders.values()
    }

    /// Find a node that holds a spool in this epoch.
    pub fn find_holder(&self, node: Address) -> Option<&Holder> {
        self.holders.get(&node)
    }

    /// Count the nodes that hold a spool in this epoch.
    pub fn holder_count(&self) -> usize {
        self.holders.len()
    }

    /// Mark one spool of a group as synced. False when the bundle has no
    /// such group or the group has no such position.
    pub fn mark_synced(&mut self, group: GroupIndex, position: usize) -> bool {
        if position >= MAX_GROUP_SIZE {
            return false;
        }
        let Some(index) = self.groups.iter().position(|candidate| candidate.id == group) else {
            return false;
        };

        // A set bit needs no write, so the groups stay shared with every clone.
        if !self.groups[index].synced.is_set(position) {
            Arc::make_mut(&mut self.groups)[index].synced.set(position);
        }
        true
    }

    /// Where each virtual group lives in this epoch, once a group is live.
    ///
    /// The epoch's own group count decides it.
    pub fn fold(&self) -> Option<GroupFold> {
        GroupFold::new(self.epoch.total_groups)
    }
}

/// One epoch's group accounts with the fold that routes a virtual group to them
#[derive(Clone, Copy)]
struct EpochGroups<'a> {
    groups: &'a [Group],
    fold: GroupFold,
}

impl<'a> EpochGroups<'a> {
    fn of(bundle: &'a EpochBundle) -> Option<Self> {
        Some(Self {
            groups: bundle.groups(),
            fold: bundle.fold()?,
        })
    }

    // No leaf carries a virtual group past the range, so nobody holds one.
    fn live_group(&self, group: VirtualGroup) -> Option<GroupIndex> {
        (group.0 < VIRTUAL_GROUP_COUNT).then(|| self.fold.live_group(group))
    }

    // A group's array is as wide as the widest group. A network with n spools per
    // group assigns the first n and leaves the rest zeroed, so skipping unassigned
    // positions stops every walk at n.
    fn spool(&self, spool: SpoolIndex) -> Option<&'a Spool> {
        let group = VirtualGroup::containing(spool);
        let position = group.position_of(spool)?;
        group_inner(self.groups, self.live_group(group)?)?
            .spools
            .get(position)
            .filter(|spool| assigned_node(spool.node).is_some())
    }

    // The live group's assignments, each under the virtual group's own spool index.
    fn spools_in_group(
        &self,
        group: VirtualGroup,
    ) -> Option<impl Iterator<Item = (SpoolIndex, &'a Spool)> + 'a> {
        Some(
            group_inner(self.groups, self.live_group(group)?)?
                .spools
                .iter()
                .enumerate()
                .filter(|(_, spool)| assigned_node(spool.node).is_some())
                .map(move |(position, spool)| (group.spool_at(position), spool)),
        )
    }

    fn spool_for_node_in_group(
        &self,
        group: VirtualGroup,
        node: Address,
    ) -> Option<(SpoolIndex, &'a Spool)> {
        assigned_node(node)?;

        self.spools_in_group(group)?
            .find(|(_, spool)| spool.node == node)
    }

    fn member_live_spools(&self, node: Address) -> Vec<SpoolIndex> {
        if assigned_node(node).is_none() {
            return Vec::new();
        }

        self.groups
            .iter()
            .flat_map(|group| {
                group
                    .spools
                    .iter()
                    .enumerate()
                    .filter(move |(_, spool)| spool.node == node)
                    .map(move |(position, _)| group.id.spool_at(position))
            })
            .collect()
    }

    fn member_spools(&self, node: Address) -> Vec<SpoolIndex> {
        self.member_live_spools(node)
            .into_iter()
            .flat_map(|spool| self.fold.carried_spools(spool))
            .collect()
    }

    fn member_count(&self, group: VirtualGroup) -> usize {
        self.live_group(group)
            .and_then(|live| group_inner(self.groups, live))
            .map(|group| {
                group
                    .spools
                    .iter()
                    .filter_map(|spool| assigned_node(spool.node))
                    .collect::<HashSet<_>>()
                    .len()
            })
            .unwrap_or_default()
    }
}

// The address and keys come from the first group that lists the node. A node
// that changed them between two finalized groups is reached at the earlier
// values until the next epoch.
fn index_holders(groups: &[Group]) -> BTreeMap<Address, Holder> {
    let mut holders = BTreeMap::new();
    for group in groups {
        for spool in &group.spools {
            if assigned_node(spool.node).is_none() {
                continue;
            }
            let holder = holders.entry(spool.node).or_insert(Holder {
                node: spool.node,
                vote_authority: spool.vote_authority,
                network_address: spool.network_address,
                network_tls: spool.network_tls,
                spools: SpoolCount(0),
            });
            holder.spools.0 += 1;
        }
    }
    holders
}

fn group_inner(groups: &[Group], group: GroupIndex) -> Option<&Group> {
    groups.iter().find(|candidate| candidate.id == group)
}

fn group_peers_inner<'a>(
    spools: Option<impl Iterator<Item = (SpoolIndex, &'a Spool)>>,
) -> Vec<(SpoolIndex, Address)> {
    spools
        .map(|spools| {
            spools
                .filter_map(|(spool_index, spool)| {
                    assigned_node(spool.node).map(|node| (spool_index, node))
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

fn assigned_node(node: Address) -> Option<Address> {
    (node != Address::default()).then_some(node)
}

/// Monotonic milliseconds since the first call in this process, offset by one
/// so that zero stays available to mean never verified.
fn monotonic_ms() -> u64 {
    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    ORIGIN.get_or_init(Instant::now).elapsed().as_millis() as u64 + 1
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytemuck::Zeroable;
    use tape_core::erasure::MAX_GROUP_SIZE;
    use tape_core::snapshot::replay::ReplayRecord;
    use tape_core::system::{NodePreferences, Spool};
    use tape_core::types::coin::TAPE;
    use tape_core::types::SlotNumber;
    use tape_crypto::tx::Txid;
    use tape_crypto::Hash;

    fn address(byte: u8) -> Address {
        let mut bytes = [0u8; 32];
        bytes[0] = byte;
        Address::new(bytes)
    }

    fn joined(node: Address, stake: u64) -> Joined {
        Joined {
            node,
            stake: TAPE(stake),
            preferences: NodePreferences::zeroed(),
        }
    }

    fn group(epoch: EpochNumber, id: GroupIndex, owners: &[Address]) -> Group {
        group_of(epoch, id, owners, MAX_GROUP_SIZE)
    }

    /// A group whose first `width` spools cycle through `owners`.
    fn group_of(epoch: EpochNumber, id: GroupIndex, owners: &[Address], width: usize) -> Group {
        let mut group = Group {
            epoch,
            id,
            ..Group::zeroed()
        };
        for i in 0..width {
            group.spools[i] = Spool {
                node: owners[i % owners.len()],
                ..Spool::zeroed()
            };
        }
        group
    }

    /// One group held by three nodes in turn, with a next epoch that has
    /// room for two members
    fn state_with_groups() -> ProtocolState {
        state_held_by(&[address(1), address(2), address(3)])
    }

    fn state_held_by(owners: &[Address]) -> ProtocolState {
        let epoch = EpochNumber(5);
        let system = System {
            current_epoch: epoch,
            committee_size: 2,
            ..System::zeroed()
        };
        let current = EpochBundle::new(
            Epoch {
                id: epoch,
                nonce: Hash::from([7; 32]),
                total_groups: 1,
                ..Epoch::zeroed()
            },
            vec![group(epoch, GroupIndex(0), owners)],
        );
        ProtocolState::new(system, current)
    }

    fn next_active(state: &ProtocolState) -> Vec<Address> {
        let mut nodes = Vec::new();
        for joined in state.next_joined.get_active() {
            nodes.push(joined.node);
        }
        nodes
    }

    /// An epoch of `count` groups, where group g is held by the one node
    /// `address(base + g)`.
    fn bundle_of(epoch: EpochNumber, count: u64, base: u8) -> EpochBundle {
        EpochBundle::new(
            Epoch {
                id: epoch,
                total_groups: count,
                ..Epoch::zeroed()
            },
            (0..count)
                .map(|id| group(epoch, GroupIndex(id), &[address(base + id as u8)]))
                .collect(),
        )
    }

    /// Ten groups last epoch, five now, with different nodes in each epoch.
    fn shrunk_state() -> ProtocolState {
        ProtocolState {
            system: System {
                live_group_count: 5,
                previous_group_count: 10,
                ..System::zeroed()
            },
            current: bundle_of(EpochNumber(5), 5, 100),
            previous: Some(bundle_of(EpochNumber(4), 10, 200)),
            ..ProtocolState::default()
        }
    }

    // a virtual group past the live count is held by the live group that carries it, under its own spools
    #[test]
    fn retired_group_peers() {
        let state = shrunk_state();
        let retired = VirtualGroup(7);

        assert_eq!(state.live_group(retired), Some(GroupIndex(3)));
        assert_eq!(state.live_group(VirtualGroup(VIRTUAL_GROUP_COUNT)), None);

        let peers = state.group_peers(retired);
        assert_eq!(peers.len(), MAX_GROUP_SIZE);
        assert_eq!(peers[0], (retired.spool_at(0), address(103)));
        assert_eq!(peers[19], (retired.spool_at(19), address(103)));

        assert_eq!(state.spool_owner(retired.spool_at(4)), Some(address(103)));
        assert_eq!(state.group_member_count(retired), 1);
        assert_eq!(
            state.spool_for_node_in_group(retired, address(103)).map(|(spool, _)| spool),
            Some(retired.spool_at(0)),
        );
        assert!(state.spool_for_node_in_group(retired, address(107)).is_none());
    }

    // each epoch routes by its own group count
    #[test]
    fn previous_epoch_fold() {
        let state = shrunk_state();
        let retired = VirtualGroup(7);
        let spool = retired.spool_at(4);

        assert_eq!(state.spool_owner_prev(spool), Some(address(207)));
        assert_eq!(state.group_peers_prev(retired)[0], (retired.spool_at(0), address(207)));

        // Group 7 was live last epoch and is gone now.
        let gone = GroupIndex(7);
        assert_eq!(state.virtual_group_at(EpochNumber(4), gone), Some(retired));
        assert_eq!(state.virtual_group_at(EpochNumber(5), gone), None);
        assert_eq!(state.virtual_group(GroupIndex(3)), Some(VirtualGroup(3)));

        // A reader asks today's holders first, then the ones that held it last epoch.
        let holders = state.group_peers_with_prev(retired);
        assert_eq!(holders.len(), 2 * MAX_GROUP_SIZE);
        assert_eq!(holders[0], (retired.spool_at(0), address(103)));
        assert_eq!(holders[MAX_GROUP_SIZE], (retired.spool_at(0), address(207)));
    }

    // a group whose holders stayed put lists each of them once
    #[test]
    fn unmoved_holders_listed_once() {
        let mut state = shrunk_state();
        state.previous = Some(bundle_of(EpochNumber(4), 5, 100));

        assert_eq!(state.group_peers_with_prev(VirtualGroup(2)).len(), MAX_GROUP_SIZE);
    }

    // a node stores every virtual group folded onto the spools it is assigned
    #[test]
    fn member_spools_carry_retired_groups() {
        let state = shrunk_state();
        let node = address(103);

        let live = state.member_live_spools(node);
        assert_eq!(live.len(), MAX_GROUP_SIZE);
        assert!(live.iter().all(|spool| GroupIndex(3).contains(*spool)));

        // Group 3 carries 512 of the virtual groups while five groups are live.
        let stored = state.member_spools(node);
        assert_eq!(stored.len(), 512 * MAX_GROUP_SIZE);
        assert!(stored.contains(&VirtualGroup(3).spool_at(6)));
        assert!(stored.contains(&VirtualGroup(7).spool_at(6)));
        assert!(!stored.contains(&VirtualGroup(6).spool_at(6)));

        let carried = state.carried_spools(GroupIndex(3).spool_at(6));
        assert_eq!(carried.len(), 512);
        assert_eq!(carried[..2], [VirtualGroup(3).spool_at(6), VirtualGroup(7).spool_at(6)]);

        // Group 7 carried 256 of them while ten were live.
        assert_eq!(state.member_spools_prev(address(207)).len(), 256 * MAX_GROUP_SIZE);
    }

    // a group that is new this epoch was carried last epoch, by a node of its carrier
    #[test]
    fn new_group_was_carried() {
        let mut state = shrunk_state();
        state.current = bundle_of(EpochNumber(5), 10, 100);
        state.previous = Some(bundle_of(EpochNumber(4), 5, 200));

        let split = VirtualGroup(7);
        assert_eq!(state.spool_owner(split.spool_at(0)), Some(address(107)));
        assert_eq!(state.spool_owner_prev(split.spool_at(0)), Some(address(203)));
        assert_eq!(state.group_peers_prev(split)[0], (split.spool_at(0), address(203)));
        assert_eq!(state.group_peers_with_prev(split).len(), 2 * MAX_GROUP_SIZE);
        assert!(state.member_spools_prev(address(203)).contains(&split.spool_at(0)));
    }

    // a group that returns is routed to itself again
    #[test]
    fn regrown_group() {
        let mut state = shrunk_state();
        state.current = bundle_of(EpochNumber(5), 10, 100);
        state.system.live_group_count = 10;

        assert_eq!(state.live_group(VirtualGroup(7)), Some(GroupIndex(7)));
        assert_eq!(state.spool_owner(VirtualGroup(7).spool_at(4)), Some(address(107)));
        assert_eq!(state.member_spools(address(103)).len(), 256 * MAX_GROUP_SIZE);
        assert!(!state.member_spools(address(103)).contains(&VirtualGroup(7).spool_at(4)));
    }

    // a state missing some of the epoch's groups finds no holder for them
    #[test]
    fn missing_group_has_no_holder() {
        let mut state = shrunk_state();
        let groups = state.current.groups()[..3].to_vec();
        state.current = EpochBundle::new(state.current.epoch, groups);

        assert!(state.group_peers(VirtualGroup(7)).is_empty());
        assert!(state.spool_owner(VirtualGroup(4).spool_at(0)).is_none());
        assert_eq!(state.spool_owner(VirtualGroup(6).spool_at(0)), Some(address(101)));
        assert!(state.find_holder(address(103)).is_none());
    }

    // an empty state has no holder, no joined node and no committee peer
    #[test]
    fn empty_state() {
        let state = ProtocolState::default();
        assert!(state.find_holder(address(1)).is_none());
        assert!(state.find_holder_prev(address(1)).is_none());
        assert!(state.next_joined.get(address(1)).is_none());
        assert!(!state.is_committee_peer(address(1)));
    }

    // a holder is counted once per spool, with the address and keys of its group entry
    #[test]
    fn holders_from_groups() {
        let epoch = EpochNumber(5);
        let mut entries = group(epoch, GroupIndex(0), &[address(1), address(2), address(3)]);
        entries.spools[1].network_address = NetworkAddress::new_ipv4([127, 0, 0, 1], 9002);
        entries.spools[1].network_tls = NetworkTlsPubkey::new([2; 32]);
        entries.spools[19] = Spool::zeroed();
        let bundle = EpochBundle::new(Epoch { id: epoch, total_groups: 1, ..Epoch::zeroed() }, vec![entries]);

        let nodes: Vec<Address> = bundle.holders().map(|holder| holder.node).collect();
        let second = bundle.find_holder(address(2)).expect("holder");

        assert_eq!(nodes, vec![address(1), address(2), address(3)]);
        assert_eq!(bundle.holder_count(), 3);
        assert_eq!(bundle.find_holder(address(1)).map(|holder| holder.spools), Some(SpoolCount(7)));
        assert_eq!(second.spools, SpoolCount(6));
        assert_eq!(second.network_address, NetworkAddress::new_ipv4([127, 0, 0, 1], 9002));
        assert_eq!(second.network_tls, NetworkTlsPubkey::new([2; 32]));
        assert!(bundle.find_holder(Address::default()).is_none());
        assert!(bundle.find_holder(address(4)).is_none());
    }

    // a join or an eviction for any epoch but the next one changes nothing
    #[test]
    fn join_and_eviction() {
        let state = state_with_groups();
        let node = address(9);

        assert!(!state.apply_join(EpochNumber(5), joined(node, 50)));
        assert!(!state.apply_join(EpochNumber(7), joined(node, 50)));
        assert!(state.next_joined.is_empty());

        assert!(state.apply_join(EpochNumber(6), joined(node, 50)));
        assert_eq!(state.next_joined.get(node), Some(joined(node, 50)));

        assert!(!state.apply_eviction(EpochNumber(5), node));
        assert!(state.next_joined.get(node).is_some());
        assert!(state.apply_eviction(EpochNumber(6), node));
        assert!(state.next_joined.get(node).is_none());
        assert!(!state.apply_eviction(EpochNumber(6), node));
    }

    // a replayed event log leaves the joins for the next epoch, less the evictions
    #[test]
    fn replayed_log() {
        let state = state_with_groups();
        let join = |node: Address, stake: u64, epoch: u64| ReplayableEvent::JoinCommittee {
            node,
            stake: TAPE(stake),
            vote_authority: Address::default(),
            preferences: NodePreferences::zeroed(),
            activation_epoch: EpochNumber(epoch),
        };
        let evict = |node: Address, epoch: u64| ReplayableEvent::NodeEvicted {
            node,
            target_epoch: EpochNumber(epoch),
        };
        let events = [
            join(address(9), 50, 6),
            join(address(10), 40, 6),
            join(address(11), 30, 5),
            ReplayableEvent::BlockProposed {
                block_id: Hash::from([0x11; 32]),
                epoch: EpochNumber(5),
                group: GroupIndex(0),
                turn: 10,
                leader_spool: 0,
                node: address(1),
                receipts_root: Hash::default(),
                parents: vec![],
                tracks: vec![],
            },
            evict(address(9), 6),
            evict(address(10), 5),
            join(address(12), 20, 6),
        ];
        let mut records = Vec::new();
        for event in events {
            records.push(ReplayRecord { tx_id: Txid::new([9; Txid::LEN]), actor: None, event });
        }
        let entry = SnapshotEntry { slot: SlotNumber(100), block_time: None, records };

        state.replay_events(&[entry]);

        let active: Vec<Address> = state
            .next_joined
            .get_active()
            .iter()
            .map(|joined| joined.node)
            .collect();
        assert_eq!(active, vec![address(10), address(12)]);
        assert_eq!(state.next_joined.len(), 2);
        assert!(state.is_evicted(address(9)));
        assert!(!state.is_evicted(address(10)));
    }

    // a standby vote for any epoch other than the current one changes nothing
    #[test]
    fn standby_wrong_epoch() {
        let state = state_with_groups();
        let standby = address(9);
        let spool = SpoolIndex(2);

        assert!(!state.apply_standby(EpochNumber(4), standby, spool));
        assert!(!state.apply_standby(EpochNumber(6), standby, spool));
        assert!(state.standbys.is_empty());

        assert!(state.apply_standby(EpochNumber(5), standby, spool));
        assert!(!state.apply_standby(EpochNumber(5), standby, spool));
        assert!(!state.standbys.is_empty());
    }

    // active standbys for a spool come back by stake descending then address ascending, and those past the cap are dropped
    #[test]
    fn standbys_by_stake() {
        let epoch = EpochNumber(5);
        let system = System {
            current_epoch: epoch,
            committee_size: 3,
            ..System::zeroed()
        };
        let current = EpochBundle::new(
            Epoch {
                id: epoch,
                nonce: Hash::from([7; 32]),
                total_groups: 1,
                ..Epoch::zeroed()
            },
            vec![group(epoch, GroupIndex(0), &[address(4)])],
        );
        let state = ProtocolState::new(system, current);
        let spool = SpoolIndex(1);

        // address(4) is a current holder with stake 20, address(2) is non-holder with stake 20.
        // Active set admits 3: address(3) (30), address(4) (20, holder), address(2) (20).
        // address(1) (10) sits past the cap.
        // In get_standbys, order is stake descending then address ascending, so address(2) precedes address(4).
        state.apply_join(EpochNumber(6), joined(address(1), 10));
        state.apply_join(EpochNumber(6), joined(address(2), 20));
        state.apply_join(EpochNumber(6), joined(address(3), 30));
        state.apply_join(EpochNumber(6), joined(address(4), 20));

        for node in [address(1), address(2), address(3), address(4), address(5)] {
            assert!(state.apply_standby(epoch, node, spool));
        }

        let standbys: Vec<Address> = state
            .get_standbys(spool)
            .iter()
            .map(|entry| entry.node)
            .collect();
        assert_eq!(standbys, vec![address(3), address(2), address(4)]);
    }

    // standby spools are returned sorted only for nodes in the next active set
    #[test]
    fn spools_need_active() {
        let state = state_with_groups();
        let active = address(9);
        let past_cap = address(10);
        let unjoined = address(11);

        state.apply_join(EpochNumber(6), joined(address(8), 50));
        state.apply_join(EpochNumber(6), joined(active, 40));
        state.apply_join(EpochNumber(6), joined(past_cap, 10));

        state.apply_standby(EpochNumber(5), active, SpoolIndex(7));
        state.apply_standby(EpochNumber(5), active, SpoolIndex(2));
        state.apply_standby(EpochNumber(5), past_cap, SpoolIndex(3));
        state.apply_standby(EpochNumber(5), unjoined, SpoolIndex(4));

        assert_eq!(state.get_standby_spools(active), vec![SpoolIndex(2), SpoolIndex(7)]);
        assert!(state.get_standby_spools(past_cap).is_empty());
        assert!(state.get_standby_spools(unjoined).is_empty());
    }

    // replaying the event log builds the same joins, evictions and standby pool as live ingest
    #[test]
    fn replayed_pool() {
        let live = state_with_groups();
        let replayed = state_with_groups();
        let standby = address(9);
        let evicted_unjoined = address(11);
        let spool = SpoolIndex(3);

        live.apply_join(EpochNumber(6), joined(standby, 50));
        live.apply_eviction(EpochNumber(6), evicted_unjoined);
        live.apply_standby(EpochNumber(5), standby, spool);

        let events = [
            ReplayableEvent::JoinCommittee {
                node: standby,
                stake: TAPE(50),
                vote_authority: Address::default(),
                preferences: NodePreferences::zeroed(),
                activation_epoch: EpochNumber(6),
            },
            ReplayableEvent::NodeEvicted {
                node: evicted_unjoined,
                target_epoch: EpochNumber(6),
            },
            ReplayableEvent::StandbyVoted {
                standby,
                spool,
                epoch: EpochNumber(5),
            },
            ReplayableEvent::StandbyVoted {
                standby: address(12),
                spool: SpoolIndex(4),
                epoch: EpochNumber(4),
            },
        ];
        let mut records = Vec::new();
        for event in events {
            records.push(ReplayRecord {
                tx_id: Txid::new([9; Txid::LEN]),
                actor: None,
                event,
            });
        }
        let entry = SnapshotEntry {
            slot: SlotNumber(100),
            block_time: None,
            records,
        };

        replayed.replay_events(&[entry]);

        assert_eq!(replayed.next_joined.get_active(), live.next_joined.get_active());
        assert_eq!(replayed.is_evicted(evicted_unjoined), live.is_evicted(evicted_unjoined));
        assert!(replayed.is_evicted(evicted_unjoined));
        assert_eq!(replayed.get_standbys(spool), live.get_standbys(spool));
        assert_eq!(replayed.get_standby_spools(standby), live.get_standby_spools(standby));
        assert!(replayed.standbys.standbys_for_spool(SpoolIndex(4)).is_empty());
    }

    // a standby vote that lands before the join becomes visible once the node joins
    #[test]
    fn vote_before_join() {
        let state = state_with_groups();
        let standby = address(9);
        let spool = SpoolIndex(5);

        assert!(state.apply_standby(EpochNumber(5), standby, spool));
        assert!(state.get_standbys(spool).is_empty());
        assert!(state.get_standby_spools(standby).is_empty());

        state.apply_join(EpochNumber(6), joined(standby, 50));

        assert_eq!(state.get_standbys(spool), vec![joined(standby, 50)]);
        assert_eq!(state.get_standby_spools(standby), vec![spool]);
    }

    // at equal stake a current holder is in the next active set ahead of a lower address
    #[test]
    fn holder_tie() {
        let state = state_held_by(&[address(7), address(8)]);
        for byte in [1, 7, 2, 8] {
            state.apply_join(EpochNumber(6), joined(address(byte), 10));
        }

        assert_eq!(next_active(&state), vec![address(7), address(8)]);
        assert!(!state.next_joined.is_active(address(1)));

        // A higher stake goes ahead of a holder.
        state.apply_join(EpochNumber(6), joined(address(2), 11));
        assert_eq!(next_active(&state), vec![address(2), address(7)]);
    }

    // one event log replayed into two states gives each the order of its own current holders
    #[test]
    fn replayed_holders() {
        let mut records = Vec::new();
        for node in [address(1), address(7)] {
            let event = ReplayableEvent::JoinCommittee {
                node,
                stake: TAPE(10),
                vote_authority: Address::default(),
                preferences: NodePreferences::zeroed(),
                activation_epoch: EpochNumber(6),
            };
            records.push(ReplayRecord { tx_id: Txid::new([9; Txid::LEN]), actor: None, event });
        }
        let entries = [SnapshotEntry { slot: SlotNumber(100), block_time: None, records }];
        let held_by_seven = state_held_by(&[address(7)]);
        let held_by_three = state_held_by(&[address(3)]);

        held_by_seven.replay_events(&entries);
        held_by_three.replay_events(&entries);

        assert_eq!(next_active(&held_by_seven), vec![address(7), address(1)]);
        assert_eq!(next_active(&held_by_three), vec![address(1), address(7)]);
    }

    // a committee peer holds a spool now or last epoch, or is in the next active set
    #[test]
    fn committee_peers() {
        let mut state = state_with_groups();
        let previous = EpochNumber(4);
        state.previous = Some(EpochBundle::new(
            Epoch { id: previous, total_groups: 1, ..Epoch::zeroed() },
            vec![group(previous, GroupIndex(0), &[address(8)])],
        ));
        state.apply_join(EpochNumber(6), joined(address(9), 50));
        state.apply_join(EpochNumber(6), joined(address(10), 40));
        state.apply_join(EpochNumber(6), joined(address(11), 30));

        assert!(state.is_committee_peer(address(1)));
        assert!(state.is_committee_peer(address(8)));
        assert!(state.is_committee_peer(address(9)));
        assert!(state.is_committee_peer(address(10)));
        // Joined, and past the cap of two.
        assert!(!state.is_committee_peer(address(11)));
        assert!(!state.is_committee_peer(address(12)));
    }

    // a clone of the state reads the joins that land after it was taken
    #[test]
    fn clone_shares_joined() {
        let state = state_with_groups();
        let copy = state.clone();

        state.apply_join(EpochNumber(6), joined(address(9), 50));

        assert!(copy.next_joined.is_active(address(9)));
    }

    // a synced spool is marked on one bundle and leaves its clones as they were
    #[test]
    fn synced_mark() {
        let mut state = state_with_groups();
        let before = state.clone();

        assert!(state.current.mark_synced(GroupIndex(0), 3));
        assert!(state.current.mark_synced(GroupIndex(0), 3));
        assert!(!state.current.mark_synced(GroupIndex(1), 3));
        assert!(!state.current.mark_synced(GroupIndex(0), MAX_GROUP_SIZE));

        assert!(state.current.groups()[0].synced.is_set(3));
        assert!(!before.current.groups()[0].synced.is_set(3));
        assert_eq!(state.current.holder_count(), 3);
    }

    #[test]
    fn spool_owner_empty() {
        let state = ProtocolState::default();
        assert!(state.spool_owner(SpoolIndex(0)).is_none());
    }

    #[test]
    fn group_peers_all_spools() {
        let state = state_with_groups();
        let peers = state.group_peers(VirtualGroup(0));
        assert_eq!(peers.len(), MAX_GROUP_SIZE);
        assert_eq!(peers[0], (SpoolIndex(0), address(1)));
        assert_eq!(peers[1], (SpoolIndex(1), address(2)));
    }

    // a 4-wide network's group walks stop at its four assigned spools
    #[test]
    fn narrow_group() {
        let epoch = EpochNumber(5);
        let owners = [address(1), address(2), address(3), address(4)];
        let second = VirtualGroup(1);
        let state = ProtocolState {
            current: EpochBundle::new(
                Epoch { id: epoch, total_groups: 2, ..Epoch::zeroed() },
                vec![
                    group_of(epoch, GroupIndex(0), &owners, 4),
                    group_of(epoch, GroupIndex(1), &owners, 4),
                ],
            ),
            ..ProtocolState::default()
        };

        let spools: Vec<SpoolIndex> = state
            .spools_in_group(second)
            .expect("group")
            .map(|(spool, _)| spool)
            .collect();

        assert_eq!(spools, vec![SpoolIndex(20), SpoolIndex(21), SpoolIndex(22), SpoolIndex(23)]);
        assert_eq!(state.group_peers(second).len(), 4);
        assert_eq!(state.group_member_count(second), 4);
        assert_eq!(state.member_live_spools(address(1)), vec![SpoolIndex(0), SpoolIndex(20)]);
        // One position in each of the two live groups, which carry every virtual group between them.
        assert_eq!(state.member_spools(address(1)).len() as u64, VIRTUAL_GROUP_COUNT);
        assert_eq!(state.spool_owner(SpoolIndex(23)), Some(address(4)));
        assert!(state.spool(SpoolIndex(24)).is_none());
        assert!(state.spool_owner(SpoolIndex(24)).is_none());
    }

    #[test]
    fn member_spools_uses_group_ownership() {
        let state = state_with_groups();
        let live = vec![
            SpoolIndex(0),
            SpoolIndex(3),
            SpoolIndex(6),
            SpoolIndex(9),
            SpoolIndex(12),
            SpoolIndex(15),
            SpoolIndex(18),
        ];
        assert_eq!(state.member_live_spools(address(1)), live);

        // The one live group carries every virtual group, at each of those positions.
        let stored = state.member_spools(address(1));
        assert_eq!(stored.len() as u64, live.len() as u64 * VIRTUAL_GROUP_COUNT);
        assert!(stored.contains(&VirtualGroup(1_000).spool_at(3)));
        assert!(!stored.contains(&VirtualGroup(1_000).spool_at(4)));
    }

    // group_member_count counts unique member addresses.
    #[test]
    fn group_member_count_unique() {
        let state = state_with_groups();
        assert_eq!(state.group_member_count(VirtualGroup(0)), 3);
    }

    // The default zero address is not treated as a spool owner.
    #[test]
    fn default_address_not_owner() {
        let epoch = EpochNumber(5);
        let state = ProtocolState {
            current: EpochBundle::new(
                Epoch {
                    id: epoch,
                    total_groups: 1,
                    ..Epoch::zeroed()
                },
                vec![Group {
                    epoch,
                    id: GroupIndex(0),
                    ..Group::zeroed()
                }],
            ),
            ..ProtocolState::default()
        };

        assert_eq!(state.current.holder_count(), 0);
        assert!(state.spool_owner(SpoolIndex(0)).is_none());
        assert!(state.member_spools(Address::default()).is_empty());
        assert!(state.member_live_spools(Address::default()).is_empty());
        assert!(state.group_peers(VirtualGroup(0)).is_empty());
        assert_eq!(state.group_member_count(VirtualGroup(0)), 0);
    }

    #[test]
    fn previous_helpers_use_previous_bundle() {
        let prev_epoch = EpochNumber(4);
        let prev_owner = address(8);
        let mut state = state_with_groups();
        state.previous = Some(EpochBundle::new(
            Epoch {
                id: prev_epoch,
                total_groups: 1,
                ..Epoch::zeroed()
            },
            vec![group(prev_epoch, GroupIndex(0), &[prev_owner])],
        ));

        assert_eq!(state.spool_owner_prev(SpoolIndex(0)), Some(prev_owner));
        assert_eq!(state.group_member_count_prev(VirtualGroup(0)), 1);
        assert_eq!(
            state.find_holder_prev(prev_owner).map(|holder| holder.spools),
            Some(SpoolCount(MAX_GROUP_SIZE as u64)),
        );
        assert!(state.find_holder(prev_owner).is_none());
    }

    // unverified state is infinitely old however early in the process it is read
    #[test]
    fn freshness_starts_expired() {
        let state = ProtocolState::default();
        assert_eq!(state.age(), Duration::MAX);

        state.touch();
        assert!(state.age() < Duration::from_secs(1));

        state.invalidate();
        assert_eq!(state.age(), Duration::MAX);
    }

    // a clone carries the mark rather than reading as freshly verified
    #[test]
    fn freshness_survives_a_clone() {
        let state = ProtocolState::default();
        state.touch();
        assert!(state.clone().age() < Duration::from_secs(1));

        state.invalidate();
        assert_eq!(state.clone().age(), Duration::MAX);
    }
}
