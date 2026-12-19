//! In-memory state transitions for `ProtocolState` driven by replayed
//! instructions and snapshot events.
//!
//! Kept separate from `types.rs` so data definitions and queries stay decoupled
//! from `tape_replay` instruction/event handling.

use bytemuck::Zeroable;
use tape_api::state::Epoch;
use tape_core::snapshot::replay::{ReplayableEvent, SnapshotEntry};
use tape_core::system::{EpochPhase, VoteKind};
use tape_core::types::{EpochNumber, SpoolIndex};
use tape_crypto::Address;
use tape_replay::ParsedInstruction;

use crate::state::joined::Joined;
use crate::state::types::ProtocolState;

impl ProtocolState {
    /// Apply one intra-epoch `ParsedInstruction` to this `ProtocolState` in
    /// memory. Returns `true` when the instruction mutated state.
    ///
    /// Shared by `tape-node` and `tapedrive-dashboard` so both apply identical
    /// state transitions without RPC polling. `AdvanceEpoch` / `StartNetwork`
    /// require reading the new epoch's groups from RPC and return `false` here.
    pub fn apply_instruction(&mut self, instruction: &ParsedInstruction) -> bool {
        match instruction {
            ParsedInstruction::CreateEpoch { event, .. } => {
                let expected_next = self.epoch().next();
                let expected_candidate = self.epoch().saturating_add(EpochNumber(2));
                if event.epoch == expected_next {
                    if self
                        .next_epoch
                        .as_ref()
                        .is_none_or(|epoch| epoch.id != event.epoch)
                    {
                        let mut epoch = Epoch::zeroed();
                        epoch.id = event.epoch;
                        self.next_epoch = Some(epoch);
                        return true;
                    }
                } else if event.epoch == expected_candidate
                    && self
                        .candidate_epoch
                        .as_ref()
                        .is_none_or(|epoch| epoch.id != event.epoch)
                {
                    let mut epoch = Epoch::zeroed();
                    epoch.id = event.epoch;
                    self.candidate_epoch = Some(epoch);
                    return true;
                }
                false
            }
            ParsedInstruction::CommitEpoch { event } => {
                if self.epoch() != event.epoch {
                    return false;
                }
                let next_epoch = event.epoch.next();
                let Some(next) = self.next_epoch.as_mut() else {
                    return false;
                };
                if next.id != next_epoch {
                    return false;
                }
                self.current.epoch.state.phase = EpochPhase::Closing as u64;
                self.has_closed_joins = true;
                next.nonce = event.next_nonce;
                true
            }
            ParsedInstruction::SyncSpool { event, .. } => {
                if self.epoch() != event.epoch {
                    return false;
                }
                let Some(position) = event.group.position_of(event.spool) else {
                    return false;
                };
                if !self.current.mark_synced(event.group, position) {
                    return false;
                }
                if let Ok(event_phase) = EpochPhase::try_from(event.phase) {
                    if event_phase >= self.phase() {
                        self.current.epoch.state.phase = event.phase;
                    }
                }
                true
            }
            ParsedInstruction::JoinCommittee { event, .. } => self.apply_join(
                event.activation_epoch,
                Joined {
                    node: event.node,
                    stake: event.stake,
                    preferences: event.preferences,
                },
            ),
            ParsedInstruction::NodeEvicted { event } => {
                self.apply_eviction(event.target_epoch, event.node)
            }
            ParsedInstruction::StandbyVoted { event } => {
                self.apply_standby(event.epoch, event.standby, event.spool)
            }
            ParsedInstruction::VoteSnapshot { event, .. } => {
                if event.kind != VoteKind::Snapshot as u64
                    || event.signed_groups != event.total_groups
                    || self.epoch() != event.voting_epoch
                {
                    return false;
                }
                if let Some(previous) = self
                    .previous
                    .as_mut()
                    .filter(|previous| previous.epoch.id == event.target_epoch)
                {
                    previous.epoch.snapshot_hash = event.hash;
                    return true;
                }
                false
            }
            ParsedInstruction::FinalizeSnapshot { event, .. } => {
                if self.epoch() != event.epoch.next() {
                    return false;
                }
                self.current.epoch.state.phase = EpochPhase::Active as u64;
                if let Some(previous) = self
                    .previous
                    .as_mut()
                    .filter(|previous| previous.epoch.id == event.epoch)
                {
                    previous.epoch.snapshot_hash = event.hash;
                }
                true
            }
            ParsedInstruction::VoteAssignment {
                event,
                root,
                settings,
                ..
            } => {
                if event.kind != VoteKind::Assignment as u64
                    || event.signed_groups != event.total_groups
                    || self.epoch() != event.voting_epoch
                {
                    return false;
                }
                if let Some(next) = self
                    .next_epoch
                    .as_mut()
                    .filter(|next| next.id == event.target_epoch)
                {
                    next.assignment_hash = *root;
                    next.preferences = *settings;
                    return true;
                }
                false
            }
            ParsedInstruction::FinalizeGroup { event, .. } => {
                if let Some(next) = self
                    .next_epoch
                    .as_mut()
                    .filter(|next| next.id == event.epoch)
                {
                    next.assignment_hash = event.hash;
                    next.total_groups = event.total_groups;
                    next.total_assigned = event.total_assigned;
                    return true;
                }
                false
            }
            _ => false,
        }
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

    fn replay_event(&self, event: &ReplayableEvent) {
        match event {
            ReplayableEvent::JoinCommittee {
                node,
                stake,
                preferences,
                activation_epoch,
                ..
            } => {
                let joined = Joined {
                    node: *node,
                    stake: *stake,
                    preferences: *preferences,
                };
                self.apply_join(*activation_epoch, joined);
            }
            ReplayableEvent::NodeEvicted { node, target_epoch } => {
                self.apply_eviction(*target_epoch, *node);
            }
            ReplayableEvent::StandbyVoted {
                standby,
                spool,
                epoch,
            } => {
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
}
