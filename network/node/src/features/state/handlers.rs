use std::sync::Arc;

use bytemuck::Zeroable;
use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_api::event::{
    AssignmentFinalized, EpochCreated, NodeEvicted, NodeJoinedCommittee, NodeRegistered,
    PoolAdvanced, SnapshotFinalized, SpoolSynced, StandbyVoted, VoteRecorded,
};
use tape_api::state::Epoch;
use tape_blocks::ParsedInstruction;
use tape_peer_manager::PeerNode;
use tape_core::types::coin::TAPE;
use tape_core::system::{EpochPhase, NodePreferences, VoteKind};
use tape_core::types::network::NetworkAddress;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_core::types::{EpochNumber, SlotNumber};
use tape_crypto::address::Address;
use tape_crypto::hash::Hash;
use tape_protocol::{fetch::fetch_state_no_older_than, Api, Joined};
use tape_retry::{retry_if, RetryConfig};
use tape_store::ops::EventLogOps;
#[cfg(feature = "metrics")]
use tape_store::ops::MetaOps;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::context::NodeContext;
use crate::core::error::NodeError;
use crate::features::ingest::ingestor::ParsedBlock;

pub struct ProtocolStateHandlers<Db: Store, Cluster: Api, Blockchain: Rpc> {
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    cancel: CancellationToken,
}

impl<Db: Store, Cluster: Api, Blockchain: Rpc> 
ProtocolStateHandlers<Db, Cluster, Blockchain> {

    pub fn new(
        context: Arc<NodeContext<Db, Cluster, Blockchain>>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            context,
            cancel,
        }
    }

    /// Apply one block's instructions to the protocol state, in order
    pub async fn handle_block(&self, block: &ParsedBlock) -> Result<(), NodeError> {
        for instruction in &block.instructions {
            match instruction {
                ParsedInstruction::CreateEpoch { event, .. } => {
                    self.handle_create_epoch(*event).await?;
                }
                ParsedInstruction::CommitEpoch { event } => {
                    self.handle_commit_epoch(event.epoch, event.next_nonce).await?;
                }
                ParsedInstruction::AdvanceEpoch { event } => {
                    self.handle_advance_epoch(event.new_epoch, block.slot).await?;
                }
                ParsedInstruction::StartNetwork => {
                    self.handle_start_network(block.slot).await?;
                }
                ParsedInstruction::SyncSpool { event, .. } => {
                    self.handle_sync_spool(*event).await?;
                }
                ParsedInstruction::AdvancePool { event, .. } => {
                    self.handle_advance_pool(*event).await?;
                }
                ParsedInstruction::RegisterNode {
                    name,
                    network_address,
                    network_tls,
                    vote_authority,
                    preferences,
                    event,
                    ..
                } => {
                    self.handle_register_node(
                        *event,
                        *name,
                        *network_address,
                        *network_tls,
                        *vote_authority,
                        *preferences,
                    )
                    .await?;
                }
                ParsedInstruction::SetName { node, name } => {
                    self.handle_set_name(*node, *name).await?;
                }
                ParsedInstruction::SetNetworkAddress { node, network_address } => {
                    self.handle_set_network_address(*node, *network_address).await?;
                }
                ParsedInstruction::SetNetworkTls { node, network_tls } => {
                    self.handle_set_network_tls(*node, *network_tls).await?;
                }
                ParsedInstruction::SetVoteAuthority { node, vote_authority } => {
                    self.handle_set_vote_authority(*node, *vote_authority).await?;
                }
                ParsedInstruction::JoinCommittee { event, .. } => {
                    self.handle_join_committee(*event).await?;
                }
                ParsedInstruction::NodeEvicted { event } => {
                    self.handle_evict(*event).await?;
                }
                ParsedInstruction::StandbyVoted { event } => {
                    self.handle_standby(*event).await?;
                }
                ParsedInstruction::VoteSnapshot {
                    snapshot_hash,
                    payout_root,
                    event,
                    ..
                } => {
                    self.handle_snapshot_vote(*event, *snapshot_hash, *payout_root)
                        .await?;
                }
                ParsedInstruction::FinalizeSnapshot { event, .. } => {
                    self.handle_snapshot_finalized(*event).await?;
                }
                ParsedInstruction::VoteAssignment { event, root, settings, .. } => {
                    self.handle_assignment_vote(*event, *root, *settings).await?;
                }
                ParsedInstruction::FinalizeGroup { event, .. } => {
                    self.handle_finalize_group(*event).await?;
                }
                _ => {}
            }
        }

        Ok(())
    }

    pub async fn handle_advance_epoch(
        &self,
        epoch: EpochNumber,
        slot: SlotNumber,
    ) -> Result<(), NodeError> {
        let previous_epoch = self.context.state().epoch();
        let context = self.context.clone();

        let mut state = retry_if(
            RetryConfig::infinite(),
            Some(&self.cancel),
            move || {
                let context = context.clone();
                async move {
                    // The advance wrote the new epoch's phase in this block, and
                    // an account read from before it shows the epoch unopened.
                    let state = fetch_state_no_older_than(&context.rpc, slot).await
                        .map_err(NodeError::from)?;

                    if state.epoch() < epoch {
                        return Err(NodeError::StateUnavailable { expected_epoch: epoch });
                    }

                    Ok(state)
                }
            },
            |error| match error {
                NodeError::Rpc(error) => error.is_retriable() && !error.is_skipped_slot(),
                NodeError::StateUnavailable { expected_epoch } => *expected_epoch == epoch,
                _ => false,
            },
        )
        .await?;

        // A fetched state has no joins. This manager handles blocks in order,
        // so every join for the new next epoch sits in a block it has yet to
        // handle. The store journals blocks on a path of its own and may be
        // ahead: its joins are replayed here and handled again later, and the
        // set is keyed by node, so each counts once. A fetch that lands on
        // the epoch already held keeps the set this manager built.
        //
        // The fetch can be ahead of this block and read the epoch as Closing
        // while the joins before the commit are still to be handled. So the
        // joins of a new epoch start open whatever phase was read, and only
        // the commit's block closes them.
        let outgoing = self.context.state();
        if outgoing.epoch() == state.epoch() {
            state.next_joined = outgoing.next_joined.clone();
            state.standbys = outgoing.standbys.clone();
            state.has_closed_joins = outgoing.has_closed_joins;
        } else {
            let entries = self
                .context
                .store
                .get_epoch_events(state.epoch())
                .map_err(|error| NodeError::Store(format!("get_epoch_events: {error}")))?;
            state.replay_events(&entries);
        }

        self.context.set_state(state)?;
        if epoch > previous_epoch {
            self.context.metrics.inc_epoch_transitions();
            #[cfg(feature = "metrics")]
            {
                // The rolled counters cover the epoch that just ended, not the
                // one starting now.
                crate::observe::roll_epoch(epoch.0.saturating_sub(1));
                if let Ok(bytes) = serde_json::to_vec(&crate::observe::last_epoch()) {
                    let _ = self.context.store.set_observe_last_epoch(&bytes);
                }
                if let Ok(bytes) = serde_json::to_vec(&crate::observe::lifetime()) {
                    let _ = self.context.store.set_observe_lifetime(&bytes);
                }
            }
        }

        if let Err(error) = self.context.refresh_peers().await {
            warn!(error = %error, epoch = epoch.0, "peer refresh failed after epoch advance");
        }

        info!(epoch = epoch.0, "published protocol state");
        Ok(())
    }

    /// Genesis epoch transition. `start_network` moves the chain from epoch 0 to
    /// the genesis epoch, but a node that booted before it ran is still cached at
    /// epoch 0 (and `StartNetwork` emits no event of its own). Treat it like an
    /// epoch advance so the node re-fetches and catches up to the live committee.
    pub async fn handle_start_network(&self, slot: SlotNumber) -> Result<(), NodeError> {
        if self.context.state().epoch().is_zero() {
            self.handle_advance_epoch(EpochNumber(1), slot).await?;
        }

        Ok(())
    }

    pub async fn handle_commit_epoch(
        &self,
        epoch: EpochNumber,
        next_nonce: Hash,
    ) -> Result<(), NodeError> {
        let mut state = (*self.context.state()).clone();
        if state.epoch() != epoch {
            debug!(
                event_epoch = epoch.0,
                local_epoch = state.epoch().0,
                "ignoring commit epoch for non-current epoch"
            );
            return Ok(());
        }

        // Blocks are handled in order, so every join the program accepted
        // before this commit is already in the set.
        state.current.epoch.state.phase = EpochPhase::Closing as u64;
        state.has_closed_joins = true;

        let next_epoch = epoch.next();
        let Some(next) = state.next_epoch.as_mut() else {
            warn!(
                epoch = epoch.0,
                next_epoch = next_epoch.0,
                "commit epoch observed but next epoch is missing from local protocol state"
            );
            return Ok(());
        };

        if next.id != next_epoch {
            warn!(
                epoch = epoch.0,
                expected_next_epoch = next_epoch.0,
                local_next_epoch = next.id.0,
                "commit epoch observed but local next epoch does not match"
            );
            return Ok(());
        }

        next.nonce = next_nonce;

        self.context.set_state(state)?;

        info!(
            epoch = epoch.0,
            next_epoch = epoch.next().0,
            "published committed epoch state"
        );
        Ok(())
    }

    pub async fn handle_create_epoch(&self, event: EpochCreated) -> Result<(), NodeError> {
        let mut state = (*self.context.state()).clone();
        let expected_next = state.epoch().next();
        let expected_candidate = state.epoch().saturating_add(EpochNumber(2));

        if event.epoch == expected_next {
            if state
                .next_epoch
                .as_ref().is_none_or(|epoch| epoch.id != event.epoch)
            {
                let mut epoch = Epoch::zeroed();
                epoch.id = event.epoch;
                state.next_epoch = Some(epoch);
            }
        } else if event.epoch == expected_candidate {
            if state
                .candidate_epoch
                .as_ref().is_none_or(|epoch| epoch.id != event.epoch)
            {
                let mut epoch = Epoch::zeroed();
                epoch.id = event.epoch;
                state.candidate_epoch = Some(epoch);
            }
        } else {
            debug!(
                event_epoch = event.epoch.0,
                current_epoch = state.epoch().0,
                "ignoring epoch creation outside tracked epochs"
            );
            return Ok(());
        }

        self.context.set_state(state)?;
        Ok(())
    }

    pub async fn handle_sync_spool(&self, event: SpoolSynced) -> Result<(), NodeError> {
        debug!(
            node = %event.node,
            epoch = event.epoch.0,
            group = event.group.0,
            "received sync spool"
        );

        let mut state = (*self.context.state()).clone();
        if state.epoch() != event.epoch {
            return Ok(());
        }

        let spool = event.spool;
        let Some(position) = event.group.position_of(spool) else {
            return Ok(());
        };

        if !state.current.mark_synced(event.group, position) {
            return Ok(());
        }

        apply_event_phase(&mut state, event.phase);

        self.context.set_state(state)?;
        Ok(())
    }

    pub async fn handle_advance_pool(&self, event: PoolAdvanced) -> Result<(), NodeError> {
        debug!(node = %event.node, epoch = event.epoch.0, stake = event.stake.0, "received advance pool");
        self.context
            .peer_manager
            .patch_peer(event.node, |peer| peer.stake = event.stake);
        Ok(())
    }

    /// Upsert the peer from the parsed registration; the event's node address
    /// is authoritative. No chain fetch: the ix data carries the metadata, and
    /// registration carries no stake, which comes from the Node account load
    /// and from pool advances.
    pub async fn handle_register_node(
        &self,
        event: NodeRegistered,
        name: [u8; 32],
        network_address: NetworkAddress,
        network_tls: NetworkTlsPubkey,
        vote_authority: Address,
        preferences: NodePreferences,
    ) -> Result<(), NodeError> {
        debug!(node = %event.node, "received node registration");
        self.context.peer_manager.upsert_registered(PeerNode {
            node: event.node,
            vote_authority,
            tls_pubkey: network_tls,
            network_address,
            preferences,
            stake: TAPE(0),
            name,
        });
        Ok(())
    }

    pub async fn handle_set_name(&self, node: Address, name: [u8; 32]) -> Result<(), NodeError> {
        debug!(node = %node, "received node rename");
        self.context.peer_manager.patch_peer(node, |peer| peer.name = name);
        Ok(())
    }

    pub async fn handle_set_network_address(
        &self,
        node: Address,
        network_address: NetworkAddress,
    ) -> Result<(), NodeError> {
        debug!(node = %node, "received network address change");
        self.context
            .peer_manager
            .patch_peer(node, |peer| peer.network_address = network_address);
        Ok(())
    }

    pub async fn handle_set_network_tls(
        &self,
        node: Address,
        network_tls: NetworkTlsPubkey,
    ) -> Result<(), NodeError> {
        debug!(node = %node, "received network tls change");
        self.context
            .peer_manager
            .patch_peer(node, |peer| peer.tls_pubkey = network_tls);
        Ok(())
    }

    pub async fn handle_set_vote_authority(
        &self,
        node: Address,
        vote_authority: Address,
    ) -> Result<(), NodeError> {
        debug!(node = %node, "received vote authority change");
        self.context
            .peer_manager
            .patch_peer(node, |peer| peer.vote_authority = vote_authority);
        Ok(())
    }

    pub async fn handle_join_committee(&self, event: NodeJoinedCommittee) -> Result<(), NodeError> {
        debug!(node = %event.node, "received join committee");

        let state = self.context.state();
        let joined = Joined {
            node: event.node,
            stake: event.stake,
            preferences: event.preferences,
        };

        if !state.apply_join(event.activation_epoch, joined) {
            debug!(
                node = %event.node,
                current_epoch = state.epoch().0,
                activation_epoch = event.activation_epoch.0,
                "ignoring join committee for stale epoch"
            );
            return Ok(());
        }

        // The join changed the set the published state shares. Publishing
        // again wakes the tasks that wait on it.
        self.context.set_state((*state).clone())?;

        Ok(())
    }

    pub async fn handle_evict(&self, event: NodeEvicted) -> Result<(), NodeError> {
        debug!(node = %event.node, target_epoch = event.target_epoch.0, "received node eviction");

        let state = self.context.state();
        if !state.apply_eviction(event.target_epoch, event.node) {
            debug!(
                node = %event.node,
                current_epoch = state.epoch().0,
                target_epoch = event.target_epoch.0,
                "ignoring duplicate or stale eviction"
            );
            return Ok(());
        }

        self.context.set_state((*state).clone())?;

        Ok(())
    }

    pub async fn handle_standby(&self, event: StandbyVoted) -> Result<(), NodeError> {
        debug!(
            standby = %event.standby,
            spool = event.spool.0,
            epoch = event.epoch.0,
            "received standby vote"
        );

        let state = self.context.state();
        if !state.apply_standby(event.epoch, event.standby, event.spool) {
            debug!(
                standby = %event.standby,
                spool = event.spool.0,
                current_epoch = state.epoch().0,
                event_epoch = event.epoch.0,
                "ignoring duplicate or stale standby vote"
            );
            return Ok(());
        }

        self.context.set_state((*state).clone())?;

        Ok(())
    }

    pub async fn handle_snapshot_vote(
        &self,
        event: VoteRecorded,
        snapshot_hash: Hash,
        payout_root: Hash,
    ) -> Result<(), NodeError> {
        if event.kind != VoteKind::Snapshot as u64 || event.signed_groups != event.total_groups {
            return Ok(());
        }

        let target_epoch = event.target_epoch;
        let mut state = (*self.context.state()).clone();
        if state.epoch() != event.voting_epoch {
            return Ok(());
        }

        // Record the canonical snapshot hash and payout commitment; FinalizeSnapshot moves the epoch to Active.
        if let Some(previous) = state
            .previous
            .as_mut()
            .filter(|previous| previous.epoch.id == target_epoch)
        {
            previous.epoch.snapshot_hash = snapshot_hash;
            previous.epoch.payout_root = payout_root;
        }

        self.context.set_state(state)?;

        Ok(())
    }

    pub async fn handle_snapshot_finalized(
        &self,
        event: SnapshotFinalized,
    ) -> Result<(), NodeError> {
        let voting_epoch = event.epoch.next();
        let mut state = (*self.context.state()).clone();
        if state.epoch() != voting_epoch {
            return Ok(());
        }

        state.current.epoch.state.phase = EpochPhase::Active as u64;
        if let Some(previous) = state
            .previous
            .as_mut()
            .filter(|previous| previous.epoch.id == event.epoch)
        {
            previous.epoch.snapshot_hash = event.hash;
        }

        self.context.set_state(state)?;

        Ok(())
    }

    /// Record the assignment root and the settings once the last group signs
    ///
    /// `event.hash` is the vote hash. The root and the settings it covers
    /// come from the instruction's data, which the program checked against it.
    pub async fn handle_assignment_vote(
        &self,
        event: VoteRecorded,
        root: Hash,
        settings: NodePreferences,
    ) -> Result<(), NodeError> {
        if event.kind != VoteKind::Assignment as u64 || event.signed_groups != event.total_groups {
            return Ok(());
        }

        let target_epoch = event.target_epoch;
        let mut state = (*self.context.state()).clone();
        if state.epoch() != event.voting_epoch {
            return Ok(());
        }

        if let Some(next) = state
            .next_epoch
            .as_mut()
            .filter(|next| next.id == target_epoch)
        {
            next.assignment_hash = root;
            next.preferences = settings;
        }

        self.context.set_state(state)?;

        Ok(())
    }

    pub async fn handle_finalize_group(
        &self,
        event: AssignmentFinalized,
    ) -> Result<(), NodeError> {
        let mut state = (*self.context.state()).clone();

        if let Some(next) = state
            .next_epoch
            .as_mut()
            .filter(|next| next.id == event.epoch)
        {
            next.assignment_hash = event.hash;
            next.total_groups = event.total_groups;
            next.total_assigned = event.total_assigned;
        }

        self.context.set_state(state)?;

        Ok(())
    }
}

fn apply_event_phase(state: &mut tape_protocol::ProtocolState, phase: u64) {
    let Ok(event_phase) = EpochPhase::try_from(phase) else {
        return;
    };

    if event_phase >= state.phase() {
        state.current.epoch.state.phase = phase;
    }
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::event::{
        NodeEvicted, NodeJoinedCommittee, PoolAdvanced, SpoolSynced, StandbyVoted, VoteRecorded,
    };
    use tape_core::system::hash_assignment_vote;
    use tape_core::snapshot::replay::{ReplayRecord, ReplayableEvent};
    use tape_core::system::{EpochPhase, NodePreferences, VoteKind};
    use tape_core::types::coin::TAPE;
    use tape_core::types::{BitmapRead, EpochNumber, SlotNumber, SpoolIndex};
    use tape_crypto::address::Address;
    use tape_crypto::hash::Hash;
    use tape_crypto::tx::Txid;
    use tape_store::ops::EventLogOps;
    use tokio_util::sync::CancellationToken;

    use super::ProtocolStateHandlers;
    use crate::chain::submit_advance_epoch;
    use crate::harness::NodeHarness;

    const EPOCH: EpochNumber = EpochNumber(3);
    const SLOT: SlotNumber = SlotNumber(1);
    const NODE: usize = 7;
    const JOINED: usize = 20;

    fn join_event(node: Address, epoch: EpochNumber) -> NodeJoinedCommittee {
        NodeJoinedCommittee {
            node,
            stake: TAPE(1_000),
            activation_epoch: epoch,
            ..Zeroable::zeroed()
        }
    }

    // a join for the new next epoch that the store journaled ahead of this
    // manager is in the state after the advance, and handling it again counts
    // it once, beside a join that only arrives live
    #[tokio::test]
    async fn joins_survive_advance() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Closing)
            .next_committee_size(JOINED)
            .advance_ready()
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());
        let entered = EPOCH.next();
        let (journaled, live) = (Address::new_unique(), Address::new_unique());

        let record = ReplayRecord {
            tx_id: Txid::default(),
            actor: None,
            event: ReplayableEvent::JoinCommittee {
                node: journaled,
                stake: TAPE(1_000),
                vote_authority: Zeroable::zeroed(),
                preferences: NodePreferences::zeroed(),
                activation_epoch: entered.next(),
            },
        };
        ctx.store
            .journal_slot(SLOT.next(), None, &[(entered, &record)])
            .expect("journal the join");

        submit_advance_epoch(&ctx)
            .await
            .expect("submit advance epoch");
        handlers
            .handle_advance_epoch(entered, SLOT)
            .await
            .expect("handle advance epoch");

        // The joins for the epoch just entered went with the old state.
        let state = ctx.state();
        assert_eq!(state.epoch(), entered);
        assert_eq!(state.next_joined.len(), 1);
        assert!(state.next_joined.get(journaled).is_some());

        handlers
            .handle_join_committee(join_event(journaled, entered.next()))
            .await
            .expect("handle the journaled join");
        handlers
            .handle_join_committee(join_event(live, entered.next()))
            .await
            .expect("handle the live join");

        let state = ctx.state();
        assert_eq!(state.next_joined.len(), 2);
        assert!(state.next_joined.get(live).is_some());
    }

    // after the advance a tie goes to a node that holds a spool in the epoch
    // just entered, ahead of one that held a spool in the epoch left
    #[tokio::test]
    async fn advance_takes_holders() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Closing)
            .current_committee_nodes(0..JOINED)
            .next_committee_nodes(5..25)
            .advance_ready()
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());
        let entered = EPOCH.next();
        let left: Address = harness.node(0).node_address.into();
        let arrived: Address = harness.node(24).node_address.into();

        submit_advance_epoch(&ctx)
            .await
            .expect("submit advance epoch");
        handlers
            .handle_advance_epoch(entered, SLOT)
            .await
            .expect("handle advance epoch");
        handlers
            .handle_join_committee(join_event(left, entered.next()))
            .await
            .expect("handle the join of the node that left");
        handlers
            .handle_join_committee(join_event(arrived, entered.next()))
            .await
            .expect("handle the join of the node that arrived");

        let state = ctx.state();
        let active = state.next_joined.get_active();
        assert!(state.find_holder(left).is_none());
        assert!(state.find_holder(arrived).is_some());
        assert_eq!((active[0].node, active[1].node), (arrived, left));
    }

    // a fetch that lands on the epoch the node already holds keeps the joins
    // it handled live
    #[tokio::test]
    async fn refetch_keeps_joins() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Active)
            .next_committee_size(JOINED)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());
        let live = Address::new_unique();

        handlers
            .handle_join_committee(join_event(live, EPOCH.next()))
            .await
            .expect("handle join");
        handlers
            .handle_advance_epoch(EPOCH, SLOT)
            .await
            .expect("handle advance epoch");

        let state = ctx.state();
        assert_eq!(state.epoch(), EPOCH);
        assert_eq!(state.next_joined.len(), JOINED + 1);
        assert!(state.next_joined.get(live).is_some());
    }

    // a join for any epoch but the next one is dropped
    #[tokio::test]
    async fn stale_join() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Active)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());

        handlers
            .handle_join_committee(join_event(Address::new_unique(), EPOCH))
            .await
            .expect("handle join");

        assert!(ctx.state().next_joined.is_empty());
    }

    // the commit closes the epoch and sets the next nonce, and the next
    // epoch's settings stay as they were
    #[tokio::test]
    async fn commit_sets_nonce() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Active)
            .next_committee_size(JOINED)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());
        let before = ctx.state().next_epoch.expect("next epoch").preferences;
        let nonce = Hash::new_unique();

        handlers
            .handle_commit_epoch(EPOCH, nonce)
            .await
            .expect("handle commit epoch");

        let state = ctx.state();
        let next = state.next_epoch.expect("next epoch");
        assert_eq!(state.phase(), EpochPhase::Closing);
        assert_eq!(next.nonce, nonce);
        assert_eq!(next.preferences, before);
        assert!(!next.has_assignment_hash());
    }

    // the vote that lands writes the root and the settings its data carried,
    // and the vote hash is stored nowhere
    #[tokio::test]
    async fn vote_sets_root() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Closing)
            .next_committee_size(JOINED)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());
        let root = Hash::new_unique();
        let settings = NodePreferences { spool_groups: 4, ..NodePreferences::zeroed() };
        let vote_hash = hash_assignment_vote(&root, &settings);
        let recorded = VoteRecorded {
            kind: VoteKind::Assignment as u64,
            voting_epoch: EPOCH,
            target_epoch: EPOCH.next(),
            hash: vote_hash,
            signed_groups: 1,
            total_groups: 2,
            ..Zeroable::zeroed()
        };

        // One group still has to sign.
        handlers
            .handle_assignment_vote(recorded, root, settings)
            .await
            .expect("handle the first vote");
        assert!(!ctx.state().next_epoch.expect("next epoch").has_assignment_hash());

        let landed = VoteRecorded { signed_groups: 2, ..recorded };
        handlers
            .handle_assignment_vote(landed, root, settings)
            .await
            .expect("handle the landing vote");

        let next = ctx.state().next_epoch.expect("next epoch");
        assert_eq!(next.assignment_hash, root);
        assert_eq!(next.preferences, settings);
        assert_ne!(next.assignment_hash, vote_hash);
    }

    #[tokio::test]
    async fn publishes_state() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Closing)
            .next_committee_size(20)
            .advance_ready()
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());

        submit_advance_epoch(&ctx)
            .await
            .expect("submit advance epoch");

        handlers
            .handle_advance_epoch(EPOCH.next(), SLOT)
            .await
            .expect("handle advance epoch");

        let state = ctx.state();
        assert_eq!(state.epoch(), EPOCH.next());
        assert_eq!(state.phase(), EpochPhase::Sync);
    }

    #[tokio::test]
    async fn sync_spool_updates_group_and_phase() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Sync)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());

        let group = ctx.state().current.groups()[0];
        let spool = group.id.spool_at(0);
        handlers
            .handle_sync_spool(SpoolSynced {
                node: group.spools[0].node,
                epoch: EPOCH,
                group: group.id,
                spool,
                phase: EpochPhase::Snapshot as u64,
            })
            .await
            .expect("handle sync spool");

        let state = ctx.state();
        assert_eq!(state.phase(), EpochPhase::Snapshot);
        assert!(state.current.groups()[0].synced.is_set(0));
    }

    #[tokio::test]
    async fn advance_pool_does_not_mutate_protocol_state() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Snapshot)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());

        handlers
            .handle_advance_pool(PoolAdvanced {
                node: harness.node(NODE).node_address.into(),
                epoch: EPOCH,
                span: bytemuck::Zeroable::zeroed(),
                stake: tape_core::types::coin::TAPE(0),
            })
            .await
            .expect("handle advance pool");
        assert_eq!(ctx.state().phase(), EpochPhase::Snapshot);
    }

    #[tokio::test]
    async fn evict_drops_next_committee_member() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Closing)
            .next_committee_size(20)
            .advance_ready()
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());

        let target = ctx.state().next_joined.get_active()[0].node;

        handlers
            .handle_evict(NodeEvicted {
                node: target,
                target_epoch: EPOCH.next(),
            })
            .await
            .expect("handle evict");

        assert!(ctx.state().next_joined.get(target).is_none());
        assert!(ctx.state().is_evicted(target));
    }

    #[tokio::test]
    async fn evict_ignores_stale_target_epoch() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Closing)
            .next_committee_size(20)
            .advance_ready()
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());

        let target = ctx.state().next_joined.get_active()[0].node;

        handlers
            .handle_evict(NodeEvicted {
                node: target,
                target_epoch: EPOCH,
            })
            .await
            .expect("handle evict");

        assert!(ctx.state().next_joined.get(target).is_some());
        assert!(!ctx.state().is_evicted(target));
    }

    // a new standby vote updates the pool and wakes state subscribers; a duplicate or stale vote does not
    #[tokio::test]
    async fn standby_publishes() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Active)
            .next_committee_size(JOINED)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());
        let standby = ctx.state().next_joined.get_active()[0].node;
        let spool = SpoolIndex(2);
        let mut rx = ctx.subscribe_state();

        handlers
            .handle_standby(StandbyVoted { standby, spool, epoch: EPOCH })
            .await
            .expect("handle standby");

        assert!(rx.has_changed().expect("watch open"));
        rx.borrow_and_update();
        assert_eq!(ctx.state().get_standby_spools(standby), vec![spool]);

        // Duplicate and stale votes do not republish.
        handlers
            .handle_standby(StandbyVoted { standby, spool, epoch: EPOCH })
            .await
            .expect("handle duplicate standby");
        assert!(!rx.has_changed().expect("watch open"));

        handlers
            .handle_standby(StandbyVoted { standby, spool: SpoolIndex(3), epoch: EPOCH.next() })
            .await
            .expect("handle stale standby");
        assert!(!rx.has_changed().expect("watch open"));
        assert_eq!(ctx.state().get_standby_spools(standby), vec![spool]);
    }

    // evicting a node that never joined records the eviction and publishes a state update
    #[tokio::test]
    async fn evict_unjoined_publishes() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Active)
            .next_committee_size(JOINED)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());
        let unjoined = Address::new_unique();
        let mut rx = ctx.subscribe_state();

        assert!(ctx.state().next_joined.get(unjoined).is_none());

        handlers
            .handle_evict(NodeEvicted {
                node: unjoined,
                target_epoch: EPOCH.next(),
            })
            .await
            .expect("handle evict");

        assert!(rx.has_changed().expect("watch open"));
        rx.borrow_and_update();
        assert!(ctx.state().is_evicted(unjoined));

        // A repeat eviction does not publish again.
        handlers
            .handle_evict(NodeEvicted {
                node: unjoined,
                target_epoch: EPOCH.next(),
            })
            .await
            .expect("handle repeat evict");
        assert!(!rx.has_changed().expect("watch open"));
    }

    // a same-epoch refetch keeps the standby pool and evicted set built live
    #[tokio::test]
    async fn refetch_keeps_pool() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Active)
            .next_committee_size(JOINED)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());
        let standby = ctx.state().next_joined.get_active()[0].node;
        let evicted = Address::new_unique();
        let spool = SpoolIndex(4);

        handlers
            .handle_standby(StandbyVoted { standby, spool, epoch: EPOCH })
            .await
            .expect("handle standby");
        handlers
            .handle_evict(NodeEvicted { node: evicted, target_epoch: EPOCH.next() })
            .await
            .expect("handle evict");
        handlers
            .handle_advance_epoch(EPOCH, SLOT)
            .await
            .expect("handle same-epoch refetch");

        let state = ctx.state();
        assert_eq!(state.epoch(), EPOCH);
        assert_eq!(state.get_standby_spools(standby), vec![spool]);
        assert!(state.is_evicted(evicted));
    }

    // advancing to the next epoch drops the prior epoch's standby pool and evicted set
    #[tokio::test]
    async fn advance_drops_pool() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Closing)
            .next_committee_size(JOINED)
            .advance_ready()
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());
        let standby = ctx.state().next_joined.get_active()[0].node;
        let evicted = Address::new_unique();
        let spool = SpoolIndex(4);

        handlers
            .handle_standby(StandbyVoted { standby, spool, epoch: EPOCH })
            .await
            .expect("handle standby");
        handlers
            .handle_evict(NodeEvicted { node: evicted, target_epoch: EPOCH.next() })
            .await
            .expect("handle evict");

        submit_advance_epoch(&ctx)
            .await
            .expect("submit advance epoch");
        handlers
            .handle_advance_epoch(EPOCH.next(), SLOT)
            .await
            .expect("handle advance epoch");

        let state = ctx.state();
        assert_eq!(state.epoch(), EPOCH.next());
        assert!(state.standbys.is_empty());
        assert!(!state.is_evicted(evicted));
    }

    #[tokio::test]
    async fn start_network_is_noop_after_genesis() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Snapshot)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());

        handlers
            .handle_start_network(SLOT)
            .await
            .expect("handle start network");

        let state = ctx.state();
        assert_eq!(state.epoch(), EPOCH);
        assert_eq!(state.phase(), EpochPhase::Snapshot);
    }

}
