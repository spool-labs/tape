use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_api::program::tapedrive::blacklist_pda;
use tape_api::state::Epoch;
use tape_blocks::ParsedInstruction;
use tape_core::system::{EpochPhase, NodePreferences, VoteKind};
use tape_core::track::data::BlobData;
use tape_core::track::types::CompressedTrack;
use tape_core::types::EpochNumber;
use tape_crypto::{Address, Hash};
use tape_protocol::api::GetTrackDataReq;
use tape_protocol::{Api, ProtocolState};
use tape_retry::RetryConfig;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use tape_store::ops::{ObjectInfoOps, TapeOps, TapeTrackScan, TrackDataOps};
use tape_store::types::ObjectInfo;
use tracing::{debug, warn};

use crate::context::NodeContext;
use crate::core::chain_tx::spawn_guarded;
use crate::core::error::NodeError;
use crate::core::peer_call::call_peer;
use crate::core::types::ChannelName;
use crate::features::assignment::build::{AssignmentCandidate, build_assignment};
use crate::features::assignment::fanout::fanout_assignment_votes;
use crate::features::assignment::submit::{
    submit_assignment_finalization, submit_assignment_proposal, submit_ready_assignment_votes,
};
use crate::features::assignment::vote::create_assignment_votes;
use crate::features::blacklist::decode_blacklist_entry;
use crate::features::block::ingestor::ParsedBlock;
use crate::features::vote::all_vote_groups_signed;

const ASSIGNMENT_HEARTBEAT: Duration = Duration::from_secs(5);
const BLACKLIST_BATCH: usize = 256;
const MISMATCH_REBUILD_DELAY: Duration = Duration::from_secs(60);

/// Holds the last candidate this node built and serves it for that candidate's epochs
#[derive(Default)]
struct CandidateCache {
    candidate: Option<AssignmentCandidate>,
    rebuild_after: Option<Instant>,
}

impl CandidateCache {
    fn get(&self, voting_epoch: EpochNumber, target_epoch: EpochNumber) -> Option<&AssignmentCandidate> {
        self.candidate
            .as_ref()
            .filter(|cached| cached.voting_epoch == voting_epoch && cached.target_epoch == target_epoch)
    }

    fn may_build(&self, now: Instant) -> bool {
        self.rebuild_after.is_none_or(|after| now >= after)
    }

    fn keep(&mut self, candidate: AssignmentCandidate) {
        self.candidate = Some(candidate);
        self.rebuild_after = None;
    }

    /// Drop a candidate whose hash differs from the chain's, and hold off the next build
    fn reject(&mut self, now: Instant) {
        self.candidate = None;
        self.rebuild_after = Some(now + MISMATCH_REBUILD_DELAY);
    }
}

pub struct AssignmentManager<Db: Store, Cluster: Api, Blockchain: Rpc> {
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    block_rx: mpsc::Receiver<Arc<ParsedBlock>>,
    cancel: CancellationToken,
    vote_round: Option<JoinHandle<()>>,
    finalize: Option<JoinHandle<()>>,
    proposed: Arc<Mutex<HashSet<(EpochNumber, Hash)>>>,
    cache: CandidateCache,
}

impl<Db, Cluster, Blockchain> AssignmentManager<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    pub fn new(
        context: Arc<NodeContext<Db, Cluster, Blockchain>>,
        block_rx: mpsc::Receiver<Arc<ParsedBlock>>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            context,
            block_rx,
            cancel,
            vote_round: None,
            finalize: None,
            proposed: Arc::new(Mutex::new(HashSet::new())),
            cache: CandidateCache::default(),
        }
    }

    pub async fn run(mut self) -> Result<(), NodeError> {
        let mut heartbeat = tokio::time::interval(ASSIGNMENT_HEARTBEAT);

        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    if let Some(handle) = self.vote_round.take() {
                        handle.abort();
                    }
                    if let Some(handle) = self.finalize.take() {
                        handle.abort();
                    }
                    return Ok(());
                }
                received = self.block_rx.recv() => {
                    let Some(block) = received else {
                        return if self.cancel.is_cancelled() {
                            Ok(())
                        } else {
                            Err(NodeError::ChannelClosed { channel: ChannelName::AssignmentManager })
                        };
                    };
                    self.on_block(block).await?;
                }
                _ = heartbeat.tick() => {
                    self.try_progress_assignment().await?;
                }
            }
        }
    }

    async fn on_block(&mut self, block: Arc<ParsedBlock>) -> Result<(), NodeError> {
        for ix in &block.instructions {
            match ix {
                ParsedInstruction::VoteAssignment { event, root, settings, .. } => {

                    if event.kind != VoteKind::Assignment as u64 {
                        continue;
                    }

                    if all_vote_groups_signed(event) {

                        let state = self.context.state();
                        let state = if state.epoch() >= event.voting_epoch {
                            state
                        } else {
                            self.context.state
                                .wait_for_epoch(event.voting_epoch, &self.cancel).await?
                        };

                        if !validate_assignment_state(
                            state.as_ref(),
                            event.voting_epoch,
                            event.target_epoch,
                        ) {
                            continue;
                        }

                        self.on_assignment_canonical(state, event.target_epoch, *root, *settings)
                            .await?;
                    }
                }
                ParsedInstruction::CommitEpoch { .. } => {
                    self.try_progress_assignment().await?;
                }
                ParsedInstruction::ProposeAssignment { event, .. } => {
                    if let Ok(mut seen) = self.proposed.lock() {
                        seen.insert((event.voting_epoch, event.hash));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    async fn try_progress_assignment(&mut self) -> Result<(), NodeError> {
        let state = self.context.state();

        if let Ok(mut seen) = self.proposed.lock() {
            seen.retain(|&(epoch, _)| epoch >= state.epoch());
        }

        let Some(target_epoch) = heartbeat_assignment_target(state.as_ref()) else {
            return Ok(());
        };

        if let Some(next) = get_landed_assignment(&state, target_epoch) {
            self.on_assignment_canonical(state, target_epoch, next.assignment_hash, next.preferences)
                .await?;
            return Ok(());
        }

        let Some(candidate) = self.build_candidate(state.clone()).await? else {
            return Ok(());
        };

        self.spawn_vote_round(state, candidate);
        Ok(())
    }

    // Detach the proposal and vote submits so their round trips never block
    // the block loop. The in-flight guard drops the per-block and per-heartbeat
    // re-fire while a round is still running.
    fn spawn_vote_round(&mut self, state: Arc<ProtocolState>, candidate: AssignmentCandidate) {
        let ctx = self.context.clone();
        let cancel = self.cancel.clone();
        let proposed = self.proposed.clone();
        spawn_guarded(&mut self.vote_round, async move {
            if let Err(error) = run_vote_round(ctx, state, candidate, cancel, proposed).await {
                warn!(%error, "assignment: vote round task failed");
            }
        });
    }

    // The landed vote wrote `root` and `settings` to the target epoch.
    async fn on_assignment_canonical(
        &mut self,
        state: Arc<ProtocolState>,
        epoch: EpochNumber,
        root: Hash,
        settings: NodePreferences,
    ) -> Result<(), NodeError> {
        let Some(candidate) = self.build_candidate(state).await? else {
            return Ok(());
        };

        if candidate.target_epoch != epoch
            || candidate.root != root
            || candidate.settings != settings
        {
            warn!(
                epoch = epoch.0,
                local_epoch = candidate.target_epoch.0,
                local_root = %candidate.root,
                canonical_root = %root,
                local_settings = ?candidate.settings,
                canonical_settings = ?settings,
                "assignment: local candidate does not match canonical assignment"
            );
            self.cache.reject(Instant::now());
            return Ok(());
        }

        // Detach the finalize so its round trips never block the block loop.
        let ctx = self.context.clone();
        let cancel = self.cancel.clone();
        spawn_guarded(&mut self.finalize, async move {
            if let Err(error) = submit_assignment_finalization(&ctx, &candidate, &cancel).await {
                warn!(%error, epoch = epoch.0, "assignment: finalization task failed");
            }
        });
        Ok(())
    }

    async fn build_candidate(
        &mut self,
        state: Arc<ProtocolState>,
    ) -> Result<Option<AssignmentCandidate>, NodeError> {
        let Some(target_epoch) = state.next_epoch.as_ref().map(|next| next.id) else {
            return Ok(None);
        };
        // The phase can come from a fetch that ran ahead of the blocks the
        // state manager has handled, with joins still to come. The joined
        // set is whole once the state manager has handled the commit's block.
        if !state.has_closed_joins {
            return Ok(None);
        }
        if let Some(cached) = self.cache.get(state.epoch(), target_epoch) {
            return Ok(Some(cached.clone()));
        }
        // A store behind the tip builds the wrong candidate, and its votes wait anyway
        if !self.context.ingest.is_at_tip() || !self.cache.may_build(Instant::now()) {
            return Ok(None);
        }

        if !self.sync_blacklists(state.as_ref()).await? {
            return Ok(None);
        }

        let candidate = build_assignment(&self.context, state, &self.cancel).await?;
        if let Some(candidate) = &candidate {
            self.cache.keep(candidate.clone());
        }
        Ok(candidate)
    }

    async fn sync_blacklists(&self, state: &ProtocolState) -> Result<bool, NodeError> {
        let Some(next_epoch) = state.next_epoch.as_ref() else {
            return Ok(true);
        };
        let target_epoch = next_epoch.id;
        let voting_epoch = state.epoch();
        let members = state.next_joined.get_active();

        let mut complete = true;
        for member in members {
            let blacklist = blacklist_pda(member.node).0;
            let Some(tape) = self
                .context
                .store
                .get_tape(blacklist)
                .map_err(store_error("blacklist tape lookup"))?
            else {
                continue;
            };

            if tape.end_epoch <= target_epoch {
                continue;
            }

            let mut scan = TapeTrackScan::new(blacklist, tape.id, BLACKLIST_BATCH);
            while let Some(scanned) = scan
                .next_track(&self.context.store)
                .map_err(store_error("blacklist track scan"))?
            {
                if !self.track_before_cutoff(scanned.address, voting_epoch)? {
                    continue;
                }

                if scanned.data.is_some() {
                    continue;
                }

                match self
                    .fetch_entry(state, blacklist, scanned.address, &scanned.track)
                    .await?
                {
                    Some(data) => {
                        self.context
                            .store
                            .put_track_data(scanned.address, data)
                            .map_err(store_error("put blacklist track data"))?;
                    }
                    None => {
                        complete = false;
                        debug!(
                            node = %member.node,
                            track = %scanned.address,
                            "assignment: waiting for blacklist track data"
                        );
                    }
                }
            }
        }

        Ok(complete)
    }

    fn track_before_cutoff(
        &self,
        track: Address,
        voting_epoch: EpochNumber,
    ) -> Result<bool, NodeError> {
        let Some(info) = self
            .context
            .store
            .get_object_info(track)
            .map_err(store_error("blacklist object info lookup"))?
        else {
            return Ok(true);
        };

        // An entry removed before the voting epoch is out of the round, and no
        // peer still holds its payload.
        if let ObjectInfo::Deleted { deleted_epoch, .. } = info {
            return Ok(deleted_epoch >= voting_epoch);
        }

        let ObjectInfo::Valid {
            registered_epoch,
            certified_epoch,
            ..
        } = info
        else {
            return Ok(true);
        };

        let Some(certified_epoch) = certified_epoch else {
            return Ok(true);
        };

        Ok(registered_epoch < voting_epoch && certified_epoch < voting_epoch)
    }

    async fn fetch_entry(
        &self,
        state: &ProtocolState,
        blacklist: Address,
        track_address: Address,
        track: &CompressedTrack,
    ) -> Result<Option<BlobData>, NodeError> {
        let peers = state.group_peers_with_prev(track.group);
        if peers.is_empty() {
            return Ok(None);
        }

        let req = GetTrackDataReq { track: track_address };
        for (_, node) in peers {
            if node == self.context.node_address() {
                continue;
            }

            let result = call_peer(
                RetryConfig::three(),
                node,
                Some(&self.cancel),
                || self.context.api.get_track_data(node, &req),
            )
            .await;

            let Ok(res) = result else {
                continue;
            };

            if let Err(error) = decode_blacklist_entry(track_address, blacklist, track, &res.data) {
                warn!(
                    node = %node,
                    track = %track_address,
                    %error,
                    "assignment: peer returned invalid blacklist track data"
                );
                continue;
            }

            return Ok(Some(res.data));
        }

        Ok(None)
    }

}

// Drive one assignment vote round to completion: propose, sign local votes, fan
// them out to peers, then submit the aggregated group votes. Every member runs
// this at once, so it runs detached and each submit simulates before it sends.
async fn run_vote_round<Db, Cluster, Blockchain>(
    ctx: Arc<NodeContext<Db, Cluster, Blockchain>>,
    state: Arc<ProtocolState>,
    candidate: AssignmentCandidate,
    cancel: CancellationToken,
    proposed: Arc<Mutex<HashSet<(EpochNumber, Hash)>>>,
) -> Result<(), NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    submit_assignment_proposal(&ctx, &candidate, &cancel, &proposed).await?;
    create_assignment_votes(&ctx, state.as_ref(), &candidate, &cancel).await?;
    fanout_assignment_votes(&ctx, state.as_ref(), &candidate, &cancel).await?;
    submit_ready_assignment_votes(&ctx, state.as_ref(), &candidate, &cancel).await?;

    Ok(())
}

/// The target epoch, once the assignment vote wrote its root and settings
fn get_landed_assignment(state: &ProtocolState, target_epoch: EpochNumber) -> Option<Epoch> {
    let next_epoch = state.next_epoch.as_ref()?;
    if next_epoch.id != target_epoch || !next_epoch.has_assignment_hash() {
        return None;
    }

    Some(*next_epoch)
}

fn heartbeat_assignment_target(state: &ProtocolState) -> Option<EpochNumber> {
    let target_epoch = state.next_epoch.as_ref()?.id;
    if !validate_assignment_state(state, state.epoch(), target_epoch) {
        return None;
    }

    Some(target_epoch)
}

fn validate_assignment_state(
    state: &ProtocolState,
    voting_epoch: EpochNumber,
    target_epoch: EpochNumber,
) -> bool {
    if state.epoch() != voting_epoch {
        return false;
    }

    if state.phase() != EpochPhase::Closing {
        return false;
    }

    let Some(next_epoch) = state.next_epoch.as_ref() else {
        return false;
    };

    if next_epoch.id != target_epoch {
        return false;
    }

    true
}

fn store_error(label: &'static str) -> impl FnOnce(tape_store::error::TapeStoreError) -> NodeError {
    move |error| NodeError::Store(format!("{label}: {error}"))
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::event::{EpochCommitted, NodeJoinedCommittee, VoteProposed};
    use tape_api::program::tapedrive::assignment_vote_pda;
    use tape_core::types::SlotNumber;

    use super::*;
    use crate::core::ingest::IngestState;
    use crate::features::state::handlers::ProtocolStateHandlers;
    use crate::harness::NodeHarness;

    fn candidate(voting_epoch: EpochNumber, target_epoch: EpochNumber) -> AssignmentCandidate {
        AssignmentCandidate {
            voting_epoch,
            target_epoch,
            nonce: Hash::default(),
            root: Hash::new_unique(),
            settings: Zeroable::zeroed(),
            hash: Hash::new_unique(),
            groups: Vec::new(),
        }
    }

    // a kept candidate serves its own epochs and no others
    #[test]
    fn cache_epochs() {
        let mut cache = CandidateCache::default();
        let kept = candidate(EpochNumber(5), EpochNumber(6));
        cache.keep(kept.clone());

        assert_eq!(cache.get(EpochNumber(5), EpochNumber(6)).map(|cached| cached.hash), Some(kept.hash));
        assert!(cache.get(EpochNumber(6), EpochNumber(7)).is_none());
        assert!(cache.get(EpochNumber(5), EpochNumber(7)).is_none());
    }

    // a rejected candidate is dropped, and the next build waits out the delay
    #[test]
    fn mismatch_backoff() {
        let mut cache = CandidateCache::default();
        let now = Instant::now();
        cache.keep(candidate(EpochNumber(5), EpochNumber(6)));
        assert!(cache.may_build(now));

        cache.reject(now);

        assert!(cache.get(EpochNumber(5), EpochNumber(6)).is_none());
        assert!(!cache.may_build(now + MISMATCH_REBUILD_DELAY / 2));
        assert!(cache.may_build(now + MISMATCH_REBUILD_DELAY));
        cache.keep(candidate(EpochNumber(5), EpochNumber(6)));
        assert!(cache.may_build(now));
    }

    // the heartbeat in Closing builds once and serves the same candidate after
    #[tokio::test]
    async fn builds_once() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .phase(EpochPhase::Closing)
            .next_committee_size(20)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(0);
        ctx.ingest.publish(IngestState::AtTip);
        let (_block_tx, block_rx) = mpsc::channel(1);
        let mut manager = AssignmentManager::new(ctx.clone(), block_rx, CancellationToken::new());

        let first = manager.build_candidate(ctx.state()).await.expect("build").expect("a candidate");
        assert!(manager.cache.get(first.voting_epoch, first.target_epoch).is_some());
        let second = manager.build_candidate(ctx.state()).await.expect("build").expect("a candidate");

        assert_eq!(first.hash, second.hash);
    }

    // an advance fetch that reads the epoch as Closing while its joins are
    // still queued builds nothing, and the commit's block opens the build
    #[tokio::test]
    async fn waits_for_commit_block() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .phase(EpochPhase::Closing)
            .next_committee_size(20)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(0);
        ctx.ingest.publish(IngestState::AtTip);
        let cancel = CancellationToken::new();
        let seeded = ctx.state();
        let epoch = seeded.epoch();
        let nonce = seeded.next_epoch.expect("next epoch").nonce;
        let expected = build_assignment(&ctx, seeded.clone(), &cancel)
            .await
            .expect("build")
            .expect("a candidate");

        // The node handles the advance from an older epoch, and its fetch
        // reads the chain past the commit.
        let handlers = ProtocolStateHandlers::new(ctx.clone(), cancel.clone());
        ctx.set_state(ProtocolState::default()).expect("publish an older state");
        handlers
            .handle_advance_epoch(epoch, SlotNumber(1))
            .await
            .expect("handle advance epoch");
        let (_block_tx, block_rx) = mpsc::channel(1);
        let mut manager = AssignmentManager::new(ctx.clone(), block_rx, cancel);

        let fetched = ctx.state();
        assert_eq!(fetched.phase(), EpochPhase::Closing);
        assert!(fetched.next_joined.is_empty());
        assert!(manager.build_candidate(fetched).await.expect("build").is_none());

        // Every join is in, and the commit's block is still to come.
        for joined in seeded.next_joined.get_active() {
            let event = NodeJoinedCommittee {
                node: joined.node,
                stake: joined.stake,
                preferences: joined.preferences,
                activation_epoch: epoch.next(),
                ..Zeroable::zeroed()
            };
            handlers.handle_join_committee(event).await.expect("handle join");
        }
        assert!(manager.build_candidate(ctx.state()).await.expect("build").is_none());
        assert!(manager.cache.candidate.is_none());

        handlers.handle_commit_epoch(epoch, nonce).await.expect("handle commit epoch");
        let built = manager.build_candidate(ctx.state()).await.expect("build").expect("a candidate");

        assert_eq!(built.hash, expected.hash);
    }

    // a node behind the tip builds nothing, and builds once it reaches the tip
    #[tokio::test]
    async fn tip_gate() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .phase(EpochPhase::Closing)
            .next_committee_size(20)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(0);
        ctx.ingest.publish(IngestState::Stalled { since: Instant::now() });
        let (_block_tx, block_rx) = mpsc::channel(1);
        let mut manager = AssignmentManager::new(ctx.clone(), block_rx, CancellationToken::new());

        assert!(manager.build_candidate(ctx.state()).await.expect("build").is_none());
        assert!(manager.cache.candidate.is_none());

        ctx.ingest.publish(IngestState::AtTip);
        assert!(manager.build_candidate(ctx.state()).await.expect("build").is_some());
    }

    // a landed vote is this node's candidate only when both the root and the
    // settings match: a match starts the finalize, and other settings with
    // the same root drop the candidate
    #[tokio::test]
    async fn settings_mismatch() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .phase(EpochPhase::Closing)
            .next_committee_size(20)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(0);
        ctx.ingest.publish(IngestState::AtTip);
        let (_block_tx, block_rx) = mpsc::channel(1);
        let mut manager = AssignmentManager::new(ctx.clone(), block_rx, CancellationToken::new());
        let candidate = manager.build_candidate(ctx.state()).await.expect("build").expect("a candidate");
        let target = candidate.target_epoch;

        manager
            .on_assignment_canonical(ctx.state(), target, candidate.root, candidate.settings)
            .await
            .expect("matching vote handled");
        assert!(manager.finalize.is_some());
        assert!(manager.cache.candidate.is_some());

        let other = NodePreferences {
            max_reservation_epochs: candidate.settings.max_reservation_epochs + 1,
            ..candidate.settings
        };
        manager
            .on_assignment_canonical(ctx.state(), target, candidate.root, other)
            .await
            .expect("other settings handled");
        assert!(manager.cache.candidate.is_none());
    }

    // a proposal for a hash no node holds, landing in the commit block, leaves
    // a node free to propose its own
    #[tokio::test]
    async fn junk_proposal_in_commit_block() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .phase(EpochPhase::Closing)
            .next_committee_size(20)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(0);
        ctx.ingest.publish(IngestState::AtTip);
        let epoch = harness.epoch();
        let cancel = CancellationToken::new();

        let candidate = build_assignment(&ctx, ctx.state(), &cancel)
            .await
            .expect("build")
            .expect("a candidate");

        let (_block_tx, block_rx) = mpsc::channel(1);
        let mut manager = AssignmentManager::new(ctx.clone(), block_rx, cancel);

        let junk = Hash::new_unique();
        let block = ParsedBlock {
            slot: SlotNumber(1),
            blockhash: Hash::default(),
            previous_blockhash: Hash::default(),
            block_time: None,
            instructions: vec![
                ParsedInstruction::CommitEpoch {
                    event: EpochCommitted { epoch, ..Zeroable::zeroed() },
                },
                ParsedInstruction::ProposeAssignment {
                    hash: junk,
                    proposer: Address::new_unique(),
                    event: VoteProposed {
                        kind: VoteKind::Assignment as u64,
                        voting_epoch: epoch,
                        target_epoch: epoch.next(),
                        hash: junk,
                        ..Zeroable::zeroed()
                    },
                },
            ],
            instruction_tx_ids: Vec::new(),
        };

        manager.on_block(Arc::new(block)).await.expect("block handled");
        let round = manager.vote_round.take().expect("a vote round started");
        round.await.expect("vote round joins");

        let (vote, _) = assignment_vote_pda(epoch, epoch.next(), candidate.hash);
        assert!(
            ctx.rpc.rpc().get_account(&vote).await.is_ok(),
            "the node's own hash has no vote account"
        );
    }
}
