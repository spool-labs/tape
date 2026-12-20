//! The spool manager is the part of the node that makes sure the node has all
//! of the data for every spool it owns. A node can be missing some of that
//! data after it takes over a spool from another node, or when part of an
//! upload never reached it. For each spool, the manager keeps a list on disk
//! of the tracks whose data we don't have yet, the missing_list, and works
//! through it a short stretch at a time.
//!
//! ```text
//! every second, and whenever a fetch finishes:
//!   record what each finished fetch got and what failed
//!   if a new epoch has started, note which spools we gained and lost
//!   once we are caught up with the chain:
//!     take a turn on each of the next few spools we own
//!     a spool with nothing missing and nothing left to scan sits out until
//!     the next wake
//! ```

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use tape_core::erasure::leaf_position;
use tape_core::spooler::GroupFold;
use tape_core::types::{EpochNumber, SpoolIndex, WallTime};
use tape_crypto::address::Address;
use tape_peer::limits::PeerLimits;
use tape_peer::score::{PeerOutcome, PeerScores};
use tape_protocol::{Api, ProtocolState};
use tape_recover::attempt::{AttemptFailure, Method};
use tape_recover::fetch::{FetchPool, FetchRes, FetchTrack};
use tape_recover::limits::SpoolLimits;
use tape_recover::track::{MissingTrack, TrackOrigin};
use tape_rpc::Rpc;
use tape_store::ops::{MetaOps, SpoolOps};
use tape_store_api::Store;
use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::config::recovery::RecoveryConfig;
use crate::context::NodeContext;
use crate::core::error::NodeError;
use crate::core::ingest::{store_caught_up_slot, SLOT_MS};
use crate::features::spool::advance::{
    get_owned_and_warm_spools, get_warm_spools, get_worked_live_spools,
    start_new_epoch, sync_spool_states,
};
use crate::features::spool::error::SpoolError;
use crate::features::spool::history::{hand_off_evicted, record_epoch_owners};
use crate::features::spool::scan::{is_upload_live, scan_uploads};
use crate::features::store::apply::REPAIR_GRACE_SLOTS;

/// The spool manager's one task
pub struct SpoolManager<Db: Store, Cluster: Api, Blockchain: Rpc> {
    pub context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    pub limits: SpoolLimits,
    pub upload_wait: Duration,
    pub cancel: CancellationToken,
    pub peer_scores: PeerScores,
    pub fetch_pool: FetchPool<Id>,
    pub tasks: JoinSet<FetchRes>,
    pub cursors: HashMap<SpoolIndex, MissingTrack>,
    pub epoch: Option<EpochNumber>,
    pub uploads_scanned: Option<EpochNumber>,
    pub warm_spools: Vec<SpoolIndex>,
    pub last_state: Option<Arc<ProtocolState>>,
    pub next_spool: usize,
}

impl<Db, Cluster, Blockchain> SpoolManager<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    /// A spool manager with no fetches running and no epoch seen yet
    pub fn new(
        context: Arc<NodeContext<Db, Cluster, Blockchain>>,
        config: RecoveryConfig,
        cancel: CancellationToken,
    ) -> Self {

        let limits = SpoolLimits::from(&config);
        let upload_wait = get_upload_wait(&context);
        let peer_scores = PeerScores::new(PeerLimits::from(&config));
        let fetch_pool = FetchPool::default();
        let tasks = JoinSet::new();
        let cursors = HashMap::new();

        Self {
            context,
            limits,
            upload_wait,
            cancel,
            peer_scores,
            fetch_pool,
            tasks,
            cursors,
            epoch: None,
            uploads_scanned: None,
            warm_spools: Vec::new(),
            last_state: None,
            next_spool: 0,
        }
    }

    /// Wake at start, then when a fetch finishes or the wake time passes,
    /// until cancelled
    pub async fn run(mut self) -> Result<(), NodeError> {
        let wake = self.limits.wake;
        loop {
            if self.cancel.is_cancelled() {
                break;
            }
            self.wake();
            tokio::select! {
                // Safe: cancelled holds no state
                _ = self.cancel.cancelled() => break,

                // Safe: join_next only takes a fetch that has finished
                Some(joined) = self.tasks.join_next_with_id() => {
                    self.record_finished_fetch(joined);
                }

                // Safe: a sleep dropped early loses nothing
                _ = sleep(wake) => {}
            }
        }
        self.tasks.shutdown().await;
        Ok(())
    }

    /// Record the finished fetches, start the new epoch when the epoch
    /// changed, sync warm spools when the warm set changed mid-epoch, and
    /// take turns while our node is at the tip
    fn wake(&mut self) {
        self.record_finished_fetches();
        let state = self.context.state();
        let Some(fold) = state.fold() else {
            return;
        };
        if self.epoch != Some(state.epoch()) {
            if let Err(error) = self.start_epoch(&state) {
                warn!(%error, "spool: epoch turn failed");
                return;
            }
        } else {
            let warm = get_warm_spools(&state, self.context.node_address());
            if warm != self.warm_spools {
                if let Err(error) = self.update_warm_spools(&state, warm) {
                    warn!(%error, "spool: warm spool update failed");
                    return;
                }
            }
        }
        self.last_state = Some(Arc::clone(&state));
        if self.context.is_at_tip() {
            self.scan_epoch_uploads(&state);
            self.take_turns(&state, fold);
        }
    }

    /// Once per epoch after the store catches up to the new epoch's start slot,
    /// enqueue missing slices for uncertified carryover uploads on owned spools.
    fn scan_epoch_uploads(&mut self, state: &ProtocolState) {
        let epoch = state.epoch();
        if self.uploads_scanned == Some(epoch) {
            return;
        }
        if epoch.0 > 1 {
            let progress = self.context.ingest.progress();
            let caught_up = store_caught_up_slot(&progress, || {
                self.context.store.get_sync_cursor()
            });
            match caught_up {
                Ok(Some((_, slot))) if slot >= state.current.epoch.start_slot => {}
                Ok(_) => return,
                Err(error) => {
                    warn!(%error, "spool: sync cursor read failed");
                    return;
                }
            }
        }
        match scan_uploads(
            &self.context.store,
            state,
            self.context.node_address(),
            self.context.params().profile,
        ) {
            Ok(_) => self.uploads_scanned = Some(epoch),
            Err(error) => warn!(%error, "spool: carryover upload scan failed"),
        }
    }

    /// Record every fetch that has finished since the last wake
    pub fn record_finished_fetches(&mut self) {
        while let Some(joined) = self.tasks.try_join_next_with_id() {
            self.record_finished_fetch(joined);
        }
    }

    /// A fetch ended: let go of what it held, and record its result
    fn record_finished_fetch(
        &mut self,
        joined: Result<(Id, FetchRes), JoinError>,
    ) {
        let id = match &joined {
            Ok((id, _)) => *id,
            Err(error) => error.id(),
        };
        if let Some(req) = self.fetch_pool.remove(id) {
            let mut finished = HashSet::with_capacity(req.peers.len());
            for peer in &req.peers {
                if finished.insert(peer.peer) {
                    self.peer_scores.finish_fetch(peer.peer);
                }
            }
        }
        match joined {
            Ok((_, res)) => self.record_fetch_result(res),
            Err(error) => warn!(%error, "spool: fetch ended without a result"),
        }
    }

    /// Update each peer's score, then each track's missing track
    pub fn record_fetch_result(&mut self, res: FetchRes) {
        let now = WallTime::now();
        let mut outcomes: HashMap<Address, PeerOutcome> = HashMap::new();
        for (peer, outcome) in &res.peers {
            outcomes
                .entry(*peer)
                .and_modify(|current| {
                    *current = merge_peer_outcome(*current, *outcome);
                })
                .or_insert(*outcome);
        }
        for (peer, outcome) in outcomes {
            self.peer_scores.record_peer_outcome(peer, outcome, now);
        }
        let method = res.req.method;
        for (address, outcome) in &res.tracks {
            let Some(track) = res.req.get_track(*address) else {
                continue;
            };
            let recorded =
                self.record_track_result(method, track, *outcome, now);
            if let Err(error) = recorded {
                warn!(%address, %error, "spool: missing track write failed");
            }
        }
        let tracks = res.tracks.len();
        let peers = &res.peers;
        debug!(?method, ?peers, tracks, "spool: fetch finished");
    }

    /// A track that got what it lacked leaves the missing_list; any other
    /// records its failure
    fn record_track_result(
        &self,
        method: Method,
        track: &FetchTrack,
        outcome: Result<(), AttemptFailure>,
        now: WallTime,
    ) -> Result<(), SpoolError> {
        let store = &self.context.store;
        let mut missing = track.missing_track;
        let failure = match outcome {
            Ok(()) => {
                if missing.origin == TrackOrigin::Upload {
                    let state = self.context.state();
                    let epoch = state.epoch();
                    if is_upload_live(store, missing.track, &track.track, epoch)? {
                        self.context.blocks.record_local_slice(
                            &state,
                            epoch,
                            missing.track,
                            track.track.group,
                            leaf_position(missing.spool).as_usize(),
                            track.track.value_hash,
                        );
                    }
                }
                return Ok(store.delete_missing_track(&missing)?);
            }
            Err(failure) => failure,
        };
        let gone_after = self.peer_scores.get_limits().gone_after;
        let epoch = track.holder_epoch;
        missing.record_failure(method, failure, epoch, gone_after, now);
        Ok(store.put_missing_track(&missing)?)
    }

    /// At a turn, hand off evicted holders from the closed epoch; at start,
    /// record last epoch's owners; then start the new epoch and keep cursors
    /// only for spools still owned or warmed
    fn start_epoch(&mut self, state: &ProtocolState) -> Result<(), SpoolError> {
        let context = &self.context;
        let profile = context.params().profile;
        match self.epoch {
            Some(previous_epoch) => {
                if let Some(closed) = &self.last_state {
                    if closed.epoch() == previous_epoch {
                        hand_off_evicted(
                            &context.store,
                            closed,
                            profile,
                            &self.limits,
                        )?;
                    }
                }
            }
            None => {
                if let Some(previous) = &state.previous {
                    record_epoch_owners(&context.store, previous, profile)?;
                }
            }
        }
        let scores = &mut self.peer_scores;
        start_new_epoch(context, state, scores, &self.limits)?;

        self.retain_worked_cursors(state);
        self.warm_spools = get_warm_spools(state, self.context.node_address());
        self.epoch = Some(state.epoch());
        Ok(())
    }

    /// Update spool_states and cursors for a mid-epoch change to the warm set
    fn update_warm_spools(
        &mut self,
        state: &ProtocolState,
        warm: Vec<SpoolIndex>,
    ) -> Result<(), SpoolError> {
        let me = self.context.node_address();
        let owned_and_warm = get_owned_and_warm_spools(state, me);
        sync_spool_states(
            &self.context.store,
            &owned_and_warm,
            state.epoch(),
            &self.limits,
        )?;
        self.retain_worked_cursors(state);
        self.warm_spools = warm;
        Ok(())
    }

    /// Drop cursors for spools neither owned nor warmed
    fn retain_worked_cursors(&mut self, state: &ProtocolState) {
        let me = self.context.node_address();
        let worked: HashSet<SpoolIndex> = get_worked_live_spools(state, me)
            .into_iter()
            .collect();
        let is_worked = |spool: &SpoolIndex, _: &mut MissingTrack| {
            worked.contains(spool)
        };
        self.cursors.retain(is_worked);
    }

    /// Up to the most turns, round robin over the spools we own or warm;
    /// none once the fetch_pool is full. A spool with nothing to do sits out
    /// the rest of the wake.
    pub fn take_turns(&mut self, state: &ProtocolState, fold: GroupFold) {
        self.upload_wait = get_upload_wait(&self.context);
        let me = self.context.node_address();
        let spools = get_worked_live_spools(state, me);
        let mut idle = HashSet::new();
        for _ in 0..self.limits.turns_per_wake {
            let is_full = self.fetch_pool.is_full(&self.limits);
            if is_full || idle.len() == spools.len() {
                return;
            }
            let spool = spools[self.next_spool % spools.len()];
            self.next_spool = self.next_spool.wrapping_add(1);
            if idle.contains(&spool) {
                continue;
            }
            match self.take_turn(state.epoch(), fold, spool) {
                Ok(true) => {
                    idle.insert(spool);
                }
                Ok(false) => {}
                Err(error) => warn!(%spool, %error, "spool: turn failed"),
            }
        }
    }
}

/// After the upload, the uploader's time to deliver, at the network's
/// measured slot length
pub fn get_upload_wait<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: &NodeContext<Db, Cluster, Blockchain>,
) -> Duration {
    let progress = context.ingest.progress();
    get_grace_wait(progress.slot_ms().unwrap_or(SLOT_MS))
}

/// The upload's grace slots at a slot length
fn get_grace_wait(slot_ms: u64) -> Duration {
    Duration::from_millis(REPAIR_GRACE_SLOTS.0.saturating_mul(slot_ms))
}

/// Merge multiple outcomes for the same peer within one multi-wave fetch so a
/// failure is not erased by a `Worked` call and `Worked` calls combine bytes
fn merge_peer_outcome(current: PeerOutcome, next: PeerOutcome) -> PeerOutcome {
    match (current, next) {
        (
            PeerOutcome::Worked { bytes: a_bytes, elapsed: a_elapsed },
            PeerOutcome::Worked { bytes: b_bytes, elapsed: b_elapsed },
        ) => PeerOutcome::Worked {
            bytes: a_bytes.saturating_add(b_bytes),
            elapsed: a_elapsed.saturating_add(b_elapsed),
        },
        (
            PeerOutcome::Refused { wait: a },
            PeerOutcome::Refused { wait: b },
        ) => PeerOutcome::Refused { wait: a.max(b) },
        (left, right) => {
            if outcome_severity(right) > outcome_severity(left) {
                right
            } else {
                left
            }
        }
    }
}

fn outcome_severity(outcome: PeerOutcome) -> u8 {
    match outcome {
        PeerOutcome::Worked { .. } => 0,
        PeerOutcome::Refused { .. } => 1,
        PeerOutcome::TooSlow => 2,
        PeerOutcome::Down => 3,
        PeerOutcome::WrongData => 4,
    }
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use peer_memory::MemoryApi;
    use rpc_litesvm::LiteSvmRpc;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::erasure::leaf_position;
    use tape_core::spooler::{GroupIndex, VirtualGroup};
    use tape_core::system::NodePreferences;
    use tape_core::types::coin::TAPE;
    use tape_crypto::address::Address;
    use tape_peer::score::{PeerOutcome, PeerStatus};
    use tape_protocol::state::Joined;
    use tape_protocol::EpochBundle;
    use tape_recover::attempt::Attempt;
    use tape_recover::history::{get_holders, Holder};
    use tape_recover::state::is_ready_to_attest;
    use tape_store::ops::{SliceOps, TrackDataOps};
    use tape_store_memory::MemoryStore;

    use super::*;
    use crate::features::spool::fixture::{
        at_tip, hold_before, lacking, Lacking, Peers,
    };
    use crate::features::spool::history::load_owner_history;

    type TestManager = SpoolManager<MemoryStore, MemoryApi, LiteSvmRpc>;

    const HOLDER: Address = Address::new([0xA1; 32]);
    const STANDBY: Address = Address::new([0xB2; 32]);
    const OUTSIDER: Address = Address::new([0xC3; 32]);

    fn joined(node: Address, stake: u64) -> Joined {
        Joined {
            node,
            stake: TAPE(stake),
            preferences: NodePreferences::zeroed(),
        }
    }

    /// Another live spool in group 0 that node 0 does not own, with its
    /// stored spool for `lacking.track`
    fn other_spool(lacking: &Lacking) -> (SpoolIndex, SpoolIndex) {
        let ours = leaf_position(lacking.spool).as_usize();
        let width = usize::from(TAPENET_PROFILE.n());
        let position = (ours + 1) % width;
        let live = GroupIndex::containing(lacking.spool).spool_at(position);
        let stored = lacking.track.track.group.spool_at(position);
        (live, stored)
    }

    /// Advance a state by one epoch, keeping the same group holders and
    /// dropping the standby pool and joined set
    fn advance_state(previous: &ProtocolState) -> ProtocolState {
        let next_epoch = previous.epoch().next();
        let mut system = previous.system;
        system.current_epoch = next_epoch;

        let mut epoch = previous.current.epoch;
        epoch.id = next_epoch;
        let mut groups = previous.current.groups().to_vec();
        for group in &mut groups {
            group.epoch = next_epoch;
        }
        let current = EpochBundle::new(epoch, groups);
        let mut next = ProtocolState::new(system, current);
        next.previous = Some(previous.current.clone());
        next
    }

    fn manager(lacking: &Lacking) -> TestManager {
        let ctx = Arc::clone(&lacking.ctx);
        let config = RecoveryConfig::default();
        SpoolManager::new(ctx, config, CancellationToken::new())
    }

    /// Wait for every running fetch and record what each sends back
    async fn settle(manager: &mut TestManager) {
        loop {
            let joined = manager.tasks.join_next_with_id().await;
            let Some(joined) = joined else {
                return;
            };
            manager.record_finished_fetch(joined);
        }
    }

    /// The track's missing track in our stored spool's missing_list
    fn missing_of(lacking: &Lacking) -> Option<MissingTrack> {
        let store = &lacking.ctx.store;
        let read = store.get_missing_track(lacking.stored(), lacking.address);
        read.expect("read")
    }

    fn last_attempt(lacking: &Lacking) -> Attempt {
        let missing = missing_of(lacking).expect("a missing track");
        missing.last_attempt.expect("an attempt")
    }

    fn is_ready(lacking: &Lacking) -> bool {
        let store = &lacking.ctx.store;
        let (spool, fold) = (lacking.spool, lacking.fold);
        let states = store.get_live_spool_states(spool, fold).expect("states");
        let has_handover = store.has_handover_tracks(spool, fold);
        let carried = fold.carried_count(GroupIndex::containing(spool));
        let has_handover = has_handover.expect("handover");
        is_ready_to_attest(&states, carried, has_handover)
    }

    fn epoch_before(lacking: &Lacking) -> EpochNumber {
        lacking.ctx.state().epoch().saturating_sub(EpochNumber(1))
    }

    // a gained spool scans its missing_list, a holder's transfer brings the
    // slice, and the node is then ready to attest
    #[tokio::test]
    async fn transfer_gets_slice() {
        let lacking = lacking(Peers::Serve).await;
        let mut manager = manager(&lacking);
        manager.wake();
        hold_before(&lacking, HOLDER);
        at_tip(&lacking.ctx);

        assert!(!is_ready(&lacking));
        manager.wake();
        settle(&mut manager).await;

        assert!(lacking.has_slice());
        assert!(missing_of(&lacking).is_none());
        assert!(is_ready(&lacking));
    }

    // a spool is idle once its missing_list is empty and its scan is done
    #[tokio::test]
    async fn idle_when_done() {
        let lacking = lacking(Peers::Serve).await;
        let mut manager = manager(&lacking);
        manager.wake();
        hold_before(&lacking, HOLDER);
        at_tip(&lacking.ctx);
        let (epoch, fold) = (lacking.ctx.state().epoch(), lacking.fold);

        let busy = manager.take_turn(epoch, fold, lacking.spool);
        settle(&mut manager).await;
        let idle = manager.take_turn(epoch, fold, lacking.spool);

        assert!(!busy.expect("turn with a missing track"));
        assert!(idle.expect("turn on an empty list"));
    }

    // a holder that lacks the slice passes the track to older holders, and
    // with none left the next turn tries a repair
    #[tokio::test]
    async fn holder_lacks() {
        let lacking = lacking(Peers::Lack).await;
        let mut manager = manager(&lacking);
        manager.wake();
        hold_before(&lacking, HOLDER);
        at_tip(&lacking.ctx);

        manager.wake();
        settle(&mut manager).await;
        let missing = missing_of(&lacking).expect("a missing track");
        assert_eq!(missing.owner_epoch_tried, epoch_before(&lacking));
        assert_eq!(last_attempt(&lacking).method, Method::Transfer);

        manager.wake();
        settle(&mut manager).await;
        let missing = missing_of(&lacking).expect("a missing track");
        let attempt = last_attempt(&lacking);
        assert_eq!(attempt.method, Method::Repair);
        assert_eq!(attempt.failure, AttemptFailure::NotHeld);
        assert!(missing.failing_since.is_some());
        assert!(!is_ready(&lacking));
    }

    // a holder that's down rests, and the track waits on it: nothing else is
    // tried in its place
    #[tokio::test]
    async fn holder_down() {
        let lacking = lacking(Peers::Down).await;
        let mut manager = manager(&lacking);
        manager.wake();
        hold_before(&lacking, HOLDER);
        at_tip(&lacking.ctx);

        manager.wake();
        settle(&mut manager).await;
        let attempt = last_attempt(&lacking);
        assert_eq!(attempt.method, Method::Transfer);
        assert_eq!(attempt.failure, AttemptFailure::Down);

        manager.wake();
        assert!(manager.tasks.is_empty());
        assert_eq!(last_attempt(&lacking).method, Method::Transfer);
    }

    // a holder that answers with nothing doesn't have the track, so the
    // track moves past it at once and the next turn repairs it
    #[tokio::test]
    async fn empty_answer() {
        let lacking = lacking(Peers::Empty).await;
        let mut manager = manager(&lacking);
        manager.wake();
        hold_before(&lacking, HOLDER);
        at_tip(&lacking.ctx);

        manager.wake();
        settle(&mut manager).await;
        let missing = missing_of(&lacking).expect("a missing track");
        assert_eq!(missing.owner_epoch_tried, epoch_before(&lacking));
        assert_eq!(last_attempt(&lacking).failure, AttemptFailure::NotHeld);
        assert!(!lacking.has_slice());

        manager.wake();
        settle(&mut manager).await;
        assert!(lacking.has_slice());
        assert!(missing_of(&lacking).is_none());
    }

    // a holder that sends another position's slice passes the track on at
    // once, and the next turn repairs it
    #[tokio::test]
    async fn holder_wrong_data() {
        let lacking = lacking(Peers::Wrong).await;
        let mut manager = manager(&lacking);
        manager.wake();
        hold_before(&lacking, HOLDER);
        at_tip(&lacking.ctx);

        manager.wake();
        settle(&mut manager).await;
        let missing = missing_of(&lacking).expect("a missing track");
        assert_eq!(missing.owner_epoch_tried, epoch_before(&lacking));
        assert_eq!(last_attempt(&lacking).failure, AttemptFailure::WrongData);
        assert!(!lacking.has_slice());

        manager.wake();
        settle(&mut manager).await;
        assert!(lacking.has_slice());
        assert!(missing_of(&lacking).is_none());
    }

    // with no holder the track is repaired from the spool_group's helpers
    #[tokio::test]
    async fn repairs_without_holders() {
        let lacking = lacking(Peers::Serve).await;
        let mut manager = manager(&lacking);
        manager.wake();
        at_tip(&lacking.ctx);

        manager.wake();
        settle(&mut manager).await;

        assert!(lacking.has_slice());
        assert!(missing_of(&lacking).is_none());
    }

    // a coded track with no encoding in the store waits on the list, and
    // nothing is fetched for it
    #[tokio::test]
    async fn no_encoding_waits() {
        let lacking = lacking(Peers::Serve).await;
        let mut manager = manager(&lacking);
        manager.wake();
        let store = &lacking.ctx.store;
        store.delete_track_data(lacking.address).expect("drop encoding");
        at_tip(&lacking.ctx);

        manager.wake();

        assert!(manager.tasks.is_empty());
        let missing = missing_of(&lacking).expect("a missing track");
        assert!(missing.last_attempt.is_none());
        assert!(!lacking.has_slice());
    }

    // run wakes before its first sleep, so owned spools get their rows at boot
    #[tokio::test]
    async fn wakes_at_start() {
        let lacking = lacking(Peers::Serve).await;
        let ctx = Arc::clone(&lacking.ctx);
        let mut config = RecoveryConfig::default();
        config.wake_secs = 60;
        let cancel = CancellationToken::new();
        let manager = SpoolManager::new(ctx, config, cancel.clone());
        let handle = tokio::spawn(manager.run());

        let wait = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let state = lacking
                    .ctx
                    .store
                    .get_spool_state(lacking.stored())
                    .expect("read spool state");
                if state.is_some() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        });
        wait.await.expect("spool rows written before first wake sleep");

        cancel.cancel();
        handle.await.expect("join").expect("run");
    }

    // a voted warm spool gets a scanning row and fetches its public track
    #[tokio::test]
    async fn warm_row_scans() {
        let lacking = lacking(Peers::Serve).await;
        let (warm_live, warm_stored) = other_spool(&lacking);
        lacking
            .ctx
            .store
            .delete_slice(warm_stored, lacking.address)
            .expect("drop warm slice");
        let mut manager = manager(&lacking);
        manager.wake();
        assert!(lacking
            .ctx
            .store
            .get_spool_state(warm_stored)
            .expect("read")
            .is_none());

        let me = lacking.ctx.node_address();
        let state = lacking.ctx.state();
        state.apply_join(state.epoch().next(), joined(me, 100));
        state.apply_standby(state.epoch(), me, warm_live);
        at_tip(&lacking.ctx);

        manager.wake();
        settle(&mut manager).await;
        manager.wake();
        settle(&mut manager).await;

        let row = lacking
            .ctx
            .store
            .get_spool_state(warm_stored)
            .expect("read")
            .expect("warm row");
        assert!(!row.is_lost());
        assert!(lacking
            .ctx
            .store
            .has_slice(warm_stored, lacking.address)
            .expect("has warm slice"));
    }

    // leaving the active set marks a warm spool lost and stops fetching it
    #[tokio::test]
    async fn warm_stops_outside_active() {
        let lacking = lacking(Peers::Serve).await;
        let (warm_live, warm_stored) = other_spool(&lacking);
        lacking
            .ctx
            .store
            .delete_slice(warm_stored, lacking.address)
            .expect("drop warm slice");
        let mut manager = manager(&lacking);
        let me = lacking.ctx.node_address();
        let state = lacking.ctx.state();
        let next_epoch = state.epoch().next();
        state.apply_join(next_epoch, joined(me, 100));
        state.apply_standby(state.epoch(), me, warm_live);
        manager.wake();
        assert_eq!(manager.warm_spools, vec![warm_live]);

        for byte in 1..=state.system.committee_size {
            let mut bytes = [0u8; 32];
            bytes[..8].copy_from_slice(&byte.to_le_bytes());
            bytes[31] = 0xEE;
            state.apply_join(next_epoch, joined(Address::new(bytes), 1_000));
        }
        assert!(!state.next_joined.is_active(me));

        at_tip(&lacking.ctx);
        manager.wake();
        settle(&mut manager).await;

        assert!(manager.warm_spools.is_empty());
        let row = lacking
            .ctx
            .store
            .get_spool_state(warm_stored)
            .expect("read")
            .expect("warm row");
        assert_eq!(row.lost_at, state.epoch());
        assert!(!lacking
            .ctx
            .store
            .has_slice(warm_stored, lacking.address)
            .expect("has warm slice"));
    }

    // a warm spool left unassigned at the turn is marked lost while keeping slices
    #[tokio::test]
    async fn warm_row_lost_at_turn() {
        let lacking = lacking(Peers::Serve).await;
        let (warm_live, warm_stored) = other_spool(&lacking);
        lacking
            .ctx
            .store
            .delete_slice(warm_stored, lacking.address)
            .expect("drop warm slice");
        let mut manager = manager(&lacking);
        let me = lacking.ctx.node_address();
        let state = lacking.ctx.state();
        state.apply_join(state.epoch().next(), joined(me, 100));
        state.apply_standby(state.epoch(), me, warm_live);
        at_tip(&lacking.ctx);
        manager.wake();
        settle(&mut manager).await;
        manager.wake();
        settle(&mut manager).await;
        assert!(lacking
            .ctx
            .store
            .has_slice(warm_stored, lacking.address)
            .expect("warmed slice"));

        let next = advance_state(&state);
        let next_epoch = next.epoch();
        lacking.ctx.set_state(next).expect("advance state");
        manager.wake();

        let warm_row = lacking
            .ctx
            .store
            .get_spool_state(warm_stored)
            .expect("read")
            .expect("warm row");
        let owned_row = lacking
            .ctx
            .store
            .get_spool_state(lacking.stored())
            .expect("read")
            .expect("owned row");
        assert_eq!(warm_row.lost_at, next_epoch);
        assert!(!owned_row.is_lost());
        assert!(manager.warm_spools.is_empty());
        assert!(lacking
            .ctx
            .store
            .has_slice(warm_stored, lacking.address)
            .expect("slice kept"));
    }

    // a mid-epoch warm change syncs spool states without running handoff or peer pruning
    #[tokio::test]
    async fn warm_change_skips_handoff() {
        let lacking = lacking(Peers::Serve).await;
        let (warm_live, warm_stored) = other_spool(&lacking);
        let mut manager = manager(&lacking);
        manager.wake();

        let state = lacking.ctx.state();
        let evicted = lacking.harness.ctx_for(1).node_address();
        let evicted_spool = state.member_live_spools(evicted)[0];
        let evicted_position = leaf_position(evicted_spool).as_usize();
        state.apply_join(state.epoch().next(), joined(STANDBY, 500));
        state.apply_standby(state.epoch(), STANDBY, evicted_spool);
        state.apply_eviction(state.epoch().next(), evicted);

        let now = WallTime::now();
        manager
            .peer_scores
            .record_peer_outcome(OUTSIDER, PeerOutcome::Down, now);

        let me = lacking.ctx.node_address();
        state.apply_join(state.epoch().next(), joined(me, 100));
        state.apply_standby(state.epoch(), me, warm_live);
        manager.wake();

        let warm_row = lacking
            .ctx
            .store
            .get_spool_state(warm_stored)
            .expect("read")
            .expect("warm row");
        assert!(!warm_row.is_lost());

        let owners = lacking
            .ctx
            .store
            .get_owners(state.epoch(), VirtualGroup(0), TAPENET_PROFILE)
            .expect("read")
            .expect("recorded");
        assert_eq!(owners[evicted_position], evicted);
        assert_eq!(
            manager.peer_scores.get_peer_status(OUTSIDER, now),
            PeerStatus::Resting,
        );
    }

    // an epoch turn clears evicted holders and points their positions at the standby
    #[tokio::test]
    async fn turn_hands_off() {
        let lacking = lacking(Peers::Serve).await;
        let mut manager = manager(&lacking);
        manager.wake();

        let state = lacking.ctx.state();
        let closed_epoch = state.epoch();
        let evicted = lacking.harness.ctx_for(1).node_address();
        let evicted_spool = state.member_live_spools(evicted)[0];
        let evicted_position = leaf_position(evicted_spool).as_usize();
        hold_before(&lacking, evicted);
        state.apply_join(closed_epoch.next(), joined(STANDBY, 500));
        state.apply_standby(closed_epoch, STANDBY, evicted_spool);
        state.apply_eviction(closed_epoch.next(), evicted);

        let next = advance_state(&state);
        let next_epoch = next.epoch();
        lacking.ctx.set_state(next).expect("advance state");
        manager.wake();

        let closed_owners = lacking
            .ctx
            .store
            .get_owners(closed_epoch, VirtualGroup(0), TAPENET_PROFILE)
            .expect("read")
            .expect("closed owners");
        assert_eq!(closed_owners[evicted_position], STANDBY);

        let before = closed_epoch.saturating_sub(EpochNumber(1));
        let before_owners = lacking
            .ctx
            .store
            .get_owners(before, VirtualGroup(0), TAPENET_PROFILE)
            .expect("read")
            .expect("before owners");
        let ours = leaf_position(lacking.spool).as_usize();
        assert_eq!(before_owners[ours], Address::default());

        let history = load_owner_history(
            &lacking.ctx.store,
            next_epoch,
            VirtualGroup(0),
            TAPENET_PROFILE,
            &manager.limits,
        )
        .expect("history");
        let holders = get_holders(&history, evicted_position, lacking.ctx.node_address());
        assert_eq!(holders, vec![Holder { node: STANDBY, epoch: closed_epoch }]);
    }

    // restarting after an epoch turn keeps the standby rewrite from the closed epoch
    #[tokio::test]
    async fn restart_keeps_hand_off() {
        let lacking = lacking(Peers::Serve).await;
        let mut manager = manager(&lacking);
        manager.wake();

        let state = lacking.ctx.state();
        let closed_epoch = state.epoch();
        let evicted = lacking.harness.ctx_for(1).node_address();
        let evicted_spool = state.member_live_spools(evicted)[0];
        let evicted_position = leaf_position(evicted_spool).as_usize();
        state.apply_join(closed_epoch.next(), joined(STANDBY, 500));
        state.apply_standby(closed_epoch, STANDBY, evicted_spool);
        state.apply_eviction(closed_epoch.next(), evicted);

        let next = advance_state(&state);
        lacking.ctx.set_state(next).expect("advance state");
        manager.wake();

        let mut restarted = SpoolManager::new(
            Arc::clone(&lacking.ctx),
            RecoveryConfig::default(),
            CancellationToken::new(),
        );
        restarted.wake();

        let closed_owners = lacking
            .ctx
            .store
            .get_owners(closed_epoch, VirtualGroup(0), TAPENET_PROFILE)
            .expect("read")
            .expect("closed owners");
        assert_eq!(closed_owners[evicted_position], STANDBY);
    }

    // duplicate peer addresses in req.peers charge fetches_running once on
    // start and return it to zero on finish
    #[tokio::test]
    async fn start_and_finish_fetch_balanced_with_shared_peer() {
        use tape_core::types::StorageUnits;
        use tape_recover::fetch::FetchReq;
        use tape_recover::history::PositionPeer;

        let lacking = lacking(Peers::Serve).await;
        let mut config = RecoveryConfig::default();
        config.max_peer_fetches = 2;
        let mut manager = SpoolManager::new(
            Arc::clone(&lacking.ctx),
            config,
            CancellationToken::new(),
        );

        let shared = lacking.harness.ctx_for(1).node_address();
        let ours = leaf_position(lacking.spool).as_usize();
        let mut peers = Vec::new();
        let mut positions = Vec::new();
        for position in 0..usize::from(TAPENET_PROFILE.n()) {
            if position != ours {
                positions.push(position);
            }
        }
        // `shared` appears at two different positions in the same recover fetch
        peers.push(PositionPeer { position: positions[0], peer: shared });
        peers.push(PositionPeer { position: positions[1], peer: shared });
        for offset in 2..7 {
            let peer = lacking.harness.ctx_for(offset).node_address();
            peers.push(PositionPeer { position: positions[offset], peer });
        }

        let now = WallTime::now();
        let missing_track =
            MissingTrack::new_handover(lacking.stored(), lacking.address, now);
        let track = FetchTrack {
            missing_track,
            track: lacking.track.track,
            encoding: Some(lacking.track.blob.clone()),
            holder_epoch: EpochNumber(0),
        };
        let mut req = FetchReq::new(Method::Recover, lacking.spool, 1, peers);
        req.add_track(track, StorageUnits(10_000));

        assert!(manager.start_fetch_req(req, now));
        // Deduplicated: fetches_running == 1 (< max_peer_fetches == 2), so still Free
        assert!(manager.peer_scores.get_peer_status(shared, now).is_free());
        manager.peer_scores.start_fetch(shared);
        assert_eq!(manager.peer_scores.get_peer_status(shared, now), PeerStatus::Busy);
        manager.peer_scores.finish_fetch(shared);

        settle(&mut manager).await;

        // Back to 0: adding one fetch leaves it Free, adding a second makes it Busy
        let after = WallTime::now();
        manager.peer_scores.start_fetch(shared);
        assert!(manager.peer_scores.get_peer_status(shared, after).is_free());
        manager.peer_scores.start_fetch(shared);
        assert_eq!(manager.peer_scores.get_peer_status(shared, after), PeerStatus::Busy);
        assert!(lacking.has_slice());
    }
}
