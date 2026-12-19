//! Shared snapshot-bootstrap and block-range replay primitives.
//!
//! Nodes, gateways, the explorer, the dashboard, and admin CLIs all reconstruct
//! historical state from the same two protocol sources:
//! 1. Per-epoch finalized snapshot logs (`0..=newest_finalized`), read from
//!    committee storage peers and verified against the on-chain committed
//!    snapshot tape root.
//! 2. Blocks from the snapshot handoff slot forward, parsed via `tape_replay`.
//!
//! Centralizing snapshot discovery, epoch handoff slot calculation, snapshot
//! epoch replay, block-range replay, and address catalog projection here keeps
//! every service self-contained without `getProgramAccounts` or cross-service
//! HTTP dependencies.

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use futures::stream::{self, StreamExt};
use tape_api::program::tapedrive::snapshot_tape_pda;
use tape_core::encoding::ErasureCode;
use tape_core::snapshot::replay::{ReplayableEvent, SnapshotLog};
use tape_core::tape::TapeFlags;
use tape_core::types::{EpochNumber, SlotNumber};
use tape_crypto::address::Address;
use tape_replay::{parse, ParseError, ParsedBlock, TapedriveEvent};
use tape_rpc::{CommitmentLevel, Rpc, RpcError};
use tape_rpc_client::RpcClient;
use tokio_util::sync::CancellationToken;

use crate::api::Api;
use crate::snapshot::{read_snapshot_epoch, DecodedSnapshot, ReaderScores, SnapshotReaderError};
use crate::state::ProtocolState;

/// Epoch 0 carries the bootstrap control-plane events needed after RPC history
/// has been pruned, so a finalized network snapshots it like every other epoch.
pub const FIRST_SNAPSHOT_EPOCH: EpochNumber = EpochNumber(0);

/// Default slot window size for `get_block_window` listings during catch-up.
const BLOCK_WINDOW_SLOTS: u64 = 256;

/// Default concurrent `get_block` fetches during catch-up replay.
const BLOCK_FETCH_CONCURRENCY: usize = 8;

/// Failures raised by the shared snapshot/block bootstrap primitives.
#[derive(Debug, thiserror::Error)]
pub enum BootstrapError {
    #[error("rpc: {0}")]
    Rpc(#[from] RpcError),

    #[error("snapshot epoch {epoch}: {source}")]
    Snapshot {
        epoch: EpochNumber,
        #[source]
        source: SnapshotReaderError,
    },

    #[error("parse block at slot {slot}: {source}")]
    Parse {
        slot: SlotNumber,
        #[source]
        source: ParseError,
    },

    #[error("cancelled")]
    Cancelled,
}

/// Walk back from `current` to find the newest epoch whose snapshot tape exists
/// on-chain at `commitment`.
///
/// The epoch-advance gate guarantees that once snapshots begin finalizing, the
/// newest finalized snapshot is either `current - 1` or `current - 2`.
pub async fn newest_finalized_snapshot_epoch<R: Rpc>(
    rpc: &RpcClient<R>,
    current: EpochNumber,
    commitment: CommitmentLevel,
) -> Result<Option<EpochNumber>, RpcError> {
    if current.0 == 0 {
        return Ok(None);
    }

    let prev = EpochNumber(current.0 - 1);
    if is_snapshot_finalized(rpc, prev, commitment).await? {
        return Ok(Some(prev));
    }

    if current.0 < 2 {
        return Ok(None);
    }

    let prev_prev = EpochNumber(current.0 - 2);
    if is_snapshot_finalized(rpc, prev_prev, commitment).await? {
        Ok(Some(prev_prev))
    } else {
        Ok(None)
    }
}

/// Compute the ordered list of finalized snapshot epochs not yet replayed
/// (oldest -> newest).
pub async fn discover_missing_snapshot_epochs<R: Rpc>(
    rpc: &RpcClient<R>,
    current: EpochNumber,
    last_replayed: Option<EpochNumber>,
    commitment: CommitmentLevel,
) -> Result<Vec<EpochNumber>, RpcError> {
    let Some(newest) = newest_finalized_snapshot_epoch(rpc, current, commitment).await? else {
        return Ok(Vec::new());
    };

    let start = match last_replayed {
        Some(last) => last.next(),
        None => FIRST_SNAPSHOT_EPOCH,
    };

    if start > newest {
        return Ok(Vec::new());
    }

    Ok((start.0..=newest.0).map(EpochNumber).collect())
}

/// Compute the first block slot live replay should scan after applying
/// `snapshot_epoch` (whose log ended at `snapshot_end_slot`).
///
/// Close-out blocks for `snapshot_epoch` can push `snapshot_end_slot` past
/// `Epoch(snapshot_epoch + 1).start_slot`, so the handoff starts at
/// `min(snapshot_end_slot, Epoch(snapshot_epoch + 1).start_slot)` to guarantee
/// early `snapshot_epoch + 1` events are never skipped.
pub async fn post_snapshot_start_slot<R: Rpc>(
    rpc: &RpcClient<R>,
    state: &ProtocolState,
    snapshot_epoch: EpochNumber,
    snapshot_end_slot: SlotNumber,
    commitment: CommitmentLevel,
) -> Result<SlotNumber, RpcError> {
    let next_epoch = snapshot_epoch.next();
    if next_epoch > state.epoch() {
        return Ok(snapshot_end_slot);
    }
    let next_start = if next_epoch == state.epoch() {
        state.current.epoch.start_slot
    } else {
        rpc.get_epoch_with_commitment(next_epoch, commitment, None)
            .await?
            .start_slot
    };
    Ok(snapshot_end_slot.min(next_start))
}

/// Fetch and verify a single finalized epoch snapshot from committee peers
/// against the on-chain committed snapshot tape root.
pub async fn fetch_snapshot_epoch<R: Rpc, A: Api + 'static>(
    rpc: &RpcClient<R>,
    api: &Arc<A>,
    state: &ProtocolState,
    epoch: EpochNumber,
    commitment: CommitmentLevel,
    scores: &mut ReaderScores,
    cancel: &CancellationToken,
) -> Result<DecodedSnapshot, BootstrapError> {
    let tape = snapshot_tape_pda(epoch).0;
    let committed = rpc
        .get_snapshot_tape_with_commitment(epoch, commitment)
        .await?;

    read_snapshot_epoch(api, state, &committed.tracks, tape, epoch, scores, cancel)
        .await
        .map_err(|source| BootstrapError::Snapshot { epoch, source })
}

/// Replay a sequence of finalized snapshot epochs in order, passing each
/// verified `DecodedSnapshot` to `on_epoch`.
///
/// Returns `(last_epoch, last_end_slot)` when at least one epoch was replayed.
#[allow(clippy::too_many_arguments)]
pub async fn replay_snapshot_epochs<R, A, F, Fut, E>(
    rpc: &RpcClient<R>,
    api: &Arc<A>,
    state: &ProtocolState,
    epochs: &[EpochNumber],
    commitment: CommitmentLevel,
    scores: &mut ReaderScores,
    cancel: &CancellationToken,
    mut on_epoch: F,
) -> Result<Option<(EpochNumber, SlotNumber)>, E>
where
    R: Rpc,
    A: Api + 'static,
    F: FnMut(EpochNumber, DecodedSnapshot) -> Fut,
    Fut: Future<Output = Result<(), E>>,
    E: From<BootstrapError>,
{
    let mut last = None;
    for &epoch in epochs {
        if cancel.is_cancelled() {
            return Err(BootstrapError::Cancelled.into());
        }
        let decoded =
            fetch_snapshot_epoch(rpc, api, state, epoch, commitment, scores, cancel).await?;
        let end_slot = decoded.log.end_slot;
        on_epoch(epoch, decoded).await?;
        last = Some((epoch, end_slot));
    }
    Ok(last)
}

/// Fetch and parse every produced block in `[start_slot, end_slot]` in slot
/// order, invoking `on_block` for each parsed block.
///
/// Skipped slots are ignored. Returns the highest slot scanned (or `None` when
/// `start_slot > end_slot`).
pub async fn replay_block_range<R, F, Fut, E>(
    rpc: &RpcClient<R>,
    start_slot: SlotNumber,
    end_slot: SlotNumber,
    profile: ErasureCode,
    cancel: &CancellationToken,
    mut on_block: F,
) -> Result<Option<SlotNumber>, E>
where
    R: Rpc,
    F: FnMut(SlotNumber, ParsedBlock) -> Fut,
    Fut: Future<Output = Result<(), E>>,
    E: From<BootstrapError>,
{
    if start_slot > end_slot {
        return Ok(None);
    }

    let mut cursor = start_slot.0;
    let target = end_slot.0;

    while cursor <= target {
        if cancel.is_cancelled() {
            return Err(BootstrapError::Cancelled.into());
        }

        let window_end = target.min(cursor.saturating_add(BLOCK_WINDOW_SLOTS - 1));
        let window = rpc
            .get_block_window(cursor, window_end)
            .await
            .map_err(BootstrapError::Rpc)?;

        if window.produced.is_empty() {
            let next_cursor = match window.tip {
                Some(tip) if tip < window_end => tip.max(cursor).saturating_add(1),
                _ => window_end.saturating_add(1),
            };
            cursor = next_cursor;
            continue;
        }

        let fetches = window.produced.into_iter().map(|slot| async move {
            match rpc.get_block(slot).await {
                Ok(block) => Ok((SlotNumber(slot), Some(block))),
                Err(error) if error.is_skipped_slot() => Ok((SlotNumber(slot), None)),
                Err(error) => Err(BootstrapError::Rpc(error)),
            }
        });

        let mut blocks = stream::iter(fetches).buffered(BLOCK_FETCH_CONCURRENCY);
        while let Some(fetched) = blocks.next().await {
            if cancel.is_cancelled() {
                return Err(BootstrapError::Cancelled.into());
            }
            let (slot, maybe_block) = fetched?;
            if let Some(block) = maybe_block {
                let parsed = parse(&block, profile)
                    .map_err(|source| BootstrapError::Parse { slot, source })?;
                on_block(slot, parsed).await?;
            }
        }

        cursor = window_end.saturating_add(1);
    }

    Ok(Some(end_slot))
}

/// Lightweight in-memory projection of all registered node addresses and live
/// user tape addresses reconstructed purely from `ProtocolState`, finalized
/// snapshot logs, and live `TapedriveEvent` streams.
///
/// Used by read-only views (dashboard) and one-shot CLIs (`tape-admin`) to
/// enumerate accounts for batched `getMultipleAccounts` hydration without
/// `getProgramAccounts` or external indexers.
#[derive(Debug, Default, Clone, Eq, PartialEq)]
pub struct AddressCatalog {
    nodes: BTreeSet<Address>,
    tapes: BTreeSet<Address>,
}

impl AddressCatalog {
    /// Seed node addresses from the current and previous epoch holder sets.
    pub fn seed_holders(&mut self, state: &ProtocolState) {
        for holder in state.current.holders() {
            self.insert_node(holder.node);
        }
        if let Some(previous) = &state.previous {
            for holder in previous.holders() {
                self.insert_node(holder.node);
            }
        }
    }

    /// Project a finalized epoch snapshot log into the catalog.
    pub fn apply_snapshot_log(&mut self, log: &SnapshotLog) {
        for entry in &log.entries {
            for record in &entry.records {
                self.apply_replayable_event(&record.event);
            }
        }
    }

    /// Project one canonical `ReplayableEvent` into the catalog.
    pub fn apply_replayable_event(&mut self, event: &ReplayableEvent) {
        match event {
            ReplayableEvent::RegisterNode { node, .. }
            | ReplayableEvent::JoinCommittee { node, .. } => {
                self.insert_node(*node);
            }
            ReplayableEvent::ReserveTape { tape, flags, .. } => {
                if flags & TapeFlags::SYSTEM == 0 {
                    self.insert_tape(*tape);
                }
            }
            ReplayableEvent::RenewTape { tape, .. }
            | ReplayableEvent::ExtendTape { tape, .. } => {
                self.insert_tape(*tape);
            }
            ReplayableEvent::CloseTape { tape, .. } => {
                self.tapes.remove(tape);
            }
            _ => {}
        }
    }

    /// Project live events parsed from a block into the catalog.
    pub fn apply_events(&mut self, events: &[TapedriveEvent]) {
        for event in events {
            match event {
                TapedriveEvent::NodeRegistered(registered) => {
                    self.insert_node(registered.node);
                }
                TapedriveEvent::NodeJoinedCommittee(joined) => {
                    self.insert_node(joined.node);
                }
                TapedriveEvent::TapeReserved(reserved) => {
                    if reserved.flags & TapeFlags::SYSTEM == 0 {
                        self.insert_tape(reserved.tape);
                    }
                }
                TapedriveEvent::TapeRenewed(renewed) => {
                    self.insert_tape(renewed.tape);
                }
                TapedriveEvent::TapeExtended(extended) => {
                    self.insert_tape(extended.tape);
                }
                TapedriveEvent::TapeClosed(closed) => {
                    self.tapes.remove(&closed.tape);
                }
                _ => {}
            }
        }
    }

    /// Merge another catalog into this one (union of nodes and tapes).
    pub fn merge(&mut self, other: &AddressCatalog) {
        self.nodes.extend(other.nodes.iter().copied());
        self.tapes.extend(other.tapes.iter().copied());
    }

    /// All discovered non-default node addresses, in deterministic order.
    pub fn nodes(&self) -> Vec<Address> {
        self.nodes.iter().copied().collect()
    }

    /// All discovered non-default, non-closed user tape addresses, in
    /// deterministic order.
    pub fn tapes(&self) -> Vec<Address> {
        self.tapes.iter().copied().collect()
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn tape_count(&self) -> usize {
        self.tapes.len()
    }

    fn insert_node(&mut self, address: Address) {
        if address != Address::default() {
            self.nodes.insert(address);
        }
    }

    fn insert_tape(&mut self, address: Address) {
        if address != Address::default() {
            self.tapes.insert(address);
        }
    }
}

async fn is_snapshot_finalized<R: Rpc>(
    rpc: &RpcClient<R>,
    epoch: EpochNumber,
    commitment: CommitmentLevel,
) -> Result<bool, RpcError> {
    match rpc.get_snapshot_tape_with_commitment(epoch, commitment).await {
        Ok(tape) => Ok(tape.is_snapshot_tape(epoch)),
        Err(RpcError::AccountNotFound(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::event::{NodeJoinedCommittee, NodeRegistered, TapeClosed, TapeRenewed, TapeReserved};
    use tape_api::state::{Epoch, Group};
    use tape_core::snapshot::replay::{ReplayRecord, SnapshotEntry, SnapshotLog};
    use tape_core::types::coin::TAPE;
    use tape_core::types::{NodeId, StorageUnits, TapeNumber};
    use tape_crypto::tx::Txid;

    use super::*;
    use crate::EpochBundle;

    fn addr(byte: u8) -> Address {
        Address::from([byte; 32])
    }

    fn record(event: ReplayableEvent) -> ReplayRecord {
        ReplayRecord {
            event,
            tx_id: Txid::default(),
            actor: None,
        }
    }

    fn holding(addresses: &[Address]) -> EpochBundle {
        let mut group = Group::zeroed();
        for (slot, address) in addresses.iter().enumerate() {
            group.spools[slot].node = *address;
        }
        EpochBundle::new(Epoch::zeroed(), vec![group])
    }

    #[test]
    fn catalog_projects_snapshot_events_and_filters_system_tapes() {
        let mut catalog = AddressCatalog::default();
        let node1 = addr(1);
        let node2 = addr(2);
        let user_tape = addr(10);
        let closed_tape = addr(11);
        let sys_tape = addr(12);

        let log = SnapshotLog {
            epoch: EpochNumber(0),
            start_slot: SlotNumber(0),
            end_slot: SlotNumber(10),
            entries: vec![SnapshotEntry {
                slot: SlotNumber(1),
                block_time: None,
                records: vec![
                    record(ReplayableEvent::RegisterNode {
                        authority: addr(20),
                        node: node1,
                        id: NodeId(1),
                    }),
                    record(ReplayableEvent::RegisterNode {
                        authority: addr(21),
                        node: Address::default(),
                        id: NodeId(2),
                    }),
                    record(ReplayableEvent::JoinCommittee {
                        node: node2,
                        stake: TAPE(0),
                        vote_authority: addr(22),
                        preferences: tape_core::system::NodePreferences::zeroed(),
                        activation_epoch: EpochNumber(1),
                    }),
                    record(ReplayableEvent::ReserveTape {
                        tape: user_tape,
                        id: TapeNumber(1),
                        flags: 0,
                        authority: addr(30),
                        capacity: StorageUnits(1024),
                        active_epoch: EpochNumber(0),
                        expiry_epoch: EpochNumber(5),
                        cost: TAPE(0),
                        burned: TAPE(0),
                        scheduled: TAPE(0),
                    }),
                    record(ReplayableEvent::ReserveTape {
                        tape: closed_tape,
                        id: TapeNumber(2),
                        flags: 0,
                        authority: addr(31),
                        capacity: StorageUnits(1024),
                        active_epoch: EpochNumber(0),
                        expiry_epoch: EpochNumber(5),
                        cost: TAPE(0),
                        burned: TAPE(0),
                        scheduled: TAPE(0),
                    }),
                    record(ReplayableEvent::ReserveTape {
                        tape: sys_tape,
                        id: TapeNumber(3),
                        flags: TapeFlags::SYSTEM,
                        authority: addr(32),
                        capacity: StorageUnits(0),
                        active_epoch: EpochNumber(0),
                        expiry_epoch: EpochNumber(u64::MAX),
                        cost: TAPE(0),
                        burned: TAPE(0),
                        scheduled: TAPE(0),
                    }),
                    record(ReplayableEvent::CloseTape {
                        tape: closed_tape,
                        id: TapeNumber(2),
                        epoch: EpochNumber(0),
                    }),
                ],
            }],
        };

        catalog.apply_snapshot_log(&log);

        assert_eq!(catalog.nodes(), vec![node1, node2]);
        assert_eq!(catalog.tapes(), vec![user_tape]);
    }

    #[test]
    fn catalog_projects_live_events_and_holders() {
        let mut catalog = AddressCatalog::default();
        let holder_curr = addr(1);
        let holder_prev = addr(2);
        let live_node = addr(3);
        let joined_node = addr(4);
        let tape_live = addr(10);
        let tape_closed = addr(11);
        let tape_renewed = addr(12);
        let tape_sys = addr(13);

        let state = ProtocolState {
            current: holding(&[holder_curr, Address::default()]),
            previous: Some(holding(&[holder_prev])),
            ..ProtocolState::default()
        };
        catalog.seed_holders(&state);

        catalog.apply_events(&[
            TapedriveEvent::NodeRegistered(NodeRegistered {
                node: live_node,
                ..NodeRegistered::zeroed()
            }),
            TapedriveEvent::NodeJoinedCommittee(NodeJoinedCommittee {
                node: joined_node,
                ..NodeJoinedCommittee::zeroed()
            }),
            TapedriveEvent::TapeReserved(TapeReserved {
                tape: tape_live,
                flags: 0,
                ..TapeReserved::zeroed()
            }),
            TapedriveEvent::TapeReserved(TapeReserved {
                tape: tape_closed,
                flags: 0,
                ..TapeReserved::zeroed()
            }),
            TapedriveEvent::TapeReserved(TapeReserved {
                tape: tape_sys,
                flags: TapeFlags::SYSTEM,
                ..TapeReserved::zeroed()
            }),
            TapedriveEvent::TapeClosed(TapeClosed {
                tape: tape_closed,
                ..TapeClosed::zeroed()
            }),
            TapedriveEvent::TapeRenewed(TapeRenewed {
                tape: tape_renewed,
                ..TapeRenewed::zeroed()
            }),
        ]);

        assert_eq!(
            catalog.nodes(),
            vec![holder_curr, holder_prev, live_node, joined_node]
        );
        assert_eq!(catalog.tapes(), vec![tape_live, tape_renewed]);
    }
}
