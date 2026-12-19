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
//! epoch replay, and block-range replay here keeps every service self-contained
//! without `getProgramAccounts`, periodic tape scans, or cross-service HTTP
//! dependencies.

use std::future::Future;
use std::sync::Arc;

use futures::stream::{self, StreamExt};
use tape_api::program::tapedrive::snapshot_tape_pda;
use tape_core::types::{EpochNumber, SlotNumber};
use tape_replay::wire::Block;
use tape_replay::ParseError;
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

/// Return `Some(snapshot_epoch)` while `slot` is inside the snapshot-to-live
/// overlap window (`slot <= snapshot_end`), and `None` past `snapshot_end`.
///
/// Mirrors the overlap rule used by the explorer and node ingestors so events
/// already covered by `snapshot_epoch` are skipped across
/// `[next_epoch.start_slot, snapshot_end]`.
pub fn snapshot_filter_epoch(
    snapshot_epoch: Option<EpochNumber>,
    snapshot_end: Option<SlotNumber>,
    slot: SlotNumber,
) -> Option<EpochNumber> {
    match (snapshot_epoch, snapshot_end) {
        (Some(epoch), Some(end)) if slot <= end => Some(epoch),
        _ => None,
    }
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

/// Fetch every produced block in `[start_slot, end_slot]` in slot order,
/// invoking `on_block` with each raw `wire::Block` so callers can parse and
/// capture directly via `tape_replay::parse_and_merge_with_sources` +
/// `tape_replay::capture_block`.
///
/// Skipped slots are ignored. Returns the highest slot scanned (or `None` when
/// `start_slot > end_slot`).
pub async fn replay_block_range<R, F, Fut, E>(
    rpc: &RpcClient<R>,
    start_slot: SlotNumber,
    end_slot: SlotNumber,
    cancel: &CancellationToken,
    mut on_block: F,
) -> Result<Option<SlotNumber>, E>
where
    R: Rpc,
    F: FnMut(SlotNumber, Block) -> Fut,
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
                on_block(slot, block).await?;
            }
        }

        cursor = window_end.saturating_add(1);
    }

    Ok(Some(end_slot))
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
