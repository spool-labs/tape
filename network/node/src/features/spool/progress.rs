//! Background sampler for owned live spool sync/repair progress.
//!
//! Computes missing track counts, estimated remaining bytes, and scanning/ready
//! spool tallies off the request path so `/v1/stats`, `/v1/observe/board`,
//! `/v1/observe/stream`, and `/v1/metrics` never scan RocksDB/reel inline.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tape_core::spooler::GroupIndex;
use tape_observe_api::SpoolProgress;
use tape_protocol::Api;
use tape_recover::track::{MissingTrack, TrackOrigin};
use tape_rpc::Rpc;
use tape_store::ops::{SliceOps, SpoolOps, TrackOps};
use tape_store_api::Store;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::context::NodeContext;
use crate::core::error::NodeError;
use crate::features::spool::advance::get_owned_live_spools;

/// Page size when scanning `SpoolMissingTrackCol`.
const MISSING_PAGE_SIZE: usize = 4_096;

/// Batch size when reading track metadata from `TrackCol`.
const TRACK_BATCH_SIZE: usize = 1_024;

/// Maximum missing-track rows scanned across one sampling pass.
const MAX_SAMPLE_ROWS: u64 = 250_000;

/// Base interval between sampling passes.
const SAMPLE_INTERVAL: Duration = Duration::from_secs(10);

/// Pass duration past which adaptive backoff increases the sleep interval.
const SLOW_SAMPLE_THRESHOLD: Duration = Duration::from_millis(100);

/// Backoff multiplier applied when a pass exceeds `SLOW_SAMPLE_THRESHOLD`.
const SLOW_BACKOFF_FACTOR: u32 = 100;

/// Maximum sleep interval under adaptive backoff.
const MAX_SAMPLE_INTERVAL: Duration = Duration::from_secs(60);

/// Sample sync/repair progress across all owned live spools.
///
/// Scoped strictly to spools this node owns in the current epoch (`find_holder`
/// present, `member_live_spools`). Lost spools and warm standby spools are
/// excluded. Reads only metadata columns and prefix totals, never `TrackDataCol`.
pub fn sample_spool_progress<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: &NodeContext<Db, Cluster, Blockchain>,
) -> SpoolProgress {
    sample_spool_progress_with_limit(context, MAX_SAMPLE_ROWS)
}

fn sample_spool_progress_with_limit<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    max_rows: u64,
) -> SpoolProgress {
    let state = context.state();
    let me = context.node_address();
    let owned = get_owned_live_spools(&state, me);
    if owned.is_empty() {
        return SpoolProgress::default();
    }
    let Some(fold) = state.fold() else {
        return SpoolProgress::default();
    };

    let store = &context.store;
    let k = u64::from(context.params().profile.k()).max(1);
    let mut progress = SpoolProgress {
        owned_spools: owned.len() as u64,
        ..SpoolProgress::default()
    };
    let mut sampled_rows: u64 = 0;

    for spool in owned {
        let group_id = GroupIndex::containing(spool);
        let carried = fold.carried_count(group_id);

        let states = match store.get_live_spool_states(spool, fold) {
            Ok(states) => states,
            Err(error) => {
                warn!(%spool, %error, "spool progress: failed to read spool states");
                continue;
            }
        };

        let is_scanning = states.len() as u64 != carried
            || states.iter().any(|(_, s)| s.is_scanning || s.is_lost());

        if is_scanning {
            progress.scanning_spools += 1;
        } else {
            match store.has_handover_tracks(spool, fold) {
                Ok(false) => progress.ready_spools += 1,
                Ok(true) => {}
                Err(error) => {
                    warn!(%spool, %error, "spool progress: failed to check handover tracks");
                }
            }
        }

        let mut spool_listed_bytes: u64 = 0;
        if !progress.truncated {
            let mut cursor: Option<MissingTrack> = None;
            loop {
                let remaining = max_rows.saturating_sub(sampled_rows) as usize;
                if remaining == 0 {
                    match store.get_missing_tracks(spool, fold, cursor.as_ref(), 1) {
                        Ok(peek) if !peek.is_empty() => progress.truncated = true,
                        Ok(_) => {}
                        Err(error) => {
                            warn!(%spool, %error, "spool progress: failed to peek missing tracks");
                        }
                    }
                    break;
                }

                let limit = remaining.min(MISSING_PAGE_SIZE);
                let page = match store.get_missing_tracks(spool, fold, cursor.as_ref(), limit) {
                    Ok(page) => page,
                    Err(error) => {
                        warn!(%spool, %error, "spool progress: failed to page missing tracks");
                        break;
                    }
                };
                if page.is_empty() {
                    break;
                }

                let page_len = page.len();
                let last = *page.last().expect("non-empty page");
                let mut addrs = Vec::with_capacity(page_len);
                for entry in &page {
                    progress.missing_tracks += 1;
                    if entry.origin == TrackOrigin::Handover {
                        progress.missing_handover_tracks += 1;
                    }
                    addrs.push(entry.track);
                }

                for chunk in addrs.chunks(TRACK_BATCH_SIZE) {
                    match store.get_tracks(chunk) {
                        Ok(tracks) => {
                            for track in tracks.into_iter().flatten() {
                                let bytes = if track.is_inline() {
                                    track.size.as_u64()
                                } else {
                                    track.size.as_u64().div_ceil(k)
                                };
                                spool_listed_bytes = spool_listed_bytes.saturating_add(bytes);
                            }
                        }
                        Err(error) => {
                            warn!(%spool, %error, "spool progress: failed to batch-read tracks");
                        }
                    }
                }

                sampled_rows += page_len as u64;
                if sampled_rows >= max_rows {
                    if page_len == limit {
                        match store.get_missing_tracks(spool, fold, Some(&last), 1) {
                            Ok(more) if !more.is_empty() => progress.truncated = true,
                            Ok(_) => {}
                            Err(error) => {
                                warn!(%spool, %error, "spool progress: failed to check truncation");
                            }
                        }
                    }
                    break;
                }
                if page_len < limit {
                    break;
                }
                cursor = Some(last);
            }
        }

        progress.listed_missing_bytes =
            progress.listed_missing_bytes.saturating_add(spool_listed_bytes);

        let spool_missing_bytes = if is_scanning {
            let group_size = state
                .group(group_id)
                .map(|group| group.size.as_u64())
                .unwrap_or(0);
            let mut held_bytes: u64 = 0;
            for stored in fold.carried_spools(spool) {
                match store.slice_totals_by_spool(stored) {
                    Ok((_, Some(bytes))) => {
                        held_bytes = held_bytes.saturating_add(bytes.as_u64());
                    }
                    Ok((_, None)) => {}
                    Err(error) => {
                        warn!(%stored, %error, "spool progress: failed to read slice totals");
                    }
                }
            }
            spool_listed_bytes.max(group_size.saturating_sub(held_bytes))
        } else {
            spool_listed_bytes
        };

        progress.missing_bytes = progress.missing_bytes.saturating_add(spool_missing_bytes);
    }

    progress
}

/// Compute the sleep interval after a sampling pass that took `elapsed`.
fn next_sample_interval(elapsed: Duration) -> Duration {
    if elapsed <= SLOW_SAMPLE_THRESHOLD {
        SAMPLE_INTERVAL
    } else {
        (elapsed * SLOW_BACKOFF_FACTOR).clamp(SAMPLE_INTERVAL, MAX_SAMPLE_INTERVAL)
    }
}

/// Periodically sample spool progress on a blocking thread and publish to `context`.
pub async fn run_spool_progress_sampler<Db, Cluster, Blockchain>(
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    cancel: CancellationToken,
) -> Result<(), NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    loop {
        if cancel.is_cancelled() {
            return Ok(());
        }

        let started = Instant::now();
        let sample_ctx = Arc::clone(&context);
        let sampled = tokio::task::spawn_blocking(move || sample_spool_progress(&sample_ctx)).await;
        let elapsed = started.elapsed();

        match sampled {
            Ok(progress) => {
                context.set_spool_progress(progress);
                debug!(
                    elapsed_ms = elapsed.as_millis() as u64,
                    owned = progress.owned_spools,
                    ready = progress.ready_spools,
                    scanning = progress.scanning_spools,
                    missing_tracks = progress.missing_tracks,
                    missing_bytes = progress.missing_bytes,
                    truncated = progress.truncated,
                    "spool progress sampled"
                );
            }
            Err(error) => {
                warn!(%error, "spool progress: sampler blocking task failed");
            }
        }

        let wait = next_sample_interval(elapsed);
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            _ = tokio::time::sleep(wait) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use tape_api::program::tapedrive::TrackAddress;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::erasure::leaf_position;
    use tape_core::spooler::{GroupIndex, VirtualGroup};
    use tape_core::track::types::TrackState;
    use tape_core::types::{EpochNumber, SpoolIndex, StorageUnits, TrackNumber, WallTime};
    use tape_protocol::EpochBundle;
    use tape_recover::state::SpoolState;
    use tape_recover::track::MissingTrack;
    use tape_store::ops::{SliceOps, SpoolOps};

    use super::*;
    use crate::features::challenge::fixture::{
        coded, payload, put_tape, write_coded, write_inline,
    };
    use crate::harness::{NodeHarness, TestContext};

    const SEED: u8 = 11;

    async fn setup_single_spool() -> (NodeHarness, TestContext, SpoolIndex) {
        let width = usize::from(TAPENET_PROFILE.n());
        let harness = NodeHarness::builder()
            .nodes(width)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(0);
        let owned = get_owned_live_spools(&ctx.state(), ctx.node_address());
        assert_eq!(owned.len(), 1);
        (harness, ctx, owned[0])
    }

    fn mark_all_carried_states(ctx: &TestContext, spool: SpoolIndex, state: SpoolState) {
        let fold = ctx.state().fold().expect("fold");
        let rows: Vec<(SpoolIndex, SpoolState)> = fold
            .carried_spools(spool)
            .into_iter()
            .map(|stored| (stored, state))
            .collect();
        ctx.store.put_spool_states(&rows).expect("put spool states");
    }

    // A scanned owned spool with no missing tracks reports ready_spools == 1 and zeros for missing work.
    #[tokio::test]
    async fn ready_owned_spool() {
        let (_harness, ctx, spool) = setup_single_spool().await;
        let done = SpoolState { is_scanning: false, ..SpoolState::new_scanning() };
        mark_all_carried_states(&ctx, spool, done);

        let progress = sample_spool_progress(&ctx);

        assert_eq!(progress.owned_spools, 1);
        assert_eq!(progress.ready_spools, 1);
        assert_eq!(progress.scanning_spools, 0);
        assert_eq!(progress.missing_tracks, 0);
        assert_eq!(progress.missing_handover_tracks, 0);
        assert_eq!(progress.missing_bytes, 0);
        assert_eq!(progress.listed_missing_bytes, 0);
        assert!(!progress.truncated);
    }

    // A scanned spool with coded (Handover) and inline (Upload) missing tracks reports exact counts and bytes.
    #[tokio::test]
    async fn scanned_spool_with_coded_and_inline_missing_tracks() {
        let (_harness, ctx, spool) = setup_single_spool().await;
        put_tape(&ctx.store, SEED, EpochNumber(1_000), TrackNumber(0));
        let position = leaf_position(spool).as_usize();
        let stored_spool = VirtualGroup(0).spool_at(position);

        // Write tracks before seeding spool states so apply_event's upload hook doesn't pre-populate missing_list.
        let coded_data = payload(SEED, 0, 40_003);
        let coded_track = coded(TAPENET_PROFILE, SEED, 0, VirtualGroup(0), &coded_data);
        write_coded(&ctx.store, &coded_track, EpochNumber(1));
        let coded_addr = coded_track.track.address();
        ctx.store.delete_slice(stored_spool, coded_addr).expect("drop coded slice");

        let inline_case = write_inline(
            &ctx.store,
            SEED,
            1,
            VirtualGroup(0),
            TrackState::Certified,
            EpochNumber(1),
        );

        let done = SpoolState { is_scanning: false, ..SpoolState::new_scanning() };
        mark_all_carried_states(&ctx, spool, done);

        let handover = MissingTrack::new_handover(stored_spool, coded_addr, WallTime(1));
        ctx.store.put_missing_track(&handover).expect("put handover missing");
        let upload = MissingTrack::new_upload(stored_spool, inline_case.address, WallTime(2));
        ctx.store.put_missing_track(&upload).expect("put upload missing");

        let k = u64::from(ctx.params().profile.k());
        let expected_coded_bytes = coded_track.track.size.as_u64().div_ceil(k);
        let expected_inline_bytes = inline_case.track.size.as_u64();
        let expected_bytes = expected_coded_bytes + expected_inline_bytes;

        let progress = sample_spool_progress(&ctx);

        assert_eq!(progress.owned_spools, 1);
        assert_eq!(progress.ready_spools, 0);
        assert_eq!(progress.scanning_spools, 0);
        assert_eq!(progress.missing_tracks, 2);
        assert_eq!(progress.missing_handover_tracks, 1);
        assert_eq!(progress.missing_bytes, expected_bytes);
        assert_eq!(progress.listed_missing_bytes, expected_bytes);
        assert!(!progress.truncated);

        // Removing the handover row leaves only Upload missing: spool is now ready.
        ctx.store.delete_missing_track(&handover).expect("delete handover");
        let progress_after = sample_spool_progress(&ctx);
        assert_eq!(progress_after.ready_spools, 1);
        assert_eq!(progress_after.missing_tracks, 1);
        assert_eq!(progress_after.missing_handover_tracks, 0);
        assert_eq!(progress_after.missing_bytes, expected_inline_bytes);
        assert_eq!(progress_after.listed_missing_bytes, expected_inline_bytes);
    }

    // A scanning spool with group.size > held reports scanning_spools == 1, ready_spools == 0,
    // and missing_bytes >= group.size - held.
    #[tokio::test]
    async fn scanning_spool_estimates_remaining_bytes_from_group_size() {
        let (_harness, ctx, spool) = setup_single_spool().await;
        let group_id = GroupIndex::containing(spool);
        let position = leaf_position(spool).as_usize();
        let stored_spool = VirtualGroup(0).spool_at(position);

        // Store one coded track slice before seeding spool states so held_bytes > 0 and missing_list stays empty.
        put_tape(&ctx.store, SEED, EpochNumber(1_000), TrackNumber(0));
        let data = payload(SEED, 0, 20_000);
        let coded_track = coded(TAPENET_PROFILE, SEED, 0, VirtualGroup(0), &data);
        write_coded(&ctx.store, &coded_track, EpochNumber(1));

        mark_all_carried_states(&ctx, spool, SpoolState::new_scanning());

        let (_, held_opt) = ctx.store.slice_totals_by_spool(stored_spool).expect("slice totals");
        let held_bytes = held_opt.expect("memory store reports bytes").as_u64();
        assert!(held_bytes > 0);

        // Set group.size larger than held_bytes on the protocol state.
        let group_size = held_bytes + 50_000;
        let mut state = (*ctx.state()).clone();
        let mut groups = state.current.groups().to_vec();
        for group in &mut groups {
            if group.id == group_id {
                group.size = StorageUnits::from_bytes(group_size);
            }
        }
        state.current = EpochBundle::new(state.current.epoch, groups);
        ctx.set_state(state).expect("publish state");

        let progress = sample_spool_progress(&ctx);

        assert_eq!(progress.owned_spools, 1);
        assert_eq!(progress.scanning_spools, 1);
        assert_eq!(progress.ready_spools, 0);
        assert_eq!(progress.listed_missing_bytes, 0);
        assert_eq!(progress.missing_bytes, group_size - held_bytes);
        assert!(progress.missing_bytes >= group_size - held_bytes);
    }

    // Lost spools (lost_at != 0) with missing rows are completely excluded from counts and bytes.
    #[tokio::test]
    async fn lost_spool_is_excluded() {
        let (_harness, ctx, owned_spool) = setup_single_spool().await;

        put_tape(&ctx.store, SEED, EpochNumber(1_000), TrackNumber(0));
        let coded_data = payload(SEED, 0, 30_000);
        let coded_track = coded(TAPENET_PROFILE, SEED, 0, VirtualGroup(0), &coded_data);
        write_coded(&ctx.store, &coded_track, EpochNumber(1));

        let done = SpoolState { is_scanning: false, ..SpoolState::new_scanning() };
        mark_all_carried_states(&ctx, owned_spool, done);

        // Pick another position in group 0 that this node does NOT own, mark it lost, and seed missing rows.
        let owned_pos = leaf_position(owned_spool).as_usize();
        let other_pos = (owned_pos + 1) % usize::from(TAPENET_PROFILE.n());
        let lost_spool = VirtualGroup(0).spool_at(other_pos);
        let lost_state = SpoolState {
            is_scanning: false,
            lost_at: EpochNumber(1),
            ..SpoolState::new_scanning()
        };
        ctx.store.put_spool_states(&[(lost_spool, lost_state)]).expect("put lost state");
        let handover = MissingTrack::new_handover(lost_spool, coded_track.track.address(), WallTime(1));
        ctx.store.put_missing_track(&handover).expect("put lost missing row");

        let progress = sample_spool_progress(&ctx);

        assert_eq!(progress.owned_spools, 1);
        assert_eq!(progress.ready_spools, 1);
        assert_eq!(progress.scanning_spools, 0);
        assert_eq!(progress.missing_tracks, 0);
        assert_eq!(progress.missing_handover_tracks, 0);
        assert_eq!(progress.missing_bytes, 0);
        assert_eq!(progress.listed_missing_bytes, 0);
        assert!(!progress.truncated);
    }

    // Hitting the row cap marks truncated = true and stops paging.
    #[tokio::test]
    async fn truncates_at_row_limit() {
        let (_harness, ctx, spool) = setup_single_spool().await;
        let done = SpoolState { is_scanning: false, ..SpoolState::new_scanning() };
        mark_all_carried_states(&ctx, spool, done);

        put_tape(&ctx.store, SEED, EpochNumber(1_000), TrackNumber(0));
        let stored_spool = VirtualGroup(0).spool_at(leaf_position(spool).as_usize());
        for i in 0..3u64 {
            let case = write_inline(
                &ctx.store,
                SEED,
                i,
                VirtualGroup(0),
                TrackState::Certified,
                EpochNumber(1),
            );
            let missing = MissingTrack::new_handover(stored_spool, case.address, WallTime(i));
            ctx.store.put_missing_track(&missing).expect("put missing");
        }

        let progress = sample_spool_progress_with_limit(&ctx, 2);
        assert_eq!(progress.missing_tracks, 2);
        assert_eq!(progress.missing_handover_tracks, 2);
        assert!(progress.truncated);
    }

    #[test]
    fn adaptive_backoff_intervals() {
        assert_eq!(next_sample_interval(Duration::from_millis(50)), Duration::from_secs(10));
        assert_eq!(next_sample_interval(Duration::from_millis(100)), Duration::from_secs(10));
        assert_eq!(next_sample_interval(Duration::from_millis(200)), Duration::from_secs(20));
        assert_eq!(next_sample_interval(Duration::from_secs(5)), Duration::from_secs(60));
    }
}
