//! Background sampler for owned live spool sync/repair progress.
//!
//! Computes missing track counts, estimated remaining bytes, and scanning/ready
//! spool tallies off the request path so `/v1/stats`, `/v1/observe/board`,
//! `/v1/observe/stream`, and `/v1/metrics` never scan RocksDB/reel inline.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tape_core::spooler::GroupIndex;
use tape_core::track::types::CompressedTrack;
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_observe_api::SpoolProgress;
use tape_protocol::Api;
use tape_recover::track::{MissingTrack, TrackOrigin};
use tape_rpc::Rpc;
use tape_store::ops::{
    track_has_left, ObjectInfoOps, SliceOps, SpoolOps, TapeOps, TrackOps,
};
use tape_store::types::{ObjectInfo, TapeInfo};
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

/// Whether a missing-track row represents a certified, live track that the node
/// is responsible for holding.
///
/// Uncertified (`Registered`) uploads, invalidated/deleted/blacklisted tracks,
/// and tracks whose tape is closed, rewound, renewed, or expired are excluded.
fn is_track_certified_live(
    track: &CompressedTrack,
    object_info: Option<&ObjectInfo>,
    tape: Option<&TapeInfo>,
    current_epoch: EpochNumber,
) -> bool {
    if !track.is_certified() {
        return false;
    }
    if matches!(
        object_info,
        Some(ObjectInfo::Deleted { .. } | ObjectInfo::Invalid { .. } | ObjectInfo::Blacklisted)
    ) {
        return false;
    }
    let Some(tape) = tape else {
        return false;
    };
    if track_has_left(Some(tape), track) {
        return false;
    }
    tape.end_epoch > current_epoch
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

    let current_epoch = state.epoch();
    let store = &context.store;
    let k = u64::from(context.params().profile.k()).max(1);
    let mut progress = SpoolProgress {
        owned_spools: owned.len() as u64,
        ..SpoolProgress::default()
    };
    let mut sampled_rows: u64 = 0;
    let mut tape_cache: HashMap<Address, Option<TapeInfo>> = HashMap::new();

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
        }

        let mut spool_listed_bytes: u64 = 0;
        let mut spool_missing_tracks: u64 = 0;
        let mut spool_truncated = false;
        let mut spool_read_error = false;

        if progress.truncated {
            match store.get_missing_tracks(spool, fold, None, 1) {
                Ok(peek) if peek.is_empty() => {}
                Ok(_) => spool_truncated = true,
                Err(error) => {
                    warn!(%spool, %error, "spool progress: failed to peek missing tracks");
                    spool_read_error = true;
                }
            }
        } else {
            let mut cursor: Option<MissingTrack> = None;
            loop {
                let remaining = max_rows.saturating_sub(sampled_rows) as usize;
                if remaining == 0 {
                    match store.get_missing_tracks(spool, fold, cursor.as_ref(), 1) {
                        Ok(peek) if !peek.is_empty() => {
                            progress.truncated = true;
                            spool_truncated = true;
                        }
                        Ok(_) => {}
                        Err(error) => {
                            warn!(%spool, %error, "spool progress: failed to peek missing tracks");
                            spool_read_error = true;
                        }
                    }
                    break;
                }

                let limit = remaining.min(MISSING_PAGE_SIZE);
                let page = match store.get_missing_tracks(spool, fold, cursor.as_ref(), limit) {
                    Ok(page) => page,
                    Err(error) => {
                        warn!(%spool, %error, "spool progress: failed to page missing tracks");
                        spool_read_error = true;
                        break;
                    }
                };
                if page.is_empty() {
                    break;
                }

                let page_len = page.len();
                let last = *page.last().expect("non-empty page");

                for chunk in page.chunks(TRACK_BATCH_SIZE) {
                    let addrs: Vec<Address> = chunk.iter().map(|entry| entry.track).collect();
                    let tracks = match store.get_tracks(&addrs) {
                        Ok(tracks) => tracks,
                        Err(error) => {
                            warn!(%spool, %error, "spool progress: failed to batch-read tracks");
                            spool_read_error = true;
                            continue;
                        }
                    };

                    // Filter to tracks present in TrackCol and certified before
                    // doing ObjectInfoCol / TapeCol lookups.
                    let mut certified: Vec<(&MissingTrack, CompressedTrack)> = Vec::new();
                    let mut certified_addrs: Vec<Address> = Vec::new();
                    for (entry, track) in chunk.iter().zip(tracks) {
                        let Some(track) = track else {
                            continue;
                        };
                        if !track.is_certified() {
                            continue;
                        }
                        certified_addrs.push(entry.track);
                        certified.push((entry, track));
                    }

                    if certified.is_empty() {
                        continue;
                    }

                    let object_infos = match store.get_object_infos(&certified_addrs) {
                        Ok(infos) => infos,
                        Err(error) => {
                            warn!(%spool, %error, "spool progress: failed to batch-read object infos");
                            spool_read_error = true;
                            continue;
                        }
                    };

                    let mut uncached_tapes: Vec<Address> = Vec::new();
                    let mut seen_uncached: HashSet<Address> = HashSet::new();
                    for ((_, track), info) in certified.iter().zip(&object_infos) {
                        if matches!(
                            info,
                            Some(
                                ObjectInfo::Deleted { .. }
                                    | ObjectInfo::Invalid { .. }
                                    | ObjectInfo::Blacklisted
                            )
                        ) {
                            continue;
                        }
                        if !tape_cache.contains_key(&track.tape)
                            && seen_uncached.insert(track.tape)
                        {
                            uncached_tapes.push(track.tape);
                        }
                    }

                    if !uncached_tapes.is_empty() {
                        match store.get_tapes(&uncached_tapes) {
                            Ok(tapes) => {
                                for (tape_addr, tape_info) in
                                    uncached_tapes.into_iter().zip(tapes)
                                {
                                    tape_cache.insert(tape_addr, tape_info);
                                }
                            }
                            Err(error) => {
                                warn!(%spool, %error, "spool progress: failed to batch-read tapes");
                                spool_read_error = true;
                                continue;
                            }
                        }
                    }

                    for ((entry, track), info) in certified.into_iter().zip(object_infos) {
                        let tape = tape_cache.get(&track.tape).and_then(|t| t.as_ref());
                        if !is_track_certified_live(&track, info.as_ref(), tape, current_epoch) {
                            continue;
                        }
                        spool_missing_tracks += 1;
                        progress.missing_tracks += 1;
                        if entry.origin == TrackOrigin::Handover {
                            progress.missing_handover_tracks += 1;
                        }
                        let bytes = if track.is_inline() {
                            track.size.as_u64()
                        } else {
                            track.size.as_u64().div_ceil(k)
                        };
                        spool_listed_bytes = spool_listed_bytes.saturating_add(bytes);
                    }
                }

                sampled_rows += page_len as u64;
                if sampled_rows >= max_rows {
                    if page_len == limit {
                        match store.get_missing_tracks(spool, fold, Some(&last), 1) {
                            Ok(more) if !more.is_empty() => {
                                progress.truncated = true;
                                spool_truncated = true;
                            }
                            Ok(_) => {}
                            Err(error) => {
                                warn!(%spool, %error, "spool progress: failed to check truncation");
                                spool_read_error = true;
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

        if !is_scanning && !spool_truncated && !spool_read_error && spool_missing_tracks == 0 {
            progress.ready_spools += 1;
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

        // Removing the handover row still leaves a certified live Upload missing:
        // spool stays unready until the certified upload is repaired too.
        ctx.store.delete_missing_track(&handover).expect("delete handover");
        let progress_after = sample_spool_progress(&ctx);
        assert_eq!(progress_after.ready_spools, 0);
        assert_eq!(progress_after.missing_tracks, 1);
        assert_eq!(progress_after.missing_handover_tracks, 0);
        assert_eq!(progress_after.missing_bytes, expected_inline_bytes);
        assert_eq!(progress_after.listed_missing_bytes, expected_inline_bytes);

        // Once the certified Upload row is repaired, the spool is ready.
        ctx.store.delete_missing_track(&upload).expect("delete upload");
        let progress_repaired = sample_spool_progress(&ctx);
        assert_eq!(progress_repaired.ready_spools, 1);
        assert_eq!(progress_repaired.missing_tracks, 0);
        assert_eq!(progress_repaired.missing_handover_tracks, 0);
        assert_eq!(progress_repaired.missing_bytes, 0);
        assert_eq!(progress_repaired.listed_missing_bytes, 0);
    }

    // An uncertified Registered Upload missing row is excluded from missing_tracks,
    // missing_bytes, and ready_spools, and starts counting once the track is Certified.
    #[tokio::test]
    async fn uncertified_registered_upload_excluded_until_certified() {
        let (_harness, ctx, spool) = setup_single_spool().await;
        put_tape(&ctx.store, SEED, EpochNumber(1_000), TrackNumber(0));
        let position = leaf_position(spool).as_usize();
        let stored_spool = VirtualGroup(0).spool_at(position);

        // Build a coded track in TrackState::Registered (simulating an abandoned upload).
        let data = payload(SEED, 0, 40_003);
        let mut reg_coded = coded(TAPENET_PROFILE, SEED, 0, VirtualGroup(0), &data);
        reg_coded.track.state = TrackState::Registered as u8;
        write_coded(&ctx.store, &reg_coded, EpochNumber(1));
        let addr = reg_coded.track.address();
        ctx.store.delete_slice(stored_spool, addr).expect("drop slice");

        let done = SpoolState { is_scanning: false, ..SpoolState::new_scanning() };
        mark_all_carried_states(&ctx, spool, done);

        let upload = MissingTrack::new_upload(stored_spool, addr, WallTime(1));
        ctx.store.put_missing_track(&upload).expect("put registered upload missing");

        // While Registered (uncertified): excluded from counts/bytes and spool is ready.
        let progress_registered = sample_spool_progress(&ctx);
        assert_eq!(progress_registered.owned_spools, 1);
        assert_eq!(progress_registered.ready_spools, 1);
        assert_eq!(progress_registered.scanning_spools, 0);
        assert_eq!(progress_registered.missing_tracks, 0);
        assert_eq!(progress_registered.missing_handover_tracks, 0);
        assert_eq!(progress_registered.missing_bytes, 0);
        assert_eq!(progress_registered.listed_missing_bytes, 0);

        // While scanning with group.size == 0, the Registered upload also does not inflate estimates.
        let group_id = GroupIndex::containing(spool);
        let mut state = (*ctx.state()).clone();
        let mut groups = state.current.groups().to_vec();
        for group in &mut groups {
            if group.id == group_id {
                group.size = StorageUnits::zero();
            }
        }
        state.current = EpochBundle::new(state.current.epoch, groups);
        ctx.set_state(state).expect("publish zero group.size");

        mark_all_carried_states(&ctx, spool, SpoolState::new_scanning());
        let progress_scanning = sample_spool_progress(&ctx);
        assert_eq!(progress_scanning.scanning_spools, 1);
        assert_eq!(progress_scanning.ready_spools, 0);
        assert_eq!(progress_scanning.missing_tracks, 0);
        assert_eq!(progress_scanning.missing_bytes, 0);
        assert_eq!(progress_scanning.listed_missing_bytes, 0);

        // Transition the track to Certified (e.g., group certified while this node missed its slice).
        mark_all_carried_states(&ctx, spool, done);
        let mut certified_track = reg_coded.track;
        certified_track.state = TrackState::Certified as u8;
        ctx.store.put_track(addr, certified_track).expect("certify track");

        let k = u64::from(ctx.params().profile.k());
        let expected_bytes = certified_track.size.as_u64().div_ceil(k);

        let progress_certified = sample_spool_progress(&ctx);
        assert_eq!(progress_certified.owned_spools, 1);
        assert_eq!(progress_certified.ready_spools, 0);
        assert_eq!(progress_certified.scanning_spools, 0);
        assert_eq!(progress_certified.missing_tracks, 1);
        assert_eq!(progress_certified.missing_handover_tracks, 0);
        assert_eq!(progress_certified.missing_bytes, expected_bytes);
        assert_eq!(progress_certified.listed_missing_bytes, expected_bytes);

        // Once repaired (missing row deleted), spool becomes ready again.
        ctx.store.delete_missing_track(&upload).expect("delete repaired upload");
        let progress_repaired = sample_spool_progress(&ctx);
        assert_eq!(progress_repaired.ready_spools, 1);
        assert_eq!(progress_repaired.missing_tracks, 0);
        assert_eq!(progress_repaired.missing_bytes, 0);
    }

    // Deleted, deferred-deleted, invalidated, blacklisted, closed-tape, rewound-tape,
    // and expired-tape tracks are excluded even if stale spool_missing_track rows exist.
    #[tokio::test]
    async fn non_live_tracks_excluded_even_with_stale_missing_rows() {
        use tape_core::types::SlotNumber;

        let (_harness, ctx, spool) = setup_single_spool().await;
        let current_epoch = ctx.state().epoch();
        let position = leaf_position(spool).as_usize();
        let stored_spool = VirtualGroup(0).spool_at(position);

        let done = SpoolState { is_scanning: false, ..SpoolState::new_scanning() };
        mark_all_carried_states(&ctx, spool, done);

        // Live tape for deleted / invalidated / blacklisted cases.
        put_tape(&ctx.store, SEED, EpochNumber(current_epoch.0 + 100), TrackNumber(0));

        // 1. Track deleted completely from TrackCol (stale Handover row).
        let ghost_addr = Address::from([0xAA; 32]);
        ctx.store
            .put_missing_track(&MissingTrack::new_handover(stored_spool, ghost_addr, WallTime(1)))
            .expect("put ghost missing");

        // 2. Deferred-deleted track (TrackCol still Certified, ObjectInfo::Deleted).
        let deferred = write_inline(
            &ctx.store,
            SEED,
            0,
            VirtualGroup(0),
            TrackState::Certified,
            EpochNumber(1),
        );
        ctx.store
            .put_object_info(
                deferred.address,
                ObjectInfo::Deleted {
                    kind: None,
                    track_address: deferred.address,
                    registered_epoch: EpochNumber(1),
                    certified_epoch: EpochNumber(1),
                    deleted_epoch: current_epoch,
                },
            )
            .expect("mark deferred deleted");
        ctx.store
            .put_missing_track(&MissingTrack::new_handover(
                stored_spool,
                deferred.address,
                WallTime(2),
            ))
            .expect("put deferred deleted missing");

        // 3. Invalidated track (TrackState::Invalidated + ObjectInfo::Invalid).
        let invalidated = write_inline(
            &ctx.store,
            SEED,
            1,
            VirtualGroup(0),
            TrackState::Invalidated,
            EpochNumber(1),
        );
        ctx.store
            .put_object_info(
                invalidated.address,
                ObjectInfo::Invalid {
                    epoch: current_epoch,
                    slot: SlotNumber(10),
                    counted: None,
                },
            )
            .expect("mark invalid");
        ctx.store
            .put_missing_track(&MissingTrack::new_upload(
                stored_spool,
                invalidated.address,
                WallTime(3),
            ))
            .expect("put invalidated missing");

        // 4. Blacklisted track (TrackCol Certified, ObjectInfo::Blacklisted).
        let blacklisted = write_inline(
            &ctx.store,
            SEED,
            2,
            VirtualGroup(0),
            TrackState::Certified,
            EpochNumber(1),
        );
        ctx.store
            .put_object_info(blacklisted.address, ObjectInfo::Blacklisted)
            .expect("mark blacklisted");
        ctx.store
            .put_missing_track(&MissingTrack::new_handover(
                stored_spool,
                blacklisted.address,
                WallTime(4),
            ))
            .expect("put blacklisted missing");

        // 5. Closed tape (tape row deleted from TapeCol).
        let closed_seed = SEED + 1;
        let closed_tape = put_tape(&ctx.store, closed_seed, EpochNumber(current_epoch.0 + 100), TrackNumber(0));
        let on_closed = write_inline(
            &ctx.store,
            closed_seed,
            0,
            VirtualGroup(0),
            TrackState::Certified,
            EpochNumber(1),
        );
        ctx.store.delete_tape(closed_tape).expect("close tape");
        ctx.store
            .put_missing_track(&MissingTrack::new_handover(
                stored_spool,
                on_closed.address,
                WallTime(5),
            ))
            .expect("put closed-tape missing");

        // 6. Rewound tape (track_number < tape.tree_start).
        let rewound_seed = SEED + 2;
        put_tape(&ctx.store, rewound_seed, EpochNumber(current_epoch.0 + 100), TrackNumber(5));
        let on_rewound = write_inline(
            &ctx.store,
            rewound_seed,
            2,
            VirtualGroup(0),
            TrackState::Certified,
            EpochNumber(1),
        );
        ctx.store
            .put_missing_track(&MissingTrack::new_handover(
                stored_spool,
                on_rewound.address,
                WallTime(6),
            ))
            .expect("put rewound-tape missing");

        // 7. Expired tape (tape.end_epoch == current_epoch, i.e. end_epoch <= current_epoch).
        let expired_seed = SEED + 3;
        put_tape(&ctx.store, expired_seed, current_epoch, TrackNumber(0));
        let on_expired = write_inline(
            &ctx.store,
            expired_seed,
            0,
            VirtualGroup(0),
            TrackState::Certified,
            EpochNumber(1),
        );
        ctx.store
            .put_missing_track(&MissingTrack::new_handover(
                stored_spool,
                on_expired.address,
                WallTime(7),
            ))
            .expect("put expired-tape missing");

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
