use tape_store_api::{Column, Store, WriteBatch};
use tape_api::program::tapedrive::{blacklist_pda, history_pda, TrackAddress, SYSTEM_ADDRESS};
use tape_core::block::BlockTrackEntry;
use tape_core::encoding::ErasureCode;
use tape_core::object::object_etag;
use tape_core::snapshot::replay::{ReplayTrack, ReplayableEvent};
use tape_core::spooler::GroupIndex;
use tape_core::tape::{
    blacklist_tape_number, history_tape_number, snapshot_tape_number, tape_index, tape_namespace,
    TapeFlags, TapeNamespace,
};
use tape_core::thresholds::{NetworkParams, Thresholds, TrustModel};
use tape_core::track::data::BlobData;
use tape_core::track::types::{CompressedTrack, KeyKind, TrackState};
use tape_core::types::{EpochNumber, SlotNumber, TapeNumber, TrackNumber, WallTime};
use tape_crypto::address::Address;
use tape_crypto::Hash;
use tape_blocks::{ingest_block, seal_epoch_lineage, BlockInput, EpochLineage};
use tape_store::columns::ObjectInfoCol;
use tape_store::ops::{
    batch_delete_uncertified_track, batch_put_uncertified_track, track_has_left, BlockOps,
    MetaOps, ObjectInfoOps, ObjectListOps, ObjectMetadataOps, PendingOverwriteOps, RemovalOps,
    ShareOps, StagedBlockStore, TapeBlockStore, TapeOps, TrackDataOps, TrackOps,
};
use tape_store::types::{
    CountedTrack, ObjectInfo, ObjectListEntry, ObjectMetadata, PendingObjectOverwrite, ShareKey,
    ShareRecord, SystemObjectKind, TapeInfo,
};
use tape_store::TapeStore;
use tracing::{error, warn};

use crate::core::error::NodeError;
use crate::features::spool::scan::add_uploaded_track;
use crate::features::store::cleanup::{
    delete_track_local, remove_object_listing_for_track, remove_track_entries,
};

/// After the upload, a track waits this many slots for the uploader
pub const REPAIR_GRACE_SLOTS: SlotNumber = SlotNumber(12);

/// What a store does with a track the chain has deleted
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeletePolicy {
    /// Remove the track when the delete is applied
    AtOnce,
    /// Keep a track the closing assignment round counts until its epoch is
    /// over, as a storage node does
    NextEpoch,
}

/// Deterministic network parameters needed when applying replayable events.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ApplyParams {
    pub profile: ErasureCode,
    /// Distinct spool leaders in `{self} ∪ descendants(self)` required for block finality
    /// (`thresholds.snapshot`: 7 for 20-node Permissionless, `k` for Trusted small clusters).
    pub finality_leaders: u8,
}

impl ApplyParams {
    pub fn from_network(params: &NetworkParams) -> Self {
        Self {
            profile: params.profile,
            finality_leaders: params.thresholds.snapshot.max(1) as u8,
        }
    }

    pub fn for_profile(profile: ErasureCode) -> Self {
        let finality_leaders = Thresholds::try_new(
            TrustModel::Permissionless,
            u64::from(profile.n()),
            u64::from(profile.k()),
        )
        .map(|t| t.snapshot as u8)
        .unwrap_or_else(|_| profile.k().max(1));
        Self {
            profile,
            finality_leaders,
        }
    }
}

/// Apply a slot's events. `params` carries the network's erasure profile and
/// Block finality threshold.
pub fn apply_slot<Db: Store>(
    store: &TapeStore<Db>,
    slot: SlotNumber,
    block_time: Option<i64>,
    events: &[ReplayableEvent],
    params: ApplyParams,
    deletes: DeletePolicy,
) -> Result<(), NodeError> {
    for (seq, event) in events.iter().enumerate() {
        apply_event_with_seq(store, slot, seq as u32, block_time, event, params, deletes)?;
    }

    Ok(())
}

pub fn apply_event<Db: Store>(
    store: &TapeStore<Db>,
    slot: SlotNumber,
    block_time: Option<i64>,
    event: &ReplayableEvent,
    params: ApplyParams,
    deletes: DeletePolicy,
) -> Result<(), NodeError> {
    apply_event_with_seq(store, slot, 0, block_time, event, params, deletes)
}

pub fn apply_event_with_seq<Db: Store>(
    store: &TapeStore<Db>,
    slot: SlotNumber,
    seq: u32,
    block_time: Option<i64>,
    event: &ReplayableEvent,
    params: ApplyParams,
    deletes: DeletePolicy,
) -> Result<(), NodeError> {
    let profile = params.profile;
    match event {
        ReplayableEvent::Track(replay) => {
            put_track_object(store, replay, slot, block_time, profile)?;
        }
        ReplayableEvent::BlockProposed {
            block_id,
            epoch,
            group,
            turn,
            leader_spool,
            node,
            receipts_root,
            parents,
            tracks,
        } => {
            apply_block_proposed(
                store,
                slot,
                seq,
                *block_id,
                *epoch,
                *group,
                *turn,
                *leader_spool,
                *node,
                *receipts_root,
                parents,
                tracks,
                params,
            )?;
        }
        ReplayableEvent::DeleteTrack { track, epoch } => match deletes {
            DeletePolicy::AtOnce => {
                delete_track_local(store, *track, profile)?;
            }
            DeletePolicy::NextEpoch => {
                defer_track_delete(store, *track, *epoch, profile)?;
            }
        },
        ReplayableEvent::InvalidateTrack { track, epoch } => {
            invalidate_track(store, *track, *epoch, slot, profile, deletes)?;
        }
        ReplayableEvent::ReserveTape {
            tape,
            id,
            flags,
            authority,
            expiry_epoch,
            ..
        } => {
            store
                .put_tape(
                    *tape,
                    TapeInfo {
                        id: *id,
                        flags: *flags,
                        end_epoch: *expiry_epoch,
                        next_track_number: TrackNumber(0),
                        tree_start: TrackNumber(0),
                        authority: *authority,
                        delegate: Address::default(),
                        rewind_count: 0,
                        encryption_index: 0,
                    },
                )
                .map_err(store_error)?;
        }
        ReplayableEvent::CloseTape { tape, id, epoch } => {
            close_tape(store, *tape, *id, *epoch, deletes)?;
        }
        ReplayableEvent::RewindTape {
            tape,
            id,
            epoch,
            tree_start,
            rewind_count,
        } => {
            rewind_tape(store, *tape, *id, *epoch, *tree_start, *rewind_count, deletes)?;
        }
        ReplayableEvent::RenewTape {
            tape,
            id,
            expiry_epoch,
            tree_start,
            rewind_count,
            ..
        } => {
            renew_tape(store, *tape, *id, *expiry_epoch, *tree_start, *rewind_count)?;
        }
        ReplayableEvent::ExtendTape {
            tape,
            expiry_epoch,
            ..
        } => {
            // The event carries the post-extend expiry; a capacity-only
            // extend leaves it unchanged and needs no write.
            let existing = store.get_tape(*tape).map_err(store_error)?;
            match existing {
                Some(mut info) if info.end_epoch != *expiry_epoch => {
                    info.end_epoch = *expiry_epoch;
                    store.put_tape(*tape, info).map_err(store_error)?;
                }
                Some(_) => {}
                // A tape's row goes only when the tape is closed, so a missing
                // row means the store has lost a tape.
                None => {
                    error!(tape = %tape, "extend for a tape the store does not hold");
                }
            }
        }
        ReplayableEvent::SetTapeDelegate { tape, delegate } => {
            update_tape(store, *tape, "set delegate", |info| info.delegate = *delegate)?;
        }
        ReplayableEvent::PermissionCreated(share) => {
            store
                .put_share(
                    ShareKey::new(share.tape, share.reader, share.key_hash),
                    ShareRecord {
                        tape_number: share.tape_number,
                        tape_rewind_count: share.tape_rewind_count,
                        signer: share.signer,
                        rent_payer: share.rent_payer,
                        expiry: share.expiry,
                    },
                )
                .map_err(store_error)?;
        }
        ReplayableEvent::PermissionClosed(share) => {
            store
                .delete_share(ShareKey::new(share.tape, share.reader, share.key_hash))
                .map_err(store_error)?;
        }
        ReplayableEvent::TapeKeyRotated { tape, encryption_index } => {
            update_tape(store, *tape, "rotate tape key", |info| {
                info.encryption_index = *encryption_index;
            })?;
        }
        ReplayableEvent::RegisterNode { node, id, .. } => {
            store.add_registered_node(*node).map_err(store_error)?;
            let (history, _) = history_pda(*node);
            store
                .put_tape(
                    history,
                    TapeInfo {
                        id: history_tape_number(*id),
                        flags: TapeFlags::SYSTEM,
                        end_epoch: EpochNumber(u64::MAX),
                        next_track_number: TrackNumber(0),
                        tree_start: TrackNumber(0),
                        authority: SYSTEM_ADDRESS,
                        delegate: Address::default(),
                        rewind_count: 0,
                        encryption_index: 0,
                    },
                )
                .map_err(store_error)?;

            let (blacklist, _) = blacklist_pda(*node);
            store
                .put_tape(
                    blacklist,
                    TapeInfo {
                        id: blacklist_tape_number(*id),
                        flags: TapeFlags::SYSTEM,
                        end_epoch: EpochNumber(u64::MAX),
                        next_track_number: TrackNumber(0),
                        tree_start: TrackNumber(0),
                        authority: SYSTEM_ADDRESS,
                        delegate: Address::default(),
                        rewind_count: 0,
                        encryption_index: 0,
                    },
                )
                .map_err(store_error)?;
        }
        ReplayableEvent::SnapshotFinalized {
            epoch,
            snapshot_tape,
            ..
        } => {
            // During bootstrap the snapshot reader may materialize this tape's
            // chunk tracks before this finalize event replays; preserve the
            // existing track cursor so we don't reset it back to zero.
            let next_track_number = store
                .get_tape(*snapshot_tape)
                .map_err(store_error)?
                .map(|tape| tape.next_track_number)
                .unwrap_or(TrackNumber(0));

            store
                .put_tape(
                    *snapshot_tape,
                    TapeInfo {
                        id: snapshot_tape_number(*epoch),
                        flags: TapeFlags::SYSTEM,
                        end_epoch: EpochNumber(u64::MAX),
                        next_track_number,
                        tree_start: TrackNumber(0),
                        authority: SYSTEM_ADDRESS,
                        delegate: Address::default(),
                        rewind_count: 0,
                        encryption_index: 0,
                    },
                )
                .map_err(store_error)?;

            if epoch.0 >= 1 {
                ensure_epoch_lineage_sealed(store, *epoch)?;
                store.prune_block_epoch(*epoch).map_err(store_error)?;
            }
        }
        ReplayableEvent::AssignmentFinalized {
            epoch,
            total_groups,
            ..
        } => {
            if *total_groups > 0 {
                let prev = store
                    .get_epoch_group_count(*epoch)
                    .map_err(store_error)?
                    .unwrap_or(0);
                if *total_groups > prev {
                    store
                        .set_epoch_group_count(*epoch, *total_groups)
                        .map_err(store_error)?;
                }
            }
        }
        ReplayableEvent::AdvanceEpoch { old_epoch, .. } => {
            // Seal the completed epoch's lineage immediately so next-epoch root blocks
            // observe its finalized tips without waiting for SnapshotFinalized.
            if old_epoch.0 >= 1 {
                ensure_epoch_lineage_sealed(store, *old_epoch)?;
            }
        }
        ReplayableEvent::SyncSpool { .. }
        | ReplayableEvent::JoinCommittee { .. }
        | ReplayableEvent::NodeEvicted { .. }
        | ReplayableEvent::StandbyVoted { .. }
        | ReplayableEvent::StakeDeposited { .. }
        | ReplayableEvent::StakeUnlockRequested { .. }
        | ReplayableEvent::StakeWithdrawn { .. }
        | ReplayableEvent::SetNodeName { .. }
        | ReplayableEvent::SetNodeNetworkAddress { .. }
        | ReplayableEvent::SetNodeNetworkTls { .. }
        | ReplayableEvent::SetNodeVoteAuthority { .. }
        | ReplayableEvent::SetNodeAuthority { .. }
        | ReplayableEvent::SetNodeCommissionRate { .. }
        | ReplayableEvent::SetNodePreference { .. }
        | ReplayableEvent::VoteProposed { .. }
        | ReplayableEvent::VoteRecorded { .. } => {}
    }

    Ok(())
}

/// The row of the tape an event is about. An event for a tape number the
/// address no longer holds changes nothing, which is the case when a block
/// that closed a tape and reserved its address again is applied a second time.
fn tape_for_event<Db: Store>(
    store: &TapeStore<Db>,
    tape: Address,
    id: TapeNumber,
    what: &str,
) -> Result<Option<TapeInfo>, NodeError> {
    let Some(info) = store.get_tape(tape).map_err(store_error)? else {
        warn!(tape = %tape, what, "tape event for a tape the store does not hold, skipping");
        return Ok(None);
    };

    if info.id != id {
        warn!(tape = %tape, what, held = info.id.0, event = id.0, "tape event for another tape number, skipping");
        return Ok(None);
    }

    Ok(Some(info))
}

/// Record that a tape's tracks from `tree_start` on left in `epoch`, so the
/// epoch's assignment round still counts them.
///
/// A gateway and a replay of closed epochs have no round to wait for and
/// record nothing. An expired tape's tracks were out of the round already.
fn record_live_removal<Db: Store>(
    store: &TapeStore<Db>,
    tape: Address,
    info: &TapeInfo,
    epoch: EpochNumber,
    deletes: DeletePolicy,
) -> Result<(), NodeError> {
    let is_live = info.end_epoch > epoch;
    if deletes == DeletePolicy::NextEpoch && is_live {
        store
            .record_removal(tape, info.id, epoch, info.tree_start)
            .map_err(store_error)?;
    }

    Ok(())
}

// A close removes every track of the tape in one event, and nothing here
// walks them. With the row gone each one reads as having left its tape, and
// the sweep deletes them once the round is over.
fn close_tape<Db: Store>(
    store: &TapeStore<Db>,
    tape: Address,
    id: TapeNumber,
    epoch: EpochNumber,
    deletes: DeletePolicy,
) -> Result<(), NodeError> {
    let Some(info) = tape_for_event(store, tape, id, "close")? else {
        return Ok(());
    };

    record_live_removal(store, tape, &info, epoch, deletes)?;
    prune_uncertified_for_tape(store, tape, id, None)?;
    store.delete_tape(tape).map_err(store_error)
}

// A rewind moves the tree's start up to the track counter, so every track
// written before it reads as having left.
fn rewind_tape<Db: Store>(
    store: &TapeStore<Db>,
    tape: Address,
    id: TapeNumber,
    epoch: EpochNumber,
    tree_start: TrackNumber,
    rewind_count: u64,
    deletes: DeletePolicy,
) -> Result<(), NodeError> {
    let Some(mut info) = tape_for_event(store, tape, id, "rewind")? else {
        return Ok(());
    };

    // The same block applied again finds the start already moved and no
    // tracks between the two, so it records nothing new.
    if info.tree_start < tree_start {
        record_live_removal(store, tape, &info, epoch, deletes)?;
    }

    info.tree_start = info.tree_start.max(tree_start);
    info.next_track_number = info.next_track_number.max(tree_start);
    info.rewind_count = rewind_count;
    info.encryption_index = 0;
    prune_uncertified_for_tape(store, tape, id, Some(info.tree_start))?;
    store.put_tape(tape, info).map_err(store_error)
}

// A renew brings an expired tape back under its row. Its old tracks were out
// of the round already, so nothing is recorded for them.
fn renew_tape<Db: Store>(
    store: &TapeStore<Db>,
    tape: Address,
    id: TapeNumber,
    expiry_epoch: EpochNumber,
    tree_start: TrackNumber,
    rewind_count: u64,
) -> Result<(), NodeError> {
    let Some(mut info) = tape_for_event(store, tape, id, "renew")? else {
        return Ok(());
    };

    info.end_epoch = expiry_epoch;
    info.tree_start = info.tree_start.max(tree_start);
    info.next_track_number = info.next_track_number.max(tree_start);
    info.rewind_count = rewind_count;
    info.encryption_index = 0;
    prune_uncertified_for_tape(store, tape, id, Some(info.tree_start))?;
    store.put_tape(tape, info).map_err(store_error)
}

fn prune_uncertified_for_tape<Db: Store>(
    store: &TapeStore<Db>,
    tape: Address,
    id: TapeNumber,
    below_track_number: Option<TrackNumber>,
) -> Result<(), NodeError> {
    let entries = store
        .iter_uncertified_tracks_up_to(EpochNumber(u64::MAX))
        .map_err(store_error)?;
    if entries.is_empty() {
        return Ok(());
    }

    let addresses: Vec<Address> = entries.iter().map(|&(_, addr)| addr).collect();
    let tracks = store.get_tracks(&addresses).map_err(store_error)?;
    let mut to_delete = Vec::new();
    for ((reg_epoch, addr), track) in entries.into_iter().zip(tracks) {
        let Some(track) = track else {
            continue;
        };
        if track.tape == tape
            && track.tape_number == id
            && below_track_number.is_none_or(|limit| track.track_number < limit)
        {
            to_delete.push((reg_epoch, addr));
        }
    }

    if !to_delete.is_empty() {
        store
            .delete_uncertified_tracks(&to_delete)
            .map_err(store_error)?;
    }

    Ok(())
}

fn put_object_info_with_uncertified<Db: Store>(
    store: &TapeStore<Db>,
    track: Address,
    info: &ObjectInfo,
    put_uncertified: Option<EpochNumber>,
    delete_uncertified: Option<EpochNumber>,
) -> Result<(), NodeError> {
    if put_uncertified.is_none() && delete_uncertified.is_none() {
        return store
            .put_object_info(track, info.clone())
            .map_err(store_error);
    }

    let key = wincode::serialize(&track).map_err(store_error)?;
    let value = wincode::serialize(info).map_err(store_error)?;
    let mut batch = WriteBatch::new();
    batch.put_owned(ObjectInfoCol::CF_NAME, key, value);
    if let Some(epoch) = put_uncertified {
        batch_put_uncertified_track(&mut batch, epoch, track);
    }
    if let Some(epoch) = delete_uncertified {
        batch_delete_uncertified_track(&mut batch, epoch, track);
    }
    store.inner().inner().write_batch(batch).map_err(store_error)
}

fn put_track_object<Db: Store>(
    store: &TapeStore<Db>,
    replay: &ReplayTrack,
    slot: SlotNumber,
    block_time: Option<i64>,
    profile: ErasureCode,
) -> Result<(), NodeError> {
    validate_replay_track(replay)?;

    let track = replay.state.address();
    // We need to advance the track cursor so that merkle proofs for this tape don't break due to
    // using the wrong index when tracks are deleted (and on idempotent replays after ReserveTape).
    advance_track_cursor(
        store,
        replay.state.tape,
        replay.state.track_number
    )?;

    if store.get_track(track).map_err(store_error)?.is_some() {
        return Ok(());
    }

    store.put_track(track, replay.state)
        .map_err(store_error)?;

    if let Some(blob) = replay.blob {
        store
            .put_track_data(track, BlobData::Coded(blob))
            .map_err(store_error)?;
    }

    let certified_epoch = replay.state
        .is_certified()
        .then_some(replay.epoch);

    let tape_info = store
        .get_tape(replay.state.tape)
        .map_err(store_error)?;

    // Replay is ordered: user writes should arrive after ReserveTape, while a
    // missing tape is treated as non-system so the normal validity path can
    // still record the track and surface the inconsistency elsewhere.
    let is_system = tape_info
        .as_ref()
        .is_some_and(|tape| TapeFlags::is_system(tape.flags));

    let object_info = if let Some(tape) = tape_info.filter(|tape| TapeFlags::is_system(tape.flags)) {
        let kind = system_object_kind(tape.id)?;
        let (registered_epoch, certified_epoch) = match &kind {
            SystemObjectKind::Snapshot { epoch } => (*epoch, Some(*epoch)),
            _ => (replay.epoch, certified_epoch),
        };

        ObjectInfo::System {
            kind,
            track_address: track,
            registered_epoch,
            certified_epoch,
            slot,
        }
    } else {
        ObjectInfo::Valid {
            track_address: track,
            registered_epoch: replay.epoch,
            certified_epoch,
            slot,
        }
    };

    let uncertified_epoch = (!is_system
        && replay.state.is_coded()
        && replay.state.is_registered()
        && certified_epoch.is_none())
    .then_some(replay.epoch);

    put_object_info_with_uncertified(store, track, &object_info, uncertified_epoch, None)?;

    if !is_system {
        put_named_object_entry(store, replay, track, block_time, slot)?;
    }

    if !is_system && replay.state.is_coded() {
        queue_uploaded_track(store, track, &replay.state, profile)?;
    }

    Ok(())
}

pub fn ensure_epoch_lineage_sealed<Db: Store>(
    store: &TapeStore<Db>,
    epoch: EpochNumber,
) -> Result<EpochLineage, NodeError> {
    if epoch.is_zero() {
        return Ok(EpochLineage::default());
    }
    if let Some(existing) = store.get_epoch_lineage(epoch).map_err(store_error)? {
        return Ok(existing);
    }

    let mut anchor = epoch.prev();
    let mut prev_lineage = None;
    while !anchor.is_zero() {
        if let Some(sealed) = store.get_epoch_lineage(anchor).map_err(store_error)? {
            prev_lineage = Some(sealed);
            break;
        }
        anchor = anchor.prev();
    }

    let mut cur = anchor.next();
    let mut lineage = EpochLineage::default();
    while cur <= epoch {
        let group_count = resolve_epoch_group_count(store, cur)?;
        lineage = seal_epoch_lineage(
            &TapeBlockStore::new(store),
            cur,
            group_count,
            prev_lineage.as_ref(),
        )
        .map_err(store_error)?;
        store.set_epoch_lineage(cur, &lineage).map_err(store_error)?;
        prev_lineage = Some(lineage.clone());
        cur = cur.next();
    }

    Ok(lineage)
}

fn resolve_epoch_group_count<Db: Store>(
    store: &TapeStore<Db>,
    epoch: EpochNumber,
) -> Result<u64, NodeError> {
    let max_group_plus_one = store
        .iter_epoch_blocks(epoch)
        .map_err(store_error)?
        .into_iter()
        .map(|(g, _, _)| g.0.saturating_add(1))
        .max()
        .unwrap_or(0);
    let base = if epoch.0 == 1 {
        1
    } else {
        store
            .get_epoch_group_count(epoch)
            .map_err(store_error)?
            .unwrap_or(0)
    };
    Ok(base.max(max_group_plus_one).max(1))
}

#[allow(clippy::too_many_arguments)]
fn apply_block_proposed<Db: Store>(
    store: &TapeStore<Db>,
    slot: SlotNumber,
    seq: u32,
    block_id: Hash,
    epoch: EpochNumber,
    group: GroupIndex,
    turn: u64,
    leader_spool: u8,
    node: Address,
    receipts_root: Hash,
    parents: &[Hash],
    tracks: &[BlockTrackEntry],
    params: ApplyParams,
) -> Result<(), NodeError> {
    if usize::from(leader_spool) >= usize::from(params.profile.n()) {
        return Ok(());
    }

    if epoch.0 > 1 {
        ensure_epoch_lineage_sealed(store, epoch.prev())?;
    }

    let input = BlockInput {
        block_id,
        epoch,
        group,
        turn,
        slot,
        seq,
        leader_spool,
        leader_node: node,
        receipts_root,
        parents: parents.to_vec(),
        tracks: tracks.to_vec(),
    };

    // Stage block DAG updates in memory, certify newly finalized tracks first
    // (idempotent), then commit BlockCol + BlockTurnCol atomically. A mid-slot
    // crash therefore never leaves a finalized block persisted whose tracks
    // remain `Registered` on restart replay.
    let mut staged = StagedBlockStore::new(store);
    let outcome = ingest_block(&mut staged, &input, params.finality_leaders)
        .map_err(store_error)?;

    for track in outcome.certified_tracks {
        set_certified(store, track, epoch, params.profile)?;
    }

    staged.commit().map_err(store_error)?;

    Ok(())
}

fn put_named_object_entry<Db: Store>(
    store: &TapeStore<Db>,
    replay: &ReplayTrack,
    track: Address,
    block_time: Option<i64>,
    slot: SlotNumber,
) -> Result<(), NodeError> {
    let Some(object) = replay.object.as_ref() else {
        return Ok(());
    };

    // Only a leaf whose `key_kind` is `Name` lists under a name.
    if !matches!(replay.state.key_kind_enum(), Some(KeyKind::Name)) {
        return Ok(());
    }

    store
        .put_object_metadata(
            track,
            ObjectMetadata {
                name: object.name.clone(),
                content_type: object.content_type,
            },
        )
        .map_err(store_error)?;

    let entry = ObjectListEntry {
        size: object.logical_size,
        etag: object_etag(&replay.state, replay.blob.as_ref()),
        block_time,
        slot,
        data_tape: replay.state.tape,
        tape_number: replay.state.tape_number,
        track_number: replay.state.track_number,
        track,
        value_kind: u64::from(replay.state.value_kind),
        content_type: object.content_type,
    };

    // Certified-cutover rule: if an already-certified live object exists under the same
    // `(bucket, name)` and this replacement is still uncertified (coded upload), park the
    // overwrite until this track reaches block finality so existing readers keep serving
    // uninterrupted.
    if !replay.state.is_certified() {
        if let Some(existing) = store
            .get_object_entry(replay.state.tape, &object.name)
            .map_err(store_error)?
        {
            if is_live_certified_track(store, existing.track)? {
                store
                    .put_pending_object_overwrite(
                        track,
                        &PendingObjectOverwrite {
                            bucket: replay.state.tape,
                            name: object.name.clone(),
                            entry,
                        },
                    )
                    .map_err(store_error)?;
                return Ok(());
            }
        }
    }

    store
        .put_object_entry(replay.state.tape, &object.name, entry)
        .map_err(store_error)
}

fn is_live_certified_track<Db: Store>(
    store: &TapeStore<Db>,
    track: Address,
) -> Result<bool, NodeError> {
    let Some(track_info) = store.get_track(track).map_err(store_error)? else {
        return Ok(false);
    };
    if !track_info.is_certified() {
        return Ok(false);
    }
    let tape = store.get_tape(track_info.tape).map_err(store_error)?;
    if track_has_left(tape.as_ref(), &track_info) {
        return Ok(false);
    }
    Ok(store
        .get_object_info(track)
        .map_err(store_error)?
        .is_some_and(|info| matches!(info, ObjectInfo::Valid { .. })))
}

fn system_object_kind(tape_id: TapeNumber) -> Result<SystemObjectKind, NodeError> {
    match tape_namespace(tape_id) {
        Some(TapeNamespace::Snapshot) => Ok(SystemObjectKind::Snapshot {
            epoch: EpochNumber(tape_index(tape_id)),
        }),
        Some(TapeNamespace::History) => Ok(SystemObjectKind::History),
        Some(TapeNamespace::Blacklist) => Ok(SystemObjectKind::Blacklist),
        _ => Err(NodeError::Store(format!(
            "unknown system tape namespace for tape id {}",
            tape_id.0
        ))),
    }
}

fn advance_track_cursor<Db: Store>(
    store: &TapeStore<Db>,
    tape: Address,
    track_number: TrackNumber,
) -> Result<(), NodeError> {
    let info = store.get_tape(tape).map_err(store_error)?;
    let Some(mut tape_info) = info else {
        return Ok(());
    };

    let next_track_number = TrackNumber(
        track_number
            .0
            .checked_add(1)
            .ok_or_else(|| NodeError::Store("track number overflow".into()))?,
    );

    if tape_info.next_track_number < next_track_number {
        tape_info.next_track_number = next_track_number;
        store
            .put_tape(tape, tape_info)
            .map_err(store_error)?;
    }

    Ok(())
}

fn validate_replay_track(replay: &ReplayTrack) -> Result<(), NodeError> {
    match (replay.state.is_coded(), replay.blob) {
        (true, Some(blob)) if replay.state.value_hash == blob.get_hash() => Ok(()),
        (true, Some(_)) => Err(NodeError::Store(
            "replay blob track value_hash does not match blob metadata".into(),
        )),
        (true, None) => Err(NodeError::Store(
            "replay blob track missing blob metadata".into(),
        )),
        (false, Some(_)) => Err(NodeError::Store(
            "replay raw track carried unexpected blob metadata".into(),
        )),
        (false, None) => Ok(()),
    }
}

fn update_tape<Db: Store, Edit: FnOnce(&mut TapeInfo)>(
    store: &TapeStore<Db>,
    tape: Address,
    what: &str,
    edit: Edit,
) -> Result<(), NodeError> {
    let Some(mut info) = store.get_tape(tape).map_err(store_error)? else {
        warn!(tape = %tape, what, "tape update for unknown tape, skipping");
        return Ok(());
    };

    edit(&mut info);
    store.put_tape(tape, info).map_err(store_error)?;

    Ok(())
}

fn set_certified<Db: Store>(
    store: &TapeStore<Db>,
    track: Address,
    epoch: EpochNumber,
    profile: ErasureCode,
) -> Result<(), NodeError> {
    // Clean no-op if missing, already certified, invalidated, deleted, or left its tape.
    let Some(mut track_info) = store.get_track(track).map_err(store_error)? else {
        return Ok(());
    };
    if track_info.state != TrackState::Registered as u8 {
        return Ok(());
    }

    let tape = store.get_tape(track_info.tape).map_err(store_error)?;
    if track_has_left(tape.as_ref(), &track_info) {
        return Ok(());
    }

    let Some(info) = store.get_object_info(track).map_err(store_error)? else {
        return Ok(());
    };

    match info {
        ObjectInfo::Valid {
            track_address,
            registered_epoch,
            certified_epoch: None,
            slot,
        } => {
            track_info.state = TrackState::Certified as u8;
            store.put_track(track, track_info).map_err(store_error)?;
            let updated = ObjectInfo::Valid {
                track_address,
                registered_epoch,
                certified_epoch: Some(epoch),
                slot,
            };
            put_object_info_with_uncertified(store, track, &updated, None, Some(registered_epoch))?;

            // Promote any parked named-object overwrite if it is at least as new as the
            // currently listed entry for `(bucket, name)`.
            if let Some(pending) = store
                .take_pending_object_overwrite(track)
                .map_err(store_error)?
            {
                let should_promote = match store
                    .get_object_entry(pending.bucket, &pending.name)
                    .map_err(store_error)?
                {
                    None => true,
                    Some(current) => {
                        (pending.entry.slot, pending.entry.track_number)
                            >= (current.slot, current.track_number)
                    }
                };
                if should_promote {
                    store
                        .put_object_entry(pending.bucket, &pending.name, pending.entry)
                        .map_err(store_error)?;
                }
            }

            queue_uploaded_track(store, track, &track_info, profile)?;
        }
        ObjectInfo::System {
            kind,
            track_address,
            registered_epoch,
            certified_epoch: None,
            slot,
        } => {
            track_info.state = TrackState::Certified as u8;
            store.put_track(track, track_info).map_err(store_error)?;
            store
                .put_object_info(
                    track,
                    ObjectInfo::System {
                        kind,
                        track_address,
                        registered_epoch,
                        certified_epoch: Some(epoch),
                        slot,
                    },
                )
                .map_err(store_error)?;
        }
        ObjectInfo::Valid {
            certified_epoch: Some(_),
            ..
        }
        | ObjectInfo::System {
            certified_epoch: Some(_),
            ..
        }
        | ObjectInfo::Deleted { .. }
        | ObjectInfo::Invalid { .. }
        | ObjectInfo::Blacklisted => {}
    }

    Ok(())
}

/// Queue an upload missing-track entry for every spool of the track's group
/// this node owns and does not yet hold the slice for.
fn queue_uploaded_track<Db: Store>(
    store: &TapeStore<Db>,
    track: Address,
    info: &CompressedTrack,
    profile: ErasureCode,
) -> Result<(), NodeError> {
    let now = WallTime::now();

    for position in 0..usize::from(profile.n()) {
        let spool = info.group.spool_at(position);
        let _ = add_uploaded_track(store, spool, track, info, now).map_err(store_error)?;
    }

    Ok(())
}

/// Delete a track on a storage node. The assignment round of `epoch` counts a
/// track registered and certified before it, so that track is flagged and kept
/// until the epoch is over. Any other track goes at once.
fn defer_track_delete<Db: Store>(
    store: &TapeStore<Db>,
    track: Address,
    epoch: EpochNumber,
    profile: ErasureCode,
) -> Result<(), NodeError> {
    let info = store.get_object_info(track).map_err(store_error)?;

    let flag = match info {
        // A block applied twice after a crash finds the flag already written.
        Some(ObjectInfo::Deleted { .. }) => return Ok(()),
        Some(ObjectInfo::Valid {
            track_address,
            registered_epoch,
            certified_epoch: Some(certified_epoch),
            ..
        }) if registered_epoch < epoch && certified_epoch < epoch => Some(ObjectInfo::Deleted {
            kind: None,
            track_address,
            registered_epoch,
            certified_epoch,
            deleted_epoch: epoch,
        }),
        Some(ObjectInfo::System {
            kind: SystemObjectKind::Blacklist,
            track_address,
            registered_epoch,
            certified_epoch: Some(certified_epoch),
            ..
        }) if registered_epoch < epoch && certified_epoch < epoch => Some(ObjectInfo::Deleted {
            kind: Some(SystemObjectKind::Blacklist),
            track_address,
            registered_epoch,
            certified_epoch,
            deleted_epoch: epoch,
        }),
        // A delete that follows an invalidate in the same epoch. The round
        // still counts the track, by what its invalid record kept.
        Some(ObjectInfo::Invalid {
            epoch: invalidated_epoch,
            counted: Some(counted),
            ..
        }) if invalidated_epoch == epoch => Some(ObjectInfo::Deleted {
            kind: None,
            track_address: counted.track_address,
            registered_epoch: counted.registered_epoch,
            certified_epoch: counted.certified_epoch,
            deleted_epoch: epoch,
        }),
        Some(
            ObjectInfo::Valid { .. }
            | ObjectInfo::System { .. }
            | ObjectInfo::Invalid { .. }
            | ObjectInfo::Blacklisted,
        )
        | None => None,
    };

    let row = store.get_track(track).map_err(store_error)?;
    let (Some(flag), Some(row)) = (flag, row) else {
        delete_track_local(store, track, profile)?;
        return Ok(());
    };

    remove_object_listing_for_track(store, track, &row)?;
    remove_track_entries(store, track, row.group, profile)?;
    store
        .delete_pending_object_overwrite(track)
        .map_err(store_error)?;

    store.put_object_info(track, flag).map_err(store_error)
}

/// Invalidate a track. On a storage node the assignment round of `epoch`
/// counts a track registered and certified before it, so that track keeps its
/// data, and its record keeps what the round counts it by, until the epoch is
/// over. Any other track loses its data at once.
fn invalidate_track<Db: Store>(
    store: &TapeStore<Db>,
    track: Address,
    epoch: EpochNumber,
    slot: SlotNumber,
    profile: ErasureCode,
    deletes: DeletePolicy,
) -> Result<(), NodeError> {
    let existing = store.get_object_info(track).map_err(store_error)?;
    let uncertified_epoch = match &existing {
        Some(ObjectInfo::Valid {
            registered_epoch,
            certified_epoch: None,
            ..
        }) => Some(*registered_epoch),
        _ => None,
    };

    let counted = match existing {
        // A block applied twice after a crash finds the record already written.
        Some(ObjectInfo::Invalid { .. }) => return Ok(()),
        // The chain has no leaf left to invalidate once a track is deleted.
        Some(ObjectInfo::Deleted { .. }) => return Ok(()),
        Some(ObjectInfo::Valid {
            track_address,
            registered_epoch,
            certified_epoch: Some(certified_epoch),
            ..
        }) if deletes == DeletePolicy::NextEpoch
            && registered_epoch < epoch
            && certified_epoch < epoch =>
        {
            Some(CountedTrack {
                track_address,
                registered_epoch,
                certified_epoch,
            })
        }
        Some(ObjectInfo::Valid { .. } | ObjectInfo::System { .. } | ObjectInfo::Blacklisted)
        | None => None,
    };

    if let Some(mut info) = store.get_track(track).map_err(store_error)? {
        // Keep object_metadata across invalidation. Delete/GC still use it as
        // the track -> name reverse lookup when the track is eventually removed.
        remove_object_listing_for_track(store, track, &info)?;
        remove_track_entries(store, track, info.group, profile)?;
        info.state = TrackState::Invalidated as u8;
        store.put_track(track, info).map_err(store_error)?;
    }

    store
        .delete_pending_object_overwrite(track)
        .map_err(store_error)?;

    if counted.is_none() {
        store.delete_track_data(track).map_err(store_error)?;
    }

    let invalid = ObjectInfo::Invalid { epoch, slot, counted };
    put_object_info_with_uncertified(store, track, &invalid, None, uncertified_epoch)
}

fn store_error(error: impl std::fmt::Display) -> NodeError {
    NodeError::Store(error.to_string())
}

#[cfg(test)]
mod tests {
    use tape_store_memory::MemoryStore;
    use tape_api::program::tapedrive::TrackAddress;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::erasure::MAX_GROUP_SIZE;
    use tape_core::snapshot::replay::{
        ReplayPermission, ReplayPermissionKey, ReplayTrack, ReplayTrackObject, ReplayableEvent,
    };
    use bytemuck::Zeroable;
    use tape_core::spooler::{GroupFold, GroupIndex, VirtualGroup};
    use tape_core::tape::{blacklist_tape_number, TapeFlags};
    use tape_core::track::blob::BlobEncoding;
    use tape_core::track::data::BlobData;
    use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags, TrackState, ValueKind};
    use tape_core::types::coin::TAPE;
    use tape_core::types::{
        ContentType, EpochNumber, NodeId, SlotNumber, SpoolIndex, StorageUnits, StripeCount,
        TapeNumber, TrackNumber, WallTime,
    };
    use tape_crypto::address::Address;
    use tape_crypto::hash::hash;
    use tape_crypto::Hash;
    use tape_recover::state::SpoolState;
    use tape_recover::track::{MissingTrack, TrackOrigin};
    use tape_store::columns::ALL_COLUMN_FAMILIES;
    use tape_store::ops::{
        ObjectInfoOps, ObjectListOps, ObjectMetadataOps, RemovalOps, ShareOps, SliceOps, SpoolOps,
        TapeOps, TrackDataOps, TrackOps, track_has_left,
    };
    use tape_store::types::{
        CountedTrack, ObjectInfo, ShareKey, ShareRecord, SystemObjectKind, TapeInfo,
    };
    use tape_store::TapeStore;
    use tape_store_api::Store as _;

    use crate::core::error::NodeError;

    use super::{apply_slot, set_certified, ApplyParams, DeletePolicy};
    use tape_core::block::{compute_block_id, BlockTrackEntry};
    use tape_core::types::SpoolMask;
    use tape_store::ops::{BlockOps, MetaOps, PendingOverwriteOps};

    /// Spools in a tapenet group.
    const WIDTH: usize = TAPENET_PROFILE.n() as usize;

    fn test_store() -> TapeStore<MemoryStore> {
        TapeStore::new(MemoryStore::new())
    }

    /// One live group carries every virtual group in these tests
    fn fold() -> GroupFold {
        GroupFold::new(1).expect("fold")
    }

    fn live_spool(position: usize) -> SpoolIndex {
        GroupIndex(0).spool_at(position)
    }

    fn own(store: &TapeStore<MemoryStore>, spool: SpoolIndex, row: SpoolState) {
        store.put_spool_states(&[(spool, row)]).expect("put spool row");
    }

    /// The entry a stored spool's missing_list holds for a track
    fn entry_of(
        store: &TapeStore<MemoryStore>,
        spool: SpoolIndex,
        track: Address,
    ) -> Option<MissingTrack> {
        store.get_missing_track(spool, track).expect("read")
    }

    /// Apply a slot's events on a tapenet node.
    fn apply(
        store: &TapeStore<MemoryStore>,
        slot: SlotNumber,
        block_time: Option<i64>,
        events: &[ReplayableEvent],
    ) -> Result<(), NodeError> {
        apply_slot(
            store,
            slot,
            block_time,
            events,
            ApplyParams::for_profile(TAPENET_PROFILE),
            DeletePolicy::NextEpoch,
        )
    }

    /// Copy every row into a fresh store, the way a restart finds what it left behind
    fn reopen(store: &TapeStore<MemoryStore>) -> TapeStore<MemoryStore> {
        let fresh = test_store();

        for column in ALL_COLUMN_FAMILIES {
            let rows = store.inner().inner().iter(column).expect("iter column");
            for (key, value) in rows {
                fresh
                    .inner()
                    .inner()
                    .put(column, &key, &value)
                    .expect("put row");
            }
        }

        fresh
    }

    fn make_blob_track(tape: Address, track_number: TrackNumber, epoch: EpochNumber) -> ReplayableEvent {
        let blob = BlobEncoding {
            size: StorageUnits::mb(2),
            commitment: Hash::new_unique(),
            stripe_size: StorageUnits::from_bytes(128),
            stripe_count: StripeCount(3),
            leaves: [Hash::default(); MAX_GROUP_SIZE],
        };

        ReplayableEvent::Track(ReplayTrack {
            state: CompressedTrack {
                tape,
                tape_number: TapeNumber(1),
                key_hash: Hash::new_unique(),
                track_number,
                key_kind: KeyKind::Value as u8,
                value_kind: ValueKind::Coded as u8,
                state: TrackState::Registered as u8,
                flags: TrackFlags::NONE as u8,
                reserved: [0; 4],
                size: blob.size,
                group: VirtualGroup::from(4),
                value_hash: blob.get_hash(),
            },
            epoch,
            blob: Some(blob),
            object: None,
        })
    }

    fn make_raw_track(tape: Address, track_number: TrackNumber, epoch: EpochNumber) -> ReplayableEvent {
        ReplayableEvent::Track(ReplayTrack {
            state: CompressedTrack {
                tape,
                tape_number: TapeNumber(1),
                key_hash: Hash::new_unique(),
                track_number,
                key_kind: KeyKind::Value as u8,
                value_kind: ValueKind::Inline as u8,
                state: TrackState::Certified as u8,
                flags: TrackFlags::NONE as u8,
                reserved: [0; 4],
                size: StorageUnits::from_bytes(4 * 1024),
                group: VirtualGroup::from(5),
                value_hash: Hash::new_unique(),
            },
            epoch,
            blob: None,
            object: None,
        })
    }

    fn track_address(event: &ReplayableEvent) -> Address {
        match event {
            ReplayableEvent::Track(replay) => replay.state.address(),
            _ => panic!("expected track event"),
        }
    }

    /// The same content written again at another track number
    fn written_again(event: &ReplayableEvent, track_number: TrackNumber) -> ReplayableEvent {
        match event {
            ReplayableEvent::Track(replay) => {
                let mut copy = replay.clone();
                copy.state.track_number = track_number;
                ReplayableEvent::Track(copy)
            }
            _ => panic!("expected track event"),
        }
    }

    fn delete(track: Address) -> ReplayableEvent {
        ReplayableEvent::DeleteTrack {
            track,
            epoch: EpochNumber(8),
        }
    }

    fn stage_certify(
        store: &TapeStore<MemoryStore>,
        track: Address,
        tape: Address,
        group: VirtualGroup,
        slot: SlotNumber,
    ) {
        store
            .put_tape(
                tape,
                TapeInfo {
                    id: TapeNumber(1),
                    flags: TapeFlags::NONE,
                    end_epoch: EpochNumber(100),
                    next_track_number: TrackNumber(1),
                    tree_start: TrackNumber(0),
                    authority: Address::default(),
                    delegate: Address::default(),
                    rewind_count: 0,
                    encryption_index: 0,
                },
            )
            .expect("put tape");
        store
            .put_track(track, track_info(tape, TrackNumber(0), group))
            .expect("put track");
        store
            .put_object_info(
                track,
                ObjectInfo::Valid {
                    track_address: track,
                    registered_epoch: EpochNumber(3),
                    certified_epoch: None,
                    slot,
                },
            )
            .expect("put object info");
    }

    fn track_info(tape: Address, track_number: TrackNumber, group: VirtualGroup) -> CompressedTrack {
        CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            key_hash: Hash::new_unique(),
            track_number,
            key_kind: KeyKind::Value as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Registered as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(1024),
            group,
            value_hash: Hash::new_unique(),
        }
    }

    #[test]
    fn writes_state() {
        let store = test_store();
        let slot = SlotNumber(55);
        let tape = Address::new_unique();
        let authority = Address::new_unique();
        let track_number = TrackNumber(9);
        let track_event = make_blob_track(tape, track_number, EpochNumber(6));
        let track = track_address(&track_event);

        let events = vec![
            ReplayableEvent::ReserveTape {
                tape,
                id: TapeNumber(1),
                flags: 0,
                authority,
                capacity: StorageUnits::mb(10),
                active_epoch: EpochNumber(6),
                expiry_epoch: EpochNumber(12),
                cost: TAPE(0),
                burned: TAPE(0),
                scheduled: TAPE(0),
            },
            track_event,
        ];

        apply(&store, slot, None, &events).unwrap();
        set_certified(&store, track, EpochNumber(8), TAPENET_PROFILE).unwrap();

        assert_eq!(
            store.get_tape(tape).unwrap(),
            Some(TapeInfo {
                id: TapeNumber(1),
                flags: 0,
                end_epoch: EpochNumber(12),
                next_track_number: TrackNumber(10),
                tree_start: TrackNumber(0),
                authority,
                delegate: Address::default(),
                rewind_count: 0,
                encryption_index: 0,
            })
        );

        let track_info = store.get_track(track).unwrap().unwrap();
        assert_eq!(track_info.tape, tape);
        assert_eq!(track_info.track_number, track_number);
        assert_eq!(track_info.value_kind, ValueKind::Coded as u8);
        assert_eq!(track_info.state, TrackState::Certified as u8);
        assert_eq!(track_info.size, StorageUnits::mb(2));
        assert_eq!(track_info.group, VirtualGroup::from(4));
        match &events[1] {
            ReplayableEvent::Track(replay) => {
                assert_eq!(
                    store.get_track_data(track).unwrap(),
                    Some(BlobData::Coded(replay.blob.unwrap())),
                );
            }
            _ => panic!("expected track event"),
        }

        assert_eq!(
            store.get_object_info(track).unwrap(),
            Some(ObjectInfo::Valid {
                track_address: track,
                registered_epoch: EpochNumber(6),
                certified_epoch: Some(EpochNumber(8)),
                slot,
            })
        );
    }

    // named writes materialize into the object listing index
    #[test]
    fn materializes_listing() {
        let store = test_store();
        let slot = SlotNumber(57);
        let block_time = Some(1_700_000_057);
        let tape = Address::new_unique();
        let track_number = TrackNumber(11);
        let name = b"photos/cat.jpg".to_vec();

        let mut track_event = make_blob_track(tape, track_number, EpochNumber(7));
        let blob = match &mut track_event {
            ReplayableEvent::Track(replay) => {
                // Listing hides what a GET would 404 on, so a named object only
                // appears once its track is certified.
                replay.state.state = TrackState::Certified as u8;
                replay.state.key_kind = KeyKind::Name as u8;
                replay.state.key_hash = hash(&name);
                replay.object = Some(ReplayTrackObject {
                    name: name.clone(),
                    content_type: ContentType::ImageJpeg,
                    logical_size: StorageUnits::mb(2),
                });
                replay.blob.expect("blob metadata")
            }
            _ => panic!("expected track event"),
        };
        let track = track_address(&track_event);

        let events = vec![
            ReplayableEvent::ReserveTape {
                tape,
                id: TapeNumber(1),
                flags: 0,
                authority: Address::new_unique(),
                capacity: StorageUnits::mb(10),
                active_epoch: EpochNumber(7),
                expiry_epoch: EpochNumber(12),
                cost: TAPE(0),
                burned: TAPE(0),
                scheduled: TAPE(0),
            },
            track_event,
        ];

        apply(&store, slot, block_time, &events).unwrap();

        let page = store
            .list_objects(tape, b"photos/", None, None, 100)
            .unwrap();
        assert_eq!(page.objects.len(), 1);
        assert_eq!(page.objects[0].0, name);
        assert_eq!(page.objects[0].1.size, blob.size);
        assert_eq!(page.objects[0].1.etag, blob.commitment);
        assert_eq!(page.objects[0].1.block_time, block_time);
        assert_eq!(page.objects[0].1.slot, slot);
        assert_eq!(page.objects[0].1.data_tape, tape);
        assert_eq!(page.objects[0].1.track_number, track_number);
        assert_eq!(page.objects[0].1.track, track);
        assert_eq!(page.objects[0].1.value_kind, ValueKind::Coded as u64);
        assert_eq!(page.objects[0].1.content_type, ContentType::ImageJpeg);

        let metadata = store.get_object_metadata(track).unwrap().unwrap();
        assert_eq!(metadata.name, b"photos/cat.jpg".to_vec());
        assert_eq!(metadata.content_type, ContentType::ImageJpeg);

        apply(
            &store,
            SlotNumber(58),
            None,
            &[ReplayableEvent::DeleteTrack {
                track,
                epoch: EpochNumber(8),
            }],
        )
        .unwrap();

        assert!(store.get_object_entry(tape, b"photos/cat.jpg").unwrap().is_none());
        // The name's reverse lookup stays for the cleanup that removes the track.
        assert!(store.get_object_metadata(track).unwrap().is_some());
    }

    // a `Chunk` or `Value` leaf stores its track, with no name index row and no per-track name row
    #[test]
    fn unnamed_unlisted() {
        let store = test_store();
        let tape = Address::new_unique();
        let name = b"photos/cat.jpg".to_vec();

        for (number, key_kind) in [(11, KeyKind::Chunk), (12, KeyKind::Value)] {
            let mut track_event = make_raw_track(tape, TrackNumber(number), EpochNumber(7));
            if let ReplayableEvent::Track(replay) = &mut track_event {
                replay.state.key_kind = key_kind as u8;
                replay.state.key_hash = hash(&name);
                replay.object = Some(ReplayTrackObject {
                    name: name.clone(),
                    content_type: ContentType::ImageJpeg,
                    logical_size: StorageUnits::mb(2),
                });
            }
            let track = track_address(&track_event);

            apply(&store, SlotNumber(57), None, &[track_event]).unwrap();

            assert!(store.get_track(track).unwrap().is_some());
            assert!(store.get_object_info(track).unwrap().is_some());
            assert!(store.get_object_entry(tape, &name).unwrap().is_none());
            assert!(store.get_object_metadata(track).unwrap().is_none());
        }
    }

    #[test]
    fn writes_raw_state() {
        let store = test_store();
        let slot = SlotNumber(56);
        let tape = Address::new_unique();
        let track_number = TrackNumber(10);
        let track_event = make_raw_track(tape, track_number, EpochNumber(7));
        let track = track_address(&track_event);

        apply(&store, slot, None, &[track_event]).unwrap();

        let track_info = store.get_track(track).unwrap().unwrap();
        assert_eq!(track_info.tape, tape);
        assert_eq!(track_info.track_number, track_number);
        assert_eq!(track_info.value_kind, ValueKind::Inline as u8);
        assert_eq!(track_info.state, TrackState::Certified as u8);
        assert_eq!(track_info.size, StorageUnits::from_bytes(4 * 1024));

        assert_eq!(
            store.get_object_info(track).unwrap(),
            Some(ObjectInfo::Valid {
                track_address: track,
                registered_epoch: EpochNumber(7),
                certified_epoch: Some(EpochNumber(7)),
                slot,
            })
        );
    }

    // the same content written twice is two tracks, each stored and deleted on its own
    #[test]
    fn same_content_twice() {
        let store = test_store();
        let tape = Address::new_unique();
        let written = make_raw_track(tape, TrackNumber(3), EpochNumber(7));
        let again = written_again(&written, TrackNumber(7));
        let (first, second) = (track_address(&written), track_address(&again));
        assert_ne!(first, second);

        apply(&store, SlotNumber(50), None, &[written.clone(), again]).unwrap();

        assert!(store.get_object_info(first).unwrap().is_some());
        assert!(store.get_object_info(second).unwrap().is_some());

        apply(&store, SlotNumber(51), None, &[delete(second)]).unwrap();

        assert!(is_deleted(&store, second));
        assert!(!is_deleted(&store, first));

        apply(&store, SlotNumber(52), None, &[delete(first)]).unwrap();

        assert!(is_deleted(&store, first));

        // The same content written after the deletes gets an address of its own.
        let later = written_again(&written, TrackNumber(9));
        let third = track_address(&later);
        apply(&store, SlotNumber(53), None, &[later]).unwrap();

        assert_ne!(third, first);
        assert!(!is_deleted(&store, third));
        assert!(is_deleted(&store, first));
    }

    fn is_deleted(store: &TapeStore<MemoryStore>, track: Address) -> bool {
        matches!(
            store.get_object_info(track).unwrap(),
            Some(ObjectInfo::Deleted { .. })
        )
    }

    // a track an earlier epoch certified is flagged and kept whole
    #[test]
    fn delete_flags_counted_track() {
        let store = test_store();
        let tape = Address::new_unique();
        let written = make_blob_track(tape, TrackNumber(2), EpochNumber(6));
        let track = track_address(&written);

        apply(&store, SlotNumber(40), None, &[reserve(tape, TAPE_NUMBER, LIVE_UNTIL), written])
            .unwrap();
        set_certified(&store, track, EpochNumber(7), TAPENET_PROFILE).unwrap();
        apply(&store, SlotNumber(60), None, &[delete(track)]).unwrap();

        assert_eq!(
            store.get_object_info(track).unwrap(),
            Some(ObjectInfo::Deleted {
                kind: None,
                track_address: track,
                registered_epoch: EpochNumber(6),
                certified_epoch: EpochNumber(7),
                deleted_epoch: EpochNumber(8),
            })
        );
        assert!(store.get_track(track).unwrap().is_some());
        assert!(store.get_track_data(track).unwrap().is_some());
    }

    // a track written or certified in the delete's own epoch goes at once
    #[test]
    fn delete_removes_uncounted_track() {
        let store = test_store();
        let tape = Address::new_unique();
        let written = make_raw_track(tape, TrackNumber(2), EpochNumber(8));
        let track = track_address(&written);

        apply(&store, SlotNumber(40), None, &[written]).unwrap();
        apply(&store, SlotNumber(41), None, &[delete(track)]).unwrap();

        assert!(store.get_track(track).unwrap().is_none());
        assert!(store.get_object_info(track).unwrap().is_none());
    }

    // a delete applied twice, as after a crash, leaves the flag as it was
    #[test]
    fn delete_twice() {
        let store = test_store();
        let tape = Address::new_unique();
        let written = make_raw_track(tape, TrackNumber(2), EpochNumber(7));
        let track = track_address(&written);

        apply(&store, SlotNumber(40), None, &[written]).unwrap();
        apply(&store, SlotNumber(41), None, &[delete(track)]).unwrap();
        let flagged = store.get_object_info(track).unwrap();

        apply(&store, SlotNumber(41), None, &[delete(track)]).unwrap();

        assert!(is_deleted(&store, track));
        assert_eq!(store.get_object_info(track).unwrap(), flagged);
        assert!(store.get_track(track).unwrap().is_some());
    }

    // a store that builds no assignment removes a counted track at once
    #[test]
    fn delete_at_once() {
        let store = test_store();
        let tape = Address::new_unique();
        let written = make_raw_track(tape, TrackNumber(2), EpochNumber(7));
        let track = track_address(&written);

        apply(&store, SlotNumber(40), None, &[written]).unwrap();
        apply_slot(
            &store,
            SlotNumber(41),
            None,
            &[delete(track)],
            ApplyParams::for_profile(TAPENET_PROFILE),
            DeletePolicy::AtOnce,
        )
        .unwrap();

        assert!(store.get_track(track).unwrap().is_none());
        assert!(store.get_object_info(track).unwrap().is_none());
    }

    // a removed blacklist entry keeps its system kind under the flag
    #[test]
    fn delete_flags_blacklist_entry() {
        let store = test_store();
        let tape = Address::new_unique();
        store
            .put_tape(
                tape,
                TapeInfo {
                    id: blacklist_tape_number(NodeId(3)),
                    flags: TapeFlags::SYSTEM,
                    end_epoch: EpochNumber(u64::MAX),
                    next_track_number: TrackNumber(0),
                    tree_start: TrackNumber(0),
                    authority: Address::default(),
                    delegate: Address::default(),
                    rewind_count: 0,
                    encryption_index: 0,
                },
            )
            .unwrap();
        let written = make_raw_track(tape, TrackNumber(0), EpochNumber(7));
        let track = track_address(&written);

        apply(&store, SlotNumber(40), None, &[written]).unwrap();
        apply(&store, SlotNumber(41), None, &[delete(track)]).unwrap();

        assert_eq!(
            store.get_object_info(track).unwrap(),
            Some(ObjectInfo::Deleted {
                kind: Some(SystemObjectKind::Blacklist),
                track_address: track,
                registered_epoch: EpochNumber(7),
                certified_epoch: EpochNumber(7),
                deleted_epoch: EpochNumber(8),
            })
        );
    }

    #[test]
    fn deletes_track() {
        let store = test_store();
        let slot = SlotNumber(21);
        let track = Address::new_unique();
        let tape = Address::new_unique();
        let group = VirtualGroup::from(11);

        store.put_track(track, track_info(tape, TrackNumber(0), group)).unwrap();
        store
            .put_object_info(
                track,
                ObjectInfo::Valid {
                    track_address: track,
                    registered_epoch: EpochNumber(3),
                    certified_epoch: None,
                    slot,
                },
            )
            .unwrap();
        for slice_index in 0..WIDTH {
            store
                .put_slice(group.spool_at(slice_index), track, vec![slice_index as u8])
                .unwrap();
        }

        apply(
            &store,
            slot,
            None,
            &[ReplayableEvent::DeleteTrack {
                track,
                epoch: EpochNumber(4),
            }],
        )
        .unwrap();

        assert!(store.get_track(track).unwrap().is_none());
        assert!(store.get_object_info(track).unwrap().is_none());
        // The slices outlive the deletion: the gc's sweep deletes them.
        for slice_index in 0..WIDTH {
            assert!(
                store
                    .get_slice(group.spool_at(slice_index), track)
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[test]
    fn invalidates_track() {
        let store = test_store();
        let slot = SlotNumber(34);
        let track = Address::new_unique();
        let tape = Address::new_unique();
        let group = VirtualGroup::from(23);

        store.put_track(track, track_info(tape, TrackNumber(0), group)).unwrap();
        store
            .put_object_info(
                track,
                ObjectInfo::Valid {
                    track_address: track,
                    registered_epoch: EpochNumber(3),
                    certified_epoch: None,
                    slot,
                },
            )
            .unwrap();
        for slice_index in 0..WIDTH {
            store
                .put_slice(group.spool_at(slice_index), track, vec![0xAB; 8])
                .unwrap();
        }

        apply(
            &store,
            SlotNumber(55),
            None,
            &[ReplayableEvent::InvalidateTrack {
                track,
                epoch: EpochNumber(8),
            }],
        )
        .unwrap();

        assert!(store.get_track(track).unwrap().is_some());
        assert_eq!(
            store.get_object_info(track).unwrap(),
            Some(ObjectInfo::Invalid {
                epoch: EpochNumber(8),
                slot: SlotNumber(55),
                counted: None,
            })
        );
        // The slices outlive the deletion: the gc's sweep deletes them.
        for slice_index in 0..WIDTH {
            assert!(
                store
                    .get_slice(group.spool_at(slice_index), track)
                    .unwrap()
                    .is_some()
            );
        }
    }

    // extend updates the expiry while keeping id, flags and track cursor
    fn invalidate(track: Address) -> ReplayableEvent {
        ReplayableEvent::InvalidateTrack {
            track,
            epoch: EpochNumber(8),
        }
    }

    /// A coded track written in epoch 6 and certified in epoch 7, which the
    /// round of epoch 8 counts
    fn counted_track(store: &TapeStore<MemoryStore>) -> Address {
        let tape = Address::new_unique();
        let written = make_blob_track(tape, TrackNumber(2), EpochNumber(6));
        let track = track_address(&written);

        apply(store, SlotNumber(40), None, &[reserve(tape, TAPE_NUMBER, LIVE_UNTIL), written])
            .unwrap();
        set_certified(store, track, EpochNumber(7), TAPENET_PROFILE).unwrap();

        track
    }

    fn kept_by(track: Address) -> CountedTrack {
        CountedTrack {
            track_address: track,
            registered_epoch: EpochNumber(6),
            certified_epoch: EpochNumber(7),
        }
    }

    // a track an earlier epoch certified is marked invalid and keeps its data and what it counts by
    #[test]
    fn invalidate_keeps_counted_track() {
        let store = test_store();
        let track = counted_track(&store);

        apply(&store, SlotNumber(60), None, &[invalidate(track)]).unwrap();

        assert_eq!(
            store.get_object_info(track).unwrap(),
            Some(ObjectInfo::Invalid {
                epoch: EpochNumber(8),
                slot: SlotNumber(60),
                counted: Some(kept_by(track)),
            })
        );
        assert!(store.get_track(track).unwrap().is_some_and(|row| row.is_invalidated()));
        assert!(store.get_track_data(track).unwrap().is_some());
    }

    // an invalidate applied twice, as after a crash, leaves the record as it was
    #[test]
    fn invalidate_twice() {
        let store = test_store();
        let track = counted_track(&store);
        apply(&store, SlotNumber(60), None, &[invalidate(track)]).unwrap();
        let recorded = store.get_object_info(track).unwrap();

        apply(&store, SlotNumber(60), None, &[invalidate(track)]).unwrap();

        assert_eq!(store.get_object_info(track).unwrap(), recorded);
        assert!(store.get_track_data(track).unwrap().is_some());
    }

    // a delete in the invalidate's own epoch keeps the track counted, as any delete of it would
    #[test]
    fn invalidate_then_delete() {
        let store = test_store();
        let track = counted_track(&store);

        apply(&store, SlotNumber(60), None, &[invalidate(track)]).unwrap();
        apply(&store, SlotNumber(61), None, &[delete(track)]).unwrap();

        assert_eq!(
            store.get_object_info(track).unwrap(),
            Some(ObjectInfo::Deleted {
                kind: None,
                track_address: track,
                registered_epoch: EpochNumber(6),
                certified_epoch: EpochNumber(7),
                deleted_epoch: EpochNumber(8),
            })
        );
        assert!(store.get_track(track).unwrap().is_some());
        assert!(store.get_track_data(track).unwrap().is_some());
    }

    // a delete in a later epoch finds a track no round counts any more, and it goes at once
    #[test]
    fn invalidate_then_delete_later() {
        let store = test_store();
        let track = counted_track(&store);
        apply(&store, SlotNumber(60), None, &[invalidate(track)]).unwrap();

        let later = ReplayableEvent::DeleteTrack { track, epoch: EpochNumber(9) };
        apply(&store, SlotNumber(90), None, &[later]).unwrap();

        assert!(store.get_track(track).unwrap().is_none());
        assert!(store.get_object_info(track).unwrap().is_none());
    }

    // a store that builds no assignment keeps nothing of an invalidated track's data
    #[test]
    fn invalidate_at_once() {
        let store = test_store();
        let track = counted_track(&store);

        apply_slot(
            &store,
            SlotNumber(60),
            None,
            &[invalidate(track)],
            ApplyParams::for_profile(TAPENET_PROFILE),
            DeletePolicy::AtOnce,
        )
        .unwrap();

        assert_eq!(
            store.get_object_info(track).unwrap(),
            Some(ObjectInfo::Invalid {
                epoch: EpochNumber(8),
                slot: SlotNumber(60),
                counted: None,
            })
        );
        assert!(store.get_track_data(track).unwrap().is_none());
    }

    #[test]
    fn extends_tape() {
        let store = test_store();
        let tape = Address::new_unique();
        let authority = Address::new_unique();

        let events = vec![
            ReplayableEvent::ReserveTape {
                tape,
                id: TapeNumber(3),
                flags: 0,
                authority,
                capacity: StorageUnits::mb(10),
                active_epoch: EpochNumber(6),
                expiry_epoch: EpochNumber(12),
                cost: TAPE(0),
                burned: TAPE(0),
                scheduled: TAPE(0),
            },
            make_blob_track(tape, TrackNumber(4), EpochNumber(6)),
            ReplayableEvent::ExtendTape {
                tape,
                capacity: StorageUnits::mb(20),
                expiry_epoch: EpochNumber(30),
                cost: TAPE(0),
                burned: TAPE(0),
                scheduled: TAPE(0),
            },
        ];

        apply(&store, SlotNumber(60), None, &events).expect("apply events");

        assert_eq!(
            store.get_tape(tape).expect("get tape"),
            Some(TapeInfo {
                id: TapeNumber(3),
                flags: 0,
                end_epoch: EpochNumber(30),
                next_track_number: TrackNumber(5),
                tree_start: TrackNumber(0),
                authority,
                delegate: Address::default(),
                rewind_count: 0,
                encryption_index: 0,
            })
        );
    }

    // extend for a tape this node never stored is skipped without error
    #[test]
    fn extend_unknown_tape() {
        let store = test_store();
        let tape = Address::new_unique();

        let result = apply(
            &store,
            SlotNumber(61),
            None,
            &[ReplayableEvent::ExtendTape {
                tape,
                capacity: StorageUnits::mb(10),
                expiry_epoch: EpochNumber(30),
                cost: TAPE(0),
                burned: TAPE(0),
                scheduled: TAPE(0),
            }],
        );

        assert!(result.is_ok());
        assert!(store.get_tape(tape).expect("get tape").is_none());
    }

    // a certify with the slice missing adds an upload missing track, never
    // tried, apart from the handover ones
    #[test]
    fn certify_adds_entry() {
        let store = test_store();
        let slot = SlotNumber(10);
        let track = Address::new_unique();
        let tape = Address::new_unique();
        let group = VirtualGroup::from(7);
        let spool_id = group.spool_at(0);

        own(&store, spool_id, SpoolState::new_scanning());
        stage_certify(&store, track, tape, group, slot);

        set_certified(&store, track, EpochNumber(4), TAPENET_PROFILE).expect("certify");

        let entry = entry_of(&store, spool_id, track).expect("an entry");
        assert_eq!(entry.origin, TrackOrigin::Upload);
        assert!(entry.last_attempt.is_none());
        assert!(store.has_missing_track(spool_id, track).expect("has entry"));
        assert!(entry_of(&store, group.spool_at(1), track).is_none());
    }

    // an entry filling added stays as it is
    #[test]
    fn hook_keeps_entry() {
        let store = test_store();
        let slot = SlotNumber(10);
        let track = Address::new_unique();
        let tape = Address::new_unique();
        let group = VirtualGroup::from(7);
        let spool_id = group.spool_at(0);

        own(&store, spool_id, SpoolState::new_scanning());
        stage_certify(&store, track, tape, group, slot);
        let handover = MissingTrack::new_handover(spool_id, track, WallTime(1));
        store.put_missing_track(&handover).expect("put entry");

        set_certified(&store, track, EpochNumber(4), TAPENET_PROFILE).expect("certify");

        let page = store.get_missing_tracks(live_spool(0), fold(), None, 10).expect("page");
        assert_eq!(page, vec![handover]);
    }

    // an entry added at certify outlives the process that added it
    #[test]
    fn entry_survives_restart() {
        let store = test_store();
        let slot = SlotNumber(10);
        let track = Address::new_unique();
        let tape = Address::new_unique();
        let group = VirtualGroup::from(7);
        let spool_id = group.spool_at(0);

        own(&store, spool_id, SpoolState::new_scanning());
        stage_certify(&store, track, tape, group, slot);

        set_certified(&store, track, EpochNumber(4), TAPENET_PROFILE).expect("certify");

        let restarted = reopen(&store);
        assert!(restarted.has_missing_track(spool_id, track).expect("has entry"));
    }

    // a certify for a track this node already holds whole adds nothing
    #[test]
    fn certify_noop_when_slice_present() {
        let store = test_store();
        let slot = SlotNumber(10);
        let track = Address::new_unique();
        let tape = Address::new_unique();
        let group = VirtualGroup::from(7);
        let spool_id = group.spool_at(0);

        own(&store, spool_id, SpoolState::new_scanning());
        stage_certify(&store, track, tape, group, slot);
        store
            .put_track_data(track, BlobData::Coded(BlobEncoding::zeroed()))
            .expect("put track data");
        store
            .put_slice(spool_id, track, vec![0xAB; 64])
            .expect("put slice");

        set_certified(&store, track, EpochNumber(4), TAPENET_PROFILE).expect("certify");

        assert!(!store.has_missing_track(spool_id, track).expect("has entry"));
    }

    // a certify adds nothing on a spool this node lost, or holds no row for
    #[test]
    fn certify_noop_when_not_owner() {
        let store = test_store();
        let slot = SlotNumber(10);
        let track = Address::new_unique();
        let tape = Address::new_unique();
        let group = VirtualGroup::from(7);
        let lost = SpoolState { lost_at: EpochNumber(4), ..SpoolState::new_scanning() };
        own(&store, group.spool_at(0), lost);

        stage_certify(&store, track, tape, group, slot);

        set_certified(&store, track, EpochNumber(4), TAPENET_PROFILE).expect("certify");

        for slice in 0..WIDTH {
            let spool = group.spool_at(slice);
            assert!(!store.has_missing_track(spool, track).expect("has entry"));
        }
    }

    /// The number of the tape the test tracks are written to
    const TAPE_NUMBER: TapeNumber = TapeNumber(1);
    const NEXT_TAPE_NUMBER: TapeNumber = TapeNumber(2);
    /// The epoch the tape events land in
    const EPOCH: EpochNumber = EpochNumber(5);
    const LIVE_UNTIL: EpochNumber = EpochNumber(9);

    fn reserve(tape: Address, id: TapeNumber, expiry_epoch: EpochNumber) -> ReplayableEvent {
        ReplayableEvent::ReserveTape {
            tape,
            id,
            flags: TapeFlags::NONE,
            authority: Address::default(),
            capacity: StorageUnits::mb(10),
            active_epoch: EpochNumber(1),
            expiry_epoch,
            cost: TAPE(0),
            burned: TAPE(0),
            scheduled: TAPE(0),
        }
    }

    fn rewind(tape: Address, epoch: EpochNumber, tree_start: u64) -> ReplayableEvent {
        ReplayableEvent::RewindTape {
            tape,
            id: TAPE_NUMBER,
            epoch,
            tree_start: TrackNumber(tree_start),
            rewind_count: tree_start,
        }
    }

    /// The same track event on another tape number
    fn on_tape_number(event: &ReplayableEvent, tape_number: TapeNumber) -> ReplayableEvent {
        match event {
            ReplayableEvent::Track(replay) => {
                let mut copy = replay.clone();
                copy.state.tape_number = tape_number;
                ReplayableEvent::Track(copy)
            }
            _ => panic!("expected track event"),
        }
    }

    /// A reserved tape holding one track per number given, with their addresses
    fn tape_with_tracks(
        store: &TapeStore<MemoryStore>,
        expiry_epoch: EpochNumber,
        numbers: &[u64],
    ) -> (Address, Vec<Address>) {
        let tape = Address::new_unique();
        let mut events = vec![reserve(tape, TAPE_NUMBER, expiry_epoch)];
        let mut tracks = Vec::new();
        for number in numbers {
            let written = make_raw_track(tape, TrackNumber(*number), EpochNumber(4));
            tracks.push(track_address(&written));
            events.push(written);
        }
        apply(store, SlotNumber(1), None, &events).expect("apply slot");

        (tape, tracks)
    }

    fn has_left(store: &TapeStore<MemoryStore>, track: Address) -> bool {
        let info = store.get_track(track).expect("get track").expect("track row");
        let tape = store.get_tape(info.tape).expect("get tape");
        track_has_left(tape.as_ref(), &info)
    }

    fn removal(store: &TapeStore<MemoryStore>, tape: Address, epoch: EpochNumber) -> Option<TrackNumber> {
        store.get_removal(tape, TAPE_NUMBER, epoch).expect("get removal")
    }

    // a close deletes the tape's row and no track. The tracks read as having
    // left, and the epoch's entry covers them.
    #[test]
    fn close_tape() {
        let store = test_store();
        let (tape, tracks) = tape_with_tracks(&store, LIVE_UNTIL, &[0, 1]);
        assert!(!has_left(&store, tracks[0]));

        let close = ReplayableEvent::CloseTape { tape, id: TAPE_NUMBER, epoch: EPOCH };
        apply(&store, SlotNumber(2), None, &[close]).expect("apply slot");

        assert!(store.get_tape(tape).expect("get tape").is_none());
        for track in tracks {
            assert!(has_left(&store, track));
            assert!(store.get_object_info(track).expect("get info").is_some_and(|info| info.is_live()));
        }
        assert_eq!(removal(&store, tape, EPOCH), Some(TrackNumber(0)));
    }

    // closing an expired tape records nothing, since its tracks were out of
    // the round already. A store with no round to wait for records nothing either.
    #[test]
    fn close_without_entry() {
        let store = test_store();
        let (expired, _) = tape_with_tracks(&store, EPOCH, &[0]);
        let (live, _) = tape_with_tracks(&store, LIVE_UNTIL, &[0]);

        let close = |tape| ReplayableEvent::CloseTape { tape, id: TAPE_NUMBER, epoch: EPOCH };
        apply(&store, SlotNumber(2), None, &[close(expired)]).expect("apply slot");
        apply_slot(
            &store,
            SlotNumber(2),
            None,
            &[close(live)],
            ApplyParams::for_profile(TAPENET_PROFILE),
            DeletePolicy::AtOnce,
        )
        .expect("apply slot");

        for tape in [expired, live] {
            assert!(store.get_tape(tape).expect("get tape").is_none());
            assert_eq!(removal(&store, tape, EPOCH), None);
        }
    }

    // a rewind keeps the row, moves the tree's start to the counter, advances
    // rewind_count, and resets encryption_index to 0. The entry holds the start the
    // tape had before its first removal in the epoch.
    #[test]
    fn rewind_tape() {
        let store = test_store();
        let (tape, tracks) = tape_with_tracks(&store, LIVE_UNTIL, &[0, 1]);

        apply(
            &store,
            SlotNumber(1),
            None,
            &[ReplayableEvent::TapeKeyRotated { tape, encryption_index: 3 }],
        )
        .expect("rotate key");
        assert_eq!(store.get_tape(tape).unwrap().unwrap().encryption_index, 3);

        apply(&store, SlotNumber(2), None, &[rewind(tape, EPOCH, 2)]).expect("apply slot");

        let row = store.get_tape(tape).expect("get tape").expect("tape row");
        assert_eq!(row.tree_start, TrackNumber(2));
        assert_eq!(row.next_track_number, TrackNumber(2));
        assert_eq!(row.rewind_count, 2);
        assert_eq!(row.encryption_index, 0);
        assert_eq!(row.end_epoch, LIVE_UNTIL);
        assert!(tracks.iter().all(|track| has_left(&store, *track)));
        assert_eq!(removal(&store, tape, EPOCH), Some(TrackNumber(0)));

        // A track written after the rewind is on the tape, and a second rewind
        // in the epoch keeps the first entry.
        let written = make_raw_track(tape, TrackNumber(2), EPOCH);
        let third = track_address(&written);
        apply(&store, SlotNumber(3), None, &[written]).expect("apply slot");
        assert!(!has_left(&store, third));

        apply(&store, SlotNumber(4), None, &[rewind(tape, EPOCH, 3)]).expect("apply slot");
        assert!(has_left(&store, third));
        assert_eq!(removal(&store, tape, EPOCH), Some(TrackNumber(0)));

        // A rewind in a later epoch records the start the tape had by then, so
        // the tracks from before it are not counted as that epoch's.
        let later = EPOCH.next();
        apply(&store, SlotNumber(5), None, &[make_raw_track(tape, TrackNumber(3), EPOCH)])
            .expect("apply slot");
        apply(&store, SlotNumber(6), None, &[rewind(tape, later, 4)]).expect("apply slot");
        assert_eq!(removal(&store, tape, later), Some(TrackNumber(3)));
    }

    // a rewind applied twice, as after a restart, leaves the entry it wrote first
    #[test]
    fn rewind_applied_twice() {
        let store = test_store();
        let (tape, _) = tape_with_tracks(&store, LIVE_UNTIL, &[0, 1]);

        apply(&store, SlotNumber(2), None, &[rewind(tape, EPOCH, 2)]).expect("apply slot");
        let row = store.get_tape(tape).expect("get tape");
        apply(&store, SlotNumber(2), None, &[rewind(tape, EPOCH, 2)]).expect("apply slot");

        assert_eq!(store.get_tape(tape).expect("get tape"), row);
        assert_eq!(removal(&store, tape, EPOCH), Some(TrackNumber(0)));
    }

    // a tape closed and reserved again in one block: the address holds the new
    // tape, the old tape's tracks have left under their own entry, and the
    // block applied again changes nothing
    #[test]
    fn reserve_again() {
        let store = test_store();
        let (tape, tracks) = tape_with_tracks(&store, LIVE_UNTIL, &[0]);
        let written = on_tape_number(&make_raw_track(tape, TrackNumber(0), EPOCH), NEXT_TAPE_NUMBER);
        let new_track = track_address(&written);
        let block = [
            ReplayableEvent::CloseTape { tape, id: TAPE_NUMBER, epoch: EPOCH },
            reserve(tape, NEXT_TAPE_NUMBER, LIVE_UNTIL),
            written,
        ];

        for _ in 0..2 {
            apply(&store, SlotNumber(2), None, &block).expect("apply slot");

            let row = store.get_tape(tape).expect("get tape").expect("tape row");
            assert_eq!(row.id, NEXT_TAPE_NUMBER);
            assert!(has_left(&store, tracks[0]));
            assert!(!has_left(&store, new_track));
            assert_eq!(removal(&store, tape, EPOCH), Some(TrackNumber(0)));
            assert_eq!(store.get_removal(tape, NEXT_TAPE_NUMBER, EPOCH).expect("get removal"), None);
        }
    }

    // a renew brings an expired tape back under its row, with a new expiry and
    // tree start, and records nothing for the tracks it had
    #[test]
    fn renew_tape() {
        let store = test_store();
        let (tape, tracks) = tape_with_tracks(&store, EPOCH, &[0]);
        let delegate = Address::new_unique();
        let set_delegate = ReplayableEvent::SetTapeDelegate { tape, delegate };
        let rotate = ReplayableEvent::TapeKeyRotated { tape, encryption_index: 4 };
        let renew = ReplayableEvent::RenewTape {
            tape,
            id: TAPE_NUMBER,
            capacity: StorageUnits::mb(20),
            active_epoch: EPOCH,
            expiry_epoch: LIVE_UNTIL,
            cost: TAPE(0),
            burned: TAPE(0),
            scheduled: TAPE(0),
            tree_start: TrackNumber(1),
            rewind_count: 7,
        };

        apply(&store, SlotNumber(2), None, &[set_delegate, rotate, renew]).expect("apply slot");

        let row = store.get_tape(tape).expect("get tape").expect("tape row");
        assert_eq!(row.id, TAPE_NUMBER);
        assert_eq!(row.end_epoch, LIVE_UNTIL);
        assert_eq!(row.tree_start, TrackNumber(1));
        assert_eq!(row.rewind_count, 7);
        assert_eq!(row.encryption_index, 0);
        assert_eq!(row.delegate, delegate);
        assert!(has_left(&store, tracks[0]));
        assert_eq!(removal(&store, tape, EPOCH), None);
    }

    // PermissionCreated, PermissionClosed, and TapeKeyRotated persist in ShareCol and TapeCol;
    // CloseTape, RewindTape, and RenewTape leave ShareCol untouched for lazy GC.
    #[test]
    fn share_and_key_rotation_events() {
        let store = test_store();
        let (tape, _) = tape_with_tracks(&store, LIVE_UNTIL, &[0]);
        let reader = Address::new_unique();
        let key_hash = hash(b"photos/");
        let signer = Address::new_unique();
        let rent_payer = Address::new_unique();
        let expiry = 1_900_000_000;
        let share_key = ShareKey::new(tape, reader, key_hash);

        apply(
            &store,
            SlotNumber(2),
            None,
            &[
                ReplayableEvent::PermissionCreated(ReplayPermission {
                    tape,
                    tape_number: TAPE_NUMBER,
                    tape_rewind_count: 0,
                    reader,
                    key_hash,
                    signer,
                    rent_payer,
                    expiry,
                }),
                ReplayableEvent::TapeKeyRotated { tape, encryption_index: 2 },
            ],
        )
        .expect("apply share created + rotate");

        assert_eq!(
            store.get_share(share_key).expect("get share"),
            Some(ShareRecord {
                tape_number: TAPE_NUMBER,
                tape_rewind_count: 0,
                signer,
                rent_payer,
                expiry,
            })
        );
        assert_eq!(store.get_tape(tape).unwrap().unwrap().encryption_index, 2);

        // Rewind does NOT scan/delete ShareCol rows (O(1) lazy), though is_active becomes false.
        apply(&store, SlotNumber(3), None, &[rewind(tape, EPOCH, 1)]).expect("rewind");
        let row = store.get_tape(tape).unwrap().unwrap();
        let record = store.get_share(share_key).unwrap().expect("row stays for GC");
        assert!(!record.is_active(&row, expiry - 1));

        // Explicit PermissionClosed removes the row from ShareCol and ShareByReaderCol.
        apply(
            &store,
            SlotNumber(4),
            None,
            &[ReplayableEvent::PermissionClosed(ReplayPermissionKey {
                tape,
                reader,
                key_hash,
            })],
        )
        .expect("close share");
        assert_eq!(store.get_share(share_key).unwrap(), None);
        assert!(store.iter_shares_by_reader(reader).unwrap().is_empty());
    }

    // an event for a tape the store does not hold, or for another tape number
    // at the address, changes nothing
    #[test]
    fn stale_tape_event() {
        let store = test_store();
        let (tape, tracks) = tape_with_tracks(&store, LIVE_UNTIL, &[0]);
        let row = store.get_tape(tape).expect("get tape");
        let unknown = Address::new_unique();

        let events = [
            ReplayableEvent::CloseTape { tape, id: NEXT_TAPE_NUMBER, epoch: EPOCH },
            ReplayableEvent::CloseTape { tape: unknown, id: TAPE_NUMBER, epoch: EPOCH },
            rewind(unknown, EPOCH, 1),
        ];
        apply(&store, SlotNumber(2), None, &events).expect("apply slot");

        assert_eq!(store.get_tape(tape).expect("get tape"), row);
        assert!(!has_left(&store, tracks[0]));
        assert!(store.get_tape(unknown).expect("get tape").is_none());
        assert_eq!(removal(&store, tape, EPOCH), None);
        assert_eq!(removal(&store, unknown, EPOCH), None);
    }

    fn make_coded_in_group(
        tape: Address,
        track_number: TrackNumber,
        epoch: EpochNumber,
        group: VirtualGroup,
    ) -> ReplayableEvent {
        let mut ev = make_blob_track(tape, track_number, epoch);
        if let ReplayableEvent::Track(ref mut replay) = ev {
            replay.state.group = group;
        }
        ev
    }

    fn block_proposal_event(
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
        leader_spool: u8,
        parents: Vec<Hash>,
        tracks: Vec<BlockTrackEntry>,
    ) -> (Hash, ReplayableEvent) {
        let node = Address::new([leader_spool + 1; 32]);
        let receipts_root = if tracks.is_empty() {
            Hash::default()
        } else {
            Hash::from([0xAA; 32])
        };
        let block_id = compute_block_id(
            epoch,
            group,
            turn,
            leader_spool,
            &node,
            &receipts_root,
            &parents,
            &tracks,
        );
        (
            block_id,
            ReplayableEvent::BlockProposed {
                block_id,
                epoch,
                group,
                turn,
                leader_spool,
                node,
                receipts_root,
                parents,
                tracks,
            },
        )
    }

    // 1. Block proposal certifies tracks once 7 distinct leaders cover it; deleted track is a clean no-op
    #[test]
    fn block_finality_certifies() {
        let store = test_store();
        let tape = Address::new_unique();
        let epoch = EpochNumber(2);
        apply(&store, SlotNumber(1), None, &[reserve(tape, TAPE_NUMBER, EpochNumber(10))]).unwrap();

        let t0 = make_coded_in_group(tape, TrackNumber(0), epoch, VirtualGroup(0));
        let t1 = make_coded_in_group(tape, TrackNumber(1), epoch, VirtualGroup(0));
        let t2 = make_coded_in_group(tape, TrackNumber(2), epoch, VirtualGroup(0));
        let a0 = track_address(&t0);
        let a1 = track_address(&t1);
        let a2 = track_address(&t2);

        apply(&store, SlotNumber(10), None, &[t0, t1, t2]).unwrap();
        apply(&store, SlotNumber(12), None, &[ReplayableEvent::DeleteTrack { track: a1, epoch }])
            .unwrap();
        assert!(store.get_track(a1).unwrap().is_none());

        let mask = SpoolMask::first_n(14);
        let entries = vec![
            BlockTrackEntry::new(a0, mask),
            BlockTrackEntry::new(a1, mask),
            BlockTrackEntry::new(a2, mask),
        ];

        // 6 distinct leaders -> still not certified (tapenet finality_leaders == 7).
        let mut parent: Option<Hash> = None;
        for step in 0..6u64 {
            let parents: Vec<Hash> = parent.into_iter().collect();
            let tracks = if step == 0 { entries.clone() } else { Vec::new() };
            let (id, ev) = block_proposal_event(epoch, GroupIndex(0), 10 + step, step as u8, parents, tracks);
            apply(&store, SlotNumber(100 + step * 10), None, &[ev]).unwrap();
            parent = Some(id);
        }
        assert!(!store.get_track(a0).unwrap().unwrap().is_certified());
        assert!(!store.get_track(a2).unwrap().unwrap().is_certified());

        // 7th distinct leader reaches finality -> live tracks a0 & a2 certified; deleted a1 stays absent.
        let (_, ev7) = block_proposal_event(
            epoch,
            GroupIndex(0),
            16,
            6,
            parent.into_iter().collect(),
            Vec::new(),
        );
        apply(&store, SlotNumber(160), None, &[ev7]).unwrap();

        assert!(store.get_track(a0).unwrap().unwrap().is_certified());
        assert!(store.get_track(a1).unwrap().is_none());
        assert!(store.get_track(a2).unwrap().unwrap().is_certified());
    }

    // 2. Same-turn equivocation and out-of-range leader_spool are ignored
    #[test]
    fn block_equivocation_ignored() {
        let store = test_store();
        let epoch = EpochNumber(1);
        let group = GroupIndex(0);

        // leader_spool >= n (20) -> ignored
        let (bad_id, bad_ev) = block_proposal_event(epoch, group, 5, 20, vec![], vec![]);
        apply(&store, SlotNumber(50), None, &[bad_ev]).unwrap();
        assert!(store.get_block_proposal(epoch, group, &bad_id).unwrap().is_none());

        // First block on turn 5 lands; second block on same turn is ignored.
        let (first_id, first_ev) = block_proposal_event(epoch, group, 5, 0, vec![], vec![]);
        let (second_id, second_ev) = block_proposal_event(
            epoch,
            group,
            5,
            0,
            vec![],
            vec![BlockTrackEntry::new(
                Address::new([0x55; 32]),
                SpoolMask::first_n(14),
            )],
        );
        apply(&store, SlotNumber(50), None, &[first_ev, second_ev]).unwrap();
        assert!(store.get_block_proposal(epoch, group, &first_id).unwrap().is_some());
        assert!(store.get_block_proposal(epoch, group, &second_id).unwrap().is_none());
        assert_eq!(store.get_block_turn(epoch, group, 5).unwrap(), Some(first_id));
    }

    // 3. Certified-cutover overwrite parking keeps certified object serving until replacement certifies
    #[test]
    fn certified_overwrite_parked() {
        let store = test_store();
        let tape = Address::new_unique();
        let epoch = EpochNumber(1);
        let name = b"photos/hero.png".to_vec();
        apply(&store, SlotNumber(1), None, &[reserve(tape, TAPE_NUMBER, EpochNumber(10))]).unwrap();

        let mut v1 = make_blob_track(tape, TrackNumber(0), epoch);
        if let ReplayableEvent::Track(ref mut r) = v1 {
            r.state.key_kind = KeyKind::Name as u8;
            r.object = Some(ReplayTrackObject {
                name: name.clone(),
                logical_size: StorageUnits(100),
                content_type: ContentType::ImagePng,
            });
        }
        let a1 = track_address(&v1);
        apply(&store, SlotNumber(10), Some(1_000), &[v1]).unwrap();
        // New name: immediately visible in ObjectListCol.
        assert_eq!(store.get_object_entry(tape, &name).unwrap().unwrap().track, a1);

        // Certify v1.
        set_certified(&store, a1, epoch, TAPENET_PROFILE).unwrap();
        assert!(store.get_track(a1).unwrap().unwrap().is_certified());

        // Overwrite same name with uncertified coded v2 -> parked, ObjectListCol still points to v1!
        let mut v2 = make_blob_track(tape, TrackNumber(1), epoch);
        if let ReplayableEvent::Track(ref mut r) = v2 {
            r.state.key_kind = KeyKind::Name as u8;
            r.object = Some(ReplayTrackObject {
                name: name.clone(),
                logical_size: StorageUnits(200),
                content_type: ContentType::ImagePng,
            });
        }
        let a2 = track_address(&v2);
        apply(&store, SlotNumber(20), Some(2_000), &[v2]).unwrap();
        assert_eq!(store.get_object_entry(tape, &name).unwrap().unwrap().track, a1);
        assert!(store.get_pending_object_overwrite(a2).unwrap().is_some());

        // Once v2 certifies, ObjectListCol atomically cuts over to v2 and parking entry is cleared.
        set_certified(&store, a2, epoch, TAPENET_PROFILE).unwrap();
        assert_eq!(store.get_object_entry(tape, &name).unwrap().unwrap().track, a2);
        assert!(store.get_pending_object_overwrite(a2).unwrap().is_none());
    }

    #[test]
    fn epoch_lineage_fold() {
        let store = test_store();
        let params = ApplyParams {
            profile: TAPENET_PROFILE,
            finality_leaders: 1,
        };

        let (e1_b1, e1_ev1) = block_proposal_event(EpochNumber(1), GroupIndex(0), 1, 0, vec![], vec![]);
        let (e1_b2, e1_ev2) = block_proposal_event(EpochNumber(1), GroupIndex(0), 2, 1, vec![e1_b1], vec![]);
        apply_slot(&store, SlotNumber(10), None, &[e1_ev1], params, DeletePolicy::AtOnce).unwrap();
        apply_slot(&store, SlotNumber(20), None, &[e1_ev2], params, DeletePolicy::AtOnce).unwrap();

        let assign_e2 = ReplayableEvent::AssignmentFinalized {
            epoch: EpochNumber(2),
            hash: Hash::from([2; 32]),
            group: GroupIndex(0),
            group_account: Address::new_unique(),
            size: StorageUnits(0),
            total_groups: 2,
            total_assigned: StorageUnits(0),
        };
        apply_slot(&store, SlotNumber(30), None, &[assign_e2], params, DeletePolicy::AtOnce).unwrap();
        assert_eq!(store.get_epoch_group_count(EpochNumber(2)).unwrap(), Some(2));

        let (_, e2_ev) = block_proposal_event(EpochNumber(2), GroupIndex(0), 1, 0, vec![e1_b2], vec![]);
        apply_slot(&store, SlotNumber(100), None, &[e2_ev], params, DeletePolicy::AtOnce).unwrap();

        let e1_lineage = store.get_epoch_lineage(EpochNumber(1)).unwrap().expect("e1 sealed");
        assert_eq!(e1_lineage.group_count, 1);
        assert_eq!(e1_lineage.group_tips, vec![vec![e1_b2]]);

        let snap_e1 = ReplayableEvent::SnapshotFinalized {
            epoch: EpochNumber(1),
            hash: Hash::from([1; 32]),
            snapshot_tape: Address::new_unique(),
        };
        apply_slot(&store, SlotNumber(110), None, &[snap_e1], params, DeletePolicy::AtOnce).unwrap();
        assert!(store.iter_epoch_blocks(EpochNumber(1)).unwrap().is_empty());
        assert_eq!(store.get_epoch_lineage(EpochNumber(1)).unwrap(), Some(e1_lineage));

        let snap_e2 = ReplayableEvent::SnapshotFinalized {
            epoch: EpochNumber(2),
            hash: Hash::from([2; 32]),
            snapshot_tape: Address::new_unique(),
        };
        apply_slot(&store, SlotNumber(200), None, &[snap_e2], params, DeletePolicy::AtOnce).unwrap();
        assert!(store.iter_epoch_blocks(EpochNumber(2)).unwrap().is_empty());

        let e2_lineage = store.get_epoch_lineage(EpochNumber(2)).unwrap().expect("e2 sealed");
        assert_eq!(e2_lineage.group_count, 2);
        assert_eq!(e2_lineage.group_tips[0].len(), 1);
        assert_eq!(e2_lineage.group_tips[1], vec![e1_b2]);
    }

    #[test]
    fn advance_epoch_eagerly_seals_lineage() {
        let store = test_store();
        let params = ApplyParams {
            profile: TAPENET_PROFILE,
            finality_leaders: 1,
        };

        let (e1_b1, e1_ev1) =
            block_proposal_event(EpochNumber(1), GroupIndex(0), 1, 0, vec![], vec![]);
        apply_slot(&store, SlotNumber(10), None, &[e1_ev1], params, DeletePolicy::AtOnce).unwrap();
        assert!(store.get_epoch_lineage(EpochNumber(1)).unwrap().is_none());

        let advance = ReplayableEvent::AdvanceEpoch {
            old_epoch: EpochNumber(1),
            new_epoch: EpochNumber(2),
            timestamp: 0,
            total_stake: TAPE(0),
            committee_count: 20,
            preferences: tape_core::system::NodePreferences::zeroed(),
            subsidy: TAPE(0),
            nonce: Hash::default(),
        };
        apply_slot(&store, SlotNumber(50), None, &[advance], params, DeletePolicy::AtOnce).unwrap();

        let sealed = store
            .get_epoch_lineage(EpochNumber(1))
            .unwrap()
            .expect("AdvanceEpoch must eagerly seal old_epoch lineage");
        assert_eq!(sealed.group_count, 1);
        assert_eq!(sealed.group_tips, vec![vec![e1_b1]]);
    }

    #[test]
    fn uncertified_index_tracks_full_lifecycle() {
        let store = test_store();
        let tape = Address::new_unique();
        let epoch = EpochNumber(4);

        let reserve = ReplayableEvent::ReserveTape {
            tape,
            id: TapeNumber(1),
            flags: 0,
            authority: Address::new_unique(),
            capacity: StorageUnits::mb(16),
            active_epoch: EpochNumber(1),
            expiry_epoch: EpochNumber(20),
            cost: TAPE(0),
            burned: TAPE(0),
            scheduled: TAPE(0),
        };
        apply(&store, SlotNumber(1), None, &[reserve]).unwrap();

        // Inline (raw) certified track must NOT enter TrackUncertifiedCol.
        let raw_ev = make_raw_track(tape, TrackNumber(0), epoch);
        let raw_addr = track_address(&raw_ev);

        // Coded Registered tracks enter TrackUncertifiedCol.
        let cert_ev = make_blob_track(tape, TrackNumber(1), epoch);
        let cert_addr = track_address(&cert_ev);
        let del_ev = make_blob_track(tape, TrackNumber(2), epoch);
        let del_addr = track_address(&del_ev);
        let inv_ev = make_blob_track(tape, TrackNumber(3), epoch);
        let inv_addr = track_address(&inv_ev);
        let rewind_ev = make_blob_track(tape, TrackNumber(4), epoch);
        let rewind_addr = track_address(&rewind_ev);
        let close_ev = make_blob_track(tape, TrackNumber(5), epoch);
        let close_addr = track_address(&close_ev);

        apply(
            &store,
            SlotNumber(2),
            None,
            &[raw_ev, cert_ev, del_ev, inv_ev, rewind_ev, close_ev],
        )
        .unwrap();

        assert!(!store.has_uncertified_track(epoch, raw_addr).unwrap());
        for addr in [cert_addr, del_addr, inv_addr, rewind_addr, close_addr] {
            assert!(store.has_uncertified_track(epoch, addr).unwrap());
        }

        // 1. set_certified removes entry.
        set_certified(&store, cert_addr, epoch.next(), TAPENET_PROFILE).unwrap();
        assert!(!store.has_uncertified_track(epoch, cert_addr).unwrap());

        // 2. DeleteTrack removes entry.
        apply(
            &store,
            SlotNumber(3),
            None,
            &[ReplayableEvent::DeleteTrack {
                track: del_addr,
                epoch,
            }],
        )
        .unwrap();
        assert!(!store.has_uncertified_track(epoch, del_addr).unwrap());

        // 3. InvalidateTrack removes entry.
        apply(
            &store,
            SlotNumber(4),
            None,
            &[ReplayableEvent::InvalidateTrack {
                track: inv_addr,
                epoch,
            }],
        )
        .unwrap();
        assert!(!store.has_uncertified_track(epoch, inv_addr).unwrap());

        // 4. RewindTape removes tracks below new tree_start (5), keeping track 5.
        apply(
            &store,
            SlotNumber(5),
            None,
            &[ReplayableEvent::RewindTape {
                tape,
                id: TapeNumber(1),
                epoch,
                tree_start: TrackNumber(5),
                rewind_count: 1,
            }],
        )
        .unwrap();
        assert!(!store.has_uncertified_track(epoch, rewind_addr).unwrap());
        assert!(store.has_uncertified_track(epoch, close_addr).unwrap());

        // 5. CloseTape removes remaining uncertified tracks on the tape.
        apply(
            &store,
            SlotNumber(6),
            None,
            &[ReplayableEvent::CloseTape {
                tape,
                id: TapeNumber(1),
                epoch,
            }],
        )
        .unwrap();
        assert!(!store.has_uncertified_track(epoch, close_addr).unwrap());
        assert!(store
            .iter_uncertified_tracks_up_to(EpochNumber(u64::MAX))
            .unwrap()
            .is_empty());
    }
}
