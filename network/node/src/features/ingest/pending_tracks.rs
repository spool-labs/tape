//! In-memory pending-track state from confirmed-but-not-yet-finalized slots.
//!
//! The block ingestor appends events here as soon as a confirmed block enters
//! the pending queue, so SDK reads, peer queries, and `put_slice` see new
//! tracks at confirmed latency rather than waiting for finalization.
//!
//! `Reserve`, `Register`, a tape's `Close`, `Rewind`, `Renew`, `RotateKey`,
//! `SetDelegate`, and `PermissionCreated` / `PermissionClosed` flow through
//! pending state. `Invalidate` and `Delete` are destructive and remain on the
//! finalized path — exposing them from confirmed state risks showing a track as
//! gone when the block that removed it gets reorged out.
//!
//! Reservations are here because a track without its tape is not servable: a
//! proof needs the tape's track set, so a fresh tape's first track would be
//! not-found on every peer for a whole finality window while the overlay
//! resolved the track and the tape read fell through to disk.
//!
//! Close, rewind and renew are here for the same reason. A track written after
//! one of them sits in the tape's new tree, and its proof needs the tape number
//! and tree start the tape has now. Reads by tape stop listing the earlier
//! tracks at confirmed latency, and nothing is deleted until the block is
//! finalized: if it is reorged out, `drop_slot` drops the change and the tracks
//! list again.
//!
//! Read paths fold pending events on top of the disk-backed `TapeStore` via
//! `apply_to_track`. Once a slot is finalized (and the corresponding events
//! have been applied to disk by `StoreManager`) or rolled back, `drop_slot`
//! removes the events for that slot.

use std::collections::{BTreeMap, HashMap};
use std::sync::RwLock;

use tape_replay::ParsedInstruction;
use tape_core::encoding::ErasureCode;
use tape_core::object::object_etag;
use tape_core::snapshot::replay::ReplayTrackObject;
use tape_core::track::data::BlobData;
use tape_core::track::types::{CompressedTrack, KeyKind, TrackState};
use tape_core::types::{ContentType, EpochNumber, SlotNumber, TapeNumber, TrackNumber};
use tape_crypto::Hash;
use tape_crypto::address::Address;
use tape_store::ops::{ShareOps, TapeOps, track_has_left};
use tape_store::types::{ShareKey, ShareRecord, TapeInfo};
use tape_store::{error::Result as StoreResult, TapeStore};
use tape_store_api::Store;

use crate::features::ingest::ingestor::ParsedBlock;

#[derive(Debug)]
enum EventKind {
    Register {
        state: CompressedTrack,
        data: Box<BlobData>,
        object: Option<ReplayTrackObject>,
        block_time: Option<i64>,
    },
    Certify,
}

#[derive(Debug)]
struct Event {
    slot: SlotNumber,
    kind: EventKind,
}

/// A change to a tape seen at confirmed commitment
#[derive(Debug)]
enum TapeChange {
    /// The tape's whole row, from a reservation
    Row(TapeInfo),
    Close {
        id: TapeNumber,
    },
    Rewind {
        id: TapeNumber,
        tree_start: TrackNumber,
        rewind_count: u64,
    },
    Renew {
        id: TapeNumber,
        end_epoch: EpochNumber,
        tree_start: TrackNumber,
        rewind_count: u64,
    },
    RotateKey {
        encryption_index: u16,
    },
    SetDelegate {
        delegate: Address,
    },
}

#[derive(Debug)]
struct TapeEvent {
    slot: SlotNumber,
    change: TapeChange,
}

/// A change to an on-chain share grant seen at confirmed commitment
#[derive(Debug, Clone, Copy)]
enum ShareChange {
    Created(ShareRecord),
    Closed,
}

#[derive(Debug, Clone, Copy)]
struct ShareEvent {
    slot: SlotNumber,
    change: ShareChange,
}

/// A readable name-addressed object visible in confirmed pending state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingNamedObject {
    pub track_address: Address,
    pub track_number: TrackNumber,
    pub size: u64,
    pub etag: Hash,
    pub block_time: Option<i64>,
    pub content_type: ContentType,
    pub is_certified: bool,
}

#[derive(Debug, Default)]
pub struct PendingTracks {
    inner: RwLock<Inner>,
}

#[derive(Debug, Default)]
struct Inner {

    /// Per-track event log, in append order (which is slot-monotonic because
    /// the ingestor only appends after chain validation).
    events_by_track: HashMap<Address, Vec<Event>>,

    /// Reverse index used to bulk-drop events when a slot is rolled back or
    /// promoted.
    addresses_by_slot: BTreeMap<SlotNumber, Vec<Address>>,

    /// Name lookup index over pending registrations, ordered by tape track
    /// number so replacement reads do not scan every pending track.
    objects_by_tape: HashMap<Address, HashMap<Vec<u8>, BTreeMap<u64, Address>>>,

    /// Reverse index for removing name registrations on promotion or rollback.
    objects_by_slot: BTreeMap<SlotNumber, Vec<(Address, Vec<u8>, u64)>>,

    /// Per-tape log of pending changes, in append order.
    tape_changes: HashMap<Address, Vec<TapeEvent>>,

    /// Reverse index for dropping a slot's tape changes.
    tapes_by_slot: BTreeMap<SlotNumber, Vec<Address>>,

    /// Per-share log of pending creates/closes, in append order.
    share_changes: HashMap<ShareKey, Vec<ShareEvent>>,

    /// Reverse index for dropping a slot's share changes.
    shares_by_slot: BTreeMap<SlotNumber, Vec<ShareKey>>,
}

impl PendingTracks {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply_register(
        &self,
        slot: SlotNumber,
        track: Address,
        state: CompressedTrack,
        data: BlobData,
    ) {
        self.apply_register_with_object(slot, track, state, data, None, None);
    }

    /// Record a registration together with its optional named-object metadata.
    pub fn apply_register_with_object(
        &self,
        slot: SlotNumber,
        track: Address,
        state: CompressedTrack,
        data: BlobData,
        object: Option<ReplayTrackObject>,
        block_time: Option<i64>,
    ) {
        // Only a leaf whose `key_kind` is `Name` resolves by a name.
        let is_named = matches!(state.key_kind_enum(), Some(KeyKind::Name));
        let object = if is_named { object } else { None };

        self.append(
            track,
            Event {
                slot,
                kind: EventKind::Register {
                    state,
                    data: Box::new(data),
                    object,
                    block_time,
                },
            },
        );
    }

    /// Record a tape reservation seen at confirmed commitment.
    pub fn apply_reserve(&self, slot: SlotNumber, tape: Address, info: TapeInfo) {
        self.apply_tape_change(slot, tape, TapeChange::Row(info));
    }

    /// Record a tape closed at confirmed commitment.
    pub fn apply_close(&self, slot: SlotNumber, tape: Address, id: TapeNumber) {
        self.apply_tape_change(slot, tape, TapeChange::Close { id });
    }

    /// Record a tape rewound at confirmed commitment.
    pub fn apply_rewind(
        &self,
        slot: SlotNumber,
        tape: Address,
        id: TapeNumber,
        tree_start: TrackNumber,
        rewind_count: u64,
    ) {
        self.apply_tape_change(slot, tape, TapeChange::Rewind { id, tree_start, rewind_count });
    }

    /// Record an expired tape renewed at confirmed commitment.
    pub fn apply_renew(
        &self,
        slot: SlotNumber,
        tape: Address,
        id: TapeNumber,
        end_epoch: EpochNumber,
        tree_start: TrackNumber,
        rewind_count: u64,
    ) {
        let change = TapeChange::Renew { id, end_epoch, tree_start, rewind_count };
        self.apply_tape_change(slot, tape, change);
    }

    /// Record a tape encryption index increment at confirmed commitment.
    pub fn apply_advance_encryption_index(
        &self,
        slot: SlotNumber,
        tape: Address,
        encryption_index: u16,
    ) {
        self.apply_tape_change(slot, tape, TapeChange::RotateKey { encryption_index });
    }

    /// Record a tape delegate change at confirmed commitment.
    pub fn apply_set_delegate(&self, slot: SlotNumber, tape: Address, delegate: Address) {
        self.apply_tape_change(slot, tape, TapeChange::SetDelegate { delegate });
    }

    /// Record an on-chain share grant created or updated at confirmed commitment.
    pub fn apply_share_created(&self, slot: SlotNumber, key: ShareKey, record: ShareRecord) {
        self.apply_share_change(slot, key, ShareChange::Created(record));
    }

    /// Record an on-chain share grant closed at confirmed commitment.
    pub fn apply_share_closed(&self, slot: SlotNumber, key: ShareKey) {
        self.apply_share_change(slot, key, ShareChange::Closed);
    }

    fn apply_tape_change(&self, slot: SlotNumber, tape: Address, change: TapeChange) {
        let mut inner = self.inner.write().expect("pending-tracks lock poisoned");
        inner
            .tape_changes
            .entry(tape)
            .or_default()
            .push(TapeEvent { slot, change });
        inner.tapes_by_slot.entry(slot).or_default().push(tape);
    }

    fn apply_share_change(&self, slot: SlotNumber, key: ShareKey, change: ShareChange) {
        let mut inner = self.inner.write().expect("pending-tracks lock poisoned");
        inner
            .share_changes
            .entry(key)
            .or_default()
            .push(ShareEvent { slot, change });
        let slotted = inner.shares_by_slot.entry(slot).or_default();
        if !slotted.contains(&key) {
            slotted.push(key);
        }
    }

    pub fn apply_certify(&self, slot: SlotNumber, track: Address) {
        self.append(
            track,
            Event {
                slot,
                kind: EventKind::Certify,
            },
        );
    }

    /// Apply every track-relevant instruction in `block` to pending state.
    /// Mirrors the registration subset of `features/store/apply.rs`. Invalidate
    /// and Delete are intentionally not applied here — those are destructive
    /// and remain on the finalized path. The network's profile sets how wide a
    /// coded commitment is.
    pub fn apply_block(&self, block: &ParsedBlock, profile: ErasureCode) {
        for instruction in &block.instructions {
            match instruction {
                ParsedInstruction::TrackWrite {
                    track,
                    key_kind,
                    key_hash,
                    object,
                    value,
                    event,
                    ..
                } => {
                    let Some(meta) = value.meta(profile) else {
                        continue;
                    };
                    // The leaf holds its flags in one byte. The event carries 64 bits.
                    let Ok(flags) = u8::try_from(event.flags) else {
                        continue;
                    };
                    let state = CompressedTrack {
                        tape: event.tape,
                        tape_number: event.tape_number,
                        track_number: event.track_number,
                        size: meta.size,
                        group: event.group,
                        key_hash: *key_hash,
                        value_hash: meta.value_hash,
                        key_kind: *key_kind as u8,
                        value_kind: meta.value_kind as u8,
                        state: meta.state as u8,
                        flags,
                        reserved: [0; 4],
                    };
                    self.apply_register_with_object(
                        block.slot,
                        *track,
                        state,
                        value.clone(),
                        object.clone(),
                        block.block_time,
                    );
                }
                ParsedInstruction::ReserveTape { tape, event, .. } => {
                    self.apply_reserve(
                        block.slot,
                        *tape,
                        TapeInfo {
                            id: event.id,
                            flags: event.flags,
                            end_epoch: event.expiry_epoch,
                            next_track_number: TrackNumber(0),
                            tree_start: TrackNumber(0),
                            authority: event.authority,
                            delegate: Address::default(),
                            rewind_count: 0,
                            encryption_index: 0,
                        },
                    );
                }
                ParsedInstruction::SetTapeDelegate { tape, delegate } => {
                    self.apply_set_delegate(block.slot, *tape, *delegate);
                }
                ParsedInstruction::RotateTapeKey { tape, event, .. } => {
                    if let Ok(encryption_index) = u16::try_from(event.encryption_index) {
                        self.apply_advance_encryption_index(block.slot, *tape, encryption_index);
                    }
                }
                ParsedInstruction::CreatePermission { event, .. } => {
                    let key = ShareKey::new(event.tape, event.reader, event.key_hash);
                    let record = ShareRecord {
                        tape_number: event.tape_number,
                        tape_rewind_count: event.tape_rewind_count,
                        signer: event.signer,
                        rent_payer: event.rent_payer,
                        expiry: event.expiry,
                    };
                    self.apply_share_created(block.slot, key, record);
                }
                ParsedInstruction::ClosePermission { event, .. } => {
                    let key = ShareKey::new(event.tape, event.reader, event.key_hash);
                    self.apply_share_closed(block.slot, key);
                }
                ParsedInstruction::CloseTape { tape, event, .. } => {
                    self.apply_close(block.slot, *tape, event.id);
                }
                ParsedInstruction::RewindTape { tape, event, .. } => {
                    self.apply_rewind(
                        block.slot,
                        *tape,
                        event.id,
                        event.tree_start,
                        event.rewind_count,
                    );
                }
                ParsedInstruction::RenewTape { tape, event, .. } => {
                    self.apply_renew(
                        block.slot,
                        *tape,
                        event.id,
                        event.expiry_epoch,
                        event.tree_start,
                        event.rewind_count,
                    );
                }
                _ => {}
            }
        }
    }

    /// Drop every event recorded at `slot`. Called when the queue rolls a
    /// slot back after a chain break, or when the slot has been promoted and
    /// its effects are now on disk.
    pub fn drop_slot(&self, slot: SlotNumber) {
        let mut inner = self.inner.write().expect("pending-tracks lock poisoned");

        if let Some(objects) = inner.objects_by_slot.remove(&slot) {
            for (tape, name, track_number) in objects {
                let mut remove_tape = false;
                if let Some(by_name) = inner.objects_by_tape.get_mut(&tape) {
                    let mut remove_name = false;
                    if let Some(versions) = by_name.get_mut(&name) {
                        versions.remove(&track_number);
                        remove_name = versions.is_empty();
                    }
                    if remove_name {
                        by_name.remove(&name);
                    }
                    remove_tape = by_name.is_empty();
                }
                if remove_tape {
                    inner.objects_by_tape.remove(&tape);
                }
            }
        }

        if let Some(tapes) = inner.tapes_by_slot.remove(&slot) {
            for tape in tapes {
                let drained_empty = match inner.tape_changes.get_mut(&tape) {
                    Some(events) => {
                        events.retain(|event| event.slot != slot);
                        events.is_empty()
                    }
                    None => false,
                };
                if drained_empty {
                    inner.tape_changes.remove(&tape);
                }
            }
        }

        if let Some(shares) = inner.shares_by_slot.remove(&slot) {
            for key in shares {
                let drained_empty = match inner.share_changes.get_mut(&key) {
                    Some(events) => {
                        events.retain(|event| event.slot != slot);
                        events.is_empty()
                    }
                    None => false,
                };
                if drained_empty {
                    inner.share_changes.remove(&key);
                }
            }
        }

        let Some(addresses) = inner.addresses_by_slot.remove(&slot) else {
            return;
        };

        for addr in addresses {
            let drained_empty = match inner.events_by_track.get_mut(&addr) {
                Some(events) => {
                    events.retain(|event| event.slot != slot);
                    events.is_empty()
                }
                None => false,
            };
            if drained_empty {
                inner.events_by_track.remove(&addr);
            }
        }
    }

    /// Fold the pending changes to `tape` on top of the row the store holds.
    ///
    /// A pending reservation is the tape's whole row. The store's row for the
    /// same tape number wins over it, since the store has then applied that
    /// reservation and whatever followed. A close, a rewind and a renew change
    /// the row of the tape number they were made on.
    pub fn apply_to_tape(&self, tape: Address, in_store: Option<TapeInfo>) -> Option<TapeInfo> {
        let inner = self.inner.read().expect("pending-tracks lock poisoned");
        let Some(events) = inner.tape_changes.get(&tape) else {
            return in_store;
        };

        let mut is_stored = in_store.is_some();
        let mut row = in_store;
        for event in events {
            match &event.change {
                TapeChange::Row(info) => {
                    let is_applied = is_stored && row.as_ref().is_some_and(|row| row.id == info.id);
                    if !is_applied {
                        row = Some(info.clone());
                        is_stored = false;
                    }
                }
                TapeChange::Close { id } => {
                    if row.as_ref().is_some_and(|row| row.id == *id) {
                        row = None;
                        is_stored = false;
                    }
                }
                TapeChange::Rewind { id, tree_start, rewind_count } => {
                    if let Some(row) = row.as_mut().filter(|row| row.id == *id) {
                        row.tree_start = row.tree_start.max(*tree_start);
                        row.next_track_number = row.next_track_number.max(*tree_start);
                        row.rewind_count = *rewind_count;
                        row.encryption_index = 0;
                    }
                }
                TapeChange::Renew { id, end_epoch, tree_start, rewind_count } => {
                    if let Some(row) = row.as_mut().filter(|row| row.id == *id) {
                        row.end_epoch = *end_epoch;
                        row.tree_start = row.tree_start.max(*tree_start);
                        row.next_track_number = row.next_track_number.max(*tree_start);
                        row.rewind_count = *rewind_count;
                        row.encryption_index = 0;
                    }
                }
                TapeChange::RotateKey { encryption_index } => {
                    if let Some(row) = row.as_mut() {
                        row.encryption_index = *encryption_index;
                    }
                }
                TapeChange::SetDelegate { delegate } => {
                    if let Some(row) = row.as_mut() {
                        row.delegate = *delegate;
                    }
                }
            }
        }

        row
    }

    /// Fold pending create/close events for `key` on top of `in_store`.
    pub fn apply_to_share(
        &self,
        key: ShareKey,
        in_store: Option<ShareRecord>,
    ) -> Option<ShareRecord> {
        let inner = self.inner.read().expect("pending-tracks lock poisoned");
        let Some(events) = inner.share_changes.get(&key) else {
            return in_store;
        };

        Self::apply_share_events(events, in_store)
    }

    /// List active, unexpired shares for `tape`, merging `store` with pending
    /// confirmed overlays and filtering by `(tape.id, tape.rewind_count, now)`.
    pub fn active_shares_by_tape<Db: Store>(
        &self,
        store: &TapeStore<Db>,
        tape: Address,
        now: i64,
    ) -> StoreResult<Vec<(ShareKey, ShareRecord)>> {
        let pending_shares = self.snapshot_share_changes(|key| key.tape == tape);
        let in_store_tape = store.get_tape(tape)?;
        let Some(tape_info) = self.apply_to_tape(tape, in_store_tape) else {
            return Ok(Vec::new());
        };
        let stored = store.iter_shares_by_tape(tape)?;
        let mut active = Self::merge_shares(stored, pending_shares)
            .into_iter()
            .filter(|(_, record)| record.is_active(&tape_info, now))
            .collect::<Vec<_>>();
        Self::sort_shares(&mut active);
        Ok(active)
    }

    /// List active, unexpired shares for `(tape, reader)` using an already-resolved
    /// effective `tape_info`, merging `store` with pending confirmed overlays.
    pub fn active_shares_for_tape_and_reader<Db: Store>(
        &self,
        store: &TapeStore<Db>,
        tape: Address,
        tape_info: &TapeInfo,
        reader: Address,
        now: i64,
    ) -> StoreResult<Vec<(ShareKey, ShareRecord)>> {
        let pending_shares =
            self.snapshot_share_changes(|key| key.tape == tape && key.reader == reader);
        let stored = store.iter_shares_by_tape_and_reader(tape, reader)?;
        let mut active = Self::merge_shares(stored, pending_shares)
            .into_iter()
            .filter(|(_, record)| record.is_active(tape_info, now))
            .collect::<Vec<_>>();
        Self::sort_shares(&mut active);
        Ok(active)
    }

    /// List active, unexpired shares for `(tape, reader)`, resolving `tape`'s
    /// effective metadata and merging `store` with pending confirmed overlays.
    pub fn active_shares_by_tape_and_reader<Db: Store>(
        &self,
        store: &TapeStore<Db>,
        tape: Address,
        reader: Address,
        now: i64,
    ) -> StoreResult<Vec<(ShareKey, ShareRecord)>> {
        let in_store_tape = store.get_tape(tape)?;
        let Some(tape_info) = self.apply_to_tape(tape, in_store_tape) else {
            return Ok(Vec::new());
        };
        self.active_shares_for_tape_and_reader(store, tape, &tape_info, reader, now)
    }

    /// List active, unexpired shares granted to `reader` across all tapes,
    /// merging `store` with pending confirmed overlays.
    pub fn active_shares_by_reader<Db: Store>(
        &self,
        store: &TapeStore<Db>,
        reader: Address,
        now: i64,
    ) -> StoreResult<Vec<(ShareKey, ShareRecord)>> {
        let pending_shares = self.snapshot_share_changes(|key| key.reader == reader);
        let stored = store.iter_shares_by_reader(reader)?;
        let merged = Self::merge_shares(stored, pending_shares);
        if merged.is_empty() {
            return Ok(Vec::new());
        }

        let mut tapes: Vec<Address> = merged.keys().map(|key| key.tape).collect();
        tapes.sort_unstable_by_key(|addr| addr.to_bytes());
        tapes.dedup();

        let stored_tapes = store.get_tapes(&tapes)?;
        let mut effective_tapes: HashMap<Address, TapeInfo> = HashMap::with_capacity(tapes.len());
        for (tape, in_store) in tapes.into_iter().zip(stored_tapes) {
            if let Some(info) = self.apply_to_tape(tape, in_store) {
                effective_tapes.insert(tape, info);
            }
        }

        let mut active = merged
            .into_iter()
            .filter(|(key, record)| {
                effective_tapes
                    .get(&key.tape)
                    .is_some_and(|tape_info| record.is_active(tape_info, now))
            })
            .collect::<Vec<_>>();
        Self::sort_shares(&mut active);
        Ok(active)
    }

    /// Fold pending events for `track` on top of `in_store` (the value
    /// observed in the disk-backed store). Returns the resulting state, or
    /// `None` if the track is unknown to both pending state and the store.
    pub fn apply_to_track(
        &self,
        track: Address,
        in_store: Option<CompressedTrack>,
    ) -> Option<CompressedTrack> {
        let inner = self.inner.read().expect("pending-tracks lock poisoned");
        let Some(events) = inner.events_by_track.get(&track) else {
            return in_store;
        };

        Self::apply_events(events, in_store)
    }

    /// Return the pending-state view of the track's payload, if a `Register`
    /// event for `track` is currently held. Disk state is not consulted —
    /// callers fall back to `store.get_track_data` themselves when this
    /// returns `None`.
    pub fn track_data(&self, track: Address) -> Option<BlobData> {
        let inner = self.inner.read().expect("pending-tracks lock poisoned");
        let events = inner.events_by_track.get(&track)?;
        for event in events.iter().rev() {
            if let EventKind::Register { data, .. } = &event.kind {
                return Some(data.as_ref().clone());
            }
        }
        None
    }

    /// Return pending registered tracks for `tape` after applying any later
    /// pending certify events. Disk-only tracks are intentionally absent;
    /// callers that need a complete tape view merge this over store results.
    pub fn registered_tracks_by_tape(&self, tape: Address) -> Vec<(Address, CompressedTrack)> {
        let inner = self.inner.read().expect("pending-tracks lock poisoned");
        let mut tracks = inner
            .events_by_track
            .iter()
            .filter_map(|(addr, events)| {
                let track = Self::apply_events(events, None)?;
                (track.tape == tape).then_some((*addr, track))
            })
            .collect::<Vec<_>>();

        tracks.sort_by_key(|(_, track)| track.track_number.0);
        tracks
    }

    /// Return the address of the pending registered track at one number on
    /// the tape numbered `tape_number` at `tape`.
    pub fn track_address_by_number(
        &self,
        tape: Address,
        tape_number: TapeNumber,
        track_number: TrackNumber,
    ) -> Option<Address> {
        self.registered_tracks_by_tape(tape)
            .into_iter()
            .find(|(_, track)| {
                track.tape_number == tape_number && track.track_number == track_number
            })
            .map(|(address, _)| address)
    }

    /// Resolve the newest readable pending registration for one object name.
    ///
    /// Uncertified inline tracks remain hidden; coded registrations are
    /// readable immediately. If several confirmed writes replace the same name,
    /// the highest tape track number wins, matching finalized replay order.
    /// Dropping its register slot automatically removes it from this view.
    pub fn named_object(&self, tape: Address, name: &[u8]) -> Option<PendingNamedObject> {
        let inner = self.inner.read().expect("pending-tracks lock poisoned");
        let versions = inner.objects_by_tape.get(&tape)?.get(name)?;

        for (_, track_address) in versions.iter().rev() {
            let events = inner.events_by_track.get(track_address)?;
            let Some(state) = Self::apply_events(events, None) else {
                continue;
            };
            if state.tape != tape || !state.is_readable() {
                continue;
            }

            let registration = events.iter().rev().find_map(|event| match &event.kind {
                EventKind::Register {
                    data,
                    object: Some(object),
                    block_time,
                    ..
                } if object.name == name => Some((data, object, *block_time)),
                _ => None,
            });
            let Some((data, object, block_time)) = registration else {
                continue;
            };
            let blob = match data.as_ref() {
                BlobData::Coded(blob) => Some(blob),
                BlobData::Inline(_) => None,
            };
            return Some(PendingNamedObject {
                track_address: *track_address,
                track_number: state.track_number,
                size: object.logical_size.to_bytes(),
                etag: object_etag(&state, blob),
                block_time,
                content_type: object.content_type,
                is_certified: state.is_certified(),
            });
        }

        None
    }

    /// Return the newest pending registration under a name on `tape`, certified or not
    ///
    /// The name map holds each name's pending track numbers, so this reads one
    /// name's entries and never walks the tape's pending tracks. `tape_row` is
    /// the row at the tape's address now, and a registration that has left it
    /// is passed over: one from before a rewind, or on a tape closed since.
    pub fn get_named_track(
        &self,
        tape: Address,
        tape_row: Option<&TapeInfo>,
        name: &[u8],
    ) -> Option<CompressedTrack> {
        let inner = self.inner.read().expect("pending-tracks lock poisoned");
        let versions = inner.objects_by_tape.get(&tape)?.get(name)?;

        for (_, track_address) in versions.iter().rev() {
            let events = inner.events_by_track.get(track_address)?;
            let Some(state) = Self::apply_events(events, None) else {
                continue;
            };
            if state.tape == tape && !track_has_left(tape_row, &state) {
                return Some(state);
            }
        }

        None
    }

    /// Return the name, content type and logical size of the pending registration at `track`
    pub fn get_track_object(&self, track: Address) -> Option<ReplayTrackObject> {
        let inner = self.inner.read().expect("pending-tracks lock poisoned");
        let events = inner.events_by_track.get(&track)?;
        for event in events.iter().rev() {
            if let EventKind::Register { object, .. } = &event.kind {
                return object.clone();
            }
        }
        None
    }

    pub fn is_empty(&self) -> bool {
        self.inner
            .read()
            .expect("pending-tracks lock poisoned")
            .events_by_track
            .is_empty()
    }

    fn append(&self, track: Address, event: Event) {
        let mut inner = self.inner.write().expect("pending-tracks lock poisoned");
        let slot = event.slot;
        if let EventKind::Register {
            state,
            object: Some(object),
            ..
        } = &event.kind
        {
            inner
                .objects_by_tape
                .entry(state.tape)
                .or_default()
                .entry(object.name.clone())
                .or_default()
                .insert(state.track_number.0, track);
            inner.objects_by_slot.entry(slot).or_default().push((
                state.tape,
                object.name.clone(),
                state.track_number.0,
            ));
        }
        inner.events_by_track.entry(track).or_default().push(event);
        let slotted = inner.addresses_by_slot.entry(slot).or_default();
        if !slotted.contains(&track) {
            slotted.push(track);
        }
    }

    fn apply_share_events(
        events: &[ShareEvent],
        in_store: Option<ShareRecord>,
    ) -> Option<ShareRecord> {
        let mut state = in_store;
        for event in events {
            match event.change {
                ShareChange::Created(record) => state = Some(record),
                ShareChange::Closed => state = None,
            }
        }
        state
    }

    fn snapshot_share_changes(
        &self,
        predicate: impl Fn(&ShareKey) -> bool,
    ) -> Vec<(ShareKey, Vec<ShareEvent>)> {
        let inner = self.inner.read().expect("pending-tracks lock poisoned");
        inner
            .share_changes
            .iter()
            .filter(|(key, _)| predicate(key))
            .map(|(key, events)| (*key, events.clone()))
            .collect()
    }

    fn merge_shares(
        stored: Vec<(ShareKey, ShareRecord)>,
        pending: Vec<(ShareKey, Vec<ShareEvent>)>,
    ) -> HashMap<ShareKey, ShareRecord> {
        let mut merged: HashMap<ShareKey, ShareRecord> = stored.into_iter().collect();
        for (key, events) in pending {
            let in_store = merged.get(&key).copied();
            match Self::apply_share_events(&events, in_store) {
                Some(record) => {
                    merged.insert(key, record);
                }
                None => {
                    merged.remove(&key);
                }
            }
        }
        merged
    }

    fn sort_shares(shares: &mut [(ShareKey, ShareRecord)]) {
        shares.sort_by_key(|(key, _)| (key.tape.to_bytes(), key.reader.to_bytes(), key.key_hash.0));
    }

    fn apply_events(events: &[Event], in_store: Option<CompressedTrack>) -> Option<CompressedTrack> {
        let mut state = in_store;
        for event in events {
            match &event.kind {
                EventKind::Register {
                    state: registered, ..
                } => {
                    state = Some(*registered);
                }
                EventKind::Certify => {
                    state = state.map(|mut s| {
                        s.state = TrackState::Certified as u8;
                        s
                    });
                }
            }
        }
        state
    }
}

#[cfg(test)]
mod tests {
    use tape_core::erasure::MAX_GROUP_SIZE;
    use tape_core::spooler::VirtualGroup;
    use tape_core::track::blob::BlobEncoding;
    use tape_core::track::types::{TrackFlags, ValueKind};
    use tape_core::types::{StorageUnits, StripeCount, TapeNumber, TrackNumber};
    use tape_crypto::Hash;

    use super::*;

    fn registered_blob(tape: Address) -> CompressedTrack {
        CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            track_number: TrackNumber(0),
            key_hash: Hash::new_unique(),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Registered as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(1024),
            group: VirtualGroup::from(0),
            value_hash: Hash::new_unique(),
        }
    }

    fn sample_blob() -> BlobEncoding {
        BlobEncoding {
            size: StorageUnits::from_bytes(1024),
            commitment: Hash::default(),
            stripe_size: StorageUnits::from_bytes(64),
            stripe_count: StripeCount(1),
            leaves: [Hash::default(); MAX_GROUP_SIZE],
        }
    }

    #[test]
    fn register_visible_via_pending_state() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let state = registered_blob(tape);

        pending.apply_register(
            SlotNumber(10),
            track,
            state,
            BlobData::Coded(sample_blob()),
        );

        let pending_view = pending.apply_to_track(track, None);
        assert_eq!(pending_view, Some(state));
    }

    // Certifying a registered pending track marks it certified.
    #[test]
    fn certify_after_register() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let state = registered_blob(tape);

        pending.apply_register(SlotNumber(10), track, state, BlobData::Coded(sample_blob()));
        pending.apply_certify(SlotNumber(11), track);

        let pending_view = pending
            .apply_to_track(track, None)
            .expect("track present");
        assert_eq!(pending_view.state, TrackState::Certified as u8);
    }

    #[test]
    fn certify_promotes_disk_state() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let mut in_store = registered_blob(tape);
        in_store.state = TrackState::Registered as u8;

        // Register has already promoted, only the certify event is pending.
        pending.apply_certify(SlotNumber(20), track);

        let pending_view = pending
            .apply_to_track(track, Some(in_store))
            .expect("track present");
        assert_eq!(pending_view.state, TrackState::Certified as u8);
        assert_eq!(pending_view.tape, in_store.tape);
    }

    // Certifying a track absent from disk and pending state is a no-op.
    #[test]
    fn certify_unknown_noop() {
        let pending = PendingTracks::new();
        let track = Address::new_unique();

        pending.apply_certify(SlotNumber(20), track);

        assert!(pending.apply_to_track(track, None).is_none());
    }

    #[test]
    fn drop_slot_removes_register() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let state = registered_blob(tape);

        pending.apply_register(SlotNumber(10), track, state, BlobData::Coded(sample_blob()));
        pending.drop_slot(SlotNumber(10));

        assert!(pending.apply_to_track(track, None).is_none());
        assert!(pending.is_empty());
    }

    // Dropping one slot keeps pending updates from other slots for the same track.
    #[test]
    fn drop_slot_keeps_siblings() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let state = registered_blob(tape);

        pending.apply_register(SlotNumber(10), track, state, BlobData::Coded(sample_blob()));
        pending.apply_certify(SlotNumber(11), track);
        pending.drop_slot(SlotNumber(10));

        // Register dropped, but certify remains. With in_store=Some(disk),
        // the certify still upgrades the in-store state to Certified.
        let pending_view = pending
            .apply_to_track(track, Some(state))
            .expect("certify still applied");
        assert_eq!(pending_view.state, TrackState::Certified as u8);
    }

    #[test]
    fn drop_slot_unrelated_is_noop() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let state = registered_blob(tape);

        pending.apply_register(SlotNumber(10), track, state, BlobData::Coded(sample_blob()));
        pending.drop_slot(SlotNumber(99));

        assert_eq!(pending.apply_to_track(track, None), Some(state));
    }

    #[test]
    fn track_data_returns_blob_payload() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let state = registered_blob(tape);
        let blob = sample_blob();

        pending.apply_register(SlotNumber(10), track, state, BlobData::Coded(blob));

        assert_eq!(
            pending.track_data(track),
            Some(BlobData::Coded(blob))
        );
    }

    #[test]
    fn track_data_exposes_raw_payload() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let mut state = registered_blob(tape);
        state.value_kind = ValueKind::Inline as u8;
        state.state = TrackState::Certified as u8;
        let bytes = vec![0xAB; 16];

        pending.apply_register(
            SlotNumber(10),
            track,
            state,
            BlobData::Inline(bytes.clone()),
        );

        assert_eq!(
            pending.track_data(track),
            Some(BlobData::Inline(bytes))
        );
    }

    // track_data returns None after its slot is dropped.
    #[test]
    fn track_data_after_drop() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let state = registered_blob(tape);

        pending.apply_register(
            SlotNumber(10),
            track,
            state,
            BlobData::Coded(sample_blob()),
        );
        pending.drop_slot(SlotNumber(10));

        assert!(pending.track_data(track).is_none());
    }

    // registered_tracks_by_tape returns only pending uncertified tracks.
    #[test]
    fn registered_tracks_pending_only() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let other_tape = Address::new_unique();
        let track = Address::new_unique();
        let other_track = Address::new_unique();
        let state = registered_blob(tape);
        let mut other = registered_blob(other_tape);
        other.track_number = TrackNumber(2);

        pending.apply_register(SlotNumber(10), track, state, BlobData::Coded(sample_blob()));
        pending.apply_register(
            SlotNumber(11),
            other_track,
            other,
            BlobData::Coded(sample_blob()),
        );
        pending.apply_certify(SlotNumber(12), track);

        let tracks = pending.registered_tracks_by_tape(tape);
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].0, track);
        assert_eq!(tracks[0].1.state, TrackState::Certified as u8);
    }

    fn named(name: &[u8], size: u64, content_type: ContentType) -> ReplayTrackObject {
        ReplayTrackObject {
            name: name.to_vec(),
            content_type,
            logical_size: StorageUnits::from_bytes(size),
        }
    }

    // A named object becomes readable on registration and disappears on rollback.
    #[test]
    fn named_object_pending_rollback() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let state = registered_blob(tape);
        let blob = sample_blob();

        pending.apply_register_with_object(
            SlotNumber(10),
            track,
            state,
            BlobData::Coded(blob),
            Some(named(b"index.html", 321, ContentType::TextHtml)),
            Some(1_700_000_000),
        );
        let object = pending
            .named_object(tape, b"index.html")
            .expect("registered coded pending object");
        assert_eq!(object.track_address, track);
        assert_eq!(object.track_number, TrackNumber(0));
        assert_eq!(object.size, 321);
        assert_eq!(object.content_type, ContentType::TextHtml);
        assert_eq!(object.block_time, Some(1_700_000_000));

        pending.drop_slot(SlotNumber(10));
        assert!(pending.named_object(tape, b"index.html").is_none());
    }

    // Named object lookup returns the newest readable track and reverts on rollback.
    #[test]
    fn named_object_overwrite_rollback() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let first_track = Address::new_unique();
        let second_track = Address::new_unique();
        let first = registered_blob(tape);
        let mut second = registered_blob(tape);
        second.track_number = TrackNumber(1);

        pending.apply_register_with_object(
            SlotNumber(10),
            first_track,
            first,
            BlobData::Coded(sample_blob()),
            Some(named(b"app.js", 10, ContentType::TextJavascript)),
            None,
        );
        pending.apply_register_with_object(
            SlotNumber(12),
            second_track,
            second,
            BlobData::Coded(sample_blob()),
            Some(named(b"app.js", 20, ContentType::TextJavascript)),
            None,
        );

        let newest = pending
            .named_object(tape, b"app.js")
            .expect("replacement visible");
        assert_eq!(newest.track_address, second_track);
        assert_eq!(newest.size, 20);

        pending.drop_slot(SlotNumber(12));
        let reverted = pending
            .named_object(tape, b"app.js")
            .expect("older object visible");
        assert_eq!(reverted.track_address, first_track);
        assert_eq!(reverted.size, 10);
    }

    // A certified inline named object is immediately visible.
    #[test]
    fn certified_inline_visible() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let bytes = b"console.log('ready')".to_vec();
        let mut state = registered_blob(tape);
        state.value_kind = ValueKind::Inline as u8;
        state.state = TrackState::Certified as u8;
        state.size = StorageUnits::from_bytes(bytes.len() as u64);
        state.value_hash = tape_crypto::hash::hash(&bytes);

        pending.apply_register_with_object(
            SlotNumber(20),
            track,
            state,
            BlobData::Inline(bytes.clone()),
            Some(named(
                b"assets/app.js",
                bytes.len() as u64,
                ContentType::TextJavascript,
            )),
            None,
        );

        let object = pending
            .named_object(tape, b"assets/app.js")
            .expect("inline object visible at registration");
        assert_eq!(object.track_address, track);
        assert_eq!(object.size, bytes.len() as u64);
        assert_eq!(object.etag, object_etag(&state, None));
    }

    // a registration of a `Chunk` or `Value` leaf resolves to no object and holds no name
    #[test]
    fn unnamed_kinds() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let name = b"assets/app.js";

        for (slot, key_kind) in [(20, KeyKind::Chunk), (30, KeyKind::Value)] {
            let track = Address::new_unique();
            let mut state = registered_blob(tape);
            state.key_kind = key_kind as u8;

            pending.apply_register_with_object(
                SlotNumber(slot),
                track,
                state,
                BlobData::Coded(sample_blob()),
                Some(named(name, 10, ContentType::Unknown)),
                None,
            );
            pending.apply_certify(SlotNumber(slot + 1), track);

            assert!(pending.named_object(tape, name).is_none());
            assert!(pending.get_named_track(tape, Some(&tape_row(1)), name).is_none());
            assert!(pending.get_track_object(track).is_none());
            assert!(pending.apply_to_track(track, None).is_some());
        }
    }

    // a name gives its newest pending registration before any certify, and the certify shows once it lands
    #[test]
    fn named_uncertified() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let first_track = Address::new_unique();
        let second_track = Address::new_unique();
        let first = registered_blob(tape);
        let mut second = registered_blob(tape);
        second.track_number = TrackNumber(1);
        let object = named(b"app.js", 10, ContentType::TextJavascript);
        let row = tape_row(1);

        pending.apply_register_with_object(
            SlotNumber(10),
            first_track,
            first,
            BlobData::Coded(sample_blob()),
            Some(object.clone()),
            None,
        );
        // Under async block certification, a Registered coded track is immediately readable.
        assert_eq!(
            pending.named_object(tape, b"app.js").map(|o| o.track_address),
            Some(first_track),
        );
        assert_eq!(pending.get_named_track(tape, Some(&row), b"app.js"), Some(first));

        pending.apply_register_with_object(
            SlotNumber(11),
            second_track,
            second,
            BlobData::Coded(sample_blob()),
            Some(object),
            None,
        );
        pending.apply_certify(SlotNumber(12), second_track);
        let mut certified = second;
        certified.state = TrackState::Certified as u8;
        assert_eq!(pending.get_named_track(tape, Some(&row), b"app.js"), Some(certified));
        assert_eq!(pending.get_named_track(tape, Some(&row), b"other.js"), None);
        assert_eq!(pending.get_named_track(Address::new_unique(), Some(&row), b"app.js"), None);

        pending.drop_slot(SlotNumber(11));
        assert_eq!(pending.get_named_track(tape, Some(&row), b"app.js"), Some(first));
    }

    // a name gives the write on the tape reserved again at the address, and
    // passes over a higher-numbered write on the tape that was closed
    #[test]
    fn named_reserved_again() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let closed_track = Address::new_unique();
        let reserved_track = Address::new_unique();
        let mut closed = registered_blob(tape);
        closed.track_number = TrackNumber(7);
        let mut reserved = registered_blob(tape);
        reserved.tape_number = TapeNumber(2);
        let object = named(b"app.js", 10, ContentType::TextJavascript);

        pending.apply_register_with_object(
            SlotNumber(10),
            closed_track,
            closed,
            BlobData::Coded(sample_blob()),
            Some(object.clone()),
            None,
        );
        pending.apply_close(SlotNumber(11), tape, TapeNumber(1));
        pending.apply_reserve(SlotNumber(12), tape, tape_row(2));
        pending.apply_register_with_object(
            SlotNumber(13),
            reserved_track,
            reserved,
            BlobData::Coded(sample_blob()),
            Some(object),
            None,
        );
        let row = pending.apply_to_tape(tape, Some(tape_row(1)));

        assert_eq!(row, Some(tape_row(2)));
        assert_eq!(pending.get_named_track(tape, row.as_ref(), b"app.js"), Some(reserved));
        assert_eq!(pending.get_named_track(tape, Some(&tape_row(1)), b"app.js"), Some(closed));
        assert_eq!(pending.get_named_track(tape, None, b"app.js"), None);
    }

    // a name gives nothing for a registration from before a rewind of its tape
    #[test]
    fn named_rewound() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let state = registered_blob(tape);
        let rewound = TapeInfo { tree_start: TrackNumber(1), ..tape_row(1) };

        pending.apply_register_with_object(
            SlotNumber(10),
            track,
            state,
            BlobData::Coded(sample_blob()),
            Some(named(b"app.js", 10, ContentType::TextJavascript)),
            None,
        );

        assert_eq!(pending.get_named_track(tape, Some(&tape_row(1)), b"app.js"), Some(state));
        assert_eq!(pending.get_named_track(tape, Some(&rewound), b"app.js"), None);
    }

    // a pending registration gives its name by the track's address until its slot is dropped
    #[test]
    fn object_by_address() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let object = named(b"index.html", 321, ContentType::TextHtml);

        pending.apply_register_with_object(
            SlotNumber(10),
            track,
            registered_blob(tape),
            BlobData::Coded(sample_blob()),
            Some(object.clone()),
            None,
        );

        assert_eq!(pending.get_track_object(track), Some(object));
        assert_eq!(pending.get_track_object(Address::new_unique()), None);

        pending.drop_slot(SlotNumber(10));
        assert_eq!(pending.get_track_object(track), None);
    }

    // a pending registration is found by its tape and number
    #[test]
    fn address_by_number() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let state = registered_blob(tape);

        pending.apply_register(SlotNumber(10), track, state, BlobData::Coded(sample_blob()));
        let by_number = |tape, tape_number, number| {
            pending.track_address_by_number(tape, tape_number, TrackNumber(number))
        };

        assert_eq!(by_number(tape, state.tape_number, 0), Some(track));
        assert_eq!(by_number(tape, state.tape_number, 1), None);
        assert_eq!(by_number(tape, state.tape_number.next(), 0), None);
        assert_eq!(by_number(Address::new_unique(), state.tape_number, 0), None);

        pending.drop_slot(SlotNumber(10));
        assert_eq!(by_number(tape, state.tape_number, 0), None);
    }

    fn tape_row(id: u64) -> TapeInfo {
        TapeInfo::new(TapeNumber(id), 0, EpochNumber(10), TrackNumber(3))
    }

    // a pending rewind moves the stored row's tree start and rewind_count, resets
    // encryption_index to 0, and dropping its slot puts the row back
    #[test]
    fn pending_rewind() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let mut stored = tape_row(1);
        stored.encryption_index = 4;

        pending.apply_rewind(SlotNumber(10), tape, TapeNumber(1), TrackNumber(3), 2);

        let row = pending.apply_to_tape(tape, Some(stored.clone())).expect("tape row");
        assert_eq!(row.tree_start, TrackNumber(3));
        assert_eq!(row.rewind_count, 2);
        assert_eq!(row.encryption_index, 0);

        // A rewind of another tape number at the address leaves the row alone.
        assert_eq!(pending.apply_to_tape(tape, Some(tape_row(2))), Some(tape_row(2)));
        assert_eq!(pending.apply_to_tape(tape, None), None);

        pending.drop_slot(SlotNumber(10));
        assert_eq!(pending.apply_to_tape(tape, Some(stored.clone())), Some(stored));
    }

    // a pending close hides the stored row, and a reservation pending after
    // it shows the new tape at the address
    #[test]
    fn pending_close_and_reserve() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();

        pending.apply_close(SlotNumber(10), tape, TapeNumber(1));
        assert_eq!(pending.apply_to_tape(tape, Some(tape_row(1))), None);

        pending.apply_reserve(SlotNumber(11), tape, tape_row(2));
        assert_eq!(pending.apply_to_tape(tape, Some(tape_row(1))), Some(tape_row(2)));

        // Once the store has applied both, its row for the new tape wins.
        let stored = TapeInfo { next_track_number: TrackNumber(9), ..tape_row(2) };
        assert_eq!(pending.apply_to_tape(tape, Some(stored.clone())), Some(stored));
    }

    // a pending renew gives the stored row its new expiry, tree start, rewind_count, and resets encryption_index
    #[test]
    fn pending_renew() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let mut stored = tape_row(1);
        stored.encryption_index = 5;

        pending.apply_renew(SlotNumber(10), tape, TapeNumber(1), EpochNumber(20), TrackNumber(3), 3);

        let row = pending.apply_to_tape(tape, Some(stored)).expect("tape row");
        assert_eq!(row.end_epoch, EpochNumber(20));
        assert_eq!(row.tree_start, TrackNumber(3));
        assert_eq!(row.rewind_count, 3);
        assert_eq!(row.encryption_index, 0);
    }

    // an update to a tape whose reservation is pending keeps a rewind that is
    // pending too
    #[test]
    fn pending_update_after_rewind() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let delegate = Address::new_unique();

        pending.apply_reserve(SlotNumber(10), tape, tape_row(1));
        pending.apply_rewind(SlotNumber(11), tape, TapeNumber(1), TrackNumber(5), 1);
        pending.apply_set_delegate(SlotNumber(12), tape, delegate);

        let row = pending.apply_to_tape(tape, None).expect("tape row");
        assert_eq!(row.tree_start, TrackNumber(5));
        assert_eq!(row.rewind_count, 1);
        assert_eq!(row.delegate, delegate);
    }

    // RotateKey and SetDelegate fold on top of already-finalized tapes and roll back on drop_slot
    #[test]
    fn pending_rotate_and_delegate() {
        let pending = PendingTracks::new();
        let tape = Address::new_unique();
        let delegate = Address::new_unique();
        let stored = tape_row(1);

        pending.apply_set_delegate(SlotNumber(10), tape, delegate);
        pending.apply_advance_encryption_index(SlotNumber(11), tape, 2);

        let row = pending.apply_to_tape(tape, Some(stored.clone())).expect("tape row");
        assert_eq!(row.delegate, delegate);
        assert_eq!(row.encryption_index, 2);

        // A later pending rewind resets encryption_index to 0 while keeping the delegate.
        pending.apply_rewind(SlotNumber(12), tape, TapeNumber(1), TrackNumber(4), 1);
        let rewound = pending.apply_to_tape(tape, Some(stored.clone())).expect("tape row");
        assert_eq!(rewound.rewind_count, 1);
        assert_eq!(rewound.encryption_index, 0);
        assert_eq!(rewound.delegate, delegate);

        // Dropping slot 12 restores the pre-rewind encryption_index.
        pending.drop_slot(SlotNumber(12));
        let restored = pending.apply_to_tape(tape, Some(stored.clone())).expect("tape row");
        assert_eq!(restored.rewind_count, 0);
        assert_eq!(restored.encryption_index, 2);
        assert_eq!(restored.delegate, delegate);

        // Dropping slots 10 and 11 reverts to stored.
        pending.drop_slot(SlotNumber(11));
        pending.drop_slot(SlotNumber(10));
        assert_eq!(pending.apply_to_tape(tape, Some(stored.clone())), Some(stored));
    }

    // Pending share overlay merges with TapeStore, filters inactive rows, and rolls back on drop_slot
    #[test]
    fn pending_shares_overlay() {
        use tape_store_memory::MemoryStore;

        let store = TapeStore::new(MemoryStore::new());
        let pending = PendingTracks::new();
        let tape_a = Address::new_unique();
        let tape_b = Address::new_unique();
        let alice = Address::new_unique();
        let bob = Address::new_unique();
        let now = 1_800_000_000i64;

        store.put_tape(tape_a, tape_row(1)).unwrap();
        // tape_b only exists in pending (confirmed reserve)
        pending.apply_reserve(SlotNumber(9), tape_b, tape_row(2));

        let k_stored = ShareKey::new(tape_a, alice, Hash::from([1u8; 32]));
        let r_stored = ShareRecord {
            tape_number: TapeNumber(1),
            tape_rewind_count: 0,
            signer: Address::new_unique(),
            rent_payer: Address::new_unique(),
            expiry: now + 100,
        };
        let k_expired = ShareKey::new(tape_a, alice, Hash::from([2u8; 32]));
        let r_expired = ShareRecord { expiry: now, ..r_stored };
        let k_stale_gen = ShareKey::new(tape_a, bob, Hash::from([3u8; 32]));
        let r_stale_gen = ShareRecord { tape_rewind_count: 99, ..r_stored };

        store.put_share(k_stored, r_stored).unwrap();
        store.put_share(k_expired, r_expired).unwrap();
        store.put_share(k_stale_gen, r_stale_gen).unwrap();

        let k_pending_a = ShareKey::new(tape_a, bob, Hash::from([4u8; 32]));
        let r_pending_a = ShareRecord { expiry: now + 200, ..r_stored };
        let k_pending_b = ShareKey::new(tape_b, alice, Hash::from([5u8; 32]));
        let r_pending_b = ShareRecord {
            tape_number: TapeNumber(2),
            tape_rewind_count: 0,
            expiry: now + 300,
            ..r_stored
        };

        pending.apply_share_created(SlotNumber(10), k_pending_a, r_pending_a);
        pending.apply_share_created(SlotNumber(10), k_pending_b, r_pending_b);

        // By tape: sees stored active + pending active, hides expired & wrong rewind_count.
        let tape_a_shares = pending.active_shares_by_tape(&store, tape_a, now).unwrap();
        assert_eq!(tape_a_shares.len(), 2);
        assert!(tape_a_shares.contains(&(k_stored, r_stored)));
        assert!(tape_a_shares.contains(&(k_pending_a, r_pending_a)));

        // By tape and reader: exact slice per reader.
        assert_eq!(
            pending.active_shares_by_tape_and_reader(&store, tape_a, alice, now).unwrap(),
            vec![(k_stored, r_stored)]
        );
        assert_eq!(
            pending.active_shares_by_tape_and_reader(&store, tape_a, bob, now).unwrap(),
            vec![(k_pending_a, r_pending_a)]
        );

        // By reader across both finalized tape_a and pending tape_b.
        let alice_shares = pending.active_shares_by_reader(&store, alice, now).unwrap();
        assert_eq!(alice_shares.len(), 2);
        assert!(alice_shares.contains(&(k_stored, r_stored)));
        assert!(alice_shares.contains(&(k_pending_b, r_pending_b)));

        // Pending close hides the stored share immediately.
        pending.apply_share_closed(SlotNumber(11), k_stored);
        assert!(
            pending
                .active_shares_by_tape_and_reader(&store, tape_a, alice, now)
                .unwrap()
                .is_empty()
        );

        // Rolling back slot 11 restores k_stored.
        pending.drop_slot(SlotNumber(11));
        assert_eq!(
            pending.active_shares_by_tape_and_reader(&store, tape_a, alice, now).unwrap(),
            vec![(k_stored, r_stored)]
        );

        // Pending rewind on tape_a invalidates all gen-0 shares at confirmed latency.
        pending.apply_rewind(SlotNumber(12), tape_a, TapeNumber(1), TrackNumber(4), 1);
        assert!(pending.active_shares_by_tape(&store, tape_a, now).unwrap().is_empty());
        assert_eq!(
            pending.active_shares_by_reader(&store, alice, now).unwrap(),
            vec![(k_pending_b, r_pending_b)]
        );

        // Rolling back slot 12 restores tape_a's shares; rolling back slot 10 drops pending creates.
        pending.drop_slot(SlotNumber(12));
        pending.drop_slot(SlotNumber(10));
        assert_eq!(
            pending.active_shares_by_tape(&store, tape_a, now).unwrap(),
            vec![(k_stored, r_stored)]
        );
        assert_eq!(
            pending.active_shares_by_reader(&store, alice, now).unwrap(),
            vec![(k_stored, r_stored)]
        );
    }
}
