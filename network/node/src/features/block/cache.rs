//! Bounded in-memory caches for verified track receipts and block receipt bundles.
//!
//! # Core Verification Invariant
//!
//! A block `B` is valid iff this node holds **any** cryptographically valid receipt
//! bundle matching `B.tracks` whose canonical hash equals `B.receipts_root`.
//!
//! - [`TrackReceiptBook`] (gossiped per-track receipts) is strictly a **0-RPC fast-path
//!   cache** for assembling `B`'s bundle locally. Neither Ed25519 nor post-quantum
//!   signatures are unique against a Byzantine signer, so a local `receipts_root`
//!   mismatch is a fast-path miss — never proof that `B` is invalid.
//! - Absence of a bundle (missing receipts, local root mismatch, or a failed/bad peer
//!   pull) leaves `B` in [`BlockVerdict::Pending`] — never permanently `Invalid` — so
//!   `B` is retried against `B`'s proposer and any endorsing descendant leader in the DAG.
//! - Valid receipt bundles for unfinalized blocks stay pinned in `block_receipts` until
//!   finality so every honest endorser can always serve `GET /v1/blocks/{B}` to peers.

use std::collections::{HashMap, HashSet, VecDeque};

use tape_blocks::compute_receipts_root;
use tape_core::block::BlockTrackEntry;
use tape_core::erasure::MAX_GROUP_SIZE;
use tape_core::spooler::GroupIndex;
use tape_core::types::{EpochNumber, SpoolMask};
use tape_crypto::{Address, Hash};
use tape_protocol::api::SignedTrackReceipt;

pub const MAX_TRACKS_PER_GROUP: usize = 4_096;
pub const MAX_UNKNOWN_TRACKS_PER_GROUP: usize = 256;
const MAX_BLOCK_RECEIPTS: usize = 512;
pub const MAX_OUTBOUND_QUEUE: usize = 4_096;
const DEFAULT_CERTIFY_THRESHOLD: u8 = 14;

/// Local receipt-verification verdict for a proposed block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockVerdict {
    /// Verified against a valid receipt bundle matching `receipts_root` (or finalized).
    Valid,
    /// Missing receipts, local fast-path root mismatch, or failed/bad pull.
    /// Never treated as permanent invalidity; retried against the proposer and
    /// endorsing descendant leaders in the DAG.
    Pending,
    /// Objectively/structurally invalid on-chain payload (e.g., `signer_mask` below
    /// quorum, non-zero `receipts_root` on empty block, or track from another epoch).
    Invalid,
}

/// Verified receipts collected for one uncertified track in `(epoch, group)`.
#[derive(Clone, Debug)]
pub struct TrackReceiptBook {
    pub value_hash: Hash,
    pub sigs: [Option<[u8; 64]>; MAX_GROUP_SIZE],
    pub signer_mask: SpoolMask,
    pub last_touched: u64,
}

impl TrackReceiptBook {
    fn new(value_hash: Hash, touch_seq: u64) -> Self {
        Self {
            value_hash,
            sigs: [None; MAX_GROUP_SIZE],
            signer_mask: SpoolMask::empty(),
            last_touched: touch_seq,
        }
    }

    fn insert(&mut self, spool_index: u8, signature: [u8; 64], touch_seq: u64) -> bool {
        let idx = usize::from(spool_index);
        if idx >= MAX_GROUP_SIZE {
            return false;
        }
        if self.sigs[idx].is_some() {
            return false;
        }
        self.sigs[idx] = Some(signature);
        self.signer_mask.insert(spool_index);
        self.last_touched = touch_seq;
        true
    }
}

#[derive(Clone, Debug)]
struct BlockReceiptBundle {
    epoch: EpochNumber,
    receipts: Vec<SignedTrackReceipt>,
    finalized: bool,
}

pub struct BlockCertCache {
    certify: u8,
    touch_seq: u64,

    /// Verified receipts for known current-epoch `Registered` tracks,
    /// indexed by `(epoch, group) -> track -> TrackReceiptBook`.
    receipts: HashMap<(EpochNumber, GroupIndex), HashMap<Address, TrackReceiptBook>>,

    /// Tiny, FIFO-evicting staging buffer for verified receipts whose `TrackWrite`
    /// has not yet appeared in local `store` or `pending` (e.g. slight RPC ingest lag).
    /// Isolated from `receipts` so bogus/unknown track addresses can never fill the main cache.
    unknown_receipts: HashMap<(EpochNumber, GroupIndex), HashMap<Address, TrackReceiptBook>>,

    /// Spools caught producing two distinct valid signatures for the same `(epoch, group, track)`.
    /// Excluded from newly proposed `signer_mask`s whenever `>= certify` other signers exist.
    equivocators: HashMap<(EpochNumber, GroupIndex), SpoolMask>,

    /// Local receipt verification verdict per `(epoch, group, block_id)`.
    verified_blocks: HashMap<(EpochNumber, GroupIndex, Hash), BlockVerdict>,

    /// Verified block receipt bundles served by `GET /v1/blocks/{block_id}`.
    /// Unfinalized bundles are pinned until finality so honest endorsers can always serve them.
    block_receipts: HashMap<Hash, BlockReceiptBundle>,
    block_receipt_order: VecDeque<Hash>,

    /// Local receipts queued for batched push to the 19 group peers.
    outbound: Vec<SignedTrackReceipt>,

    /// Dedup set for locally signed receipts already queued for outbound broadcast.
    sent_local: HashSet<(EpochNumber, GroupIndex, Address, u8)>,
}

impl Default for BlockCertCache {
    fn default() -> Self {
        Self::with_certify(DEFAULT_CERTIFY_THRESHOLD)
    }
}

impl BlockCertCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_certify(certify: u8) -> Self {
        Self {
            certify: certify.max(1),
            touch_seq: 0,
            receipts: HashMap::new(),
            unknown_receipts: HashMap::new(),
            equivocators: HashMap::new(),
            verified_blocks: HashMap::new(),
            block_receipts: HashMap::new(),
            block_receipt_order: VecDeque::new(),
            outbound: Vec::new(),
            sent_local: HashSet::new(),
        }
    }

    fn next_touch(&mut self) -> u64 {
        self.touch_seq = self.touch_seq.wrapping_add(1);
        self.touch_seq
    }

    /// Insert a cryptographically verified receipt for a known current-epoch `Registered` track.
    ///
    /// When the per-group cache reaches [`MAX_TRACKS_PER_GROUP`], evicts the incomplete
    /// (`signer_mask.count() < certify`) entry with the fewest receipts (oldest first) so
    /// abandoned/low-receipt tracks can never starve new tracks.
    pub fn insert_receipt(&mut self, receipt: SignedTrackReceipt) -> bool {
        if usize::from(receipt.spool_index) >= MAX_GROUP_SIZE {
            return false;
        }
        let touch = self.next_touch();
        let certify = self.certify;
        let group_map = self.receipts.entry((receipt.epoch, receipt.group)).or_default();
        if !group_map.contains_key(&receipt.track) && group_map.len() >= MAX_TRACKS_PER_GROUP {
            let victim = group_map
                .iter()
                .filter(|(_, book)| book.signer_mask.count() < certify)
                .min_by_key(|(_, book)| (book.signer_mask.count(), book.last_touched))
                .map(|(&track, _)| track);
            let Some(victim) = victim else {
                return false;
            };
            group_map.remove(&victim);
        }
        let book = group_map
            .entry(receipt.track)
            .or_insert_with(|| TrackReceiptBook::new(receipt.value_hash, touch));
        if book.value_hash != receipt.value_hash {
            return false;
        }
        book.insert(receipt.spool_index, receipt.signature, touch)
    }

    /// Stage a verified receipt whose track is not yet visible in local `store`/`pending`.
    /// Evicts the oldest staged entry once [`MAX_UNKNOWN_TRACKS_PER_GROUP`] is reached.
    pub fn insert_unknown_receipt(&mut self, receipt: SignedTrackReceipt) -> bool {
        if usize::from(receipt.spool_index) >= MAX_GROUP_SIZE {
            return false;
        }
        let touch = self.next_touch();
        let group_map = self
            .unknown_receipts
            .entry((receipt.epoch, receipt.group))
            .or_default();
        if !group_map.contains_key(&receipt.track)
            && group_map.len() >= MAX_UNKNOWN_TRACKS_PER_GROUP
        {
            if let Some(victim) = group_map
                .iter()
                .min_by_key(|(_, book)| book.last_touched)
                .map(|(&track, _)| track)
            {
                group_map.remove(&victim);
            }
        }
        let book = group_map
            .entry(receipt.track)
            .or_insert_with(|| TrackReceiptBook::new(receipt.value_hash, touch));
        if book.value_hash != receipt.value_hash {
            return false;
        }
        book.insert(receipt.spool_index, receipt.signature, touch)
    }

    /// List all staged unknown tracks in `(epoch, group)` so `BlockManager` can promote
    /// or drop them once their registration appears in `store`/`pending`.
    pub fn unknown_tracks(&self, epoch: EpochNumber, group: GroupIndex) -> Vec<(Address, Hash)> {
        self.unknown_receipts
            .get(&(epoch, group))
            .map(|m| m.iter().map(|(&track, book)| (track, book.value_hash)).collect())
            .unwrap_or_default()
    }

    /// Promote all staged receipts for `track` into the main `receipts` map.
    pub fn promote_unknown_track(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        track: &Address,
    ) -> usize {
        let Some(book) = self
            .unknown_receipts
            .get_mut(&(epoch, group))
            .and_then(|m| m.remove(track))
        else {
            return 0;
        };
        let mut promoted = 0usize;
        for spool in book.signer_mask.iter_spools() {
            if let Some(signature) = book.sigs[usize::from(spool)] {
                let receipt = SignedTrackReceipt {
                    epoch,
                    group,
                    spool_index: spool,
                    track: *track,
                    value_hash: book.value_hash,
                    signature,
                };
                if self.insert_receipt(receipt) {
                    promoted += 1;
                }
            }
        }
        promoted
    }

    /// Discard staged unknown receipts for a track that turned out to be stale/obsolete.
    pub fn drop_unknown_track(&mut self, epoch: EpochNumber, group: GroupIndex, track: &Address) {
        if let Some(group_map) = self.unknown_receipts.get_mut(&(epoch, group)) {
            group_map.remove(track);
        }
    }

    /// Record a spool caught producing two distinct valid signatures for the same receipt message.
    /// Returns `true` if this spool was newly flagged in `(epoch, group)`.
    pub fn record_equivocator(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        spool_index: u8,
    ) -> bool {
        self.equivocators
            .entry((epoch, group))
            .or_insert_with(SpoolMask::empty)
            .insert(spool_index)
    }

    pub fn is_equivocator(&self, epoch: EpochNumber, group: GroupIndex, spool_index: u8) -> bool {
        self.equivocators
            .get(&(epoch, group))
            .is_some_and(|mask| mask.contains(spool_index))
    }

    pub fn get_sig(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        track: &Address,
        spool_index: u8,
    ) -> Option<&[u8]> {
        let idx = usize::from(spool_index);
        if idx >= MAX_GROUP_SIZE {
            return None;
        }
        self.receipts
            .get(&(epoch, group))?
            .get(track)?
            .sigs[idx]
            .as_ref()
            .map(|sig| sig.as_slice())
    }

    /// Return `(track, value_hash, signer_mask)` for all tracks in `(epoch, group)`
    /// with at least `certify` verified receipts, sorted deterministically by `Address`.
    ///
    /// Spools caught equivocating in `(epoch, group)` are excluded from `signer_mask`
    /// whenever at least `certify` non-equivocating signers exist.
    pub fn ready_tracks(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        certify: u32,
    ) -> Vec<(Address, Hash, SpoolMask)> {
        let Some(group_map) = self.receipts.get(&(epoch, group)) else {
            return Vec::new();
        };
        let equiv = self
            .equivocators
            .get(&(epoch, group))
            .copied()
            .unwrap_or_else(SpoolMask::empty);
        let has_equiv = equiv.count() > 0;

        let mut ready: Vec<(Address, Hash, SpoolMask)> = group_map
            .iter()
            .filter(|(_, book)| u32::from(book.signer_mask.count()) >= certify)
            .map(|(&track, book)| {
                let mask = if has_equiv {
                    let mut clean = SpoolMask::empty();
                    for spool in book.signer_mask.iter_spools() {
                        if !equiv.contains(spool) {
                            clean.insert(spool);
                        }
                    }
                    if u32::from(clean.count()) >= certify {
                        clean
                    } else {
                        book.signer_mask
                    }
                } else {
                    book.signer_mask
                };
                (track, book.value_hash, mask)
            })
            .collect();
        ready.sort_by_key(|(track, _, _)| *track);
        ready
    }

    /// Compute the canonical `receipts_root` for `entries` from cached verified receipts
    /// (the 0-RPC fast-path guess).
    pub fn compute_receipts_root(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        entries: &[BlockTrackEntry],
    ) -> Option<Hash> {
        compute_receipts_root(entries, |track, spool| {
            self.get_sig(epoch, group, track, spool)
        })
    }

    /// Gather the exact `SignedTrackReceipt` list backing `entries` from cached receipts.
    pub fn collect_block_receipts(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        entries: &[BlockTrackEntry],
    ) -> Option<Vec<SignedTrackReceipt>> {
        let group_map = self.receipts.get(&(epoch, group))?;
        let mut out = Vec::new();
        for entry in entries {
            let book = group_map.get(&entry.track)?;
            for spool in entry.signer_mask.iter_spools() {
                let sig = book.sigs[usize::from(spool)]?;
                out.push(SignedTrackReceipt {
                    epoch,
                    group,
                    spool_index: spool,
                    track: entry.track,
                    value_hash: book.value_hash,
                    signature: sig,
                });
            }
        }
        Some(out)
    }

    /// Cache the verified receipt bundle backing `block_id` for `GET /v1/blocks/{block_id}`.
    ///
    /// Unfinalized bundles are pinned until [`Self::mark_block_finalized`] (or epoch pruning)
    /// so every honest endorser remains able to serve the bundle to peers.
    pub fn store_block_receipts(
        &mut self,
        epoch: EpochNumber,
        block_id: Hash,
        receipts: Vec<SignedTrackReceipt>,
    ) {
        if self.block_receipts.contains_key(&block_id) {
            return;
        }
        self.block_receipt_order.push_back(block_id);
        self.block_receipts.insert(
            block_id,
            BlockReceiptBundle {
                epoch,
                receipts,
                finalized: false,
            },
        );
        self.evict_finalized_block_receipts();
    }

    /// Mark `block_id` as finalized: sets its verdict to `Valid`, unpins its receipt bundle
    /// for bounded eviction, and prunes its certified tracks from the receipt caches.
    pub fn mark_block_finalized(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        tracks: &[BlockTrackEntry],
    ) {
        self.verified_blocks
            .insert((epoch, group, block_id), BlockVerdict::Valid);
        if let Some(bundle) = self.block_receipts.get_mut(&block_id) {
            bundle.finalized = true;
        }
        for entry in tracks {
            self.remove_track(epoch, group, &entry.track);
        }
        self.evict_finalized_block_receipts();
    }

    fn evict_finalized_block_receipts(&mut self) {
        if self.block_receipts.len() <= MAX_BLOCK_RECEIPTS {
            return;
        }
        let mut to_evict = self.block_receipts.len() - MAX_BLOCK_RECEIPTS;
        let mut i = 0;
        while to_evict > 0 && i < self.block_receipt_order.len() {
            let id = self.block_receipt_order[i];
            let can_evict = self
                .block_receipts
                .get(&id)
                .is_none_or(|bundle| bundle.finalized);
            if can_evict {
                self.block_receipt_order.remove(i);
                self.block_receipts.remove(&id);
                to_evict -= 1;
            } else {
                i += 1;
            }
        }
    }

    pub fn get_block_receipts(&self, block_id: &Hash) -> Option<Vec<SignedTrackReceipt>> {
        self.block_receipts
            .get(block_id)
            .map(|bundle| bundle.receipts.clone())
    }

    pub fn set_block_verdict(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        verdict: BlockVerdict,
    ) {
        self.verified_blocks.insert((epoch, group, block_id), verdict);
    }

    pub fn block_verdict(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: &Hash,
    ) -> Option<BlockVerdict> {
        self.verified_blocks.get(&(epoch, group, *block_id)).copied()
    }

    /// Returns `true` if this node has not yet queued a local outbound receipt for
    /// `(epoch, group, track, spool_index)` and marks it as queued.
    pub fn mark_local_sent(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        track: Address,
        spool_index: u8,
    ) -> bool {
        self.sent_local.insert((epoch, group, track, spool_index))
    }

    pub fn queue_outbound(&mut self, receipt: SignedTrackReceipt) {
        if self.outbound.len() < MAX_OUTBOUND_QUEUE {
            self.outbound.push(receipt);
        }
    }

    pub fn outbound_len(&self) -> usize {
        self.outbound.len()
    }

    pub fn drain_outbound(&mut self) -> Vec<SignedTrackReceipt> {
        std::mem::take(&mut self.outbound)
    }

    pub fn remove_track(&mut self, epoch: EpochNumber, group: GroupIndex, track: &Address) {
        if let Some(group_map) = self.receipts.get_mut(&(epoch, group)) {
            group_map.remove(track);
        }
        if let Some(group_map) = self.unknown_receipts.get_mut(&(epoch, group)) {
            group_map.remove(track);
        }
        self.sent_local
            .retain(|&(e, g, t, _)| !(e == epoch && g == group && t == *track));
    }

    pub fn prune_before_epoch(&mut self, min_epoch: EpochNumber) {
        self.receipts.retain(|&(epoch, _), _| epoch >= min_epoch);
        self.unknown_receipts
            .retain(|&(epoch, _), _| epoch >= min_epoch);
        self.equivocators
            .retain(|&(epoch, _), _| epoch >= min_epoch);
        self.verified_blocks
            .retain(|&(epoch, _, _), _| epoch >= min_epoch);
        self.sent_local
            .retain(|&(epoch, _, _, _)| epoch >= min_epoch);
        self.block_receipts
            .retain(|_, bundle| bundle.epoch >= min_epoch);
        self.block_receipt_order
            .retain(|id| self.block_receipts.contains_key(id));
    }

    #[cfg(test)]
    pub fn tracked_count(&self, epoch: EpochNumber, group: GroupIndex) -> usize {
        self.receipts
            .get(&(epoch, group))
            .map_or(0, HashMap::len)
    }

    #[cfg(test)]
    pub fn unknown_count(&self, epoch: EpochNumber, group: GroupIndex) -> usize {
        self.unknown_receipts
            .get(&(epoch, group))
            .map_or(0, HashMap::len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pins_unfinalized_bundles() {
        let mut cache = BlockCertCache::with_certify(14);
        let epoch = EpochNumber(2);
        let group = GroupIndex(0);

        let pinned_id = Hash::from([0xAA; 32]);
        cache.store_block_receipts(epoch, pinned_id, Vec::new());

        // Add more than MAX_BLOCK_RECEIPTS finalized blocks afterward.
        for i in 0..(MAX_BLOCK_RECEIPTS + 32) {
            let mut bytes = [0u8; 32];
            bytes[..8].copy_from_slice(&(i as u64).to_le_bytes());
            let id = Hash::from(bytes);
            cache.store_block_receipts(epoch, id, Vec::new());
            cache.mark_block_finalized(epoch, group, id, &[]);
        }

        // Unfinalized block must still be pinned and servable.
        assert!(
            cache.get_block_receipts(&pinned_id).is_some(),
            "unfinalized block receipt bundle must not be evicted before finality"
        );

        // Once finalized, it becomes eligible for eviction.
        cache.mark_block_finalized(epoch, group, pinned_id, &[]);
        let extra = Hash::from([0xBB; 32]);
        cache.store_block_receipts(epoch, extra, Vec::new());
        assert!(cache.get_block_receipts(&pinned_id).is_none());
    }
}
