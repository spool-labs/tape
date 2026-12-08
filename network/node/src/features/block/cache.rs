//! Bounded in-memory caches for verified track receipts and block receipt bundles.

use std::collections::{HashMap, VecDeque};

use tape_blocks::compute_receipts_root;
use tape_core::block::BlockTrackEntry;
use tape_core::erasure::MAX_GROUP_SIZE;
use tape_core::spooler::GroupIndex;
use tape_core::types::{EpochNumber, SpoolMask};
use tape_crypto::{Address, Hash};
use tape_protocol::api::SignedTrackReceipt;

const MAX_TRACKS_PER_GROUP: usize = 4_096;
const MAX_BLOCK_RECEIPTS: usize = 512;
const MAX_OUTBOUND_QUEUE: usize = 4_096;

/// Verified receipts collected for one uncertified track in `(epoch, group)`.
#[derive(Clone, Debug)]
pub struct TrackReceiptBook {
    pub value_hash: Hash,
    pub sigs: [Option<[u8; 64]>; MAX_GROUP_SIZE],
    pub signer_mask: SpoolMask,
}

impl TrackReceiptBook {
    fn new(value_hash: Hash) -> Self {
        Self {
            value_hash,
            sigs: [None; MAX_GROUP_SIZE],
            signer_mask: SpoolMask::empty(),
        }
    }

    fn insert(&mut self, spool_index: u8, signature: [u8; 64]) -> bool {
        let idx = usize::from(spool_index);
        if idx >= MAX_GROUP_SIZE {
            return false;
        }
        if self.sigs[idx].is_some() {
            return false;
        }
        self.sigs[idx] = Some(signature);
        self.signer_mask.insert(spool_index);
        true
    }
}

#[derive(Default)]
pub struct BlockCertCache {
    /// Verified receipts indexed by `(epoch, group) -> track -> TrackReceiptBook`.
    receipts: HashMap<(EpochNumber, GroupIndex), HashMap<Address, TrackReceiptBook>>,

    /// Local receipt verification result per `(epoch, group, block_id)`.
    verified_blocks: HashMap<(EpochNumber, GroupIndex, Hash), bool>,

    /// Recent block receipt bundles served by `GET /v1/blocks/{block_id}`.
    block_receipts: HashMap<Hash, Vec<SignedTrackReceipt>>,
    block_receipt_order: VecDeque<Hash>,

    /// Local receipts queued for batched push to the 19 group peers.
    outbound: Vec<SignedTrackReceipt>,
}

impl BlockCertCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a cryptographically verified receipt. Returns `true` if newly added.
    pub fn insert_receipt(&mut self, receipt: SignedTrackReceipt) -> bool {
        if usize::from(receipt.spool_index) >= MAX_GROUP_SIZE {
            return false;
        }
        let group_map = self.receipts.entry((receipt.epoch, receipt.group)).or_default();
        if !group_map.contains_key(&receipt.track) && group_map.len() >= MAX_TRACKS_PER_GROUP {
            return false;
        }
        let book = group_map
            .entry(receipt.track)
            .or_insert_with(|| TrackReceiptBook::new(receipt.value_hash));
        if book.value_hash != receipt.value_hash {
            return false;
        }
        book.insert(receipt.spool_index, receipt.signature)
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
    pub fn ready_tracks(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        certify: u32,
    ) -> Vec<(Address, Hash, SpoolMask)> {
        let Some(group_map) = self.receipts.get(&(epoch, group)) else {
            return Vec::new();
        };
        let mut ready: Vec<(Address, Hash, SpoolMask)> = group_map
            .iter()
            .filter(|(_, book)| u32::from(book.signer_mask.count()) >= certify)
            .map(|(&track, book)| (track, book.value_hash, book.signer_mask))
            .collect();
        ready.sort_by_key(|(track, _, _)| *track);
        ready
    }

    /// Compute the canonical `receipts_root` for `entries` from cached verified receipts.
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

    pub fn store_block_receipts(&mut self, block_id: Hash, receipts: Vec<SignedTrackReceipt>) {
        if self.block_receipts.contains_key(&block_id) {
            return;
        }
        if self.block_receipt_order.len() >= MAX_BLOCK_RECEIPTS {
            if let Some(evicted) = self.block_receipt_order.pop_front() {
                self.block_receipts.remove(&evicted);
            }
        }
        self.block_receipt_order.push_back(block_id);
        self.block_receipts.insert(block_id, receipts);
    }

    pub fn get_block_receipts(&self, block_id: &Hash) -> Option<Vec<SignedTrackReceipt>> {
        self.block_receipts.get(block_id).cloned()
    }

    pub fn set_block_validity(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        valid: bool,
    ) {
        self.verified_blocks.insert((epoch, group, block_id), valid);
    }

    pub fn block_validity(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: &Hash,
    ) -> Option<bool> {
        self.verified_blocks.get(&(epoch, group, *block_id)).copied()
    }

    pub fn queue_outbound(&mut self, receipt: SignedTrackReceipt) {
        if self.outbound.len() < MAX_OUTBOUND_QUEUE {
            self.outbound.push(receipt);
        }
    }

    pub fn drain_outbound(&mut self) -> Vec<SignedTrackReceipt> {
        std::mem::take(&mut self.outbound)
    }

    pub fn remove_track(&mut self, epoch: EpochNumber, group: GroupIndex, track: &Address) {
        if let Some(group_map) = self.receipts.get_mut(&(epoch, group)) {
            group_map.remove(track);
        }
    }

    pub fn prune_before_epoch(&mut self, min_epoch: EpochNumber) {
        self.receipts.retain(|&(epoch, _), _| epoch >= min_epoch);
        self.verified_blocks
            .retain(|&(epoch, _, _), _| epoch >= min_epoch);
    }
}
