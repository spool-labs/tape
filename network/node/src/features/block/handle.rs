//! Shared handle bridging HTTP/Spool slice persistence and peer receipt endpoints
//! with `BlockManager`.

use std::sync::{Arc, Mutex};

use tape_core::block::receipt_message;
use tape_core::spooler::{GroupFold, VirtualGroup};
use tape_core::types::EpochNumber;
use tape_crypto::ed25519::Keypair;
use tape_crypto::{Address, Hash};
use tape_protocol::api::SignedTrackReceipt;
use tape_protocol::{EpochBundle, ProtocolState};
use tokio::sync::{mpsc, Notify};

use crate::features::block::cache::BlockCertCache;

const INCOMING_RECEIPT_CHANNEL_CAPACITY: usize = 1_024;

/// One batch of receipts pushed by an authenticated active peer.
#[derive(Debug)]
pub struct IncomingReceipts {
    pub sender: Address,
    pub receipts: Vec<SignedTrackReceipt>,
}

pub struct BlockHandle {
    node_address: Address,
    vote_keypair: Arc<Keypair>,
    cache: Arc<Mutex<BlockCertCache>>,
    outbound_notify: Arc<Notify>,
    incoming_tx: mpsc::Sender<IncomingReceipts>,
    incoming_rx: Mutex<Option<mpsc::Receiver<IncomingReceipts>>>,
}

impl BlockHandle {
    pub fn new(node_address: Address, vote_keypair: Arc<Keypair>, certify: u8) -> Self {
        let cache = BlockCertCache::with_certify(certify);
        let (incoming_tx, incoming_rx) = mpsc::channel(INCOMING_RECEIPT_CHANNEL_CAPACITY);

        Self {
            node_address,
            vote_keypair,
            cache: Arc::new(Mutex::new(cache)),
            outbound_notify: Arc::new(Notify::new()),
            incoming_tx,
            incoming_rx: Mutex::new(Some(incoming_rx)),
        }
    }

    /// Deterministically sign a receipt (with `vote_authority`) for a slice
    /// this node has durably persisted, store it locally, and queue it for batched
    /// push to the 19 group peers.
    ///
    /// No-op if `epoch` is not the current epoch or this node does not own `(live_group, leaf_pos)`.
    pub fn record_local_slice(
        &self,
        state: &ProtocolState,
        epoch: EpochNumber,
        track: Address,
        virtual_group: VirtualGroup,
        leaf_pos: usize,
        value_hash: Hash,
    ) {
        if epoch.is_zero() || state.current.epoch.id != epoch {
            return;
        }
        let _ = self.record_local_slice_for_bundle(
            &state.current,
            track,
            virtual_group,
            leaf_pos,
            value_hash,
        );
    }

    /// Deterministically sign a receipt (with `vote_authority`) for a slice durably
    /// persisted on disk under `bundle`'s epoch and group assignment, store it locally,
    /// and queue it for batched push to group peers.
    ///
    /// Returns `true` if a new local receipt was inserted or queued for outbound broadcast.
    /// No-op (`false`) if `bundle.epoch.id` is zero or this node does not own `(live_group, leaf_pos)`.
    pub(crate) fn record_local_slice_for_bundle(
        &self,
        bundle: &EpochBundle,
        track: Address,
        virtual_group: VirtualGroup,
        leaf_pos: usize,
        value_hash: Hash,
    ) -> bool {
        let epoch = bundle.epoch.id;
        if epoch.is_zero() {
            return false;
        }
        let Some(fold) = GroupFold::new(bundle.epoch.total_groups) else {
            return false;
        };
        let live_group = fold.live_group(virtual_group);
        let owns_spool = bundle
            .groups()
            .iter()
            .find(|g| g.id == live_group)
            .and_then(|g| g.spools.get(leaf_pos))
            .is_some_and(|s| s.node == self.node_address);
        if !owns_spool {
            return false;
        }

        let spool_index = leaf_pos as u8;
        let msg = receipt_message(epoch, live_group, &track);
        let sig = self.vote_keypair.sign(msg.as_ref());

        let receipt = SignedTrackReceipt {
            epoch,
            group: live_group,
            spool_index,
            track,
            value_hash,
            signature: sig.to_bytes(),
        };

        let queued = {
            let mut cache = self.cache.lock().expect("block cert cache lock poisoned");
            let inserted = cache.insert_receipt(receipt.clone());
            // Always broadcast our own fresh receipt even if the local receipt cache
            // is saturated with ready tracks (deduped per `(epoch, group, track, spool)`).
            let newly_sent = cache.mark_local_sent(epoch, live_group, track, spool_index);
            if inserted || newly_sent {
                cache.queue_outbound(receipt);
                true
            } else {
                false
            }
        };

        if queued {
            self.outbound_notify.notify_one();
        }
        queued
    }

    /// Enqueue a batch of peer receipts received on `POST /v1/blocks/receipts`.
    /// Returns `false` if the bounded queue is full (HTTP handler responds `503`).
    pub fn submit_incoming(&self, sender: Address, receipts: Vec<SignedTrackReceipt>) -> bool {
        if receipts.is_empty() {
            return true;
        }
        self.incoming_tx
            .try_send(IncomingReceipts { sender, receipts })
            .is_ok()
    }

    pub fn take_incoming_rx(&self) -> Option<mpsc::Receiver<IncomingReceipts>> {
        self.incoming_rx
            .lock()
            .expect("incoming_rx lock poisoned")
            .take()
    }

    pub fn get_block_receipts(&self, block_id: &Hash) -> Option<Vec<SignedTrackReceipt>> {
        self.cache
            .lock()
            .expect("block cert cache lock poisoned")
            .get_block_receipts(block_id)
    }

    pub fn cache(&self) -> &Arc<Mutex<BlockCertCache>> {
        &self.cache
    }

    pub fn outbound_notify(&self) -> &Arc<Notify> {
        &self.outbound_notify
    }
}
