use tape_store_api::Store;
use tape_blocks::capture_block;
use tape_core::snapshot::replay::SnapshotLog;
use tape_core::types::EpochNumber;
use tape_store::ops::{BlockOps, EventLogOps};
use tape_store::types::BlockCursor;
use tape_store::TapeStore;
use tracing::debug;

use crate::core::error::NodeError;
use crate::features::ingest::ingestor::ParsedBlock;
use crate::features::replay::types::ReplayBatch;
use crate::features::store::apply::{apply_event, seal_epoch_blocks, ApplyParams, DeletePolicy};
use crate::features::store::manager::persist_batch;

pub type ReplayPersistFn<Db> =
    fn(&TapeStore<Db>, &ReplayBatch, ApplyParams) -> Result<(), NodeError>;

pub struct ReplayEngine<'a, Db: Store> {
    store: &'a TapeStore<Db>,
    current_epoch: EpochNumber,
    // The newest epoch the store took from a snapshot. A replayed block's
    // events of that epoch and earlier are already in the store.
    snapshot_epoch: Option<EpochNumber>,
    // The network's profile, certification quorum, and close-out grace window.
    params: ApplyParams,
}

impl<'a, Db: Store> ReplayEngine<'a, Db> {
    pub fn new(store: &'a TapeStore<Db>, current_epoch: EpochNumber, params: ApplyParams) -> Self {
        Self {
            store,
            current_epoch,
            snapshot_epoch: None,
            params,
        }
    }

    pub fn current_epoch(&self) -> EpochNumber {
        self.current_epoch
    }

    pub fn set_current_epoch(&mut self, epoch: EpochNumber) {
        self.current_epoch = epoch;
    }

    pub fn set_snapshot_epoch(&mut self, epoch: Option<EpochNumber>) {
        self.snapshot_epoch = epoch;
    }

    pub fn capture_and_journal(
        &mut self,
        block: &ParsedBlock,
    ) -> Result<(ReplayBatch, usize), NodeError> {

        let captured = capture_block(
            self.current_epoch,
            self.snapshot_epoch,
            block.slot,
            &block.instructions,
            &block.instruction_tx_ids,
            self.params.profile,
        )?;

        let rows: Vec<_> = captured.events.iter().map(|entry| (entry.epoch, &entry.record)).collect();
        self.store
            .journal_slot(block.slot, block.block_time, &rows)
            .map_err(store_error)?;

        // The epoch only moves on a block that holds the advance.
        let advanced_epoch =
            (captured.next_epoch != self.current_epoch).then_some(captured.next_epoch);
        self.current_epoch = captured.next_epoch;

        let batch = ReplayBatch {
            slot: block.slot,
            blockhash: block.blockhash,
            block_time: block.block_time,
            records: captured.events.into_iter().map(|entry| entry.record).collect(),
            raw_tracks: captured.raw_tracks,
            advanced_epoch,
        };
        let event_count = batch.records.len();

        Ok((batch, event_count))
    }

    pub fn apply_block(&mut self, block: &ParsedBlock) -> Result<usize, NodeError> {
        self.apply_block_with(block, persist_batch::<Db>)
    }

    pub fn apply_block_with(
        &mut self,
        block: &ParsedBlock,
        persist: ReplayPersistFn<Db>,
    ) -> Result<usize, NodeError> {
        let (batch, event_count) = self.capture_and_journal(block)?;
        persist(self.store, &batch, self.params)?;
        Ok(event_count)
    }

    pub fn apply_snapshot_log(&mut self, log: &SnapshotLog) -> Result<(), NodeError> {
        let event_count: usize = log.entries.iter().map(|e| e.records.len()).sum();
        debug!(
            epoch = log.epoch.0,
            entries = log.entries.len(),
            events = event_count,
            start_slot = log.start_slot.0,
            end_slot = log.end_slot.0,
            "bootstrap: applying snapshot log"
        );

        let closed_at_slot = self
            .store
            .get_epoch_block_meta(log.epoch)
            .map_err(store_error)?
            .and_then(|meta| meta.closed_at_slot);
        let mut sealed = false;

        // A snapshot log is a closed epoch, so no round still counts its deletes.
        for entry in &log.entries {
            if !sealed {
                if let Some(close_slot) = closed_at_slot {
                    if entry.slot >= close_slot {
                        seal_epoch_blocks(self.store, log.epoch, close_slot)?;
                        sealed = true;
                    }
                }
            }
            for record in &entry.records {
                apply_event(
                    self.store,
                    entry.slot,
                    entry.block_time,
                    &record.event,
                    self.params,
                    DeletePolicy::AtOnce,
                )?;
            }
        }

        if !sealed {
            if let Some(close_slot) = closed_at_slot {
                seal_epoch_blocks(self.store, log.epoch, close_slot)?;
            }
        }

        // Restore the canonical global block/track-height cursor sealed with this snapshot.
        self.store
            .put_block_cursor(BlockCursor {
                next_block_number: log.next_block_number,
                next_track_height: log.next_track_height,
                open_block_start_height: log.next_track_height,
            })
            .map_err(store_error)?;

        self.current_epoch = log.epoch;
        self.snapshot_epoch = Some(log.epoch);

        Ok(())
    }
}

fn store_error(error: impl std::fmt::Display) -> NodeError {
    NodeError::Store(error.to_string())
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::event::{EpochAdvanced, TapeReserved};
    use tape_blocks::ParsedInstruction;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::types::{BlockNumber, SlotNumber, TapeNumber};
    use tape_crypto::address::Address;
    use tape_crypto::tx::Txid;
    use tape_crypto::Hash;
    use tape_store::ops::TapeOps;
    use tape_store_memory::MemoryStore;

    use super::*;

    const EPOCH: EpochNumber = EpochNumber(4);

    fn test_params() -> ApplyParams {
        ApplyParams::for_profile(TAPENET_PROFILE)
    }

    fn block(slot: u64, instructions: Vec<ParsedInstruction>) -> ParsedBlock {
        ParsedBlock {
            slot: SlotNumber(slot),
            blockhash: Hash::default(),
            previous_blockhash: Hash::default(),
            block_time: None,
            instruction_tx_ids: vec![Txid::default(); instructions.len()],
            instructions,
        }
    }

    // only the block that holds the advance carries the new epoch
    #[test]
    fn stamps_the_advance_block() {
        let store = TapeStore::new(MemoryStore::new());
        let mut engine = ReplayEngine::new(&store, EpochNumber(4), test_params());

        let (quiet, _) = engine.capture_and_journal(&block(10, Vec::new())).expect("capture");
        assert_eq!(quiet.advanced_epoch, None);

        let advance = ParsedInstruction::AdvanceEpoch {
            event: EpochAdvanced {
                old_epoch: EpochNumber(4),
                new_epoch: EpochNumber(5),
                ..Zeroable::zeroed()
            },
        };
        let (turned, _) = engine
            .capture_and_journal(&block(11, vec![advance]))
            .expect("capture");
        assert_eq!(turned.advanced_epoch, Some(EpochNumber(5)));

        let (after, _) = engine.capture_and_journal(&block(12, Vec::new())).expect("capture");
        assert_eq!(after.advanced_epoch, None);
    }

    fn reserve(tape: Address) -> ParsedInstruction {
        ParsedInstruction::ReserveTape {
            owner: Address::new_unique(),
            tape,
            event: TapeReserved {
                tape,
                id: TapeNumber(1),
                expiry_epoch: EpochNumber(10),
                ..Zeroable::zeroed()
            },
        }
    }

    fn advance() -> ParsedInstruction {
        ParsedInstruction::AdvanceEpoch {
            event: EpochAdvanced {
                old_epoch: EPOCH,
                new_epoch: EPOCH.next(),
                ..Zeroable::zeroed()
            },
        }
    }

    // a node that applied the block during the epoch, and the snapshot log of that epoch
    fn lived(block: &ParsedBlock) -> (TapeStore<MemoryStore>, SnapshotLog) {
        let store = TapeStore::new(MemoryStore::new());
        ReplayEngine::new(&store, EPOCH, test_params())
            .apply_block(block)
            .expect("apply block");

        let entries = store.get_epoch_events(EPOCH).expect("epoch events");
        let log = SnapshotLog {
            epoch: EPOCH,
            start_slot: block.slot,
            end_slot: block.slot,
            next_block_number: BlockNumber::zero(),
            next_track_height: 0,
            entries,
        };

        (store, log)
    }

    // a snapshot's last block that also holds the advance still gives a late node what follows it
    #[test]
    fn split_block() {
        let before = Address::new_unique();
        let after = Address::new_unique();
        let turn = block(11, vec![reserve(before), advance(), reserve(after)]);
        let (lived, log) = lived(&turn);

        let store = TapeStore::new(MemoryStore::new());
        let mut late = ReplayEngine::new(&store, EpochNumber(0), test_params());
        late.apply_snapshot_log(&log).expect("apply snapshot log");
        late.apply_block(&turn).expect("apply block");

        assert_eq!(late.current_epoch(), EPOCH.next());
        assert!(store.get_tape(before).expect("tape row").is_some());
        assert!(store.get_tape(after).expect("tape row").is_some());
        assert!(store.get_epoch_events(EPOCH).expect("epoch events").is_empty());
        assert_eq!(
            store.get_epoch_events(EPOCH.next()).expect("epoch events"),
            lived.get_epoch_events(EPOCH.next()).expect("epoch events"),
        );
    }

    // replaying a snapshot's last block that holds no advance adds nothing
    #[test]
    fn quiet_last_block() {
        let last = block(11, vec![reserve(Address::new_unique())]);
        let (_, log) = lived(&last);

        let store = TapeStore::new(MemoryStore::new());
        let mut late = ReplayEngine::new(&store, EpochNumber(0), test_params());
        late.apply_snapshot_log(&log).expect("apply snapshot log");
        let events = late.apply_block(&last).expect("apply block");

        assert_eq!(events, 0);
        assert_eq!(late.current_epoch(), EPOCH);
        assert!(store.get_epoch_events(EPOCH).expect("epoch events").is_empty());
    }

    // an engine started again at the snapshot's last block skips by the stored snapshot epoch
    #[test]
    fn restart_at_last_block() {
        let before = Address::new_unique();
        let after = Address::new_unique();
        let turn = block(11, vec![reserve(before), advance(), reserve(after)]);
        let (lived, log) = lived(&turn);

        let store = TapeStore::new(MemoryStore::new());
        ReplayEngine::new(&store, EpochNumber(0), test_params())
            .apply_snapshot_log(&log)
            .expect("apply snapshot log");

        let mut restarted = ReplayEngine::new(&store, EPOCH, test_params());
        restarted.set_snapshot_epoch(Some(EPOCH));
        restarted.apply_block(&turn).expect("apply block");

        assert!(store.get_tape(after).expect("tape row").is_some());
        assert!(store.get_epoch_events(EPOCH).expect("epoch events").is_empty());
        assert_eq!(
            store.get_epoch_events(EPOCH.next()).expect("epoch events"),
            lived.get_epoch_events(EPOCH.next()).expect("epoch events"),
        );
    }
}
