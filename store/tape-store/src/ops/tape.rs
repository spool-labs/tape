//! TapeInfo operations for tape metadata

use tape_store_api::Store;
use tape_crypto::address::Address;

use crate::columns::TapeCol;
use crate::error::Result;
use crate::types::TapeInfo;
use crate::TapeStore;

/// Operations for tape info
pub trait TapeOps {
    /// Get tape info by address
    fn get_tape(&self, tape_address: Address) -> Result<Option<TapeInfo>>;

    /// Get tape info for several addresses, answered in the order asked
    fn get_tapes(&self, tape_addresses: &[Address]) -> Result<Vec<Option<TapeInfo>>>;

    /// Store tape info
    fn put_tape(&self, tape_address: Address, info: TapeInfo) -> Result<()>;

    /// Delete tape info
    fn delete_tape(&self, tape_address: Address) -> Result<()>;

    /// Iterate all stored tapes
    fn iter_all_tapes(&self) -> Result<Vec<(Address, TapeInfo)>>;
}

impl<S: Store> TapeOps for TapeStore<S> {
    fn get_tape(&self, tape_address: Address) -> Result<Option<TapeInfo>> {
        Ok(self.get::<TapeCol>(&tape_address)?)
    }

    fn get_tapes(&self, tape_addresses: &[Address]) -> Result<Vec<Option<TapeInfo>>> {
        Ok(self.get_many::<TapeCol>(tape_addresses)?)
    }

    fn put_tape(&self, tape_address: Address, info: TapeInfo) -> Result<()> {
        self.put::<TapeCol>(&tape_address, &info)?;
        Ok(())
    }

    fn delete_tape(&self, tape_address: Address) -> Result<()> {
        self.delete::<TapeCol>(&tape_address)?;
        Ok(())
    }

    fn iter_all_tapes(&self) -> Result<Vec<(Address, TapeInfo)>> {
        Ok(self.iter::<TapeCol>()?.into_iter().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::types::{EpochNumber, TapeNumber, TrackNumber};
    use tape_store_memory::MemoryStore;

    fn test_store() -> TapeStore<MemoryStore> {
        TapeStore::new(MemoryStore::new())
    }

    #[test]
    fn test_tape_roundtrip() {
        let store = test_store();
        let tape = Address::new_unique();

        let info = TapeInfo {
            id: TapeNumber(1),
            flags: 0,
            end_epoch: EpochNumber(200),
            next_track_number: TrackNumber(0),
            tree_start: TrackNumber(0),
            authority: Address::default(),
            delegate: Address::default(),
            rewind_count: 0,
            encryption_index: 0,
        };

        assert!(store.get_tape(tape).unwrap().is_none());

        store.put_tape(tape, info.clone()).unwrap();

        let retrieved = store.get_tape(tape).unwrap().unwrap();
        assert_eq!(retrieved, info);
    }

    #[test]
    fn test_iter_all_tapes() {
        let store = test_store();

        assert!(store.iter_all_tapes().unwrap().is_empty());

        let tape1 = Address::new_unique();
        let tape2 = Address::new_unique();
        store.put_tape(tape1, TapeInfo::new(TapeNumber(1), 0, EpochNumber(100), TrackNumber(0))).unwrap();
        store.put_tape(tape2, TapeInfo::new(TapeNumber(2), 0, EpochNumber(200), TrackNumber(0))).unwrap();

        let tapes = store.iter_all_tapes().unwrap();
        assert_eq!(tapes.len(), 2);

        let addresses: Vec<Address> = tapes.iter().map(|(addr, _)| *addr).collect();
        assert!(addresses.contains(&tape1));
        assert!(addresses.contains(&tape2));
    }

    #[test]
    fn test_tape_delete() {
        let store = test_store();
        let tape = Address::new_unique();

        let info = TapeInfo {
            id: TapeNumber(1),
            flags: 0,
            end_epoch: EpochNumber(150),
            next_track_number: TrackNumber(0),
            tree_start: TrackNumber(0),
            authority: Address::default(),
            delegate: Address::default(),
            rewind_count: 0,
            encryption_index: 0,
        };

        store.put_tape(tape, info).unwrap();
        assert!(store.get_tape(tape).unwrap().is_some());

        store.delete_tape(tape).unwrap();
        assert!(store.get_tape(tape).unwrap().is_none());
    }
}
