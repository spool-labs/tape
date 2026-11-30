use tape_solana::*;
use tape_core::erasure::MAX_GROUP_SIZE;
use tape_core::spooler::GroupIndex;
use tape_core::system::Spool;
use tape_core::types::{EpochNumber, SpoolBitmap, StorageUnits};
use super::AccountType;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Group {
    /// Group index within the epoch.
    pub id: GroupIndex,

    /// Epoch this group belongs to.
    pub epoch: EpochNumber,

    /// Spool size at the time of assignment, all spools in a group have the same size.
    pub size: StorageUnits,

    /// Bitmap of spools that are done syncing.
    pub synced: SpoolBitmap,

    /// Spools in this group.
    pub spools: [Spool; MAX_GROUP_SIZE],
}

unsafe impl Zeroable for Group {}
unsafe impl Pod for Group {}

tape_solana::state!(AccountType, Group);

#[cfg(test)]
mod tests {
    use core::mem::size_of;

    use super::*;

    const GROUP_SIZE: usize = 5_152;

    // four 8-byte fields and twenty 256-byte entries, with no padding
    #[test]
    fn group_size() {
        assert_eq!(size_of::<Group>(), GROUP_SIZE);
        assert_eq!(size_of::<Group>(), 32 + MAX_GROUP_SIZE * size_of::<Spool>());
    }
}
