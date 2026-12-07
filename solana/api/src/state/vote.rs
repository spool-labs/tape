use tape_core::spooler::GroupIndex;
use tape_core::types::SpoolBitmap;
use tape_crypto::address::Address;
use tape_solana::*;

use super::AccountType;

/// Per-group vote tracker for a parent proposal PDA.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct Vote {
    /// Parent `Proposal` PDA address.
    pub proposal: Address,

    /// Group index within the voting epoch.
    pub group: GroupIndex,

    /// Bitmap of group-local spool indices that have voted.
    pub members: SpoolBitmap,
}

tape_solana::state!(AccountType, Vote);

#[cfg(test)]
mod tests {
    use core::mem::{align_of, size_of};

    use super::*;

    #[test]
    fn vote_layout() {
        assert_eq!(size_of::<Vote>(), 48);
        assert_eq!(align_of::<Vote>(), 8);
    }
}
