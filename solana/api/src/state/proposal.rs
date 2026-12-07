use tape_solana::*;
use tape_core::system::VoteKind;
use tape_core::types::{EpochNumber, Tail};
use tape_crypto::Hash;
use super::AccountType;
use crate::dynamic::DynamicState;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Pod, Zeroable)]
pub struct Proposal {
    /// The kind of proposal
    pub kind: u64,

    /// Hash being voted on
    pub hash: Hash,

    /// Epoch we are voting in.
    pub voting_epoch: EpochNumber,

    /// Epoch whose state is updated when the proposal lands.
    pub target_epoch: EpochNumber,

    /// Who registered the proposal.
    pub registered_by: Pubkey,

    /// A bitmap of group votes cast.
    pub bitmap: Tail<u8>,
}

tape_solana::state!(AccountType, Proposal);

impl Proposal {
    #[inline]
    pub fn kind(&self) -> Option<VoteKind> {
        VoteKind::try_from(self.kind).ok()
    }
}

impl DynamicState for Proposal {
    type Entry = u8;

    fn tail(&self) -> &Tail<u8> { &self.bitmap }
    fn tail_mut(&mut self) -> &mut Tail<u8> { &mut self.bitmap }
}
