mod archive;
mod epoch;
mod exchange;
mod fee;
mod group;
mod node;
mod permission;
mod proposal;
mod reader;
mod stake;
mod system;
mod tape;
mod treasury;
mod vote;

pub use archive::*;
pub use epoch::*;
pub use exchange::*;
pub use fee::*;
pub use group::*;
pub use node::*;
pub use permission::*;
pub use proposal::*;
pub use reader::*;
pub use stake::*;
pub use system::*;
pub use tape::*;
pub use treasury::*;
pub use vote::*;

use tape_solana::*;

#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, IntoPrimitive, TryFromPrimitive)]
pub enum AccountType {
    Unknown = 0,
    Archive,
    Epoch,
    Exchange,
    Group,
    Node,
    Stake,
    System,
    Tape,
    Treasury,
    Proposal,
    Permission,
    Reader,
    Vote = 13,
    FeeVault = 14,
}
