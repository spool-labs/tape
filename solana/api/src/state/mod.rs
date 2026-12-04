mod archive;
mod epoch;
mod exchange;
mod group;
mod node;
mod reader_key;
mod share;
mod stake;
mod system;
mod tape;
mod treasury;
mod vote;

pub use archive::*;
pub use epoch::*;
pub use exchange::*;
pub use group::*;
pub use node::*;
pub use reader_key::*;
pub use share::*;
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
    Vote,
    Share,
    ReaderKey,
}
