mod block;
mod epoch;
mod node;
mod permission;
mod stake;
mod tape;
mod track;
mod vote;

pub use block::*;
pub use epoch::*;
pub use node::*;
pub use permission::*;
pub use stake::*;
pub use tape::*;
pub use track::*;
pub use vote::*;

use num_enum::TryFromPrimitive;
use tape_solana::{invoke_signed_with_bump, AccountInfo, ProgramResult};

use crate::instruction::build_event_ix;
use crate::program::tapedrive::{EVENT, EVENT_BUMP};

/// Discriminator for event types.
/// Events are grouped in 0x10-sized ranges for extensibility.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, TryFromPrimitive)]
pub enum EventType {
    Unknown = 0,

    // Track
    TrackDeleted = 0x14,
    TrackInvalidated = 0x15,
    TrackWritten = 0x16,

    // Tape
    TapeReserved = 0x20,
    TapeClosed = 0x21,
    TapeExtended = 0x22,
    TapeRewound = 0x23,
    TapeRenewed = 0x24,
    TapeKeyRotated = 0x25,

    // Node
    NodeRegistered = 0x30,
    NodeJoinedCommittee = 0x31,
    SpoolSynced = 0x32,
    PoolAdvanced = 0x33,
    NodeEvicted = 0x34,
    StandbyVoted = 0x35,

    // Epoch
    EpochCommitted = 0x40,
    EpochAdvanced = 0x41,
    EpochCreated = 0x42,

    // Staking
    StakeDeposited = 0x50,
    StakeUnlockRequested = 0x51,
    StakeWithdrawn = 0x52,

    // Commission
    CommissionClaimed = 0x60,

    // Vote
    VoteProposed = 0x70,
    VoteRecorded = 0x71,

    // Snapshot
    SnapshotFinalized = 0x72,

    // Assignment
    AssignmentFinalized = 0x80,

    // Permission
    PermissionCreated = 0x90,
    PermissionClosed = 0x91,

    // Block
    BlockProposed = 0xA0,
}

impl EventType {
    /// Call the program's `Event` instruction with an event's bytes as its
    /// data, signed by the event address
    pub fn emit<'info>(
        event: &[u8],
        event_info: &AccountInfo<'info>,
        program_info: &AccountInfo<'info>,
    ) -> ProgramResult {
        invoke_signed_with_bump(
            &build_event_ix(event),
            &[event_info.clone(), program_info.clone()],
            &[EVENT],
            EVENT_BUMP,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_event_type_values() {
        assert_eq!(EventType::TrackDeleted as u8, 0x14);
        assert_eq!(EventType::TrackInvalidated as u8, 0x15);
        assert_eq!(EventType::TrackWritten as u8, 0x16);
        assert_eq!(EventType::TapeReserved as u8, 0x20);
        assert_eq!(EventType::TapeClosed as u8, 0x21);
        assert_eq!(EventType::TapeExtended as u8, 0x22);
        assert_eq!(EventType::TapeRewound as u8, 0x23);
        assert_eq!(EventType::TapeRenewed as u8, 0x24);
        assert_eq!(EventType::TapeKeyRotated as u8, 0x25);
        assert_eq!(EventType::NodeRegistered as u8, 0x30);
        assert_eq!(EventType::NodeEvicted as u8, 0x34);
        assert_eq!(EventType::StandbyVoted as u8, 0x35);
        assert_eq!(EventType::EpochCommitted as u8, 0x40);
        assert_eq!(EventType::EpochAdvanced as u8, 0x41);
        assert_eq!(EventType::StakeDeposited as u8, 0x50);
        assert_eq!(EventType::CommissionClaimed as u8, 0x60);
        assert_eq!(EventType::VoteProposed as u8, 0x70);
        assert_eq!(EventType::VoteRecorded as u8, 0x71);
        assert_eq!(EventType::SnapshotFinalized as u8, 0x72);
        assert_eq!(EventType::PoolAdvanced as u8, 0x33);
        assert_eq!(EventType::AssignmentFinalized as u8, 0x80);
        assert_eq!(EventType::PermissionCreated as u8, 0x90);
        assert_eq!(EventType::PermissionClosed as u8, 0x91);
        assert_eq!(EventType::BlockProposed as u8, 0xA0);
    }

    #[test]
    fn test_event_sizes() {
        assert!(BlockProposed::size_of() < 1024);
        assert!(TrackDeleted::size_of() < 1024);
        assert!(TrackInvalidated::size_of() < 1024);
        assert!(TrackWritten::size_of() < 1024);
        assert!(TapeReserved::size_of() < 1024);
        assert!(TapeExtended::size_of() < 1024);
        assert!(TapeClosed::size_of() < 1024);
        assert!(TapeRewound::size_of() < 1024);
        assert!(TapeRenewed::size_of() < 1024);
        assert!(TapeKeyRotated::size_of() < 1024);
        assert!(PermissionCreated::size_of() < 1024);
        assert!(PermissionClosed::size_of() < 1024);
        assert!(EpochCommitted::size_of() < 1024);
        assert!(EpochCreated::size_of() < 1024);
        assert!(EpochAdvanced::size_of() < 1024);
        assert!(SpoolSynced::size_of() < 1024);
        assert!(PoolAdvanced::size_of() < 1024);
        assert!(StakeDeposited::size_of() < 1024);
        assert!(StakeUnlockRequested::size_of() < 1024);
        assert!(StakeWithdrawn::size_of() < 1024);
        assert!(CommissionClaimed::size_of() < 1024);
        assert!(VoteProposed::size_of() < 1024);
        assert!(VoteRecorded::size_of() < 1024);
        assert!(SnapshotFinalized::size_of() < 1024);
        assert!(AssignmentFinalized::size_of() < 1024);
        assert!(StandbyVoted::size_of() < 1024);
    }
}
