#[cfg(feature = "wincode")]
use serde::{Deserialize, Serialize};
#[cfg(feature = "wincode")]
use wincode::containers::{Pod, Vec as WincodeVec};
#[cfg(feature = "wincode")]
use wincode::len::BincodeLen;
#[cfg(feature = "wincode")]
use wincode_derive::{SchemaRead, SchemaWrite};

use crate::block::BlockTrackEntry;
#[cfg(feature = "wincode")]
use crate::snapshot::error::SnapshotError;
use crate::spooler::GroupIndex;
use crate::system::NodePreferences;
use crate::track::blob::BlobEncoding;
use crate::track::types::CompressedTrack;
use crate::types::coin::{Coin, TAPE};
use crate::types::network::NetworkAddress;
use crate::types::tls::NetworkTlsPubkey;
use crate::types::{
    BasisPoints, ContentType, EpochDuration, EpochNumber, NodeId, SlotNumber, SpoolIndex,
    StorageUnits, TapeNumber, TrackNumber,
};
use tape_crypto::address::Address;
use tape_crypto::hash::Hash;
use tape_crypto::tx::Txid;

/// Wire-format version for the framed snapshot binary.
pub const SNAPSHOT_VERSION: u8 = 6;

#[cfg(feature = "wincode")]
const SNAPSHOT_FRAME_LIMIT: usize = 4 * 1024 * 1024;

#[cfg(feature = "wincode")]
type SnapshotFrameBytes = WincodeVec<Pod<u8>, BincodeLen<SNAPSHOT_FRAME_LIMIT>>;

/// Replayable event, mirrors block processing handler parameters.
///
/// Each variant captures exactly the data needed to replay an instruction
/// through the same handler used during live block processing.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub enum ReplayableEvent {
    /// Track was written.
    Track(ReplayTrack),

    /// Scheduled group leader submitted a certification block proposal.
    BlockProposed {
        block_id: Hash,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
        leader_spool: u8,
        node: Address,
        receipts_root: Hash,
        parents: Vec<Hash>,
        tracks: Vec<BlockTrackEntry>,
    },

    /// Track was deleted.
    DeleteTrack {
        track: Address,
        epoch: EpochNumber,
    },

    /// Track was invalidated.
    InvalidateTrack {
        track: Address,
        epoch: EpochNumber,
    },

    /// Epoch advanced.
    AdvanceEpoch {
        old_epoch: EpochNumber,
        new_epoch: EpochNumber,
        timestamp: i64,
        total_stake: Coin<TAPE>,
        committee_count: u64,
        preferences: NodePreferences,
        subsidy: Coin<TAPE>,
        nonce: Hash,
    },

    /// Node synced one spool for an epoch.
    SyncSpool {
        node: Address,
        epoch: EpochNumber,
        group: GroupIndex,
        spool: SpoolIndex,
    },

    /// Tape was reserved.
    ReserveTape {
        tape: Address,
        id: TapeNumber,
        flags: u64,
        authority: Address,
        capacity: StorageUnits,
        active_epoch: EpochNumber,
        expiry_epoch: EpochNumber,
        cost: Coin<TAPE>,
        burned: Coin<TAPE>,
        scheduled: Coin<TAPE>,
    },

    /// Tape account was closed. Every track on it is gone, and its tape number
    /// is never given out again.
    CloseTape {
        tape: Address,
        id: TapeNumber,
        epoch: EpochNumber,
    },

    /// Tape capacity or expiry was extended.
    ExtendTape {
        tape: Address,
        capacity: StorageUnits,
        expiry_epoch: EpochNumber,
        cost: Coin<TAPE>,
        burned: Coin<TAPE>,
        scheduled: Coin<TAPE>,
    },

    /// Node was registered.
    RegisterNode {
        authority: Address,
        node: Address,
        id: NodeId,
    },

    /// Node joined the next-epoch committee.
    JoinCommittee {
        node: Address,
        stake: Coin<TAPE>,
        vote_authority: Address,
        preferences: NodePreferences,
        activation_epoch: EpochNumber,
    },

    /// Node was evicted from the next-epoch committee.
    NodeEvicted {
        node: Address,
        target_epoch: EpochNumber,
    },

    /// Canonical epoch snapshot tape was created.
    SnapshotFinalized {
        epoch: EpochNumber,
        hash: Hash,
        snapshot_tape: Address,
    },

    /// One spool group from the canonical assignment was finalized.
    AssignmentFinalized {
        epoch: EpochNumber,
        hash: Hash,
        group: GroupIndex,
        group_account: Address,
        size: StorageUnits,
        total_groups: u64,
        total_assigned: StorageUnits,
    },

    /// User staked TAPE.
    StakeDeposited {
        stake: Address,
        authority: Address,
        pool: Address,
        amount: Coin<TAPE>,
        activation_epoch: EpochNumber,
    },

    /// Unstake initiated (cooldown started).
    StakeUnlockRequested {
        stake: Address,
        authority: Address,
        pool: Address,
        amount: Coin<TAPE>,
        withdraw_epoch: EpochNumber,
    },

    /// Stake fully withdrawn.
    StakeWithdrawn {
        stake: Address,
        authority: Address,
        pool: Address,
        principal: Coin<TAPE>,
        rewards: Coin<TAPE>,
    },

    /// A snapshot/assignment candidate vote was proposed.
    VoteProposed {
        kind: u64,
        vote: Address,
        voting_epoch: EpochNumber,
        target_epoch: EpochNumber,
        hash: Hash,
        total_groups: u64,
    },

    /// A group recorded a vote for a snapshot/assignment candidate.
    VoteRecorded {
        kind: u64,
        vote: Address,
        voting_epoch: EpochNumber,
        target_epoch: EpochNumber,
        hash: Hash,
        group: GroupIndex,
        signer_count: u64,
        signed_groups: u64,
        total_groups: u64,
        signers: [u8; 8],
    },

    /// Tape delegate was set, or cleared when the address is the default.
    SetTapeDelegate {
        tape: Address,
        delegate: Address,
    },

    /// Tape was rewound. Every track numbered below `tree_start` is gone and
    /// the reservation stays.
    RewindTape {
        tape: Address,
        id: TapeNumber,
        epoch: EpochNumber,
        tree_start: TrackNumber,
        rewind_count: u64,
    },

    /// Expired tape was reserved again under its tape number. Every track
    /// numbered below `tree_start` is gone.
    RenewTape {
        tape: Address,
        id: TapeNumber,
        capacity: StorageUnits,
        active_epoch: EpochNumber,
        expiry_epoch: EpochNumber,
        cost: Coin<TAPE>,
        burned: Coin<TAPE>,
        scheduled: Coin<TAPE>,
        tree_start: TrackNumber,
        rewind_count: u64,
    },

    /// Standby node was voted for a live spool in the voting epoch
    StandbyVoted {
        standby: Address,
        spool: SpoolIndex,
        epoch: EpochNumber,
    },

    /// On-chain permission grant was created or updated.
    PermissionCreated(ReplayPermission),

    /// On-chain permission grant was closed.
    PermissionClosed(ReplayPermissionKey),

    /// Tape's encryption index was incremented.
    TapeKeyRotated {
        tape: Address,
        encryption_index: u16,
    },

    /// Node's display name was updated.
    SetNodeName {
        node: Address,
        name: [u8; 32],
    },

    /// Node's network address was updated.
    SetNodeNetworkAddress {
        node: Address,
        network_address: NetworkAddress,
    },

    /// Node's TLS public key was updated.
    SetNodeNetworkTls {
        node: Address,
        network_tls: NetworkTlsPubkey,
    },

    /// Node's vote authority was updated.
    SetNodeVoteAuthority {
        node: Address,
        vote_authority: Address,
    },

    /// Node's controlling authority was transferred.
    SetNodeAuthority {
        node: Address,
        authority: Address,
    },

    /// Node's staking pool commission rate change was scheduled.
    SetNodeCommissionRate {
        node: Address,
        commission_rate: BasisPoints,
    },

    /// One of a node's protocol preference settings was updated.
    SetNodePreference {
        node: Address,
        preference: NodePreferenceChange,
    },
}

/// Which node preference field was changed by a `Set*` instruction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub enum NodePreferenceChange {
    StoragePrice(Coin<TAPE>),
    BurnFeeBps(BasisPoints),
    SubsidyDecayBps(BasisPoints),
    NetworkCapacity(StorageUnits),
    AccessThreshold(Coin<TAPE>),
    CommitteeSize(u64),
    SpoolGroups(u64),
    EpochDuration(EpochDuration),
    SpoolSize(StorageUnits),
    MaxReservationEpochs(u64),
    ChallengeCadence(u64),
    LeaderWindowSlots(u64),
}

/// Replayable on-chain permission grant payload for `ReplayableEvent::PermissionCreated`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub struct ReplayPermission {
    pub tape: Address,
    pub tape_number: TapeNumber,
    pub tape_rewind_count: u64,
    pub reader: Address,
    pub key_hash: Hash,
    pub signer: Address,
    pub rent_payer: Address,
    pub expiry: i64,
}

/// Replayable permission PDA key for `ReplayableEvent::PermissionClosed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub struct ReplayPermissionKey {
    pub tape: Address,
    pub reader: Address,
    pub key_hash: Hash,
}

/// Replayable track metadata for the track-write flow.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub struct ReplayTrack {
    /// Compressed track record (key hash, kinds, state, size, spool group, value hash).
    pub state: CompressedTrack,
    /// Epoch in which the track was written.
    pub epoch: EpochNumber,
    /// Blob commitment metadata, present only for blob-kind tracks.
    pub blob: Option<BlobEncoding>,
    /// Object-list metadata, present only for named object-representing tracks.
    pub object: Option<ReplayTrackObject>,
}

/// Object metadata carried by the track that represents a named object.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub struct ReplayTrackObject {
    /// Plaintext object name as supplied by the writer.
    pub name: Vec<u8>,
    /// Hot content type carried by the write.
    pub content_type: ContentType,
    /// Logical user-facing object size, distinct from manifest-track size.
    pub logical_size: StorageUnits,
}

/// Single replay event emitted during block processing, with associated metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub struct ReplayRecord {
    /// Transaction id that produced the replay event.
    pub tx_id: Txid,
    /// Authority/operator/owner when it is directly known from the instruction.
    pub actor: Option<Address>,
    /// Deterministic state transition.
    pub event: ReplayableEvent,
}

/// A single slot's replay records within a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub struct SnapshotEntry {
    /// Slot in which these events occurred.
    pub slot: SlotNumber,
    /// Slot wall-clock timestamp when available from Solana RPC.
    pub block_time: Option<i64>,
    /// Records emitted during this slot, in processing order.
    pub records: Vec<ReplayRecord>,
}

/// Complete event log for one epoch, suitable for serialization
/// and erasure coding across spool groups.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub struct SnapshotLog {
    /// Epoch this snapshot covers.
    pub epoch: EpochNumber,
    /// First slot in this epoch.
    pub start_slot: SlotNumber,
    /// Last slot in this epoch.
    pub end_slot: SlotNumber,
    /// Ordered entries (one per slot that had events).
    pub entries: Vec<SnapshotEntry>,
}

/// Fixed-size header for the snapshot framed binary format
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub struct SnapshotHeader {
    /// Wire-format version; must equal [`SNAPSHOT_VERSION`] on read.
    pub version: u8,
    /// Epoch this snapshot covers.
    pub epoch: EpochNumber,
    /// First slot in this epoch.
    pub start_slot: SlotNumber,
    /// Last slot in this epoch.
    pub end_slot: SlotNumber,
    /// Number of [`SnapshotEntryFrame`]s following the header.
    pub entry_count: u64,
}

/// Length-prefixed frame wrapping one serialized SnapshotEntry
#[cfg(feature = "wincode")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, SchemaRead, SchemaWrite)]
pub struct SnapshotEntryFrame {
    /// Length of `data` in bytes.
    pub len: u64,
    /// Wincode-serialized [`SnapshotEntry`] payload.
    #[wincode(with = "SnapshotFrameBytes")]
    pub data: Vec<u8>,
}

#[cfg(feature = "wincode")]
impl SnapshotLog {
    /// Serialize to the framed binary format
    ///
    /// Each entry is individually serialized with wincode to stay within
    /// the default preallocation limit. The wire format is:
    /// `[SnapshotHeader][SnapshotEntryFrame_0][SnapshotEntryFrame_1]...`
    pub fn to_bytes(&self) -> Result<Vec<u8>, SnapshotError> {
        let header = SnapshotHeader {
            version: SNAPSHOT_VERSION,
            epoch: self.epoch,
            start_slot: self.start_slot,
            end_slot: self.end_slot,
            entry_count: self.entries.len() as u64,
        };

        let mut buffer = wincode::serialize(&header)?;

        for entry in &self.entries {
            let entry_bytes = wincode::serialize(entry)?;
            let frame = SnapshotEntryFrame {
                len: entry_bytes.len() as u64,
                data: entry_bytes,
            };
            buffer.extend(wincode::serialize(&frame)?);
        }

        Ok(buffer)
    }

    /// Deserialize from the framed binary format
    pub fn from_bytes(data: &[u8]) -> Result<Self, SnapshotError> {
        let header: SnapshotHeader = wincode::deserialize(data)?;
        if header.version != SNAPSHOT_VERSION {
            return Err(SnapshotError::UnsupportedVersion(header.version));
        }
        let header_size = wincode::serialized_size(&header)? as usize;

        let mut cursor = header_size;
        let mut entries = Vec::with_capacity(header.entry_count as usize);

        for _ in 0..header.entry_count {
            let frame: SnapshotEntryFrame = wincode::deserialize(&data[cursor..])?;
            let frame_size = wincode::serialized_size(&frame)? as usize;
            cursor += frame_size;

            let entry: SnapshotEntry = wincode::deserialize(&frame.data)?;
            entries.push(entry);
        }

        Ok(SnapshotLog {
            epoch: header.epoch,
            start_slot: header.start_slot,
            end_slot: header.end_slot,
            entries,
        })
    }
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use crate::spooler::{GroupIndex, VirtualGroup};
    use crate::track::types::{KeyKind, TrackFlags, TrackState, ValueKind};
    use tape_crypto::hash::Hash;
    #[cfg(feature = "wincode")]
    #[cfg(feature = "wincode")]
    use crate::erasure::MAX_GROUP_SIZE;
    #[cfg(feature = "wincode")]
    use crate::types::{StorageUnits, StripeCount};
    use super::*;

    fn raw_replay_track() -> ReplayTrack {
        ReplayTrack {
            state: CompressedTrack {
                tape: Address::from([1u8; 32]),
                tape_number: 1u64.into(),
                track_number: 0u64.into(),
                size: 1u64.into(),
                group: VirtualGroup::from(0),
                key_hash: Hash::default(),
                value_hash: Hash::default(),
                key_kind: KeyKind::Name as u8,
                value_kind: ValueKind::Inline as u8,
                state: TrackState::Certified as u8,
                flags: TrackFlags::NONE as u8,
                reserved: [0; 4],
            },
            epoch: EpochNumber(10),
            blob: None,
            object: None,
        }
    }

    fn record(event: ReplayableEvent) -> ReplayRecord {
        ReplayRecord {
            tx_id: Txid::default(),
            actor: None,
            event,
        }
    }

    #[cfg(feature = "wincode")]
    fn blob_replay_track() -> ReplayTrack {
        ReplayTrack {
            state: CompressedTrack {
                tape: Address::from([2u8; 32]),
                tape_number: 2u64.into(),
                track_number: 1u64.into(),
                size: 1024u64.into(),
                group: VirtualGroup::from(1),
                key_hash: Hash::from([3u8; 32]),
                value_hash: Hash::from([4u8; 32]),
                key_kind: KeyKind::Name as u8,
                value_kind: ValueKind::Coded as u8,
                state: TrackState::Registered as u8,
                flags: TrackFlags::NONE as u8,
                reserved: [0; 4],
            },
            epoch: EpochNumber(11),
            blob: Some(BlobEncoding {
                size: StorageUnits::from_bytes(1024),
                commitment: Hash::from([6u8; 32]),
                stripe_size: StorageUnits::from_bytes(128),
                stripe_count: StripeCount(4),
                leaves: [Hash::from([7u8; 32]); MAX_GROUP_SIZE],
            }),
            object: None,
        }
    }

    #[test]
    fn test_replayable_event_variants() {
        let events = vec![
            ReplayableEvent::Track(raw_replay_track()),
            ReplayableEvent::BlockProposed {
                block_id: Hash::from([1u8; 32]),
                epoch: EpochNumber(10),
                group: GroupIndex(0),
                turn: 1,
                leader_spool: 2,
                node: Address::from([2u8; 32]),
                receipts_root: Hash::from([9u8; 32]),
                parents: vec![],
                tracks: vec![BlockTrackEntry::new(Address::from([3u8; 32]), crate::types::SpoolMask::first_n(14))],
            },
            ReplayableEvent::DeleteTrack {
                track: Address::from([3u8; 32]),
                epoch: EpochNumber(10),
            },
            ReplayableEvent::InvalidateTrack {
                track: Address::from([4u8; 32]),
                epoch: EpochNumber(10),
            },
            ReplayableEvent::AdvanceEpoch {
                old_epoch: EpochNumber(9),
                new_epoch: EpochNumber(10),
                timestamp: 0,
                total_stake: TAPE(0),
                committee_count: 0,
                preferences: NodePreferences::zeroed(),
                subsidy: TAPE(0),
                nonce: Hash::default(),
            },
            ReplayableEvent::SyncSpool {
                node: Address::from([5u8; 32]),
                epoch: EpochNumber(10),
                group: GroupIndex(0),
                spool: SpoolIndex::from(1),
            },
            ReplayableEvent::ReserveTape {
                tape: Address::from([6u8; 32]),
                id: TapeNumber(1),
                flags: 0,
                authority: Address::from([7u8; 32]),
                capacity: StorageUnits::from_bytes(1024),
                active_epoch: EpochNumber(10),
                expiry_epoch: EpochNumber(20),
                cost: TAPE(0),
                burned: TAPE(0),
                scheduled: TAPE(0),
            },
            ReplayableEvent::CloseTape {
                tape: Address::from([8u8; 32]),
                id: TapeNumber(1),
                epoch: EpochNumber(10),
            },
            ReplayableEvent::RegisterNode {
                authority: Address::from([9u8; 32]),
                node: Address::from([10u8; 32]),
                id: NodeId(1),
            },
            ReplayableEvent::JoinCommittee {
                node: Address::from([11u8; 32]),
                stake: TAPE(0),
                vote_authority: Address::from([12u8; 32]),
                preferences: NodePreferences::zeroed(),
                activation_epoch: EpochNumber(0),
            },
        ];
        assert_eq!(events.len(), 10);
    }

    #[test]
    fn test_snapshot_log_construction() {
        let log = SnapshotLog {
            epoch: EpochNumber(42),
            start_slot: SlotNumber(100),
            end_slot: SlotNumber(200),
            entries: vec![
                SnapshotEntry {
                    slot: SlotNumber(100),
                    block_time: Some(1_700_000_000),
                    records: vec![record(ReplayableEvent::AdvanceEpoch {
                        old_epoch: EpochNumber(41),
                        new_epoch: EpochNumber(42),
                        timestamp: 0,
                        total_stake: TAPE(0),
                        committee_count: 0,
                        preferences: NodePreferences::zeroed(),
                        subsidy: TAPE(0),
                        nonce: Hash::default(),
                    })],
                },
                SnapshotEntry {
                    slot: SlotNumber(150),
                    block_time: Some(1_700_000_050),
                    records: vec![
                        record(ReplayableEvent::Track(ReplayTrack {
                            epoch: EpochNumber(42),
                            ..raw_replay_track()
                        })),
                        record(ReplayableEvent::BlockProposed {
                            block_id: Hash::from([4u8; 32]),
                            epoch: EpochNumber(42),
                            group: GroupIndex(0),
                            turn: 4,
                            leader_spool: 0,
                            node: Address::from([1u8; 32]),
                            receipts_root: Hash::from([5u8; 32]),
                            parents: vec![],
                            tracks: vec![BlockTrackEntry::new(Address::from([1u8; 32]), crate::types::SpoolMask::first_n(14))],
                        }),
                    ],
                },
            ],
        };

        assert_eq!(log.epoch, EpochNumber(42));
        assert_eq!(log.entries.len(), 2);
        assert_eq!(log.entries[1].records.len(), 2);
    }

    #[cfg(feature = "wincode")]
    #[test]
    fn test_snapshot_log_wincode_roundtrip() {
        let log = SnapshotLog {
            epoch: EpochNumber(42),
            start_slot: SlotNumber(100),
            end_slot: SlotNumber(200),
            entries: vec![SnapshotEntry {
                slot: SlotNumber(150),
                block_time: Some(1_700_000_050),
                records: vec![
                    record(ReplayableEvent::AdvanceEpoch {
                        old_epoch: EpochNumber(41),
                        new_epoch: EpochNumber(42),
                        timestamp: 0,
                        total_stake: TAPE(0),
                        committee_count: 0,
                        preferences: NodePreferences::zeroed(),
                        subsidy: TAPE(0),
                        nonce: Hash::default(),
                    }),
                    record(ReplayableEvent::Track(ReplayTrack {
                        state: CompressedTrack {
                            tape: Address::from([0xAB; 32]),
                            ..raw_replay_track().state
                        },
                        epoch: EpochNumber(42),
                        ..raw_replay_track()
                    })),
                    record(ReplayableEvent::SyncSpool {
                        node: Address::from([0xCD; 32]),
                        epoch: EpochNumber(42),
                        group: GroupIndex(0),
                        spool: SpoolIndex::from(7),
                    }),
                ],
            }],
        };

        let bytes = wincode::serialize(&log).expect("serialize");
        let recovered: SnapshotLog = wincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(recovered, log);
    }

    #[cfg(feature = "wincode")]
    #[test]
    fn test_replayable_event_wincode_roundtrip() {
        let events = vec![
            ReplayableEvent::Track(raw_replay_track()),
            ReplayableEvent::Track(blob_replay_track()),
            ReplayableEvent::BlockProposed {
                block_id: Hash::from([2u8; 32]),
                epoch: EpochNumber(10),
                group: GroupIndex(1),
                turn: 2,
                leader_spool: 3,
                node: Address::from([2u8; 32]),
                receipts_root: Hash::from([8u8; 32]),
                parents: vec![Hash::from([1u8; 32])],
                tracks: vec![BlockTrackEntry::new(Address::from([4u8; 32]), crate::types::SpoolMask::first_n(14))],
            },
            ReplayableEvent::JoinCommittee {
                node: Address::from([3u8; 32]),
                stake: TAPE(0),
                vote_authority: Address::from([4u8; 32]),
                preferences: NodePreferences::zeroed(),
                activation_epoch: EpochNumber(0),
            },
        ];

        for event in &events {
            let bytes = wincode::serialize(event).expect("serialize");
            let recovered: ReplayableEvent = wincode::deserialize(&bytes).expect("deserialize");
            assert_eq!(&recovered, event);
        }
    }

    // ReplayTrack with blob data round-trips via wincode.
    #[cfg(feature = "wincode")]
    #[test]
    fn test_replay_track_blob_roundtrip() {
        let track = blob_replay_track();
        let bytes = wincode::serialize(&track).expect("serialize");
        let recovered: ReplayTrack = wincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(recovered, track);
    }

    // framed serialization roundtrips through to_bytes/from_bytes
    #[cfg(feature = "wincode")]
    #[test]
    fn snapshot_framed_roundtrip() {
        let log = SnapshotLog {
            epoch: EpochNumber(42),
            start_slot: SlotNumber(100),
            end_slot: SlotNumber(200),
            entries: vec![
                SnapshotEntry {
                    slot: SlotNumber(100),
                    block_time: Some(1_700_000_000),
                    records: vec![record(ReplayableEvent::AdvanceEpoch {
                        old_epoch: EpochNumber(41),
                        new_epoch: EpochNumber(42),
                        timestamp: 0,
                        total_stake: TAPE(0),
                        committee_count: 0,
                        preferences: NodePreferences::zeroed(),
                        subsidy: TAPE(0),
                        nonce: Hash::default(),
                    })],
                },
                SnapshotEntry {
                    slot: SlotNumber(150),
                    block_time: Some(1_700_000_050),
                    records: vec![
                        record(ReplayableEvent::Track(blob_replay_track())),
                        record(ReplayableEvent::BlockProposed {
                            block_id: Hash::from([6u8; 32]),
                            epoch: EpochNumber(42),
                            group: GroupIndex(0),
                            turn: 6,
                            leader_spool: 0,
                            node: Address::from([1u8; 32]),
                            receipts_root: Hash::from([7u8; 32]),
                            parents: vec![],
                            tracks: vec![BlockTrackEntry::new(Address::from([9u8; 32]), crate::types::SpoolMask::first_n(14))],
                        }),
                        record(ReplayableEvent::SyncSpool {
                            node: Address::from([0xCD; 32]),
                            epoch: EpochNumber(42),
                            group: GroupIndex(0),
                            spool: SpoolIndex::from(7),
                        }),
                    ],
                },
            ],
        };

        let bytes = log.to_bytes().expect("to_bytes");
        let recovered = SnapshotLog::from_bytes(&bytes).expect("from_bytes");

        assert_eq!(recovered, log);
    }

    // empty snapshot log roundtrips correctly
    #[cfg(feature = "wincode")]
    #[test]
    fn snapshot_empty_roundtrip() {
        let log = SnapshotLog {
            epoch: EpochNumber(5),
            start_slot: SlotNumber(0),
            end_slot: SlotNumber(0),
            entries: vec![],
        };

        let bytes = log.to_bytes().expect("to_bytes");
        let recovered = SnapshotLog::from_bytes(&bytes).expect("from_bytes");

        assert_eq!(recovered, log);
    }

    // standby, share, rewind, renew, and key rotation events roundtrip through wincode
    #[cfg(feature = "wincode")]
    #[test]
    fn standby_roundtrip() {
        let events = [
            ReplayableEvent::StandbyVoted {
                standby: Address::from([0x77; 32]),
                spool: SpoolIndex(19),
                epoch: EpochNumber(12),
            },
            ReplayableEvent::RewindTape {
                tape: Address::from([0x11; 32]),
                id: TapeNumber(3),
                epoch: EpochNumber(12),
                tree_start: TrackNumber(9),
                rewind_count: 2,
            },
            ReplayableEvent::RenewTape {
                tape: Address::from([0x12; 32]),
                id: TapeNumber(4),
                capacity: StorageUnits::from_bytes(4096),
                active_epoch: EpochNumber(12),
                expiry_epoch: EpochNumber(20),
                cost: TAPE(100),
                burned: TAPE(10),
                scheduled: TAPE(90),
                tree_start: TrackNumber(5),
                rewind_count: 1,
            },
            ReplayableEvent::PermissionCreated(ReplayPermission {
                tape: Address::from([0x21; 32]),
                tape_number: TapeNumber(3),
                tape_rewind_count: 2,
                reader: Address::from([0x22; 32]),
                key_hash: Hash::from([0x23; 32]),
                signer: Address::from([0x24; 32]),
                rent_payer: Address::from([0x25; 32]),
                expiry: 1_900_000_000,
            }),
            ReplayableEvent::PermissionClosed(ReplayPermissionKey {
                tape: Address::from([0x21; 32]),
                reader: Address::from([0x22; 32]),
                key_hash: Hash::from([0x23; 32]),
            }),
            ReplayableEvent::TapeKeyRotated {
                tape: Address::from([0x21; 32]),
                encryption_index: 7,
            },
            ReplayableEvent::SetNodeName {
                node: Address::from([0x22; 32]),
                name: *b"alpha-west-01\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0",
            },
            ReplayableEvent::SetNodeNetworkAddress {
                node: Address::from([0x22; 32]),
                network_address: NetworkAddress::new_ipv4([10, 0, 0, 1], 8443),
            },
            ReplayableEvent::SetNodeNetworkTls {
                node: Address::from([0x22; 32]),
                network_tls: NetworkTlsPubkey::from([0x33; 32]),
            },
            ReplayableEvent::SetNodeVoteAuthority {
                node: Address::from([0x22; 32]),
                vote_authority: Address::from([0x24; 32]),
            },
            ReplayableEvent::SetNodeAuthority {
                node: Address::from([0x22; 32]),
                authority: Address::from([0x25; 32]),
            },
            ReplayableEvent::SetNodeCommissionRate {
                node: Address::from([0x22; 32]),
                commission_rate: BasisPoints::new(500),
            },
            ReplayableEvent::SetNodePreference {
                node: Address::from([0x22; 32]),
                preference: NodePreferenceChange::EpochDuration(EpochDuration(120)),
            },
        ];

        for event in events {
            let bytes = wincode::serialize(&event).expect("serialize");
            let recovered: ReplayableEvent = wincode::deserialize(&bytes).expect("deserialize");

            assert_eq!(recovered, event);
        }
    }
}
