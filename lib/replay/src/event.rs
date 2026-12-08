//! Tapedrive event parsing from the data of `Event` inner instructions.

use tape_api::event::{
    parse_block_proposed_event, AssignmentFinalized, BlockProposed, CommissionClaimed,
    EpochAdvanced, EpochCommitted, EpochCreated, EventType, NodeEvicted, NodeJoinedCommittee,
    NodeRegistered, PermissionClosed, PermissionCreated, PoolAdvanced, SnapshotFinalized,
    SpoolSynced, StakeDeposited, StakeUnlockRequested, StakeWithdrawn, StandbyVoted, TapeClosed,
    TapeExtended, TapeKeyRotated, TapeRenewed, TapeReserved, TapeRewound, TrackDeleted,
    TrackInvalidated, TrackWritten, VoteProposed, VoteRecorded,
};
use tape_core::block::BlockTrackEntry;
use tape_crypto::Hash;

use crate::error::ParseError;

/// Bytes of discriminator ahead of an event's struct
const EVENT_DISCRIMINATOR_SIZE: usize = 8;

/// Parsed tapedrive event from a transaction's inner instructions.
///
/// This enum wraps all event types emitted by the tapedrive program.
/// Events contain execution-time state that enables correct processing
/// during historical catch-up.
#[derive(Debug, Clone)]
pub enum TapedriveEvent {
    VoteProposed(VoteProposed),
    VoteRecorded(VoteRecorded),
    SnapshotFinalized(SnapshotFinalized),
    AssignmentFinalized(AssignmentFinalized),
    EpochCreated(EpochCreated),
    EpochCommitted(EpochCommitted),
    EpochAdvanced(EpochAdvanced),
    BlockProposed {
        event: BlockProposed,
        parents: Vec<Hash>,
        tracks: Vec<BlockTrackEntry>,
    },
    TrackDeleted(TrackDeleted),
    TrackInvalidated(TrackInvalidated),
    TrackWritten(TrackWritten),
    TapeReserved(TapeReserved),
    TapeExtended(TapeExtended),
    TapeClosed(TapeClosed),
    TapeRewound(TapeRewound),
    TapeRenewed(TapeRenewed),
    TapeKeyRotated(TapeKeyRotated),
    PermissionCreated(PermissionCreated),
    PermissionClosed(PermissionClosed),
    NodeRegistered(NodeRegistered),
    NodeJoinedCommittee(NodeJoinedCommittee),
    NodeEvicted(NodeEvicted),
    StandbyVoted(StandbyVoted),
    SpoolSynced(SpoolSynced),
    PoolAdvanced(PoolAdvanced),
    StakeDeposited(StakeDeposited),
    StakeUnlockRequested(StakeUnlockRequested),
    StakeWithdrawn(StakeWithdrawn),
    CommissionClaimed(CommissionClaimed),
}

/// Parse the bytes an `Event` instruction carries after its own discriminator
///
/// They are the event's `to_bytes()`: an 8-byte discriminator, then the struct.
pub fn parse_event_data(data: &[u8]) -> Result<TapedriveEvent, ParseError> {
    if data.len() < EVENT_DISCRIMINATOR_SIZE {
        return Err(ParseError::InvalidEvent);
    }

    // First byte of discriminator is the EventType
    let event_type = EventType::try_from(data[0]).map_err(|_| ParseError::InvalidEvent)?;

    // The payload sits at any offset of an instruction's data, so every read
    // below copies the struct out with no alignment requirement.
    let event_data = &data[EVENT_DISCRIMINATOR_SIZE..];

    match event_type {
        EventType::VoteProposed => {
            let event = bytemuck::try_pod_read_unaligned::<VoteProposed>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::VoteProposed(event))
        }
        EventType::VoteRecorded => {
            let event = bytemuck::try_pod_read_unaligned::<VoteRecorded>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::VoteRecorded(event))
        }
        EventType::SnapshotFinalized => {
            let event = bytemuck::try_pod_read_unaligned::<SnapshotFinalized>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::SnapshotFinalized(event))
        }
        EventType::AssignmentFinalized => {
            let event = bytemuck::try_pod_read_unaligned::<AssignmentFinalized>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::AssignmentFinalized(event))
        }
        EventType::EpochCommitted => {
            let event = bytemuck::try_pod_read_unaligned::<EpochCommitted>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::EpochCommitted(event))
        }
        EventType::EpochCreated => {
            let event = bytemuck::try_pod_read_unaligned::<EpochCreated>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::EpochCreated(event))
        }
        EventType::EpochAdvanced => {
            let event = bytemuck::try_pod_read_unaligned::<EpochAdvanced>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::EpochAdvanced(event))
        }
        EventType::BlockProposed => {
            let (event, parents, tracks) =
                parse_block_proposed_event(event_data).map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::BlockProposed {
                event,
                parents,
                tracks,
            })
        }
        EventType::TrackDeleted => {
            let event = bytemuck::try_pod_read_unaligned::<TrackDeleted>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::TrackDeleted(event))
        }
        EventType::TrackInvalidated => {
            let event = bytemuck::try_pod_read_unaligned::<TrackInvalidated>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::TrackInvalidated(event))
        }
        EventType::TrackWritten => {
            let event = bytemuck::try_pod_read_unaligned::<TrackWritten>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::TrackWritten(event))
        }
        EventType::TapeReserved => {
            let event = bytemuck::try_pod_read_unaligned::<TapeReserved>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::TapeReserved(event))
        }
        EventType::TapeExtended => {
            let event = bytemuck::try_pod_read_unaligned::<TapeExtended>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::TapeExtended(event))
        }
        EventType::TapeKeyRotated => {
            let event = bytemuck::try_pod_read_unaligned::<TapeKeyRotated>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::TapeKeyRotated(event))
        }
        EventType::PermissionCreated => {
            let event = bytemuck::try_pod_read_unaligned::<PermissionCreated>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::PermissionCreated(event))
        }
        EventType::PermissionClosed => {
            let event = bytemuck::try_pod_read_unaligned::<PermissionClosed>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::PermissionClosed(event))
        }
        EventType::NodeRegistered => {
            let event = bytemuck::try_pod_read_unaligned::<NodeRegistered>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::NodeRegistered(event))
        }
        EventType::NodeJoinedCommittee => {
            let event = bytemuck::try_pod_read_unaligned::<NodeJoinedCommittee>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::NodeJoinedCommittee(event))
        }
        EventType::NodeEvicted => {
            let event = bytemuck::try_pod_read_unaligned::<NodeEvicted>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::NodeEvicted(event))
        }
        EventType::StandbyVoted => {
            let event = bytemuck::try_pod_read_unaligned::<StandbyVoted>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::StandbyVoted(event))
        }
        EventType::SpoolSynced => {
            let event = bytemuck::try_pod_read_unaligned::<SpoolSynced>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::SpoolSynced(event))
        }
        EventType::PoolAdvanced => {
            let event = bytemuck::try_pod_read_unaligned::<PoolAdvanced>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::PoolAdvanced(event))
        }
        EventType::StakeDeposited => {
            let event = bytemuck::try_pod_read_unaligned::<StakeDeposited>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::StakeDeposited(event))
        }
        EventType::StakeUnlockRequested => {
            let event = bytemuck::try_pod_read_unaligned::<StakeUnlockRequested>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::StakeUnlockRequested(event))
        }
        EventType::StakeWithdrawn => {
            let event = bytemuck::try_pod_read_unaligned::<StakeWithdrawn>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::StakeWithdrawn(event))
        }
        EventType::CommissionClaimed => {
            let event = bytemuck::try_pod_read_unaligned::<CommissionClaimed>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::CommissionClaimed(event))
        }
        EventType::TapeClosed => {
            let event = bytemuck::try_pod_read_unaligned::<TapeClosed>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::TapeClosed(event))
        }
        EventType::TapeRewound => {
            let event = bytemuck::try_pod_read_unaligned::<TapeRewound>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::TapeRewound(event))
        }
        EventType::TapeRenewed => {
            let event = bytemuck::try_pod_read_unaligned::<TapeRenewed>(event_data)
                .map_err(|_| ParseError::InvalidEvent)?;
            Ok(TapedriveEvent::TapeRenewed(event))
        }
        EventType::Unknown => Err(ParseError::InvalidEvent),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::prelude::*;
    use tape_core::spooler::{GroupIndex, VirtualGroup};
    use tape_core::system::{NodePreferences, VoteKind};
    use tape_core::types::{BasisPoints, EpochDuration, SpoolBitmap, TapeNumber, TrackNumber};
    use tape_core::types::coin::TAPE;
    use tape_crypto::address::Address;
    use tape_crypto::Hash;

    fn encode_event<T: bytemuck::Pod>(event_type: EventType, event: &T) -> Vec<u8> {
        let mut data = vec![event_type as u8];
        data.extend_from_slice(&[0u8; 7]); // Rest of 8-byte discriminator
        data.extend_from_slice(bytemuck::bytes_of(event));
        data
    }

    #[test]
    fn parse_epoch_committed_event() {
        let event = EpochCommitted {
            epoch: EpochNumber(5),
            next_nonce: Hash::from([0x42; 32]),
        };

        let data = encode_event(EventType::EpochCommitted, &event);
        let parsed = parse_event_data(&data).unwrap();

        match parsed {
            TapedriveEvent::EpochCommitted(e) => {
                assert_eq!(e.epoch, EpochNumber(5));
                assert_eq!(e.next_nonce, Hash::from([0x42; 32]));
            }
            _ => panic!("Expected EpochCommitted event"),
        }
    }

    #[test]
    fn parse_epoch_advanced_event() {
        let event = EpochAdvanced {
            old_epoch: EpochNumber(5),
            new_epoch: EpochNumber(6),
            timestamp: 0,
            total_stake: TAPE(0),
            committee_count: 10,
            preferences: NodePreferences {
                network_capacity: StorageUnits::mb(1000),
                storage_price: TAPE(0),
                committee_size: 0,
                spool_groups: 0,
                burn_fee_bps: BasisPoints(0),
                subsidy_decay_bps: BasisPoints(0),
                access_threshold: TAPE(0),
                epoch_duration: EpochDuration(0),
                spool_size: StorageUnits::zero(),
                max_reservation_epochs: 0,
                challenge_cadence: 0,
                leader_window_slots: 10,
            },
            nonce: Hash::default(),
            subsidy: TAPE(0),
        };

        let data = encode_event(EventType::EpochAdvanced, &event);
        let parsed = parse_event_data(&data).unwrap();

        match parsed {
            TapedriveEvent::EpochAdvanced(e) => {
                assert_eq!(e.old_epoch, EpochNumber(5));
                assert_eq!(e.new_epoch, EpochNumber(6));
            }
            _ => panic!("Expected EpochAdvanced event"),
        }
    }

    #[test]
    fn parse_block_proposed_event_test() {
        use tape_api::event::encode_block_proposed_event;
        use tape_core::types::SpoolMask;

        let node = Address::new_unique();
        let parents = vec![Hash::from([0x11; 32])];
        let tracks = vec![BlockTrackEntry::new(
            Address::new_unique(),
            SpoolMask::first_n(14),
        )];
        let event = BlockProposed {
            block_id: Hash::from([0x99; 32]),
            epoch: EpochNumber(10),
            group: GroupIndex(2),
            turn: 7,
            node,
            receipts_root: Hash::from([0xAA; 32]),
            leader_spool: 3,
            parent_count: parents.len() as u64,
            track_count: tracks.len() as u64,
        };

        let data = encode_block_proposed_event(&event, &parents, &tracks);
        let parsed = parse_event_data(&data).unwrap();

        match parsed {
            TapedriveEvent::BlockProposed {
                event: e,
                parents: p,
                tracks: t,
            } => {
                assert_eq!(e, event);
                assert_eq!(p, parents);
                assert_eq!(t, tracks);
            }
            _ => panic!("Expected BlockProposed event"),
        }
    }

    #[test]
    fn parse_track_written_event() {
        let track = Address::new_unique();
        let tape = Address::new_unique();
        let event = TrackWritten {
            epoch: EpochNumber(3),
            track,
            tape,
            tape_number: TapeNumber(9),
            group: VirtualGroup(5),
            track_number: TrackNumber(7),
            flags: 0b11,
            track_hash: Hash::default(),
        };

        let data = encode_event(EventType::TrackWritten, &event);
        let parsed = parse_event_data(&data).unwrap();

        match parsed {
            TapedriveEvent::TrackWritten(e) => {
                assert_eq!(e.track, track);
                assert_eq!(e.tape, tape);
                assert_eq!(e.epoch, EpochNumber(3));
                assert_eq!(e.track_number, TrackNumber(7));
                assert_eq!(e.group, VirtualGroup(5));
                assert_eq!(e.flags, 0b11);
            }
            _ => panic!("Expected TrackWritten event"),
        }
    }

    #[test]
    fn parse_vote_proposed_event() {
        let vote = Address::new_unique();
        let proposed = VoteProposed {
            kind: VoteKind::Snapshot as u64,
            vote,
            voting_epoch: EpochNumber(21),
            target_epoch: EpochNumber(20),
            hash: Hash::from([0x55; 32]),
            total_groups: 5,
        };

        let data = encode_event(EventType::VoteProposed, &proposed);

        match parse_event_data(&data).unwrap() {
            TapedriveEvent::VoteProposed(decoded) => {
                assert_eq!(decoded.kind, VoteKind::Snapshot as u64);
                assert_eq!(decoded.vote, vote);
                assert_eq!(decoded.target_epoch, EpochNumber(20));
                assert_eq!(decoded.hash, Hash::from([0x55; 32]));
            }
            _ => panic!("Expected VoteProposed event"),
        }
    }

    #[test]
    fn parse_vote_recorded_event() {
        let vote = Address::new_unique();
        let recorded = VoteRecorded {
            kind: VoteKind::Assignment as u64,
            vote,
            voting_epoch: EpochNumber(20),
            target_epoch: EpochNumber(21),
            hash: Hash::from([0x66; 32]),
            group: GroupIndex(3),
            signer_count: 14,
            signed_groups: 4,
            total_groups: 5,
            bitmap: SpoolBitmap::from_indices(&[0, 3, 7]),
        };

        let data = encode_event(EventType::VoteRecorded, &recorded);

        match parse_event_data(&data).unwrap() {
            TapedriveEvent::VoteRecorded(decoded) => {
                assert_eq!(decoded.kind, VoteKind::Assignment as u64);
                assert_eq!(decoded.vote, vote);
                assert_eq!(decoded.group, recorded.group);
                assert_eq!(decoded.signer_count, recorded.signer_count);
                assert_eq!(decoded.signed_groups, 4);
                assert_eq!(decoded.bitmap, recorded.bitmap);
            }
            _ => panic!("Expected VoteRecorded event"),
        }
    }

    #[test]
    fn parse_snapshot_finalized_event() {
        let snapshot_tape = Address::new_unique();
        let finalized = SnapshotFinalized {
            epoch: EpochNumber(20),
            hash: Hash::from([0x55; 32]),
            snapshot_tape,
        };

        let data = encode_event(EventType::SnapshotFinalized, &finalized);
        let parsed = parse_event_data(&data).unwrap();

        match parsed {
            TapedriveEvent::SnapshotFinalized(decoded) => {
                assert_eq!(decoded.epoch, finalized.epoch);
                assert_eq!(decoded.hash, finalized.hash);
                assert_eq!(decoded.snapshot_tape, snapshot_tape);
            }
            _ => panic!("Expected SnapshotFinalized event"),
        }
    }

    #[test]
    fn parse_assignment_finalized_event() {
        let group_account = Address::new_unique();
        let finalized = AssignmentFinalized {
            epoch: EpochNumber(21),
            hash: Hash::from([0x66; 32]),
            group: GroupIndex(3),
            group_account,
            size: StorageUnits::mb(10),
            total_groups: 4,
            total_assigned: StorageUnits::mb(800),
        };

        let data = encode_event(EventType::AssignmentFinalized, &finalized);
        let parsed = parse_event_data(&data).unwrap();

        match parsed {
            TapedriveEvent::AssignmentFinalized(decoded) => {
                assert_eq!(decoded.epoch, finalized.epoch);
                assert_eq!(decoded.hash, finalized.hash);
                assert_eq!(decoded.group, finalized.group);
                assert_eq!(decoded.group_account, group_account);
                assert_eq!(decoded.total_groups, 4);
            }
            _ => panic!("Expected AssignmentFinalized event"),
        }
    }

    #[test]
    fn parse_tape_reserved_event() {
        let tape = Address::new_unique();
        let authority = Address::new_unique();
        let event = TapeReserved {
            tape,
            id: TapeNumber(1),
            flags: 0,
            authority,
            capacity: StorageUnits::mb(1000),
            active_epoch: EpochNumber(1),
            expiry_epoch: EpochNumber(10),
            cost: TAPE(100),
            burned: TAPE(10),
            scheduled: TAPE(90),
        };

        let data = encode_event(EventType::TapeReserved, &event);
        let parsed = parse_event_data(&data).unwrap();

        match parsed {
            TapedriveEvent::TapeReserved(e) => {
                assert_eq!(e.tape, tape);
                assert_eq!(e.authority, authority);
                assert_eq!(e.capacity, StorageUnits::mb(1000));
            }
            _ => panic!("Expected TapeReserved event"),
        }
    }

    // A tape extended event decodes from its encoded bytes.
    #[test]
    fn parse_tape_extended_event() {
        let tape = Address::new_unique();
        let payer = Address::new_unique();
        let event = TapeExtended {
            tape,
            payer,
            capacity: StorageUnits::mb(2000),
            active_epoch: EpochNumber(1),
            expiry_epoch: EpochNumber(20),
            cost: TAPE(100),
            burned: TAPE(10),
            scheduled: TAPE(90),
        };

        let data = encode_event(EventType::TapeExtended, &event);
        let parsed = parse_event_data(&data).expect("parse succeeds");

        match parsed {
            TapedriveEvent::TapeExtended(e) => {
                assert_eq!(e.tape, tape);
                assert_eq!(e.payer, payer);
                assert_eq!(e.capacity, StorageUnits::mb(2000));
                assert_eq!(e.expiry_epoch, EpochNumber(20));
            }
            _ => panic!("Expected TapeExtended event"),
        }
    }

    #[test]
    fn parse_stake_and_commission_events() {
        let stake = Address::new_unique();
        let authority = Address::new_unique();
        let pool = Address::new_unique();
        let node = Address::new_unique();

        let deposited = StakeDeposited {
            stake,
            authority,
            pool,
            amount: TAPE(10),
            activation_epoch: EpochNumber(8),
        };
        let data = encode_event(EventType::StakeDeposited, &deposited);
        match parse_event_data(&data).unwrap() {
            TapedriveEvent::StakeDeposited(event) => {
                assert_eq!(event.stake, stake);
                assert_eq!(event.amount, TAPE(10));
            }
            other => panic!("Expected StakeDeposited event, got {other:?}"),
        }

        let unlock = StakeUnlockRequested {
            stake,
            authority,
            pool,
            amount: TAPE(9),
            withdraw_epoch: EpochNumber(10),
        };
        let data = encode_event(EventType::StakeUnlockRequested, &unlock);
        match parse_event_data(&data).unwrap() {
            TapedriveEvent::StakeUnlockRequested(event) => {
                assert_eq!(event.stake, stake);
                assert_eq!(event.withdraw_epoch, EpochNumber(10));
            }
            other => panic!("Expected StakeUnlockRequested event, got {other:?}"),
        }

        let withdrawn = StakeWithdrawn {
            stake,
            authority,
            pool,
            principal: TAPE(8),
            rewards: TAPE(7),
        };
        let data = encode_event(EventType::StakeWithdrawn, &withdrawn);
        match parse_event_data(&data).unwrap() {
            TapedriveEvent::StakeWithdrawn(event) => {
                assert_eq!(event.stake, stake);
                assert_eq!(event.rewards, TAPE(7));
            }
            other => panic!("Expected StakeWithdrawn event, got {other:?}"),
        }

        let commission = CommissionClaimed {
            node,
            authority,
            amount: TAPE(6),
        };
        let data = encode_event(EventType::CommissionClaimed, &commission);
        match parse_event_data(&data).unwrap() {
            TapedriveEvent::CommissionClaimed(event) => {
                assert_eq!(event.node, node);
                assert_eq!(event.amount, TAPE(6));
            }
            other => panic!("Expected CommissionClaimed event, got {other:?}"),
        }
    }

    // bytes shorter than the discriminator, or with a struct of the wrong size, are refused
    #[test]
    fn parse_invalid_event_data() {
        let short = parse_event_data(&[EventType::EpochCommitted as u8, 0, 0]);
        assert!(matches!(short, Err(ParseError::InvalidEvent)));

        let event = EpochCommitted {
            epoch: EpochNumber(5),
            next_nonce: Hash::default(),
        };
        let mut cut = encode_event(EventType::EpochCommitted, &event);
        cut.pop();
        assert!(matches!(parse_event_data(&cut), Err(ParseError::InvalidEvent)));
    }

    // the program emits no event the parser has no type for, so one is refused
    #[test]
    fn parse_unknown_event_type() {
        let mut data = vec![0xFFu8; 8];
        data.extend_from_slice(&[0u8; 32]);

        let result = parse_event_data(&data);

        assert!(matches!(result, Err(ParseError::InvalidEvent)));
    }

    // an event decodes at an odd offset, as it sits in an instruction's data
    #[test]
    fn parse_unaligned_event() {
        let event = EpochCommitted {
            epoch: EpochNumber(7),
            next_nonce: Hash::from([0x11; 32]),
        };
        let mut data = vec![0u8];
        data.extend_from_slice(&encode_event(EventType::EpochCommitted, &event));

        let parsed = parse_event_data(&data[1..]).expect("event decodes");

        assert!(matches!(parsed, TapedriveEvent::EpochCommitted(e) if e.epoch == EpochNumber(7)));
    }

    // a standby voted event decodes with its standby, spool and epoch intact
    #[test]
    fn standby_roundtrip() {
        let standby = Address::new_unique();
        let event = StandbyVoted {
            standby,
            spool: SpoolIndex(17),
            epoch: EpochNumber(11),
        };

        let data = encode_event(EventType::StandbyVoted, &event);
        let parsed = parse_event_data(&data).expect("standby event decodes");

        match parsed {
            TapedriveEvent::StandbyVoted(decoded) => {
                assert_eq!(decoded.standby, standby);
                assert_eq!(decoded.spool, SpoolIndex(17));
                assert_eq!(decoded.epoch, EpochNumber(11));
            }
            other => panic!("expected StandbyVoted, got {other:?}"),
        }
    }

    #[test]
    fn parse_share_and_key_rotation_events() {
        let tape = Address::new_unique();
        let reader = Address::new_unique();
        let key_hash = Hash::from([0x33; 32]);
        let signer = Address::new_unique();
        let rent_payer = Address::new_unique();

        let created = PermissionCreated {
            tape,
            tape_number: TapeNumber(42),
            tape_rewind_count: 3,
            reader,
            key_hash,
            signer,
            rent_payer,
            expiry: 1_900_000_000,
        };
        let data = encode_event(EventType::PermissionCreated, &created);
        match parse_event_data(&data).expect("PermissionCreated decodes") {
            TapedriveEvent::PermissionCreated(decoded) => {
                assert_eq!(decoded.tape, tape);
                assert_eq!(decoded.tape_number, TapeNumber(42));
                assert_eq!(decoded.tape_rewind_count, 3);
                assert_eq!(decoded.reader, reader);
                assert_eq!(decoded.key_hash, key_hash);
                assert_eq!(decoded.signer, signer);
                assert_eq!(decoded.rent_payer, rent_payer);
                assert_eq!(decoded.expiry, 1_900_000_000);
            }
            other => panic!("expected PermissionCreated, got {other:?}"),
        }

        let closed = PermissionClosed {
            tape,
            reader,
            key_hash,
        };
        let data = encode_event(EventType::PermissionClosed, &closed);
        match parse_event_data(&data).expect("PermissionClosed decodes") {
            TapedriveEvent::PermissionClosed(decoded) => {
                assert_eq!(decoded.tape, tape);
                assert_eq!(decoded.reader, reader);
                assert_eq!(decoded.key_hash, key_hash);
            }
            other => panic!("expected PermissionClosed, got {other:?}"),
        }

        let rotated = TapeKeyRotated {
            tape,
            encryption_index: 7,
        };
        let data = encode_event(EventType::TapeKeyRotated, &rotated);
        match parse_event_data(&data).expect("TapeKeyRotated decodes") {
            TapedriveEvent::TapeKeyRotated(decoded) => {
                assert_eq!(decoded.tape, tape);
                assert_eq!(decoded.encryption_index, 7);
            }
            other => panic!("expected TapeKeyRotated, got {other:?}"),
        }
    }
}
