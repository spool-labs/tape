//! Merge instructions with their corresponding events.

use crate::error::ParseError;
use crate::event::TapedriveEvent;
use crate::instruction::{EmittedInstruction, ParsedInstruction, RawInstruction};
use std::collections::VecDeque;
use tape_api::program::tapedrive::permission_pda;
use tape_core::system::{eviction_vote_hash, invalidation_vote_hash, standby_vote_hash, VoteKind};

/// Merge each raw instruction with the events it emitted.
///
/// An instruction must have emitted the events its kind calls for, in
/// order, and no others.
pub fn merge(instructions: Vec<EmittedInstruction>) -> Result<Vec<ParsedInstruction>, ParseError> {
    let mut result = Vec::new();

    for emitted in instructions {
        let mut events: VecDeque<TapedriveEvent> = emitted.events.into();
        let parsed = match emitted.instruction {
            RawInstruction::CreateEpoch { epoch } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::EpochCreated(e)) => e,
                    None => return Err(ParseError::MissingEvent("EpochCreated")),
                    _ => return Err(ParseError::EventMismatch("expected EpochCreated event")),
                };
                if event.epoch != epoch {
                    return Err(ParseError::EventMismatch("unexpected EpochCreated event"));
                }
                ParsedInstruction::CreateEpoch { epoch, event }
            }

            RawInstruction::CommitEpoch => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::EpochCommitted(e)) => e,
                    None => return Err(ParseError::MissingEvent("EpochCommitted")),
                    _ => return Err(ParseError::EventMismatch("expected EpochCommitted event")),
                };
                ParsedInstruction::CommitEpoch { event }
            }

            RawInstruction::AdvanceEpoch => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::EpochAdvanced(e)) => e,
                    None => return Err(ParseError::MissingEvent("EpochAdvanced")),
                    _ => return Err(ParseError::EventMismatch("expected EpochAdvanced event")),
                };
                ParsedInstruction::AdvanceEpoch { event }
            }

            // Emits no event; consumers react by re-fetching protocol state.
            RawInstruction::StartNetwork => ParsedInstruction::StartNetwork,

            RawInstruction::SyncSpool { node, spool } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::SpoolSynced(e)) => e,
                    None => return Err(ParseError::MissingEvent("SpoolSynced")),
                    _ => return Err(ParseError::EventMismatch("expected SpoolSynced event")),
                };
                ParsedInstruction::SyncSpool { node, spool, event }
            }

            RawInstruction::ProposeSnapshot { hash, proposer } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::VoteProposed(e)) => e,
                    None => return Err(ParseError::MissingEvent("VoteProposed")),
                    _ => return Err(ParseError::EventMismatch("expected VoteProposed event")),
                };
                if event.kind != VoteKind::Snapshot as u64 || event.hash != hash {
                    return Err(ParseError::EventMismatch("unexpected VoteProposed event"));
                }
                ParsedInstruction::ProposeSnapshot { hash, proposer, event }
            }

            RawInstruction::VoteSnapshot { hash, group, submitter } => {
                // Direct member votes emit nothing until the group crosses its threshold.
                if events.is_empty() {
                    continue;
                }
                let event = match events.pop_front() {
                    Some(TapedriveEvent::VoteRecorded(e)) => e,
                    _ => return Err(ParseError::EventMismatch("expected VoteRecorded event")),
                };
                if event.kind != VoteKind::Snapshot as u64
                    || event.hash != hash
                    || event.group != group
                {
                    return Err(ParseError::EventMismatch("unexpected VoteRecorded event"));
                }
                ParsedInstruction::VoteSnapshot {
                    hash,
                    group,
                    submitter,
                    event,
                }
            }

            RawInstruction::FinalizeSnapshot { epoch } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::SnapshotFinalized(e)) => e,
                    None => return Err(ParseError::MissingEvent("SnapshotFinalized")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected SnapshotFinalized event",
                        ))
                    }
                };
                if event.epoch != epoch {
                    return Err(ParseError::EventMismatch("unexpected SnapshotFinalized event"));
                }
                ParsedInstruction::FinalizeSnapshot { epoch, event }
            }

            RawInstruction::ProposeAssignment { hash, proposer } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::VoteProposed(e)) => e,
                    None => return Err(ParseError::MissingEvent("VoteProposed")),
                    _ => return Err(ParseError::EventMismatch("expected VoteProposed event")),
                };
                if event.kind != VoteKind::Assignment as u64 || event.hash != hash {
                    return Err(ParseError::EventMismatch("unexpected VoteProposed event"));
                }
                ParsedInstruction::ProposeAssignment { hash, proposer, event }
            }

            RawInstruction::VoteAssignment {
                hash,
                group,
                submitter,
                root,
                settings,
            } => {
                // Direct member votes emit nothing until the group crosses its threshold.
                if events.is_empty() {
                    continue;
                }
                let event = match events.pop_front() {
                    Some(TapedriveEvent::VoteRecorded(e)) => e,
                    _ => return Err(ParseError::EventMismatch("expected VoteRecorded event")),
                };
                if event.kind != VoteKind::Assignment as u64
                    || event.hash != hash
                    || event.group != group
                {
                    return Err(ParseError::EventMismatch("unexpected VoteRecorded event"));
                }
                ParsedInstruction::VoteAssignment {
                    hash,
                    group,
                    submitter,
                    root,
                    settings,
                    event,
                }
            }

            RawInstruction::FinalizeGroup { epoch, group } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::AssignmentFinalized(e)) => e,
                    None => return Err(ParseError::MissingEvent("AssignmentFinalized")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected AssignmentFinalized event",
                        ))
                    }
                };
                if event.epoch != epoch || event.group != group {
                    return Err(ParseError::EventMismatch(
                        "unexpected AssignmentFinalized event",
                    ));
                }
                ParsedInstruction::FinalizeGroup { epoch, group, event }
            }

            RawInstruction::ProposeEviction { node, proposer } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::VoteProposed(e)) => e,
                    None => return Err(ParseError::MissingEvent("VoteProposed")),
                    _ => return Err(ParseError::EventMismatch("expected VoteProposed event")),
                };
                if event.kind != VoteKind::Eviction as u64
                    || event.hash != eviction_vote_hash(node)
                {
                    return Err(ParseError::EventMismatch("unexpected VoteProposed event"));
                }
                ParsedInstruction::ProposeEviction { node, proposer, event }
            }

            // A vote reaching supermajority emits the removal before the vote
            // record. Emit the removal so a replay takes the node out of the
            // joined set, then drain the vote record.
            RawInstruction::VoteEviction => {
                if events.is_empty() {
                    continue;
                }
                if let Some(TapedriveEvent::NodeEvicted(evicted)) = events.front() {
                    result.push(ParsedInstruction::NodeEvicted { event: *evicted });
                    events.pop_front();
                }
                let event = match events.pop_front() {
                    Some(TapedriveEvent::VoteRecorded(e)) => e,
                    None => return Err(ParseError::MissingEvent("VoteRecorded")),
                    _ => return Err(ParseError::EventMismatch("expected VoteRecorded event")),
                };
                if event.kind != VoteKind::Eviction as u64 {
                    return Err(ParseError::EventMismatch("unexpected VoteRecorded event"));
                }
                if !events.is_empty() {
                    return Err(ParseError::EventMismatch("unmatched event"));
                }
                continue;
            }

            RawInstruction::ProposeStandby { standby, spool, proposer } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::VoteProposed(e)) => e,
                    None => return Err(ParseError::MissingEvent("VoteProposed")),
                    _ => return Err(ParseError::EventMismatch("expected VoteProposed event")),
                };
                if event.kind != VoteKind::Standby as u64
                    || event.hash != standby_vote_hash(standby, spool)
                {
                    return Err(ParseError::EventMismatch("unexpected VoteProposed event"));
                }
                ParsedInstruction::ProposeStandby {
                    standby,
                    spool,
                    proposer,
                    event,
                }
            }

            // A standby vote crossing supermajority emits StandbyVoted before
            // the vote record. Surface StandbyVoted for replay, then drain the
            // vote record.
            RawInstruction::VoteStandby => {
                if events.is_empty() {
                    continue;
                }
                if let Some(TapedriveEvent::StandbyVoted(voted)) = events.front() {
                    result.push(ParsedInstruction::StandbyVoted { event: *voted });
                    events.pop_front();
                }
                let event = match events.pop_front() {
                    Some(TapedriveEvent::VoteRecorded(e)) => e,
                    None => return Err(ParseError::MissingEvent("VoteRecorded")),
                    _ => return Err(ParseError::EventMismatch("expected VoteRecorded event")),
                };
                if event.kind != VoteKind::Standby as u64 {
                    return Err(ParseError::EventMismatch("unexpected VoteRecorded event"));
                }
                if !events.is_empty() {
                    return Err(ParseError::EventMismatch("unmatched event"));
                }
                continue;
            }

            RawInstruction::TrackWrite {
                authority,
                key_kind,
                key_hash,
                object,
                value,
            } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::TrackWritten(e)) => e,
                    None => return Err(ParseError::MissingEvent("TrackWritten")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected TrackWritten event",
                        ))
                    }
                };
                ParsedInstruction::TrackWrite {
                    authority,
                    track: event.track,
                    key_kind,
                    key_hash,
                    object,
                    value,
                    event,
                }
            }

            RawInstruction::ProposeBlock {
                header,
                parents,
                tracks,
            } => {
                let (event, ev_parents, ev_tracks) = match events.pop_front() {
                    Some(TapedriveEvent::BlockProposed {
                        event,
                        parents,
                        tracks,
                    }) => (event, parents, tracks),
                    None => return Err(ParseError::MissingEvent("BlockProposed")),
                    _ => return Err(ParseError::EventMismatch("expected BlockProposed event")),
                };
                if event.epoch != header.epoch
                    || event.group != header.group
                    || event.turn != header.turn
                    || event.receipts_root != header.receipts_root
                    || event.parent_count != header.parent_count
                    || event.track_count != header.track_count
                    || ev_parents != parents
                    || ev_tracks != tracks
                {
                    return Err(ParseError::EventMismatch("unexpected BlockProposed event"));
                }
                ParsedInstruction::BlockProposed {
                    event,
                    parents,
                    tracks,
                }
            }

            RawInstruction::DeleteTrack { owner, track } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::TrackDeleted(e)) => e,
                    None => return Err(ParseError::MissingEvent("TrackDeleted")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected TrackDeleted event",
                        ))
                    }
                };
                ParsedInstruction::DeleteTrack {
                    owner,
                    track,
                    event,
                }
            }

            RawInstruction::ProposeInvalidation { track_hash, proposer } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::VoteProposed(e)) => e,
                    None => return Err(ParseError::MissingEvent("VoteProposed")),
                    _ => return Err(ParseError::EventMismatch("expected VoteProposed event")),
                };
                if event.kind != VoteKind::Invalidate as u64
                    || event.hash != invalidation_vote_hash(track_hash)
                {
                    return Err(ParseError::EventMismatch("unexpected VoteProposed event"));
                }
                ParsedInstruction::ProposeInvalidation {
                    track_hash,
                    proposer,
                    event,
                }
            }

            RawInstruction::VoteInvalidation { track } => {
                // Direct member votes below threshold emit no events.
                if events.is_empty() {
                    continue;
                }
                let invalidated = match events.pop_front() {
                    Some(TapedriveEvent::TrackInvalidated(e)) => e,
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected TrackInvalidated event",
                        ))
                    }
                };
                let recorded = match events.pop_front() {
                    Some(TapedriveEvent::VoteRecorded(e)) => e,
                    None => return Err(ParseError::MissingEvent("VoteRecorded")),
                    _ => return Err(ParseError::EventMismatch("expected VoteRecorded event")),
                };
                if recorded.kind != VoteKind::Invalidate as u64 {
                    return Err(ParseError::EventMismatch("unexpected VoteRecorded event"));
                }
                ParsedInstruction::InvalidateTrack {
                    track,
                    event: invalidated,
                }
            }

            RawInstruction::ReserveTape { owner, tape } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::TapeReserved(e)) => e,
                    None => return Err(ParseError::MissingEvent("TapeReserved")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected TapeReserved event",
                        ))
                    }
                };
                ParsedInstruction::ReserveTape {
                    owner,
                    tape,
                    event,
                }
            }

            RawInstruction::ExtendTape { payer, tape } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::TapeExtended(e)) => e,
                    None => return Err(ParseError::MissingEvent("TapeExtended")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected TapeExtended event",
                        ))
                    }
                };
                if event.tape != tape {
                    return Err(ParseError::EventMismatch("unexpected TapeExtended event"));
                }
                ParsedInstruction::ExtendTape {
                    payer,
                    tape,
                    event,
                }
            }

            RawInstruction::RegisterNode {
                authority,
                name,
                network_address,
                network_tls,
                vote_authority,
                preferences,
            } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::NodeRegistered(e)) => e,
                    None => return Err(ParseError::MissingEvent("NodeRegistered")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected NodeRegistered event",
                        ))
                    }
                };
                ParsedInstruction::RegisterNode {
                    authority,
                    name,
                    network_address,
                    network_tls,
                    vote_authority,
                    preferences,
                    event,
                }
            }

            RawInstruction::SetTapeDelegate { tape, delegate } => {
                ParsedInstruction::SetTapeDelegate { tape, delegate }
            }

            RawInstruction::CreatePermission {
                signer,
                tape,
                reader,
                key_hash,
                expiry,
            } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::PermissionCreated(e)) => e,
                    None => return Err(ParseError::MissingEvent("PermissionCreated")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected PermissionCreated event",
                        ))
                    }
                };
                if event.tape != tape
                    || event.signer != signer
                    || event.reader != reader
                    || event.key_hash != key_hash
                    || event.expiry != expiry
                {
                    return Err(ParseError::EventMismatch(
                        "unexpected PermissionCreated event",
                    ));
                }
                ParsedInstruction::CreatePermission { signer, tape, event }
            }

            RawInstruction::ClosePermission { signer, tape, permission } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::PermissionClosed(e)) => e,
                    None => return Err(ParseError::MissingEvent("PermissionClosed")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected PermissionClosed event",
                        ))
                    }
                };
                let (expected_permission, _) =
                    permission_pda(event.tape, event.reader, event.key_hash);
                if event.tape != tape || expected_permission != permission {
                    return Err(ParseError::EventMismatch(
                        "unexpected PermissionClosed event",
                    ));
                }
                ParsedInstruction::ClosePermission { signer, tape, event }
            }

            RawInstruction::RotateTapeKey { signer, tape } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::TapeKeyRotated(e)) => e,
                    None => return Err(ParseError::MissingEvent("TapeKeyRotated")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected TapeKeyRotated event",
                        ))
                    }
                };
                if event.tape != tape {
                    return Err(ParseError::EventMismatch("unexpected TapeKeyRotated event"));
                }
                ParsedInstruction::RotateTapeKey { signer, tape, event }
            }

            RawInstruction::CloseTape { authority, tape } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::TapeClosed(e)) => e,
                    None => return Err(ParseError::MissingEvent("TapeClosed")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected TapeClosed event",
                        ))
                    }
                };
                if event.tape != tape {
                    return Err(ParseError::EventMismatch("unexpected TapeClosed event"));
                }
                ParsedInstruction::CloseTape { authority, tape, event }
            }

            RawInstruction::RewindTape { authority, tape } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::TapeRewound(e)) => e,
                    None => return Err(ParseError::MissingEvent("TapeRewound")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected TapeRewound event",
                        ))
                    }
                };
                if event.tape != tape {
                    return Err(ParseError::EventMismatch("unexpected TapeRewound event"));
                }
                ParsedInstruction::RewindTape { authority, tape, event }
            }

            RawInstruction::RenewTape { authority, tape } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::TapeRenewed(e)) => e,
                    None => return Err(ParseError::MissingEvent("TapeRenewed")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected TapeRenewed event",
                        ))
                    }
                };
                if event.tape != tape {
                    return Err(ParseError::EventMismatch("unexpected TapeRenewed event"));
                }
                ParsedInstruction::RenewTape { authority, tape, event }
            }

            // The node setters emit no events; the parsed args are the payload.
            RawInstruction::SetName { node, name } => ParsedInstruction::SetName { node, name },
            RawInstruction::SetNetworkAddress { node, network_address } => {
                ParsedInstruction::SetNetworkAddress { node, network_address }
            }
            RawInstruction::SetNetworkTls { node, network_tls } => {
                ParsedInstruction::SetNetworkTls { node, network_tls }
            }
            RawInstruction::SetVoteAuthority { node, vote_authority } => {
                ParsedInstruction::SetVoteAuthority { node, vote_authority }
            }
            RawInstruction::SetAuthority { node, authority } => {
                ParsedInstruction::SetAuthority { node, authority }
            }
            RawInstruction::SetCommissionRate { node, commission_rate } => {
                ParsedInstruction::SetCommissionRate { node, commission_rate }
            }
            RawInstruction::SetPreference { node, preference } => {
                ParsedInstruction::SetPreference { node, preference }
            }

            RawInstruction::JoinCommittee { node } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::NodeJoinedCommittee(e)) => e,
                    None => return Err(ParseError::MissingEvent("NodeJoinedCommittee")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected NodeJoinedCommittee event",
                        ))
                    }
                };
                ParsedInstruction::JoinCommittee {
                    node,
                    event,
                }
            }

            RawInstruction::AddToBlacklist { node, entry } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::TrackWritten(e)) => e,
                    None => return Err(ParseError::MissingEvent("TrackWritten")),
                    _ => return Err(ParseError::EventMismatch("expected TrackWritten event")),
                };
                ParsedInstruction::AddToBlacklist { node, entry, event }
            }

            RawInstruction::RemoveFromBlacklist { node, track } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::TrackDeleted(e)) => e,
                    None => return Err(ParseError::MissingEvent("TrackDeleted")),
                    _ => return Err(ParseError::EventMismatch("expected TrackDeleted event")),
                };
                ParsedInstruction::RemoveFromBlacklist { node, track, event }
            }

            RawInstruction::AdvancePool { node } => {
                let track_event = match events.pop_front() {
                    Some(TapedriveEvent::TrackWritten(e)) => e,
                    None => return Err(ParseError::MissingEvent("TrackWritten")),
                    _ => return Err(ParseError::EventMismatch("expected TrackWritten event")),
                };
                let event = match events.pop_front() {
                    Some(TapedriveEvent::PoolAdvanced(e)) => e,
                    None => return Err(ParseError::MissingEvent("PoolAdvanced")),
                    _ => return Err(ParseError::EventMismatch("expected PoolAdvanced event")),
                };
                if event.node != node
                    || event.span.node != node
                    || event.epoch.checked_next() != Some(event.span.end_epoch)
                {
                    return Err(ParseError::EventMismatch("unexpected PoolAdvanced event"));
                }
                let span = event.span;
                ParsedInstruction::AdvancePool {
                    node,
                    span,
                    track_event,
                    event,
                }
            }

            RawInstruction::StakeWithPool {
                authority,
                pool,
                stake,
                amount,
            } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::StakeDeposited(e)) => e,
                    None => return Err(ParseError::MissingEvent("StakeDeposited")),
                    _ => return Err(ParseError::EventMismatch("expected StakeDeposited event")),
                };
                if event.authority != authority
                    || event.pool != pool
                    || event.stake != stake
                    || event.amount != amount
                {
                    return Err(ParseError::EventMismatch("unexpected StakeDeposited event"));
                }
                ParsedInstruction::StakeWithPool {
                    authority,
                    pool,
                    stake,
                    event,
                }
            }

            RawInstruction::RequestStakeUnlock {
                authority,
                pool,
                stake,
            } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::StakeUnlockRequested(e)) => e,
                    None => return Err(ParseError::MissingEvent("StakeUnlockRequested")),
                    _ => {
                        return Err(ParseError::EventMismatch(
                            "expected StakeUnlockRequested event",
                        ))
                    }
                };
                if event.authority != authority || event.pool != pool || event.stake != stake {
                    return Err(ParseError::EventMismatch(
                        "unexpected StakeUnlockRequested event",
                    ));
                }
                ParsedInstruction::RequestStakeUnlock {
                    authority,
                    pool,
                    stake,
                    event,
                }
            }

            RawInstruction::UnstakeFromPool {
                authority,
                pool,
                stake,
            } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::StakeWithdrawn(e)) => e,
                    None => return Err(ParseError::MissingEvent("StakeWithdrawn")),
                    _ => return Err(ParseError::EventMismatch("expected StakeWithdrawn event")),
                };
                if event.authority != authority || event.pool != pool || event.stake != stake {
                    return Err(ParseError::EventMismatch("unexpected StakeWithdrawn event"));
                }
                ParsedInstruction::UnstakeFromPool {
                    authority,
                    pool,
                    stake,
                    event,
                }
            }

            RawInstruction::ClaimCommission { authority, node } => {
                let event = match events.pop_front() {
                    Some(TapedriveEvent::CommissionClaimed(e)) => e,
                    None => return Err(ParseError::MissingEvent("CommissionClaimed")),
                    _ => return Err(ParseError::EventMismatch("expected CommissionClaimed event")),
                };
                if event.authority != authority || event.node != node {
                    return Err(ParseError::EventMismatch("unexpected CommissionClaimed event"));
                }
                ParsedInstruction::ClaimCommission {
                    authority,
                    node,
                    event,
                }
            }
        };

        if !events.is_empty() {
            return Err(ParseError::EventMismatch("unmatched event"));
        }
        result.push(parsed);
    }

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytemuck::Zeroable;
    use tape_api::event::{
        AssignmentFinalized, BlockProposed, EpochAdvanced, EpochCommitted, NodeEvicted,
        NodeJoinedCommittee, NodeRegistered, PermissionClosed, PermissionCreated, PoolAdvanced,
        SnapshotFinalized, SpoolSynced, StandbyVoted, TapeClosed, TapeExtended, TapeKeyRotated,
        TapeRenewed, TapeReserved, TapeRewound, TrackDeleted, TrackInvalidated, TrackWritten,
        VoteProposed, VoteRecorded,
    };
    use tape_api::instruction::ProposeBlockHeader;
    use tape_core::erasure::MAX_GROUP_SIZE;
    use tape_core::prelude::*;
    use tape_core::spooler::{GroupIndex, VirtualGroup};
    use tape_core::staking::RateSpan;
    use tape_core::system::{EpochPhase, ExchangeRate, NodePreferences, VoteKind};
    use tape_core::track::data::BlobData;
    use tape_core::track::types::TrackFlags;
    use tape_core::types::coin::TAPE;
    use tape_core::types::network::NetworkAddress;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_core::types::{SpoolBitmap, SpoolIndex, StorageUnits, TapeNumber, TrackNumber};
    use tape_crypto::address::Address;
    use tape_crypto::Hash;

    fn emitted(instruction: RawInstruction, events: Vec<TapedriveEvent>) -> EmittedInstruction {
        EmittedInstruction { instruction, events }
    }

    fn epoch_advanced_event() -> EpochAdvanced {
        EpochAdvanced {
            old_epoch: EpochNumber(5),
            new_epoch: EpochNumber(6),
            timestamp: 0,
            total_stake: TAPE(0),
            committee_count: 0,
            preferences: NodePreferences::zeroed(),
            subsidy: TAPE(0),
            nonce: Hash::default(),
        }
    }

    #[test]
    fn merge_commit_epoch() {
        let event = EpochCommitted {
            epoch: EpochNumber(5),
            next_nonce: Hash::from([0x42; 32]),
        };

        let merged = merge(vec![emitted(
            RawInstruction::CommitEpoch,
            vec![TapedriveEvent::EpochCommitted(event)],
        )])
        .unwrap();

        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::CommitEpoch { event } => {
                assert_eq!(event.epoch, EpochNumber(5));
            }
            _ => panic!("Expected CommitEpoch"),
        }
    }

    #[test]
    fn merge_advance_epoch() {
        let event = epoch_advanced_event();

        let instructions = vec![emitted(
            RawInstruction::AdvanceEpoch,
            vec![TapedriveEvent::EpochAdvanced(event)],
        )];

        let merged = merge(instructions).unwrap();

        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::AdvanceEpoch { event } => {
                assert_eq!(event.old_epoch, EpochNumber(5));
                assert_eq!(event.new_epoch, EpochNumber(6));
            }
            _ => panic!("Expected AdvanceEpoch"),
        }
    }

    #[test]
    fn merge_start_network() {
        // StartNetwork emits no event, and the advance after it keeps its own.
        let instructions = vec![
            emitted(RawInstruction::StartNetwork, vec![]),
            emitted(
                RawInstruction::AdvanceEpoch,
                vec![TapedriveEvent::EpochAdvanced(epoch_advanced_event())],
            ),
        ];

        let merged = merge(instructions).unwrap();

        assert_eq!(merged.len(), 2);
        assert!(matches!(merged[0], ParsedInstruction::StartNetwork));
        assert!(matches!(merged[1], ParsedInstruction::AdvanceEpoch { .. }));
    }

    // an event under an instruction that emits none is refused
    #[test]
    fn unmatched_event() {
        let event = TapedriveEvent::EpochAdvanced(epoch_advanced_event());

        let stray = merge(vec![emitted(RawInstruction::StartNetwork, vec![event.clone()])]);
        let extra = merge(vec![emitted(
            RawInstruction::AdvanceEpoch,
            vec![event.clone(), event],
        )]);

        assert!(matches!(stray, Err(ParseError::EventMismatch("unmatched event"))));
        assert!(matches!(extra, Err(ParseError::EventMismatch("unmatched event"))));
    }

    // an event stays with its own instruction, whatever the next one calls for
    #[test]
    fn neighbour_event() {
        let instructions = vec![
            emitted(RawInstruction::AdvanceEpoch, vec![]),
            emitted(
                RawInstruction::StartNetwork,
                vec![TapedriveEvent::EpochAdvanced(epoch_advanced_event())],
            ),
        ];

        let merged = merge(instructions);

        assert!(matches!(merged, Err(ParseError::MissingEvent("EpochAdvanced"))));
    }

    #[test]
    fn merge_snapshot_events() {
        let voted = VoteRecorded {
            kind: VoteKind::Snapshot as u64,
            vote: Address::new_unique(),
            voting_epoch: EpochNumber(8),
            target_epoch: EpochNumber(7),
            hash: Hash::from([0x55; 32]),
            group: GroupIndex(3),
            signer_count: 14,
            signed_groups: 1,
            total_groups: 5,
            bitmap: SpoolBitmap::from_indices(&[0, 1, 2]),
        };

        let merged = merge(vec![emitted(
            RawInstruction::VoteSnapshot {
                hash: Hash::from([0x55; 32]),
                group: GroupIndex(3),
                submitter: Address::new_unique(),
            },
            vec![TapedriveEvent::VoteRecorded(voted)],
        )])
        .unwrap();

        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::VoteSnapshot { group, event, .. } => {
                assert_eq!(*group, GroupIndex(3));
                assert_eq!(event.target_epoch, voted.target_epoch);
                assert_eq!(event.group, voted.group);
            }
            _ => panic!("Expected VoteSnapshot"),
        }
    }

    fn eviction_vote_recorded(node: Address, signed_groups: u64, total_groups: u64) -> VoteRecorded {
        VoteRecorded {
            kind: VoteKind::Eviction as u64,
            vote: Address::new_unique(),
            voting_epoch: EpochNumber(8),
            target_epoch: EpochNumber(9),
            hash: Hash(node.to_bytes()),
            group: GroupIndex(0),
            signer_count: 14,
            signed_groups,
            total_groups,
            bitmap: SpoolBitmap::from_indices(&[0, 1, 2]),
        }
    }

    #[test]
    fn merge_eviction_proposal_surfaces_target() {
        let node = Address::new_unique();
        let proposer = Address::new_unique();
        let proposed = VoteProposed {
            kind: VoteKind::Eviction as u64,
            vote: Address::new_unique(),
            voting_epoch: EpochNumber(8),
            target_epoch: EpochNumber(9),
            hash: Hash(node.to_bytes()),
            total_groups: 1,
        };

        let merged = merge(vec![emitted(
            RawInstruction::ProposeEviction { node, proposer },
            vec![TapedriveEvent::VoteProposed(proposed)],
        )])
        .unwrap();

        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::ProposeEviction { node: target, proposer: by, event } => {
                assert_eq!(*target, node);
                assert_eq!(*by, proposer);
                assert_eq!(event.target_epoch, EpochNumber(9));
            }
            other => panic!("expected ProposeEviction, got {other:?}"),
        }
    }

    // Merging an eviction proposal rejects a mismatched target.
    #[test]
    fn eviction_proposal_wrong_target() {
        let node = Address::new_unique();
        let proposed = VoteProposed {
            kind: VoteKind::Eviction as u64,
            vote: Address::new_unique(),
            voting_epoch: EpochNumber(8),
            target_epoch: EpochNumber(9),
            hash: Hash(Address::new_unique().to_bytes()),
            total_groups: 1,
        };

        let merged = merge(vec![emitted(
            RawInstruction::ProposeEviction { node, proposer: Address::new_unique() },
            vec![TapedriveEvent::VoteProposed(proposed)],
        )]);

        assert!(merged.is_err());
    }

    // A landing eviction vote merges into a NodeEvicted event.
    #[test]
    fn eviction_landing() {
        let node = Address::new_unique();
        let evicted = NodeEvicted {
            node,
            target_epoch: EpochNumber(9),
        };

        let merged = merge(vec![emitted(
            RawInstruction::VoteEviction,
            vec![
                TapedriveEvent::NodeEvicted(evicted),
                TapedriveEvent::VoteRecorded(eviction_vote_recorded(node, 1, 1)),
            ],
        )])
        .unwrap();

        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::NodeEvicted { event } => {
                assert_eq!(event.node, node);
                assert_eq!(event.target_epoch, EpochNumber(9));
            }
            other => panic!("expected NodeEvicted, got {other:?}"),
        }
    }

    // A non-landing eviction vote produces no output event.
    #[test]
    fn eviction_non_landing_vote() {
        let node = Address::new_unique();

        let merged = merge(vec![emitted(
            RawInstruction::VoteEviction,
            vec![TapedriveEvent::VoteRecorded(eviction_vote_recorded(node, 1, 2))],
        )])
        .unwrap();

        assert!(merged.is_empty());
    }

    // an eviction vote with an event after its vote record is refused
    #[test]
    fn eviction_vote_extra_event() {
        let node = Address::new_unique();
        let recorded = TapedriveEvent::VoteRecorded(eviction_vote_recorded(node, 1, 2));

        let merged = merge(vec![emitted(
            RawInstruction::VoteEviction,
            vec![recorded.clone(), recorded],
        )]);

        assert!(matches!(merged, Err(ParseError::EventMismatch("unmatched event"))));
    }

    fn standby_vote_recorded(
        standby: Address,
        spool: SpoolIndex,
        signed_groups: u64,
        total_groups: u64,
    ) -> VoteRecorded {
        VoteRecorded {
            kind: VoteKind::Standby as u64,
            vote: Address::new_unique(),
            voting_epoch: EpochNumber(8),
            target_epoch: EpochNumber(9),
            hash: standby_vote_hash(standby, spool),
            group: GroupIndex(0),
            signer_count: 14,
            signed_groups,
            total_groups,
            bitmap: SpoolBitmap::from_indices(&[0, 1, 2]),
        }
    }

    // a landing standby vote surfaces StandbyVoted and drains its VoteRecorded event
    #[test]
    fn standby_landing() {
        let standby = Address::new_unique();
        let spool = SpoolIndex(15);
        let voted = StandbyVoted {
            standby,
            spool,
            epoch: EpochNumber(8),
        };

        let merged = merge(vec![emitted(
            RawInstruction::VoteStandby,
            vec![
                TapedriveEvent::StandbyVoted(voted),
                TapedriveEvent::VoteRecorded(standby_vote_recorded(standby, spool, 1, 1)),
            ],
        )])
        .expect("standby landing merges");

        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::StandbyVoted { event } => {
                assert_eq!(event.standby, standby);
                assert_eq!(event.spool, spool);
                assert_eq!(event.epoch, EpochNumber(8));
            }
            other => panic!("expected StandbyVoted, got {other:?}"),
        }
    }

    // a standby proposal whose event hash mismatches the standby and spool is refused
    #[test]
    fn standby_hash_mismatch() {
        let standby = Address::new_unique();
        let spool = SpoolIndex(5);
        let proposed = VoteProposed {
            kind: VoteKind::Standby as u64,
            vote: Address::new_unique(),
            voting_epoch: EpochNumber(8),
            target_epoch: EpochNumber(9),
            hash: standby_vote_hash(standby, SpoolIndex(6)),
            total_groups: 4,
        };

        let merged = merge(vec![emitted(
            RawInstruction::ProposeStandby {
                standby,
                spool,
                proposer: Address::new_unique(),
            },
            vec![TapedriveEvent::VoteProposed(proposed)],
        )]);

        assert!(matches!(
            merged,
            Err(ParseError::EventMismatch("unexpected VoteProposed event"))
        ));
    }

    // a non-landing standby vote drains its VoteRecorded and refuses trailing events
    #[test]
    fn standby_vote_drains() {
        let standby = Address::new_unique();
        let spool = SpoolIndex(9);
        let recorded = TapedriveEvent::VoteRecorded(standby_vote_recorded(standby, spool, 1, 4));

        let merged = merge(vec![emitted(
            RawInstruction::VoteStandby,
            vec![recorded.clone()],
        )])
        .expect("non-landing standby vote drains");
        assert!(merged.is_empty());

        let extra = merge(vec![emitted(
            RawInstruction::VoteStandby,
            vec![recorded.clone(), recorded],
        )]);
        assert!(matches!(extra, Err(ParseError::EventMismatch("unmatched event"))));
    }

    #[test]
    fn merge_propose_and_finalize_events() {
        let snapshot_hash = Hash::from([0x55; 32]);
        let snapshot_vote = VoteProposed {
            kind: VoteKind::Snapshot as u64,
            vote: Address::new_unique(),
            voting_epoch: EpochNumber(8),
            target_epoch: EpochNumber(7),
            hash: snapshot_hash,
            total_groups: 5,
        };
        let snapshot_finalized = SnapshotFinalized {
            epoch: EpochNumber(7),
            hash: snapshot_hash,
            snapshot_tape: Address::new_unique(),
        };
        let assignment_hash = Hash::from([0x66; 32]);
        let assignment_vote = VoteProposed {
            kind: VoteKind::Assignment as u64,
            vote: Address::new_unique(),
            voting_epoch: EpochNumber(8),
            target_epoch: EpochNumber(9),
            hash: assignment_hash,
            total_groups: 5,
        };
        let group_finalized = AssignmentFinalized {
            epoch: EpochNumber(9),
            hash: assignment_hash,
            group: GroupIndex(2),
            group_account: Address::new_unique(),
            size: StorageUnits::mb(10),
            total_groups: 1,
            total_assigned: StorageUnits::mb(200),
        };

        let merged = merge(vec![
            emitted(
                RawInstruction::ProposeSnapshot {
                    hash: snapshot_hash,
                    proposer: Address::new_unique(),
                },
                vec![TapedriveEvent::VoteProposed(snapshot_vote)],
            ),
            emitted(
                RawInstruction::FinalizeSnapshot {
                    epoch: EpochNumber(7),
                },
                vec![TapedriveEvent::SnapshotFinalized(snapshot_finalized)],
            ),
            emitted(
                RawInstruction::ProposeAssignment {
                    hash: assignment_hash,
                    proposer: Address::new_unique(),
                },
                vec![TapedriveEvent::VoteProposed(assignment_vote)],
            ),
            emitted(
                RawInstruction::FinalizeGroup {
                    epoch: EpochNumber(9),
                    group: GroupIndex(2),
                },
                vec![TapedriveEvent::AssignmentFinalized(group_finalized)],
            ),
        ])
        .unwrap();

        assert_eq!(merged.len(), 4);
        assert!(matches!(
            &merged[0],
            ParsedInstruction::ProposeSnapshot { event, .. }
                if event.kind == VoteKind::Snapshot as u64
        ));
        assert!(matches!(
            &merged[1],
            ParsedInstruction::FinalizeSnapshot { event, .. }
                if event.snapshot_tape == snapshot_finalized.snapshot_tape
        ));
        assert!(matches!(
            &merged[2],
            ParsedInstruction::ProposeAssignment { event, .. }
                if event.kind == VoteKind::Assignment as u64
        ));
        assert!(matches!(
            &merged[3],
            ParsedInstruction::FinalizeGroup { event, .. }
                if event.group_account == group_finalized.group_account
        ));
    }

    #[test]
    fn merge_propose_block() {
        use tape_core::block::BlockTrackEntry;
        use tape_core::types::SpoolMask;

        let parents = vec![Hash::from([0x11; 32])];
        let tracks = vec![BlockTrackEntry::new(
            Address::new_unique(),
            SpoolMask::first_n(14),
        )];
        let header = ProposeBlockHeader {
            epoch: EpochNumber(10),
            group: GroupIndex(1),
            turn: 4,
            receipts_root: Hash::from([0xAA; 32]),
            parent_count: parents.len() as u64,
            track_count: tracks.len() as u64,
        };
        let event = BlockProposed {
            block_id: Hash::from([0xBB; 32]),
            epoch: header.epoch,
            group: header.group,
            turn: header.turn,
            node: Address::new_unique(),
            receipts_root: header.receipts_root,
            leader_spool: 2,
            parent_count: header.parent_count,
            track_count: header.track_count,
        };

        let merged = merge(vec![emitted(
            RawInstruction::ProposeBlock {
                header,
                parents: parents.clone(),
                tracks: tracks.clone(),
            },
            vec![TapedriveEvent::BlockProposed {
                event,
                parents: parents.clone(),
                tracks: tracks.clone(),
            }],
        )])
        .unwrap();

        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::BlockProposed {
                event: e,
                parents: p,
                tracks: t,
            } => {
                assert_eq!(*e, event);
                assert_eq!(p, &parents);
                assert_eq!(t, &tracks);
            }
            _ => panic!("Expected BlockProposed"),
        }

        // Mismatched turn is rejected.
        let bad = merge(vec![emitted(
            RawInstruction::ProposeBlock {
                header: ProposeBlockHeader { turn: 5, ..header },
                parents: parents.clone(),
                tracks: tracks.clone(),
            },
            vec![TapedriveEvent::BlockProposed {
                event,
                parents,
                tracks,
            }],
        )]);
        assert!(bad.is_err());
    }

    #[test]
    fn merge_advance_epoch_missing_event() {
        let result = merge(vec![emitted(RawInstruction::AdvanceEpoch, vec![])]);
        assert!(matches!(result, Err(ParseError::MissingEvent("EpochAdvanced"))));
    }

    #[test]
    fn merge_propose_block_missing_event() {
        let header = ProposeBlockHeader {
            epoch: EpochNumber(10),
            group: GroupIndex(0),
            turn: 1,
            receipts_root: Hash::zeroed(),
            parent_count: 0,
            track_count: 0,
        };
        let result = merge(vec![emitted(
            RawInstruction::ProposeBlock {
                header,
                parents: vec![],
                tracks: vec![],
            },
            vec![],
        )]);
        assert!(matches!(result, Err(ParseError::MissingEvent("BlockProposed"))));
    }

    #[test]
    fn merge_multiple_instructions() {
        use tape_core::block::BlockTrackEntry;
        use tape_core::types::SpoolMask;

        let track1 = Address::new_unique();
        let owner = Address::new_unique();

        let epoch_event = epoch_advanced_event();

        let register_event = TrackWritten {
            epoch: EpochNumber(2),
            track: track1,
            tape: Address::new_unique(),
            tape_number: TapeNumber(1),
            group: VirtualGroup(0),
            track_number: TrackNumber(0),
            flags: TrackFlags::NONE,
            track_hash: Hash::default(),
        };

        let tracks = vec![BlockTrackEntry::new(
            track1,
            SpoolMask::first_n(14),
        )];
        let block_header = ProposeBlockHeader {
            epoch: EpochNumber(2),
            group: GroupIndex(0),
            turn: 0,
            receipts_root: Hash::from([0xCC; 32]),
            parent_count: 0,
            track_count: 1,
        };
        let block_event = BlockProposed {
            block_id: Hash::from([0xDD; 32]),
            epoch: EpochNumber(2),
            group: GroupIndex(0),
            turn: 0,
            node: Address::new_unique(),
            receipts_root: Hash::from([0xCC; 32]),
            leader_spool: 0,
            parent_count: 0,
            track_count: 1,
        };

        let instructions = vec![
            emitted(
                RawInstruction::AdvanceEpoch,
                vec![TapedriveEvent::EpochAdvanced(epoch_event)],
            ),
            emitted(
                RawInstruction::TrackWrite {
                    authority: owner,
                    key_kind: KeyKind::Value,
                    key_hash: Hash::default(),
                    object: None,
                    value: BlobData::Coded(BlobEncoding {
                        size: StorageUnits::mb(100),
                        commitment: Hash::default(),
                        stripe_size: StorageUnits::from_bytes(64),
                        stripe_count: StripeCount(1),
                        leaves: [Hash::default(); MAX_GROUP_SIZE],
                    }),
                },
                vec![TapedriveEvent::TrackWritten(register_event)],
            ),
            emitted(
                RawInstruction::ProposeBlock {
                    header: block_header,
                    parents: vec![],
                    tracks: tracks.clone(),
                },
                vec![TapedriveEvent::BlockProposed {
                    event: block_event,
                    parents: vec![],
                    tracks: tracks.clone(),
                }],
            ),
        ];

        let merged = merge(instructions).unwrap();

        assert_eq!(merged.len(), 3);

        match &merged[0] {
            ParsedInstruction::AdvanceEpoch { event } => {
                assert_eq!(event.new_epoch, EpochNumber(6));
            }
            _ => panic!("Expected AdvanceEpoch"),
        }

        match &merged[1] {
            ParsedInstruction::TrackWrite { track, event, .. } => {
                assert_eq!(*track, track1);
                assert_eq!(event.epoch, EpochNumber(2));
            }
            _ => panic!("Expected TrackWrite"),
        }

        match &merged[2] {
            ParsedInstruction::BlockProposed {
                event,
                parents: p,
                tracks: t,
            } => {
                assert_eq!(*event, block_event);
                assert!(p.is_empty());
                assert_eq!(t, &tracks);
            }
            _ => panic!("Expected BlockProposed"),
        }
    }

    #[test]
    fn merge_required_events_missing() {
        let track = Address::new_unique();
        let owner = Address::new_unique();
        let result = merge(vec![emitted(RawInstruction::DeleteTrack { owner, track }, vec![])]);
        assert!(matches!(result, Err(ParseError::MissingEvent("TrackDeleted"))));
    }

    fn required_events_missing_cases() -> Vec<RawInstruction> {
        vec![
            RawInstruction::TrackWrite {
                authority: Address::new_unique(),
                key_kind: KeyKind::Value,
                key_hash: Hash::default(),
                object: None,
                value: BlobData::Coded(BlobEncoding {
                    size: StorageUnits::mb(1_024),
                    commitment: Hash::default(),
                    stripe_size: StorageUnits::from_bytes(64),
                    stripe_count: StripeCount(1),
                    leaves: [Hash::default(); MAX_GROUP_SIZE],
                }),
            },
            RawInstruction::CreatePermission {
                signer: Address::new_unique(),
                tape: Address::new_unique(),
                reader: Address::new_unique(),
                key_hash: Hash::new_unique(),
                expiry: 1_900_000_000,
            },
            RawInstruction::ClosePermission {
                signer: Address::new_unique(),
                tape: Address::new_unique(),
                permission: Address::new_unique(),
            },
            RawInstruction::RotateTapeKey {
                signer: Address::new_unique(),
                tape: Address::new_unique(),
            },
            RawInstruction::DeleteTrack {
                owner: Address::new_unique(),
                track: Address::new_unique(),
            },
            RawInstruction::ProposeInvalidation {
                track_hash: Hash::from([0x88; 32]),
                proposer: Address::new_unique(),
            },
            RawInstruction::ReserveTape {
                owner: Address::new_unique(),
                tape: Address::new_unique(),
            },
            RawInstruction::RegisterNode {
                authority: Address::new_unique(),
                name: [0u8; 32],
                network_address: NetworkAddress::zeroed(),
                network_tls: NetworkTlsPubkey::zeroed(),
                vote_authority: Address::new_unique(),
                preferences: NodePreferences::zeroed(),
            },
            RawInstruction::JoinCommittee {
                node: Address::new_unique(),
            },
        ]
    }

    fn required_event_mismatch_case() -> TapedriveEvent {
        TapedriveEvent::EpochAdvanced(epoch_advanced_event())
    }

    #[test]
    fn merge_required_events_missing_all() {
        for raw in required_events_missing_cases() {
            let result = merge(vec![emitted(raw, vec![])]);
            assert!(matches!(result, Err(ParseError::MissingEvent(_))));
        }
    }

    fn required_events_success_cases() -> Vec<(RawInstruction, TapedriveEvent)> {
        let register_track = Address::new_unique();
        let register_tape = Address::new_unique();
        let delete_track = Address::new_unique();
        let delete_tape = Address::new_unique();
        let invalid_track_hash = Hash::from([0x88; 32]);
        let reserve_tape = Address::new_unique();
        let register_node = Address::new_unique();
        let join_node = Address::new_unique();

        vec![
            (
                RawInstruction::TrackWrite {
                    authority: Address::new_unique(),
                    key_kind: KeyKind::Value,
                    key_hash: Hash::default(),
                    object: None,
                    value: BlobData::Coded(BlobEncoding {
                        size: StorageUnits::mb(1_024),
                        commitment: Hash::default(),
                        stripe_size: StorageUnits::from_bytes(64),
                        stripe_count: StripeCount(1),
                        leaves: [Hash::default(); MAX_GROUP_SIZE],
                    }),
                },
                TapedriveEvent::TrackWritten(TrackWritten {
                    epoch: EpochNumber(2),
                    track: register_track,
                    tape: register_tape,
                    tape_number: TapeNumber(1),
                    group: VirtualGroup(0),
                    track_number: TrackNumber(0),
                    flags: TrackFlags::NONE,
                    track_hash: Hash::default(),
                }),
            ),
            (
                RawInstruction::DeleteTrack {
                    owner: Address::new_unique(),
                    track: delete_track,
                },
                TapedriveEvent::TrackDeleted(TrackDeleted {
                    track: delete_track,
                    tape: delete_tape,
                    key_hash: Hash::default(),
                    size: StorageUnits::mb(1_024),
                }),
            ),
            (
                RawInstruction::ProposeInvalidation {
                    track_hash: invalid_track_hash,
                    proposer: Address::new_unique(),
                },
                TapedriveEvent::VoteProposed(VoteProposed {
                    kind: VoteKind::Invalidate as u64,
                    vote: Address::new_unique(),
                    voting_epoch: EpochNumber(3),
                    target_epoch: EpochNumber(3),
                    hash: invalidation_vote_hash(invalid_track_hash),
                    total_groups: 1,
                }),
            ),
            (
                RawInstruction::ReserveTape {
                    owner: Address::new_unique(),
                    tape: reserve_tape,
                },
                TapedriveEvent::TapeReserved(TapeReserved {
                    tape: reserve_tape,
                    id: TapeNumber(1),
                    flags: 0,
                    authority: Address::new_unique(),
                    capacity: StorageUnits::mb(10_000),
                    active_epoch: EpochNumber(1),
                    expiry_epoch: EpochNumber(10),
                    cost: TAPE(0),
                    burned: TAPE(0),
                    scheduled: TAPE(0),
                }),
            ),
            (
                RawInstruction::RegisterNode {
                    authority: Address::new_unique(),
                    name: [0u8; 32],
                    network_address: NetworkAddress::zeroed(),
                    network_tls: NetworkTlsPubkey::zeroed(),
                    vote_authority: Address::new_unique(),
                    preferences: NodePreferences::zeroed(),
                },
                TapedriveEvent::NodeRegistered(NodeRegistered {
                    node: register_node,
                    id: NodeId::new(1),
                    authority: Address::new_unique(),
                    epoch: EpochNumber(0),
                }),
            ),
            (
                RawInstruction::JoinCommittee {
                    node: join_node,
                },
                TapedriveEvent::NodeJoinedCommittee(NodeJoinedCommittee {
                    node: join_node,
                    stake: TAPE(0),
                    vote_authority: Address::new_unique(),
                    preferences: NodePreferences::zeroed(),
                    activation_epoch: EpochNumber(1),
                }),
            ),
        ]
    }

    #[test]
    fn merge_required_events_success_all() {
        for (raw, event) in required_events_success_cases() {
            let merged = merge(vec![emitted(raw, vec![event])]).unwrap();
            assert_eq!(merged.len(), 1);

            match &merged[0] {
                ParsedInstruction::TrackWrite { .. }
                | ParsedInstruction::DeleteTrack { .. }
                | ParsedInstruction::ProposeInvalidation { .. }
                | ParsedInstruction::ReserveTape { .. }
                | ParsedInstruction::RegisterNode { .. }
                | ParsedInstruction::JoinCommittee { .. } => {}
                _ => panic!("expected one of the required instruction variants"),
            }
        }
    }

    // All instructions with required events reject a mismatched event type.
    #[test]
    fn merge_required_wrong_event_type() {
        for raw in required_events_missing_cases() {
            let result = merge(vec![emitted(raw, vec![required_event_mismatch_case()])]);
            assert!(matches!(result, Err(ParseError::EventMismatch(_))));
        }
    }

    fn tape_extended_event(payer: Address, tape: Address) -> TapeExtended {
        TapeExtended {
            tape,
            payer,
            capacity: StorageUnits::mb(20),
            active_epoch: EpochNumber(1),
            expiry_epoch: EpochNumber(15),
            cost: TAPE(11),
            burned: TAPE(1),
            scheduled: TAPE(10),
        }
    }

    // Pairing share create/close and tape key rotation with their events keeps all fields.
    #[test]
    fn merge_share_and_key_rotation() {
        let signer = Address::new_unique();
        let tape = Address::new_unique();
        let reader = Address::new_unique();
        let key_hash = Hash::new_unique();
        let rent_payer = Address::new_unique();
        let expiry = 1_900_000_000;
        let (permission, _) = permission_pda(tape, reader, key_hash);

        let created = PermissionCreated {
            tape,
            tape_number: TapeNumber(7),
            tape_rewind_count: 2,
            reader,
            key_hash,
            signer,
            rent_payer,
            expiry,
        };
        let closed = PermissionClosed {
            tape,
            reader,
            key_hash,
        };
        let rotated = TapeKeyRotated {
            tape,
            encryption_index: 3,
        };

        let merged = merge(vec![
            emitted(
                RawInstruction::CreatePermission {
                    signer,
                    tape,
                    reader,
                    key_hash,
                    expiry,
                },
                vec![TapedriveEvent::PermissionCreated(created)],
            ),
            emitted(
                RawInstruction::ClosePermission { signer, tape, permission },
                vec![TapedriveEvent::PermissionClosed(closed)],
            ),
            emitted(
                RawInstruction::RotateTapeKey { signer, tape },
                vec![TapedriveEvent::TapeKeyRotated(rotated)],
            ),
        ])
        .expect("merge succeeds");

        match &merged[..] {
            [
                ParsedInstruction::CreatePermission { signer: s1, tape: t1, event: e1 },
                ParsedInstruction::ClosePermission { signer: s2, tape: t2, event: e2 },
                ParsedInstruction::RotateTapeKey { signer: s3, tape: t3, event: e3 },
            ] => {
                assert_eq!(*s1, signer);
                assert_eq!(*t1, tape);
                assert_eq!(e1.tape_number, TapeNumber(7));
                assert_eq!(e1.tape_rewind_count, 2);
                assert_eq!(*s2, signer);
                assert_eq!(*t2, tape);
                assert_eq!(e2.reader, reader);
                assert_eq!(e2.key_hash, key_hash);
                assert_eq!(*s3, signer);
                assert_eq!(*t3, tape);
                assert_eq!(e3.encryption_index, 3);
            }
            _ => panic!("Expected CreatePermission, ClosePermission, RotateTapeKey"),
        }

        // Mismatched permission PDA on ClosePermission is rejected.
        let bad_close = merge(vec![emitted(
            RawInstruction::ClosePermission {
                signer,
                tape,
                permission: Address::new_unique(),
            },
            vec![TapedriveEvent::PermissionClosed(closed)],
        )]);
        assert!(matches!(bad_close, Err(ParseError::EventMismatch(_))));
    }

    // a close, a rewind and a renew each pair with the event for their tape
    #[test]
    fn merge_tape_removals() {
        let authority = Address::new_unique();
        let tape = Address::new_unique();
        let closed = TapeClosed { tape, id: TapeNumber(3), epoch: EpochNumber(5) };
        let rewound = TapeRewound {
            tape,
            id: TapeNumber(3),
            epoch: EpochNumber(5),
            tree_start: TrackNumber(9),
            rewind_count: 2,
        };
        let renewed = TapeRenewed {
            tape,
            id: TapeNumber(3),
            expiry_epoch: EpochNumber(8),
            tree_start: TrackNumber(9),
            rewind_count: 3,
            ..TapeRenewed::zeroed()
        };

        let merged = merge(vec![
            emitted(
                RawInstruction::RewindTape { authority, tape },
                vec![TapedriveEvent::TapeRewound(rewound)],
            ),
            emitted(
                RawInstruction::CloseTape { authority, tape },
                vec![TapedriveEvent::TapeClosed(closed)],
            ),
            emitted(
                RawInstruction::RenewTape { authority, tape },
                vec![TapedriveEvent::TapeRenewed(renewed)],
            ),
        ])
        .expect("merge succeeds");

        match &merged[..] {
            [
                ParsedInstruction::RewindTape { event: rewind, .. },
                ParsedInstruction::CloseTape { authority: closer, event: close, .. },
                ParsedInstruction::RenewTape { event: renew, .. },
            ] => {
                assert_eq!(rewind.tree_start, TrackNumber(9));
                assert_eq!(rewind.rewind_count, 2);
                assert_eq!(*closer, authority);
                assert_eq!(close.id, TapeNumber(3));
                assert_eq!(renew.expiry_epoch, EpochNumber(8));
                assert_eq!(renew.rewind_count, 3);
            }
            _ => panic!("Expected a rewind, a close and a renew"),
        }
    }

    // a tape event for another tape than its instruction named is refused
    #[test]
    fn tape_removal_mismatch() {
        let authority = Address::new_unique();
        let event = TapeClosed {
            tape: Address::new_unique(),
            id: TapeNumber(3),
            epoch: EpochNumber(5),
        };

        let merged = merge(vec![emitted(
            RawInstruction::CloseTape { authority, tape: Address::new_unique() },
            vec![TapedriveEvent::TapeClosed(event)],
        )]);

        assert!(matches!(merged, Err(ParseError::EventMismatch(_))));
    }

    // Pairing an extend with its event keeps the payer, tape and event fields.
    #[test]
    fn merge_extend_tape() {
        let payer = Address::new_unique();
        let tape = Address::new_unique();
        let event = tape_extended_event(payer, tape);

        let merged = merge(vec![emitted(
            RawInstruction::ExtendTape { payer, tape },
            vec![TapedriveEvent::TapeExtended(event)],
        )])
        .expect("merge succeeds");

        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::ExtendTape { payer: p, tape: t, event } => {
                assert_eq!(*p, payer);
                assert_eq!(*t, tape);
                assert_eq!(event.payer, payer);
                assert_eq!(event.capacity, StorageUnits::mb(20));
                assert_eq!(event.expiry_epoch, EpochNumber(15));
            }
            _ => panic!("Expected ExtendTape"),
        }
    }

    // Pairing an extend with a different event type fails.
    #[test]
    fn merge_extend_wrong_event() {
        let result = merge(vec![emitted(
            RawInstruction::ExtendTape {
                payer: Address::new_unique(),
                tape: Address::new_unique(),
            },
            vec![required_event_mismatch_case()],
        )]);

        assert!(matches!(result, Err(ParseError::EventMismatch(_))));
    }

    // Pairing an extend with an event naming another tape fails.
    #[test]
    fn merge_extend_tape_mismatch() {
        let payer = Address::new_unique();
        let event = tape_extended_event(payer, Address::new_unique());

        let result = merge(vec![emitted(
            RawInstruction::ExtendTape {
                payer,
                tape: Address::new_unique(),
            },
            vec![TapedriveEvent::TapeExtended(event)],
        )]);

        assert!(matches!(result, Err(ParseError::EventMismatch(_))));
    }

    #[test]
    fn merge_sync_spool_with_event() {
        let node = Address::new_unique();
        let event = SpoolSynced {
            node,
            epoch: EpochNumber(5),
            group: GroupIndex(7),
            spool: SpoolIndex(3),
            phase: EpochPhase::Sync as u64,
        };
        let merged = merge(vec![emitted(
            RawInstruction::SyncSpool { node, spool: 3 },
            vec![TapedriveEvent::SpoolSynced(event)],
        )])
        .unwrap();

        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::SyncSpool { node: n, spool, event } => {
                assert_eq!(*n, node);
                assert_eq!(*spool, 3);
                assert_eq!(event.epoch, EpochNumber(5));
                assert_eq!(event.group, GroupIndex(7));
            }
            _ => panic!("Expected SyncSpool"),
        }
    }

    #[test]
    fn merge_advance_pool_with_event() {
        let node = Address::new_unique();
        let span = RateSpan {
            node,
            start_epoch: EpochNumber(1),
            end_epoch: EpochNumber(4),
            rate: ExchangeRate::flat(),
        };
        let event = PoolAdvanced {
            node,
            epoch: EpochNumber(3),
            span,
            stake: TAPE(0),
        };
        let track_event = TrackWritten::zeroed();
        let merged = merge(vec![emitted(
            RawInstruction::AdvancePool { node },
            vec![
                TapedriveEvent::TrackWritten(track_event),
                TapedriveEvent::PoolAdvanced(event),
            ],
        )])
        .unwrap();

        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::AdvancePool { node: n, event, .. } => {
                assert_eq!(*n, node);
                assert_eq!(event.epoch, EpochNumber(3));
            }
            _ => panic!("Expected AdvancePool"),
        }
    }

    // Merges vote invalidation and handles zero-event member votes.
    #[test]
    fn merge_vote_invalidation() {
        let track = Address::new_unique();
        // Individual votes below threshold emit zero events and merge cleanly to empty.
        let skipped = merge(vec![
            emitted(
                RawInstruction::VoteSnapshot {
                    hash: Hash::from([0x11; 32]),
                    group: GroupIndex(0),
                    submitter: Address::new_unique(),
                },
                vec![],
            ),
            emitted(RawInstruction::VoteEviction, vec![]),
            emitted(RawInstruction::VoteStandby, vec![]),
            emitted(RawInstruction::VoteInvalidation { track }, vec![]),
        ])
        .unwrap();
        assert!(skipped.is_empty());

        let invalidated = TrackInvalidated {
            track,
            epoch: EpochNumber(4),
        };
        let recorded = VoteRecorded {
            kind: VoteKind::Invalidate as u64,
            vote: Address::new_unique(),
            voting_epoch: EpochNumber(4),
            target_epoch: EpochNumber(4),
            hash: Hash::from([0x33; 32]),
            group: GroupIndex(0),
            signer_count: 14,
            signed_groups: 1,
            total_groups: 1,
            bitmap: SpoolBitmap::from_indices(&[0, 1, 2]),
        };

        let merged = merge(vec![emitted(
            RawInstruction::VoteInvalidation { track },
            vec![
                TapedriveEvent::TrackInvalidated(invalidated),
                TapedriveEvent::VoteRecorded(recorded),
            ],
        )])
        .unwrap();

        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::InvalidateTrack { track: t, event } => {
                assert_eq!(*t, track);
                assert_eq!(event.epoch, EpochNumber(4));
            }
            other => panic!("Expected InvalidateTrack, got {other:?}"),
        }
    }

    #[test]
    fn merge_wrong_event_type() {
        let result = merge(vec![emitted(
            RawInstruction::AdvanceEpoch,
            vec![TapedriveEvent::BlockProposed {
                event: BlockProposed::zeroed(),
                parents: vec![],
                tracks: vec![],
            }],
        )]);
        assert!(result.is_err());
    }
}
