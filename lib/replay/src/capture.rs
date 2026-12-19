//! Capture parsed Tapedrive instructions into replayable events.

use bytemuck::bytes_of;
use tape_api::event::{TapeExtended, TapeReserved, TrackDeleted, TrackWritten};
use tape_api::program::tapedrive::TrackAddress;
use tape_core::encoding::ErasureCode;
use tape_core::snapshot::replay::{
    ReplayPermission, ReplayPermissionKey, ReplayRecord, ReplayTrack, ReplayTrackObject,
    ReplayableEvent,
};
use tape_core::spooler::VirtualGroup;
use tape_core::track::data::BlobDataSlice;
use tape_core::track::types::{CompressedTrack, KeyKind};
use tape_core::types::{EpochNumber, SlotNumber};
use tape_crypto::address::Address;
use tape_crypto::tx::Txid;
use tape_crypto::Hash;

use crate::{ParseError, ParsedInstruction, ParsedInstructionWithSource};

/// An event captured from a parsed instruction, ready for replay
pub struct CapturedEvent {
    pub epoch: EpochNumber,
    pub record: ReplayRecord,
}

/// A raw track payload captured from a TrackWrite instruction
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawTrack {
    pub track: Address,
    pub group: VirtualGroup,
    pub data: Vec<u8>,
}

/// The output of capturing a block's instructions
pub struct CaptureOutput {
    pub next_epoch: EpochNumber,
    pub events: Vec<CapturedEvent>,
    pub raw_tracks: Vec<RawTrack>,
    pub skipped: usize,
}


/// Capture a block's instructions into replayable events.
///
/// A coded track's commitment is checked under `profile`, the network's
/// erasure code.
///
/// A store filled from snapshots already holds every event up to
/// `snapshot_epoch`, so those are left out. The last block of that epoch can
/// also hold the advance and the next epoch's first events, which are kept.
pub fn capture_block(
    initial_epoch: EpochNumber,
    snapshot_epoch: Option<EpochNumber>,
    slot: SlotNumber,
    instructions: &[ParsedInstruction],
    tx_ids: &[Txid],
    profile: ErasureCode,
) -> Result<CaptureOutput, ParseError> {
    let mut current_epoch = initial_epoch;
    let mut events = Vec::new();
    let mut raw_tracks = Vec::new();
    let mut skipped = 0usize;

    for (index, instruction) in instructions.iter().enumerate() {
        let tx_id = *tx_ids.get(index).ok_or_else(|| {
            ParseError::Deserialization(format!(
                "missing tx id for instruction {index} at slot {}",
                slot.0
            ))
        })?;

        let Some(captured) = capture_instruction(&mut current_epoch, instruction, tx_id, profile)?
        else {
            continue;
        };
        if snapshot_epoch.is_some_and(|applied| captured.event.epoch <= applied) {
            skipped += 1;
            continue;
        }
        if let Some(raw_track) = captured.raw_track {
            raw_tracks.push(raw_track);
        }
        events.push(captured.event);
    }

    Ok(CaptureOutput {
        next_epoch: current_epoch,
        events,
        raw_tracks,
        skipped,
    })
}

/// Capture replayable events directly from sourced instructions (as returned by
/// [`crate::parse_and_merge_with_sources`]), avoiding parallel `instructions`
/// and `tx_ids` vector splits at callers.
pub fn capture_sourced(
    initial_epoch: EpochNumber,
    snapshot_epoch: Option<EpochNumber>,
    sourced: &[ParsedInstructionWithSource],
    profile: ErasureCode,
) -> Result<CaptureOutput, ParseError> {
    let mut current_epoch = initial_epoch;
    let mut events = Vec::new();
    let mut raw_tracks = Vec::new();
    let mut skipped = 0usize;

    for entry in sourced {
        let Some(captured) =
            capture_instruction(&mut current_epoch, &entry.instruction, entry.tx_id, profile)?
        else {
            continue;
        };
        if snapshot_epoch.is_some_and(|applied| captured.event.epoch <= applied) {
            skipped += 1;
            continue;
        }
        if let Some(raw_track) = captured.raw_track {
            raw_tracks.push(raw_track);
        }
        events.push(captured.event);
    }

    Ok(CaptureOutput {
        next_epoch: current_epoch,
        events,
        raw_tracks,
        skipped,
    })
}

struct Captured {
    event: CapturedEvent,
    raw_track: Option<RawTrack>,
}

fn capture_instruction(
    current_epoch: &mut EpochNumber,
    instruction: &ParsedInstruction,
    tx_id: Txid,
    profile: ErasureCode,
) -> Result<Option<Captured>, ParseError> {
    let actor = actor_for(instruction);
    let captured = match instruction {
        ParsedInstruction::AdvanceEpoch { event } => {
            *current_epoch = event.new_epoch;

            Captured {
                event: captured_event(
                    event.new_epoch,
                    tx_id,
                    actor,
                    ReplayableEvent::AdvanceEpoch {
                        old_epoch: event.old_epoch,
                        new_epoch: event.new_epoch,
                        timestamp: event.timestamp,
                        total_stake: event.total_stake,
                        committee_count: event.committee_count,
                        preferences: event.preferences,
                        subsidy: event.subsidy,
                        nonce: event.nonce,
                    },
                ),
                raw_track: None,
            }
        }
        ParsedInstruction::StartNetwork => {
            // Genesis epoch transition (0 -> 1). Emits no replayable event, 
            // but the replay epoch counter MUST advance here.
            if current_epoch.is_zero() {
                *current_epoch = EpochNumber(1);
            }
            return Ok(None);
        }
        ParsedInstruction::SyncSpool { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::SyncSpool {
                    node: event.node,
                    epoch: event.epoch,
                    group: event.group,
                    spool: event.spool,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::FinalizeSnapshot { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::SnapshotFinalized {
                    epoch: event.epoch,
                    hash: event.hash,
                    snapshot_tape: event.snapshot_tape,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::FinalizeGroup { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::AssignmentFinalized {
                    epoch: event.epoch,
                    hash: event.hash,
                    group: event.group,
                    group_account: event.group_account,
                    size: event.size,
                    total_groups: event.total_groups,
                    total_assigned: event.total_assigned,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::StakeWithPool { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::StakeDeposited {
                    stake: event.stake,
                    authority: event.authority,
                    pool: event.pool,
                    amount: event.amount,
                    activation_epoch: event.activation_epoch,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::RequestStakeUnlock { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::StakeUnlockRequested {
                    stake: event.stake,
                    authority: event.authority,
                    pool: event.pool,
                    amount: event.amount,
                    withdraw_epoch: event.withdraw_epoch,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::UnstakeFromPool { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::StakeWithdrawn {
                    stake: event.stake,
                    authority: event.authority,
                    pool: event.pool,
                    principal: event.principal,
                    rewards: event.rewards,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::ProposeSnapshot { event, .. }
        | ParsedInstruction::ProposeAssignment { event, .. }
        | ParsedInstruction::ProposeEviction { event, .. }
        | ParsedInstruction::ProposeStandby { event, .. }
        | ParsedInstruction::ProposeInvalidation { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::VoteProposed {
                    kind: event.kind,
                    vote: event.vote,
                    voting_epoch: event.voting_epoch,
                    target_epoch: event.target_epoch,
                    hash: event.hash,
                    total_groups: event.total_groups,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::VoteSnapshot { event, .. }
        | ParsedInstruction::VoteAssignment { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::VoteRecorded {
                    kind: event.kind,
                    vote: event.vote,
                    voting_epoch: event.voting_epoch,
                    target_epoch: event.target_epoch,
                    hash: event.hash,
                    group: event.group,
                    signer_count: event.signer_count,
                    signed_groups: event.signed_groups,
                    total_groups: event.total_groups,
                    signers: *event.bitmap.as_bytes(),
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::TrackWrite {
            key_kind,
            key_hash,
            object,
            value,
            event,
            ..
        } => capture_track(
            *current_epoch,
            tx_id,
            actor,
            event,
            *key_kind,
            *key_hash,
            object.clone(),
            value.as_slice(),
            profile,
        )?,
        ParsedInstruction::DeleteTrack { event, .. } => {
            capture_delete(*current_epoch, tx_id, actor, event)
        }
        ParsedInstruction::BlockProposed {
            event,
            parents,
            tracks,
        } => Captured {
            event: captured_event(
                event.epoch,
                tx_id,
                actor,
                ReplayableEvent::BlockProposed {
                    block_id: event.block_id,
                    epoch: event.epoch,
                    group: event.group,
                    turn: event.turn,
                    leader_spool: event.leader_spool as u8,
                    node: event.node,
                    receipts_root: event.receipts_root,
                    parents: parents.clone(),
                    tracks: tracks.clone(),
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::InvalidateTrack { track, event } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::InvalidateTrack {
                    track: (*track),
                    epoch: event.epoch,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::ReserveTape { event, .. } => {
            capture_tape(*current_epoch, tx_id, actor, event)
        }
        ParsedInstruction::ExtendTape { event, .. } => {
            capture_extend(*current_epoch, tx_id, actor, event)
        }
        ParsedInstruction::SetTapeDelegate { tape, delegate } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::SetTapeDelegate {
                    tape: (*tape),
                    delegate: (*delegate),
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::CreatePermission { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::PermissionCreated(ReplayPermission {
                    tape: event.tape,
                    tape_number: event.tape_number,
                    tape_rewind_count: event.tape_rewind_count,
                    reader: event.reader,
                    key_hash: event.key_hash,
                    signer: event.signer,
                    rent_payer: event.rent_payer,
                    expiry: event.expiry,
                }),
            ),
            raw_track: None,
        },
        ParsedInstruction::ClosePermission { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::PermissionClosed(ReplayPermissionKey {
                    tape: event.tape,
                    reader: event.reader,
                    key_hash: event.key_hash,
                }),
            ),
            raw_track: None,
        },
        ParsedInstruction::RotateTapeKey { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::TapeKeyRotated {
                    tape: event.tape,
                    encryption_index: event.encryption_index as u16,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::CloseTape { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::CloseTape {
                    tape: event.tape,
                    id: event.id,
                    epoch: event.epoch,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::RewindTape { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::RewindTape {
                    tape: event.tape,
                    id: event.id,
                    epoch: event.epoch,
                    tree_start: event.tree_start,
                    rewind_count: event.rewind_count,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::RenewTape { event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::RenewTape {
                    tape: event.tape,
                    id: event.id,
                    capacity: event.capacity,
                    active_epoch: event.active_epoch,
                    expiry_epoch: event.expiry_epoch,
                    cost: event.cost,
                    burned: event.burned,
                    scheduled: event.scheduled,
                    tree_start: event.tree_start,
                    rewind_count: event.rewind_count,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::RegisterNode { authority, event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::RegisterNode {
                    authority: (*authority),
                    node: event.node,
                    id: event.id,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::JoinCommittee { node, event, .. } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::JoinCommittee {
                    node: (*node),
                    stake: event.stake,
                    vote_authority: event.vote_authority,
                    preferences: event.preferences,
                    activation_epoch: event.activation_epoch,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::NodeEvicted { event } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::NodeEvicted {
                    node: event.node,
                    target_epoch: event.target_epoch,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::StandbyVoted { event } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::StandbyVoted {
                    standby: event.standby,
                    spool: event.spool,
                    epoch: event.epoch,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::AddToBlacklist { entry, event, .. } => capture_track(
            *current_epoch,
            tx_id,
            actor,
            event,
            KeyKind::System,
            entry.key(),
            None,
            BlobDataSlice::Inline(bytes_of(entry)),
            profile,
        )?,
        ParsedInstruction::RemoveFromBlacklist { event, .. } => {
            capture_delete(*current_epoch, tx_id, actor, event)
        }
        ParsedInstruction::AdvancePool { span, track_event, .. } => capture_track(
            *current_epoch,
            tx_id,
            actor,
            track_event,
            KeyKind::System,
            span.key(),
            None,
            BlobDataSlice::Inline(bytes_of(span)),
            profile,
        )?,

        ParsedInstruction::SetName { node, name } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::SetNodeName {
                    node: *node,
                    name: *name,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::SetNetworkAddress {
            node,
            network_address,
        } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::SetNodeNetworkAddress {
                    node: *node,
                    network_address: *network_address,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::SetNetworkTls { node, network_tls } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::SetNodeNetworkTls {
                    node: *node,
                    network_tls: *network_tls,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::SetVoteAuthority {
            node,
            vote_authority,
        } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::SetNodeVoteAuthority {
                    node: *node,
                    vote_authority: *vote_authority,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::SetAuthority { node, authority } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::SetNodeAuthority {
                    node: *node,
                    authority: *authority,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::SetCommissionRate {
            node,
            commission_rate,
        } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::SetNodeCommissionRate {
                    node: *node,
                    commission_rate: *commission_rate,
                },
            ),
            raw_track: None,
        },
        ParsedInstruction::SetPreference { node, preference } => Captured {
            event: captured_event(
                *current_epoch,
                tx_id,
                actor,
                ReplayableEvent::SetNodePreference {
                    node: *node,
                    preference: *preference,
                },
            ),
            raw_track: None,
        },

        // No corresponding ReplayableEvent variant yet — silently drop.
        // These can be added when a use case appears.
        ParsedInstruction::ClaimCommission { .. }
        | ParsedInstruction::CommitEpoch { .. }
        | ParsedInstruction::CreateEpoch { .. } => return Ok(None),
    };

    Ok(Some(captured))
}

fn captured_event(
    epoch: EpochNumber,
    tx_id: Txid,
    actor: Option<Address>,
    event: ReplayableEvent,
) -> CapturedEvent {
    CapturedEvent {
        epoch,
        record: ReplayRecord { tx_id, actor, event },
    }
}

fn capture_track(
    epoch: EpochNumber,
    tx_id: Txid,
    actor: Option<Address>,
    event: &TrackWritten,
    key_kind: KeyKind,
    key_hash: Hash,
    object: Option<ReplayTrackObject>,
    data: BlobDataSlice<'_>,
    profile: ErasureCode,
) -> Result<Captured, ParseError> {
    let meta = data
        .meta(profile)
        .ok_or_else(|| ParseError::Deserialization("invalid track payload".into()))?;

    // The leaf holds its flags in one byte. The event carries 64 bits.
    let flags = u8::try_from(event.flags)
        .map_err(|_| ParseError::EventMismatch("unexpected TrackWritten flags"))?;

    let state = CompressedTrack {
        tape: event.tape,
        tape_number: event.tape_number,
        track_number: event.track_number,
        size: meta.size,
        group: event.group,
        key_hash,
        value_hash: meta.value_hash,
        key_kind: key_kind as u8,
        value_kind: meta.value_kind as u8,
        state: meta.state as u8,
        flags,
        reserved: [0; 4],
    };

    if state.address() != event.track {
        return Err(ParseError::EventMismatch("unexpected TrackWritten track address"));
    }

    if state.get_hash() != event.track_hash {
        return Err(ParseError::EventMismatch("unexpected TrackWritten track hash"));
    }

    Ok(Captured {
        event: captured_event(
            epoch,
            tx_id,
            actor,
            ReplayableEvent::Track(ReplayTrack {
                state,
                epoch: event.epoch,
                blob: match data {
                    BlobDataSlice::Inline(_) => None,
                    BlobDataSlice::Coded(blob) => Some(blob),
                },
                object,
            }),
        ),
        raw_track: match data {
            BlobDataSlice::Inline(bytes) => Some(RawTrack {
                track: event.track,
                group: event.group,
                data: bytes.to_vec(),
            }),
            BlobDataSlice::Coded(_) => None,
        },
    })
}

fn capture_tape(
    epoch: EpochNumber,
    tx_id: Txid,
    actor: Option<Address>,
    event: &TapeReserved,
) -> Captured {
    Captured {
        event: captured_event(
            epoch,
            tx_id,
            actor,
            ReplayableEvent::ReserveTape {
                tape: event.tape,
                id: event.id,
                flags: event.flags,
                authority: event.authority,
                capacity: event.capacity,
                active_epoch: event.active_epoch,
                expiry_epoch: event.expiry_epoch,
                cost: event.cost,
                burned: event.burned,
                scheduled: event.scheduled,
            },
        ),
        raw_track: None,
    }
}

fn capture_delete(
    epoch: EpochNumber,
    tx_id: Txid,
    actor: Option<Address>,
    event: &TrackDeleted,
) -> Captured {
    Captured {
        event: captured_event(
            epoch,
            tx_id,
            actor,
            ReplayableEvent::DeleteTrack { track: event.track, epoch },
        ),
        raw_track: None,
    }
}

fn capture_extend(
    epoch: EpochNumber,
    tx_id: Txid,
    actor: Option<Address>,
    event: &TapeExtended,
) -> Captured {
    Captured {
        event: captured_event(
            epoch,
            tx_id,
            actor,
            ReplayableEvent::ExtendTape {
                tape: event.tape,
                capacity: event.capacity,
                expiry_epoch: event.expiry_epoch,
                cost: event.cost,
                burned: event.burned,
                scheduled: event.scheduled,
            },
        ),
        raw_track: None,
    }
}

fn actor_for(instruction: &ParsedInstruction) -> Option<Address> {
    match instruction {
        ParsedInstruction::SyncSpool { node, .. }
        | ParsedInstruction::AdvancePool { node, .. }
        | ParsedInstruction::JoinCommittee { node, .. }
        | ParsedInstruction::AddToBlacklist { node, .. }
        | ParsedInstruction::RemoveFromBlacklist { node, .. } => Some(*node),

        ParsedInstruction::TrackWrite { authority, .. }
        | ParsedInstruction::RegisterNode { authority, .. }
        | ParsedInstruction::StakeWithPool { authority, .. }
        | ParsedInstruction::RequestStakeUnlock { authority, .. }
        | ParsedInstruction::UnstakeFromPool { authority, .. }
        | ParsedInstruction::ClaimCommission { authority, .. }
        | ParsedInstruction::CloseTape { authority, .. }
        | ParsedInstruction::RewindTape { authority, .. }
        | ParsedInstruction::RenewTape { authority, .. } => Some(*authority),

        ParsedInstruction::DeleteTrack { owner, .. }
        | ParsedInstruction::ReserveTape { owner, .. } => Some(*owner),

        ParsedInstruction::ExtendTape { payer, .. } => Some(*payer),

        ParsedInstruction::ProposeSnapshot { proposer, .. }
        | ParsedInstruction::ProposeAssignment { proposer, .. }
        | ParsedInstruction::ProposeEviction { proposer, .. }
        | ParsedInstruction::ProposeStandby { proposer, .. }
        | ParsedInstruction::ProposeInvalidation { proposer, .. } => Some(*proposer),

        ParsedInstruction::VoteSnapshot { submitter, .. }
        | ParsedInstruction::VoteAssignment { submitter, .. } => Some(*submitter),

        ParsedInstruction::CreatePermission { signer, .. }
        | ParsedInstruction::ClosePermission { signer, .. }
        | ParsedInstruction::RotateTapeKey { signer, .. } => Some(*signer),

        ParsedInstruction::CreateEpoch { .. }
        | ParsedInstruction::CommitEpoch { .. }
        | ParsedInstruction::AdvanceEpoch { .. }
        | ParsedInstruction::NodeEvicted { .. }
        | ParsedInstruction::StandbyVoted { .. }
        | ParsedInstruction::FinalizeSnapshot { .. }
        | ParsedInstruction::FinalizeGroup { .. }
        | ParsedInstruction::BlockProposed { .. }
        | ParsedInstruction::InvalidateTrack { .. }
        | ParsedInstruction::SetName { .. }
        | ParsedInstruction::SetNetworkAddress { .. }
        | ParsedInstruction::SetNetworkTls { .. }
        | ParsedInstruction::SetVoteAuthority { .. }
        | ParsedInstruction::SetAuthority { .. }
        | ParsedInstruction::SetCommissionRate { .. }
        | ParsedInstruction::SetPreference { .. }
        | ParsedInstruction::SetTapeDelegate { .. }
        | ParsedInstruction::StartNetwork => None,
    }
}

#[cfg(test)]
mod tests {
    use bytemuck::{bytes_of, Zeroable};
    use tape_api::event::{
        BlockProposed, EpochAdvanced, PermissionClosed, PermissionCreated, SnapshotFinalized,
        StandbyVoted,
        TapeClosed, TapeExtended, TapeKeyRotated, TapeRenewed, TapeReserved, TapeRewound,
        TrackWritten, VoteProposed,
    };
    use tape_api::program::tapedrive::{snapshot_tape_pda, TrackAddress};
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::erasure::{MAX_GROUP_SIZE, SLICE_TREE_HEIGHT, slice_root};
    use tape_core::snapshot::replay::{ReplayPermission, ReplayPermissionKey, ReplayableEvent};
    use tape_core::spooler::{GroupIndex, VirtualGroup};
    use tape_core::system::{BlacklistEntry, NodePreferences, VoteKind};
    use tape_core::track::blob::BlobEncoding;
    use tape_core::track::data::BlobData;
    use tape_core::track::types::{
        CompressedTrack, KeyKind, TrackFlags, TrackState, ValueKind,
    };
    use tape_core::types::coin::TAPE;
    use tape_core::types::{
        EpochNumber, SlotNumber, SpoolIndex, StorageUnits, StripeCount, TapeNumber, TrackNumber,
    };
    use tape_crypto::address::Address;
    use tape_crypto::merkle::root_from_leaf_hashes;
    use tape_crypto::tx::Txid;
    use tape_crypto::Hash;

    use super::{capture_block, CaptureOutput};
    use crate::{ParseError, ParsedInstruction, ParsedInstructionWithSource};

    fn blob_encoding(slices: &[Vec<u8>]) -> BlobEncoding {
        let leaves =
            core::array::from_fn(|index| slice_root(&slices[index]).expect("slice within capacity"));
        let commitment = root_from_leaf_hashes::<SLICE_TREE_HEIGHT>(&leaves);

        BlobEncoding {
            size: StorageUnits::from_bytes(64 * slices.len() as u64),
            commitment,
            stripe_size: StorageUnits::from_bytes(64),
            stripe_count: StripeCount(slices.len() as u64),
            leaves,
        }
    }

    fn default_blob() -> BlobEncoding {
        let payload = vec![vec![0xAA; 64]; MAX_GROUP_SIZE];
        blob_encoding(&payload)
    }

    fn track_written_event(
        tape: Address,
        key_kind: KeyKind,
        key_hash: Hash,
        value: &BlobData,
        track_number: TrackNumber,
        group: VirtualGroup,
        epoch: EpochNumber,
        flags: u64,
    ) -> TrackWritten {
        let meta = value.meta(TAPENET_PROFILE).unwrap();
        let state = CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            track_number,
            size: meta.size,
            group,
            key_hash,
            value_hash: meta.value_hash,
            key_kind: key_kind as u8,
            value_kind: meta.value_kind as u8,
            state: meta.state as u8,
            flags: flags as u8,
            reserved: [0; 4],
        };
        let track = state.address();

        TrackWritten {
            epoch,
            track,
            tape,
            tape_number: state.tape_number,
            track_number,
            group,
            flags,
            track_hash: state.get_hash(),
        }
    }

    fn blob_track_write_instruction(_track: Address, tape: Address, epoch: EpochNumber) -> ParsedInstruction {
        let value = BlobData::Coded(default_blob());
        let key_hash = Hash::new_unique();
        let event = track_written_event(
            tape,
            KeyKind::Name,
            key_hash,
            &value,
            TrackNumber(7),
            VirtualGroup(3),
            epoch,
            TrackFlags::NONE,
        );

        ParsedInstruction::TrackWrite {
            authority: Address::new_unique(),
            track: event.track,
            key_kind: KeyKind::Name,
            key_hash,
            object: None,
            value,
            event,
        }
    }

    fn finalize_snapshot_instruction(epoch: EpochNumber) -> ParsedInstruction {
        let snapshot_tape = snapshot_tape_pda(epoch).0;
        ParsedInstruction::FinalizeSnapshot {
            epoch,
            event: SnapshotFinalized {
                epoch,
                hash: Hash::new_unique(),
                snapshot_tape,
            },
        }
    }

    fn raw_track_write_instruction(tape: Address, epoch: EpochNumber) -> ParsedInstruction {
        let value = BlobData::Inline(vec![0xAB; 4 * 1024]);
        let key_hash = Hash::new_unique();
        let event = track_written_event(
            tape,
            KeyKind::Name,
            key_hash,
            &value,
            TrackNumber(8),
            VirtualGroup(4),
            epoch,
            TrackFlags::NONE,
        );

        ParsedInstruction::TrackWrite {
            authority: Address::new_unique(),
            track: event.track,
            key_kind: KeyKind::Name,
            key_hash,
            object: None,
            value,
            event,
        }
    }

    fn blacklist_add_instruction(
        node: Address,
        tape: Address,
        entry: BlacklistEntry,
        epoch: EpochNumber,
    ) -> ParsedInstruction {
        let value = BlobData::Inline(bytes_of(&entry).to_vec());
        let event = track_written_event(
            tape,
            KeyKind::System,
            entry.key(),
            &value,
            TrackNumber(9),
            VirtualGroup(6),
            epoch,
            TrackFlags::NONE,
        );

        ParsedInstruction::AddToBlacklist { node, entry, event }
    }

    fn block_proposed_instruction(epoch: EpochNumber) -> ParsedInstruction {
        use tape_core::block::BlockTrackEntry;
        use tape_core::types::SpoolMask;

        let tracks = vec![BlockTrackEntry::new(
            Address::new_unique(),
            SpoolMask::first_n(14),
        )];
        ParsedInstruction::BlockProposed {
            event: BlockProposed {
                block_id: Hash::from([0x11; 32]),
                epoch,
                group: GroupIndex(0),
                turn: 1,
                node: Address::new_unique(),
                receipts_root: Hash::from([0x22; 32]),
                leader_spool: 0,
                parent_count: 0,
                track_count: 1,
            },
            parents: vec![],
            tracks,
        }
    }

    fn reserve_tape_instruction(tape: Address, active_epoch: EpochNumber, expiry_epoch: EpochNumber) -> ParsedInstruction {
        ParsedInstruction::ReserveTape {
            owner: Address::new_unique(),
            tape,
            event: TapeReserved {
                tape,
                id: TapeNumber(1),
                flags: 0,
                authority: Address::new_unique(),
                capacity: StorageUnits::mb(10),
                active_epoch,
                expiry_epoch,
                cost: TAPE(11),
                burned: TAPE(1),
                scheduled: TAPE(10),
            },
        }
    }

    fn extend_tape_instruction(payer: Address, tape: Address, expiry_epoch: EpochNumber) -> ParsedInstruction {
        ParsedInstruction::ExtendTape {
            payer,
            tape,
            event: TapeExtended {
                tape,
                payer,
                capacity: StorageUnits::mb(20),
                active_epoch: EpochNumber(7),
                expiry_epoch,
                cost: TAPE(11),
                burned: TAPE(1),
                scheduled: TAPE(10),
            },
        }
    }

    fn advance_epoch_instruction(old_epoch: EpochNumber, new_epoch: EpochNumber) -> ParsedInstruction {
        ParsedInstruction::AdvanceEpoch {
            event: EpochAdvanced {
                old_epoch,
                new_epoch,
                timestamp: 0,
                total_stake: TAPE(1_000),
                committee_count: 128,
                preferences: NodePreferences::zeroed(),
                subsidy: TAPE(0),
                nonce: Hash::new_unique(),
            },
        }
    }

    fn capture(
        epoch: EpochNumber,
        slot: SlotNumber,
        instructions: Vec<ParsedInstruction>,
    ) -> CaptureOutput {
        let tx_ids = vec![Txid::default(); instructions.len()];
        capture_block(epoch, None, slot, &instructions, &tx_ids, TAPENET_PROFILE).unwrap()
    }

    #[test]
    fn keeps_order() {
        let track = Address::new_unique();
        let tape = Address::new_unique();
        let captured = capture(
            EpochNumber(7),
            SlotNumber(42),
            vec![
                blob_track_write_instruction(track, tape, EpochNumber(7)),
                block_proposed_instruction(EpochNumber(7)),
                reserve_tape_instruction(tape, EpochNumber(7), EpochNumber(12)),
            ],
        );

        assert_eq!(captured.events.len(), 3);
        assert!(captured.raw_tracks.is_empty());
        assert!(matches!(captured.events[0].record.event, ReplayableEvent::Track(_)));
        assert!(matches!(
            captured.events[1].record.event,
            ReplayableEvent::BlockProposed { .. }
        ));
        assert!(matches!(
            captured.events[2].record.event,
            ReplayableEvent::ReserveTape { id: TapeNumber(1), .. }
        ));
    }

    #[test]
    fn rebuckets_events() {
        let track = Address::new_unique();
        let tape = Address::new_unique();
        let captured = capture(
            EpochNumber(4),
            SlotNumber(100),
            vec![
                blob_track_write_instruction(track, tape, EpochNumber(4)),
                advance_epoch_instruction(EpochNumber(4), EpochNumber(5)),
                reserve_tape_instruction(tape, EpochNumber(5), EpochNumber(10)),
            ],
        );

        assert_eq!(captured.next_epoch, EpochNumber(5));
        assert_eq!(captured.events.len(), 3);
        assert_eq!(captured.events[0].epoch, EpochNumber(4));
        assert_eq!(captured.events[1].epoch, EpochNumber(5));
        assert_eq!(captured.events[2].epoch, EpochNumber(5));
        assert!(matches!(
            captured.events[1].record.event,
            ReplayableEvent::AdvanceEpoch {
                old_epoch: EpochNumber(4),
                new_epoch: EpochNumber(5),
                ..
            }
        ));
    }

    // a block replayed after its epoch's snapshot keeps the advance and what follows it
    #[test]
    fn skips_snapshot_epoch() {
        let tape = Address::new_unique();
        let instructions = vec![
            raw_track_write_instruction(tape, EpochNumber(4)),
            advance_epoch_instruction(EpochNumber(4), EpochNumber(5)),
            reserve_tape_instruction(tape, EpochNumber(5), EpochNumber(10)),
        ];
        let tx_ids = vec![Txid::default(); instructions.len()];

        let captured = capture_block(
            EpochNumber(4),
            Some(EpochNumber(4)),
            SlotNumber(100),
            &instructions,
            &tx_ids,
            TAPENET_PROFILE,
        )
        .unwrap();

        assert_eq!(captured.next_epoch, EpochNumber(5));
        assert_eq!(captured.skipped, 1);
        assert_eq!(captured.events.len(), 2);
        assert!(matches!(
            captured.events[0].record.event,
            ReplayableEvent::AdvanceEpoch { .. }
        ));
        assert!(matches!(
            captured.events[1].record.event,
            ReplayableEvent::ReserveTape { .. }
        ));
        assert!(captured.raw_tracks.is_empty());
    }

    #[test]
    fn start_network_advances_replay_epoch() {
        let tape = Address::new_unique();
        let captured = capture(
            EpochNumber(0),
            SlotNumber(50),
            vec![
                reserve_tape_instruction(tape, EpochNumber(99), EpochNumber(99)),
                ParsedInstruction::StartNetwork,
                reserve_tape_instruction(tape, EpochNumber(99), EpochNumber(99)),
            ],
        );

        // StartNetwork itself produces no event; only the two reserves.
        assert_eq!(captured.events.len(), 2);
        assert_eq!(captured.events[0].epoch, EpochNumber(0));
        assert_eq!(captured.events[1].epoch, EpochNumber(1));
        assert_eq!(captured.next_epoch, EpochNumber(1));
    }

    // StartNetwork is a no-op after genesis.
    #[test]
    fn start_network_after_genesis() {
        let tape = Address::new_unique();
        let captured = capture(
            EpochNumber(1),
            SlotNumber(50),
            vec![
                ParsedInstruction::StartNetwork,
                reserve_tape_instruction(tape, EpochNumber(99), EpochNumber(99)),
            ],
        );

        assert_eq!(captured.events.len(), 1);
        assert_eq!(captured.events[0].epoch, EpochNumber(1));
        assert_eq!(captured.next_epoch, EpochNumber(1));
    }

    #[test]
    fn captures_raw_track_write() {
        let tape = Address::new_unique();
        let captured = capture(
            EpochNumber(9),
            SlotNumber(5),
            vec![raw_track_write_instruction(tape, EpochNumber(9))],
        );
        assert_eq!(captured.events.len(), 1);
        assert_eq!(captured.raw_tracks.len(), 1);

        let address = match &captured.events[0].record.event {
            ReplayableEvent::Track(track) => {
                assert_eq!(track.state.tape, tape);
                assert_eq!(track.state.track_number, TrackNumber(8));
                assert_eq!(u64::from(track.state.group), 4);
                assert_eq!(track.state.key_kind, KeyKind::Name as u8);
                assert_eq!(track.state.value_kind, ValueKind::Inline as u8);
                assert_eq!(track.state.state, TrackState::Certified as u8);
                assert!(track.blob.is_none());
                track.state.address()
            }
            _ => panic!("expected ReplayableEvent::Track"),
        };

        assert_eq!(captured.raw_tracks[0].track, address);
        assert_eq!(u64::from(captured.raw_tracks[0].group), 4);
        assert_eq!(captured.raw_tracks[0].data, vec![0xAB; 4 * 1024]);
    }

    // a track on a private, immutable tape is captured with the flags the chain emitted
    #[test]
    fn captures_event_flags() {
        let tape = Address::new_unique();
        let flags = TrackFlags::PRIVATE | TrackFlags::IMMUTABLE;
        let value = BlobData::Coded(default_blob());
        let key_hash = Hash::new_unique();
        let event = track_written_event(
            tape,
            KeyKind::Name,
            key_hash,
            &value,
            TrackNumber(7),
            VirtualGroup(3),
            EpochNumber(9),
            flags,
        );
        let instruction = ParsedInstruction::TrackWrite {
            authority: Address::new_unique(),
            track: event.track,
            key_kind: KeyKind::Name,
            key_hash,
            object: None,
            value,
            event,
        };

        let captured = capture(EpochNumber(9), SlotNumber(5), vec![instruction]);

        match &captured.events[0].record.event {
            ReplayableEvent::Track(track) => {
                assert_eq!(u64::from(track.state.flags), flags);
                assert_eq!(track.state.address(), event.track);
            }
            _ => panic!("expected ReplayableEvent::Track"),
        }
    }

    // a `key_kind` other than the one the chain hashed gives another track address
    #[test]
    fn wrong_key_kind() {
        let tape = Address::new_unique();
        let value = BlobData::Inline(vec![0xAB; 64]);
        let key_hash = value.get_hash();
        let event = track_written_event(
            tape,
            KeyKind::Value,
            key_hash,
            &value,
            TrackNumber(7),
            VirtualGroup(3),
            EpochNumber(9),
            TrackFlags::NONE,
        );
        let instruction = ParsedInstruction::TrackWrite {
            authority: Address::new_unique(),
            track: event.track,
            key_kind: KeyKind::Chunk,
            key_hash,
            object: None,
            value,
            event,
        };

        let result = capture_block(
            EpochNumber(9),
            None,
            SlotNumber(5),
            &[instruction],
            &[Txid::default()],
            TAPENET_PROFILE,
        );

        assert!(matches!(result, Err(ParseError::EventMismatch(_))));
    }

    // event flags that do not fit the leaf's byte are refused
    #[test]
    fn wide_flags() {
        let tape = Address::new_unique();
        let mut instruction = raw_track_write_instruction(tape, EpochNumber(9));
        let ParsedInstruction::TrackWrite { event, .. } = &mut instruction else {
            panic!("expected ParsedInstruction::TrackWrite");
        };
        event.flags = 1 << u8::BITS;

        let result = capture_block(
            EpochNumber(9),
            None,
            SlotNumber(5),
            &[instruction],
            &[Txid::default()],
            TAPENET_PROFILE,
        );

        assert!(matches!(result, Err(ParseError::EventMismatch(_))));
    }

    // Captures blacklist additions as raw tracks.
    #[test]
    fn captures_blacklist_raw_track() {
        let node = Address::new_unique();
        let tape = Address::new_unique();
        let entry = BlacklistEntry::tape(Address::new_unique());
        let captured = capture(
            EpochNumber(9),
            SlotNumber(6),
            vec![blacklist_add_instruction(node, tape, entry, EpochNumber(9))],
        );
        assert_eq!(captured.events.len(), 1);
        assert_eq!(captured.raw_tracks.len(), 1);

        let address = match &captured.events[0].record.event {
            ReplayableEvent::Track(track) => {
                assert_eq!(track.state.tape, tape);
                assert_eq!(track.state.track_number, TrackNumber(9));
                assert_eq!(track.state.key_kind, KeyKind::System as u8);
                assert_eq!(track.state.key_hash, entry.key());
                assert_eq!(u64::from(track.state.group), 6);
                assert_eq!(track.state.value_kind, ValueKind::Inline as u8);
                assert_eq!(track.state.state, TrackState::Certified as u8);
                assert_eq!(
                    track.state.size,
                    StorageUnits::from_bytes(bytes_of(&entry).len() as u64)
                );
                assert_eq!(track.state.value_hash, entry.key());
                assert!(track.blob.is_none());
                track.state.address()
            }
            _ => panic!("expected ReplayableEvent::Track"),
        };

        assert_eq!(captured.raw_tracks[0].track, address);
        assert_eq!(u64::from(captured.raw_tracks[0].group), 6);
        assert_eq!(captured.raw_tracks[0].data, bytes_of(&entry).to_vec());
    }

    // a close, a rewind and a renew capture their event's fields in block
    // order and record the authority as actor
    #[test]
    fn captures_tape_removals() {
        let authority = Address::new_unique();
        let tape = Address::new_unique();
        let id = TapeNumber(3);

        let captured = capture(
            EpochNumber(7),
            SlotNumber(42),
            vec![
                ParsedInstruction::RewindTape {
                    authority,
                    tape,
                    event: TapeRewound {
                        tape,
                        id,
                        epoch: EpochNumber(7),
                        tree_start: TrackNumber(9),
                        rewind_count: 1,
                    },
                },
                ParsedInstruction::CloseTape {
                    authority,
                    tape,
                    event: TapeClosed { tape, id, epoch: EpochNumber(7) },
                },
                ParsedInstruction::RenewTape {
                    authority,
                    tape,
                    event: TapeRenewed {
                        tape,
                        id,
                        capacity: StorageUnits::mb(20),
                        active_epoch: EpochNumber(7),
                        expiry_epoch: EpochNumber(15),
                        cost: TAPE(11),
                        burned: TAPE(1),
                        scheduled: TAPE(10),
                        tree_start: TrackNumber(9),
                        rewind_count: 2,
                    },
                },
            ],
        );

        let events: Vec<ReplayableEvent> = captured
            .events
            .iter()
            .map(|captured| {
                assert_eq!(captured.record.actor, Some(authority));
                captured.record.event.clone()
            })
            .collect();

        assert_eq!(
            events,
            vec![
                ReplayableEvent::RewindTape {
                    tape,
                    id,
                    epoch: EpochNumber(7),
                    tree_start: TrackNumber(9),
                    rewind_count: 1,
                },
                ReplayableEvent::CloseTape { tape, id, epoch: EpochNumber(7) },
                ReplayableEvent::RenewTape {
                    tape,
                    id,
                    capacity: StorageUnits::mb(20),
                    active_epoch: EpochNumber(7),
                    expiry_epoch: EpochNumber(15),
                    cost: TAPE(11),
                    burned: TAPE(1),
                    scheduled: TAPE(10),
                    tree_start: TrackNumber(9),
                    rewind_count: 2,
                },
            ]
        );
    }

    #[test]
    fn captures_share_and_key_rotation() {
        let signer = Address::new_unique();
        let tape = Address::new_unique();
        let reader = Address::new_unique();
        let key_hash = Hash::new_unique();
        let rent_payer = Address::new_unique();
        let expiry = 1_900_000_000;

        let captured = capture(
            EpochNumber(7),
            SlotNumber(42),
            vec![
                ParsedInstruction::CreatePermission {
                    signer,
                    tape,
                    event: PermissionCreated {
                        tape,
                        tape_number: TapeNumber(5),
                        tape_rewind_count: 1,
                        reader,
                        key_hash,
                        signer,
                        rent_payer,
                        expiry,
                    },
                },
                ParsedInstruction::ClosePermission {
                    signer,
                    tape,
                    event: PermissionClosed {
                        tape,
                        reader,
                        key_hash,
                    },
                },
                ParsedInstruction::RotateTapeKey {
                    signer,
                    tape,
                    event: TapeKeyRotated {
                        tape,
                        encryption_index: 2,
                    },
                },
            ],
        );

        assert_eq!(captured.events.len(), 3);
        for item in &captured.events {
            assert_eq!(item.record.actor, Some(signer));
        }
        assert_eq!(
            captured.events[0].record.event,
            ReplayableEvent::PermissionCreated(ReplayPermission {
                tape,
                tape_number: TapeNumber(5),
                tape_rewind_count: 1,
                reader,
                key_hash,
                signer,
                rent_payer,
                expiry,
            })
        );
        assert_eq!(
            captured.events[1].record.event,
            ReplayableEvent::PermissionClosed(ReplayPermissionKey {
                tape,
                reader,
                key_hash,
            })
        );
        assert_eq!(
            captured.events[2].record.event,
            ReplayableEvent::TapeKeyRotated {
                tape,
                encryption_index: 2,
            }
        );
    }

    // An extend captures the replay fields and records the payer as actor.
    #[test]
    fn captures_extend_tape() {
        let payer = Address::new_unique();
        let tape = Address::new_unique();

        let captured = capture(
            EpochNumber(7),
            SlotNumber(42),
            vec![extend_tape_instruction(payer, tape, EpochNumber(15))],
        );

        assert_eq!(captured.events.len(), 1);
        assert!(captured.raw_tracks.is_empty());
        assert_eq!(captured.events[0].record.actor, Some(payer));
        match &captured.events[0].record.event {
            ReplayableEvent::ExtendTape {
                tape: event_tape,
                capacity,
                expiry_epoch,
                cost,
                burned,
                scheduled,
            } => {
                assert_eq!(*event_tape, tape);
                assert_eq!(*capacity, StorageUnits::mb(20));
                assert_eq!(*expiry_epoch, EpochNumber(15));
                assert_eq!(*cost, TAPE(11));
                assert_eq!(*burned, TAPE(1));
                assert_eq!(*scheduled, TAPE(10));
            }
            other => panic!("expected ExtendTape, got {other:?}"),
        }
    }

    #[test]
    fn captures_snapshot_finalization() {
        let snapshot_epoch = EpochNumber(7);
        let captured = capture(
            snapshot_epoch,
            SlotNumber(7),
            vec![finalize_snapshot_instruction(snapshot_epoch)],
        );

        assert_eq!(captured.events.len(), 1);
        assert!(captured.raw_tracks.is_empty());
        assert_eq!(captured.next_epoch, snapshot_epoch);

        let expected_tape = snapshot_tape_pda(snapshot_epoch).0;

        match &captured.events[0].record.event {
            ReplayableEvent::SnapshotFinalized { epoch, snapshot_tape, .. } => {
                assert_eq!(*epoch, snapshot_epoch);
                assert_eq!(*snapshot_tape, expected_tape);
            }
            other => panic!("expected SnapshotFinalized, got {other:?}"),
        }
    }

    // Snapshot finalization buckets events under the current epoch.
    #[test]
    fn snapshot_finalization_bucket() {
        let old_epoch = EpochNumber(7);
        let new_epoch = EpochNumber(8);
        let snapshot_epoch = old_epoch;

        let captured = capture(
            old_epoch,
            SlotNumber(42),
            vec![
                advance_epoch_instruction(old_epoch, new_epoch),
                finalize_snapshot_instruction(snapshot_epoch),
            ],
        );

        assert_eq!(captured.next_epoch, new_epoch);
        assert_eq!(captured.events.len(), 2);
        assert_eq!(captured.events[0].epoch, new_epoch);
        assert_eq!(captured.events[1].epoch, new_epoch);

        match &captured.events[1].record.event {
            ReplayableEvent::SnapshotFinalized { epoch, .. } => {
                assert_eq!(*epoch, snapshot_epoch);
            }
            other => panic!("expected SnapshotFinalized, got {other:?}"),
        }
    }

    // standby proposal records its proposer and landing standby vote captures with no actor
    #[test]
    fn standby_captured() {
        let proposer = Address::new_unique();
        let standby = Address::new_unique();
        let vote = Address::new_unique();
        let spool = SpoolIndex(12);
        let epoch = EpochNumber(7);

        let captured = capture(
            epoch,
            SlotNumber(42),
            vec![
                ParsedInstruction::ProposeStandby {
                    standby,
                    spool,
                    proposer,
                    event: VoteProposed {
                        kind: VoteKind::Standby as u64,
                        vote,
                        voting_epoch: epoch,
                        target_epoch: epoch.next(),
                        hash: Hash::new_unique(),
                        total_groups: 4,
                    },
                },
                ParsedInstruction::StandbyVoted {
                    event: StandbyVoted {
                        standby,
                        spool,
                        epoch,
                    },
                },
            ],
        );

        assert_eq!(captured.events.len(), 2);
        assert_eq!(captured.events[0].record.actor, Some(proposer));
        assert!(matches!(
            captured.events[0].record.event,
            ReplayableEvent::VoteProposed { vote: captured_vote, .. } if captured_vote == vote
        ));
        assert_eq!(captured.events[1].record.actor, None);
        assert_eq!(
            captured.events[1].record.event,
            ReplayableEvent::StandbyVoted {
                standby,
                spool,
                epoch,
            }
        );
    }

    #[test]
    fn node_setters_captured_into_replayable_events() {
        use tape_core::snapshot::replay::NodePreferenceChange;
        use tape_core::types::network::NetworkAddress;
        use tape_core::types::tls::NetworkTlsPubkey;
        use tape_core::types::{BasisPoints, EpochDuration};

        let node = Address::new_unique();
        let mut name = [0u8; 32];
        name[..12].copy_from_slice(b"renamed-node");
        let net = NetworkAddress::new_ipv4([10, 0, 0, 1], 8443);
        let tls = NetworkTlsPubkey::from([0x33; 32]);
        let vote_auth = Address::new_unique();
        let new_auth = Address::new_unique();
        let rate = BasisPoints::new(500);
        let pref = NodePreferenceChange::EpochDuration(EpochDuration(180));

        let captured = capture(
            EpochNumber(3),
            SlotNumber(99),
            vec![
                ParsedInstruction::SetName { node, name },
                ParsedInstruction::SetNetworkAddress {
                    node,
                    network_address: net,
                },
                ParsedInstruction::SetNetworkTls {
                    node,
                    network_tls: tls,
                },
                ParsedInstruction::SetVoteAuthority {
                    node,
                    vote_authority: vote_auth,
                },
                ParsedInstruction::SetAuthority {
                    node,
                    authority: new_auth,
                },
                ParsedInstruction::SetCommissionRate {
                    node,
                    commission_rate: rate,
                },
                ParsedInstruction::SetPreference {
                    node,
                    preference: pref,
                },
            ],
        );

        let events: Vec<ReplayableEvent> = captured
            .events
            .into_iter()
            .map(|e| e.record.event)
            .collect();
        assert_eq!(
            events,
            vec![
                ReplayableEvent::SetNodeName { node, name },
                ReplayableEvent::SetNodeNetworkAddress {
                    node,
                    network_address: net,
                },
                ReplayableEvent::SetNodeNetworkTls {
                    node,
                    network_tls: tls,
                },
                ReplayableEvent::SetNodeVoteAuthority {
                    node,
                    vote_authority: vote_auth,
                },
                ReplayableEvent::SetNodeAuthority {
                    node,
                    authority: new_auth,
                },
                ReplayableEvent::SetNodeCommissionRate {
                    node,
                    commission_rate: rate,
                },
                ReplayableEvent::SetNodePreference {
                    node,
                    preference: pref,
                },
            ]
        );
    }
}
