use crate::wire::CompiledInstruction;
use tape_api::event::{
    AssignmentFinalized, BlockProposed, CommissionClaimed, EpochAdvanced, EpochCommitted,
    EpochCreated, NodeEvicted, NodeJoinedCommittee, NodeRegistered, PermissionClosed,
    PermissionCreated, PoolAdvanced, SnapshotFinalized, SpoolSynced, StakeDeposited,
    StakeUnlockRequested,
    StakeWithdrawn, StandbyVoted, TapeClosed, TapeExtended, TapeKeyRotated, TapeRenewed,
    TapeReserved, TapeRewound, TrackDeleted, TrackInvalidated, TrackWritten, VoteProposed,
    VoteRecorded,
};
use tape_api::instruction::{self as ix, TapeInstruction};
use tape_api::program::tapedrive::{TrackAddress, ID as TAPE_PROGRAM_ID};
use tape_core::block::BlockTrackEntry;
use tape_core::encoding::ErasureCode;
use tape_core::spooler::GroupIndex;
use tape_core::snapshot::replay::{NodePreferenceChange, ReplayTrackObject};
use tape_core::staking::RateSpan;
use tape_core::system::{BlacklistEntry, NodePreferences};
use tape_core::track::data::{get_key_hash, BlobData, KeyInputSlice};
use tape_core::track::types::{CompressedTrackProof, KeyKind};
use tape_core::types::coin::{Coin, TAPE};
use tape_core::types::network::NetworkAddress;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_core::types::{BasisPoints, EpochNumber, SpoolIndex};
use tape_crypto::address::Address;
use tape_crypto::Hash;

use crate::error::ParseError;
use crate::event::TapedriveEvent;

/// Raw instruction before event matching.
///
/// This is an intermediate representation used during parsing.
/// It contains all instruction data but no associated events.
/// Use `merge()` to combine it with the events it emitted.
#[derive(Debug, Clone)]
pub enum RawInstruction {
    CreateEpoch {
        epoch: EpochNumber,
    },
    CommitEpoch,
    AdvanceEpoch,
    StartNetwork,
    SyncSpool {
        node: Address,
        spool: u64,
    },
    ProposeSnapshot {
        hash: Hash,
        proposer: Address,
    },
    VoteSnapshot {
        hash: Hash,
        group: GroupIndex,
        submitter: Address,
    },
    FinalizeSnapshot {
        epoch: EpochNumber,
    },
    ProposeAssignment {
        hash: Hash,
        proposer: Address,
    },
    VoteAssignment {
        hash: Hash,
        group: GroupIndex,
        submitter: Address,
        root: Hash,
        settings: NodePreferences,
    },
    FinalizeGroup {
        epoch: EpochNumber,
        group: GroupIndex,
    },
    ProposeEviction {
        node: Address,
        proposer: Address,
    },
    VoteEviction,
    ProposeStandby {
        standby: Address,
        spool: SpoolIndex,
        proposer: Address,
    },
    VoteStandby,
    AdvancePool {
        node: Address,
    },
    StakeWithPool {
        authority: Address,
        pool: Address,
        stake: Address,
        amount: Coin<TAPE>,
    },
    RequestStakeUnlock {
        authority: Address,
        pool: Address,
        stake: Address,
    },
    UnstakeFromPool {
        authority: Address,
        pool: Address,
        stake: Address,
    },
    ClaimCommission {
        authority: Address,
        node: Address,
    },
    TrackWrite {
        authority: Address,
        key_kind: KeyKind,
        key_hash: Hash,
        object: Option<ReplayTrackObject>,
        value: BlobData,
    },
    DeleteTrack {
        owner: Address,
        track: Address,
    },
    ProposeBlock {
        header: ix::ProposeBlockHeader,
        parents: Vec<Hash>,
        tracks: Vec<BlockTrackEntry>,
    },
    ProposeInvalidation {
        track_hash: Hash,
        proposer: Address,
    },
    VoteInvalidation {
        track: Address,
    },
    ReserveTape {
        owner: Address,
        tape: Address,
    },
    ExtendTape {
        payer: Address,
        tape: Address,
    },
    SetTapeDelegate {
        tape: Address,
        delegate: Address,
    },
    CreatePermission {
        signer: Address,
        tape: Address,
        reader: Address,
        key_hash: Hash,
        expiry: i64,
    },
    ClosePermission {
        signer: Address,
        tape: Address,
        permission: Address,
    },
    RotateTapeKey {
        signer: Address,
        tape: Address,
    },
    CloseTape {
        authority: Address,
        tape: Address,
    },
    RewindTape {
        authority: Address,
        tape: Address,
    },
    RenewTape {
        authority: Address,
        tape: Address,
    },
    RegisterNode {
        authority: Address,
        name: [u8; 32],
        network_address: NetworkAddress,
        network_tls: NetworkTlsPubkey,
        vote_authority: Address,
        preferences: NodePreferences,
    },
    SetName {
        node: Address,
        name: [u8; 32],
    },
    SetNetworkAddress {
        node: Address,
        network_address: NetworkAddress,
    },
    SetNetworkTls {
        node: Address,
        network_tls: NetworkTlsPubkey,
    },
    SetVoteAuthority {
        node: Address,
        vote_authority: Address,
    },
    SetAuthority {
        node: Address,
        authority: Address,
    },
    SetCommissionRate {
        node: Address,
        commission_rate: BasisPoints,
    },
    SetPreference {
        node: Address,
        preference: NodePreferenceChange,
    },
    JoinCommittee {
        node: Address,
    },
    AddToBlacklist {
        node: Address,
        entry: BlacklistEntry,
    },
    RemoveFromBlacklist {
        node: Address,
        track: CompressedTrackProof,
    },
}

/// Pairs a raw instruction with its own events, in emit order
#[derive(Debug, Clone)]
pub struct EmittedInstruction {
    pub instruction: RawInstruction,
    pub events: Vec<TapedriveEvent>,
}

/// Parsed tapedrive instruction with associated event data.
///
/// Instructions include event data that contains execution-time state,
/// eliminating the need to query current RPC state during catch-up.
#[derive(Debug, Clone)]
pub enum ParsedInstruction {

    CreateEpoch {
        epoch: EpochNumber,
        event: EpochCreated,
    },
    CommitEpoch {
        event: EpochCommitted,
    },
    AdvanceEpoch {
        event: EpochAdvanced,
    },
    StartNetwork,
    SyncSpool {
        node: Address,
        spool: u64,
        event: SpoolSynced,
    },
    ProposeSnapshot {
        hash: Hash,
        proposer: Address,
        event: VoteProposed,
    },
    VoteSnapshot {
        hash: Hash,
        group: GroupIndex,
        submitter: Address,
        event: VoteRecorded,
    },
    FinalizeSnapshot {
        epoch: EpochNumber,
        event: SnapshotFinalized,
    },
    ProposeAssignment {
        hash: Hash,
        proposer: Address,
        event: VoteProposed,
    },
    VoteAssignment {
        hash: Hash,
        group: GroupIndex,
        submitter: Address,
        root: Hash,
        settings: NodePreferences,
        event: VoteRecorded,
    },
    FinalizeGroup {
        epoch: EpochNumber,
        group: GroupIndex,
        event: AssignmentFinalized,
    },
    AdvancePool {
        node: Address,
        span: RateSpan,
        track_event: TrackWritten,
        event: PoolAdvanced,
    },
    StakeWithPool {
        authority: Address,
        pool: Address,
        stake: Address,
        event: StakeDeposited,
    },
    RequestStakeUnlock {
        authority: Address,
        pool: Address,
        stake: Address,
        event: StakeUnlockRequested,
    },
    UnstakeFromPool {
        authority: Address,
        pool: Address,
        stake: Address,
        event: StakeWithdrawn,
    },
    ClaimCommission {
        authority: Address,
        node: Address,
        event: CommissionClaimed,
    },

    TrackWrite {
        authority: Address,
        track: Address,
        key_kind: KeyKind,
        key_hash: Hash,
        object: Option<ReplayTrackObject>,
        value: BlobData,
        event: TrackWritten,
    },
    DeleteTrack {
        owner: Address,
        track: Address,
        event: TrackDeleted,
    },
    BlockProposed {
        event: BlockProposed,
        parents: Vec<Hash>,
        tracks: Vec<BlockTrackEntry>,
    },
    ProposeInvalidation {
        track_hash: Hash,
        proposer: Address,
        event: VoteProposed,
    },
    InvalidateTrack {
        track: Address,
        event: TrackInvalidated,
    },

    ReserveTape {
        owner: Address,
        tape: Address,
        event: TapeReserved,
    },
    ExtendTape {
        payer: Address,
        tape: Address,
        event: TapeExtended,
    },
    SetTapeDelegate {
        tape: Address,
        delegate: Address,
    },
    CreatePermission {
        signer: Address,
        tape: Address,
        event: PermissionCreated,
    },
    ClosePermission {
        signer: Address,
        tape: Address,
        event: PermissionClosed,
    },
    RotateTapeKey {
        signer: Address,
        tape: Address,
        event: TapeKeyRotated,
    },
    CloseTape {
        authority: Address,
        tape: Address,
        event: TapeClosed,
    },
    RewindTape {
        authority: Address,
        tape: Address,
        event: TapeRewound,
    },
    RenewTape {
        authority: Address,
        tape: Address,
        event: TapeRenewed,
    },

    // Node management
    RegisterNode {
        authority: Address,
        name: [u8; 32],
        network_address: NetworkAddress,
        network_tls: NetworkTlsPubkey,
        vote_authority: Address,
        preferences: NodePreferences,
        event: NodeRegistered,
    },
    SetName {
        node: Address,
        name: [u8; 32],
    },
    SetNetworkAddress {
        node: Address,
        network_address: NetworkAddress,
    },
    SetNetworkTls {
        node: Address,
        network_tls: NetworkTlsPubkey,
    },
    SetVoteAuthority {
        node: Address,
        vote_authority: Address,
    },
    SetAuthority {
        node: Address,
        authority: Address,
    },
    SetCommissionRate {
        node: Address,
        commission_rate: BasisPoints,
    },
    SetPreference {
        node: Address,
        preference: NodePreferenceChange,
    },
    JoinCommittee {
        node: Address,
        event: NodeJoinedCommittee,
    },
    ProposeEviction {
        node: Address,
        proposer: Address,
        event: VoteProposed,
    },
    NodeEvicted {
        event: NodeEvicted,
    },
    ProposeStandby {
        standby: Address,
        spool: SpoolIndex,
        proposer: Address,
        event: VoteProposed,
    },
    StandbyVoted {
        event: StandbyVoted,
    },
    AddToBlacklist {
        node: Address,
        entry: BlacklistEntry,
        event: TrackWritten,
    },
    RemoveFromBlacklist {
        node: Address,
        track: CompressedTrackProof,
        event: TrackDeleted,
    },
}

/// Parse a single compiled instruction into a RawInstruction.
///
/// A coded track's commitment is checked under `profile`, the network's
/// erasure code.
pub fn parse_raw_instruction(
    ix: &CompiledInstruction,
    account_keys: &[Address],
    profile: ErasureCode,
) -> Result<Option<RawInstruction>, ParseError> {
    // Get the program ID
    let program_id_index = ix.program_id_index as usize;
    if program_id_index >= account_keys.len() {
        return Ok(None);
    }

    let program_id: Address = account_keys[program_id_index];

    // Only process tapedrive program instructions
    if program_id != Address::from(TAPE_PROGRAM_ID) {
        return Ok(None);
    }

    // Already bytes: base64 hands the payload over as it stands.
    let ix_data = &ix.data;

    if ix_data.is_empty() {
        return Ok(None);
    }

    // Parse based on discriminator
    let discriminator = ix_data[0];
    let ix_type = TapeInstruction::try_from(discriminator).ok();

    let Some(ix_type) = ix_type else {
        return Ok(None);
    };

    // Helper to get account pubkey at index
    let get_account = |idx: usize| -> Result<Address, ParseError> {
        let account_idx =
            *ix.accounts.get(idx).ok_or(ParseError::MissingAccount("account"))? as usize;
        if account_idx >= account_keys.len() {
            return Err(ParseError::MissingAccount("account index out of bounds"));
        }
        Ok(account_keys[account_idx])
    };

    match ix_type {
        TapeInstruction::CreateEpoch => {
            let args = ix::CreateEpoch::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("create_epoch: {e:?}")))?;
            Ok(Some(RawInstruction::CreateEpoch { epoch: args.epoch }))
        }

        TapeInstruction::CommitEpoch => Ok(Some(RawInstruction::CommitEpoch)),

        TapeInstruction::AdvanceEpoch => Ok(Some(RawInstruction::AdvanceEpoch)),

        TapeInstruction::ProposeEviction => {
            let args = ix::ProposeEviction::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("propose_eviction: {e:?}")))?;
            // Account layout from build_propose_eviction_ix: [fee_payer, ...].
            let proposer = get_account(0)?;
            Ok(Some(RawInstruction::ProposeEviction { node: args.node, proposer }))
        }

        // Eviction votes are surfaced only so their events get consumed while
        // pairing events to instructions, where a landing vote also signals a
        // removal.
        TapeInstruction::VoteEviction => Ok(Some(RawInstruction::VoteEviction)),

        TapeInstruction::ProposeStandby => {
            let args = ix::ProposeStandby::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("propose_standby: {e:?}")))?;
            // Account layout from build_propose_standby_ix: [fee_payer, ...].
            let proposer = get_account(0)?;
            Ok(Some(RawInstruction::ProposeStandby {
                standby: args.standby,
                spool: args.spool,
                proposer,
            }))
        }

        // Standby votes are surfaced so their events get paired and drained,
        // emitting StandbyVoted when the vote crosses the group threshold.
        TapeInstruction::VoteStandby => Ok(Some(RawInstruction::VoteStandby)),

        TapeInstruction::StartNetwork => Ok(Some(RawInstruction::StartNetwork)),

        TapeInstruction::SyncSpool => {
            let args = ix::SyncSpool::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("sync_spool: {e:?}")))?;
            // Account layout from build_sync_spool_ix: [fee_payer, authority, system, epoch, group, node]
            let node = get_account(5)?;
            Ok(Some(RawInstruction::SyncSpool { node, spool: args.spool.0 }))
        }

        TapeInstruction::ProposeSnapshot => {
            let args = ix::ProposeSnapshot::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("propose_snapshot: {e:?}")))?;
            // Account layout from build_propose_snapshot_ix: [fee_payer, ...].
            let proposer = get_account(0)?;
            Ok(Some(RawInstruction::ProposeSnapshot { hash: args.hash, proposer }))
        }

        TapeInstruction::VoteSnapshot => {
            let args = ix::VoteSnapshot::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("vote_snapshot: {e:?}")))?;
            // Account layout from build_vote_snapshot_ix: [fee_payer, ...].
            let submitter = get_account(0)?;
            Ok(Some(RawInstruction::VoteSnapshot {
                hash: args.hash,
                group: args.group,
                submitter,
            }))
        }

        TapeInstruction::FinalizeSnapshot => {
            let args = ix::FinalizeSnapshot::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("finalize_snapshot: {e:?}")))?;
            Ok(Some(RawInstruction::FinalizeSnapshot { epoch: args.epoch }))
        }

        TapeInstruction::ProposeAssignment => {
            let args = ix::ProposeAssignment::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("propose_assignment: {e:?}")))?;
            // Account layout from build_propose_assignment_ix: [fee_payer, ...].
            let proposer = get_account(0)?;
            Ok(Some(RawInstruction::ProposeAssignment { hash: args.hash, proposer }))
        }

        TapeInstruction::VoteAssignment => {
            let args = ix::VoteAssignment::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("vote_assignment: {e:?}")))?;
            // Account layout from build_vote_assignment_ix: [fee_payer, ...].
            let submitter = get_account(0)?;
            Ok(Some(RawInstruction::VoteAssignment {
                hash: args.hash,
                group: args.group,
                submitter,
                root: args.root,
                settings: args.settings,
            }))
        }

        TapeInstruction::FinalizeGroup => {
            let args = ix::FinalizeGroup::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("finalize_group: {e:?}")))?;
            Ok(Some(RawInstruction::FinalizeGroup {
                epoch: args.epoch,
                group: args.payload.group(),
            }))
        }

        TapeInstruction::TrackWrite => {
            let authority = get_account(1)?;
            // The leaf's flags come from the TrackWritten event, which adds the tape's.
            let (_header, blob) = ix::parse_track_write(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(e.to_string()))?;
            let value = blob.data.to_owned();
            let meta = value
                .meta(profile)
                .ok_or(ParseError::Deserialization("invalid track commitment".to_string()))?;
            let (key_kind, key_hash) = get_key_hash(blob.key_input, meta.value_hash);
            let object = to_replay_object(blob.key_input);
            Ok(Some(RawInstruction::TrackWrite {
                authority,
                key_kind,
                key_hash,
                object,
                value,
            }))
        }

        TapeInstruction::DeleteTrack => {
            let owner = get_account(1)?;
            let args = ix::DeleteTrack::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(e.to_string()))?;
            let track = args.track.state.address();
            Ok(Some(RawInstruction::DeleteTrack { owner, track }))
        }

        TapeInstruction::ProposeBlock => {
            let (header, parents, tracks) = ix::parse_propose_block(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("propose_block: {e:?}")))?;
            Ok(Some(RawInstruction::ProposeBlock {
                header,
                parents,
                tracks,
            }))
        }

        TapeInstruction::ProposeInvalidation => {
            let args = ix::ProposeInvalidation::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("propose_invalidation: {e:?}")))?;
            let proposer = get_account(0)?;
            Ok(Some(RawInstruction::ProposeInvalidation {
                track_hash: args.track_hash,
                proposer,
            }))
        }

        TapeInstruction::VoteInvalidation => {
            let args = ix::VoteInvalidation::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("vote_invalidation: {e:?}")))?;
            let track = args.proof.state.address();
            Ok(Some(RawInstruction::VoteInvalidation { track }))
        }

        TapeInstruction::ReserveTape => {
            let owner = get_account(0)?;
            let tape = get_account(3)?;
            Ok(Some(RawInstruction::ReserveTape { owner, tape }))
        }

        TapeInstruction::ExtendTapeCapacity | TapeInstruction::ExtendTapeExpiry => {
            let payer = get_account(1)?;
            let tape = get_account(3)?;
            Ok(Some(RawInstruction::ExtendTape { payer, tape }))
        }

        TapeInstruction::SetTapeDelegate => {
            let args = ix::SetTapeDelegate::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_tape_delegate: {e:?}")))?;
            let tape = get_account(2)?;
            Ok(Some(RawInstruction::SetTapeDelegate {
                tape,
                delegate: args.delegate,
            }))
        }

        TapeInstruction::RevokeTapeDelegate => {
            let tape = get_account(2)?;
            Ok(Some(RawInstruction::SetTapeDelegate {
                tape,
                delegate: Address::default(),
            }))
        }

        TapeInstruction::CreatePermission => {
            let args = ix::CreatePermission::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("create_permission: {e:?}")))?;
            let signer = get_account(1)?;
            let tape = get_account(2)?;
            Ok(Some(RawInstruction::CreatePermission {
                signer,
                tape,
                reader: args.reader,
                key_hash: args.key_hash,
                expiry: args.expiry,
            }))
        }

        TapeInstruction::ClosePermission => {
            let signer = get_account(1)?;
            let tape = get_account(2)?;
            let permission = get_account(3)?;
            Ok(Some(RawInstruction::ClosePermission {
                signer,
                tape,
                permission,
            }))
        }

        TapeInstruction::RotateTapeKey => {
            let signer = get_account(1)?;
            let tape = get_account(2)?;
            Ok(Some(RawInstruction::RotateTapeKey { signer, tape }))
        }

        TapeInstruction::CloseTape => {
            let authority = get_account(1)?;
            let tape = get_account(2)?;
            Ok(Some(RawInstruction::CloseTape { authority, tape }))
        }

        TapeInstruction::RewindTape => {
            let authority = get_account(1)?;
            let tape = get_account(2)?;
            Ok(Some(RawInstruction::RewindTape { authority, tape }))
        }

        TapeInstruction::RenewTape => {
            let authority = get_account(1)?;
            let tape = get_account(3)?;
            Ok(Some(RawInstruction::RenewTape { authority, tape }))
        }

        TapeInstruction::RegisterNode => {
            let args = ix::RegisterNode::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("register_node: {e:?}")))?;
            // The node account address rides the paired NodeRegistered event.
            let authority = get_account(1)?;
            Ok(Some(RawInstruction::RegisterNode {
                authority,
                name: args.name,
                network_address: args.network_address,
                network_tls: args.network_tls,
                vote_authority: args.vote_authority,
                preferences: args.preferences,
            }))
        }

        TapeInstruction::SetName => {
            let args = ix::SetName::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_name: {e:?}")))?;
            Ok(Some(RawInstruction::SetName {
                node: get_account(2)?,
                name: args.name,
            }))
        }

        TapeInstruction::SetNetworkAddress => {
            let args = ix::SetNetworkAddress::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_network_address: {e:?}")))?;
            Ok(Some(RawInstruction::SetNetworkAddress {
                node: get_account(2)?,
                network_address: args.network_address,
            }))
        }

        TapeInstruction::SetNetworkTls => {
            let args = ix::SetNetworkTls::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_network_tls: {e:?}")))?;
            Ok(Some(RawInstruction::SetNetworkTls {
                node: get_account(2)?,
                network_tls: args.network_tls,
            }))
        }

        TapeInstruction::SetVoteAuthority => {
            let args = ix::SetVoteAuthority::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_vote_authority: {e:?}")))?;
            Ok(Some(RawInstruction::SetVoteAuthority {
                node: get_account(2)?,
                vote_authority: args.vote_authority,
            }))
        }

        TapeInstruction::SetAuthority => {
            let _args = ix::SetAuthority::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_authority: {e:?}")))?;
            Ok(Some(RawInstruction::SetAuthority {
                authority: get_account(2)?,
                node: get_account(3)?,
            }))
        }

        TapeInstruction::SetCommissionRate => {
            let args = ix::SetCommissionRate::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_commission_rate: {e:?}")))?;
            Ok(Some(RawInstruction::SetCommissionRate {
                node: get_account(2)?,
                commission_rate: args.commission_rate,
            }))
        }

        TapeInstruction::SetStoragePrice => {
            let args = ix::SetStoragePrice::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_storage_price: {e:?}")))?;
            Ok(Some(RawInstruction::SetPreference {
                node: get_account(2)?,
                preference: NodePreferenceChange::StoragePrice(args.price),
            }))
        }

        TapeInstruction::SetBurnFeeBps => {
            let args = ix::SetBurnFeeBps::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_burn_fee_bps: {e:?}")))?;
            Ok(Some(RawInstruction::SetPreference {
                node: get_account(2)?,
                preference: NodePreferenceChange::BurnFeeBps(args.burn_fee_bps),
            }))
        }

        TapeInstruction::SetSubsidyDecayBps => {
            let args = ix::SetSubsidyDecayBps::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_subsidy_decay_bps: {e:?}")))?;
            Ok(Some(RawInstruction::SetPreference {
                node: get_account(2)?,
                preference: NodePreferenceChange::SubsidyDecayBps(args.subsidy_decay_bps),
            }))
        }

        TapeInstruction::SetNetworkCapacity => {
            let args = ix::SetNetworkCapacity::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_network_capacity: {e:?}")))?;
            Ok(Some(RawInstruction::SetPreference {
                node: get_account(2)?,
                preference: NodePreferenceChange::NetworkCapacity(args.capacity),
            }))
        }

        TapeInstruction::SetAccessThreshold => {
            let args = ix::SetAccessThreshold::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_access_threshold: {e:?}")))?;
            Ok(Some(RawInstruction::SetPreference {
                node: get_account(2)?,
                preference: NodePreferenceChange::AccessThreshold(args.access_threshold),
            }))
        }

        TapeInstruction::SetCommitteeSize => {
            let args = ix::SetCommitteeSize::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_committee_size: {e:?}")))?;
            Ok(Some(RawInstruction::SetPreference {
                node: get_account(2)?,
                preference: NodePreferenceChange::CommitteeSize(args.committee_size),
            }))
        }

        TapeInstruction::SetSpoolGroups => {
            let args = ix::SetSpoolGroups::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_spool_groups: {e:?}")))?;
            Ok(Some(RawInstruction::SetPreference {
                node: get_account(2)?,
                preference: NodePreferenceChange::SpoolGroups(args.spool_groups),
            }))
        }

        TapeInstruction::SetEpochDuration => {
            let args = ix::SetEpochDuration::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_epoch_duration: {e:?}")))?;
            Ok(Some(RawInstruction::SetPreference {
                node: get_account(2)?,
                preference: NodePreferenceChange::EpochDuration(args.epoch_duration),
            }))
        }

        TapeInstruction::SetSpoolSize => {
            let args = ix::SetSpoolSize::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("set_spool_size: {e:?}")))?;
            Ok(Some(RawInstruction::SetPreference {
                node: get_account(2)?,
                preference: NodePreferenceChange::SpoolSize(args.spool_size),
            }))
        }

        TapeInstruction::SetMaxReservationEpochs => {
            let args = ix::SetMaxReservationEpochs::try_from_bytes(&ix_data[1..]).map_err(|e| {
                ParseError::Deserialization(format!("set_max_reservation_epochs: {e:?}"))
            })?;
            Ok(Some(RawInstruction::SetPreference {
                node: get_account(2)?,
                preference: NodePreferenceChange::MaxReservationEpochs(
                    args.max_reservation_epochs,
                ),
            }))
        }

        TapeInstruction::SetChallengeCadence => {
            let args = ix::SetChallengeCadence::try_from_bytes(&ix_data[1..]).map_err(|e| {
                ParseError::Deserialization(format!("set_challenge_cadence: {e:?}"))
            })?;
            Ok(Some(RawInstruction::SetPreference {
                node: get_account(2)?,
                preference: NodePreferenceChange::ChallengeCadence(args.challenge_cadence),
            }))
        }

        TapeInstruction::SetLeaderWindowSlots => {
            let args = ix::SetLeaderWindowSlots::try_from_bytes(&ix_data[1..]).map_err(|e| {
                ParseError::Deserialization(format!("set_leader_window_slots: {e:?}"))
            })?;
            Ok(Some(RawInstruction::SetPreference {
                node: get_account(2)?,
                preference: NodePreferenceChange::LeaderWindowSlots(args.leader_window_slots),
            }))
        }

        TapeInstruction::JoinCommittee => {
            let node = get_account(5)?;
            Ok(Some(RawInstruction::JoinCommittee { node }))
        }

        TapeInstruction::StageGenesisNode => {
            let node = get_account(4)?;
            Ok(Some(RawInstruction::JoinCommittee { node }))
        }

        TapeInstruction::AddToBlacklist => {
            let args = ix::AddToBlacklist::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("add_to_blacklist: {e:?}")))?;
            let node = get_account(2)?;
            Ok(Some(RawInstruction::AddToBlacklist {
                node,
                entry: args.entry,
            }))
        }

        TapeInstruction::RemoveFromBlacklist => {
            let args = ix::RemoveFromBlacklist::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("remove_from_blacklist: {e:?}")))?;
            let node = get_account(2)?;
            Ok(Some(RawInstruction::RemoveFromBlacklist {
                node,
                track: args.track,
            }))
        }

        TapeInstruction::AdvancePool => {
            if !ix_data[1..].is_empty() {
                return Err(ParseError::Deserialization(
                    "advance_pool: unexpected instruction data".into(),
                ));
            }
            // Account layout from build_advance_pool_ix:
            // [fee_payer, system, archive, prev_epoch, pool, history, slot_hashes]
            let node = get_account(4)?;
            Ok(Some(RawInstruction::AdvancePool { node }))
        }

        TapeInstruction::StakeWithPool => {
            let args = ix::StakeWithPool::try_from_bytes(&ix_data[1..])
                .map_err(|e| ParseError::Deserialization(format!("stake_with_pool: {e:?}")))?;
            Ok(Some(RawInstruction::StakeWithPool {
                authority: get_account(1)?,
                pool: get_account(4)?,
                stake: get_account(5)?,
                amount: args.amount,
            }))
        }

        TapeInstruction::RequestStakeUnlock => Ok(Some(RawInstruction::RequestStakeUnlock {
            authority: get_account(1)?,
            stake: get_account(2)?,
            pool: get_account(4)?,
        })),

        TapeInstruction::UnstakeFromPool => Ok(Some(RawInstruction::UnstakeFromPool {
            authority: get_account(1)?,
            stake: get_account(5)?,
            pool: get_account(8)?,
        })),

        TapeInstruction::ClaimCommission => Ok(Some(RawInstruction::ClaimCommission {
            authority: get_account(1)?,
            node: get_account(5)?,
        })),

        TapeInstruction::Unknown
        | TapeInstruction::CreateSystem
        | TapeInstruction::CreateArchive
        | TapeInstruction::SplitPoolStake
        | TapeInstruction::MergePoolStake
        | TapeInstruction::RegisterReader
        | TapeInstruction::CloseReader
        // The block walk hands an event to the instruction that emitted it.
        | TapeInstruction::Event => Ok(None),
    }
}

// Only a named write carries a content type and a logical size.
fn to_replay_object(key_input: KeyInputSlice<'_>) -> Option<ReplayTrackObject> {
    let KeyInputSlice::Name(object) = key_input else {
        return None;
    };

    Some(ReplayTrackObject {
        name: object.name.to_vec(),
        content_type: object.content_type,
        logical_size: object.logical_size,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytemuck::Zeroable;
    use crate::merge::merge;
    use solana_instruction::Instruction;
    use tape_api::instruction::{
        build_add_to_blacklist_ix, build_advance_pool_ix, build_claim_commission_ix,
        build_close_permission_ix, build_close_tape_ix, build_create_permission_ix,
        build_delete_track_ix,
        build_extend_tape_capacity_ix, build_extend_tape_expiry_ix, build_finalize_group_ix,
        build_join_committee_ix, build_propose_assignment_ix, build_propose_block_ix,
        build_propose_eviction_ix, build_propose_invalidation_ix, build_propose_snapshot_ix,
        build_propose_standby_ix, build_register_node_ix, build_remove_from_blacklist_ix,
        build_renew_tape_ix, build_request_stake_unlock_ix, build_reserve_tape_ix,
        build_revoke_tape_delegate_ix, build_rewind_tape_ix, build_rotate_tape_key_ix,
        build_set_authority_ix, build_set_commission_ix, build_set_epoch_duration_ix,
        build_set_name_ix, build_set_network_address_ix, build_set_network_tls_ix,
        build_set_tape_delegate_ix, build_set_vote_authority_ix, build_stage_genesis_node_ix,
        build_stake_with_pool_ix, build_sync_spool_ix, build_track_write_ix,
        build_unstake_from_pool_ix, build_vote_assignment_ix, build_vote_snapshot_ix,
    };
    use tape_api::program::tapedrive::{permission_pda, stake_pda, tape_pda};
    use tape_core::staking::PoolRate;
    use tape_core::tape::TapeFlags;
    use tape_core::types::SpoolIndex;
    use tape_core::system::{
        AssignmentGroupPayload, NodeKind, NodePreferences, VoteKind, ASSIGNMENT_TREE_HEIGHT,
    };
    use tape_core::track::data::{BlobInfo, KeyInput, TrackObjectInfo};
    use tape_core::track::types::TrackFlags;
    use tape_core::types::network::NetworkAddress;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_core::types::BasisPoints;
    use tape_api::program::tapedrive::ID as TAPE_PROGRAM_ID;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::erasure::MAX_GROUP_SIZE;
    use tape_core::spooler::GroupIndex;
    use tape_core::types::{ContentType, EpochNumber, SpoolBitmap, StorageUnits};
    use tape_crypto::address::Address;
    use tape_crypto::hash::hash;
    use tape_crypto::Hash;

    const PAYLOAD: &[u8] = b"payload";

    fn compiled_instruction(
        instruction: &Instruction,
    ) -> (CompiledInstruction, Vec<Address>) {
        let mut account_keys = vec![Address::from(TAPE_PROGRAM_ID)];
        let accounts = instruction
            .accounts
            .iter()
            .map(|meta| {
                account_keys.push(Address::from(meta.pubkey.to_bytes()));
                (account_keys.len() - 1) as u8
            })
            .collect();
        (
            CompiledInstruction {
                program_id_index: 0,
                accounts,
                data: instruction.data.clone(),
                stack_height: None,
            },
            account_keys,
        )
    }

    fn parse_write(key_input: KeyInput) -> RawInstruction {
        let blob = BlobInfo {
            key_input,
            data: BlobData::Inline(PAYLOAD.to_vec()),
        };
        let write_ix = build_track_write_ix(
            Address::new_unique(),
            Address::new_unique(),
            Address::new_unique(),
            blob,
            TrackFlags::NONE,
        )
        .expect("track write instruction");
        let (ix, keys) = compiled_instruction(&write_ix);

        parse_raw_instruction(&ix, &keys, TAPENET_PROFILE)
            .expect("parse")
            .expect("a track write")
    }

    // a write parses to the `key_kind` and `key_hash` the program gives its leaf, and only a name carries an object
    #[test]
    fn write_key_kinds() {
        let name = b"photos/cat.jpg";
        let given = Hash::new_unique();
        let object = TrackObjectInfo {
            name: name.to_vec(),
            content_type: ContentType::ImageJpeg,
            logical_size: StorageUnits::from_bytes(PAYLOAD.len() as u64),
        };
        let cases = [
            (KeyInput::Name(object), KeyKind::Name, hash(name)),
            (KeyInput::Value(None), KeyKind::Value, hash(PAYLOAD)),
            (KeyInput::Value(Some(given)), KeyKind::Value, given),
            (KeyInput::Chunk(given), KeyKind::Chunk, given),
            (KeyInput::Share(given), KeyKind::Share, given),
        ];

        for (key_input, expected_kind, expected_hash) in cases {
            let is_named = matches!(key_input, KeyInput::Name(_));

            let parsed = parse_write(key_input);
            let RawInstruction::TrackWrite { key_kind, key_hash, object, .. } = parsed else {
                panic!("expected RawInstruction::TrackWrite");
            };

            assert_eq!(key_kind, expected_kind);
            assert_eq!(key_hash, expected_hash);
            assert_eq!(object.is_some(), is_named);
        }
    }

    // registration parse keys the node PDA and carries the ix metadata
    #[test]
    fn parses_register_node() {
        let authority = Address::new_unique();
        let network_address = NetworkAddress::new_ipv4([10, 0, 0, 1], 4433);
        let network_tls = NetworkTlsPubkey::new([7u8; 32]);
        let vote_authority = Address::new_unique();
        let (ix, keys) = compiled_instruction(&build_register_node_ix(
            Address::new_unique(),
            authority,
            NodeKind::Storage,
            [3u8; 32],
            BasisPoints(100),
            network_address,
            network_tls,
            vote_authority,
            NodePreferences::zeroed(),
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::RegisterNode {
                authority: parsed_authority,
                name,
                network_address: parsed_address,
                network_tls: parsed_tls,
                vote_authority: parsed_vote_authority,
                ..
            }) => {
                assert_eq!(parsed_authority, authority);
                assert_eq!(name, [3u8; 32]);
                assert_eq!(parsed_address, network_address);
                assert_eq!(parsed_tls, network_tls);
                assert_eq!(parsed_vote_authority, vote_authority);
            }
            other => panic!("expected RawInstruction::RegisterNode, got {other:?}"),
        }
    }

    // each metadata setter parses into its node-plus-value variant
    #[test]
    fn parses_metadata_setters() {
        let authority = Address::new_unique();
        let node = Address::new_unique();

        let (ix, keys) = compiled_instruction(&build_set_name_ix(
            Address::new_unique(),
            authority,
            node,
            "renamed",
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::SetName { node: parsed, name }) => {
                assert_eq!(parsed, node);
                assert_eq!(&name[..7], b"renamed");
            }
            other => panic!("expected RawInstruction::SetName, got {other:?}"),
        }

        let network_address = NetworkAddress::new_ipv4([10, 0, 0, 2], 8443);
        let (ix, keys) = compiled_instruction(&build_set_network_address_ix(
            Address::new_unique(),
            authority,
            node,
            network_address,
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::SetNetworkAddress { node: parsed, network_address: value }) => {
                assert_eq!(parsed, node);
                assert_eq!(value, network_address);
            }
            other => panic!("expected RawInstruction::SetNetworkAddress, got {other:?}"),
        }

        let network_tls = NetworkTlsPubkey::new([5u8; 32]);
        let (ix, keys) = compiled_instruction(&build_set_network_tls_ix(
            Address::new_unique(),
            authority,
            node,
            network_tls,
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::SetNetworkTls { node: parsed, network_tls: value }) => {
                assert_eq!(parsed, node);
                assert_eq!(value, network_tls);
            }
            other => panic!("expected RawInstruction::SetNetworkTls, got {other:?}"),
        }

        let vote_authority = Address::new_unique();
        let (ix, keys) = compiled_instruction(&build_set_vote_authority_ix(
            Address::new_unique(),
            authority,
            node,
            vote_authority,
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::SetVoteAuthority {
                node: parsed,
                vote_authority: value,
            }) => {
                assert_eq!(parsed, node);
                assert_eq!(value, vote_authority);
            }
            other => panic!("expected RawInstruction::SetVoteAuthority, got {other:?}"),
        }

        let new_authority = Address::new_unique();
        let (ix, keys) = compiled_instruction(&build_set_authority_ix(
            Address::new_unique(),
            authority,
            node,
            new_authority,
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::SetAuthority {
                node: parsed,
                authority: value,
            }) => {
                assert_eq!(parsed, node);
                assert_eq!(value, new_authority);
            }
            other => panic!("expected RawInstruction::SetAuthority, got {other:?}"),
        }

        let (ix, keys) = compiled_instruction(&build_set_commission_ix(
            Address::new_unique(),
            authority,
            node,
            BasisPoints::new(750),
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::SetCommissionRate {
                node: parsed,
                commission_rate,
            }) => {
                assert_eq!(parsed, node);
                assert_eq!(commission_rate, BasisPoints::new(750));
            }
            other => panic!("expected RawInstruction::SetCommissionRate, got {other:?}"),
        }

        let (ix, keys) = compiled_instruction(&build_set_epoch_duration_ix(
            Address::new_unique(),
            authority,
            node,
            tape_core::types::EpochDuration(180),
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::SetPreference {
                node: parsed,
                preference: NodePreferenceChange::EpochDuration(dur),
            }) => {
                assert_eq!(parsed, node);
                assert_eq!(dur, tape_core::types::EpochDuration(180));
            }
            other => panic!("expected RawInstruction::SetPreference, got {other:?}"),
        }
    }

    #[test]
    fn parses_propose_block_and_invalidation() {
        use tape_core::types::SpoolMask;

        let parents = vec![Hash::from([0x11; 32])];
        let tracks = vec![BlockTrackEntry::new(
            Address::new_unique(),
            SpoolMask::first_n(14),
        )];
        let header = ix::ProposeBlockHeader {
            epoch: EpochNumber(7),
            group: GroupIndex(2),
            turn: 11,
            receipts_root: Hash::from([0xAA; 32]),
            parent_count: parents.len() as u64,
            track_count: tracks.len() as u64,
        };
        let (ix, keys) = compiled_instruction(
            &build_propose_block_ix(
                Address::new_unique(),
                EpochNumber(7),
                header,
                &parents,
                &tracks,
            )
            .expect("propose block ix"),
        );
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::ProposeBlock {
                header: parsed_header,
                parents: parsed_parents,
                tracks: parsed_tracks,
            }) => {
                assert_eq!(parsed_header, header);
                assert_eq!(parsed_parents, parents);
                assert_eq!(parsed_tracks, tracks);
            }
            other => panic!("expected RawInstruction::ProposeBlock, got {other:?}"),
        }

        let track_hash = Hash::from([0xAB; 32]);
        let proposer = Address::new_unique();
        let (ix, keys) = compiled_instruction(&build_propose_invalidation_ix(
            proposer,
            EpochNumber(7),
            track_hash,
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::ProposeInvalidation {
                track_hash: parsed_hash,
                proposer: parsed_proposer,
            }) => {
                assert_eq!(parsed_hash, track_hash);
                assert_eq!(parsed_proposer, proposer);
            }
            other => panic!("expected RawInstruction::ProposeInvalidation, got {other:?}"),
        }
    }

    #[test]
    fn parses_vote_snapshot() {
        let (ix, keys) = compiled_instruction(&build_vote_snapshot_ix(
            Address::new_unique(),
            Address::new_unique(),
            EpochNumber(7),
            Hash::from([0x55; 32]),
            GroupIndex(3),
            2,
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::VoteSnapshot { hash, group, .. }) => {
                assert_eq!(hash, Hash::from([0x55; 32]));
                assert_eq!(group, GroupIndex(3));
            }
            other => panic!("expected RawInstruction::VoteSnapshot, got {other:?}"),
        }
    }

    // a join, a genesis stage and a pool advance each parse their Node account
    #[test]
    fn parses_node_accounts() {
        let node = Address::new_unique();

        let (ix, keys) = compiled_instruction(&build_join_committee_ix(
            Address::new_unique(),
            Address::new_unique(),
            node,
            EpochNumber(7),
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::JoinCommittee { node: parsed }) => assert_eq!(parsed, node),
            other => panic!("expected RawInstruction::JoinCommittee, got {other:?}"),
        }

        let (ix, keys) = compiled_instruction(&build_stage_genesis_node_ix(
            Address::new_unique(),
            Address::new_unique(),
            node,
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::JoinCommittee { node: parsed }) => assert_eq!(parsed, node),
            other => panic!("expected RawInstruction::JoinCommittee, got {other:?}"),
        }

        let (ix, keys) = compiled_instruction(&build_advance_pool_ix(
            Address::new_unique(),
            node,
            EpochNumber(7),
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::AdvancePool { node: parsed }) => assert_eq!(parsed, node),
            other => panic!("expected RawInstruction::AdvancePool, got {other:?}"),
        }
    }

    fn parse_built(instruction: &Instruction) -> RawInstruction {
        let (ix, keys) = compiled_instruction(instruction);

        parse_raw_instruction(&ix, &keys, TAPENET_PROFILE)
            .expect("parse")
            .expect("a parsed instruction")
    }

    // a tape instruction's accounts sit where the builders put them, ahead of the event accounts
    #[test]
    fn tape_positions() {
        let fee_payer = Address::new_unique();
        let authority = Address::new_unique();
        let tape = Address::new_unique();
        let delegate = Address::new_unique();
        let units = StorageUnits::mb(1);
        let expiry = EpochNumber(9);

        let reserve = build_reserve_tape_ix(fee_payer, authority, units, expiry, TapeFlags::NONE);
        let RawInstruction::ReserveTape { owner, tape: reserved } = parse_built(&reserve) else {
            panic!("expected ReserveTape");
        };
        assert_eq!(owner, fee_payer);
        assert_eq!(reserved, tape_pda(authority).0);

        let extends = [
            build_extend_tape_capacity_ix(fee_payer, authority, tape, units),
            build_extend_tape_expiry_ix(fee_payer, authority, tape, expiry),
        ];
        for extend in &extends {
            let RawInstruction::ExtendTape { payer, tape: extended } = parse_built(extend) else {
                panic!("expected ExtendTape");
            };
            assert_eq!(payer, authority);
            assert_eq!(extended, tape);
        }

        let set = build_set_tape_delegate_ix(fee_payer, authority, tape, delegate);
        let revoke = build_revoke_tape_delegate_ix(fee_payer, authority, tape);
        for (delegation, expected) in [(set, delegate), (revoke, Address::default())] {
            let RawInstruction::SetTapeDelegate { tape: delegated, delegate } =
                parse_built(&delegation)
            else {
                panic!("expected SetTapeDelegate");
            };
            assert_eq!(delegated, tape);
            assert_eq!(delegate, expected);
        }

        let reader = Address::new_unique();
        let key_hash = Hash::new_unique();
        let permission_expiry = 1_900_000_000;
        let create_permission = build_create_permission_ix(
            fee_payer,
            authority,
            tape,
            reader,
            key_hash,
            permission_expiry,
        );
        let RawInstruction::CreatePermission {
            signer: permission_signer,
            tape: permission_tape,
            reader: permission_reader,
            key_hash: permission_key_hash,
            expiry: parsed_expiry,
        } = parse_built(&create_permission)
        else {
            panic!("expected CreatePermission");
        };
        assert_eq!(permission_signer, authority);
        assert_eq!(permission_tape, tape);
        assert_eq!(permission_reader, reader);
        assert_eq!(permission_key_hash, key_hash);
        assert_eq!(parsed_expiry, permission_expiry);

        let (permission_addr, _) = permission_pda(tape, reader, key_hash);
        let close_permission = build_close_permission_ix(
            fee_payer,
            authority,
            tape,
            permission_addr,
            fee_payer,
        );
        let RawInstruction::ClosePermission {
            signer: close_signer,
            tape: closed_tape,
            permission: parsed_permission,
        } = parse_built(&close_permission)
        else {
            panic!("expected ClosePermission");
        };
        assert_eq!(close_signer, authority);
        assert_eq!(closed_tape, tape);
        assert_eq!(parsed_permission, permission_addr);

        let rotate = build_rotate_tape_key_ix(fee_payer, authority, tape, 0);
        let RawInstruction::RotateTapeKey {
            signer: rotate_signer,
            tape: rotated_tape,
        } = parse_built(&rotate)
        else {
            panic!("expected RotateTapeKey");
        };
        assert_eq!(rotate_signer, authority);
        assert_eq!(rotated_tape, tape);

        let close = parse_built(&build_close_tape_ix(fee_payer, authority, tape));
        let rewind = parse_built(&build_rewind_tape_ix(fee_payer, authority, tape));
        let renew = parse_built(&build_renew_tape_ix(fee_payer, authority, tape, units, expiry));
        for removal in [close, rewind, renew] {
            let (by, removed) = match removal {
                RawInstruction::CloseTape { authority, tape }
                | RawInstruction::RewindTape { authority, tape }
                | RawInstruction::RenewTape { authority, tape } => (authority, tape),
                other => panic!("expected a close, a rewind or a renew, got {other:?}"),
            };
            assert_eq!(by, authority);
            assert_eq!(removed, tape);
        }
    }

    // track, blacklist and sync accounts sit where the builders put them
    #[test]
    fn track_and_node_positions() {
        let fee_payer = Address::new_unique();
        let authority = Address::new_unique();
        let node = Address::new_unique();
        let track = CompressedTrackProof::zeroed();
        let blob = BlobInfo {
            key_input: KeyInput::Value(None),
            data: BlobData::Inline(PAYLOAD.to_vec()),
        };

        let write = build_track_write_ix(
            fee_payer,
            authority,
            Address::new_unique(),
            blob,
            TrackFlags::NONE,
        )
        .expect("track write instruction");
        let RawInstruction::TrackWrite { authority: writer, .. } = parse_built(&write) else {
            panic!("expected TrackWrite");
        };
        assert_eq!(writer, authority);

        let delete = build_delete_track_ix(fee_payer, authority, track);
        let RawInstruction::DeleteTrack { owner, .. } = parse_built(&delete) else {
            panic!("expected DeleteTrack");
        };
        assert_eq!(owner, authority);

        let entry = BlacklistEntry::track(Address::new_unique());
        let add = build_add_to_blacklist_ix(fee_payer, authority, node, entry);
        let RawInstruction::AddToBlacklist { node: listed, .. } = parse_built(&add) else {
            panic!("expected AddToBlacklist");
        };
        assert_eq!(listed, node);

        let remove = build_remove_from_blacklist_ix(fee_payer, authority, node, track);
        let RawInstruction::RemoveFromBlacklist { node: unlisted, .. } = parse_built(&remove) else {
            panic!("expected RemoveFromBlacklist");
        };
        assert_eq!(unlisted, node);

        let sync = build_sync_spool_ix(
            fee_payer,
            authority,
            node,
            EpochNumber(7),
            GroupIndex(1),
            SpoolIndex(3),
        );
        let RawInstruction::SyncSpool { node: synced, spool } = parse_built(&sync) else {
            panic!("expected SyncSpool");
        };
        assert_eq!(synced, node);
        assert_eq!(spool, 3);

        let claim = build_claim_commission_ix(fee_payer, authority, node);
        let RawInstruction::ClaimCommission { authority: claimer, node: claimed } =
            parse_built(&claim)
        else {
            panic!("expected ClaimCommission");
        };
        assert_eq!(claimer, authority);
        assert_eq!(claimed, node);
    }

    // stake accounts sit where the builders put them
    #[test]
    fn stake_positions() {
        let fee_payer = Address::new_unique();
        let authority = Address::new_unique();
        let pool = Address::new_unique();
        let rate = PoolRate::zeroed();
        let instructions = [
            build_stake_with_pool_ix(fee_payer, authority, pool, TAPE(5)),
            build_request_stake_unlock_ix(fee_payer, authority, pool, rate),
            build_unstake_from_pool_ix(fee_payer, authority, pool, rate),
        ];

        for instruction in &instructions {
            let (staker, staked_pool, stake) = match parse_built(instruction) {
                RawInstruction::StakeWithPool { authority, pool, stake, .. }
                | RawInstruction::RequestStakeUnlock { authority, pool, stake }
                | RawInstruction::UnstakeFromPool { authority, pool, stake } => {
                    (authority, pool, stake)
                }
                other => panic!("expected a stake instruction, got {other:?}"),
            };
            assert_eq!(staker, authority);
            assert_eq!(staked_pool, pool);
            assert_eq!(stake, stake_pda(authority).0);
        }
    }

    // a proposal's fee payer parses as its proposer
    #[test]
    fn proposer_positions() {
        let fee_payer = Address::new_unique();
        let epoch = EpochNumber(7);
        let hash = Hash::from([0x55; 32]);
        let instructions = [
            build_propose_snapshot_ix(fee_payer, epoch, hash),
            build_propose_assignment_ix(fee_payer, epoch, hash),
            build_propose_eviction_ix(fee_payer, epoch, Address::new_unique()),
            build_propose_standby_ix(fee_payer, epoch, Address::new_unique(), SpoolIndex(3)),
        ];

        for instruction in &instructions {
            let proposer = match parse_built(instruction) {
                RawInstruction::ProposeSnapshot { proposer, .. }
                | RawInstruction::ProposeAssignment { proposer, .. }
                | RawInstruction::ProposeEviction { proposer, .. }
                | RawInstruction::ProposeStandby { proposer, .. } => proposer,
                other => panic!("expected a proposal, got {other:?}"),
            };
            assert_eq!(proposer, fee_payer);
        }
    }

    // the vote hash, the root and the settings parse from the vote's data
    #[test]
    fn parses_vote_assignment() {
        let root = Hash::from([0x77; 32]);
        let settings = NodePreferences { spool_groups: 4, ..NodePreferences::zeroed() };
        let (ix, keys) = compiled_instruction(&build_vote_assignment_ix(
            Address::new_unique(),
            Address::new_unique(),
            EpochNumber(7),
            Hash::from([0x66; 32]),
            GroupIndex(3),
            2,
            root,
            settings,
        ));
        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::VoteAssignment {
                hash,
                group,
                root: parsed_root,
                settings: parsed_settings,
                ..
            }) => {
                assert_eq!(hash, Hash::from([0x66; 32]));
                assert_eq!(group, GroupIndex(3));
                assert_eq!(parsed_root, root);
                assert_eq!(parsed_settings, settings);
            }
            other => panic!("expected RawInstruction::VoteAssignment, got {other:?}"),
        }
    }

    #[test]
    fn parses_finalize_group() {
        let group = GroupIndex(3);
        let payload = AssignmentGroupPayload::new(
            group,
            [Address::new_unique(); MAX_GROUP_SIZE],
            StorageUnits::mb(100),
            [StorageUnits::zero(); MAX_GROUP_SIZE],
        );
        let proof = [Hash::zeroed(); ASSIGNMENT_TREE_HEIGHT];
        let (ix, keys) = compiled_instruction(&build_finalize_group_ix(
            Address::new_unique(),
            EpochNumber(8),
            payload,
            proof,
            TAPENET_PROFILE,
        ));

        match parse_raw_instruction(&ix, &keys, TAPENET_PROFILE).unwrap() {
            Some(RawInstruction::FinalizeGroup { epoch, group: parsed_group }) => {
                assert_eq!(epoch, EpochNumber(8));
                assert_eq!(parsed_group, group);
            }
            other => panic!("expected RawInstruction::FinalizeGroup, got {other:?}"),
        }
    }

    #[test]
    fn parses_snapshot_events() {
        let voted = VoteRecorded {
            kind: VoteKind::Snapshot as u64,
            vote: Address::new_unique(),
            voting_epoch: EpochNumber(8),
            target_epoch: EpochNumber(7),
            hash: Hash::from([0x55; 32]),
            group: GroupIndex(4),
            signer_count: 14,
            signed_groups: 1,
            total_groups: 5,
            bitmap: SpoolBitmap::from_indices(&[0, 1, 2]),
        };

        let instructions = vec![EmittedInstruction {
            instruction: RawInstruction::VoteSnapshot {
                hash: Hash::from([0x55; 32]),
                group: GroupIndex(4),
                submitter: Address::new_unique(),
            },
            events: vec![TapedriveEvent::VoteRecorded(voted)],
        }];

        let merged = merge(instructions).expect("merge snapshot instructions");

        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::VoteSnapshot { group, event, .. } => {
                assert_eq!(*group, GroupIndex(4));
                assert_eq!(event.target_epoch, voted.target_epoch);
                assert_eq!(event.group, voted.group);
            }
            other => panic!("expected VoteSnapshot, got {other:?}"),
        }
    }
}

