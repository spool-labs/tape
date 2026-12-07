use tape_api::event::VoteRecorded;
use tape_api::program::prelude::*;

/// Result of recording one member's vote in a group's `Vote` tracker.
#[derive(Clone, Copy, Debug)]
pub struct VoteOutcome {
    /// True iff this member's vote just pushed `group` across `member_threshold`
    /// and flipped `group`'s bit on the parent `Proposal` PDA.
    pub group_crossed: bool,
    /// Number of members in `group` that have voted so far.
    pub signer_count: u64,
    /// Number of groups recorded on the parent `Proposal` PDA after this vote.
    pub signed_groups: u64,
    /// Current `Vote.members` bitmap after this vote.
    pub members: SpoolBitmap,
}

impl VoteOutcome {
    /// Emit `VoteRecorded` when `group_crossed` is true.
    #[allow(clippy::too_many_arguments)]
    pub fn emit_if_crossed<'info>(
        &self,
        kind: VoteKind,
        proposal: Address,
        voting_epoch: EpochNumber,
        target_epoch: EpochNumber,
        hash: Hash,
        group: GroupIndex,
        total_groups: u64,
        event_info: &AccountInfo<'info>,
        program_info: &AccountInfo<'info>,
    ) -> ProgramResult {
        if !self.group_crossed {
            return Ok(());
        }

        VoteRecorded {
            kind: kind as u64,
            vote: proposal,
            voting_epoch,
            target_epoch,
            hash,
            group,
            signer_count: self.signer_count,
            signed_groups: self.signed_groups,
            total_groups,
            bitmap: self.members,
        }
        .emit(event_info, program_info)
    }
}

/// Verify that `signer_info` signed the transaction and matches the
/// `vote_authority` of `group.spools[spool_index]`.
pub fn verify_spool_signer(
    signer_info: &AccountInfo<'_>,
    system: &System,
    group: &Group,
    spool_index: u64,
) -> Result<usize, ProgramError> {
    signer_info.is_signer()?;

    let width = usize::from(system.code()?.n());
    let idx = usize::try_from(spool_index).map_err(|_| TapeError::BadMember)?;
    if idx >= width {
        return Err(TapeError::BadMember.into());
    }

    let spool = group.spools.get(idx).ok_or(TapeError::BadMember)?;
    if spool.vote_authority != (*signer_info.key).into() {
        return Err(TapeError::BadMember.into());
    }

    Ok(idx)
}

/// Record `spool_idx`'s vote in `Vote(proposal, group)` (lazily creating the
/// PDA on the group's first vote), and flip `proposal_bit_index` on the parent
/// `Proposal` PDA if `Vote.members.count_ones()` just crossed `member_threshold`.
#[allow(clippy::too_many_arguments)]
pub fn record_vote<'info>(
    fee_payer_info: &AccountInfo<'info>,
    system_program_info: &AccountInfo<'info>,
    proposal_info: &AccountInfo<'info>,
    vote_info: &AccountInfo<'info>,
    proposal_address: Address,
    kind: VoteKind,
    hash: Hash,
    voting_epoch: EpochNumber,
    target_epoch: EpochNumber,
    group_id: GroupIndex,
    spool_idx: usize,
    member_threshold: u64,
    proposal_bit_index: usize,
    total_groups: u64,
) -> Result<VoteOutcome, ProgramError> {
    proposal_info
        .is_writable()?
        .has_address(&proposal_address.into())?
        .is_type::<Proposal>(&tapedrive::ID)?;

    let (vote_address, bump) = vote_pda(proposal_address, group_id);
    vote_info
        .is_writable()?
        .has_address(&vote_address.into())?;

    if vote_info.data_is_empty() {
        create_program_account_with_bump::<Vote>(
            vote_info,
            system_program_info,
            fee_payer_info,
            &tapedrive::ID,
            &[VOTE, proposal_address.as_ref(), &group_id.pack()],
            bump,
        )?;

        let vote = vote_info.as_account_mut::<Vote>(&tapedrive::ID)?;
        vote.proposal = proposal_address;
        vote.group = group_id;
        vote.members = SpoolBitmap::zeroed();
    } else {
        vote_info.is_type::<Vote>(&tapedrive::ID)?;
    }

    let (signer_count, members) = {
        let vote = vote_info.as_account_mut::<Vote>(&tapedrive::ID)?;
        if vote.proposal != proposal_address || vote.group != group_id {
            return Err(TapeError::UnexpectedState.into());
        }
        if vote.members.is_set(spool_idx) {
            return Err(TapeError::AlreadySigned.into());
        }
        vote.members.set(spool_idx);
        (vote.members.count_ones() as u64, vote.members)
    };

    let (proposal, bitmap) = Proposal::read_mut(proposal_info, &tapedrive::ID)?;
    if proposal.kind != kind as u64
        || proposal.hash != hash
        || proposal.voting_epoch != voting_epoch
        || proposal.target_epoch != target_epoch
    {
        return Err(TapeError::UnexpectedState.into());
    }

    let bits = usize::try_from(total_groups).map_err(|_| ProgramError::InvalidInstructionData)?;
    if bitmap.len() < bytes_for_members(bits) || proposal_bit_index >= bits {
        return Err(TapeError::UnexpectedState.into());
    }

    let mut parent_bitmap = BitmapMut::new(bitmap, bits);
    let group_crossed =
        if signer_count >= member_threshold && !parent_bitmap.is_set(proposal_bit_index) {
            parent_bitmap.set(proposal_bit_index);
            true
        } else {
            false
        };

    let signed_groups = parent_bitmap.count_ones() as u64;

    Ok(VoteOutcome {
        group_crossed,
        signer_count,
        signed_groups,
        members,
    })
}
