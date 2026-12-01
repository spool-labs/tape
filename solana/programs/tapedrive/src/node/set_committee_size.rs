//! `SetCommitteeSize` handler.
//!
//! Updates a node's preferred committee size. The node's next join carries
//! it into the settings tally, and the result takes effect two advances on.

use tape_api::program::prelude::*;

pub fn process_set_committee_size(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = SetCommitteeSize::try_from_bytes(data)?;
    let [
        fee_payer_info,
        authority_info,
        node_info,
        system_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;
    authority_info
        .is_signer()?;

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let node = node_info
        .is_writable()?
        .as_account_mut::<Node>(&tapedrive::ID)?;

    if node.authority != (*authority_info.key).into() {
        return Err(ProgramError::InvalidAccountData);
    }

    node.preferences.committee_size = args.committee_size;

    if !node.preferences.is_within(&system.get_preference_bounds()?) {
        return Err(ProgramError::InvalidArgument);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    fn vote(committee_size: u64, expected: Result<(), ProgramError>) {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();

        let (node_address, _) = node_pda(authority.into());
        let (system_address, _) = system_pda();
        let node_key = Pubkey::from(node_address);

        let instruction = build_set_committee_size_ix(
            fee_payer.into(),
            authority.into(),
            node_address,
            committee_size,
        );

        let system = System {
            min_epoch_duration: TEST_MIN_EPOCH_DURATION,
            max_epoch_duration: TEST_MAX_EPOCH_DURATION,
            ..permissionless_system()
        };
        let node = Node {
            authority: authority.into(),
            preferences: NodePreferences::from(&GenesisConfig::simnet()),
            ..Node::zeroed()
        };
        let voted = Node {
            preferences: NodePreferences {
                committee_size,
                ..node.preferences
            },
            ..node
        }.pack();

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(authority, 0),
            pda(node_address, node.pack(), tapedrive::ID),
            pda(system_address, system.pack(), tapedrive::ID),
        ];

        let checks = match expected {
            Ok(()) => vec![
                Check::success(),
                Check::account(&node_key).data(voted.as_ref()).build(),
            ],
            Err(error) => vec![Check::err(error)],
        };

        test_env().process_instruction(&instruction, &accounts, &checks);
    }

    #[test]
    fn set_committee_size() {
        vote(128, Ok(()));
    }

    // a committee needs at least the n members of one group
    #[test]
    fn bounds() {
        let group_size = MAX_GROUP_SIZE as u64;

        vote(group_size, Ok(()));
        vote(u64::MAX, Ok(()));
        vote(group_size - 1, Err(ProgramError::InvalidArgument));
    }
}
