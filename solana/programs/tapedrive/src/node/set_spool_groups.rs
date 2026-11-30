//! `SetSpoolGroups` handler.
//!
//! Updates a node's preferred number of spool groups per epoch. The
//! aggregated network value is recomputed at the next epoch boundary.

use tape_api::program::prelude::*;

pub fn process_set_spool_groups(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = SetSpoolGroups::try_from_bytes(data)?;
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

    node.preferences.spool_groups = args.spool_groups;

    if !node.preferences.is_within(&system.get_preference_bounds()?) {
        return Err(ProgramError::InvalidArgument);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    fn vote(spool_groups: u64, expected: Result<(), ProgramError>) {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();

        let (node_address, _) = node_pda(authority.into());
        let (system_address, _) = system_pda();
        let node_key = Pubkey::from(node_address);

        let instruction = build_set_spool_groups_ix(
            fee_payer.into(),
            authority.into(),
            node_address,
            spool_groups,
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
                spool_groups,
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
    fn zero_refused() {
        vote(1, Ok(()));
        vote(0, Err(ProgramError::InvalidArgument));
    }

    // a group can split only while it carries two virtual groups, so the
    // count stops at half of them
    #[test]
    fn above_cap_refused() {
        vote(MAX_LIVE_GROUPS, Ok(()));
        vote(MAX_LIVE_GROUPS + 1, Err(ProgramError::InvalidArgument));
    }

    #[test]
    fn set_spool_groups() {
        vote(100, Ok(()));
    }
}
