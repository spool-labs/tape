use tape_api::program::prelude::*;

pub fn process_set_spool_size(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = SetSpoolSize::try_from_bytes(data)?;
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

    node.preferences.spool_size = args.spool_size;

    if !node.preferences.is_within(&system.get_preference_bounds()?) {
        return Err(ProgramError::InvalidArgument);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    fn vote(
        stored: NodePreferences,
        spool_size: StorageUnits,
        expected: Result<(), ProgramError>,
    ) {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();

        let (node_address, _) = node_pda(authority.into());
        let (system_address, _) = system_pda();
        let node_key = Pubkey::from(node_address);

        let instruction = build_set_spool_size_ix(
            fee_payer.into(),
            authority.into(),
            node_address,
            spool_size,
        );

        let system = System {
            min_epoch_duration: TEST_MIN_EPOCH_DURATION,
            max_epoch_duration: TEST_MAX_EPOCH_DURATION,
            ..permissionless_system()
        };
        let node = Node {
            authority: authority.into(),
            preferences: stored,
            ..Node::zeroed()
        };
        let voted = Node {
            preferences: NodePreferences {
                spool_size,
                ..stored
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
    fn set_spool_size() {
        let stored = NodePreferences::from(&GenesisConfig::simnet());

        vote(stored, StorageUnits::mb(1_000_000), Ok(()));
    }

    // every spool size is inside the bounds
    #[test]
    fn bounds() {
        let stored = NodePreferences::from(&GenesisConfig::simnet());

        vote(stored, StorageUnits::zero(), Ok(()));
        vote(stored, StorageUnits(u64::MAX), Ok(()));
    }

    // a node with another setting outside the bounds can't change this one
    #[test]
    fn stored_outside() {
        let stored = NodePreferences {
            challenge_cadence: 0,
            ..NodePreferences::from(&GenesisConfig::simnet())
        };

        vote(stored, StorageUnits::zero(), Err(ProgramError::InvalidArgument));
    }
}
