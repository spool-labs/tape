use tape_api::program::prelude::*;

pub fn process_set_leader_window_slots(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = SetLeaderWindowSlots::try_from_bytes(data)?;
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

    let bounds = system.get_preference_bounds()?;
    if args.leader_window_slots < bounds.floor.leader_window_slots
        || args.leader_window_slots > bounds.ceiling.leader_window_slots
    {
        return Err(ProgramError::InvalidArgument);
    }

    let node = node_info
        .is_writable()?
        .as_account_mut::<Node>(&tapedrive::ID)?;

    if node.authority != (*authority_info.key).into() {
        return Err(ProgramError::InvalidAccountData);
    }

    node.preferences.leader_window_slots = args.leader_window_slots;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::block::MAX_LEADER_WINDOW_SLOTS;
    use tape_test::*;

    fn vote(leader_window_slots: u64, expected: Result<(), ProgramError>) {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let (system_address, _) = system_pda();
        let (node_address, _) = node_pda(authority.into());
        let node_key: Pubkey = node_address.into();

        let instruction = build_set_leader_window_slots_ix(
            fee_payer.into(),
            authority.into(),
            node_address,
            leader_window_slots,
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
                leader_window_slots,
                ..node.preferences
            },
            ..node
        }
        .pack();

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
    fn set_leader_window_slots_and_bounds() {
        vote(0, Err(ProgramError::InvalidArgument));
        vote(1, Ok(()));
        vote(10, Ok(()));
        vote(MAX_LEADER_WINDOW_SLOTS, Ok(()));
        vote(MAX_LEADER_WINDOW_SLOTS + 1, Err(ProgramError::InvalidArgument));
    }
}
