use tape_api::program::prelude::*;

pub fn process_set_block_fee(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = SetBlockFee::try_from_bytes(data)?;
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
    if args.block_fee < bounds.floor.block_fee || args.block_fee > bounds.ceiling.block_fee {
        return Err(ProgramError::InvalidArgument);
    }

    let node = node_info
        .is_writable()?
        .as_account_mut::<Node>(&tapedrive::ID)?;

    if node.authority != (*authority_info.key).into() {
        return Err(ProgramError::InvalidAccountData);
    }

    node.preferences.block_fee = args.block_fee;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    fn vote(block_fee: Coin<SOL>, expected: Result<(), ProgramError>) {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let (system_address, _) = system_pda();
        let (node_address, _) = node_pda(authority.into());
        let node_key: Pubkey = node_address.into();

        let instruction = build_set_block_fee_ix(
            fee_payer.into(),
            authority.into(),
            node_address,
            block_fee,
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
                block_fee,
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
    fn set_block_fee_and_bounds() {
        vote(SOL(0), Ok(()));
        vote(SOL(5_000), Ok(()));
        vote(MAX_BLOCK_FEE, Ok(()));
        vote(SOL(MAX_BLOCK_FEE.0 + 1), Err(ProgramError::InvalidArgument));
    }
}
