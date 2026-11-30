use tape_api::program::prelude::*;

pub fn process_set_storage_price(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = SetStoragePrice::try_from_bytes(data)?;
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

    node.preferences.storage_price = args.price;

    if !node.preferences.is_within(&system.get_preference_bounds()?) {
        return Err(ProgramError::InvalidArgument);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    fn vote(storage_price: Coin<TAPE>, expected: Result<(), ProgramError>) {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();

        let (node_address, _) = node_pda(authority.into());
        let (system_address, _) = system_pda();
        let node_key = Pubkey::from(node_address);

        let instruction = build_set_storage_price_ix(
            fee_payer.into(),
            authority.into(),
            node_address,
            storage_price,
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
                storage_price,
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
    fn set_storage_price() {
        vote(TAPE(1000), Ok(()));
    }

    // storage is never free
    #[test]
    fn bounds() {
        vote(TAPE(MIN_STORAGE_PRICE as u64), Ok(()));
        vote(TAPE(u64::MAX), Ok(()));
        vote(TAPE(0), Err(ProgramError::InvalidArgument));
    }
}
