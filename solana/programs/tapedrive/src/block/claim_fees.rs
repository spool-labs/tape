use solana_program::sysvar::rent::Rent;
use tape_api::program::prelude::*;

pub fn process_claim_block_fees(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let (args, proof) = parse_claim_block_fees(data)?;
    let [
        fee_payer_info,
        authority_info,
        epoch_info,
        node_info,
        vault_infos @ ..,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    if vault_infos.is_empty() {
        return Err(ProgramError::NotEnoughAccountKeys);
    }

    fee_payer_info
        .is_signer()?
        .is_writable()?;
    authority_info
        .is_signer()?
        .is_writable()?;

    if args.amount.0 == 0 {
        return Err(ProgramError::InvalidInstructionData);
    }

    let epoch = epoch_info
        .is_epoch(args.epoch)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    let node = node_info
        .is_writable()?
        .as_account_mut::<Node>(&tapedrive::ID)?;

    if node.authority != (*authority_info.key).into() {
        return Err(ProgramError::InvalidAccountData);
    }

    let node_address: Address = (*node_info.key).into();
    if !verify_payout_proof(
        epoch.payout_root,
        node_address,
        args.amount,
        args.leaf_index,
        &proof,
    ) {
        return Err(TapeError::BadProof.into());
    }

    if args.epoch <= node.latest_claim_epoch {
        return Err(TapeError::AlreadyClaimed.into());
    }
    node.latest_claim_epoch = args.epoch;

    let rent_min = Rent::get()?.minimum_balance(FeeVault::get_size());
    let mut seen_vaults: u16 = 0;
    let mut remaining = args.amount.0;

    for vault_info in vault_infos {
        vault_info.is_writable()?;
        let vault_u64 = vault_info.as_account::<FeeVault>(&tapedrive::ID)?.vault_index;
        if vault_u64 >= u64::from(FEE_VAULT_COUNT) {
            return Err(ProgramError::InvalidAccountData);
        }
        let vault_index = vault_u64 as u8;
        vault_info.is_fee_vault(vault_index)?;

        let bit = 1u16 << vault_index;
        if (seen_vaults & bit) != 0 {
            return Err(TapeError::DuplicateVault.into());
        }
        seen_vaults |= bit;

        if remaining == 0 {
            continue;
        }

        let current_lamports = **vault_info.lamports.borrow();
        let available = current_lamports.saturating_sub(rent_min);
        let take = available.min(remaining);
        if take > 0 {
            let new_vault = current_lamports
                .checked_sub(take)
                .ok_or(ProgramError::ArithmeticOverflow)?;
            let new_authority = (**authority_info.lamports.borrow())
                .checked_add(take)
                .ok_or(ProgramError::ArithmeticOverflow)?;
            **vault_info.try_borrow_mut_lamports()? = new_vault;
            **authority_info.try_borrow_mut_lamports()? = new_authority;
            remaining -= take;
        }
    }

    if remaining > 0 {
        return Err(TapeError::InsufficientVaultFunds.into());
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_crypto::merkle::MerkleLeafTree;
    use tape_test::*;

    fn payout_tree(entries: &[(Address, Coin<SOL>)]) -> MerkleLeafTree {
        let leaves: Vec<Hash> = entries
            .iter()
            .map(|&(node, amt)| hash_payout_leaf(node, amt))
            .collect();
        let height = entries.len().next_power_of_two().trailing_zeros() as usize;
        MerkleLeafTree::new(&leaves, height).expect("payout tree")
    }

    #[test]
    fn claim_multi_vault_and_prevent_double_claim() {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let (node_address, _) = node_pda(authority.into());
        let other_node = Address::new_unique();

        let claim_epoch = EpochNumber(10);
        let payout = SOL(50_000);

        let entries = vec![(node_address, payout), (other_node, SOL(30_000))];
        let tree = payout_tree(&entries);
        let proof = tree.proof_at(0).expect("proof");

        let epoch = Epoch {
            id: claim_epoch,
            payout_root: tree.root(),
            ..Epoch::zeroed()
        };
        let node = Node {
            authority: authority.into(),
            ..Node::zeroed()
        };

        let ix = build_claim_block_fees_ix(
            fee_payer.into(),
            authority.into(),
            node_address,
            claim_epoch,
            payout,
            0,
            &proof,
            &[0, 1],
        )
        .expect("ix");

        let vault0 = fee_vault(0, 20_000);
        let vault1 = fee_vault(1, 40_000);
        let rent_min = rent(FeeVault::get_size());

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(authority, 0),
            pda(epoch_pda(claim_epoch).0, epoch.pack(), tapedrive::ID),
            pda(node_address, node.pack(), tapedrive::ID),
            vault0,
            vault1,
        ];

        let mut expected_node = node;
        expected_node.latest_claim_epoch = claim_epoch;

        test_env().process_chain(
            &[
                (
                    &ix,
                    &[
                        Check::success(),
                        Check::account(&authority).lamports(payout.0).build(),
                        Check::account(&Pubkey::from(fee_vault_pda(0).0))
                            .lamports(rent_min)
                            .build(),
                        Check::account(&Pubkey::from(fee_vault_pda(1).0))
                            .lamports(rent_min + 10_000)
                            .build(),
                        Check::account(&Pubkey::from(epoch_pda(claim_epoch).0))
                            .data(epoch.pack().as_ref())
                            .build(),
                        Check::account(&Pubkey::from(node_address))
                            .data(expected_node.pack().as_ref())
                            .build(),
                    ],
                ),
                // Second claim for same epoch fails with AlreadyClaimed.
                (&ix, &[Check::err(TapeError::AlreadyClaimed.into())]),
            ],
            &accounts,
        );
    }

    #[test]
    fn claim_rejects_bad_proof_and_duplicate_vault() {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let (node_address, _) = node_pda(authority.into());
        let claim_epoch = EpochNumber(10);
        let payout = SOL(10_000);

        let entries = vec![(node_address, payout)];
        let tree = payout_tree(&entries);
        let proof = tree.proof_at(0).expect("proof");

        let epoch = Epoch {
            id: claim_epoch,
            payout_root: tree.root(),
            ..Epoch::zeroed()
        };
        let node = Node {
            authority: authority.into(),
            ..Node::zeroed()
        };

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(authority, 0),
            pda(epoch_pda(claim_epoch).0, epoch.pack(), tapedrive::ID),
            pda(node_address, node.pack(), tapedrive::ID),
            fee_vault(0, 20_000),
        ];

        // Wrong payout amount fails BadProof
        let bad_amount_ix = build_claim_block_fees_ix(
            fee_payer.into(),
            authority.into(),
            node_address,
            claim_epoch,
            SOL(payout.0 + 1),
            0,
            &proof,
            &[0],
        )
        .expect("ix");
        test_env().process_instruction(
            &bad_amount_ix,
            &accounts,
            &[Check::err(TapeError::BadProof.into())],
        );

        // Duplicate vault fails DuplicateVault
        let dup_ix = build_claim_block_fees_ix(
            fee_payer.into(),
            authority.into(),
            node_address,
            claim_epoch,
            payout,
            0,
            &proof,
            &[0, 0],
        )
        .expect("ix");
        test_env().process_instruction(
            &dup_ix,
            &accounts,
            &[Check::err(TapeError::DuplicateVault.into())],
        );
    }

    #[test]
    fn claim_requires_increasing_epoch() {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let (node_address, _) = node_pda(authority.into());
        let payout = SOL(10_000);

        let entries = vec![(node_address, payout)];
        let tree = payout_tree(&entries);
        let proof = tree.proof_at(0).expect("proof");

        let e5 = EpochNumber(5);
        let e10 = EpochNumber(10);
        let e12 = EpochNumber(12);

        let epoch_5 = Epoch {
            id: e5,
            payout_root: tree.root(),
            ..Epoch::zeroed()
        };
        let epoch_10 = Epoch {
            id: e10,
            payout_root: tree.root(),
            ..Epoch::zeroed()
        };
        let epoch_12 = Epoch {
            id: e12,
            payout_root: tree.root(),
            ..Epoch::zeroed()
        };
        let node = Node {
            authority: authority.into(),
            latest_claim_epoch: e10,
            ..Node::zeroed()
        };

        // Older epoch (< latest_claim_epoch) is rejected.
        let older_ix = build_claim_block_fees_ix(
            fee_payer.into(),
            authority.into(),
            node_address,
            e5,
            payout,
            0,
            &proof,
            &[0],
        )
        .expect("ix");
        test_env().process_instruction(
            &older_ix,
            &[
                sol(fee_payer, 1_000_000_000),
                sol(authority, 0),
                pda(epoch_pda(e5).0, epoch_5.pack(), tapedrive::ID),
                pda(node_address, node.pack(), tapedrive::ID),
                fee_vault(0, 20_000),
            ],
            &[Check::err(TapeError::AlreadyClaimed.into())],
        );

        // Same epoch (== latest_claim_epoch) is rejected.
        let same_ix = build_claim_block_fees_ix(
            fee_payer.into(),
            authority.into(),
            node_address,
            e10,
            payout,
            0,
            &proof,
            &[0],
        )
        .expect("ix");
        test_env().process_instruction(
            &same_ix,
            &[
                sol(fee_payer, 1_000_000_000),
                sol(authority, 0),
                pda(epoch_pda(e10).0, epoch_10.pack(), tapedrive::ID),
                pda(node_address, node.pack(), tapedrive::ID),
                fee_vault(0, 20_000),
            ],
            &[Check::err(TapeError::AlreadyClaimed.into())],
        );

        // Newer epoch (> latest_claim_epoch), skipping empty epochs, succeeds.
        let newer_ix = build_claim_block_fees_ix(
            fee_payer.into(),
            authority.into(),
            node_address,
            e12,
            payout,
            0,
            &proof,
            &[0],
        )
        .expect("ix");
        let mut expected_node = node;
        expected_node.latest_claim_epoch = e12;
        test_env().process_instruction(
            &newer_ix,
            &[
                sol(fee_payer, 1_000_000_000),
                sol(authority, 0),
                pda(epoch_pda(e12).0, epoch_12.pack(), tapedrive::ID),
                pda(node_address, node.pack(), tapedrive::ID),
                fee_vault(0, 20_000),
            ],
            &[
                Check::success(),
                Check::account(&Pubkey::from(node_address))
                    .data(expected_node.pack().as_ref())
                    .build(),
            ],
        );
    }
}
