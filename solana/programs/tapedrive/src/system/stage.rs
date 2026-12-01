use tape_solana::*;
use tape_api::event::NodeJoinedCommittee;
use tape_api::program::prelude::*;

pub fn process_stage_genesis_node(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let _args = StageGenesisNode::try_from_bytes(data)?;
    let [
        fee_payer_info,
        authority_info,
        system_info,
        epoch_info,
        node_info,
        event_info,
        program_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;
    authority_info
        .is_signer()?;

    event_info
        .is_event()?;
    program_info
        .is_program(&tapedrive::ID)?;

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    if system.current_epoch != EpochNumber(0) {
        return Err(TapeError::BadEpochState.into());
    }

    let width = u64::from(system.code()?.n());

    let target = EpochNumber(1);
    let epoch = epoch_info
        .is_writable()?
        .is_epoch(target)?
        .as_account_mut::<Epoch>(&tapedrive::ID)?;

    if epoch.id != target {
        return Err(TapeError::BadEpochId.into());
    }
    if epoch.state.phase != EpochPhase::Unknown as u64 {
        return Err(TapeError::BadEpochState.into());
    }
    if epoch.total_groups != 0 {
        return Err(TapeError::BadEpochState.into());
    }

    let authority: Address = (*authority_info.key).into();
    let (expected_node, _) = node_pda(authority);
    node_info
        .is_writable()?
        .has_address(&expected_node.into())?;

    let node = node_info
        .as_account_mut::<Node>(&tapedrive::ID)?;

    if node.authority != authority {
        return Err(ProgramError::InvalidAccountData);
    }

    if node.kind() != Some(NodeKind::Storage) {
        return Err(TapeError::NotStorageNode.into());
    }

    let stake = node.pool.stake;
    if stake.is_zero() {
        return Err(TapeError::NotStaked.into());
    }

    let node_address: Address = (*node_info.key).into();

    // Staging a node again replaces its seat, so the earlier one comes off
    // the counters first and the node is counted once.
    if let Some(staged) = node.clear_seat(target) {
        epoch.joined_count = epoch
            .joined_count
            .checked_sub(1)
            .ok_or(TapeError::UnexpectedState)?;

        epoch.joined_stake = epoch
            .joined_stake
            .checked_sub(staged.stake)
            .ok_or(TapeError::UnexpectedState)?;
    }

    // Genesis gives every staged node one spool of the first group, so a
    // group's width is the most it can stage.
    if epoch.joined_count >= width {
        return Err(TapeError::CommitteeFull.into());
    }

    node.set_seat(Seat::new(target, stake));

    epoch.joined_count = epoch
        .joined_count
        .checked_add(1)
        .ok_or(ProgramError::ArithmeticOverflow)?;

    epoch.joined_stake = epoch
        .joined_stake
        .checked_add(stake)
        .ok_or(ProgramError::ArithmeticOverflow)?;

    NodeJoinedCommittee {
        node: node_address,
        stake,
        key: node.metadata.bls_pubkey,
        preferences: node.preferences,
        activation_epoch: target,
    }
    .emit(event_info, program_info)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::encoding::RSParams;
    use tape_test::*;

    const TARGET: EpochNumber = EpochNumber(1);
    const NARROW: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));

    // a registered node with the given pool stake and no seat
    fn staked_node(authority: Pubkey, stake: Coin<TAPE>) -> Node {
        let bls_sk = BlsPrivateKey::from_random();
        let bls_pubkey = bls_sk.public_key().expect("bls pk");

        Node {
            authority: authority.into(),
            metadata: NodeMetadata {
                bls_pubkey,
                ..NodeMetadata::zeroed()
            },
            preferences: NodePreferences {
                storage_price: TAPE(10),
                burn_fee_bps: BasisPoints(1_000),
                subsidy_decay_bps: DEFAULT_SUBSIDY_DECAY_BPS,
                ..NodePreferences::zeroed()
            },
            pool: StakingPool {
                stake,
                ..StakingPool::zeroed()
            },
            ..Node::zeroed()
        }
    }

    // epoch 1 before the network starts, with the given staged count and stake
    fn genesis_epoch(joined_count: u64, joined_stake: Coin<TAPE>) -> Epoch {
        Epoch {
            id: TARGET,
            joined_count,
            joined_stake,
            ..Epoch::zeroed()
        }
    }

    // stages the authority's node into the given epoch 1, runs the checks and
    // returns the join events it emitted
    fn stage_case(
        base: System,
        authority: Pubkey,
        node: Node,
        epoch: Epoch,
        checks: &[Check],
    ) -> Vec<Vec<u8>> {
        let fee_payer = Pubkey::new_unique();
        let (node_address, _) = node_pda(authority.into());

        let instruction =
            build_stage_genesis_node_ix(fee_payer.into(), authority.into(), node_address);

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(authority, 0),
            pda(system_pda().0, base.pack(), tapedrive::ID),
            pda(epoch_pda(TARGET).0, epoch.pack(), tapedrive::ID),
            pda(node_address, node.pack(), tapedrive::ID),
        ];

        let env = test_env();
        env.process_instruction(&instruction, &accounts, checks);

        env.events_of(EventType::NodeJoinedCommittee)
    }

    // expects the stage to leave the node with a seat for epoch 1 at its pool
    // stake and epoch 1 with the given counters, and to emit one join event
    fn staged_case(base: System, node: Node, epoch: Epoch, expected_epoch: Epoch) {
        let authority = Pubkey::from(node.authority);
        let (node_address, _) = node_pda(node.authority);

        let mut expected_node = node;
        expected_node.set_seat(Seat::new(TARGET, node.pool.stake));

        let events = stage_case(
            base,
            authority,
            node,
            epoch,
            &[
                Check::success(),
                Check::account(&Pubkey::from(node_address))
                    .data(expected_node.pack().as_ref())
                    .build(),
                Check::account(&Pubkey::from(epoch_pda(TARGET).0))
                    .data(expected_epoch.pack().as_ref())
                    .build(),
            ],
        );

        assert_eq!(events.len(), 1);
        let event = NodeJoinedCommittee::try_from_bytes(&events[0]).expect("event bytes");
        assert_eq!(event.node, node_address);
        assert_eq!(event.stake, node.pool.stake);
        assert_eq!(event.activation_epoch, TARGET);
    }

    // a stage writes the node's seat for epoch 1 and adds to epoch 1's counters
    #[test]
    fn stage_genesis_node() {
        let node = staked_node(Pubkey::new_unique(), TAPE(1_000));

        staged_case(
            permissionless_system(),
            node,
            genesis_epoch(3, TAPE(4_500)),
            genesis_epoch(4, TAPE(5_500)),
        );
    }

    // a 3-of-4 cluster stages its fourth node
    #[test]
    fn narrow_stage() {
        let node = staked_node(Pubkey::new_unique(), TAPE(1_000));

        staged_case(
            trusted_system(NARROW),
            node,
            genesis_epoch(3, TAPE(4_500)),
            genesis_epoch(4, TAPE(5_500)),
        );
    }

    // a 3-of-4 cluster refuses a fifth distinct genesis node
    #[test]
    fn narrow_full() {
        let authority = Pubkey::new_unique();

        stage_case(
            trusted_system(NARROW),
            authority,
            staked_node(authority, TAPE(10_000)),
            genesis_epoch(4, TAPE(10)),
            &[Check::err(TapeError::CommitteeFull.into())],
        );
    }

    // tapenet refuses a 21st distinct genesis node
    #[test]
    fn full() {
        let authority = Pubkey::new_unique();

        stage_case(
            permissionless_system(),
            authority,
            staked_node(authority, TAPE(10_000)),
            genesis_epoch(MAX_GROUP_SIZE as u64, TAPE(210)),
            &[Check::err(TapeError::CommitteeFull.into())],
        );
    }

    // staging a node again takes its new stake and counts the node once
    #[test]
    fn restage() {
        let mut node = staked_node(Pubkey::new_unique(), TAPE(2_000));
        node.set_seat(Seat::new(TARGET, TAPE(1)));

        staged_case(
            permissionless_system(),
            node,
            genesis_epoch(3, TAPE(4_500)),
            genesis_epoch(3, TAPE(6_499)),
        );
    }

    // a staged node can be staged again with every genesis seat taken
    #[test]
    fn restage_full() {
        let width = MAX_GROUP_SIZE as u64;
        let mut node = staked_node(Pubkey::new_unique(), TAPE(2_000));
        node.set_seat(Seat::new(TARGET, TAPE(1)));

        staged_case(
            permissionless_system(),
            node,
            genesis_epoch(width, TAPE(4_500)),
            genesis_epoch(width, TAPE(6_499)),
        );
    }

    // a node with no stake can't be staged
    #[test]
    fn zero_stake() {
        let authority = Pubkey::new_unique();

        stage_case(
            permissionless_system(),
            authority,
            staked_node(authority, TAPE::zero()),
            genesis_epoch(0, TAPE::zero()),
            &[Check::err(TapeError::NotStaked.into())],
        );
    }

    // a staked gateway can't be staged
    #[test]
    fn gateway() {
        let authority = Pubkey::new_unique();
        let node = Node {
            kind: NodeKind::Gateway.into(),
            ..staked_node(authority, TAPE(1_000))
        };

        stage_case(
            permissionless_system(),
            authority,
            node,
            genesis_epoch(0, TAPE::zero()),
            &[Check::err(TapeError::NotStorageNode.into())],
        );
    }

    // a node can't be staged once the network has started
    #[test]
    fn started() {
        let authority = Pubkey::new_unique();
        let base = System {
            current_epoch: TARGET,
            ..permissionless_system()
        };

        stage_case(
            base,
            authority,
            staked_node(authority, TAPE(1_000)),
            genesis_epoch(0, TAPE::zero()),
            &[Check::err(TapeError::BadEpochState.into())],
        );
    }

    // only the node's own authority can stage it
    #[test]
    fn wrong_authority() {
        let authority = Pubkey::new_unique();
        let node = staked_node(Pubkey::new_unique(), TAPE(1_000));

        stage_case(
            permissionless_system(),
            authority,
            node,
            genesis_epoch(0, TAPE::zero()),
            &[Check::err(ProgramError::InvalidAccountData)],
        );
    }
}
