use tape_solana::*;
use tape_api::program::prelude::*;
use tape_api::event::PoolAdvanced;
use bytemuck::bytes_of;
use tape_core::track::data::TrackMeta;
use tape_core::track::types::{KeyKind, TrackFlags, TrackState, ValueKind};

use crate::track::helpers::append_track;

pub fn process_advance_pool(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let _args = AdvancePool::try_from_bytes(data)?;
    let [
        fee_payer_info,
        system_info,
        archive_info,
        prev_epoch_info,
        pool_info,
        history_info,
        slot_hashes_info,
        event_info,
        program_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;

    event_info
        .is_event()?;
    program_info
        .is_program(&tapedrive::ID)?;

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let curr = system.current_epoch;
    let prev = curr.prev();

    let pool_address: Address = (*pool_info.key).into();

    let node = pool_info
        .is_writable()?
        .as_account_mut::<Node>(&tapedrive::ID)?;

    // This check must happen before reading previous-epoch accounts so
    // the bootstrap epoch can cleanly report AlreadyAdvanced when epoch 0
    // accounts do not exist.
    if node.latest_advance_epoch >= prev {
        return Err(TapeError::AlreadyAdvanced.into());
    }

    let closing_span = node.rate_span(pool_address, curr);
    if !closing_span.is_valid() {
        return Err(ProgramError::InvalidInstructionData);
    }

    let archive = archive_info
        .is_writable()?
        .is_archive()?
        .as_account_mut::<Archive>(&tapedrive::ID)?;

    let prev_epoch = prev_epoch_info
        .is_epoch(prev)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    // A node with no seat for the previous epoch held no spools in it.
    let seat = node.get_seat(prev).unwrap_or_else(Seat::zeroed);
    let claim = compute_seat_share(&seat, prev_epoch.total_assigned, archive.rewards_pool)?;

    let next_paid = archive
        .rewards_paid
        .checked_add(claim)
        .ok_or(TapeError::RewardsOverflow)?;
    if next_paid > archive.rewards_pool {
        return Err(TapeError::RewardsOverflow.into());
    }

    archive.rewards_paid = next_paid;

    let (history_address, _) = history_pda(pool_address);
    history_info
        .is_writable()?
        .has_address(&history_address.into())?;

    let history_tape = history_info
        .as_account_mut::<Tape>(&tapedrive::ID)?;

    if !history_tape.is_history_tape(node.id) {
        return Err(ProgramError::InvalidAccountData);
    }

    let span_bytes = bytes_of(&closing_span);
    let meta = TrackMeta {
        value_kind: ValueKind::Inline,
        state: TrackState::Certified,
        size: StorageUnits::from_bytes(span_bytes.len() as u64),
        value_hash: closing_span.value_hash(),
    };

    append_track(
        system,
        history_tape,
        slot_hashes_info,
        event_info,
        program_info,
        history_address,
        KeyKind::System,
        closing_span.key(),
        meta,
        TrackFlags::NONE,
    )?;

    node.pool.advance_epoch(curr, claim)
        .map_err(|_| TapeError::PoolAccountingFailed)?;

    node.latest_advance_epoch = prev;
    node.rate_span_start = curr;

    PoolAdvanced {
        node: pool_address,
        epoch: prev,
        span: closing_span,
        stake: node.pool.stake,
    }.emit(event_info, program_info)?;

    Ok(())
}

fn compute_seat_share(
    seat: &Seat,
    total_assigned: StorageUnits,
    rewards_pool: Coin<TAPE>,
) -> Result<Coin<TAPE>, TapeError> {
    if total_assigned.is_zero() {
        return Ok(TAPE::zero());
    }

    let weight = seat
        .assigned
        .checked_sub(seat.blacklisted)
        .ok_or(TapeError::UnexpectedState)?;

    let raw = rewards_pool
        .as_u128()
        .checked_mul(weight.as_u128())
        .ok_or(TapeError::RewardsOverflow)?
        / total_assigned.as_u128();

    if raw > u64::MAX as u128 {
        return Err(TapeError::RewardsOverflow);
    }

    Ok(TAPE(raw as u64))
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::mem::size_of;
    use solana_account::Account;
    use tape_core::staking::StakingPool;
    use tape_core::track::TRACK_TREE_HEIGHT;
    use tape_core::track::archive::TrackArchive;
    use tape_core::track::types::CompressedTrack;
    use tape_crypto::merkle::MerkleTree;
    use tape_test::*;

    use crate::track::helpers::select_group;

    const COMMITTEE_SIZE: u64 = 128;
    const POOL_SCHEDULE_SIZE: usize = 4;

    fn make_test_pool(stake: u64) -> StakingPool<POOL_SCHEDULE_SIZE> {
        let mut pool = StakingPool::<POOL_SCHEDULE_SIZE>::new(BasisPoints(1000)); // 10% commission
        pool.stake = TAPE(stake);
        pool.shares = ShareAmount(stake);
        pool
    }

    fn slot_hashes_account() -> (Pubkey, Account) {
        let mut data = vec![0u8; 48];
        data[0] = 1;
        (
            sysvar::slot_hashes::ID,
            Account {
                lamports: 1,
                data,
                owner: sysvar::ID,
                executable: false,
                rent_epoch: 0,
            },
        )
    }

    // a seat for `epoch` with the storage the node was assigned and blacklisted
    fn seat(epoch: EpochNumber, assigned: StorageUnits, blacklisted: StorageUnits) -> Seat {
        Seat {
            spools: 1,
            assigned,
            blacklisted,
            ..Seat::new(epoch, TAPE(1_000))
        }
    }

    // an advance pays the node its share and closes its rate span into a leaf
    // of the history tape, with `KeyKind::System` and the span's own key
    #[test]
    fn advance() {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();

        let curr = EpochNumber(10);
        let prev = EpochNumber(9);

        let (system_address, _) = system_pda();
        let (archive_address, _) = archive_pda();
        let (prev_epoch_address, _) = epoch_pda(prev);
        let (node_address, _) = node_pda(authority.into());
        let (history_address, _) = history_pda(node_address);

        let system = System {
            current_epoch: curr,
            committee_size: COMMITTEE_SIZE,
            live_group_count: 1,
            target_group_count: 1,
            ..System::zeroed()
        };

        let archive = Archive {
            rewards_pool: TAPE(1_000),
            rewards_paid: TAPE::zero(),
            ..Archive::zeroed()
        };
        let prev_epoch_data = Epoch {
            id: prev,
            total_assigned: StorageUnits::mb(1_000),
            ..Epoch::zeroed()
        };

        let mut node = Node {
            authority: authority.into(),
            latest_advance_epoch: prev.prev(), // at-the-edge
            pool: make_test_pool(1_000),
            ..Node::zeroed()
        };
        node.set_seat(seat(prev, StorageUnits::mb(300), StorageUnits::zero()));

        let history_tape = Tape::history(node.id, system.current_epoch);
        let instruction = build_advance_pool_ix(fee_payer.into(), node_address, curr);
        let slot_hashes = slot_hashes_account();

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            pda(system_address, system.pack(), tapedrive::ID),
            pda(archive_address, archive.pack(), tapedrive::ID),
            pda(prev_epoch_address, prev_epoch_data.pack(), tapedrive::ID),
            pda(node_address, node.pack(), tapedrive::ID),
            pda(history_address, history_tape.pack(), tapedrive::ID),
            slot_hashes,
        ];

        // 300 / 1000 * 1000 = 300, with 10% commission.
        let mut expected_node = node;
        expected_node.latest_advance_epoch = prev;
        expected_node.rate_span_start = curr;
        expected_node.pool.stake = TAPE(1_270);
        expected_node.pool.rewards = TAPE(270);
        expected_node.pool.commission = TAPE(30);

        let closing_span = node.rate_span(node_address, curr);
        let track_number = TrackNumber(0);
        let group = select_group(&system, history_address, history_tape.id, track_number, Hash::default())
            .expect("a virtual group");
        let track = CompressedTrack {
            tape: history_address,
            tape_number: history_tape.id,
            track_number,
            size: StorageUnits::from_bytes(size_of::<RateSpan>() as u64),
            group,
            key_hash: closing_span.key(),
            value_hash: closing_span.value_hash(),
            key_kind: KeyKind::System as u8,
            value_kind: ValueKind::Inline as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
        };
        let mut expected_tree = MerkleTree::<TRACK_TREE_HEIGHT>::new();
        expected_tree.add_leaf_hash(track.get_hash()).unwrap();

        let env = test_env();
        env.process_instruction(
            &instruction,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(archive_address))
                    .data(Archive {
                        rewards_paid: TAPE(300),
                        ..archive
                    }.pack().as_ref())
                    .build(),
                Check::account(&Pubkey::from(node_address))
                    .data(expected_node.pack().as_ref())
                    .build(),
                Check::account(&Pubkey::from(history_address))
                    .data(Tape {
                        used: track.size,
                        tracks: TrackArchive {
                            num_tracks: 1,
                            next_number: TrackNumber(1),
                            tree: expected_tree,
                        },
                        ..history_tape
                    }.pack().as_ref())
                    .build(),
            ],
        );
    }

    #[test]
    fn already_advanced_skips_prev_accounts() {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();

        let curr = EpochNumber(1);
        let prev = EpochNumber(0);

        let (system_address, _) = system_pda();
        let (archive_address, _) = archive_pda();
        let (prev_epoch_address, _) = epoch_pda(prev);
        let (node_address, _) = node_pda(authority.into());
        let (history_address, _) = history_pda(node_address);

        let system = System {
            current_epoch: curr,
            committee_size: COMMITTEE_SIZE,
            ..System::zeroed()
        };
        let node = Node {
            authority: authority.into(),
            latest_advance_epoch: prev,
            pool: make_test_pool(1_000),
            ..Node::zeroed()
        };
        let instruction = build_advance_pool_ix(fee_payer.into(), node_address, curr);
        let slot_hashes = slot_hashes_account();

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            pda(system_address, system.pack(), tapedrive::ID),
            empty(archive_address),
            empty(prev_epoch_address),
            pda(node_address, node.pack(), tapedrive::ID),
            empty(history_address),
            slot_hashes,
        ];

        let env = test_env();
        env.process_instruction(
            &instruction,
            &accounts,
            &[Check::err(TapeError::AlreadyAdvanced.into())],
        );
    }

    #[test]
    fn blacklisted_weight_is_unpaid() {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();

        let curr = EpochNumber(10);
        let prev = EpochNumber(9);

        let (system_address, _) = system_pda();
        let (archive_address, _) = archive_pda();
        let (prev_epoch_address, _) = epoch_pda(prev);
        let (node_address, _) = node_pda(authority.into());
        let (history_address, _) = history_pda(node_address);

        let system = System {
            current_epoch: curr,
            committee_size: COMMITTEE_SIZE,
            live_group_count: 1,
            target_group_count: 1,
            ..System::zeroed()
        };

        let archive = Archive {
            rewards_pool: TAPE(1_000),
            rewards_paid: TAPE::zero(),
            ..Archive::zeroed()
        };
        let prev_epoch_data = Epoch {
            id: prev,
            total_assigned: StorageUnits::mb(1_000),
            ..Epoch::zeroed()
        };
        let mut node = Node {
            authority: authority.into(),
            latest_advance_epoch: prev.prev(),
            pool: make_test_pool(1_000),
            ..Node::zeroed()
        };
        node.set_seat(seat(prev, StorageUnits::mb(300), StorageUnits::mb(100)));

        let history_tape = Tape::history(node.id, system.current_epoch);
        let instruction = build_advance_pool_ix(fee_payer.into(), node_address, curr);
        let slot_hashes = slot_hashes_account();

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            pda(system_address, system.pack(), tapedrive::ID),
            pda(archive_address, archive.pack(), tapedrive::ID),
            pda(prev_epoch_address, prev_epoch_data.pack(), tapedrive::ID),
            pda(node_address, node.pack(), tapedrive::ID),
            pda(history_address, history_tape.pack(), tapedrive::ID),
            slot_hashes,
        ];

        let mut expected_node = node;
        expected_node.latest_advance_epoch = prev;
        expected_node.rate_span_start = curr;
        expected_node.pool.stake = TAPE(1_180);
        expected_node.pool.rewards = TAPE(180);
        expected_node.pool.commission = TAPE(20);

        let env = test_env();
        env.process_instruction(
            &instruction,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(archive_address))
                    .data(Archive {
                        rewards_paid: TAPE(200),
                        ..archive
                    }.pack().as_ref())
                    .build(),
                Check::account(&Pubkey::from(node_address))
                    .data(expected_node.pack().as_ref())
                    .build(),
            ],
        );
    }

    #[test]
    fn accepts_partial_when_behind() {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();

        let curr = EpochNumber(10);
        let prev = EpochNumber(9);

        let (system_address, _) = system_pda();
        let (archive_address, _) = archive_pda();
        let (prev_epoch_address, _) = epoch_pda(prev);
        let (node_address, _) = node_pda(authority.into());
        let (history_address, _) = history_pda(node_address);

        let system = System {
            current_epoch: curr,
            committee_size: COMMITTEE_SIZE,
            live_group_count: 1,
            target_group_count: 1,
            ..System::zeroed()
        };

        let archive = Archive {
            rewards_pool: TAPE(1_000),
            rewards_paid: TAPE::zero(),
            ..Archive::zeroed()
        };
        let prev_epoch_data = Epoch {
            id: prev,
            total_assigned: StorageUnits::mb(1_000),
            ..Epoch::zeroed()
        };
        let mut node = Node {
            authority: authority.into(),
            latest_advance_epoch: EpochNumber(5),
            pool: make_test_pool(1_000),
            ..Node::zeroed()
        };
        node.set_seat(seat(prev, StorageUnits::mb(300), StorageUnits::zero()));

        let history_tape = Tape::history(node.id, system.current_epoch);
        let instruction = build_advance_pool_ix(fee_payer.into(), node_address, curr);
        let slot_hashes = slot_hashes_account();

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            pda(system_address, system.pack(), tapedrive::ID),
            pda(archive_address, archive.pack(), tapedrive::ID),
            pda(prev_epoch_address, prev_epoch_data.pack(), tapedrive::ID),
            pda(node_address, node.pack(), tapedrive::ID),
            pda(history_address, history_tape.pack(), tapedrive::ID),
            slot_hashes,
        ];

        let mut expected_node = node;
        expected_node.latest_advance_epoch = prev;
        expected_node.rate_span_start = curr;
        expected_node.pool.stake = TAPE(1_270);
        expected_node.pool.rewards = TAPE(270);
        expected_node.pool.commission = TAPE(30);

        let env = test_env();
        env.process_instruction(
            &instruction,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(node_address))
                    .data(expected_node.pack().as_ref())
                    .build(),
            ],
        );
    }

    // a node with no seat for the previous epoch is paid nothing
    #[test]
    fn no_seat() {
        paid_case(behind_node(), TAPE::zero());
    }

    // a seat that an older epoch left at the previous epoch's position pays
    // nothing
    #[test]
    fn old_seat() {
        let mut node = behind_node();
        node.set_seat(seat(EpochNumber(6), StorageUnits::mb(300), StorageUnits::zero()));

        paid_case(node, TAPE::zero());
    }

    // the share comes from the seat for the previous epoch, whatever the
    // seats for the current and the next epoch hold
    #[test]
    fn previous_seat() {
        let mut node = behind_node();
        node.set_seat(seat(EpochNumber(9), StorageUnits::mb(300), StorageUnits::zero()));
        node.set_seat(seat(EpochNumber(10), StorageUnits::mb(500), StorageUnits::zero()));
        node.set_seat(seat(EpochNumber(11), StorageUnits::mb(700), StorageUnits::zero()));

        paid_case(node, TAPE(300));
    }

    // a node that has not advanced its pool through epoch 9
    fn behind_node() -> Node {
        Node {
            authority: Address::new_unique(),
            latest_advance_epoch: EpochNumber(8),
            pool: make_test_pool(1_000),
            ..Node::zeroed()
        }
    }

    // advances the node's pool in epoch 10, where epoch 9 assigned 1,000 MB
    // and left 1,000 TAPE of rewards, and expects the archive to pay `paid`
    fn paid_case(node: Node, paid: Coin<TAPE>) {
        let fee_payer = Pubkey::new_unique();

        let curr = EpochNumber(10);
        let prev = EpochNumber(9);

        let (archive_address, _) = archive_pda();
        let (node_address, _) = node_pda(node.authority);
        let (history_address, _) = history_pda(node_address);

        let system = System {
            current_epoch: curr,
            committee_size: COMMITTEE_SIZE,
            live_group_count: 1,
            target_group_count: 1,
            ..System::zeroed()
        };
        let archive = Archive {
            rewards_pool: TAPE(1_000),
            rewards_paid: TAPE::zero(),
            ..Archive::zeroed()
        };
        let prev_epoch_data = Epoch {
            id: prev,
            total_assigned: StorageUnits::mb(1_000),
            ..Epoch::zeroed()
        };

        let history_tape = Tape::history(node.id, system.current_epoch);
        let instruction = build_advance_pool_ix(fee_payer.into(), node_address, curr);

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            pda(system_pda().0, system.pack(), tapedrive::ID),
            pda(archive_address, archive.pack(), tapedrive::ID),
            pda(epoch_pda(prev).0, prev_epoch_data.pack(), tapedrive::ID),
            pda(node_address, node.pack(), tapedrive::ID),
            pda(history_address, history_tape.pack(), tapedrive::ID),
            slot_hashes_account(),
        ];

        test_env().process_instruction(
            &instruction,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(archive_address))
                    .data(Archive {
                        rewards_paid: paid,
                        ..archive
                    }.pack().as_ref())
                    .build(),
            ],
        );
    }
}
