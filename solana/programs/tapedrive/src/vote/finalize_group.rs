use tape_api::event::AssignmentFinalized;
use tape_api::program::prelude::*;
use tape_core::cert::verify_assignment_group_payload;

pub fn process_finalize_group(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = FinalizeGroup::try_from_bytes(data)?;
    let [
        fee_payer_info,
        system_info,
        target_epoch_info,
        group_info,
        system_program_info,
        event_info,
        program_info,
        node_infos @ ..,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;

    system_program_info
        .is_program(&system_program::ID)?;
    event_info
        .is_event()?;
    program_info
        .is_program(&tapedrive::ID)?;

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let target_epoch_id = args.epoch;
    let expected_target = system
        .current_epoch
        .checked_next()
        .ok_or(ProgramError::ArithmeticOverflow)?;

    if target_epoch_id != expected_target {
        return Err(TapeError::BadEpochId.into());
    }

    let target_epoch = target_epoch_info
        .is_writable()?
        .is_epoch(target_epoch_id)?
        .as_account_mut::<Epoch>(&tapedrive::ID)?;

    if !target_epoch.has_assignment_hash() {
        return Err(TapeError::UnexpectedState.into());
    }

    let group_id = args.payload.group();
    if group_id.0 >= system.target_group_count {
        return Err(TapeError::BadMember.into());
    }

    if target_epoch.total_groups >= system.target_group_count {
        return Err(TapeError::UnexpectedState.into());
    }

    if !verify_assignment_group_payload(
        &target_epoch.assignment_hash,
        &args.payload,
        &args.proof,
    ) {
        return Err(TapeError::BadProof.into());
    }

    // The payload is as wide as the widest group. A network reads the first n
    // entries and ignores the rest, whose bytes the voted root already fixes.
    let width = usize::from(system.code()?.n());
    if node_infos.len() != width {
        return Err(ProgramError::NotEnoughAccountKeys);
    }

    // Distinct members make the Node accounts below distinct too, since each
    // account has to sit at its member's address.
    require_unique(&args.payload.members[..width])?;

    let (group_address, bump) = group_pda(target_epoch_id, group_id);

    group_info
        .is_empty()?
        .is_writable()?
        .has_address(&group_address.into())?;

    create_program_account_with_bump::<Group>(
        group_info,
        system_program_info,
        fee_payer_info,
        &tapedrive::ID,
        &[GROUP, &target_epoch_id.pack(), &group_id.pack()],
        bump,
    )?;

    let group = group_info
        .as_account_mut::<Group>(&tapedrive::ID)?;

    group.id = group_id;
    group.epoch = target_epoch_id;
    group.size = args.payload.size;

    for i in 0..width {
        let node_info = &node_infos[i];
        let member = args.payload.members[i];

        let node_address: Address = (*node_info.key).into();
        if node_address != member {
            return Err(TapeError::BadMember.into());
        }

        let node = node_info
            .is_writable()?
            .as_account_mut::<Node>(&tapedrive::ID)?;

        group.spools[i] = Spool::new(
            member,
            node.metadata.bls_pubkey,
            node.metadata.network_address,
            node.metadata.network_tls,
        );

        // Only a node that joined the target epoch can be given a spool.
        let seat = node
            .get_seat_mut(target_epoch_id)
            .ok_or(TapeError::NoSeat)?;

        // A seat's first spool makes its node a holder. The committee size
        // caps how many nodes hold spools in an epoch.
        let is_new_holder = seat.spools == 0;
        target_epoch.holder_count = target_epoch
            .holder_count
            .checked_add(u64::from(is_new_holder))
            .ok_or(ProgramError::ArithmeticOverflow)?;

        if target_epoch.holder_count > system.committee_size {
            return Err(TapeError::CommitteeFull.into());
        }

        seat.spools = seat
            .spools
            .checked_add(1)
            .ok_or(TapeError::RewardsOverflow)?;

        seat.assigned = seat
            .assigned
            .checked_add(args.payload.size)
            .ok_or(TapeError::RewardsOverflow)?;

        if args.payload.blacklisted[i] > args.payload.size {
            return Err(TapeError::RewardsOverflow.into());
        }

        seat.blacklisted = seat
            .blacklisted
            .checked_add(args.payload.blacklisted[i])
            .ok_or(TapeError::RewardsOverflow)?;
    }

    target_epoch.total_groups = target_epoch
        .total_groups
        .checked_add(1)
        .ok_or(TapeError::RewardsOverflow)?;

    let group_total = args
        .payload
        .size
        .0
        .checked_mul(width as u64)
        .ok_or(TapeError::RewardsOverflow)?;

    target_epoch.total_assigned = StorageUnits(
        target_epoch
            .total_assigned
            .0
            .checked_add(group_total)
            .ok_or(TapeError::RewardsOverflow)?,
    );

    AssignmentFinalized {
        epoch: target_epoch_id,
        hash: target_epoch.assignment_hash,
        group: group_id,
        group_account: group_address,
        size: args.payload.size,
        total_groups: target_epoch.total_groups,
        total_assigned: target_epoch.total_assigned,
    }
    .emit(event_info, program_info)?;

    Ok(())
}

fn require_unique(members: &[Address]) -> ProgramResult {
    for i in 0..members.len() {
        for j in (i + 1)..members.len() {
            if members[i] == members[j] {
                return Err(TapeError::BadMember.into());
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::encoding::RSParams;
    use tape_core::types::network::NetworkAddress;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_crypto::merkle::{
        create_proof_from_leaf_hashes, root_from_leaf_hashes,
    };
    use tape_test::*;

    const CURRENT_EPOCH: EpochNumber = EpochNumber(12);
    const TARGET_EPOCH: EpochNumber = EpochNumber(13);
    const GROUP_ID: GroupIndex = GroupIndex(0);
    const TARGET_GROUPS: u64 = 2;
    const FIXED_ACCOUNTS: usize = 7;
    const NARROW: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));

    // One group's finalize. The defaults give every position a node that
    // joined the target epoch and holds no spool yet, on a network whose
    // committee size is one group wide. Each knob isolates one rule.
    struct Fixture {
        base: System,
        fee_payer: Pubkey,
        payload: AssignmentGroupPayload,
        addresses: Vec<Address>,
        nodes: Vec<Node>,
        epoch: Epoch,
        voted_root: Option<Hash>,
        node_owner: Pubkey,
        finalized: bool,
    }

    impl Fixture {
        fn new(base: System) -> Self {
            let width = usize::from(base.code().expect("profile").n());

            let mut members = [Address::new([0; 32]); MAX_GROUP_SIZE];
            let mut addresses = Vec::with_capacity(width);
            let mut nodes = Vec::with_capacity(width);
            for position in 0..width {
                let address = Address::new([position as u8 + 1; 32]);
                members[position] = address;
                addresses.push(address);
                nodes.push(joined_node(position));
            }

            Self {
                base: System {
                    current_epoch: CURRENT_EPOCH,
                    target_group_count: TARGET_GROUPS,
                    committee_size: width as u64,
                    ..base
                },
                fee_payer: Pubkey::new_unique(),
                payload: AssignmentGroupPayload::new(
                    GROUP_ID,
                    members,
                    StorageUnits::gb(2),
                    [StorageUnits::zero(); MAX_GROUP_SIZE],
                ),
                addresses,
                nodes,
                epoch: Epoch { id: TARGET_EPOCH, ..Epoch::zeroed() },
                voted_root: None,
                node_owner: tapedrive::ID,
                finalized: false,
            }
        }

        fn width(&self) -> usize {
            self.nodes.len()
        }

        fn root(&self) -> Hash {
            root_from_leaf_hashes::<ASSIGNMENT_TREE_HEIGHT>(&[self.payload.hash()])
        }

        // The target epoch before the finalize, with the voted root in place.
        // The root is the payload's unless a test sets another.
        fn target_epoch(&self) -> Epoch {
            let assignment_hash = self.voted_root.unwrap_or(self.root());

            Epoch { assignment_hash, ..self.epoch }
        }

        // The group account the finalize creates from the Node accounts.
        fn expected_group(&self) -> Group {
            let mut group = Group {
                id: GROUP_ID,
                epoch: TARGET_EPOCH,
                size: self.payload.size,
                ..Group::zeroed()
            };
            for position in 0..self.width() {
                let metadata = self.nodes[position].metadata;
                group.spools[position] = Spool::new(
                    self.addresses[position],
                    metadata.bls_pubkey,
                    metadata.network_address,
                    metadata.network_tls,
                );
            }

            group
        }

        // The Node account at a position after the finalize gave it one spool.
        fn expected_node(&self, position: usize) -> Node {
            let mut node = self.nodes[position];
            let seat = node.get_seat_mut(TARGET_EPOCH).expect("seat");
            seat.spools += 1;
            seat.assigned = StorageUnits(seat.assigned.0 + self.payload.size.0);
            seat.blacklisted =
                StorageUnits(seat.blacklisted.0 + self.payload.blacklisted[position].0);

            node
        }

        // Sends the finalize over the fixture's accounts and runs the checks.
        fn run(&self, checks: &[Check]) {
            let proof = create_proof_from_leaf_hashes::<ASSIGNMENT_TREE_HEIGHT>(
                &[self.payload.hash()],
                GROUP_ID.0 as usize,
            )
            .expect("assignment proof")
            .try_into()
            .expect("proof length");

            let mut instruction = build_finalize_group_ix(
                self.fee_payer.into(),
                TARGET_EPOCH,
                self.payload,
                proof,
                self.base.code().expect("profile"),
            );

            let (target_epoch_address, _) = epoch_pda(TARGET_EPOCH);
            let (group_address, _) = group_pda(TARGET_EPOCH, self.payload.group());

            // A second finalize finds the group account the first one made.
            let group_account = if self.finalized {
                pda(group_address, self.expected_group().pack(), tapedrive::ID)
            } else {
                empty(group_address)
            };

            let mut accounts = vec![
                sol(self.fee_payer, 1_000_000_000),
                pda(system_pda().0, self.base.pack(), tapedrive::ID),
                pda(target_epoch_address, self.target_epoch().pack(), tapedrive::ID),
                group_account,
                system_program(),
            ];

            // The accounts sent are the fixture's, which a test can point
            // away from the payload's members or cut short.
            instruction.accounts.truncate(FIXED_ACCOUNTS + self.width());
            let mut sent = Vec::with_capacity(self.width());
            for position in 0..self.width() {
                let key = Pubkey::from(self.addresses[position]);
                instruction.accounts[FIXED_ACCOUNTS + position].pubkey = key;
                if !sent.contains(&key) {
                    sent.push(key);
                    accounts.push(pda(key, self.nodes[position].pack(), self.node_owner));
                }
            }

            test_env().process_instruction(&instruction, &accounts, checks);
        }

        // Expects the finalize to land: the group account, one more spool on
        // every seat, and the epoch's totals with `holder_count` holders.
        fn lands(&self, holder_count: u64) {
            let width = self.width() as u64;
            let epoch_key = Pubkey::from(epoch_pda(TARGET_EPOCH).0);
            let group_key = Pubkey::from(group_pda(TARGET_EPOCH, GROUP_ID).0);

            let expected_epoch = Epoch {
                total_groups: self.epoch.total_groups + 1,
                total_assigned: StorageUnits(
                    self.epoch.total_assigned.0 + self.payload.size.0 * width,
                ),
                holder_count,
                ..self.target_epoch()
            }
            .pack();
            let expected_group = self.expected_group().pack();

            let mut node_keys = Vec::with_capacity(self.width());
            let mut expected_nodes = Vec::with_capacity(self.width());
            for position in 0..self.width() {
                node_keys.push(Pubkey::from(self.addresses[position]));
                expected_nodes.push(self.expected_node(position).pack());
            }

            let mut checks = vec![
                Check::success(),
                Check::account(&epoch_key)
                    .data(&expected_epoch)
                    .build(),
                Check::account(&group_key)
                    .owner(&tapedrive::ID)
                    .data(&expected_group)
                    .build(),
            ];
            for position in 0..self.width() {
                checks.push(
                    Check::account(&node_keys[position])
                        .data(&expected_nodes[position])
                        .build(),
                );
            }

            self.run(&checks);
        }

        fn fails(&self, error: TapeError) {
            self.run(&[Check::err(error.into())]);
        }
    }

    // a storage node with its own keys and address that joined the target epoch
    fn joined_node(position: usize) -> Node {
        let bls_pubkey = BlsPrivateKey::from_random().public_key().expect("pubkey");
        let mut node = Node {
            metadata: NodeMetadata {
                bls_pubkey,
                network_address: NetworkAddress::new_ipv4([10, 0, 0, position as u8 + 1], 9_000),
                network_tls: NetworkTlsPubkey::new_unique(),
                ..NodeMetadata::zeroed()
            },
            ..Node::zeroed()
        };
        node.set_seat(Seat::new(TARGET_EPOCH, TAPE(1_000)));

        node
    }

    // a finalize writes the group's entries from the Node accounts, one spool
    // on every seat, and the epoch's totals with n new holders
    #[test]
    fn finalize_group() {
        finalize_case(permissionless_system());
    }

    // a 3-of-4 cluster fills four positions, ignores the padding entries and
    // counts four spools of bytes
    #[test]
    fn narrow_group() {
        finalize_case(trusted_system(NARROW));
    }

    fn finalize_case(base: System) {
        let mut fixture = Fixture::new(base);
        fixture.payload.blacklisted[1] = StorageUnits::mb(5);

        fixture.lands(fixture.width() as u64);
    }

    // seats that already hold a spool take one more and add no holder, with
    // the holders at the committee size
    #[test]
    fn more_spools() {
        let mut fixture = Fixture::new(permissionless_system());
        let width = fixture.width() as u64;
        for node in &mut fixture.nodes {
            let seat = node.get_seat_mut(TARGET_EPOCH).expect("seat");
            seat.spools = 1;
            seat.assigned = StorageUnits::gb(1);
            seat.blacklisted = StorageUnits::mb(7);
        }
        fixture.epoch.total_groups = 1;
        fixture.epoch.total_assigned = StorageUnits(StorageUnits::gb(1).0 * width);
        fixture.epoch.holder_count = width;

        fixture.lands(width);
    }

    // a node that already holds a spool is counted as a holder once
    #[test]
    fn counted_once() {
        let mut fixture = Fixture::new(permissionless_system());
        let width = fixture.width() as u64;
        let seat = fixture.nodes[0].get_seat_mut(TARGET_EPOCH).expect("seat");
        seat.spools = 1;
        seat.assigned = StorageUnits::gb(1);
        fixture.epoch.total_groups = 1;
        fixture.epoch.holder_count = 1;

        fixture.lands(width);
    }

    // a group that would give spools to more nodes than the committee size is
    // refused
    #[test]
    fn past_cap() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.epoch.total_groups = 1;
        fixture.epoch.holder_count = 1;

        fixture.fails(TapeError::CommitteeFull);
    }

    // a node that never joined the target epoch can't be given a spool
    #[test]
    fn no_seat() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.nodes[2].clear_seat(TARGET_EPOCH);

        fixture.fails(TapeError::NoSeat);
    }

    // a seat left at the same position by an older epoch is no seat for the
    // target epoch
    #[test]
    fn old_seat() {
        let mut fixture = Fixture::new(permissionless_system());
        let older = EpochNumber(TARGET_EPOCH.0 - SEAT_COUNT as u64);
        fixture.nodes[2].set_seat(Seat::new(older, TAPE(1_000)));

        fixture.fails(TapeError::NoSeat);
    }

    // a Node account away from its member's address is refused
    #[test]
    fn wrong_node() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.addresses[2] = Address::new([0xEE; 32]);

        fixture.fails(TapeError::BadMember);
    }

    // a payload that lists one node at two positions is refused
    #[test]
    fn duplicate_member() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.payload.members[1] = fixture.payload.members[0];
        fixture.addresses[1] = fixture.addresses[0];

        fixture.fails(TapeError::BadMember);
    }

    // a group size whose total passes the counter's range is refused
    #[test]
    fn assigned_overflow() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.payload.size = StorageUnits((u64::MAX / MAX_GROUP_SIZE as u64) + 1);

        fixture.fails(TapeError::RewardsOverflow);
    }

    // a holder count at the counter's limit takes no new holder
    #[test]
    fn holder_overflow() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.epoch.holder_count = u64::MAX;

        fixture.run(&[Check::err(ProgramError::ArithmeticOverflow)]);
    }

    // a finalize for an epoch other than the next one is refused
    #[test]
    fn wrong_epoch() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.base.current_epoch = TARGET_EPOCH;

        fixture.fails(TapeError::BadEpochId);
    }

    // a finalize is refused until the assignment vote writes the root
    #[test]
    fn no_root() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.voted_root = Some(Hash::zeroed());

        fixture.fails(TapeError::UnexpectedState);
    }

    // a group id at the target group count is refused
    #[test]
    fn past_groups() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.payload.group = GroupIndex(TARGET_GROUPS);

        fixture.fails(TapeError::BadMember);
    }

    // a payload the voted root doesn't cover is refused
    #[test]
    fn bad_proof() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.voted_root = Some(Hash::new_unique());

        fixture.fails(TapeError::BadProof);
    }

    // one Node account short of n is refused
    #[test]
    fn short_accounts() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.addresses.pop();
        fixture.nodes.pop();

        fixture.run(&[Check::err(ProgramError::NotEnoughAccountKeys)]);
    }

    // a second finalize for the same group is refused
    #[test]
    fn second_finalize() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.epoch.total_groups = 1;
        fixture.finalized = true;

        fixture.run(&[Check::err(ProgramError::AccountAlreadyInitialized)]);
    }

    // a member whose account another program owns is refused
    #[test]
    fn foreign_node() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.node_owner = Pubkey::new_unique();

        fixture.run(&[Check::err(ProgramError::InvalidAccountOwner)]);
    }

    // a blacklisted amount above the group's spool size is refused
    #[test]
    fn over_blacklisted() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.payload.blacklisted[1] = StorageUnits(fixture.payload.size.0 + 1);

        fixture.fails(TapeError::RewardsOverflow);
    }
}
