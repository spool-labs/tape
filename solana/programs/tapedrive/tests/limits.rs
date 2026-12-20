//! Measures every instruction that works on seats at its worst case
//!
//! Each case runs at the bounds that still set its size: the widest group,
//! the most live groups and the height of the assignment tree. The test
//! prints one table and fails when a row passes a limit or its budget, or
//! when an instruction's reading moves with the number of joined nodes.
//!
//! One cost has no bound to run at: every address the program derives
//! costs 1,500 compute units for each bump it misses. The cases take their
//! addresses and messages as the seed gives them, and the budgets leave
//! room for missed bumps.
//!
//! Rerun it alone with:
//!
//! ```text
//! RUST_LOG=error make -C solana/programs test PROGRAMS=tapedrive \
//!     SBF_ARCH="v3 --test limits -- --nocapture"
//! ```

use std::slice;

use rand::rngs::StdRng;
use rand::SeedableRng;
use solana_account::Account;
use solana_hash::Hash as Blockhash;

use tape_api::program::prelude::*;
use tape_crypto::merkle::{create_proof_from_leaf_hashes, root_from_leaf_hashes};
use tape_crypto::Signer;
use tape_rpc_client::{sign_transaction, tx_wire_size, TxVersion, MAX_TRANSACTION_SIZE};
use tape_test::*;

/// The program asks for no larger heap, so every instruction gets this much.
const HEAP_LIMIT: u64 = entrypoint::HEAP_LENGTH as u64;

/// Every key comes from this seed, so the table reads the same on each run.
const SEED: u64 = 0x5EA7;

const WIDTH: u64 = MAX_GROUP_SIZE as u64;
const LAST_GROUP: GroupIndex = GroupIndex(MAX_LIVE_GROUPS - 1);

const PREV: EpochNumber = EpochNumber(9);
const CURR: EpochNumber = EpochNumber(10);
const NEXT: EpochNumber = EpochNumber(11);
const GENESIS: EpochNumber = EpochNumber(0);
const FIRST: EpochNumber = EpochNumber(1);
const SECOND: EpochNumber = EpochNumber(2);

const STAKE: Coin<TAPE> = TAPE(1_000);
const CANCELLED: Coin<TAPE> = TAPE(1);
const UNSTAKED: ShareAmount = ShareAmount(1);
const COMMISSION_RATE: BasisPoints = BasisPoints(1_000);
const LAMPORTS: u64 = 1_000_000_000;
const GROUP_SIZE: StorageUnits = StorageUnits(2 * StorageUnits::GB);
const BLACKLISTED: StorageUnits = StorageUnits(5 * StorageUnits::MB);
const NONCE: Hash = Hash([0x4E; 32]);
const ROOT: Hash = Hash([0x52; 32]);
const SLOT_HASH: [u8; 32] = [0x42; 32];

// One instruction, the accounts it runs over and the keys that sign it, with
// the fee payer first.
struct Case {
    instruction: &'static str,
    name: String,
    budget: u32,
    ix: Instruction,
    accounts: Vec<(Pubkey, Account)>,
    signers: Vec<Keypair>,
}

// What one case used, as a row of the table.
struct Row {
    instruction: &'static str,
    name: String,
    budget: u32,
    compute: u64,
    heap: u64,
    transaction: usize,
}

// The counters an epoch keeps for the nodes that joined it.
#[derive(Clone, Copy)]
struct Joined {
    count: u64,
    stake: Coin<TAPE>,
}

// every instruction that works on seats stays inside the compute, heap and
// transaction limits at its worst case, and none moves with the joined count
#[test]
fn limits() {
    let mut env = measuring_env();
    let mut rows = Vec::new();

    let joined = get_joined_samples(0);
    let joining = get_joined_samples(1);

    let now = env.now();
    let mut commits = Vec::new();
    for sample in joined {
        commits.push(commit_epoch(sample, now));
    }
    let finalizes = [
        finalize_group("one group of holders", WIDTH, 0),
        finalize_group("largest cap and holders", u64::MAX, u64::MAX - WIDTH),
    ];
    let landing_vote = vote_assignment("lands", MAX_LIVE_GROUPS - 1);

    rows.extend(measure_flat(&mut env, &joining.map(join_committee)));
    rows.extend(measure_flat(&mut env, &commits));
    rows.push(measure(&mut env, &propose_assignment()));
    rows.push(measure(&mut env, &landing_vote));
    rows.push(measure(&mut env, &vote_assignment("records", 0)));
    rows.extend(measure_flat(&mut env, &finalizes));
    rows.extend(measure_flat(&mut env, &joined.map(land_eviction)));
    rows.push(measure(&mut env, &record_eviction()));
    rows.push(measure(&mut env, &propose_standby()));
    rows.push(measure(&mut env, &land_standby()));
    rows.push(measure(&mut env, &record_standby()));
    rows.extend(measure_flat(&mut env, &joined.map(advance_epoch)));
    rows.extend(measure_flat(&mut env, &joined.map(advance_pool)));
    rows.push(measure(&mut env, &set_vote_authority()));
    let saved_slot = env.slot();
    let propose_slot = tape_core::block::DEFAULT_CLOSE_GRACE_SLOTS + 1;
    env.set_slot(propose_slot);
    rows.push(measure(&mut env, &propose_block(propose_slot)));
    env.set_slot(saved_slot);
    rows.push(measure(&mut env, &stage_genesis_node()));
    rows.push(measure(&mut env, &start_network()));
    rows.push(measure(&mut env, &create_permission_new(now)));
    rows.push(measure(&mut env, &close_permission_active(now)));
    rows.push(measure(&mut env, &close_permission_closed_tape(now)));
    rows.push(measure(&mut env, &register_reader_create()));
    rows.push(measure(&mut env, &register_reader_update(now)));
    rows.push(measure(&mut env, &close_reader(now)));
    rows.push(measure(&mut env, &rotate_tape_key()));

    print_table(&rows);

    for row in &rows {
        let label = format!("{} ({})", row.instruction, row.name);
        let compute_limit = u64::from(MAX_COMPUTE_UNIT_LIMIT);

        assert!(row.compute <= compute_limit, "{label} compute");
        assert!(row.compute <= u64::from(row.budget), "{label} budget");
        assert!(row.heap > 0, "{label} heap was not read");
        assert!(row.heap <= HEAP_LIMIT, "{label} heap");
        assert!(row.transaction <= MAX_TRANSACTION_SIZE, "{label} bytes");
    }
}

// Runs the same call over each case and expects one reading from all of them.
fn measure_flat(env: &mut TestEnv, cases: &[Case]) -> Vec<Row> {
    let mut rows = Vec::with_capacity(cases.len());
    for case in cases {
        rows.push(measure(env, case));
    }

    for row in &rows {
        let instruction = row.instruction;

        assert_eq!(row.compute, rows[0].compute, "{instruction} compute moved");
        assert_eq!(row.heap, rows[0].heap, "{instruction} heap moved");
    }

    rows
}

fn measure(env: &mut TestEnv, case: &Case) -> Row {
    let limit = u64::from(MAX_COMPUTE_UNIT_LIMIT);
    let (result, logs) = env.measure(&case.ix, &case.accounts, limit);

    assert!(
        result.program_result.is_ok(),
        "{} ({}): {:?} {:?}",
        case.instruction,
        case.name,
        result.program_result,
        logs,
    );

    Row {
        instruction: case.instruction,
        name: case.name.clone(),
        budget: case.budget,
        compute: result.compute_units_consumed,
        heap: env.heap_peak(),
        transaction: get_transaction_len(case),
    }
}

// The signed v1 transaction a node sends for the case, which carries the
// compute limit and the loaded data limit in its header.
fn get_transaction_len(case: &Case) -> usize {
    let mut cosigners: Vec<&dyn Signer> = Vec::new();
    for signer in &case.signers[1..] {
        cosigners.push(signer);
    }

    let transaction = sign_transaction(
        &case.signers[0],
        &cosigners,
        case.budget,
        slice::from_ref(&case.ix),
        Blockhash::default(),
        TxVersion::Auto,
    )
    .expect("a transaction inside the size limit");

    tx_wire_size(&transaction).expect("transaction size")
}

// cargo test-sbf drops the test's stdout, so the table goes to stderr
fn print_table(rows: &[Row]) {
    eprintln!();
    eprintln!(
        "{:<18}{:<34}{:>10}{:>10}{:>8}{:>8}",
        "instruction", "case", "compute", "budget", "heap", "bytes",
    );

    for row in rows {
        eprintln!(
            "{:<18}{:<34}{:>10}{:>10}{:>8}{:>8}",
            row.instruction,
            row.name,
            row.compute,
            row.budget,
            row.heap,
            row.transaction,
        );
    }

    eprintln!(
        "{:<18}{:<34}{:>10}{:>10}{:>8}{:>8}",
        "limit",
        "",
        MAX_COMPUTE_UNIT_LIMIT,
        "",
        HEAP_LIMIT,
        MAX_TRANSACTION_SIZE,
    );
}

// One group's worth of joins, one join for every spool of every live group,
// and the largest counters that still take `room` more joins.
fn get_joined_samples(room: u64) -> [Joined; 3] {
    let every_spool = WIDTH * MAX_LIVE_GROUPS;
    let largest = u64::MAX - room;

    [
        Joined { count: WIDTH, stake: TAPE(WIDTH * STAKE.0) },
        Joined { count: every_spool, stake: TAPE(every_spool * STAKE.0) },
        Joined { count: largest, stake: TAPE(u64::MAX - room * STAKE.0) },
    ]
}

// A first join for the next epoch by a node that sat in the current one, so
// the stale check and the seat write both run.
fn join_committee(joined: Joined) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let authority = Keypair::new(&mut rng);
    let (node_address, _) = node_pda(authority.address());

    let system = System {
        current_epoch: CURR,
        committee_size: joined.count,
        ..make_system()
    };
    let next_epoch = Epoch {
        joined_count: joined.count,
        joined_stake: joined.stake,
        ..make_epoch(NEXT, EpochPhase::Unknown)
    };

    let mut node = make_node(authority.address());
    node.latest_advance_epoch = PREV;
    node.set_seat(Seat::new(CURR, STAKE));

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(authority.address(), 0),
        make_account(system_pda().0, system.pack()),
        pack_epoch(make_epoch(CURR, EpochPhase::Active)),
        pack_epoch(next_epoch),
        make_account(node_address, node.pack()),
    ];

    Case {
        instruction: "JoinCommittee",
        name: format!("{} joined", joined.count),
        budget: JOIN_COMMITTEE_CU,
        ix: build_join_committee_ix(
            fee_payer.address(),
            authority.address(),
            node_address,
            CURR,
        ),
        accounts,
        signers: vec![fee_payer, authority],
    }
}

// A commit at the moment the epoch's duration has passed.
fn commit_epoch(joined: Joined, now: i64) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);

    let system = System {
        current_epoch: CURR,
        committee_size: joined.count,
        target_group_count: MAX_LIVE_GROUPS,
        live_group_count: MAX_LIVE_GROUPS,
        ..make_system()
    };
    let settings = make_settings();
    let curr_epoch = Epoch {
        start_time: now - settings.epoch_duration.0 as i64,
        preferences: settings,
        ..make_epoch(CURR, EpochPhase::Active)
    };
    let next_epoch = Epoch {
        joined_count: joined.count,
        joined_stake: joined.stake,
        ..make_epoch(NEXT, EpochPhase::Unknown)
    };

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        make_account(system_pda().0, system.pack()),
        pack_epoch(curr_epoch),
        pack_epoch(next_epoch),
        make_account(snapshot_tape_pda(PREV).0, Tape::snapshot(PREV).pack()),
        make_slot_hashes(),
    ];

    Case {
        instruction: "CommitEpoch",
        name: format!("{} joined", joined.count),
        budget: COMMIT_EPOCH_CU,
        ix: build_commit_epoch_ix(fee_payer.address(), CURR),
        accounts,
        signers: vec![fee_payer],
    }
}

// The Proposal account a proposal creates holds one bit for every current group.
fn propose_assignment() -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let vote_hash = hash_assignment_vote(&ROOT, &make_settings());

    let system = System { current_epoch: CURR, ..make_system() };
    let voting_epoch = Epoch {
        total_groups: MAX_LIVE_GROUPS,
        ..make_epoch(CURR, EpochPhase::Closing)
    };

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        make_account(system_pda().0, system.pack()),
        pack_epoch(voting_epoch),
        pack_epoch(make_epoch(NEXT, EpochPhase::Unknown)),
        empty(assignment_proposal_pda(CURR, NEXT, vote_hash).0),
        system_program(),
    ];

    Case {
        instruction: "ProposeAssignment",
        name: format!("{MAX_LIVE_GROUPS} groups"),
        budget: PROPOSE_ASSIGNMENT_CU,
        ix: build_propose_assignment_ix(fee_payer.address(), CURR, vote_hash),
        accounts,
        signers: vec![fee_payer],
    }
}

// The crossing spool of the last group votes after `signed_groups` other groups.
// The vote lands when they are all the others.
fn vote_assignment(name: &str, signed_groups: u64) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let (keys, group) = make_signing_group(&mut rng);

    let settings = make_settings();
    let vote_hash = hash_assignment_vote(&ROOT, &settings);
    let proposal_address = assignment_proposal_pda(CURR, NEXT, vote_hash).0;
    let (vote_address, _) = vote_pda(proposal_address, LAST_GROUP);

    let system = System { current_epoch: CURR, ..make_system() };
    let threshold = system.thresholds().expect("thresholds").assignment as usize;
    let signer_idx = threshold - 1;
    let pre_members: Vec<usize> = (0..signer_idx).collect();

    let voting_epoch = Epoch {
        total_groups: MAX_LIVE_GROUPS,
        ..make_epoch(CURR, EpochPhase::Closing)
    };
    let target_epoch = Epoch {
        nonce: NONCE,
        joined_count: WIDTH,
        ..make_epoch(NEXT, EpochPhase::Unknown)
    };
    let proposal = Proposal {
        kind: VoteKind::Assignment as u64,
        hash: vote_hash,
        registered_by: fee_payer.address().into(),
        ..Proposal::zeroed()
    };
    let vote = Vote {
        proposal: proposal_address,
        group: LAST_GROUP,
        members: SpoolBitmap::from_indices(&pre_members),
    };
    let signer = keys.into_iter().nth(signer_idx).expect("signer");

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(signer.address(), 0),
        make_account(system_pda().0, system.pack()),
        pack_epoch(voting_epoch),
        pack_epoch(target_epoch),
        make_account(group_pda(CURR, LAST_GROUP).0, group.pack()),
        make_account(proposal_address, pack_proposal(proposal, signed_groups)),
        make_account(vote_address, vote.pack()),
        system_program(),
    ];

    Case {
        instruction: "VoteAssignment",
        name: format!("{name}, {MAX_LIVE_GROUPS} groups"),
        budget: VOTE_ASSIGNMENT_CU,
        ix: build_vote_assignment_ix(
            fee_payer.address(),
            signer.address(),
            CURR,
            vote_hash,
            LAST_GROUP,
            signer_idx as u64,
            ROOT,
            settings,
        ),
        accounts,
        signers: vec![fee_payer, signer],
    }
}

// The last group of a full assignment tree, whose members are all different
// nodes with no spool yet, so the Group account is created and every seat
// makes a new holder.
fn finalize_group(name: &str, committee_size: u64, active_count: u64) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);

    let members = make_close_addresses();
    let payload = AssignmentGroupPayload::new(
        LAST_GROUP,
        members,
        GROUP_SIZE,
        [BLACKLISTED; MAX_GROUP_SIZE],
    );

    let mut leaves = Vec::with_capacity(MAX_LIVE_GROUPS as usize);
    for group in 0..MAX_LIVE_GROUPS {
        let group = GroupIndex(group);
        leaves.push(AssignmentGroupPayload { group, ..payload }.hash());
    }
    let root = root_from_leaf_hashes::<ASSIGNMENT_TREE_HEIGHT>(&leaves);
    let proof = create_proof_from_leaf_hashes::<ASSIGNMENT_TREE_HEIGHT>(
        &leaves,
        LAST_GROUP.0 as usize,
    )
    .expect("assignment proof")
    .try_into()
    .expect("proof length");

    let system = System {
        current_epoch: CURR,
        committee_size,
        target_group_count: MAX_LIVE_GROUPS,
        ..make_system()
    };
    let target_epoch = Epoch {
        assignment_hash: root,
        total_groups: LAST_GROUP.0,
        active_count,
        ..make_epoch(NEXT, EpochPhase::Unknown)
    };

    let mut node = Node::zeroed();
    node.set_seat(Seat::new(NEXT, STAKE));

    let mut accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        make_account(system_pda().0, system.pack()),
        pack_epoch(target_epoch),
        empty(group_pda(NEXT, LAST_GROUP).0),
        system_program(),
    ];
    for member in members {
        accounts.push(make_account(member, node.pack()));
    }

    Case {
        instruction: "FinalizeGroup",
        name: name.to_string(),
        budget: FINALIZE_GROUP_CU,
        ix: build_finalize_group_ix(
            fee_payer.address(),
            NEXT,
            payload,
            proof,
            system.code().expect("profile"),
        ),
        accounts,
        signers: vec![fee_payer],
    }
}

// The vote that lands an eviction among every live group.
fn land_eviction(joined: Joined) -> Case {
    let mut landing_groups = 1;
    while !is_supermajority(landing_groups, MAX_LIVE_GROUPS) {
        landing_groups += 1;
    }
    let name = format!("lands, {} joined", joined.count);

    vote_eviction(name, joined, landing_groups - 1)
}

fn record_eviction() -> Case {
    let [joined, ..] = get_joined_samples(0);
    let name = format!("records, {} joined", joined.count);

    vote_eviction(name, joined, 0)
}

// The crossing spool of the last group votes after `signed_groups` other groups,
// against a node that joined the target epoch and has a seat to give up.
fn vote_eviction(name: String, joined: Joined, signed_groups: u64) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let authority = Keypair::new(&mut rng);
    let (node_address, _) = node_pda(authority.address());
    let (keys, group) = make_signing_group(&mut rng);

    let proposal_address = eviction_proposal_pda(CURR, NEXT, node_address).0;
    let (vote_address, _) = vote_pda(proposal_address, LAST_GROUP);

    let system = System {
        current_epoch: CURR,
        committee_size: joined.count,
        ..make_system()
    };
    let threshold = system.thresholds().expect("thresholds").evict as usize;
    let signer_idx = threshold - 1;
    let pre_members: Vec<usize> = (0..signer_idx).collect();

    let voting_epoch = Epoch {
        nonce: NONCE,
        total_groups: MAX_LIVE_GROUPS,
        ..make_epoch(CURR, EpochPhase::Active)
    };
    let target_epoch = Epoch {
        joined_count: joined.count,
        joined_stake: joined.stake,
        ..make_epoch(NEXT, EpochPhase::Unknown)
    };

    let mut node = make_node(authority.address());
    node.set_seat(Seat::new(CURR, STAKE));
    node.set_seat(Seat::new(NEXT, STAKE));

    let proposal = Proposal {
        kind: VoteKind::Eviction as u64,
        hash: eviction_vote_hash(node_address),
        registered_by: fee_payer.address().into(),
        ..Proposal::zeroed()
    };
    let vote = Vote {
        proposal: proposal_address,
        group: LAST_GROUP,
        members: SpoolBitmap::from_indices(&pre_members),
    };
    let signer = keys.into_iter().nth(signer_idx).expect("signer");

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(signer.address(), 0),
        make_account(system_pda().0, system.pack()),
        pack_epoch(voting_epoch),
        pack_epoch(target_epoch),
        make_account(group_pda(CURR, LAST_GROUP).0, group.pack()),
        make_account(proposal_address, pack_proposal(proposal, signed_groups)),
        make_account(vote_address, vote.pack()),
        make_account(node_address, node.pack()),
        system_program(),
    ];

    Case {
        instruction: "VoteEviction",
        name,
        budget: VOTE_EVICTION_CU,
        ix: build_vote_eviction_ix(
            fee_payer.address(),
            signer.address(),
            CURR,
            node_address,
            LAST_GROUP,
            signer_idx as u64,
        ),
        accounts,
        signers: vec![fee_payer, signer],
    }
}

// The Proposal account a standby proposal creates holds one bit for every live group.
fn propose_standby() -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let standby = Keypair::new(&mut rng).address();
    let spool = LAST_GROUP.spool_at(MAX_GROUP_SIZE - 1);
    let vote_hash = standby_vote_hash(standby, spool);

    let system = System { current_epoch: CURR, ..make_system() };
    let voting_epoch = Epoch {
        total_groups: MAX_LIVE_GROUPS,
        ..make_epoch(CURR, EpochPhase::Active)
    };

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        make_account(system_pda().0, system.pack()),
        pack_epoch(voting_epoch),
        empty(standby_proposal_pda(CURR, NEXT, vote_hash).0),
        system_program(),
    ];

    Case {
        instruction: "ProposeStandby",
        name: format!("{MAX_LIVE_GROUPS} groups"),
        budget: PROPOSE_STANDBY_CU,
        ix: build_propose_standby_ix(fee_payer.address(), CURR, standby, spool),
        accounts,
        signers: vec![fee_payer],
    }
}

// The vote that lands a standby among every live group.
fn land_standby() -> Case {
    let mut landing_groups = 1;
    while !is_supermajority(landing_groups, MAX_LIVE_GROUPS) {
        landing_groups += 1;
    }

    vote_standby("lands", landing_groups - 1)
}

fn record_standby() -> Case {
    vote_standby("records", 0)
}

// The crossing spool of the last group votes on a standby vote after `signed_groups` other groups.
fn vote_standby(name: &str, signed_groups: u64) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let standby = Keypair::new(&mut rng).address();
    let spool = LAST_GROUP.spool_at(MAX_GROUP_SIZE - 1);
    let (keys, group) = make_signing_group(&mut rng);

    let vote_hash = standby_vote_hash(standby, spool);
    let proposal_address = standby_proposal_pda(CURR, NEXT, vote_hash).0;
    let (vote_address, _) = vote_pda(proposal_address, LAST_GROUP);

    let system = System { current_epoch: CURR, ..make_system() };
    let threshold = system.thresholds().expect("thresholds").evict as usize;
    let signer_idx = threshold - 1;
    let pre_members: Vec<usize> = (0..signer_idx).collect();

    let voting_epoch = Epoch {
        nonce: NONCE,
        total_groups: MAX_LIVE_GROUPS,
        ..make_epoch(CURR, EpochPhase::Active)
    };
    let proposal = Proposal {
        kind: VoteKind::Standby as u64,
        hash: vote_hash,
        registered_by: fee_payer.address().into(),
        ..Proposal::zeroed()
    };
    let vote = Vote {
        proposal: proposal_address,
        group: LAST_GROUP,
        members: SpoolBitmap::from_indices(&pre_members),
    };
    let signer = keys.into_iter().nth(signer_idx).expect("signer");

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(signer.address(), 0),
        make_account(system_pda().0, system.pack()),
        pack_epoch(voting_epoch),
        make_account(group_pda(CURR, LAST_GROUP).0, group.pack()),
        make_account(proposal_address, pack_proposal(proposal, signed_groups)),
        make_account(vote_address, vote.pack()),
        system_program(),
    ];

    Case {
        instruction: "VoteStandby",
        name: format!("{name}, {MAX_LIVE_GROUPS} groups"),
        budget: VOTE_STANDBY_CU,
        ix: build_vote_standby_ix(
            fee_payer.address(),
            signer.address(),
            CURR,
            standby,
            spool,
            LAST_GROUP,
            signer_idx as u64,
        ),
        accounts,
        signers: vec![fee_payer, signer],
    }
}

// An advance that releases the largest subsidy, out of the epoch whose
// advance splits a row in every tier of the archive schedule.
fn advance_epoch(joined: Joined) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);

    let curr = get_split_epoch();
    let next = curr.next();
    let candidate = next.next();

    let (archive_address, _) = archive_pda();
    let (subsidy_address, _) = subsidy_pda();

    let system = System {
        current_epoch: curr,
        committee_size: joined.count,
        target_group_count: MAX_LIVE_GROUPS,
        live_group_count: MAX_LIVE_GROUPS,
        ..make_system()
    };
    let archive = Archive {
        schedule: EpochSchedule::new_at(curr),
        subsidy_decay_bps: MAX_SUBSIDY_DECAY_BPS,
        rewards_pool: STAKE,
        ..Archive::zeroed()
    };
    let next_epoch = Epoch {
        total_groups: MAX_LIVE_GROUPS,
        nonce: NONCE,
        assignment_hash: ROOT,
        joined_count: joined.count,
        joined_stake: joined.stake,
        active_count: joined.count,
        preferences: make_settings(),
        ..make_epoch(next, EpochPhase::Unknown)
    };

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        make_account(system_pda().0, system.pack()),
        make_account(archive_address, archive.pack()),
        token(archive_ata().0, archive_address, 0),
        pack_epoch(make_epoch(curr, EpochPhase::Closing)),
        pack_epoch(next_epoch),
        pack_epoch(make_epoch(candidate, EpochPhase::Unknown)),
        empty(subsidy_address),
        token(subsidy_ata().0, subsidy_address, u64::MAX),
        mint(u64::MAX),
        token_program(),
    ];

    Case {
        instruction: "AdvanceEpoch",
        name: format!("{} joined", joined.count),
        budget: ADVANCE_EPOCH_CU,
        ix: build_advance_epoch_ix(fee_payer.address(), curr),
        accounts,
        signers: vec![fee_payer],
    }
}

// The archive schedule splits one row in each tier that grows on an advance,
// so this finds the epoch whose advance grows every tier but the last. Every
// layout comes up within `1 << SCHEDULE_TIERS` epochs.
fn get_split_epoch() -> EpochNumber {
    let mut widest = EpochNumber(0);
    let mut most = 0;

    for epoch in 0..(1u64 << SCHEDULE_TIERS) {
        let epoch = EpochNumber(epoch);
        let old = ScheduleLayout::try_new(epoch).expect("layout");
        let new = ScheduleLayout::try_new(epoch.next()).expect("layout");

        let splits = old.splits(&new).count();
        if splits > most {
            most = splits;
            widest = epoch;
        }
    }
    assert_eq!(most, SCHEDULE_TIERS - 1);

    widest
}

// A node with a seat for the previous epoch takes its share of the largest
// rewards pool and closes its rate span into its history tape, with every
// schedule of its pool full and due.
fn advance_pool(joined: Joined) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let authority = Keypair::new(&mut rng);
    let (node_address, _) = node_pda(authority.address());
    let (history_address, _) = history_pda(node_address);

    let system = System {
        current_epoch: CURR,
        committee_size: joined.count,
        target_group_count: MAX_LIVE_GROUPS,
        live_group_count: MAX_LIVE_GROUPS,
        ..make_system()
    };
    let archive = Archive { rewards_pool: TAPE(u64::MAX), ..Archive::zeroed() };
    let prev_epoch = Epoch {
        total_groups: MAX_LIVE_GROUPS,
        total_assigned: StorageUnits(GROUP_SIZE.0 * WIDTH * MAX_LIVE_GROUPS),
        joined_count: joined.count,
        joined_stake: joined.stake,
        active_count: joined.count,
        ..make_epoch(PREV, EpochPhase::Completed)
    };

    let mut node = make_node(authority.address());
    node.latest_advance_epoch = PREV.prev();
    node.set_seat(Seat {
        spools: 1,
        assigned: GROUP_SIZE,
        blacklisted: BLACKLISTED,
        ..Seat::new(PREV, STAKE)
    });

    let schedule = &mut node.pool.schedule;
    for back in 0..EPOCH_VALUES as u64 {
        let epoch = EpochNumber(CURR.0 - back);
        schedule.stake(epoch, STAKE).expect("incoming stake");
        schedule.cancel(epoch, CANCELLED).expect("cancelled stake");
        schedule.unstake(epoch, UNSTAKED).expect("outgoing shares");
        schedule.set_commission(epoch, COMMISSION_RATE).expect("commission");
    }

    let history = Tape::history(node.id, CURR);
    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        make_account(system_pda().0, system.pack()),
        make_account(archive_pda().0, archive.pack()),
        pack_epoch(prev_epoch),
        make_account(node_address, node.pack()),
        make_account(history_address, history.pack()),
        make_slot_hashes(),
    ];

    Case {
        instruction: "AdvancePool",
        name: format!("{} joined", joined.count),
        budget: ADVANCE_POOL_CU,
        ix: build_advance_pool_ix(fee_payer.address(), node_address, CURR),
        accounts,
        signers: vec![fee_payer],
    }
}

fn set_vote_authority() -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let authority = Keypair::new(&mut rng);
    let (node_address, _) = node_pda(authority.address());
    let new_vote_auth = Keypair::new(&mut rng).address();

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(authority.address(), 0),
        make_account(node_address, make_node(authority.address()).pack()),
    ];

    Case {
        instruction: "SetVoteAuthority",
        name: "new key".to_string(),
        budget: SET_VOTE_AUTHORITY_CU,
        ix: build_set_vote_authority_ix(
            fee_payer.address(),
            authority.address(),
            node_address,
            new_vote_auth,
        ),
        accounts,
        signers: vec![fee_payer, authority],
    }
}

fn propose_block(slot: u64) -> Case {
    use tape_core::block::{
        scheduled_leader, BlockTrackEntry, DEFAULT_LEADER_WINDOW_SLOTS,
        MAX_BLOCK_PARENTS, MAX_TRACKS_PER_BLOCK,
    };

    let mut rng = StdRng::seed_from_u64(SEED);
    let (keys, group) = make_signing_group(&mut rng);
    let system = System {
        current_epoch: CURR,
        ..make_system()
    };
    let mut epoch = Epoch {
        nonce: NONCE,
        total_groups: MAX_LIVE_GROUPS,
        ..make_epoch(CURR, EpochPhase::Active)
    };
    epoch.preferences.leader_window_slots = DEFAULT_LEADER_WINDOW_SLOTS;

    let turn = slot / DEFAULT_LEADER_WINDOW_SLOTS;
    let leader = scheduled_leader(&NONCE, LAST_GROUP, turn, WIDTH as u8) as usize;
    let signer = keys.into_iter().nth(leader).expect("leader signer");

    let parents: Vec<Hash> = (0..MAX_BLOCK_PARENTS)
        .map(|i| Hash::from([(i + 1) as u8; 32]))
        .collect();
    let mask = tape_core::types::SpoolMask::first_n(14);
    let tracks: Vec<BlockTrackEntry> = (0..MAX_TRACKS_PER_BLOCK)
        .map(|i| BlockTrackEntry::new(Address::new([(i + 1) as u8; 32]), mask))
        .collect();
    let header = ProposeBlockHeader {
        epoch: CURR,
        group: LAST_GROUP,
        turn,
        receipts_root: Hash::from([0xAA; 32]),
        parent_count: parents.len() as u64,
        track_count: tracks.len() as u64,
    };

    let accounts = vec![
        sol(signer.address(), LAMPORTS),
        make_account(system_pda().0, system.pack()),
        pack_epoch(epoch),
        make_account(group_pda(CURR, LAST_GROUP).0, group.pack()),
    ];

    Case {
        instruction: "ProposeBlock",
        name: format!("{MAX_BLOCK_PARENTS} parents, {MAX_TRACKS_PER_BLOCK} tracks"),
        budget: PROPOSE_BLOCK_CU,
        ix: build_propose_block_ix(signer.address(), CURR, header, &parents, &tracks)
            .expect("propose ix"),
        accounts,
        signers: vec![signer],
    }
}

// A node staged again while a full group is staged, so its earlier seat
// comes off the counters before the new one goes on.
fn stage_genesis_node() -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let authority = Keypair::new(&mut rng);
    let (node_address, _) = node_pda(authority.address());

    let system = System { current_epoch: GENESIS, ..make_system() };
    let epoch = Epoch {
        joined_count: WIDTH,
        joined_stake: TAPE(WIDTH * STAKE.0),
        ..make_epoch(FIRST, EpochPhase::Unknown)
    };

    let mut node = make_node(authority.address());
    node.set_seat(Seat::new(FIRST, STAKE));

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(authority.address(), 0),
        make_account(system_pda().0, system.pack()),
        pack_epoch(epoch),
        make_account(node_address, node.pack()),
    ];

    Case {
        instruction: "StageGenesisNode",
        name: "staged again".to_string(),
        budget: DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT,
        ix: build_stage_genesis_node_ix(
            fee_payer.address(),
            authority.address(),
            node_address,
        ),
        accounts,
        signers: vec![fee_payer, authority],
    }
}

// A start that moves a subsidy, over nodes with one stake, so the order check
// compares every pair of neighbours by address.
fn start_network() -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let authority = Keypair::new(&mut rng);
    let authority_key = Pubkey::from(authority.address());

    let config = GenesisConfig {
        spool_groups: MAX_LIVE_GROUPS,
        ..GenesisConfig::localnet()
    };
    assert_eq!(config.committee_size, WIDTH);
    assert!(!config.subsidy_amount.is_zero());

    let system = System {
        current_epoch: GENESIS,
        committee_size: config.committee_size,
        target_group_count: config.spool_groups,
        min_epoch_duration: config.min_epoch_duration,
        max_epoch_duration: config.max_epoch_duration,
        ..make_system()
    };
    let archive = Archive {
        storage_capacity: config.storage_capacity,
        storage_price: config.storage_price,
        burn_fee_bps: config.burn_fee_bps,
        subsidy_decay_bps: config.subsidy_decay_bps,
        max_reservation_epochs: config.max_reservation_epochs,
        ..Archive::zeroed()
    };
    let epoch = Epoch {
        joined_count: WIDTH,
        joined_stake: TAPE(WIDTH * STAKE.0),
        ..make_epoch(FIRST, EpochPhase::Unknown)
    };

    let mut node = Node::zeroed();
    node.set_seat(Seat::new(FIRST, STAKE));

    let (subsidy_address, _) = subsidy_pda();
    let subsidy_amount = config.subsidy_amount.as_u64();
    let nodes = make_close_addresses();

    let mut accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(authority.address(), 0),
        token(ata_address(&authority_key), authority_key, subsidy_amount),
        make_account(system_pda().0, system.pack()),
        make_account(archive_pda().0, archive.pack()),
        pack_epoch(epoch),
        pack_epoch(make_epoch(SECOND, EpochPhase::Unknown)),
        empty(group_pda(FIRST, GroupIndex(0)).0),
        empty(subsidy_address),
        token(subsidy_ata().0, subsidy_address, 0),
        token_program(),
        system_program(),
        rent_sysvar(),
        make_slot_hashes(),
    ];
    for address in nodes {
        accounts.push(make_account(address, node.pack()));
    }

    Case {
        instruction: "StartNetwork",
        name: "one stake".to_string(),
        budget: DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT,
        ix: build_start_network_ix(
            fee_payer.address(),
            authority.address(),
            &config,
            &nodes,
        ),
        accounts,
        signers: vec![fee_payer, authority],
    }
}

fn create_permission_new(now: i64) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let authority = Keypair::new(&mut rng);
    let reader = Keypair::new(&mut rng).address();
    let key_hash = Hash([0x42; 32]);
    let (tape_address, _) = tape_pda(authority.address());
    let (permission_address, _) = permission_pda(tape_address, reader, key_hash);

    let system = System { current_epoch: CURR, ..make_system() };
    let tape = Tape {
        id: TapeNumber(7),
        authority: authority.address(),
        capacity: StorageUnits::mb(1000),
        active_epoch: PREV,
        expiry_epoch: NEXT,
        rewind_count: 1,
        encryption_index: 2,
        ..Tape::zeroed()
    };

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(authority.address(), 0),
        make_account(tape_address, tape.pack()),
        empty(permission_address),
        make_account(system_pda().0, system.pack()),
        system_program(),
    ];

    Case {
        instruction: "CreatePermission",
        name: "new pda".to_string(),
        budget: CREATE_PERMISSION_CU,
        ix: build_create_permission_ix(
            fee_payer.address(),
            authority.address(),
            tape_address,
            reader,
            key_hash,
            now + 3600,
        ),
        accounts,
        signers: vec![fee_payer, authority],
    }
}

fn close_permission_active(now: i64) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let authority = Keypair::new(&mut rng);
    let rent_payer = Keypair::new(&mut rng).address();
    let reader = Keypair::new(&mut rng).address();
    let key_hash = Hash([0x42; 32]);
    let (tape_address, _) = tape_pda(authority.address());
    let (permission_address, _) = permission_pda(tape_address, reader, key_hash);

    let tape = Tape {
        id: TapeNumber(7),
        authority: authority.address(),
        capacity: StorageUnits::mb(1000),
        active_epoch: PREV,
        expiry_epoch: NEXT,
        rewind_count: 1,
        encryption_index: 2,
        ..Tape::zeroed()
    };
    let permission = Permission {
        tape: tape_address,
        tape_number: tape.id,
        tape_rewind_count: tape.rewind_count,
        reader,
        key_hash,
        signer: authority.address(),
        rent_payer,
        expiry: now + 3600,
    };

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(authority.address(), 0),
        make_account(tape_address, tape.pack()),
        make_account(permission_address, permission.pack()),
        sol(rent_payer, 0),
    ];

    Case {
        instruction: "ClosePermission",
        name: "active operator".to_string(),
        budget: CLOSE_PERMISSION_CU,
        ix: build_close_permission_ix(
            fee_payer.address(),
            authority.address(),
            tape_address,
            permission_address,
            rent_payer,
        ),
        accounts,
        signers: vec![fee_payer, authority],
    }
}

fn close_permission_closed_tape(now: i64) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let authority = Keypair::new(&mut rng);
    let rent_payer = Keypair::new(&mut rng).address();
    let reader = Keypair::new(&mut rng).address();
    let key_hash = Hash([0x42; 32]);
    let (tape_address, _) = tape_pda(authority.address());
    let (permission_address, _) = permission_pda(tape_address, reader, key_hash);

    let permission = Permission {
        tape: tape_address,
        tape_number: TapeNumber(7),
        tape_rewind_count: 1,
        reader,
        key_hash,
        signer: authority.address(),
        rent_payer,
        expiry: now + 3600,
    };

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        empty(tape_address),
        make_account(permission_address, permission.pack()),
        sol(rent_payer, 0),
    ];

    Case {
        instruction: "ClosePermission",
        name: "closed tape".to_string(),
        budget: CLOSE_PERMISSION_CU,
        ix: build_close_permission_ix(
            fee_payer.address(),
            fee_payer.address(),
            tape_address,
            permission_address,
            rent_payer,
        ),
        accounts,
        signers: vec![fee_payer],
    }
}

fn rotate_tape_key() -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let authority = Keypair::new(&mut rng);
    let (tape_address, _) = tape_pda(authority.address());

    let system = System { current_epoch: CURR, ..make_system() };
    let tape = Tape {
        id: TapeNumber(7),
        authority: authority.address(),
        capacity: StorageUnits::mb(1000),
        active_epoch: PREV,
        expiry_epoch: NEXT,
        rewind_count: 1,
        encryption_index: 2,
        ..Tape::zeroed()
    };

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(authority.address(), 0),
        make_account(tape_address, tape.pack()),
        make_account(system_pda().0, system.pack()),
    ];

    Case {
        instruction: "RotateTapeKey",
        name: "operator".to_string(),
        budget: ROTATE_TAPE_KEY_CU,
        ix: build_rotate_tape_key_ix(
            fee_payer.address(),
            authority.address(),
            tape_address,
            tape.encryption_index,
        ),
        accounts,
        signers: vec![fee_payer, authority],
    }
}

fn register_reader_create() -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let reader = Keypair::new(&mut rng);
    let (pda_addr, _) = reader_pda(reader.address(), READER_ALG_MLKEM768);
    let ek = [0x42u8; MLKEM768_EK_BYTES];

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(reader.address(), 0),
        empty(pda_addr),
        system_program(),
    ];

    Case {
        instruction: "RegisterReader",
        name: "create".to_string(),
        budget: REGISTER_READER_CU,
        ix: build_register_reader_ix(
            fee_payer.address(),
            reader.address(),
            READER_ALG_MLKEM768,
            &ek,
        ),
        accounts,
        signers: vec![fee_payer, reader],
    }
}

fn register_reader_update(now: i64) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let reader = Keypair::new(&mut rng);
    let (pda_addr, _) = reader_pda(reader.address(), READER_ALG_MLKEM768);
    let old_ek = [0x11u8; MLKEM768_EK_BYTES];
    let existing = Reader {
        reader: reader.address(),
        alg: READER_ALG_MLKEM768,
        updated_at: now - 10,
        key: Tail::new(old_ek.len() as u64, old_ek.len() as u64),
    };
    let new_ek = [0x22u8; MLKEM768_EK_BYTES];

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(reader.address(), 0),
        make_account(pda_addr, existing.pack_with(&old_ek)),
        system_program(),
    ];

    Case {
        instruction: "RegisterReader",
        name: "update".to_string(),
        budget: REGISTER_READER_CU,
        ix: build_register_reader_ix(
            fee_payer.address(),
            reader.address(),
            READER_ALG_MLKEM768,
            &new_ek,
        ),
        accounts,
        signers: vec![fee_payer, reader],
    }
}

fn close_reader(now: i64) -> Case {
    let mut rng = StdRng::seed_from_u64(SEED);
    let fee_payer = Keypair::new(&mut rng);
    let reader = Keypair::new(&mut rng);
    let (pda_addr, _) = reader_pda(reader.address(), READER_ALG_MLKEM768);
    let ek = [0x33u8; MLKEM768_EK_BYTES];
    let existing = Reader {
        reader: reader.address(),
        alg: READER_ALG_MLKEM768,
        updated_at: now,
        key: Tail::new(ek.len() as u64, ek.len() as u64),
    };

    let accounts = vec![
        sol(fee_payer.address(), LAMPORTS),
        sol(reader.address(), 0),
        make_account(pda_addr, existing.pack_with(&ek)),
    ];

    Case {
        instruction: "CloseReader",
        name: "close".to_string(),
        budget: CLOSE_READER_CU,
        ix: build_close_reader_ix(fee_payer.address(), reader.address(), READER_ALG_MLKEM768),
        accounts,
        signers: vec![fee_payer, reader],
    }
}

// The widest network: every group has MAX_GROUP_SIZE spools.
fn make_system() -> System {
    let config = GenesisConfig::simnet();
    let system = System {
        min_epoch_duration: config.min_epoch_duration,
        max_epoch_duration: config.max_epoch_duration,
        ..permissionless_system()
    };
    assert_eq!(u64::from(system.code().expect("profile").n()), WIDTH);

    system
}

// A settings result inside the bounds, with the committee size, the group
// count and the subsidy decay at their ceilings.
fn make_settings() -> NodePreferences {
    NodePreferences {
        committee_size: u64::MAX,
        spool_groups: MAX_LIVE_GROUPS,
        subsidy_decay_bps: MAX_SUBSIDY_DECAY_BPS,
        ..NodePreferences::from(&GenesisConfig::simnet())
    }
}

fn make_epoch(epoch: EpochNumber, phase: EpochPhase) -> Epoch {
    Epoch {
        id: epoch,
        state: EpochState { phase: phase as u64, ..EpochState::zeroed() },
        ..Epoch::zeroed()
    }
}

// A staked storage node with no seat.
fn make_node(authority: Address) -> Node {
    Node {
        authority,
        pool: StakingPool {
            stake: STAKE,
            shares: ShareAmount(STAKE.0),
            commission_rate: COMMISSION_RATE,
            ..StakingPool::zeroed()
        },
        preferences: make_settings(),
        ..Node::zeroed()
    }
}

// The current epoch's last group with a vote_authority keypair from the seed on every spool.
fn make_signing_group(rng: &mut StdRng) -> (Vec<Keypair>, Group) {
    let mut group = Group {
        id: LAST_GROUP,
        epoch: CURR,
        size: GROUP_SIZE,
        ..Group::zeroed()
    };

    let mut keys = Vec::with_capacity(MAX_GROUP_SIZE);
    for position in 0..MAX_GROUP_SIZE {
        let key = Keypair::new(rng);
        group.spools[position] = Spool {
            node: Keypair::new(rng).address(),
            vote_authority: key.address(),
            ..Spool::zeroed()
        };
        keys.push(key);
    }

    (keys, group)
}

// The Proposal account of a vote from the current epoch on the next one, with a
// bit for every live group and the first `signed_groups` of them set.
fn pack_proposal(proposal: Proposal, signed_groups: u64) -> Vec<u8> {
    let bits = MAX_LIVE_GROUPS as usize;
    let mut bytes = vec![0u8; bytes_for_members(bits)];

    let mut bitmap = BitmapMut::new(&mut bytes, bits);
    for group in 0..signed_groups as usize {
        bitmap.set(group);
    }

    let len = bytes.len() as u64;
    let proposal = Proposal {
        voting_epoch: CURR,
        target_epoch: NEXT,
        bitmap: Tail::new(len, len),
        ..proposal
    };

    proposal.pack_with(&bytes)
}

// Addresses in ascending order that differ in their last byte only, so a
// comparison of any two reads every byte.
fn make_close_addresses() -> [Address; MAX_GROUP_SIZE] {
    let mut addresses = [Address::new([0xA5; 32]); MAX_GROUP_SIZE];
    for position in 0..MAX_GROUP_SIZE {
        let mut bytes = [0xA5; 32];
        bytes[31] = position as u8;
        addresses[position] = Address::new(bytes);
    }

    addresses
}

fn pack_epoch(epoch: Epoch) -> (Pubkey, Account) {
    make_account(epoch_pda(epoch.id).0, epoch.pack())
}

fn make_account(address: Address, data: Vec<u8>) -> (Pubkey, Account) {
    pda(address, data, tapedrive::ID)
}

// The slot hashes sysvar with the one entry the program reads.
fn make_slot_hashes() -> (Pubkey, Account) {
    let mut data = vec![0u8; 48];
    data[0] = 1;
    data[16..48].copy_from_slice(&SLOT_HASH);

    let account = Account {
        lamports: 1,
        data,
        owner: sysvar::ID,
        executable: false,
        rent_epoch: 0,
    };

    (sysvar::slot_hashes::ID, account)
}
