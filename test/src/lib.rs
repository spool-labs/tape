use std::cell::RefCell;
use std::env;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tape_api::program::prelude::*;
use tape_api::program;
use tape_core::system::Spool;
use mollusk_svm::{
    program::{keyed_account_for_system_program, loader_keys::{LOADER_V2, LOADER_V3}},
    result::{Config as CheckConfig, InstructionResult},
    sysvar::Sysvars,
    InvocationInspectCallback, Mollusk,
};
use solana_program_runtime::invoke_context::{Executable, InvokeContext, RegisterTrace};
use solana_program_runtime::solana_sbpf::ebpf;
use solana_svm_log_collector::LogCollector;
use solana_transaction_context::instruction::InstructionContext;
use solana_transaction_context::instruction_accounts::InstructionAccount;

use mollusk_svm_programs_token::{
    associated_token as spl_ata_program,
    token as spl_token_program,
};

use solana_account::Account;
use solana_instruction::Instruction;
use solana_message::SanitizedMessage;
use solana_program_option::COption;
use solana_program_pack::Pack;
use solana_pubkey::Pubkey;
use solana_rent::Rent;
use solana_system_interface::program as system_program;
use solana_transaction_status_client_types::InnerInstruction;

pub const DEFAULT_LOADER_KEY: Pubkey = LOADER_V3;
use pretty_hex::*;

use spl_associated_token_account::get_associated_token_address;
use spl_token::state::{
    Account as Token,
    AccountState as TokenAccountStateEnum,
    Mint,
};

// Re-export checks
pub use mollusk_svm::result::Check;

/// Seconds per epoch used by tests. Stored in `Epoch.preferences.epoch_duration`
/// (via test fixtures) and used to drive the commit gate at
/// `solana/programs/tapedrive/src/epoch/commit.rs:50`.
pub const TEST_EPOCH_DURATION: EpochDuration = EpochDuration(20);

/// Lower bound on aggregated epoch_duration written to System at StartNetwork
/// in test flows. Production picks its own (e.g. 2 days).
pub const TEST_MIN_EPOCH_DURATION: EpochDuration = EpochDuration(10);

/// Upper bound on aggregated epoch_duration written to System at StartNetwork
/// in test flows. Production picks its own (e.g. 14 days).
pub const TEST_MAX_EPOCH_DURATION: EpochDuration = EpochDuration(200);

/// Slots between challenge rounds used by tests. Stored in
/// `Epoch.preferences.challenge_cadence` (via test fixtures).
pub const TEST_CHALLENGE_CADENCE: u64 = 5;

/// Mollusk keeps a register trace only when this is set as it is built.
const TRACE_SWITCH: &str = "SBF_TRACE_DIR";

/// A register trace row holds r0 to r10 and then the program counter.
const TRACE_PC: usize = 11;

// Helpers for constructing test accounts.

pub fn sol(key: impl Into<Pubkey>, lamports: u64) -> (Pubkey, Account) {
    let key = key.into();

    (key, Account {
        lamports,
        data: vec![],
        owner: system_program::ID,
        executable: false,
        rent_epoch: 0,
    })
}

pub fn pda(key: impl Into<Pubkey>, data: Vec<u8>, program: impl Into<Pubkey>) -> (Pubkey, Account) {
    let key = key.into();
    let program = program.into();

    (key, Account {
        lamports: rent(data.len()),
        data,
        owner: program,
        executable: false,
        rent_epoch: 0,
    })
}

pub fn rent(space: usize) -> u64 {
    Rent::default().minimum_balance(space)
}

pub fn rent_token() -> u64 {
    rent(Token::LEN)
}

pub fn rent_mint() -> u64 {
    rent(Mint::LEN)
}

pub fn empty(key: impl Into<Pubkey>) -> (Pubkey, Account) {
    let key = key.into();

    (key, Account::default())
}

/// A zeroed System for a permissionless network on tapenet's profile.
pub fn permissionless_system() -> System {
    System {
        profile: TAPENET_PROFILE.into(),
        trust_model: TrustModel::Permissionless.into(),
        ..System::zeroed()
    }
}

/// A zeroed System for a trusted cluster on the given profile.
pub fn trusted_system(profile: ErasureCode) -> System {
    System {
        profile: profile.into(),
        trust_model: TrustModel::Trusted.into(),
        ..System::zeroed()
    }
}

/// Build a full group of spools with fresh vote authorities, returning the
/// vote authority pubkeys alongside the group so tests can sign member votes
/// and block proposals.
pub fn make_group(epoch: EpochNumber, group_id: GroupIndex) -> (Vec<Pubkey>, Group) {
    make_group_of(epoch, group_id, TAPENET_PROFILE)
}

/// Build a group whose first n spools have fresh vote authorities, leaving the
/// rest zeroed as a network on that profile does.
pub fn make_group_of(
    epoch: EpochNumber,
    group_id: GroupIndex,
    profile: ErasureCode,
) -> (Vec<Pubkey>, Group) {
    let width = usize::from(profile.n());
    let mut group = Group::zeroed();
    group.epoch = epoch;
    group.id = group_id;
    group.size = StorageUnits::mb(50);

    let mut vote_authorities = Vec::with_capacity(width);
    for i in 0..width {
        let vote_auth = Pubkey::new_unique();
        let mut bytes = [0u8; 32];
        bytes[0] = (i as u8) + 1;
        let addr = Address::new(bytes);

        group.spools[i] = Spool {
            node: addr,
            vote_authority: vote_auth.into(),
            ..Spool::zeroed()
        };
        vote_authorities.push(vote_auth);
    }

    (vote_authorities, group)
}

/// Construct a pre-initialized `FeeVault` account holding `extra_lamports`
/// above its rent-exempt minimum.
pub fn fee_vault(vault_index: u8, extra_lamports: u64) -> (Pubkey, Account) {
    let (address, _) = fee_vault_pda(vault_index);
    let data = FeeVault { vault_index: u64::from(vault_index) }.pack();
    let lamports = rent(data.len()) + extra_lamports;

    (
        Pubkey::from(address),
        Account {
            lamports,
            data,
            owner: program::tapedrive::ID,
            executable: false,
            rent_epoch: 0,
        },
    )
}

pub fn ata_address(owner: &Pubkey) -> Pubkey {
    get_associated_token_address(owner, &MINT_ADDRESS.into())
}

pub fn ata(owner: impl Into<Pubkey>, amount: u64) -> (Pubkey, Account) {
    let owner = owner.into();
    let address = ata_address(&owner);
    token(address, owner, amount)
}

pub fn token(address: impl Into<Pubkey>, owner: impl Into<Pubkey>, amount: u64) -> (Pubkey, Account) {
    let address = address.into();
    let owner = owner.into();

    let state = Token {
        mint: MINT_ADDRESS.into(),
        owner,
        amount,
        delegate: COption::None,
        state: TokenAccountStateEnum::Initialized,
        is_native: COption::None,
        delegated_amount: 0,
        close_authority: COption::None,
    };

    let mut data = vec![0u8; Token::LEN];
    Token::pack(state, &mut data).unwrap();

    (address, Account {
        lamports: rent_token(),
        data,
        owner: spl_token_program::ID,
        executable: false,
        rent_epoch: 0,
    })
}

pub fn mint(supply: u64) -> (Pubkey, Account) {
    let mint_data = Mint {
        mint_authority: Some(Pubkey::from(TREASURY_ADDRESS)).into(),
        supply,
        decimals: TOKEN_DECIMALS,
        is_initialized: true,
        freeze_authority: None.into(),
    };

    let mut data = vec![0u8; Mint::LEN];
    Mint::pack(mint_data, &mut data).unwrap();

    (MINT_ADDRESS.into(), Account {
        lamports: rent_mint(),
        data,
        owner: spl_token_program::ID,
        executable: false,
        rent_epoch: 0,
    })
}

// Program and sysvar keyed accounts.

pub fn system_program() -> (Pubkey, Account) {
    keyed_account_for_system_program()
}

pub fn token_program() -> (Pubkey, Account) {
    spl_token_program::keyed_account()
}

pub fn ata_program() -> (Pubkey, Account) {
    spl_ata_program::keyed_account()
}

pub fn rent_sysvar() -> (Pubkey, Account) {
    Sysvars::default().keyed_account_for_rent_sysvar()
}

const METAPLEX_ELF : &[u8] = program_elf!("elfs/mpl_token_metadata.so");
pub fn mpl_program() -> (Pubkey, Account) {
    (
        program::metaplex::ID,
        mollusk_svm::program::create_program_account_loader_v2(METAPLEX_ELF)
    )
}

const TOKEN_ELF : &[u8] = program_elf!("../target/deploy/token.so");
pub fn tape_program() -> (Pubkey, Account) {
    let account = mollusk_svm::program::create_program_account_loader_v2(TOKEN_ELF);
    (program::token::ID, account)
}

const EXCHANGE_ELF : &[u8] = program_elf!("../target/deploy/exchange.so");
pub fn exchange_program() -> (Pubkey, Account) {
    let account = mollusk_svm::program::create_program_account_loader_v2(EXCHANGE_ELF);
    (program::exchange::ID, account)
}

const STAKING_ELF : &[u8] = program_elf!("../target/deploy/staking.so");
pub fn staking_program() -> (Pubkey, Account) {
    let account = mollusk_svm::program::create_program_account_loader_v2(STAKING_ELF);
    (program::staking::ID, account)
}

const TAPEDRIVE_ELF : &[u8] = program_elf!("../target/deploy/tapedrive.so");
pub fn tapedrive_program() -> (Pubkey, Account) {
    let account = mollusk_svm::program::create_program_account_loader_v2(TAPEDRIVE_ELF);
    (program::tapedrive::ID, account)
}

pub fn with_programs(programs: &[(&Pubkey, &'static [u8])]) -> TestEnv {
    let mut mollusk = Mollusk::default();

    mollusk.add_program_with_loader_and_elf(&program::exchange::ID, &DEFAULT_LOADER_KEY, EXCHANGE_ELF);
    mollusk.add_program_with_loader_and_elf(&program::staking::ID, &DEFAULT_LOADER_KEY, STAKING_ELF);
    mollusk.add_program_with_loader_and_elf(&program::tapedrive::ID, &DEFAULT_LOADER_KEY, TAPEDRIVE_ELF);
    mollusk.add_program_with_loader_and_elf(&program::token::ID, &DEFAULT_LOADER_KEY, TOKEN_ELF);

    mollusk.logger = Some(LogCollector::new_ref());

    spl_token_program::add_program(&mut mollusk);
    spl_ata_program::add_program(&mut mollusk);

    for (program_id, elf) in programs {
        mollusk.add_program_with_loader_and_elf(program_id, &LOADER_V2, elf);
    }

    TestEnv {
        mollusk,
        heap_peak: Arc::new(AtomicU64::new(0)),
        events: RefCell::new(Vec::new()),
    }
}

// Test environment

pub struct TestEnv {
    mollusk: Mollusk,
    heap_peak: Arc<AtomicU64>,
    events: RefCell<Vec<Vec<u8>>>,
}

impl TestEnv {
    pub fn process_instruction(
        &self,
        instruction: &Instruction,
        accounts: &[(Pubkey, Account)],
        checks: &[Check],
    ) {
        self.print_instruction(instruction);


        let result = self.run(instruction, accounts);

        println!("size:\t{:?}", wincode::serialize(instruction).unwrap().len());
        println!("cu:\t{:?}", result.compute_units_consumed);

        println!("logs:\n");
        if let Some(logger) = &self.mollusk.logger {
            let guard = logger.borrow();
            for log in guard.get_recorded_content() {
                println!("\t{}", log);
            }
        }

        result.run_checks(checks, &CheckConfig::default(), &self.mollusk);
    }

    /// Run instructions one after another over the same accounts, checking each
    pub fn process_chain(
        &self,
        instructions: &[(&Instruction, &[Check])],
        accounts: &[(Pubkey, Account)],
    ) {
        for (instruction, _) in instructions {
            self.print_instruction(instruction);
        }

        let mut accounts = accounts.to_vec();
        for (instruction, checks) in instructions {
            let result = self.run(instruction, &accounts);
            result.run_checks(checks, &CheckConfig::default(), &self.mollusk);

            if result.program_result.is_err() {
                break;
            }

            accounts = result.resulting_accounts;
        }
    }

    /// Run instructions as one transaction over the same accounts, and report
    /// whether every one of them succeeded
    pub fn process_transaction(
        &self,
        instructions: &[Instruction],
        accounts: &[(Pubkey, Account)],
    ) -> bool {
        let accounts = with_event_account(accounts);
        let result = self
            .mollusk
            .process_transaction_instructions(instructions, &accounts, None);

        let is_ok = result.program_result.is_ok();
        if let Some(message) = &result.message {
            if is_ok {
                for calls in &result.inner_instructions {
                    self.record_events(message, calls);
                }
            }
        }

        is_ok
    }

    /// Run one instruction quietly under a compute limit and return its logs
    pub fn measure(
        &mut self,
        instruction: &Instruction,
        accounts: &[(Pubkey, Account)],
        compute_limit: u64,
    ) -> (InstructionResult, Vec<String>) {
        let logger = LogCollector::new_ref();
        self.mollusk.logger = Some(logger.clone());
        self.mollusk.compute_budget.compute_unit_limit = compute_limit;

        let result = self.run(instruction, accounts);
        let logs = logger.borrow().get_recorded_content().to_vec();

        (result, logs)
    }

    /// Heap bytes the tapedrive program used in the last instruction, read on
    /// an environment from `measuring_env`
    pub fn heap_peak(&self) -> u64 {
        self.heap_peak.load(Ordering::Relaxed)
    }

    fn print_instruction(&self, instruction: &Instruction) {
        println!("\n");
        println!("--------------------------------------------------------------------------------");
        println!("Program: {}", instruction.program_id);

        if !instruction.data.is_empty() {
            let discriminator = instruction.data[0];

            let ix_type = if let Ok(instruction) = TapeInstruction::try_from(discriminator) {
                format!("TapeInstruction::{:?}", instruction)
            } else if let Ok(instruction) = StakingInstruction::try_from(discriminator) {
                format!("StakingInstruction::{:?}", instruction)
            } else if let Ok(instruction) = ExchangeInstruction::try_from(discriminator) {
                format!("ExchangeInstruction::{:?}", instruction)
            } else if let Ok(instruction) = TokenInstruction::try_from(discriminator) {
                format!("TokenInstruction::{:?}", instruction)
            } else {
                format!("Invalid (discriminator: {})", discriminator)
            };

            println!("\nix:\t{:?} ({})", ix_type, discriminator);
        }

        println!("accounts:");
        for (index, acc_meta) in instruction.accounts.iter().enumerate() {
            println!("\t{}: {:?}", index, acc_meta.pubkey);
        }

        println!("\ndata:\n\t{:?}", instruction.data);
        println!("\n\n{}\n", pretty_hex(&instruction.data));
    }

    /// The bytes of every event of one type that the instructions run so far emitted
    pub fn events_of(&self, event_type: EventType) -> Vec<Vec<u8>> {
        let mut events = Vec::new();

        for event in self.events.borrow().iter() {
            if event.first() == Some(&(event_type as u8)) {
                events.push(event.clone());
            }
        }

        events
    }

    // Runs one instruction and keeps the events it emitted if it succeeded.
    fn run(
        &self,
        instruction: &Instruction,
        accounts: &[(Pubkey, Account)],
    ) -> InstructionResult {
        let accounts = with_event_account(accounts);
        let result = self.mollusk.process_instruction(instruction, &accounts);

        if let Some(message) = &result.message {
            if result.program_result.is_ok() {
                self.record_events(message, &result.inner_instructions);
            }
        }

        result
    }

    // Keeps the data of each `Event` call the tapedrive program made to itself.
    fn record_events(&self, message: &SanitizedMessage, calls: &[InnerInstruction]) {
        let keys = message.account_keys();
        let mut events = self.events.borrow_mut();

        for inner in calls {
            let call = &inner.instruction;
            let program = keys.get(usize::from(call.program_id_index));
            if program != Some(&program::tapedrive::ID) {
                continue;
            }

            let Some((kind, event)) = call.data.split_first() else {
                continue;
            };
            if *kind == TapeInstruction::Event as u8 {
                events.push(event.to_vec());
            }
        }
    }

    pub fn now(&self) -> i64 {
        self.mollusk.sysvars.clock.unix_timestamp
    }

    pub fn slot(&self) -> u64 {
        self.mollusk.sysvars.clock.slot
    }

    pub fn set_slot(&mut self, slot: u64) {
        self.mollusk.sysvars.clock.slot = slot;
    }
}


pub fn test_env() -> TestEnv {
    with_programs(&[
        (&program::metaplex::ID, METAPLEX_ELF),
    ])
}

// Adds the event address account, which every instruction that emits an
// event takes.
fn with_event_account(accounts: &[(Pubkey, Account)]) -> Vec<(Pubkey, Account)> {
    let event_address = Pubkey::from(EVENT_ADDRESS);

    let mut has_event_account = false;
    for (key, _) in accounts {
        has_event_account |= *key == event_address;
    }

    let mut accounts = accounts.to_vec();
    if !has_event_account {
        accounts.push(empty(event_address));
    }

    accounts
}

/// A test environment that records the tapedrive program's heap use
pub fn measuring_env() -> TestEnv {
    env::set_var(TRACE_SWITCH, "");
    let mut measuring = test_env();
    env::remove_var(TRACE_SWITCH);

    // This takes the place of the callback that writes every trace to disk.
    let probe = HeapProbe { peak: Arc::clone(&measuring.heap_peak) };
    measuring.mollusk.invocation_inspect_callback = Box::new(probe);

    measuring
}

// Reads the program's heap use out of the register trace of each instruction.
struct HeapProbe {
    peak: Arc<AtomicU64>,
}

impl InvocationInspectCallback for HeapProbe {
    fn before_invocation(
        &self,
        _: &Mollusk,
        _: &Pubkey,
        _: &[u8],
        _: &[InstructionAccount],
        _: &mut InvokeContext,
        _: bool,
    ) {
        self.peak.store(0, Ordering::Relaxed);
    }

    fn after_invocation(&self, _: &Mollusk, invoke_context: &InvokeContext, _: bool) {
        let record = |context: InstructionContext,
                      executable: &Executable,
                      trace: RegisterTrace| {
            if context.get_program_key() == Ok(&program::tapedrive::ID) {
                let used = get_heap_used(executable, trace);
                self.peak.fetch_max(used, Ordering::Relaxed);
            }
        };

        invoke_context.iterate_vm_traces(&record);
    }
}

// The program's bump allocator keeps its position in the first word of the
// heap and moves it down from the end with every allocation, so the lowest
// position it stores gives the bytes in use.
fn get_heap_used(executable: &Executable, trace: RegisterTrace) -> u64 {
    let (_, text) = executable.get_text_bytes();
    let heap_start = entrypoint::HEAP_START_ADDRESS;
    let heap_end = heap_start + entrypoint::HEAP_LENGTH as u64;

    let mut lowest = heap_end;
    for registers in trace {
        let insn = ebpf::get_insn_unchecked(text, registers[TRACE_PC] as usize);
        if insn.opc != ebpf::ST_DW_REG {
            continue;
        }

        let base = registers[usize::from(insn.dst)];
        if base.wrapping_add_signed(i64::from(insn.off)) == heap_start {
            lowest = lowest.min(registers[usize::from(insn.src)]);
        }
    }

    heap_end - lowest
}

// ELF helpers

#[macro_export]
macro_rules! program_elf {
    ($relative_path:literal) => {
        include_bytes!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $relative_path))
    };
}
