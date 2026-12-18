use tape_api::instruction::TapeInstruction;
use tape_api::program::tapedrive::ID as TAPE_PROGRAM_ID;
use tape_core::encoding::ErasureCode;
use tape_crypto::address::Address;

use crate::error::ParseError;
use crate::event::{parse_event_data, TapedriveEvent};
use crate::instruction::{
    parse_raw_instruction, EmittedInstruction, ParsedInstruction, RawInstruction,
};
use crate::merge::merge;
use crate::wire;
use tape_crypto::tx::Txid;

/// Stack height of a transaction's own instructions
const TOP_LEVEL_HEIGHT: usize = 1;

/// Result of parsing a single transaction.
#[derive(Debug, Default)]
pub struct ParsedTransaction {
    /// Canonical transaction id, when available.
    pub tx_id: Option<Txid>,
    /// Each tapedrive instruction with its own events.
    pub instructions: Vec<EmittedInstruction>,
}

/// Pairs one instruction of a program with the data of its events
#[derive(Debug, Clone)]
pub struct PairedInstruction {
    pub instruction: wire::CompiledInstruction,
    /// Each event instruction's data after its discriminator, in call order.
    pub events: Vec<Vec<u8>>,
}

/// Merged instruction with the transaction id that produced it.
#[derive(Debug, Clone)]
pub struct ParsedInstructionWithSource {
    pub tx_id: Txid,
    pub instruction: ParsedInstruction,
}

/// Result of parsing a single block.
#[derive(Debug, Default)]
pub struct ParsedBlock {
    /// Raw instructions (before event matching).
    pub raw_instructions: Vec<RawInstruction>,
    /// All parsed events.
    pub events: Vec<TapedriveEvent>,
    /// Parsed instruction/event streams grouped per transaction.
    pub transactions: Vec<ParsedTransaction>,
    /// Number of transactions processed.
    pub tx_count: usize,
    /// Number of failed transactions skipped.
    pub failed_tx_count: usize,
}

/// Parse a confirmed block for tapedrive instructions and events.
///
/// Returns instructions and events separately. Consumers can:
/// - Use `parsed.events` directly for event-only processing (monitoring)
/// - Use `parse_and_merge(block, profile)` for node-safe, per-transaction merged
///   instructions
///
/// `profile` is the network's erasure code, read from `System`. A coded track
/// write's commitment is checked over its n leaves, as the program checked it.
///
/// # Example
/// ```ignore
/// let parsed = tape_replay::parse(&block, profile)?;
///
/// // Event-only usage (monitor):
/// for event in parsed.events {
///     println!("{:?}", event);
/// }
///
/// // Merged usage (node):
/// let merged = tape_replay::parse_and_merge(&block, profile)?;
/// ```
pub fn parse(block: &wire::Block, profile: ErasureCode) -> Result<ParsedBlock, ParseError> {
    let mut result = ParsedBlock::default();

    let Some(transactions) = &block.transactions else {
        return Ok(result);
    };

    for tx in transactions {
        if tx.is_failed() {
            result.failed_tx_count += 1;
            continue;
        }

        result.tx_count += 1;

        // Parse instructions and events from this transaction
        let tx_id = transaction_id(tx)?;
        let instructions = parse_transaction(tx, profile)?;
        for emitted in &instructions {
            result.raw_instructions.push(emitted.instruction.clone());
            result.events.extend(emitted.events.iter().cloned());
        }
        result.transactions.push(ParsedTransaction { tx_id, instructions });
    }

    Ok(result)
}

/// Parse a confirmed block and merge parsed instructions for each transaction.
///
/// Each instruction is merged with the events it emitted itself, so an event
/// never pairs with another instruction or another transaction.
pub fn parse_and_merge(
    block: &wire::Block,
    profile: ErasureCode,
) -> Result<Vec<ParsedInstruction>, ParseError> {
    let parsed = parse(block, profile)?;
    merge_transactions(&parsed.transactions)
}

/// Parse a confirmed block and merge parsed instructions while retaining the
/// source transaction id for each merged instruction.
pub fn parse_and_merge_with_sources(
    block: &wire::Block,
    profile: ErasureCode,
) -> Result<Vec<ParsedInstructionWithSource>, ParseError> {
    let parsed = parse(block, profile)?;
    merge_transactions_with_sources(&parsed.transactions)
}

/// Decode every event of a transaction's tapedrive instructions, in call order
///
/// A failed transaction has none.
pub fn parse_events(tx: &wire::Transaction) -> Result<Vec<TapedriveEvent>, ParseError> {
    if tx.is_failed() {
        return Ok(Vec::new());
    }

    let account_keys = tx.get_account_keys();
    let program = Address::from(TAPE_PROGRAM_ID);
    let paired = pair_events(tx, &account_keys, program, TapeInstruction::Event as u8)?;

    let mut events = Vec::new();
    for instruction in &paired {
        for data in &instruction.events {
            events.push(parse_event_data(data)?);
        }
    }
    Ok(events)
}

/// Pair each instruction of `program` in a transaction with its events
///
/// The program emits an event by calling its own instruction tagged
/// `event_tag`, so an event is an inner instruction one stack level below its
/// emitter. Instructions come back in call order: each top-level one, then
/// the ones reached under it by CPI.
///
/// An event with no instruction of `program` as its caller is an error. So is
/// a stack height that is absent or follows no caller, in any set of inner
/// instructions with a call to `program` in it.
pub fn pair_events(
    tx: &wire::Transaction,
    account_keys: &[Address],
    program: Address,
    event_tag: u8,
) -> Result<Vec<PairedInstruction>, ParseError> {
    let Some(meta) = &tx.meta else {
        return Ok(Vec::new());
    };
    // A program a transaction calls, at any depth, is among its accounts.
    if !account_keys.contains(&program) {
        return Ok(Vec::new());
    }

    let top_level = &tx.transaction.message.instructions;
    let sets = meta.inner_instructions.as_deref().unwrap_or_default();
    let mut walk = CallWalk {
        program,
        event_tag,
        paired: Vec::new(),
        callers: Vec::new(),
    };

    for set in sets {
        let is_placed = usize::from(set.index) < top_level.len();
        if !is_placed && walk.has_program_call(&set.instructions, account_keys) {
            return Err(ParseError::InnerStructure("set under no instruction"));
        }
    }

    for (index, ix) in top_level.iter().enumerate() {
        walk.enter(ix, account_keys, TOP_LEVEL_HEIGHT)?;
        for set in sets {
            if usize::from(set.index) == index {
                walk.enter_inner(&set.instructions, account_keys)?;
            }
        }
    }

    Ok(walk.paired)
}

/// Walks one transaction's calls in the order they ran
struct CallWalk {
    program: Address,
    event_tag: u8,
    paired: Vec<PairedInstruction>,
    /// The call stack down to the last call entered, one entry per height.
    /// An entry holds a position in `paired` when the call at that height is
    /// the program's and carries no event.
    callers: Vec<Option<usize>>,
}

impl CallWalk {
    /// Walk the calls made under the top-level instruction entered last
    fn enter_inner(
        &mut self,
        instructions: &[wire::CompiledInstruction],
        account_keys: &[Address],
    ) -> Result<(), ParseError> {
        // Calls among other programs pair with nothing, so their shape is not read.
        if !self.has_program_call(instructions, account_keys) {
            return Ok(());
        }

        for ix in instructions {
            let height = ix.stack_height.ok_or(ParseError::MissingStackHeight)? as usize;
            if height <= TOP_LEVEL_HEIGHT {
                return Err(ParseError::InnerStructure("inner instruction at the top level"));
            }
            self.enter(ix, account_keys, height)?;
        }
        Ok(())
    }

    /// Record one call running at `height`, and hand an event to its caller
    fn enter(
        &mut self,
        ix: &wire::CompiledInstruction,
        account_keys: &[Address],
        height: usize,
    ) -> Result<(), ParseError> {
        // A call's caller is the last call entered one height above it.
        if height > self.callers.len() + 1 {
            return Err(ParseError::InnerStructure("stack height skips a caller"));
        }
        self.callers.truncate(height.saturating_sub(1));
        let caller = self.callers.last().copied().flatten();

        let is_ours = self.is_program_call(ix, account_keys);
        let is_event = is_ours && ix.data.first() == Some(&self.event_tag);
        if is_event {
            let position = caller.ok_or(ParseError::OrphanEvent)?;
            let emitter = self.paired.get_mut(position).ok_or(ParseError::OrphanEvent)?;
            emitter.events.push(ix.data[1..].to_vec());
            self.callers.push(None);
        } else if is_ours {
            self.callers.push(Some(self.paired.len()));
            self.paired.push(PairedInstruction {
                instruction: ix.clone(),
                events: Vec::new(),
            });
        } else {
            self.callers.push(None);
        }
        Ok(())
    }

    fn has_program_call(
        &self,
        instructions: &[wire::CompiledInstruction],
        account_keys: &[Address],
    ) -> bool {
        for ix in instructions {
            if self.is_program_call(ix, account_keys) {
                return true;
            }
        }
        false
    }

    fn is_program_call(&self, ix: &wire::CompiledInstruction, account_keys: &[Address]) -> bool {
        account_keys.get(usize::from(ix.program_id_index)) == Some(&self.program)
    }
}

fn merge_transactions(
    transactions: &[ParsedTransaction],
) -> Result<Vec<ParsedInstruction>, ParseError> {
    let mut instructions = Vec::new();
    for tx in transactions {
        instructions.extend(merge(tx.instructions.clone())?);
    }
    Ok(instructions)
}

fn merge_transactions_with_sources(
    transactions: &[ParsedTransaction],
) -> Result<Vec<ParsedInstructionWithSource>, ParseError> {
    let mut instructions = Vec::new();
    for tx in transactions {
        let tx_id = tx.tx_id.ok_or(ParseError::InvalidTxId)?;
        instructions.extend(
            merge(tx.instructions.clone())?
                .into_iter()
                .map(|instruction| ParsedInstructionWithSource {
                    tx_id,
                    instruction,
                }),
        );
    }
    Ok(instructions)
}

fn transaction_id(tx: &wire::Transaction) -> Result<Option<Txid>, ParseError> {
    if let Some(txid) = tx.transaction.txid {
        return Ok(Some(txid));
    }
    // Fallback for hand-constructed fixtures that populate only signatures.
    let Some(bytes) = tx.transaction.signatures.first() else {
        return Ok(None);
    };
    Ok(Some(Txid::from(*bytes)))
}

/// Parse a single transaction for tapedrive instructions, each with its events.
fn parse_transaction(
    tx: &wire::Transaction,
    profile: ErasureCode,
) -> Result<Vec<EmittedInstruction>, ParseError> {
    let account_keys = tx.get_account_keys();
    let program = Address::from(TAPE_PROGRAM_ID);
    let paired = pair_events(tx, &account_keys, program, TapeInstruction::Event as u8)?;

    let mut instructions = Vec::with_capacity(paired.len());
    for paired in &paired {
        let mut events = Vec::with_capacity(paired.events.len());
        for data in &paired.events {
            events.push(parse_event_data(data)?);
        }

        match parse_raw_instruction(&paired.instruction, &account_keys, profile)? {
            Some(instruction) => instructions.push(EmittedInstruction { instruction, events }),
            None if events.is_empty() => {}
            // No instruction this parser passes over emits an event.
            None => return Err(ParseError::EventMismatch("unmatched event")),
        }
    }

    Ok(instructions)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bs58::encode as bs58_encode;
    use serde::de::IgnoredAny;
    use solana_hash::Hash as SolanaHash;
    use solana_instruction::Instruction;
    use solana_keypair::Keypair;
    use solana_message::MessageHeader;
    use solana_pubkey::Pubkey;
    use solana_signer::Signer;
    use tape_core::spooler::{GroupIndex, VirtualGroup};
    use tape_core::system::{EpochPhase, NodePreferences};
    use bytemuck::Zeroable;
    use solana_transaction_status::{
        option_serializer::OptionSerializer, EncodedTransaction,
        EncodedTransactionWithStatusMeta, UiCompiledInstruction, UiConfirmedBlock,
        UiInnerInstructions, UiInstruction, UiLoadedAddresses, UiMessage, UiRawMessage,
        UiTransaction, UiTransactionStatusMeta,
    };
    use tape_api::event::{EpochAdvanced, EventType, SpoolSynced, TrackWritten};
    use tape_api::instruction::{build_event_ix, build_track_write_ix};
    use tape_api::program::tapedrive::{
        self, system_pda, tape_pda, EVENT_ADDRESS,
    };
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::erasure::MAX_GROUP_SIZE;
    use tape_core::track::blob::BlobEncoding;
    use tape_core::types::coin::TAPE;
    use tape_core::track::data::{BlobData, BlobInfo, KeyInput};
    use tape_core::track::types::{KeyKind, TrackFlags};
    use tape_core::types::{EpochNumber, SpoolIndex, StorageUnits, StripeCount, TapeNumber};
    use tape_crypto::address::Address;
    use tape_crypto::hash::hash;
    use tape_crypto::tx::Txid;
    use tape_crypto::Hash;

    #[test]
    fn test_parse_empty_block() {
        let block = UiConfirmedBlock {
            previous_blockhash: String::new(),
            blockhash: String::new(),
            parent_slot: 0,
            transactions: None,
            signatures: None,
            rewards: None,
            block_time: None,
            block_height: None,
            num_reward_partitions: None,
        };

        let block = wire::Block::try_from(block).unwrap();
        let result = parse(&block, TAPENET_PROFILE).unwrap();
        assert!(result.raw_instructions.is_empty());
        assert!(result.events.is_empty());
        assert_eq!(result.tx_count, 0);
    }

    #[test]
    fn test_parse_preserves_transaction_id() {
        let keypair = Keypair::new();
        let signature = keypair.sign_message(b"tapedrive txid");
        let tx = EncodedTransactionWithStatusMeta {
            transaction: EncodedTransaction::Json(UiTransaction {
                signatures: vec![signature.to_string()],
                message: UiMessage::Raw(raw_message(&[], Vec::new())),
            }),
            meta: Some(UiTransactionStatusMeta {
                err: None,
                status: Ok(()),
                fee: 0,
                pre_balances: vec![],
                post_balances: vec![],
                inner_instructions: OptionSerializer::None,
                log_messages: OptionSerializer::None,
                pre_token_balances: OptionSerializer::None,
                post_token_balances: OptionSerializer::None,
                rewards: OptionSerializer::None,
                loaded_addresses: OptionSerializer::None,
                return_data: OptionSerializer::None,
                compute_units_consumed: OptionSerializer::None,
                cost_units: OptionSerializer::None,
            }),
            version: None,
        };
        let block = UiConfirmedBlock {
            previous_blockhash: String::new(),
            blockhash: String::new(),
            parent_slot: 0,
            transactions: Some(vec![tx]),
            signatures: None,
            rewards: None,
            block_time: None,
            block_height: None,
            num_reward_partitions: None,
        };

        let block = wire::Block::try_from(block).unwrap();
        let parsed = parse(&block, TAPENET_PROFILE).unwrap();

        assert_eq!(parsed.transactions.len(), 1);
        assert_eq!(parsed.transactions[0].tx_id, Some(Txid::from(signature)));
    }

    // Merging transactions preserves transaction boundaries for optional events.
    #[test]
    fn merge_optional_event_boundaries() {
        use crate::event::TapedriveEvent;
        use tape_api::event::TrackWritten;

        let tx2_track = Address::new_unique();

        let tx1 = ParsedTransaction {
            tx_id: None,
            instructions: vec![EmittedInstruction {
                instruction: RawInstruction::TrackWrite {
                    authority: Address::new_unique(),
                    key_kind: KeyKind::Value,
                    key_hash: Hash::default(),
                    object: None,
                    value: BlobData::Coded(BlobEncoding {
                        size: 1_024u64.into(),
                        commitment: Hash::default(),
                        stripe_size: StorageUnits::from_bytes(64),
                        stripe_count: StripeCount(1),
                        leaves: [Hash::default(); MAX_GROUP_SIZE],
                    }),
                },
                events: vec![],
            }],
        };

        let track_event = TrackWritten {
            epoch: 2.into(),
            track: tx2_track,
            tape: Address::new_unique(),
            tape_number: 1.into(),
            group: VirtualGroup(0),
            track_number: 0u64.into(),
            flags: TrackFlags::NONE,
            track_hash: Hash::default(),
        };

        let tx2 = ParsedTransaction {
            tx_id: None,
            instructions: vec![EmittedInstruction {
                instruction: RawInstruction::TrackWrite {
                    authority: Address::new_unique(),
                    key_kind: KeyKind::Value,
                    key_hash: Hash::default(),
                    object: None,
                    value: BlobData::Coded(BlobEncoding {
                        size: 1_024u64.into(),
                        commitment: Hash::default(),
                        stripe_size: StorageUnits::from_bytes(64),
                        stripe_count: StripeCount(1),
                        leaves: [Hash::default(); MAX_GROUP_SIZE],
                    }),
                },
                events: vec![TapedriveEvent::TrackWritten(track_event)],
            }],
        };

        let parsed = ParsedBlock {
            transactions: vec![tx1, tx2],
            ..ParsedBlock::default()
        };

        let result = merge_transactions(&parsed.transactions);
        assert!(result.is_err());
        match result {
            Err(ParseError::MissingEvent("TrackWritten")) => {}
            _ => panic!("Expected MissingEvent error"),
        }
    }

    // Merging transactions preserves instruction order.
    #[test]
    fn merge_instruction_order() {
        let sync_node = Address::new_unique();
        let tx1 = ParsedTransaction {
            tx_id: None,
            instructions: vec![
                EmittedInstruction {
                    instruction: RawInstruction::AdvanceEpoch,
                    events: vec![TapedriveEvent::EpochAdvanced(EpochAdvanced {
                        old_epoch: 1u64.into(),
                        new_epoch: 2u64.into(),
                        timestamp: 0,
                        total_stake: TAPE(0),
                        committee_count: 0,
                        preferences: NodePreferences::zeroed(),
                        subsidy: TAPE(0),
                        nonce: Hash::default(),
                    })],
                },
                EmittedInstruction {
                    instruction: RawInstruction::SyncSpool { node: sync_node, spool: 3 },
                    events: vec![TapedriveEvent::SpoolSynced(SpoolSynced {
                        node: sync_node,
                        epoch: 1u64.into(),
                        group: GroupIndex(7),
                        spool: SpoolIndex(3),
                        phase: EpochPhase::Sync as u64,
                    })],
                },
            ],
        };
        let tx2 = ParsedTransaction {
            tx_id: None,
            instructions: vec![EmittedInstruction {
                instruction: RawInstruction::AdvanceEpoch,
                events: vec![TapedriveEvent::EpochAdvanced(EpochAdvanced {
                    old_epoch: 2u64.into(),
                    new_epoch: 3u64.into(),
                    timestamp: 0,
                    total_stake: TAPE(0),
                    committee_count: 0,
                    preferences: NodePreferences::zeroed(),
                    subsidy: TAPE(0),
                    nonce: Hash::default(),
                })],
            }],
        };

        let parsed = ParsedBlock {
            transactions: vec![tx1, tx2],
            ..ParsedBlock::default()
        };

        let merged = merge_transactions(&parsed.transactions).unwrap();
        assert_eq!(merged.len(), 3);
        assert!(matches!(
            &merged[0],
            ParsedInstruction::AdvanceEpoch { .. }
        ));
        assert!(matches!(&merged[1], ParsedInstruction::SyncSpool { .. }));
        assert!(matches!(&merged[2], ParsedInstruction::AdvanceEpoch { .. }));
    }

    fn encode_event<T: bytemuck::Pod>(event_type: EventType, event: &T) -> Vec<u8> {
        let mut data = vec![event_type as u8];
        data.extend_from_slice(&[0u8; 7]);
        data.extend_from_slice(bytemuck::bytes_of(event));
        data
    }

    fn written_event(tape: Address, track_number: u64) -> Vec<u8> {
        encode_event(
            EventType::TrackWritten,
            &TrackWritten {
                epoch: EpochNumber(3),
                track: Address::new_unique(),
                tape,
                tape_number: TapeNumber(1),
                group: VirtualGroup(1),
                track_number: track_number.into(),
                flags: TrackFlags::NONE,
                track_hash: Hash::new_unique(),
            },
        )
    }

    /// An inner instruction: one that ran at `stack_height` under a top-level one
    fn inner_instruction(
        ix: &Instruction,
        account_keys: &[Pubkey],
        stack_height: Option<u32>,
    ) -> UiInstruction {
        let mut compiled = compile_ui_instruction(ix, account_keys);
        compiled.stack_height = stack_height;
        UiInstruction::Compiled(compiled)
    }

    /// The program's own call that carries an event, at `stack_height`
    fn event_instruction(event: &[u8], account_keys: &[Pubkey], stack_height: u32) -> UiInstruction {
        inner_instruction(&build_event_ix(event), account_keys, Some(stack_height))
    }

    /// A call to a program that is no tapedrive, at `stack_height`
    fn foreign_instruction(account_keys: &[Pubkey], stack_height: Option<u32>) -> UiInstruction {
        let ix = Instruction::new_with_bytes(account_keys[0], &[9], vec![]);
        inner_instruction(&ix, account_keys, stack_height)
    }

    /// Accounts of a transaction that writes tracks, with another program first
    struct WriteAccounts {
        fee_payer: Address,
        authority: Address,
        tape: Address,
        keys: Vec<Pubkey>,
    }

    impl WriteAccounts {
        fn new() -> Self {
            let fee_payer = Address::new_unique();
            let authority = Address::new_unique();
            let tape = tape_pda(authority).0;
            let slot_hashes =
                Pubkey::from_str_const("SysvarS1otHashes111111111111111111111111111");
            let keys = vec![
                Pubkey::new_unique(),
                fee_payer.into(),
                authority.into(),
                system_pda().0.into(),
                tape.into(),
                slot_hashes,
                EVENT_ADDRESS.into(),
                tapedrive::ID,
            ];
            Self { fee_payer, authority, tape, keys }
        }

        fn write(&self, data: &[u8]) -> Instruction {
            let blob = BlobInfo {
                key_input: KeyInput::Value(None),
                data: BlobData::Inline(data.to_vec()),
            };
            build_track_write_ix(
                self.fee_payer,
                self.authority,
                self.tape,
                blob,
                TrackFlags::NONE,
            )
            .expect("valid track write instruction")
        }

        /// A successful transaction of these top-level and inner instructions
        fn transaction(
            &self,
            top_level: &[Instruction],
            inner: Vec<UiInnerInstructions>,
        ) -> wire::Transaction {
            let mut compiled = Vec::new();
            for ix in top_level {
                compiled.push(compile_ui_instruction(ix, &self.keys));
            }
            let mut meta = typed_meta();
            meta.inner_instructions = OptionSerializer::Some(inner);
            let tx = EncodedTransactionWithStatusMeta {
                transaction: EncodedTransaction::Json(UiTransaction {
                    signatures: vec![],
                    message: UiMessage::Raw(raw_message(&self.keys, compiled)),
                }),
                meta: Some(meta),
                version: None,
            };
            wire::Transaction::try_from(tx).expect("typed transaction converts")
        }

        fn foreign(&self) -> Instruction {
            Instruction::new_with_bytes(self.keys[0], &[9], vec![])
        }
    }

    fn compile_ui_instruction(ix: &Instruction, account_keys: &[Pubkey]) -> UiCompiledInstruction {
        let program_id_index = account_keys
            .iter()
            .position(|key| *key == ix.program_id)
            .expect("program id in account keys") as u8;

        let accounts = ix
            .accounts
            .iter()
            .map(|meta| {
                account_keys
                    .iter()
                    .position(|key| *key == meta.pubkey)
                    .expect("account in account keys") as u8
            })
            .collect();

        UiCompiledInstruction {
            program_id_index,
            accounts,
            data: bs58_encode(&ix.data).into_string(),
            stack_height: None,
        }
    }

    fn raw_message(account_keys: &[Pubkey], instructions: Vec<UiCompiledInstruction>) -> UiRawMessage {
        UiRawMessage {
            header: MessageHeader {
                num_required_signatures: 0,
                num_readonly_signed_accounts: 0,
                num_readonly_unsigned_accounts: 0,
            },
            account_keys: account_keys.iter().map(ToString::to_string).collect(),
            recent_blockhash: SolanaHash::new_unique().to_string(),
            instructions,
            address_table_lookups: None,
            transaction_config: None,
        }
    }

    // Parsing interleaves inner instructions by outer instruction index.
    #[test]
    fn parse_inner_instruction_order() {
        let accounts = WriteAccounts::new();
        let inner_data = b"inner raw";
        let outer_data = b"outer raw";
        let inner_key_hash = hash(inner_data);
        let outer_key_hash = hash(outer_data);
        let inner_ix = accounts.write(inner_data);
        let outer_ix = accounts.write(outer_data);

        // Another program calls the first write, and the second is top level.
        let tx = accounts.transaction(
            &[accounts.foreign(), outer_ix],
            vec![
                UiInnerInstructions {
                    index: 0,
                    instructions: vec![
                        inner_instruction(&inner_ix, &accounts.keys, Some(2)),
                        event_instruction(&written_event(accounts.tape, 7), &accounts.keys, 3),
                    ],
                },
                UiInnerInstructions {
                    index: 1,
                    instructions: vec![event_instruction(
                        &written_event(accounts.tape, 8),
                        &accounts.keys,
                        2,
                    )],
                },
            ],
        );
        let instructions = parse_transaction(&tx, TAPENET_PROFILE).unwrap();

        assert_eq!(instructions.len(), 2);
        match &instructions[0].instruction {
            RawInstruction::TrackWrite { key_kind, key_hash, value, .. } => {
                assert_eq!(*key_kind, KeyKind::Value);
                assert_eq!(*key_hash, inner_key_hash);
                assert!(matches!(value, BlobData::Inline(bytes) if bytes == b"inner raw"));
            }
            _ => panic!("expected CPI TrackWrite first"),
        }
        match &instructions[1].instruction {
            RawInstruction::TrackWrite { key_kind, key_hash, value, .. } => {
                assert_eq!(*key_kind, KeyKind::Value);
                assert_eq!(*key_hash, outer_key_hash);
                assert!(matches!(value, BlobData::Inline(bytes) if bytes == b"outer raw"));
            }
            _ => panic!("expected top-level TrackWrite second"),
        }

        let merged = merge(instructions).unwrap();
        assert_eq!(merged.len(), 2);

        match &merged[0] {
            ParsedInstruction::TrackWrite { key_hash, event, .. } => {
                assert_eq!(*key_hash, inner_key_hash);
                assert_eq!(event.track_number, 7u64.into());
            }
            _ => panic!("expected merged CPI TrackWrite first"),
        }
        match &merged[1] {
            ParsedInstruction::TrackWrite { key_hash, event, .. } => {
                assert_eq!(*key_hash, outer_key_hash);
                assert_eq!(event.track_number, 8u64.into());
            }
            _ => panic!("expected merged top-level TrackWrite second"),
        }
    }

    fn inner_set(index: u8, instructions: Vec<UiInstruction>) -> UiInnerInstructions {
        UiInnerInstructions { index, instructions }
    }

    // each event goes to the instruction that called it, past other programs' calls
    #[test]
    fn event_callers() {
        let accounts = WriteAccounts::new();
        let keys = &accounts.keys;
        let first = accounts.write(b"first");
        let second = accounts.write(b"second");
        let (one, two, three) = (
            written_event(accounts.tape, 1),
            written_event(accounts.tape, 2),
            written_event(accounts.tape, 3),
        );
        let tx = accounts.transaction(
            &[accounts.foreign()],
            vec![inner_set(
                0,
                vec![
                    foreign_instruction(keys, Some(2)),
                    inner_instruction(&first, keys, Some(2)),
                    foreign_instruction(keys, Some(3)),
                    event_instruction(&one, keys, 3),
                    foreign_instruction(keys, Some(2)),
                    foreign_instruction(keys, Some(3)),
                    inner_instruction(&second, keys, Some(4)),
                    event_instruction(&two, keys, 5),
                    foreign_instruction(keys, Some(5)),
                    event_instruction(&three, keys, 5),
                ],
            )],
        );

        let paired = pair_events(
            &tx,
            &tx.get_account_keys(),
            Address::from(TAPE_PROGRAM_ID),
            TapeInstruction::Event as u8,
        )
        .expect("events pair");
        let events = parse_events(&tx).expect("events decode");

        assert_eq!(paired.len(), 2);
        assert_eq!(paired[0].instruction.data, first.data);
        assert_eq!(paired[0].events, vec![one]);
        assert_eq!(paired[1].instruction.data, second.data);
        assert_eq!(paired[1].events, vec![two, three]);
        let mut numbers = Vec::new();
        for event in events {
            let TapedriveEvent::TrackWritten(written) = event else {
                panic!("expected TrackWritten");
            };
            numbers.push(written.track_number.0);
        }
        assert_eq!(numbers, vec![1, 2, 3]);
    }

    // an event whose caller is no tapedrive instruction is refused
    #[test]
    fn orphan_events() {
        let accounts = WriteAccounts::new();
        let keys = &accounts.keys;
        let event = written_event(accounts.tape, 1);
        let write = accounts.write(b"data");
        let under_foreign = accounts.transaction(
            &[accounts.foreign()],
            vec![inner_set(0, vec![event_instruction(&event, keys, 2)])],
        );
        let at_top_level = accounts.transaction(&[build_event_ix(&event)], vec![]);
        let under_callee = accounts.transaction(
            &[write.clone()],
            vec![inner_set(
                0,
                vec![
                    foreign_instruction(keys, Some(2)),
                    event_instruction(&event, keys, 3),
                ],
            )],
        );
        let under_event = accounts.transaction(
            &[write],
            vec![inner_set(
                0,
                vec![
                    event_instruction(&event, keys, 2),
                    event_instruction(&event, keys, 3),
                ],
            )],
        );

        for tx in [under_foreign, at_top_level, under_callee, under_event] {
            let parsed = parse_transaction(&tx, TAPENET_PROFILE);

            assert!(matches!(parsed, Err(ParseError::OrphanEvent)), "got {parsed:?}");
        }
    }

    // where tapedrive ran, a stack height that is absent is refused
    #[test]
    fn absent_stack_height() {
        let accounts = WriteAccounts::new();
        let keys = &accounts.keys;
        let event = written_event(accounts.tape, 1);
        let on_event = accounts.transaction(
            &[accounts.write(b"data")],
            vec![inner_set(0, vec![inner_instruction(&build_event_ix(&event), keys, None)])],
        );
        let before_event = accounts.transaction(
            &[accounts.write(b"data")],
            vec![inner_set(
                0,
                vec![
                    foreign_instruction(keys, None),
                    event_instruction(&event, keys, 2),
                ],
            )],
        );

        for tx in [on_event, before_event] {
            let parsed = parse_transaction(&tx, TAPENET_PROFILE);

            assert!(matches!(parsed, Err(ParseError::MissingStackHeight)), "got {parsed:?}");
        }
    }

    // calls among other programs are passed over, with or without stack heights
    #[test]
    fn foreign_calls() {
        let accounts = WriteAccounts::new();
        let keys = &accounts.keys;
        let event = written_event(accounts.tape, 1);
        let tx = accounts.transaction(
            &[accounts.foreign(), accounts.write(b"data")],
            vec![
                inner_set(
                    0,
                    vec![
                        foreign_instruction(keys, None),
                        foreign_instruction(keys, None),
                    ],
                ),
                inner_set(1, vec![event_instruction(&event, keys, 2)]),
            ],
        );

        let instructions = parse_transaction(&tx, TAPENET_PROFILE).expect("parses");

        assert_eq!(instructions.len(), 1);
        assert_eq!(instructions[0].events.len(), 1);
    }

    // a stack height that follows no caller, or a set under no instruction, is refused
    #[test]
    fn misplaced_inner() {
        let accounts = WriteAccounts::new();
        let keys = &accounts.keys;
        let event = written_event(accounts.tape, 1);
        let write = accounts.write(b"data");
        let skipped_caller = accounts.transaction(
            &[write.clone()],
            vec![inner_set(0, vec![event_instruction(&event, keys, 3)])],
        );
        let at_top_level = accounts.transaction(
            &[write.clone()],
            vec![inner_set(0, vec![event_instruction(&event, keys, 1)])],
        );
        let no_instruction = accounts.transaction(
            &[write],
            vec![inner_set(4, vec![event_instruction(&event, keys, 2)])],
        );

        for tx in [skipped_caller, at_top_level, no_instruction] {
            let parsed = parse_transaction(&tx, TAPENET_PROFILE);

            assert!(matches!(parsed, Err(ParseError::InnerStructure(_))), "got {parsed:?}");
        }
    }

    // a write with no event parses, and the merge reports the event missing
    #[test]
    fn missing_event() {
        let accounts = WriteAccounts::new();
        let tx = accounts.transaction(&[accounts.write(b"data")], vec![]);

        let instructions = parse_transaction(&tx, TAPENET_PROFILE).expect("parses");

        assert_eq!(instructions.len(), 1);
        assert!(instructions[0].events.is_empty());
        assert!(matches!(
            merge(instructions),
            Err(ParseError::MissingEvent("TrackWritten"))
        ));
    }

    // event bytes that decode to no event are refused
    #[test]
    fn undecodable_event() {
        let accounts = WriteAccounts::new();
        let tx = accounts.transaction(
            &[accounts.write(b"data")],
            vec![inner_set(0, vec![event_instruction(&[0xFF; 12], &accounts.keys, 2)])],
        );

        let parsed = parse_transaction(&tx, TAPENET_PROFILE);

        assert!(matches!(parsed, Err(ParseError::InvalidEvent)), "got {parsed:?}");
    }

    // an event under an instruction the parser passes over is refused
    #[test]
    fn unparsed_emitter() {
        let accounts = WriteAccounts::new();
        let event = written_event(accounts.tape, 1);
        let passed_over = Instruction::new_with_bytes(
            tapedrive::ID,
            &[TapeInstruction::RegisterReader as u8],
            vec![],
        );
        let tx = accounts.transaction(
            &[passed_over],
            vec![inner_set(0, vec![event_instruction(&event, &accounts.keys, 2)])],
        );

        let parsed = parse_transaction(&tx, TAPENET_PROFILE);

        assert!(
            matches!(parsed, Err(ParseError::EventMismatch("unmatched event"))),
            "got {parsed:?}"
        );
    }

    // a failed transaction is skipped, whatever events ran before it failed
    #[test]
    fn failed_transaction() {
        let accounts = WriteAccounts::new();
        let event = written_event(accounts.tape, 1);
        let mut tx = accounts.transaction(
            &[accounts.write(b"data")],
            vec![inner_set(0, vec![event_instruction(&event, &accounts.keys, 2)])],
        );
        tx.meta.as_mut().expect("meta").err = Some(IgnoredAny);
        let block = wire::Block {
            transactions: Some(vec![tx.clone()]),
            ..wire::Block::default()
        };

        let parsed = parse(&block, TAPENET_PROFILE).expect("parses");
        let events = parse_events(&tx).expect("parses");

        assert_eq!(parsed.failed_tx_count, 1);
        assert!(parsed.transactions.is_empty());
        assert!(events.is_empty());
    }

    fn loaded_addresses(writable: &[Pubkey], readonly: &[Pubkey]) -> UiLoadedAddresses {
        UiLoadedAddresses {
            writable: writable.iter().map(ToString::to_string).collect(),
            readonly: readonly.iter().map(ToString::to_string).collect(),
        }
    }

    /// Outer instruction in static keys, inner CPI to a program loaded from an ALT.
    #[test]
    fn resolves_alt_inner_cpi() {
        let fee_payer = Address::new_unique();
        let authority = Address::new_unique();
        let system = system_pda().0;
        let tape = tape_pda(authority).0;
        let slot_hashes = Pubkey::from_str_const("SysvarS1otHashes111111111111111111111111111");
        let outer_program = Pubkey::new_unique();
        let tapedrive_program = tapedrive::ID;

        let static_keys = vec![
            outer_program,
            fee_payer.into(),
            authority.into(),
            system.into(),
            tape.into(),
            slot_hashes,
            EVENT_ADDRESS.into(),
        ];
        let writable: Vec<Pubkey> = vec![tapedrive_program];
        let readonly: Vec<Pubkey> = vec![];

        let mut combined_keys = static_keys.clone();
        combined_keys.extend(writable.iter().copied());
        combined_keys.extend(readonly.iter().copied());

        let inner_data = b"inner alt";
        let inner_key_hash = hash(inner_data);
        let inner_ix = build_track_write_ix(
            fee_payer,
            authority,
            tape,
            BlobInfo {
                key_input: KeyInput::Value(None),
                data: BlobData::Inline(inner_data.to_vec()),
            },
            TrackFlags::NONE,
        )
        .expect("valid inner track write instruction");

        let tx = EncodedTransactionWithStatusMeta {
            transaction: EncodedTransaction::Json(UiTransaction {
                signatures: vec![],
                message: UiMessage::Raw(raw_message(
                    &static_keys,
                    vec![UiCompiledInstruction {
                        program_id_index: 0,
                        accounts: vec![],
                        data: String::new(),
                        stack_height: None,
                    }],
                )),
            }),
            meta: Some(UiTransactionStatusMeta {
                err: None,
                status: Ok(()),
                fee: 0,
                pre_balances: vec![],
                post_balances: vec![],
                inner_instructions: OptionSerializer::Some(vec![UiInnerInstructions {
                    index: 0,
                    instructions: vec![
                        inner_instruction(&inner_ix, &combined_keys, Some(2)),
                        event_instruction(&written_event(tape, 21), &combined_keys, 3),
                    ],
                }]),
                log_messages: OptionSerializer::None,
                pre_token_balances: OptionSerializer::None,
                post_token_balances: OptionSerializer::None,
                rewards: OptionSerializer::None,
                loaded_addresses: OptionSerializer::Some(loaded_addresses(&writable, &readonly)),
                return_data: OptionSerializer::Skip,
                compute_units_consumed: OptionSerializer::Skip,
                cost_units: OptionSerializer::Skip,
            }),
            version: None,
        };

        let tx = wire::Transaction::try_from(tx).unwrap();
        let instructions = parse_transaction(&tx, TAPENET_PROFILE).unwrap();

        assert_eq!(instructions.len(), 1);
        match &instructions[0].instruction {
            RawInstruction::TrackWrite { key_hash, value, .. } => {
                assert_eq!(*key_hash, inner_key_hash);
                assert!(matches!(value, BlobData::Inline(bytes) if bytes == b"inner alt"));
            }
            other => panic!("expected inner TrackWrite, got {other:?}"),
        }

        let merged = merge(instructions).expect("merge inner CPI with event");
        assert_eq!(merged.len(), 1);
        match &merged[0] {
            ParsedInstruction::TrackWrite { key_hash, event, .. } => {
                assert_eq!(*key_hash, inner_key_hash);
                assert_eq!(event.track_number, 21u64.into());
            }
            _ => panic!("expected merged inner TrackWrite"),
        }
    }

    // Typed block conversion rejects malformed account keys.
    #[test]
    fn typed_malformed_account_keys() {
        let valid_key = Pubkey::new_unique();
        let mut message = raw_message(
            &[valid_key],
            vec![UiCompiledInstruction {
                program_id_index: 1,
                accounts: vec![],
                data: String::new(),
                stack_height: None,
            }],
        );
        // If this entry were dropped, program_id_index 1 would silently point
        // past the remaining key instead of preserving the original layout.
        message.account_keys.insert(0, "not-a-public-key".to_owned());

        let block = UiConfirmedBlock {
            previous_blockhash: String::new(),
            blockhash: String::new(),
            parent_slot: 0,
            transactions: Some(vec![EncodedTransactionWithStatusMeta {
                transaction: EncodedTransaction::Json(UiTransaction {
                    signatures: vec![],
                    message: UiMessage::Raw(message),
                }),
                meta: None,
                version: None,
            }]),
            signatures: None,
            rewards: None,
            block_time: None,
            block_height: None,
            num_reward_partitions: None,
        };

        assert!(wire::Block::try_from(block).is_err());
    }

    fn typed_block(
        message: UiRawMessage,
        signatures: Vec<String>,
        meta: Option<UiTransactionStatusMeta>,
    ) -> UiConfirmedBlock {
        UiConfirmedBlock {
            previous_blockhash: String::new(),
            blockhash: String::new(),
            parent_slot: 0,
            transactions: Some(vec![EncodedTransactionWithStatusMeta {
                transaction: EncodedTransaction::Json(UiTransaction {
                    signatures,
                    message: UiMessage::Raw(message),
                }),
                meta,
                version: None,
            }]),
            signatures: None,
            rewards: None,
            block_time: None,
            block_height: None,
            num_reward_partitions: None,
        }
    }

    fn typed_meta() -> UiTransactionStatusMeta {
        UiTransactionStatusMeta {
            err: None,
            status: Ok(()),
            fee: 0,
            pre_balances: vec![],
            post_balances: vec![],
            inner_instructions: OptionSerializer::None,
            log_messages: OptionSerializer::None,
            pre_token_balances: OptionSerializer::None,
            post_token_balances: OptionSerializer::None,
            rewards: OptionSerializer::None,
            loaded_addresses: OptionSerializer::None,
            return_data: OptionSerializer::None,
            compute_units_consumed: OptionSerializer::None,
            cost_units: OptionSerializer::None,
        }
    }

    // Typed block conversion rejects malformed loaded addresses.
    #[test]
    fn typed_malformed_loaded_addresses() {
        let valid_key = Pubkey::new_unique();
        let mut meta = typed_meta();
        meta.loaded_addresses = OptionSerializer::Some(UiLoadedAddresses {
            writable: vec!["not-a-public-key".to_owned()],
            readonly: vec![],
        });
        let block = typed_block(raw_message(&[valid_key], vec![]), vec![], Some(meta));

        assert!(wire::Block::try_from(block).is_err());
    }

    // Typed block conversion rejects out-of-range account and program indices.
    #[test]
    fn typed_out_of_range_indices() {
        let valid_key = Pubkey::new_unique();
        let program_out_of_range = typed_block(
            raw_message(
                &[valid_key],
                vec![UiCompiledInstruction {
                    program_id_index: 1,
                    accounts: vec![],
                    data: String::new(),
                    stack_height: None,
                }],
            ),
            vec![],
            None,
        );
        assert!(wire::Block::try_from(program_out_of_range).is_err());

        let account_out_of_range = typed_block(
            raw_message(
                &[valid_key],
                vec![UiCompiledInstruction {
                    program_id_index: 0,
                    accounts: vec![1],
                    data: String::new(),
                    stack_height: None,
                }],
            ),
            vec![],
            None,
        );
        assert!(wire::Block::try_from(account_out_of_range).is_err());
    }

    // Typed block conversion rejects malformed signatures and instruction data.
    #[test]
    fn typed_malformed_sig_and_data() {
        let valid_key = Pubkey::new_unique();
        let malformed_signature = typed_block(
            raw_message(&[valid_key], vec![]),
            vec!["not-a-signature".to_owned()],
            None,
        );
        assert!(wire::Block::try_from(malformed_signature).is_err());

        let malformed_outer = typed_block(
            raw_message(
                &[valid_key],
                vec![UiCompiledInstruction {
                    program_id_index: 0,
                    accounts: vec![],
                    data: "0".to_owned(),
                    stack_height: None,
                }],
            ),
            vec![],
            None,
        );
        assert!(wire::Block::try_from(malformed_outer).is_err());

        let mut meta = typed_meta();
        meta.inner_instructions = OptionSerializer::Some(vec![UiInnerInstructions {
            index: 0,
            instructions: vec![UiInstruction::Compiled(UiCompiledInstruction {
                program_id_index: 0,
                accounts: vec![],
                data: "0".to_owned(),
                stack_height: None,
            })],
        }]);
        let malformed_inner = typed_block(
            raw_message(&[valid_key], vec![]),
            vec![],
            Some(meta),
        );
        assert!(wire::Block::try_from(malformed_inner).is_err());
    }

    // Base64 V2 transactions (Ed25519 0x00 and ML-DSA-44 0x01 >5 KB) parse instructions, events, and V2 Txids.
    #[test]
    fn parse_v2_base64_transactions_and_events() {
        use solana_message::v1::{Message as V1Message, TransactionConfig};
        use tape_tx_v2::{TypedSignature, V2Transaction, WireTransaction, MAX_V2_TRANSACTION_SIZE};

        let accounts = WriteAccounts::new();
        // Single-signer V2 transaction (fee_payer == authority) for both Ed25519 and ML-DSA-44.
        let authority = accounts.fee_payer;
        let tape = tape_pda(authority).0;

        let build_write = |data: &[u8]| -> Instruction {
            let blob = BlobInfo {
                key_input: KeyInput::Value(None),
                data: BlobData::Inline(data.to_vec()),
            };
            build_track_write_ix(authority, authority, tape, blob, TrackFlags::NONE)
                .expect("valid track write instruction")
        };

        let build_v2_entry = |payload: &[u8],
                              extra_padding: usize,
                              track_number: u64,
                              sig: TypedSignature|
         -> (serde_json::Value, Txid, usize) {
            let write_ix = build_write(payload);
            let event_ix = build_event_ix(&written_event(tape, track_number));
            let mut instructions = vec![write_ix];
            if extra_padding > 0 {
                instructions.push(Instruction::new_with_bytes(
                    accounts.keys[0],
                    &vec![0xab; extra_padding],
                    vec![],
                ));
            }
            let message = V1Message::try_compile_with_config(
                &authority.into(),
                &instructions,
                SolanaHash::new_unique(),
                TransactionConfig::empty().with_compute_unit_limit(200_000),
            )
            .expect("compile v2 write message");

            // Include EVENT_ADDRESS via loadedAddresses so inner event resolves cleanly.
            let mut full_keys: Vec<Pubkey> = message.account_keys.clone();
            let event_addr_pubkey: Pubkey = EVENT_ADDRESS.into();
            let loaded_readonly = if full_keys.contains(&event_addr_pubkey) {
                vec![]
            } else {
                full_keys.push(event_addr_pubkey);
                vec![event_addr_pubkey.to_string()]
            };

            let compiled_event = compile_ui_instruction(&event_ix, &full_keys);
            let v2_tx = V2Transaction::try_from_parts(message, vec![sig]).expect("build v2 tx");
            let wire_len = v2_tx.len().expect("v2 len");
            let txid = v2_tx.txid().expect("v2 txid");
            let b64 = WireTransaction::from(v2_tx).to_base64().expect("encode v2 base64");

            let entry = serde_json::json!({
                "transaction": [b64, "base64"],
                "meta": {
                    "err": null,
                    "innerInstructions": [{
                        "index": 0,
                        "instructions": [{
                            "programIdIndex": compiled_event.program_id_index,
                            "accounts": compiled_event.accounts,
                            "data": compiled_event.data,
                            "stackHeight": 2,
                        }]
                    }],
                    "loadedAddresses": {
                        "writable": [],
                        "readonly": loaded_readonly,
                    }
                }
            });
            (entry, txid, wire_len)
        };

        let ed_payload = b"ed25519 v2 track";
        let (ed_entry, ed_txid, _) =
            build_v2_entry(ed_payload, 0, 1, TypedSignature::ed25519([0x44; 64]));

        // >5 KB ML-DSA-44 V2 transaction (3,734 B sig + TrackWrite + padding ix, under 8,192 B).
        let pq_payload = vec![0x7b; 256];
        let pq_sig = TypedSignature::try_ml_dsa_44(254, vec![0x11; 1312], vec![0x22; 2420])
            .expect("valid ml-dsa-44 signature");
        let (pq_entry, pq_txid, pq_wire_len) = build_v2_entry(&pq_payload, 2048, 2, pq_sig);
        assert!(pq_wire_len > 5 * 1024, "expected >5 KB tx, got {pq_wire_len}");
        assert!(pq_wire_len <= MAX_V2_TRANSACTION_SIZE);

        let block_json = serde_json::json!({
            "blockhash": SolanaHash::new_unique().to_string(),
            "previousBlockhash": SolanaHash::new_unique().to_string(),
            "parentSlot": 10,
            "blockTime": 1_700_000_000,
            "transactions": [ed_entry, pq_entry],
        });

        let block: wire::Block =
            serde_json::from_value(block_json).expect("v2 block deserializes");
        let parsed = parse(&block, TAPENET_PROFILE).expect("v2 block parses");

        assert_eq!(parsed.tx_count, 2);
        assert_eq!(parsed.transactions[0].tx_id, Some(ed_txid));
        assert_eq!(parsed.transactions[1].tx_id, Some(pq_txid));
        assert!(ed_txid.v2_hash().is_some());
        assert!(pq_txid.v2_hash().is_some());

        let merged =
            parse_and_merge_with_sources(&block, TAPENET_PROFILE).expect("v2 block merges");
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].tx_id, ed_txid);
        assert_eq!(merged[1].tx_id, pq_txid);

        match &merged[0].instruction {
            ParsedInstruction::TrackWrite { value, event, .. } => {
                assert!(matches!(value, BlobData::Inline(bytes) if bytes == ed_payload));
                assert_eq!(event.track_number, 1u64.into());
            }
            other => panic!("expected TrackWrite for Ed25519 V2 tx, got {other:?}"),
        }
        match &merged[1].instruction {
            ParsedInstruction::TrackWrite { value, event, .. } => {
                assert!(matches!(value, BlobData::Inline(bytes) if bytes == &pq_payload));
                assert_eq!(event.track_number, 2u64.into());
            }
            other => panic!("expected TrackWrite for ML-DSA-44 V2 tx, got {other:?}"),
        }
    }
}
