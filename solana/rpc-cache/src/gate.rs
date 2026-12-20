//! The gate checks each public request against the tape CLI's RPC surface
//! and each submitted transaction against the programs it may call
//!
//! See `docs/public-rpc.md`.

use std::mem::size_of;

use serde_json::Value;
use solana_transaction_status::{EncodedTransaction, TransactionBinaryEncoding};

use tape_api::program::staking::PROGRAM_ID as STAKING_PROGRAM_ID;
use tape_api::program::tapedrive::{
    ASSOCIATED_TOKEN_ACCOUNT_PROGRAM_ID, PROGRAM_ID, SPL_TOKEN_PROGRAM_ID,
};
use tape_crypto::address::Address;
use tape_tx_v2::WireTransaction;

/// Solana System Program id
const SYSTEM_PROGRAM_ID: [u8; 32] = [0u8; 32];
/// Little-endian tag for `SystemInstruction::Transfer`
const SYSTEM_TRANSFER_TAG: [u8; 4] = 2u32.to_le_bytes();

/// Ceiling on one decoded transaction, with headroom above SIMD-0742's 8,192 B limit
const MAX_TRANSACTION_BYTES: usize = 10 * 1024;

/// Agave's own cap on one `getMultipleAccounts`
const MAX_ACCOUNTS: usize = 100;
/// Agave's own cap on one `getSignatureStatuses`
const MAX_SIGNATURES: usize = 256;

const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;

/// Why the gate turned a request away
///
/// The CLI retries every error that `RpcError::is_retriable` reads as
/// transient, so no message here may read that way.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    Method,
    Batch,
    Malformed,
    Accounts,
    Signatures,
    Undecodable,
    ForeignProgram,
    NoTapedrive,
}

impl Refusal {
    /// The JSON-RPC error code sent back
    pub fn code(self) -> i64 {
        match self {
            Refusal::Method => METHOD_NOT_FOUND,
            Refusal::Batch | Refusal::Malformed => INVALID_REQUEST,
            Refusal::Accounts
            | Refusal::Signatures
            | Refusal::Undecodable
            | Refusal::ForeignProgram
            | Refusal::NoTapedrive => INVALID_PARAMS,
        }
    }

    /// The JSON-RPC error message sent back
    pub fn message(self) -> String {
        match self {
            Refusal::Method => "Method not found".into(),
            Refusal::Batch => "batch requests are unavailable on this endpoint".into(),
            Refusal::Malformed => "expected one JSON-RPC request object".into(),
            Refusal::Accounts => format!("at most {MAX_ACCOUNTS} accounts per request"),
            Refusal::Signatures => format!("at most {MAX_SIGNATURES} signatures per request"),
            Refusal::Undecodable => "transaction could not be decoded".into(),
            Refusal::ForeignProgram => "transaction calls a program this endpoint does not relay".into(),
            Refusal::NoTapedrive => "transaction has no tapedrive instruction".into(),
        }
    }
}

/// Decides which requests a public instance answers and which transactions it relays
pub struct Gate {
    protocol_programs: [Address; 2],
    token_programs: [Address; 2],
}

impl Gate {
    /// A gate for the compiled protocol programs
    pub fn new() -> Self {
        Self {
            protocol_programs: [Address::from(PROGRAM_ID), Address::from(STAKING_PROGRAM_ID)],
            token_programs: [
                Address::from(ASSOCIATED_TOKEN_ACCOUNT_PROGRAM_ID),
                Address::from(SPL_TOKEN_PROGRAM_ID),
            ],
        }
    }

    /// Check one request against the allowlist
    pub fn check_request(&self, method: &str, params: &Value) -> Result<(), Refusal> {
        match method {
            "getAccountInfo" | "getLatestBlockhash" | "getBlockHeight" | "getGenesisHash"
            | "getTransaction" => Ok(()),
            "getMultipleAccounts" => check_list_len(params, MAX_ACCOUNTS, Refusal::Accounts),
            "getSignatureStatuses" => check_list_len(params, MAX_SIGNATURES, Refusal::Signatures),
            "sendTransaction" | "simulateTransaction" => self.check_submit(params),
            _other => Err(Refusal::Method),
        }
    }

    /// Check a `getTransaction` result before it is served or cached
    ///
    /// A null result passes, since the CLI polls until its transaction lands.
    /// Binary results arrive as `[blob, encoding]`, json and jsonParsed ones
    /// as a message object.
    pub fn check_transaction_result(&self, result: &Value) -> Result<(), Refusal> {
        if result.is_null() {
            return Ok(());
        }
        let transaction = result.get("transaction").ok_or(Refusal::Undecodable)?;
        let has_protocol = match transaction {
            Value::Array(encoded) => self.binary_calls_protocol(encoded)?,
            Value::Object(_) => self.json_calls_protocol(transaction)?,
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
                return Err(Refusal::Undecodable);
            }
        };
        if has_protocol {
            Ok(())
        } else {
            Err(Refusal::NoTapedrive)
        }
    }

    /// Whether a base64 or base58 transaction calls a protocol program at the top level
    fn binary_calls_protocol(&self, encoded: &[Value]) -> Result<bool, Refusal> {
        let blob = encoded
            .first()
            .and_then(Value::as_str)
            .ok_or(Refusal::Undecodable)?;
        let encoding = match encoded.get(1).and_then(Value::as_str) {
            Some("base64") => TransactionBinaryEncoding::Base64,
            Some("base58") => TransactionBinaryEncoding::Base58,
            Some(_) | None => return Err(Refusal::Undecodable),
        };
        let transaction = decode_binary(blob, encoding)?;
        Ok(self.classify_calls(&transaction)?.has_protocol)
    }

    /// Whether a json or jsonParsed transaction calls a protocol program at the top level
    ///
    /// json gives each instruction's program as an index into the account
    /// keys; jsonParsed gives the program id itself.
    fn json_calls_protocol(&self, transaction: &Value) -> Result<bool, Refusal> {
        let message = transaction.get("message").ok_or(Refusal::Undecodable)?;
        let keys = message
            .get("accountKeys")
            .and_then(Value::as_array)
            .ok_or(Refusal::Undecodable)?;
        let instructions = message
            .get("instructions")
            .and_then(Value::as_array)
            .ok_or(Refusal::Undecodable)?;

        let allowed: [String; 2] = self.protocol_programs.map(|id| id.to_string());
        for instruction in instructions {
            let program = match instruction.get("programId") {
                Some(program) => program.as_str(),
                None => instruction
                    .get("programIdIndex")
                    .and_then(Value::as_u64)
                    .and_then(|index| keys.get(usize::try_from(index).ok()?))
                    .and_then(Value::as_str),
            };
            if program.is_some_and(|p| allowed.iter().any(|id| id == p)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Submitted transactions must call a protocol program (with optional token helpers)
    /// or be a single-instruction V2 system transfer for authority funding and sweeps.
    fn check_submit(&self, params: &Value) -> Result<(), Refusal> {
        let blob = params
            .get(0)
            .and_then(Value::as_str)
            .ok_or(Refusal::Undecodable)?;
        let encoding = submit_encoding(params)?;
        let transaction = decode_binary(blob, encoding)?;

        if is_v2_system_transfer(&transaction) {
            return Ok(());
        }

        let calls = self.classify_calls(&transaction)?;
        if calls.has_foreign {
            return Err(Refusal::ForeignProgram);
        }
        if calls.has_protocol {
            Ok(())
        } else {
            Err(Refusal::NoTapedrive)
        }
    }

    /// Sort each top-level instruction by the program it calls
    ///
    /// Sanitized messages index top-level programs into their static keys,
    /// lookup tables included.
    fn classify_calls(&self, transaction: &WireTransaction) -> Result<Calls, Refusal> {
        let keys = transaction.static_account_keys();
        let mut calls = Calls { has_protocol: false, has_foreign: false };
        for instruction in transaction.instructions() {
            let program = keys
                .get(usize::from(instruction.program_id_index))
                .ok_or(Refusal::Undecodable)?;
            let program = Address::from(program.to_bytes());
            if self.protocol_programs.contains(&program) {
                calls.has_protocol = true;
            } else if !self.token_programs.contains(&program) {
                calls.has_foreign = true;
            }
        }
        Ok(calls)
    }
}

impl Default for Gate {
    fn default() -> Self {
        Self::new()
    }
}

/// Records whether top-level instructions call a protocol program or a foreign program
struct Calls {
    has_protocol: bool,
    has_foreign: bool,
}

/// Whether a transaction is a standalone V2 system transfer
fn is_v2_system_transfer(transaction: &WireTransaction) -> bool {
    if !matches!(transaction, WireTransaction::V2(_)) {
        return false;
    }
    let [instruction] = transaction.instructions() else {
        return false;
    };
    let Some(program) = transaction
        .static_account_keys()
        .get(usize::from(instruction.program_id_index))
    else {
        return false;
    };
    program.to_bytes() == SYSTEM_PROGRAM_ID
        && instruction.data.len() == size_of::<u32>() + size_of::<u64>()
        && instruction.data.starts_with(&SYSTEM_TRANSFER_TAG)
}

/// A list in the first param holds at most `max` entries
fn check_list_len(params: &Value, max: usize, refusal: Refusal) -> Result<(), Refusal> {
    let len = params
        .get(0)
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    if len > max {
        return Err(refusal);
    }
    Ok(())
}

/// Decode a base64 or base58 transaction payload.
///
/// Base64 supports Legacy, V0, V1, and SIMD-0759 V2 transactions up to
/// `MAX_TRANSACTION_BYTES`. Base58 stays Legacy/V0/V1 only, matching Agave.
fn decode_binary(blob: &str, encoding: TransactionBinaryEncoding) -> Result<WireTransaction, Refusal> {
    match encoding {
        TransactionBinaryEncoding::Base64 => {
            WireTransaction::decode_base64(blob, MAX_TRANSACTION_BYTES)
                .map_err(|_| Refusal::Undecodable)
        }
        TransactionBinaryEncoding::Base58 => {
            EncodedTransaction::Binary(blob.to_string(), TransactionBinaryEncoding::Base58)
                .decode()
                .map(WireTransaction::LegacyOrV1)
                .ok_or(Refusal::Undecodable)
        }
    }
}

/// The wire encoding of a submitted transaction; agave reads base58 when none is given
fn submit_encoding(params: &Value) -> Result<TransactionBinaryEncoding, Refusal> {
    let encoding = params
        .get(1)
        .and_then(|config| config.get("encoding"))
        .and_then(Value::as_str);
    match encoding {
        None | Some("base58") => Ok(TransactionBinaryEncoding::Base58),
        Some("base64") => Ok(TransactionBinaryEncoding::Base64),
        Some(_) => Err(Refusal::Undecodable),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use solana_message::v1::{Message as V1Message, TransactionConfig};
    use solana_message::{
        AccountMeta, Address as SolanaAddress, Hash, Instruction, Message, VersionedMessage,
    };
    use solana_system_interface::instruction as system_instruction;
    use solana_transaction::Signature;
    use solana_transaction::versioned::VersionedTransaction;
    use tape_api::helpers::build_authority_with_tokens_ix;
    use tape_api::instruction::{build_close_tape_ix, build_reserve_tape_ix};
    use tape_core::tape::TapeFlags;
    use tape_core::types::coin::TAPE;
    use tape_core::types::{EpochNumber, StorageUnits};
    use tape_rpc::RpcError;
    use tape_tx_v2::{TypedSignature, V2Transaction};

    const SYSTEM_PROGRAM: &str = "11111111111111111111111111111111";

    fn payer() -> Address {
        Address::new_unique()
    }

    /// Sign nothing: the gate reads structure, and sanitize only counts signatures
    fn encode(message: VersionedMessage) -> String {
        let signers = usize::from(message.header().num_required_signatures);
        let transaction = VersionedTransaction {
            signatures: vec![Signature::default(); signers],
            message,
        };
        let raw = wincode::serialize(&transaction).expect("encode");
        base64::encode(raw)
    }

    /// A v1 message, which is what the CLI sends
    fn v1(payer: Address, instructions: &[Instruction]) -> String {
        let message = V1Message::try_compile_with_config(
            &(*payer.as_bytes()).into(),
            instructions,
            Hash::default(),
            TransactionConfig::empty().with_compute_unit_limit(200_000),
        )
        .expect("compile");
        encode(VersionedMessage::V1(message))
    }

    fn legacy(payer: Address, instructions: &[Instruction]) -> String {
        let message = Message::new_with_blockhash(
            instructions,
            Some(&(*payer.as_bytes()).into()),
            &Hash::default(),
        );
        encode(VersionedMessage::Legacy(message))
    }

    fn call(program: [u8; 32], payer: Address) -> Instruction {
        Instruction::new_with_bytes(
            program.into(),
            &[1, 2, 3],
            vec![AccountMeta::new((*payer.as_bytes()).into(), true)],
        )
    }

    fn system_transfer(payer: Address) -> Instruction {
        let program: SolanaAddress = SYSTEM_PROGRAM.parse().expect("system id");
        call(program.to_bytes(), payer)
    }

    fn send(blob: &str) -> Value {
        json!([blob, {"encoding": "base64", "skipPreflight": true}])
    }

    // the CLI's read methods pass
    #[test]
    fn cli_reads() {
        let gate = Gate::new();

        let methods = [
            "getAccountInfo",
            "getLatestBlockhash",
            "getBlockHeight",
            "getGenesisHash",
            "getTransaction",
        ];
        for method in methods {
            assert_eq!(gate.check_request(method, &json!([])), Ok(()), "{method}");
        }
    }

    // methods outside the CLI surface read as unknown, getMembership included
    #[test]
    fn unknown_methods() {
        let gate = Gate::new();

        for method in ["getBalance", "getBlock", "getSlot", "getMembership", "requestAirdrop", "getProgramAccounts"] {
            assert_eq!(gate.check_request(method, &json!([])), Err(Refusal::Method), "{method}");
        }
    }

    // list params are capped at agave's own limits
    #[test]
    fn list_caps() {
        let gate = Gate::new();
        let accounts: Vec<String> = vec!["x".into(); MAX_ACCOUNTS + 1];
        let signatures: Vec<String> = vec!["x".into(); MAX_SIGNATURES];

        let too_many = gate.check_request("getMultipleAccounts", &json!([accounts]));
        let at_cap = gate.check_request("getSignatureStatuses", &json!([signatures]));

        assert_eq!(too_many, Err(Refusal::Accounts));
        assert_eq!(at_cap, Ok(()));
    }

    // the create transaction the CLI builds is relayed
    #[test]
    fn create_tape() {
        let gate = Gate::new();
        let payer = payer();
        let tape_key = Address::new_unique();
        let mut instructions = build_authority_with_tokens_ix(payer, tape_key, TAPE(1))
            .expect("token ixs");
        instructions.push(build_reserve_tape_ix(
            payer,
            tape_key,
            StorageUnits(1 << 20),
            EpochNumber(2),
            TapeFlags::NONE,
        ));

        let verdict = gate.check_request("sendTransaction", &send(&v1(payer, &instructions)));

        assert_eq!(verdict, Ok(()));
    }

    // the close transaction the CLI builds is relayed
    #[test]
    fn close_tape() {
        let gate = Gate::new();
        let payer = payer();
        let tape_key = Address::new_unique();
        let instructions = [build_close_tape_ix(payer, tape_key, Address::new_unique())];

        let verdict = gate.check_request("sendTransaction", &send(&v1(payer, &instructions)));

        assert_eq!(verdict, Ok(()));
    }

    // a tapedrive call alongside a foreign program is refused
    #[test]
    fn piggyback() {
        let gate = Gate::new();
        let payer = payer();
        let instructions = [call(PROGRAM_ID, payer), system_transfer(payer)];

        let verdict = gate.check_request("sendTransaction", &send(&v1(payer, &instructions)));

        assert_eq!(verdict, Err(Refusal::ForeignProgram));
    }

    // token instructions alone are refused
    #[test]
    fn token_only() {
        let gate = Gate::new();
        let payer = payer();
        let instructions = [call(SPL_TOKEN_PROGRAM_ID, payer)];

        let verdict = gate.check_request("simulateTransaction", &send(&legacy(payer, &instructions)));

        assert_eq!(verdict, Err(Refusal::NoTapedrive));
    }

    // agave reads base58 when a submit gives no encoding
    #[test]
    fn submit_default() {
        let unnamed = submit_encoding(&json!(["blob"]));
        let named = submit_encoding(&json!(["blob", {"encoding": "base64"}]));

        assert_eq!(unnamed, Ok(TransactionBinaryEncoding::Base58));
        assert_eq!(named, Ok(TransactionBinaryEncoding::Base64));
    }

    // bytes that are not a transaction are refused
    #[test]
    fn garbage_submit() {
        let gate = Gate::new();

        let verdict = gate.check_request("sendTransaction", &send("AAAA"));

        assert_eq!(verdict, Err(Refusal::Undecodable));
    }

    // getTransaction results must be tapedrive transactions; null passes
    #[test]
    fn transaction_result() {
        let gate = Gate::new();
        let payer = payer();
        let ours = json!({"transaction": [legacy(payer, &[call(PROGRAM_ID, payer)]), "base64"]});
        let theirs = json!({"transaction": [legacy(payer, &[system_transfer(payer)]), "base64"]});

        assert_eq!(gate.check_transaction_result(&ours), Ok(()));
        assert_eq!(gate.check_transaction_result(&theirs), Err(Refusal::NoTapedrive));
        assert_eq!(gate.check_transaction_result(&Value::Null), Ok(()));
    }

    // the read the SDK learns its written tracks from passes, request and
    // result: the events sit in the result's inner instructions
    #[test]
    fn transaction_events() {
        let gate = Gate::new();
        let payer = payer();
        let params = json!(["signature", {
            "encoding": "base64",
            "commitment": "confirmed",
            "maxSupportedTransactionVersion": 2,
        }]);
        let result = json!({
            "slot": 7,
            "transaction": [v1(payer, &[call(PROGRAM_ID, payer)]), "base64"],
            "meta": {
                "err": null,
                "innerInstructions": [{
                    "index": 0,
                    "instructions": [{
                        "programIdIndex": 1,
                        "accounts": [2],
                        "data": "3Bxs",
                        "stackHeight": 2,
                    }],
                }],
            },
        });

        assert_eq!(gate.check_request("getTransaction", &params), Ok(()));
        assert_eq!(gate.check_transaction_result(&result), Ok(()));
    }

    // json results name programs by account index, jsonParsed results by id
    #[test]
    fn json_results() {
        let gate = Gate::new();
        let tapedrive = Address::from(PROGRAM_ID).to_string();
        let payer = Address::new_unique().to_string();
        let json = json!({"transaction": {"message": {
            "accountKeys": [payer, tapedrive],
            "instructions": [{"programIdIndex": 1, "accounts": [0]}],
        }}});
        let parsed = json!({"transaction": {"message": {
            "accountKeys": [{"pubkey": payer}],
            "instructions": [{"programId": tapedrive, "accounts": [payer]}],
        }}});
        let theirs = json!({"transaction": {"message": {
            "accountKeys": [payer, SYSTEM_PROGRAM],
            "instructions": [{"programIdIndex": 1, "accounts": [0]}],
        }}});

        assert_eq!(gate.check_transaction_result(&json), Ok(()));
        assert_eq!(gate.check_transaction_result(&parsed), Ok(()));
        assert_eq!(gate.check_transaction_result(&theirs), Err(Refusal::NoTapedrive));
    }

    // the CLI's own retry rule reads no refusal message as transient
    #[test]
    fn messages_not_retried() {
        let refusals = [
            Refusal::Method,
            Refusal::Batch,
            Refusal::Malformed,
            Refusal::Accounts,
            Refusal::Signatures,
            Refusal::Undecodable,
            Refusal::ForeignProgram,
            Refusal::NoTapedrive,
        ];

        for refusal in refusals {
            let error = RpcError::Request(refusal.message());
            assert!(!error.is_retriable(), "{refusal:?} reads as retriable");
        }
    }

    /// A SIMD-0759 V2 ML-DSA-44 transaction encoded as base64
    fn v2_ml_dsa_44(payer: Address, instructions: &[Instruction]) -> String {
        let message = V1Message::try_compile_with_config(
            &(*payer.as_bytes()).into(),
            instructions,
            Hash::default(),
            TransactionConfig::empty().with_compute_unit_limit(200_000),
        )
        .expect("compile v1 message");
        let signers = usize::from(message.header.num_required_signatures);
        let signatures = (0..signers)
            .map(|_| {
                TypedSignature::try_ml_dsa_44(252, vec![0xaa; 1312], vec![0xbb; 2420])
                    .expect("valid ml-dsa-44 signature")
            })
            .collect();
        let tx = V2Transaction::try_from_parts(message, signatures).expect("build v2 tx");
        WireTransaction::from(tx).to_base64().expect("encode v2 base64")
    }

    /// Minimal Bitcoin-alphabet base58 encoder for legacy vs V2 base58 gate tests
    fn encode_base58(input: &[u8]) -> String {
        const ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
        let leading_zeros = input.iter().take_while(|&&b| b == 0).count();
        let mut digits = vec![0u8];
        for &byte in input {
            let mut carry = u32::from(byte);
            for digit in &mut digits {
                carry += u32::from(*digit) << 8;
                *digit = (carry % 58) as u8;
                carry /= 58;
            }
            while carry > 0 {
                digits.push((carry % 58) as u8);
                carry /= 58;
            }
        }
        let mut out = String::with_capacity(leading_zeros + digits.len());
        for _ in 0..leading_zeros {
            out.push('1');
        }
        for &digit in digits.iter().rev() {
            out.push(ALPHABET[usize::from(digit)] as char);
        }
        out
    }

    // V2 ML-DSA-44 submits and simulates calling tapedrive pass; foreign or non-tapedrive calls are refused
    #[test]
    fn v2_ml_dsa_44_submit_and_simulate() {
        let gate = Gate::new();
        let payer = payer();
        let tapedrive_only = v2_ml_dsa_44(payer, &[call(PROGRAM_ID, payer)]);
        let with_token = v2_ml_dsa_44(
            payer,
            &[call(SPL_TOKEN_PROGRAM_ID, payer), call(PROGRAM_ID, payer)],
        );
        let unrelated_only = v2_ml_dsa_44(payer, &[system_transfer(payer)]);
        let piggybacked = v2_ml_dsa_44(payer, &[call(PROGRAM_ID, payer), system_transfer(payer)]);
        let token_only = v2_ml_dsa_44(payer, &[call(SPL_TOKEN_PROGRAM_ID, payer)]);

        assert_eq!(gate.check_request("sendTransaction", &send(&tapedrive_only)), Ok(()));
        assert_eq!(gate.check_request("simulateTransaction", &send(&tapedrive_only)), Ok(()));
        assert_eq!(gate.check_request("sendTransaction", &send(&with_token)), Ok(()));
        assert_eq!(
            gate.check_request("sendTransaction", &send(&unrelated_only)),
            Err(Refusal::ForeignProgram)
        );
        assert_eq!(
            gate.check_request("simulateTransaction", &send(&unrelated_only)),
            Err(Refusal::ForeignProgram)
        );
        assert_eq!(
            gate.check_request("sendTransaction", &send(&piggybacked)),
            Err(Refusal::ForeignProgram)
        );
        assert_eq!(
            gate.check_request("simulateTransaction", &send(&token_only)),
            Err(Refusal::NoTapedrive)
        );
    }

    // V2 ML-DSA-44 getTransaction results pass when calling tapedrive and fail otherwise
    #[test]
    fn v2_ml_dsa_44_transaction_result() {
        let gate = Gate::new();
        let payer = payer();
        let ours = json!({
            "slot": 42,
            "transaction": [v2_ml_dsa_44(payer, &[call(PROGRAM_ID, payer)]), "base64"],
            "version": 2,
        });
        let theirs = json!({
            "slot": 42,
            "transaction": [v2_ml_dsa_44(payer, &[system_transfer(payer)]), "base64"],
            "version": 2,
        });

        assert_eq!(gate.check_transaction_result(&ours), Ok(()));
        assert_eq!(gate.check_transaction_result(&theirs), Err(Refusal::NoTapedrive));
    }

    // base58 stays supported for legacy transactions and rejects V2 cleanly
    #[test]
    fn base58_legacy_allowed_and_v2_rejected() {
        let gate = Gate::new();
        let payer = payer();

        let legacy_msg = Message::new_with_blockhash(
            &[call(PROGRAM_ID, payer)],
            Some(&(*payer.as_bytes()).into()),
            &Hash::default(),
        );
        let legacy_tx = VersionedTransaction {
            signatures: vec![Signature::default()],
            message: VersionedMessage::Legacy(legacy_msg),
        };
        let legacy_b58 = encode_base58(&wincode::serialize(&legacy_tx).expect("encode legacy"));

        let v2_msg = V1Message::try_compile_with_config(
            &(*payer.as_bytes()).into(),
            &[call(PROGRAM_ID, payer)],
            Hash::default(),
            TransactionConfig::empty(),
        )
        .expect("compile v1 message");
        let v2_tx = V2Transaction::try_from_parts(v2_msg, vec![TypedSignature::ed25519([0x11; 64])])
            .expect("build v2 tx");
        let v2_b58 = encode_base58(&v2_tx.to_bytes().expect("encode v2"));

        assert_eq!(
            gate.check_request("sendTransaction", &json!([legacy_b58])),
            Ok(())
        );
        assert_eq!(
            gate.check_transaction_result(&json!({"transaction": [legacy_b58, "base58"]})),
            Ok(())
        );
        assert_eq!(
            gate.check_request("sendTransaction", &json!([v2_b58])),
            Err(Refusal::Undecodable)
        );
        assert_eq!(
            gate.check_transaction_result(&json!({"transaction": [v2_b58, "base58"]})),
            Err(Refusal::Undecodable)
        );
    }

    // staking program transactions pass submit, simulate, and getTransaction (binary and json)
    #[test]
    fn staking_program_allowed() {
        let gate = Gate::new();
        let payer = payer();
        let staking_v1 = v1(payer, &[call(STAKING_PROGRAM_ID, payer)]);
        let staking_with_token = v2_ml_dsa_44(
            payer,
            &[call(SPL_TOKEN_PROGRAM_ID, payer), call(STAKING_PROGRAM_ID, payer)],
        );

        assert_eq!(gate.check_request("sendTransaction", &send(&staking_v1)), Ok(()));
        assert_eq!(gate.check_request("simulateTransaction", &send(&staking_v1)), Ok(()));
        assert_eq!(gate.check_request("sendTransaction", &send(&staking_with_token)), Ok(()));
        assert_eq!(
            gate.check_transaction_result(&json!({"transaction": [staking_v1, "base64"]})),
            Ok(())
        );
        assert_eq!(
            gate.check_transaction_result(&json!({"transaction": [staking_with_token, "base64"]})),
            Ok(())
        );

        let staking_id = Address::from(STAKING_PROGRAM_ID).to_string();
        let payer_str = payer.to_string();
        let json_res = json!({"transaction": {"message": {
            "accountKeys": [payer_str, staking_id],
            "instructions": [{"programIdIndex": 1, "accounts": [0]}],
        }}});
        let parsed_res = json!({"transaction": {"message": {
            "accountKeys": [{"pubkey": payer_str}],
            "instructions": [{"programId": staking_id, "accounts": [payer_str]}],
        }}});

        assert_eq!(gate.check_transaction_result(&json_res), Ok(()));
        assert_eq!(gate.check_transaction_result(&parsed_res), Ok(()));
    }

    // single-instruction V2 system transfers pass submit and simulate
    #[test]
    fn v2_system_transfer_allowed() {
        let gate = Gate::new();
        let from = payer();
        let to = Address::new_unique();
        let ix = system_instruction::transfer(&(*from.as_bytes()).into(), &(*to.as_bytes()).into(), 50_000);
        let blob = v2_ml_dsa_44(from, &[ix]);

        assert_eq!(gate.check_request("sendTransaction", &send(&blob)), Ok(()));
        assert_eq!(gate.check_request("simulateTransaction", &send(&blob)), Ok(()));
        assert_eq!(
            gate.check_transaction_result(&json!({"transaction": [blob, "base64"]})),
            Err(Refusal::NoTapedrive)
        );
    }

    // non-V2 transfers, multi-instruction transfers, and other system instructions are rejected
    #[test]
    fn system_transfer_restrictions() {
        let gate = Gate::new();
        let from = payer();
        let to = Address::new_unique();
        let from_addr: SolanaAddress = (*from.as_bytes()).into();
        let to_addr: SolanaAddress = (*to.as_bytes()).into();

        let transfer_ix = system_instruction::transfer(&from_addr, &to_addr, 50_000);
        let create_ix = system_instruction::create_account(
            &from_addr,
            &to_addr,
            1_000_000,
            64,
            &PROGRAM_ID.into(),
        );
        let allocate_ix = system_instruction::allocate(&from_addr, 64);

        let v1_transfer = v1(from, std::slice::from_ref(&transfer_ix));
        let legacy_transfer = legacy(from, std::slice::from_ref(&transfer_ix));
        let v2_create = v2_ml_dsa_44(from, &[create_ix]);
        let v2_allocate = v2_ml_dsa_44(from, &[allocate_ix]);
        let v2_two_transfers = v2_ml_dsa_44(from, &[transfer_ix.clone(), transfer_ix.clone()]);
        let v2_piggyback = v2_ml_dsa_44(from, &[transfer_ix, call(PROGRAM_ID, from)]);

        for blob in [
            v1_transfer,
            legacy_transfer,
            v2_create,
            v2_allocate,
            v2_two_transfers,
            v2_piggyback,
        ] {
            assert_eq!(
                gate.check_request("sendTransaction", &send(&blob)),
                Err(Refusal::ForeignProgram)
            );
            assert_eq!(
                gate.check_request("simulateTransaction", &send(&blob)),
                Err(Refusal::ForeignProgram)
            );
        }
    }
}
