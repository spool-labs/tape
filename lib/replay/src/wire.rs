//! Minimal deserialisation of a `getBlock` response.
//!
//! The typed solana client walks every response byte into a `serde_json::Value`
//! tree and back out through `from_value`, and its `EncodedTransaction`,
//! `UiMessage` and `UiInstruction` are `#[serde(untagged)]`, so each one buffers
//! into a second intermediate tree just to pick a variant.
//!
//! We pin the request to `encoding: base64` and `transactionDetails: full`, so
//! the response shape is fixed and none of that is needed. Only the fields the
//! parser reads are declared here, and serde drops the rest without building
//! them. Balances alone are 40% of a mainnet block and are never read.
//!
//! The transaction arrives as one base64 blob, not a tree of strings to parse
//! and base58-decode. Meta keeps its json shape. Events are read from its
//! inner instructions, which carry the stack height each one ran at.

use serde::Deserialize;
use serde::de::IgnoredAny;
use tape_crypto::address::Address;
use tape_crypto::tx::Txid;
use tape_tx_v2::{TxV2Error, WireTransaction};

/// Ceiling on one decoded transaction, with headroom above the V2 transaction
/// size limit so a larger limit upstream does not silently start failing here.
const MAX_TRANSACTION_BYTES: usize = 10 * 1024;

/// A confirmed block, carrying only what the parser consumes.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Block {
    pub previous_blockhash: String,
    pub blockhash: String,
    pub parent_slot: u64,
    pub block_time: Option<i64>,
    pub transactions: Option<Vec<Transaction>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Transaction {
    pub transaction: TransactionBody,
    pub meta: Option<Meta>,
}

/// The transaction itself, decoded from the `[base64, "base64"]` pair.
#[derive(Debug, Clone, Default)]
pub struct TransactionBody {
    pub txid: Option<Txid>,
    pub signatures: Vec<Signature>,
    pub message: Message,
}

#[derive(Debug, Clone, Default)]
pub struct Message {
    pub account_keys: Vec<Address>,
    pub instructions: Vec<CompiledInstruction>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct CompiledInstruction {
    pub program_id_index: u8,
    pub accounts: Vec<u8>,
    /// Raw payload. Base58 on the meta side, already bytes on the wire side.
    #[serde(deserialize_with = "base58_bytes")]
    pub data: Vec<u8>,
    /// Depth in the call stack, 2 for a call made by a transaction's own
    /// instruction. Only an inner instruction carries one.
    pub stack_height: Option<u32>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Meta {
    /// Null on success. Held as `IgnoredAny` because only its presence is read,
    /// so a failed transaction never builds its error tree.
    pub err: Option<IgnoredAny>,
    pub inner_instructions: Option<Vec<InnerInstructions>>,
    pub loaded_addresses: Option<LoadedAddresses>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct InnerInstructions {
    pub index: u8,
    pub instructions: Vec<CompiledInstruction>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct LoadedAddresses {
    #[serde(deserialize_with = "base58_addresses")]
    pub writable: Vec<Address>,
    #[serde(deserialize_with = "base58_addresses")]
    pub readonly: Vec<Address>,
}

/// A transaction signature, kept as bytes so a txid needs no decode.
pub type Signature = [u8; 64];

impl TransactionBody {
    /// Decode the base64 payload an rpc returns for a transaction
    fn try_from_base64(payload: &str) -> Result<Self, &'static str> {
        let wire = WireTransaction::decode_base64(payload, MAX_TRANSACTION_BYTES).map_err(
            |err| match err {
                TxV2Error::InvalidBase64(_) => "transaction is not base64",
                _ => "transaction did not decode",
            },
        )?;
        let txid = wire.txid().ok();
        let signatures = match &wire {
            WireTransaction::LegacyOrV1(tx) => tx
                .signatures
                .iter()
                .filter_map(|sig| sig.as_ref().try_into().ok())
                .collect(),
            WireTransaction::V2(_) => Vec::new(),
        };

        Ok(Self {
            txid,
            signatures,
            message: Message {
                account_keys: wire
                    .static_account_keys()
                    .iter()
                    .map(|key| Address::from(key.to_bytes()))
                    .collect(),
                instructions: wire
                    .instructions()
                    .iter()
                    .map(|ix| CompiledInstruction {
                        program_id_index: ix.program_id_index,
                        accounts: ix.accounts.clone(),
                        data: ix.data.clone(),
                        stack_height: None,
                    })
                    .collect(),
            },
        })
    }
}

impl<'de> Deserialize<'de> for TransactionBody {
    /// Reads the `[payload, "base64"]` pair. The encoding name is checked, so an
    /// rpc still answering json fails loudly instead of dropping every event.
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        use serde::de::Error;

        let (payload, encoding) = <(String, String)>::deserialize(de)?;
        if encoding != "base64" {
            return Err(D::Error::custom(format!("transaction encoding {encoding}, want base64")));
        }
        Self::try_from_base64(&payload).map_err(D::Error::custom)
    }
}

fn base58_bytes<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Vec<u8>, D::Error> {
    let encoded = String::deserialize(de)?;
    bs58::decode(&encoded)
        .into_vec()
        .map_err(|_| serde::de::Error::custom("instruction data is not base58"))
}

fn base58_addresses<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Vec<Address>, D::Error> {
    let encoded = Vec::<String>::deserialize(de)?;
    encoded
        .iter()
        .map(|key| key.parse().map_err(|_| serde::de::Error::custom("address is not base58")))
        .collect()
}

impl Transaction {
    /// A transaction with no meta is treated as failed, matching the typed path.
    pub fn is_failed(&self) -> bool {
        self.meta.as_ref().is_none_or(|meta| meta.err.is_some())
    }

    /// List every account an instruction index can point at
    ///
    /// Solana resolves compiled-instruction indices against static keys, then
    /// ALT-loaded writable, then ALT-loaded readonly. Order is load-bearing.
    pub fn get_account_keys(&self) -> Vec<Address> {
        let mut keys = self.transaction.message.account_keys.clone();
        let loaded = self.meta.as_ref().and_then(|meta| meta.loaded_addresses.as_ref());
        if let Some(loaded) = loaded {
            keys.extend(loaded.writable.iter().copied());
            keys.extend(loaded.readonly.iter().copied());
        }
        keys
    }
}

/// Build the wire shape from the typed one.
///
/// The hot path deserialises straight into these types. litesvm has no JSON at
/// all, it builds `UiConfirmedBlock` structurally, so it converts rather than
/// growing a second construction path. The parser tests do the same, and so
/// does a reader of one `getTransaction` result.
mod from_typed {
    use solana_transaction_status::{
        EncodedTransaction, EncodedTransactionWithStatusMeta, TransactionBinaryEncoding,
        UiCompiledInstruction, UiConfirmedBlock, UiInstruction, UiMessage,
    };

    use super::{
        Address, Block, CompiledInstruction, IgnoredAny, InnerInstructions, LoadedAddresses,
        Message, Meta, Signature, Transaction, TransactionBody, Txid,
    };

    fn validate_instruction_indices(tx: &Transaction) -> Result<(), String> {
        let loaded_count = tx
            .meta
            .as_ref()
            .and_then(|meta| meta.loaded_addresses.as_ref())
            .map_or(0, |loaded| loaded.writable.len() + loaded.readonly.len());
        let key_count = tx.transaction.message.account_keys.len() + loaded_count;

        let validate = |ix: &CompiledInstruction| {
            if usize::from(ix.program_id_index) >= key_count {
                return Err("instruction program index is out of range".to_owned());
            }
            if ix.accounts.iter().any(|index| usize::from(*index) >= key_count) {
                return Err("instruction account index is out of range".to_owned());
            }
            Ok(())
        };

        tx.transaction.message.instructions.iter().try_for_each(&validate)?;
        if let Some(meta) = &tx.meta {
            if let Some(inner) = &meta.inner_instructions {
                inner.iter().flat_map(|set| &set.instructions).try_for_each(validate)?;
            }
        }
        Ok(())
    }

    impl TryFrom<UiConfirmedBlock> for Block {
        type Error = String;

        fn try_from(block: UiConfirmedBlock) -> Result<Self, Self::Error> {
            let transactions = block
                .transactions
                .map(|txs| {
                    txs.into_iter()
                        .map(Transaction::try_from)
                        .collect::<Result<Vec<_>, _>>()
                })
                .transpose()?;

            Ok(Self {
                previous_blockhash: block.previous_blockhash,
                blockhash: block.blockhash,
                parent_slot: block.parent_slot,
                block_time: block.block_time,
                transactions,
            })
        }
    }

    impl TryFrom<UiCompiledInstruction> for CompiledInstruction {
        type Error = String;

        fn try_from(ix: UiCompiledInstruction) -> Result<Self, Self::Error> {
            Ok(Self {
                program_id_index: ix.program_id_index,
                accounts: ix.accounts,
                data: bs58::decode(&ix.data)
                    .into_vec()
                    .map_err(|_| "instruction data is not base58".to_owned())?,
                stack_height: ix.stack_height,
            })
        }
    }

    impl TryFrom<EncodedTransactionWithStatusMeta> for Transaction {
        type Error = String;

        fn try_from(tx: EncodedTransactionWithStatusMeta) -> Result<Self, Self::Error> {
            let body = match tx.transaction {
                EncodedTransaction::Json(ui_tx) => {
                    let signatures = ui_tx
                        .signatures
                        .iter()
                        .map(|sig| {
                            let decoded = bs58::decode(sig)
                                .into_vec()
                                .map_err(|_| "transaction signature is not base58".to_owned())?;
                            let signature: Signature =
                                decoded.as_slice().try_into().map_err(|_| {
                                    "transaction signature has invalid length".to_owned()
                                })?;
                            Ok(signature)
                        })
                        .collect::<Result<Vec<_>, String>>()?;
                    let txid = signatures.first().copied().map(Txid::from);
                    TransactionBody {
                        txid,
                        signatures,
                        message: match ui_tx.message {
                            UiMessage::Raw(raw) => Message {
                                account_keys: raw
                                    .account_keys
                                    .iter()
                                    .map(|key| {
                                        key.parse::<Address>()
                                            .map_err(|_| "account key is not base58".to_owned())
                                    })
                                    .collect::<Result<Vec<_>, _>>()?,
                                instructions: raw
                                    .instructions
                                    .into_iter()
                                    .map(CompiledInstruction::try_from)
                                    .collect::<Result<Vec<_>, _>>()?,
                            },
                            UiMessage::Parsed(_) => {
                                return Err("parsed transaction message is unsupported".to_owned());
                            }
                        },
                    }
                }
                // What `getTransaction` returns under the encoding the client asks for.
                EncodedTransaction::Binary(payload, TransactionBinaryEncoding::Base64) => {
                    TransactionBody::try_from_base64(&payload)?
                }
                _ => return Err("transaction encoding is unsupported".to_owned()),
            };

            let meta = tx
                .meta
                .map(|meta| {
                    let inner_instructions = meta
                        .inner_instructions
                        .map(|sets| {
                            sets.into_iter()
                                .map(|set| {
                                    let instructions = set
                                        .instructions
                                        .into_iter()
                                        .map(|ix| match ix {
                                            UiInstruction::Compiled(ix) => {
                                                CompiledInstruction::try_from(ix)
                                            }
                                            UiInstruction::Parsed(_) => {
                                                Err("parsed inner instruction is unsupported"
                                                    .to_owned())
                                            }
                                        })
                                        .collect::<Result<Vec<_>, _>>()?;
                                    Ok(InnerInstructions {
                                        index: set.index,
                                        instructions,
                                    })
                                })
                                .collect::<Result<Vec<_>, String>>()
                        })
                        .transpose()?;
                    let loaded_addresses = meta
                        .loaded_addresses
                        .map(|loaded| {
                            let writable = loaded
                                .writable
                                .iter()
                                .map(|key| {
                                    key.parse::<Address>()
                                        .map_err(|_| "loaded address is not base58".to_owned())
                                })
                                .collect::<Result<Vec<_>, _>>()?;
                            let readonly = loaded
                                .readonly
                                .iter()
                                .map(|key| {
                                    key.parse::<Address>()
                                        .map_err(|_| "loaded address is not base58".to_owned())
                                })
                                .collect::<Result<Vec<_>, _>>()?;
                            Ok::<LoadedAddresses, String>(LoadedAddresses { writable, readonly })
                        })
                        .transpose()?;

                    Ok::<Meta, String>(Meta {
                        err: meta.status.is_err().then_some(IgnoredAny),
                        inner_instructions,
                        loaded_addresses,
                    })
                })
                .transpose()?;

            let transaction = Self {
                transaction: body,
                meta,
            };
            validate_instruction_indices(&transaction)?;
            Ok(transaction)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Shaped like a real getBlock response, including the fields we drop, so a
    // rename that misses camelCase shows up as an empty field rather than as a
    // deserialisation error.
    const RESPONSE: &str = r#"{
      "blockhash": "9zc1abc",
      "previousBlockhash": "8yb0def",
      "parentSlot": 430,
      "blockTime": 1700000000,
      "blockHeight": 400,
      "rewards": [],
      "numRewardPartitions": null,
      "transactions": [
        {
          "transaction": ["__TX_B64__", "base64"],
          "meta": {
            "err": null,
            "status": {"Ok": null},
            "fee": 5000,
            "preBalances": [100, 200],
            "postBalances": [95, 200],
            "preTokenBalances": [],
            "postTokenBalances": [],
            "rewards": [],
            "computeUnitsConsumed": 11965,
            "innerInstructions": [
              {"index": 0, "instructions": [
                {"programIdIndex": 1, "accounts": [0, 1], "data": "3Bxs", "stackHeight": 2}
              ]}
            ],
            "logMessages": ["Program ProgramOne invoke [1]", "Program ProgramOne success"],
            "loadedAddresses": {"writable": ["__WRITABLE__"], "readonly": ["__READONLY__"]}
          }
        }
      ]
    }"#;

    /// The fixture with its placeholders filled in.
    fn response() -> String {
        let (encoded, _, _) = encoded_transaction();
        RESPONSE
            .replace("__TX_B64__", &encoded)
            .replace("__WRITABLE__", &bs58::encode([3u8; 32]).into_string())
            .replace("__READONLY__", &bs58::encode([4u8; 32]).into_string())
    }

    /// A one-instruction transaction in the shape the rpc returns under base64.
    fn encoded_transaction() -> (String, [u8; 32], [u8; 32]) {
        use solana_transaction::versioned::VersionedTransaction;

        let account = [7u8; 32];
        let program = [9u8; 32];
        let message = solana_message::Message::new_with_blockhash(
            &[solana_instruction::Instruction::new_with_bytes(
                program.into(),
                &[1, 2, 3],
                vec![solana_instruction::AccountMeta::new(account.into(), true)],
            )],
            Some(&account.into()),
            &Default::default(),
        );
        let tx = VersionedTransaction {
            signatures: vec![solana_transaction::Signature::from([5u8; 64])],
            message: solana_message::VersionedMessage::Legacy(message),
        };
        let raw = wincode::serialize(&tx).expect("encode");
        (base64::encode(raw), account, program)
    }

    // Deserializes every wire block field read by the parser.
    #[test]
    fn deserialises_parser_fields() {
        let (_, account, program) = encoded_transaction();
        let writable = Address::from([3u8; 32]);
        let readonly = Address::from([4u8; 32]);
        let block: Block = serde_json::from_str(&response()).expect("valid block");

        assert_eq!(block.blockhash, "9zc1abc");
        assert_eq!(block.previous_blockhash, "8yb0def");
        assert_eq!(block.parent_slot, 430);
        assert_eq!(block.block_time, Some(1700000000));

        let txs = block.transactions.expect("transactions present");
        assert_eq!(txs.len(), 1);
        let tx = &txs[0];
        assert!(!tx.is_failed());
        assert_eq!(tx.transaction.signatures, [[5u8; 64]]);
        // The payer signs, so it leads the keys and the program follows.
        assert!(tx.transaction.message.account_keys.contains(&Address::from(account)));
        assert!(tx.transaction.message.account_keys.contains(&Address::from(program)));

        let ix = &tx.transaction.message.instructions[0];
        assert_eq!(ix.data, vec![1, 2, 3], "instruction payload survives as bytes");

        let meta = tx.meta.as_ref().expect("meta present");

        let inner = meta.inner_instructions.as_deref().expect("inner present");
        assert_eq!(inner[0].index, 0);
        assert_eq!(inner[0].instructions[0].program_id_index, 1);
        assert_eq!(inner[0].instructions[0].accounts, [0, 1]);
        assert_eq!(inner[0].instructions[0].stack_height, Some(2));
        assert_eq!(ix.stack_height, None, "a top-level instruction carries none");
        assert_eq!(
            inner[0].instructions[0].data,
            bs58::decode("3Bxs").into_vec().expect("base58"),
            "meta instructions stay base58 in every encoding"
        );

        let loaded = meta.loaded_addresses.as_ref().expect("loaded present");
        assert_eq!(loaded.writable, [writable]);
        assert_eq!(loaded.readonly, [readonly]);
    }

    #[test]
    fn err_marks_the_transaction_failed() {
        let failed = response().replace(
            r#""err": null"#,
            r#""err": {"InstructionError": [1, {"Custom": 98}]}"#,
        );
        let block: Block = serde_json::from_str(&failed).expect("valid block");
        assert!(block.transactions.expect("transactions")[0].is_failed());
    }

    // Absent transactions and metadata fields deserialize cleanly.
    #[test]
    fn absent_transactions_and_meta() {
        let block: Block = serde_json::from_str(r#"{"blockhash":"h","parentSlot":1}"#)
            .expect("sparse block");
        assert!(block.transactions.is_none());
        assert_eq!(block.blockhash, "h");

        let (encoded, _, _) = encoded_transaction();
        let without_meta =
            format!(r#"{{"transactions":[{{"transaction":["{encoded}","base64"]}}]}}"#);
        let no_meta: Block =
            serde_json::from_str(&without_meta).expect("block without meta");
        // No meta reads as failed, which is what the typed path does.
        assert!(no_meta.transactions.expect("transactions")[0].is_failed());
    }

    // V2 base64 transaction with Ed25519 (0x00) typed signature decodes and yields its V2 Txid
    #[test]
    fn deserialises_v2_ed25519_transaction() {
        use solana_message::v1::{Message as V1Message, TransactionConfig};
        use tape_tx_v2::{v2_message_hash, TypedSignature, V2Transaction};

        let payer = solana_pubkey::Pubkey::from([7u8; 32]);
        let program = solana_pubkey::Pubkey::from([9u8; 32]);
        let ix = solana_instruction::Instruction::new_with_bytes(
            program,
            &[0xca, 0xfe, 0xba, 0xbe],
            vec![solana_instruction::AccountMeta::new(payer, true)],
        );
        let message = V1Message::try_compile_with_config(
            &payer,
            &[ix],
            solana_hash::Hash::default(),
            TransactionConfig::empty().with_compute_unit_limit(200_000),
        )
        .expect("compile v1 message");
        let v2_tx = V2Transaction::try_from_parts(message, vec![TypedSignature::ed25519([0x33; 64])])
            .expect("build v2 ed25519 tx");
        let expected_hash = v2_message_hash(&v2_tx.message_bytes().expect("v2 message bytes"));
        let expected_txid = Txid::from_v2_hash(expected_hash);
        let encoded = WireTransaction::from(v2_tx).to_base64().expect("encode v2 base64");

        let json = RESPONSE
            .replace("__TX_B64__", &encoded)
            .replace("__WRITABLE__", &bs58::encode([3u8; 32]).into_string())
            .replace("__READONLY__", &bs58::encode([4u8; 32]).into_string());
        let block: Block = serde_json::from_str(&json).expect("valid v2 block");

        let tx = &block.transactions.expect("transactions")[0];
        assert!(!tx.is_failed());
        assert_eq!(tx.transaction.txid, Some(expected_txid));
        assert_eq!(tx.transaction.txid.unwrap().v2_hash(), Some(expected_hash));
        assert!(tx.transaction.signatures.is_empty());
        assert!(tx.transaction.message.account_keys.contains(&Address::from(payer.to_bytes())));
        assert!(tx.transaction.message.account_keys.contains(&Address::from(program.to_bytes())));
        assert_eq!(tx.transaction.message.instructions[0].data, vec![0xca, 0xfe, 0xba, 0xbe]);
    }

    // V2 base64 transaction with ML-DSA-44 (0x01) typed signature at the V2 size limit decodes cleanly
    #[test]
    fn deserialises_v2_mldsa44_max_size_transaction() {
        use solana_message::v1::{Message as V1Message, TransactionConfig};
        use tape_tx_v2::{v2_message_hash, TypedSignature, V2Transaction, MAX_V2_TRANSACTION_SIZE};

        let payer = solana_pubkey::Pubkey::from([8u8; 32]);
        let program = solana_pubkey::Pubkey::from([10u8; 32]);
        let pq_sig = TypedSignature::try_ml_dsa_44(253, vec![0xaa; 1312], vec![0xbb; 2420])
            .expect("valid ml-dsa-44 signature");

        let probe_ix = solana_instruction::Instruction::new_with_bytes(program, &[], vec![]);
        let probe_msg = V1Message::try_compile_with_config(
            &payer,
            &[probe_ix],
            solana_hash::Hash::default(),
            TransactionConfig::empty(),
        )
        .expect("probe message");
        let payload_len = MAX_V2_TRANSACTION_SIZE - (1 + probe_msg.size() + pq_sig.wire_len());
        let payload = vec![0x5a; payload_len];

        let ix = solana_instruction::Instruction::new_with_bytes(program, &payload, vec![]);
        let message = V1Message::try_compile_with_config(
            &payer,
            &[ix],
            solana_hash::Hash::default(),
            TransactionConfig::empty(),
        )
        .expect("compile max-size v1 message");
        let v2_tx =
            V2Transaction::try_from_parts(message, vec![pq_sig]).expect("build max-size v2 tx");
        assert_eq!(v2_tx.len().expect("len"), MAX_V2_TRANSACTION_SIZE);
        assert!(v2_tx.len().expect("len") > 5 * 1024);

        let expected_hash = v2_message_hash(&v2_tx.message_bytes().expect("v2 message bytes"));
        let expected_txid = Txid::from_v2_hash(expected_hash);
        let encoded = WireTransaction::from(v2_tx)
            .to_base64()
            .expect("encode max-size v2 base64");

        let json = RESPONSE
            .replace("__TX_B64__", &encoded)
            .replace("__WRITABLE__", &bs58::encode([3u8; 32]).into_string())
            .replace("__READONLY__", &bs58::encode([4u8; 32]).into_string());
        let block: Block = serde_json::from_str(&json).expect("valid max-size v2 block");

        let tx = &block.transactions.expect("transactions")[0];
        assert_eq!(tx.transaction.txid, Some(expected_txid));
        assert_eq!(tx.transaction.txid.unwrap().v2_hash(), Some(expected_hash));
        assert_eq!(tx.transaction.message.instructions[0].data, payload);
    }
}
