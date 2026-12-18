//! SIMD-0759 V2 transaction representation, wire codec, and txid hashing

use solana_hash::Hash;
use solana_message::compiled_instruction::CompiledInstruction;
use solana_message::v1::Message;
use solana_pubkey::Pubkey;
use wincode_tx::config::Configuration;
use wincode_tx::io::Reader;

use tape_crypto::address::Address;
use tape_crypto::pq::{verify_ml_dsa_44, TypedSignatureData, TypedSigner};
use tape_crypto::tx::Txid;

use crate::error::TxV2Error;
use crate::signature::{SignatureScheme, TypedSignature, TypedSignatures};
use crate::{
    MAX_V2_TRANSACTION_SIZE, ML_DSA_44_PUBLIC_KEY_BYTES, ML_DSA_44_SIGNATURE_BYTES,
    TXID_MESSAGE_DOMAIN, V2_VERSION_PREFIX,
};

/// Upper bound on single-container preallocation inside wincode deserialization
pub const WINCODE_PREALLOCATION_LIMIT: usize = 16 * 1024;

/// Compute the 32-byte BLAKE3 transaction message hash for a V2 transaction
///
/// The input `v2_message_bytes` must be the exact signed message starting with `0x82`.
pub fn v2_message_hash(v2_message_bytes: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(TXID_MESSAGE_DOMAIN);
    hasher.update(v2_message_bytes);
    hasher.finalize().into()
}

/// Encode a `v1::Message` with the V2 `0x82` version prefix byte
///
/// This produces the exact byte sequence signed by V2 signers and hashed by
/// [`v2_message_hash`].
pub fn encode_v2_message(message: &Message) -> Result<Vec<u8>, TxV2Error> {
    validate_message_wire_bounds(message)?;
    wincode_tx::serialize(&(V2_VERSION_PREFIX, message))
        .map_err(|err| TxV2Error::MessageEncode(err.to_string()))
}

/// SIMD-0759 V2 transaction pairing a V1-layout message with typed signatures
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct V2Transaction {
    /// Transaction message (identical wire body to V1, prefixed with `0x82`)
    pub message: Message,
    /// Trailing typed signatures, one per required signer in account-key order
    pub signatures: Vec<TypedSignature>,
}

impl V2Transaction {
    /// Sign `message` into a SIMD-0759 V2 transaction using the supplied typed signers
    ///
    /// Matches every required signer slot `0..message.header.num_required_signatures` against
    /// `message.account_keys`, signs the `0x82`-prefixed message bytes, and enforces the
    /// `MAX_V2_TRANSACTION_SIZE` (8,192 B) SIMD-0742 wire limit.
    pub fn try_new(
        message: Message,
        signers: &[&dyn TypedSigner],
    ) -> Result<Self, TxV2Error> {
        let num_required = usize::from(message.header.num_required_signatures);
        if message.account_keys.len() < num_required {
            return Err(TxV2Error::SignatureCountMismatch {
                expected: num_required,
                actual: message.account_keys.len(),
            });
        }

        let required_keys = &message.account_keys[..num_required];
        for signer in signers {
            let address = Pubkey::from(signer.address());
            if !required_keys.contains(&address) {
                return Err(TxV2Error::UnknownSigner { address });
            }
        }

        let mut ordered_signers: Vec<(&dyn TypedSigner, SignatureScheme)> =
            Vec::with_capacity(num_required);
        for &required_key in required_keys {
            let signer = signers
                .iter()
                .copied()
                .find(|signer| Pubkey::from(signer.address()) == required_key)
                .ok_or(TxV2Error::MissingSigner {
                    address: required_key,
                })?;
            let scheme = SignatureScheme::try_from(signer.scheme())?;
            ordered_signers.push((signer, scheme));
        }

        let v2_message_bytes = encode_v2_message(&message)?;

        let mut signatures_len = 0usize;
        for (_, scheme) in &ordered_signers {
            signatures_len = signatures_len
                .checked_add(scheme.prefixed_len())
                .ok_or(TxV2Error::TransactionTooLarge {
                    size: usize::MAX,
                    limit: MAX_V2_TRANSACTION_SIZE,
                })?;
        }

        let total_len = v2_message_bytes
            .len()
            .checked_add(signatures_len)
            .ok_or(TxV2Error::TransactionTooLarge {
                size: usize::MAX,
                limit: MAX_V2_TRANSACTION_SIZE,
            })?;
        if total_len > MAX_V2_TRANSACTION_SIZE {
            return Err(TxV2Error::TransactionTooLarge {
                size: total_len,
                limit: MAX_V2_TRANSACTION_SIZE,
            });
        }

        let mut raw_signatures = Vec::with_capacity(num_required);
        for (signer, expected_scheme) in ordered_signers {
            let signature_data = signer
                .sign_typed(&v2_message_bytes)
                .map_err(|err| TxV2Error::SigningFailed(err.to_string()))?;
            let typed_signature = match signature_data {
                TypedSignatureData::Ed25519(sig) => TypedSignature::ed25519(sig),
                TypedSignatureData::MlDsa44 {
                    bump,
                    public_key,
                    signature,
                } => TypedSignature::try_ml_dsa_44(bump, public_key.to_vec(), signature.to_vec())?,
            };
            if typed_signature.scheme() != expected_scheme {
                return Err(TxV2Error::SigningFailed(format!(
                    "signer declared scheme {:?} but produced {:?}",
                    expected_scheme,
                    typed_signature.scheme()
                )));
            }
            raw_signatures.push(typed_signature);
        }

        let typed_signatures = TypedSignatures::try_new(raw_signatures)?;
        Self::try_from_parts(message, typed_signatures.into_inner())
    }

    /// Cryptographically verify every typed signature against `message.account_keys` and the
    /// `0x82`-prefixed V2 message bytes
    pub fn verify(&self) -> Result<(), TxV2Error> {
        let num_required = usize::from(self.message.header.num_required_signatures);
        if self.signatures.len() != num_required {
            return Err(TxV2Error::SignatureCountMismatch {
                expected: num_required,
                actual: self.signatures.len(),
            });
        }
        if self.message.account_keys.len() < num_required {
            return Err(TxV2Error::SignatureCountMismatch {
                expected: num_required,
                actual: self.message.account_keys.len(),
            });
        }

        let message_bytes = self.message_bytes()?;

        for (index, (account_key, sig)) in self.message.account_keys[..num_required]
            .iter()
            .zip(&self.signatures)
            .enumerate()
        {
            sig.validate()?;
            match sig {
                TypedSignature::Ed25519(sig_bytes) => {
                    let pubkey = tape_crypto::ed25519::Pubkey::try_from(account_key).map_err(|_| {
                        TxV2Error::SignatureVerificationFailed {
                            index,
                            address: *account_key,
                        }
                    })?;
                    let ed_sig = tape_crypto::ed25519::Signature::from_bytes(*sig_bytes).map_err(
                        |_| TxV2Error::SignatureVerificationFailed {
                            index,
                            address: *account_key,
                        },
                    )?;
                    pubkey.verify(&message_bytes, &ed_sig).map_err(|_| {
                        TxV2Error::SignatureVerificationFailed {
                            index,
                            address: *account_key,
                        }
                    })?;
                }
                TypedSignature::MlDsa44 {
                    bump,
                    public_key,
                    signature,
                } => {
                    let pk_bytes: &[u8; ML_DSA_44_PUBLIC_KEY_BYTES] =
                        public_key.as_slice().try_into().map_err(|_| {
                            TxV2Error::InvalidPublicKeyLength {
                                expected: ML_DSA_44_PUBLIC_KEY_BYTES,
                                actual: public_key.len(),
                            }
                        })?;
                    let sig_bytes: &[u8; ML_DSA_44_SIGNATURE_BYTES] =
                        signature.as_slice().try_into().map_err(|_| {
                            TxV2Error::InvalidSignatureLength {
                                expected: ML_DSA_44_SIGNATURE_BYTES,
                                actual: signature.len(),
                            }
                        })?;
                    let address = Address::from(*account_key);
                    if !verify_ml_dsa_44(&address, *bump, pk_bytes, &message_bytes, sig_bytes) {
                        return Err(TxV2Error::SignatureVerificationFailed {
                            index,
                            address: *account_key,
                        });
                    }
                }
            }
        }

        Ok(())
    }

    /// Construct a validated V2 transaction from a message and typed signatures
    ///
    /// Checks that the signature count matches `message.header.num_required_signatures`,
    /// every signature has valid byte lengths, and the total wire length fits within
    /// `MAX_V2_TRANSACTION_SIZE` (8,192 bytes).
    pub fn try_from_parts(
        message: Message,
        signatures: Vec<TypedSignature>,
    ) -> Result<Self, TxV2Error> {
        let expected_signatures = usize::from(message.header.num_required_signatures);
        if signatures.len() != expected_signatures {
            return Err(TxV2Error::SignatureCountMismatch {
                expected: expected_signatures,
                actual: signatures.len(),
            });
        }

        validate_message_wire_bounds(&message)?;

        let mut signatures_len = 0usize;
        for signature in &signatures {
            signature.validate()?;
            signatures_len = signatures_len
                .checked_add(signature.wire_len())
                .ok_or(TxV2Error::TransactionTooLarge {
                    size: usize::MAX,
                    limit: MAX_V2_TRANSACTION_SIZE,
                })?;
        }

        let total_len = 1usize
            .checked_add(message.size())
            .and_then(|size| size.checked_add(signatures_len))
            .ok_or(TxV2Error::TransactionTooLarge {
                size: usize::MAX,
                limit: MAX_V2_TRANSACTION_SIZE,
            })?;

        if total_len > MAX_V2_TRANSACTION_SIZE {
            return Err(TxV2Error::TransactionTooLarge {
                size: total_len,
                limit: MAX_V2_TRANSACTION_SIZE,
            });
        }

        Ok(Self {
            message,
            signatures,
        })
    }

    /// Decode a V2 transaction from raw wire bytes up to `max_bytes`
    pub fn from_bytes(bytes: &[u8], max_bytes: usize) -> Result<Self, TxV2Error> {
        let (&first_byte, body_and_signatures) =
            bytes.split_first().ok_or(TxV2Error::EmptyPayload)?;

        if bytes.len() > max_bytes {
            return Err(TxV2Error::TransactionTooLarge {
                size: bytes.len(),
                limit: max_bytes,
            });
        }

        if first_byte != V2_VERSION_PREFIX {
            return Err(TxV2Error::InvalidVersionPrefix { found: first_byte });
        }

        let config = Configuration::default()
            .with_preallocation_size_limit::<WINCODE_PREALLOCATION_LIMIT>();
        let mut remaining = body_and_signatures;
        let message: Message = wincode_tx::config::deserialize_from(remaining.by_ref(), config)
            .map_err(|err| TxV2Error::MessageDecode(err.to_string()))?;

        let expected_signatures = usize::from(message.header.num_required_signatures);
        let typed_signatures = TypedSignatures::decode_exact(remaining, expected_signatures)?;

        Ok(Self {
            message,
            signatures: typed_signatures.into_inner(),
        })
    }

    /// Exact V2 message bytes signed by signers and hashed for txid derivation
    pub fn message_bytes(&self) -> Result<Vec<u8>, TxV2Error> {
        encode_v2_message(&self.message)
    }

    /// Serialize this transaction to wire bytes (`[0x82 | v1_body | typed_signatures]`)
    pub fn to_bytes(&self) -> Result<Vec<u8>, TxV2Error> {
        let expected_signatures = usize::from(self.message.header.num_required_signatures);
        if self.signatures.len() != expected_signatures {
            return Err(TxV2Error::SignatureCountMismatch {
                expected: expected_signatures,
                actual: self.signatures.len(),
            });
        }

        let mut output = self.message_bytes()?;
        let mut signatures_len = 0usize;
        for signature in &self.signatures {
            signatures_len = signatures_len.saturating_add(signature.wire_len());
        }
        output.reserve(signatures_len);

        for signature in &self.signatures {
            signature.write_prefixed(&mut output)?;
        }

        Ok(output)
    }

    /// Compute the serialized wire byte length of this V2 transaction
    pub fn len(&self) -> Result<usize, TxV2Error> {
        let expected_signatures = usize::from(self.message.header.num_required_signatures);
        if self.signatures.len() != expected_signatures {
            return Err(TxV2Error::SignatureCountMismatch {
                expected: expected_signatures,
                actual: self.signatures.len(),
            });
        }

        validate_message_wire_bounds(&self.message)?;

        let mut total = 1usize
            .checked_add(self.message.size())
            .ok_or_else(|| TxV2Error::MessageEncode("message size overflow".to_owned()))?;
        for signature in &self.signatures {
            signature.validate()?;
            total = total
                .checked_add(signature.wire_len())
                .ok_or_else(|| TxV2Error::MessageEncode("transaction size overflow".to_owned()))?;
        }

        Ok(total)
    }

    /// Return whether the serialized wire length is zero
    pub fn is_empty(&self) -> Result<bool, TxV2Error> {
        Ok(self.len()? == 0)
    }

    /// Derive the SIMD-0759 V2 transaction identifier (`[blake3_hash || 0xff * 32]`)
    pub fn txid(&self) -> Result<Txid, TxV2Error> {
        let message_bytes = self.message_bytes()?;
        Ok(Txid::from_v2_hash(v2_message_hash(&message_bytes)))
    }

    /// Borrow the static account keys referenced by this transaction
    pub fn static_account_keys(&self) -> &[Pubkey] {
        &self.message.account_keys
    }

    /// Borrow the compiled instructions contained in this transaction
    pub fn instructions(&self) -> &[CompiledInstruction] {
        &self.message.instructions
    }

    /// Borrow the transaction lifetime specifier (recent blockhash or durable nonce)
    pub fn lifetime_specifier(&self) -> &Hash {
        &self.message.lifetime_specifier
    }
}

/// Ensure all count fields fit in their fixed-width V1/V2 wire integer types
fn validate_message_wire_bounds(message: &Message) -> Result<(), TxV2Error> {
    if message.account_keys.len() > usize::from(u8::MAX) {
        return Err(TxV2Error::MessageEncode(format!(
            "account key count {} exceeds u8::MAX",
            message.account_keys.len()
        )));
    }

    if message.instructions.len() > usize::from(u8::MAX) {
        return Err(TxV2Error::MessageEncode(format!(
            "instruction count {} exceeds u8::MAX",
            message.instructions.len()
        )));
    }

    for instruction in &message.instructions {
        if instruction.accounts.len() > usize::from(u8::MAX) {
            return Err(TxV2Error::MessageEncode(format!(
                "instruction account count {} exceeds u8::MAX",
                instruction.accounts.len()
            )));
        }
        if instruction.data.len() > usize::from(u16::MAX) {
            return Err(TxV2Error::MessageEncode(format!(
                "instruction data length {} exceeds u16::MAX",
                instruction.data.len()
            )));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use solana_hash::Hash;
    use solana_instruction::{AccountMeta, Instruction};
    use solana_message::v1::TransactionConfig;
    use solana_message::VersionedMessage;
    use solana_pubkey::Pubkey;

    use crate::{SignatureScheme, V1_VERSION_PREFIX};

    use super::*;

    fn sample_message(
        payer: &Pubkey,
        config: TransactionConfig,
        instructions: &[Instruction],
    ) -> Message {
        Message::try_compile_with_config(payer, instructions, Hash::new_unique(), config)
            .expect("compile sample v1 message")
    }

    // V2 message bytes match V1 VersionedMessage bytes with only byte 0 flipped to 0x82
    #[test]
    fn prefix_equivalence() {
        let payer = Pubkey::new_unique();
        let program = Pubkey::new_unique();
        let account = Pubkey::new_unique();
        let instruction = Instruction::new_with_bytes(
            program,
            &[1, 2, 3, 4, 5],
            vec![AccountMeta::new(account, false)],
        );
        let config = TransactionConfig::empty()
            .with_priority_fee(5_000)
            .with_compute_unit_limit(200_000)
            .with_loaded_accounts_data_size_limit(64 * 1024)
            .with_heap_size(64 * 1024);
        let message = sample_message(&payer, config, &[instruction]);

        let mut v1_bytes = wincode_tx::serialize(&VersionedMessage::V1(message.clone()))
            .expect("serialize v1 versioned message");
        let v2_bytes = encode_v2_message(&message).expect("encode v2 message");

        assert_eq!(v1_bytes[0], V1_VERSION_PREFIX);
        assert_eq!(v2_bytes[0], V2_VERSION_PREFIX);
        v1_bytes[0] = V2_VERSION_PREFIX;
        assert_eq!(v2_bytes, v1_bytes);
    }

    // V2 transactions with configs, multiple instructions, and mixed signatures round-trip
    #[test]
    fn mixed_roundtrip() {
        let payer = Pubkey::new_unique();
        let cosigner = Pubkey::new_unique();
        let program = Pubkey::new_unique();
        let target = Pubkey::new_unique();

        let instructions = vec![
            Instruction::new_with_bytes(
                program,
                &[0xaa, 0xbb, 0xcc],
                vec![
                    AccountMeta::new(cosigner, true),
                    AccountMeta::new(target, false),
                ],
            ),
            Instruction::new_with_bytes(
                program,
                &[0xdd; 32],
                vec![AccountMeta::new_readonly(target, false)],
            ),
        ];
        let config = TransactionConfig::empty()
            .with_priority_fee(1_234)
            .with_compute_unit_limit(350_000);
        let message = sample_message(&payer, config, &instructions);
        let signatures = vec![
            TypedSignature::try_ml_dsa_44(254, vec![0x42; 1312], vec![0x99; 2420])
                .expect("valid pq signature"),
            TypedSignature::ed25519([0x77; 64]),
        ];

        let tx = V2Transaction::try_from_parts(message, signatures).expect("build v2 tx");
        let raw = tx.to_bytes().expect("serialize v2 tx");
        let decoded =
            V2Transaction::from_bytes(&raw, MAX_V2_TRANSACTION_SIZE).expect("decode v2 tx");

        assert_eq!(raw.len(), tx.len().expect("measure v2 tx"));
        assert_eq!(decoded, tx);
        assert_eq!(decoded.txid().expect("txid"), tx.txid().expect("txid"));

        let expected_hash = v2_message_hash(&tx.message_bytes().expect("message bytes"));
        assert_eq!(decoded.txid().expect("txid").v2_hash(), Some(expected_hash));
    }

    // Trailing bytes after typed signatures are rejected
    #[test]
    fn trailing_bytes() {
        let payer = Pubkey::new_unique();
        let program = Pubkey::new_unique();
        let instruction = Instruction::new_with_bytes(program, &[1, 2], vec![]);
        let message = sample_message(&payer, TransactionConfig::empty(), &[instruction]);
        let tx = V2Transaction::try_from_parts(message, vec![TypedSignature::ed25519([0x55; 64])])
            .expect("build v2 tx");

        let mut raw = tx.to_bytes().expect("serialize v2 tx");
        raw.push(0x00);

        assert!(matches!(
            V2Transaction::from_bytes(&raw, MAX_V2_TRANSACTION_SIZE),
            Err(TxV2Error::TrailingBytes { count: 1 })
        ));
    }

    // Truncated typed signatures are rejected
    #[test]
    fn truncated_signature() {
        let payer = Pubkey::new_unique();
        let program = Pubkey::new_unique();
        let instruction = Instruction::new_with_bytes(program, &[1, 2], vec![]);
        let message = sample_message(&payer, TransactionConfig::empty(), &[instruction]);
        let pq = TypedSignature::try_ml_dsa_44(251, vec![0x10; 1312], vec![0x20; 2420])
            .expect("valid pq signature");
        let tx = V2Transaction::try_from_parts(message, vec![pq]).expect("build v2 tx");

        let mut raw = tx.to_bytes().expect("serialize v2 tx");
        raw.pop();

        assert!(matches!(
            V2Transaction::from_bytes(&raw, MAX_V2_TRANSACTION_SIZE),
            Err(TxV2Error::TruncatedSignature {
                scheme: SignatureScheme::MlDsa44,
                expected: 3733,
                available: 3732,
            })
        ));
    }

    // Missing or extra signatures relative to header count are rejected
    #[test]
    fn wrong_count() {
        let payer = Pubkey::new_unique();
        let cosigner = Pubkey::new_unique();
        let program = Pubkey::new_unique();
        let instruction = Instruction::new_with_bytes(
            program,
            &[9],
            vec![AccountMeta::new(cosigner, true)],
        );
        let message = sample_message(&payer, TransactionConfig::empty(), &[instruction]);

        assert!(matches!(
            V2Transaction::try_from_parts(message.clone(), vec![TypedSignature::ed25519([1; 64])]),
            Err(TxV2Error::SignatureCountMismatch {
                expected: 2,
                actual: 1
            })
        ));

        let mut only_one_sig = encode_v2_message(&message).expect("encode v2 message");
        TypedSignature::ed25519([1; 64])
            .write_prefixed(&mut only_one_sig)
            .expect("write one sig");

        assert!(matches!(
            V2Transaction::from_bytes(&only_one_sig, MAX_V2_TRANSACTION_SIZE),
            Err(TxV2Error::SignatureCountMismatch {
                expected: 2,
                actual: 1
            })
        ));
    }

    // Unknown signature scheme tags in wire bytes are rejected
    #[test]
    fn unknown_scheme() {
        let payer = Pubkey::new_unique();
        let program = Pubkey::new_unique();
        let instruction = Instruction::new_with_bytes(program, &[7], vec![]);
        let message = sample_message(&payer, TransactionConfig::empty(), &[instruction]);

        let mut raw = encode_v2_message(&message).expect("encode v2 message");
        raw.push(0x09);
        raw.extend_from_slice(&[0u8; 64]);

        assert!(matches!(
            V2Transaction::from_bytes(&raw, MAX_V2_TRANSACTION_SIZE),
            Err(TxV2Error::UnknownSignatureScheme { scheme: 0x09 })
        ));
    }

    // Transactions above the size ceiling are rejected on both construction and decode
    #[test]
    fn oversized_transaction() {
        let payer = Pubkey::new_unique();
        let program = Pubkey::new_unique();
        let pq = TypedSignature::try_ml_dsa_44(250, vec![0x01; 1312], vec![0x02; 2420])
            .expect("valid pq signature");

        let probe_ix = Instruction::new_with_bytes(program, &[], vec![]);
        let probe_msg = sample_message(&payer, TransactionConfig::empty(), &[probe_ix]);
        let overhead = 1 + probe_msg.size() + pq.wire_len();
        let exact_payload_len = MAX_V2_TRANSACTION_SIZE - overhead;

        let exact_ix = Instruction::new_with_bytes(program, &vec![0xaa; exact_payload_len], vec![]);
        let exact_msg = sample_message(&payer, TransactionConfig::empty(), &[exact_ix]);
        let exact_tx =
            V2Transaction::try_from_parts(exact_msg, vec![pq.clone()]).expect("exact 8192 B fits");
        assert_eq!(exact_tx.len().expect("len"), MAX_V2_TRANSACTION_SIZE);

        let exact_raw = exact_tx.to_bytes().expect("encode exact");
        assert!(matches!(
            V2Transaction::from_bytes(&exact_raw, MAX_V2_TRANSACTION_SIZE - 1),
            Err(TxV2Error::TransactionTooLarge {
                size: MAX_V2_TRANSACTION_SIZE,
                limit: 8191,
            })
        ));

        let over_ix =
            Instruction::new_with_bytes(program, &vec![0xaa; exact_payload_len + 1], vec![]);
        let over_msg = sample_message(&payer, TransactionConfig::empty(), &[over_ix]);
        assert!(matches!(
            V2Transaction::try_from_parts(over_msg, vec![pq]),
            Err(TxV2Error::TransactionTooLarge {
                size: 8193,
                limit: MAX_V2_TRANSACTION_SIZE,
            })
        ));
    }

    // Non-V2 version prefix bytes are rejected by V2Transaction::from_bytes
    #[test]
    fn wrong_prefix() {
        let payer = Pubkey::new_unique();
        let program = Pubkey::new_unique();
        let instruction = Instruction::new_with_bytes(program, &[1], vec![]);
        let message = sample_message(&payer, TransactionConfig::empty(), &[instruction]);
        let tx = V2Transaction::try_from_parts(message, vec![TypedSignature::ed25519([0x33; 64])])
            .expect("build v2 tx");
        let mut raw = tx.to_bytes().expect("serialize v2 tx");
        raw[0] = V1_VERSION_PREFIX;

        assert!(matches!(
            V2Transaction::from_bytes(&raw, MAX_V2_TRANSACTION_SIZE),
            Err(TxV2Error::InvalidVersionPrefix { found: 0x81 })
        ));
    }

    // Domain-separated BLAKE3 hash matches explicit SIMD-0759 formula
    #[test]
    fn message_hash() {
        let sample = [0x82, 0x01, 0x00, 0x00];
        let mut expected = blake3::Hasher::new();
        expected.update(b"solana-tx-message-v1");
        expected.update(&sample);

        let actual = v2_message_hash(&sample);

        assert_eq!(actual, <[u8; 32]>::from(expected.finalize()));
    }

    fn ed25519_keypair() -> tape_crypto::ed25519::Keypair {
        let solana_kp = solana_keypair::Keypair::new();
        tape_crypto::ed25519::Keypair::from_keypair_bytes(solana_kp.to_bytes())
            .expect("convert ed25519 keypair")
    }

    // Single ML-DSA-44 payer signs, encodes, decodes, and verifies cleanly
    #[test]
    fn try_new_and_verify_single_ml_dsa_44() {
        let payer = tape_crypto::pq::MlDsa44Keypair::new().expect("ml-dsa-44 keypair");
        let payer_pubkey = Pubkey::from(payer.address());
        let program = Pubkey::new_unique();
        let target = Pubkey::new_unique();

        let instruction = Instruction::new_with_bytes(
            program,
            &[1, 2, 3, 4],
            vec![AccountMeta::new(target, false)],
        );
        let config = TransactionConfig::empty().with_compute_unit_limit(200_000);
        let message = sample_message(&payer_pubkey, config, &[instruction]);

        let tx = V2Transaction::try_new(message, &[&payer]).expect("sign v2 tx");
        tx.verify().expect("verify single ml-dsa-44");

        let raw = tx.to_bytes().expect("encode v2 tx");
        let decoded = V2Transaction::from_bytes(&raw, MAX_V2_TRANSACTION_SIZE)
            .expect("decode v2 tx");
        decoded.verify().expect("verify decoded v2 tx");
        assert_eq!(decoded, tx);
    }

    // Mixed ML-DSA-44 payer + Ed25519 cosigner works regardless of signer slice order
    #[test]
    fn try_new_and_verify_mixed_ml_dsa_44_and_ed25519() {
        let payer = tape_crypto::pq::MlDsa44Keypair::new().expect("ml-dsa-44 payer");
        let cosigner = ed25519_keypair();
        let payer_pubkey = Pubkey::from(payer.address());
        let cosigner_pubkey = Pubkey::from(cosigner.address());
        let program = Pubkey::new_unique();

        let instruction = Instruction::new_with_bytes(
            program,
            &[0xca, 0xfe],
            vec![AccountMeta::new(cosigner_pubkey, true)],
        );
        let message = sample_message(&payer_pubkey, TransactionConfig::empty(), &[instruction]);

        // Pass signers in reverse order to verify account_keys matching
        let tx = V2Transaction::try_new(message, &[&cosigner, &payer]).expect("sign mixed v2 tx");
        assert_eq!(tx.signatures.len(), 2);
        assert_eq!(tx.signatures[0].scheme(), SignatureScheme::MlDsa44);
        assert_eq!(tx.signatures[1].scheme(), SignatureScheme::Ed25519);
        tx.verify().expect("verify mixed v2 tx");

        let raw = tx.to_bytes().expect("encode mixed v2 tx");
        let decoded = V2Transaction::from_bytes(&raw, MAX_V2_TRANSACTION_SIZE)
            .expect("decode mixed v2 tx");
        decoded.verify().expect("verify decoded mixed v2 tx");
    }

    // Ed25519-only V2 transaction signs, round-trips, and verifies
    #[test]
    fn try_new_and_verify_ed25519_only() {
        let payer = ed25519_keypair();
        let payer_pubkey = Pubkey::from(payer.address());
        let program = Pubkey::new_unique();

        let instruction = Instruction::new_with_bytes(program, &[0x42], vec![]);
        let message = sample_message(&payer_pubkey, TransactionConfig::empty(), &[instruction]);

        let tx = V2Transaction::try_new(message, &[&payer]).expect("sign ed25519 v2 tx");
        assert_eq!(tx.signatures.len(), 1);
        assert_eq!(tx.signatures[0].scheme(), SignatureScheme::Ed25519);
        tx.verify().expect("verify ed25519 v2 tx");

        let raw = tx.to_bytes().expect("encode ed25519 v2 tx");
        let decoded = V2Transaction::from_bytes(&raw, MAX_V2_TRANSACTION_SIZE)
            .expect("decode ed25519 v2 tx");
        decoded.verify().expect("verify decoded ed25519 v2 tx");
    }

    // Tampered message, tampered signature, wrong bump, and substituted pk fail verify
    #[test]
    fn verify_rejects_tampering() {
        let payer = tape_crypto::pq::MlDsa44Keypair::new().expect("ml-dsa-44 payer");
        let other = tape_crypto::pq::MlDsa44Keypair::new().expect("other ml-dsa-44");
        let payer_pubkey = Pubkey::from(payer.address());
        let program = Pubkey::new_unique();

        let instruction = Instruction::new_with_bytes(program, &[1, 2, 3, 4], vec![]);
        let message = sample_message(&payer_pubkey, TransactionConfig::empty(), &[instruction]);
        let tx = V2Transaction::try_new(message, &[&payer]).expect("sign v2 tx");

        // Tampered message payload
        let mut tampered_msg = tx.clone();
        tampered_msg.message.instructions[0].data[0] ^= 0xff;
        assert!(matches!(
            tampered_msg.verify(),
            Err(TxV2Error::SignatureVerificationFailed { index: 0, address })
                if address == payer_pubkey
        ));

        // Tampered signature byte
        let mut tampered_sig = tx.clone();
        if let TypedSignature::MlDsa44 {
            ref mut signature, ..
        } = tampered_sig.signatures[0]
        {
            signature[10] ^= 0x01;
        }
        assert!(matches!(
            tampered_sig.verify(),
            Err(TxV2Error::SignatureVerificationFailed { index: 0, .. })
        ));

        // Wrong bump
        let mut wrong_bump = tx.clone();
        if let TypedSignature::MlDsa44 { ref mut bump, .. } = wrong_bump.signatures[0] {
            *bump = bump.wrapping_sub(1);
        }
        assert!(matches!(
            wrong_bump.verify(),
            Err(TxV2Error::SignatureVerificationFailed { index: 0, .. })
        ));

        // Substituted public key
        let mut wrong_pk = tx.clone();
        if let TypedSignature::MlDsa44 {
            ref mut public_key, ..
        } = wrong_pk.signatures[0]
        {
            *public_key = other.public_key().to_vec();
        }
        assert!(matches!(
            wrong_pk.verify(),
            Err(TxV2Error::SignatureVerificationFailed { index: 0, .. })
        ));

        // Ed25519 tampered signature also fails verify
        let ed_payer = ed25519_keypair();
        let ed_pubkey = Pubkey::from(ed_payer.address());
        let ed_ix = Instruction::new_with_bytes(program, &[9], vec![]);
        let ed_msg = sample_message(&ed_pubkey, TransactionConfig::empty(), &[ed_ix]);
        let mut ed_tx = V2Transaction::try_new(ed_msg, &[&ed_payer]).expect("sign ed v2 tx");
        if let TypedSignature::Ed25519(ref mut sig) = ed_tx.signatures[0] {
            sig[0] ^= 0x80;
        }
        assert!(matches!(
            ed_tx.verify(),
            Err(TxV2Error::SignatureVerificationFailed { index: 0, address })
                if address == ed_pubkey
        ));
    }

    // Missing required signer or extra unknown signer fails try_new cleanly
    #[test]
    fn try_new_rejects_missing_or_unknown_signer() {
        let payer = tape_crypto::pq::MlDsa44Keypair::new().expect("ml-dsa-44 payer");
        let cosigner = ed25519_keypair();
        let stranger = ed25519_keypair();
        let payer_pubkey = Pubkey::from(payer.address());
        let cosigner_pubkey = Pubkey::from(cosigner.address());
        let stranger_pubkey = Pubkey::from(stranger.address());
        let program = Pubkey::new_unique();

        let instruction = Instruction::new_with_bytes(
            program,
            &[1],
            vec![AccountMeta::new(cosigner_pubkey, true)],
        );
        let message = sample_message(&payer_pubkey, TransactionConfig::empty(), &[instruction]);

        // Missing cosigner
        assert!(matches!(
            V2Transaction::try_new(message.clone(), &[&payer]),
            Err(TxV2Error::MissingSigner { address }) if address == cosigner_pubkey
        ));

        // Extra unknown signer
        assert!(matches!(
            V2Transaction::try_new(message, &[&payer, &cosigner, &stranger]),
            Err(TxV2Error::UnknownSigner { address }) if address == stranger_pubkey
        ));
    }

    // try_new rejects V2 transactions exceeding MAX_V2_TRANSACTION_SIZE (8,192 B)
    #[test]
    fn try_new_rejects_oversized_transaction() {
        let payer = tape_crypto::pq::MlDsa44Keypair::new().expect("ml-dsa-44 payer");
        let payer_pubkey = Pubkey::from(payer.address());
        let program = Pubkey::new_unique();

        let probe_ix = Instruction::new_with_bytes(program, &[], vec![]);
        let probe_msg = sample_message(&payer_pubkey, TransactionConfig::empty(), &[probe_ix]);
        let overhead = 1 + probe_msg.size() + SignatureScheme::MlDsa44.prefixed_len();
        let exact_payload = MAX_V2_TRANSACTION_SIZE - overhead;

        let exact_ix = Instruction::new_with_bytes(program, &vec![0xaa; exact_payload], vec![]);
        let exact_msg = sample_message(&payer_pubkey, TransactionConfig::empty(), &[exact_ix]);
        let exact_tx = V2Transaction::try_new(exact_msg, &[&payer]).expect("8192 B tx fits");
        assert_eq!(exact_tx.len().expect("len"), MAX_V2_TRANSACTION_SIZE);
        exact_tx.verify().expect("verify 8192 B tx");

        let over_ix = Instruction::new_with_bytes(program, &vec![0xaa; exact_payload + 1], vec![]);
        let over_msg = sample_message(&payer_pubkey, TransactionConfig::empty(), &[over_ix]);
        assert!(matches!(
            V2Transaction::try_new(over_msg, &[&payer]),
            Err(TxV2Error::TransactionTooLarge {
                size: 8193,
                limit: MAX_V2_TRANSACTION_SIZE,
            })
        ));
    }
}
