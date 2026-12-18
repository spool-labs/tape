//! Unified wire transaction wrapper covering Legacy, V0, V1, and V2 transactions

use solana_message::compiled_instruction::CompiledInstruction;
use solana_pubkey::Pubkey;
use solana_transaction::versioned::VersionedTransaction;
use wincode_tx::config::Configuration;

use tape_crypto::tx::Txid;

use crate::error::TxV2Error;
use crate::v2::{V2Transaction, WINCODE_PREALLOCATION_LIMIT};
use crate::V2_VERSION_PREFIX;

/// Wire-level Solana transaction supporting Legacy/V0/V1 and SIMD-0759 V2
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WireTransaction {
    /// Legacy, V0, or V1 transaction handled natively by `solana-transaction`
    LegacyOrV1(VersionedTransaction),
    /// SIMD-0759 V2 transaction with typed signatures
    V2(V2Transaction),
}

impl WireTransaction {
    /// Decode a Legacy, V0, V1, or V2 transaction from raw wire bytes
    pub fn decode_bytes(bytes: &[u8], max_bytes: usize) -> Result<Self, TxV2Error> {
        let Some(&first_byte) = bytes.first() else {
            return Err(TxV2Error::EmptyPayload);
        };

        if bytes.len() > max_bytes {
            return Err(TxV2Error::TransactionTooLarge {
                size: bytes.len(),
                limit: max_bytes,
            });
        }

        if first_byte == V2_VERSION_PREFIX {
            return V2Transaction::from_bytes(bytes, max_bytes).map(Self::V2);
        }

        let config = Configuration::default()
            .with_preallocation_size_limit::<WINCODE_PREALLOCATION_LIMIT>();
        let tx: VersionedTransaction = wincode_tx::config::deserialize(bytes, config)
            .map_err(|err| TxV2Error::TransactionDecode(err.to_string()))?;
        Ok(Self::LegacyOrV1(tx))
    }

    /// Decode a base64-encoded wire transaction up to `max_bytes` decoded bytes
    pub fn decode_base64(payload: &str, max_bytes: usize) -> Result<Self, TxV2Error> {
        let raw = base64::decode(payload)?;
        Self::decode_bytes(&raw, max_bytes)
    }

    /// Encode this transaction into raw Solana wire bytes
    pub fn to_bytes(&self) -> Result<Vec<u8>, TxV2Error> {
        match self {
            Self::LegacyOrV1(tx) => wincode_tx::serialize(tx)
                .map_err(|err| TxV2Error::TransactionEncode(err.to_string())),
            Self::V2(tx) => tx.to_bytes(),
        }
    }

    /// Encode this transaction as a standard base64 string
    pub fn to_base64(&self) -> Result<String, TxV2Error> {
        Ok(base64::encode(self.to_bytes()?))
    }

    /// Return the serialized wire length in bytes
    pub fn len(&self) -> Result<usize, TxV2Error> {
        match self {
            Self::LegacyOrV1(tx) => {
                let size = wincode_tx::serialized_size(tx)
                    .map_err(|err| TxV2Error::TransactionEncode(err.to_string()))?;
                usize::try_from(size)
                    .map_err(|err| TxV2Error::TransactionEncode(err.to_string()))
            }
            Self::V2(tx) => tx.len(),
        }
    }

    /// Return whether the serialized wire length is zero
    pub fn is_empty(&self) -> Result<bool, TxV2Error> {
        Ok(self.len()? == 0)
    }

    /// Extract the transaction identifier (primary signature for Legacy/V0/V1, V2 hash index key for V2)
    pub fn txid(&self) -> Result<Txid, TxV2Error> {
        match self {
            Self::LegacyOrV1(tx) => {
                let signature = tx
                    .signatures
                    .first()
                    .ok_or(TxV2Error::MissingPrimarySignature)?;
                Ok(Txid::from(*signature))
            }
            Self::V2(tx) => tx.txid(),
        }
    }

    /// Borrow the static account keys of the underlying message
    pub fn static_account_keys(&self) -> &[Pubkey] {
        match self {
            Self::LegacyOrV1(tx) => tx.message.static_account_keys(),
            Self::V2(tx) => tx.static_account_keys(),
        }
    }

    /// Borrow the compiled instructions of the underlying message
    pub fn instructions(&self) -> &[CompiledInstruction] {
        match self {
            Self::LegacyOrV1(tx) => tx.message.instructions(),
            Self::V2(tx) => tx.instructions(),
        }
    }

    /// Return whether this transaction uses the SIMD-0759 V2 format
    pub fn is_v2(&self) -> bool {
        matches!(self, Self::V2(_))
    }

    /// Borrow the inner `VersionedTransaction` if this is Legacy, V0, or V1
    pub fn as_versioned(&self) -> Option<&VersionedTransaction> {
        match self {
            Self::LegacyOrV1(tx) => Some(tx),
            Self::V2(_) => None,
        }
    }

    /// Borrow the inner `V2Transaction` if this is V2
    pub fn as_v2(&self) -> Option<&V2Transaction> {
        match self {
            Self::LegacyOrV1(_) => None,
            Self::V2(tx) => Some(tx),
        }
    }
}

impl From<VersionedTransaction> for WireTransaction {
    fn from(tx: VersionedTransaction) -> Self {
        Self::LegacyOrV1(tx)
    }
}

impl From<V2Transaction> for WireTransaction {
    fn from(tx: V2Transaction) -> Self {
        Self::V2(tx)
    }
}

#[cfg(test)]
mod tests {
    use solana_hash::Hash;
    use solana_instruction::{AccountMeta, Instruction};
    use solana_keypair::Keypair;
    use solana_message::v1::{Message as V1Message, TransactionConfig};
    use solana_message::{Message as LegacyMessage, VersionedMessage};
    use solana_pubkey::Pubkey;
    use solana_signer::Signer;

    use crate::signature::TypedSignature;
    use crate::{MAX_V1_TRANSACTION_SIZE, MAX_V2_TRANSACTION_SIZE};

    use super::*;

    // Legacy VersionedTransaction encodes and decodes cleanly through WireTransaction
    #[test]
    fn legacy_roundtrip() {
        let payer = Keypair::new();
        let program = Pubkey::new_unique();
        let target = Pubkey::new_unique();
        let instruction = Instruction::new_with_bytes(
            program,
            &[1, 2, 3],
            vec![AccountMeta::new(target, false)],
        );
        let message = LegacyMessage::new_with_blockhash(
            &[instruction],
            Some(&payer.pubkey()),
            &Hash::new_unique(),
        );
        let versioned = VersionedTransaction::try_new(VersionedMessage::Legacy(message), &[&payer])
            .expect("sign legacy tx");
        let expected_txid = Txid::from(versioned.signatures[0]);
        let wire = WireTransaction::from(versioned.clone());

        let encoded = wire.to_base64().expect("encode base64");
        let decoded =
            WireTransaction::decode_base64(&encoded, MAX_V1_TRANSACTION_SIZE).expect("decode base64");

        assert!(!decoded.is_v2());
        assert_eq!(decoded.as_versioned(), Some(&versioned));
        assert_eq!(decoded.as_v2(), None);
        assert_eq!(decoded.txid().expect("txid"), expected_txid);
        assert_eq!(decoded.static_account_keys(), versioned.message.static_account_keys());
        assert_eq!(decoded.instructions(), versioned.message.instructions());
        assert_eq!(decoded.len().expect("len"), wire.to_bytes().expect("bytes").len());
    }

    // V1 VersionedTransaction encodes and decodes cleanly through WireTransaction
    #[test]
    fn v1_roundtrip() {
        let payer = Keypair::new();
        let program = Pubkey::new_unique();
        let instruction = Instruction::new_with_bytes(program, &[4, 5, 6], vec![]);
        let message = V1Message::try_compile_with_config(
            &payer.pubkey(),
            &[instruction],
            Hash::new_unique(),
            TransactionConfig::empty().with_compute_unit_limit(150_000),
        )
        .expect("compile v1 message");
        let versioned = VersionedTransaction::try_new(VersionedMessage::V1(message), &[&payer])
            .expect("sign v1 tx");
        let expected_txid = Txid::from(versioned.signatures[0]);
        let wire = WireTransaction::from(versioned.clone());

        let encoded = wire.to_base64().expect("encode base64");
        let decoded =
            WireTransaction::decode_base64(&encoded, MAX_V1_TRANSACTION_SIZE).expect("decode base64");

        assert!(!decoded.is_v2());
        assert_eq!(decoded.as_versioned(), Some(&versioned));
        assert_eq!(decoded.txid().expect("txid"), expected_txid);
    }

    // V2 transaction with ML-DSA-44 signature dispatches to V2 variant and exposes hex txid
    #[test]
    fn v2_roundtrip() {
        let payer = Pubkey::new_unique();
        let program = Pubkey::new_unique();
        let instruction = Instruction::new_with_bytes(program, &[0xde, 0xad, 0xbe, 0xef], vec![]);
        let message = V1Message::try_compile_with_config(
            &payer,
            &[instruction],
            Hash::new_unique(),
            TransactionConfig::empty().with_compute_unit_limit(200_000),
        )
        .expect("compile v1 message");
        let signature = TypedSignature::try_ml_dsa_44(252, vec![0xaa; 1312], vec![0xbb; 2420])
            .expect("valid ml-dsa-44 signature");
        let v2_tx = V2Transaction::try_from_parts(message, vec![signature]).expect("build v2 tx");
        let expected_txid = v2_tx.txid().expect("v2 txid");
        let wire = WireTransaction::from(v2_tx.clone());

        let encoded = wire.to_base64().expect("encode base64");
        let decoded =
            WireTransaction::decode_base64(&encoded, MAX_V2_TRANSACTION_SIZE).expect("decode base64");

        assert!(decoded.is_v2());
        assert_eq!(decoded.as_versioned(), None);
        assert_eq!(decoded.as_v2(), Some(&v2_tx));
        assert_eq!(decoded.txid().expect("txid"), expected_txid);
        assert!(decoded.txid().expect("txid").v2_hash().is_some());
        assert_eq!(decoded.static_account_keys(), v2_tx.static_account_keys());
        assert_eq!(decoded.instructions(), v2_tx.instructions());
        assert_eq!(decoded.len().expect("len"), wire.to_bytes().expect("bytes").len());
    }

    // Empty payloads, bad base64, and oversized payloads fail cleanly
    #[test]
    fn decode_errors() {
        assert!(matches!(
            WireTransaction::decode_bytes(&[], MAX_V2_TRANSACTION_SIZE),
            Err(TxV2Error::EmptyPayload)
        ));
        assert!(matches!(
            WireTransaction::decode_base64("!!!not-base64!!!", MAX_V2_TRANSACTION_SIZE),
            Err(TxV2Error::InvalidBase64(_))
        ));
        assert!(matches!(
            WireTransaction::decode_bytes(&[0x82; 10], 5),
            Err(TxV2Error::TransactionTooLarge { size: 10, limit: 5 })
        ));
    }

    // V0 VersionedTransaction round-trips and empty signatures reject txid extraction
    #[test]
    fn v0_roundtrip() {
        let payer = Keypair::new();
        let program = Pubkey::new_unique();
        let instruction = Instruction::new_with_bytes(program, &[7, 8, 9], vec![]);
        let message = solana_message::v0::Message::try_compile(
            &payer.pubkey(),
            &[instruction],
            &[],
            Hash::new_unique(),
        )
        .expect("compile v0 message");
        let versioned = VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer])
            .expect("sign v0 tx");
        let wire = WireTransaction::from(versioned.clone());

        let encoded = wire.to_base64().expect("encode v0 base64");
        let decoded =
            WireTransaction::decode_base64(&encoded, MAX_V1_TRANSACTION_SIZE).expect("decode v0");

        assert!(!decoded.is_v2());
        assert_eq!(decoded.as_versioned(), Some(&versioned));
        assert_eq!(decoded.txid().expect("txid"), Txid::from(versioned.signatures[0]));

        let unsigned = WireTransaction::from(VersionedTransaction::default());
        assert!(matches!(
            unsigned.txid(),
            Err(TxV2Error::MissingPrimarySignature)
        ));
    }
}
