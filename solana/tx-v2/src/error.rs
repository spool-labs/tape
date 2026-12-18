//! Error types for V2 transaction wire decoding and validation

use solana_pubkey::Pubkey;
use thiserror::Error;

use crate::signature::SignatureScheme;

/// Errors produced when encoding, decoding, or validating wire transactions
#[derive(Debug, Error)]
pub enum TxV2Error {
    /// Input payload contained zero bytes
    #[error("empty transaction payload")]
    EmptyPayload,

    /// Input or encoded transaction exceeded the allowed byte ceiling
    #[error("transaction size {size} exceeds limit {limit}")]
    TransactionTooLarge { size: usize, limit: usize },

    /// Base64 decoding failed
    #[error("invalid base64 transaction payload: {0}")]
    InvalidBase64(#[from] base64::DecodeError),

    /// First wire byte did not match the V2 version prefix `0x82`
    #[error("expected V2 transaction version prefix 0x82, found 0x{found:02x}")]
    InvalidVersionPrefix { found: u8 },

    /// Typed signature carried an unrecognized scheme byte
    #[error("unknown typed signature scheme 0x{scheme:02x}")]
    UnknownSignatureScheme { scheme: u8 },

    /// Remaining wire bytes were shorter than required for a typed signature
    #[error("truncated {scheme:?} typed signature: expected {expected} bytes, got {available}")]
    TruncatedSignature {
        scheme: SignatureScheme,
        expected: usize,
        available: usize,
    },

    /// ML-DSA-44 public key did not have the exact FIPS 204 byte length
    #[error("invalid ML-DSA-44 public key length: expected {expected}, got {actual}")]
    InvalidPublicKeyLength { expected: usize, actual: usize },

    /// ML-DSA-44 signature did not have the exact FIPS 204 byte length
    #[error("invalid ML-DSA-44 signature length: expected {expected}, got {actual}")]
    InvalidSignatureLength { expected: usize, actual: usize },

    /// Number of signatures did not match `message.header.num_required_signatures`
    #[error("signature count mismatch: message requires {expected}, got {actual}")]
    SignatureCountMismatch { expected: usize, actual: usize },

    /// Extra trailing bytes remained after decoding all required typed signatures
    #[error("unexpected {count} trailing bytes after typed signatures")]
    TrailingBytes { count: usize },

    /// Legacy, V0, or V1 transaction carried no primary signature for txid extraction
    #[error("legacy or V1 transaction has no primary signature")]
    MissingPrimarySignature,

    /// Failed to decode a V1/V2 message body
    #[error("failed to decode transaction message: {0}")]
    MessageDecode(String),

    /// Failed to encode a V1/V2 message body
    #[error("failed to encode transaction message: {0}")]
    MessageEncode(String),

    /// Failed to decode a Legacy, V0, or V1 `VersionedTransaction`
    #[error("failed to decode versioned transaction: {0}")]
    TransactionDecode(String),

    /// Failed to encode a Legacy, V0, or V1 `VersionedTransaction`
    #[error("failed to encode versioned transaction: {0}")]
    TransactionEncode(String),

    /// Required transaction signer was not provided
    #[error("missing required signer {address}")]
    MissingSigner { address: Pubkey },

    /// Provided signer does not match any required signer in the transaction message
    #[error("unknown signer {address} is not required by transaction message")]
    UnknownSigner { address: Pubkey },

    /// Signer failed while producing a typed signature
    #[error("failed to sign transaction: {0}")]
    SigningFailed(String),

    /// Cryptographic verification of a typed signature failed
    #[error("signature verification failed at index {index} for signer {address}")]
    SignatureVerificationFailed { index: usize, address: Pubkey },
}
