//! Solana SIMD-0759 V2 transaction wire codec
//!
//! Provides wire encoding, decoding, and txid derivation for SIMD-0759 V2
//! transactions with typed signatures alongside Legacy, V0, and V1
//! `VersionedTransaction` payloads.

pub mod error;
pub mod signature;
pub mod v2;
pub mod wire;

pub use error::TxV2Error;
pub use signature::{SignatureScheme, TypedSignature, TypedSignatures};
pub use v2::{encode_v2_message, v2_message_hash, V2Transaction};
pub use wire::WireTransaction;

/// Wire version prefix byte for SIMD-0385 V1 messages (129)
pub const V1_VERSION_PREFIX: u8 = 0x81;

/// Wire version prefix byte for SIMD-0759 V2 messages (130)
pub const V2_VERSION_PREFIX: u8 = 0x82;

/// Maximum serialized size of a V1 transaction in bytes
pub const MAX_V1_TRANSACTION_SIZE: usize = 4096;

/// Maximum serialized size of a V2 transaction in bytes (SIMD-0742)
pub const MAX_V2_TRANSACTION_SIZE: usize = 8192;

/// Serialized size of an Ed25519 signature in bytes
pub const ED25519_SIGNATURE_BYTES: usize = 64;

/// Serialized size of an ML-DSA-44 typed-signer PDA bump in bytes
pub const ML_DSA_44_BUMP_BYTES: usize = 1;

/// Serialized size of an ML-DSA-44 (FIPS 204) public key in bytes
pub const ML_DSA_44_PUBLIC_KEY_BYTES: usize = 1312;

/// Serialized size of an ML-DSA-44 (FIPS 204) signature in bytes
pub const ML_DSA_44_SIGNATURE_BYTES: usize = 2420;

/// Domain separation prefix hashed before raw V2 message bytes for txid derivation
pub const TXID_MESSAGE_DOMAIN: &[u8] = b"solana-tx-message-v1";
