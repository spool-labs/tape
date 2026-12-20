#![allow(unexpected_cfgs)]

#[cfg(not(target_os = "solana"))]
use thiserror::Error;

/// Errors from ML-DSA-44 key and signature operations.
#[cfg(not(target_os = "solana"))]
#[derive(Debug, Error)]
pub enum MlDsaError {
    /// Operating system entropy source failed.
    #[error("random number generation failed: {0}")]
    RandomGeneration(String),

    /// Failed to derive a typed signer address.
    #[error("failed to derive typed signer address")]
    AddressDerivation,

    /// ML-DSA-44 signing operation failed.
    #[error("signing failed: {0}")]
    Signing(String),

    /// Public key does not match the claimed typed signer address and bump.
    #[error("invalid ML-DSA-44 public key")]
    InvalidPublicKey,

    /// Signature bytes could not be decoded.
    #[error("invalid ML-DSA-44 signature")]
    InvalidSignature,

    /// Cryptographic verification failed.
    #[error("ML-DSA-44 verification failed")]
    VerificationFailed,

    /// Seed did not have the expected length.
    #[error("invalid seed length: expected {expected}, got {actual}")]
    InvalidSeedLength { expected: usize, actual: usize },

    /// Failed to parse seed JSON.
    #[error("failed to parse keypair JSON: {0}")]
    JsonParse(String),

    /// Failed to read keypair file from disk.
    #[error("failed to read keypair file {path}: {message}")]
    FileRead { path: String, message: String },

    /// Failed to write keypair file to disk.
    #[error("failed to write keypair file {path}: {message}")]
    FileWrite { path: String, message: String },
}
