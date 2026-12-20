#![allow(unexpected_cfgs)]

//! Post-quantum ML-DSA-44 cryptography.

pub mod consts;
pub mod errors;
pub mod sig;
pub mod types;
pub mod utils;

#[cfg(not(target_os = "solana"))]
pub use errors::MlDsaError;
#[cfg(not(target_os = "solana"))]
pub use sig::{sig_verify, verify};
#[cfg(not(target_os = "solana"))]
pub use types::{Keypair, Pubkey, Signature};
#[cfg(not(target_os = "solana"))]
pub use utils::{
    derive_key_generation_seed, derive_ml_dsa_44_address, derive_typed_signer_address,
    find_ml_dsa_44_address, find_typed_signer_address,
};
