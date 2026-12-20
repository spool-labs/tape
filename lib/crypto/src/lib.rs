pub mod address;
pub mod ed25519;
pub mod hash;
pub mod merkle;
pub mod ml_dsa;
pub mod signer;
pub mod tx;
pub mod v2;

pub use address::Address;
pub use hash::Hash;
pub use signer::SignatureScheme;
#[cfg(not(target_os = "solana"))]
pub use signer::{Signer, SigningError, SigningKey, TypedSignatureData};

pub mod prelude {
    pub use crate::address::Address;
    pub use crate::ed25519::SignatureError;
    pub use crate::Hash;
    pub use crate::SignatureScheme;

    #[cfg(not(target_os = "solana"))]
    pub use crate::ed25519::{Keypair, Pubkey, SecretKey, Signature};
    #[cfg(not(target_os = "solana"))]
    pub use crate::ml_dsa::Keypair as MlDsaKeypair;
    #[cfg(not(target_os = "solana"))]
    pub use crate::signer::{Signer, SigningError, SigningKey, TypedSignatureData};
}
