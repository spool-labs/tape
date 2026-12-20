//! ML-DSA-44 signature types.
//!
//! Off-chain wrappers for ML-DSA-44 public keys, signatures, and seed-backed keypairs.

#![allow(unexpected_cfgs)]

#[cfg(not(target_os = "solana"))]
use core::fmt;
#[cfg(not(target_os = "solana"))]
use std::path::Path;

#[cfg(not(target_os = "solana"))]
use ml_dsa::{ExpandedSigningKey, MlDsa44, Signature as MlDsaSignature};
#[cfg(not(target_os = "solana"))]
use rand::CryptoRng;
#[cfg(not(target_os = "solana"))]
use zeroize::{Zeroize, Zeroizing};

#[cfg(not(target_os = "solana"))]
use crate::address::Address;

use super::consts::{
    ML_DSA_44_BUMP_LEN, ML_DSA_44_PUBKEY_LEN, ML_DSA_44_SEED_LEN, ML_DSA_44_SIG_LEN,
    ML_DSA_44_TYPED_SIG_LEN,
};
#[cfg(not(target_os = "solana"))]
use super::errors::MlDsaError;
#[cfg(not(target_os = "solana"))]
use super::sig::sig_verify;
#[cfg(not(target_os = "solana"))]
use super::utils::{
    derive_key_generation_seed, derive_ml_dsa_44_address, encode_json_bytes,
    find_ml_dsa_44_address, write_secret_file,
};

/// Seed length in bytes.
pub const SEED_LEN: usize = ML_DSA_44_SEED_LEN;

/// Public key length in bytes.
pub const PUBKEY_LEN: usize = ML_DSA_44_PUBKEY_LEN;

/// Signature length in bytes.
pub const SIGNATURE_LEN: usize = ML_DSA_44_SIG_LEN;

/// Typed signer PDA bump length in bytes.
pub const BUMP_LEN: usize = ML_DSA_44_BUMP_LEN;

/// Encoded typed signature length in bytes.
pub const TYPED_SIGNATURE_LEN: usize = ML_DSA_44_TYPED_SIG_LEN;

/// ML-DSA-44 public key, heap-allocated to avoid large stack copies.
#[cfg(not(target_os = "solana"))]
#[derive(Clone, PartialEq, Eq)]
pub struct Pubkey(Box<[u8; ML_DSA_44_PUBKEY_LEN]>);

#[cfg(not(target_os = "solana"))]
impl fmt::Debug for Pubkey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MlDsaPubkey")
            .field("len", &ML_DSA_44_PUBKEY_LEN)
            .field("prefix", &hex::encode(&self.0[..8]))
            .finish()
    }
}

#[cfg(not(target_os = "solana"))]
impl Pubkey {
    /// Length of a public key in bytes.
    pub const LEN: usize = ML_DSA_44_PUBKEY_LEN;

    /// Construct a public key from raw bytes.
    pub fn from_bytes(bytes: [u8; ML_DSA_44_PUBKEY_LEN]) -> Self {
        Self(Box::new(bytes))
    }

    /// Construct a public key from an already-boxed byte array.
    pub fn from_boxed_bytes(bytes: Box<[u8; ML_DSA_44_PUBKEY_LEN]>) -> Self {
        Self(bytes)
    }

    /// Borrow the raw public key bytes.
    pub fn as_bytes(&self) -> &[u8; ML_DSA_44_PUBKEY_LEN] {
        &self.0
    }

    /// Copy the raw public key bytes.
    pub fn to_bytes(&self) -> [u8; ML_DSA_44_PUBKEY_LEN] {
        *self.0
    }

    /// Consume this public key and return its boxed byte array.
    pub fn into_boxed_bytes(self) -> Box<[u8; ML_DSA_44_PUBKEY_LEN]> {
        self.0
    }

    /// Find the typed signer address and bump for this public key.
    pub fn find_address(&self) -> Result<(Address, u8), MlDsaError> {
        find_ml_dsa_44_address(&self.0).ok_or(MlDsaError::AddressDerivation)
    }

    /// Derive the typed signer address for this public key and bump.
    pub fn derive_address(&self, bump: u8) -> Option<Address> {
        derive_ml_dsa_44_address(bump, &self.0)
    }

    /// Verify a signature over a message bound to the given address and bump.
    pub fn verify(
        &self,
        address: &Address,
        bump: u8,
        msg: &[u8],
        sig: &Signature,
    ) -> Result<(), MlDsaError> {
        sig_verify(address, bump, &self.0, msg, &sig.0)
    }
}

/// ML-DSA-44 signature, heap-allocated to avoid large stack copies.
#[cfg(not(target_os = "solana"))]
#[derive(Clone, PartialEq, Eq)]
pub struct Signature(Box<[u8; ML_DSA_44_SIG_LEN]>);

#[cfg(not(target_os = "solana"))]
impl fmt::Debug for Signature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MlDsaSignature")
            .field("len", &ML_DSA_44_SIG_LEN)
            .field("prefix", &hex::encode(&self.0[..8]))
            .finish()
    }
}

#[cfg(not(target_os = "solana"))]
impl Signature {
    /// Length of a signature in bytes.
    pub const LEN: usize = ML_DSA_44_SIG_LEN;

    /// Validate and construct a signature from raw bytes.
    pub fn from_bytes(bytes: [u8; ML_DSA_44_SIG_LEN]) -> Result<Self, MlDsaError> {
        Self::from_boxed_bytes(Box::new(bytes))
    }

    /// Validate and construct a signature from an already-boxed byte array.
    pub fn from_boxed_bytes(bytes: Box<[u8; ML_DSA_44_SIG_LEN]>) -> Result<Self, MlDsaError> {
        if MlDsaSignature::<MlDsa44>::decode(&(*bytes).into()).is_none() {
            return Err(MlDsaError::InvalidSignature);
        }
        Ok(Self(bytes))
    }

    /// Borrow the raw signature bytes.
    pub fn as_bytes(&self) -> &[u8; ML_DSA_44_SIG_LEN] {
        &self.0
    }

    /// Copy the raw signature bytes.
    pub fn to_bytes(&self) -> [u8; ML_DSA_44_SIG_LEN] {
        *self.0
    }

    /// Consume this signature and return its boxed byte array.
    pub fn into_boxed_bytes(self) -> Box<[u8; ML_DSA_44_SIG_LEN]> {
        self.0
    }

    /// Verify this signature over a message with the given key, address, and bump.
    pub fn verify(
        &self,
        address: &Address,
        bump: u8,
        pk: &Pubkey,
        msg: &[u8],
    ) -> Result<(), MlDsaError> {
        pk.verify(address, bump, msg, self)
    }
}

/// Seed-backed ML-DSA-44 keypair and its derived signer address.
///
/// The seed and expanded signing key are zeroized on drop.
#[cfg(not(target_os = "solana"))]
#[derive(Clone)]
pub struct Keypair {
    seed: Zeroizing<[u8; ML_DSA_44_SEED_LEN]>,
    signing_key: Box<ExpandedSigningKey<MlDsa44>>,
    public_key: Pubkey,
    address: Address,
    bump: u8,
}

#[cfg(not(target_os = "solana"))]
impl fmt::Debug for Keypair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MlDsaKeypair")
            .field("address", &self.address.to_string())
            .field("bump", &self.bump)
            .finish_non_exhaustive()
    }
}

#[cfg(not(target_os = "solana"))]
impl Keypair {
    /// Length of a keypair seed in bytes.
    pub const SEED_LEN: usize = ML_DSA_44_SEED_LEN;

    /// Generate a new random ML-DSA-44 keypair using OS entropy.
    pub fn new() -> Result<Self, MlDsaError> {
        let mut seed = Zeroizing::new([0u8; ML_DSA_44_SEED_LEN]);
        getrandom::getrandom(seed.as_mut())
            .map_err(|err| MlDsaError::RandomGeneration(err.to_string()))?;
        Self::from_seed(&seed)
    }

    /// Generate a new random ML-DSA-44 keypair from a caller-provided CSPRNG.
    pub fn generate<R: CryptoRng + rand::RngCore>(rng: &mut R) -> Result<Self, MlDsaError> {
        let mut seed = Zeroizing::new([0u8; ML_DSA_44_SEED_LEN]);
        rng.fill_bytes(seed.as_mut());
        Self::from_seed(&seed)
    }

    /// Deterministically derive an ML-DSA-44 keypair and signer address from a seed.
    pub fn from_seed(seed: &[u8; ML_DSA_44_SEED_LEN]) -> Result<Self, MlDsaError> {
        let xi = derive_key_generation_seed(seed);
        let signing_key = Box::new(ExpandedSigningKey::<MlDsa44>::from_seed(&(*xi).into()));
        let public_key = Pubkey::from_boxed_bytes(Box::new(
            signing_key.verifying_key().encode().into(),
        ));
        let (address, bump) = public_key.find_address()?;

        Ok(Self {
            seed: Zeroizing::new(*seed),
            signing_key,
            public_key,
            address,
            bump,
        })
    }

    /// Borrow the seed backing this keypair.
    pub fn seed(&self) -> &[u8; ML_DSA_44_SEED_LEN] {
        &self.seed
    }

    /// Return a cloned public key for this keypair.
    pub fn pubkey(&self) -> Pubkey {
        self.public_key.clone()
    }

    /// Borrow the raw public key bytes.
    pub fn public_key(&self) -> &[u8; ML_DSA_44_PUBKEY_LEN] {
        self.public_key.as_bytes()
    }

    /// Return the derived off-curve signer address.
    pub fn address(&self) -> Address {
        self.address
    }

    /// Return the PDA bump seed for this keypair's address.
    pub fn bump(&self) -> u8 {
        self.bump
    }

    /// Sign a message with randomized ML-DSA-44 using this keypair's address as context.
    pub fn try_sign(&self, message: &[u8]) -> Result<Signature, MlDsaError> {
        let mut randomness = Zeroizing::new([0u8; 32]);
        getrandom::getrandom(randomness.as_mut())
            .map_err(|err| MlDsaError::RandomGeneration(err.to_string()))?;

        let context = self.address.as_ref();
        let raw: [u8; ML_DSA_44_SIG_LEN] = self
            .signing_key
            .sign_internal(
                &[&[0u8, context.len() as u8], context, message],
                &(*randomness).into(),
            )
            .encode()
            .into();
        Ok(Signature(Box::new(raw)))
    }

    /// Sign a message deterministically with ML-DSA-44 using this keypair's address as context.
    pub fn sign_deterministic(&self, message: &[u8]) -> Signature {
        let context = self.address.as_ref();
        let raw: [u8; ML_DSA_44_SIG_LEN] = self
            .signing_key
            .sign_internal(
                &[&[0u8, context.len() as u8], context, message],
                &[0u8; 32].into(),
            )
            .encode()
            .into();
        Signature(Box::new(raw))
    }

    /// Fallible deterministic ML-DSA-44 signing using this keypair's address as context.
    pub fn try_sign_deterministic(&self, message: &[u8]) -> Result<Signature, MlDsaError> {
        let signature = self
            .signing_key
            .sign_deterministic(message, self.address.as_ref())
            .map_err(|err| MlDsaError::Signing(err.to_string()))?;
        let raw: [u8; ML_DSA_44_SIG_LEN] = signature.encode().into();
        Ok(Signature(Box::new(raw)))
    }

    /// Serialize the seed as a compact JSON byte array.
    pub fn to_json_bytes(&self) -> Vec<u8> {
        encode_json_bytes(self.seed.as_slice())
    }

    /// Parse a keypair from a JSON byte array containing the seed.
    pub fn try_from_json_bytes(json: &[u8]) -> Result<Self, MlDsaError> {
        let mut raw: Vec<u8> =
            serde_json::from_slice(json).map_err(|err| MlDsaError::JsonParse(err.to_string()))?;
        if raw.len() != ML_DSA_44_SEED_LEN {
            let actual = raw.len();
            raw.zeroize();
            return Err(MlDsaError::InvalidSeedLength {
                expected: ML_DSA_44_SEED_LEN,
                actual,
            });
        }

        let mut seed = Zeroizing::new([0u8; ML_DSA_44_SEED_LEN]);
        seed.copy_from_slice(&raw);
        raw.zeroize();
        Self::from_seed(&seed)
    }

    /// Write the keypair seed JSON to disk atomically with owner-only permissions on Unix.
    pub fn write_keypair_file(&self, path: impl AsRef<Path>) -> Result<(), MlDsaError> {
        let bytes = Zeroizing::new(self.to_json_bytes());
        write_secret_file(path.as_ref(), &bytes)
    }

    /// Load a keypair from a seed JSON file.
    pub fn try_load_json_file(path: impl AsRef<Path>) -> Result<Self, MlDsaError> {
        let path = path.as_ref();
        let contents = Zeroizing::new(std::fs::read(path).map_err(|err| MlDsaError::FileRead {
            path: path.display().to_string(),
            message: err.to_string(),
        })?);
        Self::try_from_json_bytes(&contents)
    }
}

#[cfg(all(test, not(target_os = "solana")))]
mod tests {
    use sha2::{Digest, Sha256};

    use super::*;
    use crate::ml_dsa::consts::ML_DSA_44_SCHEME;
    use crate::ml_dsa::utils::{derive_typed_signer_address, find_typed_signer_address};

    // Golden vector for deterministic ML-DSA-44 key and address derivation
    #[test]
    fn golden_vector() {
        let seed: [u8; 32] = core::array::from_fn(|i| i as u8);

        let xi = derive_key_generation_seed(&seed);
        assert_eq!(
            hex::encode(*xi),
            "47d2ad5170ff3f2347201aafaf3f0897a63a2732f30c950f515a9c5f60b128b2"
        );

        let keypair = Keypair::from_seed(&seed).expect("derive golden keypair");
        assert_eq!(keypair.seed(), &seed);

        let pk_hash = Sha256::digest(keypair.public_key());
        assert_eq!(
            hex::encode(pk_hash),
            "7b23206e4dcccb0e31ebf5983ea3690ef755e204341c8e726e7f8ec177869ca7"
        );

        assert_eq!(
            keypair.address().to_string(),
            "ANs5WiVVQwFjf89gEkMyDbSHCfKm2UznpRjMCkhfaRGz"
        );
        assert_eq!(keypair.bump(), 253);

        assert_eq!(
            find_typed_signer_address(ML_DSA_44_SCHEME, keypair.public_key()),
            Some((keypair.address(), keypair.bump()))
        );
        assert_eq!(
            derive_typed_signer_address(ML_DSA_44_SCHEME, keypair.bump(), keypair.public_key()),
            Some(keypair.address())
        );
        assert_eq!(
            keypair.pubkey().find_address().expect("find address"),
            (keypair.address(), keypair.bump())
        );
        assert_eq!(
            keypair.pubkey().derive_address(keypair.bump()),
            Some(keypair.address())
        );
    }

    // Pubkey and Signature wrappers roundtrip and verify consistently with ed25519
    #[test]
    fn pubkey_and_signature_wrappers() {
        let mut rng = rand::thread_rng();
        let keypair = Keypair::generate(&mut rng).expect("generate keypair");
        let message = b"ml-dsa wrapper verify";

        let sig = keypair.try_sign(message).expect("sign");
        let pk = keypair.pubkey();

        assert!(pk
            .verify(&keypair.address(), keypair.bump(), message, &sig)
            .is_ok());
        assert!(sig
            .verify(&keypair.address(), keypair.bump(), &pk, message)
            .is_ok());

        let recovered_sig = Signature::from_bytes(sig.to_bytes()).expect("valid sig bytes");
        assert_eq!(recovered_sig, sig);

        let recovered_pk = Pubkey::from_bytes(pk.to_bytes());
        assert_eq!(recovered_pk, pk);
    }

    // Seed JSON persistence round-trips in memory and on disk with owner-only permissions
    #[test]
    fn json_persistence() {
        let seed: [u8; 32] = core::array::from_fn(|i| (i as u8).wrapping_mul(3).wrapping_add(1));
        let keypair = Keypair::from_seed(&seed).expect("derive keypair");

        let json = keypair.to_json_bytes();
        let recovered = Keypair::try_from_json_bytes(&json).expect("parse seed json");

        assert_eq!(recovered.seed(), keypair.seed());
        assert_eq!(recovered.public_key(), keypair.public_key());
        assert_eq!(recovered.address(), keypair.address());
        assert_eq!(recovered.bump(), keypair.bump());

        // Reject wrong seed lengths and malformed JSON
        assert!(matches!(
            Keypair::try_from_json_bytes(b"[1, 2, 3]"),
            Err(MlDsaError::InvalidSeedLength {
                expected: 32,
                actual: 3
            })
        ));
        assert!(matches!(
            Keypair::try_from_json_bytes(b"not json"),
            Err(MlDsaError::JsonParse(_))
        ));

        // File round-trip
        let path = std::env::temp_dir().join(format!(
            "tape-crypto-mldsa44-test-{}.json",
            std::process::id()
        ));
        keypair
            .write_keypair_file(&path)
            .expect("write keypair file");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        let from_file = Keypair::try_load_json_file(&path).expect("try_load_json_file");
        let _ = std::fs::remove_file(&path);

        assert_eq!(from_file.seed(), keypair.seed());
        assert_eq!(from_file.address(), keypair.address());
        assert_eq!(from_file.bump(), keypair.bump());
    }
}
