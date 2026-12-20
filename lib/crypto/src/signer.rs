#![allow(unexpected_cfgs)]

//! Scheme-aware signing trait (`Signer`), scheme identifiers (`SignatureScheme`),
//! unified keys (`SigningKey`), and typed signatures (`TypedSignatureData`).

use core::fmt;
#[cfg(not(target_os = "solana"))]
use core::str::FromStr;
#[cfg(not(target_os = "solana"))]
use std::path::Path;

use serde::{Deserialize, Serialize};
#[cfg(not(target_os = "solana"))]
use serde::de::{self, SeqAccess, Visitor};
#[cfg(not(target_os = "solana"))]
use serde::{Deserializer, Serializer};
#[cfg(not(target_os = "solana"))]
use thiserror::Error;
#[cfg(not(target_os = "solana"))]
use zeroize::{Zeroize, Zeroizing};

#[cfg(not(target_os = "solana"))]
use crate::address::Address;
#[cfg(not(target_os = "solana"))]
use crate::ed25519::consts::ED25519_KEYPAIR_LEN;
use crate::ed25519::consts::{ED25519_SCHEME, ED25519_SIG_LEN};
#[cfg(not(target_os = "solana"))]
use crate::ed25519::{
    Keypair as Ed25519Keypair, Pubkey as Ed25519Pubkey, SecretKey as Ed25519SecretKey,
    Signature as Ed25519Signature,
};
#[cfg(not(target_os = "solana"))]
use crate::ml_dsa::consts::ML_DSA_44_SEED_LEN;
use crate::ml_dsa::consts::{
    ML_DSA_44_BUMP_LEN, ML_DSA_44_PUBKEY_LEN, ML_DSA_44_SCHEME, ML_DSA_44_SIG_LEN,
};
#[cfg(not(target_os = "solana"))]
use crate::ml_dsa::utils::{encode_json_bytes, write_secret_file};
#[cfg(not(target_os = "solana"))]
use crate::ml_dsa::{self, Keypair as MlDsaKeypair, MlDsaError};

/// Signature scheme identifier byte.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum SignatureScheme {
    /// Ed25519 signature.
    Ed25519 = ED25519_SCHEME,
    /// Post-quantum ML-DSA-44 signature.
    MlDsa44 = ML_DSA_44_SCHEME,
}

impl SignatureScheme {
    /// Return the single-byte wire discriminant for this scheme.
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// Return the canonical lowercase scheme name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ed25519 => "ed25519",
            Self::MlDsa44 => "ml-dsa-44",
        }
    }

    /// Byte length of the signer PDA bump field for this scheme.
    pub const fn bump_len(self) -> usize {
        match self {
            Self::Ed25519 => 0,
            Self::MlDsa44 => ML_DSA_44_BUMP_LEN,
        }
    }

    /// Byte length of the inline public key field for this scheme.
    pub const fn public_key_len(self) -> usize {
        match self {
            Self::Ed25519 => 0,
            Self::MlDsa44 => ML_DSA_44_PUBKEY_LEN,
        }
    }

    /// Byte length of the raw cryptographic signature for this scheme.
    pub const fn signature_len(self) -> usize {
        match self {
            Self::Ed25519 => ED25519_SIG_LEN,
            Self::MlDsa44 => ML_DSA_44_SIG_LEN,
        }
    }

    /// Byte length of the unprefixed payload (`bump || public_key || signature`).
    pub const fn data_len(self) -> usize {
        self.bump_len() + self.public_key_len() + self.signature_len()
    }

    /// Total wire byte length including the leading scheme tag byte.
    pub const fn wire_len(self) -> usize {
        1 + self.data_len()
    }
}

impl From<SignatureScheme> for u8 {
    fn from(scheme: SignatureScheme) -> Self {
        scheme.as_u8()
    }
}

impl fmt::Display for SignatureScheme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(not(target_os = "solana"))]
impl TryFrom<u8> for SignatureScheme {
    type Error = SigningError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            ED25519_SCHEME => Ok(Self::Ed25519),
            ML_DSA_44_SCHEME => Ok(Self::MlDsa44),
            scheme => Err(SigningError::UnknownSignatureScheme { scheme }),
        }
    }
}

#[cfg(not(target_os = "solana"))]
impl FromStr for SignatureScheme {
    type Err = SigningError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("ed25519") {
            Ok(Self::Ed25519)
        } else if s.eq_ignore_ascii_case("ml-dsa-44") {
            Ok(Self::MlDsa44)
        } else {
            Err(SigningError::InvalidSchemeName(s.to_string()))
        }
    }
}

/// Errors returned by scheme-aware signing, key persistence, and signature verification.
#[cfg(not(target_os = "solana"))]
#[derive(Debug, Error)]
pub enum SigningError {
    /// Operating system entropy source failed.
    #[error("random number generation failed: {0}")]
    RandomGeneration(String),

    /// Failed to derive a typed signer PDA address.
    #[error("failed to derive typed signer address")]
    AddressDerivation,

    /// Signing operation failed.
    #[error("signing failed: {0}")]
    Signing(String),

    /// Failed to parse keypair JSON.
    #[error("failed to parse keypair JSON: {0}")]
    JsonParse(String),

    /// Failed to read keypair file from disk.
    #[error("failed to read keypair file {path}: {message}")]
    FileRead { path: String, message: String },

    /// Failed to write keypair file to disk.
    #[error("failed to write keypair file {path}: {message}")]
    FileWrite { path: String, message: String },

    /// Unrecognized signature scheme byte.
    #[error("unknown signature scheme: 0x{scheme:02x}")]
    UnknownSignatureScheme { scheme: u8 },

    /// Unrecognized signature scheme name.
    #[error("unknown signature scheme '{0}': expected 'ed25519' or 'ml-dsa-44'")]
    InvalidSchemeName(String),

    /// Deserialized keypair JSON did not match Ed25519 or ML-DSA-44 length.
    #[error(
        "invalid keypair JSON length: expected 64 (Ed25519) or 32 (ML-DSA-44) bytes, got {actual}"
    )]
    InvalidKeypairLength { actual: usize },

    /// Parsed keypair bytes failed cryptographic consistency checks.
    #[error("invalid keypair data: {0}")]
    InvalidKeypair(String),

    /// Empty byte buffer passed to typed signature decoder.
    #[error("empty typed signature payload")]
    EmptySignature,

    /// Typed signature byte length did not match the declared scheme.
    #[error("invalid {scheme} signature length: expected {expected} bytes, got {actual}")]
    InvalidSignatureLength {
        scheme: SignatureScheme,
        expected: usize,
        actual: usize,
    },

    /// Signer address is not a valid public key for the declared signature scheme.
    #[error("invalid signer public key")]
    InvalidPublicKey,

    /// Raw signature bytes are structurally invalid for the declared scheme.
    #[error("malformed signature bytes")]
    InvalidSignature,

    /// Cryptographic signature verification failed.
    #[error("signature verification failed")]
    VerificationFailed,
}

#[cfg(not(target_os = "solana"))]
impl From<MlDsaError> for SigningError {
    fn from(err: MlDsaError) -> Self {
        match err {
            MlDsaError::RandomGeneration(msg) => Self::RandomGeneration(msg),
            MlDsaError::AddressDerivation => Self::AddressDerivation,
            MlDsaError::Signing(msg) => Self::Signing(msg),
            MlDsaError::InvalidPublicKey => Self::InvalidPublicKey,
            MlDsaError::InvalidSignature => Self::InvalidSignature,
            MlDsaError::VerificationFailed => Self::VerificationFailed,
            MlDsaError::InvalidSeedLength { actual, .. } => Self::InvalidKeypairLength { actual },
            MlDsaError::JsonParse(msg) => Self::JsonParse(msg),
            MlDsaError::FileRead { path, message } => Self::FileRead { path, message },
            MlDsaError::FileWrite { path, message } => Self::FileWrite { path, message },
        }
    }
}

/// Cryptographic signature payload tagged with its scheme data.
#[cfg(not(target_os = "solana"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypedSignatureData {
    /// Ed25519 signature.
    Ed25519([u8; ED25519_SIG_LEN]),
    /// ML-DSA-44 signature with PDA bump and inline public key.
    MlDsa44 {
        bump: u8,
        public_key: Box<[u8; ML_DSA_44_PUBKEY_LEN]>,
        signature: Box<[u8; ML_DSA_44_SIG_LEN]>,
    },
}

#[cfg(not(target_os = "solana"))]
impl TypedSignatureData {
    /// Return the signature scheme for this payload.
    pub const fn scheme(&self) -> SignatureScheme {
        match self {
            Self::Ed25519(_) => SignatureScheme::Ed25519,
            Self::MlDsa44 { .. } => SignatureScheme::MlDsa44,
        }
    }

    /// Canonical wire byte length including the leading scheme tag byte.
    pub const fn wire_len(&self) -> usize {
        self.scheme().wire_len()
    }

    /// Encode this typed signature in canonical wire form.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.wire_len());
        match self {
            Self::Ed25519(signature) => {
                out.push(ED25519_SCHEME);
                out.extend_from_slice(signature);
            }
            Self::MlDsa44 {
                bump,
                public_key,
                signature,
            } => {
                out.push(ML_DSA_44_SCHEME);
                out.push(*bump);
                out.extend_from_slice(public_key.as_slice());
                out.extend_from_slice(signature.as_slice());
            }
        }
        out
    }

    /// Decode a typed signature from its exact canonical wire bytes.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, SigningError> {
        let (&scheme_byte, payload) = bytes.split_first().ok_or(SigningError::EmptySignature)?;
        let scheme = SignatureScheme::try_from(scheme_byte)?;
        let expected = scheme.wire_len();

        if bytes.len() != expected {
            return Err(SigningError::InvalidSignatureLength {
                scheme,
                expected,
                actual: bytes.len(),
            });
        }

        match scheme {
            SignatureScheme::Ed25519 => {
                let mut sig = [0u8; ED25519_SIG_LEN];
                sig.copy_from_slice(payload);
                Ok(Self::Ed25519(sig))
            }
            SignatureScheme::MlDsa44 => {
                let bump = payload[0];
                let pk_start = ML_DSA_44_BUMP_LEN;
                let pk_end = pk_start + ML_DSA_44_PUBKEY_LEN;

                let mut public_key = Box::new([0u8; ML_DSA_44_PUBKEY_LEN]);
                public_key.copy_from_slice(&payload[pk_start..pk_end]);

                let mut signature = Box::new([0u8; ML_DSA_44_SIG_LEN]);
                signature.copy_from_slice(&payload[pk_end..]);

                Ok(Self::MlDsa44 {
                    bump,
                    public_key,
                    signature,
                })
            }
        }
    }

    /// Verify this typed signature against `signer_address` over `message`.
    pub fn verify(&self, signer_address: &Address, message: &[u8]) -> Result<(), SigningError> {
        match self {
            Self::Ed25519(sig_bytes) => {
                let pubkey = Ed25519Pubkey::try_from(*signer_address)
                    .map_err(|_| SigningError::InvalidPublicKey)?;
                let signature = Ed25519Signature::from_bytes(*sig_bytes)
                    .map_err(|_| SigningError::InvalidSignature)?;
                pubkey
                    .verify(message, &signature)
                    .map_err(|_| SigningError::VerificationFailed)
            }
            Self::MlDsa44 {
                bump,
                public_key,
                signature,
            } => ml_dsa::sig_verify(signer_address, *bump, public_key, message, signature)
                .map_err(SigningError::from),
        }
    }
}

#[cfg(not(target_os = "solana"))]
impl Serialize for TypedSignatureData {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_bytes(&self.to_bytes())
    }
}

#[cfg(not(target_os = "solana"))]
impl<'de> Deserialize<'de> for TypedSignatureData {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct TypedSignatureVisitor;

        impl<'de> Visitor<'de> for TypedSignatureVisitor {
            type Value = TypedSignatureData;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("canonical typed signature bytes")
            }

            fn visit_bytes<E>(self, value: &[u8]) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                TypedSignatureData::from_bytes(value).map_err(E::custom)
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut bytes = Vec::with_capacity(
                    seq.size_hint()
                        .unwrap_or(0)
                        .min(SignatureScheme::MlDsa44.wire_len()),
                );
                while let Some(byte) = seq.next_element::<u8>()? {
                    if bytes.len() >= SignatureScheme::MlDsa44.wire_len() {
                        return Err(de::Error::custom("typed signature payload too long"));
                    }
                    bytes.push(byte);
                }
                TypedSignatureData::from_bytes(&bytes).map_err(de::Error::custom)
            }
        }

        deserializer.deserialize_bytes(TypedSignatureVisitor)
    }
}

#[cfg(all(feature = "wincode", not(target_os = "solana")))]
impl wincode::SchemaWrite for TypedSignatureData {
    type Src = Self;

    fn size_of(src: &Self::Src) -> wincode::WriteResult<usize> {
        Ok(src.wire_len())
    }

    fn write(writer: &mut wincode::io::Writer, src: &Self::Src) -> wincode::WriteResult<()> {
        match src {
            Self::Ed25519(signature) => {
                writer.write_exact(&[ED25519_SCHEME])?;
                writer.write_exact(signature)?;
            }
            Self::MlDsa44 {
                bump,
                public_key,
                signature,
            } => {
                writer.write_exact(&[ML_DSA_44_SCHEME, *bump])?;
                writer.write_exact(public_key.as_slice())?;
                writer.write_exact(signature.as_slice())?;
            }
        }
        Ok(())
    }
}

#[cfg(all(feature = "wincode", not(target_os = "solana")))]
impl<'de> wincode::SchemaRead<'de> for TypedSignatureData {
    type Dst = Self;

    fn read(
        reader: &mut wincode::io::Reader<'de>,
        dst: &mut core::mem::MaybeUninit<Self::Dst>,
    ) -> wincode::ReadResult<()> {
        let scheme = reader.read_borrowed(1)?[0];
        match scheme {
            ED25519_SCHEME => {
                let raw = reader.read_borrowed(ED25519_SIG_LEN)?;
                let mut sig = [0u8; ED25519_SIG_LEN];
                sig.copy_from_slice(raw);
                dst.write(Self::Ed25519(sig));
                Ok(())
            }
            ML_DSA_44_SCHEME => {
                let bump = reader.read_borrowed(ML_DSA_44_BUMP_LEN)?[0];
                let pk_raw = reader.read_borrowed(ML_DSA_44_PUBKEY_LEN)?;
                let sig_raw = reader.read_borrowed(ML_DSA_44_SIG_LEN)?;
                let mut public_key = Box::new([0u8; ML_DSA_44_PUBKEY_LEN]);
                public_key.copy_from_slice(pk_raw);
                let mut signature = Box::new([0u8; ML_DSA_44_SIG_LEN]);
                signature.copy_from_slice(sig_raw);
                dst.write(Self::MlDsa44 {
                    bump,
                    public_key,
                    signature,
                });
                Ok(())
            }
            other => Err(wincode::ReadError::InvalidTagEncoding(usize::from(other))),
        }
    }
}

/// Scheme-aware signer trait implemented by Ed25519 and ML-DSA-44 keys alike.
#[cfg(not(target_os = "solana"))]
pub trait Signer: Send + Sync {
    /// On-chain account address authorized by this signer.
    fn address(&self) -> Address;

    /// Signature scheme tag byte.
    fn scheme(&self) -> u8;

    /// Produce a typed signature over `message`.
    fn sign_typed(&self, message: &[u8]) -> Result<TypedSignatureData, SigningError>;
}

#[cfg(not(target_os = "solana"))]
impl Signer for Ed25519Keypair {
    fn address(&self) -> Address {
        Ed25519Keypair::address(self)
    }

    fn scheme(&self) -> u8 {
        ED25519_SCHEME
    }

    fn sign_typed(&self, message: &[u8]) -> Result<TypedSignatureData, SigningError> {
        Ok(TypedSignatureData::Ed25519(
            Ed25519Keypair::sign(self, message).to_bytes(),
        ))
    }
}

#[cfg(not(target_os = "solana"))]
impl Signer for MlDsaKeypair {
    fn address(&self) -> Address {
        self.address()
    }

    fn scheme(&self) -> u8 {
        ML_DSA_44_SCHEME
    }

    fn sign_typed(&self, message: &[u8]) -> Result<TypedSignatureData, SigningError> {
        let signature = self.try_sign(message)?;
        Ok(TypedSignatureData::MlDsa44 {
            bump: self.bump(),
            public_key: self.pubkey().into_boxed_bytes(),
            signature: signature.into_boxed_bytes(),
        })
    }
}

/// Unified signing key supporting both Ed25519 and ML-DSA-44 signers.
#[cfg(not(target_os = "solana"))]
#[derive(Clone)]
#[allow(clippy::large_enum_variant)]
pub enum SigningKey {
    /// Ed25519 keypair.
    Ed25519(Ed25519Keypair),
    /// Post-quantum ML-DSA-44 keypair.
    MlDsa44(MlDsaKeypair),
}

#[cfg(not(target_os = "solana"))]
impl fmt::Debug for SigningKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SigningKey")
            .field("scheme", &self.scheme())
            .field("address", &self.address().to_string())
            .finish_non_exhaustive()
    }
}

#[cfg(not(target_os = "solana"))]
impl From<Ed25519Keypair> for SigningKey {
    fn from(keypair: Ed25519Keypair) -> Self {
        Self::Ed25519(keypair)
    }
}

#[cfg(not(target_os = "solana"))]
impl From<MlDsaKeypair> for SigningKey {
    fn from(keypair: MlDsaKeypair) -> Self {
        Self::MlDsa44(keypair)
    }
}

#[cfg(not(target_os = "solana"))]
impl SigningKey {
    /// Generate a new random signing key for `scheme` using OS entropy.
    pub fn generate(scheme: SignatureScheme) -> Result<Self, SigningError> {
        match scheme {
            SignatureScheme::Ed25519 => Self::generate_ed25519(),
            SignatureScheme::MlDsa44 => Self::generate_ml_dsa_44(),
        }
    }

    /// Generate a new random Ed25519 signing key using OS entropy.
    pub fn generate_ed25519() -> Result<Self, SigningError> {
        let mut seed = Zeroizing::new([0u8; 32]);
        getrandom::getrandom(seed.as_mut())
            .map_err(|err| SigningError::RandomGeneration(err.to_string()))?;
        Ok(Self::Ed25519(Ed25519Keypair::from_secret(
            Ed25519SecretKey::from_bytes(*seed),
        )))
    }

    /// Generate a new random ML-DSA-44 signing key using OS entropy.
    pub fn generate_ml_dsa_44() -> Result<Self, SigningError> {
        MlDsaKeypair::new().map(Self::MlDsa44).map_err(Into::into)
    }

    /// Deterministically derive a signing key for `scheme` from a seed.
    pub fn from_seed(scheme: SignatureScheme, seed: [u8; 32]) -> Result<Self, SigningError> {
        let seed = Zeroizing::new(seed);
        match scheme {
            SignatureScheme::Ed25519 => Ok(Self::Ed25519(Ed25519Keypair::from_secret(
                Ed25519SecretKey::from_bytes(*seed),
            ))),
            SignatureScheme::MlDsa44 => {
                MlDsaKeypair::from_seed(&seed).map(Self::MlDsa44).map_err(Into::into)
            }
        }
    }

    /// Return the signature scheme of this key.
    pub fn scheme(&self) -> SignatureScheme {
        match self {
            Self::Ed25519(_) => SignatureScheme::Ed25519,
            Self::MlDsa44(_) => SignatureScheme::MlDsa44,
        }
    }

    /// Return the on-chain account address controlled by this signing key.
    pub fn address(&self) -> Address {
        match self {
            Self::Ed25519(keypair) => keypair.address(),
            Self::MlDsa44(keypair) => keypair.address(),
        }
    }

    /// Borrow the secret seed backing this signing key.
    pub fn seed_bytes(&self) -> &[u8; 32] {
        match self {
            Self::Ed25519(keypair) => keypair.secret_key().as_bytes(),
            Self::MlDsa44(keypair) => keypair.seed(),
        }
    }

    /// Borrow the underlying Ed25519 keypair if this key is Ed25519.
    pub fn as_ed25519(&self) -> Option<&Ed25519Keypair> {
        match self {
            Self::Ed25519(keypair) => Some(keypair),
            Self::MlDsa44(_) => None,
        }
    }

    /// Borrow the underlying ML-DSA-44 keypair if this key is ML-DSA-44.
    pub fn as_ml_dsa_44(&self) -> Option<&MlDsaKeypair> {
        match self {
            Self::Ed25519(_) => None,
            Self::MlDsa44(keypair) => Some(keypair),
        }
    }

    /// Produce a typed signature over `message`.
    pub fn sign_typed(&self, message: &[u8]) -> Result<TypedSignatureData, SigningError> {
        match self {
            Self::Ed25519(keypair) => Signer::sign_typed(keypair, message),
            Self::MlDsa44(keypair) => Signer::sign_typed(keypair, message),
        }
    }

    /// Produce a deterministic typed signature over `message`.
    pub fn sign_typed_deterministic(&self, message: &[u8]) -> TypedSignatureData {
        match self {
            Self::Ed25519(keypair) => TypedSignatureData::Ed25519(keypair.sign(message).to_bytes()),
            Self::MlDsa44(keypair) => TypedSignatureData::MlDsa44 {
                bump: keypair.bump(),
                public_key: keypair.pubkey().into_boxed_bytes(),
                signature: keypair.sign_deterministic(message).into_boxed_bytes(),
            },
        }
    }

    /// Parse a keypair JSON array (Ed25519 or ML-DSA-44 based on length).
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, SigningError> {
        let mut raw: Vec<u8> =
            serde_json::from_slice(bytes).map_err(|err| SigningError::JsonParse(err.to_string()))?;

        let result = match raw.len() {
            ED25519_KEYPAIR_LEN => {
                let mut keypair_bytes = Zeroizing::new([0u8; ED25519_KEYPAIR_LEN]);
                keypair_bytes.copy_from_slice(&raw);
                Ed25519Keypair::from_keypair_bytes(*keypair_bytes)
                    .map(Self::Ed25519)
                    .map_err(|err| SigningError::InvalidKeypair(err.to_string()))
            }
            ML_DSA_44_SEED_LEN => {
                let mut seed = Zeroizing::new([0u8; ML_DSA_44_SEED_LEN]);
                seed.copy_from_slice(&raw);
                MlDsaKeypair::from_seed(&seed)
                    .map(Self::MlDsa44)
                    .map_err(Into::into)
            }
            actual => Err(SigningError::InvalidKeypairLength { actual }),
        };

        raw.zeroize();
        result
    }

    /// Load an Ed25519 or ML-DSA-44 keypair JSON file from `path`.
    pub fn try_load_json_file(path: impl AsRef<Path>) -> Result<Self, SigningError> {
        let path = path.as_ref();
        let contents =
            Zeroizing::new(std::fs::read(path).map_err(|err| SigningError::FileRead {
                path: path.display().to_string(),
                message: err.to_string(),
            })?);
        Self::from_json_bytes(&contents)
    }

    /// Serialize this signing key as a compact JSON byte array.
    pub fn to_json_bytes(&self) -> Vec<u8> {
        match self {
            Self::Ed25519(keypair) => {
                let raw = Zeroizing::new(keypair.to_keypair_bytes());
                encode_json_bytes(raw.as_slice())
            }
            Self::MlDsa44(keypair) => encode_json_bytes(keypair.seed().as_slice()),
        }
    }

    /// Write this signing key JSON atomically to `path` with owner-only permissions on Unix.
    pub fn write_keypair_file(&self, path: impl AsRef<Path>) -> Result<(), SigningError> {
        let bytes = Zeroizing::new(self.to_json_bytes());
        write_secret_file(path.as_ref(), &bytes).map_err(Into::into)
    }
}

#[cfg(not(target_os = "solana"))]
impl Signer for SigningKey {
    fn address(&self) -> Address {
        self.address()
    }

    fn scheme(&self) -> u8 {
        self.scheme().as_u8()
    }

    fn sign_typed(&self, message: &[u8]) -> Result<TypedSignatureData, SigningError> {
        SigningKey::sign_typed(self, message)
    }
}

#[cfg(all(test, not(target_os = "solana")))]
mod tests {
    use core::str::FromStr;

    use super::*;

    #[test]
    fn signer_ed25519_and_ml_dsa_44() {
        let mut rng = rand::thread_rng();
        let ed_keypair = Ed25519Keypair::new(&mut rng);
        let pq_keypair = MlDsaKeypair::new().expect("generate pq keypair");
        let message = b"signer message";

        let signers: [&dyn Signer; 2] = [&ed_keypair, &pq_keypair];

        assert_eq!(signers[0].scheme(), ED25519_SCHEME);
        assert_eq!(signers[0].address(), ed_keypair.address());
        match signers[0].sign_typed(message).expect("ed25519 sign") {
            TypedSignatureData::Ed25519(raw) => {
                let sig = Ed25519Signature::from_bytes(raw).expect("valid ed25519 sig");
                assert!(ed_keypair.pubkey().verify(message, &sig).is_ok());
            }
            other => panic!("expected Ed25519 signature, got {other:?}"),
        }

        assert_eq!(signers[1].scheme(), ML_DSA_44_SCHEME);
        assert_eq!(signers[1].address(), pq_keypair.address());
        match signers[1].sign_typed(message).expect("ml-dsa-44 sign") {
            TypedSignatureData::MlDsa44 {
                bump,
                public_key,
                signature,
            } => {
                assert_eq!(bump, pq_keypair.bump());
                assert_eq!(&*public_key, pq_keypair.public_key());
                assert!(ml_dsa::verify(
                    &pq_keypair.address(),
                    bump,
                    &public_key,
                    message,
                    &signature,
                ));
            }
            other => panic!("expected MlDsa44 signature, got {other:?}"),
        }
    }

    #[test]
    fn signature_scheme_roundtrip() {
        assert_eq!(SignatureScheme::Ed25519.as_u8(), ED25519_SCHEME);
        assert_eq!(SignatureScheme::Ed25519.wire_len(), 65);
        assert_eq!(SignatureScheme::Ed25519.to_string(), "ed25519");
        assert_eq!(
            SignatureScheme::try_from(0x00).expect("0x00"),
            SignatureScheme::Ed25519
        );
        assert_eq!(
            SignatureScheme::from_str("Ed25519").expect("Ed25519"),
            SignatureScheme::Ed25519
        );

        assert_eq!(SignatureScheme::MlDsa44.as_u8(), ML_DSA_44_SCHEME);
        assert_eq!(SignatureScheme::MlDsa44.wire_len(), 3734);
        assert_eq!(SignatureScheme::MlDsa44.to_string(), "ml-dsa-44");
        assert_eq!(
            SignatureScheme::try_from(0x01).expect("0x01"),
            SignatureScheme::MlDsa44
        );
        assert_eq!(
            SignatureScheme::from_str("ML-DSA-44").expect("ML-DSA-44"),
            SignatureScheme::MlDsa44
        );

        assert!(matches!(
            SignatureScheme::try_from(0x02),
            Err(SigningError::UnknownSignatureScheme { scheme: 0x02 })
        ));
        assert!(matches!(
            SignatureScheme::from_str("rsa"),
            Err(SigningError::InvalidSchemeName(_))
        ));
    }

    #[test]
    fn typed_signature_data_codec_and_verify() {
        let all_bytes: Vec<u8> = (0u8..=255u8).collect();
        assert_eq!(
            encode_json_bytes(&all_bytes),
            serde_json::to_vec(&all_bytes).expect("serde_json all bytes")
        );

        let mut rng = rand::thread_rng();
        let ed_keypair = Ed25519Keypair::new(&mut rng);
        let pq_keypair = MlDsaKeypair::new().expect("pq keypair");
        let message = b"off-chain typed signature payload verification";

        let ed_sig = ed_keypair.sign_typed(message).expect("ed sign_typed");
        let ed_wire = ed_sig.to_bytes();
        assert_eq!(ed_wire.len(), 65);
        assert_eq!(ed_wire[0], ED25519_SCHEME);
        let ed_decoded = TypedSignatureData::from_bytes(&ed_wire).expect("decode ed25519");
        assert_eq!(ed_decoded, ed_sig);
        assert!(ed_decoded.verify(&ed_keypair.address(), message).is_ok());

        assert!(matches!(
            ed_decoded.verify(&ed_keypair.address(), b"wrong"),
            Err(SigningError::VerificationFailed)
        ));
        assert!(matches!(
            ed_decoded.verify(&pq_keypair.address(), message),
            Err(SigningError::InvalidPublicKey)
        ));

        let pq_sig = pq_keypair.sign_typed(message).expect("pq sign_typed");
        let pq_wire = pq_sig.to_bytes();
        assert_eq!(pq_wire.len(), 3734);
        assert_eq!(pq_wire[0], ML_DSA_44_SCHEME);
        let pq_decoded = TypedSignatureData::from_bytes(&pq_wire).expect("decode mldsa44");
        assert_eq!(pq_decoded, pq_sig);
        assert!(pq_decoded.verify(&pq_keypair.address(), message).is_ok());
        assert!(matches!(
            pq_decoded.verify(&pq_keypair.address(), b"wrong"),
            Err(SigningError::VerificationFailed)
        ));
        assert!(matches!(
            pq_decoded.verify(&Address::new_unique(), message),
            Err(SigningError::InvalidPublicKey)
        ));

        let ed_json = serde_json::to_vec(&ed_sig).expect("serde ed");
        let ed_from_json: TypedSignatureData =
            serde_json::from_slice(&ed_json).expect("deser ed");
        assert_eq!(ed_from_json, ed_sig);

        let pq_json = serde_json::to_vec(&pq_sig).expect("serde pq");
        let pq_from_json: TypedSignatureData =
            serde_json::from_slice(&pq_json).expect("deser pq");
        assert_eq!(pq_from_json, pq_sig);

        assert!(matches!(
            TypedSignatureData::from_bytes(&[]),
            Err(SigningError::EmptySignature)
        ));
        assert!(matches!(
            TypedSignatureData::from_bytes(&[0x09, 0x00]),
            Err(SigningError::UnknownSignatureScheme { scheme: 0x09 })
        ));
        assert!(matches!(
            TypedSignatureData::from_bytes(&ed_wire[..64]),
            Err(SigningError::InvalidSignatureLength {
                scheme: SignatureScheme::Ed25519,
                expected: 65,
                actual: 64,
            })
        ));
        let mut with_trailing = ed_wire.clone();
        with_trailing.push(0x00);
        assert!(matches!(
            TypedSignatureData::from_bytes(&with_trailing),
            Err(SigningError::InvalidSignatureLength {
                scheme: SignatureScheme::Ed25519,
                expected: 65,
                actual: 66,
            })
        ));
        assert!(matches!(
            TypedSignatureData::from_bytes(&pq_wire[..3733]),
            Err(SigningError::InvalidSignatureLength {
                scheme: SignatureScheme::MlDsa44,
                expected: 3734,
                actual: 3733,
            })
        ));
    }

    #[cfg(feature = "wincode")]
    #[test]
    fn typed_signature_wincode_roundtrip() {
        let mut rng = rand::thread_rng();
        let ed_keypair = Ed25519Keypair::new(&mut rng);
        let pq_keypair = MlDsaKeypair::new().expect("generate pq keypair");
        let message = b"wincode typed signature";

        let ed_sig = ed_keypair.sign_typed(message).expect("ed sign");
        let ed_wire = wincode::serialize(&ed_sig).expect("serialize ed");
        assert_eq!(ed_wire, ed_sig.to_bytes());
        let ed_decoded: TypedSignatureData = wincode::deserialize(&ed_wire).expect("decode ed");
        assert_eq!(ed_decoded, ed_sig);

        let pq_sig = pq_keypair.sign_typed(message).expect("pq sign");
        let pq_wire = wincode::serialize(&pq_sig).expect("serialize pq");
        assert_eq!(pq_wire, pq_sig.to_bytes());
        let pq_decoded: TypedSignatureData = wincode::deserialize(&pq_wire).expect("decode pq");
        assert_eq!(pq_decoded, pq_sig);

        assert!(wincode::deserialize::<TypedSignatureData>(&[0x02; 70]).is_err());
        assert!(wincode::deserialize::<TypedSignatureData>(&pq_wire[..100]).is_err());
    }

    #[test]
    fn generate_and_from_seed_both_schemes() {
        let seed = [0x42u8; 32];

        let ed = SigningKey::from_seed(SignatureScheme::Ed25519, seed).expect("ed25519 from seed");
        let pq = SigningKey::from_seed(SignatureScheme::MlDsa44, seed).expect("mldsa44 from seed");

        assert_eq!(ed.scheme(), SignatureScheme::Ed25519);
        assert_eq!(ed.seed_bytes(), &seed);
        assert!(ed.as_ed25519().is_some());
        assert!(ed.as_ml_dsa_44().is_none());

        assert_eq!(pq.scheme(), SignatureScheme::MlDsa44);
        assert_eq!(pq.seed_bytes(), &seed);
        assert!(pq.as_ed25519().is_none());
        assert!(pq.as_ml_dsa_44().is_some());

        assert_ne!(ed.address(), pq.address());

        let rand_ed = SigningKey::generate(SignatureScheme::Ed25519).expect("gen ed25519");
        let rand_pq = SigningKey::generate(SignatureScheme::MlDsa44).expect("gen mldsa44");
        assert_eq!(rand_ed.scheme(), SignatureScheme::Ed25519);
        assert_eq!(rand_pq.scheme(), SignatureScheme::MlDsa44);
    }

    #[test]
    fn from_conversions_clone_and_debug_redacts_secrets() {
        let seed = [0x99u8; 32];
        let ed_inner = Ed25519Keypair::from_secret(Ed25519SecretKey::from_bytes(seed));
        let pq_inner = MlDsaKeypair::from_seed(&seed).expect("mldsa44");

        let ed = SigningKey::from(ed_inner);
        let pq = SigningKey::from(pq_inner);

        let ed_cloned = ed.clone();
        let pq_cloned = pq.clone();
        assert_eq!(ed_cloned.address(), ed.address());
        assert_eq!(ed_cloned.seed_bytes(), ed.seed_bytes());
        assert_eq!(pq_cloned.address(), pq.address());
        assert_eq!(pq_cloned.seed_bytes(), pq.seed_bytes());

        let ed_dbg = format!("{ed:?}");
        let pq_dbg = format!("{pq:?}");
        assert!(ed_dbg.contains("Ed25519"));
        assert!(ed_dbg.contains(&ed.address().to_string()));
        assert!(!ed_dbg.contains("153, 153, 153"));
        assert!(pq_dbg.contains("MlDsa44"));
        assert!(pq_dbg.contains(&pq.address().to_string()));
        assert!(!pq_dbg.contains("153, 153, 153"));
    }

    #[test]
    fn signing_key_implements_signer_and_deterministic_signing() {
        let ed = SigningKey::generate(SignatureScheme::Ed25519).expect("ed25519");
        let pq = SigningKey::generate(SignatureScheme::MlDsa44).expect("mldsa44");
        let message = b"unified signing key message";

        let signers: [&dyn Signer; 2] = [&ed, &pq];
        assert_eq!(signers[0].scheme(), ED25519_SCHEME);
        assert_eq!(signers[1].scheme(), ML_DSA_44_SCHEME);

        for (key, signer) in [(&ed, signers[0]), (&pq, signers[1])] {
            assert_eq!(signer.address(), key.address());
            let sig = signer.sign_typed(message).expect("sign_typed");
            assert_eq!(sig.scheme(), key.scheme());
            assert!(sig.verify(&key.address(), message).is_ok());

            let det1 = key.sign_typed_deterministic(message);
            let det2 = key.sign_typed_deterministic(message);
            assert_eq!(det1, det2);
            assert!(det1.verify(&key.address(), message).is_ok());

            let wire = det1.to_bytes();
            let decoded = TypedSignatureData::from_bytes(&wire).expect("decode wire");
            assert_eq!(decoded, det1);
            assert!(decoded.verify(&key.address(), message).is_ok());
        }
    }

    #[test]
    fn json_roundtrip_and_file_io() {
        let ed = SigningKey::generate(SignatureScheme::Ed25519).expect("ed25519");
        let pq = SigningKey::generate(SignatureScheme::MlDsa44).expect("mldsa44");

        let ed_json = ed.to_json_bytes();
        let ed_parsed: Vec<u8> = serde_json::from_slice(&ed_json).expect("valid json array");
        assert_eq!(ed_parsed.len(), 64);
        assert_eq!(ed_json, serde_json::to_vec(&ed_parsed).expect("serde_json"));
        let ed_recovered = SigningKey::from_json_bytes(&ed_json).expect("load ed25519 json");
        assert_eq!(ed_recovered.scheme(), SignatureScheme::Ed25519);
        assert_eq!(ed_recovered.address(), ed.address());
        assert_eq!(ed_recovered.seed_bytes(), ed.seed_bytes());

        let pq_json = pq.to_json_bytes();
        let pq_parsed: Vec<u8> = serde_json::from_slice(&pq_json).expect("valid json array");
        assert_eq!(pq_parsed.len(), 32);
        assert_eq!(pq_json, serde_json::to_vec(&pq_parsed).expect("serde_json"));
        let pq_recovered = SigningKey::from_json_bytes(&pq_json).expect("load mldsa44 json");
        assert_eq!(pq_recovered.scheme(), SignatureScheme::MlDsa44);
        assert_eq!(pq_recovered.address(), pq.address());
        assert_eq!(pq_recovered.seed_bytes(), pq.seed_bytes());

        assert!(matches!(
            SigningKey::from_json_bytes(b"[1,2,3]"),
            Err(SigningError::InvalidKeypairLength { actual: 3 })
        ));
        assert!(matches!(
            SigningKey::from_json_bytes(b"[]"),
            Err(SigningError::InvalidKeypairLength { actual: 0 })
        ));
        let mut bad_ed = ed_parsed;
        bad_ed[63] ^= 0x01;
        let bad_ed_json = serde_json::to_vec(&bad_ed).expect("serialize bad ed");
        assert!(matches!(
            SigningKey::from_json_bytes(&bad_ed_json),
            Err(SigningError::InvalidKeypair(_))
        ));

        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("tape-crypto-signing-key-test-{pid}.json"));

        ed.write_keypair_file(&path).expect("write ed25519 file");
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
        let loaded_ed = SigningKey::try_load_json_file(&path).expect("load ed25519 file");
        assert_eq!(loaded_ed.scheme(), SignatureScheme::Ed25519);
        assert_eq!(loaded_ed.address(), ed.address());

        pq.write_keypair_file(&path).expect("overwrite with mldsa44");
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
        let loaded_pq = SigningKey::try_load_json_file(&path).expect("load mldsa44 file");
        assert_eq!(loaded_pq.scheme(), SignatureScheme::MlDsa44);
        assert_eq!(loaded_pq.address(), pq.address());

        let _ = std::fs::remove_file(&path);
    }
}
