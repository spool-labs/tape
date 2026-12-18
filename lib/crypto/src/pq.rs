#![allow(unexpected_cfgs)]

//! Post-quantum ML-DSA-44 signers and Solana V2 transaction identifier helpers

#[cfg(not(target_os = "solana"))]
use core::fmt;
#[cfg(not(target_os = "solana"))]
use core::str::FromStr;
#[cfg(not(target_os = "solana"))]
use std::path::Path;

#[cfg(not(target_os = "solana"))]
use ml_dsa::{ExpandedSigningKey, MlDsa44, Signature as MlDsaSignature, VerifyingKey};
#[cfg(not(target_os = "solana"))]
use sha2::{Digest, Sha256};
#[cfg(not(target_os = "solana"))]
use solana_pubkey::Pubkey as SolanaPubkey;
#[cfg(not(target_os = "solana"))]
use solana_signature::Signature as SolanaRuntimeSignature;
#[cfg(not(target_os = "solana"))]
use thiserror::Error;
#[cfg(not(target_os = "solana"))]
use zeroize::{Zeroize, Zeroizing};

#[cfg(not(target_os = "solana"))]
use crate::address::Address;
use crate::tx::Txid;

/// Padding byte filling bytes `32..64` of a V2 transaction index key
pub const INDEX_KEY_PADDING: u8 = 0xff;

/// Domain separation prefix for deriving ML-DSA-44 keygen seed `xi` from a 32-byte seed
pub const KEY_DERIVATION_DOMAIN: &[u8] = b"solana-ml-dsa-44-key-derive-v1";

/// PDA seed prefix for SIMD-0759 typed signer addresses
pub const TYPED_SIGNER_SEED: &[u8] = b"typed-signer";

/// SIMD-0759 scheme byte for Ed25519
pub const ED25519_SCHEME: u8 = 0x00;

/// SIMD-0759 scheme byte for ML-DSA-44 (FIPS 204)
pub const ML_DSA_44_SCHEME: u8 = 0x01;

/// Byte length of an ML-DSA-44 keypair seed
pub const ML_DSA_44_SEED_BYTES: usize = 32;

/// Byte length of an ML-DSA-44 (FIPS 204) public key
pub const ML_DSA_44_PUBLIC_KEY_BYTES: usize = 1312;

/// Byte length of an ML-DSA-44 (FIPS 204) signature
pub const ML_DSA_44_SIGNATURE_BYTES: usize = 2420;

#[cfg(not(target_os = "solana"))]
const SYSTEM_PROGRAM_ID: SolanaPubkey = SolanaPubkey::new_from_array([0u8; 32]);

/// Errors returned by post-quantum key generation, persistence, and signing operations
#[cfg(not(target_os = "solana"))]
#[derive(Debug, Error)]
pub enum PqError {
    /// Operating system entropy source failed
    #[error("random number generation failed: {0}")]
    RandomGeneration(String),

    /// Failed to derive an off-curve SIMD-0759 typed signer PDA
    #[error("failed to derive typed signer address")]
    AddressDerivation,

    /// ML-DSA-44 signing operation failed
    #[error("signing failed: {0}")]
    Signing(String),

    /// Deserialized seed did not have the exact 32-byte length
    #[error("invalid seed length: expected {expected}, got {actual}")]
    InvalidSeedLength { expected: usize, actual: usize },

    /// Failed to parse seed JSON
    #[error("failed to parse keypair JSON: {0}")]
    JsonParse(String),

    /// Failed to serialize seed JSON
    #[error("failed to serialize keypair JSON: {0}")]
    JsonSerialize(String),

    /// Failed to read keypair file from disk
    #[error("failed to read keypair file {path}: {message}")]
    FileRead { path: String, message: String },

    /// Failed to write keypair file to disk
    #[error("failed to write keypair file {path}: {message}")]
    FileWrite { path: String, message: String },
}

/// Derive the FIPS 204 `ML-DSA.KeyGen_internal` seed `xi` from a 32-byte user seed
///
/// Computes `SHA-256("solana-ml-dsa-44-key-derive-v1" || seed)` per SIMD-0759.
#[cfg(not(target_os = "solana"))]
pub fn derive_key_generation_seed(
    seed: &[u8; ML_DSA_44_SEED_BYTES],
) -> Zeroizing<[u8; ML_DSA_44_SEED_BYTES]> {
    let mut hasher = Sha256::new();
    hasher.update(KEY_DERIVATION_DOMAIN);
    hasher.update(seed);
    let mut digest = hasher.finalize();

    let mut xi = Zeroizing::new([0u8; ML_DSA_44_SEED_BYTES]);
    xi.copy_from_slice(&digest);
    digest.zeroize();
    xi
}

/// Find the canonical SIMD-0759 typed signer PDA and bump for `(scheme, public_key)`
#[cfg(not(target_os = "solana"))]
pub fn find_typed_signer_address(scheme: u8, public_key: &[u8]) -> Option<(Address, u8)> {
    let pk_hash = Sha256::digest(public_key);
    SolanaPubkey::try_find_program_address(
        &[TYPED_SIGNER_SEED, &[scheme], pk_hash.as_slice()],
        &SYSTEM_PROGRAM_ID,
    )
    .map(|(pubkey, bump)| (Address::from(pubkey), bump))
}

/// Derive the SIMD-0759 typed signer PDA for `(scheme, bump, public_key)`
#[cfg(not(target_os = "solana"))]
pub fn derive_typed_signer_address(scheme: u8, bump: u8, public_key: &[u8]) -> Option<Address> {
    let pk_hash = Sha256::digest(public_key);
    SolanaPubkey::create_program_address(
        &[TYPED_SIGNER_SEED, &[scheme], pk_hash.as_slice(), &[bump]],
        &SYSTEM_PROGRAM_ID,
    )
    .ok()
    .map(Address::from)
}

/// Verify an ML-DSA-44 (FIPS 204) typed signature bound to `address` and `bump`
///
/// Confirms that `(ML_DSA_44_SCHEME, bump, public_key)` derives `address` and that
/// `signature` verifies `message` with signing context `address.as_ref()`.
#[cfg(not(target_os = "solana"))]
pub fn verify_ml_dsa_44(
    address: &Address,
    bump: u8,
    public_key: &[u8; ML_DSA_44_PUBLIC_KEY_BYTES],
    message: &[u8],
    signature: &[u8; ML_DSA_44_SIGNATURE_BYTES],
) -> bool {
    if derive_typed_signer_address(ML_DSA_44_SCHEME, bump, public_key) != Some(*address) {
        return false;
    }

    let Some(sig) = MlDsaSignature::<MlDsa44>::decode(&(*signature).into()) else {
        return false;
    };

    let vk = VerifyingKey::<MlDsa44>::decode(&(*public_key).into());
    vk.verify_with_context(message, address.as_ref(), &sig)
}

/// Seed-backed ML-DSA-44 (FIPS 204) keypair with its SIMD-0759 typed signer PDA
#[cfg(not(target_os = "solana"))]
pub struct MlDsa44Keypair {
    seed: Zeroizing<[u8; ML_DSA_44_SEED_BYTES]>,
    signing_key: ExpandedSigningKey<MlDsa44>,
    public_key: [u8; ML_DSA_44_PUBLIC_KEY_BYTES],
    address: Address,
    bump: u8,
}

#[cfg(not(target_os = "solana"))]
impl fmt::Debug for MlDsa44Keypair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MlDsa44Keypair")
            .field("address", &self.address)
            .field("bump", &self.bump)
            .finish_non_exhaustive()
    }
}

#[cfg(not(target_os = "solana"))]
impl MlDsa44Keypair {
    /// Generate a new random ML-DSA-44 keypair using OS entropy
    pub fn new() -> Result<Self, PqError> {
        let mut seed = Zeroizing::new([0u8; ML_DSA_44_SEED_BYTES]);
        getrandom::getrandom(seed.as_mut())
            .map_err(|err| PqError::RandomGeneration(err.to_string()))?;
        Self::from_seed(&seed)
    }

    /// Deterministically derive an ML-DSA-44 keypair and typed signer PDA from a 32-byte seed
    pub fn from_seed(seed: &[u8; ML_DSA_44_SEED_BYTES]) -> Result<Self, PqError> {
        let xi = derive_key_generation_seed(seed);
        let signing_key = ExpandedSigningKey::<MlDsa44>::from_seed(&(*xi).into());
        let public_key: [u8; ML_DSA_44_PUBLIC_KEY_BYTES] = signing_key.verifying_key().encode().into();
        let (address, bump) = find_typed_signer_address(ML_DSA_44_SCHEME, &public_key)
            .ok_or(PqError::AddressDerivation)?;

        Ok(Self {
            seed: Zeroizing::new(*seed),
            signing_key,
            public_key,
            address,
            bump,
        })
    }

    /// Borrow the 32-byte seed backing this keypair
    pub fn seed(&self) -> &[u8; ML_DSA_44_SEED_BYTES] {
        &self.seed
    }

    /// Borrow the 1,312-byte FIPS 204 ML-DSA-44 public key
    pub fn public_key(&self) -> &[u8; ML_DSA_44_PUBLIC_KEY_BYTES] {
        &self.public_key
    }

    /// Return the derived off-curve SIMD-0759 typed signer address
    pub fn address(&self) -> Address {
        self.address
    }

    /// Return the PDA bump seed for this keypair's typed signer address
    pub fn bump(&self) -> u8 {
        self.bump
    }

    /// Sign `message` with randomized FIPS 204 ML-DSA-44 using `self.address` as context
    pub fn try_sign(&self, message: &[u8]) -> Result<[u8; ML_DSA_44_SIGNATURE_BYTES], PqError> {
        let mut randomness = Zeroizing::new([0u8; 32]);
        getrandom::getrandom(randomness.as_mut())
            .map_err(|err| PqError::RandomGeneration(err.to_string()))?;

        let context = self.address.as_ref();
        let signature = self
            .signing_key
            .sign_internal(
                &[&[0u8, context.len() as u8], context, message],
                &(*randomness).into(),
            )
            .encode()
            .into();
        Ok(signature)
    }

    /// Serialize the 32-byte seed as a JSON array of 32 bytes
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, PqError> {
        serde_json::to_vec(self.seed.as_slice())
            .map_err(|err| PqError::JsonSerialize(err.to_string()))
    }

    /// Parse a keypair from a JSON array of 32 seed bytes
    pub fn from_json_bytes(json: &[u8]) -> Result<Self, PqError> {
        let mut raw: Vec<u8> =
            serde_json::from_slice(json).map_err(|err| PqError::JsonParse(err.to_string()))?;
        if raw.len() != ML_DSA_44_SEED_BYTES {
            let actual = raw.len();
            raw.zeroize();
            return Err(PqError::InvalidSeedLength {
                expected: ML_DSA_44_SEED_BYTES,
                actual,
            });
        }

        let mut seed = Zeroizing::new([0u8; ML_DSA_44_SEED_BYTES]);
        seed.copy_from_slice(&raw);
        raw.zeroize();
        Self::from_seed(&seed)
    }

    /// Write the 32-byte seed JSON to `path` (mode `0o600` on Unix)
    pub fn write_keypair_file(&self, path: impl AsRef<Path>) -> Result<(), PqError> {
        let path = path.as_ref();
        let bytes = Zeroizing::new(self.to_json_bytes()?);

        #[cfg(unix)]
        {
            use std::io::Write;
            use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(path)
                .map_err(|err| PqError::FileWrite {
                    path: path.display().to_string(),
                    message: err.to_string(),
                })?;

            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .map_err(|err| PqError::FileWrite {
                    path: path.display().to_string(),
                    message: err.to_string(),
                })?;

            file.write_all(&bytes).map_err(|err| PqError::FileWrite {
                path: path.display().to_string(),
                message: err.to_string(),
            })?;
        }

        #[cfg(not(unix))]
        {
            std::fs::write(path, &bytes).map_err(|err| PqError::FileWrite {
                path: path.display().to_string(),
                message: err.to_string(),
            })?;
        }

        Ok(())
    }

    /// Read a keypair from a 32-byte seed JSON file at `path`
    pub fn read_keypair_file(path: impl AsRef<Path>) -> Result<Self, PqError> {
        let path = path.as_ref();
        let contents = Zeroizing::new(std::fs::read(path).map_err(|err| PqError::FileRead {
            path: path.display().to_string(),
            message: err.to_string(),
        })?);
        Self::from_json_bytes(&contents)
    }
}

/// Cryptographic signature output tagged with its SIMD-0759 scheme data
#[cfg(not(target_os = "solana"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypedSignatureData {
    /// 64-byte Ed25519 signature (`scheme = 0x00`)
    Ed25519([u8; 64]),
    /// ML-DSA-44 signature with PDA bump and 1,312-byte public key (`scheme = 0x01`)
    MlDsa44 {
        bump: u8,
        public_key: Box<[u8; ML_DSA_44_PUBLIC_KEY_BYTES]>,
        signature: Box<[u8; ML_DSA_44_SIGNATURE_BYTES]>,
    },
}

/// Scheme-aware signer trait for SIMD-0759 typed transactions
#[cfg(not(target_os = "solana"))]
pub trait TypedSigner: Send + Sync {
    /// On-chain account address authorized by this signer
    fn address(&self) -> Address;

    /// SIMD-0759 signature scheme tag (`0x00` Ed25519, `0x01` ML-DSA-44)
    fn scheme(&self) -> u8;

    /// Produce a typed signature over `message`
    fn sign_typed(&self, message: &[u8]) -> Result<TypedSignatureData, PqError>;
}

#[cfg(not(target_os = "solana"))]
impl<T: crate::signer::Signer + ?Sized> TypedSigner for T {
    fn address(&self) -> Address {
        crate::signer::Signer::address(self)
    }

    fn scheme(&self) -> u8 {
        ED25519_SCHEME
    }

    fn sign_typed(&self, message: &[u8]) -> Result<TypedSignatureData, PqError> {
        Ok(TypedSignatureData::Ed25519(
            crate::signer::Signer::sign(self, message).to_bytes(),
        ))
    }
}

#[cfg(not(target_os = "solana"))]
impl TypedSigner for MlDsa44Keypair {
    fn address(&self) -> Address {
        self.address
    }

    fn scheme(&self) -> u8 {
        ML_DSA_44_SCHEME
    }

    fn sign_typed(&self, message: &[u8]) -> Result<TypedSignatureData, PqError> {
        let signature = self.try_sign(message)?;
        Ok(TypedSignatureData::MlDsa44 {
            bump: self.bump,
            public_key: Box::new(self.public_key),
            signature: Box::new(signature),
        })
    }
}

impl Txid {
    /// Padding byte used in the upper 32 bytes of a V2 transaction index key
    pub const INDEX_KEY_PADDING: u8 = INDEX_KEY_PADDING;

    /// Pack a 32-byte V2 transaction message hash into a 64-byte index key
    pub const fn from_v2_hash(hash: [u8; 32]) -> Self {
        let mut bytes = [INDEX_KEY_PADDING; Self::LEN];
        let mut index = 0;
        while index < 32 {
            bytes[index] = hash[index];
            index += 1;
        }
        Self::new(bytes)
    }

    /// Extract the 32-byte V2 hash if bytes `32..64` are all `INDEX_KEY_PADDING`
    pub const fn v2_hash(&self) -> Option<[u8; 32]> {
        let raw = self.as_bytes();
        let mut index = 32;
        while index < Self::LEN {
            if raw[index] != INDEX_KEY_PADDING {
                return None;
            }
            index += 1;
        }

        let mut hash = [0u8; 32];
        let mut copy_index = 0;
        while copy_index < 32 {
            hash[copy_index] = raw[copy_index];
            copy_index += 1;
        }
        Some(hash)
    }

    /// Encode a 32-byte V2 transaction hash as 64 lowercase hex characters
    pub fn to_hex(hash: &[u8; 32]) -> String {
        hex::encode(hash)
    }

    /// Decode a 64-character hex string (case-insensitive) into a 32-byte V2 hash
    pub fn from_hex(encoded: &str) -> Option<[u8; 32]> {
        if encoded.len() != Self::LEN {
            return None;
        }
        let mut hash = [0u8; 32];
        hex::decode_to_slice(encoded, &mut hash).ok()?;
        Some(hash)
    }

    /// Parse either a 64-character hex V2 transaction hash or a base58 Ed25519 signature
    #[cfg(not(target_os = "solana"))]
    pub fn parse_str(input: &str) -> Option<Self> {
        if let Some(hash) = Self::from_hex(input) {
            return Some(Self::from_v2_hash(hash));
        }
        SolanaRuntimeSignature::from_str(input).ok().map(Self::from)
    }
}

#[cfg(all(test, not(target_os = "solana")))]
mod tests {
    use solana_keypair::Keypair as SolanaKeypair;
    use solana_signer::Signer as SolanaSigner;

    use crate::tx::Txid;

    use super::INDEX_KEY_PADDING;

    // V2 hashes pack with 0xff padding and extract back losslessly
    #[test]
    fn v2_index_key() {
        let hash = [0xab; 32];

        let txid = Txid::from_v2_hash(hash);

        assert_eq!(&txid.as_bytes()[..32], &hash);
        assert_eq!(&txid.as_bytes()[32..], &[INDEX_KEY_PADDING; 32]);
        assert_eq!(txid.v2_hash(), Some(hash));
    }

    // Non-padded bytes are not treated as V2 hashes
    #[test]
    fn partial_padding() {
        let mut bytes = [INDEX_KEY_PADDING; 64];
        bytes[63] = 0xfe;

        let txid = Txid::new(bytes);

        assert_eq!(txid.v2_hash(), None);
    }

    // Hex encoding and decoding round-trip lowercase and uppercase strings
    #[test]
    fn hex_roundtrip() {
        let mut hash = [0u8; 32];
        for (index, byte) in hash.iter_mut().enumerate() {
            *byte = index as u8 * 7 + 3;
        }

        let lower = Txid::to_hex(&hash);
        let upper = lower.to_uppercase();

        assert_eq!(lower.len(), 64);
        assert_eq!(Txid::from_hex(&lower), Some(hash));
        assert_eq!(Txid::from_hex(&upper), Some(hash));
    }

    // Malformed hex lengths and characters are rejected
    #[test]
    fn invalid_hex() {
        let short = "aa".repeat(31);
        let long = "aa".repeat(33);
        let bad_char = format!("{}g", "a".repeat(63));
        let non_ascii = format!("{}é", "a".repeat(62));

        assert_eq!(Txid::from_hex(""), None);
        assert_eq!(Txid::from_hex(&short), None);
        assert_eq!(Txid::from_hex(&long), None);
        assert_eq!(Txid::from_hex(&bad_char), None);
        assert_eq!(Txid::from_hex(&non_ascii), None);
    }

    // V2 Txid displays as 64 lowercase hex chars and parses back via parse_str
    #[test]
    fn v2_display() {
        let hash = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54,
            0x32, 0x10, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb,
            0xcc, 0xdd, 0xee, 0xff,
        ];
        let txid = Txid::from_v2_hash(hash);

        let rendered = txid.to_string();

        assert_eq!(rendered, Txid::to_hex(&hash));
        assert_eq!(Txid::parse_str(&rendered), Some(txid));
        assert_eq!(Txid::parse_str(&rendered.to_uppercase()), Some(txid));
    }

    // Ed25519 signatures keep base58 Display formatting and parse back via parse_str
    #[test]
    fn ed25519_display() {
        let keypair = SolanaKeypair::new();
        let signature = keypair.sign_message(b"ed25519 display check");
        let txid = Txid::from(signature);

        let rendered = txid.to_string();

        assert_eq!(txid.v2_hash(), None);
        assert_eq!(rendered, signature.to_string());
        assert_eq!(Txid::parse_str(&rendered), Some(txid));
        assert_eq!(Txid::parse_str("not-a-valid-txid"), None);
    }

    // SIMD-0759 ML-DSA-44 golden vector matching blueshift-gg/solana-sdk@68650ae
    #[test]
    fn ml_dsa_44_golden_vector() {
        use sha2::{Digest, Sha256};

        use super::{
            derive_key_generation_seed, derive_typed_signer_address, find_typed_signer_address,
            MlDsa44Keypair, ML_DSA_44_SCHEME,
        };

        let seed: [u8; 32] = core::array::from_fn(|i| i as u8);

        let xi = derive_key_generation_seed(&seed);
        assert_eq!(
            hex::encode(*xi),
            "47d2ad5170ff3f2347201aafaf3f0897a63a2732f30c950f515a9c5f60b128b2"
        );

        let keypair = MlDsa44Keypair::from_seed(&seed).expect("derive golden keypair");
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
    }

    // ML-DSA-44 sign/verify accepts valid signatures and rejects tampered inputs
    #[test]
    fn ml_dsa_44_sign_and_verify() {
        use super::{verify_ml_dsa_44, MlDsa44Keypair};
        use crate::address::Address;

        let keypair = MlDsa44Keypair::new().expect("generate keypair");
        let other = MlDsa44Keypair::new().expect("generate other keypair");
        let message = b"solana v2 post-quantum transaction body";

        let signature = keypair.try_sign(message).expect("sign message");

        assert!(verify_ml_dsa_44(
            &keypair.address(),
            keypair.bump(),
            keypair.public_key(),
            message,
            &signature,
        ));

        // Tampered message
        assert!(!verify_ml_dsa_44(
            &keypair.address(),
            keypair.bump(),
            keypair.public_key(),
            b"solana v2 post-quantum transaction bodY",
            &signature,
        ));

        // Tampered signature
        let mut bad_sig = signature;
        bad_sig[0] ^= 0x01;
        assert!(!verify_ml_dsa_44(
            &keypair.address(),
            keypair.bump(),
            keypair.public_key(),
            message,
            &bad_sig,
        ));

        // Wrong address
        let wrong_address = Address::new_unique();
        assert!(!verify_ml_dsa_44(
            &wrong_address,
            keypair.bump(),
            keypair.public_key(),
            message,
            &signature,
        ));

        // Wrong bump
        let wrong_bump = keypair.bump().wrapping_sub(1);
        assert!(!verify_ml_dsa_44(
            &keypair.address(),
            wrong_bump,
            keypair.public_key(),
            message,
            &signature,
        ));

        // Substituted public key
        assert!(!verify_ml_dsa_44(
            &keypair.address(),
            keypair.bump(),
            other.public_key(),
            message,
            &signature,
        ));
    }

    // Seed JSON persistence round-trips in memory and on disk with 0o600 permissions
    #[test]
    fn ml_dsa_44_json_persistence() {
        use super::{MlDsa44Keypair, PqError};

        let seed: [u8; 32] = core::array::from_fn(|i| (i as u8).wrapping_mul(3).wrapping_add(1));
        let keypair = MlDsa44Keypair::from_seed(&seed).expect("derive keypair");

        let json = keypair.to_json_bytes().expect("serialize seed json");
        let recovered = MlDsa44Keypair::from_json_bytes(&json).expect("parse seed json");

        assert_eq!(recovered.seed(), keypair.seed());
        assert_eq!(recovered.public_key(), keypair.public_key());
        assert_eq!(recovered.address(), keypair.address());
        assert_eq!(recovered.bump(), keypair.bump());

        // Reject wrong seed lengths and malformed JSON
        assert!(matches!(
            MlDsa44Keypair::from_json_bytes(b"[1, 2, 3]"),
            Err(PqError::InvalidSeedLength {
                expected: 32,
                actual: 3
            })
        ));
        assert!(matches!(
            MlDsa44Keypair::from_json_bytes(b"not json"),
            Err(PqError::JsonParse(_))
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

        let from_file = MlDsa44Keypair::read_keypair_file(&path).expect("read keypair file");
        let _ = std::fs::remove_file(&path);

        assert_eq!(from_file.seed(), keypair.seed());
        assert_eq!(from_file.address(), keypair.address());
        assert_eq!(from_file.bump(), keypair.bump());
    }

    // TypedSigner works uniformly for both Ed25519 Signer impls and MlDsa44Keypair
    #[test]
    fn typed_signer_ed25519_and_ml_dsa_44() {
        use super::{
            verify_ml_dsa_44, MlDsa44Keypair, TypedSignatureData, TypedSigner, ED25519_SCHEME,
            ML_DSA_44_SCHEME,
        };
        use crate::ed25519::{Keypair, Signature};

        let mut rng = rand::thread_rng();
        let ed_keypair = Keypair::new(&mut rng);
        let pq_keypair = MlDsa44Keypair::new().expect("generate pq keypair");
        let message = b"typed signer message";

        let signers: [&dyn TypedSigner; 2] = [&ed_keypair, &pq_keypair];

        assert_eq!(signers[0].scheme(), ED25519_SCHEME);
        assert_eq!(signers[0].address(), ed_keypair.address());
        match signers[0].sign_typed(message).expect("ed25519 sign") {
            TypedSignatureData::Ed25519(raw) => {
                let sig = Signature::from_bytes(raw).expect("valid ed25519 sig");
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
                assert!(verify_ml_dsa_44(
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
}
