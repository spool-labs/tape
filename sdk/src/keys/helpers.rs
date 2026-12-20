//! Shared helper functions for Tapedrive operations.
//!
//! This module provides common utilities used across CLI and other clients:
//! - Keypair loading (Solana, Ed25519, encryption keys)
//! - Hash parsing
//! - Group operations
//! - RPC client creation

use std::fs::OpenOptions;
#[cfg(unix)]
use std::fs::Permissions;
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;

use thiserror::Error;

use tape_api::state::Group;
use tape_rpc_client::RpcClient;
use tape_rpc_solana::{RpcConfig, SolanaRpc};
use tape_core::types::SpoolIndex;
use tape_crypto::Address;
use tape_crypto::ed25519::errors::KeypairFileError;
use tape_crypto::ed25519::Keypair;
use tape_crypto::{Hash, SignatureScheme, SigningError, SigningKey};
use tape_privacy::keys::encryption_key::{EncryptionKey, ENCRYPTION_KEY_BYTES};

/// Only its owner reads or writes an encryption key file
#[cfg(unix)]
const ENCRYPTION_KEY_FILE_MODE: u32 = 0o600;

/// Errors from helper functions.
#[derive(Debug, Error)]
pub enum HelperError {
    #[error(transparent)]
    KeypairFile(#[from] KeypairFileError),

    #[error(transparent)]
    Signing(#[from] SigningError),

    #[error("Failed to read {path}: {message}")]
    FileRead { path: String, message: String },

    #[error("Failed to write {path}: {message}")]
    FileWrite { path: String, message: String },

    #[error("Invalid JSON in {path}: {message}")]
    JsonParse { path: String, message: String },

    #[error("Invalid {name} hex: {message}")]
    InvalidHex { name: String, message: String },

    #[error("{name} must be {expected} bytes (got {actual})")]
    InvalidLength { name: String, expected: usize, actual: usize },

    #[error("Node {0} holds no spool")]
    NodeHoldsNoSpool(Address),

    /// RPC client creation failed.
    #[error("Failed to create RPC client: {0}")]
    RpcClient(String),
}

/// Load a signing key (Ed25519 or ML-DSA-44) from a JSON keypair file.
pub fn load_signing_key(path: &Path) -> Result<SigningKey, HelperError> {
    SigningKey::try_load_json_file(path).map_err(Into::into)
}

/// Load a signing key (Ed25519 or ML-DSA-44) from JSON keypair bytes.
pub fn load_signing_key_bytes(bytes: &[u8]) -> Result<SigningKey, HelperError> {
    SigningKey::from_json_bytes(bytes).map_err(Into::into)
}

/// Load a signing key from `path`, or generate and persist a fresh one for `scheme`
/// if the file does not exist.
pub fn ensure_signing_key(path: &Path, scheme: SignatureScheme) -> Result<SigningKey, HelperError> {
    if path.exists() {
        return load_signing_key(path);
    }

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| HelperError::FileWrite {
                path: parent.display().to_string(),
                message: e.to_string(),
            })?;
        }
    }

    let key = SigningKey::generate(scheme)?;
    key.write_keypair_file(path)?;
    Ok(key)
}

/// Load a Solana keypair from a JSON file.
///
/// The file should contain a JSON array of 64 bytes (secret key).
///
/// # Example
/// ```rust,ignore
/// let keypair = load_solana_keypair(Path::new("~/.config/solana/id.json"))?;
/// println!("Pubkey: {}", keypair.pubkey());
/// ```
pub fn load_solana_keypair(
    path: &Path,
) -> Result<solana_keypair::Keypair, HelperError> {
    let keypair = Keypair::try_load_json_file(path)?;
    keypair.try_to_solana_keypair().map_err(|error| {
        KeypairFileError::InvalidKeypair(error.to_string()).into()
    })
}

/// Load a Tapedrive ed25519 keypair from a Solana-compatible JSON file.
pub fn load_ed25519_keypair(path: &Path) -> Result<Keypair, HelperError> {
    Keypair::try_load_json_file(path).map_err(Into::into)
}

/// Load a Tapedrive ed25519 keypair from Solana-compatible JSON bytes.
pub fn load_ed25519_keypair_bytes(bytes: &[u8]) -> Result<Keypair, HelperError> {
    Keypair::try_from_json_bytes(bytes).map_err(Into::into)
}

/// Load an Ed25519 keypair from `path`, or generate and persist a fresh one
/// if the file does not exist.
///
/// The file format is a JSON array of 64 bytes (Solana-compatible keypair
/// encoding). Parent directories are created if missing. Generated files are
/// written with mode 0600 on Unix.
pub fn ensure_ed25519_keypair(path: &Path) -> Result<Keypair, HelperError> {
    if path.exists() {
        return load_ed25519_keypair(path);
    }

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| HelperError::FileWrite {
                path: parent.display().to_string(),
                message: e.to_string(),
            })?;
        }
    }

    let mut rng = rand::thread_rng();
    let keypair = Keypair::new(&mut rng);
    let bytes: [u8; 64] = keypair.to_keypair_bytes();
    let json = serde_json::to_vec(&bytes.to_vec()).map_err(|e| HelperError::JsonParse {
        path: path.display().to_string(),
        message: e.to_string(),
    })?;

    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    options.mode(ENCRYPTION_KEY_FILE_MODE);
    let mut file = options.open(path).map_err(|e| HelperError::FileWrite {
        path: path.display().to_string(),
        message: e.to_string(),
    })?;
    #[cfg(unix)]
    file.set_permissions(Permissions::from_mode(ENCRYPTION_KEY_FILE_MODE))
        .map_err(|e| HelperError::FileWrite {
            path: path.display().to_string(),
            message: e.to_string(),
        })?;
    file.write_all(&json).map_err(|e| HelperError::FileWrite {
        path: path.display().to_string(),
        message: e.to_string(),
    })?;

    Ok(keypair)
}

/// Load an encryption key from a JSON file.
///
/// The file should contain a JSON array of 32 bytes.
pub fn load_encryption_key(path: &Path) -> Result<EncryptionKey, HelperError> {
    let contents = std::fs::read(path).map_err(|e| HelperError::FileRead {
        path: path.display().to_string(),
        message: e.to_string(),
    })?;

    let bytes: Vec<u8> = serde_json::from_slice(&contents).map_err(|e| HelperError::JsonParse {
        path: path.display().to_string(),
        message: e.to_string(),
    })?;

    let bytes: [u8; ENCRYPTION_KEY_BYTES] =
        bytes.try_into().map_err(|bytes: Vec<u8>| HelperError::InvalidLength {
            name: "encryption key".to_string(),
            expected: ENCRYPTION_KEY_BYTES,
            actual: bytes.len(),
        })?;

    Ok(EncryptionKey::new(bytes))
}

/// Save an encryption key as a JSON array of 32 bytes.
///
/// The file is written with mode 0600 on Unix.
pub fn save_encryption_key(key: &EncryptionKey, path: &Path) -> io::Result<()> {
    let json = serde_json::to_vec(key.as_bytes().as_slice()).map_err(io::Error::other)?;

    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    options.mode(ENCRYPTION_KEY_FILE_MODE);
    let mut file = options.open(path)?;

    // a file that was already there keeps its mode through the open
    #[cfg(unix)]
    file.set_permissions(Permissions::from_mode(ENCRYPTION_KEY_FILE_MODE))?;

    file.write_all(&json)
}


/// Parse a hex-encoded 32-byte hash.
///
/// # Example
/// ```rust,ignore
/// let hash = parse_hash("abcd1234...", "merkle root")?;
/// ```
pub fn parse_hash(hex_str: &str, name: &str) -> Result<Hash, HelperError> {
    let bytes = hex::decode(hex_str).map_err(|e| HelperError::InvalidHex {
        name: name.to_string(),
        message: e.to_string(),
    })?;

    if bytes.len() != 32 {
        return Err(HelperError::InvalidLength {
            name: name.to_string(),
            expected: 32,
            actual: bytes.len(),
        });
    }

    let mut arr = [0u8; 32];
    arr.copy_from_slice(&bytes);
    Ok(Hash::from(arr))
}

/// Parse a hex-encoded byte array of arbitrary length.
///
/// # Example
/// ```rust,ignore
/// let bitmap = parse_hex_bytes("ff00ff00...", "bitmap", 16)?;
/// ```
pub fn parse_hex_bytes(hex_str: &str, name: &str, expected_len: usize) -> Result<Vec<u8>, HelperError> {
    let bytes = hex::decode(hex_str).map_err(|e| HelperError::InvalidHex {
        name: name.to_string(),
        message: e.to_string(),
    })?;

    if bytes.len() != expected_len {
        return Err(HelperError::InvalidLength {
            name: name.to_string(),
            expected: expected_len,
            actual: bytes.len(),
        });
    }

    Ok(bytes)
}


/// Get the spool indices assigned to a node in the current epoch.
///
/// This scans the current epoch's group accounts and returns all spools assigned to it.
///
/// # Example
/// ```rust,ignore
/// let system = client.get_system().await?;
/// let spools = get_node_assigned_spools(&groups, node)?;
/// println!("Node is responsible for {} spools", spools.len());
/// ```
pub fn get_node_assigned_spools(
    groups: &[Group],
    node: Address,
) -> Result<Vec<SpoolIndex>, HelperError> {
    let spools = groups
        .iter()
        .flat_map(|group| {
            group
                .spools
                .iter()
                .enumerate()
                .filter_map(move |(position, spool)| {
                    (spool.node == node).then_some(group.id.spool_at(position))
                })
        })
        .collect::<Vec<_>>();

    if spools.is_empty() {
        return Err(HelperError::NodeHoldsNoSpool(node));
    }

    Ok(spools)
}


/// Create an RPC client from a single endpoint URL.
///
/// # Example
/// ```rust,ignore
/// let client = create_rpc_client("https://api.mainnet-beta.solana.com")?;
/// let system = client.get_system().await?;
/// ```
pub fn create_rpc_client(endpoint: &str) -> Result<RpcClient<SolanaRpc>, HelperError> {
    let config = RpcConfig {
        endpoints: vec![endpoint.to_string()],
        ..Default::default()
    };

    RpcClient::new(config).map_err(|e| HelperError::RpcClient(e.to_string()))
}

/// Create an RPC client from configuration.
///
/// # Example
/// ```rust,ignore
/// let config = RpcConfig {
///     endpoints: vec!["https://api.mainnet-beta.solana.com".into()],
///     ..Default::default()
/// };
/// let client = create_rpc_client_with_config(config)?;
/// ```
pub fn create_rpc_client_with_config(config: RpcConfig) -> Result<RpcClient<SolanaRpc>, HelperError> {
    RpcClient::new(config).map_err(|e| HelperError::RpcClient(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    #[test]
    fn test_parse_hash_valid() {
        let hex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let result = parse_hash(hex, "test");
        assert!(result.is_ok());
    }

    #[test]
    fn test_parse_hash_invalid_hex() {
        let hex = "not_valid_hex";
        let result = parse_hash(hex, "test");
        assert!(matches!(result, Err(HelperError::InvalidHex { .. })));
    }

    #[test]
    fn test_parse_hash_wrong_length() {
        let hex = "0123456789abcdef"; // Only 8 bytes
        let result = parse_hash(hex, "test");
        assert!(matches!(result, Err(HelperError::InvalidLength { .. })));
    }

    #[test]
    fn test_parse_hex_bytes() {
        let hex = "ff00ff00";
        let result = parse_hex_bytes(hex, "test", 4);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), vec![0xff, 0x00, 0xff, 0x00]);
    }

    // a saved encryption key loads back, from a JSON array of 32 bytes only its owner reads
    #[test]
    fn encryption_key_file() {
        let file = NamedTempFile::new().expect("temp file");
        let key = EncryptionKey::new([0x42; ENCRYPTION_KEY_BYTES]);

        save_encryption_key(&key, file.path()).expect("save key");
        let loaded = load_encryption_key(file.path()).expect("load key");
        let stored: Vec<u8> =
            serde_json::from_slice(&std::fs::read(file.path()).expect("read key")).expect("json");

        assert_eq!(loaded.as_bytes(), key.as_bytes());
        assert_eq!(stored, key.as_bytes());
        #[cfg(unix)]
        {
            let mode = std::fs::metadata(file.path()).expect("metadata").permissions().mode();
            assert_eq!(mode & 0o777, ENCRYPTION_KEY_FILE_MODE);
        }
    }

    // an encryption key file of another length is refused
    #[test]
    fn encryption_key_length() {
        let file = NamedTempFile::new().expect("temp file");
        let bytes = vec![0u8; ENCRYPTION_KEY_BYTES + 1];
        std::fs::write(file.path(), serde_json::to_vec(&bytes).expect("json")).expect("write key");

        let result = load_encryption_key(file.path());

        assert!(matches!(result, Err(HelperError::InvalidLength { .. })));
    }

    #[test]
    fn signing_key_ensure_and_load_roundtrip() {
        let dir = tempfile::tempdir().expect("temp dir");
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let path = dir.path().join(scheme.as_str()).join("key.json");
            let created = ensure_signing_key(&path, scheme).expect("ensure signing key");
            assert_eq!(created.scheme(), scheme);

            let loaded = load_signing_key(&path).expect("load signing key");
            assert_eq!(loaded.scheme(), scheme);
            assert_eq!(loaded.address(), created.address());

            let bytes = std::fs::read(&path).expect("read key file");
            let from_bytes = load_signing_key_bytes(&bytes).expect("load signing key bytes");
            assert_eq!(from_bytes.scheme(), scheme);
            assert_eq!(from_bytes.address(), created.address());

            // Calling ensure on an existing file reloads it regardless of scheme argument.
            let other = match scheme {
                SignatureScheme::Ed25519 => SignatureScheme::MlDsa44,
                SignatureScheme::MlDsa44 => SignatureScheme::Ed25519,
            };
            let existing = ensure_signing_key(&path, other).expect("reload existing");
            assert_eq!(existing.scheme(), scheme);
            assert_eq!(existing.address(), created.address());
        }
    }

    #[test]
    fn write_path_errors_report_file_write() {
        let blocker = NamedTempFile::new().expect("temp file");
        let impossible = blocker.path().join("nested").join("key.json");

        let err = ensure_ed25519_keypair(&impossible).expect_err("cannot create dir under file");
        assert!(matches!(err, HelperError::FileWrite { .. }));
        assert!(err.to_string().starts_with("Failed to write "));

        let err = ensure_signing_key(&impossible, SignatureScheme::Ed25519)
            .expect_err("cannot create dir under file");
        assert!(matches!(err, HelperError::FileWrite { .. }));
        assert!(err.to_string().starts_with("Failed to write "));
    }
}
