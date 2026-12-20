#![allow(unexpected_cfgs)]

#[cfg(not(target_os = "solana"))]
use std::path::Path;

#[cfg(not(target_os = "solana"))]
use sha2::{Digest, Sha256};
#[cfg(not(target_os = "solana"))]
use solana_pubkey::Pubkey as SolanaPubkey;
#[cfg(not(target_os = "solana"))]
use zeroize::{Zeroize, Zeroizing};

#[cfg(not(target_os = "solana"))]
use crate::address::Address;
#[cfg(not(target_os = "solana"))]
use super::consts::{
    KEY_DERIVATION_DOMAIN, ML_DSA_44_PUBKEY_LEN, ML_DSA_44_SCHEME, ML_DSA_44_SEED_LEN,
    TYPED_SIGNER_SEED,
};
#[cfg(not(target_os = "solana"))]
use super::errors::MlDsaError;

#[cfg(not(target_os = "solana"))]
const SYSTEM_PROGRAM_ID: SolanaPubkey = SolanaPubkey::new_from_array([0u8; 32]);

/// Derive the internal ML-DSA-44 key generation seed from a user seed.
#[cfg(not(target_os = "solana"))]
pub fn derive_key_generation_seed(
    seed: &[u8; ML_DSA_44_SEED_LEN],
) -> Zeroizing<[u8; ML_DSA_44_SEED_LEN]> {
    let mut hasher = Sha256::new();
    hasher.update(KEY_DERIVATION_DOMAIN);
    hasher.update(seed);
    let mut digest = hasher.finalize();

    let mut xi = Zeroizing::new([0u8; ML_DSA_44_SEED_LEN]);
    xi.copy_from_slice(&digest);
    digest.zeroize();
    xi
}

/// Find the typed signer address and bump for a signature scheme and public key.
#[cfg(not(target_os = "solana"))]
pub fn find_typed_signer_address(scheme: u8, public_key: &[u8]) -> Option<(Address, u8)> {
    let pk_hash = Sha256::digest(public_key);
    SolanaPubkey::try_find_program_address(
        &[TYPED_SIGNER_SEED, &[scheme], pk_hash.as_slice()],
        &SYSTEM_PROGRAM_ID,
    )
    .map(|(pubkey, bump)| (Address::from(pubkey), bump))
}

/// Derive the typed signer address for a signature scheme, bump, and public key.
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

/// Find the typed signer address and bump for an ML-DSA-44 public key.
#[cfg(not(target_os = "solana"))]
pub fn find_ml_dsa_44_address(public_key: &[u8; ML_DSA_44_PUBKEY_LEN]) -> Option<(Address, u8)> {
    find_typed_signer_address(ML_DSA_44_SCHEME, public_key)
}

/// Derive the typed signer address for an ML-DSA-44 public key and bump.
#[cfg(not(target_os = "solana"))]
pub fn derive_ml_dsa_44_address(
    bump: u8,
    public_key: &[u8; ML_DSA_44_PUBKEY_LEN],
) -> Option<Address> {
    derive_typed_signer_address(ML_DSA_44_SCHEME, bump, public_key)
}

/// Format raw bytes as a compact JSON array of unsigned integers.
#[cfg(not(target_os = "solana"))]
pub(crate) fn encode_json_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len().saturating_mul(4).saturating_add(2));
    out.push(b'[');
    for (index, &byte) in bytes.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        if byte >= 100 {
            out.push(b'0' + byte / 100);
            out.push(b'0' + (byte / 10) % 10);
            out.push(b'0' + byte % 10);
        } else if byte >= 10 {
            out.push(b'0' + byte / 10);
            out.push(b'0' + byte % 10);
        } else {
            out.push(b'0' + byte);
        }
    }
    out.push(b']');
    out
}

/// Write secret keypair bytes atomically with owner-only permissions on Unix.
#[cfg(not(target_os = "solana"))]
pub(crate) fn write_secret_file(path: &Path, bytes: &[u8]) -> Result<(), MlDsaError> {
    let file_name = path.file_name().ok_or_else(|| MlDsaError::FileWrite {
        path: path.display().to_string(),
        message: "path has no file name".to_string(),
    })?;
    let parent = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };

    let mut suffix = [0u8; 8];
    getrandom::getrandom(&mut suffix)
        .map_err(|err| MlDsaError::RandomGeneration(err.to_string()))?;
    let tmp_name = format!(
        ".{}.{}.tmp",
        file_name.to_string_lossy(),
        hex::encode(suffix)
    );
    let tmp_path = parent.join(tmp_name);

    let write_res: Result<(), std::io::Error> = (|| {
        use std::io::Write;

        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);

        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }

        let mut file = opts.open(&tmp_path)?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }

        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);

        std::fs::rename(&tmp_path, path)?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(MlDsaError::FileWrite {
            path: path.display().to_string(),
            message: err.to_string(),
        });
    }

    Ok(())
}
