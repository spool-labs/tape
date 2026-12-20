//! On-disk keypair for a TapeKey (Ed25519 or ML-DSA-44). Users create one
//! with `tape create`, target it with `--tape <path>`, or rely on the `use`'d
//! default in `cli-config.yaml`.
//!
//! Convention: files live at `~/.tape/cassettes/<base58-pubkey>.json` when
//! created without an explicit `--out` path.

use std::path::{Path, PathBuf};

use tape_api::state::Tape;
use tape_crypto::address::Address;
use tape_privacy::keys::read_key::ReadKey;
use tape_sdk::keys::helpers::load_encryption_key;
use tape_sdk::keys::operator::TapeOperator;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::SignatureScheme;

use crate::config;
use crate::error::{Error, Result};

/// Load a cassette keypair from disk.
pub fn load(path: &Path) -> Result<TapeKey> {
    TapeKey::load(path).map_err(|e| Error::Keypair(e.to_string()))
}

/// Load a cassette and set the encryption key of a key file on it, when one is given
pub fn load_with_key(path: &Path, encryption_key: Option<&Path>) -> Result<TapeKey> {
    let mut key = load(path)?;
    if let Some(file) = encryption_key {
        set_encryption_key(&mut key, file)?;
    }

    Ok(key)
}

/// Set the encryption key of a key file on a cassette, in place of the one made from the cassette
pub fn set_encryption_key(key: &mut TapeKey, file: &Path) -> Result<()> {
    let encryption_key = load_encryption_key(file)
        .map_err(|error| Error::Other(format!("encryption key: {error}")))?;
    key.set_encryption_key(encryption_key);

    Ok(())
}

/// Derive the read key of a cassette's tape from its encryption key and live on-chain `tape` state
pub fn derive_read_key(key: &TapeKey, tape: &Tape) -> Result<ReadKey> {
    key.derive_read_key(tape)
        .map_err(|error| Error::Other(format!("read key: {error}")))?
        .ok_or_else(|| Error::Other("this tape key gives no read key".into()))
}

/// Generate a new cassette keypair for the given signature scheme.
pub fn generate(scheme: SignatureScheme) -> Result<TapeKey> {
    TapeKey::generate(scheme).map_err(|e| Error::Keypair(e.to_string()))
}

/// Save a cassette keypair, creating parent directories if needed.
pub fn save(key: &TapeKey, path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|source| Error::Io {
            path: parent.display().to_string(),
            source,
        })?;
    }
    key.save(path).map_err(|source| Error::Io {
        path: path.display().to_string(),
        source,
    })
}

/// Default on-disk path for a freshly created cassette.
pub fn default_path(key: &TapeKey) -> PathBuf {
    saved_path(key.address())
}

/// Find a tape's cassette on this machine: at `chosen`, or saved under the tape's address.
pub fn find(chosen: Option<&Path>, tape: Address) -> Option<TapeKey> {
    let saved = saved_path(tape);
    for path in [chosen, Some(saved.as_path())].into_iter().flatten() {
        let Ok(key) = load(path) else {
            continue;
        };
        if key.address() == tape {
            return Some(key);
        }
    }
    None
}

/// A tape's cassette is saved here when no path is given.
fn saved_path(tape: Address) -> PathBuf {
    config::cassettes_dir().join(format!("{tape}.json"))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tape_core::types::{EpochNumber, TapeNumber};
    use tape_privacy::keys::encryption_key::{EncryptionKey, ENCRYPTION_KEY_BYTES};
    use tape_sdk::keys::helpers::save_encryption_key;

    use super::*;

    const NAME: &[u8] = b"notes/a.txt";

    fn sample_tape() -> Tape {
        Tape {
            id: TapeNumber(1),
            flags: 0,
            rewind_count: 0,
            encryption_index: 0,
            ..Tape::snapshot(EpochNumber(0))
        }
    }

    fn stored_name(key: &TapeKey) -> String {
        derive_read_key(key, &sample_tape())
            .expect("read key")
            .encrypt_name(NAME)
            .expect("encrypt")
    }

    // a key file replaces the encryption key made from the cassette, and no key file leaves it
    #[test]
    fn supplied_key() {
        let root = std::env::temp_dir().join(format!("tape-cassette-key-{}", std::process::id()));
        let path = root.join("cassette.json");
        let key_file = root.join("encryption.json");
        save(&generate(SignatureScheme::Ed25519).expect("generate cassette"), &path)
            .expect("save cassette");
        let supplied = EncryptionKey::new([0x42; ENCRYPTION_KEY_BYTES]);
        save_encryption_key(&supplied, &key_file).expect("save key file");
        let mut expected = load(&path).expect("load cassette");
        expected.set_encryption_key(supplied);

        let derived = load_with_key(&path, None).expect("load with no key file");
        let keyed = load_with_key(&path, Some(&key_file)).expect("load with a key file");

        assert_eq!(stored_name(&derived), stored_name(&load(&path).expect("load cassette")));
        assert_eq!(stored_name(&keyed), stored_name(&expected));
        assert_ne!(stored_name(&keyed), stored_name(&derived));
        fs::remove_dir_all(&root).expect("clean scratch");
    }

    // a key file that holds no encryption key is refused
    #[test]
    fn bad_key_file() {
        let root = std::env::temp_dir().join(format!("tape-cassette-bad-{}", std::process::id()));
        let path = root.join("cassette.json");
        let key_file = root.join("encryption.json");
        save(&generate(SignatureScheme::Ed25519).expect("generate cassette"), &path)
            .expect("save cassette");
        fs::write(&key_file, b"[1, 2, 3]").expect("write a short key");

        let loaded = load_with_key(&path, Some(&key_file));
        let missing = load_with_key(&path, Some(&root.join("none.json")));

        assert!(loaded.is_err());
        assert!(missing.is_err());
        fs::remove_dir_all(&root).expect("clean scratch");
    }

    // the chosen cassette is found for its own tape and for no other
    #[test]
    fn finds_chosen() {
        let root = std::env::temp_dir().join(format!("tape-cassette-{}", std::process::id()));
        let path = root.join("chosen.json");
        let key = generate(SignatureScheme::Ed25519).expect("generate cassette");
        save(&key, &path).expect("save cassette");

        let found = find(Some(&path), key.address()).expect("find chosen cassette");
        let other = find(
            Some(&path),
            generate(SignatureScheme::Ed25519)
                .expect("generate other cassette")
                .address(),
        );

        assert_eq!(found.authority(), key.authority());
        assert!(other.is_none());
        fs::remove_dir_all(&root).expect("clean scratch");
    }

    // generate + save + load roundtrips both Ed25519 and ML-DSA-44 cassettes
    #[test]
    fn roundtrip_both_schemes() {
        let root = std::env::temp_dir().join(format!(
            "tape-cassette-schemes-{}",
            std::process::id()
        ));
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let path = root.join(format!("{scheme}.json"));
            let key = generate(scheme).expect("generate cassette");
            assert_eq!(key.scheme(), scheme);

            save(&key, &path).expect("save cassette");
            let loaded = load(&path).expect("load cassette");

            assert_eq!(loaded.scheme(), scheme);
            assert_eq!(loaded.address(), key.address());
            assert_eq!(loaded.authority(), key.authority());
        }
        fs::remove_dir_all(&root).expect("clean scratch");
    }
}
