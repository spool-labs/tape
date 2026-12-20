//! The CLI's reader key: a signing key (Ed25519 or ML-DSA-44) presented to
//! nodes over mTLS when reading shared private tracks, and the identity tape
//! owners grant on-chain shares to.
//!
//! Convention: the file lives at `~/.tape/reader.json`, beside the cassettes.
//! The first command that needs it creates it, and it is kept from then on.

use std::path::{Path, PathBuf};

use tape_cli_common::{ensure_signing_key, load_signing_key};
use tape_sdk::{SignatureScheme, SigningKey};

use crate::config;
use crate::error::{Error, Result};

const READER_KEY_FILE: &str = "reader.json";

/// Default on-disk path of the reader key.
pub fn default_path() -> PathBuf {
    config::base_dir().join(READER_KEY_FILE)
}

/// Load the reader key from its default path, creating one with `default_scheme` when missing.
pub fn load_with_default_scheme(default_scheme: SignatureScheme) -> Result<SigningKey> {
    load_or_create(&default_path(), default_scheme)
}

/// Load the reader key at `path`, creating one with `default_scheme` when missing.
pub(crate) fn load_or_create(path: &Path, default_scheme: SignatureScheme) -> Result<SigningKey> {
    ensure_signing_key(path, default_scheme).map_err(|error| Error::Keypair(error.to_string()))
}

/// Load an existing reader key at `path` without creating a new one if missing.
pub(crate) fn load_existing_at(path: &Path) -> Result<SigningKey> {
    if !path.exists() {
        return Err(Error::Other(format!(
            "no reader key found at {}; nothing to close",
            path.display()
        )));
    }
    load_signing_key(path).map_err(|error| Error::Keypair(error.to_string()))
}

#[cfg(test)]
mod tests {
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    use crate::cassette;

    use super::*;

    #[cfg(unix)]
    const READER_KEY_FILE_MODE: u32 = 0o600;

    fn scratch(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("tape-reader-{name}-{}", std::process::id()))
    }

    // a missing key file is created with the requested scheme, along with its parent directory
    #[test]
    fn creates_missing_both_schemes() {
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let root = scratch(&format!("missing-{scheme}"));
            let path = root.join("home").join(READER_KEY_FILE);

            let key = load_or_create(&path, scheme).expect("create reader key");

            let saved = load_signing_key(&path).expect("load saved key");
            assert_eq!(key.scheme(), scheme);
            assert_eq!(saved.scheme(), scheme);
            assert_eq!(saved.address(), key.address());
            #[cfg(unix)]
            {
                let mode = fs::metadata(&path).expect("metadata").permissions().mode();
                assert_eq!(mode & 0o777, READER_KEY_FILE_MODE);
            }
            fs::remove_dir_all(&root).expect("clean scratch");
        }
    }

    // a key file in a cassette's format is loaded as the reader key
    #[test]
    fn loads_present() {
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let root = scratch(&format!("present-{scheme}"));
            let path = root.join(READER_KEY_FILE);
            let present = cassette::generate(scheme).expect("generate cassette");
            cassette::save(&present, &path).expect("save key file");

            let fallback = match scheme {
                SignatureScheme::Ed25519 => SignatureScheme::MlDsa44,
                SignatureScheme::MlDsa44 => SignatureScheme::Ed25519,
            };
            let key = load_or_create(&path, fallback).expect("load reader key");

            assert_eq!(key.scheme(), scheme);
            assert_eq!(key.address(), present.authority());
            fs::remove_dir_all(&root).expect("clean scratch");
        }
    }

    // a second load preserves the existing key and its scheme byte for byte
    #[test]
    fn keeps_existing() {
        let root = scratch("existing");
        let path = root.join(READER_KEY_FILE);
        let first = load_or_create(&path, SignatureScheme::MlDsa44).expect("create reader key");
        let written = fs::read(&path).expect("read key file");

        let second = load_or_create(&path, SignatureScheme::Ed25519).expect("load reader key");

        assert_eq!(second.scheme(), SignatureScheme::MlDsa44);
        assert_eq!(second.address(), first.address());
        assert_eq!(fs::read(&path).expect("read key file"), written);
        fs::remove_dir_all(&root).expect("clean scratch");
    }

    // a key file that doesn't parse is refused and left as it is
    #[test]
    fn keeps_unreadable() {
        let root = scratch("unreadable");
        let path = root.join(READER_KEY_FILE);
        fs::create_dir_all(&root).expect("create scratch");
        fs::write(&path, b"junk").expect("write junk");

        let loaded = load_or_create(&path, SignatureScheme::Ed25519);

        assert!(loaded.is_err());
        assert_eq!(fs::read(&path).expect("read key file"), b"junk");
        fs::remove_dir_all(&root).expect("clean scratch");
    }
}
