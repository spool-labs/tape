//! Shared signing key file helpers for tape CLI tools.

use std::path::Path;

use clap::builder::{MapValueParser, PossibleValuesParser, TypedValueParser};
use tape_crypto::{SignatureScheme, SigningError, SigningKey};

/// Parse a CLI `--key-scheme` value (`ed25519` or `ml-dsa-44`, case-insensitive).
pub fn parse_key_scheme(raw: &str) -> Result<SignatureScheme, SigningError> {
    raw.parse()
}

/// Clap value parser for `--key-scheme` (`ed25519` or `ml-dsa-44`).
pub fn key_scheme_value_parser(
) -> MapValueParser<PossibleValuesParser, fn(String) -> SignatureScheme> {
    fn parse(raw: String) -> SignatureScheme {
        parse_key_scheme(&raw).expect("validated by PossibleValuesParser")
    }
    PossibleValuesParser::new(["ed25519", "ml-dsa-44"]).map(parse as fn(String) -> SignatureScheme)
}

/// Load an Ed25519 or ML-DSA-44 signing key from a JSON keypair file.
pub fn load_signing_key(path: &Path) -> Result<SigningKey, SigningError> {
    SigningKey::try_load_json_file(path)
}

/// Load a signing key from `path`, or generate and save a fresh one with
/// `default_scheme` if the file does not exist yet.
pub fn ensure_signing_key(
    path: &Path,
    default_scheme: SignatureScheme,
) -> Result<SigningKey, SigningError> {
    if path.exists() {
        return load_signing_key(path);
    }

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|err| SigningError::FileWrite {
                path: parent.display().to_string(),
                message: err.to_string(),
            })?;
        }
    }

    let key = SigningKey::generate(default_scheme)?;
    key.write_keypair_file(path)?;
    Ok(key)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use clap::Parser;

    use super::*;

    static NEXT_ID: AtomicU64 = AtomicU64::new(0);

    #[derive(Parser)]
    struct SchemeCli {
        #[arg(long, ignore_case = true, value_parser = key_scheme_value_parser())]
        key_scheme: SignatureScheme,
    }

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(label: &str) -> Self {
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "tape-cli-common-keys-{label}-{}-{id}",
                std::process::id()
            ));
            std::fs::create_dir_all(&path).expect("create temp dir");
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn parse_key_scheme_accepts_known_and_rejects_unknown() {
        assert_eq!(parse_key_scheme("ed25519").expect("ed25519"), SignatureScheme::Ed25519);
        assert_eq!(parse_key_scheme("Ed25519").expect("Ed25519"), SignatureScheme::Ed25519);
        assert_eq!(parse_key_scheme("ml-dsa-44").expect("ml-dsa-44"), SignatureScheme::MlDsa44);
        assert_eq!(parse_key_scheme("ML-DSA-44").expect("ML-DSA-44"), SignatureScheme::MlDsa44);
        assert!(parse_key_scheme("rsa").is_err());
    }

    #[test]
    fn key_scheme_value_parser_parses_cli_flags() {
        let ed = SchemeCli::try_parse_from(["test", "--key-scheme", "Ed25519"]).expect("parse ed");
        assert_eq!(ed.key_scheme, SignatureScheme::Ed25519);

        let pq =
            SchemeCli::try_parse_from(["test", "--key-scheme", "ml-dsa-44"]).expect("parse pq");
        assert_eq!(pq.key_scheme, SignatureScheme::MlDsa44);

        assert!(SchemeCli::try_parse_from(["test", "--key-scheme", "rsa"]).is_err());
    }

    #[test]
    fn load_signing_key_supports_ed25519_and_ml_dsa_44() {
        let dir = TempDir::new("load");
        let ed = SigningKey::generate(SignatureScheme::Ed25519).expect("gen ed25519");
        let pq = SigningKey::generate(SignatureScheme::MlDsa44).expect("gen ml-dsa-44");

        let ed_path = dir.0.join("ed.json");
        let pq_path = dir.0.join("pq.json");
        ed.write_keypair_file(&ed_path).expect("write ed25519");
        pq.write_keypair_file(&pq_path).expect("write ml-dsa-44");

        let loaded_ed = load_signing_key(&ed_path).expect("load ed25519");
        let loaded_pq = load_signing_key(&pq_path).expect("load ml-dsa-44");

        assert_eq!(loaded_ed.scheme(), SignatureScheme::Ed25519);
        assert_eq!(loaded_ed.address(), ed.address());
        assert_eq!(loaded_pq.scheme(), SignatureScheme::MlDsa44);
        assert_eq!(loaded_pq.address(), pq.address());
    }

    #[test]
    fn ensure_signing_key_creates_and_reloads_existing() {
        let dir = TempDir::new("ensure");
        let pq_path = dir.0.join("nested").join("vote.json");

        let created = ensure_signing_key(&pq_path, SignatureScheme::MlDsa44).expect("create pq");
        assert_eq!(created.scheme(), SignatureScheme::MlDsa44);

        // Passing a different default scheme still loads the existing key unchanged.
        let reloaded = ensure_signing_key(&pq_path, SignatureScheme::Ed25519).expect("reload pq");
        assert_eq!(reloaded.scheme(), SignatureScheme::MlDsa44);
        assert_eq!(reloaded.address(), created.address());
    }
}
