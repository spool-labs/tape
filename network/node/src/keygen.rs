use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use clap::Args;
use rand::{RngCore, SeedableRng, rngs::OsRng};
use rand_chacha::ChaCha20Rng;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_crypto::address::Address;
use tape_crypto::ed25519::{Keypair as Ed25519Keypair, SecretKey as Ed25519SecretKey};
use tape_crypto::{SignatureScheme, SigningError, SigningKey};

#[derive(Debug, Args)]
pub struct KeygenArgs {
    /// Directory to write key files and node.yaml into.
    #[arg(long)]
    pub out: PathBuf,

    /// Node name written into node.yaml.
    #[arg(long, default_value = "tape-node")]
    pub name: String,

    /// Hex-encoded seed for deterministic generation.
    #[arg(long)]
    pub seed: Option<String>,

    /// Signature scheme for identity and vote keys (ed25519 or ml-dsa-44).
    #[arg(long, default_value_t = SignatureScheme::Ed25519)]
    pub key_scheme: SignatureScheme,
}

/// Addresses of the keys written by a keygen run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyBundle {
    pub identity: Address,
    pub vote: Address,
    pub tls: NetworkTlsPubkey,
    pub scheme: SignatureScheme,
}

#[derive(Debug, thiserror::Error)]
pub enum KeygenError {
    #[error("invalid seed: {0}")]
    InvalidSeed(String),

    #[error("node name must not be empty")]
    EmptyName,

    #[error("node name exceeds maximum length (got {0})")]
    NameTooLong(usize),

    #[error("failed to write {path}: {source}")]
    Write { path: String, source: io::Error },

    #[error("failed to create directory {path}: {source}")]
    CreateDir { path: String, source: io::Error },

    #[error("signing key error: {0}")]
    Signing(#[from] SigningError),
}

/// Generate a per-node key bundle (`identity.json`, `vote.json`, `tls.json`)
/// using Ed25519 and write a starter `node.yaml` into `out`.
pub fn generate_bundle(
    out: &Path,
    name: &str,
    seed: Option<&str>,
) -> Result<KeyBundle, KeygenError> {
    generate_bundle_with_scheme(out, name, seed, SignatureScheme::Ed25519)
}

/// Generate a per-node key bundle using `scheme` for `identity.json` and
/// `vote.json`, Ed25519 for `tls.json`, and write a starter `node.yaml` into `out`.
pub fn generate_bundle_with_scheme(
    out: &Path,
    name: &str,
    seed: Option<&str>,
    scheme: SignatureScheme,
) -> Result<KeyBundle, KeygenError> {
    validate_name(name)?;

    fs::create_dir_all(out).map_err(|source| KeygenError::CreateDir {
        path: out.display().to_string(),
        source,
    })?;

    let (identity, vote, tls) = match seed {
        Some(hex_seed) => {
            let mut rng = seeded_rng(hex_seed)?;
            let mut identity_seed = [0u8; 32];
            let mut vote_seed = [0u8; 32];
            let mut tls_seed = [0u8; 32];
            rng.fill_bytes(&mut identity_seed);
            rng.fill_bytes(&mut vote_seed);
            rng.fill_bytes(&mut tls_seed);

            let identity = SigningKey::from_seed(scheme, identity_seed)?;
            let vote = SigningKey::from_seed(scheme, vote_seed)?;
            let tls = Ed25519Keypair::from_secret(Ed25519SecretKey::from_bytes(tls_seed));
            (identity, vote, tls)
        }
        None => {
            let identity = SigningKey::generate(scheme)?;
            let vote = SigningKey::generate(scheme)?;
            let tls = Ed25519Keypair::new(&mut OsRng);
            (identity, vote, tls)
        }
    };

    let identity_path = out.join("identity.json");
    let vote_path = out.join("vote.json");
    let tls_path = out.join("tls.json");
    let yaml_path = out.join("node.yaml");

    identity.write_keypair_file(&identity_path)?;
    vote.write_keypair_file(&vote_path)?;
    // TLS certificates always use Ed25519.
    let tls_pubkey = NetworkTlsPubkey::new(tls.pubkey().to_bytes());
    SigningKey::Ed25519(tls).write_keypair_file(&tls_path)?;
    write_node_yaml(&yaml_path, name, &identity_path, &vote_path, &tls_path)?;

    Ok(KeyBundle {
        identity: identity.address(),
        vote: vote.address(),
        tls: tls_pubkey,
        scheme,
    })
}

pub fn run(args: KeygenArgs) -> Result<(), KeygenError> {
    let bundle = generate_bundle_with_scheme(
        &args.out,
        &args.name,
        args.seed.as_deref(),
        args.key_scheme,
    )?;
    println!(
        "wrote keys ({}) and node.yaml to {}\n  identity: {}\n  vote: {}\n  tls: {}",
        bundle.scheme,
        args.out.display(),
        bundle.identity,
        bundle.vote,
        bundle.tls,
    );
    Ok(())
}

fn validate_name(name: &str) -> Result<(), KeygenError> {
    if name.trim().is_empty() {
        return Err(KeygenError::EmptyName);
    }
    let len = name.len();
    if len > 32 {
        return Err(KeygenError::NameTooLong(len));
    }
    Ok(())
}

fn seeded_rng(hex_seed: &str) -> Result<ChaCha20Rng, KeygenError> {
    let bytes = hex::decode(hex_seed.trim_start_matches("0x"))
        .map_err(|error| KeygenError::InvalidSeed(error.to_string()))?;
    if bytes.len() != 32 {
        return Err(KeygenError::InvalidSeed(format!(
            "expected 32 bytes, got {}",
            bytes.len()
        )));
    }
    let mut seed = [0u8; 32];
    seed.copy_from_slice(&bytes);
    Ok(ChaCha20Rng::from_seed(seed))
}

fn write_node_yaml(
    path: &Path,
    name: &str,
    identity: &Path,
    vote: &Path,
    tls: &Path,
) -> Result<(), KeygenError> {
    let contents = format!(
        "node:\n  name: \"{name}\"\n  node_keypair: \"{identity}\"\n  vote_keypair: \"{vote}\"\n  commission: 0\nsolana:\n  rpc:\n    - \"http://127.0.0.1:8899\"\nhttps:\n  identity_keypair: \"{tls}\"\n",
        name = name,
        identity = identity.display(),
        vote = vote.display(),
        tls = tls.display(),
    );
    fs::write(path, contents.as_bytes()).map_err(|source| KeygenError::Write {
        path: path.display().to_string(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use tempfile::TempDir;

    use super::*;
    use crate::config::node::NodeConfig;

    #[derive(Debug, Parser)]
    struct TestKeygenCli {
        #[command(flatten)]
        args: KeygenArgs,
    }

    #[test]
    fn generates_files() {
        let dir = TempDir::new().unwrap();
        let bundle = generate_bundle(dir.path(), "test-node", None).unwrap();

        assert_eq!(bundle.scheme, SignatureScheme::Ed25519);
        assert!(dir.path().join("identity.json").exists());
        assert!(dir.path().join("vote.json").exists());
        assert!(dir.path().join("tls.json").exists());
        assert!(dir.path().join("node.yaml").exists());
    }

    // Generated YAML parses cleanly as NodeConfig.
    #[test]
    fn generated_node_yaml() {
        let dir = TempDir::new().unwrap();
        generate_bundle(dir.path(), "test-node", None).unwrap();

        let config = NodeConfig::from_yaml_file(dir.path().join("node.yaml")).unwrap();
        assert_eq!(config.node.name, "test-node");
    }

    // Both Ed25519 and ML-DSA-44 bundles load back cleanly, and TLS stays Ed25519.
    #[test]
    fn roundtrip_both_schemes_and_ed25519_tls() {
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let dir = TempDir::new().unwrap();
            let bundle = generate_bundle_with_scheme(dir.path(), "test-node", None, scheme).unwrap();
            assert_eq!(bundle.scheme, scheme);

            let config = NodeConfig::from_yaml_file(dir.path().join("node.yaml")).unwrap();
            let identity = config.load_node_keypair().unwrap();
            let vote = config.load_vote_keypair().unwrap();
            let tls = config.load_or_generate_tls_keypair().unwrap();

            assert_eq!(identity.scheme(), scheme);
            assert_eq!(vote.scheme(), scheme);
            assert_eq!(identity.address(), bundle.identity);
            assert_eq!(vote.address(), bundle.vote);
            assert_eq!(NetworkTlsPubkey::new(tls.pubkey().to_bytes()), bundle.tls);

            let tls_loaded = SigningKey::try_load_json_file(dir.path().join("tls.json")).unwrap();
            assert_eq!(tls_loaded.scheme(), SignatureScheme::Ed25519);
        }
    }

    #[test]
    fn deterministic_with_seed() {
        let seed = "0x".to_string() + &"ab".repeat(32);

        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let a = TempDir::new().unwrap();
            let b = TempDir::new().unwrap();

            let bundle_a = generate_bundle_with_scheme(a.path(), "node", Some(&seed), scheme).unwrap();
            let bundle_b = generate_bundle_with_scheme(b.path(), "node", Some(&seed), scheme).unwrap();
            assert_eq!(bundle_a, bundle_b);

            let read = |p: &Path| std::fs::read(p).unwrap();
            assert_eq!(
                read(&a.path().join("identity.json")),
                read(&b.path().join("identity.json"))
            );
            assert_eq!(
                read(&a.path().join("vote.json")),
                read(&b.path().join("vote.json"))
            );
            assert_eq!(
                read(&a.path().join("tls.json")),
                read(&b.path().join("tls.json"))
            );
        }

        // Same seed under different schemes keeps the Ed25519 TLS key identical
        // while producing scheme-specific identity and vote keys.
        let ed_dir = TempDir::new().unwrap();
        let pq_dir = TempDir::new().unwrap();
        let ed = generate_bundle_with_scheme(
            ed_dir.path(),
            "node",
            Some(&seed),
            SignatureScheme::Ed25519,
        )
        .unwrap();
        let pq = generate_bundle_with_scheme(
            pq_dir.path(),
            "node",
            Some(&seed),
            SignatureScheme::MlDsa44,
        )
        .unwrap();
        assert_eq!(ed.tls, pq.tls);
        assert_ne!(ed.identity, pq.identity);
        assert_ne!(ed.vote, pq.vote);
    }

    #[test]
    fn cli_parses_key_scheme() {
        let default = TestKeygenCli::try_parse_from(["keygen", "--out", "/tmp/node"]).unwrap();
        assert_eq!(default.args.key_scheme, SignatureScheme::Ed25519);

        let ed = TestKeygenCli::try_parse_from([
            "keygen",
            "--out",
            "/tmp/node",
            "--key-scheme",
            "ed25519",
        ])
        .unwrap();
        assert_eq!(ed.args.key_scheme, SignatureScheme::Ed25519);

        let pq = TestKeygenCli::try_parse_from([
            "keygen",
            "--out",
            "/tmp/node",
            "--key-scheme",
            "ml-dsa-44",
        ])
        .unwrap();
        assert_eq!(pq.args.key_scheme, SignatureScheme::MlDsa44);

        assert!(
            TestKeygenCli::try_parse_from(["keygen", "--out", "/tmp/node", "--key-scheme", "rsa"])
                .is_err()
        );
    }

    #[test]
    fn rejects_short_seed() {
        let dir = TempDir::new().unwrap();
        let err = generate_bundle(dir.path(), "node", Some("abcd")).unwrap_err();
        assert!(matches!(err, KeygenError::InvalidSeed(_)));
    }

    #[test]
    fn rejects_overlong_name() {
        let dir = TempDir::new().unwrap();
        let err = generate_bundle(dir.path(), &"a".repeat(33), None).unwrap_err();
        assert!(matches!(err, KeygenError::NameTooLong(33)));
    }
}
