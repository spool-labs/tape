//! Keypair bundle generation and key inspection for nodes and gateways.
//!
//! Supports Ed25519 and ML-DSA-44 for `identity.json`, `vote.json`, and
//! optional gateway S3 `delegate.json`. `tls.json` always uses Ed25519.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use clap::Args;
use rand::{RngCore, SeedableRng, rngs::OsRng};
use rand_chacha::ChaCha20Rng;
use ratatui::text::Text;
use serde::Serialize;
use tape_cli_common::ui::receipt::{Receipt, Row};
use tape_cli_common::ui::styled::Styled;
use tape_cli_common::ui::theme::Theme;
use tape_cli_common::{CliOutput, key_scheme_value_parser};
use tape_core::types::tls::NetworkTlsPubkey;
use tape_crypto::address::Address;
use tape_crypto::ed25519::{Keypair as Ed25519Keypair, SecretKey as Ed25519SecretKey};
use tape_crypto::{SignatureScheme, SigningError, SigningKey};

#[derive(Debug, Args)]
pub struct KeygenArgs {
    /// Directory to write key files and starter node.yaml into.
    #[arg(long)]
    pub out: PathBuf,

    /// Node name written into node.yaml.
    #[arg(long, default_value = "tape-node")]
    pub name: String,

    /// Hex-encoded 32-byte seed for deterministic generation.
    #[arg(long)]
    pub seed: Option<String>,

    /// Signature scheme for identity and vote keys (ed25519 or ml-dsa-44).
    #[arg(
        long,
        default_value_t = SignatureScheme::Ed25519,
        ignore_case = true,
        value_parser = key_scheme_value_parser(),
    )]
    pub key_scheme: SignatureScheme,

    /// Write a gateway starter configuration instead of storage-node defaults.
    #[arg(long)]
    pub gateway: bool,

    /// Also generate a `delegate.json` keypair (using `--key-scheme`) for
    /// gateway S3 writes and reference it under `gateway.s3.delegate_key` in
    /// the starter YAML.
    #[arg(long)]
    pub delegate_key: bool,

    /// Only generate missing key files (for example, adding `vote.json` to an
    /// existing node directory) without overwriting existing keys or `node.yaml`.
    /// Missing signing keys match the existing `identity.json` scheme when present.
    #[arg(long)]
    pub missing_only: bool,
}

/// Addresses of the keys written by a storage-node keygen run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyBundle {
    pub identity: Address,
    pub vote: Address,
    pub tls: NetworkTlsPubkey,
    pub scheme: SignatureScheme,
}

/// Addresses of the keys written by a gateway keygen run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayKeyBundle {
    pub bundle: KeyBundle,
    pub delegate: Option<Address>,
}

/// Structured CLI output for `tape-ctl keygen`.
#[derive(Debug, Clone, Serialize)]
pub struct KeygenOutput {
    pub out: String,
    pub kind: &'static str,
    pub scheme: String,
    pub identity: String,
    pub vote: String,
    pub tls: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delegate: Option<String>,
}

impl CliOutput for KeygenOutput {
    fn print_text(&self) {
        println!(
            "wrote {} keys ({}) and node.yaml to {}",
            self.kind, self.scheme, self.out
        );
        println!("  identity: {}", self.identity);
        println!("  vote:     {}", self.vote);
        println!("  tls:      {}", self.tls);
        if let Some(delegate) = &self.delegate {
            println!("  delegate: {delegate}");
        }
    }
}

impl Styled for KeygenOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let mut rows = vec![
            Row::text("out", &self.out),
            Row::text("identity", &self.identity),
            Row::text("vote", &self.vote),
            Row::text("tls", &self.tls),
        ];
        if let Some(delegate) = &self.delegate {
            rows.push(Row::text("delegate", delegate));
        }
        Receipt {
            headline: format!("{} keys created", self.kind),
            facts: vec![self.scheme.clone()],
            rows,
        }
        .to_text(theme)
    }
}

/// Structured CLI output for `tape-ctl key-info`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct KeyInfo {
    pub path: String,
    pub address: String,
    pub scheme: String,
}

impl CliOutput for KeyInfo {
    fn print_text(&self) {
        println!("path:    {}", self.path);
        println!("address: {}", self.address);
        println!("scheme:  {}", self.scheme);
    }
}

impl Styled for KeyInfo {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        Receipt {
            headline: "key".to_string(),
            facts: vec![self.scheme.clone()],
            rows: vec![
                Row::text("address", &self.address),
                Row::text("path", &self.path),
            ],
        }
        .to_view(theme)
    }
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
    let generated = generate_bundle_inner(out, name, seed, scheme, false, false, false)?;
    Ok(generated.bundle)
}

/// Ensure a per-node key bundle (`identity.json`, `vote.json`, `tls.json`) exists
/// in `out` without overwriting any existing key files or `node.yaml`. Missing
/// signing keys match the existing `identity.json` scheme when present.
pub fn ensure_bundle_with_scheme(
    out: &Path,
    name: &str,
    seed: Option<&str>,
    scheme: SignatureScheme,
) -> Result<KeyBundle, KeygenError> {
    let generated = generate_bundle_inner(out, name, seed, scheme, false, false, true)?;
    Ok(generated.bundle)
}

/// Generate a gateway key bundle (`identity.json`, `vote.json`, Ed25519
/// `tls.json`, and optional `delegate.json` using `scheme` for S3 writes) and
/// write a gateway starter `node.yaml` into `out`.
pub fn generate_gateway_bundle(
    out: &Path,
    name: &str,
    seed: Option<&str>,
    scheme: SignatureScheme,
    include_delegate_key: bool,
) -> Result<GatewayKeyBundle, KeygenError> {
    generate_bundle_inner(out, name, seed, scheme, true, include_delegate_key, false)
}

/// Ensure a gateway key bundle (`identity.json`, `vote.json`, `tls.json`, and
/// optional `delegate.json`) exists in `out` without overwriting existing files.
pub fn ensure_gateway_bundle(
    out: &Path,
    name: &str,
    seed: Option<&str>,
    scheme: SignatureScheme,
    include_delegate_key: bool,
) -> Result<GatewayKeyBundle, KeygenError> {
    generate_bundle_inner(out, name, seed, scheme, true, include_delegate_key, true)
}

fn generate_bundle_inner(
    out: &Path,
    name: &str,
    seed: Option<&str>,
    scheme: SignatureScheme,
    gateway: bool,
    include_delegate_key: bool,
    missing_only: bool,
) -> Result<GatewayKeyBundle, KeygenError> {
    validate_name(name)?;

    fs::create_dir_all(out).map_err(|source| KeygenError::CreateDir {
        path: out.display().to_string(),
        source,
    })?;

    let identity_path = out.join("identity.json");
    let vote_path = out.join("vote.json");
    let tls_path = out.join("tls.json");
    let delegate_path = out.join("delegate.json");
    let yaml_path = out.join("node.yaml");

    let existing_identity = if missing_only && identity_path.exists() {
        Some(SigningKey::try_load_json_file(&identity_path)?)
    } else {
        None
    };
    let effective_scheme = existing_identity
        .as_ref()
        .map(SigningKey::scheme)
        .unwrap_or(scheme);

    let mut seeded = match seed {
        Some(hex_seed) => Some(seeded_rng(hex_seed)?),
        None => None,
    };

    let identity = match existing_identity {
        Some(existing) => existing,
        None => {
            let generated = match seeded.as_mut() {
                Some(rng) => {
                    let mut bytes = [0u8; 32];
                    rng.fill_bytes(&mut bytes);
                    SigningKey::from_seed(effective_scheme, bytes)?
                }
                None => SigningKey::generate(effective_scheme)?,
            };
            generated.write_keypair_file(&identity_path)?;
            generated
        }
    };

    let vote = if missing_only && vote_path.exists() {
        SigningKey::try_load_json_file(&vote_path)?
    } else {
        let generated = match seeded.as_mut() {
            Some(rng) => {
                let mut bytes = [0u8; 32];
                rng.fill_bytes(&mut bytes);
                SigningKey::from_seed(effective_scheme, bytes)?
            }
            None => SigningKey::generate(effective_scheme)?,
        };
        generated.write_keypair_file(&vote_path)?;
        generated
    };

    // TLS certificates always use Ed25519.
    let tls_pubkey = if missing_only && tls_path.exists() {
        let existing = SigningKey::try_load_json_file(&tls_path)?;
        NetworkTlsPubkey::new(existing.address().to_bytes())
    } else {
        let generated = match seeded.as_mut() {
            Some(rng) => {
                let mut bytes = [0u8; 32];
                rng.fill_bytes(&mut bytes);
                Ed25519Keypair::from_secret(Ed25519SecretKey::from_bytes(bytes))
            }
            None => Ed25519Keypair::new(&mut OsRng),
        };
        let pubkey = NetworkTlsPubkey::new(generated.pubkey().to_bytes());
        SigningKey::Ed25519(generated).write_keypair_file(&tls_path)?;
        pubkey
    };

    let delegate_address = if include_delegate_key {
        let delegate_kp = if missing_only && delegate_path.exists() {
            SigningKey::try_load_json_file(&delegate_path)?
        } else {
            let generated = match seeded.as_mut() {
                Some(rng) => {
                    let mut bytes = [0u8; 32];
                    rng.fill_bytes(&mut bytes);
                    SigningKey::from_seed(effective_scheme, bytes)?
                }
                None => SigningKey::generate(effective_scheme)?,
            };
            generated.write_keypair_file(&delegate_path)?;
            generated
        };
        Some(delegate_kp.address())
    } else {
        None
    };

    if !(missing_only && yaml_path.exists()) {
        if gateway {
            write_gateway_yaml(
                &yaml_path,
                name,
                &identity_path,
                &vote_path,
                &tls_path,
                delegate_address.as_ref().map(|_| delegate_path.as_path()),
            )?;
        } else if delegate_address.is_some() {
            write_node_yaml_with_delegate(
                &yaml_path,
                name,
                &identity_path,
                &vote_path,
                &tls_path,
                &delegate_path,
            )?;
        } else {
            write_node_yaml(&yaml_path, name, &identity_path, &vote_path, &tls_path)?;
        }
    }

    Ok(GatewayKeyBundle {
        bundle: KeyBundle {
            identity: identity.address(),
            vote: vote.address(),
            tls: tls_pubkey,
            scheme: effective_scheme,
        },
        delegate: delegate_address,
    })
}

/// Run keygen and return a structured [`KeygenOutput`] for text or JSON display.
pub fn run_output(args: &KeygenArgs) -> Result<KeygenOutput, KeygenError> {
    let generated = generate_bundle_inner(
        &args.out,
        &args.name,
        args.seed.as_deref(),
        args.key_scheme,
        args.gateway,
        args.delegate_key,
        args.missing_only,
    )?;

    Ok(KeygenOutput {
        out: args.out.display().to_string(),
        kind: if args.gateway { "gateway" } else { "node" },
        scheme: generated.bundle.scheme.to_string(),
        identity: generated.bundle.identity.to_string(),
        vote: generated.bundle.vote.to_string(),
        tls: generated.bundle.tls.to_string(),
        delegate: generated.delegate.map(|addr| addr.to_string()),
    })
}

/// Run keygen and print a text summary.
pub fn run(args: KeygenArgs) -> Result<(), KeygenError> {
    let output = run_output(&args)?;
    output.print_text();
    Ok(())
}

/// Inspect a signing key JSON file and report its address and signature scheme.
pub fn inspect_key(path: &Path) -> Result<KeyInfo, KeygenError> {
    let expanded = tape_cli_common::config::expand(path);
    let key = SigningKey::try_load_json_file(&expanded)?;
    Ok(KeyInfo {
        path: expanded.display().to_string(),
        address: key.address().to_string(),
        scheme: key.scheme().to_string(),
    })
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

fn write_node_yaml_with_delegate(
    path: &Path,
    name: &str,
    identity: &Path,
    vote: &Path,
    tls: &Path,
    delegate: &Path,
) -> Result<(), KeygenError> {
    let contents = format!(
        "node:\n  name: \"{name}\"\n  node_keypair: \"{identity}\"\n  vote_keypair: \"{vote}\"\n  commission: 0\nsolana:\n  rpc:\n    - \"http://127.0.0.1:8899\"\nhttps:\n  identity_keypair: \"{tls}\"\ngateway:\n  s3:\n    enabled: false\n    delegate_key: \"{delegate}\"\n",
        name = name,
        identity = identity.display(),
        vote = vote.display(),
        tls = tls.display(),
        delegate = delegate.display(),
    );
    fs::write(path, contents.as_bytes()).map_err(|source| KeygenError::Write {
        path: path.display().to_string(),
        source,
    })
}

fn write_gateway_yaml(
    path: &Path,
    name: &str,
    identity: &Path,
    vote: &Path,
    tls: &Path,
    delegate: Option<&Path>,
) -> Result<(), KeygenError> {
    let mut contents = format!(
        "node:\n  name: \"{name}\"\n  node_keypair: \"{identity}\"\n  vote_keypair: \"{vote}\"\nsolana:\n  rpc:\n    - \"http://127.0.0.1:8899\"\nhttps:\n  identity_keypair: \"{tls}\"\nchallenge:\n  enabled: false\ngateway:\n  cache:\n    max_bytes: 68719476736\n",
        name = name,
        identity = identity.display(),
        vote = vote.display(),
        tls = tls.display(),
    );
    if let Some(delegate_path) = delegate {
        contents.push_str(&format!(
            "  s3:\n    enabled: false\n    delegate_key: \"{}\"\n",
            delegate_path.display()
        ));
    }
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
    use crate::node_config::NodeConfig;

    #[derive(Debug, Parser)]
    struct TestKeygenCli {
        #[command(flatten)]
        args: KeygenArgs,
    }

    #[test]
    fn generates_files_with_strict_permissions() {
        let dir = TempDir::new().unwrap();
        let bundle = generate_bundle(dir.path(), "test-node", None).unwrap();

        assert_eq!(bundle.scheme, SignatureScheme::Ed25519);
        for file in ["identity.json", "vote.json", "tls.json"] {
            let path = dir.path().join(file);
            assert!(path.exists(), "{file} should exist");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
                assert_eq!(mode, 0o600, "{file} should have 0600 permissions");
            }
        }
        assert!(dir.path().join("node.yaml").exists());
    }

    #[test]
    fn generated_node_yaml_parses_cleanly() {
        let dir = TempDir::new().unwrap();
        generate_bundle(dir.path(), "test-node", None).unwrap();

        let config = NodeConfig::from_yaml_file(dir.path().join("node.yaml")).unwrap();
        assert_eq!(config.node.name, "test-node");
    }

    #[test]
    fn roundtrip_both_schemes_and_ed25519_tls() {
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let dir = TempDir::new().unwrap();
            let bundle =
                generate_bundle_with_scheme(dir.path(), "test-node", None, scheme).unwrap();
            assert_eq!(bundle.scheme, scheme);

            let config = NodeConfig::from_yaml_file(dir.path().join("node.yaml")).unwrap();
            let identity = config.load_identity_key().unwrap();
            let vote = config.load_vote_key().unwrap();
            let tls = config.load_tls_key().unwrap();

            assert_eq!(identity.scheme(), scheme);
            assert_eq!(vote.scheme(), scheme);
            assert_eq!(identity.address(), bundle.identity);
            assert_eq!(vote.address(), bundle.vote);
            assert_eq!(NetworkTlsPubkey::new(tls.pubkey().to_bytes()), bundle.tls);

            let tls_loaded = SigningKey::try_load_json_file(dir.path().join("tls.json")).unwrap();
            assert_eq!(tls_loaded.scheme(), SignatureScheme::Ed25519);

            // key-info reports matching address and scheme.
            let id_info = inspect_key(&dir.path().join("identity.json")).unwrap();
            assert_eq!(id_info.address, bundle.identity.to_string());
            assert_eq!(id_info.scheme, scheme.to_string());
        }
    }

    #[test]
    fn deterministic_with_seed() {
        let seed = "0x".to_string() + &"ab".repeat(32);

        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let a = TempDir::new().unwrap();
            let b = TempDir::new().unwrap();

            let bundle_a =
                generate_bundle_with_scheme(a.path(), "node", Some(&seed), scheme).unwrap();
            let bundle_b =
                generate_bundle_with_scheme(b.path(), "node", Some(&seed), scheme).unwrap();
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

        // Same seed under different schemes keeps Ed25519 TLS identical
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
    fn gateway_bundle_with_delegate_key() {
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let dir = TempDir::new().unwrap();
            let gw = generate_gateway_bundle(dir.path(), "gw-1", None, scheme, true).unwrap();

            assert_eq!(gw.bundle.scheme, scheme);
            let delegate_addr = gw.delegate.expect("delegate address");

            let delegate_path = dir.path().join("delegate.json");
            assert!(delegate_path.exists());
            let delegate_info = inspect_key(&delegate_path).unwrap();
            assert_eq!(delegate_info.address, delegate_addr.to_string());
            assert_eq!(delegate_info.scheme, scheme.to_string());

            let identity_info = inspect_key(&dir.path().join("identity.json")).unwrap();
            assert_eq!(identity_info.scheme, scheme.to_string());
            let vote_info = inspect_key(&dir.path().join("vote.json")).unwrap();
            assert_eq!(vote_info.scheme, scheme.to_string());

            // TLS certificates always remain Ed25519 regardless of key_scheme.
            let tls_info = inspect_key(&dir.path().join("tls.json")).unwrap();
            assert_eq!(tls_info.scheme, "ed25519");

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = fs::metadata(&delegate_path).unwrap().permissions().mode() & 0o777;
                assert_eq!(mode, 0o600);
            }

            let yaml = fs::read_to_string(dir.path().join("node.yaml")).unwrap();
            assert!(yaml.contains("gateway:"));
            assert!(yaml.contains("delegate_key:"));
            assert!(!yaml.contains("commission:"));

            // Still parses cleanly as NodeConfig.
            let cfg = NodeConfig::from_yaml_file(dir.path().join("node.yaml")).unwrap();
            assert_eq!(cfg.node.name, "gw-1");
        }
    }

    #[test]
    fn cli_parses_key_scheme_and_gateway_flags() {
        let default = TestKeygenCli::try_parse_from(["keygen", "--out", "/tmp/node"]).unwrap();
        assert_eq!(default.args.key_scheme, SignatureScheme::Ed25519);
        assert!(!default.args.gateway);
        assert!(!default.args.delegate_key);

        let pq_gw = TestKeygenCli::try_parse_from([
            "keygen",
            "--out",
            "/tmp/gw",
            "--key-scheme",
            "ML-DSA-44",
            "--gateway",
            "--delegate-key",
        ])
        .unwrap();
        assert_eq!(pq_gw.args.key_scheme, SignatureScheme::MlDsa44);
        assert!(pq_gw.args.gateway);
        assert!(pq_gw.args.delegate_key);

        assert!(
            TestKeygenCli::try_parse_from(["keygen", "--out", "/tmp/node", "--key-scheme", "rsa"])
                .is_err()
        );
    }

    #[test]
    fn rejects_short_seed_and_overlong_name() {
        let dir = TempDir::new().unwrap();
        let err = generate_bundle(dir.path(), "node", Some("abcd")).unwrap_err();
        assert!(matches!(err, KeygenError::InvalidSeed(_)));

        let err = generate_bundle(dir.path(), &"a".repeat(33), None).unwrap_err();
        assert!(matches!(err, KeygenError::NameTooLong(33)));

        let err = generate_bundle(dir.path(), "   ", None).unwrap_err();
        assert!(matches!(err, KeygenError::EmptyName));
    }

    #[test]
    fn styled_receipts_for_keygen_and_key_info() {
        let node_out = KeygenOutput {
            out: "/etc/tape/keys".to_string(),
            kind: "node",
            scheme: "ed25519".to_string(),
            identity: "Id111".to_string(),
            vote: "Vote111".to_string(),
            tls: "Tls111".to_string(),
            delegate: None,
        };
        let lines: Vec<String> = node_out
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            lines,
            [
                "  ✓ node keys created   ed25519",
                "    out       /etc/tape/keys",
                "    identity  Id111",
                "    vote      Vote111",
                "    tls       Tls111",
            ]
        );

        let gw_out = KeygenOutput {
            out: "/etc/tape/gw".to_string(),
            kind: "gateway",
            scheme: "ml-dsa-44".to_string(),
            identity: "GwId111".to_string(),
            vote: "GwVote111".to_string(),
            tls: "GwTls111".to_string(),
            delegate: Some("Del111".to_string()),
        };
        let gw_lines: Vec<String> = gw_out
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            gw_lines,
            [
                "  ✓ gateway keys created   ml-dsa-44",
                "    out       /etc/tape/gw",
                "    identity  GwId111",
                "    vote      GwVote111",
                "    tls       GwTls111",
                "    delegate  Del111",
            ]
        );

        let key_info = KeyInfo {
            path: "/etc/tape/keys/identity.json".to_string(),
            address: "Id111".to_string(),
            scheme: "ml-dsa-44".to_string(),
        };
        let info_lines: Vec<String> = key_info
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            info_lines,
            [
                "  key   ml-dsa-44",
                "    address  Id111",
                "    path     /etc/tape/keys/identity.json",
            ]
        );
    }

    #[test]
    fn missing_only_backfills_vote_without_clobbering_existing_keys_or_yaml() {
        let dir = TempDir::new().unwrap();
        let initial = generate_bundle_with_scheme(
            dir.path(),
            "existing-node",
            None,
            SignatureScheme::MlDsa44,
        )
        .unwrap();

        // Simulate a pre-v0.7 host: identity.json, tls.json, and customized node.yaml exist,
        // while vote.json is missing.
        fs::remove_file(dir.path().join("vote.json")).unwrap();
        fs::write(dir.path().join("node.yaml"), "# custom ansible config\n").unwrap();

        // Even if caller passes Ed25519, missing_only matches existing identity.json's scheme.
        let migrated = ensure_bundle_with_scheme(
            dir.path(),
            "existing-node",
            None,
            SignatureScheme::Ed25519,
        )
        .unwrap();

        assert_eq!(migrated.identity, initial.identity);
        assert_eq!(migrated.tls, initial.tls);
        assert_ne!(migrated.vote, initial.vote);
        assert_eq!(migrated.scheme, SignatureScheme::MlDsa44);
        assert_eq!(
            inspect_key(&dir.path().join("vote.json")).unwrap().scheme,
            "ml-dsa-44"
        );
        assert_eq!(
            fs::read_to_string(dir.path().join("node.yaml")).unwrap(),
            "# custom ansible config\n"
        );

        // Second run is a no-op and preserves vote.json too.
        let second = ensure_bundle_with_scheme(
            dir.path(),
            "existing-node",
            None,
            SignatureScheme::Ed25519,
        )
        .unwrap();
        assert_eq!(second, migrated);
    }
}
