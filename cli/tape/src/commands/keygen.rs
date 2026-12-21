//! `tape keygen` — generate a wallet/payer keypair (Ed25519 or ML-DSA-44).

use std::path::PathBuf;

use clap::Args;
use ratatui::text::Text;
use serde::Serialize;
use tape_crypto::{SignatureScheme, SigningKey};

use crate::config;
use crate::error::{Error, Result};
use crate::keys::key_scheme_value_parser;
use crate::output::CliOutput;
use crate::style;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

/// Default wallet keypair path: `~/.tape/wallet.json`.
pub fn default_wallet_path() -> PathBuf {
    config::base_dir().join("wallet.json")
}

#[derive(Args)]
pub struct KeygenArgs {
    /// Where to write the new wallet keypair. Defaults to `~/.tape/wallet.json`.
    #[arg(long = "out", value_name = "PATH")]
    pub out: Option<PathBuf>,

    /// Signature scheme for the generated wallet (`ed25519` or `ml-dsa-44`).
    /// Pass `--key-scheme ml-dsa-44` for post-quantum / Edgenet wallets.
    #[arg(
        long = "key-scheme",
        value_name = "SCHEME",
        default_value = "ed25519",
        ignore_case = true,
        value_parser = key_scheme_value_parser()
    )]
    pub key_scheme: SignatureScheme,

    /// Replace an existing keypair file at `--out`.
    #[arg(long)]
    pub overwrite: bool,
}

#[derive(Serialize)]
pub struct KeygenOutput {
    pub address: String,
    pub key_scheme: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub faucet: Option<String>,
}

impl CliOutput for KeygenOutput {
    fn print_text(&self) {
        println!("address:          {}", style::id(&self.address));
        println!("key scheme:       {}", self.key_scheme);
        println!("path:             {}", self.path);
        if let Some(faucet) = &self.faucet {
            println!("faucet:           {faucet}");
        }
    }
}

impl Styled for KeygenOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let mut rows = vec![
            Row::text("address", &self.address),
            Row::text("path", &self.path),
        ];
        if let Some(faucet) = &self.faucet {
            rows.push(Row::text("faucet", faucet));
        }
        let receipt = Receipt {
            headline: "wallet created".to_string(),
            facts: vec![self.key_scheme.clone()],
            rows,
        };
        receipt.to_text(theme)
    }
}

pub fn run(args: KeygenArgs, faucet: Option<&str>) -> Result<KeygenOutput> {
    let path = args
        .out
        .map(|p| config::expand(&p))
        .unwrap_or_else(default_wallet_path);

    if path.exists() && !args.overwrite {
        return Err(Error::Invalid(format!(
            "{} already exists; pass --overwrite to replace it",
            path.display()
        )));
    }

    let key = SigningKey::generate(args.key_scheme).map_err(|e| Error::Keypair(e.to_string()))?;

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|source| Error::Io {
                path: parent.display().to_string(),
                source,
            })?;
        }
    }

    key.write_keypair_file(&path)
        .map_err(|e| Error::Keypair(e.to_string()))?;

    Ok(KeygenOutput {
        address: key.address().to_string(),
        key_scheme: key.scheme().as_str().to_string(),
        path: path.display().to_string(),
        faucet: faucet.map(str::to_string),
    })
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicU64, Ordering};

    use tape_cli_common::load_signing_key;

    use super::*;

    static NEXT_ID: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "tape-keygen-{label}-{}-{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[test]
    fn generates_and_roundtrips_both_schemes() {
        let dir = temp_dir("schemes");
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let path = dir.join("nested").join(format!("{scheme}.json"));
            let out = run(
                KeygenArgs {
                    out: Some(path.clone()),
                    key_scheme: scheme,
                    overwrite: false,
                },
                Some(tape_cli_common::cluster::EDGENET_FAUCET_URL),
            )
            .expect("generate wallet");

            assert_eq!(out.key_scheme, scheme.as_str());
            assert_eq!(out.path, path.display().to_string());
            assert_eq!(
                out.faucet.as_deref(),
                Some(tape_cli_common::cluster::EDGENET_FAUCET_URL)
            );

            let loaded = load_signing_key(&path).expect("reload wallet");
            assert_eq!(loaded.scheme(), scheme);
            assert_eq!(loaded.address().to_string(), out.address);

            #[cfg(unix)]
            {
                let mode = std::fs::metadata(&path)
                    .expect("metadata")
                    .permissions()
                    .mode();
                assert_eq!(mode & 0o777, 0o600);
            }

            let json = serde_json::to_value(&out).expect("serialize json");
            assert_eq!(json["address"], out.address);
            assert_eq!(json["key_scheme"], scheme.as_str());
            assert_eq!(json["path"], path.display().to_string());
            assert_eq!(json["faucet"], tape_cli_common::cluster::EDGENET_FAUCET_URL);
        }
        std::fs::remove_dir_all(&dir).expect("clean temp dir");
    }

    #[test]
    fn refuses_overwrite_without_flag_and_replaces_with_flag() {
        let dir = temp_dir("overwrite");
        let path = dir.join("wallet.json");

        let first = run(
            KeygenArgs {
                out: Some(path.clone()),
                key_scheme: SignatureScheme::Ed25519,
                overwrite: false,
            },
            None,
        )
        .expect("initial keygen");

        let err = match run(
            KeygenArgs {
                out: Some(path.clone()),
                key_scheme: SignatureScheme::MlDsa44,
                overwrite: false,
            },
            None,
        ) {
            Ok(_) => panic!("expected overwrite guard to reject"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("--overwrite"), "{err}");

        // Original key must be intact
        let still_first = load_signing_key(&path).expect("reload original");
        assert_eq!(still_first.address().to_string(), first.address);

        let second = run(
            KeygenArgs {
                out: Some(path.clone()),
                key_scheme: SignatureScheme::MlDsa44,
                overwrite: true,
            },
            None,
        )
        .expect("overwrite keygen");
        assert_eq!(second.key_scheme, "ml-dsa-44");
        assert_ne!(second.address, first.address);

        let reloaded = load_signing_key(&path).expect("reload overwritten");
        assert_eq!(reloaded.scheme(), SignatureScheme::MlDsa44);
        assert_eq!(reloaded.address().to_string(), second.address);

        std::fs::remove_dir_all(&dir).expect("clean temp dir");
    }

    #[test]
    fn styled_receipt_includes_address_scheme_path_and_optional_faucet() {
        let with_faucet = KeygenOutput {
            address: "Wallet111".to_string(),
            key_scheme: "ml-dsa-44".to_string(),
            path: "/tmp/wallet.json".to_string(),
            faucet: Some(tape_cli_common::cluster::EDGENET_FAUCET_URL.to_string()),
        };
        let lines: Vec<String> = with_faucet
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|line| line.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            lines,
            [
                "  ✓ wallet created   ml-dsa-44",
                "    address  Wallet111",
                "    path     /tmp/wallet.json",
                "    faucet   https://tape.network/edgenet",
            ]
        );

        let without_faucet = KeygenOutput {
            address: "Wallet111".to_string(),
            key_scheme: "ed25519".to_string(),
            path: "/tmp/wallet.json".to_string(),
            faucet: None,
        };
        let json = serde_json::to_value(&without_faucet).expect("serialize json");
        assert!(json.get("faucet").is_none());
        let plain_lines: Vec<String> = without_faucet
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|line| line.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            plain_lines,
            [
                "  ✓ wallet created   ed25519",
                "    address  Wallet111",
                "    path     /tmp/wallet.json",
            ]
        );
    }
}
