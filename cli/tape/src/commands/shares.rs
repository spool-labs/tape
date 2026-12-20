//! `tape shares` — list active on-chain shares on a tape or incoming shares granted to this machine's reader key.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::str::FromStr;

use ratatui::text::{Line, Span, Text};
use serde::Serialize;
use tape_api::program::tapedrive::TrackAddress;
use tape_core::share::keyring_key_hash;
use tape_core::track::types::KeyKind;
use tape_crypto::address::Address;
use tape_crypto::hash::Hash;
use tape_privacy::share::keyring::decrypt_keyring_as_owner;
use tape_protocol::api::FindTrackVersion;
use tape_sdk::keys::operator::TapeOperator;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::tape::ShareInfo;

use crate::config;
use crate::context::{CliSdk, Context};
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::reader;
use crate::ui::format::format_time;
use crate::ui::styled::Styled;
use crate::ui::table::{Align, Cell, Column, Table};
use crate::ui::theme::{Theme, LEAD_INDENT};

#[derive(Serialize)]
pub struct ShareRowOutput {
    pub address: String,
    pub tape: String,
    pub reader: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub key_hash: String,
    pub signer: String,
    pub rent_payer: String,
    pub expiry: i64,
}

impl ShareRowOutput {
    fn from_info(info: &ShareInfo, path: Option<String>) -> Self {
        Self {
            address: info.address.to_string(),
            tape: info.tape.to_string(),
            reader: info.reader.to_string(),
            path,
            key_hash: info.key_hash.to_string(),
            signer: info.signer.to_string(),
            rent_payer: info.rent_payer.to_string(),
            expiry: info.expiry,
        }
    }

    /// Human-readable scope path when decrypted, otherwise the on-chain scope hash.
    pub fn scope_label(&self) -> &str {
        self.path.as_deref().unwrap_or(&self.key_hash)
    }
}

#[derive(Serialize)]
pub struct SharesOutput {
    pub incoming: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tape: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reader: Option<String>,
    pub count: usize,
    pub shares: Vec<ShareRowOutput>,
}

impl CliOutput for SharesOutput {
    fn print_text(&self) {
        if self.shares.is_empty() {
            println!("no shares");
            return;
        }

        if self.incoming {
            let tape_width = self
                .shares
                .iter()
                .map(|row| row.tape.len())
                .chain(std::iter::once("TAPE".len()))
                .max()
                .unwrap_or("TAPE".len());
            let scope_width = self
                .shares
                .iter()
                .map(|row| row.scope_label().len())
                .chain(std::iter::once("SCOPE".len()))
                .max()
                .unwrap_or("SCOPE".len());
            println!("{:<tape_width$}  {:<scope_width$}  EXPIRES", "TAPE", "SCOPE");
            for row in &self.shares {
                println!(
                    "{:<tape_width$}  {:<scope_width$}  {}",
                    row.tape,
                    row.scope_label(),
                    format_time(row.expiry),
                );
            }
        } else {
            let scope_width = self
                .shares
                .iter()
                .map(|row| row.scope_label().len())
                .chain(std::iter::once("SCOPE".len()))
                .max()
                .unwrap_or("SCOPE".len());
            let reader_width = self
                .shares
                .iter()
                .map(|row| row.reader.len())
                .chain(std::iter::once("READER".len()))
                .max()
                .unwrap_or("READER".len());
            println!("{:<scope_width$}  {:<reader_width$}  EXPIRES", "SCOPE", "READER");
            for row in &self.shares {
                println!(
                    "{:<scope_width$}  {:<reader_width$}  {}",
                    row.scope_label(),
                    row.reader,
                    format_time(row.expiry),
                );
            }
        }
    }
}

impl Styled for SharesOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let indent = " ".repeat(usize::from(LEAD_INDENT));
        if self.shares.is_empty() {
            return Text::from(Line::from(Span::styled(format!("{indent}no shares"), theme.dim)));
        }

        let (columns, rows) = if self.incoming {
            let columns = vec![
                Column { heading: "TAPE".to_string(), align: Align::Left },
                Column { heading: "SCOPE".to_string(), align: Align::Left },
                Column { heading: "EXPIRES".to_string(), align: Align::Left },
            ];
            let rows = self
                .shares
                .iter()
                .map(|row| {
                    vec![
                        plain_cell(&row.tape),
                        plain_cell(row.scope_label()),
                        dim_cell(&format_time(row.expiry), theme),
                    ]
                })
                .collect();
            (columns, rows)
        } else {
            let columns = vec![
                Column { heading: "SCOPE".to_string(), align: Align::Left },
                Column { heading: "READER".to_string(), align: Align::Left },
                Column { heading: "EXPIRES".to_string(), align: Align::Left },
            ];
            let rows = self
                .shares
                .iter()
                .map(|row| {
                    vec![
                        plain_cell(row.scope_label()),
                        plain_cell(&row.reader),
                        dim_cell(&format_time(row.expiry), theme),
                    ]
                })
                .collect();
            (columns, rows)
        };

        Table { columns, rows }.to_text(theme)
    }
}

/// List active shares on a tape, or incoming shares granted to this machine's reader key.
pub async fn run(
    ctx: &Context,
    tape_flag: Option<&str>,
    incoming: bool,
) -> Result<SharesOutput> {
    if incoming {
        return run_incoming(ctx).await;
    }

    let (tape_addr, cassette) = resolve_tape_target(ctx, tape_flag)?;
    let sdk = match &cassette {
        Some(key) => ctx.operator_sdk(key)?,
        None => ctx.sdk()?,
    };
    let shares = sdk
        .list_shared(&tape_addr)
        .await
        .map_err(|e| Error::Sdk(format!("list_shared: {e}")))?;

    let paths = match &cassette {
        Some(key) if !shares.is_empty() => {
            decrypt_owner_share_paths(&sdk, key, tape_addr, &shares).await
        }
        _ => HashMap::new(),
    };

    let rows: Vec<ShareRowOutput> = shares
        .iter()
        .map(|info| ShareRowOutput::from_info(info, paths.get(&info.key_hash).cloned()))
        .collect();

    Ok(SharesOutput {
        incoming: false,
        tape: Some(tape_addr.to_string()),
        reader: None,
        count: rows.len(),
        shares: rows,
    })
}

async fn run_incoming(ctx: &Context) -> Result<SharesOutput> {
    if !reader::default_path().exists() {
        return Ok(SharesOutput {
            incoming: true,
            tape: None,
            reader: None,
            count: 0,
            shares: Vec::new(),
        });
    }
    let reader_kp = reader::load_with_default_scheme(ctx.default_key_scheme())?;
    let reader_addr = reader_kp.address();
    let sdk = ctx.reader_sdk()?;
    let shares = sdk
        .list_shared_with(&reader_addr)
        .await
        .map_err(|e| Error::Sdk(format!("list_shared_with: {e}")))?;

    let mut rows = Vec::with_capacity(shares.len());
    for info in &shares {
        let path = match sdk.decrypt_share(info, &reader_kp).await {
            Ok(read_key) => Some(format_scope_path(read_key.plain_path(), read_key.is_folder())),
            Err(error) => {
                tracing::debug!(
                    tape = %info.tape,
                    scope = %info.key_hash,
                    %error,
                    "shares --incoming: could not decrypt share path"
                );
                None
            }
        };
        rows.push(ShareRowOutput::from_info(info, path));
    }

    Ok(SharesOutput {
        incoming: true,
        tape: None,
        reader: Some(reader_addr.to_string()),
        count: rows.len(),
        shares: rows,
    })
}

/// Resolve `--tape <ADDR_OR_PATH>` (or the active tape) into its tape address and optional local cassette.
pub(crate) fn resolve_tape_target(
    ctx: &Context,
    tape_flag: Option<&str>,
) -> Result<(Address, Option<TapeKey>)> {
    if let Some(raw) = tape_flag {
        let expanded = config::expand(Path::new(raw));
        if expanded.exists() {
            let key = ctx.load_cassette(&expanded)?;
            return Ok((key.address(), Some(key)));
        }
        if let Ok(addr) = Address::from_str(raw) {
            let key = ctx.find_cassette(None, addr)?;
            return Ok((addr, key));
        }
        // Not a valid base58 address and file does not exist: surface the cassette load error.
        let key = ctx.load_cassette(&expanded)?;
        return Ok((key.address(), Some(key)));
    }

    let path = ctx.require_cassette(None)?;
    let key = ctx.load_cassette(&path)?;
    Ok((key.address(), Some(key)))
}

/// Best-effort fetch active `KeyKind::Share` keyrings and decrypt `plain_path` via the owner-encrypted keyring key.
async fn decrypt_owner_share_paths(
    sdk: &CliSdk,
    cassette: &TapeKey,
    tape_addr: Address,
    shares: &[ShareInfo],
) -> HashMap<Hash, String> {
    let mut paths = HashMap::new();
    let Ok(Some(encryption_key)) = cassette.encryption_key() else {
        return paths;
    };
    let Ok(tape) = sdk.get_tape(&tape_addr).await else {
        return paths;
    };
    let Ok(encryption_index) = u16::try_from(tape.encryption_index) else {
        return paths;
    };

    let mut seen = HashSet::new();
    for share in shares {
        if !seen.insert(share.key_hash) {
            continue;
        }
        let target = keyring_key_hash(share.key_hash, encryption_index);
        let Ok(track) = sdk
            .find_track(&tape_addr, target, KeyKind::Share, FindTrackVersion::Latest)
            .await
        else {
            continue;
        };
        let Ok(bytes) = sdk.read(&track.address()).await else {
            continue;
        };
        let Ok(info) = decrypt_keyring_as_owner(
            &bytes,
            &encryption_key,
            tape_addr,
            tape.id.as_u64(),
            tape.rewind_count,
        ) else {
            continue;
        };
        if info.encryption_index == encryption_index && info.scope_hash == share.key_hash {
            paths.insert(
                share.key_hash,
                format_scope_path(&info.plain_path, info.is_folder),
            );
        }
    }

    paths
}

/// Format a decrypted scope path for display, with a trailing `/` for folders.
pub fn format_scope_path(plain_path: &[u8], is_folder: bool) -> String {
    let base = String::from_utf8_lossy(plain_path);
    if is_folder {
        format!("{base}/")
    } else {
        base.into_owned()
    }
}

fn plain_cell(text: &str) -> Cell {
    vec![Span::raw(text.to_string())]
}

fn dim_cell(text: &str, theme: &Theme) -> Cell {
    vec![Span::styled(text.to_string(), theme.dim)]
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use tape_sdk::SignatureScheme;

    use crate::cassette;
    use crate::output::OutputFormat;
    use crate::ui::console::Console;

    use super::*;

    const EXPIRY: i64 = 1_791_845_160;

    fn lines(text: Text<'static>) -> Vec<String> {
        text.lines
            .into_iter()
            .map(|line| line.to_string().trim_end().to_string())
            .collect()
    }

    fn row(tape: &str, reader: &str, path: Option<&str>, key_hash: &str) -> ShareRowOutput {
        ShareRowOutput {
            address: "Share111".to_string(),
            tape: tape.to_string(),
            reader: reader.to_string(),
            path: path.map(str::to_string),
            key_hash: key_hash.to_string(),
            signer: "Signer111".to_string(),
            rent_payer: "Payer111".to_string(),
            expiry: EXPIRY,
        }
    }

    fn test_context(root: &Path) -> Context {
        Context::load(
            Some("l".to_string()),
            None,
            Some(root.join("missing-wallet.json")),
            Some(root.join("missing-config.yaml")),
            None,
            OutputFormat::Text,
            Console::detect(true),
            false,
        )
        .expect("load context")
    }

    // folder paths end with `/`, file paths do not
    #[test]
    fn scope_path_formatting() {
        assert_eq!(format_scope_path(b"photos", true), "photos/");
        assert_eq!(format_scope_path(b"photos/2024", true), "photos/2024/");
        assert_eq!(format_scope_path(b"notes.txt", false), "notes.txt");
    }

    // an empty share list prints one dim line
    #[test]
    fn empty_shares_table() {
        let output = SharesOutput {
            incoming: false,
            tape: Some("Tape111".to_string()),
            reader: None,
            count: 0,
            shares: Vec::new(),
        };

        assert_eq!(lines(output.styled(&Theme::bare())), ["  no shares"]);
    }

    // outgoing shares show human-readable paths when available and fall back to key_hash
    #[test]
    fn outgoing_shares_table() {
        let output = SharesOutput {
            incoming: false,
            tape: Some("Tape111".to_string()),
            reader: None,
            count: 2,
            shares: vec![
                row("Tape111", "Alice111", Some("photos/"), "HashA"),
                row("Tape111", "Bob111", None, "HashB"),
            ],
        };

        assert_eq!(
            lines(output.styled(&Theme::bare())),
            [
                "  SCOPE    READER    EXPIRES",
                "  photos/  Alice111  2026-10-12 22:46 UTC",
                "  HashB    Bob111    2026-10-12 22:46 UTC",
            ]
        );

        let json = serde_json::to_value(&output).expect("serialize shares");
        assert_eq!(json["count"], 2);
        assert_eq!(json["shares"][0]["path"], "photos/");
        assert!(json["shares"][1].get("path").is_none());
    }

    // incoming shares list tape, scope, and expiry
    #[test]
    fn incoming_shares_table() {
        let output = SharesOutput {
            incoming: true,
            tape: None,
            reader: Some("Reader111".to_string()),
            count: 1,
            shares: vec![row("Tape111", "Reader111", Some("notes.txt"), "HashA")],
        };

        assert_eq!(
            lines(output.styled(&Theme::bare())),
            [
                "  TAPE     SCOPE      EXPIRES",
                "  Tape111  notes.txt  2026-10-12 22:46 UTC",
            ]
        );
    }

    // resolve_tape_target accepts both a cassette file path and a base58 tape address
    #[test]
    fn resolve_tape_arg() {
        let root: PathBuf =
            std::env::temp_dir().join(format!("tape-shares-resolve-{}", std::process::id()));
        fs::create_dir_all(&root).expect("create scratch");
        let ctx = test_context(&root);

        let key = cassette::generate(SignatureScheme::Ed25519).expect("generate cassette");
        let file = root.join("my.tape.json");
        cassette::save(&key, &file).expect("save cassette");

        let (from_file, loaded) =
            resolve_tape_target(&ctx, Some(file.to_str().unwrap())).expect("resolve file");
        assert_eq!(from_file, key.address());
        assert!(loaded.is_some());

        let remote_addr = Address::new_unique();
        let (from_addr, remote_key) =
            resolve_tape_target(&ctx, Some(&remote_addr.to_string())).expect("resolve addr");
        assert_eq!(from_addr, remote_addr);
        assert!(remote_key.is_none());

        assert!(resolve_tape_target(&ctx, Some("/no/such/cassette.json")).is_err());
        fs::remove_dir_all(&root).expect("clean scratch");
    }
}
