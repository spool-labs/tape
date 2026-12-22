//! Grants or revokes on-chain shares for private files and folders.

use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use ratatui::text::Text;
use serde::Serialize;
use tape_crypto::address::Address;

use crate::context::{Context, DEFAULT_SHARE_TTL};
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::span::format_span;
use crate::ui::format::format_time;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Serialize)]
pub struct ShareOutput {
    pub share_address: String,
    pub bucket_address: String,
    pub name: String,
    pub reader: String,
    pub key_hash: String,
    pub expiry: i64,
    pub expires_in_secs: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for ShareOutput {
    fn print_text(&self) {
        println!("share address:    {}", self.share_address);
        println!("bucket address:   {}", self.bucket_address);
        println!("name:             {}", self.name);
        println!("reader:           {}", self.reader);
        println!("expires:          {} ({}s)", format_time(self.expiry), self.expires_in_secs);
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

impl Styled for ShareOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let lifetime = format_span(Duration::from_secs(self.expires_in_secs));
        let mut rows = vec![
            Row::text("share", &self.share_address),
            Row::text("reader", &self.reader),
            Row::text("tape", &self.bucket_address),
        ];
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        let receipt = Receipt {
            headline: self.name.to_string(),
            facts: vec![format!("shared for {lifetime}")],
            rows,
        };
        receipt.to_text(theme)
    }
}

#[derive(Serialize)]
pub struct UnshareOutput {
    pub bucket_address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reader: Option<String>,
    pub all: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for UnshareOutput {
    fn print_text(&self) {
        println!("bucket address:   {}", self.bucket_address);
        if self.all {
            println!("every share on this tape is revoked");
        } else {
            if let Some(name) = &self.name {
                println!("name:             {name}");
            }
            if let Some(reader) = &self.reader {
                println!("reader:           {reader}");
            }
            println!("share revoked");
        }
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

impl Styled for UnshareOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let receipt = if self.all {
            let mut rows = vec![Row::text("tape", &self.bucket_address)];
            if let Some(url) = &self.explorer {
                rows.push(Row::text("explorer", url));
            }
            Receipt {
                headline: "shares revoked".to_string(),
                facts: vec!["every share on this tape".to_string()],
                rows,
            }
        } else {
            let mut facts = Vec::new();
            if let Some(name) = &self.name {
                facts.push(name.clone());
            }
            let mut rows = Vec::new();
            if let Some(reader) = &self.reader {
                rows.push(Row::text("reader", reader));
            }
            rows.push(Row::text("tape", &self.bucket_address));
            if let Some(url) = &self.explorer {
                rows.push(Row::text("explorer", url));
            }
            Receipt {
                headline: "share revoked".to_string(),
                facts,
                rows,
            }
        };
        receipt.to_text(theme)
    }
}

/// Grant one reader on-chain access to a private file or folder.
///
/// `path` is a file, or a folder when it ends with `/`.
pub async fn share(
    ctx: &Context,
    cassette_flag: Option<&Path>,
    path: &str,
    reader: &str,
    ttl: Option<u64>,
) -> Result<ShareOutput> {
    validate_share_path(path)?;
    let cassette_path = ctx.require_cassette(cassette_flag)?;
    let tape_key = ctx.load_cassette(&cassette_path)?;
    let sdk = ctx.operator_sdk(&tape_key)?;

    let reader_addr = parse_reader(reader)?;
    let ttl = ttl.map(Duration::from_secs).unwrap_or(DEFAULT_SHARE_TTL);
    let info = sdk
        .share(&tape_key, path.as_bytes(), reader_addr, ttl)
        .await
        .map_err(Error::from_share)?;

    let bucket_address = info.tape.to_string();
    let explorer = ctx.explorer_account_url(&bucket_address);

    Ok(ShareOutput {
        share_address: info.address.to_string(),
        bucket_address,
        name: path.to_string(),
        reader: info.reader.to_string(),
        key_hash: info.key_hash.to_string(),
        expiry: info.expiry,
        expires_in_secs: ttl.as_secs(),
        explorer,
    })
}

/// Revoke one reader's share for a file or folder, or every share on the tape with `is_all`.
pub async fn unshare(
    ctx: &Context,
    cassette_flag: Option<&Path>,
    path: Option<&str>,
    reader: Option<&str>,
    is_all: bool,
) -> Result<UnshareOutput> {
    let cassette_path = ctx.require_cassette(cassette_flag)?;
    let tape_key = ctx.load_cassette(&cassette_path)?;
    let sdk = ctx.operator_sdk(&tape_key)?;
    let bucket_address = tape_key.address().to_string();
    let explorer = ctx.explorer_account_url(&bucket_address);

    if is_all {
        sdk.unshare_all(&tape_key).await?;

        return Ok(UnshareOutput {
            bucket_address,
            name: None,
            reader: None,
            all: true,
            explorer,
        });
    }

    let path = path.ok_or_else(|| {
        Error::Invalid(
            "pass <PATH> <READER_PUBKEY>, or pass --all to revoke every share".into(),
        )
    })?;
    validate_share_path(path)?;
    let reader = reader.ok_or_else(|| {
        Error::Invalid("pass <READER_PUBKEY> alongside <PATH>, or pass --all".into())
    })?;
    let reader_addr = parse_reader(reader)?;

    sdk.unshare(&tape_key, path.as_bytes(), reader_addr).await?;

    Ok(UnshareOutput {
        bucket_address,
        name: Some(path.to_string()),
        reader: Some(reader_addr.to_string()),
        all: false,
        explorer,
    })
}

fn validate_share_path(path: &str) -> Result<()> {
    if path.is_empty() || path == "/" {
        return Err(Error::Invalid(
            "path must be a non-empty file or folder path (e.g. `notes.txt` or `photos/`)".into(),
        ));
    }
    Ok(())
}

fn parse_reader(reader: &str) -> Result<Address> {
    Address::from_str(reader).map_err(|e| {
        Error::Invalid(format!(
            "invalid reader pubkey (use the key printed by `tape reader`): {e}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(text: Text<'static>) -> Vec<String> {
        text.lines
            .into_iter()
            .map(|line| line.to_string().trim_end().to_string())
            .collect()
    }

    // a reader key is a base58 public key
    #[test]
    fn reader_key() {
        let key = Address::new_unique();

        let parsed = parse_reader(&key.to_string()).expect("parse the reader key");

        assert_eq!(parsed, key);
        assert!(parse_reader("no key").is_err());
    }

    // empty and root paths are rejected before touching the network
    #[test]
    fn path_validation() {
        assert!(validate_share_path("notes.txt").is_ok());
        assert!(validate_share_path("photos/").is_ok());
        assert!(validate_share_path("photos/2024/").is_ok());
        assert!(validate_share_path("").is_err());
        assert!(validate_share_path("/").is_err());
    }

    // share output formats a receipt with share address, reader, and tape
    #[test]
    fn share_receipt() {
        let output = ShareOutput {
            share_address: "ShareAddr111".to_string(),
            bucket_address: "TapeAddr111".to_string(),
            name: "photos/".to_string(),
            reader: "ReaderAddr111".to_string(),
            key_hash: "Hash111".to_string(),
            expiry: 1_791_845_160,
            expires_in_secs: 86_400,
            explorer: None,
        };

        assert_eq!(
            lines(output.styled(&Theme::bare())),
            [
                "  ✓ photos/   shared for 1d",
                "    share   ShareAddr111",
                "    reader  ReaderAddr111",
                "    tape    TapeAddr111",
            ]
        );
    }

    // unshare output distinguishes single-share revocation from --all
    #[test]
    fn unshare_receipts() {
        let single = UnshareOutput {
            bucket_address: "TapeAddr111".to_string(),
            name: Some("photos/".to_string()),
            reader: Some("ReaderAddr111".to_string()),
            all: false,
            explorer: None,
        };
        let all = UnshareOutput {
            bucket_address: "TapeAddr111".to_string(),
            name: None,
            reader: None,
            all: true,
            explorer: None,
        };

        assert_eq!(
            lines(single.styled(&Theme::bare())),
            [
                "  ✓ share revoked   photos/",
                "    reader  ReaderAddr111",
                "    tape    TapeAddr111",
            ]
        );
        assert_eq!(
            lines(all.styled(&Theme::bare())),
            [
                "  ✓ shares revoked   every share on this tape",
                "    tape  TapeAddr111",
            ]
        );

        let all_json = serde_json::to_value(&all).expect("serialize --all");
        assert_eq!(all_json["all"], true);
        assert!(all_json.get("name").is_none());
        assert!(all_json.get("reader").is_none());
    }
}
