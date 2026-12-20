//! `tape reader` prints this machine's reader key, and `tape reader register` / `close`
//! manage its on-chain hybrid post-quantum `Reader` PDA.

use std::path::{Path, PathBuf};

use clap::Subcommand;
use ratatui::text::Text;
use serde::Serialize;
use tape_api::program::tapedrive::reader_pda;
use tape_api::state::READER_ALG_MLKEM768_X25519;
use tape_sdk::error::TapedriveError;
use tape_sdk::SignatureScheme;

use crate::context::Context;
use crate::error::{Error, Result};
use crate::funding;
use crate::output::CliOutput;
use crate::reader;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

const READER_ALGORITHM_NAME: &str = "mlkem768-x25519";

#[derive(Subcommand)]
pub enum ReaderCommand {
    /// Publish this machine's hybrid post-quantum encryption key on-chain so tape owners can share with you.
    Register,

    /// Close this machine's on-chain `Reader` PDA and refund its rent.
    Close,
}

#[derive(Serialize)]
pub struct ReaderOutput {
    pub reader: String,
    pub key_scheme: String,
    pub keypair: PathBuf,
}

impl CliOutput for ReaderOutput {
    fn print_text(&self) {
        println!("{}", self.reader);
    }
}

#[derive(Serialize)]
pub struct ReaderRegisterOutput {
    pub reader: String,
    pub key_scheme: String,
    pub algorithm: &'static str,
    pub reader_pda: String,
    pub keypair: PathBuf,
}

impl CliOutput for ReaderRegisterOutput {
    fn print_text(&self) {
        println!("reader:           {}", self.reader);
        println!("key scheme:       {}", self.key_scheme);
        println!("algorithm:        {}", self.algorithm);
        println!("reader pda:       {}", self.reader_pda);
    }
}

impl Styled for ReaderRegisterOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let receipt = Receipt {
            headline: "reader registered".to_string(),
            facts: Vec::new(),
            rows: vec![
                Row::text("reader", &self.reader),
                Row::text("key scheme", &self.key_scheme),
                Row::text("algorithm", self.algorithm),
                Row::text("pda", &self.reader_pda),
            ],
        };
        receipt.to_text(theme)
    }
}

#[derive(Serialize)]
pub struct ReaderCloseOutput {
    pub reader: String,
    pub reader_pda: String,
}

impl CliOutput for ReaderCloseOutput {
    fn print_text(&self) {
        println!("reader:           {}", self.reader);
        println!("reader pda:       {}", self.reader_pda);
        println!("reader closed");
    }
}

impl Styled for ReaderCloseOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let receipt = Receipt {
            headline: "reader closed".to_string(),
            facts: Vec::new(),
            rows: vec![
                Row::text("reader", &self.reader),
                Row::text("pda", &self.reader_pda),
            ],
        };
        receipt.to_text(theme)
    }
}

/// Show the public half of the reader key, creating the key on first use.
pub fn run(ctx: &Context, key_scheme: Option<SignatureScheme>) -> Result<ReaderOutput> {
    let default_scheme = key_scheme.unwrap_or_else(|| ctx.default_key_scheme());
    let key = reader::load_with_default_scheme(default_scheme)?;

    Ok(ReaderOutput {
        reader: key.address().to_string(),
        key_scheme: key.scheme().as_str().to_string(),
        keypair: reader::default_path(),
    })
}

/// Register or update this machine's hybrid post-quantum encryption key on-chain.
pub async fn register(
    ctx: &Context,
    key_scheme: Option<SignatureScheme>,
) -> Result<ReaderRegisterOutput> {
    let _ = ctx.payer()?;
    let default_scheme = key_scheme.unwrap_or_else(|| ctx.default_key_scheme());
    let key = reader::load_with_default_scheme(default_scheme)?;
    let sdk = ctx.sdk()?;
    funding::ensure_reader_register_balance(ctx, &sdk, &key).await?;
    let pda = sdk
        .register_reader(&key)
        .await
        .map_err(|e| Error::Sdk(format!("register_reader: {e}")))?;

    Ok(ReaderRegisterOutput {
        reader: key.address().to_string(),
        key_scheme: key.scheme().as_str().to_string(),
        algorithm: READER_ALGORITHM_NAME,
        reader_pda: pda.to_string(),
        keypair: reader::default_path(),
    })
}

/// Close this machine's on-chain reader PDA and refund its rent.
pub async fn close(ctx: &Context) -> Result<ReaderCloseOutput> {
    close_with_path(ctx, &reader::default_path()).await
}

async fn close_with_path(ctx: &Context, path: &Path) -> Result<ReaderCloseOutput> {
    let key = reader::load_existing_at(path)?;
    let reader_addr = key.address();
    let sdk = ctx.sdk()?;
    sdk.close_reader(&key)
        .await
        .map_err(|e| match e {
            TapedriveError::ReaderNotRegistered(addr) => {
                Error::Other(format!("reader {addr} has no on-chain reader account registered to close"))
            }
            other => Error::Sdk(format!("close_reader: {other}")),
        })?;

    let (pda, _) = reader_pda(reader_addr, READER_ALG_MLKEM768_X25519);
    Ok(ReaderCloseOutput {
        reader: reader_addr.to_string(),
        reader_pda: pda.to_string(),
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

    // register and close outputs format styled receipts with reader and PDA addresses
    #[test]
    fn reader_receipts() {
        let reg = ReaderRegisterOutput {
            reader: "Reader111".to_string(),
            key_scheme: "ml-dsa-44".to_string(),
            algorithm: READER_ALGORITHM_NAME,
            reader_pda: "Pda111".to_string(),
            keypair: PathBuf::from("/tmp/reader.json"),
        };
        assert_eq!(
            lines(reg.styled(&Theme::bare())),
            [
                "  ✓ reader registered",
                "    reader      Reader111",
                "    key scheme  ml-dsa-44",
                "    algorithm   mlkem768-x25519",
                "    pda         Pda111",
            ]
        );

        let closed = ReaderCloseOutput {
            reader: "Reader111".to_string(),
            reader_pda: "Pda111".to_string(),
        };
        assert_eq!(
            lines(closed.styled(&Theme::bare())),
            [
                "  ✓ reader closed",
                "    reader  Reader111",
                "    pda     Pda111",
            ]
        );
    }

    // closing when no local reader key exists fails cleanly without creating a keypair file
    #[tokio::test]
    async fn close_missing_reader_key_does_not_create_file() {
        let root = std::env::temp_dir().join(format!(
            "tape-reader-close-missing-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).expect("create scratch");
        let missing = root.join("reader.json");
        let ctx = Context::load(
            Some("l".to_string()),
            None,
            Some(root.join("missing-wallet.json")),
            Some(root.join("missing-config.yaml")),
            None,
            crate::output::OutputFormat::Text,
            crate::ui::console::Console::detect(true),
            false,
        )
        .expect("load context");

        let err = match close_with_path(&ctx, &missing).await {
            Ok(_) => panic!("close should fail when no reader key exists"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("no reader key found"), "{err}");
        assert!(!missing.exists(), "close must not create a new reader key file");
        std::fs::remove_dir_all(&root).expect("clean scratch");
    }
}
