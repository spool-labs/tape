//! `tape delegate <address>` — set the tape's write delegate.

use std::path::Path;
use std::str::FromStr;

use ratatui::text::Text;
use serde::Serialize;
use tape_crypto::address::Address;

use crate::cassette;
use crate::context::Context;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Serialize)]
pub struct DelegateOutput {
    pub tape_address: String,
    pub delegate: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for DelegateOutput {
    fn print_text(&self) {
        println!("tape address:     {}", self.tape_address);
        println!("delegate:         {}", self.delegate);
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

impl Styled for DelegateOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let mut rows = vec![
            Row::text("delegate", &self.delegate),
            Row::text("tape", &self.tape_address),
        ];
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        let receipt = Receipt {
            headline: "delegate set".to_string(),
            facts: Vec::new(),
            rows,
        };
        receipt.to_text(theme)
    }
}

pub async fn run(
    ctx: &Context,
    cassette_flag: Option<&Path>,
    delegate: &str,
) -> Result<DelegateOutput> {
    let cassette_path = ctx.require_cassette(cassette_flag)?;
    let tape_key = cassette::load(&cassette_path)?;
    let delegate_addr = Address::from_str(delegate)
        .map_err(|e| Error::Invalid(format!("invalid delegate address: {e}")))?;

    let sdk = ctx.sdk()?;
    sdk.set_tape_delegate(&tape_key, delegate_addr).await?;

    let tape_address = tape_key.address().to_string();
    let explorer = ctx.explorer_account_url(&tape_address);

    Ok(DelegateOutput {
        tape_address,
        delegate: delegate_addr.to_string(),
        explorer,
    })
}
