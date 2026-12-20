//! `tape revoke` — remove the tape's current write delegate.

use std::path::Path;

use ratatui::text::Text;
use serde::Serialize;

use crate::cassette;
use crate::context::Context;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Serialize)]
pub struct RevokeOutput {
    pub tape_address: String,
}

impl CliOutput for RevokeOutput {
    fn print_text(&self) {
        println!("revoked delegate on tape: {}", self.tape_address);
    }
}

impl Styled for RevokeOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let receipt = Receipt {
            headline: "delegate removed".to_string(),
            facts: Vec::new(),
            rows: vec![Row::text("tape", &self.tape_address)],
        };
        receipt.to_text(theme)
    }
}

pub async fn run(ctx: &Context, cassette_flag: Option<&Path>) -> Result<RevokeOutput> {
    let cassette_path = ctx.require_cassette(cassette_flag)?;
    let tape_key = cassette::load(&cassette_path)?;

    let sdk = ctx.sdk()?;
    sdk.revoke_tape_delegate(&tape_key)
        .await
        .map_err(|e| Error::Sdk(format!("revoke_tape_delegate: {e}")))?;

    Ok(RevokeOutput {
        tape_address: tape_key.address().to_string(),
    })
}
