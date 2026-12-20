//! Runs `tape object rm`

use std::path::Path;

use ratatui::text::Text;
use serde::Serialize;

use tape_sdk::error::TapedriveError;
use tape_sdk::keys::tape_key::TapeKey;

use crate::context::Context;
use crate::error::Result;
use crate::output::CliOutput;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;
use super::bucket::{is_private_tape, validate_name};

#[derive(Serialize)]
pub struct RemoveOutput {
    pub bucket_address: String,
    pub name: String,
    pub removed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for RemoveOutput {
    fn print_text(&self) {
        println!("removed object:   {}", self.name);
        println!("bucket address:   {}", self.bucket_address);
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

impl Styled for RemoveOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let mut rows = Vec::new();
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        let receipt = Receipt {
            headline: self.name.to_string(),
            facts: vec!["deleted".to_string()],
            rows,
        };
        receipt.to_text(theme)
    }
}

pub async fn run_remove(ctx: &Context, name: String, tape: Option<&Path>) -> Result<RemoveOutput> {
    validate_name(&name)?;
    let path = ctx.require_cassette(tape)?;
    let key = ctx.load_cassette(&path)?;
    remove_object(ctx, &key, &name).await?;

    let bucket_address = key.address().to_string();
    let explorer = ctx.explorer_account_url(&bucket_address);

    Ok(RemoveOutput {
        bucket_address,
        name,
        removed: true,
        explorer,
    })
}

/// Delete a bare name: the private object on a private tape, else the public one, and the private one when there is none
///
/// A large private object's manifest sits behind the read gate, so its
/// delete goes through a client that reads as the owner.
async fn remove_object(ctx: &Context, key: &TapeKey, name: &str) -> Result<()> {
    let sdk = ctx.sdk()?;
    if !is_private_tape(&sdk, &key.address()).await? {
        match sdk.delete_object(key, name).await {
            Ok(()) => return Ok(()),
            Err(TapedriveError::NotFound) => {}
            Err(error) => return Err(error.into()),
        }
    }

    let sdk = ctx.operator_sdk(key)?;
    sdk.delete_private_object(key, name.as_bytes()).await?;
    Ok(())
}
