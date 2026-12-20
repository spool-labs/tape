//! `tape delete <track>` removes the file at a track from a tape, with the
//! chunk tracks of a large one, freeing its capacity. The tape stays after
//! its tracks go; `tape close` closes it.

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
pub struct DeleteOutput {
    pub tape_address: String,
    pub track_address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for DeleteOutput {
    fn print_text(&self) {
        println!("deleted track:    {}", self.track_address);
        println!("from tape:        {}", self.tape_address);
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

impl Styled for DeleteOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let mut rows = vec![
            Row::text("address", &self.track_address),
            Row::text("tape", &self.tape_address),
        ];
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        let receipt = Receipt {
            headline: "track deleted".to_string(),
            facts: Vec::new(),
            rows,
        };
        receipt.to_text(theme)
    }
}

pub async fn run(
    ctx: &Context,
    cassette_flag: Option<&Path>,
    track_address: &str,
) -> Result<DeleteOutput> {
    let cassette_path = ctx.require_cassette(cassette_flag)?;
    let tape_key = cassette::load(&cassette_path)?;
    let addr = Address::from_str(track_address)
        .map_err(|e| Error::Invalid(format!("invalid track address: {e}")))?;

    let sdk = ctx.sdk()?;
    let track = sdk.get_track(&addr).await?;
    // a large private file's manifest sits behind the read gate, so its delete presents direct operator mTLS
    let sdk = match track.is_private() {
        true => ctx.operator_sdk(&tape_key)?,
        false => sdk,
    };
    sdk.delete_object_as(&tape_key, addr).await?;

    let tape_address = tape_key.address().to_string();
    let explorer = ctx.explorer_account_url(&tape_address);

    Ok(DeleteOutput {
        tape_address,
        track_address: addr.to_string(),
        explorer,
    })
}
