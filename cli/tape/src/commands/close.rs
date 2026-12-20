//! `tape close` — close a tape. Its tracks go and its tape number is given up.

use std::path::PathBuf;

use clap::Args;
use ratatui::text::Text;
use serde::Serialize;
use tape_core::types::StorageUnits;
use tape_core::types::coin::SOL;
use tape_sdk::balance::sol_balance_of;

use crate::cassette;
use crate::context::Context;
use crate::epoch_clock::EpochClock;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::ui::format::{format_count, format_size};
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Args)]
pub struct CloseArgs {
    /// Close the tape. Without this the command shows what would go and
    /// changes nothing.
    #[arg(long = "yes")]
    pub is_confirmed: bool,

    /// Target tape keypair. Falls back to the active tape set by `tape use`.
    #[arg(long = "tape")]
    pub tape: Option<PathBuf>,
}

#[derive(Serialize)]
pub struct CloseOutput {
    pub address: String,
    pub id: u64,
    pub tracks: u64,
    pub used_bytes: u64,
    pub rent_lamports: u64,
    pub closed: bool,
}

impl CliOutput for CloseOutput {
    fn print_text(&self) {
        let rent = SOL(self.rent_lamports).as_string();
        println!("tape address:     {}", self.address);
        println!("tape number:      {}", self.id);
        println!("tracks:           {}", self.tracks);
        println!("used:             {} bytes", self.used_bytes);
        if self.closed {
            println!("rent returned:    {rent} SOL");
            println!("closed:           the tape and its tracks are gone");
        } else {
            println!("rent to return:   {rent} SOL");
            println!("dry run:          nothing was closed; pass --yes to close the tape");
        }
    }
}

impl Styled for CloseOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let tracks = format!("{} tracks", format_count(self.tracks as usize));
        let used = format_size(StorageUnits::from_bytes(self.used_bytes));
        let rent = SOL(self.rent_lamports).as_string();
        let mut rows = vec![Row::text("address", &self.address)];
        if self.closed {
            rows.push(Row::text("rent", &format!("{rent} SOL returned")));
            let facts = vec![format!("{tracks} deleted"), used];
            return Receipt { headline: "tape closed".to_string(), facts, rows }.to_text(theme);
        }

        rows.push(Row::text("holds", &format!("{tracks}, {used}")));
        rows.push(Row::text("rent", &format!("{rent} SOL to return")));
        rows.push(Row::text("confirm", "pass --yes to close the tape"));
        let facts = vec!["nothing was closed".to_string()];
        Receipt { headline: "dry run".to_string(), facts, rows }.to_view(theme)
    }
}

pub async fn run(ctx: &Context, args: CloseArgs) -> Result<CloseOutput> {
    let cassette_path = ctx.require_cassette(args.tape.as_deref())?;
    let tape_key = cassette::load(&cassette_path)?;
    let address = tape_key.address();
    let sdk = ctx.sdk()?;

    let tape = sdk
        .get_tape(&address)
        .await
        .map_err(|e| Error::Sdk(format!("get_tape: {e}")))?;
    let clock = EpochClock::load(sdk.rpc()).await?;
    if tape.is_immutable() && !tape.is_expired(clock.current) {
        return Err(Error::Invalid(format!(
            "tape is immutable and can be closed once it expires, at epoch {}",
            tape.expiry_epoch.as_u64()
        )));
    }
    let rent = sol_balance_of(sdk.rpc(), &address)
        .await
        .map_err(|e| Error::Sdk(format!("tape rent: {e}")))?;

    if args.is_confirmed {
        sdk.close_tape(&tape_key)
            .await
            .map_err(|e| Error::Sdk(format!("close_tape: {e}")))?;
    }

    Ok(CloseOutput {
        address: address.to_string(),
        id: tape.id.as_u64(),
        tracks: tape.tracks.num_tracks(),
        used_bytes: tape.used.to_bytes(),
        rent_lamports: rent.lamports(),
        closed: args.is_confirmed,
    })
}
