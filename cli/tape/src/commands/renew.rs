//! `tape renew` — reserve an expired tape again under its tape number.

use std::path::PathBuf;

use chrono::Utc;
use clap::Args;
use ratatui::text::Text;
use serde::Serialize;
use tape_core::types::coin::SOL;
use tape_core::types::{EpochNumber, StorageUnits};
use tape_sdk::tape::price::LAMPORTS_PER_SIGNATURE;

use crate::cassette;
use crate::commands::create::{parse_capacity, resolve_epochs};
use crate::context::Context;
use crate::epoch_clock::{EpochClock, Expiry};
use crate::error::{Error, Result};
use crate::funding::Charge;
use crate::output::CliOutput;
use crate::ui::format::format_size;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

/// `renew` is signed by the payer and the tape key.
const RENEW_SIGNATURES: u64 = 2;

#[derive(Args)]
pub struct RenewArgs {
    /// Reserved storage capacity. Accepts bytes or k/m/g suffixes. Defaults
    /// to the capacity the tape had.
    #[arg(long)]
    pub capacity: Option<String>,

    /// Number of epochs to reserve, counting the current one. An expiry more
    /// than 127 epochs away is rounded up, by at most 4% of the length, and
    /// none goes past the network's longest reservation.
    #[arg(long, conflicts_with = "duration")]
    pub epochs: Option<u64>,

    /// Reserve for at least this long from now instead of a number of
    /// epochs, e.g. 7d, 4w, 6m or 1y, where m is months. With neither flag
    /// the tape is renewed for one year.
    #[arg(long)]
    pub duration: Option<String>,

    /// Show the cost, expiry, and wallet balance without renewing.
    #[arg(long = "dry-run")]
    pub dry_run: bool,

    /// Target tape keypair. Falls back to the active tape set by `tape use`.
    #[arg(long = "tape")]
    pub tape: Option<PathBuf>,
}

#[derive(Serialize)]
pub struct RenewOutput {
    pub address: String,
    pub id: u64,
    pub capacity_bytes: u64,
    pub active_epoch: u64,
    pub expiry_epoch: u64,
    #[serde(flatten)]
    pub expiry: Expiry,
    #[serde(flatten)]
    pub charge: Charge,
    pub dry_run: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for RenewOutput {
    fn print_text(&self) {
        println!("tape address:     {}", self.address);
        println!("tape number:      {}", self.id);
        println!("capacity:         {} bytes", self.capacity_bytes);
        println!(
            "epochs:           active={} expiry={}",
            self.active_epoch, self.expiry_epoch
        );
        println!("epoch duration:   {}", self.expiry.epoch_length());
        println!("expires:          {}", self.expiry.describe(Utc::now()));
        if self.dry_run {
            println!("cost:             {}", self.charge.cost_text());
            println!("wallet balance:   {}", self.charge.balance_text());
            if !self.charge.is_covered() {
                println!("                  not enough to pay for this tape");
            }
            println!("dry run:          nothing was renewed");
        }
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

impl Styled for RenewOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let capacity = StorageUnits::from_bytes(self.capacity_bytes);
        let mut rows = vec![
            Row::text("address", &self.address),
            Row::tape("tape", StorageUnits::from_bytes(0), capacity),
            Row::text("expires", &self.expiry.describe(Utc::now())),
        ];
        let mut facts = vec![format_size(capacity)];
        let headline = match self.dry_run {
            true => "dry run",
            false => "tape renewed",
        };
        if self.dry_run {
            rows.extend(self.charge.rows());
            facts.push("nothing was renewed".to_string());
        }
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        let receipt = Receipt { headline: headline.to_string(), facts, rows };
        if self.dry_run {
            receipt.to_view(theme)
        } else {
            receipt.to_text(theme)
        }
    }
}

pub async fn run(ctx: &Context, args: RenewArgs) -> Result<RenewOutput> {
    let cassette_path = ctx.require_cassette(args.tape.as_deref())?;
    let tape_key = cassette::load(&cassette_path)?;
    let address = tape_key.address();
    let wallet = ctx.payer()?.address();
    let sdk = ctx.sdk()?;

    let tape = sdk.get_tape(&address).await?;
    let clock = EpochClock::load(sdk.rpc()).await?;
    if !tape.is_expired(clock.current) {
        return Err(Error::Invalid(format!(
            "tape is reserved until epoch {}; `tape extend` adds time to it",
            tape.expiry_epoch.as_u64()
        )));
    }

    let capacity = match args.capacity.as_deref() {
        Some(spec) => parse_capacity(spec)?,
        None => tape.capacity,
    };
    let epochs = resolve_epochs(&clock, args.epochs, args.duration.as_deref())?;

    let cost = sdk.estimate_cost(capacity, epochs).await?;
    let lamports = SOL(RENEW_SIGNATURES * LAMPORTS_PER_SIGNATURE);
    let charge = Charge::quote(sdk.rpc(), wallet, cost, lamports).await?;

    // The expiry `renew_tape` gets: rounded up to a schedule row, and no
    // later than the network's longest reservation.
    let archive = sdk.rpc().get_archive().await?;
    let requested = clock.current.saturating_add(EpochNumber(epochs));
    let expiry_epoch = archive
        .expiry_for(requested)
        .map_err(Error::from_schedule_error)?;

    let mut output = RenewOutput {
        address: address.to_string(),
        id: tape.id.as_u64(),
        capacity_bytes: capacity.to_bytes(),
        active_epoch: clock.current.as_u64(),
        expiry_epoch: expiry_epoch.as_u64(),
        expiry: clock.expiry(expiry_epoch),
        charge,
        dry_run: args.dry_run,
        explorer: None,
    };
    if args.dry_run {
        return Ok(output);
    }
    output.charge.ensure_covered(ctx.faucet_url())?;

    let tape = sdk.renew_tape(&tape_key, capacity, epochs).await?;

    output.capacity_bytes = tape.capacity.to_bytes();
    output.active_epoch = tape.active_epoch.as_u64();
    output.expiry_epoch = tape.expiry_epoch.as_u64();
    output.expiry = clock.expiry(tape.expiry_epoch);
    output.explorer = ctx.explorer_account_url(&output.address);
    Ok(output)
}
