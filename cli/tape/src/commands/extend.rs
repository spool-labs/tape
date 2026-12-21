//! `tape extend` — add more epochs to a tape's reservation.

use std::path::PathBuf;

use chrono::Utc;
use clap::Args;
use ratatui::text::Text;
use serde::Serialize;
use tape_core::types::coin::SOL;
use tape_core::types::EpochNumber;
use tape_sdk::tape::price::LAMPORTS_PER_SIGNATURE;

use crate::cassette;
use crate::context::Context;
use crate::epoch_clock::{EpochClock, Expiry};
use crate::error::{Error, Result};
use crate::funding::Charge;
use crate::output::CliOutput;
use crate::span::parse_span;
use crate::ui::format::format_count;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Args)]
pub struct ExtendArgs {
    /// Number of epochs to add. A new expiry more than 127 epochs away is
    /// rounded up, by at most 4% of its distance, and none goes past the
    /// network's longest reservation.
    #[arg(long, conflicts_with = "duration")]
    pub epochs: Option<u64>,

    /// Add at least this much time instead of a number of epochs, e.g. 7d,
    /// 4w, 6m or 1y, where m is months.
    #[arg(long)]
    pub duration: Option<String>,

    /// Show the cost, new expiry, and wallet balance without extending.
    #[arg(long = "dry-run")]
    pub dry_run: bool,

    /// Target tape keypair. Falls back to the active tape set by `tape use`.
    #[arg(long = "tape")]
    pub tape: Option<PathBuf>,
}

#[derive(Serialize)]
pub struct ExtendOutput {
    pub address: String,
    pub added_epochs: u64,
    pub new_expiry_epoch: u64,
    #[serde(flatten)]
    pub expiry: Expiry,
    #[serde(flatten)]
    pub charge: Charge,
    pub dry_run: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for ExtendOutput {
    fn print_text(&self) {
        println!("tape address:     {}", self.address);
        println!("added epochs:     {}", self.added_epochs);
        println!("new expiry epoch: {}", self.new_expiry_epoch);
        println!("epoch duration:   {}", self.expiry.epoch_length());
        println!("expires:          {}", self.expiry.describe(Utc::now()));
        if self.dry_run {
            println!("cost:             {}", self.charge.cost_text());
            println!("wallet balance:   {}", self.charge.balance_text());
            if !self.charge.is_covered() {
                println!("                  not enough to pay for this extension");
            }
            println!("dry run:          nothing was extended");
        }
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

impl Styled for ExtendOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let mut rows = vec![
            Row::text("address", &self.address),
            Row::text("expires", &self.expiry.describe(Utc::now())),
        ];
        let mut facts = vec![format!("{} epochs", format_count(self.added_epochs as usize))];
        let headline = match self.dry_run {
            true => "dry run",
            false => "tape extended",
        };
        if self.dry_run {
            rows.extend(self.charge.rows());
            facts.push("nothing was extended".to_string());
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

pub async fn run(ctx: &Context, args: ExtendArgs) -> Result<ExtendOutput> {
    let cassette_path = ctx.require_cassette(args.tape.as_deref())?;
    let tape_key = cassette::load(&cassette_path)?;
    let wallet = ctx.payer()?.address();
    let sdk = ctx.sdk()?;

    let tape = sdk.get_tape(&tape_key.address()).await?;
    let clock = EpochClock::load(sdk.rpc()).await?;
    if clock.current >= tape.expiry_epoch {
        return Err(Error::Invalid(format!(
            "tape expired at epoch {} and can no longer be extended",
            tape.expiry_epoch.as_u64()
        )));
    }

    let epochs = match (args.epochs, args.duration.as_deref()) {
        (Some(0), _) => return Err(Error::Invalid("--epochs must be > 0".into())),
        (Some(epochs), _) => epochs,
        (None, Some(duration)) => clock.epochs_extending(parse_span(duration)?),
        (None, None) => return Err(Error::Invalid("pass --epochs or --duration".into())),
    };

    let cost = sdk.estimate_extend_expiry_cost(&tape, epochs).await?;
    let charge = Charge::quote(sdk.rpc(), wallet, cost, SOL(LAMPORTS_PER_SIGNATURE)).await?;

    // The expiry `extend_expiry` gets: rounded up to a schedule row, and no
    // later than the network's longest reservation.
    let archive = sdk.rpc().get_archive().await?;
    let requested = tape.expiry_epoch.saturating_add(EpochNumber(epochs));
    let new_expiry = archive
        .expiry_for(requested)
        .map_err(Error::from_schedule_error)?;
    if new_expiry <= tape.expiry_epoch {
        return Err(Error::Invalid(format!(
            "tape already runs to epoch {}, the longest reservation the network takes",
            tape.expiry_epoch.as_u64()
        )));
    }

    let old_expiry = tape.expiry_epoch;
    let mut output = ExtendOutput {
        address: tape_key.address().to_string(),
        added_epochs: new_expiry.saturating_sub(old_expiry).as_u64(),
        new_expiry_epoch: new_expiry.as_u64(),
        expiry: clock.expiry(new_expiry),
        charge,
        dry_run: args.dry_run,
        explorer: None,
    };
    if args.dry_run {
        return Ok(output);
    }
    output.charge.ensure_covered(ctx.faucet_url())?;

    let tape = sdk.extend_expiry(&tape_key.address(), epochs).await?;

    output.added_epochs = tape.expiry_epoch.saturating_sub(old_expiry).as_u64();
    output.new_expiry_epoch = tape.expiry_epoch.as_u64();
    output.expiry = clock.expiry(tape.expiry_epoch);
    output.explorer = ctx.explorer_account_url(&output.address);
    Ok(output)
}
