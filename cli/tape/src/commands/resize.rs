//! `tape resize` — grow a tape's reserved capacity.

use std::path::PathBuf;

use clap::Args;
use ratatui::text::Text;
use serde::Serialize;
use tape_api::state::Tape;
use tape_core::types::StorageUnits;
use tape_core::types::coin::SOL;
use tape_sdk::tape::price::LAMPORTS_PER_SIGNATURE;

use crate::cassette;
use crate::commands::size::parse_size;
use crate::context::Context;
use crate::error::{Error, Result};
use crate::funding::Charge;
use crate::output::CliOutput;
use crate::ui::format::format_size;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Args)]
pub struct ResizeArgs {
    /// Add this much capacity. Accepts bytes or k/m/g suffixes.
    #[arg(long)]
    pub add: Option<String>,

    /// Grow to this total capacity. Accepts bytes or k/m/g suffixes.
    #[arg(long)]
    pub to: Option<String>,

    /// Show the cost and wallet balance without resizing.
    #[arg(long = "dry-run")]
    pub dry_run: bool,

    /// Target tape keypair. Falls back to the active tape set by `tape use`.
    #[arg(long = "tape")]
    pub tape: Option<PathBuf>,
}

#[derive(Serialize)]
pub struct ResizeOutput {
    pub address: String,
    pub added_bytes: u64,
    pub new_capacity_bytes: u64,
    #[serde(flatten)]
    pub charge: Charge,
    pub dry_run: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for ResizeOutput {
    fn print_text(&self) {
        println!("tape address:      {}", self.address);
        println!("added capacity:    {} bytes", self.added_bytes);
        println!("new capacity:      {} bytes", self.new_capacity_bytes);
        if self.dry_run {
            println!("cost:              {}", self.charge.cost_text());
            println!("wallet balance:    {}", self.charge.balance_text());
            if !self.charge.is_covered() {
                println!("                   not enough to pay for this resize");
            }
            println!("dry run:           nothing was resized");
        }
        if let Some(url) = &self.explorer {
            println!("explorer:          {url}");
        }
    }
}

impl Styled for ResizeOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let added = format_size(StorageUnits::from_bytes(self.added_bytes));
        let capacity = format_size(StorageUnits::from_bytes(self.new_capacity_bytes));
        let mut rows = vec![Row::text("address", &self.address), Row::text("capacity", &capacity)];
        let mut facts = vec![format!("{added} added")];
        let headline = match self.dry_run {
            true => "dry run",
            false => "tape resized",
        };
        if self.dry_run {
            rows.extend(self.charge.rows());
            facts.push("nothing was resized".to_string());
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

pub async fn run(ctx: &Context, args: ResizeArgs) -> Result<ResizeOutput> {
    let tape_path = ctx.require_cassette(args.tape.as_deref())?;
    let tape_key = cassette::load(&tape_path)?;
    let wallet = ctx.payer()?.address();
    let sdk = ctx.sdk()?;

    let current = sdk.get_tape(&tape_key.address()).await?;
    let extra_bytes = capacity_delta(&current, args.add.as_deref(), args.to.as_deref())?;
    let extra = StorageUnits::from_bytes(extra_bytes);

    let cost = sdk.estimate_extend_capacity_cost(&current, extra).await?;
    let charge = Charge::quote(sdk.rpc(), wallet, cost, SOL(LAMPORTS_PER_SIGNATURE)).await?;

    let mut output = ResizeOutput {
        address: tape_key.address().to_string(),
        added_bytes: extra_bytes,
        new_capacity_bytes: current.capacity.to_bytes().saturating_add(extra_bytes),
        charge,
        dry_run: args.dry_run,
        explorer: None,
    };
    if args.dry_run {
        return Ok(output);
    }
    output.charge.ensure_covered(ctx.faucet_url())?;

    let tape = sdk.extend_capacity(&tape_key.address(), extra).await?;

    output.new_capacity_bytes = tape.capacity.to_bytes();
    output.explorer = ctx.explorer_account_url(&output.address);
    Ok(output)
}

fn capacity_delta(current: &Tape, add: Option<&str>, to: Option<&str>) -> Result<u64> {
    let extra_bytes = match (add, to) {
        (Some(size), None) => parse_size(size)?,
        (None, Some(size)) => {
            let target = parse_size(size)?;
            let current_capacity = current.capacity.to_bytes();
            if target <= current_capacity {
                return Err(Error::Invalid(format!(
                    "--to must be larger than current capacity ({current_capacity} bytes)"
                )));
            }
            target - current_capacity
        }
        (Some(_), Some(_)) => {
            return Err(Error::Invalid("pass either --add or --to, not both".into()));
        }
        (None, None) => {
            return Err(Error::Invalid("pass --add <SIZE> or --to <SIZE>".into()));
        }
    };

    if extra_bytes == 0 {
        return Err(Error::Invalid("capacity delta must be > 0".into()));
    }
    Ok(extra_bytes)
}
