//! `tape balance` — print SOL + TAPE balance of the active wallet.

use ratatui::text::Text;
use serde::Serialize;
use tape_core::types::coin::{SOL, TAPE};
use tape_sdk::balance::{sol_balance_of, tape_balance_of};

use crate::context::Context;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::ui::format::group_amount;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

const LAMPORTS_PER_SOL: f64 = 1_000_000_000.0;
const TAPE_UNIT: f64 = 1_000_000_000.0;

#[derive(Serialize)]
pub struct BalanceOutput {
    pub pubkey: String,
    /// The RPC the CLI tries first
    pub rpc: String,
    pub lamports: u64,
    pub sol: f64,
    pub flux: u64,
    pub tape: f64,
}

impl CliOutput for BalanceOutput {
    fn print_text(&self) {
        println!("pubkey:  {}", self.pubkey);
        println!("rpc:     {}", self.rpc);
        println!("sol:     {:.9}  ({} lamports)", self.sol, self.lamports);
        println!("tape:    {:.9}  ({} flux)", self.tape, self.flux);
    }
}

impl Styled for BalanceOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let sol = group_amount(&SOL(self.lamports).as_string());
        let tape = group_amount(&TAPE(self.flux).as_string());
        let receipt = Receipt {
            headline: "wallet".to_string(),
            facts: vec![format!("{sol} SOL"), format!("{tape} TAPE")],
            rows: vec![
                Row::text("address", &self.pubkey),
                Row::text("rpc", &self.rpc),
            ],
        };
        receipt.to_view(theme)
    }
}

pub async fn run(ctx: &Context) -> Result<BalanceOutput> {
    let wallet = ctx.payer()?.address();
    let rpc = ctx.rpc_client()?;

    let lamports = sol_balance_of(&rpc, &wallet)
        .await
        .map_err(|e| Error::Other(e.to_string()))?
        .lamports();
    let flux = tape_balance_of(&rpc, &wallet)
        .await
        .map_err(|e| Error::Other(e.to_string()))?
        .flux();

    Ok(BalanceOutput {
        pubkey: wallet.to_string(),
        rpc: ctx.rpc_endpoints.first().cloned().unwrap_or_default(),
        lamports,
        sol: lamports as f64 / LAMPORTS_PER_SOL,
        flux,
        tape: flux as f64 / TAPE_UNIT,
    })
}
