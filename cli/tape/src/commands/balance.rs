//! `tape balance` — print SOL + TAPE balance of the active wallet.

use ratatui::text::Text;
use serde::Serialize;
use tape_core::types::coin::{SOL, TAPE};
use tape_sdk::balance::{sol_balance_of, tape_balance_of};

use crate::cluster;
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub faucet: Option<String>,
}

impl CliOutput for BalanceOutput {
    fn print_text(&self) {
        println!("pubkey:  {}", self.pubkey);
        println!("rpc:     {}", self.rpc);
        println!("sol:     {:.9}  ({} lamports)", self.sol, self.lamports);
        println!("tape:    {:.9}  ({} flux)", self.tape, self.flux);
        if let Some(faucet) = &self.faucet {
            println!("faucet:  {faucet}");
        }
    }
}

impl Styled for BalanceOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let sol = group_amount(&SOL(self.lamports).as_string());
        let tape = group_amount(&TAPE(self.flux).as_string());
        let mut rows = vec![
            Row::text("address", &self.pubkey),
            Row::text("rpc", &self.rpc),
        ];
        if let Some(faucet) = &self.faucet {
            rows.push(Row::text("faucet", faucet));
        }
        let receipt = Receipt {
            headline: "wallet".to_string(),
            facts: vec![format!("{sol} SOL"), format!("{tape} TAPE")],
            rows,
        };
        receipt.to_view(theme)
    }
}

fn build_output(
    pubkey: String,
    rpc_endpoints: &[String],
    lamports: u64,
    flux: u64,
) -> BalanceOutput {
    let faucet = (lamports == 0 || flux == 0)
        .then(|| cluster::faucet_url_for_endpoints(rpc_endpoints).map(str::to_string))
        .flatten();
    BalanceOutput {
        pubkey,
        rpc: rpc_endpoints.first().cloned().unwrap_or_default(),
        lamports,
        sol: lamports as f64 / LAMPORTS_PER_SOL,
        flux,
        tape: flux as f64 / TAPE_UNIT,
        faucet,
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

    Ok(build_output(
        wallet.to_string(),
        &ctx.rpc_endpoints,
        lamports,
        flux,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn styled_lines(out: &BalanceOutput) -> Vec<String> {
        out.styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|line| line.to_string().trim_end().to_string())
            .collect()
    }

    #[test]
    fn faucet_shown_when_sol_or_tape_is_zero_on_known_cluster() {
        let edgenet = vec![cluster::TAPEDRIVE_EDGENET.to_string()];

        let zero_both = build_output("Wallet111".into(), &edgenet, 0, 0);
        assert_eq!(zero_both.faucet.as_deref(), Some(cluster::EDGENET_FAUCET_URL));
        let json = serde_json::to_value(&zero_both).expect("serialize json");
        assert_eq!(json["faucet"], cluster::EDGENET_FAUCET_URL);
        let lines = styled_lines(&zero_both);
        assert!(
            lines.iter().any(|l| l.contains("faucet") && l.contains(cluster::EDGENET_FAUCET_URL)),
            "{lines:?}"
        );

        let zero_tape = build_output("Wallet111".into(), &edgenet, 1_000_000_000, 0);
        assert_eq!(zero_tape.faucet.as_deref(), Some(cluster::EDGENET_FAUCET_URL));

        let devnet = vec![cluster::TAPEDRIVE_DEVNET.to_string()];
        let zero_sol_devnet = build_output("Wallet111".into(), &devnet, 0, 1_000_000_000);
        assert_eq!(
            zero_sol_devnet.faucet.as_deref(),
            Some(cluster::DEVNET_FAUCET_URL)
        );
    }

    #[test]
    fn faucet_omitted_when_funded_or_on_localhost() {
        let edgenet = vec![cluster::TAPEDRIVE_EDGENET.to_string()];
        let funded = build_output("Wallet111".into(), &edgenet, 1_000_000_000, 5_000_000_000);
        assert_eq!(funded.faucet, None);
        let json = serde_json::to_value(&funded).expect("serialize json");
        assert!(json.get("faucet").is_none());
        let lines = styled_lines(&funded);
        assert!(lines.iter().all(|l| !l.contains("faucet")), "{lines:?}");

        let local = vec![cluster::LOCALHOST.to_string()];
        let zero_local = build_output("Wallet111".into(), &local, 0, 0);
        assert_eq!(zero_local.faucet, None);
        let local_lines = styled_lines(&zero_local);
        assert!(local_lines.iter().all(|l| !l.contains("faucet")), "{local_lines:?}");
    }
}
