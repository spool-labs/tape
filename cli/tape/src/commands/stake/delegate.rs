//! `tape stake delegate` — delegate TAPE to a node's staking pool.

use std::path::PathBuf;

use clap::Args;
use ratatui::text::Text;
use serde::Serialize;
use tape_api::state::Stake;
use tape_api::utils::ata;
use tape_core::types::coin::{SOL, TAPE};
use tape_rpc::{Rpc, RpcError};
use tape_sdk::balance::{get_rent, rent_exempt_minimum};
use tape_sdk::keys::stake_key::StakeKey;
use tape_sdk::tape::price::LAMPORTS_PER_SIGNATURE;
use tape_sdk::SignatureScheme;

use crate::commands::stake::{
    check_overwrite_guard, default_stake_path, load_stake_key, parse_tape_amount,
    resolve_pool_address, save_stake_key, SPL_TOKEN_ACCOUNT_LEN,
};
use crate::config;
use crate::context::Context;
use crate::error::{Error, Result};
use crate::funding::Charge;
use crate::keys::key_scheme_value_parser;
use crate::output::CliOutput;
use crate::style;
use crate::ui::format::group_amount;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Args)]
pub struct DelegateArgs {
    /// Target node/pool address (node PDA or node authority public key).
    #[arg(long = "pool", value_name = "ADDRESS")]
    pub pool: String,

    /// Amount of TAPE to delegate (fractional values allowed, e.g. `100` or `12.5`).
    #[arg(long = "amount", value_name = "TAPE")]
    pub amount: String,

    /// Existing stake keypair file to use (must not have an active on-chain stake account).
    #[arg(long = "stake", value_name = "PATH")]
    pub stake: Option<PathBuf>,

    /// Where to save the new stake keypair. Defaults to `~/.tape/stakes/<stake-address>.json`.
    #[arg(long = "out", value_name = "PATH", conflicts_with = "stake")]
    pub out: Option<PathBuf>,

    /// Signature scheme for the new stake keypair. Defaults to the payer wallet's scheme.
    #[arg(
        long = "key-scheme",
        value_name = "SCHEME",
        conflicts_with = "stake",
        ignore_case = true,
        value_parser = key_scheme_value_parser()
    )]
    pub key_scheme: Option<SignatureScheme>,

    /// Replace an existing keypair file at `--out`.
    #[arg(long, conflicts_with = "stake")]
    pub overwrite: bool,
}

#[derive(Serialize)]
pub struct DelegateOutput {
    pub stake_address: String,
    pub authority: String,
    pub pool: String,
    pub amount_flux: u64,
    pub amount_tape: String,
    pub activation_epoch: u64,
    pub key_scheme: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for DelegateOutput {
    fn print_text(&self) {
        println!("stake address:    {}", style::id(&self.stake_address));
        println!("authority:        {}", self.authority);
        println!("pool:             {}", self.pool);
        println!("amount:           {} TAPE ({} flux)", self.amount_tape, self.amount_flux);
        println!("activation epoch: {}", self.activation_epoch);
        println!("key scheme:       {}", self.key_scheme);
        println!("keypair:          {}", self.path);
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

impl Styled for DelegateOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let amount = group_amount(&self.amount_tape);
        let mut rows = vec![
            Row::text("address", &self.stake_address),
            Row::text("authority", &self.authority),
            Row::text("pool", &self.pool),
            Row::text("activation epoch", &self.activation_epoch.to_string()),
            Row::text("key scheme", &self.key_scheme),
            Row::text("keypair", &self.path),
        ];
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        let receipt = Receipt {
            headline: "stake delegated".to_string(),
            facts: vec![format!("{amount} TAPE")],
            rows,
        };
        receipt.to_text(theme)
    }
}

pub async fn run_delegate(ctx: &Context, args: DelegateArgs) -> Result<DelegateOutput> {
    let amount = parse_tape_amount(&args.amount)?;
    let payer = ctx.payer()?;
    let wallet = payer.address();
    let sdk = ctx.sdk()?;
    let rpc = sdk.rpc();

    let pool = resolve_pool_address(rpc, &args.pool).await?;

    let (stake_key, path, is_new_key) = match &args.stake {
        Some(stake_path) => {
            let expanded = config::expand(stake_path);
            let key = load_stake_key(&expanded)?;
            match rpc.get_stake(&key.authority()).await {
                Ok(_) => {
                    return Err(Error::Invalid(format!(
                        "stake account {} is already active on-chain; omit `--stake` to create a \
                         new stake account (or use `tape stake merge` to combine stakes with the \
                         same activation epoch)",
                        key.address()
                    )));
                }
                Err(RpcError::AccountNotFound(_)) => {}
                Err(err) => return Err(Error::Rpc(err)),
            }
            (key, expanded, false)
        }
        None => {
            if let Some(out) = &args.out {
                check_overwrite_guard(&config::expand(out), args.overwrite)?;
            }
            let scheme = args.key_scheme.unwrap_or_else(|| ctx.default_key_scheme());
            let key = StakeKey::generate(scheme).map_err(|e| Error::Keypair(e.to_string()))?;
            let path = args
                .out
                .map(|p| config::expand(&p))
                .unwrap_or_else(|| default_stake_path(&key));
            check_overwrite_guard(&path, args.overwrite)?;
            (key, path, true)
        }
    };

    // Quote TAPE + SOL rent and fees before writing any keypair or sending a tx.
    let rent = get_rent(rpc).await.unwrap_or_default();
    let stake_pda_rent = rent_exempt_minimum(&rent, Stake::get_size())?.lamports();
    let token_account_rent = rent_exempt_minimum(&rent, SPL_TOKEN_ACCOUNT_LEN)?.lamports();
    let ata_exists = if is_new_key {
        false
    } else {
        rpc.rpc()
            .get_account(&ata(&stake_key.authority()))
            .await
            .is_ok()
    };
    let ata_rent = if ata_exists { 0 } else { token_account_rent };
    let sig_count: u64 = if wallet == stake_key.authority() { 1 } else { 2 };
    let tx_fee = sig_count
        .saturating_mul(LAMPORTS_PER_SIGNATURE)
        .saturating_add(rpc.priority_fee().unwrap_or(0));
    let estimated_lamports = SOL(stake_pda_rent
        .saturating_add(token_account_rent)
        .saturating_add(ata_rent)
        .saturating_add(tx_fee));

    let charge = Charge::quote(rpc, wallet, amount, estimated_lamports).await?;
    charge.ensure_covered(ctx.faucet_url())?;

    // Persist new stake key before submitting so control of staked TAPE is never lost.
    if is_new_key {
        save_stake_key(&stake_key, &path)?;
    }

    sdk.stake_with_pool(&stake_key, pool, amount).await?;

    let activation_epoch = match rpc.get_stake(&stake_key.authority()).await {
        Ok(live) => live.inner.activation_epoch.as_u64(),
        Err(_) => {
            let current = rpc
                .get_system()
                .await
                .map(|s| s.current_epoch.as_u64())
                .unwrap_or(0);
            if current == 0 { 0 } else { current + 2 }
        }
    };

    let pool_str = pool.to_string();
    let explorer = ctx.explorer_account_url(&pool_str);

    Ok(DelegateOutput {
        stake_address: stake_key.address().to_string(),
        authority: stake_key.authority().to_string(),
        pool: pool_str,
        amount_flux: amount.flux(),
        amount_tape: TAPE(amount.flux()).as_string(),
        activation_epoch,
        key_scheme: stake_key.scheme().as_str().to_string(),
        path: path.display().to_string(),
        explorer,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delegate_receipt_and_json_fields() {
        let out = DelegateOutput {
            stake_address: "Stake111".to_string(),
            authority: "Auth111".to_string(),
            pool: "Pool111".to_string(),
            amount_flux: 12_500_000_000,
            amount_tape: "12.5".to_string(),
            activation_epoch: 44,
            key_scheme: "ml-dsa-44".to_string(),
            path: "/tmp/stakes/Stake111.json".to_string(),
            explorer: Some("https://explorer.tape.network/account/Pool111".to_string()),
        };

        let json = serde_json::to_value(&out).expect("serialize");
        assert_eq!(json["stake_address"], "Stake111");
        assert_eq!(json["pool"], "Pool111");
        assert_eq!(json["amount_flux"], 12_500_000_000u64);
        assert_eq!(json["amount_tape"], "12.5");
        assert_eq!(json["activation_epoch"], 44);
        assert_eq!(json["key_scheme"], "ml-dsa-44");
        assert_eq!(json["explorer"], "https://explorer.tape.network/account/Pool111");

        let lines: Vec<String> = out
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(lines[0], "  ✓ stake delegated   12.5 TAPE");
        assert!(lines.iter().any(|l| l.contains("pool") && l.contains("Pool111")));
        assert!(lines.iter().any(|l| l.contains("activation epoch") && l.contains("44")));
        assert!(lines.iter().any(|l| l.contains("explorer") && l.contains("Pool111")));
    }
}
