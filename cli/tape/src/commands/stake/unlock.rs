//! `tape stake unlock` — request unlock of a delegated stake from its pool.

use std::path::Path;

use bytemuck::Zeroable;
use ratatui::text::Text;
use serde::Serialize;
use tape_api::compute::REQUEST_STAKE_UNLOCK_CU;
use tape_api::instruction::build_request_stake_unlock_ix;
use tape_core::staking::PoolRate;
use tape_core::types::coin::TAPE;

use crate::commands::stake::{
    ensure_stake_authority_tx_sol, fetch_stake_for_key, load_stake_key,
};
use crate::context::Context;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::style;
use crate::ui::format::group_amount;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Serialize)]
pub struct UnlockOutput {
    pub stake_address: String,
    pub authority: String,
    pub pool: String,
    pub amount_flux: u64,
    pub amount_tape: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deactivation_epoch: Option<u64>,
}

impl CliOutput for UnlockOutput {
    fn print_text(&self) {
        println!("stake address:      {}", style::id(&self.stake_address));
        println!("authority:          {}", self.authority);
        println!("pool:               {}", self.pool);
        println!(
            "amount:             {} TAPE ({} flux)",
            self.amount_tape, self.amount_flux
        );
        if let Some(epoch) = self.deactivation_epoch {
            println!("withdrawable epoch: {epoch}");
        }
    }
}

impl Styled for UnlockOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let amount = group_amount(&self.amount_tape);
        let mut rows = vec![
            Row::text("address", &self.stake_address),
            Row::text("pool", &self.pool),
        ];
        if let Some(epoch) = self.deactivation_epoch {
            rows.push(Row::text("withdrawable", &format!("epoch {epoch}")));
        }
        let receipt = Receipt {
            headline: "unlock requested".to_string(),
            facts: vec![format!("{amount} TAPE")],
            rows,
        };
        receipt.to_text(theme)
    }
}

pub async fn run_unlock(ctx: &Context, stake_path: &Path) -> Result<UnlockOutput> {
    let payer = ctx.payer()?;
    let stake_key = load_stake_key(stake_path)?;
    let sdk = ctx.sdk()?;
    let rpc = sdk.rpc();

    let stake = fetch_stake_for_key(rpc, &stake_key).await?;
    if !stake.inner.is_staked() {
        return Err(Error::Invalid(format!(
            "stake {} is not active (already unlocking or withdrawn)",
            stake_key.address()
        )));
    }

    // Account for 2-PQ `send_or_fund_authority` (rent floor + 3 tx fees) when both
    // payer and stake key are ML-DSA-44.
    let sample_ix = build_request_stake_unlock_ix(
        payer.address(),
        stake_key.authority(),
        stake.pool,
        PoolRate::zeroed(),
    );
    ensure_stake_authority_tx_sol(
        rpc,
        payer,
        &stake_key,
        REQUEST_STAKE_UNLOCK_CU,
        sample_ix,
        0,
    )
    .await?;

    sdk.request_stake_unlock(&stake_key)
        .await
        .map_err(|e| Error::Sdk(format!("request_stake_unlock: {e}")))?;

    let deactivation_epoch = match rpc.get_stake(&stake_key.authority()).await {
        Ok(updated) => updated.inner.withdraw_epoch().map(|e| e.as_u64()),
        Err(_) => None,
    };

    let amount_flux = stake.inner.amount.flux();
    Ok(UnlockOutput {
        stake_address: stake_key.address().to_string(),
        authority: stake_key.authority().to_string(),
        pool: stake.pool.to_string(),
        amount_flux,
        amount_tape: TAPE(amount_flux).as_string(),
        deactivation_epoch,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unlock_receipt_shows_withdrawable_epoch() {
        let out = UnlockOutput {
            stake_address: "Stake111".to_string(),
            authority: "Auth111".to_string(),
            pool: "Pool111".to_string(),
            amount_flux: 50 * TAPE::SCALE,
            amount_tape: "50.0".to_string(),
            deactivation_epoch: Some(12),
        };
        let lines: Vec<String> = out
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(lines[0], "  ✓ unlock requested   50.0 TAPE");
        assert!(lines.iter().any(|l| l.contains("withdrawable") && l.contains("epoch 12")));
    }
}
