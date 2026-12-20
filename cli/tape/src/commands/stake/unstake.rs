//! `tape stake unstake` — withdraw an unlocked stake from its pool, sweep
//! withdrawn TAPE from the stake key's ATA to the payer's ATA, and close the
//! stake key's ATA to reclaim rent.

use std::path::Path;

use bytemuck::Zeroable;
use ratatui::text::Text;
use serde::Serialize;
use solana_instruction::Instruction;
use solana_program::program_pack::Pack;
use solana_program::pubkey::Pubkey;
use spl_associated_token_account::instruction::create_associated_token_account_idempotent;
use spl_token::instruction::transfer_checked;
use tape_api::compute::UNSTAKE_FROM_POOL_CU;
use tape_api::helpers::build_close_ata_ix;
use tape_api::instruction::build_unstake_from_pool_ix;
use tape_api::program::token::{MINT_ADDRESS, TOKEN_DECIMALS};
use tape_api::utils::ata;
use tape_core::staking::PoolRate;
use tape_core::types::coin::TAPE;
use tape_crypto::address::Address;
use tape_rpc::{Rpc, RpcError};
use tape_sdk::balance::{get_rent, rent_exempt_minimum, tape_balance_of};
use tape_sdk::tape::price::LAMPORTS_PER_SIGNATURE;

use crate::commands::stake::{
    ensure_stake_authority_tx_sol, fetch_stake_for_key, fits_wire_size, load_stake_key,
    send_with_funded_authority_fallback, SPL_TOKEN_ACCOUNT_LEN, UNSTAKE_CLEANUP_CU,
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
pub struct UnstakeOutput {
    pub stake_address: String,
    pub authority: String,
    pub pool: String,
    pub principal_flux: u64,
    pub rewards_flux: u64,
    pub withdrawn_flux: u64,
    pub withdrawn_tape: String,
    pub swept_flux: u64,
    pub swept_tape: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub swept_to: Option<String>,
    pub ata_closed: bool,
}

impl CliOutput for UnstakeOutput {
    fn print_text(&self) {
        println!("stake address:    {}", style::id(&self.stake_address));
        println!("authority:        {}", self.authority);
        println!("pool:             {}", self.pool);
        println!(
            "withdrawn:        {} TAPE ({} flux)",
            self.withdrawn_tape, self.withdrawn_flux
        );
        if self.rewards_flux > 0 {
            println!(
                "rewards:          {} TAPE ({} flux)",
                TAPE(self.rewards_flux).as_string(),
                self.rewards_flux
            );
        }
        if let Some(dest) = &self.swept_to {
            println!(
                "swept:            {} TAPE -> {dest}",
                self.swept_tape
            );
        }
        println!(
            "stake ata:        {}",
            if self.ata_closed { "closed (rent returned to wallet)" } else { "unchanged" }
        );
    }
}

impl Styled for UnstakeOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let withdrawn = group_amount(&self.withdrawn_tape);
        let mut rows = vec![
            Row::text("address", &self.stake_address),
            Row::text("pool", &self.pool),
            Row::text(
                "principal",
                &format!("{} TAPE", group_amount(&TAPE(self.principal_flux).as_string())),
            ),
        ];
        if self.rewards_flux > 0 {
            rows.push(Row::text(
                "rewards",
                &format!("{} TAPE", group_amount(&TAPE(self.rewards_flux).as_string())),
            ));
        }
        if let Some(dest) = &self.swept_to {
            rows.push(Row::text(
                "swept",
                &format!("{} TAPE -> {dest}", group_amount(&self.swept_tape)),
            ));
        }
        rows.push(Row::text(
            "stake ata",
            if self.ata_closed {
                "closed (rent returned)"
            } else {
                "unchanged"
            },
        ));
        let receipt = Receipt {
            headline: "stake unstaked".to_string(),
            facts: vec![format!("{withdrawn} TAPE")],
            rows,
        };
        receipt.to_text(theme)
    }
}

/// Build the post-unstake cleanup instructions: optionally create `payer`'s ATA
/// idempotently and transfer `amount_flux` from `stake_authority`'s ATA to
/// `payer`'s ATA, then close `stake_authority`'s ATA returning rent to `payer`.
pub(crate) fn build_post_unstake_cleanup_ixs(
    payer: Address,
    stake_authority: Address,
    amount_flux: u64,
    include_create_payer_ata: bool,
) -> Result<Vec<Instruction>> {
    let payer_pubkey: Pubkey = payer.into();
    let stake_pubkey: Pubkey = stake_authority.into();
    let mint_pubkey: Pubkey = MINT_ADDRESS.into();
    let stake_ata_pubkey: Pubkey = ata(&stake_authority).into();
    let payer_ata_pubkey: Pubkey = ata(&payer).into();

    let mut ixs = Vec::with_capacity(3);
    if amount_flux > 0 {
        if include_create_payer_ata {
            ixs.push(create_associated_token_account_idempotent(
                &payer_pubkey,
                &payer_pubkey,
                &mint_pubkey,
                &spl_token::ID,
            ));
        }
        ixs.push(
            transfer_checked(
                &spl_token::ID,
                &stake_ata_pubkey,
                &mint_pubkey,
                &payer_ata_pubkey,
                &stake_pubkey,
                &[],
                amount_flux,
                TOKEN_DECIMALS,
            )
            .map_err(|e| Error::Other(format!("build transfer_checked: {e}")))?,
        );
    }
    ixs.push(
        build_close_ata_ix(stake_authority, payer)
            .map_err(|e| Error::Other(format!("build close_ata: {e}")))?,
    );
    Ok(ixs)
}

pub async fn run_unstake(ctx: &Context, stake_path: &Path) -> Result<UnstakeOutput> {
    let payer = ctx.payer()?;
    let payer_addr = payer.address();
    let stake_key = load_stake_key(stake_path)?;
    let stake_authority = stake_key.authority();
    let stake_signer = stake_key.signing_key();
    let sdk = ctx.sdk()?;
    let rpc = sdk.rpc();

    let stake = fetch_stake_for_key(rpc, &stake_key).await?;
    let withdraw_epoch = stake.inner.withdraw_epoch().ok_or_else(|| {
        Error::Invalid(format!(
            "stake {} is not unlocking; run `tape stake unlock --stake {}` first",
            stake_key.address(),
            stake_path.display()
        ))
    })?;
    let system = rpc.get_system().await.map_err(Error::Rpc)?;
    if withdraw_epoch > system.current_epoch {
        return Err(Error::Invalid(format!(
            "stake {} is not withdrawable yet (current epoch {}, withdrawable at epoch {})",
            stake_key.address(),
            system.current_epoch,
            withdraw_epoch
        )));
    }

    // Account for 2-PQ `send_or_fund_authority` plus post-unstake cleanup fees/ATA rent.
    let cleanup_lamports = if payer_addr == stake_authority {
        0
    } else {
        let payer_ata_exists = rpc.rpc().get_account(&ata(&payer_addr)).await.is_ok();
        let ata_rent = if payer_ata_exists {
            0
        } else {
            let rent = get_rent(rpc).await.unwrap_or_default();
            rent_exempt_minimum(&rent, SPL_TOKEN_ACCOUNT_LEN)
                .map_err(|e| Error::Sdk(format!("token rent: {e}")))?
                .lamports()
        };
        let cleanup_fee = (2 * LAMPORTS_PER_SIGNATURE)
            .saturating_add(rpc.priority_fee().unwrap_or(0));
        ata_rent.saturating_add(cleanup_fee)
    };

    let sample_ix = build_unstake_from_pool_ix(
        payer_addr,
        stake_authority,
        stake.pool,
        PoolRate::zeroed(),
    );
    ensure_stake_authority_tx_sol(
        rpc,
        payer,
        &stake_key,
        UNSTAKE_FROM_POOL_CU,
        sample_ix,
        cleanup_lamports,
    )
    .await?;

    // Snapshot pre-unstake balance so withdrawn = post - pre accurately reflects
    // principal + rewards even if the ATA already held TAPE (or authority == payer).
    let pre_ata_balance = tape_balance_of(rpc, &stake_authority)
        .await
        .map_err(|e| Error::Sdk(format!("tape balance: {e}")))?
        .flux();

    sdk.unstake_from_pool(&stake_key)
        .await
        .map_err(|e| Error::Sdk(format!("unstake_from_pool: {e}")))?;

    let principal_flux = stake.inner.amount.flux();
    let stake_ata = ata(&stake_authority);

    let (withdrawn_flux, swept_flux, swept_to, ata_closed) =
        match rpc.rpc().get_account(&stake_ata).await {
            Err(RpcError::AccountNotFound(_)) => (principal_flux, 0, None, false),
            Err(err) => return Err(Error::Rpc(err)),
            Ok(account) => {
                let token_account = spl_token::state::Account::unpack(&account.data)
                    .map_err(|e| Error::Sdk(format!("unpack stake ATA {stake_ata}: {e}")))?;
                let post_balance = token_account.amount;
                let withdrawn = post_balance.saturating_sub(pre_ata_balance);

                if stake_authority == payer_addr {
                    // Withdrawn TAPE is already in the payer's own ATA; leave it open.
                    (withdrawn, 0, None, false)
                } else {
                    let combined_ixs = build_post_unstake_cleanup_ixs(
                        payer_addr,
                        stake_authority,
                        post_balance,
                        true,
                    )?;
                    let commitment = rpc.rpc().commitment();

                    if fits_wire_size(
                        payer,
                        &[stake_signer],
                        UNSTAKE_CLEANUP_CU,
                        &combined_ixs,
                        rpc.tx_version(),
                    ) {
                        rpc.send_instructions_with_signers_and_compute_unit_limit(
                            payer,
                            UNSTAKE_CLEANUP_CU,
                            combined_ixs,
                            &[stake_signer],
                            commitment,
                            false,
                        )
                        .await
                        .map_err(Error::Rpc)?;
                    } else {
                        // Defensive fallback if a future wire format cannot hold both
                        // signers in one transaction: ensure payer's ATA first (payer-only),
                        // then transfer + close signed by stake authority with SOL top-up/sweep.
                        if post_balance > 0 {
                            let payer_pubkey: Pubkey = payer_addr.into();
                            let mint_pubkey: Pubkey = MINT_ADDRESS.into();
                            let create_payer_ata = create_associated_token_account_idempotent(
                                &payer_pubkey,
                                &payer_pubkey,
                                &mint_pubkey,
                                &spl_token::ID,
                            );
                            rpc.send_instructions_with_signers_and_compute_unit_limit(
                                payer,
                                UNSTAKE_CLEANUP_CU,
                                vec![create_payer_ata],
                                &[],
                                commitment,
                                false,
                            )
                            .await
                            .map_err(Error::Rpc)?;
                        }
                        send_with_funded_authority_fallback(
                            rpc,
                            payer,
                            stake_signer,
                            &[],
                            UNSTAKE_CLEANUP_CU,
                            0,
                            |_fee_payer| {
                                build_post_unstake_cleanup_ixs(
                                    payer_addr,
                                    stake_authority,
                                    post_balance,
                                    false,
                                )
                            },
                        )
                        .await?;
                    }

                    let swept_to = (post_balance > 0).then(|| payer_addr.to_string());
                    (withdrawn, post_balance, swept_to, true)
                }
            }
        };

    let rewards_flux = withdrawn_flux.saturating_sub(principal_flux);

    Ok(UnstakeOutput {
        stake_address: stake_key.address().to_string(),
        authority: stake_authority.to_string(),
        pool: stake.pool.to_string(),
        principal_flux,
        rewards_flux,
        withdrawn_flux,
        withdrawn_tape: TAPE(withdrawn_flux).as_string(),
        swept_flux,
        swept_tape: TAPE(swept_flux).as_string(),
        swept_to,
        ata_closed,
    })
}

#[cfg(test)]
mod tests {
    use tape_crypto::{SignatureScheme, SigningKey};
    use tape_rpc_client::TxVersion;

    use super::*;

    #[test]
    fn post_unstake_cleanup_fits_single_tx_for_all_signer_schemes() {
        let schemes = [SignatureScheme::Ed25519, SignatureScheme::MlDsa44];
        for payer_scheme in schemes {
            for stake_scheme in schemes {
                let payer = SigningKey::generate(payer_scheme).expect("payer");
                let stake = SigningKey::generate(stake_scheme).expect("stake");
                let ixs = build_post_unstake_cleanup_ixs(
                    payer.address(),
                    stake.address(),
                    25 * TAPE::SCALE,
                    true,
                )
                .expect("build cleanup ixs");
                assert_eq!(ixs.len(), 3);
                assert!(
                    fits_wire_size(&payer, &[&stake], UNSTAKE_CLEANUP_CU, &ixs, TxVersion::Auto),
                    "cleanup should fit in one tx for payer={payer_scheme} stake={stake_scheme}"
                );
            }
        }
    }

    #[test]
    fn post_unstake_cleanup_zero_balance_only_closes_ata() {
        let payer = Address::new_unique();
        let stake = Address::new_unique();
        let ixs = build_post_unstake_cleanup_ixs(payer, stake, 0, true).expect("zero cleanup");
        assert_eq!(ixs.len(), 1);
        assert_eq!(ixs[0].program_id, spl_token::ID);
    }

    #[test]
    fn unstake_receipt_reports_rewards_sweep_and_ata_closure() {
        let out = UnstakeOutput {
            stake_address: "Stake111".to_string(),
            authority: "Auth111".to_string(),
            pool: "Pool111".to_string(),
            principal_flux: 100 * TAPE::SCALE,
            rewards_flux: 5 * TAPE::SCALE,
            withdrawn_flux: 105 * TAPE::SCALE,
            withdrawn_tape: "105.0".to_string(),
            swept_flux: 105 * TAPE::SCALE,
            swept_tape: "105.0".to_string(),
            swept_to: Some("Payer111".to_string()),
            ata_closed: true,
        };
        let lines: Vec<String> = out
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(lines[0], "  ✓ stake unstaked   105.0 TAPE");
        assert!(lines.iter().any(|l| l.contains("rewards") && l.contains("5.0 TAPE")));
        assert!(lines.iter().any(|l| l.contains("swept") && l.contains("Payer111")));
        assert!(lines.iter().any(|l| l.contains("stake ata") && l.contains("closed")));
    }
}
