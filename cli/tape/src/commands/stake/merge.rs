//! `tape stake merge` — merge an active source stake account into an active
//! destination stake account on the same pool with matching activation epoch.

use std::path::PathBuf;

use clap::Args;
use ratatui::text::Text;
use serde::Serialize;
use tape_api::instruction::build_merge_pool_stake_ix;
use tape_core::types::coin::TAPE;
use tape_crypto::Signer;
use tape_sdk::balance::{get_rent, rent_exempt_minimum, sol_balance_of};

use crate::commands::stake::{
    dedup_extra_signers, ensure_payer_sol, fetch_stake_for_key, fits_wire_size, load_stake_key,
    required_lamports_with_fallback, send_with_funded_authority_fallback, SPLIT_MERGE_STAKE_CU,
};
use crate::context::Context;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::style;
use crate::ui::format::group_amount;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Args)]
pub struct MergeArgs {
    /// Source stake keypair file (its principal is moved and its stake account is closed).
    #[arg(long = "source", value_name = "PATH")]
    pub source: PathBuf,

    /// Destination stake keypair file (must be active on the same pool and activation epoch).
    #[arg(long = "dest", value_name = "PATH")]
    pub dest: PathBuf,
}

#[derive(Serialize)]
pub struct MergeOutput {
    pub source_address: String,
    pub dest_address: String,
    pub pool: String,
    pub merged_amount_flux: u64,
    pub merged_amount_tape: String,
    pub total_amount_flux: u64,
    pub total_amount_tape: String,
    pub activation_epoch: u64,
}

impl CliOutput for MergeOutput {
    fn print_text(&self) {
        println!("source stake:     {} (closed)", self.source_address);
        println!("dest stake:       {}", style::id(&self.dest_address));
        println!("pool:             {}", self.pool);
        println!(
            "merged amount:    {} TAPE ({} flux)",
            self.merged_amount_tape, self.merged_amount_flux
        );
        println!(
            "new total:        {} TAPE ({} flux)",
            self.total_amount_tape, self.total_amount_flux
        );
        println!("activation epoch: {}", self.activation_epoch);
    }
}

impl Styled for MergeOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let merged = group_amount(&self.merged_amount_tape);
        let total = group_amount(&self.total_amount_tape);
        let receipt = Receipt {
            headline: "stakes merged".to_string(),
            facts: vec![format!("{total} TAPE total")],
            rows: vec![
                Row::text("source", &format!("{} (closed)", self.source_address)),
                Row::text("dest", &self.dest_address),
                Row::text("pool", &self.pool),
                Row::text("merged", &format!("{merged} TAPE")),
                Row::text("activation epoch", &self.activation_epoch.to_string()),
            ],
        };
        receipt.to_text(theme)
    }
}

pub async fn run_merge(ctx: &Context, args: MergeArgs) -> Result<MergeOutput> {
    let payer = ctx.payer()?;
    let source_key = load_stake_key(&args.source)?;
    let dest_key = load_stake_key(&args.dest)?;

    if source_key.authority() == dest_key.authority() {
        return Err(Error::Invalid(
            "--source and --dest must refer to different stake keys".into(),
        ));
    }

    let sdk = ctx.sdk()?;
    let rpc = sdk.rpc();

    let source_stake = fetch_stake_for_key(rpc, &source_key).await?;
    let dest_stake = fetch_stake_for_key(rpc, &dest_key).await?;

    if !source_stake.inner.is_staked() || !dest_stake.inner.is_staked() {
        return Err(Error::Invalid(
            "both source and destination stakes must be active to merge".into(),
        ));
    }
    if source_stake.pool != dest_stake.pool {
        return Err(Error::Invalid(format!(
            "cannot merge stakes in different pools ({} vs {})",
            source_stake.pool, dest_stake.pool
        )));
    }
    if source_stake.inner.activation_epoch != dest_stake.inner.activation_epoch {
        return Err(Error::Invalid(format!(
            "cannot merge stakes with different activation epochs ({} vs {})",
            source_stake.inner.activation_epoch, dest_stake.inner.activation_epoch
        )));
    }

    let pool = source_stake.pool;
    let source_signer = source_key.signing_key();
    let dest_signer = dest_key.signing_key();

    let primary_ix = build_merge_pool_stake_ix(
        payer.address(),
        source_key.authority(),
        pool,
        dest_key.authority(),
    );
    let primary_extra = dedup_extra_signers(payer, &[source_signer, dest_signer]);
    let fits_single_tx = fits_wire_size(
        payer,
        &primary_extra,
        SPLIT_MERGE_STAKE_CU,
        &[primary_ix],
        rpc.tx_version(),
    );

    if !fits_single_tx {
        let fallback_ix = build_merge_pool_stake_ix(
            source_key.authority(),
            source_key.authority(),
            pool,
            dest_key.authority(),
        );
        let fallback_extra: &[&dyn Signer] = &[dest_signer];
        if !fits_wire_size(
            source_signer,
            fallback_extra,
            SPLIT_MERGE_STAKE_CU,
            &[fallback_ix],
            rpc.tx_version(),
        ) {
            return Err(Error::Invalid(
                "merge transaction with these signers exceeds the 8,192-byte wire size limit"
                    .into(),
            ));
        }
    }

    let (source_balance, rent_min_0) = if fits_single_tx {
        (0, 0)
    } else {
        let rent = get_rent(rpc).await.unwrap_or_default();
        let rent_min_0 = rent_exempt_minimum(&rent, 0)
            .map_err(|e| Error::Sdk(format!("rent minimum: {e}")))?
            .lamports();
        let bal = sol_balance_of(rpc, &source_key.authority())
            .await
            .map_err(|e| Error::Sdk(format!("source sol balance: {e}")))?
            .lamports();
        (bal, rent_min_0)
    };

    let needed = required_lamports_with_fallback(
        fits_single_tx,
        1 + primary_extra.len() as u64,
        2,
        source_balance,
        rent_min_0,
        0,
        rpc.priority_fee(),
    );
    let reason = if fits_single_tx {
        "in fees"
    } else {
        "in rent floor and fees"
    };
    ensure_payer_sol(rpc, payer, needed, reason).await?;

    send_with_funded_authority_fallback(
        rpc,
        payer,
        source_signer,
        &[dest_signer],
        SPLIT_MERGE_STAKE_CU,
        0,
        |fee_payer| {
            Ok(vec![build_merge_pool_stake_ix(
                fee_payer,
                source_key.authority(),
                pool,
                dest_key.authority(),
            )])
        },
    )
    .await?;

    let merged_flux = source_stake.inner.amount.flux();
    let total_flux = dest_stake.inner.amount.flux().saturating_add(merged_flux);

    Ok(MergeOutput {
        source_address: source_key.address().to_string(),
        dest_address: dest_key.address().to_string(),
        pool: pool.to_string(),
        merged_amount_flux: merged_flux,
        merged_amount_tape: TAPE(merged_flux).as_string(),
        total_amount_flux: total_flux,
        total_amount_tape: TAPE(total_flux).as_string(),
        activation_epoch: dest_stake.inner.activation_epoch.as_u64(),
    })
}
