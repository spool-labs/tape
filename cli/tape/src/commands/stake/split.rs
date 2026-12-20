//! `tape stake split` — split part of an active stake account into a new stake
//! account on the same pool with the same activation epoch.

use std::path::PathBuf;

use clap::Args;
use ratatui::text::Text;
use serde::Serialize;
use tape_api::instruction::build_split_pool_stake_ix;
use tape_api::state::Stake;
use tape_core::types::coin::TAPE;
use tape_crypto::Signer;
use tape_sdk::balance::{get_rent, rent_exempt_minimum, sol_balance_of};
use tape_sdk::keys::stake_key::StakeKey;
use tape_sdk::SignatureScheme;

use crate::commands::stake::{
    check_overwrite_guard, dedup_extra_signers, default_stake_path, ensure_payer_sol,
    fetch_stake_for_key, fits_wire_size, load_stake_key, parse_tape_amount,
    required_lamports_with_fallback, save_stake_key, send_with_funded_authority_fallback,
    SPLIT_MERGE_STAKE_CU, SPL_TOKEN_ACCOUNT_LEN,
};
use crate::config;
use crate::context::Context;
use crate::error::{Error, Result};
use crate::keys::key_scheme_value_parser;
use crate::output::CliOutput;
use crate::style;
use crate::ui::format::group_amount;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Args)]
pub struct SplitArgs {
    /// Path to the active source stake keypair file.
    #[arg(long = "stake", value_name = "PATH")]
    pub stake: PathBuf,

    /// Amount of TAPE to split into the new stake account (must be strictly less than source balance).
    #[arg(long = "amount", value_name = "TAPE")]
    pub amount: String,

    /// Where to save the new destination stake keypair. Defaults to `~/.tape/stakes/<dest-address>.json`.
    #[arg(long = "out", value_name = "PATH")]
    pub out: Option<PathBuf>,

    /// Signature scheme for the new destination stake keypair. Defaults to the payer wallet's scheme.
    #[arg(
        long = "key-scheme",
        value_name = "SCHEME",
        ignore_case = true,
        value_parser = key_scheme_value_parser()
    )]
    pub key_scheme: Option<SignatureScheme>,

    /// Replace an existing keypair file at `--out`.
    #[arg(long)]
    pub overwrite: bool,
}

#[derive(Serialize)]
pub struct SplitOutput {
    pub source_address: String,
    pub dest_address: String,
    pub dest_authority: String,
    pub pool: String,
    pub split_amount_flux: u64,
    pub split_amount_tape: String,
    pub remaining_amount_flux: u64,
    pub remaining_amount_tape: String,
    pub activation_epoch: u64,
    pub dest_key_scheme: String,
    pub dest_path: String,
}

impl CliOutput for SplitOutput {
    fn print_text(&self) {
        println!("source stake:     {}", self.source_address);
        println!("new stake:        {}", style::id(&self.dest_address));
        println!("new authority:    {}", self.dest_authority);
        println!("pool:             {}", self.pool);
        println!(
            "split amount:     {} TAPE ({} flux)",
            self.split_amount_tape, self.split_amount_flux
        );
        println!(
            "remaining source: {} TAPE ({} flux)",
            self.remaining_amount_tape, self.remaining_amount_flux
        );
        println!("activation epoch: {}", self.activation_epoch);
        println!("key scheme:       {}", self.dest_key_scheme);
        println!("keypair:          {}", self.dest_path);
    }
}

impl Styled for SplitOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let split = group_amount(&self.split_amount_tape);
        let remaining = group_amount(&self.remaining_amount_tape);
        let receipt = Receipt {
            headline: "stake split".to_string(),
            facts: vec![format!("{split} TAPE")],
            rows: vec![
                Row::text("source", &self.source_address),
                Row::text("new stake", &self.dest_address),
                Row::text("pool", &self.pool),
                Row::text("remaining", &format!("{remaining} TAPE")),
                Row::text("activation epoch", &self.activation_epoch.to_string()),
                Row::text("key scheme", &self.dest_key_scheme),
                Row::text("keypair", &self.dest_path),
            ],
        };
        receipt.to_text(theme)
    }
}

pub async fn run_split(ctx: &Context, args: SplitArgs) -> Result<SplitOutput> {
    let amount = parse_tape_amount(&args.amount)?;
    let payer = ctx.payer()?;
    let source_key = load_stake_key(&args.stake)?;
    let sdk = ctx.sdk()?;
    let rpc = sdk.rpc();

    let source_stake = fetch_stake_for_key(rpc, &source_key).await?;
    if !source_stake.inner.is_staked() {
        return Err(Error::Invalid(format!(
            "stake {} is not active; only active stakes can be split",
            source_key.address()
        )));
    }
    if amount >= source_stake.inner.amount {
        return Err(Error::Invalid(format!(
            "--amount ({} TAPE) must be strictly less than source stake balance ({} TAPE)",
            amount.as_string(),
            source_stake.inner.amount.as_string()
        )));
    }

    if let Some(out) = &args.out {
        check_overwrite_guard(&config::expand(out), args.overwrite)?;
    }

    let scheme = args.key_scheme.unwrap_or_else(|| ctx.default_key_scheme());
    let dest_key = StakeKey::generate(scheme).map_err(|e| Error::Keypair(e.to_string()))?;
    let dest_path = args
        .out
        .map(|p| config::expand(&p))
        .unwrap_or_else(|| default_stake_path(&dest_key));
    check_overwrite_guard(&dest_path, args.overwrite)?;

    let pool = source_stake.pool;
    let source_signer = source_key.signing_key();
    let dest_signer = dest_key.signing_key();

    // Check wire fit and pre-check SOL (new Stake PDA rent + new vault rent + fees / 3-PQ fallback).
    let primary_ix = build_split_pool_stake_ix(
        payer.address(),
        source_key.authority(),
        pool,
        dest_key.authority(),
        amount,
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
        let fallback_ix = build_split_pool_stake_ix(
            source_key.authority(),
            source_key.authority(),
            pool,
            dest_key.authority(),
            amount,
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
                "split transaction with these signers exceeds the 8,192-byte wire size limit"
                    .into(),
            ));
        }
    }

    let rent = get_rent(rpc).await.unwrap_or_default();
    let stake_pda_rent = rent_exempt_minimum(&rent, Stake::get_size())
        .map_err(|e| Error::Sdk(format!("stake rent: {e}")))?
        .lamports();
    let vault_rent = rent_exempt_minimum(&rent, SPL_TOKEN_ACCOUNT_LEN)
        .map_err(|e| Error::Sdk(format!("vault rent: {e}")))?
        .lamports();
    let extra_rent = stake_pda_rent.saturating_add(vault_rent);

    let (source_balance, rent_min_0) = if fits_single_tx {
        (0, 0)
    } else {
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
        extra_rent,
        rpc.priority_fee(),
    );
    ensure_payer_sol(rpc, payer, needed, "in rent and fees").await?;

    // Save destination keypair before submitting so split funds can never be stranded.
    save_stake_key(&dest_key, &dest_path)?;

    send_with_funded_authority_fallback(
        rpc,
        payer,
        source_signer,
        &[dest_signer],
        SPLIT_MERGE_STAKE_CU,
        extra_rent,
        |fee_payer| {
            Ok(vec![build_split_pool_stake_ix(
                fee_payer,
                source_key.authority(),
                pool,
                dest_key.authority(),
                amount,
            )])
        },
    )
    .await?;

    let split_flux = amount.flux();
    let remaining_flux = source_stake.inner.amount.flux().saturating_sub(split_flux);

    Ok(SplitOutput {
        source_address: source_key.address().to_string(),
        dest_address: dest_key.address().to_string(),
        dest_authority: dest_key.authority().to_string(),
        pool: pool.to_string(),
        split_amount_flux: split_flux,
        split_amount_tape: TAPE(split_flux).as_string(),
        remaining_amount_flux: remaining_flux,
        remaining_amount_tape: TAPE(remaining_flux).as_string(),
        activation_epoch: source_stake.inner.activation_epoch.as_u64(),
        dest_key_scheme: dest_key.scheme().as_str().to_string(),
        dest_path: dest_path.display().to_string(),
    })
}
