//! `tape stake` — delegate TAPE to node staking pools, manage stake accounts,
//! advance pools, and inspect local or on-chain stakes.

pub mod advance_pool;
pub mod command;
pub mod delegate;
pub mod info;
pub mod list;
pub mod merge;
pub mod split;
pub mod unlock;
pub mod unstake;

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::OnceLock;

use solana_instruction::Instruction;
use solana_system_interface::instruction as system_instruction;
use tape_api::program::tapedrive::{self, node_pda};
use tape_api::state::{Node, Stake};
use tape_core::types::coin::{Coin, SOL, TAPE};
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_crypto::{Signer, SigningKey};
use tape_rpc::{Rpc, RpcError};
use tape_rpc_client::{
    max_wire_size_for_signers, sign_transaction, tx_wire_size, RpcClient, TxVersion,
};
use tape_sdk::balance::{get_rent, rent_exempt_minimum, sol_balance_of};
use tape_sdk::keys::stake_key::StakeKey;
use tape_sdk::tape::price::LAMPORTS_PER_SIGNATURE;
use tracing::warn;

use crate::config;
use crate::error::{Error, Result};

/// Size of an SPL Token account in bytes (`spl_token::state::Account::LEN`).
pub const SPL_TOKEN_ACCOUNT_LEN: usize = 165;

/// Compute unit budget for `SplitPoolStake` / `MergePoolStake` (CPI into staking + SPL Token).
pub const SPLIT_MERGE_STAKE_CU: u32 = 150_000;

/// Compute unit budget for post-unstake ATA creation, token sweep, and ATA closure.
pub const UNSTAKE_CLEANUP_CU: u32 = 100_000;

/// Base compute unit limit for single-instruction top-up and sweep transfers.
const TRANSFER_CU: u32 = 1_000;

/// Modulo range added to `TRANSFER_CU` so back-to-back transfers on the same
/// blockhash produce distinct transaction hashes.
const TRANSFER_CU_SPAN: u32 = 50_000;

/// Default local directory for stake keypairs: `~/.tape/stakes/`.
pub fn stakes_dir() -> PathBuf {
    config::base_dir().join("stakes")
}

/// Default path for a freshly generated stake keypair: `~/.tape/stakes/<stake_pda>.json`.
pub fn default_stake_path(key: &StakeKey) -> PathBuf {
    stakes_dir().join(format!("{}.json", key.address()))
}

/// Load a `StakeKey` from a JSON keypair file (expanding a leading `~/`).
pub fn load_stake_key(path: &Path) -> Result<StakeKey> {
    let path = config::expand(path);
    StakeKey::load(&path).map_err(|e| Error::Keypair(e.to_string()))
}

/// Save a `StakeKey` to disk (`0600` on Unix, creating parent directories).
pub fn save_stake_key(key: &StakeKey, path: &Path) -> Result<()> {
    key.save(path).map_err(|source| Error::Io {
        path: path.display().to_string(),
        source,
    })
}

/// Parse a positive fractional TAPE amount (e.g. `100` or `12.5`) into `Coin<TAPE>`.
pub fn parse_tape_amount(raw: &str) -> Result<Coin<TAPE>> {
    let amount = TAPE::parse(raw).map_err(|_| {
        Error::Invalid(format!(
            "invalid TAPE amount `{raw}`; expected a positive decimal such as `100` or `12.5`"
        ))
    })?;
    if amount.is_zero() {
        return Err(Error::Invalid("--amount must be > 0".into()));
    }
    Ok(amount)
}

/// Guard against overwriting an existing file unless `--overwrite` was passed.
pub fn check_overwrite_guard(path: &Path, overwrite: bool) -> Result<()> {
    if path.exists() && !overwrite {
        return Err(Error::Invalid(format!(
            "{} already exists; pass --overwrite to replace it",
            path.display()
        )));
    }
    Ok(())
}

/// Resolve a `--pool <ADDRESS>` argument to the on-chain `Node` (pool) PDA.
///
/// Accepts either:
/// - the node/pool PDA address directly (`node_pda(authority).0`), or
/// - the node authority public key (resolved to `node_pda(authority).0`).
///
/// Uses a single `getMultipleAccounts` call.
pub async fn resolve_pool_address<Blockchain: Rpc>(
    rpc: &RpcClient<Blockchain>,
    raw: &str,
) -> Result<Address> {
    let addr = Address::from_str(raw)
        .map_err(|e| Error::Invalid(format!("pool address `{raw}`: {e}")))?;
    let (derived_node, _) = node_pda(addr);
    let accounts = rpc
        .rpc()
        .get_multiple_accounts(&[addr, derived_node])
        .await
        .map_err(Error::Rpc)?;

    if accounts
        .first()
        .and_then(|a| a.as_ref())
        .is_some_and(|a| {
            a.owner == tapedrive::ID && Node::unpack_with_discriminator(&a.data).is_ok()
        })
    {
        return Ok(addr);
    }
    if accounts
        .get(1)
        .and_then(|a| a.as_ref())
        .is_some_and(|a| {
            a.owner == tapedrive::ID && Node::unpack_with_discriminator(&a.data).is_ok()
        })
    {
        return Ok(derived_node);
    }

    Err(Error::Invalid(format!(
        "no staking pool (node) account found at {addr} or derived node PDA {derived_node}"
    )))
}

/// Human-readable status of a `Stake` account at `current_epoch`.
pub fn stake_status(stake: &Stake, current_epoch: EpochNumber) -> &'static str {
    if let Some(withdraw_epoch) = stake.inner.withdraw_epoch() {
        if current_epoch >= withdraw_epoch {
            "withdrawable"
        } else {
            "unlocking"
        }
    } else if stake.inner.is_staked() {
        "active"
    } else {
        "withdrawn"
    }
}

/// Fetch a live `Stake` account by authority, turning `AccountNotFound` into a friendly error.
pub async fn fetch_stake_for_key<Blockchain: Rpc>(
    rpc: &RpcClient<Blockchain>,
    stake_key: &StakeKey,
) -> Result<Stake> {
    match rpc.get_stake(&stake_key.authority()).await {
        Ok(stake) => Ok(stake),
        Err(RpcError::AccountNotFound(_)) => Err(Error::Invalid(format!(
            "stake account {} does not exist on-chain (not yet delegated or already unstaked)",
            stake_key.address()
        ))),
        Err(err) => Err(Error::Rpc(err)),
    }
}

/// Deduplicate extra signers against `payer` and each other (preserving order).
pub fn dedup_extra_signers<'a>(
    payer: &dyn Signer,
    candidates: &[&'a dyn Signer],
) -> Vec<&'a dyn Signer> {
    let mut seen = vec![payer.address()];
    let mut out = Vec::with_capacity(candidates.len());
    for signer in candidates {
        let addr = signer.address();
        if !seen.contains(&addr) {
            seen.push(addr);
            out.push(*signer);
        }
    }
    out
}

/// Return whether signing `instructions` with `payer` and `extra_signers` fits
/// the wire transaction size limit for `tx_version`.
pub fn fits_wire_size(
    payer: &dyn Signer,
    extra_signers: &[&dyn Signer],
    compute_unit_limit: u32,
    instructions: &[Instruction],
    tx_version: TxVersion,
) -> bool {
    let max_size = max_wire_size_for_signers(payer, extra_signers, tx_version);
    sign_transaction(
        payer,
        extra_signers,
        compute_unit_limit,
        instructions,
        Default::default(),
        tx_version,
    )
    .and_then(|wire| tx_wire_size(&wire))
    .is_ok_and(|len| len <= max_size)
}

/// Compute the SOL lamports required in `payer` for an operation that either
/// fits in one transaction (`payer` + `extra_signers`) or falls back to
/// funding `authority` to act as fee payer (`authority` + `fallback_extra_signers`)
/// and sweeping surplus SOL back to `payer`.
#[allow(clippy::too_many_arguments)]
pub fn required_lamports_with_fallback(
    fits_single_tx: bool,
    primary_sig_count: u64,
    fallback_sig_count: u64,
    authority_balance: u64,
    rent_min_0: u64,
    extra_rent_lamports: u64,
    priority_fee_lamports: Option<u64>,
) -> u64 {
    let priority = priority_fee_lamports.unwrap_or(0);
    if fits_single_tx {
        let fee = primary_sig_count
            .saturating_mul(LAMPORTS_PER_SIGNATURE)
            .saturating_add(priority);
        return extra_rent_lamports.saturating_add(fee);
    }

    let transfer_fee = LAMPORTS_PER_SIGNATURE.saturating_add(priority);
    let main_fee = fallback_sig_count
        .saturating_mul(LAMPORTS_PER_SIGNATURE)
        .saturating_add(priority);
    let sweep_fee = LAMPORTS_PER_SIGNATURE.saturating_add(priority);
    let topup = compute_topup(
        authority_balance,
        rent_min_0,
        extra_rent_lamports,
        main_fee,
        sweep_fee,
    );
    topup.saturating_add(transfer_fee)
}

/// Compute the lamports to transfer from `payer` to `authority` so `authority`
/// can pay fees, fund any newly created account, stay rent-exempt, and sweep
/// surplus back to `payer`. Mirrors `tape_sdk::utils::compute_topup`.
pub fn compute_topup(
    initial_balance: u64,
    rent_min_0: u64,
    extra_lamports: u64,
    main_fee: u64,
    sweep_fee: u64,
) -> u64 {
    if initial_balance >= rent_min_0 && extra_lamports == 0 {
        return main_fee;
    }
    let rent_gap = rent_min_0.saturating_sub(initial_balance);
    extra_lamports
        .saturating_add(main_fee)
        .saturating_add(sweep_fee)
        .saturating_add(rent_gap)
}

/// Compute the lamports to sweep back from `authority` to `payer` without
/// touching `authority`'s pre-existing `initial_balance`.
pub fn compute_sweep(post_balance: u64, initial_balance: u64, sweep_fee: u64) -> Option<u64> {
    let refundable = post_balance.saturating_sub(initial_balance);
    (refundable > sweep_fee).then(|| refundable - sweep_fee)
}

/// Ensure `payer` holds at least `needed` lamports before signing.
pub async fn ensure_payer_sol<Blockchain: Rpc>(
    rpc: &RpcClient<Blockchain>,
    payer: &SigningKey,
    needed: u64,
    reason: &str,
) -> Result<()> {
    let wallet = payer.address();
    let balance = sol_balance_of(rpc, &wallet)
        .await
        .map_err(|e| Error::Sdk(format!("sol balance: {e}")))?;
    if balance.lamports() >= needed {
        return Ok(());
    }
    Err(Error::InsufficientFunds {
        wallet: wallet.to_string(),
        needed: format!("~{} SOL {reason}", SOL(needed).as_string()),
        balance: format!("{} SOL", balance.as_string()),
    })
}

/// Check payer SOL balance for an SDK call that uses `send_or_fund_authority`
/// (e.g. `request_stake_unlock` or `unstake_from_pool`), plus optional extra
/// lamports (such as post-unstake cleanup fees/ATA rent).
pub async fn ensure_stake_authority_tx_sol<Blockchain: Rpc>(
    rpc: &RpcClient<Blockchain>,
    payer: &SigningKey,
    stake_key: &StakeKey,
    compute_unit_limit: u32,
    sample_ix: Instruction,
    additional_lamports: u64,
) -> Result<()> {
    let stake_signer = stake_key.signing_key();
    let extra_signers = dedup_extra_signers(payer, &[stake_signer]);
    let fits_single_tx = extra_signers.is_empty()
        || fits_wire_size(
            payer,
            &extra_signers,
            compute_unit_limit,
            &[sample_ix],
            rpc.tx_version(),
        );

    let (authority_balance, rent_min_0) = if fits_single_tx {
        (0, 0)
    } else {
        let rent = get_rent(rpc).await.unwrap_or_default();
        let rent_min_0 = rent_exempt_minimum(&rent, 0)
            .map_err(|e| Error::Sdk(format!("rent minimum: {e}")))?
            .lamports();
        let authority_balance = sol_balance_of(rpc, &stake_key.authority())
            .await
            .map_err(|e| Error::Sdk(format!("authority sol balance: {e}")))?
            .lamports();
        (authority_balance, rent_min_0)
    };

    let primary_sigs = 1 + extra_signers.len() as u64;
    let needed = required_lamports_with_fallback(
        fits_single_tx,
        primary_sigs,
        1,
        authority_balance,
        rent_min_0,
        0,
        rpc.priority_fee(),
    )
    .saturating_add(additional_lamports);

    let reason = if fits_single_tx && additional_lamports == 0 {
        "in fees"
    } else {
        "in rent floor and fees"
    };
    ensure_payer_sol(rpc, payer, needed, reason).await
}

/// Return a unique compute unit limit for a funding or sweep transfer so
/// back-to-back transfers on the same cached blockhash get distinct txids.
fn unique_transfer_cu() -> u32 {
    static COUNTER: OnceLock<AtomicU32> = OnceLock::new();
    let counter = COUNTER.get_or_init(|| AtomicU32::new(1));
    TRANSFER_CU + (counter.fetch_add(1, Ordering::Relaxed) % TRANSFER_CU_SPAN)
}

/// Submit instructions signed by `payer`, `authority`, and `other_signers`.
///
/// If the combined transaction fits the wire size limit, sends it directly with
/// `payer` as fee payer. Otherwise, if having `authority` act as fee payer
/// (removing `payer` from the signer list) fits the wire limit, funds
/// `authority` from `payer`, executes the transaction signed by `authority` +
/// `other_signers`, and sweeps surplus SOL back to `payer`.
#[allow(clippy::too_many_arguments)]
pub async fn send_with_funded_authority_fallback<Blockchain, F>(
    rpc: &RpcClient<Blockchain>,
    payer: &SigningKey,
    authority: &SigningKey,
    other_signers: &[&dyn Signer],
    compute_unit_limit: u32,
    extra_rent_lamports: u64,
    build_instructions: F,
) -> Result<()>
where
    Blockchain: Rpc,
    F: Fn(Address) -> Result<Vec<Instruction>>,
{
    let payer_addr = payer.address();
    let authority_addr = authority.address();
    let commitment = rpc.rpc().commitment();

    let mut primary_candidates: Vec<&dyn Signer> = Vec::with_capacity(1 + other_signers.len());
    primary_candidates.push(authority);
    primary_candidates.extend_from_slice(other_signers);
    let primary_extra = dedup_extra_signers(payer, &primary_candidates);
    let primary_ixs = build_instructions(payer_addr)?;

    if fits_wire_size(
        payer,
        &primary_extra,
        compute_unit_limit,
        &primary_ixs,
        rpc.tx_version(),
    ) {
        rpc.send_instructions_with_signers_and_compute_unit_limit(
            payer,
            compute_unit_limit,
            primary_ixs,
            &primary_extra,
            commitment,
            false,
        )
        .await
        .map_err(Error::Rpc)?;
        return Ok(());
    }

    let fallback_extra = dedup_extra_signers(authority, other_signers);
    let fallback_ixs = build_instructions(authority_addr)?;
    if !fits_wire_size(
        authority,
        &fallback_extra,
        compute_unit_limit,
        &fallback_ixs,
        rpc.tx_version(),
    ) {
        return Err(Error::Invalid(
            "transaction exceeds the transaction size limit with the selected signers".into(),
        ));
    }

    let initial_balance = sol_balance_of(rpc, &authority_addr)
        .await
        .map_err(|e| Error::Sdk(format!("authority sol balance: {e}")))?
        .lamports();
    let rent = get_rent(rpc).await.unwrap_or_default();
    let rent_min_0 = rent_exempt_minimum(&rent, 0)
        .map_err(|e| Error::Sdk(format!("rent minimum: {e}")))?
        .lamports();
    let priority = rpc.priority_fee().unwrap_or(0);
    let fallback_sigs = 1 + fallback_extra.len() as u64;
    let main_fee = fallback_sigs
        .saturating_mul(LAMPORTS_PER_SIGNATURE)
        .saturating_add(priority);
    let sweep_fee = LAMPORTS_PER_SIGNATURE.saturating_add(priority);
    let topup = compute_topup(
        initial_balance,
        rent_min_0,
        extra_rent_lamports,
        main_fee,
        sweep_fee,
    );

    if topup > 0 {
        let transfer_ix =
            system_instruction::transfer(&payer_addr.into(), &authority_addr.into(), topup);
        rpc.send_instructions_with_signers_and_compute_unit_limit(
            payer,
            unique_transfer_cu(),
            vec![transfer_ix],
            &[],
            commitment,
            false,
        )
        .await
        .map_err(Error::Rpc)?;
    }

    let main_result = rpc
        .send_instructions_with_signers_and_compute_unit_limit(
            authority,
            compute_unit_limit,
            fallback_ixs,
            &fallback_extra,
            commitment,
            false,
        )
        .await
        .map_err(Error::Rpc);

    // Best-effort sweep of surplus SOL back to payer regardless of main outcome.
    match sol_balance_of(rpc, &authority_addr).await {
        Ok(post_balance) => {
            if let Some(sweep_amount) =
                compute_sweep(post_balance.lamports(), initial_balance, sweep_fee)
            {
                let sweep_ix = system_instruction::transfer(
                    &authority_addr.into(),
                    &payer_addr.into(),
                    sweep_amount,
                );
                if let Err(sweep_err) = rpc
                    .send_instructions_with_signers_and_compute_unit_limit(
                        authority,
                        unique_transfer_cu(),
                        vec![sweep_ix],
                        &[],
                        commitment,
                        false,
                    )
                    .await
                {
                    warn!(
                        authority = %authority_addr,
                        payer = %payer_addr,
                        error = %sweep_err,
                        "failed to sweep leftover lamports after funded authority fallback"
                    );
                }
            }
        }
        Err(err) => {
            warn!(
                authority = %authority_addr,
                payer = %payer_addr,
                error = %err,
                "failed to read authority balance for surplus sweep"
            );
        }
    }

    main_result?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::compute::{REQUEST_STAKE_UNLOCK_CU, UNSTAKE_FROM_POOL_CU};
    use tape_api::instruction::{
        build_merge_pool_stake_ix, build_request_stake_unlock_ix, build_split_pool_stake_ix,
        build_unstake_from_pool_ix,
    };
    use tape_core::staking::{PoolRate, StakePhase, StakeState, StakedTape};
    use tape_crypto::SignatureScheme;

    use super::*;

    #[test]
    fn parse_tape_amount_accepts_positive_and_rejects_zero_or_invalid() {
        assert_eq!(parse_tape_amount("100").expect("100").flux(), 100 * TAPE::SCALE);
        assert_eq!(parse_tape_amount("12.5").expect("12.5").flux(), 12_500_000_000);
        assert_eq!(parse_tape_amount("0.000000001").expect("1 flux").flux(), 1);
        assert!(parse_tape_amount("0").is_err());
        assert!(parse_tape_amount("0.0").is_err());
        assert!(parse_tape_amount("-5").is_err());
        assert!(parse_tape_amount("abc").is_err());
        assert!(parse_tape_amount("1.0000000001").is_err());
    }

    #[test]
    fn stake_status_tracks_active_unlocking_withdrawable_and_withdrawn() {
        let mut stake = Stake {
            authority: Address::new_unique(),
            pool: Address::new_unique(),
            inner: StakedTape::new(TAPE(100), EpochNumber(10)),
        };
        assert_eq!(stake_status(&stake, EpochNumber(9)), "active");
        assert_eq!(stake_status(&stake, EpochNumber(10)), "active");

        stake.inner.set_withdrawing(EpochNumber(15));
        assert_eq!(stake_status(&stake, EpochNumber(14)), "unlocking");
        assert_eq!(stake_status(&stake, EpochNumber(15)), "withdrawable");
        assert_eq!(stake_status(&stake, EpochNumber(16)), "withdrawable");

        stake.inner.state = StakeState {
            phase: StakePhase::Withdrawn.into(),
            unstake_epoch: EpochNumber(0),
        };
        assert_eq!(stake_status(&stake, EpochNumber(16)), "withdrawn");
    }

    #[test]
    fn wire_fit_unlock_and_unstake_detect_two_pq_fallback() {
        let pq_payer = SigningKey::generate(SignatureScheme::MlDsa44).expect("pq payer");
        let pq_stake = SigningKey::generate(SignatureScheme::MlDsa44).expect("pq stake");
        let ed_payer = SigningKey::generate(SignatureScheme::Ed25519).expect("ed payer");
        let pool = Address::new_unique();
        let rate = PoolRate::zeroed();

        // Two distinct ML-DSA-44 signers + PoolRate exceed the transaction size limit and trigger funded fallback
        let unlock_2pq = build_request_stake_unlock_ix(
            pq_payer.address(),
            pq_stake.address(),
            pool,
            rate,
        );
        assert!(!fits_wire_size(
            &pq_payer,
            &[&pq_stake],
            REQUEST_STAKE_UNLOCK_CU,
            &[unlock_2pq],
            TxVersion::Auto,
        ));

        let unstake_2pq = build_unstake_from_pool_ix(
            pq_payer.address(),
            pq_stake.address(),
            pool,
            rate,
        );
        assert!(!fits_wire_size(
            &pq_payer,
            &[&pq_stake],
            UNSTAKE_FROM_POOL_CU,
            &[unstake_2pq],
            TxVersion::Auto,
        ));

        // Mixed Ed25519 payer + ML-DSA-44 stake fits in one transaction
        let unlock_mixed = build_request_stake_unlock_ix(
            ed_payer.address(),
            pq_stake.address(),
            pool,
            rate,
        );
        assert!(fits_wire_size(
            &ed_payer,
            &[&pq_stake],
            REQUEST_STAKE_UNLOCK_CU,
            &[unlock_mixed],
            TxVersion::Auto,
        ));
    }

    #[test]
    fn wire_fit_split_and_merge_handle_two_and_three_pq_signers() {
        let pq_payer = SigningKey::generate(SignatureScheme::MlDsa44).expect("pq payer");
        let pq_source = SigningKey::generate(SignatureScheme::MlDsa44).expect("pq source");
        let pq_dest = SigningKey::generate(SignatureScheme::MlDsa44).expect("pq dest");
        let ed_payer = SigningKey::generate(SignatureScheme::Ed25519).expect("ed payer");
        let pool = Address::new_unique();
        let amount = TAPE(1_000_000_000);

        // Three distinct ML-DSA-44 signers exceed the transaction size limit
        let split_3pq = build_split_pool_stake_ix(
            pq_payer.address(),
            pq_source.address(),
            pool,
            pq_dest.address(),
            amount,
        );
        assert!(!fits_wire_size(
            &pq_payer,
            &[&pq_source, &pq_dest],
            SPLIT_MERGE_STAKE_CU,
            &[split_3pq],
            TxVersion::Auto,
        ));

        // Fallback where source acts as fee payer (2 distinct ML-DSA-44 signers) fits cleanly!
        let split_2pq = build_split_pool_stake_ix(
            pq_source.address(),
            pq_source.address(),
            pool,
            pq_dest.address(),
            amount,
        );
        assert!(fits_wire_size(
            &pq_source,
            &[&pq_dest],
            SPLIT_MERGE_STAKE_CU,
            &[split_2pq],
            TxVersion::Auto,
        ));

        let merge_3pq = build_merge_pool_stake_ix(
            pq_payer.address(),
            pq_source.address(),
            pool,
            pq_dest.address(),
        );
        assert!(!fits_wire_size(
            &pq_payer,
            &[&pq_source, &pq_dest],
            SPLIT_MERGE_STAKE_CU,
            &[merge_3pq],
            TxVersion::Auto,
        ));

        let merge_2pq = build_merge_pool_stake_ix(
            pq_source.address(),
            pq_source.address(),
            pool,
            pq_dest.address(),
        );
        assert!(fits_wire_size(
            &pq_source,
            &[&pq_dest],
            SPLIT_MERGE_STAKE_CU,
            &[merge_2pq],
            TxVersion::Auto,
        ));

        // Ed25519 payer + 2 ML-DSA-44 stake keys fits directly in one transaction
        let split_mixed = build_split_pool_stake_ix(
            ed_payer.address(),
            pq_source.address(),
            pool,
            pq_dest.address(),
            amount,
        );
        assert!(fits_wire_size(
            &ed_payer,
            &[&pq_source, &pq_dest],
            SPLIT_MERGE_STAKE_CU,
            &[split_mixed],
            TxVersion::Auto,
        ));
    }

    #[test]
    fn required_lamports_covers_funded_authority_fallback() {
        let rent_min_0 = 890_880;
        // Single-tx 2 signers: 2 * 5000
        assert_eq!(
            required_lamports_with_fallback(true, 2, 1, 0, rent_min_0, 0, None),
            2 * LAMPORTS_PER_SIGNATURE
        );
        // Funded fallback (unfunded authority): rent_min_0 + 3 * 5000
        assert_eq!(
            required_lamports_with_fallback(false, 2, 1, 0, rent_min_0, 0, None),
            rent_min_0 + 3 * LAMPORTS_PER_SIGNATURE
        );
        // Funded fallback (authority already rent-exempt): 2 * 5000
        assert_eq!(
            required_lamports_with_fallback(false, 2, 1, rent_min_0, rent_min_0, 0, None),
            2 * LAMPORTS_PER_SIGNATURE
        );
        // Funded fallback for split (2 fallback signers + extra rent)
        let extra_rent = 3_500_000;
        assert_eq!(
            required_lamports_with_fallback(false, 3, 2, 0, rent_min_0, extra_rent, None),
            extra_rent + rent_min_0 + 4 * LAMPORTS_PER_SIGNATURE
        );
    }
}
