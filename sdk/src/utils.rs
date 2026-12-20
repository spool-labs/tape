//! Shared transaction sizing and fee-funding helpers.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::OnceLock;

use solana_hash::Hash as Blockhash;
use solana_instruction::Instruction;
use solana_system_interface::instruction as system_instruction;
use tape_crypto::{Address, Signer};
use tape_rpc::{CommitmentLevel, Rpc, SentTransaction};
use tape_rpc_client::{
    max_wire_size_for_signers, parse_tape_error, sign_transaction, tx_wire_size, RpcClient,
    TxVersion,
};
use tracing::warn;

use crate::balance::{get_rent, rent_exempt_minimum, sol_balance_of};
use crate::error::TapedriveError;
use crate::tape::price::LAMPORTS_PER_SIGNATURE;

/// Base compute unit limit for single-instruction top-up and sweep transfers.
const TRANSFER_CU: u32 = 1_000;

/// Modulo range added to `TRANSFER_CU` so back-to-back identical transfers on
/// the same cached blockhash produce distinct transaction hashes.
const TRANSFER_CU_SPAN: u32 = 50_000;

/// Return a unique compute unit limit for a funding or sweep transfer.
fn unique_transfer_cu() -> u32 {
    static COUNTER: OnceLock<AtomicU32> = OnceLock::new();
    let counter = COUNTER.get_or_init(|| AtomicU32::new(rand::random::<u32>()));
    TRANSFER_CU + (counter.fetch_add(1, Ordering::Relaxed) % TRANSFER_CU_SPAN)
}

/// Return whether signing `instructions` with `payer` and `signers` fits the
/// wire transaction size limit for `tx_version`.
pub(crate) fn fits_wire_size(
    payer: &dyn Signer,
    signers: &[&dyn Signer],
    compute_unit_limit: u32,
    instructions: &[Instruction],
    tx_version: TxVersion,
) -> bool {
    let max_size = max_wire_size_for_signers(payer, signers, tx_version);
    sign_transaction(
        payer,
        signers,
        compute_unit_limit,
        instructions,
        Blockhash::default(),
        tx_version,
    )
    .and_then(|wire| tx_wire_size(&wire))
    .is_ok_and(|len| len <= max_size)
}

/// Submit instructions with `payer` and `authority`, falling back to
/// funding `authority` from `payer`, submitting with `authority` alone,
/// and sweeping leftover lamports back when the two-signer transaction
/// exceeds the wire size limit.
///
/// When `account_rent_bytes` is `Some(len)`, the transfer also covers rent
/// for a newly created account of `len` bytes funded by the fee payer.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn send_or_fund_authority<Blockchain, F>(
    rpc: &RpcClient<Blockchain>,
    payer: &dyn Signer,
    authority: &dyn Signer,
    compute_unit_limit: u32,
    account_rent_bytes: Option<usize>,
    commitment: CommitmentLevel,
    skip_preflight: bool,
    build_instructions: F,
) -> Result<SentTransaction, TapedriveError>
where
    Blockchain: Rpc,
    F: Fn(Address) -> Result<Vec<Instruction>, TapedriveError>,
{
    let payer_addr = payer.address();
    let authority_addr = authority.address();
    let primary_ixs = build_instructions(payer_addr)?;
    let extra_signers: &[&dyn Signer] = if payer_addr == authority_addr {
        &[]
    } else {
        &[authority]
    };

    if payer_addr == authority_addr
        || fits_wire_size(
            payer,
            extra_signers,
            compute_unit_limit,
            &primary_ixs,
            rpc.tx_version(),
        )
    {
        return rpc
            .send_instructions_with_signers_and_compute_unit_limit(
                payer,
                compute_unit_limit,
                primary_ixs,
                extra_signers,
                commitment,
                skip_preflight,
            )
            .await
            .map_err(Into::into);
    }

    let authority_ixs = build_instructions(authority_addr)?;
    let (initial_balance, topup, sweep_fee) =
        plan_authority_funding(rpc, &authority_addr, account_rent_bytes).await?;

    let confirm_level = rpc.rpc().commitment();
    if topup > 0 {
        let transfer_ix =
            system_instruction::transfer(&payer_addr.into(), &authority_addr.into(), topup);
        rpc.send_instructions_with_signers_and_compute_unit_limit(
            payer,
            unique_transfer_cu(),
            vec![transfer_ix],
            &[],
            confirm_level,
            false,
        )
        .await?;
    }

    let main_result = rpc
        .send_instructions_with_signers_and_compute_unit_limit(
            authority,
            compute_unit_limit,
            authority_ixs,
            &[],
            confirm_level,
            skip_preflight,
        )
        .await
        .map_err(TapedriveError::from);

    if let Err(sweep_err) =
        sweep_surplus_rpc(rpc, authority, payer_addr, initial_balance, sweep_fee, confirm_level)
            .await
    {
        warn!(
            authority = %authority_addr,
            payer = %payer_addr,
            error = %sweep_err,
            "failed to sweep leftover lamports after funded authority fallback"
        );
    }

    main_result
}

/// TapeSVM variant of [`send_or_fund_authority`] using `send_wire_transactions`.
pub(crate) async fn send_tapesvm_or_fund_authority<Blockchain, F>(
    rpc: &RpcClient<Blockchain>,
    payer: &dyn Signer,
    authority: &dyn Signer,
    compute_unit_limit: u32,
    build_instructions: F,
) -> Result<SentTransaction, TapedriveError>
where
    Blockchain: Rpc,
    F: Fn(Address) -> Result<Vec<Instruction>, TapedriveError>,
{
    let payer_addr = payer.address();
    let authority_addr = authority.address();
    let primary_ixs = build_instructions(payer_addr)?;
    let extra_signers: &[&dyn Signer] = if payer_addr == authority_addr {
        &[]
    } else {
        &[authority]
    };

    if payer_addr == authority_addr
        || fits_wire_size(
            payer,
            extra_signers,
            compute_unit_limit,
            &primary_ixs,
            rpc.tx_version(),
        )
    {
        return submit_tapesvm_wire(rpc, payer, extra_signers, compute_unit_limit, &primary_ixs)
            .await;
    }

    let authority_ixs = build_instructions(authority_addr)?;
    let (initial_balance, topup, sweep_fee) =
        plan_authority_funding(rpc, &authority_addr, None).await?;

    if topup > 0 {
        let transfer_ix =
            system_instruction::transfer(&payer_addr.into(), &authority_addr.into(), topup);
        submit_tapesvm_wire(rpc, payer, &[], unique_transfer_cu(), &[transfer_ix]).await?;
    }

    let main_result =
        submit_tapesvm_wire(rpc, authority, &[], compute_unit_limit, &authority_ixs).await;

    if let Err(sweep_err) =
        sweep_surplus_tapesvm(rpc, authority, payer_addr, initial_balance, sweep_fee).await
    {
        warn!(
            authority = %authority_addr,
            payer = %payer_addr,
            error = %sweep_err,
            "failed to sweep leftover lamports after tapesvm funded authority fallback"
        );
    }

    main_result
}

async fn submit_tapesvm_wire<Blockchain: Rpc>(
    rpc: &RpcClient<Blockchain>,
    payer: &dyn Signer,
    extra_signers: &[&dyn Signer],
    compute_unit_limit: u32,
    instructions: &[Instruction],
) -> Result<SentTransaction, TapedriveError> {
    let blockhash = rpc.rpc().get_latest_blockhash().await?;
    let transaction = sign_transaction(
        payer,
        extra_signers,
        compute_unit_limit,
        instructions,
        blockhash.hash,
        rpc.tx_version(),
    )?;

    let verdicts = rpc.rpc().send_wire_transactions(&[transaction]).await?;
    match verdicts.into_iter().next() {
        Some(Ok(txid)) => Ok(SentTransaction {
            txid,
            last_valid: blockhash.last_valid,
        }),
        Some(Err(err)) => {
            warn!(verdict = ?parse_tape_error(&err), %err, "register refused");
            Err(TapedriveError::Rpc(err))
        }
        None => Err(TapedriveError::InvalidArgument(
            "register send came back with no verdict".into(),
        )),
    }
}

async fn plan_authority_funding<Blockchain: Rpc>(
    rpc: &RpcClient<Blockchain>,
    authority_addr: &Address,
    account_rent_bytes: Option<usize>,
) -> Result<(u64, u64, u64), TapedriveError> {
    let initial_balance = sol_balance_of(rpc, authority_addr).await?.lamports();
    let rent = get_rent(rpc).await.unwrap_or_default();
    let rent_min_0 = rent_exempt_minimum(&rent, 0)?.lamports();
    let extra_lamports = match account_rent_bytes {
        Some(len) => rent_exempt_minimum(&rent, len)?.lamports(),
        None => 0,
    };

    let priority_fee = rpc.priority_fee();
    let main_fee = estimated_tx_fee(priority_fee);
    let sweep_fee = estimated_tx_fee(priority_fee);
    let topup = compute_topup(
        initial_balance,
        rent_min_0,
        extra_lamports,
        main_fee,
        sweep_fee,
    );

    Ok((initial_balance, topup, sweep_fee))
}

async fn sweep_surplus_rpc<Blockchain: Rpc>(
    rpc: &RpcClient<Blockchain>,
    authority: &dyn Signer,
    payer_addr: Address,
    initial_balance: u64,
    sweep_fee: u64,
    commitment: CommitmentLevel,
) -> Result<(), TapedriveError> {
    let authority_addr = authority.address();
    let post_balance = sol_balance_of(rpc, &authority_addr).await?.lamports();
    let Some(sweep_amount) = compute_sweep(post_balance, initial_balance, sweep_fee) else {
        return Ok(());
    };
    let sweep_ix =
        system_instruction::transfer(&authority_addr.into(), &payer_addr.into(), sweep_amount);
    rpc.send_instructions_with_signers_and_compute_unit_limit(
        authority,
        unique_transfer_cu(),
        vec![sweep_ix],
        &[],
        commitment,
        false,
    )
    .await?;
    Ok(())
}

async fn sweep_surplus_tapesvm<Blockchain: Rpc>(
    rpc: &RpcClient<Blockchain>,
    authority: &dyn Signer,
    payer_addr: Address,
    initial_balance: u64,
    sweep_fee: u64,
) -> Result<(), TapedriveError> {
    let authority_addr = authority.address();
    let post_balance = sol_balance_of(rpc, &authority_addr).await?.lamports();
    let Some(sweep_amount) = compute_sweep(post_balance, initial_balance, sweep_fee) else {
        return Ok(());
    };
    let sweep_ix =
        system_instruction::transfer(&authority_addr.into(), &payer_addr.into(), sweep_amount);
    submit_tapesvm_wire(rpc, authority, &[], unique_transfer_cu(), &[sweep_ix]).await?;
    Ok(())
}

fn estimated_tx_fee(priority_fee_lamports: Option<u64>) -> u64 {
    LAMPORTS_PER_SIGNATURE.saturating_add(priority_fee_lamports.unwrap_or(0))
}

/// Compute the lamports to transfer from `payer` to `authority` so `authority`
/// can pay fees, fund any newly created account, stay rent-exempt, and sweep
/// any surplus back to `payer`.
fn compute_topup(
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
fn compute_sweep(post_balance: u64, initial_balance: u64, sweep_fee: u64) -> Option<u64> {
    let refundable = post_balance.saturating_sub(initial_balance);
    (refundable > sweep_fee).then(|| refundable - sweep_fee)
}

#[cfg(test)]
mod tests {
    use tape_api::instruction::build_register_reader_ix;
    use tape_api::state::READER_ALG_MLKEM768_X25519;
    use tape_crypto::SigningKey;
    use tape_privacy::share::reader_hybrid_public_key;

    use super::*;

    #[test]
    fn topup_and_sweep_zero_initial_balance_reaches_exact_zero() {
        let rent_min_0 = 890_880;
        let main_fee = 5_000;
        let sweep_fee = 5_000;
        let extra = 9_850_000;

        let topup = compute_topup(0, rent_min_0, extra, main_fee, sweep_fee);
        assert_eq!(topup, extra + main_fee + sweep_fee + rent_min_0);

        // After creating the account and paying the fee, sweeping leaves exact 0.
        let post_balance = topup - extra - main_fee;
        let sweep = compute_sweep(post_balance, 0, sweep_fee).expect("should sweep");
        assert_eq!(post_balance - sweep - sweep_fee, 0);

        // If the account already existed (0 extra spent), all unused rent returns too.
        let post_reused = topup - main_fee;
        let sweep_reused = compute_sweep(post_reused, 0, sweep_fee).expect("should sweep");
        assert_eq!(post_reused - sweep_reused - sweep_fee, 0);
        assert_eq!(sweep_reused, extra + rent_min_0);
    }

    #[test]
    fn topup_and_sweep_preserves_existing_authority_balance() {
        let rent_min_0 = 890_880;
        let initial = 2_500_000;
        let main_fee = 5_000;
        let sweep_fee = 5_000;

        // No extra rent needed: top-up covers only main_fee, no sweep needed.
        let topup = compute_topup(initial, rent_min_0, 0, main_fee, sweep_fee);
        assert_eq!(topup, main_fee);
        let post = initial + topup - main_fee;
        assert_eq!(compute_sweep(post, initial, sweep_fee), None);

        // With unused extra rent: sweep returns unused rent and preserves initial balance.
        let extra = 9_850_000;
        let topup_with_extra = compute_topup(initial, rent_min_0, extra, main_fee, sweep_fee);
        let post_unused = initial + topup_with_extra - main_fee;
        let sweep = compute_sweep(post_unused, initial, sweep_fee).expect("should sweep");
        assert_eq!(post_unused - sweep - sweep_fee, initial);
    }

    #[test]
    fn fits_wire_size_detects_two_pq_reader_register_overflow() {
        let pq_payer = SigningKey::generate_ml_dsa_44().expect("pq payer");
        let pq_reader = SigningKey::generate_ml_dsa_44().expect("pq reader");
        let ed_payer = SigningKey::generate_ed25519().expect("ed payer");
        let key = reader_hybrid_public_key(&pq_reader);

        // Two ML-DSA-44 signers plus a hybrid reader key overflow.
        let two_pq_ix = build_register_reader_ix(
            pq_payer.address(),
            pq_reader.address(),
            READER_ALG_MLKEM768_X25519,
            &key,
        );
        assert!(!fits_wire_size(
            &pq_payer,
            &[&pq_reader],
            200_000,
            &[two_pq_ix],
            TxVersion::Auto,
        ));

        // One ML-DSA-44 signer fits cleanly.
        let one_pq_ix = build_register_reader_ix(
            pq_reader.address(),
            pq_reader.address(),
            READER_ALG_MLKEM768_X25519,
            &key,
        );
        assert!(fits_wire_size(
            &pq_reader,
            &[],
            200_000,
            &[one_pq_ix],
            TxVersion::Auto,
        ));

        // Mixed Ed25519 payer + ML-DSA-44 reader fits in one transaction.
        let mixed_ix = build_register_reader_ix(
            ed_payer.address(),
            pq_reader.address(),
            READER_ALG_MLKEM768_X25519,
            &key,
        );
        assert!(fits_wire_size(
            &ed_payer,
            &[&pq_reader],
            200_000,
            &[mixed_ix],
            TxVersion::Auto,
        ));
    }

    #[test]
    fn unique_transfer_cu_produces_distinct_v2_txids_on_same_blockhash() {
        let payer = SigningKey::generate_ml_dsa_44().expect("pq payer");
        let dest = SigningKey::generate_ml_dsa_44().expect("pq dest").address();
        let ix = system_instruction::transfer(&payer.address().into(), &dest.into(), 900_880);
        let blockhash = Blockhash::new_unique();

        let tx1 = sign_transaction(
            &payer,
            &[],
            unique_transfer_cu(),
            &[ix.clone()],
            blockhash,
            TxVersion::Auto,
        )
        .expect("sign tx1");
        let tx2 = sign_transaction(
            &payer,
            &[],
            unique_transfer_cu(),
            &[ix],
            blockhash,
            TxVersion::Auto,
        )
        .expect("sign tx2");

        assert_ne!(
            tx1.txid().expect("tx1 txid"),
            tx2.txid().expect("tx2 txid")
        );
    }

    #[test]
    fn estimated_tx_fee_adds_flat_priority_fee() {
        assert_eq!(estimated_tx_fee(None), LAMPORTS_PER_SIGNATURE);
        assert_eq!(estimated_tx_fee(Some(2_500)), LAMPORTS_PER_SIGNATURE + 2_500);
    }

    #[test]
    fn fits_wire_size_covers_two_pq_stake_with_pool() {
        use tape_api::compute::STAKE_WITH_POOL_CU;
        use tape_api::helpers::build_authority_with_tokens_ix;
        use tape_api::instruction::build_stake_with_pool_ix;
        use tape_core::types::coin::{Coin, TAPE};

        let pq_payer = SigningKey::generate_ml_dsa_44().expect("pq payer");
        let pq_stake = SigningKey::generate_ml_dsa_44().expect("pq stake");
        let pool = Address::new_unique();
        let amount = Coin::<TAPE>::new(1_000_000_000);

        let mut ixs = build_authority_with_tokens_ix(pq_payer.address(), pq_stake.address(), amount)
            .expect("authority token ixs");
        ixs.push(build_stake_with_pool_ix(
            pq_payer.address(),
            pq_stake.address(),
            pool,
            amount,
        ));

        assert!(fits_wire_size(
            &pq_payer,
            &[&pq_stake],
            STAKE_WITH_POOL_CU,
            &ixs,
            TxVersion::Auto,
        ));
    }
}
