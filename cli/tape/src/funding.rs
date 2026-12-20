//! Cost quotes checked against the paying wallet before a command spends.

use serde::Serialize;
use tape_api::compute::REGISTER_READER_CU;
use tape_api::dynamic::DynamicState;
use tape_api::instruction::build_register_reader_ix;
use tape_api::state::{MLKEM768_X25519_EK_BYTES, Reader, READER_ALG_MLKEM768_X25519};
use tape_core::types::coin::{Coin, SOL, TAPE};
use tape_crypto::address::Address;
use tape_crypto::{Signer, SigningKey};
use tape_rpc::Rpc;
use tape_rpc_client::{
    max_wire_size_for_signers, sign_transaction, tx_wire_size, RpcClient, TxVersion,
};
use tape_sdk::balance::{get_rent, rent_exempt_minimum, sol_balance_of, tape_balance_of};
use tape_sdk::tape::price::LAMPORTS_PER_SIGNATURE;

use crate::context::{CliSdk, Context};
use crate::error::{Error, Result};
use crate::ui::receipt::Row;

/// Enough SOL for one transaction signed by the payer and the tape key.
const MIN_FEE_LAMPORTS: u64 = 2 * LAMPORTS_PER_SIGNATURE;

/// What a command spends next to what the paying wallet holds. The TAPE
/// cost is exact; the SOL figure estimates rent and base fees.
#[derive(Serialize)]
pub struct Charge {
    pub cost_flux: u64,
    pub estimated_lamports: u64,
    pub balance_flux: u64,
    pub balance_lamports: u64,
    #[serde(skip_serializing)]
    pub wallet: Address,
}

impl Charge {
    /// Price a command against the wallet's current balances.
    pub async fn quote<Blockchain: Rpc>(
        rpc: &RpcClient<Blockchain>,
        wallet: Address,
        cost: Coin<TAPE>,
        lamports: Coin<SOL>,
    ) -> Result<Self> {
        let balance_flux = tape_balance_of(rpc, &wallet)
            .await
            .map_err(|error| Error::Sdk(format!("tape balance: {error}")))?;
        let balance_lamports = sol_balance_of(rpc, &wallet)
            .await
            .map_err(|error| Error::Sdk(format!("sol balance: {error}")))?;
        Ok(Self {
            cost_flux: cost.flux(),
            estimated_lamports: lamports.lamports(),
            balance_flux: balance_flux.flux(),
            balance_lamports: balance_lamports.lamports(),
            wallet,
        })
    }

    /// Whether the wallet holds enough of both assets.
    pub fn is_covered(&self) -> bool {
        self.balance_flux >= self.cost_flux && self.balance_lamports >= self.estimated_lamports
    }

    /// Fail before anything is signed when the wallet cannot pay.
    pub fn ensure_covered(&self) -> Result<()> {
        if self.is_covered() {
            return Ok(());
        }
        Err(Error::InsufficientFunds {
            wallet: self.wallet.to_string(),
            needed: self.cost_text(),
            balance: self.balance_text(),
        })
    }

    /// `0.016 TAPE + ~0.0056 SOL`
    pub fn cost_text(&self) -> String {
        format!(
            "{} TAPE + ~{} SOL",
            TAPE(self.cost_flux).as_string(),
            SOL(self.estimated_lamports).as_string()
        )
    }

    /// `10 TAPE, 1.5 SOL`
    pub fn balance_text(&self) -> String {
        format!(
            "{} TAPE, {} SOL",
            TAPE(self.balance_flux).as_string(),
            SOL(self.balance_lamports).as_string()
        )
    }

    /// The rows a dry run's receipt shows: what the purchase costs, and what the wallet holds
    pub fn rows(&self) -> Vec<Row> {
        let wallet = match self.is_covered() {
            true => self.balance_text(),
            false => format!("{}, too little for this", self.balance_text()),
        };
        vec![Row::text("cost", &self.cost_text()), Row::text("wallet", &wallet)]
    }
}

/// Fail before signing when the wallet cannot pay one transaction's fees.
/// Sends skip preflight, so an unfunded payer would otherwise hang until the
/// send times out.
pub async fn ensure_fee_balance(ctx: &Context) -> Result<()> {
    let wallet = ctx.payer()?.address();
    let rpc = ctx.rpc_client()?;
    let balance = sol_balance_of(&rpc, &wallet)
        .await
        .map_err(|error| Error::Sdk(format!("sol balance: {error}")))?;
    if balance.lamports() >= MIN_FEE_LAMPORTS {
        return Ok(());
    }
    Err(Error::InsufficientFunds {
        wallet: wallet.to_string(),
        needed: format!("~{} SOL in fees", SOL(MIN_FEE_LAMPORTS).as_string()),
        balance: format!("{} SOL", balance.as_string()),
    })
}

/// Fail before signing when the payer cannot cover `tape reader register`.
///
/// Mirrors `tape_sdk`'s `register_reader` / `send_or_fund_authority` paths so
/// both single-transaction registrations and two-ML-DSA-44 funded-authority
/// fallbacks check the actual SOL required (Reader PDA rent, authority rent
/// floor when funded, and transaction fees).
pub async fn ensure_reader_register_balance(
    ctx: &Context,
    sdk: &CliSdk,
    reader: &SigningKey,
) -> Result<()> {
    let payer = ctx.payer()?;
    let payer_addr = payer.address();
    let reader_addr = reader.address();
    let rpc = sdk.rpc();
    let payer_is_reader = payer_addr == reader_addr;
    let fits_single_tx = register_reader_fits_single_tx(payer, reader, rpc.tx_version());

    let balance = sol_balance_of(rpc, &payer_addr)
        .await
        .map_err(|error| Error::Sdk(format!("sol balance: {error}")))?;
    let rent = get_rent(rpc).await.unwrap_or_default();
    let rent_min_0 = rent_exempt_minimum(&rent, 0)
        .map_err(|error| Error::Sdk(format!("rent minimum: {error}")))?
        .lamports();
    let account_len = Reader::size_for_capacity(MLKEM768_X25519_EK_BYTES as u64);
    let reader_pda_rent = rent_exempt_minimum(&rent, account_len)
        .map_err(|error| Error::Sdk(format!("reader rent: {error}")))?
        .lamports();

    let reader_pda_exists = if fits_single_tx {
        sdk.get_reader(&reader_addr)
            .await
            .map_err(|error| Error::Sdk(format!("get_reader: {error}")))?
            .is_some()
    } else {
        // Funded-authority fallback transfers the full rent top-up up-front even
        // when updating an existing Reader PDA, then sweeps any surplus back.
        false
    };
    let reader_balance = if fits_single_tx {
        0
    } else {
        sol_balance_of(rpc, &reader_addr)
            .await
            .map_err(|error| Error::Sdk(format!("reader sol balance: {error}")))?
            .lamports()
    };

    let needed = reader_register_required_lamports(
        payer_is_reader,
        fits_single_tx,
        reader_pda_exists,
        reader_balance,
        rent_min_0,
        reader_pda_rent,
        rpc.priority_fee(),
    );

    if balance.lamports() >= needed {
        return Ok(());
    }
    let reason = if fits_single_tx && reader_pda_exists {
        "in fees"
    } else {
        "in rent and fees"
    };
    Err(Error::InsufficientFunds {
        wallet: payer_addr.to_string(),
        needed: format!("~{} SOL {reason}", SOL(needed).as_string()),
        balance: format!("{} SOL", balance.as_string()),
    })
}

/// Whether `RegisterReader` fits in a single transaction signed by `payer` and `reader`.
pub(crate) fn register_reader_fits_single_tx(
    payer: &SigningKey,
    reader: &SigningKey,
    tx_version: TxVersion,
) -> bool {
    let payer_addr = payer.address();
    let reader_addr = reader.address();
    if payer_addr == reader_addr {
        return true;
    }
    let dummy_key = [0u8; MLKEM768_X25519_EK_BYTES];
    let ix = build_register_reader_ix(
        payer_addr,
        reader_addr,
        READER_ALG_MLKEM768_X25519,
        &dummy_key,
    );
    let extra_signers: &[&dyn Signer] = &[reader];
    let max_size = max_wire_size_for_signers(payer, extra_signers, tx_version);
    sign_transaction(
        payer,
        extra_signers,
        REGISTER_READER_CU,
        &[ix],
        Default::default(),
        tx_version,
    )
    .and_then(|wire| tx_wire_size(&wire))
    .is_ok_and(|len| len <= max_size)
}

/// Exact SOL lamports required in the payer wallet for `tape reader register`.
pub(crate) fn reader_register_required_lamports(
    payer_is_reader: bool,
    fits_single_tx: bool,
    reader_pda_exists: bool,
    reader_balance: u64,
    rent_min_0: u64,
    reader_pda_rent: u64,
    priority_fee_lamports: Option<u64>,
) -> u64 {
    let tx_fee = LAMPORTS_PER_SIGNATURE.saturating_add(priority_fee_lamports.unwrap_or(0));
    if payer_is_reader {
        let rent = if reader_pda_exists { 0 } else { reader_pda_rent };
        return rent.saturating_add(tx_fee);
    }
    if fits_single_tx {
        let rent = if reader_pda_exists { 0 } else { reader_pda_rent };
        let fee = (2 * LAMPORTS_PER_SIGNATURE).saturating_add(priority_fee_lamports.unwrap_or(0));
        return rent.saturating_add(fee);
    }
    // Funded-authority fallback (`send_or_fund_authority` in `tape-sdk`):
    // `topup = reader_pda_rent + main_fee + sweep_fee + rent_min_0.saturating_sub(reader_balance)`
    // plus `transfer_fee` paid by the payer for the funding transfer itself.
    let rent_gap = rent_min_0.saturating_sub(reader_balance);
    let topup = reader_pda_rent
        .saturating_add(tx_fee)
        .saturating_add(tx_fee)
        .saturating_add(rent_gap);
    topup.saturating_add(tx_fee)
}

#[cfg(test)]
mod tests {
    use tape_sdk::SignatureScheme;

    use super::*;

    const RENT_MIN_0: u64 = 890_880;
    const READER_PDA_RENT: u64 = 9_850_000;

    #[test]
    fn reader_register_wire_fit_matches_signer_schemes() {
        let ed_payer = SigningKey::generate(SignatureScheme::Ed25519).expect("ed payer");
        let ed_reader = SigningKey::generate(SignatureScheme::Ed25519).expect("ed reader");
        let pq_payer = SigningKey::generate(SignatureScheme::MlDsa44).expect("pq payer");
        let pq_reader = SigningKey::generate(SignatureScheme::MlDsa44).expect("pq reader");

        assert!(register_reader_fits_single_tx(&ed_payer, &ed_reader, TxVersion::Auto));
        assert!(register_reader_fits_single_tx(&ed_payer, &pq_reader, TxVersion::Auto));
        assert!(register_reader_fits_single_tx(&pq_payer, &pq_payer, TxVersion::Auto));
        assert!(!register_reader_fits_single_tx(&pq_payer, &pq_reader, TxVersion::Auto));
    }

    #[test]
    fn reader_register_lamports_single_tx_and_funded_fallback() {
        // Self-paid new PDA vs existing PDA
        assert_eq!(
            reader_register_required_lamports(true, true, false, 0, RENT_MIN_0, READER_PDA_RENT, None),
            READER_PDA_RENT + LAMPORTS_PER_SIGNATURE,
        );
        assert_eq!(
            reader_register_required_lamports(true, true, true, 0, RENT_MIN_0, READER_PDA_RENT, None),
            LAMPORTS_PER_SIGNATURE,
        );

        // Distinct signers that fit in one tx: new PDA vs existing PDA
        assert_eq!(
            reader_register_required_lamports(false, true, false, 0, RENT_MIN_0, READER_PDA_RENT, None),
            READER_PDA_RENT + 2 * LAMPORTS_PER_SIGNATURE,
        );
        assert_eq!(
            reader_register_required_lamports(false, true, true, 0, RENT_MIN_0, READER_PDA_RENT, None),
            2 * LAMPORTS_PER_SIGNATURE,
        );

        // Funded-authority fallback (two distinct ML-DSA-44 keys) with unfunded reader
        assert_eq!(
            reader_register_required_lamports(false, false, false, 0, RENT_MIN_0, READER_PDA_RENT, None),
            READER_PDA_RENT + RENT_MIN_0 + 3 * LAMPORTS_PER_SIGNATURE,
        );

        // Funded-authority fallback when reader already holds rent floor
        assert_eq!(
            reader_register_required_lamports(
                false,
                false,
                false,
                RENT_MIN_0,
                RENT_MIN_0,
                READER_PDA_RENT,
                Some(2_000),
            ),
            READER_PDA_RENT + 3 * (LAMPORTS_PER_SIGNATURE + 2_000),
        );
    }
}
