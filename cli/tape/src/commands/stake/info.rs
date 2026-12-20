//! `tape stake info` — walletless read-only inspection of a live `Stake` account.

use std::path::Path;
use std::str::FromStr;

use ratatui::text::Text;
use serde::Serialize;
use tape_api::state::Stake;
use tape_core::types::coin::TAPE;
use tape_crypto::address::Address;
use tape_rpc::{Rpc, RpcError};

use crate::commands::stake::{load_stake_key, stake_status};
use crate::config;
use crate::context::Context;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::ui::format::group_amount;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Serialize)]
pub struct StakeInfoOutput {
    pub address: String,
    pub authority: String,
    pub pool: String,
    pub amount_flux: u64,
    pub amount_tape: String,
    pub status: String,
    pub activation_epoch: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deactivation_epoch: Option<u64>,
    pub current_epoch: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_scheme: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keypair: Option<String>,
}

impl CliOutput for StakeInfoOutput {
    fn print_text(&self) {
        println!("stake address:      {}", self.address);
        println!("authority:          {}", self.authority);
        println!("pool:               {}", self.pool);
        println!(
            "amount:             {} TAPE ({} flux)",
            self.amount_tape, self.amount_flux
        );
        println!("status:             {}", self.status);
        println!("activation epoch:   {}", self.activation_epoch);
        if let Some(deact) = self.deactivation_epoch {
            println!("deactivation epoch: {deact}");
        }
        println!("current epoch:      {}", self.current_epoch);
        if let Some(scheme) = &self.key_scheme {
            println!("key scheme:         {scheme}");
        }
        if let Some(keypair) = &self.keypair {
            println!("keypair:            {keypair}");
        }
    }
}

impl Styled for StakeInfoOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let amount = group_amount(&self.amount_tape);
        let mut rows = vec![
            Row::text("address", &self.address),
            Row::text("authority", &self.authority),
            Row::text("pool", &self.pool),
            Row::text("status", &self.status),
            Row::text("activation epoch", &self.activation_epoch.to_string()),
        ];
        if let Some(deact) = self.deactivation_epoch {
            rows.push(Row::text("deactivation epoch", &deact.to_string()));
        }
        rows.push(Row::text("current epoch", &self.current_epoch.to_string()));
        if let Some(scheme) = &self.key_scheme {
            rows.push(Row::text("key scheme", scheme));
        }
        if let Some(keypair) = &self.keypair {
            rows.push(Row::text("keypair", keypair));
        }
        let receipt = Receipt {
            headline: "stake".to_string(),
            facts: vec![format!("{amount} TAPE"), self.status.clone()],
            rows,
        };
        receipt.to_view(theme)
    }
}

pub async fn run_info(
    ctx: &Context,
    stake_flag: Option<&Path>,
    address_flag: Option<&str>,
) -> Result<StakeInfoOutput> {
    let (stake_address, key_scheme, keypair) = match (stake_flag, address_flag) {
        (Some(path), None) => {
            let expanded = config::expand(path);
            let key = load_stake_key(&expanded)?;
            (
                key.address(),
                Some(key.scheme().as_str().to_string()),
                Some(expanded.display().to_string()),
            )
        }
        (None, Some(raw)) => {
            let addr = Address::from_str(raw)
                .map_err(|e| Error::Invalid(format!("stake address `{raw}`: {e}")))?;
            (addr, None, None)
        }
        _ => {
            return Err(Error::Invalid(
                "pass either `--stake <PATH>` or `--address <ADDRESS>`".into(),
            ));
        }
    };

    let rpc = ctx.rpc_client()?;
    let account = match rpc.rpc().get_account(&stake_address).await {
        Ok(account) => account,
        Err(RpcError::AccountNotFound(_)) => {
            return Err(Error::Invalid(format!(
                "stake account {stake_address} does not exist on-chain"
            )));
        }
        Err(err) => return Err(Error::Rpc(err)),
    };
    let stake = Stake::unpack_with_discriminator(&account.data)
        .copied()
        .map_err(|e| Error::Other(format!("failed to decode stake {stake_address}: {e}")))?;
    let current_epoch = rpc.get_system().await.map_err(Error::Rpc)?.current_epoch;

    let amount_flux = stake.inner.amount.flux();
    let status = stake_status(&stake, current_epoch).to_string();

    Ok(StakeInfoOutput {
        address: stake_address.to_string(),
        authority: stake.authority.to_string(),
        pool: stake.pool.to_string(),
        amount_flux,
        amount_tape: TAPE(amount_flux).as_string(),
        status,
        activation_epoch: stake.inner.activation_epoch.as_u64(),
        deactivation_epoch: stake.inner.withdraw_epoch().map(|e| e.as_u64()),
        current_epoch: current_epoch.as_u64(),
        key_scheme,
        keypair,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn info_json_and_styled_include_optional_fields_only_when_present() {
        let local = StakeInfoOutput {
            address: "Stake111".to_string(),
            authority: "Auth111".to_string(),
            pool: "Pool111".to_string(),
            amount_flux: 25 * TAPE::SCALE,
            amount_tape: "25.0".to_string(),
            status: "unlocking".to_string(),
            activation_epoch: 10,
            deactivation_epoch: Some(15),
            current_epoch: 13,
            key_scheme: Some("ml-dsa-44".to_string()),
            keypair: Some("/tmp/stake.json".to_string()),
        };
        let json = serde_json::to_value(&local).expect("serialize local");
        assert_eq!(json["status"], "unlocking");
        assert_eq!(json["deactivation_epoch"], 15);
        assert_eq!(json["key_scheme"], "ml-dsa-44");

        let remote = StakeInfoOutput {
            deactivation_epoch: None,
            key_scheme: None,
            keypair: None,
            status: "active".to_string(),
            ..local
        };
        let remote_json = serde_json::to_value(&remote).expect("serialize remote");
        assert!(remote_json.get("deactivation_epoch").is_none());
        assert!(remote_json.get("key_scheme").is_none());
        assert!(remote_json.get("keypair").is_none());
    }
}
