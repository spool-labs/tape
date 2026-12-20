//! `tape stake list` — walletless read-only listing of local stake keys in
//! `~/.tape/stakes/` joined with live on-chain `Stake` state via batched
//! `getMultipleAccounts`.

use std::path::{Path, PathBuf};

use ratatui::text::{Line, Span, Text};
use serde::Serialize;
use tape_api::state::Stake;
use tape_core::types::coin::TAPE;
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_rpc::Rpc;
use tracing::warn;

use crate::commands::stake::{load_stake_key, stake_status, stakes_dir};
use crate::context::Context;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::ui::format::{group_amount, shorten};
use crate::ui::styled::Styled;
use crate::ui::surface::live_columns;
use crate::ui::table::{Align, Column, Table};
use crate::ui::theme::{Theme, LEAD_INDENT};

/// Agave's cap on one `getMultipleAccounts` request.
const MAX_ACCOUNTS_PER_REQUEST: usize = 100;

/// Characters of an address a narrow terminal keeps around an ellipsis.
const SHORT_ADDRESS: usize = 9;

#[derive(Serialize)]
pub struct StakeSummary {
    pub address: String,
    pub authority: String,
    pub pool: String,
    pub keypair: String,
    pub key_scheme: String,
    pub amount_flux: u64,
    pub amount_tape: String,
    pub status: String,
    pub activation_epoch: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deactivation_epoch: Option<u64>,
}

#[derive(Serialize)]
pub struct StakeListOutput {
    pub directory: String,
    pub count: usize,
    pub stakes: Vec<StakeSummary>,
}

impl StakeListOutput {
    fn table(&self, is_short: bool) -> Table {
        let mut rows = Vec::with_capacity(self.stakes.len());
        for stake in &self.stakes {
            let address = if is_short {
                shorten(&stake.address, SHORT_ADDRESS)
            } else {
                stake.address.clone()
            };
            let pool = if is_short {
                shorten(&stake.pool, SHORT_ADDRESS)
            } else {
                stake.pool.clone()
            };
            let amount = format!("{} TAPE", group_amount(&stake.amount_tape));
            let epochs = match stake.deactivation_epoch {
                Some(deact) => format!("{} -> {deact}", stake.activation_epoch),
                None => stake.activation_epoch.to_string(),
            };
            rows.push(vec![
                vec![Span::raw(address)],
                vec![Span::raw(pool)],
                vec![Span::raw(amount)],
                vec![Span::raw(stake.status.clone())],
                vec![Span::raw(epochs)],
                vec![Span::raw(stake.key_scheme.clone())],
            ]);
        }
        Table {
            columns: vec![
                Column { heading: "STAKE".to_string(), align: Align::Left },
                Column { heading: "POOL".to_string(), align: Align::Left },
                Column { heading: "AMOUNT".to_string(), align: Align::Right },
                Column { heading: "STATUS".to_string(), align: Align::Left },
                Column { heading: "EPOCHS".to_string(), align: Align::Right },
                Column { heading: "SCHEME".to_string(), align: Align::Left },
            ],
            rows,
        }
    }
}

impl Styled for StakeListOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        if self.stakes.is_empty() {
            let indent = " ".repeat(usize::from(LEAD_INDENT));
            let none = format!("{indent}no stakes found for the keys in {}", self.directory);
            return Text::from(Line::from(Span::styled(none, theme.dim)));
        }
        let full = self.table(false).to_text(theme);
        if full.width() <= usize::from(live_columns()) {
            return full;
        }
        self.table(true).to_text(theme)
    }
}

impl CliOutput for StakeListOutput {
    fn print_text(&self) {
        if self.stakes.is_empty() {
            println!("no stakes found for the keys in {}", self.directory);
            return;
        }
        println!(
            "{:<44}  {:<44}  {:>16}  {:<12}  {:>5}  {:>5}  {:<9}",
            "STAKE", "POOL", "AMOUNT (TAPE)", "STATUS", "ACTIV", "DEACT", "SCHEME"
        );
        for s in &self.stakes {
            let deact = s
                .deactivation_epoch
                .map(|e| e.to_string())
                .unwrap_or_else(|| "-".to_string());
            println!(
                "{:<44}  {:<44}  {:>16}  {:<12}  {:>5}  {:>5}  {:<9}",
                s.address,
                s.pool,
                s.amount_tape,
                s.status,
                s.activation_epoch,
                deact,
                s.key_scheme,
            );
        }
    }
}

struct SavedStakeKey {
    path: PathBuf,
    address: Address,
    scheme: String,
}

pub async fn run_list(ctx: &Context) -> Result<StakeListOutput> {
    let directory = stakes_dir();
    let keys = saved_stake_keys(&directory)?;
    if keys.is_empty() {
        return Ok(StakeListOutput {
            directory: directory.display().to_string(),
            count: 0,
            stakes: Vec::new(),
        });
    }

    let rpc = ctx.rpc_client()?;
    let mut live_pairs: Vec<(&SavedStakeKey, Stake)> = Vec::new();
    for chunk in keys.chunks(MAX_ACCOUNTS_PER_REQUEST) {
        let addresses: Vec<Address> = chunk.iter().map(|k| k.address).collect();
        let accounts = rpc
            .rpc()
            .get_multiple_accounts(&addresses)
            .await
            .map_err(Error::Rpc)?;
        for (key, account) in chunk.iter().zip(accounts) {
            let Some(account) = account else {
                continue;
            };
            let stake = Stake::unpack_with_discriminator(&account.data)
                .copied()
                .map_err(|e| Error::Other(format!("failed to decode stake {}: {e}", key.address)))?;
            live_pairs.push((key, stake));
        }
    }

    let current_epoch = if live_pairs.is_empty() {
        EpochNumber(0)
    } else {
        rpc.get_system().await.map_err(Error::Rpc)?.current_epoch
    };

    let mut stakes: Vec<StakeSummary> = live_pairs
        .into_iter()
        .map(|(key, stake)| summarize(key, &stake, current_epoch))
        .collect();
    stakes.sort_by(|a, b| {
        a.activation_epoch
            .cmp(&b.activation_epoch)
            .then_with(|| a.address.cmp(&b.address))
    });

    Ok(StakeListOutput {
        directory: directory.display().to_string(),
        count: stakes.len(),
        stakes,
    })
}

fn saved_stake_keys(directory: &Path) -> Result<Vec<SavedStakeKey>> {
    let mut paths = Vec::new();
    match std::fs::read_dir(directory) {
        Ok(entries) => {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().is_some_and(|ext| ext == "json") {
                    paths.push(path);
                }
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => {
            return Err(Error::Io {
                path: directory.display().to_string(),
                source,
            });
        }
    }

    paths.sort();

    let mut keys = Vec::new();
    for path in paths {
        match load_stake_key(&path) {
            Ok(key) => keys.push(SavedStakeKey {
                address: key.address(),
                scheme: key.scheme().as_str().to_string(),
                path,
            }),
            Err(error) => warn!(path = %path.display(), %error, "skipping unreadable stake key"),
        }
    }
    Ok(keys)
}

fn summarize(key: &SavedStakeKey, stake: &Stake, current_epoch: EpochNumber) -> StakeSummary {
    let amount_flux = stake.inner.amount.flux();
    StakeSummary {
        address: key.address.to_string(),
        authority: stake.authority.to_string(),
        pool: stake.pool.to_string(),
        keypair: key.path.display().to_string(),
        key_scheme: key.scheme.clone(),
        amount_flux,
        amount_tape: TAPE(amount_flux).as_string(),
        status: stake_status(stake, current_epoch).to_string(),
        activation_epoch: stake.inner.activation_epoch.as_u64(),
        deactivation_epoch: stake.inner.withdraw_epoch().map(|e| e.as_u64()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_stake(status: &str, deact: Option<u64>) -> StakeSummary {
        StakeSummary {
            address: "3d3tD4T3CDzCHCYeXCcihSYHAHtsLEaVsJyFBgSzN9KH".to_string(),
            authority: "Auth111".to_string(),
            pool: "5oNDL3swdJJF1g9DzJiZ4ynHXgszjAEpUkxVYejchzrY".to_string(),
            keypair: "/keys/stake.json".to_string(),
            key_scheme: "ml-dsa-44".to_string(),
            amount_flux: 100 * TAPE::SCALE,
            amount_tape: "100.0".to_string(),
            status: status.to_string(),
            activation_epoch: 10,
            deactivation_epoch: deact,
        }
    }

    fn drawn(text: Text<'static>) -> Vec<String> {
        text.lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect()
    }

    #[test]
    fn empty_list_shows_dim_message() {
        let out = StakeListOutput {
            directory: "/tmp/stakes".to_string(),
            count: 0,
            stakes: Vec::new(),
        };
        assert_eq!(
            drawn(out.styled(&Theme::bare())),
            ["  no stakes found for the keys in /tmp/stakes"]
        );
    }

    #[test]
    fn table_renders_full_and_short_addresses() {
        let out = StakeListOutput {
            directory: "/tmp/stakes".to_string(),
            count: 2,
            stakes: vec![
                sample_stake("active", None),
                sample_stake("unlocking", Some(15)),
            ],
        };
        let full = drawn(out.table(false).to_text(&Theme::bare()));
        assert_eq!(full.len(), 3);
        assert!(full[0].contains("STAKE") && full[0].contains("POOL") && full[0].contains("STATUS"));
        assert!(full[1].contains("3d3tD4T3CDzCHCYeXCcihSYHAHtsLEaVsJyFBgSzN9KH"));
        assert!(full[2].contains("10 -> 15"));

        let short = drawn(out.table(true).to_text(&Theme::bare()));
        assert!(short[1].contains("3d3t…N9KH"));
        assert!(short[1].contains("5oND…hzrY"));
    }
}
