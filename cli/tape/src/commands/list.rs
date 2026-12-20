//! `tape list` — every tape whose key is saved on this machine.

use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::Utc;
use ratatui::text::{Line, Span, Text};
use serde::Serialize;
use tape_api::state::Tape;
use tape_core::types::{EpochNumber, StorageUnits};
use tape_crypto::address::Address;
use tape_rpc::Rpc;
use tracing::warn;

use crate::cassette;
use crate::config;
use crate::context::Context;
use crate::epoch_clock::EpochClock;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::span::format_span;
use crate::ui::format::{format_count, shorten};
use crate::ui::meter::{tape_meter, TABLE_STRIP};
use crate::ui::styled::Styled;
use crate::ui::surface::live_columns;
use crate::ui::table::{Align, Column, Table};
use crate::ui::theme::{Theme, ACTIVE, LEAD_INDENT};

/// Agave's cap on one getMultipleAccounts
const MAX_ACCOUNTS_PER_REQUEST: usize = 100;

/// Characters of an address a narrow terminal keeps: its two ends around a mark
const SHORT_ADDRESS: usize = 9;

#[derive(Serialize)]
pub struct TapeSummary {
    pub address: String,
    pub keypair: String,
    pub is_active: bool,
    pub id: u64,
    pub capacity_bytes: u64,
    pub used_bytes: u64,
    pub tracks: u64,
    pub active_epoch: u64,
    pub expiry_epoch: u64,
}

#[derive(Serialize)]
pub struct ListOutput {
    pub directory: String,
    pub count: usize,
    pub tapes: Vec<TapeSummary>,
    /// Turns an expiry epoch into a time, read only for a terminal that shows one
    #[serde(skip_serializing)]
    pub clock: Option<EpochClock>,
}

impl ListOutput {
    /// The tapes as a table, with each address in full or cut short to fit a narrow terminal
    fn table(&self, theme: &Theme, is_short: bool) -> Table {
        let mut rows = Vec::new();
        for tape in &self.tapes {
            let mark = match tape.is_active {
                true => ACTIVE.to_string(),
                false => String::new(),
            };
            let address = match is_short {
                true => shorten(&tape.address, SHORT_ADDRESS),
                false => tape.address.to_string(),
            };
            let used = StorageUnits::from_bytes(tape.used_bytes);
            let capacity = StorageUnits::from_bytes(tape.capacity_bytes);
            rows.push(vec![
                vec![Span::raw(mark)],
                vec![Span::raw(tape.id.to_string())],
                vec![Span::raw(address)],
                tape_meter(used, capacity, TABLE_STRIP, theme),
                vec![Span::raw(format_count(tape.tracks as usize))],
                vec![Span::raw(self.expires(tape))],
            ]);
        }
        Table {
            columns: vec![
                Column { heading: String::new(), align: Align::Left },
                Column { heading: "ID".to_string(), align: Align::Right },
                Column { heading: "ADDRESS".to_string(), align: Align::Left },
                Column { heading: "TAPE".to_string(), align: Align::Left },
                Column { heading: "TRACKS".to_string(), align: Align::Right },
                Column { heading: "EXPIRES".to_string(), align: Align::Left },
            ],
            rows,
        }
    }

    /// How long a tape has left, or its expiry epoch where no clock was read
    fn expires(&self, tape: &TapeSummary) -> String {
        let Some(clock) = &self.clock else {
            return format!("epoch {}", tape.expiry_epoch);
        };
        let expiry = clock.expiry(EpochNumber(tape.expiry_epoch));
        let left = (expiry.expires_at - Utc::now()).num_seconds();
        if expiry.is_expired || left <= 0 {
            return "expired".to_string();
        }
        format!("in {}", format_span(Duration::from_secs(left as u64)))
    }
}

impl Styled for ListOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        if self.tapes.is_empty() {
            let indent = " ".repeat(usize::from(LEAD_INDENT));
            let none = format!("{indent}no tapes found for the keys in {}", self.directory);
            return Text::from(Line::from(Span::styled(none, theme.dim)));
        }
        let full = self.table(theme, false).to_text(theme);
        if full.width() <= usize::from(live_columns()) {
            return full;
        }
        self.table(theme, true).to_text(theme)
    }
}

impl CliOutput for ListOutput {
    fn print_text(&self) {
        if self.tapes.is_empty() {
            println!("no tapes found for the keys in {}", self.directory);
            return;
        }
        println!(
            "  {:>4}  {:<44}  {:>12}  {:>12}  {:>6}  {:>5}  {:>5}",
            "ID", "ADDRESS", "USED", "CAPACITY", "TRACKS", "ACTIV", "EXPIR"
        );
        for t in &self.tapes {
            let marker = if t.is_active { "*" } else { " " };
            println!(
                "{marker} {:>4}  {:<44}  {:>12}  {:>12}  {:>6}  {:>5}  {:>5}",
                t.id,
                t.address,
                t.used_bytes,
                t.capacity_bytes,
                t.tracks,
                t.active_epoch,
                t.expiry_epoch,
            );
        }
    }
}

/// A saved tape key's file and its tape's address
struct SavedKey {
    path: PathBuf,
    address: Address,
}

pub async fn run(ctx: &Context) -> Result<ListOutput> {
    let directory = config::cassettes_dir();
    let keys = saved_keys(&directory, ctx.active_cassette.as_deref())?;
    let rpc = ctx.rpc_client()?;

    let mut tapes = Vec::new();
    for chunk in keys.chunks(MAX_ACCOUNTS_PER_REQUEST) {
        let addresses: Vec<Address> = chunk.iter().map(|key| key.address).collect();
        let accounts = rpc
            .rpc()
            .get_multiple_accounts(&addresses)
            .await
            .map_err(Error::Rpc)?;
        for (key, account) in chunk.iter().zip(accounts) {
            // A key whose tape was never reserved has no account.
            let Some(account) = account else {
                continue;
            };
            let tape = Tape::unpack_with_discriminator(&account.data)
                .map_err(|error| Error::Other(format!("failed to decode tape {}: {error}", key.address)))?;
            tapes.push(summarize(key, tape, ctx.active_cassette.as_deref()));
        }
    }
    tapes.sort_by_key(|t| t.id);

    let clock = match ctx.console.is_styled() {
        true => Some(EpochClock::load(&rpc).await?),
        false => None,
    };
    Ok(ListOutput {
        directory: directory.display().to_string(),
        count: tapes.len(),
        tapes,
        clock,
    })
}

/// Every tape key in the directory, plus the active key when it lives elsewhere
fn saved_keys(directory: &Path, active: Option<&Path>) -> Result<Vec<SavedKey>> {
    let mut paths = Vec::new();
    match std::fs::read_dir(directory) {
        Ok(entries) => {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().is_some_and(|extension| extension == "json") {
                    paths.push(path);
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(Error::Io {
                path: directory.display().to_string(),
                source,
            });
        }
    }
    if let Some(active) = active {
        if !paths.iter().any(|path| path == active) {
            paths.push(active.to_path_buf());
        }
    }

    let mut keys = Vec::new();
    for path in paths {
        match cassette::load(&path) {
            Ok(key) => keys.push(SavedKey { address: key.address(), path }),
            Err(error) => warn!(path = %path.display(), %error, "skipping unreadable tape key"),
        }
    }
    Ok(keys)
}

fn summarize(key: &SavedKey, tape: &Tape, active: Option<&Path>) -> TapeSummary {
    TapeSummary {
        address: key.address.to_string(),
        keypair: key.path.display().to_string(),
        is_active: active.is_some_and(|active| active == key.path),
        id: tape.id.as_u64(),
        capacity_bytes: tape.capacity.to_bytes(),
        used_bytes: tape.used.to_bytes(),
        tracks: tape.tracks.num_tracks(),
        active_epoch: tape.active_epoch.as_u64(),
        expiry_epoch: tape.expiry_epoch.as_u64(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tape(id: u64, used_bytes: u64, is_active: bool) -> TapeSummary {
        TapeSummary {
            address: "3d3tD4T3CDzCHCYeXCcihSYHAHtsLEaVsJyFBgSzN9KH".to_string(),
            keypair: "/keys/tape.json".to_string(),
            is_active,
            id,
            capacity_bytes: StorageUnits::GB,
            used_bytes,
            tracks: 36,
            active_epoch: 33,
            expiry_epoch: 202,
        }
    }

    fn listed() -> ListOutput {
        ListOutput {
            directory: "/keys".to_string(),
            count: 2,
            tapes: vec![tape(466, StorageUnits::MB * 512, false), tape(467, 0, true)],
            clock: None,
        }
    }

    fn drawn(text: Text<'static>) -> Vec<String> {
        let mut drawn = Vec::new();
        for line in text.lines {
            drawn.push(line.to_string().trim_end().to_string());
        }
        drawn
    }

    // every tape is a row: its mark when in use, its address in full, its tape as a strip
    #[test]
    fn full_table() {
        let text = listed().table(&Theme::bare(), false).to_text(&Theme::bare());

        assert_eq!(
            drawn(text),
            [
                "      ID  ADDRESS                                       TAPE                               TRACKS  EXPIRES",
                "     466  3d3tD4T3CDzCHCYeXCcihSYHAHtsLEaVsJyFBgSzN9KH  ━━━━━━╌╌╌╌╌╌  512 MiB of 1.00 GiB      36  epoch 202",
                "  ●  467  3d3tD4T3CDzCHCYeXCcihSYHAHtsLEaVsJyFBgSzN9KH  ╌╌╌╌╌╌╌╌╌╌╌╌  0 B of 1.00 GiB          36  epoch 202",
            ]
        );
    }

    // a narrow terminal keeps the two ends of each address
    #[test]
    fn short_table() {
        let text = listed().table(&Theme::bare(), true).to_text(&Theme::bare());

        assert_eq!(drawn(text)[1], "     466  3d3t…N9KH  ━━━━━━╌╌╌╌╌╌  512 MiB of 1.00 GiB      36  epoch 202");
    }

    // with no tapes there is one gray line and no table
    #[test]
    fn no_tapes() {
        let listed = ListOutput { directory: "/keys".to_string(), count: 0, tapes: Vec::new(), clock: None };

        assert_eq!(drawn(listed.styled(&Theme::bare())), ["  no tapes found for the keys in /keys"]);
    }
}
