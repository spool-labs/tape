//! `tape info` — on-chain state of a tape.

use std::path::Path;
use std::str::FromStr;

use chrono::Utc;
use ratatui::text::Text;
use serde::Serialize;
use tape_core::tape::{remaining_tape_epochs, TapeFlags};
use tape_core::types::StorageUnits;
use tape_crypto::address::Address;

use crate::cassette;
use crate::commands::create::flags_text;
use crate::config;
use crate::context::Context;
use crate::epoch_clock::{EpochClock, Expiry};
use crate::error::Result;
use crate::output::CliOutput;
use crate::ui::format::format_count;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Serialize)]
pub struct InfoOutput {
    pub address: String,
    pub label: String,
    pub id: u64,
    pub authority: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delegate: Option<String>,
    pub private: bool,
    pub immutable: bool,
    pub capacity_bytes: u64,
    pub used_bytes: u64,
    pub free_bytes: u64,
    pub tracks: u64,
    pub next_track_number: u64,
    pub active_epoch: u64,
    pub expiry_epoch: u64,
    pub epochs_remaining: u64,
    #[serde(flatten)]
    pub expiry: Expiry,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for InfoOutput {
    fn print_text(&self) {
        println!("tape address:      {}", self.address);
        println!("label:             {}", self.label);
        println!("id:                {}", self.id);
        println!("authority:         {}", self.authority);
        if let Some(delegate) = &self.delegate {
            println!("delegate:          {delegate}");
        }
        println!("flags:             {}", flags_text(self.private, self.immutable));
        println!(
            "capacity:          {} bytes ({} used, {} free)",
            self.capacity_bytes, self.used_bytes, self.free_bytes
        );
        println!("tracks:            {}", self.tracks);
        println!("next track number: {}", self.next_track_number);
        println!(
            "epochs:            active={} expiry={} current={} remaining={}",
            self.active_epoch, self.expiry_epoch, self.expiry.current_epoch, self.epochs_remaining
        );
        println!("epoch duration:    {}", self.expiry.epoch_length());
        println!("expires:           {}", self.expiry.describe(Utc::now()));
        if let Some(url) = &self.explorer {
            println!("explorer:          {url}");
        }
    }
}

impl Styled for InfoOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let used = StorageUnits::from_bytes(self.used_bytes);
        let capacity = StorageUnits::from_bytes(self.capacity_bytes);
        let mut rows = vec![
            Row::text("address", &self.address),
            Row::text("label", &self.label),
            Row::text("authority", &self.authority),
        ];
        if let Some(delegate) = &self.delegate {
            rows.push(Row::text("delegate", delegate));
        }
        rows.push(Row::tape("tape", used, capacity));
        rows.push(Row::text("expires", &self.expiry.describe(Utc::now())));
        if self.private || self.immutable {
            rows.push(Row::text("flags", flags_text(self.private, self.immutable)));
        }
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }

        let receipt = Receipt {
            headline: format!("tape {}", self.id),
            facts: vec![format!("{} tracks", format_count(self.tracks as usize))],
            rows,
        };
        receipt.to_view(theme)
    }
}

pub async fn run(ctx: &Context, tape_flag: Option<&str>) -> Result<InfoOutput> {
    let address = resolve_tape_address(ctx, tape_flag)?;
    let sdk = ctx.sdk()?;

    let tape = sdk.get_tape(&address).await?;
    let clock = EpochClock::load(sdk.rpc()).await?;

    let capacity = tape.capacity.to_bytes();
    let used = tape.used.to_bytes();
    let remaining = remaining_tape_epochs(clock.current, tape.active_epoch, tape.expiry_epoch);

    let delegate = (tape.delegate != Address::default()).then(|| tape.delegate.to_string());
    let address_str = address.to_string();
    let explorer = ctx.explorer_account_url(&address_str);

    Ok(InfoOutput {
        address: address_str,
        label: address.to_subdomain_label(),
        id: tape.id.as_u64(),
        authority: tape.authority.to_string(),
        delegate,
        private: TapeFlags::is_private(tape.flags),
        immutable: TapeFlags::is_immutable(tape.flags),
        capacity_bytes: capacity,
        used_bytes: used,
        free_bytes: capacity.saturating_sub(used),
        tracks: tape.tracks.num_tracks(),
        next_track_number: tape.tracks.next_number().as_u64(),
        active_epoch: tape.active_epoch.as_u64(),
        expiry_epoch: tape.expiry_epoch.as_u64(),
        epochs_remaining: remaining.unwrap_or(0),
        expiry: clock.expiry(tape.expiry_epoch),
        explorer,
    })
}

/// Resolve `--tape <ADDR_OR_PATH>` or the active tape into a tape address.
fn resolve_tape_address(ctx: &Context, tape_flag: Option<&str>) -> Result<Address> {
    if let Some(raw) = tape_flag {
        let expanded = config::expand(Path::new(raw));
        if expanded.exists() {
            return Ok(cassette::load(&expanded)?.address());
        }
        if let Ok(addr) = Address::from_str(raw) {
            return Ok(addr);
        }
        // Not a valid base58 address and file does not exist: surface the cassette load error.
        return Ok(cassette::load(&expanded)?.address());
    }
    Ok(cassette::load(&ctx.require_cassette(None)?)?.address())
}

#[cfg(test)]
mod tests {
    use tape_core::types::{EpochDuration, EpochNumber};

    use super::*;

    fn sample_info(delegate: Option<&str>) -> InfoOutput {
        let clock = EpochClock {
            current: EpochNumber(1),
            started_at: Utc::now(),
            duration: EpochDuration(3_600),
        };
        InfoOutput {
            address: "Tape111".to_string(),
            label: "tape-label".to_string(),
            id: 7,
            authority: "Auth111".to_string(),
            delegate: delegate.map(str::to_string),
            private: false,
            immutable: false,
            capacity_bytes: StorageUnits::GB,
            used_bytes: 0,
            free_bytes: StorageUnits::GB,
            tracks: 0,
            next_track_number: 1,
            active_epoch: 1,
            expiry_epoch: 10,
            epochs_remaining: 9,
            expiry: clock.expiry(EpochNumber(10)),
            explorer: None,
        }
    }

    // delegate appears in JSON and styled output only when non-default
    #[test]
    fn info_delegate_visibility() {
        let with_delegate = sample_info(Some("Del111"));
        let with_json = serde_json::to_value(&with_delegate).expect("serialize");
        assert_eq!(with_json["delegate"], "Del111");
        let styled_lines: Vec<String> = with_delegate
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string())
            .collect();
        assert!(styled_lines.iter().any(|l| l.contains("delegate") && l.contains("Del111")));

        let without_delegate = sample_info(None);
        let without_json = serde_json::to_value(&without_delegate).expect("serialize");
        assert!(without_json.get("delegate").is_none());
        let styled_lines: Vec<String> = without_delegate
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string())
            .collect();
        assert!(!styled_lines.iter().any(|l| l.contains("delegate")));
    }

    // resolve_tape_address accepts both a local cassette path and a base58 tape address
    #[test]
    fn resolve_tape_flag_path_or_address() {
        let root = std::env::temp_dir().join(format!("tape-info-resolve-{}", std::process::id()));
        std::fs::create_dir_all(&root).expect("create scratch");
        let ctx = Context::load(
            Some("l".to_string()),
            None,
            Some(root.join("missing-wallet.json")),
            Some(root.join("missing-config.yaml")),
            None,
            crate::output::OutputFormat::Text,
            crate::ui::console::Console::detect(true),
            false,
        )
        .expect("load context");

        let key = cassette::generate(tape_sdk::SignatureScheme::Ed25519).expect("generate");
        let file = root.join("my.tape.json");
        cassette::save(&key, &file).expect("save");

        assert_eq!(
            resolve_tape_address(&ctx, Some(file.to_str().unwrap())).expect("resolve file"),
            key.address()
        );

        let remote = Address::new_unique();
        assert_eq!(
            resolve_tape_address(&ctx, Some(&remote.to_string())).expect("resolve addr"),
            remote
        );

        assert!(resolve_tape_address(&ctx, Some("/no/such/cassette.json")).is_err());
        std::fs::remove_dir_all(&root).expect("clean scratch");
    }
}
