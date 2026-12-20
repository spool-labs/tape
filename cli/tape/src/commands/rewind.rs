//! `tape rewind` — remove every track from a tape and keep its reservation.

use std::path::PathBuf;

use clap::Args;
use ratatui::text::Text;
use serde::Serialize;
use tape_core::types::StorageUnits;

use crate::cassette;
use crate::context::Context;
use crate::epoch_clock::EpochClock;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::ui::format::{format_count, format_size};
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Args)]
pub struct RewindArgs {
    /// Rewind the tape. Without this the command shows what would go and
    /// changes nothing.
    #[arg(long = "yes")]
    pub is_confirmed: bool,

    /// Target tape keypair. Falls back to the active tape set by `tape use`.
    #[arg(long = "tape")]
    pub tape: Option<PathBuf>,
}

#[derive(Serialize)]
pub struct RewindOutput {
    pub address: String,
    pub tracks: u64,
    pub used_bytes: u64,
    pub rewound: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for RewindOutput {
    fn print_text(&self) {
        println!("tape address:     {}", self.address);
        println!("tracks:           {}", self.tracks);
        println!("used:             {} bytes", self.used_bytes);
        if self.rewound {
            println!("rewound:          every track is gone and every share is revoked");
            if let Some(url) = &self.explorer {
                println!("explorer:         {url}");
            }
        } else {
            println!("dry run:          nothing was rewound; pass --yes to rewind the tape");
        }
    }
}

impl Styled for RewindOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let tracks = format!("{} tracks", format_count(self.tracks as usize));
        let used = format_size(StorageUnits::from_bytes(self.used_bytes));
        let mut rows = vec![Row::text("address", &self.address)];
        if self.rewound {
            rows.push(Row::text("shares", "every share is revoked"));
            if let Some(url) = &self.explorer {
                rows.push(Row::text("explorer", url));
            }
            let facts = vec![format!("{tracks} deleted"), used];
            return Receipt { headline: "tape rewound".to_string(), facts, rows }.to_text(theme);
        }

        rows.push(Row::text("holds", &format!("{tracks}, {used}")));
        rows.push(Row::text("confirm", "pass --yes to rewind the tape"));
        let facts = vec!["nothing was rewound".to_string()];
        Receipt { headline: "dry run".to_string(), facts, rows }.to_view(theme)
    }
}

pub async fn run(ctx: &Context, args: RewindArgs) -> Result<RewindOutput> {
    let cassette_path = ctx.require_cassette(args.tape.as_deref())?;
    let tape_key = cassette::load(&cassette_path)?;
    let address = tape_key.address();
    let sdk = ctx.sdk()?;

    let tape = sdk.get_tape(&address).await?;
    if tape.is_immutable() {
        return Err(Error::Invalid("tape is immutable and can't be rewound".into()));
    }
    let clock = EpochClock::load(sdk.rpc()).await?;
    if tape.is_expired(clock.current) {
        return Err(Error::Invalid(format!(
            "tape expired at epoch {}; `tape renew` reserves it again, empty",
            tape.expiry_epoch.as_u64()
        )));
    }

    if args.is_confirmed {
        sdk.rewind_tape(&tape_key).await?;
    }

    let address_str = address.to_string();
    let explorer = args
        .is_confirmed
        .then(|| ctx.explorer_account_url(&address_str))
        .flatten();

    Ok(RewindOutput {
        address: address_str,
        tracks: tape.tracks.num_tracks(),
        used_bytes: tape.used.to_bytes(),
        rewound: args.is_confirmed,
        explorer,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(output: &RewindOutput) -> Vec<String> {
        let mut lines = Vec::new();
        for line in output.styled(&Theme::bare()).lines {
            lines.push(line.to_string().trim_end().to_string());
        }
        lines
    }

    fn output(rewound: bool) -> RewindOutput {
        RewindOutput {
            address: "3d3tD4T3CDzCHCYeXCcihSYHAHtsLEaVsJyFBgSzN9KH".to_string(),
            tracks: 36,
            used_bytes: StorageUnits::GB,
            rewound,
            explorer: None,
        }
    }

    // without --yes the view says what the tape holds and how to go ahead
    #[test]
    fn preview() {
        assert_eq!(
            lines(&output(false)),
            [
                "  dry run   nothing was rewound",
                "    address  3d3tD4T3CDzCHCYeXCcihSYHAHtsLEaVsJyFBgSzN9KH",
                "    holds    36 tracks, 1.00 GiB",
                "    confirm  pass --yes to rewind the tape",
            ]
        );
    }

    // a rewound tape says what was deleted and that its shares are gone
    #[test]
    fn rewound() {
        assert_eq!(
            lines(&output(true)),
            [
                "  ✓ tape rewound   36 tracks deleted   1.00 GiB",
                "    address  3d3tD4T3CDzCHCYeXCcihSYHAHtsLEaVsJyFBgSzN9KH",
                "    shares   every share is revoked",
            ]
        );
    }
}
