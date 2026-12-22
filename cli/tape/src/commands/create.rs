//! `tape create` — reserve a new tape and save its local keypair.

use std::path::PathBuf;

use chrono::Utc;
use clap::Args;
use ratatui::text::Text;
use serde::Serialize;
use tape_core::tape::TapeFlags;
use tape_core::types::{EpochNumber, StorageUnits};
use tape_crypto::address::Address;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::SignatureScheme;

use crate::cassette;
use crate::commands::size::parse_size;
use crate::config;
use crate::context::{CliSdk, Context};
use crate::epoch_clock::{EpochClock, Expiry};
use crate::error::{Error, Result};
use crate::funding::Charge;
use crate::keys::key_scheme_value_parser;
use crate::output::CliOutput;
use crate::span::{parse_span, DEFAULT_RESERVATION};
use crate::style;
use crate::ui::format::format_size;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Args)]
pub struct CreateArgs {
    /// Reserved storage capacity. Accepts bytes or k/m/g suffixes.
    #[arg(long, default_value = "1g")]
    pub capacity: String,

    /// Number of epochs to reserve, counting the current one. An expiry more
    /// than 127 epochs away is rounded up, by at most 4% of the length, and
    /// none goes past the network's longest reservation.
    #[arg(long, conflicts_with = "duration")]
    pub epochs: Option<u64>,

    /// Reserve for at least this long from now instead of a number of
    /// epochs, e.g. 7d, 4w, 6m or 1y, where m is months. With neither flag
    /// the tape is reserved for 30 days.
    #[arg(long)]
    pub duration: Option<String>,

    /// Make every track written to the tape private. Each file and its name
    /// are encrypted on this machine before they leave. Set for the life of
    /// the tape.
    #[arg(long = "private")]
    pub is_private: bool,

    /// Make every track written to the tape immutable, so none can be
    /// deleted. Set for the life of the tape.
    #[arg(long = "immutable")]
    pub is_immutable: bool,

    /// Show the cost, expiry, and wallet balance without reserving.
    #[arg(long = "dry-run")]
    pub dry_run: bool,

    /// Where to save the tape keypair. Defaults to
    /// `~/.tape/cassettes/<tape-address>.json`.
    #[arg(long = "out")]
    pub out: Option<PathBuf>,

    /// Set the new tape as the active tape for later commands. This is the default.
    #[arg(long = "use")]
    pub use_tape: bool,

    /// Save the new tape keypair without setting it as the active tape.
    #[arg(long = "create-only", conflicts_with = "use_tape")]
    pub create_only: bool,

    /// Replace an existing local keypair file at --out.
    #[arg(long = "overwrite", alias = "overwrite-key")]
    pub overwrite_key: bool,

    /// Signature scheme for the new tape keypair. Defaults to the payer wallet's scheme.
    #[arg(
        long = "key-scheme",
        value_name = "SCHEME",
        ignore_case = true,
        value_parser = key_scheme_value_parser()
    )]
    pub key_scheme: Option<SignatureScheme>,

    /// Do not automatically set the payer as the initial write delegate when creating an ML-DSA-44 tape with an ML-DSA-44 wallet.
    #[arg(long = "no-delegate-payer")]
    pub no_delegate_payer: bool,
}

#[derive(Serialize)]
pub struct CreateOutput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tape_address: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub key_scheme: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delegate: Option<String>,
    pub capacity_bytes: u64,
    pub private: bool,
    pub immutable: bool,
    pub active_epoch: u64,
    pub expiry_epoch: u64,
    #[serde(flatten)]
    pub expiry: Expiry,
    #[serde(flatten)]
    pub charge: Charge,
    pub dry_run: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
    #[serde(skip_serializing)]
    pub set_active: bool,
}

impl CliOutput for CreateOutput {
    fn print_text(&self) {
        if let (Some(address), Some(label)) = (&self.tape_address, &self.label) {
            println!("tape address:     {}", style::id(address));
            println!("label:            {label}");
        }
        println!("key scheme:       {}", self.key_scheme);
        if let Some(delegate) = &self.delegate {
            println!("delegate:         {delegate}");
        }
        println!("capacity:         {} bytes", self.capacity_bytes);
        if self.private || self.immutable {
            println!("flags:            {}", flags_text(self.private, self.immutable));
        }
        println!(
            "epochs:           active={} expiry={}",
            self.active_epoch, self.expiry_epoch
        );
        println!("epoch duration:   {}", self.expiry.epoch_length());
        println!("expires:          {}", self.expiry.describe(Utc::now()));
        if self.dry_run {
            println!("cost:             {}", self.charge.cost_text());
            println!("wallet balance:   {}", self.charge.balance_text());
            if !self.charge.is_covered() {
                println!("                  not enough to pay for this tape");
            }
            println!("dry run:          nothing was reserved");
        } else if !self.set_active {
            println!("active tape:      unchanged");
        }
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

impl Styled for CreateOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let capacity = StorageUnits::from_bytes(self.capacity_bytes);
        let mut rows = Vec::new();
        if let (Some(address), Some(label)) = (&self.tape_address, &self.label) {
            rows.push(Row::text("address", address));
            rows.push(Row::text("label", label));
        }
        rows.push(Row::text("key scheme", &self.key_scheme));
        if let Some(delegate) = &self.delegate {
            rows.push(Row::text("delegate", delegate));
        }
        if self.tape_address.is_some() {
            rows.push(Row::tape("tape", StorageUnits::from_bytes(0), capacity));
        }
        rows.push(Row::text("expires", &self.expiry.describe(Utc::now())));
        if self.private || self.immutable {
            rows.push(Row::text("flags", flags_text(self.private, self.immutable)));
        }
        if self.dry_run {
            rows.extend(self.charge.rows());
        } else if !self.set_active {
            rows.push(Row::text("active", "unchanged"));
        }
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }

        let headline = match self.dry_run {
            true => "dry run",
            false => "tape reserved",
        };
        let mut facts = vec![format_size(capacity)];
        if self.dry_run {
            facts.push("nothing was reserved".to_string());
        }
        let receipt = Receipt { headline: headline.to_string(), facts, rows };
        if self.dry_run {
            receipt.to_view(theme)
        } else {
            receipt.to_text(theme)
        }
    }
}

pub async fn run(ctx: &mut Context, args: CreateArgs) -> Result<CreateOutput> {
    let capacity = parse_capacity(&args.capacity)?;
    let payer = ctx.payer()?;
    let wallet = payer.address();
    let payer_scheme = payer.scheme();
    let key_scheme = args.key_scheme.unwrap_or(payer_scheme);
    let delegate = initial_delegate(payer_scheme, wallet, key_scheme, args.no_delegate_payer);

    let sdk = ctx.sdk()?;
    let clock = EpochClock::load(sdk.rpc()).await?;
    let epochs = resolve_epochs(&clock, args.epochs, args.duration.as_deref())?;
    let charge = quote(&sdk, wallet, capacity, epochs).await?;

    let set_active = args.use_tape || !args.create_only;
    // The expiry `reserve` gets: rounded up to a schedule row, and no later
    // than the network's longest reservation.
    let archive = sdk.rpc().get_archive().await?;
    let requested = clock.current.saturating_add(EpochNumber(epochs));
    let expiry_epoch = archive
        .expiry_for(requested)
        .map_err(Error::from_schedule_error)?;
    let flags = tape_flags(args.is_private, args.is_immutable);
    let mut output = CreateOutput {
        tape_address: None,
        label: None,
        key_scheme: key_scheme.as_str().to_string(),
        delegate: delegate.map(|addr| addr.to_string()),
        capacity_bytes: capacity.to_bytes(),
        private: args.is_private,
        immutable: args.is_immutable,
        active_epoch: clock.current.as_u64(),
        expiry_epoch: expiry_epoch.as_u64(),
        expiry: clock.expiry(expiry_epoch),
        charge,
        dry_run: args.dry_run,
        explorer: None,
        set_active,
    };
    if args.dry_run {
        return Ok(output);
    }
    // Checked before the keypair is written, so an unfunded wallet leaves no
    // orphaned key file behind.
    output.charge.ensure_covered(ctx.faucet_url())?;

    let key = cassette::generate(key_scheme)?;
    let path = key_path(&key, args.out, args.overwrite_key)?;
    cassette::save(&key, &path)?;

    let tape = sdk
        .reserve_with_flags_and_delegate(&key, capacity, epochs, flags, delegate)
        .await?;

    if set_active {
        ctx.active_cassette = Some(path.clone());
        ctx.config.active_cassette = Some(path);
        ctx.save_config()?;
    }

    let tape_address = key.address().to_string();
    output.explorer = ctx.explorer_account_url(&tape_address);
    output.tape_address = Some(tape_address);
    output.label = Some(key.address().to_subdomain_label());
    output.delegate = (tape.delegate != Address::default()).then(|| tape.delegate.to_string());
    output.capacity_bytes = tape.capacity.to_bytes();
    output.private = TapeFlags::is_private(tape.flags);
    output.immutable = TapeFlags::is_immutable(tape.flags);
    output.active_epoch = tape.active_epoch.as_u64();
    output.expiry_epoch = tape.expiry_epoch.as_u64();
    output.expiry = clock.expiry(tape.expiry_epoch);
    Ok(output)
}

/// Auto-delegate the payer when both the payer and new tape use ML-DSA-44,
/// unless opted out via `--no-delegate-payer`.
fn initial_delegate(
    payer_scheme: SignatureScheme,
    payer_address: Address,
    tape_scheme: SignatureScheme,
    no_delegate_payer: bool,
) -> Option<Address> {
    if payer_scheme == SignatureScheme::MlDsa44
        && tape_scheme == SignatureScheme::MlDsa44
        && !no_delegate_payer
    {
        Some(payer_address)
    } else {
        None
    }
}

fn tape_flags(is_private: bool, is_immutable: bool) -> u64 {
    let mut flags = TapeFlags::NONE;
    if is_private {
        flags |= TapeFlags::PRIVATE;
    }
    if is_immutable {
        flags |= TapeFlags::IMMUTABLE;
    }
    flags
}

/// The flags a tape carries, as `tape create` and `tape info` print them
pub fn flags_text(is_private: bool, is_immutable: bool) -> &'static str {
    match (is_private, is_immutable) {
        (true, true) => "private, immutable",
        (true, false) => "private",
        (false, true) => "immutable",
        (false, false) => "none",
    }
}

pub fn parse_capacity(spec: &str) -> Result<StorageUnits> {
    let bytes = parse_size(spec)?;
    if bytes == 0 {
        return Err(Error::Invalid("--capacity must be > 0".into()));
    }
    Ok(StorageUnits::from_bytes(bytes))
}

/// The epochs `tape create` and `tape renew` reserve for their flags
pub fn resolve_epochs(clock: &EpochClock, epochs: Option<u64>, duration: Option<&str>) -> Result<u64> {
    match (epochs, duration) {
        (Some(0), _) => Err(Error::Invalid("--epochs must be > 0".into())),
        (Some(epochs), _) => Ok(epochs),
        (None, Some(duration)) => Ok(clock.epochs_covering(parse_span(duration)?, Utc::now())),
        (None, None) => Ok(clock.epochs_covering(DEFAULT_RESERVATION, Utc::now())),
    }
}

async fn quote(
    sdk: &CliSdk,
    wallet: Address,
    capacity: StorageUnits,
    epochs: u64,
) -> Result<Charge> {
    let cost = sdk.estimate_cost(capacity, epochs).await?;
    let lamports = sdk.estimate_reserve_lamports().await?;
    Charge::quote(sdk.rpc(), wallet, cost, lamports).await
}

fn key_path(key: &TapeKey, out: Option<PathBuf>, overwrite_key: bool) -> Result<PathBuf> {
    let path = match out {
        Some(p) => config::expand(&p),
        None => cassette::default_path(key),
    };
    if path.exists() && !overwrite_key {
        return Err(Error::Invalid(format!(
            "{} already exists; pass --overwrite to replace it",
            path.display()
        )));
    }
    Ok(path)
}

#[cfg(test)]
mod tests {
    use tape_core::types::EpochDuration;

    use super::*;

    fn clock() -> EpochClock {
        EpochClock {
            current: EpochNumber(1),
            started_at: Utc::now(),
            duration: EpochDuration(3_600),
        }
    }

    // with no length flag a tape is reserved for 30 days of epochs
    #[test]
    fn default_length() {
        let epochs = resolve_epochs(&clock(), None, None).expect("epochs");

        assert!((720..=721).contains(&epochs));
    }

    // a flag still decides the length
    #[test]
    fn flagged_length() {
        let clock = clock();

        assert_eq!(resolve_epochs(&clock, Some(4), None).expect("epochs"), 4);
        assert!(resolve_epochs(&clock, None, Some("7d")).expect("epochs") >= 168);
        assert!(resolve_epochs(&clock, Some(0), None).is_err());
    }

    // auto-delegation triggers only when both payer and tape are ML-DSA-44 and not opted out
    #[test]
    fn initial_delegate_matrix() {
        let payer = Address::new_unique();
        assert_eq!(
            initial_delegate(SignatureScheme::MlDsa44, payer, SignatureScheme::MlDsa44, false),
            Some(payer)
        );
        assert_eq!(
            initial_delegate(SignatureScheme::MlDsa44, payer, SignatureScheme::MlDsa44, true),
            None
        );
        assert_eq!(
            initial_delegate(SignatureScheme::Ed25519, payer, SignatureScheme::Ed25519, false),
            None
        );
        assert_eq!(
            initial_delegate(SignatureScheme::Ed25519, payer, SignatureScheme::MlDsa44, false),
            None
        );
        assert_eq!(
            initial_delegate(SignatureScheme::MlDsa44, payer, SignatureScheme::Ed25519, false),
            None
        );
    }

    // CreateOutput serializes key_scheme and includes delegate only when set
    #[test]
    fn create_output_json_fields() {
        let clock = clock();
        let make = |scheme: &str, delegate: Option<&str>| CreateOutput {
            tape_address: Some("TapeAddr111".to_string()),
            label: Some("tape-label".to_string()),
            key_scheme: scheme.to_string(),
            delegate: delegate.map(str::to_string),
            capacity_bytes: StorageUnits::GB,
            private: false,
            immutable: false,
            active_epoch: 1,
            expiry_epoch: 10,
            expiry: clock.expiry(EpochNumber(10)),
            charge: Charge {
                cost_flux: 0,
                estimated_lamports: 0,
                balance_flux: 0,
                balance_lamports: 0,
                wallet: Address::default(),
            },
            dry_run: false,
            explorer: None,
            set_active: true,
        };

        let with_delegate = serde_json::to_value(make("ml-dsa-44", Some("Payer111")))
            .expect("serialize with delegate");
        assert_eq!(with_delegate["key_scheme"], "ml-dsa-44");
        assert_eq!(with_delegate["delegate"], "Payer111");

        let without_delegate =
            serde_json::to_value(make("ed25519", None)).expect("serialize without delegate");
        assert_eq!(without_delegate["key_scheme"], "ed25519");
        assert!(without_delegate.get("delegate").is_none());
    }
}
