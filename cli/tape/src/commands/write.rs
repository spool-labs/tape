//! `tape write` — three-tier upload to an existing tape:
//!
//! - payload ≤ 1024 bytes  → `write_inline` (single inline on-chain write,
//!   no node uploads required)
//! - payload fits one blob → `write_track` (single blob, uploaded + certified)
//! - larger files          → `write_stream` (multi-chunk + manifest track)
//!
//! Files up to one stream chunk are written as direct tracks. Larger files are
//! streamed so a gigabyte-scale file never lands entirely in memory.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::Serialize;
use tape_api::program::tapedrive::TrackAddress;
use tape_api::prelude::CompressedTrack;
use tape_api::state::Tape;
use tape_core::thresholds::NetworkParams;
use tape_core::types::StorageUnits;
use tape_rpc::RpcError;
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::track::write::{UNNAMED_TRACK, UNTYPED_TRACK};
use tape_sdk::config::WriteOptions;
use ratatui::text::Text;
use tokio::fs::metadata;
use tokio::io::{stdin, AsyncReadExt};

use crate::commands::object::bucket::add_tape_flags;
use crate::commands::object::upload::track_flags;
use crate::context::{CliSdk, Context};
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::style;
use crate::ui::feed::Feed;
use crate::ui::receipt::{transfer_facts, Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

/// The title of a write whose bytes came on the command line
const MESSAGE_TITLE: &str = "message";

/// The title of a write whose bytes came on stdin
const STDIN_TITLE: &str = "stdin";

#[derive(Serialize)]
pub struct WriteOutput {
    #[serde(skip_serializing)]
    pub tape_keypair: PathBuf,
    #[serde(skip_serializing)]
    pub tape_address: String,
    /// What was written, as a receipt's headline shows it
    #[serde(skip_serializing)]
    pub title: String,
    #[serde(skip_serializing)]
    pub elapsed: Duration,
    pub address: String,
    pub bytes_written: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl Styled for WriteOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let size = StorageUnits::from_bytes(self.bytes_written);
        let mut rows = vec![Row::text("address", &self.address)];
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        let receipt = Receipt {
            headline: self.title.to_string(),
            facts: transfer_facts(size, self.elapsed),
            rows,
        };
        receipt.to_text(theme)
    }
}

impl CliOutput for WriteOutput {
    fn print_text(&self) {
        println!("address:          {}", style::id(&self.address));
        println!("bytes written:    {}", self.bytes_written);
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

pub struct Args<'a> {
    pub file: Option<&'a Path>,
    pub message: Option<&'a str>,
    pub stdin: bool,
    pub resume: bool,
    pub is_public: bool,
    pub is_immutable: bool,
    pub tape: Option<&'a Path>,
}

/// Where a write's bytes come from
enum Source {
    Bytes(Vec<u8>),
    File(PathBuf),
}

/// One write, with what a terminal shows of it
struct Job {
    title: String,
    size: u64,
    source: Source,
}

pub async fn run(ctx: &Context, args: Args<'_>) -> Result<WriteOutput> {
    let cassette_path = ctx.require_cassette(args.tape)?;
    let tape_key = ctx.load_cassette(&cassette_path)?;

    let sources = args.file.is_some() as u8 + args.message.is_some() as u8 + args.stdin as u8;
    if sources != 1 {
        return Err(Error::Invalid(
            "pass exactly one of <FILE>, --message <TEXT>, or --stdin".into(),
        ));
    }

    // the tape's flags are read once, and a private tape makes the write private
    let sdk = ctx.sdk()?;
    let tape = require_reserved(&sdk, &tape_key).await?;
    let asked = track_flags(args.is_public, args.is_immutable);
    let flags = add_tape_flags(asked, tape.flags, args.is_public)?;
    let options = WriteOptions {
        resume: args.resume,
        flags,
        ..WriteOptions::default()
    };
    let sdk = sdk.with_write_options(options);

    let job = match (args.message, args.file, args.stdin) {
        (Some(message), None, false) => message_job(message),
        (None, Some(path), false) => file_job(path).await?,
        (None, None, true) => stdin_job().await?,
        _ => unreachable!("source count already validated"),
    };

    let started = Instant::now();
    let address = write_job(ctx, sdk, &tape_key, &job).await?;
    let explorer = ctx.explorer_account_url(&address);

    Ok(WriteOutput {
        tape_keypair: cassette_path,
        tape_address: tape_key.address().to_string(),
        title: job.title,
        elapsed: started.elapsed(),
        address,
        bytes_written: job.size,
        explorer,
    })
}

fn message_job(message: &str) -> Job {
    Job {
        title: MESSAGE_TITLE.to_string(),
        size: message.len() as u64,
        source: Source::Bytes(message.as_bytes().to_vec()),
    }
}

async fn stdin_job() -> Result<Job> {
    let mut data = Vec::new();
    stdin()
        .read_to_end(&mut data)
        .await
        .map_err(|source| Error::Io {
            path: "stdin".into(),
            source,
        })?;
    Ok(Job {
        title: STDIN_TITLE.to_string(),
        size: data.len() as u64,
        source: Source::Bytes(data),
    })
}

async fn file_job(path: &Path) -> Result<Job> {
    let metadata = metadata(path).await.map_err(|source| Error::Io {
        path: path.display().to_string(),
        source,
    })?;
    let title = match path.file_name() {
        Some(name) => name.to_string_lossy().into_owned(),
        None => path.display().to_string(),
    };
    Ok(Job {
        title,
        size: metadata.len(),
        source: Source::File(path.to_path_buf()),
    })
}

/// Run one write with its view beside it, and return the address it was written at
async fn write_job(
    ctx: &Context,
    sdk: CliSdk,
    tape_key: &TapeKey,
    job: &Job,
) -> Result<String> {
    let transfer = ctx
        .console
        .transfer(&job.title, Some(StorageUnits::from_bytes(job.size)))
        .map_err(|source| Error::Io { path: "terminal".into(), source })?;
    let feed = transfer.feed;
    let is_watched = transfer.is_watched;
    let sdk = match is_watched {
        true => sdk.with_progress(feed.clone()),
        false => sdk,
    };

    let work = store(sdk, tape_key, job, is_watched.then_some(feed.as_ref()));
    transfer.screen.follow(&feed, work).await
}

/// Write the job's bytes: one track when they fit one, a stream otherwise
async fn store(
    sdk: CliSdk,
    tape_key: &TapeKey,
    job: &Job,
    feed: Option<&Feed>,
) -> Result<String> {
    match &job.source {
        Source::Bytes(data) => {
            if let Some(feed) = feed {
                feed.begin(network_params(&sdk).await?);
            }
            write_track(&sdk, tape_key, data).await
        }
        Source::File(path) => store_file(&sdk, tape_key, path, feed).await,
    }
}

async fn store_file(
    sdk: &CliSdk,
    tape_key: &TapeKey,
    path: &Path,
    feed: Option<&Feed>,
) -> Result<String> {
    let params = network_params(sdk).await?;
    if let Some(feed) = feed {
        feed.begin(params);
    }

    // the file goes to the SDK whole, which encrypts a private one and picks its shape
    let address = sdk
        .put_file(tape_key, UNNAMED_TRACK, UNTYPED_TRACK, path)
        .await
        .map_err(Error::from_write)?;

    Ok(address.to_string())
}

async fn write_track(
    sdk: &CliSdk,
    tape_key: &TapeKey,
    data: &[u8],
) -> Result<String> {
    let track = sdk
        .write_track(tape_key, data)
        .await
        .map_err(Error::from_write)?;
    Ok(track_address(&track))
}

async fn network_params(sdk: &CliSdk) -> Result<NetworkParams> {
    Ok(sdk.params().await?)
}

async fn require_reserved(
    sdk: &CliSdk,
    tape_key: &TapeKey,
) -> Result<Tape> {
    match sdk.get_tape(&tape_key.address()).await {
        Ok(tape) => Ok(tape),
        Err(TapedriveError::Rpc(RpcError::AccountNotFound(_))) => Err(Error::Other(format!(
            "tape {} is not reserved on-chain; reserve a tape first with `tape create --capacity <SIZE> --epochs <N>`",
            tape_key.address()
        ))),
        Err(err) => Err(err.into()),
    }
}

fn track_address(track: &CompressedTrack) -> String {
    track.address().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_output(explorer: Option<&str>) -> WriteOutput {
        WriteOutput {
            tape_keypair: PathBuf::new(),
            tape_address: String::new(),
            title: "photo.jpg".to_string(),
            elapsed: Duration::from_secs(1),
            address: "HHzp6JUyPR3Zx7c8AmAFWBibKABfnPg2NYVd5j5JutM5".to_string(),
            bytes_written: StorageUnits::MB,
            explorer: explorer.map(str::to_string),
        }
    }

    fn lines(text: Text<'static>) -> Vec<String> {
        let mut lines = Vec::new();
        for line in text.lines {
            lines.push(line.to_string().trim_end().to_string());
        }
        lines
    }

    // a write's receipt shows the explorer row when configured and omits it otherwise
    #[test]
    fn explorer_line() {
        let url = "https://explorer.tape.network/account/HHzp6JUyPR3Zx7c8AmAFWBibKABfnPg2NYVd5j5JutM5";
        let with = lines(write_output(Some(url)).styled(&Theme::bare()));
        let without = lines(write_output(None).styled(&Theme::bare()));

        assert_eq!(without.len(), 2);
        assert_eq!(with.len(), 3);
        assert_eq!(with[2], format!("    explorer  {url}"));
    }

    // explorer is serialized in JSON only when present
    #[test]
    fn explorer_json() {
        let url = "https://explorer.tape.network/account/HHzp6JUyPR3Zx7c8AmAFWBibKABfnPg2NYVd5j5JutM5";
        let with = serde_json::to_value(write_output(Some(url))).expect("encode with explorer");
        let without = serde_json::to_value(write_output(None)).expect("encode without explorer");

        assert_eq!(with["explorer"], url);
        assert!(without.get("explorer").is_none());
    }
}
