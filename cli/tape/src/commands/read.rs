//! `tape read <address>` — stream data back to stdout or `--out <file>`.

use std::io::IsTerminal;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::ValueEnum;
use ratatui::text::Text;
use serde::Serialize;
use tape_core::track::types::KeyKind;
use tape_core::types::StorageUnits;
use tape_crypto::address::Address;
use tape_crypto::hash::hash;
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::read_key::ReadKey;
use tape_sdk::error::TapedriveError;
use tape_sdk::stream::manifest::ChunkManifest;
use tokio::fs::{metadata, File};
use tokio::io::{stdout, AsyncWriteExt, BufWriter};

use crate::cassette;
use crate::context::{CliSdk, Context};
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::reader;
use crate::style;
use crate::ui::feed::Feed;
use crate::ui::receipt::{transfer_facts, Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

use super::output_file::create_output_guard;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[clap(rename_all = "kebab-case")]
pub enum ReadMode {
    Auto,
    Track,
    Stream,
}

impl ReadMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Track => "track",
            Self::Stream => "stream",
        }
    }
}

#[derive(Serialize)]
pub struct ReadOutput {
    pub address: String,
    pub bytes_written: u64,
    pub destination: String,
    pub mode: &'static str,
    #[serde(skip_serializing)]
    pub elapsed: Duration,
}

impl Styled for ReadOutput {
    // bytes read to stdout are their own result, so nothing is added under them
    fn styled(&self, theme: &Theme) -> Text<'static> {
        if self.destination == "stdout" {
            return Text::default();
        }
        let name = match Path::new(&self.destination).file_name() {
            Some(name) => name.to_string_lossy().into_owned(),
            None => self.destination.to_string(),
        };
        let receipt = Receipt {
            headline: name,
            facts: transfer_facts(StorageUnits::from_bytes(self.bytes_written), self.elapsed),
            rows: vec![Row::text("saved", &self.destination), Row::text("address", &self.address)],
        };
        receipt.to_text(theme)
    }
}

impl CliOutput for ReadOutput {
    fn print_text(&self) {
        // When streaming to stdout we deliberately write NO trailing text
        // so piping the output to a file works. The only text case here is
        // "--out <file>" where we report what we did.
        if self.destination != "stdout" {
            println!("wrote {} bytes to {}", self.bytes_written, self.destination);
            println!("address: {}", style::id(&self.address));
            println!("mode: {}", self.mode);
        }
    }
}

pub async fn run(
    ctx: &Context,
    address: &str,
    out: Option<&Path>,
    overwrite: bool,
    mode: ReadMode,
) -> Result<ReadOutput> {
    let addr = Address::from_str(address)
        .map_err(|e| Error::Invalid(format!("invalid address: {e}")))?;
    let started = Instant::now();
    let read = Read { address: addr, out, overwrite, mode };

    let result = match out {
        // bytes headed for stdout are their own progress
        None => fetch(ctx, &read, None).await?,
        Some(path) => {
            let transfer = ctx
                .console
                .transfer(&file_title(path), None)
                .map_err(|source| Error::Io { path: "terminal".into(), source })?;
            let feed = transfer.feed;
            let work = fetch(ctx, &read, transfer.is_watched.then_some(&feed));
            transfer.screen.follow(&feed, work).await?
        }
    };

    Ok(ReadOutput {
        address: addr.to_string(),
        bytes_written: result.bytes_written,
        destination: result.destination,
        mode: result.mode.as_str(),
        elapsed: started.elapsed(),
    })
}

/// What one read was asked for
struct Read<'args> {
    address: Address,
    out: Option<&'args Path>,
    overwrite: bool,
    mode: ReadMode,
}

/// A file's name, as the title of the read that writes it
fn file_title(path: &Path) -> String {
    match path.file_name() {
        Some(name) => name.to_string_lossy().into_owned(),
        None => path.display().to_string(),
    }
}

/// Read the bytes and write them out, reporting to `feed` when a view follows the read
async fn fetch(ctx: &Context, read: &Read<'_>, feed: Option<&Arc<Feed>>) -> Result<ReadResult> {
    let (addr, out, overwrite) = (read.address, read.out, read.overwrite);

    let client = read_client(ctx, &addr).await?;
    if !client.read_keys.is_empty() {
        let sdk = match feed {
            Some(feed) => {
                let sdk = client.sdk.with_progress(feed.clone());
                let params = sdk
                    .params()
                    .await
                    .map_err(|e| Error::Sdk(format!("read network params: {e}")))?;
                feed.begin(params);
                sdk
            }
            None => client.sdk,
        };
        return decrypt_to_destination(&sdk, &client.read_keys, read).await;
    }

    if let Some(url) = ctx.gateway_url.as_deref() {
        let gateway = ctx.gateway(url)?;
        let bytes = match read.mode {
            ReadMode::Track => gateway
                .read_track(&addr)
                .await
                .map_err(|e| Error::Sdk(format!("gateway read track: {e}")))?,
            ReadMode::Auto | ReadMode::Stream => gateway
                .read_object_by_track(&addr)
                .await
                .map_err(|e| Error::Sdk(format!("gateway read object: {e}")))?,
        };
        let result = write_bytes_to_destination(&bytes, out, overwrite).await?;
        return Ok(ReadResult { mode: read.mode, ..result });
    }

    let sdk = match feed {
        Some(feed) => {
            let sdk = client.sdk.with_progress(feed.clone());
            let params = sdk
                .params()
                .await
                .map_err(|e| Error::Sdk(format!("read network params: {e}")))?;
            feed.begin(params);
            sdk
        }
        None => client.sdk,
    };

    let actual_mode = match read.mode {
        ReadMode::Auto => {
            let direct = sdk
                .read(&addr)
                .await
                .map_err(|e| Error::from_read("read track", &e))?;
            let profile = sdk
                .params()
                .await
                .map_err(|e| Error::Sdk(format!("read network params: {e}")))?
                .profile;
            if ChunkManifest::from_bytes(&direct, profile).is_ok() {
                read_stream_to_destination(&sdk, &addr, out, overwrite).await?
            } else {
                write_bytes_to_destination(&direct, out, overwrite).await?
            }
        }
        ReadMode::Track => {
            let direct = sdk
                .read(&addr)
                .await
                .map_err(|e| Error::from_read("read track", &e))?;
            write_bytes_to_destination(&direct, out, overwrite).await?
        }
        ReadMode::Stream => read_stream_to_destination(&sdk, &addr, out, overwrite).await?,
    };
    Ok(actual_mode)
}

/// A read uses this client, and decrypts the track with `read_keys` when it is a private one this machine holds a key for
struct ReadClient {
    sdk: CliSdk,
    read_keys: Vec<ReadKey>,
}

/// Build the client for a read.
///
/// A private track uses the tape's cassette identity (auto-signing `ReadAuth`
/// and presenting it over direct mTLS, or forwarding `ReadAuth` through
/// `--gateway`) when this machine holds it. Otherwise, for a named private
/// track, it auto-discovers active on-chain shares granted to this machine's
/// reader key.
async fn read_client(ctx: &Context, track: &Address) -> Result<ReadClient> {
    let sdk = ctx.sdk()?;
    let found = sdk
        .get_track(track)
        .await
        .map_err(|error| Error::Sdk(format!("read track: {error}")))?;
    if !found.is_private() {
        return Ok(ReadClient { sdk, read_keys: Vec::new() });
    }

    if let Some(key) = ctx.find_cassette(None, found.tape)? {
        let sdk = ctx.operator_sdk(&key)?;
        let tape = sdk
            .get_tape(&found.tape)
            .await
            .map_err(|error| Error::Sdk(format!("get_tape: {error}")))?;
        let read_key = cassette::derive_read_key(&key, &tape)?;
        return Ok(ReadClient {
            sdk,
            read_keys: vec![read_key],
        });
    }

    if found.key_kind_enum() == Some(KeyKind::Name) && reader::default_path().exists() {
        let reader_kp = reader::load_with_default_scheme(ctx.default_key_scheme())?;
        let reader_sdk = ctx.reader_sdk()?;
        let keys = reader_sdk
            .decrypt_shares(&found.tape, &reader_kp)
            .await
            .map_err(|error| Error::Sdk(format!("decrypt_shares: {error}")))?;
        if !keys.is_empty() {
            // If a single-file share directly matches this track's key_hash, prefer it immediately;
            // otherwise keep folder shares so `read_private_track_into` matches against the stored name.
            if let Some(exact) = keys
                .iter()
                .find(|k| !k.is_folder() && hash(k.encrypted_scope().as_bytes()) == found.key_hash)
                .cloned()
            {
                return Ok(ReadClient {
                    sdk: reader_sdk,
                    read_keys: vec![exact],
                });
            }
            let folders: Vec<ReadKey> = keys.into_iter().filter(|k| k.is_folder()).collect();
            if !folders.is_empty() {
                return Ok(ReadClient {
                    sdk: reader_sdk,
                    read_keys: folders,
                });
            }
        }
    }

    if found.key_kind_enum() != Some(KeyKind::Name) {
        return Err(Error::AccessDenied(format!(
            "track {track} on tape {} is private and unnamed; only the tape owner's cassette can decrypt it (run `tape use <path>` or pass `--tape <path>`)",
            found.tape
        )));
    }

    Err(Error::AccessDenied(format!(
        "no local cassette or active share grants access to private track {track} on tape {}; load the cassette with `tape use <path>` or ask the owner to share it with your reader key",
        found.tape
    )))
}

struct ReadResult {
    bytes_written: u64,
    destination: String,
    mode: ReadMode,
}

/// Decrypt a private track and write its plaintext out
///
/// The SDK follows a stream's manifest by itself, so one call serves every
/// read mode, and the result reports the mode that was asked for.
async fn decrypt_to_destination(
    sdk: &CliSdk,
    read_keys: &[ReadKey],
    read: &Read<'_>,
) -> Result<ReadResult> {
    let Some(path) = read.out else {
        let mut writer = BufWriter::new(stdout());
        write_stdout(&mut writer, style::data_open().as_bytes()).await?;
        decrypt_into(sdk, read_keys, &read.address, &mut writer).await?;
        write_stdout(&mut writer, style::data_close().as_bytes()).await?;
        flush_stdout(&mut writer).await?;
        return Ok(ReadResult {
            bytes_written: 0,
            destination: "stdout".into(),
            mode: read.mode,
        });
    };

    create_output_guard(path, read.overwrite).await?;
    let file = File::create(path).await.map_err(|source| Error::Io {
        path: path.display().to_string(),
        source,
    })?;
    let mut writer = BufWriter::new(file);
    let size = decrypt_into(sdk, read_keys, &read.address, &mut writer).await?;
    writer.flush().await.map_err(|source| Error::Io {
        path: path.display().to_string(),
        source,
    })?;

    Ok(ReadResult {
        bytes_written: size.to_bytes(),
        destination: path.display().to_string(),
        mode: read.mode,
    })
}

/// Decrypt a private track into a writer, and return the size of its plaintext
async fn decrypt_into<Writer: AsyncWriteExt + Unpin>(
    sdk: &CliSdk,
    read_keys: &[ReadKey],
    addr: &Address,
    writer: &mut Writer,
) -> Result<StorageUnits> {
    let mut last_outside = None;
    for read_key in read_keys {
        // a private read's future is over twice the size of a plain one, and on
        // the heap it leaves the command's own future the size it was
        let pending = Box::pin(sdk.read_private_track_into(read_key, addr, &mut *writer));
        match pending.await {
            Ok(meta) => return Ok(meta.size),
            Err(TapedriveError::Privacy(PrivacyError::OutsidePath)) => {
                last_outside = Some(TapedriveError::Privacy(PrivacyError::OutsidePath));
            }
            Err(error) => return Err(Error::from_read("read private track", &error)),
        }
    }

    let error = last_outside.unwrap_or(TapedriveError::Privacy(PrivacyError::OutsidePath));
    Err(Error::from_read("read private track", &error))
}

async fn read_stream_to_destination(
    sdk: &CliSdk,
    addr: &Address,
    out: Option<&Path>,
    overwrite: bool,
) -> Result<ReadResult> {
    match out {
        Some(path) => {
            create_output_guard(path, overwrite).await?;
            let path_buf = path.to_path_buf();
            let file = File::create(path).await.map_err(|source| Error::Io {
                path: path.display().to_string(),
                source,
            })?;
            let mut writer = BufWriter::new(file);
            sdk.read_into(addr, &mut writer)
                .await
                .map_err(|e| Error::Sdk(format!("read stream: {e}")))?;
            writer.flush().await.map_err(|source| Error::Io {
                path: path_buf.display().to_string(),
                source,
            })?;
            let metadata = metadata(path).await.map_err(|source| Error::Io {
                path: path.display().to_string(),
                source,
            })?;
            Ok(ReadResult {
                bytes_written: metadata.len(),
                destination: path_buf.display().to_string(),
                mode: ReadMode::Stream,
            })
        }
        None => {
            let mut writer = BufWriter::new(stdout());
            write_stdout(&mut writer, style::data_open().as_bytes()).await?;
            sdk.read_into(addr, &mut writer)
                .await
                .map_err(|e| Error::Sdk(format!("read stream: {e}")))?;
            write_stdout(&mut writer, style::data_close().as_bytes()).await?;
            flush_stdout(&mut writer).await?;
            Ok(ReadResult {
                bytes_written: 0,
                destination: "stdout".into(),
                mode: ReadMode::Stream,
            })
        }
    }
}

async fn write_bytes_to_destination(
    bytes: &[u8],
    out: Option<&Path>,
    overwrite: bool,
) -> Result<ReadResult> {
    match out {
        Some(path) => {
            let bytes_written = super::output_file::write_bytes_to_file(bytes, path, overwrite).await?;
            Ok(ReadResult {
                bytes_written,
                destination: path.display().to_string(),
                mode: ReadMode::Track,
            })
        }
        None => {
            let mut writer = BufWriter::new(stdout());
            write_stdout(&mut writer, style::data_open().as_bytes()).await?;
            write_stdout(&mut writer, bytes).await?;
            write_stdout(&mut writer, style::data_close().as_bytes()).await?;
            flush_stdout(&mut writer).await?;
            Ok(ReadResult {
                bytes_written: 0,
                destination: "stdout".into(),
                mode: ReadMode::Track,
            })
        }
    }
}

async fn write_stdout<W: AsyncWriteExt + Unpin>(writer: &mut W, bytes: &[u8]) -> Result<()> {
    writer.write_all(bytes).await.map_err(|source| Error::Io {
        path: "stdout".into(),
        source,
    })?;
    Ok(())
}

/// Flush stdout, and when it's a terminal append a newline so the shell prompt
/// lands on a fresh line. Piped/redirected output stays byte-exact.
async fn flush_stdout<W: AsyncWriteExt + Unpin>(writer: &mut W) -> Result<()> {
    if std::io::stdout().is_terminal() {
        writer.write_all(b"\n").await.map_err(|source| Error::Io {
            path: "stdout".into(),
            source,
        })?;
    }
    writer.flush().await.map_err(|source| Error::Io {
        path: "stdout".into(),
        source,
    })?;
    Ok(())
}

