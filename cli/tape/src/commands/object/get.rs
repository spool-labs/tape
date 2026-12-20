//! Runs `tape object get`

use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ratatui::text::Text;
use serde::Serialize;
use tokio::fs::File;
use tokio::io::{stdout, AsyncWrite, AsyncWriteExt, BufWriter};

use tape_core::tape::TapeFlags;
use tape_core::types::StorageUnits;
use tape_crypto::address::Address;
use tape_privacy::keys::read_key::ReadKey;
use tape_rpc_solana::SolanaRpc;
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::Gateway;

use crate::commands::output_file::create_output_guard;
use crate::context::{CliSdk, Context};
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::ui::feed::Feed;
use crate::ui::receipt::{transfer_facts, Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;
use super::bucket::{
    derive_owner_read_key, discover_reader_shares, is_private_tape, resolve_bucket_address,
    select_read_key_for_name, validate_name,
};

#[derive(Serialize)]
pub struct GetOutput {
    pub bucket_address: String,
    pub name: String,
    pub bytes_written: u64,
    pub destination: String,
    #[serde(skip_serializing)]
    pub elapsed: Duration,
}

impl CliOutput for GetOutput {
    fn print_text(&self) {
        if self.destination != "stdout" {
            println!("wrote {} bytes to {}", self.bytes_written, self.destination);
            println!("bucket address: {}", self.bucket_address);
            println!("object: {}", self.name);
        }
    }
}

impl Styled for GetOutput {
    // an object read to stdout is its own result, so nothing is added under it
    fn styled(&self, theme: &Theme) -> Text<'static> {
        if self.destination == "stdout" {
            return Text::default();
        }
        let size = StorageUnits::from_bytes(self.bytes_written);
        let receipt = Receipt {
            headline: self.name.to_string(),
            facts: transfer_facts(size, self.elapsed),
            rows: vec![Row::text("saved", &self.destination)],
        };
        receipt.to_text(theme)
    }
}

pub async fn run_get(
    ctx: &Context,
    name: String,
    file: Option<&Path>,
    overwrite: bool,
    bucket_flag: Option<&str>,
    tape_flag: Option<&Path>,
) -> Result<GetOutput> {
    validate_name(&name)?;
    let destination = resolve_destination(file, &name)?;
    let bucket = resolve_bucket_address(ctx, bucket_flag, tape_flag)?;
    let cassette = ctx.find_cassette(tape_flag, bucket)?;
    let started = Instant::now();
    let get = Get { bucket, cassette, name: name.to_string(), out: destination, overwrite };
    let result = match &get.out {
        // bytes headed for stdout are their own progress
        None => get_object(ctx, &get, None).await?,
        Some(_) => {
            let transfer = ctx
                .console
                .transfer(&name, None)
                .map_err(|source| Error::Io { path: "terminal".into(), source })?;
            let feed = transfer.feed;
            let work = get_object(ctx, &get, transfer.is_watched.then_some(&feed));
            transfer.screen.follow(&feed, work).await?
        }
    };

    Ok(GetOutput {
        bucket_address: bucket.to_string(),
        name,
        bytes_written: result.bytes_written,
        destination: result.destination,
        elapsed: started.elapsed(),
    })
}

/// What one get was asked for
struct Get {
    bucket: Address,
    cassette: Option<TapeKey>,
    name: String,
    /// The file to write, or stdout when there is none
    out: Option<PathBuf>,
    overwrite: bool,
}

struct WriteResult {
    bytes_written: u64,
    destination: String,
}

/// Where a get reads an object from, streamed either way so no object is held whole
///
/// `Keyed` reads for an owner that holds the bucket's cassette (directly or via `--gateway`).
/// `Shared` reads a private object with an auto-discovered reader share key (directly or via `--gateway`).
enum ObjectSource<'a> {
    Nodes(&'a CliSdk),
    Keyed {
        sdk: &'a CliSdk,
        read_key: &'a ReadKey,
        is_private_tape: bool,
    },
    Shared {
        sdk: &'a CliSdk,
        read_key: &'a ReadKey,
    },
    Gateway(&'a Gateway<SolanaRpc>),
}

impl ObjectSource<'_> {
    async fn copy_into<Writer: AsyncWrite + Unpin>(
        &self,
        bucket: &Address,
        name: &str,
        writer: &mut Writer,
    ) -> Result<u64> {
        match self {
            Self::Nodes(sdk) => sdk
                .get_object_into(bucket, name, writer)
                .await
                .map_err(|e| Error::Sdk(format!("get_object_into: {e}"))),
            Self::Keyed { sdk, read_key, is_private_tape } => {
                copy_by_name(sdk, read_key, *is_private_tape, name, writer).await
            }
            Self::Shared { sdk, read_key } => copy_private(sdk, read_key, name, writer).await,
            Self::Gateway(gateway) => gateway
                .get_object_into(bucket, name, writer)
                .await
                .map_err(|e| Error::Sdk(format!("gateway get_object_into: {e}"))),
        }
    }
}

/// `None` means stdout. Object names are arbitrary strings, so the default
/// destination is only the name's final path component — never a derived path.
fn resolve_destination(file: Option<&Path>, name: &str) -> Result<Option<PathBuf>> {
    match file {
        Some(path) if path == Path::new("-") => Ok(None),
        Some(path) => Ok(Some(path.to_path_buf())),
        None => {
            let filename = Path::new(name).file_name().ok_or_else(|| {
                Error::Invalid(format!(
                    "cannot derive a local filename from {name:?}; pass a destination file"
                ))
            })?;
            Ok(Some(PathBuf::from(filename)))
        }
    }
}

async fn attach_feed(
    sdk: CliSdk,
    feed: Option<&Arc<Feed>>,
) -> Result<CliSdk> {
    let Some(feed) = feed else {
        return Ok(sdk);
    };
    let sdk = sdk.with_progress(feed.clone());
    let params = sdk
        .params()
        .await
        .map_err(|e| Error::Sdk(format!("network params: {e}")))?;
    feed.begin(params);
    Ok(sdk)
}

/// Read an object and write it out, reporting to `feed` when a view follows the read
async fn get_object(
    ctx: &Context,
    get: &Get,
    feed: Option<&Arc<Feed>>,
) -> Result<WriteResult> {
    let out = get.out.as_deref();

    if let Some(key) = &get.cassette {
        let sdk = attach_feed(ctx.operator_sdk(key)?, feed).await?;
        let (tape, read_key) = derive_owner_read_key(&sdk, key).await?;
        let source = ObjectSource::Keyed {
            sdk: &sdk,
            read_key: &read_key,
            is_private_tape: TapeFlags::is_private(tape.flags),
        };
        return write_object_to_destination(&source, &get.bucket, &get.name, out, get.overwrite)
            .await;
    }

    // Remote tape with no local cassette: check for a public object on non-private tapes first,
    // then auto-discover active on-chain shares granted to this machine's reader key.
    let plain_sdk = ctx.sdk()?;
    let is_private = is_private_tape(&plain_sdk, &get.bucket).await?;
    if !is_private {
        match plain_sdk
            .find_track_by_name(&get.bucket, get.name.as_bytes())
            .await
        {
            Ok(_) => {
                if let Some(url) = ctx.gateway_url.as_deref() {
                    let gateway = ctx.gateway(url)?;
                    let source = ObjectSource::Gateway(&gateway);
                    return write_object_to_destination(
                        &source,
                        &get.bucket,
                        &get.name,
                        out,
                        get.overwrite,
                    )
                    .await;
                }
                let sdk = attach_feed(plain_sdk, feed).await?;
                let source = ObjectSource::Nodes(&sdk);
                return write_object_to_destination(
                    &source,
                    &get.bucket,
                    &get.name,
                    out,
                    get.overwrite,
                )
                .await;
            }
            Err(TapedriveError::NotFound) => {}
            Err(error) => return Err(Error::Sdk(format!("find_track_by_name: {error}"))),
        }
    }

    if let Some((reader_sdk, keys)) = discover_reader_shares(ctx, &get.bucket).await? {
        let Some(read_key) = select_read_key_for_name(&keys, get.name.as_bytes()) else {
            return Err(Error::Other(format!(
                "no active share covers {:?} on tape {}",
                get.name, get.bucket
            )));
        };
        let sdk = attach_feed(reader_sdk, feed).await?;
        let source = ObjectSource::Shared { sdk: &sdk, read_key };
        return write_object_to_destination(&source, &get.bucket, &get.name, out, get.overwrite)
            .await;
    }

    if is_private {
        return Err(Error::Other(format!(
            "no local cassette or active share for tape {}; run `tape reader` to see your reader key",
            get.bucket
        )));
    }

    Err(Error::Sdk(format!("get_object_into: {}", TapedriveError::NotFound)))
}

async fn write_object_to_destination(
    source: &ObjectSource<'_>,
    bucket: &Address,
    name: &str,
    out: Option<&Path>,
    overwrite: bool,
) -> Result<WriteResult> {
    match out {
        Some(path) => {
            create_output_guard(path, overwrite).await?;
            let mut file = File::create(path).await.map_err(|source| Error::Io {
                path: path.display().to_string(),
                source,
            })?;
            let bytes_written = source.copy_into(bucket, name, &mut file).await?;
            file.flush().await.map_err(|source| Error::Io {
                path: path.display().to_string(),
                source,
            })?;
            Ok(WriteResult {
                bytes_written,
                destination: path.display().to_string(),
            })
        }
        None => {
            let mut writer = BufWriter::new(stdout());
            let bytes_written = source.copy_into(bucket, name, &mut writer).await?;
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
            Ok(WriteResult {
                bytes_written,
                destination: "stdout".into(),
            })
        }
    }
}

/// Read a bare name for a reader that holds the bucket's read key
///
/// On a private tape the name is a private object. On any other tape the
/// public object is read, and the private one when there is none.
async fn copy_by_name<Writer: AsyncWrite + Unpin>(
    sdk: &CliSdk,
    read_key: &ReadKey,
    is_private_tape: bool,
    name: &str,
    writer: &mut Writer,
) -> Result<u64> {
    if !is_private_tape {
        match sdk.get_object_into(&read_key.tape(), name, &mut *writer).await {
            Ok(bytes) => return Ok(bytes),
            Err(TapedriveError::NotFound) => {}
            Err(error) => return Err(Error::Sdk(format!("get_object_into: {error}"))),
        }
    }

    copy_private(sdk, read_key, name, writer).await
}

/// Read a private object by its plain name, and return the size of its plaintext
async fn copy_private<Writer: AsyncWrite + Unpin>(
    sdk: &CliSdk,
    read_key: &ReadKey,
    name: &str,
    writer: &mut Writer,
) -> Result<u64> {
    sdk.get_private_object_into(read_key, name.as_bytes(), writer)
        .await
        .map(|meta| meta.size.to_bytes())
        .map_err(|e| Error::Sdk(format!("get_private_object_into: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    // an object read to stdout adds no lines under its bytes
    #[test]
    fn stdout_get() {
        let output = GetOutput {
            bucket_address: String::new(),
            name: "notes.txt".to_string(),
            bytes_written: 3,
            destination: "stdout".to_string(),
            elapsed: Duration::from_secs(1),
        };

        assert!(output.styled(&Theme::bare()).lines.is_empty());
    }
}
