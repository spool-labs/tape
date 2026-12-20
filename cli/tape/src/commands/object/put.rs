//! Runs `tape object put`

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use ratatui::text::Text;
use serde::Serialize;
use tokio::fs::metadata;
use tokio::io::{stdin, AsyncReadExt};

use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_sdk::config::WriteOptions;
use tape_sdk::keys::tape_key::TapeKey;

use crate::context::{CliSdk, Context};
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::style;
use crate::ui::feed::Feed;
use crate::ui::receipt::{transfer_facts, Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;
use super::bucket::{validate_name, write_client};
use super::upload::{infer_content_type, put_file_object};

#[derive(Serialize)]
pub struct PutOutput {
    pub bucket_address: String,
    pub name: String,
    pub address: String,
    pub content_type: String,
    pub bytes_written: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
    #[serde(skip_serializing)]
    pub elapsed: Duration,
}

impl Styled for PutOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let size = StorageUnits::from_bytes(self.bytes_written);
        let mut rows = vec![
            Row::text("address", &self.address),
            Row::text("type", &self.content_type),
        ];
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        let receipt = Receipt {
            headline: self.name.to_string(),
            facts: transfer_facts(size, self.elapsed),
            rows,
        };
        receipt.to_text(theme)
    }
}

impl CliOutput for PutOutput {
    fn print_text(&self) {
        println!("bucket address:   {}", self.bucket_address);
        println!("object:           {}", self.name);
        println!("address:          {}", style::id(&self.address));
        println!("content type:     {}", self.content_type);
        println!("bytes written:    {}", self.bytes_written);
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn run_put(
    ctx: &Context,
    name: String,
    file: Option<&Path>,
    message: Option<&str>,
    from_stdin: bool,
    content_type: Option<&str>,
    tape: Option<&Path>,
    options: WriteOptions,
    is_public: bool,
) -> Result<PutOutput> {
    let (name, file) = put_target(name, file, message, from_stdin)?;
    let file = file.as_deref();
    validate_name(&name)?;
    validate_source(file, message, from_stdin)?;
    let content_type = infer_content_type(content_type, file, &name, message.is_some());
    let (key, sdk) = write_client(ctx, tape, options, is_public).await?;
    let source = match file {
        Some(path) => PutSource::File(path.to_path_buf()),
        None => PutSource::Bytes(read_buffered_source(message, from_stdin).await?),
    };

    let started = Instant::now();
    let transfer = ctx
        .console
        .transfer(&name, Some(StorageUnits::from_bytes(source.size().await?)))
        .map_err(|source| Error::Io { path: "terminal".into(), source })?;
    let feed = transfer.feed;
    let is_watched = transfer.is_watched;
    let sdk = match is_watched {
        true => sdk.with_progress(feed.clone()),
        false => sdk,
    };
    let watcher = is_watched.then_some(feed.as_ref());
    let work = put_source(&sdk, &key, &name, &source, content_type, watcher);
    let (address, bytes_written) = transfer.screen.follow(&feed, work).await?;
    let address = address.to_string();
    let explorer = ctx.explorer_account_url(&address);

    Ok(PutOutput {
        bucket_address: key.address().to_string(),
        name,
        address,
        content_type: content_type.to_str().to_string(),
        bytes_written,
        explorer,
        elapsed: started.elapsed(),
    })
}

/// Where a put's bytes come from
enum PutSource {
    File(PathBuf),
    Bytes(Vec<u8>),
}

impl PutSource {
    async fn size(&self) -> Result<u64> {
        match self {
            Self::Bytes(data) => Ok(data.len() as u64),
            Self::File(path) => {
                let metadata = metadata(path).await.map_err(|source| Error::Io {
                    path: path.display().to_string(),
                    source,
                })?;
                Ok(metadata.len())
            }
        }
    }
}

/// The object name and file of a put. Given one path and no other source,
/// the put uploads that file under the file's name.
fn put_target(
    name: String,
    file: Option<&Path>,
    message: Option<&str>,
    from_stdin: bool,
) -> Result<(String, Option<PathBuf>)> {
    if file.is_some() || message.is_some() || from_stdin {
        return Ok((name, file.map(Path::to_path_buf)));
    }

    let path = PathBuf::from(&name);
    let file_name = path
        .file_name()
        .ok_or_else(|| Error::Invalid(format!("`{name}` has no file name")))?
        .to_string_lossy()
        .into_owned();
    Ok((file_name, Some(path)))
}

fn validate_source(file: Option<&Path>, message: Option<&str>, from_stdin: bool) -> Result<()> {
    let sources = file.is_some() as u8 + message.is_some() as u8 + from_stdin as u8;
    if sources != 1 {
        return Err(Error::Invalid(
            "pass exactly one of <FILE>, --message <TEXT>, or --stdin".into(),
        ));
    }
    Ok(())
}

async fn read_buffered_source(message: Option<&str>, from_stdin: bool) -> Result<Vec<u8>> {
    match (message, from_stdin) {
        (Some(message), false) => Ok(message.as_bytes().to_vec()),
        (None, true) => {
            let mut data = Vec::new();
            stdin()
                .read_to_end(&mut data)
                .await
                .map_err(|source| Error::Io {
                    path: "stdin".into(),
                    source,
                })?;
            Ok(data)
        }
        _ => unreachable!("source count already validated"),
    }
}

/// Write one put's bytes, telling its view the network's settings first when it has one
async fn put_source(
    sdk: &CliSdk,
    key: &TapeKey,
    name: &str,
    source: &PutSource,
    content_type: ContentType,
    feed: Option<&Feed>,
) -> Result<(Address, u64)> {
    if let Some(feed) = feed {
        let params = sdk.params().await?;
        feed.begin(params);
    }
    match source {
        PutSource::File(path) => put_file_object(sdk, key, name, path, content_type).await,
        PutSource::Bytes(data) => {
            let address = sdk
                .put_object(key, name, data, Some(content_type.to_str()))
                .await
                .map_err(Error::from_write)?;
            Ok((address, data.len() as u64))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(text: Text<'static>) -> Vec<String> {
        let mut lines = Vec::new();
        for line in text.lines {
            lines.push(line.to_string().trim_end().to_string());
        }
        lines
    }

    fn put_output(explorer: Option<&str>) -> PutOutput {
        PutOutput {
            bucket_address: String::new(),
            name: "report.pdf".to_string(),
            address: "HHzp6JUyPR3Zx7c8AmAFWBibKABfnPg2NYVd5j5JutM5".to_string(),
            content_type: "application/pdf".to_string(),
            bytes_written: 16 * StorageUnits::MB,
            explorer: explorer.map(str::to_string),
            elapsed: Duration::from_secs(4),
        }
    }

    // a put's receipt is its name, how much moved and how fast, then where it is
    #[test]
    fn put_receipt() {
        let output = put_output(None);

        assert_eq!(
            lines(output.styled(&Theme::bare())),
            [
                "  ✓ report.pdf   16.0 MiB   4.00 MiB/s",
                "    address  HHzp6JUyPR3Zx7c8AmAFWBibKABfnPg2NYVd5j5JutM5",
                "    type     application/pdf",
            ]
        );
    }

    // explorer appears in receipt and JSON only when configured
    #[test]
    fn explorer_receipt() {
        let url = "https://explorer.tape.network/account/HHzp6JUyPR3Zx7c8AmAFWBibKABfnPg2NYVd5j5JutM5";
        let with = put_output(Some(url));
        let without = put_output(None);

        let receipt = lines(with.styled(&Theme::bare()));
        let with_json = serde_json::to_value(&with).expect("encode with explorer");
        let without_json = serde_json::to_value(&without).expect("encode without explorer");

        assert_eq!(receipt.len(), 4);
        assert_eq!(receipt[3], format!("    explorer  {url}"));
        assert_eq!(with_json["explorer"], url);
        assert!(without_json.get("explorer").is_none());
    }

    // a put given only a path uploads that file under the file's name
    #[test]
    fn one_path_put() {
        let (name, file) = put_target("photo.jpg".into(), None, None, false).expect("target");
        assert_eq!((name.as_str(), file.as_deref()), ("photo.jpg", Some(Path::new("photo.jpg"))));

        let (name, file) = put_target("shots/photo.jpg".into(), None, None, false).expect("target");
        assert_eq!((name.as_str(), file.as_deref()), ("photo.jpg", Some(Path::new("shots/photo.jpg"))));

        assert!(put_target("..".into(), None, None, false).is_err());
    }

    // a put with a source keeps the name it was given
    #[test]
    fn named_put() {
        let file = Path::new("local.bin");

        let (name, source) = put_target("docs/a".into(), Some(file), None, false).expect("target");
        assert_eq!((name.as_str(), source.as_deref()), ("docs/a", Some(file)));

        let (name, source) = put_target("note".into(), None, Some("hi"), false).expect("target");
        assert_eq!((name.as_str(), source), ("note", None));

        let (name, source) = put_target("note".into(), None, None, true).expect("target");
        assert_eq!((name.as_str(), source), ("note", None));
    }
}
