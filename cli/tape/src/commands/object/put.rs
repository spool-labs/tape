//! Runs `tape object put`

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use ratatui::text::Text;
use serde::Serialize;
use tokio::fs::metadata;
use tokio::io::{stdin, AsyncReadExt};

use tape_core::track::types::TrackFlags;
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
use super::upload::{infer_content_type, put_file_object, SHARE_HINT};

#[derive(Serialize)]
pub struct PutOutput {
    pub bucket_address: String,
    pub name: String,
    pub address: String,
    pub content_type: String,
    pub bytes_written: u64,
    #[serde(skip_serializing)]
    pub elapsed: Duration,
    #[serde(skip_serializing)]
    pub is_private: bool,
}

impl Styled for PutOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let size = StorageUnits::from_bytes(self.bytes_written);
        let mut rows = vec![
            Row::text("address", &self.address),
            Row::text("type", &self.content_type),
        ];
        if self.is_private {
            rows.push(Row::text("share", SHARE_HINT));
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
        if self.is_private {
            println!("share:            {SHARE_HINT}");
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
    let is_private = TrackFlags::is_private(sdk.write_options.flags);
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

    Ok(PutOutput {
        bucket_address: key.address().to_string(),
        name,
        address: address.to_string(),
        content_type: content_type.to_str().to_string(),
        bytes_written,
        elapsed: started.elapsed(),
        is_private,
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
        let params = sdk
            .params()
            .await
            .map_err(|e| Error::Sdk(format!("network params: {e}")))?;
        feed.begin(params);
    }
    match source {
        PutSource::File(path) => put_file_object(sdk, key, name, path, content_type).await,
        PutSource::Bytes(data) => {
            let address = sdk
                .put_object(key, name, data, Some(content_type.to_str()))
                .await
                .map_err(|error| Error::from_write("put_object", &error))?;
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

    fn put_output(is_private: bool) -> PutOutput {
        PutOutput {
            bucket_address: String::new(),
            name: "report.pdf".to_string(),
            address: "HHzp6JUyPR3Zx7c8AmAFWBibKABfnPg2NYVd5j5JutM5".to_string(),
            content_type: "application/pdf".to_string(),
            bytes_written: 16 * StorageUnits::MB,
            elapsed: Duration::from_secs(4),
            is_private,
        }
    }

    // a put's receipt is its name, how much moved and how fast, then where it is
    #[test]
    fn put_receipt() {
        let output = put_output(false);

        assert_eq!(
            lines(output.styled(&Theme::bare())),
            [
                "  ✓ report.pdf   16.0 MiB   4.00 MiB/s",
                "    address  HHzp6JUyPR3Zx7c8AmAFWBibKABfnPg2NYVd5j5JutM5",
                "    type     application/pdf",
            ]
        );
    }

    // a private put's receipt ends with how to share the object, and its JSON is a public put's
    #[test]
    fn private_receipt() {
        let private = put_output(true);
        let public = put_output(false);

        let receipt = lines(private.styled(&Theme::bare()));
        let private_json = serde_json::to_string(&private).expect("encode the private put");
        let public_json = serde_json::to_string(&public).expect("encode the public put");

        assert_eq!(receipt.len(), 4);
        assert_eq!(receipt[3], format!("    share    {SHARE_HINT}"));
        assert_eq!(private_json, public_json);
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
