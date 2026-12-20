//! Runs `tape object put-many`

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use ratatui::text::Text;
use serde::Serialize;
use tokio::fs::{metadata, read};
use tokio::io::{stdin, AsyncBufReadExt, BufReader};
use tokio::time::timeout;
use tracing::debug;

use tape_cli_common::{ErrorReportContext, present_error_with_advice};
use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_sdk::config::WriteOptions;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::object::{MAX_OBJECT_BATCH_BYTES, MAX_OBJECT_BATCH_ITEMS, ObjectBatchItem};
use tape_sdk::stream::manifest::max_track_size;

use crate::context::{network_profile, CliSdk, Context};
use crate::error::{Error, Result, tape_error_advice};
use crate::output::CliOutput;
use crate::ui::format::format_count;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;
use super::bucket::{validate_name, write_client};
use super::upload::{get_write_size, infer_content_type, put_file_object, track_flags};

/// How long put-many waits for the next line before it sends what it holds
const PUT_MANY_GATHER: Duration = Duration::from_millis(50);

#[derive(Serialize)]
pub struct PutManyOutput {
    pub bucket_address: String,
    pub total: usize,
    pub ok: usize,
    pub failed: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for PutManyOutput {
    fn print_text(&self) {
        println!("bucket address:   {}", self.bucket_address);
        println!("objects:          {} ok, {} failed of {}", self.ok, self.failed, self.total);
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

impl Styled for PutManyOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let mut rows = vec![Row::text("bucket", &self.bucket_address)];
        if self.failed > 0 {
            rows.push(Row::text("failed", &format_count(self.failed)));
        }
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        let receipt = Receipt {
            headline: format!("{} of {} objects", format_count(self.ok), format_count(self.total)),
            facts: vec!["written".to_string()],
            rows,
        };
        receipt.to_text(theme)
    }
}

/// Batch writer: one SDK client for the whole run, so network state
/// bootstrap and peer resolution are paid once instead of per object.
/// Each stdin line is name<TAB>file with an optional third content-type
/// column; each completed put streams one JSON line to stdout.
pub async fn run_put_many(
    ctx: &Context,
    tape: Option<&Path>,
    slice_concurrency: usize,
    store_depth: Option<usize>,
    is_public: bool,
) -> Result<PutManyOutput> {
    let options = WriteOptions {
        slice_concurrency,
        store_depth,
        flags: track_flags(is_public, false),
        ..WriteOptions::default()
    };
    let (key, sdk) = write_client(ctx, tape, options, is_public).await?;
    let flags = sdk.write_options.flags;
    let largest = max_track_size(network_profile(&sdk).await?) as u64;

    let mut lines = BufReader::new(stdin()).lines();
    let mut batch = PutManyBatch::default();
    let mut tally = PutManyTally::default();

    loop {
        // A batch waiting on a slow feed goes out, so every line still answers soon.
        let next = match batch.entries.is_empty() {
            true => Some(lines.next_line().await),
            false => timeout(PUT_MANY_GATHER, lines.next_line()).await.ok(),
        };
        let line = match next {
            Some(line) => line.map_err(|e| Error::Invalid(format!("read stdin: {e}")))?,
            None => {
                batch.flush(&sdk, &key, &mut tally).await?;
                continue;
            }
        };
        let Some(line) = line else {
            break;
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }

        let started = Instant::now();
        let entry = match read_put_many_entry(line, largest, flags).await {
            Ok(entry) => entry,
            Err(error) => {
                let name = line.split('\t').next().unwrap_or_default().to_string();
                tally.emit(name, started, Err(error))?;
                continue;
            }
        };
        match entry {
            PutManyRead::Small(object) => {
                if !batch.has_room(&object) {
                    batch.flush(&sdk, &key, &mut tally).await?;
                }
                batch.entries.push(*object);
            }
            // A stream is its own write, and earlier lines land before it.
            PutManyRead::Large { name, file, content_type } => {
                batch.flush(&sdk, &key, &mut tally).await?;
                let result = put_file_object(&sdk, &key, &name, &file, content_type)
                    .await
                    .map(|(address, bytes)| (address, bytes, content_type.to_str().to_string()));
                tally.emit(name, started, result)?;
            }
        }
    }
    batch.flush(&sdk, &key, &mut tally).await?;

    let bucket_address = key.address().to_string();
    let explorer = ctx.explorer_account_url(&bucket_address);

    Ok(PutManyOutput {
        bucket_address,
        total: tally.total,
        ok: tally.ok,
        failed: tally.total - tally.ok,
        explorer,
    })
}

/// One streamed result line of `object put-many`.
#[derive(Serialize)]
struct PutManyLine {
    name: String,
    elapsed_ms: u64,
    #[serde(flatten)]
    outcome: PutManyOutcome,
}

/// Success or failure payload of a put-many line, flattened into it.
#[derive(Serialize)]
#[serde(untagged)]
enum PutManyOutcome {
    Ok {
        address: String,
        bytes_written: u64,
        content_type: String,
    },
    Err {
        error: String,
    },
}

/// One parsed stdin entry of `object put-many`.
struct PutManyEntry {
    name: String,
    file: PathBuf,
    content_type: Option<String>,
}

/// One put-many line read from disk.
enum PutManyRead {
    /// Fits one track, so it rides a batch
    Small(Box<PutManyObject>),
    /// Larger than one track, so it streams on its own
    Large { name: String, file: PathBuf, content_type: ContentType },
}

struct PutManyObject {
    object: ObjectBatchItem,
    /// Read again if its batch is refused
    file: PathBuf,
    started: Instant,
    /// The object takes this much of the tape, and a batch's byte cap counts it
    stored_size: StorageUnits,
}

/// The lines put-many holds for its next batch, in input order
#[derive(Default)]
struct PutManyBatch {
    entries: Vec<PutManyObject>,
}

/// Counts of put-many's answered lines
#[derive(Default)]
struct PutManyTally {
    total: usize,
    ok: usize,
}

impl From<Result<(Address, u64, String)>> for PutManyOutcome {
    fn from(result: Result<(Address, u64, String)>) -> Self {
        match result {
            Ok((address, bytes_written, content_type)) => Self::Ok {
                address: address.to_string(),
                bytes_written,
                content_type,
            },
            Err(error) => {
                let presented = present_error_with_advice(
                    &error,
                    &ErrorReportContext::default(),
                    tape_error_advice(&error, None),
                );
                Self::Err {
                    error: presented.cause,
                }
            }
        }
    }
}

impl PutManyBatch {
    /// Whether `next` can join this batch: a batch has an item and byte cap and no repeated name
    fn has_room(&self, next: &PutManyObject) -> bool {
        let bytes: u64 = self.entries.iter().map(|entry| entry.stored_size.to_bytes()).sum();
        self.entries.len() < MAX_OBJECT_BATCH_ITEMS
            && bytes.saturating_add(next.stored_size.to_bytes()) <= MAX_OBJECT_BATCH_BYTES
            && !self.entries.iter().any(|entry| entry.object.name == next.object.name)
    }

    /// Write the held lines as one batch and answer each. A refused batch writes its lines one by one.
    async fn flush(
        &mut self,
        sdk: &CliSdk,
        key: &TapeKey,
        tally: &mut PutManyTally,
    ) -> Result<()> {
        let entries = std::mem::take(&mut self.entries);
        if entries.is_empty() {
            return Ok(());
        }
        let mut answers = Vec::with_capacity(entries.len());
        let mut objects = Vec::with_capacity(entries.len());
        for entry in entries {
            answers.push((entry.object.name.clone(), entry.object.content_type, entry.file, entry.started));
            objects.push(entry.object);
        }

        let count = objects.len();
        match sdk.put_objects_batch(key, objects).await {
            Ok(receipts) => {
                for ((name, content_type, _, started), receipt) in answers.into_iter().zip(receipts) {
                    let result = Ok((receipt.address, receipt.bytes_written, content_type.to_str().to_string()));
                    tally.emit(name, started, result)?;
                }
            }
            Err(error) if count == 1 => {
                if let Some((name, _, _, started)) = answers.into_iter().next() {
                    tally.emit(name, started, Err(Error::from_write(error)))?;
                }
            }
            Err(error) => {
                debug!(%error, entries = count, "put-many batch refused, writing its lines one by one");
                for (name, content_type, file, started) in answers {
                    let result = put_file_object(sdk, key, &name, &file, content_type)
                        .await
                        .map(|(address, bytes)| (address, bytes, content_type.to_str().to_string()));
                    tally.emit(name, started, result)?;
                }
            }
        }
        Ok(())
    }
}

impl PutManyTally {
    /// Print one result line as soon as its put is known
    fn emit(&mut self, name: String, started: Instant, result: Result<(Address, u64, String)>) -> Result<()> {
        let elapsed_ms = started.elapsed().as_millis() as u64;
        let outcome = PutManyOutcome::from(result);
        self.total += 1;
        if matches!(outcome, PutManyOutcome::Ok { .. }) {
            self.ok += 1;
        }
        let encoded = serde_json::to_string(&PutManyLine { name, elapsed_ms, outcome })
            .map_err(|e| Error::Invalid(format!("encode result: {e}")))?;
        println!("{encoded}");
        // Stdout to a driving process is block-buffered; each line must
        // reach it as the put completes, not at exit.
        std::io::Write::flush(&mut std::io::stdout())
            .map_err(|e| Error::Invalid(format!("flush result: {e}")))
    }
}

/// Parse a put-many line and read its file, or note that it streams.
///
/// A file streams when the size it takes on the tape is above one track, which is the encrypted size for a private write.
async fn read_put_many_entry(line: &str, largest: u64, flags: u64) -> Result<PutManyRead> {
    let started = Instant::now();
    let entry = parse_put_many_line(line)?;
    let content_type =
        infer_content_type(entry.content_type.as_deref(), Some(&entry.file), &entry.name, false);
    let size = metadata(&entry.file)
        .await
        .map_err(|source| Error::Io { path: entry.file.display().to_string(), source })?
        .len();
    let stored_size = get_write_size(flags, StorageUnits::from_bytes(size))?;
    if stored_size.to_bytes() > largest {
        return Ok(PutManyRead::Large { name: entry.name, file: entry.file, content_type });
    }
    let data = read(&entry.file)
        .await
        .map_err(|source| Error::Io { path: entry.file.display().to_string(), source })?;
    Ok(PutManyRead::Small(Box::new(PutManyObject {
        object: ObjectBatchItem { name: entry.name, data, content_type, plan: None },
        file: entry.file,
        started,
        stored_size,
    })))
}

/// Parse a put-many line: name<TAB>file with an optional content-type column.
fn parse_put_many_line(line: &str) -> Result<PutManyEntry> {
    let mut fields = line.split('\t');
    let name = fields.next().unwrap_or_default();
    validate_name(name)?;
    let file = fields
        .next()
        .filter(|f| !f.is_empty())
        .ok_or_else(|| Error::Invalid(format!("missing file column: {line}")))?;
    Ok(PutManyEntry {
        name: name.to_string(),
        file: PathBuf::from(file),
        content_type: fields.next().map(String::from),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put_many_object(name: &str, stored_size: u64) -> PutManyObject {
        PutManyObject {
            object: ObjectBatchItem {
                name: name.to_string(),
                data: Vec::new(),
                content_type: ContentType::Unknown,
                plan: None,
            },
            file: PathBuf::from(name),
            started: Instant::now(),
            stored_size: StorageUnits::from_bytes(stored_size),
        }
    }

    // a put-many batch counts the size each object takes on the tape against its byte cap
    #[test]
    fn batch_room() {
        let mut batch = PutManyBatch::default();
        batch.entries.push(put_many_object("a", MAX_OBJECT_BATCH_BYTES - 10));

        assert!(batch.has_room(&put_many_object("b", 10)));
        assert!(!batch.has_room(&put_many_object("b", 11)));
        assert!(!batch.has_room(&put_many_object("a", 1)));
    }
}
