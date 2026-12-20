//! Runs one sync: plans the tracks, skips what is unchanged, writes the rest in batches, then prunes

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use ratatui::text::Text;
use serde::Serialize;
use tokio::fs::read;

use tape_core::encoding::ErasureCode;
use tape_core::track::types::TrackFlags;
use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::Hash;
use tape_crypto::hash::hash;
use tape_privacy::keys::read_key::ReadKey;
use tape_sdk::config::WriteOptions;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::object::{MAX_OBJECT_BATCH_BYTES, MAX_OBJECT_BATCH_ITEMS, ObjectBatchItem};
use tape_sdk::stream::manifest::max_track_size;
use tape_sdk::stream::write::chunk_sizes;
use tape_sdk::track::plan::{content_etag_named, private_content_etag, UploadPlan};

use crate::cassette;
use crate::commands::object::bucket::write_client;
use crate::commands::object::upload::{
    content_type_from_path, get_write_size, put_file_object, SHARE_HINT,
};
use crate::commands::sync_cache::SyncCache;
use crate::context::{CliSdk, Context};
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::ui::format::{format_count, format_size};
use crate::ui::placement::Placement;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;
use super::remote::{get_stale_names, list_remote_objects, remote_matches};
use super::walk::{collect_directory_files, is_entrypoint, SyncFile};

#[derive(Serialize)]
pub struct SyncOutput {
    pub bucket_address: String,
    pub subdomain_label: String,
    pub url: String,
    pub uploaded: Vec<String>,
    pub skipped: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub pruned: Vec<String>,
    pub bytes_written: u64,
    #[serde(skip_serializing)]
    pub is_private: bool,
}

impl CliOutput for SyncOutput {
    fn print_text(&self) {
        for name in &self.uploaded {
            println!("uploaded {name}");
        }
        println!("bucket address:   {}", self.bucket_address);
        println!("subdomain label:  {}", self.subdomain_label);
        println!("site url:         {}", self.url);
        println!("uploaded:         {}", self.uploaded.len());
        println!("skipped:          {}", self.skipped);
        if !self.pruned.is_empty() {
            println!("pruned:           {}", self.pruned.len());
        }
        println!("bytes written:    {}", self.bytes_written);
        if self.is_private {
            println!("share:            {SHARE_HINT}");
        }
    }
}

impl Styled for SyncOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let mut rows = vec![Row::text("url", &self.url)];
        if !self.pruned.is_empty() {
            rows.push(Row::text("pruned", &format_count(self.pruned.len())));
        }
        if self.is_private {
            rows.push(Row::text("share", SHARE_HINT));
        }
        let receipt = Receipt {
            headline: format!("{} files", format_count(self.uploaded.len())),
            facts: vec![
                format_size(StorageUnits::from_bytes(self.bytes_written)),
                format!("{} unchanged", format_count(self.skipped)),
            ],
            rows,
        };
        receipt.to_text(theme)
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_sync(
    ctx: &Context,
    directory: &Path,
    prefix: Option<String>,
    force: bool,
    prune: bool,
    tape: Option<&Path>,
    flags: u64,
    is_public: bool,
) -> Result<SyncOutput> {
    let options = WriteOptions {
        flags,
        ..WriteOptions::default()
    };
    let (key, sdk) = write_client(ctx, tape, options, is_public).await?;

    let prefix = normalize_prefix(prefix);
    let files = collect_directory_files(directory, &prefix)?;
    if files.is_empty() {
        return Err(Error::Invalid("directory has no files to sync".into()));
    }

    let mut size = 0u64;
    for file in &files {
        size = size.saturating_add(file.size);
    }
    let transfer = ctx
        .console
        .transfer(&sync_title(directory), Some(StorageUnits::from_bytes(size)))
        .map_err(|source| Error::Io { path: "terminal".into(), source })?;
    let feed = transfer.feed;
    let placement = Arc::new(Placement::new(feed.clone()));
    let sdk = match transfer.is_watched {
        true => sdk.with_progress(placement.clone()),
        false => sdk,
    };

    let job = SyncJob { directory, prefix, files, force, prune };
    let work = sync_files(ctx, &sdk, &key, &placement, job);
    transfer.screen.follow(&feed, work).await
}

/// What a sync was asked to write, and how
struct SyncJob<'a> {
    directory: &'a Path,
    prefix: String,
    files: Vec<SyncFile>,
    force: bool,
    prune: bool,
}

/// The tracks a sync may write: the size of each, and the ones each file is
struct SyncPlan {
    sizes: Vec<StorageUnits>,
    units: Vec<Range<usize>>,
}

struct PendingSyncFile {
    object: ObjectBatchItem,
    size: u64,
    /// The file takes this much of the tape, and a batch's byte cap counts it
    stored_size: u64,
    mtime_ns: u64,
    content: Hash,
    /// The file's track in the sync's plan
    unit: usize,
}

/// An empty prefix stays empty; anything else syncs under a directory-style
/// prefix with exactly one trailing slash.
fn normalize_prefix(prefix: Option<String>) -> String {
    let prefix = prefix.unwrap_or_default();
    let trimmed = prefix.trim_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }
    format!("{trimmed}/")
}

/// A sync's view goes by its directory's own name
fn sync_title(directory: &Path) -> String {
    // `.` has no name of its own until it is resolved
    let resolved = directory.canonicalize().unwrap_or_else(|_| directory.to_path_buf());
    match resolved.file_name() {
        Some(name) => name.to_string_lossy().into_owned(),
        None => directory.display().to_string(),
    }
}

async fn sync_files(
    ctx: &Context,
    sdk: &CliSdk,
    key: &TapeKey,
    placement: &Placement,
    job: SyncJob<'_>,
) -> Result<SyncOutput> {
    let SyncJob { directory, prefix, files, force, prune } = job;
    let bucket = key.address();
    let local_names: HashSet<String> =
        files.iter().map(|file| file.name.clone()).collect();

    let flags = sdk.write_options.flags;
    let is_private = TrackFlags::is_private(flags);
    let tape = sdk
        .get_tape(&bucket)
        .await
        .map_err(|e| Error::Sdk(format!("get_tape: {e}")))?;
    let read_key = cassette::derive_read_key(key, &tape)?;
    let private_read_key = is_private.then_some(&read_key);
    let remote = list_remote_objects(sdk, &read_key, &prefix, is_private).await?;
    let mut cache = SyncCache::open(directory);
    cache.retain(&local_names);
    let params = sdk
        .params()
        .await
        .map_err(|e| Error::Sdk(format!("network params: {e}")))?;
    let profile = params.profile;
    let tracks = plan_tracks(&files, flags, profile)?;
    placement.plan(params, tracks.sizes);

    let mut uploaded = Vec::new();
    let mut skipped = 0usize;
    let mut bytes_written = 0u64;
    let mut pending = Vec::new();
    for (SyncFile { name, path: file, size, mtime_ns }, units) in files.into_iter().zip(tracks.units) {
        // A site's entry point is its publication switch. Finish and verify
        // every preceding asset batch before even reading/registering it. In
        // particular, merely sorting index.html last is not enough when a
        // small entry point fits inline and becomes readable at registration.
        if is_entrypoint(&name, &prefix) {
            flush_sync_batch(
                sdk,
                key,
                placement,
                &mut pending,
                &mut cache,
                &mut uploaded,
                &mut bytes_written,
            )
            .await?;
        }

        // Files above the track limit stream and always re-upload; their
        // manifest etag is not worth reproducing locally. A private file is
        // placed by its encrypted size.
        let stored_size = get_write_size(flags, StorageUnits::from_bytes(size))?.to_bytes();
        if stored_size > max_track_size(profile) as u64 {
            flush_sync_batch(
                sdk,
                key,
                placement,
                &mut pending,
                &mut cache,
                &mut uploaded,
                &mut bytes_written,
            )
            .await?;
            let content_type = content_type_from_path(&file).unwrap_or(ContentType::Unknown);
            placement.place(units.collect());
            let (_, written) = put_file_object(sdk, key, &name, &file, content_type).await?;
            bytes_written += written;
            uploaded.push(name);
            continue;
        }

        // Three rungs, each dearer than the last: a matching stat answers
        // without reading the file, matching bytes answer for the price of a
        // hash, and only a genuine change pays the erasure encode. The
        // listing gives a private object at its plain size.
        let unchanged = |etag: Hash| !force && remote_matches(&etag, size, remote.get(&name));

        if !force && cache.etag_if_stat_matches(&name, size, mtime_ns).is_some_and(unchanged) {
            placement.skip(units.start);
            skipped += 1;
            continue;
        }

        let data = read(&file).await.map_err(|source| Error::Io {
            path: file.display().to_string(),
            source,
        })?;

        // A moved mtime does not mean moved bytes.
        let content = hash(&data);
        if !force
            && cache
                .etag_if_content_matches(&name, size, mtime_ns, content)
                .is_some_and(unchanged)
        {
            placement.skip(units.start);
            skipped += 1;
            continue;
        }

        // New and forced objects can defer encoding to the concurrent batch.
        // Existing objects still need an ETag before upload for change
        // detection; an encode failure degrades to uploading as before. A
        // private object's ETag covers its encrypted bytes, so the file is
        // encrypted here as its write would encrypt it.
        let content_type = content_type_from_path(&file).unwrap_or(ContentType::Unknown);
        let (etag, plan) = if !force && remote.contains_key(&name) {
            compute_etag(profile, private_read_key, &name, content_type, data.clone()).await
        } else {
            (None, None)
        };
        if let Some(etag) = etag {
            if unchanged(etag) {
                cache.insert(name.clone(), size, mtime_ns, content, etag);
                placement.skip(units.start);
                skipped += 1;
                continue;
            }
        }

        let pending_bytes = pending
            .iter()
            .map(|file: &PendingSyncFile| file.stored_size)
            .sum::<u64>();
        if pending.len() == MAX_OBJECT_BATCH_ITEMS
            || pending_bytes.saturating_add(stored_size) > MAX_OBJECT_BATCH_BYTES
        {
            flush_sync_batch(
                sdk,
                key,
                placement,
                &mut pending,
                &mut cache,
                &mut uploaded,
                &mut bytes_written,
            )
            .await?;
        }
        pending.push(PendingSyncFile {
            object: ObjectBatchItem {
                name,
                data,
                content_type,
                plan,
            },
            size,
            stored_size,
            mtime_ns,
            content,
            unit: units.start,
        });
    }

    flush_sync_batch(
        sdk,
        key,
        placement,
        &mut pending,
        &mut cache,
        &mut uploaded,
        &mut bytes_written,
    )
    .await?;

    cache.save();

    // The root entry point has been certified at this point. Pruning earlier
    // could make a failed deploy break the currently published site.
    let mut pruned = Vec::new();
    if prune {
        // a large private object's manifest sits behind the read gate, so its delete presents direct operator mTLS
        let operator = match is_private {
            true => Some(ctx.operator_sdk(key)?),
            false => None,
        };
        for name in get_stale_names(&remote, &local_names) {
            let deleted = match &operator {
                Some(operator) => operator.delete_private_object(key, name.as_bytes()).await,
                None => sdk.delete_object(key, &name).await,
            };
            deleted.map_err(|error| Error::Sdk(format!("delete_object {name}: {error}")))?;
            pruned.push(name);
        }
    }

    Ok(SyncOutput {
        bucket_address: bucket.to_string(),
        subdomain_label: bucket.to_subdomain_label(),
        url: ctx.site_url(bucket, &prefix),
        uploaded,
        skipped,
        pruned,
        bytes_written,
        is_private,
    })
}

/// Plan one track for a file that fits one, and one for every chunk of a bigger file
///
/// A file is planned at the size it takes on the tape, which is the encrypted size when `flags` make the write private.
fn plan_tracks(files: &[SyncFile], flags: u64, profile: ErasureCode) -> Result<SyncPlan> {
    let mut sizes = Vec::with_capacity(files.len());
    let mut units = Vec::with_capacity(files.len());
    for file in files {
        let first = sizes.len();
        let size = get_write_size(flags, StorageUnits::from_bytes(file.size))?;
        if size.to_bytes() > max_track_size(profile) as u64 {
            let chunks = chunk_sizes(size, profile)
                .map_err(|error| Error::Sdk(format!("chunk sizes: {error}")))?;
            sizes.extend(chunks);
        } else {
            sizes.push(size);
        }
        units.push(first..sizes.len());
    }
    Ok(SyncPlan { sizes, units })
}

async fn flush_sync_batch(
    sdk: &CliSdk,
    key: &TapeKey,
    placement: &Placement,
    pending: &mut Vec<PendingSyncFile>,
    cache: &mut SyncCache,
    uploaded: &mut Vec<String>,
    bytes_written: &mut u64,
) -> Result<()> {
    if pending.is_empty() {
        return Ok(());
    }
    let pending = std::mem::take(pending);
    let mut metadata = BTreeMap::new();
    let mut objects = Vec::with_capacity(pending.len());
    let mut units = Vec::with_capacity(pending.len());
    for file in pending {
        metadata.insert(
            file.object.name.clone(),
            (file.size, file.mtime_ns, file.content),
        );
        units.push(file.unit);
        objects.push(file.object);
    }
    placement.place(units);
    let receipts = sdk
        .put_objects_batch(key, objects)
        .await
        .map_err(|error| Error::from_write("put_objects_batch", &error))?;
    for receipt in receipts {
        let (size, mtime_ns, content) = metadata.remove(&receipt.name).ok_or_else(|| {
            Error::Sdk(format!(
                "put_objects_batch returned an unexpected object {}",
                receipt.name
            ))
        })?;
        cache.insert(
            receipt.name.clone(),
            size,
            mtime_ns,
            content,
            receipt.etag,
        );
        *bytes_written = bytes_written.saturating_add(receipt.bytes_written);
        uploaded.push(receipt.name);
    }
    if !metadata.is_empty() {
        return Err(Error::Sdk(
            "put_objects_batch did not return every requested object".into(),
        ));
    }
    Ok(())
}

/// Work out the etag a file's write would store, and for a public file the encode behind it
///
/// A private sync passes its read key, and the file is encrypted and encoded
/// as its write would do it. A failure gives no etag, and the file is uploaded.
async fn compute_etag(
    profile: ErasureCode,
    private_read_key: Option<&ReadKey>,
    name: &str,
    content_type: ContentType,
    data: Vec<u8>,
) -> (Option<Hash>, Option<UploadPlan>) {
    let Some(read_key) = private_read_key else {
        return match content_etag_named(profile, name.as_bytes(), data).await {
            Ok(computed) => (Some(computed.etag), computed.plan),
            Err(_) => (None, None),
        };
    };
    let etag = private_content_etag(profile, read_key, name.as_bytes(), content_type, data).await;

    (etag.ok(), None)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use tape_core::encoding::TAPENET_PROFILE;
    use tape_privacy::object::header::get_encrypted_size;

    use super::*;

    /// The size of the plain file the private fixtures stand for
    const PLAIN_BYTES: u64 = 10_240;

    /// The size a private file of `PLAIN_BYTES` takes on the tape
    fn encrypted_size() -> StorageUnits {
        get_encrypted_size(StorageUnits::from_bytes(PLAIN_BYTES)).expect("encrypted size")
    }

    fn sync_file(size: u64) -> SyncFile {
        SyncFile {
            name: "file.bin".to_string(),
            path: PathBuf::from("file.bin"),
            size,
            mtime_ns: 0,
        }
    }

    // a sync plans a private file at its encrypted size, so one that fits a track only while plain is planned as chunks
    #[test]
    fn encrypted_plan() {
        let largest = max_track_size(TAPENET_PROFILE) as u64;
        let files = [sync_file(largest), sync_file(PLAIN_BYTES)];

        let public = plan_tracks(&files, TrackFlags::NONE, TAPENET_PROFILE).expect("public plan");
        let private = plan_tracks(&files, TrackFlags::PRIVATE, TAPENET_PROFILE).expect("private plan");

        assert_eq!(public.units, [0..1, 1..2]);
        assert_eq!(public.sizes[1], StorageUnits::from_bytes(PLAIN_BYTES));
        assert_eq!(private.units, [0..2, 2..3]);
        assert_eq!(private.sizes[2], encrypted_size());
    }

    // prefixes normalize to empty or exactly one trailing slash
    #[test]
    fn prefix_normalization() {
        assert_eq!(normalize_prefix(None), "");
        assert_eq!(normalize_prefix(Some("".into())), "");
        assert_eq!(normalize_prefix(Some("docs".into())), "docs/");
        assert_eq!(normalize_prefix(Some("/docs/".into())), "docs/");
    }
}
