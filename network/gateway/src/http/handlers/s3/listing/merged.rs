//! Builds one page of stored names from the object index and the write queue.

use std::collections::HashSet;

use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store::ops::{ObjectListOps, ObjectListPage, TapeOps, object_has_left};
use tape_store::types::{ObjectListEntry, PendingOp, PendingWrite};
use tape_store_api::Store;

use crate::http::handlers::s3::error::S3Error;
use crate::http::handlers::s3::xml::{ObjectEntry, STORAGE_CLASS_STANDARD};
use crate::http::state::AppState;

/// Handle `GET /{bucket}?list-type=2` (ListObjectsV2)
///
/// Maps the S3 query (`prefix`, `delimiter`, `max-keys`, `start-after`, and the
/// opaque base64 `continuation-token`) onto the store's `list_objects` op and
/// renders the `ListBucketResult` XML, including `IsTruncated` and a
/// `NextContinuationToken` (base64 of the store's raw-name cursor) when the
/// listing is truncated.
/// One listing page, merged from the on-chain index and read-after-write staging.
pub struct MergedListing {
    pub contents: Vec<ObjectEntry>,
    pub common_prefixes: Vec<String>,
    pub next: Option<Vec<u8>>,
    pub is_truncated: bool,
}

/// List a bucket, the write queue merged in.
pub fn list_objects_merged<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    bucket: Address,
    prefix: &[u8],
    delimiter: Option<&[u8]>,
    start: Option<&[u8]>,
    max_keys: usize,
) -> Result<MergedListing, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let mut page = state
        .context
        .store
        .list_objects(bucket, prefix, delimiter, start, max_keys)
        .map_err(|error| S3Error::Internal(error.to_string()))?;

    // The store's listing follows the stored row. A close, rewind or renew
    // that is still pending takes its objects out here.
    let in_store = state
        .context
        .store
        .get_tape(bucket)
        .map_err(|error| S3Error::Internal(error.to_string()))?;
    let tape_row = state.context.pending.apply_to_tape(bucket, in_store);
    page.objects.retain(|(_, entry)| !object_has_left(tape_row.as_ref(), entry));

    // The index treats `start` as inclusive and never seeks before the prefix.
    // Queued keys have to be filtered the same way or the two halves paginate
    // differently.
    let start_name: Vec<u8> = match start {
        Some(seek) if seek > prefix => seek.to_vec(),
        _ => prefix.to_vec(),
    };
    let queued = state
        .staging
        .queued_from(bucket, prefix, &start_name)
        .map_err(|error| S3Error::Internal(error.to_string()))?;

    Ok(merge_listing(&page, &queued, prefix, delimiter, max_keys))
}

/// First position of `needle` in `haystack`.
pub fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

/// Merge queued rows into an index page; the queue wins on every key it holds.
///
/// Split out from the fetch so the ordering, folding and truncation rules can
/// be tested without a store or a running gateway.
fn merge_listing(
    page: &ObjectListPage,
    queued: &[(Vec<u8>, PendingWrite)],
    prefix: &[u8],
    delimiter: Option<&[u8]>,
    max_keys: usize,
) -> MergedListing {
    let queued_names: HashSet<&[u8]> = queued.iter().map(|(name, _)| name.as_slice()).collect();

    let mut contents: Vec<(Vec<u8>, ObjectEntry)> = Vec::new();
    for (name, entry) in &page.objects {
        if queued_names.contains(name.as_slice()) {
            continue;
        }
        contents.push((name.clone(), indexed_entry(name, entry)));
    }
    let mut prefixes: Vec<Vec<u8>> = page.common_prefixes.clone();

    for (name, write) in queued {
        let Some(entry) = queued_entry(name, write) else {
            continue;
        };

        // Fold into a folder exactly as the index would.
        let folder = delimiter.and_then(|delimiter| {
            let rest = &name[prefix.len()..];
            find_subslice(rest, delimiter)
                .map(|position| name[..prefix.len() + position + delimiter.len()].to_vec())
        });
        match folder {
            Some(folder) => {
                if !prefixes.contains(&folder) {
                    prefixes.push(folder);
                }
            }
            None => contents.push((name.clone(), entry)),
        }
    }

    contents.sort_by(|left, right| left.0.cmp(&right.0));
    prefixes.sort();

    // Objects and folders share the key budget, so the two sorted lists are
    // walked together and the first row that does not fit becomes the cursor.
    let mut merged = MergedListing {
        contents: Vec::new(),
        common_prefixes: Vec::new(),
        next: page.next.clone(),
        is_truncated: page.is_truncated,
    };
    let mut objects = contents.into_iter().peekable();
    let mut folders = prefixes.into_iter().peekable();

    loop {
        let take_object = match (objects.peek(), folders.peek()) {
            (None, None) => break,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (Some((name, _)), Some(folder)) => name <= folder,
        };

        if merged.contents.len() + merged.common_prefixes.len() >= max_keys {
            let next = match take_object {
                true => objects.next().map(|(name, _)| name),
                false => folders.next(),
            };
            merged.next = next;
            merged.is_truncated = true;
            break;
        }

        match take_object {
            true => {
                if let Some((_, entry)) = objects.next() {
                    merged.contents.push(entry);
                }
            }
            false => {
                if let Some(folder) = folders.next() {
                    merged
                        .common_prefixes
                        .push(String::from_utf8_lossy(&folder).into_owned());
                }
            }
        }
    }

    merged
}

/// Render one indexed row.
fn indexed_entry(name: &[u8], entry: &ObjectListEntry) -> ObjectEntry {
    ObjectEntry {
        key: String::from_utf8_lossy(name).into_owned(),
        last_modified: entry.block_time,
        etag: entry.etag.to_string(),
        size: entry.size.to_bytes(),
        storage_class: STORAGE_CLASS_STANDARD,
    }
}

/// Render one queued row from what the write recorded. A queued delete has none.
fn queued_entry(name: &[u8], write: &PendingWrite) -> Option<ObjectEntry> {
    match write.op {
        PendingOp::Put { etag, size, block_time, content_type: _, old_track: _, flags: _ } => Some(ObjectEntry {
            key: String::from_utf8_lossy(name).into_owned(),
            last_modified: Some(block_time),
            etag: etag.to_string(),
            size,
            storage_class: STORAGE_CLASS_STANDARD,
        }),
        PendingOp::Delete { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use tape_core::track::types::TrackFlags;
    use tape_core::types::{ContentType, StorageUnits, TapeNumber};
    use tape_crypto::Hash;
    use tape_store::types::PendingState;

    use super::*;

    fn queued(key: &str, size: usize) -> (Vec<u8>, PendingWrite) {
        (
            key.as_bytes().to_vec(),
            PendingWrite {
                seq: 1,
                op: PendingOp::Put {
                    content_type: ContentType::Unknown,
                    etag: Hash([9u8; 32]),
                    size: size as u64,
                    block_time: 123,
                    old_track: None,
                    flags: TrackFlags::NONE,
                },
                state: PendingState::Queued,
            },
        )
    }

    fn queued_delete(key: &str) -> (Vec<u8>, PendingWrite) {
        (
            key.as_bytes().to_vec(),
            PendingWrite {
                seq: 2,
                op: PendingOp::Delete { track: None },
                state: PendingState::Landed { track: Address::default() },
            },
        )
    }

    fn indexed(keys: &[&str]) -> ObjectListPage {
        ObjectListPage {
            objects: keys
                .iter()
                .map(|key| {
                    (
                        key.as_bytes().to_vec(),
                        ObjectListEntry {
                            size: StorageUnits::from_bytes(10),
                            etag: Hash([1u8; 32]),
                            block_time: Some(1),
                            slot: Default::default(),
                            data_tape: Address::default(),
                            tape_number: TapeNumber(1),
                            track_number: Default::default(),
                            track: Address::default(),
                            value_kind: 0,
                            content_type: ContentType::Unknown,
                        },
                    )
                })
                .collect(),
            common_prefixes: Vec::new(),
            next: None,
            is_truncated: false,
        }
    }

    fn keys(listing: &MergedListing) -> Vec<String> {
        listing.contents.iter().map(|row| row.key.clone()).collect()
    }

    // a key that only exists in the queue still lists, in sorted position
    #[test]
    fn queued_only() {
        let page = indexed(&["a.txt", "c.txt"]);
        let merged = merge_listing(&page, &[queued("b.txt", 4)], b"", None, 100);
        assert_eq!(keys(&merged), vec!["a.txt", "b.txt", "c.txt"]);
    }

    // a queued overwrite replaces the indexed row, matching how GET resolves
    #[test]
    fn queue_wins() {
        let page = indexed(&["dup.txt"]);
        let merged = merge_listing(&page, &[queued("dup.txt", 4096)], b"", None, 100);
        assert_eq!(keys(&merged), vec!["dup.txt"]);
        assert_eq!(merged.contents[0].size, 4096, "the queued size replaced the indexed one");
        assert_eq!(merged.contents[0].etag, Hash([9u8; 32]).to_string());
    }

    // a landed delete hides the index row it is about to remove
    #[test]
    fn delete_hides() {
        let page = indexed(&["a.txt", "gone.txt"]);
        let merged = merge_listing(&page, &[queued_delete("gone.txt")], b"", None, 100);
        assert_eq!(keys(&merged), vec!["a.txt"]);
    }

    // a put queued after a delete brings the key back at its new size
    #[test]
    fn put_after_delete() {
        let page = indexed(&["a.txt"]);
        let merged = merge_listing(&page, &[queued("a.txt", 4)], b"", None, 100);
        assert_eq!(keys(&merged), vec!["a.txt"]);
        assert_eq!(merged.contents[0].size, 4);
    }

    // a queued key under a folder folds into the prefix, it does not sit beside it
    #[test]
    fn queued_folds() {
        let page = indexed(&["top.txt"]);
        let merged = merge_listing(&page, &[queued("logs/2026/a.log", 4)], b"", Some(b"/"), 100);
        assert_eq!(keys(&merged), vec!["top.txt"]);
        assert_eq!(merged.common_prefixes, vec!["logs/".to_string()]);
    }

    // a folder already rolled up by the index is not duplicated
    #[test]
    fn duplicate_prefix() {
        let mut page = indexed(&[]);
        page.common_prefixes = vec![b"logs/".to_vec()];
        let merged = merge_listing(&page, &[queued("logs/b.log", 4)], b"", Some(b"/"), 100);
        assert_eq!(merged.common_prefixes, vec!["logs/".to_string()]);
    }

    // objects and folders share the key budget, and the cursor is the first row dropped
    #[test]
    fn shared_budget() {
        let page = indexed(&["a.txt", "b.txt"]);
        let merged = merge_listing(&page, &[queued("c.txt", 4), queued("d.txt", 4)], b"", None, 3);
        assert_eq!(keys(&merged), vec!["a.txt", "b.txt", "c.txt"]);
        assert!(merged.is_truncated);
        assert_eq!(merged.next.as_deref(), Some(b"d.txt".as_slice()));
    }

    // with nothing queued the page is passed through untouched
    #[test]
    fn empty_queue() {
        let mut page = indexed(&["a.txt"]);
        page.is_truncated = true;
        page.next = Some(b"z.txt".to_vec());
        let merged = merge_listing(&page, &[], b"", None, 100);
        assert_eq!(keys(&merged), vec!["a.txt"]);
        assert!(merged.is_truncated);
        assert_eq!(merged.next.as_deref(), Some(b"z.txt".as_slice()));
    }
}
