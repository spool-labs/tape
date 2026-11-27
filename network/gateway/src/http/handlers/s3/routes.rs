//! S3 request handlers and the Axum router for the S3 listener
//!
//! Hosts the per-route handlers (ListBuckets, ListObjectsV2, GetObject,
//! HeadObject, PutObject, multipart upload, DeleteObject).

use std::collections::HashSet;
use std::future::Future;
use std::io::{self, Cursor};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::{ConnectInfo, Extension, Path, RawQuery, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::from_fn_with_state;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use base64::{decode, encode};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::join;
use tokio::spawn;
use tokio::task::{spawn_blocking, JoinError, JoinHandle};

use tape_rpc::{Rpc, RpcError};
use tape_store_api::Store;
use tape_api::instruction::MAX_NAME_LEN;
use tape_api::program::tapedrive::tape_pda;
use tape_core::encoding::ErasureCode;
use tape_core::tape::TapeFlags;
use tape_core::track::types::{CompressedTrack, TrackFlags};
use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::Hash;
use tape_crypto::address::Address;
use tape_node::features::block::pending_tracks::PendingTracks;
use tape_privacy::encrypt::object::encrypt_object;
use tape_privacy::errors::PrivacyError;
use tape_privacy::object::errors::ObjectError;
use tape_privacy::object::header::{get_encrypted_size, is_well_formed, FIXED_HEADER_BYTES};
use tape_privacy::object::types::EncryptedLength;
use tape_protocol::Api;
use tape_protocol::api::{current_request_id, with_request_id, with_share_token, ApiError};
use tape_sdk::error::{TapedriveError, UploadError};
use tape_sdk::stream::manifest::{max_single_tape_stream_size, max_track_size};
use tape_sdk::track::write::content_etag_named;
use tape_store::TapeStore;
use tape_store::ops::{CredentialOps, ObjectListOps, ObjectListPage, TapeOps, object_has_left};
use tape_store::types::{CredentialScope, ObjectListEntry, PendingOp, PendingWrite, TapeInfo};

use crate::encryption_keys::TapeKeys;
use crate::http::handlers::object::{
    CachePolicy, ObjectResponseMetadata, range_header, read_object_response,
};
use crate::http::handlers::track::track_with_pending;
use crate::http::request_id::next_request_id;
use crate::http::state::AppState;
use crate::http::handlers::object::response::object_response_ranged;
use crate::http::handlers::s3::response::head_response_parts;
use crate::meter::{GatewayMeterDecision, MeterCaller};
use crate::staging::StagingStore;
use super::accounting;
use super::authz::{
    Auth, WriteOp, WritePermit, authorize_private_read, authorize_multipart_read, authorize_write,
    get_read_key,
};
use crate::http::handlers::share::{
    is_private_queued, node_share_token, tape_for_track, tape_info, with_tape_privacy,
};
use super::chunked::{is_digest_mismatch, object_reader, BodyFraming, DigestCheck};
use super::clock::now_unix;
use super::complete::{self, Answer, Registration};
use super::conditional::{Preconditions, ReadCondition, check_read, check_write};
use super::decrypted_listing::list_objects_decrypted;
use super::decrypted_read::prepare_decrypted_read;
use super::error::S3Error;
use super::multipart::{self, CompletedPartRef, MIN_PART_SIZE, PartLimits, ValidatedUpload};
use super::resolve::{parse_bucket, bucket_name};
use crate::http::handlers::resolve::{self, resolve_object, QueuedObject, Readable, ResolvedObject};
use super::response::{
    delete_response, head_response, not_modified_response, put_response, set_last_modified,
    upload_part_response,
};
use super::sigv4::{
    query_param, sigv4_auth, verify_signed_body, ChunkSigning, SigV4Verifier, SignedPayloadHash,
};
use super::stored_names::{
    StoredNames, check_twin, delete_held, get_current_etag, immutable_object, remove_twin,
};
use super::write::S3WriteContext;
use super::xml::{
    BucketEntry, DeleteErrorEntry, ListObjectsV1, ListObjectsV2, ObjectEntry, Owner, PartEntry,
    STORAGE_CLASS_STANDARD, UploadEntry, complete_multipart_upload_element, delete_result_body,
    initiate_multipart_upload_body, list_all_my_buckets_body, list_multipart_uploads_body, location_constraint_body,
    list_objects_v1_body, list_objects_v2_body, list_parts_body, parse_complete_multipart_upload,
    parse_delete_objects,
};

/// Build the S3-compatible Axum router over the shared AppState
///
/// Routes:
/// - `GET /` -> ListBuckets
/// - `GET /{bucket}` -> ListObjectsV2 (`?list-type=2`) or an S3 error
/// - `HEAD /{bucket}` -> HeadBucket
/// - `GET|HEAD /{bucket}/{key}` -> GetObject / HeadObject
/// - `PUT /{bucket}/{key}` -> PutObject (or UploadPart with `?uploadId=`)
/// - `POST /{bucket}` -> DeleteObjects (`?delete`)
/// - `POST /{bucket}/{key}` -> CreateMultipartUpload (`?uploads`) /
///   CompleteMultipartUpload (`?uploadId=`)
/// - `DELETE /{bucket}/{key}` -> DeleteObject (or AbortMultipartUpload with
///   `?uploadId=`)
///
/// The `verifier` SigV4 layer gates every route (anonymous GET/HEAD/LIST are
/// allowed; signed requests are verified; unsigned writes are rejected).
pub fn router<Db, Cluster, Blockchain>(
    state: AppState<Db, Cluster, Blockchain>,
    verifier: Arc<SigV4Verifier>,
) -> Router
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    Router::new()
        .route("/", get(list_buckets::<Db, Cluster, Blockchain>))
        .route(
            "/{bucket}",
            get(bucket_get::<Db, Cluster, Blockchain>)
                .head(head_bucket::<Db, Cluster, Blockchain>)
                .put(create_bucket::<Db, Cluster, Blockchain>)
                .delete(delete_bucket)
                .post(bucket_post::<Db, Cluster, Blockchain>),
        )
        .route(
            "/{bucket}/{*key}",
            get(get_object::<Db, Cluster, Blockchain>)
                .head(head_object::<Db, Cluster, Blockchain>)
                .put(put_object::<Db, Cluster, Blockchain>)
                .post(post_object::<Db, Cluster, Blockchain>)
                .delete(delete_object::<Db, Cluster, Blockchain>),
        )
        .with_state(state)
        .layer(from_fn_with_state(verifier, sigv4_auth))
}

/// Build the `NotImplemented` error for an operation that is scaffolded but not
/// yet wired up.
fn not_implemented(operation: &str) -> S3Error {
    S3Error::NotImplemented(format!("S3 {operation} is not implemented yet"))
}

/// Build the `NotImplemented` error for a *write* operation, distinguishing
/// whether delegate signing is even possible.
fn write_not_implemented(writes_enabled: bool, operation: &str) -> S3Error {
    if writes_enabled {
        S3Error::NotImplemented(format!("S3 {operation} is not implemented yet"))
    } else {
        S3Error::NotImplemented(format!(
            "S3 {operation} is unavailable: no delegate key configured (gateway.s3.delegate_key)"
        ))
    }
}

/// Returns whether the raw query string contains `key`, optionally requiring it
/// to equal `value`.
fn has_query_param(query: Option<&str>, key: &str, value: Option<&str>) -> bool {
    let Some(query) = query else {
        return false;
    };
    query.split('&').any(|pair| {
        let mut parts = pair.splitn(2, '=');
        let found_key = parts.next().unwrap_or("");
        let found_value = parts.next();
        found_key == key
            && match value {
                Some(expected) => found_value == Some(expected),
                None => true,
            }
    })
}

/// `GET /` -> ListBuckets
///
/// Authenticated and scoped to the caller: a `CredentialScope::Buckets(...)`
/// credential lists exactly its allow-listed bucket addresses.
async fn list_buckets<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Extension(auth): Extension<Auth>,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let access_key_id = match auth {
        Auth::Verified(principal) => principal.access_key_id,
        Auth::Anonymous => {
            return Err(S3Error::AccessDenied(
                "ListBuckets requires authentication".to_string(),
            ));
        }
    };

    // The caller's credential (its owner authority + scope) drives the listing. 
    let resolved = match state.context.store.get_credential(&access_key_id) {
        Ok(Some(credential)) if credential.is_usable(now_unix()) => {
            Some((credential.principal, credential.scope))
        }
        Ok(Some(_)) => {
            return Err(S3Error::AccessDenied("credential is not usable".to_string()));
        }
        Ok(None) => None,
        Err(error) => {
            tracing::warn!(%error, "s3 ListBuckets: credential store unavailable");
            return Err(S3Error::Internal("credential store unavailable".to_string()));
        }
    };

    let owner = Owner {
        id: access_key_id.clone(),
        display_name: access_key_id,
    };

    let buckets: Vec<BucketEntry> = match resolved {
        Some((_, CredentialScope::Buckets(addresses))) => addresses
            .into_iter()
            .map(|address| BucketEntry {
                name: bucket_name(address),
                creation_date: 0,
            })
            .collect(),
        Some((principal, CredentialScope::AnyOwned)) => {
            let (tape, _) = tape_pda(principal);
            // A tape's row outlives its expiry, and an expired tape is no bucket.
            let current_epoch = state.context.state().epoch();
            let reserved = state
                .context
                .store
                .get_tape(tape)
                .map_err(|error| {
                    tracing::warn!(%error, "s3 ListBuckets: tape store unavailable");
                    S3Error::Internal("tape store unavailable".to_string())
                })?
                .is_some_and(|info| info.end_epoch > current_epoch);
            if reserved {
                vec![BucketEntry {
                    name: bucket_name(tape),
                    creation_date: 0,
                }]
            } else {
                Vec::new()
            }
        }
        None => Vec::new(),
    };

    Ok(xml_ok_response(list_all_my_buckets_body(&owner, &buckets)))
}

/// `GET /{bucket}` -> ListObjectsV2 (`?list-type=2`), ListMultipartUploads
/// (`?uploads`), a recognized subresource (`NotImplemented`), or ListObjects V1
async fn bucket_get<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Extension(auth): Extension<Auth>,
    Path(bucket): Path<String>,
    RawQuery(query): RawQuery,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let query = query.as_deref();
    if has_query_param(query, "list-type", Some("2")) {
        authorize_list(&state, &auth, &bucket)?;
        list_objects_v2(&state, &auth, bucket, query)
    } else if has_query_param(query, "uploads", None) {
        list_multipart_uploads(&state, &auth, bucket)
    } else if has_query_param(query, "location", None) {
        parse_bucket(&bucket)?;
        Ok(xml_ok_response(location_constraint_body()))
    } else if BUCKET_SUBRESOURCES
        .iter()
        .any(|subresource| has_query_param(query, subresource, None))
    {
        // ?acl, ?versioning, ?tagging, … are real subresources, not listings.
        Err(not_implemented("bucket subresource"))
    } else {
        // Plain `GET /{bucket}` (prefix/marker/delimiter/max-keys) -> ListObjects V1.
        authorize_list(&state, &auth, &bucket)?;
        list_objects_v1(&state, &auth, bucket, query)
    }
}

/// A private bucket lists its objects only to a caller who can read them
fn authorize_list<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    bucket_label: &str,
) -> Result<(), S3Error> {
    let bucket = parse_bucket(bucket_label)?;
    let in_store = state
        .context
        .store
        .get_tape(bucket)
        .map_err(|error| S3Error::Internal(format!("get tape: {error}")))?;
    let info = state.context.pending.apply_to_tape(bucket, in_store);

    match is_private_bucket(info.as_ref()) {
        true => authorize_private_read(state, auth, bucket),
        false => Ok(()),
    }
}

/// Whether a bucket's objects land private. A tape this gateway hasn't seen counts as private
fn is_private_bucket(info: Option<&TapeInfo>) -> bool {
    info.is_none_or(|info| TapeFlags::is_private(info.flags))
}

/// Bucket subresource query flags that are recognized but unimplemented; a
/// `GET /{bucket}?<flag>` for any of these is `NotImplemented` rather than a
/// (legacy V1) object listing.
const BUCKET_SUBRESOURCES: &[&str] = &[
    "acl",
    "versioning",
    "versions",
    "tagging",
    "cors",
    "policy",
    "lifecycle",
    "logging",
    "notification",
    "replication",
    "encryption",
    "website",
    "accelerate",
    "requestPayment",
    "analytics",
    "inventory",
    "metrics",
    "object-lock",
    "publicAccessBlock",
    "ownershipControls",
    "intelligent-tiering",
];

/// `GET /{bucket}?uploads` -> ListMultipartUploads
///
/// Lists the bucket's in-flight multipart uploads (key, upload id, initiation
/// time) in a single untruncated page.
fn list_multipart_uploads<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    bucket_label: String,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    require_write_ctx(state, "ListMultipartUploads")?;
    let bucket = parse_bucket(&bucket_label)?;
    let principal = authorize_multipart_read(state, auth, bucket)?;
    let store = state.context.store.as_ref();

    let mut uploads: Vec<UploadEntry> = Vec::new();
    for upload in multipart::list_uploads(store, bucket, principal)? {
        uploads.push(UploadEntry {
            key: upload.key,
            upload_id: upload.upload_id,
            initiated: upload.initiated,
        });
    }

    Ok(xml_ok_response(list_multipart_uploads_body(&bucket_label, &uploads)))
}

/// S3 caps `max-keys` at 1000; requests above this are clamped
const MAX_KEYS_LIMIT: u32 = 1000;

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

/// First position of `needle` in `haystack`.
pub fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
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

/// List one page of a bucket for a caller
///
/// A caller this gateway decrypts the tape's private objects for gets plain
/// names. Every other caller gets stored names, as on a gateway that holds no
/// encryption key for the tape.
fn list_page<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    bucket: Address,
    prefix: &str,
    delimiter: Option<&str>,
    start: Option<&[u8]>,
    max_keys: usize,
) -> Result<MergedListing, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let Some(read_key) = get_read_key(state, auth, bucket) else {
        let prefix = prefix.as_bytes();
        let delimiter = delimiter.map(str::as_bytes);
        return list_objects_merged(state, bucket, prefix, delimiter, start, max_keys);
    };

    list_objects_decrypted(state, read_key, bucket, prefix, delimiter, start, max_keys)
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

fn list_objects_v2<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    bucket_label: String,
    query: Option<&str>,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let bucket = parse_bucket(&bucket_label)?;

    let prefix = query_value(query, "prefix").unwrap_or_default();
    let delimiter = query_value(query, "delimiter").filter(|delimiter| !delimiter.is_empty());
    let start_after = query_value(query, "start-after").filter(|start| !start.is_empty());
    let continuation_token =
        query_value(query, "continuation-token").filter(|token| !token.is_empty());
    let max_keys = query_value(query, "max-keys")
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(MAX_KEYS_LIMIT)
        .clamp(1, MAX_KEYS_LIMIT);

    // A continuation token (the opaque base64 of a prior page's raw-name cursor)
    // takes precedence over `start-after`, matching S3.
    let start: Option<Vec<u8>> = match &continuation_token {
        Some(token) => Some(decode_continuation_token(token)?),
        None => start_after.as_ref().map(|start| start.as_bytes().to_vec()),
    };

    let page = list_page(
        state,
        auth,
        bucket,
        &prefix,
        delimiter.as_deref(),
        start.as_deref(),
        max_keys as usize,
    )?;

    let contents = page.contents;
    let common_prefixes = page.common_prefixes;

    let key_count = (contents.len() + common_prefixes.len()) as u32;
    let next_continuation_token = page
        .next
        .as_deref()
        .map(encode_continuation_token)
        .filter(|_| page.is_truncated);

    let result = ListObjectsV2 {
        name: bucket_label,
        prefix,
        delimiter,
        max_keys,
        key_count,
        is_truncated: page.is_truncated,
        continuation_token,
        next_continuation_token,
        start_after,
        contents,
        common_prefixes,
    };

    Ok(xml_ok_response(list_objects_v2_body(&result)))
}

/// `GET /{bucket}` (no `list-type=2`) -> ListObjects **V1** (legacy)
///
/// The same object-list query as V2, but paginated by a raw `marker` cursor (the
/// key to resume after) and rendered in the V1 `<Marker>`/`<NextMarker>` shape.
fn list_objects_v1<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    bucket_label: String,
    query: Option<&str>,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let bucket = parse_bucket(&bucket_label)?;

    let prefix = query_value(query, "prefix").unwrap_or_default();
    let delimiter = query_value(query, "delimiter").filter(|delimiter| !delimiter.is_empty());
    let marker = query_value(query, "marker").filter(|marker| !marker.is_empty());
    let max_keys = query_value(query, "max-keys")
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(MAX_KEYS_LIMIT)
        .clamp(1, MAX_KEYS_LIMIT);

    // V1's `marker` is the raw key to resume after (no opaque token).
    let start: Option<Vec<u8>> = marker.as_ref().map(|marker| marker.as_bytes().to_vec());

    let page = list_page(
        state,
        auth,
        bucket,
        &prefix,
        delimiter.as_deref(),
        start.as_deref(),
        max_keys as usize,
    )?;

    let contents = page.contents;
    let common_prefixes = page.common_prefixes;

    // NextMarker (when truncated) is the resume cursor, reported as a plain key.
    let next_marker = page
        .next
        .as_deref()
        .filter(|_| page.is_truncated)
        .map(|next| String::from_utf8_lossy(next).into_owned());

    let result = ListObjectsV1 {
        name: bucket_label,
        prefix,
        marker: marker.unwrap_or_default(),
        next_marker,
        max_keys,
        delimiter,
        is_truncated: page.is_truncated,
        contents,
        common_prefixes,
    };

    Ok(xml_ok_response(list_objects_v1_body(&result)))
}

/// Look up a raw query parameter by exact name, returning its percent-decoded
/// value. Matches the first occurrence; a bare flag (`?key`) yields `""`.
fn query_value(query: Option<&str>, key: &str) -> Option<String> {
    query_param(query?, key)
}

/// Encode a store raw-name cursor as the opaque base64 `continuation-token` S3
/// clients echo back to resume a listing.
fn encode_continuation_token(cursor: &[u8]) -> String {
    encode(cursor)
}

/// Decode an S3 `continuation-token` back into the store raw-name cursor. A
/// token that is not valid base64 is rejected as a bad request.
fn decode_continuation_token(token: &str) -> Result<Vec<u8>, S3Error> {
    decode(token).map_err(|_| S3Error::InvalidRequest("invalid continuation-token".into()))
}

/// Build a `200 OK` S3 XML response from a rendered body
fn xml_ok_response(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        body,
    )
        .into_response()
}

/// `HEAD /{bucket}` -> HeadBucket
async fn head_bucket<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(bucket): Path<String>,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    // HeadBucket has no body, so any resolution failure is reported as 404.
    let tape = parse_bucket(&bucket)?;
    match bucket_exists(&state, tape).await {
        true => Ok(StatusCode::OK.into_response()),
        false => Err(S3Error::NoSuchBucket),
    }
}

/// A bucket is a tape; it exists iff its tape account resolves on-chain.
async fn bucket_exists<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: Address,
) -> bool
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    state.context.rpc.get_tape_by_address(&tape).await.is_ok()
}

/// `PUT /{bucket}` -> CreateBucket; a reserved tape answers BucketAlreadyOwnedByYou, which clients take as success
async fn create_bucket<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(bucket): Path<String>,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let tape = parse_bucket(&bucket)
        .map_err(|_| S3Error::InvalidBucketName(format!("{bucket} is not a tape address")))?;
    if bucket_exists(&state, tape).await {
        return Err(S3Error::BucketAlreadyOwnedByYou);
    }
    Err(S3Error::InvalidBucketName(format!(
        "no tape at {bucket}; a bucket is a tape, reserved on chain"
    )))
}

/// `DELETE /{bucket}` -> DeleteBucket. The program lets only a tape's owner
/// close it, and the gateway writes with a delegate key.
async fn delete_bucket(Path(bucket): Path<String>) -> Result<Response, S3Error> {
    parse_bucket(&bucket)?;
    Err(S3Error::NotImplemented(
        "DeleteBucket: a bucket is a tape, and only its owner can close it, with `tape close`"
            .to_string(),
    ))
}

/// Resolve an S3 `(bucket, key)` to what a read serves, shared by GET and HEAD, with the track record behind it
pub fn resolve_readable<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    bucket: Address,
    key: &str,
) -> Result<(Readable, Option<CompressedTrack>), S3Error> {
    if state.blacklists.is_unlisted(bucket) {
        return Err(S3Error::Removed);
    }
    let readable = resolve::resolve_readable_with_pending(
        state.context.store.as_ref(),
        state.staging.as_ref(),
        state.context.pending.as_ref(),
        bucket,
        key.as_bytes(),
    )
    .map_err(|error| S3Error::Internal(format!("object index lookup: {error}")))?
    .ok_or(S3Error::NoSuchKey)?;

    match readable {
        Readable::Queued(object) => Ok((Readable::Queued(object), None)),
        Readable::Track(resolved) => {
            let track = readable_track(state, &resolved)?;
            Ok((Readable::Track(resolved), Some(track)))
        }
    }
}

/// The certified track behind a resolved object, or NoSuchKey while it cannot be served
fn readable_track<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    resolved: &ResolvedObject,
) -> Result<CompressedTrack, S3Error> {
    let track = track_with_pending(state, resolved.track_address)
        .map_err(S3Error::from)?
        .ok_or(S3Error::NoSuchKey)?;
    // Checked here so HEAD and conditional reads, which never decode, answer gone too.
    if state.blacklists.denies(resolved.track_address, track.tape) {
        return Err(S3Error::Removed);
    }
    if !track.is_certified() {
        return Err(S3Error::NoSuchKey);
    }
    Ok(track)
}

/// The queued bytes for a key, when the entry carries the object whole
fn queued_bytes<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    bucket: Address,
    key: &str,
) -> Result<Option<Vec<u8>>, S3Error> {
    state
        .staging
        .bytes(bucket, key.as_bytes())
        .map_err(|error| S3Error::Internal(error.to_string()))
}

/// `GET /{bucket}/{key}` -> GetObject
///
/// Resolves the key through the object-list index, applies the shared meter
/// (request rate + byte budget, layered per caller IP and per access key;
/// `RateLimited` -> `SlowDown` XML), then hands the resolved track to the
/// existing decode/manifest read path. The response carries Content-Type,
/// Content-Length, a quoted ETag, Cache-Control, and `Last-Modified` (from the
/// index entry's `block_time`).
///
/// On a tape whose encryption key this gateway holds, a caller that passes
/// the private-read check reads a private object by its plain key, and the
/// stored bytes are decrypted on the way out.
async fn get_object<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Extension(auth): Extension<Auth>,
    ConnectInfo(remote): ConnectInfo<SocketAddr>,
    Path((bucket, key)): Path<(String, String)>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    // `GET /{bucket}/{key}?uploadId=..` is ListParts, not an object read.
    if has_query_param(query.as_deref(), "uploadId", None) {
        return list_parts(&state, &auth, bucket, key, query.as_deref());
    }
    let range = range_header(&headers).map(str::to_string);
    let preconditions = Preconditions::from_headers(&headers);
    let caller = meter_caller(&state, &headers, remote, &auth);
    get_object_impl(state, &auth, caller, bucket, key, range, &preconditions).await
}

async fn get_object_impl<Db, Cluster, Blockchain>(
    state: AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    caller: MeterCaller,
    bucket: String,
    key: String,
    range: Option<String>,
    preconditions: &Preconditions,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    check_request_rate(&state, &caller)?;

    let tape = parse_bucket(&bucket)?;
    let wanted = range.as_deref();
    let decrypted =
        prepare_decrypted_read(&state, auth, &caller, tape, &key, wanted, preconditions).await?;
    if let Some(read) = decrypted {
        return read.into_response(&state, &caller).await;
    }

    let (readable, track) = resolve_readable(&state, tape, &key)?;
    authorize_read(&state, auth, tape, &readable, track.as_ref())?;
    if let Some(answer) = conditional_read_answer(preconditions, &readable)? {
        return Ok(answer);
    }
    let resolved = match readable {
        Readable::Queued(object) => {
            let bytes = queued_bytes(&state, tape, &key)?.ok_or(S3Error::NoSuchKey)?;
            return queued_response(bytes, &object, range.as_deref());
        }
        Readable::Track(resolved) => resolved,
    };
    let track = track.ok_or(S3Error::NoSuchKey)?;
    // The S3 content type comes from the object-list index; objects carry no
    // separate filename, so no Content-Disposition is set.
    let metadata = ObjectResponseMetadata {
        content_type: resolved.content_type,
        filename: None,
        cache: CachePolicy::Immutable,
    };
    let block_time = resolved.block_time;

    let token = if track.is_private() {
        node_share_token(&state, &track, &tape_for_track(&state, &track)?)
    } else {
        None
    };

    // `Range` is honored for every object: single-track objects slice the
    // decoded bytes, multi-track streams decode only the chunks the range
    // touches; see docs/s3-gateway-status.md (Range).
    let mut response = with_share_token(
        token,
        read_object_response(
            state,
            resolved.track_address,
            track,
            metadata,
            StatusCode::OK,
            &caller,
            range,
            |retry_after| S3Error::slow_down(retry_after).into_response(),
        ),
    )
    .await
    .map_err(S3Error::from)?;

    set_last_modified(response.headers_mut(), block_time);
    Ok(response)
}

/// `HEAD /{bucket}/{key}` -> HeadObject
///
/// Returns the same headers as GetObject (Content-Type, Content-Length, quoted
/// ETag, Cache-Control, Last-Modified) with no body, including the ranged
/// headers for a `Range` request. Metadata comes straight from the object-list
/// index entry, so HEAD never decodes the object body. A private object read
/// by its plain key takes its size and content type from the first of its
/// encrypted bytes, which HEAD fetches.
async fn head_object<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Extension(auth): Extension<Auth>,
    ConnectInfo(remote): ConnectInfo<SocketAddr>,
    Path((bucket, key)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let caller = meter_caller(&state, &headers, remote, &auth);
    let preconditions = Preconditions::from_headers(&headers);
    let range = range_header(&headers);
    head_object_impl(&state, &auth, &caller, &bucket, &key, range, &preconditions).await
}

async fn head_object_impl<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    caller: &MeterCaller,
    bucket: &str,
    key: &str,
    range: Option<&str>,
    preconditions: &Preconditions,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    check_request_rate(state, caller)?;

    let tape = parse_bucket(bucket)?;
    let decrypted =
        prepare_decrypted_read(state, auth, caller, tape, key, range, preconditions).await?;
    if let Some(read) = decrypted {
        return Ok(read.into_head());
    }

    let (readable, track) = resolve_readable(state, tape, key)?;
    authorize_read(state, auth, tape, &readable, track.as_ref())?;
    if let Some(answer) = conditional_read_answer(preconditions, &readable)? {
        return Ok(answer);
    }
    match readable {
        Readable::Queued(object) => head_response_parts(
            object.size,
            object.etag,
            object.content_type,
            Some(object.block_time),
            range,
        ),
        Readable::Track(resolved) => head_response(&resolved, range),
    }
}

/// Refuse a private read before anything answers, a 304 included, since a 304 sends the ETag
///
/// Runs ahead of the slice cache, whose entries are shared across callers. A queued object
/// has no track yet and lands with its tape's flags and its own.
fn authorize_read<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    bucket: Address,
    readable: &Readable,
    track: Option<&CompressedTrack>,
) -> Result<(), S3Error> {
    let is_private = match readable {
        Readable::Queued(object) => {
            is_private_queued(tape_info(state, bucket)?.as_ref(), object.flags)
        }
        Readable::Track(_) => track.is_some_and(CompressedTrack::is_private),
    };
    match is_private {
        true => authorize_private_read(state, auth, bucket),
        false => Ok(()),
    }
}

/// The answer a read's conditional headers force, when they force one.
pub fn conditional_read_answer(
    preconditions: &Preconditions,
    readable: &Readable,
) -> Result<Option<Response>, S3Error> {
    match check_read(preconditions, readable.etag(), readable.last_modified()) {
        ReadCondition::Serve => Ok(None),
        ReadCondition::NotModified => {
            not_modified_response(readable.etag(), readable.last_modified()).map(Some)
        }
        ReadCondition::Failed => Err(S3Error::PreconditionFailed),
    }
}

/// Serve a queued object straight from its stored bytes.
fn queued_response(
    bytes: Vec<u8>,
    object: &QueuedObject,
    range: Option<&str>,
) -> Result<Response, S3Error> {
    let metadata = ObjectResponseMetadata {
        content_type: object.content_type,
        filename: None,
        cache: CachePolicy::Immutable,
    };
    let mut response =
        object_response_ranged(bytes, &metadata, object.etag, range, StatusCode::OK)
            .map_err(S3Error::from)?;
    set_last_modified(response.headers_mut(), Some(object.block_time));
    Ok(response)
}

/// The metering identity for an S3 read: the resolved caller IP, plus the
/// access key and its grade when the request was signed. Reading the grade
/// from the store on each request keeps reassignment live without a restart.
fn meter_caller<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    headers: &HeaderMap,
    remote: SocketAddr,
    auth: &Auth,
) -> MeterCaller {
    let access_key = auth.access_key().map(str::to_string);
    let grade = access_key.as_deref().and_then(|access_key| {
        CredentialOps::get_credential(state.context.store.as_ref(), access_key)
            .ok()
            .flatten()
            .and_then(|credential| credential.grade)
    });
    let metering = &state.context.config.gateway.metering;
    MeterCaller::resolve(
        remote.ip(),
        headers,
        &metering.trusted_proxies,
        metering.anonymous_grade.clone(),
        access_key,
        grade,
    )
}

/// Apply the shared request-rate meter (per caller IP, then per access key),
/// mapping a `RateLimited` decision to an S3 `SlowDown` error (the meter's
/// `429` rendered as S3 XML).
fn check_request_rate<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    caller: &MeterCaller,
) -> Result<(), S3Error> {
    match state.meter.check_object_request(caller) {
        GatewayMeterDecision::Allowed => {
            // feed the atlas display: s3 object reads are user fetches
            state.context.atlas.push_ip(caller.ip, false);
            Ok(())
        }
        GatewayMeterDecision::RateLimited { retry_after } => Err(S3Error::slow_down(retry_after)),
    }
}

/// `PUT /{bucket}/{key}` -> PutObject, or UploadPart when `?uploadId=` is set
///
/// PutObject queues an object that fits one track for the drain and streams a larger one onto segment tracks; UploadPart streams the part into the store
async fn put_object<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Extension(auth): Extension<Auth>,
    Extension(signed_payload): Extension<SignedPayloadHash>,
    Extension(chunk_signing): Extension<ChunkSigning>,
    Path((bucket, key)): Path<(String, String)>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    if has_query_param(query.as_deref(), "uploadId", None) {
        return upload_part(
            &state,
            &auth,
            &signed_payload,
            chunk_signing,
            bucket,
            key,
            query.as_deref(),
            &headers,
            body,
        )
        .await;
    }

    put_object_impl(
        state,
        &auth,
        &signed_payload,
        chunk_signing,
        bucket,
        key,
        &headers,
        body,
    )
    .await
}

async fn put_object_impl<Db, Cluster, Blockchain>(
    state: AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    signed_payload: &SignedPayloadHash,
    chunk_signing: ChunkSigning,
    bucket: String,
    key: String,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    // Writes require a configured delegate keypair; without one the gateway holds
    // no key any tape can authorize.
    let Some(write_ctx) = state.write_ctx.clone() else {
        return Err(write_not_implemented(false, "PutObject"));
    };

    let tape = parse_bucket(&bucket)?;

    // The object key is the on-chain track name. Enforce the program's name bounds
    // (1..=MAX_NAME_LEN bytes) up front for a precise client error.
    validate_object_key(&key)?;

    // A copy sends no body, so it would be stored as an empty object.
    if is_copy(headers) {
        return Err(refused_copy());
    }

    let content_type = content_type_from_headers(headers);
    let marked = track_flags_from_headers(headers)?;
    let flags = with_tape_privacy(tape_info(&state, tape)?.as_ref(), marked);
    let read_key = state.encryption_keys.read_key(tape);
    let names = StoredNames::try_new(read_key, &key, flags)?;

    // A private upload to a tape whose encryption key this gateway holds arrives plain and is encrypted here.
    if let Some(keys) = get_encryption_keys(&state, tape, flags) {
        let etag = put_encrypted_object(
            &state,
            &write_ctx,
            auth,
            signed_payload,
            chunk_signing,
            tape,
            &key,
            content_type,
            flags,
            keys,
            &names,
            headers,
            body,
        )
        .await?;
        return put_response(etag);
    }

    let preconditions = Preconditions::from_headers(headers);
    let profile = state.context.params().profile;
    let max_object_bytes = max_object_size(state.context.config.gateway.s3.max_object_bytes, profile);
    let max_buffered_bytes = state.context.config.gateway.s3.max_buffered_bytes;
    let threshold = stream_threshold(max_buffered_bytes, profile);

    // An object that fits one track is queued and acknowledged; a larger one streams onto segment tracks.
    let etag = match declared_object_size(signed_payload, headers)? {
        Some(size) if size > threshold => {
            if size > max_object_bytes {
                return Err(S3Error::EntityTooLarge(format!(
                    "object size {size} exceeds the maximum of {max_object_bytes} bytes"
                )));
            }
            // Hoisted above the grant so nothing fallible sits between a
            // permit and its commit or refund.
            let framing = body_framing(signed_payload, chunk_signing)?;
            let expected = signed_digest(signed_payload)?;
            let permit = authorize_write(&state, auth, tape, &key, WriteOp::Put, size).await?;
            let (reader, producer) = object_reader(body, framing);
            let mut reader = DigestCheck::new(reader, expected);
            let head = match read_private_head(flags, size, &mut reader).await {
                Ok(head) => head,
                Err(error) => {
                    permit.refund(&state);
                    stop_producer(producer).await;
                    return Err(error);
                }
            };
            let reader = Cursor::new(head).chain(reader);
            stream_object(
                &state,
                &write_ctx,
                permit,
                tape,
                &names,
                content_type,
                flags,
                size,
                &preconditions,
                reader,
                Some(producer),
                false,
            )
            .await?
        }
        _ => {
            let data =
                buffer_put_body(body, signed_payload, chunk_signing, max_buffered_bytes).await?;
            let size = data.len() as u64;
            check_private_body(flags, &data, size)?;
            if size > threshold {
                // A body with no declared size can still outgrow one track.
                let permit = authorize_write(&state, auth, tape, &key, WriteOp::Put, size).await?;
                stream_object(
                    &state,
                    &write_ctx,
                    permit,
                    tape,
                    &names,
                    content_type,
                    flags,
                    size,
                    &preconditions,
                    data.as_ref(),
                    None,
                    false,
                )
                .await?
            } else {
                check_queue_budget(&state, size)?;
                let permit = authorize_write(&state, auth, tape, &key, WriteOp::Put, size).await?;
                enqueue_put(&state, permit, tape, &names, content_type, flags, data, &preconditions)
                    .await?
            }
        }
    };

    put_response(etag)
}

/// Handle the PutObject of a private upload when this gateway holds the tape's encryption key
///
/// The body arrives plain under a plain key. One that fits a track once
/// encrypted is held whole and encrypted from its content, so the same upload
/// stores the same bytes and gets the same ETag. A larger one is encrypted as
/// it streams, under a random number, since its body can be read once.
async fn put_encrypted_object<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    write_ctx: &S3WriteContext,
    auth: &Auth,
    signed_payload: &SignedPayloadHash,
    chunk_signing: ChunkSigning,
    tape: Address,
    key: &str,
    content_type: ContentType,
    flags: u64,
    keys: &TapeKeys,
    names: &StoredNames,
    headers: &HeaderMap,
    body: Body,
) -> Result<Hash, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let preconditions = Preconditions::from_headers(headers);
    let profile = state.context.params().profile;
    let max_object_bytes = max_object_size(state.context.config.gateway.s3.max_object_bytes, profile);
    let max_buffered_bytes = state.context.config.gateway.s3.max_buffered_bytes;
    let threshold = stream_threshold(max_buffered_bytes, profile);

    // The encrypted size decides, since the encrypted bytes are what a track holds.
    // A body that declares no size is held whole.
    let size = declared_object_size(signed_payload, headers)?.unwrap_or(0);
    let stored_size = get_encrypted_upload_size(size)?;
    if stored_size <= threshold {
        let data =
            buffer_put_body(body, signed_payload, chunk_signing, max_buffered_bytes).await?;
        return put_encrypted_body(
            state,
            write_ctx,
            auth,
            tape,
            key,
            content_type,
            flags,
            keys,
            names,
            &preconditions,
            threshold,
            data,
        )
        .await;
    }
    if stored_size > max_object_bytes {
        return Err(S3Error::EntityTooLarge(format!(
            "object size {stored_size} once encrypted exceeds the maximum of {max_object_bytes} bytes"
        )));
    }

    // Hoisted above the grant so nothing fallible sits between a permit and
    // its commit or refund.
    let framing = body_framing(signed_payload, chunk_signing)?;
    let expected = signed_digest(signed_payload)?;
    let permit = authorize_write(state, auth, tape, key, WriteOp::Put, stored_size).await?;
    let (reader, producer) = object_reader(body, framing);
    let reader = DigestCheck::new(reader, expected);
    let write = write_ctx.write_encrypted_stream(
        state.context.as_ref(),
        tape,
        &keys.encryption_key,
        key.as_bytes(),
        content_type,
        StorageUnits::from_bytes(size),
        reader,
        flags,
    );
    land_stream(
        state,
        permit,
        tape,
        names,
        ContentType::Unknown,
        flags,
        stored_size,
        &preconditions,
        write,
        Some(producer),
        false,
    )
    .await
}

/// Encrypt a private body held whole, then queue it, or stream the encrypted bytes when they outgrow one track
async fn put_encrypted_body<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    write_ctx: &S3WriteContext,
    auth: &Auth,
    tape: Address,
    key: &str,
    content_type: ContentType,
    flags: u64,
    keys: &TapeKeys,
    names: &StoredNames,
    preconditions: &Preconditions,
    threshold: u64,
    data: Bytes,
) -> Result<Hash, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let stored_size = get_encrypted_upload_size(data.len() as u64)?;
    let is_queued = stored_size <= threshold;
    if is_queued {
        check_queue_budget(state, stored_size)?;
    }

    let permit = authorize_write(state, auth, tape, key, WriteOp::Put, stored_size).await?;
    let read_key = keys.read_key.clone();
    let name = key.as_bytes().to_vec();
    let encrypt = move || encrypt_object(&read_key, &name, content_type, data);
    let encrypted = match spawn_blocking(encrypt).await {
        Ok(Ok(encrypted)) => encrypted,
        Ok(Err(error)) => {
            permit.refund(state);
            return Err(s3_write_error(error.into()));
        }
        Err(join) => {
            permit.refund(state);
            return Err(S3Error::Internal(format!("encrypt task failed: {join}")));
        }
    };

    // The content type is encrypted inside the object, so the stored object carries none.
    let stored_type = ContentType::Unknown;
    if is_queued {
        let data = Bytes::from(encrypted.data);
        return enqueue_put(state, permit, tape, names, stored_type, flags, data, preconditions)
            .await;
    }

    // A body with no declared size can still outgrow one track once encrypted.
    stream_object(
        state,
        write_ctx,
        permit,
        tape,
        names,
        stored_type,
        flags,
        stored_size,
        preconditions,
        encrypted.data.as_slice(),
        None,
        false,
    )
    .await
}

/// Get the size a plain upload of `size` bytes takes on its tape once encrypted
fn get_encrypted_upload_size(size: u64) -> Result<u64, S3Error> {
    match get_encrypted_size(StorageUnits::from_bytes(size)) {
        Ok(stored) => Ok(stored.to_bytes()),
        Err(PrivacyError::Object(ObjectError::PayloadTooLarge)) => Err(S3Error::EntityTooLarge(
            format!("object size {size} is too large to encrypt"),
        )),
        Err(error) => Err(s3_write_error(error.into())),
    }
}

/// The largest object this gateway writes: the configured ceiling, held to
/// the per-stream limit of the network's code
pub fn max_object_size(configured: usize, profile: ErasureCode) -> u64 {
    (configured as u64).min(max_single_tape_stream_size(profile))
}

/// Disk the store has left for staged multipart parts, or `None` when it cannot tell
fn staging_room<Db, Cluster, Blockchain>(state: &AppState<Db, Cluster, Blockchain>) -> Option<u64>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let volumes = state.context.store.inner().inner().disk_volumes().ok()?;
    multipart::staging_room(&volumes, state.context.config.store.min_free_bytes)
}

/// Objects past this size stream onto segment tracks at the request
///
/// The drain writes anything over one track as a stream, and a stream's ETag
/// is its manifest's. Only an object that fits one track can be queued and
/// answered up front with the single-track ETag the index will record.
fn stream_threshold(max_buffered_bytes: usize, profile: ErasureCode) -> u64 {
    (max_buffered_bytes as u64).min(max_track_size(profile) as u64)
}

/// Stream an object onto segment tracks under the bucket lock and record the landed put
///
/// The bytes go out as the reader gives them, under `names.name`. `producer`
/// is the request-body task feeding `reader`, when there is one. The object's
/// tracks get `flags` added to the tape's flags.
async fn stream_object<Db, Cluster, Blockchain, Reader>(
    state: &AppState<Db, Cluster, Blockchain>,
    write_ctx: &S3WriteContext,
    permit: WritePermit,
    tape: Address,
    names: &StoredNames,
    content_type: ContentType,
    flags: u64,
    size: u64,
    preconditions: &Preconditions,
    reader: Reader,
    producer: Option<JoinHandle<io::Result<()>>>,
    resume: bool,
) -> Result<Hash, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
    Reader: AsyncRead + Unpin,
{
    let write = write_ctx.write_object_stream(
        state.context.as_ref(),
        tape,
        names.name.as_bytes(),
        content_type,
        StorageUnits::from_bytes(size),
        reader,
        resume,
        flags,
    );
    land_stream(
        state,
        permit,
        tape,
        names,
        content_type,
        flags,
        size,
        preconditions,
        write,
        producer,
        resume,
    )
    .await
}

/// Run one stream write under the bucket lock and record the put it lands
///
/// `write` gives the ETag and the manifest track of an object stored under
/// `names.name` at `size` bytes. It runs once the lock is held and the write
/// is weighed against what the S3 key holds. `producer` is the request-body
/// task feeding it, when there is one. A failed producer is the root cause of
/// a failed write.
async fn land_stream<Db, Cluster, Blockchain, Write>(
    state: &AppState<Db, Cluster, Blockchain>,
    permit: WritePermit,
    tape: Address,
    names: &StoredNames,
    content_type: ContentType,
    flags: u64,
    size: u64,
    preconditions: &Preconditions,
    write: Write,
    producer: Option<JoinHandle<io::Result<()>>>,
    is_resumed: bool,
) -> Result<Hash, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
    Write: Future<Output = Result<(Hash, Address), TapedriveError>>,
{
    let store = state.context.store.as_ref();
    let staging = state.staging.as_ref();
    let pending = state.context.pending.as_ref();

    // The bucket lock spans the chain write so the key cannot change under the condition.
    let _guard = staging.lock_tape(tape).await;
    if let Err(error) = check_put(store, staging, pending, preconditions, tape, names) {
        permit.refund(state);
        if let Some(producer) = producer {
            stop_producer(producer).await;
        }
        return Err(error);
    }

    let (written, produced) = match producer {
        Some(producer) => {
            let (written, produced) = join!(write, producer);
            (written, Some(produced))
        }
        None => (write.await, None),
    };
    let (etag, manifest) = match written {
        Ok(written) => {
            permit.commit(state, size);
            written
        }
        Err(error) => {
            permit.refund(state);
            let body_error = produced.and_then(body_producer_error);
            return Err(body_error.unwrap_or_else(|| s3_write_error(error)));
        }
    };
    let name = names.name.as_bytes();
    // a resumed upload can share chunks with the file it replaces, so that file stays for a sweep
    let replaced = match is_resumed {
        true => None,
        false => find_replaced(store, staging, tape, name, manifest)?,
    };
    staging
        .enqueue_landed_put(tape, name, size, content_type, etag, now_unix(), manifest, flags, replaced)
        .await
        .map_err(|error| S3Error::Internal(error.to_string()))?;
    remove_twin(store, staging, pending, tape, names).await?;
    Ok(etag)
}

/// Find the track a stored name held before a streamed upload landed on it as `landed`
///
/// The queue answers first, since it is ahead of the object index.
fn find_replaced<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    tape: Address,
    name: &[u8],
    landed: Address,
) -> Result<Option<Address>, S3Error> {
    let queued = staging
        .landed_put_track(tape, name)
        .map_err(|error| S3Error::Internal(error.to_string()))?;
    let held = match queued {
        Some(track) => Some(track),
        None => resolve_object(store, tape, name)
            .map_err(|error| S3Error::Internal(error.to_string()))?
            .map(|object| object.track_address),
    };

    Ok(held.filter(|held| *held != landed))
}

/// Stop a body producer whose bytes nothing will read, and join it
async fn stop_producer(producer: JoinHandle<io::Result<()>>) {
    producer.abort();
    // A producer that finished first may still report why its body broke off.
    if let Ok(Err(error)) = producer.await {
        tracing::debug!(%error, "s3 request body producer stopped");
    }
}

/// Seconds an S3 client waits before retrying a write the queue had no room for.
const QUEUE_FULL_RETRY_AFTER: Duration = Duration::from_secs(5);

/// Refuse a write the queue has no room for, before any budget is reserved.
fn check_queue_budget<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    size: u64,
) -> Result<(), S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let max_queued_bytes = state.context.config.gateway.s3.max_queued_bytes;
    if state.staging.is_over_budget(size, max_queued_bytes) {
        return Err(S3Error::slow_down(QUEUE_FULL_RETRY_AFTER));
    }
    Ok(())
}

/// Weigh a write's conditional headers against the ETag of the object its S3 key holds, the write queue first.
fn check_conditional_write<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    pending: &PendingTracks,
    preconditions: &Preconditions,
    tape: Address,
    names: &StoredNames,
) -> Result<(), S3Error> {
    if !preconditions.has_tag_condition() {
        return Ok(());
    }
    let current = get_current_etag(store, staging, pending, tape, names)?;
    check_write(preconditions, current)
}

/// Weigh a put against what its S3 key holds: its conditional headers, then an
/// object of the other kind that the put could not remove
fn check_put<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    pending: &PendingTracks,
    preconditions: &Preconditions,
    tape: Address,
    names: &StoredNames,
) -> Result<(), S3Error> {
    check_conditional_write(store, staging, pending, preconditions, tape, names)?;
    check_twin(store, staging, pending, tape, names)
}

/// Queue a buffered object and acknowledge it with the ETag the index will record.
///
/// The queued entry keeps `flags` for the drain's write and for reads while it waits.
async fn enqueue_put<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    permit: WritePermit,
    tape: Address,
    names: &StoredNames,
    content_type: ContentType,
    flags: u64,
    data: Bytes,
    preconditions: &Preconditions,
) -> Result<Hash, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let size = data.len() as u64;
    let queued = queue_put(
        state.context.store.as_ref(),
        state.staging.as_ref(),
        state.context.pending.as_ref(),
        state.context.params().profile,
        tape,
        names,
        content_type,
        flags,
        data,
        preconditions,
    )
    .await;
    settle(permit, state, size, queued)
}

/// Queue an object under its stored name in place of whatever its S3 key held, and return the ETag the index will record
async fn queue_put<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    pending: &PendingTracks,
    profile: ErasureCode,
    tape: Address,
    names: &StoredNames,
    content_type: ContentType,
    flags: u64,
    data: Bytes,
    preconditions: &Preconditions,
) -> Result<Hash, S3Error> {
    // The name trailer shares the inline budget with the payload, so the
    // ETag has to follow the same inline-or-coded decision the write makes.
    let name = names.name.as_bytes();
    let computed = content_etag_named(profile, name, data.clone())
        .await
        .map_err(s3_write_error)?;

    // Two conditional writes on one key are decided one after the other.
    let _guard = staging.lock_tape(tape).await;
    check_put(store, staging, pending, preconditions, tape, names)?;

    // The enqueue wakes the drain, so the encode goes in first.
    if let Some(plan) = computed.plan {
        staging.stage_plan(computed.etag, plan);
    }
    staging
        .enqueue_put(tape, name, Vec::from(data), content_type, computed.etag, now_unix(), flags)
        .await
        .map_err(|error| S3Error::Internal(error.to_string()))?;
    remove_twin(store, staging, pending, tape, names).await?;

    Ok(computed.etag)
}

/// Buffer a streamed body whole, de-framed when aws-chunked, bounded by `max_bytes`
///
/// The producer checks chunk signatures, so a body that fails verification must
/// not come back as a short read that looks like a small object.
async fn buffer_streamed_body(
    body: Body,
    framing: BodyFraming,
    max_bytes: usize,
) -> Result<Bytes, S3Error> {
    let (reader, producer) = object_reader(body, framing);
    let mut data = Vec::new();
    let read = reader.take(max_bytes as u64 + 1).read_to_end(&mut data).await;
    // A body longer than declared is left unread, so release the producer before awaiting it.
    let produced = producer.await;
    if data.len() > max_bytes {
        return Err(S3Error::EntityTooLarge(format!(
            "object body exceeds the maximum of {max_bytes} bytes"
        )));
    }
    if let Some(error) = body_producer_error(produced) {
        return Err(error);
    }
    read.map_err(|error| S3Error::InvalidRequest(format!("request body: {error}")))?;
    Ok(Bytes::from(data))
}

/// How this request's body has to be read, given what it signed.
///
/// A sentinel promising per-chunk signatures must arrive with the chain the
/// auth middleware derived; without it the request never verified as
/// signed-streaming.
fn body_framing(
    signed_payload: &SignedPayloadHash,
    chunk_signing: ChunkSigning,
) -> Result<BodyFraming, S3Error> {
    if !signed_payload.is_aws_chunked() {
        return Ok(BodyFraming::Plain);
    }
    if !signed_payload.is_signed_streaming() {
        return Ok(BodyFraming::Unsigned);
    }
    match chunk_signing.0 {
        Some(chain) => Ok(BodyFraming::Signed(Box::new(chain))),
        None => Err(S3Error::SignatureDoesNotMatch),
    }
}

/// Header carrying the decoded object size for an `aws-chunked` streaming upload.
const AMZ_DECODED_CONTENT_LENGTH: &str = "x-amz-decoded-content-length";

/// The object size the request declares, or `None` when it declares none
///
/// `aws-chunked` uploads must send it in `x-amz-decoded-content-length`; any
/// other body declares it in a non-empty `Content-Length`.
fn declared_object_size(
    signed_payload: &SignedPayloadHash,
    headers: &HeaderMap,
) -> Result<Option<u64>, S3Error> {
    if signed_payload.is_aws_chunked() {
        let size = parse_byte_count(headers, AMZ_DECODED_CONTENT_LENGTH).ok_or_else(|| {
            S3Error::InvalidRequest(
                "aws-chunked upload is missing x-amz-decoded-content-length".into(),
            )
        })?;
        return Ok(Some(size));
    }
    Ok(parse_byte_count(headers, header::CONTENT_LENGTH.as_str()).filter(|&size| size > 0))
}

/// The body SHA-256 the request signed, or `None` when it signed none
fn signed_digest(signed_payload: &SignedPayloadHash) -> Result<Option<[u8; 32]>, S3Error> {
    if !signed_payload.is_verifiable() {
        return Ok(None);
    }
    let claimed = signed_payload.0.as_deref().unwrap_or_default();
    let mut digest = [0u8; 32];
    hex::decode_to_slice(claimed, &mut digest).map_err(|_| S3Error::ContentSha256Mismatch)?;
    Ok(Some(digest))
}

/// Buffer a whole object body, de-framed when aws-chunked and checked against
/// a signed hash, bounded by `max_bytes`
async fn buffer_put_body(
    body: Body,
    signed_payload: &SignedPayloadHash,
    chunk_signing: ChunkSigning,
    max_bytes: usize,
) -> Result<Bytes, S3Error> {
    if signed_payload.is_aws_chunked() {
        let framing = body_framing(signed_payload, chunk_signing)?;
        return buffer_streamed_body(body, framing, max_bytes).await;
    }
    let data = buffer_object_body(body, max_bytes).await?;
    verify_signed_body(signed_payload, &data)?;
    Ok(data)
}

/// Parse a `u64` byte count from a request header.
fn parse_byte_count(headers: &HeaderMap, name: &str) -> Option<u64> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
}

/// Buffer a request body into memory, bounded by `max_bytes`.
async fn buffer_object_body(body: Body, max_bytes: usize) -> Result<Bytes, S3Error> {
    to_bytes(body, max_bytes).await.map_err(|_| {
        S3Error::EntityTooLarge(format!("object body exceeds the maximum of {max_bytes} bytes"))
    })
}

/// Commit the permit on a successful buffered write; refund and map the error
/// otherwise.
fn settle<T, E, Db, Cluster, Blockchain>(
    permit: WritePermit,
    state: &AppState<Db, Cluster, Blockchain>,
    size: u64,
    result: Result<T, E>,
) -> Result<T, E>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    match &result {
        Ok(_) => permit.commit(state, size),
        Err(_) => permit.refund(state),
    }
    result
}

/// Map a failed body-producer task (de-framer / copier) to its client-facing
/// error, or `None` when the producer finished cleanly.
fn body_producer_error(producer_result: Result<io::Result<()>, JoinError>) -> Option<S3Error> {
    match producer_result {
        Ok(Ok(())) => None,
        Ok(Err(body_error)) => {
            tracing::warn!(%body_error, "s3 streamed PutObject: request body error");
            Some(S3Error::InvalidRequest(
                "request body was incomplete or malformed".into(),
            ))
        }
        Err(join_error) => {
            tracing::error!(%join_error, "s3 streamed PutObject: body task failed");
            Some(S3Error::Internal("request body task failed".into()))
        }
    }
}

fn s3_write_error(error: TapedriveError) -> S3Error {
    if is_operator_auth_failure(&error) {
        tracing::warn!(%error, "s3 write denied: tape has not delegated to this gateway");
        return S3Error::AccessDenied(
            "the bucket tape has not delegated writes to this gateway".to_string(),
        );
    }
    match error {
        TapedriveError::InvalidArgument(message) => S3Error::InvalidRequest(message),
        TapedriveError::NotFound => S3Error::NoSuchKey,
        TapedriveError::Immutable => immutable_object(),
        TapedriveError::Io(error) if is_digest_mismatch(&error) => S3Error::ContentSha256Mismatch,
        // A peer rate limit surfaces from the write pipeline wrapped in the
        // upload error, and from reads as the dedicated variant.
        TapedriveError::RateLimited { retry_after }
        | TapedriveError::Upload(UploadError::Peer(ApiError::RateLimited { retry_after })) => {
            S3Error::slow_down(retry_after.unwrap_or(Duration::from_secs(1)))
        }
        // The write engine found plain bytes going to a private track.
        TapedriveError::Privacy(PrivacyError::PlainBytes | PrivacyError::LandedPlain) => {
            plain_private_upload()
        }
        // A private stream stores its chunks under a marker name one byte longer than the object's.
        TapedriveError::Privacy(PrivacyError::NameTooLong { length }) => S3Error::InvalidRequest(
            format!("object key takes {length} bytes once encrypted, and the limit is {MAX_NAME_LEN}"),
        ),
        other @ (TapedriveError::MissingPayer
        | TapedriveError::Privacy(_)
        | TapedriveError::Rpc(_)
        | TapedriveError::Upload(_)
        | TapedriveError::Download(_)
        | TapedriveError::Certification(_)
        | TapedriveError::Network(_)
        | TapedriveError::Peer(_)
        | TapedriveError::Encoding(_)
        | TapedriveError::CommitmentMismatch
        | TapedriveError::InsufficientCapacity { .. }
        | TapedriveError::TrackLeftTape
        | TapedriveError::Io(_)
        | TapedriveError::Stream(_)) => S3Error::Internal(other.to_string()),
    }
}

/// Whether a write-pipeline error is an on-chain operator-authorization
/// rejection.
fn is_operator_auth_failure(error: &TapedriveError) -> bool {
    match error {
        TapedriveError::Rpc(RpcError::Transaction { message, .. }) => {
            message.to_ascii_lowercase().contains("invalid account data")
        }
        TapedriveError::Rpc(_)
        | TapedriveError::MissingPayer
        | TapedriveError::Upload(_)
        | TapedriveError::Download(_)
        | TapedriveError::Certification(_)
        | TapedriveError::Network(_)
        | TapedriveError::Peer(_)
        | TapedriveError::Encoding(_)
        | TapedriveError::CommitmentMismatch
        | TapedriveError::NotFound
        | TapedriveError::Immutable
        | TapedriveError::TrackLeftTape
        | TapedriveError::RateLimited { .. }
        | TapedriveError::InsufficientCapacity { .. }
        | TapedriveError::InvalidArgument(_)
        | TapedriveError::Io(_)
        | TapedriveError::Stream(_)
        | TapedriveError::Privacy(_) => false,
    }
}

/// `POST /{bucket}/{key}` -> CreateMultipartUpload (`?uploads`) or
/// CompleteMultipartUpload (`?uploadId=`).
async fn post_object<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Extension(auth): Extension<Auth>,
    Extension(signed_payload): Extension<SignedPayloadHash>,
    Path((bucket, key)): Path<(String, String)>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    // The part-list XML (CompleteMultipartUpload) is itself signed; verify it
    // hashes to the signed x-amz-content-sha256 before parsing.
    verify_signed_body(&signed_payload, &body)?;

    if has_query_param(query.as_deref(), "uploads", None) {
        // CreateMultipartUpload mints an upload id; the request carries no body.
        return create_multipart_upload(&state, &auth, bucket, key, &headers).await;
    }
    if has_query_param(query.as_deref(), "uploadId", None) {
        // CompleteMultipartUpload assembles the buffered parts (XML body lists
        // them) and drives the write pipeline.
        return complete_multipart_upload(&state, &auth, bucket, key, query.as_deref(), &headers, body)
            .await;
    }
    Err(not_implemented("object POST"))
}

/// `DELETE /{bucket}/{key}` -> DeleteObject, or AbortMultipartUpload when
/// `?uploadId=` is set.
async fn delete_object<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Extension(auth): Extension<Auth>,
    Path((bucket, key)): Path<(String, String)>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    if has_query_param(query.as_deref(), "uploadId", None) {
        // `DELETE /{bucket}/{key}?uploadId=..` is AbortMultipartUpload: discard
        // the buffered parts for the upload id.
        return abort_multipart_upload(&state, &auth, bucket, key, query.as_deref()).await;
    }
    let tape = parse_bucket(&bucket)?;
    let preconditions = Preconditions::from_headers(&headers);
    delete_object_impl(&state, &auth, tape, &key, &preconditions)
        .await
        .map(|()| delete_response())
}

async fn delete_object_impl<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    tape: Address,
    key: &str,
    preconditions: &Preconditions,
) -> Result<(), S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    // Writes require a configured delegate keypair; without one the gateway
    // holds no key any tape can authorize.
    if state.write_ctx.is_none() {
        return Err(write_not_implemented(false, "DeleteObject"));
    }

    // On a tape whose encryption key this gateway holds, the key can hold a
    // public object or a private one, and the delete takes whichever is there.
    let read_key = state.encryption_keys.read_key(tape);
    let names = StoredNames::try_new(read_key, key, TrackFlags::NONE)?;

    // Authorization chokepoint runs before the existence check so an
    // unauthorized caller cannot probe which keys exist via the response code.
    let permit = authorize_write(state, auth, tape, key, WriteOp::Delete, 0).await?;
    let store = state.context.store.as_ref();
    let staging = state.staging.as_ref();
    let pending = state.context.pending.as_ref();

    // The bucket lock holds from the condition to the enqueue it decides.
    let _guard = staging.lock_tape(tape).await;
    if let Err(error) =
        check_conditional_write(store, staging, pending, preconditions, tape, &names)
    {
        permit.refund(state);
        return Err(error);
    }

    match delete_held(store, staging, pending, tape, &names).await {
        Ok(true) => {
            permit.commit(state, 0);
            Ok(())
        }
        // DeleteObject is idempotent: nothing queued and nothing indexed is already deleted.
        Ok(false) => {
            permit.refund(state);
            Ok(())
        }
        Err(error) => {
            permit.refund(state);
            Err(error)
        }
    }
}

/// S3 caps a DeleteObjects request at 1000 keys
const MAX_DELETE_OBJECTS: usize = 1000;

/// `POST /{bucket}` -> DeleteObjects (`?delete`)
async fn bucket_post<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Extension(auth): Extension<Auth>,
    Extension(signed_payload): Extension<SignedPayloadHash>,
    Path(bucket): Path<String>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    // The delete list is part of the signed payload, so check it before parsing.
    verify_signed_body(&signed_payload, &body)?;

    if has_query_param(query.as_deref(), "delete", None) {
        return delete_objects(&state, &auth, &bucket, &body).await;
    }
    Err(not_implemented("bucket POST"))
}

/// `POST /{bucket}?delete` -> DeleteObjects; a failing key becomes an Error entry, not a failed batch
async fn delete_objects<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    bucket: &str,
    body: &Bytes,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    if state.write_ctx.is_none() {
        return Err(write_not_implemented(false, "DeleteObjects"));
    }
    // From here on failures are reported per key.
    let tape = parse_bucket(bucket)?;
    let body_text = std::str::from_utf8(body).map_err(|_| {
        S3Error::InvalidRequest("DeleteObjects body is not valid UTF-8".to_string())
    })?;
    let (keys, quiet) = parse_delete_objects(body_text).map_err(S3Error::InvalidRequest)?;
    if keys.len() > MAX_DELETE_OBJECTS {
        return Err(S3Error::InvalidRequest(format!(
            "DeleteObjects lists {} objects; the limit is {MAX_DELETE_OBJECTS}",
            keys.len()
        )));
    }

    // One delete at a time, since each rewrites the tape's track tree.
    let mut deleted = Vec::new();
    let mut errors = Vec::new();
    for key in keys {
        match delete_object_impl(state, auth, tape, &key, &Preconditions::default()).await {
            Ok(()) => {
                if !quiet {
                    deleted.push(key);
                }
            }
            Err(error) => errors.push(DeleteErrorEntry {
                code: error.code(),
                message: error.message(),
                key,
            }),
        }
    }

    Ok(xml_ok_response(delete_result_body(&deleted, &errors)))
}

/// S3 caps `max-parts` (and a single ListParts page) at 1000
const MAX_PARTS_LIMIT: u32 = 1000;

/// `SlowDown` retry hint when a principal is at its concurrent-multipart budget.
const MULTIPART_BUDGET_RETRY_AFTER_SECS: u64 = 1;

/// Validate an S3 object key as an on-chain track name: 1..=`MAX_NAME_LEN`
/// bytes. Shared by PutObject and CreateMultipartUpload (both land a named
/// track), so they reject malformed keys identically.
fn validate_object_key(key: &str) -> Result<(), S3Error> {
    let length = key.len();
    if length == 0 || length > MAX_NAME_LEN {
        return Err(S3Error::InvalidRequest(format!(
            "object key must be between 1 and {MAX_NAME_LEN} bytes"
        )));
    }
    // Control characters are not representable in listing XML without
    // `encoding-type=url` (unsupported), and a single such key would make a
    // whole bucket listing unparseable, so reject them at write time.
    if key.bytes().any(|byte| byte < 0x20 || byte == 0x7F) {
        return Err(S3Error::InvalidRequest(
            "object key must not contain control characters".to_string(),
        ));
    }
    Ok(())
}

fn content_type_from_headers(headers: &HeaderMap) -> ContentType {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(ContentType::from_str)
        .unwrap_or(ContentType::Unknown)
}

/// An upload marks its object private by sending this header as `true`
const PRIVATE_HEADER: &str = "x-amz-meta-tape-private";

/// The track flags an upload's headers ask for, shared by PutObject and CreateMultipartUpload
///
/// The private header takes `true` or `false`, once. Any other value is refused,
/// so a mark the gateway can't read never lands as a public object.
fn track_flags_from_headers(headers: &HeaderMap) -> Result<u64, S3Error> {
    let mut values = headers.get_all(PRIVATE_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(TrackFlags::NONE);
    };
    if values.next().is_some() {
        return Err(S3Error::InvalidRequest(format!("{PRIVATE_HEADER} must be sent once")));
    }
    if value == "true" {
        return Ok(TrackFlags::PRIVATE);
    }
    if value == "false" {
        return Ok(TrackFlags::NONE);
    }
    Err(S3Error::InvalidRequest(format!("{PRIVATE_HEADER} must be true or false")))
}

/// A PUT with this header asks for a copy of another object and sends no body
const COPY_SOURCE_HEADER: &str = "x-amz-copy-source";

/// Whether a PUT asks for a copy of another object or of a part of one
fn is_copy(headers: &HeaderMap) -> bool {
    headers.contains_key(COPY_SOURCE_HEADER)
}

/// Build the 501 that answers every copy
fn refused_copy() -> S3Error {
    S3Error::NotImplemented("S3 copy is not implemented yet".to_string())
}

/// Get the keys that encrypt a write with `flags` to `tape`
///
/// Only a private write to a tape with an encryption key at this gateway is encrypted.
fn get_encryption_keys<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: Address,
    flags: u64,
) -> Option<&TapeKeys>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let keys = state.encryption_keys.get(tape)?;
    TrackFlags::is_private(flags).then_some(keys)
}

/// Refuse a private upload whose bytes are no encrypted object of `size` bytes
///
/// This gateway holds no encryption key for the tape, so a private object has
/// to arrive encrypted. `head` holds at least the object's fixed header.
fn check_private_body(flags: u64, head: &[u8], size: u64) -> Result<(), S3Error> {
    if !TrackFlags::is_private(flags) || is_well_formed(head, EncryptedLength(size)) {
        return Ok(());
    }

    Err(plain_private_upload())
}

/// The answer to a private upload that arrived in the clear
fn plain_private_upload() -> S3Error {
    S3Error::InvalidRequest(
        "a private object must be uploaded encrypted: this gateway holds no encryption key for the bucket"
            .to_string(),
    )
}

/// Read the head of a private upload's body and refuse one that is no encrypted object
///
/// A public upload gives an empty head and its body stays unread.
async fn read_private_head<Reader: AsyncRead + Unpin>(
    flags: u64,
    size: u64,
    reader: &mut Reader,
) -> Result<Vec<u8>, S3Error> {
    if !TrackFlags::is_private(flags) {
        return Ok(Vec::new());
    }

    let mut head = Vec::with_capacity(FIXED_HEADER_BYTES);
    reader
        .take(FIXED_HEADER_BYTES as u64)
        .read_to_end(&mut head)
        .await
        .map_err(|error| S3Error::InvalidRequest(format!("request body: {error}")))?;
    check_private_body(flags, &head, size)?;

    Ok(head)
}

/// Borrow the delegate write context.
fn require_write_ctx<'state, Db, Cluster, Blockchain>(
    state: &'state AppState<Db, Cluster, Blockchain>,
    operation: &str,
) -> Result<&'state Arc<S3WriteContext>, S3Error>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    state
        .write_ctx
        .as_ref()
        .ok_or_else(|| write_not_implemented(false, operation))
}

/// Extract a non-empty `uploadId` query parameter.
fn require_upload_id(query: Option<&str>) -> Result<String, S3Error> {
    query_value(query, "uploadId")
        .filter(|upload_id| !upload_id.is_empty())
        .ok_or_else(|| S3Error::InvalidRequest("missing uploadId".into()))
}

/// `POST /{bucket}/{key}?uploads` -> CreateMultipartUpload
///
/// Mints an opaque upload id bound to `(bucket, key)` and records the object's
/// content type. No tracks are written until CompleteMultipartUpload.
async fn create_multipart_upload<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    bucket_label: String,
    key: String,
    headers: &HeaderMap,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    require_write_ctx(state, "CreateMultipartUpload")?;
    let bucket = parse_bucket(&bucket_label)?;
    validate_object_key(&key)?;

    let content_type = content_type_from_headers(headers);
    let flags = track_flags_from_headers(headers)?;
    let store = state.context.store.as_ref();

    // A key too long to store once encrypted is refused here, before a part is staged.
    if let Some(read_key) = state.encryption_keys.read_key(bucket) {
        let landing = with_tape_privacy(tape_info(state, bucket)?.as_ref(), flags);
        StoredNames::try_new(Some(read_key), &key, landing)?;
    }

    // Authorization chokepoint.
    let permit = authorize_write(state, auth, bucket, &key, WriteOp::CreateMultipart, 0).await?;
    let principal = permit.owner();

    // An upload stages its parts on this gateway's disk until it completes, so
    // a disk with no room for one part refuses the upload up front.
    if let Err(error) = multipart::check_room(staging_room(state), MIN_PART_SIZE as u64) {
        permit.refund(state);
        return Err(error);
    }

    // Enforce the per-principal concurrent-upload budget.
    let limit = match accounting::concurrent_multipart_limit(state, &principal) {
        Ok(limit) => limit,
        Err(reason) => {
            permit.refund(state);
            return Err(S3Error::Internal(reason));
        }
    };
    let admitted = accounting::with_ledger_lock(state.accounting.as_ref(), || -> Result<Option<String>, S3Error> {
        if multipart::count_open_uploads(store, principal)? as u64 >= limit as u64 {
            return Ok(None);
        }
        multipart::create_upload(store, bucket, key.clone(), content_type, flags, principal).map(Some)
    });
    let upload_id = match admitted {
        Ok(Some(upload_id)) => {
            permit.commit(state, 0);
            upload_id
        }
        Ok(None) => {
            permit.refund(state);
            return Err(S3Error::SlowDown {
                retry_after_seconds: MULTIPART_BUDGET_RETRY_AFTER_SECS,
            });
        }
        Err(error) => {
            permit.refund(state);
            return Err(error);
        }
    };

    Ok(xml_ok_response(initiate_multipart_upload_body(
        &bucket_label,
        &key,
        &upload_id,
    )))
}

/// `PUT /{bucket}/{key}?uploadId=..&partNumber=..` -> UploadPart
///
/// Streams the part into the store under the upload id one chunk at a time and
/// returns its ETag (the part's SHA-256) for the client to echo back at
/// CompleteMultipartUpload. A chunked body is de-framed (and, when signed,
/// verified) on the way in, since the framing is transport and storing it
/// would splice chunk headers into the object.
async fn upload_part<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    signed_payload: &SignedPayloadHash,
    chunk_signing: ChunkSigning,
    bucket_label: String,
    key: String,
    query: Option<&str>,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    require_write_ctx(state, "UploadPart")?;
    let bucket = parse_bucket(&bucket_label)?;
    let upload_id = require_upload_id(query)?;
    let part_number = query_value(query, "partNumber")
        .and_then(|value| value.parse::<u32>().ok())
        .ok_or_else(|| S3Error::InvalidRequest("missing or invalid partNumber".into()))?;
    multipart::check_part_number(part_number)?;

    // An UploadPartCopy sends no body, and its part would be staged empty.
    if is_copy(headers) {
        return Err(refused_copy());
    }

    let framing = body_framing(signed_payload, chunk_signing)?;
    let signed = signed_digest(signed_payload)?;
    let declared = declared_object_size(signed_payload, headers)?.unwrap_or(0);
    let limits = PartLimits {
        max_object_bytes: max_object_size(
            state.context.config.gateway.s3.max_object_bytes,
            state.context.params().profile,
        ),
        room: staging_room(state),
    };
    let store = state.context.store.as_ref();

    // Authorization chokepoint: gate staging a part. The part is held in the
    // store until CompleteMultipartUpload (no on-chain cost here), so nothing is
    // reserved, and the object cost is reserved at CompleteMultipartUpload.
    let permit = authorize_write(state, auth, bucket, &key, WriteOp::UploadPart, declared).await?;
    let principal = permit.owner();
    // A declared part the disk cannot hold is refused before its body is read.
    if let Err(error) = multipart::check_room(limits.room, declared) {
        permit.refund(state);
        return Err(error);
    }
    let (reader, producer) = object_reader(body, framing);
    let staged = multipart::stage_part(
        store,
        &upload_id,
        bucket,
        &key,
        part_number,
        reader,
        limits,
        principal,
    )
    .await;

    // A body that broke off reads as a short or failed one, so the producer
    // decides whether the staged bytes are the whole part.
    let part = match staged {
        Ok(staged) => match body_producer_error(producer.await) {
            Some(error) => {
                multipart::discard_part(store, &upload_id, staged);
                Err(error)
            }
            None => multipart::publish_part(store, &upload_id, bucket, &key, principal, staged, signed),
        },
        Err(S3Error::InvalidRequest(detail)) => {
            Err(body_producer_error(producer.await).unwrap_or(S3Error::InvalidRequest(detail)))
        }
        Err(error) => {
            stop_producer(producer).await;
            Err(error)
        }
    };
    let etag = settle(permit, state, declared, part)?;
    upload_part_response(etag)
}

/// `GET /{bucket}/{key}?uploadId=..` -> ListParts
///
/// Reports the upload's parts (number, size, ETag, last-modified) in ascending
/// part-number order, honoring `part-number-marker` and `max-parts` pagination.
fn list_parts<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    bucket_label: String,
    key: String,
    query: Option<&str>,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    require_write_ctx(state, "ListParts")?;
    let bucket = parse_bucket(&bucket_label)?;
    let principal = authorize_multipart_read(state, auth, bucket)?;
    let upload_id = require_upload_id(query)?;
    let store = state.context.store.as_ref();

    let part_number_marker = query_value(query, "part-number-marker")
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(0);
    let max_parts = query_value(query, "max-parts")
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(MAX_PARTS_LIMIT)
        .clamp(1, MAX_PARTS_LIMIT);

    let listing = multipart::list_parts(store, &upload_id, bucket, &key, principal)?;

    // Return parts strictly after the marker, up to `max_parts`; truncate (and
    // report the resume marker) when more remain.
    let mut parts: Vec<PartEntry> = Vec::new();
    let mut next_part_number_marker = 0;
    let mut is_truncated = false;
    for part in &listing.parts {
        if part.part_number <= part_number_marker {
            continue;
        }
        if parts.len() as u32 >= max_parts {
            is_truncated = true;
            break;
        }
        parts.push(PartEntry {
            part_number: part.part_number,
            last_modified: part.last_modified,
            etag: part.etag.clone(),
            size: part.size,
        });
        next_part_number_marker = part.part_number;
    }
    if !is_truncated {
        next_part_number_marker = 0;
    }

    Ok(xml_ok_response(list_parts_body(
        &bucket_label,
        &listing.key,
        &upload_id,
        part_number_marker,
        next_part_number_marker,
        max_parts,
        is_truncated,
        &parts,
    )))
}

/// `DELETE /{bucket}/{key}?uploadId=..` -> AbortMultipartUpload
///
/// Discards the buffered parts for the upload id and returns `204 No Content`.
/// Aborting another tenant's in-flight upload deletes durable state, so it
/// passes the write chokepoint and `multipart::abort` additionally requires the
/// caller to own the upload.
async fn abort_multipart_upload<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    bucket_label: String,
    key: String,
    query: Option<&str>,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    require_write_ctx(state, "AbortMultipartUpload")?;
    let bucket = parse_bucket(&bucket_label)?;
    let upload_id = require_upload_id(query)?;
    let store = state.context.store.as_ref();

    let permit = authorize_write(state, auth, bucket, &key, WriteOp::Abort, 0).await?;
    match multipart::abort(store, &upload_id, bucket, &key, permit.owner()) {
        Ok(()) => {
            permit.commit(state, 0);
            Ok(delete_response())
        }
        Err(error) => {
            permit.refund(state);
            Err(error)
        }
    }
}

/// `POST /{bucket}/{key}?uploadId=..` -> CompleteMultipartUpload
///
/// Validates the client's part list against the staged parts, then answers 200
/// at once and writes in a detached task, the way S3 does: the body keeps the
/// connection open with whitespace and ends with the result or an `<Error>`.
/// An object that fits one track is concatenated and queued for the drain, and
/// a larger one streams onto segment tracks straight from the stored parts. A
/// retried Complete joins the write that runs or gets the answer of the one
/// that landed.
async fn complete_multipart_upload<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    bucket_label: String,
    key: String,
    query: Option<&str>,
    headers: &HeaderMap,
    body: Bytes,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let write_ctx = require_write_ctx(state, "CompleteMultipartUpload")?.clone();
    let bucket = parse_bucket(&bucket_label)?;
    let upload_id = require_upload_id(query)?;
    // Validation reads staged state and returns the size the write is authorized
    // against, so who is asking has to be settled before it runs.
    let principal = authorize_multipart_read(state, auth, bucket)?;
    if let Some(outcome) = complete::attach(&upload_id, bucket, &key, principal) {
        return Ok(complete::waiting_response(outcome));
    }
    let store = state.context.store.as_ref();

    let body_text = std::str::from_utf8(&body).map_err(|_| {
        S3Error::InvalidRequest("CompleteMultipartUpload body is not valid UTF-8".into())
    })?;
    let parsed = parse_complete_multipart_upload(body_text).map_err(S3Error::InvalidRequest)?;
    let mut requested: Vec<CompletedPartRef> = Vec::new();
    for (part_number, etag) in parsed {
        requested.push(CompletedPartRef { part_number, etag });
    }

    // The upload is retained until the write lands, so a failed write leaves it
    // intact for the client to retry or abort.
    let profile = state.context.params().profile;
    let max_object_bytes = max_object_size(state.context.config.gateway.s3.max_object_bytes, profile);
    let max_buffered_bytes = state.context.config.gateway.s3.max_buffered_bytes;
    let threshold = stream_threshold(max_buffered_bytes, profile);
    let mut upload = multipart::validate(
        store,
        &upload_id,
        bucket,
        &key,
        &requested,
        max_object_bytes,
        principal,
    )?;
    upload.flags = with_tape_privacy(tape_info(state, bucket)?.as_ref(), upload.flags);
    let names = StoredNames::try_new(state.encryption_keys.read_key(bucket), &key, upload.flags)?;

    // On a tape whose encryption key this gateway holds, a private upload's parts are plain and
    // the write encrypts them. Any other private object is whole here, so one that is no encrypted
    // object is refused before any queue or write.
    let is_encrypted_here = get_encryption_keys(state, bucket, upload.flags).is_some();
    if !is_encrypted_here {
        let mut assembled = multipart::part_reader(
            state.context.store.clone(),
            upload_id.clone(),
            upload.parts.clone(),
        );
        read_private_head(upload.flags, upload.size, &mut assembled).await?;
    }
    let stored_size = match is_encrypted_here {
        true => get_encrypted_upload_size(upload.size)?,
        false => upload.size,
    };
    if stored_size > max_object_bytes {
        return Err(S3Error::EntityTooLarge(format!(
            "assembled object size {stored_size} once encrypted exceeds the maximum of {max_object_bytes} bytes"
        )));
    }
    let is_streamed = stored_size > threshold;

    // Authorization chokepoint. Only an object that fits one track uses the queue.
    if !is_streamed {
        check_queue_budget(state, stored_size)?;
    }
    let permit =
        authorize_write(state, auth, bucket, &key, WriteOp::CompleteMultipart, stored_size).await?;

    let answer = match complete::register(&upload_id, bucket, &key, principal) {
        Registration::Started(answer) => answer,
        Registration::Joined(outcome) => {
            permit.refund(state);
            return Ok(complete::waiting_response(outcome));
        }
    };
    let outcome = answer.subscribe();
    let request_id = current_request_id().unwrap_or_else(next_request_id);
    // Location is the configured public endpoint URL, else a path-style resource.
    let location = match &state.context.config.gateway.s3.public_endpoint {
        Some(endpoint) => format!("{}/{bucket_label}/{key}", endpoint.trim_end_matches('/')),
        None => format!("/{bucket_label}/{key}"),
    };
    let job = CompleteJob {
        state: state.clone(),
        write_ctx,
        permit,
        bucket,
        bucket_label,
        upload_id: upload_id.clone(),
        upload,
        names,
        stored_size,
        preconditions: Preconditions::from_headers(headers),
        is_streamed,
        location,
        request_id: request_id.clone(),
    };
    let task = spawn(with_request_id(request_id, finish_complete(job, answer)));
    complete::track(&upload_id, task);
    Ok(complete::waiting_response(outcome))
}

/// A Complete's write, owned by its detached task
struct CompleteJob<Db: Store, Cluster: Api, Blockchain: Rpc> {
    state: AppState<Db, Cluster, Blockchain>,
    write_ctx: Arc<S3WriteContext>,
    permit: WritePermit,
    bucket: Address,
    bucket_label: String,
    upload_id: String,
    upload: ValidatedUpload,
    names: StoredNames,
    stored_size: u64,
    preconditions: Preconditions,
    is_streamed: bool,
    location: String,
    request_id: String,
}

/// Run a Complete's write and publish its answer
async fn finish_complete<Db, Cluster, Blockchain>(
    job: CompleteJob<Db, Cluster, Blockchain>,
    answer: Answer,
) where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let CompleteJob {
        state,
        write_ctx,
        permit,
        bucket,
        bucket_label,
        upload_id,
        upload,
        names,
        stored_size,
        preconditions,
        is_streamed,
        location,
        request_id,
    } = job;
    let written = match is_streamed {
        true => {
            stream_upload(
                &state,
                &write_ctx,
                permit,
                bucket,
                &upload_id,
                &upload,
                &names,
                stored_size,
                &preconditions,
            )
            .await
        }
        false => {
            queue_upload(&state, permit, bucket, &upload_id, &upload, &names, &preconditions)
                .await
        }
    };
    let (element, is_landed) = match written {
        Ok(etag) => {
            drop_upload(&state, &upload_id);
            let etag = etag.to_string();
            (complete_multipart_upload_element(&location, &bucket_label, &upload.key, &etag), true)
        }
        Err(error) => (error.element(&request_id), false),
    };
    complete::finish(&upload_id, answer, element, is_landed);
}

/// Drop a landed upload's staged parts
///
/// The object is durable, so the persisted upload state goes. A failed delete
/// only leaks reclaimable upload state, so it is logged and the write stands.
fn drop_upload<Db, Cluster, Blockchain>(state: &AppState<Db, Cluster, Blockchain>, upload_id: &str)
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    if let Err(error) = multipart::remove(state.context.store.as_ref(), upload_id) {
        tracing::warn!(?error, "s3 CompleteMultipartUpload: failed to drop upload state");
    }
}

/// Stream a validated upload's stored parts onto segment tracks and record the landed put
///
/// The reader holds one stored chunk at a time, so a large object never sits
/// in memory. A Complete after one that began streaming resumes the segment
/// tracks that attempt left on the tape.
///
/// A private upload to a tape whose encryption key this gateway holds takes
/// a hash pass over its parts first and is encrypted from that, so every
/// Complete of the same parts stores the same bytes and a resume finds them.
async fn stream_upload<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    write_ctx: &S3WriteContext,
    permit: WritePermit,
    bucket: Address,
    upload_id: &str,
    upload: &ValidatedUpload,
    names: &StoredNames,
    stored_size: u64,
    preconditions: &Preconditions,
) -> Result<Hash, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let store = &state.context.store;
    let resume = upload.has_write_attempt;
    if !resume {
        if let Err(error) = multipart::mark_write_attempt(store.as_ref(), upload_id) {
            permit.refund(state);
            return Err(error);
        }
    }
    let reader = multipart::part_reader(store.clone(), upload_id.to_string(), upload.parts.clone());
    let Some(keys) = get_encryption_keys(state, bucket, upload.flags) else {
        return stream_object(
            state,
            write_ctx,
            permit,
            bucket,
            names,
            upload.content_type,
            upload.flags,
            upload.size,
            preconditions,
            reader,
            None,
            resume,
        )
        .await;
    };

    let hashed = multipart::hash_object(store.clone(), upload_id.to_string(), upload).await;
    let digest = match hashed {
        Ok(digest) => digest,
        Err(error) => {
            permit.refund(state);
            return Err(error);
        }
    };
    let write = write_ctx.write_repeatable_stream(
        state.context.as_ref(),
        bucket,
        &keys.encryption_key,
        upload.key.as_bytes(),
        upload.content_type,
        digest,
        reader,
        resume,
        upload.flags,
    );
    land_stream(
        state,
        permit,
        bucket,
        names,
        ContentType::Unknown,
        upload.flags,
        stored_size,
        preconditions,
        write,
        None,
        resume,
    )
    .await
}

/// Concatenate a validated upload's parts and queue the object for the drain
///
/// A private upload to a tape whose encryption key this gateway holds is
/// encrypted from its content first, and the encrypted bytes are what the
/// queue holds.
async fn queue_upload<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    permit: WritePermit,
    bucket: Address,
    upload_id: &str,
    upload: &ValidatedUpload,
    names: &StoredNames,
    preconditions: &Preconditions,
) -> Result<Hash, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let data = match multipart::read_object(state.context.store.as_ref(), upload_id, upload) {
        Ok(data) => data,
        Err(error) => {
            permit.refund(state);
            return Err(error);
        }
    };
    let data = Bytes::from(data);
    let flags = upload.flags;
    let Some(keys) = get_encryption_keys(state, bucket, flags) else {
        let content_type = upload.content_type;
        return enqueue_put(state, permit, bucket, names, content_type, flags, data, preconditions)
            .await;
    };

    let read_key = keys.read_key.clone();
    let name = upload.key.as_bytes().to_vec();
    let content_type = upload.content_type;
    let encrypt = move || encrypt_object(&read_key, &name, content_type, data);
    let encrypted = match spawn_blocking(encrypt).await {
        Ok(Ok(encrypted)) => encrypted,
        Ok(Err(error)) => {
            permit.refund(state);
            return Err(s3_write_error(error.into()));
        }
        Err(join) => {
            permit.refund(state);
            return Err(S3Error::Internal(format!("encrypt task failed: {join}")));
        }
    };
    let data = Bytes::from(encrypted.data);
    let stored_type = ContentType::Unknown;
    enqueue_put(state, permit, bucket, names, stored_type, flags, data, preconditions).await
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::types::{EpochNumber, StorageUnits, TapeNumber, TrackNumber};
    use tape_node::config::gateway::S3Config;
    use tape_privacy::decrypt::header::EncryptedHeader;
    use tape_privacy::encrypt::payload::encrypt_payload;
    use tape_privacy::keys::read_key::ReadKey;
    use tape_privacy::object::TAG_BYTES;
    use tape_privacy::object::content_key::{ContentKey, CONTENT_KEY_BYTES};
    use tape_privacy::object::header::HEADER_BYTES;
    use tape_privacy::object::metadata::Metadata;
    use tape_privacy::object::types::{PlaintextLength, PlaintextOffset};
    use tape_sdk::keys::operator::TapeOperator;
    use tape_sdk::keys::tape_key::TapeKey;
    use tape_sdk::track::write::private_content_etag;
    use tape_store::types::PendingState;
    use tape_store_memory::MemoryStore;

    use crate::http::handlers::s3::sigv4::ChunkVerification;
    use super::*;

    fn conditional(name: header::HeaderName, value: &str) -> Preconditions {
        let mut headers = HeaderMap::new();
        headers.insert(name, HeaderValue::from_str(value).expect("header value"));
        Preconditions::from_headers(&headers)
    }

    fn readable(etag: Hash) -> Readable {
        Readable::Queued(QueuedObject {
            size: 3,
            content_type: ContentType::Unknown,
            etag,
            block_time: 1_255_369_830,
            flags: TrackFlags::NONE,
        })
    }

    // query lookup returns the percent-decoded value
    #[test]
    fn query_extract() {
        let query = Some("list-type=2&prefix=photos%2Fa&max-keys=10");
        assert_eq!(query_value(query, "prefix").as_deref(), Some("photos/a"));
        assert_eq!(query_value(query, "max-keys").as_deref(), Some("10"));
        assert_eq!(query_value(query, "missing"), None);
        assert_eq!(query_value(None, "prefix"), None);
    }

    // a bare flag yields an empty-string value
    #[test]
    fn bare_flag() {
        assert_eq!(query_value(Some("uploads"), "uploads").as_deref(), Some(""));
    }

    // a cursor survives encode then decode
    #[test]
    fn round_trip() {
        let cursor = b"photos/sub/file.jpg".to_vec();
        let token = encode_continuation_token(&cursor);
        assert_eq!(decode_continuation_token(&token).expect("test setup"), cursor);
    }

    // a non-base64 token is rejected as a bad request
    #[test]
    fn token_invalid() {
        assert!(matches!(
            decode_continuation_token("not base64!!!"),
            Err(S3Error::InvalidRequest(_))
        ));
    }

    // param matching honors exact value and bare flags
    #[test]
    fn parameter_match() {
        assert!(has_query_param(Some("list-type=2"), "list-type", Some("2")));
        assert!(!has_query_param(Some("list-type=1"), "list-type", Some("2")));
        assert!(has_query_param(Some("uploads"), "uploads", None));
        assert!(has_query_param(Some("uploadId=abc"), "uploadId", None));
        assert!(!has_query_param(None, "uploads", None));
    }

    // write-pipeline errors map onto the S3 surface
    #[test]
    fn error_mapping() {
        // A bad name/oversized inline payload is a client error.
        assert!(matches!(
            s3_write_error(TapedriveError::InvalidArgument("bad name".into())),
            S3Error::InvalidRequest(_)
        ));
        // A missing track (e.g. already deleted) maps to NoSuchKey.
        assert!(matches!(
            s3_write_error(TapedriveError::NotFound),
            S3Error::NoSuchKey
        ));
        // A delete of an immutable object is denied, as S3 Object Lock answers.
        assert!(matches!(
            s3_write_error(TapedriveError::Immutable),
            S3Error::AccessDenied(_)
        ));
        // An on-chain operator-authorization rejection (the tape has not
        // delegated writes to this gateway) surfaces as a transaction error whose
        // message carries the program's `InvalidAccountData`; it maps to
        // AccessDenied (403), not InternalError.
        assert!(matches!(
            s3_write_error(TapedriveError::Rpc(RpcError::Transaction {
                err: None,
                message: "Error processing Instruction 0: invalid account data for instruction"
                    .into(),
                simulated: false,
            })),
            S3Error::AccessDenied(_)
        ));
        // A genuine transaction failure that is *not* the operator-auth signal
        // stays an InternalError — only the recognized signal is re-mapped.
        assert!(matches!(
            s3_write_error(TapedriveError::Rpc(RpcError::Transaction {
                err: None,
                message: "blockhash expired".into(),
                simulated: false,
            })),
            S3Error::Internal(_)
        ));
        // Everything else collapses to InternalError.
        assert!(matches!(
            s3_write_error(TapedriveError::CommitmentMismatch),
            S3Error::Internal(_)
        ));
    }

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
                            kind: 0,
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

    // a read the client already has is answered 304 with the etag and no ranged headers
    #[test]
    fn read_not_modified() {
        let etag = Hash([9u8; 32]);
        let preconditions = conditional(header::IF_NONE_MATCH, &format!("\"{etag}\""));

        let answer = conditional_read_answer(&preconditions, &readable(etag))
            .expect("answer")
            .expect("304");

        assert_eq!(answer.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(answer.headers().get(header::ETAG).expect("etag"), &format!("\"{etag}\""));
        assert!(answer.headers().contains_key(header::LAST_MODIFIED));
        assert!(!answer.headers().contains_key(header::CONTENT_RANGE));
    }

    // a read whose if-match differs is refused with 412
    #[test]
    fn read_precondition_failed() {
        let preconditions =
            conditional(header::IF_MATCH, &format!("\"{}\"", Hash([1u8; 32])));

        let refused = conditional_read_answer(&preconditions, &readable(Hash([9u8; 32])));

        assert!(matches!(refused, Err(S3Error::PreconditionFailed)));
    }

    // an unconditional read forces no answer of its own
    #[test]
    fn read_unconditional() {
        let preconditions = Preconditions::from_headers(&HeaderMap::new());

        let answer = conditional_read_answer(&preconditions, &readable(Hash([9u8; 32])));

        assert!(answer.expect("answer").is_none());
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

    // one track caps the queue path even when the buffer is larger
    #[test]
    fn threshold() {
        let track = max_track_size(TAPENET_PROFILE) as u64;
        let buffer = 256 * 1024 * 1024;
        assert!(track < buffer as u64);
        assert_eq!(stream_threshold(buffer, TAPENET_PROFILE), track);
        assert_eq!(stream_threshold(5 * 1024 * 1024, TAPENET_PROFILE), 5 * 1024 * 1024);
    }

    // the object ceiling holds to the network's per-stream limit
    #[test]
    fn object_ceiling() {
        let stream_limit = max_single_tape_stream_size(TAPENET_PROFILE);
        assert_eq!(max_object_size(usize::MAX, TAPENET_PROFILE), stream_limit);
        assert_eq!(max_object_size(1024, TAPENET_PROFILE), 1024);
        let default = S3Config::default().max_object_bytes as u64;
        assert_eq!(default, 4 * 1024 * 1024 * 1024 * 1024);
        assert!(stream_limit < default);
    }

    // a signed body hash streams with a size, and a malformed one is refused
    #[test]
    fn signed_body() {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("1048576"));
        let digest = "ab".repeat(32);
        let signed = SignedPayloadHash(Some(digest.clone()));

        assert_eq!(declared_object_size(&signed, &headers).expect("size"), Some(1_048_576));
        assert_eq!(signed_digest(&signed).expect("digest"), Some([0xab; 32]));
        assert_eq!(signed_digest(&SignedPayloadHash(Some("UNSIGNED-PAYLOAD".into()))).expect("none"), None);
        assert!(matches!(
            signed_digest(&SignedPayloadHash(Some("zz".into()))),
            Err(S3Error::ContentSha256Mismatch)
        ));
    }

    fn chunk_chain() -> ChunkVerification {
        ChunkVerification {
            signing_key: vec![0u8; 32],
            date: "20130524T000000Z".to_string(),
            scope: "20130524/us-east-1/s3/aws4_request".to_string(),
            seed_signature: "0".repeat(64),
        }
    }

    // a body claiming per-chunk signatures with no chain is refused
    #[test]
    fn needs_chain() {
        let signed = SignedPayloadHash(Some(
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD".to_string(),
        ));

        assert!(matches!(
            body_framing(&signed, ChunkSigning(None)),
            Err(S3Error::SignatureDoesNotMatch)
        ));
        assert!(matches!(
            body_framing(&signed, ChunkSigning(Some(chunk_chain()))),
            Ok(BodyFraming::Signed(_))
        ));
    }

    // an unsigned chunked body is de-framed but not verified, and a plain body
    // is neither
    #[test]
    fn unsigned_framings() {
        let unsigned = SignedPayloadHash(Some("STREAMING-UNSIGNED-PAYLOAD".to_string()));
        assert!(matches!(
            body_framing(&unsigned, ChunkSigning(None)),
            Ok(BodyFraming::Unsigned)
        ));

        let plain = SignedPayloadHash(Some("UNSIGNED-PAYLOAD".to_string()));
        assert!(matches!(
            body_framing(&plain, ChunkSigning(None)),
            Ok(BodyFraming::Plain)
        ));
    }

    // a private bucket lists only to a reader, a public one to anyone, an unknown one to no one
    #[test]
    fn private_bucket() {
        let tape = |flags| TapeInfo::new(TapeNumber(1), flags, EpochNumber(10), TrackNumber(1));

        assert!(!is_private_bucket(Some(&tape(TapeFlags::NONE))));
        assert!(!is_private_bucket(Some(&tape(TapeFlags::IMMUTABLE))));
        assert!(is_private_bucket(Some(&tape(TapeFlags::PRIVATE))));
        assert!(is_private_bucket(None));
    }

    fn private_header(values: &[&'static str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(PRIVATE_HEADER, HeaderValue::from_static(value));
        }
        headers
    }

    // an upload is marked private only by a header that says true
    #[test]
    fn private_mark() {
        let absent = track_flags_from_headers(&HeaderMap::new());
        let unmarked = track_flags_from_headers(&private_header(&["false"]));
        let marked = track_flags_from_headers(&private_header(&["true"]));

        assert_eq!(absent.expect("absent header"), TrackFlags::NONE);
        assert_eq!(unmarked.expect("false header"), TrackFlags::NONE);
        assert_eq!(marked.expect("true header"), TrackFlags::PRIVATE);
    }

    // a private header with any other value, or sent twice, is refused as a bad request
    #[test]
    fn mark_refused() {
        for value in ["", "True", "TRUE", "1", "yes", "true,false"] {
            let refused = track_flags_from_headers(&private_header(&[value]));
            assert!(matches!(refused, Err(S3Error::InvalidRequest(_))), "{value:?} was taken");
        }
        for repeated in [["true", "true"], ["false", "true"]] {
            let refused = track_flags_from_headers(&private_header(&repeated));
            assert!(matches!(refused, Err(S3Error::InvalidRequest(_))), "{repeated:?} was taken");
        }
    }

    const PLAIN_BODY: &[u8] = b"a note nobody should read";

    fn encrypted_body() -> Vec<u8> {
        let key = ContentKey::new([0x11; CONTENT_KEY_BYTES]);
        let length = PlaintextLength(PLAIN_BODY.len() as u64);
        let mut encrypted = Vec::new();
        encrypt_payload(&key, &Metadata::default(), PLAIN_BODY, length, &mut encrypted)
            .expect("encrypt");

        encrypted
    }

    // a write to a tape the store shows as private carries the private flag, whatever the upload marked
    #[test]
    fn tape_privacy() {
        let tape = |flags| TapeInfo::new(TapeNumber(1), flags, EpochNumber(10), TrackNumber(1));
        let private = tape(TapeFlags::PRIVATE);
        let public = tape(TapeFlags::NONE);

        assert_eq!(with_tape_privacy(Some(&private), TrackFlags::NONE), TrackFlags::PRIVATE);
        assert_eq!(with_tape_privacy(Some(&public), TrackFlags::NONE), TrackFlags::NONE);
        assert_eq!(with_tape_privacy(Some(&public), TrackFlags::PRIVATE), TrackFlags::PRIVATE);
        assert_eq!(with_tape_privacy(None, TrackFlags::NONE), TrackFlags::NONE);
        assert_eq!(
            with_tape_privacy(Some(&private), TrackFlags::IMMUTABLE),
            TrackFlags::PRIVATE | TrackFlags::IMMUTABLE,
        );
    }

    // a private upload passes only as an encrypted object of its own length, and a public one passes as it is
    #[test]
    fn private_body() {
        let encrypted = encrypted_body();
        let size = encrypted.len() as u64;
        let plain_size = PLAIN_BODY.len() as u64;

        assert!(check_private_body(TrackFlags::PRIVATE, &encrypted, size).is_ok());
        assert!(check_private_body(TrackFlags::NONE, PLAIN_BODY, plain_size).is_ok());
        assert!(matches!(
            check_private_body(TrackFlags::PRIVATE, PLAIN_BODY, plain_size),
            Err(S3Error::InvalidRequest(_))
        ));
        assert!(matches!(
            check_private_body(TrackFlags::PRIVATE, &encrypted, size + 1),
            Err(S3Error::InvalidRequest(_))
        ));
        assert!(matches!(
            check_private_body(TrackFlags::PRIVATE, &[], 0),
            Err(S3Error::InvalidRequest(_))
        ));
    }

    // the head of a private body is read and checked, and a public body stays unread
    #[tokio::test]
    async fn private_head() {
        let encrypted = encrypted_body();
        let size = encrypted.len() as u64;
        let mut private = encrypted.as_slice();
        let mut public = PLAIN_BODY;
        let mut plain = PLAIN_BODY;

        let head = read_private_head(TrackFlags::PRIVATE, size, &mut private).await;
        let unread = read_private_head(TrackFlags::NONE, size, &mut public).await;
        let refused = read_private_head(TrackFlags::PRIVATE, size, &mut plain).await;

        assert_eq!(head.expect("encrypted head"), encrypted[..FIXED_HEADER_BYTES]);
        assert_eq!(private, &encrypted[FIXED_HEADER_BYTES..]);
        assert!(unread.expect("public head").is_empty());
        assert_eq!(public, PLAIN_BODY);
        assert!(matches!(refused, Err(S3Error::InvalidRequest(_))));
    }

    // plain bytes the write engine refused for a private track are a client error, and so is a key too long once encrypted
    #[test]
    fn privacy_errors() {
        let refused = s3_write_error(PrivacyError::PlainBytes.into());
        let landed = s3_write_error(PrivacyError::LandedPlain.into());
        let long = s3_write_error(PrivacyError::NameTooLong { length: MAX_NAME_LEN + 1 }.into());
        let other = s3_write_error(PrivacyError::MissingKey.into());

        assert!(matches!(refused, S3Error::InvalidRequest(_)));
        assert!(matches!(landed, S3Error::InvalidRequest(_)));
        assert!(matches!(long, S3Error::InvalidRequest(_)));
        assert!(matches!(other, S3Error::Internal(_)));
    }

    // a PUT with a copy source is a copy on any tape, and a plain upload is none
    #[test]
    fn copy_refusal() {
        let mut copy = HeaderMap::new();
        copy.insert(COPY_SOURCE_HEADER, HeaderValue::from_static("/bucket/source.txt"));
        let upload = HeaderMap::new();

        assert!(is_copy(&copy));
        assert!(!is_copy(&upload));
        assert!(matches!(refused_copy(), S3Error::NotImplemented(_)));
    }

    const S3_KEY: &str = "notes/2026/plan.txt";
    const PLAIN_NOTE: &[u8] = b"the plan nobody else should read";
    const TAPE_NUMBER: TapeNumber = TapeNumber(1);

    /// One tape's stores, with nothing confirmed and nothing queued
    struct Stores {
        tape: Address,
        store: Arc<TapeStore<MemoryStore>>,
        staging: StagingStore<MemoryStore>,
        pending: PendingTracks,
    }

    fn stores() -> Stores {
        let tape = Address::new_unique();
        let store = Arc::new(TapeStore::new(MemoryStore::new()));
        let staging = StagingStore::try_new(store.clone()).expect("open queue");
        let row = TapeInfo::new(TAPE_NUMBER, TapeFlags::NONE, EpochNumber(100), TrackNumber(0));
        store.put_tape(tape, row).expect("tape row");

        Stores {
            tape,
            store,
            staging,
            pending: PendingTracks::new(),
        }
    }

    /// Index an object under a stored name, as a write that landed and certified
    fn index_object(stores: &Stores, name: &str, etag: Hash) {
        let entry = ObjectListEntry {
            size: StorageUnits::from_bytes(10),
            etag,
            block_time: Some(1),
            slot: Default::default(),
            data_tape: stores.tape,
            tape_number: TAPE_NUMBER,
            track_number: TrackNumber(1),
            track: Address::new_unique(),
            kind: 0,
            content_type: ContentType::Unknown,
        };
        stores
            .store
            .put_object_entry(stores.tape, name.as_bytes(), entry)
            .expect("index entry");
    }

    fn tape_read_key() -> ReadKey {
        TapeKey::generate()
            .derive_read_key()
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    async fn put(
        stores: &Stores,
        names: &StoredNames,
        flags: u64,
        data: Vec<u8>,
        preconditions: &Preconditions,
    ) -> Result<Hash, S3Error> {
        queue_put(
            &stores.store,
            &stores.staging,
            &stores.pending,
            TAPENET_PROFILE,
            stores.tape,
            names,
            ContentType::Unknown,
            flags,
            Bytes::from(data),
            preconditions,
        )
        .await
    }

    /// Queue a plain private body as the gateway does with the tape's key: encrypted
    /// under its S3 key, under its encrypted name
    async fn put_encrypted(
        stores: &Stores,
        read_key: &ReadKey,
        body: &[u8],
        preconditions: &Preconditions,
    ) -> Result<Hash, S3Error> {
        let names = StoredNames::try_new(Some(read_key), S3_KEY, TrackFlags::PRIVATE)?;
        let encrypted =
            encrypt_object(read_key, S3_KEY.as_bytes(), ContentType::TextPlain, body.to_vec())
                .map_err(TapedriveError::from)
                .map_err(s3_write_error)?;

        put(stores, &names, TrackFlags::PRIVATE, encrypted.data, preconditions).await
    }

    fn queued_row(stores: &Stores, name: &str) -> (PendingWrite, Vec<u8>) {
        let write = stores
            .staging
            .entry(stores.tape, name.as_bytes())
            .expect("queue entry")
            .expect("a queued write");
        let bytes = stores
            .staging
            .bytes(stores.tape, name.as_bytes())
            .expect("queued bytes")
            .expect("a queued payload");

        (write, bytes)
    }

    /// Decrypt stored bytes as the object under a plain name, with the SDK's header and range
    fn decrypt_stored(read_key: &ReadKey, name: &str, stored: &[u8]) -> (Vec<u8>, ContentType) {
        let stored_size = StorageUnits::from_bytes(stored.len() as u64);
        let head = &stored[..HEADER_BYTES];
        let header = EncryptedHeader::try_new(read_key, name.as_bytes(), head, stored_size)
            .expect("check the head");
        let meta = header.meta();
        let whole = PlaintextOffset(0)..PlaintextOffset(meta.size.to_bytes());
        let mut range = header.into_range(whole).expect("start the range");
        let span = range.byte_range();
        let fetched = &stored[span.start.0 as usize..span.end.0 as usize];
        let plain = range.decrypt_next(fetched).expect("decrypt the stored bytes");
        range.finish().expect("finish the decrypt");

        (plain, meta.content_type)
    }

    // the queue holds a plain private upload encrypted under its encrypted name, and the SDK decrypts it under the same key and plain name
    #[tokio::test]
    async fn encrypted_put_decrypts() {
        let stores = stores();
        let read_key = tape_read_key();
        let stored_name = read_key.encrypt_name(S3_KEY.as_bytes()).expect("encrypt the key");
        let preconditions = Preconditions::default();

        let etag = put_encrypted(&stores, &read_key, PLAIN_NOTE, &preconditions)
            .await
            .expect("queue the encrypted put");

        let (write, stored) = queued_row(&stores, &stored_name);
        let (plain, content_type) = decrypt_stored(&read_key, S3_KEY, &stored);
        assert_eq!(plain, PLAIN_NOTE);
        assert_eq!(content_type, ContentType::TextPlain);
        assert!(find_subslice(&stored, PLAIN_NOTE).is_none());
        let stored_size = get_encrypted_upload_size(PLAIN_NOTE.len() as u64).expect("encrypted size");
        assert_eq!(stored.len() as u64, stored_size);
        let PendingOp::Put { etag: queued_etag, size, content_type, flags, .. } = write.op else {
            panic!("the encrypted upload should queue a put");
        };
        assert_eq!(queued_etag, etag);
        assert_eq!(size, stored.len() as u64);
        assert_eq!(content_type, ContentType::Unknown);
        assert!(TrackFlags::is_private(flags));
        assert!(stores.staging.entry(stores.tape, S3_KEY.as_bytes()).expect("entry").is_none());
    }

    // the same plain upload queues the same stored bytes and gets the ETag a private write of it stores
    #[tokio::test]
    async fn encrypted_put_repeats() {
        let stores = stores();
        let read_key = tape_read_key();
        let stored_name = read_key.encrypt_name(S3_KEY.as_bytes()).expect("encrypt the key");
        let preconditions = Preconditions::default();
        let expected = private_content_etag(
            TAPENET_PROFILE,
            &read_key,
            S3_KEY.as_bytes(),
            ContentType::TextPlain,
            PLAIN_NOTE.to_vec(),
        )
        .await
        .expect("the etag of a private write");

        let first = put_encrypted(&stores, &read_key, PLAIN_NOTE, &preconditions).await;
        let (_, first_stored) = queued_row(&stores, &stored_name);
        let again = put_encrypted(&stores, &read_key, PLAIN_NOTE, &preconditions).await;
        let (_, again_stored) = queued_row(&stores, &stored_name);
        let changed = put_encrypted(&stores, &read_key, b"another plan", &preconditions).await;

        assert_eq!(first.expect("first put"), expected);
        assert_eq!(again.expect("second put"), expected);
        assert_eq!(first_stored, again_stored);
        assert_ne!(changed.expect("changed put"), expected);
    }

    // a private put takes the place of the public object under its plain name, and a public put of the private one
    #[tokio::test]
    async fn put_replaces_twin() {
        let private_over_public = stores();
        let public_over_private = stores();
        let read_key = tape_read_key();
        let stored_name = read_key.encrypt_name(S3_KEY.as_bytes()).expect("encrypt the key");
        let public = StoredNames::try_new(Some(&read_key), S3_KEY, TrackFlags::NONE).expect("names");
        let preconditions = Preconditions::default();
        index_object(&private_over_public, S3_KEY, Hash([1u8; 32]));
        index_object(&public_over_private, &stored_name, Hash([1u8; 32]));

        put_encrypted(&private_over_public, &read_key, PLAIN_NOTE, &preconditions)
            .await
            .expect("private put");
        put(&public_over_private, &public, TrackFlags::NONE, PLAIN_NOTE.to_vec(), &preconditions)
            .await
            .expect("public put");

        let staging = &private_over_public.staging;
        let tape = private_over_public.tape;
        assert!(staging.is_deleted(tape, S3_KEY.as_bytes()).expect("plain name"));
        assert!(!staging.is_deleted(tape, stored_name.as_bytes()).expect("stored name"));
        let staging = &public_over_private.staging;
        let tape = public_over_private.tape;
        assert!(staging.is_deleted(tape, stored_name.as_bytes()).expect("stored name"));
        let (_, plain) = queued_row(&public_over_private, S3_KEY);
        assert_eq!(plain, PLAIN_NOTE);
    }

    // a put on a tape with no key lands under its S3 key as sent and touches no other name
    #[tokio::test]
    async fn unkeyed_put() {
        let stores = stores();
        let names = StoredNames::try_new(None, S3_KEY, TrackFlags::NONE).expect("names");
        let preconditions = Preconditions::default();

        put(&stores, &names, TrackFlags::NONE, PLAIN_NOTE.to_vec(), &preconditions)
            .await
            .expect("public put");

        let (_, stored) = queued_row(&stores, S3_KEY);
        assert_eq!(stored, PLAIN_NOTE);
        assert_eq!(stores.staging.entries(stores.tape).expect("entries").len(), 1);
    }

    // a create-only private put is refused when its key holds a public object, and nothing is queued
    #[tokio::test]
    async fn conditional_twin() {
        let stores = stores();
        let read_key = tape_read_key();
        let create_only = Preconditions {
            if_none_match: Some("*".to_string()),
            ..Default::default()
        };
        index_object(&stores, S3_KEY, Hash([1u8; 32]));

        let refused = put_encrypted(&stores, &read_key, PLAIN_NOTE, &create_only).await;

        assert!(matches!(refused, Err(S3Error::PreconditionFailed)));
        assert!(stores.staging.entries(stores.tape).expect("entries").is_empty());
    }

    // an encrypted object is its plain size plus the header and a tag per segment
    #[test]
    fn encrypted_sizes() {
        let empty = get_encrypted_upload_size(0).expect("empty");
        let note = get_encrypted_upload_size(PLAIN_NOTE.len() as u64).expect("note");

        assert_eq!(empty, (HEADER_BYTES + TAG_BYTES) as u64);
        assert_eq!(note, empty + PLAIN_NOTE.len() as u64);
    }
}
