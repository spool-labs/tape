//! Handles every multipart request short of CompleteMultipartUpload.

use std::sync::Arc;

use axum::body::Body;
use axum::http::HeaderMap;
use axum::response::Response;

use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store_api::Store;

use crate::http::handlers::s3::accounting;
use crate::http::handlers::s3::authz::{Auth, WriteOp, authorize_multipart_read, authorize_write};
use crate::http::handlers::s3::error::S3Error;
use crate::http::handlers::s3::resolve::parse_bucket;
use crate::http::handlers::s3::response::{delete_response, upload_part_response, xml_ok_response};
use crate::http::handlers::s3::routes::query_value;
use crate::http::handlers::s3::sigv4::{ChunkSigning, SignedPayloadHash};
use crate::http::handlers::s3::stored_names::StoredNames;
use crate::http::handlers::s3::upload::body::{
    body_framing, body_producer_error, declared_object_size, signed_digest, stop_producer,
};
use crate::http::handlers::s3::upload::chunked::object_reader;
use crate::http::handlers::s3::upload::headers::{
    content_type_from_headers, is_copy, refused_copy, track_flags_from_headers,
    validate_object_key,
};
use crate::http::handlers::s3::upload::landing::{max_object_size, settle};
use crate::http::handlers::s3::write::S3WriteContext;
use crate::http::handlers::s3::write_error::write_not_implemented;
use crate::http::handlers::s3::xml::{
    PartEntry, UploadEntry, initiate_multipart_upload_body, list_multipart_uploads_body,
    list_parts_body,
};
use crate::http::handlers::auth::with_tape_privacy;
use crate::http::handlers::track::tape_with_pending;
use crate::http::state::AppState;
use super::upload_state::{self, MIN_PART_SIZE, PartLimits};

/// S3 caps `max-parts` (and a single ListParts page) at 1000
const MAX_PARTS_LIMIT: u32 = 1000;

/// `SlowDown` retry hint when a principal is at its concurrent-multipart budget.
const MULTIPART_BUDGET_RETRY_AFTER_SECS: u64 = 1;

/// `POST /{bucket}/{key}?uploads` -> CreateMultipartUpload
///
/// Mints an opaque upload id bound to `(bucket, key)` and records the object's
/// content type. No tracks are written until CompleteMultipartUpload.
pub async fn create_multipart_upload<Db, Cluster, Blockchain>(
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
    if let Some(keys) = state.encryption_keys.get(bucket) {
        let landing = with_tape_privacy(tape_with_pending(state, bucket)?.as_ref(), flags);
        StoredNames::try_new(Some(keys), &key, landing)?;
    }

    // Authorization chokepoint.
    let permit = authorize_write(state, auth, bucket, &key, WriteOp::CreateMultipart, 0).await?;
    let principal = permit.owner();

    // An upload stages its parts on this gateway's disk until it completes, so
    // a disk with no room for one part refuses the upload up front.
    if let Err(error) = upload_state::check_room(staging_room(state), MIN_PART_SIZE as u64) {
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
        if upload_state::count_open_uploads(store, principal)? as u64 >= limit as u64 {
            return Ok(None);
        }
        upload_state::create_upload(store, bucket, key.clone(), content_type, flags, principal).map(Some)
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
pub async fn upload_part<Db, Cluster, Blockchain>(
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
    upload_state::check_part_number(part_number)?;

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
    if let Err(error) = upload_state::check_room(limits.room, declared) {
        permit.refund(state);
        return Err(error);
    }
    let (reader, producer) = object_reader(body, framing);
    let staged = upload_state::stage_part(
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
                upload_state::discard_part(store, &upload_id, staged);
                Err(error)
            }
            None => upload_state::publish_part(store, &upload_id, bucket, &key, principal, staged, signed),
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
pub fn list_parts<Db, Cluster, Blockchain>(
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

    let listing = upload_state::list_parts(store, &upload_id, bucket, &key, principal)?;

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

/// `GET /{bucket}?uploads` -> ListMultipartUploads
///
/// Lists the bucket's in-flight multipart uploads (key, upload id, initiation
/// time) in a single untruncated page.
pub fn list_multipart_uploads<Db, Cluster, Blockchain>(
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
    for upload in upload_state::list_uploads(store, bucket, principal)? {
        uploads.push(UploadEntry {
            key: upload.key,
            upload_id: upload.upload_id,
            initiated: upload.initiated,
        });
    }

    Ok(xml_ok_response(list_multipart_uploads_body(&bucket_label, &uploads)))
}

/// `DELETE /{bucket}/{key}?uploadId=..` -> AbortMultipartUpload
///
/// Discards the buffered parts for the upload id and returns `204 No Content`.
/// Aborting another tenant's in-flight upload deletes durable state, so it
/// passes the write chokepoint and `upload_state::abort` additionally requires the
/// caller to own the upload.
pub async fn abort_multipart_upload<Db, Cluster, Blockchain>(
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
    match upload_state::abort(store, &upload_id, bucket, &key, permit.owner()) {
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

/// Borrow the delegate write context.
pub fn require_write_ctx<'state, Db, Cluster, Blockchain>(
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
pub fn require_upload_id(query: Option<&str>) -> Result<String, S3Error> {
    query_value(query, "uploadId")
        .filter(|upload_id| !upload_id.is_empty())
        .ok_or_else(|| S3Error::InvalidRequest("missing uploadId".into()))
}

/// Disk the store has left for staged multipart parts, or `None` when it cannot tell
fn staging_room<Db, Cluster, Blockchain>(state: &AppState<Db, Cluster, Blockchain>) -> Option<u64>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let volumes = state.context.store.inner().inner().disk_volumes().ok()?;
    upload_state::staging_room(&volumes, state.context.config.store.min_free_bytes)
}
