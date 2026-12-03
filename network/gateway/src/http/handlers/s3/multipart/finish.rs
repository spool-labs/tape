//! Handles CompleteMultipartUpload: validates, answers at once, writes in a detached task.

use std::sync::Arc;

use axum::body::Bytes;
use axum::http::HeaderMap;
use axum::response::Response;
use tokio::spawn;
use tokio::task::spawn_blocking;

use tape_core::types::ContentType;
use tape_crypto::Hash;
use tape_crypto::address::Address;
use tape_privacy::encrypt::object::encrypt_object;
use tape_protocol::Api;
use tape_protocol::api::{current_request_id, with_request_id};
use tape_rpc::Rpc;
use tape_store_api::Store;

use crate::http::handlers::s3::authz::{
    Auth, WriteOp, WritePermit, authorize_multipart_read, authorize_write,
};
use crate::http::handlers::s3::conditional::Preconditions;
use crate::http::handlers::s3::error::S3Error;
use crate::http::handlers::s3::resolve::parse_bucket;
use crate::http::handlers::s3::stored_names::StoredNames;
use crate::http::handlers::s3::upload::landing::{
    check_queue_budget, enqueue_put, land_stream, max_object_size, stream_object,
    stream_threshold,
};
use crate::http::handlers::s3::upload::private::{
    get_encrypted_upload_size, get_encryption_keys, read_private_head,
};
use crate::http::handlers::s3::write::S3WriteContext;
use crate::http::handlers::s3::write_error::s3_write_error;
use crate::http::handlers::s3::xml::{
    complete_multipart_upload_element, parse_complete_multipart_upload,
};
use crate::http::handlers::auth::with_tape_privacy;
use crate::http::handlers::track::tape_with_pending;
use crate::http::request_id::next_request_id;
use crate::http::state::AppState;
use super::registry::{self, Answer, Registration};
use super::requests::{require_upload_id, require_write_ctx};
use super::upload_state::{self, CompletedPartRef, ValidatedUpload};

/// `POST /{bucket}/{key}?uploadId=..` -> CompleteMultipartUpload
///
/// Validates the client's part list against the staged parts, then answers 200
/// at once and writes in a detached task, the way S3 does: the body keeps the
/// connection open with whitespace and ends with the result or an `<Error>`.
/// An object that fits one track is concatenated and queued for the drain, and
/// a larger one streams onto segment tracks straight from the stored parts. A
/// retried Complete joins the write that runs or gets the answer of the one
/// that landed.
pub async fn complete_multipart_upload<Db, Cluster, Blockchain>(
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
    if let Some(outcome) = registry::attach(&upload_id, bucket, &key, principal) {
        return Ok(registry::waiting_response(outcome));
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
    let mut upload = upload_state::validate(
        store,
        &upload_id,
        bucket,
        &key,
        &requested,
        max_object_bytes,
        principal,
    )?;
    upload.flags = with_tape_privacy(tape_with_pending(state, bucket)?.as_ref(), upload.flags);
    let names = StoredNames::try_new(state.encryption_keys.get(bucket), &key, upload.flags)?;

    // On a tape whose encryption key this gateway holds, a private upload's parts are plain and
    // the write encrypts them. Any other private object is whole here, so one that is no encrypted
    // object is refused before any queue or write.
    let is_encrypted_here = get_encryption_keys(state, bucket, upload.flags).is_some();
    if !is_encrypted_here {
        let mut assembled = upload_state::part_reader(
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

    let answer = match registry::register(&upload_id, bucket, &key, principal) {
        Registration::Started(answer) => answer,
        Registration::Joined(outcome) => {
            permit.refund(state);
            return Ok(registry::waiting_response(outcome));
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
    registry::track(&upload_id, task);
    Ok(registry::waiting_response(outcome))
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
    registry::finish(&upload_id, answer, element, is_landed);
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
        if let Err(error) = upload_state::mark_write_attempt(store.as_ref(), upload_id) {
            permit.refund(state);
            return Err(error);
        }
    }
    let reader = upload_state::part_reader(store.clone(), upload_id.to_string(), upload.parts.clone());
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

    let hashed = upload_state::hash_object(store.clone(), upload_id.to_string(), upload).await;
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
    let data = match upload_state::read_object(state.context.store.as_ref(), upload_id, upload) {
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

    let info = match tape_with_pending(state, bucket) {
        Ok(Some(info)) => info,
        Ok(None) => {
            permit.refund(state);
            return Err(S3Error::NoSuchBucket);
        }
        Err(error) => {
            permit.refund(state);
            return Err(S3Error::from(error));
        }
    };
    let read_key = match keys.read_key(&info) {
        Ok(read_key) => read_key,
        Err(error) => {
            permit.refund(state);
            return Err(s3_write_error(error.into()));
        }
    };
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
    if let Err(error) = upload_state::remove(state.context.store.as_ref(), upload_id) {
        tracing::warn!(?error, "s3 CompleteMultipartUpload: failed to drop upload state");
    }
}
