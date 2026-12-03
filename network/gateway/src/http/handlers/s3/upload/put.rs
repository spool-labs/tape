//! Handles PutObject: plain or encrypted here, queued or streamed.

use std::io::Cursor;

use axum::body::{Body, Bytes};
use axum::http::HeaderMap;
use axum::response::Response;
use tokio::io::AsyncReadExt;
use tokio::task::spawn_blocking;

use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::Hash;
use tape_crypto::address::Address;
use tape_privacy::encrypt::object::encrypt_object;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store_api::Store;

use crate::encryption_keys::TapeKeys;
use crate::http::handlers::s3::authz::{Auth, WriteOp, authorize_write};
use crate::http::handlers::s3::conditional::Preconditions;
use crate::http::handlers::s3::error::S3Error;
use crate::http::handlers::s3::resolve::parse_bucket;
use crate::http::handlers::s3::response::put_response;
use crate::http::handlers::s3::sigv4::{ChunkSigning, SignedPayloadHash};
use crate::http::handlers::s3::stored_names::StoredNames;
use crate::http::handlers::s3::write::S3WriteContext;
use crate::http::handlers::s3::write_error::{s3_write_error, write_not_implemented};
use crate::http::handlers::auth::with_tape_privacy;
use crate::http::handlers::track::tape_with_pending;
use crate::http::state::AppState;
use super::body::{
    body_framing, buffer_put_body, declared_object_size, signed_digest, stop_producer,
};
use super::chunked::{object_reader, DigestCheck};
use super::headers::{
    content_type_from_headers, is_copy, refused_copy, track_flags_from_headers,
    validate_object_key,
};
use super::landing::{
    check_queue_budget, enqueue_put, land_stream, max_object_size, stream_object,
    stream_threshold,
};
use super::private::{
    check_private_body, get_encrypted_upload_size, get_encryption_keys, read_private_head,
};

pub async fn put_object_impl<Db, Cluster, Blockchain>(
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
    let flags = with_tape_privacy(tape_with_pending(&state, tape)?.as_ref(), marked);
    let keys = state.encryption_keys.get(tape);
    let names = StoredNames::try_new(keys, &key, flags)?;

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
    let info = match tape_with_pending(state, tape) {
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

#[cfg(test)]
mod tests {
    use tape_core::tape::TapeFlags;
    use tape_core::track::types::TrackFlags;
    use tape_core::types::{EpochNumber, TapeNumber, TrackNumber};
    use tape_store::types::TapeInfo;

    use super::*;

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
}
