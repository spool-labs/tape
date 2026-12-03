//! Serves GetObject and HeadObject on stored names.

use std::net::SocketAddr;

use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};

use tape_core::track::types::CompressedTrack;
use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_protocol::api::with_operator_auth;
use tape_rpc::Rpc;
use tape_store::ops::CredentialOps;
use tape_store_api::Store;

use crate::http::handlers::object::{CachePolicy, ObjectResponseMetadata, read_object_response};
use crate::http::handlers::object::response::object_response_ranged;
use crate::http::handlers::resolve::{self, QueuedObject, Readable, ResolvedObject};
use crate::http::handlers::s3::authz::{Auth, authorize_private_read};
use crate::http::handlers::s3::conditional::{Preconditions, ReadCondition, check_read};
use crate::http::handlers::s3::error::S3Error;
use crate::http::handlers::s3::resolve::parse_bucket;
use crate::http::handlers::s3::response::{
    head_response, head_response_parts, not_modified_response, set_last_modified,
};
use crate::http::handlers::share::{is_private_queued, node_operator_auth, tape_for_track, tape_info};
use crate::http::handlers::track::track_with_pending;
use crate::http::state::AppState;
use crate::meter::{GatewayMeterDecision, MeterCaller};
use super::decrypted::prepare_decrypted_read;

/// The metering identity for an S3 read: the resolved caller IP, plus the
/// access key and its grade when the request was signed. Reading the grade
/// from the store on each request keeps reassignment live without a restart.
pub fn meter_caller<Db: Store, Cluster: Api, Blockchain: Rpc>(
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

pub async fn get_object_impl<Db, Cluster, Blockchain>(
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

    let auth = if track.is_private() {
        node_operator_auth(&state, track.tape, &tape_for_track(&state, &track)?)
    } else {
        None
    };

    // `Range` is honored for every object: single-track objects slice the
    // decoded bytes, multi-track streams decode only the chunks the range
    // touches; see docs/s3-gateway-status.md (Range).
    let mut response = with_operator_auth(
        auth,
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

pub async fn head_object_impl<Db, Cluster, Blockchain>(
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

#[cfg(test)]
mod tests {
    use axum::http::{HeaderValue, header};

    use tape_core::track::types::TrackFlags;
    use tape_core::types::ContentType;
    use tape_crypto::Hash;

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
}
