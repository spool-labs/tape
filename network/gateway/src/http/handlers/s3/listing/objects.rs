//! Handles ListObjects V2 and V1: who may list, the query, one page for the caller, the cursor token.

use axum::response::Response;
use base64::{decode, encode};

use tape_core::tape::TapeFlags;
use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store::ops::TapeOps;
use tape_store::types::TapeInfo;
use tape_store_api::Store;

use crate::http::handlers::s3::authz::{Auth, authorize_private_read, get_read_key};
use crate::http::handlers::s3::error::S3Error;
use crate::http::handlers::s3::resolve::parse_bucket;
use crate::http::handlers::s3::response::xml_ok_response;
use crate::http::handlers::s3::routes::query_value;
use crate::http::handlers::s3::xml::{
    ListObjectsV1, ListObjectsV2, list_objects_v1_body, list_objects_v2_body,
};
use crate::http::state::AppState;
use super::decrypted::list_objects_decrypted;
use super::merged::{MergedListing, list_objects_merged};

/// S3 caps `max-keys` at 1000; requests above this are clamped
const MAX_KEYS_LIMIT: u32 = 1000;

/// A private bucket lists its objects only to a caller who can read them
pub fn authorize_list<Db: Store, Cluster: Api, Blockchain: Rpc>(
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

pub fn list_objects_v2<Db, Cluster, Blockchain>(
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
pub fn list_objects_v1<Db, Cluster, Blockchain>(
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

/// Whether a bucket's objects land private. A tape this gateway hasn't seen counts as private
fn is_private_bucket(info: Option<&TapeInfo>) -> bool {
    info.is_none_or(|info| TapeFlags::is_private(info.flags))
}

/// Decode an S3 `continuation-token` back into the store raw-name cursor. A
/// token that is not valid base64 is rejected as a bad request.
fn decode_continuation_token(token: &str) -> Result<Vec<u8>, S3Error> {
    decode(token).map_err(|_| S3Error::InvalidRequest("invalid continuation-token".into()))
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

/// Encode a store raw-name cursor as the opaque base64 `continuation-token` S3
/// clients echo back to resume a listing.
fn encode_continuation_token(cursor: &[u8]) -> String {
    encode(cursor)
}

#[cfg(test)]
mod tests {
    use tape_core::types::{EpochNumber, TapeNumber, TrackNumber};

    use super::*;

    // a private bucket lists only to a reader, a public one to anyone, an unknown one to no one
    #[test]
    fn private_bucket() {
        let tape = |flags| TapeInfo::new(TapeNumber(1), flags, EpochNumber(10), TrackNumber(1));

        assert!(!is_private_bucket(Some(&tape(TapeFlags::NONE))));
        assert!(!is_private_bucket(Some(&tape(TapeFlags::IMMUTABLE))));
        assert!(is_private_bucket(Some(&tape(TapeFlags::PRIVATE))));
        assert!(is_private_bucket(None));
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
}
