//! Routes each S3 request to its handler: the router, the thin handlers it registers, the query-string lookups.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{ConnectInfo, Extension, Path, RawQuery, State};
use axum::http::HeaderMap;
use axum::middleware::from_fn_with_state;
use axum::response::Response;
use axum::routing::get;

use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store_api::Store;

use crate::http::handlers::object::range_header;
use crate::http::state::AppState;
use super::authz::Auth;
use super::bucket::{create_bucket, delete_bucket, head_bucket, list_buckets};
use super::conditional::Preconditions;
use super::delete::{delete_object_impl, delete_objects};
use super::error::S3Error;
use super::listing::objects::{authorize_list, list_objects_v1, list_objects_v2};
use super::multipart::finish::complete_multipart_upload;
use super::multipart::requests::{
    abort_multipart_upload, create_multipart_upload, list_multipart_uploads, list_parts,
    upload_part,
};
use super::read::object::{get_object_impl, head_object_impl, meter_caller};
use super::resolve::parse_bucket;
use super::response::{delete_response, xml_ok_response};
use super::sigv4::{
    query_param, sigv4_auth, verify_signed_body, ChunkSigning, SigV4Verifier, SignedPayloadHash,
};
use super::upload::put::put_object_impl;
use super::xml::location_constraint_body;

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

/// Look up a raw query parameter by exact name, returning its percent-decoded
/// value. Matches the first occurrence; a bare flag (`?key`) yields `""`.
pub fn query_value(query: Option<&str>, key: &str) -> Option<String> {
    query_param(query?, key)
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

/// Build the `NotImplemented` error for an operation that is scaffolded but not
/// yet wired up.
fn not_implemented(operation: &str) -> S3Error {
    S3Error::NotImplemented(format!("S3 {operation} is not implemented yet"))
}

#[cfg(test)]
mod tests {
    use super::*;

    // param matching honors exact value and bare flags
    #[test]
    fn parameter_match() {
        assert!(has_query_param(Some("list-type=2"), "list-type", Some("2")));
        assert!(!has_query_param(Some("list-type=1"), "list-type", Some("2")));
        assert!(has_query_param(Some("uploads"), "uploads", None));
        assert!(has_query_param(Some("uploadId=abc"), "uploadId", None));
        assert!(!has_query_param(None, "uploads", None));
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
}
