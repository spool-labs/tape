//! Shared HTTP request-stamping and response-mapping helpers for `HttpApi` and `GatewayApi`.

use std::time::Duration;

use tape_protocol::ApiError;
use tape_protocol::api::{
    AUTHORIZATION_HEADER, OBJECT_NAME_HEADER, REQUEST_ID_HEADER, current_object_name,
    current_read_auth, current_request_id, encode_object_name, format_authorization_header,
};

use crate::body::read_error_text;

/// Stamp the in-scope correlation id (`x-request-id`) on an outbound request.
///
/// A no-op outside a request scope (background sync, repair, votes).
pub(crate) fn stamp_request_id(request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    match current_request_id() {
        Some(id) => request.header(REQUEST_ID_HEADER, id),
        None => request,
    }
}

/// Stamp the in-scope correlation id plus private-read authorization headers
/// (`Authorization: Tapedrive <base64(ReadAuth)>` and `x-tape-object-name`)
/// on an outbound private-read request.
pub(crate) fn stamp_private_read_headers(
    request: reqwest::RequestBuilder,
) -> reqwest::RequestBuilder {
    let request = stamp_request_id(request);

    let request = match current_read_auth() {
        Some(auth) => request.header(AUTHORIZATION_HEADER, format_authorization_header(&auth)),
        None => request,
    };

    match current_object_name() {
        Some(name) => request.header(OBJECT_NAME_HEADER, encode_object_name(&name)),
        None => request,
    }
}

/// The rate limit error for a 429 answer, with any advertised retry delay.
pub(crate) fn rate_limited_error(response: &reqwest::Response) -> ApiError {
    let retry_after = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .map(Duration::from_secs);
    ApiError::RateLimited { retry_after }
}

/// Map a transport-level `reqwest::Error` into an `ApiError`, preserving the error source chain.
pub(crate) fn map_reqwest(e: reqwest::Error) -> ApiError {
    let msg = error_chain(&e);
    if e.is_timeout() {
        ApiError::Timeout
    } else if e.is_connect() {
        ApiError::ConnectionFailed(msg)
    } else {
        ApiError::Other(msg)
    }
}

fn error_chain(e: &dyn std::error::Error) -> String {
    let mut msg = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source {
        msg.push_str(": ");
        msg.push_str(&cause.to_string());
        source = cause.source();
    }
    msg
}

/// Check the HTTP status of a response, mapping non-2xx answers into typed `ApiError`s.
pub(crate) async fn check_status(resp: reqwest::Response) -> Result<reqwest::Response, ApiError> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    match status.as_u16() {
        404 => Err(ApiError::NotFound),
        410 => Err(ApiError::UploadWindowExpired),
        429 => Err(rate_limited_error(&resp)),
        403 => {
            let body = read_error_text(resp).await;
            if body.contains("not responsible") {
                Err(ApiError::NotResponsible)
            } else if body.contains("blacklisted object") {
                Err(ApiError::BlacklistedObject)
            } else if body.contains("not in committee") {
                Err(ApiError::NotInCommittee)
            } else {
                Err(ApiError::ServerError {
                    status: 403,
                    message: body,
                })
            }
        }
        s => {
            let body = read_error_text(resp).await;
            Err(ApiError::ServerError {
                status: s,
                message: body,
            })
        }
    }
}
