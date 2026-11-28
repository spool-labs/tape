//! Reads what an upload's key and headers ask for: key bounds, content type, private mark, copy.

use axum::http::{HeaderMap, header};

use tape_api::instruction::MAX_NAME_LEN;
use tape_core::track::types::TrackFlags;
use tape_core::types::ContentType;

use crate::http::handlers::s3::error::S3Error;

/// An upload marks its object private by sending this header as `true`
const PRIVATE_HEADER: &str = "x-amz-meta-tape-private";

/// A PUT with this header asks for a copy of another object and sends no body
const COPY_SOURCE_HEADER: &str = "x-amz-copy-source";

/// Validate an S3 object key as an on-chain track name: 1..=`MAX_NAME_LEN`
/// bytes. Shared by PutObject and CreateMultipartUpload (both land a named
/// track), so they reject malformed keys identically.
pub fn validate_object_key(key: &str) -> Result<(), S3Error> {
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

pub fn content_type_from_headers(headers: &HeaderMap) -> ContentType {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(ContentType::from_str)
        .unwrap_or(ContentType::Unknown)
}

/// The track flags an upload's headers ask for, shared by PutObject and CreateMultipartUpload
///
/// The private header takes `true` or `false`, once. Any other value is refused,
/// so a mark the gateway can't read never lands as a public object.
pub fn track_flags_from_headers(headers: &HeaderMap) -> Result<u64, S3Error> {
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

/// Whether a PUT asks for a copy of another object or of a part of one
pub fn is_copy(headers: &HeaderMap) -> bool {
    headers.contains_key(COPY_SOURCE_HEADER)
}

/// Build the 501 that answers every copy
pub fn refused_copy() -> S3Error {
    S3Error::NotImplemented("S3 copy is not implemented yet".to_string())
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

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
}
