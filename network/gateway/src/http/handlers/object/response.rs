use axum::body::Bytes;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_core::types::ContentType;
use tape_crypto::Hash;
use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_store::ops::ObjectMetadataOps;

use crate::http::error::RouteError;
use crate::http::handlers::store_error;
use crate::http::state::AppState;

/// How long clients may reuse the response before asking again
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CachePolicy {
    /// Track-addressed content never changes under its URL
    Immutable,
    /// Name-addressed content can be rewritten, so revalidate often
    Revalidate { max_age_secs: u64 },
    /// The decrypted bytes of a private object stay out of every cache
    Private,
}

/// Default revalidation window for name-addressed responses; the string
/// form below must spell the same number.
pub const DEFAULT_SITE_MAX_AGE_SECS: u64 = 60;

/// A named response downloads as an attachment; a nameless one renders
/// inline, which is how the site route serves pages.
#[derive(Clone, Debug)]
pub struct ObjectResponseMetadata {
    pub content_type: ContentType,
    pub filename: Option<Vec<u8>>,
    pub cache: CachePolicy,
}

pub fn object_response_metadata<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    track_addr: Address,
) -> Result<ObjectResponseMetadata, RouteError> {
    let metadata = state
        .context
        .store
        .get_object_metadata(track_addr)
        .map_err(store_error)?;

    let content_type = metadata
        .as_ref()
        .map(|metadata| metadata.content_type)
        .unwrap_or(ContentType::Unknown);
    let filename = metadata
        .and_then(|metadata| (!metadata.name.is_empty()).then_some(metadata.name));

    Ok(ObjectResponseMetadata {
        content_type,
        filename,
        cache: CachePolicy::Immutable,
    })
}

/// A resolved half-open byte range `[start, end)` for a `Range` request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
}

impl ByteRange {
    pub fn len(&self) -> u64 {
        self.end - self.start
    }
}

/// Outcome of resolving a `Range` header against an object of `total` bytes.
pub enum RangeOutcome {
    /// No usable range (absent, multi-range, or malformed) — serve the full object.
    Full,
    /// A single satisfiable range.
    Satisfiable(ByteRange),
    /// A syntactically valid but unsatisfiable range — respond `416`.
    Unsatisfiable,
}

/// Resolve a `Range` header value (`bytes=...`) against `total` object bytes. Only
/// a single byte range is honored; multi-range or malformed specs fall back to
/// `Full` (serve the whole object, which HTTP permits).
pub fn parse_range(header: &str, total: u64) -> RangeOutcome {
    let Some(spec) = header.trim().strip_prefix("bytes=") else {
        return RangeOutcome::Full;
    };
    if spec.contains(',') {
        return RangeOutcome::Full;
    }
    let Some((raw_start, raw_end)) = spec.split_once('-') else {
        return RangeOutcome::Full;
    };
    let (raw_start, raw_end) = (raw_start.trim(), raw_end.trim());

    if total == 0 {
        return RangeOutcome::Unsatisfiable;
    }

    if raw_start.is_empty() {
        // Suffix range `bytes=-N`: the last N bytes.
        let Ok(suffix) = raw_end.parse::<u64>() else {
            return RangeOutcome::Full;
        };
        if suffix == 0 {
            return RangeOutcome::Unsatisfiable;
        }
        return RangeOutcome::Satisfiable(ByteRange {
            start: total.saturating_sub(suffix),
            end: total,
        });
    }

    let Ok(start) = raw_start.parse::<u64>() else {
        return RangeOutcome::Full;
    };
    if start >= total {
        return RangeOutcome::Unsatisfiable;
    }
    // HTTP's end is inclusive; clamp to the object and convert to half-open.
    let end = if raw_end.is_empty() {
        total
    } else {
        let Ok(end_inclusive) = raw_end.parse::<u64>() else {
            return RangeOutcome::Full;
        };
        end_inclusive.saturating_add(1).min(total)
    };
    if end <= start {
        return RangeOutcome::Unsatisfiable;
    }
    RangeOutcome::Satisfiable(ByteRange { start, end })
}

/// Resolve a raw `Range` header against `total` object bytes: `None` to serve
/// the whole object, a single satisfiable range, or the `416` error.
pub fn resolve_range(
    header: Option<&str>,
    total: u64,
) -> Result<Option<ByteRange>, RouteError> {
    match header.map_or(RangeOutcome::Full, |header| parse_range(header, total)) {
        RangeOutcome::Full => Ok(None),
        RangeOutcome::Satisfiable(range) => Ok(Some(range)),
        RangeOutcome::Unsatisfiable => Err(RouteError::RangeNotSatisfiable(total)),
    }
}

/// The status line and headers for an optionally-ranged object response:
/// the serve status with the full length, or `206` with the ranged length
/// and `Content-Range`. Only an `OK` response is ever range-served.
pub fn ranged_object_headers(
    range: Option<ByteRange>,
    total: u64,
    metadata: &ObjectResponseMetadata,
    etag: Hash,
    status: StatusCode,
) -> Result<(StatusCode, HeaderMap), RouteError> {
    match range {
        None => Ok((status, object_headers(total, metadata, etag)?)),
        Some(range) => {
            let mut headers = object_headers(range.len(), metadata, etag)?;
            headers.insert(header::CONTENT_RANGE, content_range_header(range, total)?);
            Ok((StatusCode::PARTIAL_CONTENT, headers))
        }
    }
}

/// Build the read response for fully-decoded object `bytes`, honoring a single
/// `Range` (slice + `206 Partial Content`), serving the whole object, or
/// rejecting an unsatisfiable range (`416`). Single-track objects only — the
/// bytes are already in memory, so the slice is free.
pub fn object_response_ranged(
    bytes: Vec<u8>,
    metadata: &ObjectResponseMetadata,
    etag: Hash,
    range_header: Option<&str>,
    status: StatusCode,
) -> Result<Response, RouteError> {
    let total = bytes.len() as u64;
    // A non-OK body, like a site's 404 page, is served whole; honoring a
    // range there would relabel the error as partial content.
    let range = if status == StatusCode::OK {
        resolve_range(range_header, total)?
    } else {
        None
    };
    let (status, headers) = ranged_object_headers(range, total, metadata, etag, status)?;
    let body = match range {
        // Zero-copy slice: `Bytes::from` takes ownership and `slice` is a refcount.
        Some(range) => Bytes::from(bytes).slice(range.start as usize..range.end as usize),
        None => Bytes::from(bytes),
    };
    Ok((status, headers, body).into_response())
}

/// The raw `Range` header value, when present and readable.
pub fn range_header(headers: &HeaderMap) -> Option<&str> {
    headers.get(header::RANGE).and_then(|value| value.to_str().ok())
}

/// The `Content-Range` header for a satisfied range: `bytes start-end/total`
/// with HTTP's inclusive end.
pub fn content_range_header(
    range: ByteRange,
    total: u64,
) -> Result<HeaderValue, RouteError> {
    HeaderValue::from_str(&format!("bytes {}-{}/{total}", range.start, range.end - 1))
        .map_err(|error| RouteError::Internal(format!("content range header: {error}")))
}

const IMMUTABLE_CACHE_CONTROL: &str = "public, max-age=31536000, immutable";
const DEFAULT_REVALIDATE_CACHE_CONTROL: &str = "public, max-age=60, must-revalidate";
const PRIVATE_CACHE_CONTROL: &str = "private, no-store";

pub fn object_headers(
    content_length: u64,
    metadata: &ObjectResponseMetadata,
    etag: Hash,
) -> Result<HeaderMap, RouteError> {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(metadata.content_type.to_str()),
    );
    headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&content_length.to_string())
            .map_err(|error| RouteError::Internal(format!("content length header: {error}")))?,
    );
    headers.insert(header::ETAG, etag_header(etag)?);
    headers.insert(header::CACHE_CONTROL, cache_control_header(metadata.cache));
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    // Tape content is typed by whoever wrote it; the browser must not
    // second-guess that type into something that renders.
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    if let Some(filename) = metadata.filename.as_deref() {
        headers.insert(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_str(&content_disposition(filename)).map_err(|error| {
                RouteError::Internal(format!("content disposition header: {error}"))
            })?,
        );
    }

    Ok(headers)
}

/// The quoted strong ETag header for an object's commitment hash
pub fn etag_header(etag: Hash) -> Result<HeaderValue, RouteError> {
    HeaderValue::from_str(&format!("\"{etag}\""))
        .map_err(|error| RouteError::Internal(format!("etag header: {error}")))
}

/// The Cache-Control header for a cache policy
pub fn cache_control_header(cache: CachePolicy) -> HeaderValue {
    match cache {
        CachePolicy::Immutable => HeaderValue::from_static(IMMUTABLE_CACHE_CONTROL),
        // The default window is the common case; serve it without a format.
        CachePolicy::Revalidate {
            max_age_secs: DEFAULT_SITE_MAX_AGE_SECS,
        } => HeaderValue::from_static(DEFAULT_REVALIDATE_CACHE_CONTROL),
        CachePolicy::Revalidate { max_age_secs } => {
            HeaderValue::from_str(&format!("public, max-age={max_age_secs}, must-revalidate"))
                .unwrap_or_else(|_| HeaderValue::from_static(DEFAULT_REVALIDATE_CACHE_CONTROL))
        }
        CachePolicy::Private => HeaderValue::from_static(PRIVATE_CACHE_CONTROL),
    }
}

fn content_disposition(filename: &[u8]) -> String {
    format!("attachment; filename*=UTF-8''{}", encode_rfc5987(filename))
}

// RFC 5987 encoding for the Content-Disposition `filename*` parameter.
fn encode_rfc5987(value: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(value.len());
    for &byte in value {
        match byte {
            b'0'..=b'9'
            | b'A'..=b'Z'
            | b'a'..=b'z'
            | b'!'
            | b'#'
            | b'$'
            | b'&'
            | b'+'
            | b'-'
            | b'.'
            | b'^'
            | b'_'
            | b'`'
            | b'|'
            | b'~' => out.push(byte as char),
            _ => {
                out.push('%');
                out.push(HEX[(byte >> 4) as usize] as char);
                out.push(HEX[(byte & 0x0f) as usize] as char);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use axum::http::header;
    use tape_core::types::ContentType;
    use tape_crypto::Hash;

    use super::{CachePolicy, ObjectResponseMetadata, object_headers};

    #[test]
    fn object_headers_include_encoded_filename() {
        let metadata = ObjectResponseMetadata {
            content_type: ContentType::TextPlain,
            filename: Some(b"reports/june final.txt".to_vec()),
            cache: CachePolicy::Immutable,
        };

        let headers = object_headers(42, &metadata, Hash::default()).unwrap();

        assert_eq!(
            headers
                .get(header::CONTENT_DISPOSITION)
                .and_then(|value| value.to_str().ok()),
            Some("attachment; filename*=UTF-8''reports%2Fjune%20final.txt")
        );
    }

    // every object response forbids type sniffing
    #[test]
    fn nosniff_always() {
        let metadata = ObjectResponseMetadata {
            content_type: ContentType::Unknown,
            filename: None,
            cache: CachePolicy::Immutable,
        };

        let headers = object_headers(1, &metadata, Hash::default()).unwrap();

        assert_eq!(
            headers
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .and_then(|value| value.to_str().ok()),
            Some("nosniff")
        );
    }

    // a nameless response renders inline and revalidates instead of caching
    #[test]
    fn object_headers_skip_empty_metadata_filename() {
        let metadata = ObjectResponseMetadata {
            content_type: ContentType::Unknown,
            filename: None,
            cache: CachePolicy::Revalidate { max_age_secs: 60 },
        };

        let headers = object_headers(42, &metadata, Hash::default()).unwrap();

        assert!(headers.get(header::CONTENT_DISPOSITION).is_none());
        assert_eq!(
            headers
                .get(header::CACHE_CONTROL)
                .and_then(|value| value.to_str().ok()),
            Some("public, max-age=60, must-revalidate")
        );
    }

    #[test]
    fn parse_range_variants() {
        use super::{ByteRange, RangeOutcome, parse_range};

        // Inclusive HTTP end becomes a half-open `[start, end)`.
        assert!(matches!(
            parse_range("bytes=0-99", 1000),
            RangeOutcome::Satisfiable(ByteRange { start: 0, end: 100 })
        ));
        // Open-ended runs to the object end.
        assert!(matches!(
            parse_range("bytes=500-", 1000),
            RangeOutcome::Satisfiable(ByteRange { start: 500, end: 1000 })
        ));
        // Suffix range is the last N bytes.
        assert!(matches!(
            parse_range("bytes=-200", 1000),
            RangeOutcome::Satisfiable(ByteRange { start: 800, end: 1000 })
        ));
        // The end clamps to the object size.
        assert!(matches!(
            parse_range("bytes=0-9999", 1000),
            RangeOutcome::Satisfiable(ByteRange { start: 0, end: 1000 })
        ));
        // start at/after the end is unsatisfiable -> 416.
        assert!(matches!(parse_range("bytes=1000-", 1000), RangeOutcome::Unsatisfiable));
        // Malformed, multi-range, and non-`bytes` units fall back to the full object.
        assert!(matches!(parse_range("bytes=abc", 1000), RangeOutcome::Full));
        assert!(matches!(parse_range("bytes=0-1,4-5", 1000), RangeOutcome::Full));
        assert!(matches!(parse_range("items=0-1", 1000), RangeOutcome::Full));
    }
}
