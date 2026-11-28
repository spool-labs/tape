//! Reads an upload's body: declared size, signed digest, framing, buffering whole, the producer task's outcome.

use std::io;

use axum::body::{Body, Bytes, to_bytes};
use axum::http::{HeaderMap, header};
use tokio::io::AsyncReadExt;
use tokio::task::{JoinError, JoinHandle};

use crate::http::handlers::s3::error::S3Error;
use crate::http::handlers::s3::sigv4::{verify_signed_body, ChunkSigning, SignedPayloadHash};
use super::chunked::{object_reader, BodyFraming};

/// Header carrying the decoded object size for an `aws-chunked` streaming upload.
const AMZ_DECODED_CONTENT_LENGTH: &str = "x-amz-decoded-content-length";

/// The object size the request declares, or `None` when it declares none
///
/// `aws-chunked` uploads must send it in `x-amz-decoded-content-length`; any
/// other body declares it in a non-empty `Content-Length`.
pub fn declared_object_size(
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
pub fn signed_digest(signed_payload: &SignedPayloadHash) -> Result<Option<[u8; 32]>, S3Error> {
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
pub async fn buffer_put_body(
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

/// How this request's body has to be read, given what it signed.
///
/// A sentinel promising per-chunk signatures must arrive with the chain the
/// auth middleware derived; without it the request never verified as
/// signed-streaming.
pub fn body_framing(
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

/// Map a failed body-producer task (de-framer / copier) to its client-facing
/// error, or `None` when the producer finished cleanly.
pub fn body_producer_error(producer_result: Result<io::Result<()>, JoinError>) -> Option<S3Error> {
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

/// Stop a body producer whose bytes nothing will read, and join it
pub async fn stop_producer(producer: JoinHandle<io::Result<()>>) {
    producer.abort();
    // A producer that finished first may still report why its body broke off.
    if let Ok(Err(error)) = producer.await {
        tracing::debug!(%error, "s3 request body producer stopped");
    }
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

/// Buffer a request body into memory, bounded by `max_bytes`.
async fn buffer_object_body(body: Body, max_bytes: usize) -> Result<Bytes, S3Error> {
    to_bytes(body, max_bytes).await.map_err(|_| {
        S3Error::EntityTooLarge(format!("object body exceeds the maximum of {max_bytes} bytes"))
    })
}

/// Parse a `u64` byte count from a request header.
fn parse_byte_count(headers: &HeaderMap, name: &str) -> Option<u64> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use crate::http::handlers::s3::sigv4::ChunkVerification;
    use super::*;

    fn chunk_chain() -> ChunkVerification {
        ChunkVerification {
            signing_key: vec![0u8; 32],
            date: "20130524T000000Z".to_string(),
            scope: "20130524/us-east-1/s3/aws4_request".to_string(),
            seed_signature: "0".repeat(64),
        }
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
}
