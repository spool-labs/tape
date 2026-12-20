//! Reads a peer's answer body with a limit for each call, so a peer can't
//! fill our memory by sending more than an honest answer holds.
//!
//! ```text
//! refuse an answer whose Content-Length is over the call's limit
//! reserve the claimed length, up to MAX_RESERVE_BYTES
//! read piece by piece, and fail once the body passes the limit
//! ```

use std::mem::size_of;

use bytes::{Bytes, BytesMut};
use tape_api::instruction::MAX_NAME_LEN;
use tape_core::track::types::PackedTrack;
use tape_core::types::StorageUnits;
use tape_crypto::Address;
use tape_protocol::api::{SLICE_BODY_LIMIT, SLICE_BYTES_LIMIT, SYNC_MAX_BYTES, SYNC_MAX_TRACKS};
use tape_protocol::ApiError;

use crate::http_util::map_reqwest;
use crate::watch::{SliceWatch, Watch};

/// Most bytes a body read reserves before any arrive
const MAX_RESERVE_BYTES: usize = 8 * 1024 * 1024;

/// Most bytes of a small answer: a track, a proof, a name, a receipt or an
/// error's text
pub(crate) const SMALL_ANSWER_LIMIT: usize = 1024 * 1024;

/// Most bytes of a share listing answer (matches wincode's 4 MiB default vector cap).
pub(crate) const SHARE_LIST_ANSWER_LIMIT: usize = 4 * 1024 * 1024;

/// Most bytes of a block receipt-bundle answer, sized to hold a full block of ML-DSA-44 receipts.
pub(crate) const BLOCK_ANSWER_LIMIT: usize = 4 * 1024 * 1024;

/// Most bytes of a slice, a window of one, or a repair's sub-chunks
pub(crate) const SLICE_ANSWER_LIMIT: usize = SLICE_BODY_LIMIT + SMALL_ANSWER_LIMIT;

/// Most bytes of a sync answer. The server sends up to the byte budget, and
/// sends its first slice or payload even when that one is over the budget.
pub(crate) const SYNC_ANSWER_LIMIT: usize =
    SYNC_MAX_BYTES.0 as usize + SLICE_BYTES_LIMIT + SYNC_MAX_TRACKS * TRACK_ROOM;

/// Bytes each asked track can add to a sync answer besides its slice: its
/// address and a length in the entries, or its address in the missing list
const TRACK_ROOM: usize = 2 * Address::LEN + size_of::<u64>();

/// Bytes an object in a listing holds besides its name
const OBJECT_ROOM: usize = 256;

/// Most bytes of a track listing that asked for `limit` tracks. The server
/// sends at least one track.
pub(crate) fn get_track_list_limit(limit: u32) -> usize {
    let tracks = (limit as usize).max(1);
    let bytes = tracks.saturating_mul(size_of::<PackedTrack>());
    bytes.saturating_add(SMALL_ANSWER_LIMIT)
}

/// Most bytes of an object listing that asked for `limit` objects. The
/// objects and the common prefixes can each hold up to `limit` names.
pub(crate) fn get_object_list_limit(limit: u32) -> usize {
    let names = (limit as usize).max(1).saturating_mul(2);
    let bytes = names.saturating_mul(MAX_NAME_LEN + OBJECT_ROOM);
    bytes.saturating_add(SMALL_ANSWER_LIMIT)
}

/// Read an answer's body whole, up to `limit` bytes
pub(crate) async fn read_body(resp: reqwest::Response, limit: usize) -> Result<Bytes, ApiError> {
    let ignore = |_: usize| {};
    read_pieces(resp, limit, ignore).await
}

/// Read an answer's body up to `limit` bytes, touching `watch` as each piece
/// arrives
pub(crate) async fn touched_body(
    resp: reqwest::Response,
    limit: usize,
    watch: &Watch,
) -> Result<Bytes, ApiError> {
    let touch = |_: usize| watch.touch();
    read_pieces(resp, limit, touch).await
}

/// Read a slice answer's body up to `limit` bytes, touching `watch` as each
/// piece arrives and telling `slice_watch` how much has arrived when present
pub(crate) async fn read_slice_body(
    resp: reqwest::Response,
    limit: usize,
    watch: &Watch,
    slice_watch: Option<&SliceWatch>,
) -> Result<Bytes, ApiError> {
    let size = StorageUnits::from_bytes(resp.content_length().unwrap_or_default());
    read_pieces(resp, limit, |arrived| {
        watch.touch();
        if let Some(slice_watch) = slice_watch {
            slice_watch(StorageUnits::from_bytes(arrived as u64), size);
        }
    })
    .await
}

/// Read an error answer's text up to `SMALL_ANSWER_LIMIT` bytes, empty when
/// it can't be read
pub(crate) async fn read_error_text(resp: reqwest::Response) -> String {
    match read_body(resp, SMALL_ANSWER_LIMIT).await {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(_) => String::new(),
    }
}

/// Read the body piece by piece, calling `heard` with the bytes read so far
async fn read_pieces<Heard: FnMut(usize)>(
    mut resp: reqwest::Response,
    limit: usize,
    mut heard: Heard,
) -> Result<Bytes, ApiError> {
    let claimed = resp.content_length().unwrap_or_default();
    let claimed = usize::try_from(claimed).unwrap_or(usize::MAX);
    if claimed > limit {
        return Err(get_too_long(limit));
    }
    let mut body = BytesMut::with_capacity(claimed.min(MAX_RESERVE_BYTES));
    while let Some(piece) = resp.chunk().await.map_err(map_reqwest)? {
        if body.len().saturating_add(piece.len()) > limit {
            return Err(get_too_long(limit));
        }
        body.extend_from_slice(&piece);
        heard(body.len());
    }
    Ok(body.freeze())
}

fn get_too_long(limit: usize) -> ApiError {
    ApiError::Serialization(format!("answer body is over {limit} bytes"))
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    /// An answer that claims a body near `u64::MAX` bytes and sends three
    const HUGE_CLAIM: &[u8] =
        b"HTTP/1.1 200 OK\r\nContent-Length: 18446744073709551613\r\n\r\nabc";

    /// An answer with no length that sends ten bytes, then closes
    const TEN_BYTES: &[u8] =
        b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n0123456789";

    /// Serve one raw answer to the first request, and give its URL
    async fn serve_once(answer: &'static [u8]) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("http://{}/", listener.local_addr().expect("addr"));
        let serve = async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut request = [0u8; 1024];
            let _ = socket.read(&mut request).await;
            socket.write_all(answer).await.expect("answer");
        };
        tokio::spawn(serve);
        url
    }

    async fn get(url: &str) -> reqwest::Response {
        tape_peer_tls::install_default_provider();
        let client = reqwest::Client::new();
        client.get(url).send().await.expect("headers")
    }

    // an answer that claims more than the limit fails before any body is
    // read or reserved
    #[tokio::test]
    async fn huge_content_length() {
        let resp = get(&serve_once(HUGE_CLAIM).await).await;

        let body = read_body(resp, SLICE_ANSWER_LIMIT).await;

        assert!(matches!(body, Err(ApiError::Serialization(_))), "{body:?}");
    }

    // a huge claim under a large limit reserves at most MAX_RESERVE_BYTES,
    // and the read fails once the peer closes early
    #[tokio::test]
    async fn huge_claim_under_limit() {
        let resp = get(&serve_once(HUGE_CLAIM).await).await;

        let body = read_body(resp, usize::MAX).await;

        assert!(body.is_err(), "{body:?}");
    }

    // a body with no length fails once its bytes pass the limit
    #[tokio::test]
    async fn body_over_limit() {
        let resp = get(&serve_once(TEN_BYTES).await).await;

        let body = read_body(resp, 9).await;

        assert!(matches!(body, Err(ApiError::Serialization(_))), "{body:?}");
    }

    // a body at the limit reads whole
    #[tokio::test]
    async fn body_at_limit() {
        let resp = get(&serve_once(TEN_BYTES).await).await;

        let body = read_body(resp, 10).await.expect("body");

        assert_eq!(&body[..], b"0123456789");
    }

    // a listing's limit grows with the tracks or names it asked for
    #[test]
    fn list_limits() {
        let track = size_of::<PackedTrack>();
        let name = MAX_NAME_LEN + OBJECT_ROOM;

        assert_eq!(get_track_list_limit(0), track + SMALL_ANSWER_LIMIT);
        assert_eq!(get_track_list_limit(10), 10 * track + SMALL_ANSWER_LIMIT);
        assert_eq!(get_object_list_limit(10), 20 * name + SMALL_ANSWER_LIMIT);
    }
}
