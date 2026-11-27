//! Serves GET and HEAD of a private object by its plain S3 key
//!
//! A tape stores a private object as an encrypted file under the encrypted
//! form of its S3 key. When this gateway holds the tape's encryption key and
//! the caller passes the private-read check, a read by the plain key fetches
//! stored bytes through the gateway's ranged read and opens them here. The
//! index, the write queue, the ETag and the node fetches stay on stored names
//! and stored bytes.

use std::fmt::Display;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Error;
use axum::body::{Body, Bytes, to_bytes};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures::stream::{Stream, StreamExt};
use tape_core::share::ShareToken;
use tape_core::track::types::{CompressedTrack, TrackFlags};
use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_privacy::file::header::HEADER_BYTES;
use tape_privacy::file::types::PlaintextOffset;
use tape_protocol::Api;
use tape_protocol::api::with_share_token;
use tape_rpc::Rpc;
use tape_sdk::privacy::errors::PrivacyError;
use tape_sdk::privacy::object_opener::ObjectOpener;
use tape_sdk::privacy::range_opener::RangeOpener;
use tape_sdk::privacy::read_key::ReadKey;
use tape_store::error::TapeStoreError;
use tape_store_api::Store;

use crate::http::error::RouteError;
use crate::http::handlers::object::{
    CachePolicy, ObjectResponseMetadata, ranged_object_headers, read_object_response,
    resolve_range,
};
use crate::http::handlers::resolve::Readable;
use crate::http::handlers::share::{node_share_token, tape_for_track};
use crate::http::state::AppState;
use crate::meter::MeterCaller;
use super::authz::{Auth, get_opening_key};
use super::conditional::Preconditions;
use super::error::S3Error;
use super::opening_stream::open_stream;
use super::response::set_last_modified;
use super::routes::{conditional_read_answer, resolve_readable};
use super::stored_names::StoredNames;

/// A GET or HEAD by plain key that is ready to answer
///
/// Its conditional headers are weighed and the head of its encrypted file is
/// checked, so its status and its headers are final. It holds what opens the
/// body of a GET, and nothing when the conditional headers answered the read.
pub struct OpenedRead {
    status: StatusCode,
    headers: HeaderMap,
    body: Option<OpenedBody>,
}

impl OpenedRead {
    /// Answer a HEAD with the status and the headers, and fetch nothing more
    pub fn into_head(self) -> Response {
        (self.status, self.headers).into_response()
    }

    /// Answer a GET: fetch the stored bytes that hold the range and open them into the body
    pub async fn into_response<Db, Cluster, Blockchain>(
        self,
        state: &AppState<Db, Cluster, Blockchain>,
        caller: &MeterCaller,
    ) -> Result<Response, S3Error>
    where
        Db: Store + 'static,
        Cluster: Api + 'static,
        Blockchain: Rpc + 'static,
    {
        let Some(body) = self.body else {
            return Ok((self.status, self.headers).into_response());
        };

        let is_empty = body.window.start == body.window.end;
        let opener = body.opener.into_range(body.window).map_err(unopened)?;
        let span = opener.stored_range();
        let fetched = body.source.fetch(state, caller, span.start.0..span.end.0).await?;
        let stored = fetched.into_data_stream();

        respond(self.status, self.headers, opener, stored, is_empty).await
    }
}

/// Prepare a GET or HEAD by plain key of the opened object the key holds
///
/// Prepares nothing unless this gateway holds the tape's encryption key, the
/// caller passes the private-read check, and the tape holds an object under
/// the key's encrypted name. The request is then served as a gateway with no
/// key for the tape serves it.
///
/// The head of the encrypted file is fetched and checked here, before any
/// header is sent.
pub async fn prepare_opened_read<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    caller: &MeterCaller,
    tape: Address,
    key: &str,
    range: Option<&str>,
    preconditions: &Preconditions,
) -> Result<Option<OpenedRead>, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let Some(read_key) = get_opening_key(state, auth, tape) else {
        return Ok(None);
    };
    let Some(object) = find_private_object(state, read_key, tape, key)? else {
        return Ok(None);
    };
    if let Some(answer) = conditional_read_answer(preconditions, &object.readable)? {
        let (answer, _) = answer.into_parts();
        return Ok(Some(OpenedRead {
            status: answer.status,
            headers: answer.headers,
            body: None,
        }));
    }

    let source = StoredSource::try_new(state, tape, &object)?;
    let head = source.read_head(state, caller, object.readable.size()).await?;
    let checked = plan_read(read_key, key, &head, &object.readable, range)?;
    let body = OpenedBody {
        opener: checked.opener,
        window: checked.window,
        source,
    };

    Ok(Some(OpenedRead {
        status: checked.status,
        headers: checked.headers,
        body: Some(body),
    }))
}

/// What opens the body of a GET: the checked head, the plain bytes to send and their stored source
struct OpenedBody {
    opener: ObjectOpener,
    window: Range<PlaintextOffset>,
    source: StoredSource,
}

/// An object found under the encrypted form of an S3 key
struct PrivateObject {
    /// The tape stores the object under this encrypted name
    stored_name: String,
    /// The stored name resolves to this queue entry or index row
    readable: Readable,
    /// The track behind an index row, and none for a queue entry
    track: Option<CompressedTrack>,
}

/// Find the object a tape holds under the encrypted form of an S3 key
fn find_private_object<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    read_key: &ReadKey,
    tape: Address,
    key: &str,
) -> Result<Option<PrivateObject>, S3Error> {
    // A public write to the key lands under the key, and a private one under its twin.
    let names = StoredNames::try_new(Some(read_key), key, TrackFlags::NONE)?;
    let Some(stored_name) = names.twin else {
        return Ok(None);
    };

    match resolve_readable(state, tape, &stored_name) {
        Ok((readable, track)) => Ok(Some(PrivateObject {
            stored_name,
            readable,
            track,
        })),
        Err(S3Error::NoSuchKey) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The stored bytes of a private object come from the write queue or from nodes
enum StoredSource {
    /// The write queue holds the whole encrypted file
    Queued(Bytes),
    /// Nodes hold the file, and the gateway's ranged read fetches it
    Track(Box<StoredTrack>),
}

/// The track of a private object, and the share token its fetches present to nodes
struct StoredTrack {
    address: Address,
    track: CompressedTrack,
    token: Option<ShareToken>,
}

impl StoredSource {
    /// Find where the stored bytes of a private object come from
    fn try_new<Db: Store, Cluster: Api, Blockchain: Rpc>(
        state: &AppState<Db, Cluster, Blockchain>,
        tape: Address,
        object: &PrivateObject,
    ) -> Result<Self, S3Error> {
        let resolved = match &object.readable {
            Readable::Queued(_) => return Self::try_queued(state, tape, &object.stored_name),
            Readable::Track(resolved) => resolved,
        };
        let track = object.track.ok_or(S3Error::NoSuchKey)?;
        let token = match track.is_private() {
            true => node_share_token(state, &track, &tape_for_track(state, &track)?),
            false => None,
        };

        Ok(Self::Track(Box::new(StoredTrack {
            address: resolved.track_address,
            track,
            token,
        })))
    }

    /// Take the encrypted file of a queued object out of the write queue
    fn try_queued<Db: Store, Cluster: Api, Blockchain: Rpc>(
        state: &AppState<Db, Cluster, Blockchain>,
        tape: Address,
        stored_name: &str,
    ) -> Result<Self, S3Error> {
        let queued = state.staging.bytes(tape, stored_name.as_bytes());
        let bytes = queued.map_err(queue_error)?.ok_or(S3Error::NoSuchKey)?;

        Ok(Self::Queued(Bytes::from(bytes)))
    }

    /// Fetch the head of the encrypted file, or all of a file shorter than a head
    async fn read_head<Db, Cluster, Blockchain>(
        &self,
        state: &AppState<Db, Cluster, Blockchain>,
        caller: &MeterCaller,
        stored_size: u64,
    ) -> Result<Bytes, S3Error>
    where
        Db: Store + 'static,
        Cluster: Api + 'static,
        Blockchain: Rpc + 'static,
    {
        let end = stored_size.min(HEADER_BYTES as u64);
        if end == 0 {
            return Ok(Bytes::new());
        }

        let body = self.fetch(state, caller, 0..end).await?;
        to_bytes(body, HEADER_BYTES).await.map_err(head_error)
    }

    /// Fetch one stored byte range of the encrypted file
    async fn fetch<Db, Cluster, Blockchain>(
        &self,
        state: &AppState<Db, Cluster, Blockchain>,
        caller: &MeterCaller,
        range: Range<u64>,
    ) -> Result<Body, S3Error>
    where
        Db: Store + 'static,
        Cluster: Api + 'static,
        Blockchain: Rpc + 'static,
    {
        match self {
            Self::Queued(bytes) => Ok(Body::from(slice_stored(bytes, range))),
            Self::Track(stored) => fetch_track_range(state, stored, caller, range).await,
        }
    }
}

/// Cut a stored byte range out of a queued file, held to the bytes the queue has
fn slice_stored(bytes: &Bytes, range: Range<u64>) -> Bytes {
    let held = bytes.len() as u64;
    let end = range.end.min(held);
    let start = range.start.min(end);

    bytes.slice(start as usize..end as usize)
}

/// Fetch one stored byte range of a track's object through the gateway's ranged read
///
/// The ranged read answers with headers for the stored bytes, which are
/// dropped, and with a body that carries the range. It meters the caller for
/// what it decodes.
async fn fetch_track_range<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    stored: &StoredTrack,
    caller: &MeterCaller,
    range: Range<u64>,
) -> Result<Body, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let metadata = ObjectResponseMetadata {
        content_type: ContentType::Unknown,
        filename: None,
        cache: CachePolicy::Private,
    };
    let header = format!("bytes={}-{}", range.start, range.end.saturating_sub(1));

    // Holds the seconds to wait when the meter refuses the read, and zero otherwise.
    let retry_after_secs = AtomicU64::new(0);
    let rate_limited = |retry_after: Duration| {
        retry_after_secs.store(retry_after.as_secs().max(1), Ordering::Relaxed);
        StatusCode::SERVICE_UNAVAILABLE.into_response()
    };
    let read = read_object_response(
        state.clone(),
        stored.address,
        stored.track,
        metadata,
        StatusCode::OK,
        caller,
        Some(header),
        rate_limited,
    );
    let response = with_share_token(stored.token, read).await.map_err(to_fetch_error)?;

    let retry_after_seconds = retry_after_secs.load(Ordering::Relaxed);
    if retry_after_seconds > 0 {
        return Err(S3Error::SlowDown {
            retry_after_seconds,
        });
    }
    if response.status() != StatusCode::PARTIAL_CONTENT {
        let status = response.status();
        return Err(S3Error::Internal(format!(
            "ranged read of stored bytes answered {status}"
        )));
    }

    Ok(response.into_body())
}

/// What the head of a stored file settles about a read
///
/// The window is the plain bytes the body carries: the range asked for, or
/// the whole object.
struct CheckedHead {
    status: StatusCode,
    headers: HeaderMap,
    opener: ObjectOpener,
    window: Range<PlaintextOffset>,
}

/// Check the head of a stored file and work out what a read by plain key answers
///
/// The size and the range are in plain bytes, and the content type is the one
/// sealed in the file. The ETag and the modified time are the stored row's.
/// A range is resolved as a public read resolves it: one range is honored, a
/// list of ranges or a malformed one gets the whole object, and one past the
/// end is refused with the plain size.
fn plan_read(
    read_key: &ReadKey,
    key: &str,
    head: &[u8],
    readable: &Readable,
    range: Option<&str>,
) -> Result<CheckedHead, S3Error> {
    let stored_size = StorageUnits::from_bytes(readable.size());
    let opener =
        ObjectOpener::try_new(read_key, key.as_bytes(), head, stored_size).map_err(unopened)?;
    let opened = opener.opened();
    let total = opened.size.to_bytes();
    let range = resolve_range(range, total)?;

    let metadata = ObjectResponseMetadata {
        content_type: opened.content_type,
        filename: None,
        cache: CachePolicy::Private,
    };
    let etag = readable.etag();
    let (status, mut headers) =
        ranged_object_headers(range, total, &metadata, etag, StatusCode::OK)?;
    set_last_modified(&mut headers, readable.last_modified());

    let window = match range {
        Some(range) => PlaintextOffset(range.start)..PlaintextOffset(range.end),
        None => PlaintextOffset(0)..PlaintextOffset(total),
    };
    Ok(CheckedHead {
        status,
        headers,
        opener,
        window,
    })
}

/// Build the answer of an opened GET from the stored bytes of its range
///
/// The body opens the stored bytes as they arrive and ends in an error when a
/// segment fails or the stored bytes stop early, so the connection aborts.
async fn respond<Stored, Failure>(
    status: StatusCode,
    headers: HeaderMap,
    opener: RangeOpener,
    stored: Stored,
    is_empty: bool,
) -> Result<Response, S3Error>
where
    Stored: Stream<Item = Result<Bytes, Failure>> + Send + Unpin + 'static,
    Failure: Display + 'static,
{
    let plain = open_stream(stored, opener);
    if !is_empty {
        return Ok((status, headers, Body::from_stream(plain)).into_response());
    }

    // No byte follows the headers of an empty object, so its one tag is checked ahead of them.
    let mut plain = Box::pin(plain);
    if let Some(Err(error)) = plain.next().await {
        return Err(S3Error::from(error));
    }
    Ok((status, headers).into_response())
}

/// The answer to a read of an object whose stored bytes this gateway's key does not open
fn unopened(error: PrivacyError) -> S3Error {
    S3Error::InvalidRequest(format!(
        "the object stored under this key does not open with the bucket's encryption key: {error}"
    ))
}

/// A ranged read refuses a range past the stored bytes, which a caller who asked in plain bytes can't act on
fn to_fetch_error(error: RouteError) -> S3Error {
    match error {
        RouteError::RangeNotSatisfiable(stored_size) => S3Error::Internal(format!(
            "stored object holds {stored_size} bytes, fewer than its head and its row say"
        )),
        RouteError::NotFound
        | RouteError::BadRequest(_)
        | RouteError::Forbidden(_)
        | RouteError::Gone
        | RouteError::BadGateway(_)
        | RouteError::Internal(_) => S3Error::from(error),
    }
}

fn head_error(error: Error) -> S3Error {
    S3Error::Internal(format!("read the head of the stored object: {error}"))
}

fn queue_error(error: TapeStoreError) -> S3Error {
    S3Error::Internal(format!("read the queued object: {error}"))
}

#[cfg(test)]
mod tests {
    use std::future::{IntoFuture, ready};
    use std::sync::Arc;

    use axum::Router;
    use axum::extract::State;
    use axum::http::header;
    use axum::routing::get;
    use futures::stream;
    use tape_crypto::Hash;
    use tape_privacy::file::TAG_BYTES;
    use tape_privacy::segment::types::DEFAULT_SEGMENT_BYTES;
    use tape_sdk::keys::operator::TapeOperator;
    use tape_sdk::keys::tape_key::TapeKey;
    use tape_sdk::privacy::sealed_object::seal_object;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::spawn;
    use tokio::sync::Notify;
    use tokio::time::timeout;

    use crate::http::handlers::resolve::QueuedObject;
    use super::*;

    const KEY: &str = "notes/2026/ledger.bin";
    const OTHER_KEY: &str = "notes/2026/other.bin";
    const SEGMENT: usize = DEFAULT_SEGMENT_BYTES.0 as usize;
    const STORED_SEGMENT: usize = SEGMENT + TAG_BYTES;

    /// The tests seal this many bytes: two full segments and a short one
    const PLAIN_BYTES: usize = 2 * SEGMENT + 4_321;

    const ETAG: Hash = Hash([7u8; 32]);
    const BLOCK_TIME: i64 = 1_255_369_830;
    const HTTP_DATE: &str = "Mon, 12 Oct 2009 17:50:30 GMT";

    /// A client gives up on a connection that stays silent this long
    const SILENCE_TIMEOUT: Duration = Duration::from_secs(10);

    /// A raw HTTP response head ends with this
    const HEAD_END: &[u8] = b"\r\n\r\n";

    /// A private object as its tape stores it, with the key and the plain bytes behind it
    struct Stored {
        read_key: ReadKey,
        plain: Vec<u8>,
        sealed: Bytes,
    }

    impl Stored {
        /// Seal a payload of `PLAIN_BYTES` under `KEY` as a JPEG
        async fn new() -> Self {
            Self::with_plain(payload()).await
        }

        async fn with_plain(plain: Vec<u8>) -> Self {
            let read_key = TapeKey::generate()
                .derive_read_key()
                .expect("derive the read key")
                .expect("a cassette gives a read key");
            let name = KEY.as_bytes();
            let sealed = seal_object(&read_key, name, ContentType::ImageJpeg, plain.clone())
                .await
                .expect("seal the object");

            Self {
                read_key,
                plain,
                sealed: Bytes::from(sealed.data),
            }
        }

        /// The row a queued write of the stored bytes resolves to
        fn row(&self) -> Readable {
            Readable::Queued(QueuedObject {
                size: self.sealed.len() as u64,
                content_type: ContentType::Unknown,
                etag: ETAG,
                block_time: BLOCK_TIME,
                flags: TrackFlags::PRIVATE,
            })
        }

        fn head(&self) -> Bytes {
            slice_stored(&self.sealed, 0..HEADER_BYTES as u64)
        }

        fn plan(&self, range: Option<&str>) -> Result<CheckedHead, S3Error> {
            plan_read(&self.read_key, KEY, &self.head(), &self.row(), range)
        }

        /// Answer a GET of the object from `stored`, which stands for the tape's bytes
        async fn get(&self, stored: &Bytes, range: Option<&str>) -> Result<Response, S3Error> {
            let read = self.plan(range)?;
            let is_empty = read.window.start == read.window.end;
            let opener = read.opener.into_range(read.window).map_err(unopened)?;
            let span = opener.stored_range();
            let fetched = slice_stored(stored, span.start.0..span.end.0);
            let frames = stream::iter([Ok::<Bytes, RouteError>(fetched)]);

            respond(read.status, read.headers, opener, frames, is_empty).await
        }
    }

    fn payload() -> Vec<u8> {
        let mut plain = Vec::with_capacity(PLAIN_BYTES);
        for at in 0..PLAIN_BYTES {
            plain.push((at * 31 % 251) as u8);
        }

        plain
    }

    fn header_text(headers: &HeaderMap, name: header::HeaderName) -> String {
        let value = headers.get(name).expect("the header");

        value.to_str().expect("header text").to_string()
    }

    async fn body_bytes(response: Response) -> Result<Bytes, Error> {
        to_bytes(response.into_body(), usize::MAX).await
    }

    /// Serve one opened GET whose second stored segment was changed after it was sealed
    ///
    /// The changed segment is held back until `go_on` is notified, so the
    /// headers and the first segment are sent ahead of the failure.
    async fn serve_changed(State(go_on): State<Arc<Notify>>) -> Result<Response, S3Error> {
        let stored = Stored::new().await;
        let mut changed = stored.sealed.to_vec();
        changed[HEADER_BYTES + STORED_SEGMENT + 7] ^= 0x01;
        let changed = Bytes::from(changed);
        let first = changed.slice(HEADER_BYTES..HEADER_BYTES + STORED_SEGMENT);
        let rest = changed.slice(HEADER_BYTES + STORED_SEGMENT..);
        let held_back = async move {
            go_on.notified().await;
            Ok::<Bytes, RouteError>(rest)
        };
        let sent_first = stream::once(ready(Ok(first)));
        let frames = sent_first.chain(stream::once(held_back));

        let read = stored.plan(None)?;
        let opener = read.opener.into_range(read.window).map_err(unopened)?;
        respond(read.status, read.headers, opener, Box::pin(frames), false).await
    }

    /// Find where the body of a raw HTTP response starts, once its head is in
    fn find_body(received: &[u8]) -> Option<usize> {
        for at in 0..received.len() {
            if received[at..].starts_with(HEAD_END) {
                return Some(at + HEAD_END.len());
            }
        }

        None
    }

    /// Read a raw HTTP response until its head is in, and return where its body starts
    async fn read_head(client: &mut TcpStream, received: &mut Vec<u8>) -> usize {
        let mut buffer = [0u8; 4096];
        loop {
            if let Some(body_start) = find_body(received) {
                return body_start;
            }

            let read = timeout(SILENCE_TIMEOUT, client.read(&mut buffer)).await;
            let read = read.expect("the head should arrive").expect("read");
            assert!(read > 0, "the connection closed ahead of the head");
            received.extend_from_slice(&buffer[..read]);
        }
    }

    // a whole read answers 200 with the plain size, the sealed content type, the stored row's ETag and no caching
    #[tokio::test]
    async fn whole_object() {
        let stored = Stored::new().await;

        let response = stored.get(&stored.sealed, None).await.expect("answer");

        let headers = response.headers().clone();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(header_text(&headers, header::CONTENT_LENGTH), PLAIN_BYTES.to_string());
        assert_eq!(header_text(&headers, header::CONTENT_TYPE), "image/jpeg");
        assert_eq!(header_text(&headers, header::ETAG), format!("\"{ETAG}\""));
        assert_eq!(header_text(&headers, header::CACHE_CONTROL), "private, no-store");
        assert_eq!(header_text(&headers, header::LAST_MODIFIED), HTTP_DATE);
        assert_eq!(header_text(&headers, header::ACCEPT_RANGES), "bytes");
        assert!(!headers.contains_key(header::CONTENT_RANGE));
        assert_eq!(body_bytes(response).await.expect("body"), stored.plain);
    }

    // a range across a segment edge answers 206 in plain bytes and fetches the two stored segments it touches
    #[tokio::test]
    async fn range_across_segments() {
        let stored = Stored::new().await;
        let (first, last) = (SEGMENT - 100, SEGMENT + 899);
        let range = format!("bytes={first}-{last}");

        let read = stored.plan(Some(&range)).expect("plan");
        let opener = read.opener.into_range(read.window).expect("start the range");
        let response = stored.get(&stored.sealed, Some(&range)).await.expect("answer");

        let span = opener.stored_range();
        let headers = response.headers().clone();
        assert_eq!(span.start.0, HEADER_BYTES as u64);
        assert_eq!(span.end.0, (HEADER_BYTES + 2 * STORED_SEGMENT) as u64);
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(header_text(&headers, header::CONTENT_LENGTH), "1000");
        assert_eq!(
            header_text(&headers, header::CONTENT_RANGE),
            format!("bytes {first}-{last}/{PLAIN_BYTES}")
        );
        assert_eq!(header_text(&headers, header::CACHE_CONTROL), "private, no-store");
        assert_eq!(body_bytes(response).await.expect("body"), stored.plain[first..=last]);
    }

    // a suffix range and an open-ended one answer the last bytes, from the last stored segment alone
    #[tokio::test]
    async fn last_bytes() {
        let stored = Stored::new().await;
        let tail_start = PLAIN_BYTES - 500;
        let open_ended = format!("bytes={tail_start}-");

        let read = stored.plan(Some("bytes=-500")).expect("plan");
        let opener = read.opener.into_range(read.window).expect("start the range");
        let suffix = stored.get(&stored.sealed, Some("bytes=-500")).await.expect("suffix");
        let open = stored.get(&stored.sealed, Some(&open_ended)).await.expect("open-ended");

        let span = opener.stored_range();
        let content_range = format!("bytes {tail_start}-{}/{PLAIN_BYTES}", PLAIN_BYTES - 1);
        assert_eq!(span.start.0, (HEADER_BYTES + 2 * STORED_SEGMENT) as u64);
        assert_eq!(span.end.0, stored.sealed.len() as u64);
        for response in [suffix, open] {
            let headers = response.headers().clone();
            assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
            assert_eq!(header_text(&headers, header::CONTENT_RANGE), content_range);
            assert_eq!(body_bytes(response).await.expect("body"), stored.plain[tail_start..]);
        }
    }

    // a list of ranges and a malformed range get the whole object, as a public read gives them
    #[tokio::test]
    async fn unusable_ranges() {
        let stored = Stored::new().await;

        for range in ["bytes=0-9,20-29", "bytes=abc", "items=0-9"] {
            let response = stored.get(&stored.sealed, Some(range)).await.expect("answer");

            assert_eq!(response.status(), StatusCode::OK, "{range}");
            assert_eq!(body_bytes(response).await.expect("body"), stored.plain, "{range}");
        }
    }

    // a range that starts at or past the plain size is refused with the plain size, and one that ends past it is cut
    #[tokio::test]
    async fn range_past_end() {
        let stored = Stored::new().await;
        let at_end = format!("bytes={PLAIN_BYTES}-");
        let inside_stored = format!("bytes={}-", stored.sealed.len() - 1);
        let long = format!("bytes={}-{}", PLAIN_BYTES - 10, PLAIN_BYTES + 99);

        let refused = stored.plan(Some(&at_end));
        let stored_terms = stored.plan(Some(&inside_stored));
        let cut = stored.get(&stored.sealed, Some(&long)).await.expect("answer");

        let plain_size = PLAIN_BYTES as u64;
        assert!(matches!(refused, Err(S3Error::InvalidRange(size)) if size == plain_size));
        assert!(matches!(stored_terms, Err(S3Error::InvalidRange(size)) if size == plain_size));
        assert_eq!(cut.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(body_bytes(cut).await.expect("body"), stored.plain[PLAIN_BYTES - 10..]);
    }

    // an empty object answers 200 with no bytes, refuses any range, and fails ahead of its headers when its tag is changed
    #[tokio::test]
    async fn empty_object() {
        let stored = Stored::with_plain(Vec::new()).await;
        let mut changed = stored.sealed.to_vec();
        changed[HEADER_BYTES] ^= 0x01;

        let whole = stored.get(&stored.sealed, None).await.expect("answer");
        let ranged = stored.plan(Some("bytes=0-"));
        let broken = stored.get(&Bytes::from(changed), None).await;

        assert_eq!(whole.status(), StatusCode::OK);
        assert_eq!(header_text(whole.headers(), header::CONTENT_LENGTH), "0");
        assert!(body_bytes(whole).await.expect("body").is_empty());
        assert!(matches!(ranged, Err(S3Error::InvalidRange(0))));
        assert!(matches!(broken, Err(S3Error::Internal(_))));
    }

    // a head that is no encrypted file of this key and this name is refused before any header
    #[tokio::test]
    async fn unopened_head() {
        let stored = Stored::new().await;
        let other = Stored::new().await;
        let row = stored.row();
        let head = stored.head();
        let plain_bytes = vec![0x42u8; HEADER_BYTES];

        let other_key = plan_read(&other.read_key, KEY, &head, &row, None);
        let other_name = plan_read(&stored.read_key, OTHER_KEY, &head, &row, None);
        let unsealed = plan_read(&stored.read_key, KEY, &plain_bytes, &row, None);
        let short = plan_read(&stored.read_key, KEY, &head[..HEADER_BYTES - 1], &row, None);
        let no_bytes = plan_read(&stored.read_key, KEY, &[], &row, None);

        for refused in [other_key, other_name, unsealed, short, no_bytes] {
            assert!(matches!(refused, Err(S3Error::InvalidRequest(_))));
        }
    }

    // a changed segment sends the headers and the segments ahead of it, then ends the body in an error
    #[tokio::test]
    async fn failed_segment() {
        let stored = Stored::new().await;
        let mut changed = stored.sealed.to_vec();
        changed[HEADER_BYTES + STORED_SEGMENT + 7] ^= 0x01;

        let response = stored.get(&Bytes::from(changed), None).await.expect("headers");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            header_text(response.headers(), header::CONTENT_LENGTH),
            PLAIN_BYTES.to_string()
        );
        assert!(body_bytes(response).await.is_err());
    }

    // a queued file shorter than the range asked of it gives the bytes it has, and never panics
    #[test]
    fn short_queue() {
        let bytes = Bytes::from_static(b"0123456789");

        assert_eq!(slice_stored(&bytes, 2..6), Bytes::from_static(b"2345"));
        assert_eq!(slice_stored(&bytes, 8..200), Bytes::from_static(b"89"));
        assert!(slice_stored(&bytes, 50..60).is_empty());
    }

    // a ranged read's refusal of a stored range becomes a server error, and its other refusals keep their meaning
    #[test]
    fn fetch_errors() {
        let past_end = to_fetch_error(RouteError::RangeNotSatisfiable(128));
        let missing = to_fetch_error(RouteError::NotFound);
        let removed = to_fetch_error(RouteError::Gone);

        assert!(matches!(past_end, S3Error::Internal(_)));
        assert!(matches!(missing, S3Error::NoSuchKey));
        assert!(matches!(removed, S3Error::Removed));
    }

    // over a real connection, a segment that fails after the headers went out closes the connection short of its Content-Length, with no byte of the changed segment sent
    #[tokio::test]
    async fn aborted_connection() {
        let go_on = Arc::new(Notify::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("local address");
        let app = Router::new()
            .route("/", get(serve_changed))
            .with_state(go_on.clone());
        let server = spawn(axum::serve(listener, app).into_future());
        let mut client = TcpStream::connect(address).await.expect("connect");
        let request = b"GET / HTTP/1.1\r\nhost: gateway\r\n\r\n";
        client.write_all(request).await.expect("send the request");

        let mut received = Vec::new();
        let body_start = read_head(&mut client, &mut received).await;
        go_on.notify_one();
        // The read ends when the server closes, with or without a reset.
        let closed = timeout(SILENCE_TIMEOUT, client.read_to_end(&mut received)).await;
        server.abort();

        let head = String::from_utf8_lossy(&received[..body_start]).to_ascii_lowercase();
        let body = &received[body_start..];
        assert!(closed.is_ok(), "the server should close the connection");
        assert!(head.starts_with("http/1.1 200"));
        assert!(head.contains(&format!("content-length: {PLAIN_BYTES}")));
        assert!(body.len() <= SEGMENT);
        assert!(payload().starts_with(body));
    }
}
