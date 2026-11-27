//! Opens the stored bytes of a private object into plaintext, one checked segment at a time

use std::fmt::Display;

use axum::body::Bytes;
use futures::stream::{self, Stream, StreamExt};
use tape_privacy::file::TAG_BYTES;
use tape_privacy::segment::types::DEFAULT_SEGMENT_BYTES;
use tape_sdk::privacy::errors::PrivacyError;
use tape_sdk::privacy::range_opener::RangeOpener;

use crate::http::error::RouteError;

/// The opener takes stored bytes in pieces of one sealed segment and its tag
///
/// A piece of this size completes one segment, so the stream holds one
/// segment of plaintext at a time however large the stored frames are.
const PIECE_BYTES: usize = DEFAULT_SEGMENT_BYTES.0 as usize + TAG_BYTES;

/// Open the stored bytes of one range into a stream of plaintext
///
/// `stored` gives the bytes of `opener.stored_range()` in order, in frames of
/// any size. A segment gives its plaintext only after its check passes. A
/// segment that fails, a stored stream that fails and stored bytes that stop
/// early each end the stream with an error. A response body built from the
/// stream then aborts its connection, so a reader never takes a cut answer for
/// a whole one.
pub fn open_stream<Stored, Failure>(
    stored: Stored,
    opener: RangeOpener,
) -> impl Stream<Item = Result<Bytes, RouteError>> + Send + 'static
where
    Stored: Stream<Item = Result<Bytes, Failure>> + Send + Unpin + 'static,
    Failure: Display + 'static,
{
    let opening = Opening {
        stored,
        opener: Some(opener),
        frame: Bytes::new(),
    };

    stream::unfold(opening, next_plain)
}

/// One open in progress: the stored stream, the opener, and the stored frame being fed
///
/// The opener is gone once the stream has ended, with or without an error.
struct Opening<Stored> {
    stored: Stored,
    opener: Option<RangeOpener>,
    frame: Bytes,
}

impl<Stored, Failure> Opening<Stored>
where
    Stored: Stream<Item = Result<Bytes, Failure>> + Unpin,
    Failure: Display,
{
    /// Take the next stored frame, and report whether the stored stream went on
    async fn take_frame(&mut self) -> Result<bool, RouteError> {
        match self.stored.next().await {
            Some(Ok(frame)) => {
                self.frame = frame;
                Ok(true)
            }
            Some(Err(error)) => Err(RouteError::BadGateway(format!("stored bytes: {error}"))),
            None => Ok(false),
        }
    }

    /// Feed one piece of the frame to the opener and return the plaintext it completes
    fn open_piece(&mut self) -> Result<Bytes, RouteError> {
        let Some(opener) = self.opener.as_mut() else {
            return Ok(Bytes::new());
        };
        let piece_bytes = self.frame.len().min(PIECE_BYTES);
        let piece = self.frame.split_to(piece_bytes);
        let plain = opener.open_next(&piece).map_err(to_route_error)?;

        Ok(Bytes::from(plain))
    }

    /// End the open once the stored stream is done, which fails when stored bytes are missing
    fn finish(&mut self) -> Result<(), RouteError> {
        match self.opener.take() {
            Some(opener) => opener.finish().map_err(to_route_error),
            None => Ok(()),
        }
    }

    /// Find the next plaintext the stored bytes complete, or nothing at the end of a whole range
    async fn step(&mut self) -> Result<Option<Bytes>, RouteError> {
        loop {
            if self.frame.is_empty() && !self.take_frame().await? {
                self.finish()?;
                return Ok(None);
            }

            let plain = self.open_piece()?;
            if !plain.is_empty() {
                return Ok(Some(plain));
            }
        }
    }
}

/// Yield the next plaintext of an open, an error that ends it, or nothing once it is over
async fn next_plain<Stored, Failure>(
    mut opening: Opening<Stored>,
) -> Option<(Result<Bytes, RouteError>, Opening<Stored>)>
where
    Stored: Stream<Item = Result<Bytes, Failure>> + Unpin,
    Failure: Display,
{
    opening.opener.as_ref()?;

    match opening.step().await {
        Ok(Some(plain)) => Some((Ok(plain), opening)),
        Ok(None) => None,
        Err(error) => {
            tracing::warn!(%error, "s3 opened read stopped before its last byte");
            opening.opener = None;
            Some((Err(error), opening))
        }
    }
}

fn to_route_error(error: PrivacyError) -> RouteError {
    RouteError::BadGateway(format!("open stored bytes: {error}"))
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use tape_core::types::{ContentType, StorageUnits};
    use tape_privacy::file::header::HEADER_BYTES;
    use tape_privacy::file::types::PlaintextOffset;
    use tape_sdk::keys::operator::TapeOperator;
    use tape_sdk::keys::tape_key::TapeKey;
    use tape_sdk::privacy::object_opener::ObjectOpener;
    use tape_sdk::privacy::read_key::ReadKey;
    use tape_sdk::privacy::sealed_object::seal_object;

    use super::*;

    const NAME: &[u8] = b"notes/2026/ledger.bin";
    const SEGMENT: usize = DEFAULT_SEGMENT_BYTES.0 as usize;

    /// The tests seal this many bytes: two full segments and a short one
    const PLAIN_BYTES: usize = 2 * SEGMENT + 4_321;

    /// A stored frame of this size splits inside every tag
    const SPLIT_TAG: usize = PIECE_BYTES - TAG_BYTES / 2;

    type Frame = Result<Bytes, RouteError>;

    fn read_key() -> ReadKey {
        TapeKey::generate()
            .derive_read_key()
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    fn payload() -> Vec<u8> {
        let mut bytes = Vec::with_capacity(PLAIN_BYTES);
        for at in 0..PLAIN_BYTES {
            bytes.push((at * 31 % 251) as u8);
        }

        bytes
    }

    async fn seal(key: &ReadKey, plain: &[u8]) -> Vec<u8> {
        seal_object(key, NAME, ContentType::Unknown, plain.to_vec())
            .await
            .expect("seal the object")
            .data
    }

    /// Start opening a plaintext range of a sealed file
    fn opener(key: &ReadKey, sealed: &[u8], range: Range<usize>) -> RangeOpener {
        let stored_size = StorageUnits::from_bytes(sealed.len() as u64);
        let head = &sealed[..HEADER_BYTES];
        let opener = ObjectOpener::try_new(key, NAME, head, stored_size).expect("check the head");
        let start = PlaintextOffset(range.start as u64);
        let end = PlaintextOffset(range.end as u64);

        opener.into_range(start..end).expect("start the range")
    }

    /// Cut the stored range of an opener out of a sealed file, in frames of one size
    fn frames(opener: &RangeOpener, sealed: &[u8], frame_bytes: usize) -> Vec<Frame> {
        let stored = opener.stored_range();
        let fetched = &sealed[stored.start.0 as usize..stored.end.0 as usize];
        let mut frames = Vec::new();
        for frame in fetched.chunks(frame_bytes) {
            frames.push(Ok(Bytes::copy_from_slice(frame)));
        }

        frames
    }

    /// Run an open to its end, and return the plaintext that came out and the error that ended it
    async fn drain(frames: Vec<Frame>, opener: RangeOpener) -> (Vec<u8>, Option<RouteError>) {
        let mut plain = Vec::new();
        let mut opened = Box::pin(open_stream(stream::iter(frames), opener));
        while let Some(item) = opened.next().await {
            match item {
                Ok(bytes) => plain.extend_from_slice(&bytes),
                Err(error) => return (plain, Some(error)),
            }
        }

        (plain, None)
    }

    // a whole file opens to its bytes from one frame, from frames that split every tag, and from single bytes
    #[tokio::test]
    async fn whole_file() {
        let key = read_key();
        let plain = payload();
        let sealed = seal(&key, &plain).await;

        for frame_bytes in [sealed.len(), SPLIT_TAG, 1_000] {
            let opener = opener(&key, &sealed, 0..PLAIN_BYTES);
            let frames = frames(&opener, &sealed, frame_bytes);

            let (opened, failure) = drain(frames, opener).await;

            assert!(failure.is_none(), "frames of {frame_bytes}");
            assert_eq!(opened, plain, "frames of {frame_bytes}");
        }
    }

    // a range across a segment edge opens to the range alone
    #[tokio::test]
    async fn segment_edge() {
        let key = read_key();
        let plain = payload();
        let sealed = seal(&key, &plain).await;
        let range = SEGMENT - 100..SEGMENT + 900;
        let opener = opener(&key, &sealed, range.clone());
        let frames = frames(&opener, &sealed, sealed.len());

        let (opened, failure) = drain(frames, opener).await;

        assert!(failure.is_none());
        assert_eq!(opened, plain[range]);
    }

    // one stored frame of many segments comes out one segment at a time
    #[tokio::test]
    async fn segment_pieces() {
        let key = read_key();
        let plain = payload();
        let sealed = seal(&key, &plain).await;
        let opener = opener(&key, &sealed, 0..PLAIN_BYTES);
        let frames = frames(&opener, &sealed, sealed.len());
        let mut opened = Box::pin(open_stream(stream::iter(frames), opener));

        let mut sizes = Vec::new();
        while let Some(item) = opened.next().await {
            sizes.push(item.expect("a checked segment").len());
        }

        assert_eq!(sizes, [SEGMENT, SEGMENT, PLAIN_BYTES - 2 * SEGMENT]);
    }

    // a changed byte ends the stream with an error after the segments ahead of it, and none of its segment comes out
    #[tokio::test]
    async fn changed_segment() {
        let key = read_key();
        let plain = payload();
        let mut sealed = seal(&key, &plain).await;
        sealed[HEADER_BYTES + PIECE_BYTES + 7] ^= 0x01;
        let opener = opener(&key, &sealed, 0..PLAIN_BYTES);
        let frames = frames(&opener, &sealed, sealed.len());

        let (opened, failure) = drain(frames, opener).await;

        assert_eq!(opened, plain[..SEGMENT]);
        assert!(matches!(failure, Some(RouteError::BadGateway(_))));
    }

    // stored bytes that stop early end the stream with an error, inside a segment and between two
    #[tokio::test]
    async fn short_stored() {
        let key = read_key();
        let plain = payload();
        let sealed = seal(&key, &plain).await;

        for (cut, whole_segments) in [(10, 2), (sealed.len() - HEADER_BYTES - PIECE_BYTES, 1)] {
            let opener = opener(&key, &sealed, 0..PLAIN_BYTES);
            let stored = opener.stored_range();
            let end = stored.end.0 as usize - cut;
            let fetched = Bytes::copy_from_slice(&sealed[stored.start.0 as usize..end]);

            let (opened, failure) = drain(vec![Ok(fetched)], opener).await;

            assert_eq!(opened, plain[..whole_segments * SEGMENT], "cut of {cut}");
            assert!(matches!(failure, Some(RouteError::BadGateway(_))), "cut of {cut}");
        }
    }

    // a stored stream that fails ends the open with its error, and the stream yields nothing after it
    #[tokio::test]
    async fn failed_fetch() {
        let key = read_key();
        let plain = payload();
        let sealed = seal(&key, &plain).await;
        let opener = opener(&key, &sealed, 0..PLAIN_BYTES);
        let mut frames = frames(&opener, &sealed, PIECE_BYTES);
        frames[1] = Err(RouteError::BadGateway("a node went away".into()));
        let mut opened = Box::pin(open_stream(stream::iter(frames), opener));

        let first = opened.next().await.expect("the first segment");
        let failure = opened.next().await.expect("the failure");
        let after = opened.next().await;

        assert_eq!(first.expect("a checked segment"), plain[..SEGMENT]);
        assert!(matches!(failure, Err(RouteError::BadGateway(_))));
        assert!(after.is_none());
    }

    // stored bytes past the end of the range are refused
    #[tokio::test]
    async fn leftover_stored() {
        let key = read_key();
        let plain = payload();
        let sealed = seal(&key, &plain).await;
        let opener = opener(&key, &sealed, 0..SEGMENT);
        let mut frames = frames(&opener, &sealed, sealed.len());
        frames.push(Ok(Bytes::from_static(b"more")));

        let (opened, failure) = drain(frames, opener).await;

        assert_eq!(opened, plain[..SEGMENT]);
        assert!(matches!(failure, Some(RouteError::BadGateway(_))));
    }

    // an empty file opens to nothing once its one tag passes, and fails when the tag is changed
    #[tokio::test]
    async fn empty_file() {
        let key = read_key();
        let sealed = seal(&key, &[]).await;
        let mut changed = sealed.clone();
        changed[HEADER_BYTES] ^= 0x01;
        let whole = opener(&key, &sealed, 0..0);
        let broken = opener(&key, &changed, 0..0);
        let whole_frames = frames(&whole, &sealed, sealed.len());
        let broken_frames = frames(&broken, &changed, changed.len());

        let (opened, passed) = drain(whole_frames, whole).await;
        let (leaked, failed) = drain(broken_frames, broken).await;

        assert!(opened.is_empty());
        assert!(passed.is_none());
        assert!(leaked.is_empty());
        assert!(failed.is_some());
    }
}
