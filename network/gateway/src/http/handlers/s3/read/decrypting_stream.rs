//! Decrypts the stored bytes of a private object into plaintext, one checked segment at a time

use std::fmt::Display;

use axum::body::Bytes;
use futures::stream::{self, Stream, StreamExt};
use tape_privacy::decrypt::range::EncryptedRange;
use tape_privacy::errors::PrivacyError;
use tape_privacy::object::TAG_BYTES;
use tape_privacy::segment::types::DEFAULT_SEGMENT_BYTES;

use crate::http::error::RouteError;

/// The range takes stored bytes in pieces of one encrypted segment and its tag
///
/// A piece of this size completes one segment, so the stream holds one
/// segment of plaintext at a time however large the stored frames are.
const PIECE_BYTES: usize = DEFAULT_SEGMENT_BYTES.0 as usize + TAG_BYTES;

/// Decrypt the stored bytes of one range into a stream of plaintext
///
/// `stored` gives the bytes of `range.byte_range()` in order, in frames of
/// any size. A segment gives its plaintext only after its check passes. A
/// segment that fails, a stored stream that fails and stored bytes that stop
/// early each end the stream with an error. A response body built from the
/// stream then aborts its connection, so a reader never takes a cut answer for
/// a whole one.
pub fn decrypt_stream<Stored, Failure>(
    stored: Stored,
    range: EncryptedRange,
) -> impl Stream<Item = Result<Bytes, RouteError>> + Send + 'static
where
    Stored: Stream<Item = Result<Bytes, Failure>> + Send + Unpin + 'static,
    Failure: Display + 'static,
{
    let decrypting = DecryptingStream {
        stored,
        range: Some(range),
        frame: Bytes::new(),
    };

    stream::unfold(decrypting, next_plain)
}

/// One decrypt in progress: the stored stream, the range, and the stored frame being fed
///
/// The range is gone once the stream has ended, with or without an error.
struct DecryptingStream<Stored> {
    stored: Stored,
    range: Option<EncryptedRange>,
    frame: Bytes,
}

impl<Stored, Failure> DecryptingStream<Stored>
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

    /// Feed one piece of the frame to the range and return the plaintext it completes
    fn decrypt_piece(&mut self) -> Result<Bytes, RouteError> {
        let Some(range) = self.range.as_mut() else {
            return Ok(Bytes::new());
        };
        let piece_bytes = self.frame.len().min(PIECE_BYTES);
        let piece = self.frame.split_to(piece_bytes);
        let plain = range.decrypt_next(&piece).map_err(to_route_error)?;

        Ok(Bytes::from(plain))
    }

    /// End the decrypt once the stored stream is done, which fails when stored bytes are missing
    fn finish(&mut self) -> Result<(), RouteError> {
        match self.range.take() {
            Some(range) => range.finish().map_err(to_route_error),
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

            let plain = self.decrypt_piece()?;
            if !plain.is_empty() {
                return Ok(Some(plain));
            }
        }
    }
}

/// Yield the next plaintext of a decrypt, an error that ends it, or nothing once it is over
async fn next_plain<Stored, Failure>(
    mut decrypting: DecryptingStream<Stored>,
) -> Option<(Result<Bytes, RouteError>, DecryptingStream<Stored>)>
where
    Stored: Stream<Item = Result<Bytes, Failure>> + Unpin,
    Failure: Display,
{
    decrypting.range.as_ref()?;

    match decrypting.step().await {
        Ok(Some(plain)) => Some((Ok(plain), decrypting)),
        Ok(None) => None,
        Err(error) => {
            tracing::warn!(%error, "s3 decrypted read stopped before its last byte");
            decrypting.range = None;
            Some((Err(error), decrypting))
        }
    }
}

fn to_route_error(error: PrivacyError) -> RouteError {
    RouteError::BadGateway(format!("decrypt stored bytes: {error}"))
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use tape_core::types::{ContentType, StorageUnits};
    use tape_privacy::decrypt::header::EncryptedHeader;
    use tape_privacy::encrypt::object::encrypt_object;
    use tape_privacy::keys::read_key::ReadKey;
    use tape_privacy::object::header::HEADER_BYTES;
    use tape_privacy::object::types::PlaintextOffset;
    use tape_sdk::keys::operator::TapeOperator;
    use tape_sdk::keys::tape_key::TapeKey;

    use super::*;

    const NAME: &[u8] = b"notes/2026/ledger.bin";
    const SEGMENT: usize = DEFAULT_SEGMENT_BYTES.0 as usize;

    /// The tests encrypt this many bytes: two full segments and a short one
    const PLAIN_BYTES: usize = 2 * SEGMENT + 4_321;

    /// A stored frame of this size splits inside every tag
    const SPLIT_TAG: usize = PIECE_BYTES - TAG_BYTES / 2;

    type Frame = Result<Bytes, RouteError>;

    fn read_key() -> ReadKey {
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let enc_key = cassette
            .encryption_key()
            .expect("derive encryption key")
            .expect("a cassette gives an encryption key");
        ReadKey::from_encryption_key(&enc_key, cassette.address(), 1, 0, 0)
            .expect("derive the read key")
    }

    fn payload() -> Vec<u8> {
        let mut bytes = Vec::with_capacity(PLAIN_BYTES);
        for at in 0..PLAIN_BYTES {
            bytes.push((at * 31 % 251) as u8);
        }

        bytes
    }

    fn encrypt(key: &ReadKey, plain: &[u8]) -> Vec<u8> {
        encrypt_object(key, NAME, ContentType::Unknown, plain.to_vec())
            .expect("encrypt the object")
            .data
    }

    /// Start a plaintext range of an encrypted object
    fn start_range(key: &ReadKey, encrypted: &[u8], plain: Range<usize>) -> EncryptedRange {
        let stored_size = StorageUnits::from_bytes(encrypted.len() as u64);
        let head = &encrypted[..HEADER_BYTES];
        let header = EncryptedHeader::try_new(key, NAME, head, stored_size).expect("check the head");
        let start = PlaintextOffset(plain.start as u64);
        let end = PlaintextOffset(plain.end as u64);

        header.into_range(start..end).expect("start the range")
    }

    /// Cut the stored bytes of a range out of an encrypted object, in frames of one size
    fn frames(range: &EncryptedRange, encrypted: &[u8], frame_bytes: usize) -> Vec<Frame> {
        let stored = range.byte_range();
        let fetched = &encrypted[stored.start.0 as usize..stored.end.0 as usize];
        let mut frames = Vec::new();
        for frame in fetched.chunks(frame_bytes) {
            frames.push(Ok(Bytes::copy_from_slice(frame)));
        }

        frames
    }

    /// Run a decrypt to its end, and return the plaintext that came out and the error that ended it
    async fn drain(frames: Vec<Frame>, range: EncryptedRange) -> (Vec<u8>, Option<RouteError>) {
        let mut plain = Vec::new();
        let mut decrypted = Box::pin(decrypt_stream(stream::iter(frames), range));
        while let Some(item) = decrypted.next().await {
            match item {
                Ok(bytes) => plain.extend_from_slice(&bytes),
                Err(error) => return (plain, Some(error)),
            }
        }

        (plain, None)
    }

    // a whole object decrypts to its bytes from one frame, from frames that split every tag, and from single bytes
    #[tokio::test]
    async fn whole_object() {
        let key = read_key();
        let plain = payload();
        let encrypted = encrypt(&key, &plain);

        for frame_bytes in [encrypted.len(), SPLIT_TAG, 1_000] {
            let range = start_range(&key, &encrypted, 0..PLAIN_BYTES);
            let frames = frames(&range, &encrypted, frame_bytes);

            let (decrypted, failure) = drain(frames, range).await;

            assert!(failure.is_none(), "frames of {frame_bytes}");
            assert_eq!(decrypted, plain, "frames of {frame_bytes}");
        }
    }

    // a range across a segment edge decrypts to the range alone
    #[tokio::test]
    async fn segment_edge() {
        let key = read_key();
        let plain = payload();
        let encrypted = encrypt(&key, &plain);
        let wanted = SEGMENT - 100..SEGMENT + 900;
        let range = start_range(&key, &encrypted, wanted.clone());
        let frames = frames(&range, &encrypted, encrypted.len());

        let (decrypted, failure) = drain(frames, range).await;

        assert!(failure.is_none());
        assert_eq!(decrypted, plain[wanted]);
    }

    // one stored frame of many segments comes out one segment at a time
    #[tokio::test]
    async fn segment_pieces() {
        let key = read_key();
        let plain = payload();
        let encrypted = encrypt(&key, &plain);
        let range = start_range(&key, &encrypted, 0..PLAIN_BYTES);
        let frames = frames(&range, &encrypted, encrypted.len());
        let mut decrypted = Box::pin(decrypt_stream(stream::iter(frames), range));

        let mut sizes = Vec::new();
        while let Some(item) = decrypted.next().await {
            sizes.push(item.expect("a checked segment").len());
        }

        assert_eq!(sizes, [SEGMENT, SEGMENT, PLAIN_BYTES - 2 * SEGMENT]);
    }

    // a changed byte ends the stream with an error after the segments ahead of it, and none of its segment comes out
    #[tokio::test]
    async fn changed_segment() {
        let key = read_key();
        let plain = payload();
        let mut encrypted = encrypt(&key, &plain);
        encrypted[HEADER_BYTES + PIECE_BYTES + 7] ^= 0x01;
        let range = start_range(&key, &encrypted, 0..PLAIN_BYTES);
        let frames = frames(&range, &encrypted, encrypted.len());

        let (decrypted, failure) = drain(frames, range).await;

        assert_eq!(decrypted, plain[..SEGMENT]);
        assert!(matches!(failure, Some(RouteError::BadGateway(_))));
    }

    // stored bytes that stop early end the stream with an error, inside a segment and between two
    #[tokio::test]
    async fn short_stored() {
        let key = read_key();
        let plain = payload();
        let encrypted = encrypt(&key, &plain);

        for (cut, whole_segments) in [(10, 2), (encrypted.len() - HEADER_BYTES - PIECE_BYTES, 1)] {
            let range = start_range(&key, &encrypted, 0..PLAIN_BYTES);
            let stored = range.byte_range();
            let end = stored.end.0 as usize - cut;
            let fetched = Bytes::copy_from_slice(&encrypted[stored.start.0 as usize..end]);

            let (decrypted, failure) = drain(vec![Ok(fetched)], range).await;

            assert_eq!(decrypted, plain[..whole_segments * SEGMENT], "cut of {cut}");
            assert!(matches!(failure, Some(RouteError::BadGateway(_))), "cut of {cut}");
        }
    }

    // a stored stream that fails ends the decrypt with its error, and the stream yields nothing after it
    #[tokio::test]
    async fn failed_fetch() {
        let key = read_key();
        let plain = payload();
        let encrypted = encrypt(&key, &plain);
        let range = start_range(&key, &encrypted, 0..PLAIN_BYTES);
        let mut frames = frames(&range, &encrypted, PIECE_BYTES);
        frames[1] = Err(RouteError::BadGateway("a node went away".into()));
        let mut decrypted = Box::pin(decrypt_stream(stream::iter(frames), range));

        let first = decrypted.next().await.expect("the first segment");
        let failure = decrypted.next().await.expect("the failure");
        let after = decrypted.next().await;

        assert_eq!(first.expect("a checked segment"), plain[..SEGMENT]);
        assert!(matches!(failure, Err(RouteError::BadGateway(_))));
        assert!(after.is_none());
    }

    // stored bytes past the end of the range are refused
    #[tokio::test]
    async fn leftover_stored() {
        let key = read_key();
        let plain = payload();
        let encrypted = encrypt(&key, &plain);
        let range = start_range(&key, &encrypted, 0..SEGMENT);
        let mut frames = frames(&range, &encrypted, encrypted.len());
        frames.push(Ok(Bytes::from_static(b"more")));

        let (decrypted, failure) = drain(frames, range).await;

        assert_eq!(decrypted, plain[..SEGMENT]);
        assert!(matches!(failure, Some(RouteError::BadGateway(_))));
    }

    // an empty object decrypts to nothing once its one tag passes, and fails when the tag is changed
    #[tokio::test]
    async fn empty_object() {
        let key = read_key();
        let encrypted = encrypt(&key, &[]);
        let mut changed = encrypted.clone();
        changed[HEADER_BYTES] ^= 0x01;
        let whole = start_range(&key, &encrypted, 0..0);
        let broken = start_range(&key, &changed, 0..0);
        let whole_frames = frames(&whole, &encrypted, encrypted.len());
        let broken_frames = frames(&broken, &changed, changed.len());

        let (decrypted, passed) = drain(whole_frames, whole).await;
        let (leaked, failed) = drain(broken_frames, broken).await;

        assert!(decrypted.is_empty());
        assert!(passed.is_none());
        assert!(leaked.is_empty());
        assert!(failed.is_some());
    }
}
