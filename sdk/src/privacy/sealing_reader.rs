//! Reads a plain payload and gives out its sealed bytes, one segment in memory

use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use tokio::io::{AsyncRead, ReadBuf};

use tape_privacy::file::errors::FileError;
use tape_privacy::segment::sealer::SegmentSealer;

use crate::privacy::errors::to_io_error;

/// Bytes read past the payload's stated length, to learn that it ends there
const PROBE_BYTES: usize = 1;

/// Seals a payload as it is read, so a stream write stores the sealed file
///
/// The reader must hold exactly the plaintext length the sealer was built
/// for. A shorter or longer one fails with the crate's length error before
/// the last segment is given out.
pub(crate) struct SealingReader<Reader> {
    reader: Reader,
    sealer: SegmentSealer,

    segment: Vec<u8>,
    filled: usize,

    sealed: Vec<u8>,
    sent: usize,
    is_header_sent: bool,
}

impl<Reader: AsyncRead + Unpin> SealingReader<Reader> {
    /// Seal what `reader` holds with a sealer built for its length
    pub(crate) fn new(reader: Reader, sealer: SegmentSealer) -> Self {
        Self {
            reader,
            sealer,
            segment: Vec::new(),
            filled: 0,
            sealed: Vec::new(),
            sent: 0,
            is_header_sent: false,
        }
    }

    /// Read the next plain segment whole, seal it and queue its stored bytes
    fn poll_seal_next(&mut self, ctx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let wanted = self.sealer.next_plaintext_length().0 as usize;
        if self.filled == 0 {
            self.segment.resize(wanted, 0);
        }
        while self.filled < wanted {
            let mut buf = ReadBuf::new(&mut self.segment[self.filled..]);
            ready!(Pin::new(&mut self.reader).poll_read(ctx, &mut buf))?;
            let read = buf.filled().len();
            if read == 0 {
                return Poll::Ready(Err(to_io_error(FileError::PayloadLength)));
            }
            self.filled += read;
        }

        // the payload has to end with the last segment, so one that grew
        // fails before a whole file is given out
        if self.sealer.is_next_last() {
            let mut probe = [0u8; PROBE_BYTES];
            let mut buf = ReadBuf::new(&mut probe);
            ready!(Pin::new(&mut self.reader).poll_read(ctx, &mut buf))?;
            if !buf.filled().is_empty() {
                return Poll::Ready(Err(to_io_error(FileError::PayloadLength)));
            }
        }

        self.sealer.seal_next(&mut self.segment).map_err(to_io_error)?;
        self.sealed.clear();
        if !self.is_header_sent {
            self.sealed.extend_from_slice(&self.sealer.header_bytes());
            self.is_header_sent = true;
        }
        self.sealed.extend_from_slice(&self.segment);
        self.segment.clear();
        self.filled = 0;
        self.sent = 0;

        Poll::Ready(Ok(()))
    }
}

impl<Reader: AsyncRead + Unpin> AsyncRead for SealingReader<Reader> {
    fn poll_read(
        self: Pin<&mut Self>,
        ctx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let reader = self.get_mut();
        if reader.sent == reader.sealed.len() {
            if reader.sealer.is_finished() {
                return Poll::Ready(Ok(()));
            }
            ready!(reader.poll_seal_next(ctx))?;
        }

        let take = buf.remaining().min(reader.sealed.len() - reader.sent);
        buf.put_slice(&reader.sealed[reader.sent..reader.sent + take]);
        reader.sent += take;

        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tokio::io::AsyncReadExt;

    use tape_privacy::file::content_digest::hash_content;
    use tape_privacy::file::content_key::{ContentKey, CONTENT_KEY_BYTES};
    use tape_privacy::file::metadata::Metadata;
    use tape_privacy::file::open::open;
    use tape_privacy::file::seal::seal_with_content_digest;
    use tape_privacy::file::types::PlaintextLength;
    use tape_privacy::segment::types::SegmentSize;

    use crate::error::TapedriveError;
    use crate::privacy::errors::{from_io_error, PrivacyError};

    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const PLAINTEXT_BYTES: usize = 150;
    const METADATA: Metadata = Metadata(*b"metadata");

    fn key() -> ContentKey {
        ContentKey::new([0x11; CONTENT_KEY_BYTES])
    }

    fn payload() -> Vec<u8> {
        (0..PLAINTEXT_BYTES).map(|index| index as u8).collect()
    }

    fn length() -> PlaintextLength {
        PlaintextLength(PLAINTEXT_BYTES as u64)
    }

    fn random_sealer() -> SegmentSealer {
        SegmentSealer::try_new(&key(), &METADATA, SEGMENT_BYTES, length()).expect("sealer")
    }

    fn digest_sealer(hashed: &[u8]) -> SegmentSealer {
        let digest = hash_content(hashed, SEGMENT_BYTES, PlaintextLength(hashed.len() as u64))
            .expect("hash pass");

        SegmentSealer::try_with_content_digest(&key(), &METADATA, digest).expect("sealer")
    }

    async fn read_all(mut reader: SealingReader<&[u8]>) -> Result<Vec<u8>, TapedriveError> {
        let mut sealed = Vec::new();
        match reader.read_to_end(&mut sealed).await {
            Ok(_) => Ok(sealed),
            Err(error) => Err(from_io_error(error)),
        }
    }

    // a sealed stream is as long as the sealer says and opens to the payload
    #[tokio::test]
    async fn opens() {
        let payload = payload();
        let sealer = random_sealer();
        let stored_length = sealer.stored_length();
        let mut opened = Vec::new();

        let sealed = read_all(SealingReader::new(payload.as_slice(), sealer))
            .await
            .expect("seal");
        let metadata = open(&key(), sealed.as_slice(), stored_length, &mut opened).expect("open");

        assert_eq!(sealed.len() as u64, stored_length.0);
        assert_eq!(opened, payload);
        assert_eq!(metadata, METADATA);
    }

    // a digest sealer gives the bytes the crate's own seal gives
    #[tokio::test]
    async fn repeatable() {
        let payload = payload();
        let digest = hash_content(payload.as_slice(), SEGMENT_BYTES, length()).expect("hash pass");
        let mut expected = Vec::new();
        seal_with_content_digest(&key(), &METADATA, payload.as_slice(), digest, &mut expected)
            .expect("crate seal");

        let sealed = read_all(SealingReader::new(payload.as_slice(), digest_sealer(&payload)))
            .await
            .expect("seal");

        assert_eq!(sealed, expected);
    }

    // a payload that changed since the hash pass is refused
    #[tokio::test]
    async fn changed() {
        let hashed = payload();
        let mut changed = payload();
        changed[PLAINTEXT_BYTES - 1] ^= 0xFF;

        let reader = SealingReader::new(changed.as_slice(), digest_sealer(&hashed));
        let refused = read_all(reader).await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::File(FileError::ContentChanged)))
        ));
    }

    // a reader shorter or longer than the stated length is refused
    #[tokio::test]
    async fn wrong_length() {
        let payload = payload();
        let mut long = payload.clone();
        long.push(0);

        let cut = &payload[..PLAINTEXT_BYTES - 1];
        let short = read_all(SealingReader::new(cut, random_sealer())).await;
        let long = read_all(SealingReader::new(long.as_slice(), random_sealer())).await;

        assert!(matches!(
            short,
            Err(TapedriveError::Privacy(PrivacyError::File(FileError::PayloadLength)))
        ));
        assert!(matches!(
            long,
            Err(TapedriveError::Privacy(PrivacyError::File(FileError::PayloadLength)))
        ));
    }
}
