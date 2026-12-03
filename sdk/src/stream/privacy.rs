//! Reads a plain payload and gives out its encrypted bytes, one segment in memory

use std::io::{self, Cursor};
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use tokio::io::{AsyncRead, Chain, ReadBuf};

use tape_privacy::encrypt::segments::SegmentEncryptor;
use tape_privacy::object::errors::ObjectError;

use crate::error::to_io_error;

/// Bytes read past the payload's stated length, to learn that it ends there
const PROBE_BYTES: usize = 1;

/// Encrypts a payload as it is read, so a stream write stores the encrypted object
///
/// The reader must hold exactly the plaintext length the encryptor was built
/// for. A shorter or longer one fails with the crate's length error before
/// the last segment is given out.
pub(crate) struct EncryptingReader<Reader> {
    reader: Reader,
    encryptor: SegmentEncryptor,

    segment: Vec<u8>,
    filled: usize,

    encrypted: Vec<u8>,
    sent: usize,
    is_header_sent: bool,
}

impl<Reader: AsyncRead + Unpin> EncryptingReader<Reader> {
    /// Encrypt what `reader` holds with an encryptor built for its length
    pub(crate) fn new(reader: Reader, encryptor: SegmentEncryptor) -> Self {
        Self {
            reader,
            encryptor,
            segment: Vec::new(),
            filled: 0,
            encrypted: Vec::new(),
            sent: 0,
            is_header_sent: false,
        }
    }

    /// Read the next plain segment whole, encrypt it and queue its encrypted bytes
    fn poll_encrypt_next(&mut self, ctx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let wanted = self.encryptor.next_plaintext_length().0 as usize;
        if self.filled == 0 {
            self.segment.resize(wanted, 0);
        }
        while self.filled < wanted {
            let mut buf = ReadBuf::new(&mut self.segment[self.filled..]);
            ready!(Pin::new(&mut self.reader).poll_read(ctx, &mut buf))?;
            let read = buf.filled().len();
            if read == 0 {
                return Poll::Ready(Err(to_io_error(ObjectError::PayloadLength)));
            }
            self.filled += read;
        }

        // the payload has to end with the last segment, so one that grew
        // fails before a whole object is given out
        if self.encryptor.is_next_last() {
            let mut probe = [0u8; PROBE_BYTES];
            let mut buf = ReadBuf::new(&mut probe);
            ready!(Pin::new(&mut self.reader).poll_read(ctx, &mut buf))?;
            if !buf.filled().is_empty() {
                return Poll::Ready(Err(to_io_error(ObjectError::PayloadLength)));
            }
        }

        self.encryptor.encrypt_next(&mut self.segment).map_err(to_io_error)?;
        self.encrypted.clear();
        if !self.is_header_sent {
            self.encrypted.extend_from_slice(&self.encryptor.header_bytes());
            self.is_header_sent = true;
        }
        self.encrypted.extend_from_slice(&self.segment);
        self.segment.clear();
        self.filled = 0;
        self.sent = 0;

        Poll::Ready(Ok(()))
    }
}

impl<Reader: AsyncRead + Unpin> AsyncRead for EncryptingReader<Reader> {
    fn poll_read(
        self: Pin<&mut Self>,
        ctx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let reader = self.get_mut();
        if reader.sent == reader.encrypted.len() {
            if reader.encryptor.is_finished() {
                return Poll::Ready(Ok(()));
            }
            ready!(reader.poll_encrypt_next(ctx))?;
        }

        let take = buf.remaining().min(reader.encrypted.len() - reader.sent);
        buf.put_slice(&reader.encrypted[reader.sent..reader.sent + take]);
        reader.sent += take;

        Poll::Ready(Ok(()))
    }
}

/// A stream write stores what this reader gives: the payload as given, or the object the SDK encrypts
pub(crate) enum StoredReader<Reader> {
    /// The payload as given, behind the head that was read off its front
    AsGiven(Chain<Cursor<Vec<u8>>, Reader>),
    /// The payload encrypted as it is read
    Encrypted(EncryptingReader<Reader>),
}

impl<Reader: AsyncRead + Unpin> AsyncRead for StoredReader<Reader> {
    fn poll_read(
        self: Pin<&mut Self>,
        ctx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::AsGiven(reader) => Pin::new(reader).poll_read(ctx, buf),
            Self::Encrypted(reader) => Pin::new(reader).poll_read(ctx, buf),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tokio::io::AsyncReadExt;

    use tape_digest::content_digest::hash_content;
    use tape_digest::types::{BlockSize, PayloadLength};
    use tape_privacy::decrypt::payload::decrypt_payload;
    use tape_privacy::encrypt::payload::encrypt_payload_with_digest;
    use tape_privacy::errors::PrivacyError;
    use tape_privacy::object::content_key::{ContentKey, CONTENT_KEY_BYTES};
    use tape_privacy::object::metadata::Metadata;
    use tape_privacy::object::types::PlaintextLength;
    use tape_privacy::segment::types::SegmentSize;

    use crate::error::{from_io_error, TapedriveError};

    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const BLOCK_BYTES: BlockSize = BlockSize(SEGMENT_BYTES.0);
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

    fn random_encryptor() -> SegmentEncryptor {
        SegmentEncryptor::try_new(&key(), 0, &METADATA, SEGMENT_BYTES, length()).expect("encryptor")
    }

    fn digest_encryptor(hashed: &[u8]) -> SegmentEncryptor {
        let digest = hash_content(hashed, BLOCK_BYTES, PayloadLength(hashed.len() as u64))
            .expect("hash pass");

        SegmentEncryptor::try_with_content_digest(&key(), 0, &METADATA, digest).expect("encryptor")
    }

    async fn read_all(mut reader: EncryptingReader<&[u8]>) -> Result<Vec<u8>, TapedriveError> {
        let mut encrypted = Vec::new();
        match reader.read_to_end(&mut encrypted).await {
            Ok(_) => Ok(encrypted),
            Err(error) => Err(from_io_error(error)),
        }
    }

    // an encrypted stream is as long as the encryptor says and decrypts to the payload
    #[tokio::test]
    async fn decrypts() {
        let payload = payload();
        let encryptor = random_encryptor();
        let encrypted_length = encryptor.encrypted_length();
        let mut plain = Vec::new();

        let encrypted = read_all(EncryptingReader::new(payload.as_slice(), encryptor))
            .await
            .expect("encrypt");
        let metadata = decrypt_payload(&key(), encrypted.as_slice(), encrypted_length, &mut plain)
            .expect("decrypt");

        assert_eq!(encrypted.len() as u64, encrypted_length.0);
        assert_eq!(plain, payload);
        assert_eq!(metadata, METADATA);
    }

    // a digest encryptor gives the bytes the crate's own encrypt gives
    #[tokio::test]
    async fn repeatable() {
        let payload = payload();
        let digest = hash_content(payload.as_slice(), BLOCK_BYTES, PayloadLength(length().0))
            .expect("hash pass");
        let mut expected = Vec::new();
        encrypt_payload_with_digest(&key(), 0, &METADATA, payload.as_slice(), digest, &mut expected)
            .expect("crate encrypt");

        let reader = EncryptingReader::new(payload.as_slice(), digest_encryptor(&payload));
        let encrypted = read_all(reader).await.expect("encrypt");

        assert_eq!(encrypted, expected);
    }

    // a payload that changed since the hash pass is refused
    #[tokio::test]
    async fn changed() {
        let hashed = payload();
        let mut changed = payload();
        changed[PLAINTEXT_BYTES - 1] ^= 0xFF;

        let reader = EncryptingReader::new(changed.as_slice(), digest_encryptor(&hashed));
        let refused = read_all(reader).await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::Object(ObjectError::ContentChanged)))
        ));
    }

    // a reader shorter or longer than the stated length is refused
    #[tokio::test]
    async fn wrong_length() {
        let payload = payload();
        let mut long = payload.clone();
        long.push(0);

        let cut = &payload[..PLAINTEXT_BYTES - 1];
        let short = read_all(EncryptingReader::new(cut, random_encryptor())).await;
        let long = read_all(EncryptingReader::new(long.as_slice(), random_encryptor())).await;

        assert!(matches!(
            short,
            Err(TapedriveError::Privacy(PrivacyError::Object(ObjectError::PayloadLength)))
        ));
        assert!(matches!(
            long,
            Err(TapedriveError::Privacy(PrivacyError::Object(ObjectError::PayloadLength)))
        ));
    }
}
