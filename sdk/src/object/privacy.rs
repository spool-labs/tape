//! Takes the stored bytes of an encrypted object and writes its plaintext, one verified segment at a time

use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use tokio::io::AsyncWrite;

use tape_core::types::StorageUnits;
use tape_privacy::decrypt::segments::SegmentDecryptor;
use tape_privacy::errors::PrivacyError;
use tape_privacy::object::content_key::ContentKey;
use tape_privacy::object::errors::ObjectError;
use tape_privacy::object::header::HEADER_BYTES;
use tape_privacy::object::metadata::to_content_type;
use tape_privacy::object::types::{EncryptedLength, PlainObjectMeta};
use tape_privacy::segment::types::SegmentIndex;

use crate::error::{privacy_to_io_error, to_io_error};

/// Decrypts an encrypted object as its stored bytes are written in
///
/// A segment reaches the inner writer only after its tag verifies, so no
/// unchecked plaintext leaves this writer. The object encryption key is
/// resolved lazily from the object's fixed header `encryption_index`.
pub(crate) struct DecryptingWriter<Writer, Resolve> {
    writer: Writer,
    resolve_key: Option<Resolve>,
    encrypted_length: EncryptedLength,
    decryptor: Option<SegmentDecryptor>,

    stored: Vec<u8>,
    taken: u64,
    next: u64,

    plain: Vec<u8>,
    sent: usize,
    decrypted: u64,
}

impl<Writer, Resolve> DecryptingWriter<Writer, Resolve>
where
    Writer: AsyncWrite + Unpin,
    Resolve: FnOnce(u16) -> Result<ContentKey, PrivacyError> + Unpin,
{
    /// Decrypt an object of `encrypted_length` bytes into `writer`, resolving
    /// its object encryption key from `header.encryption_index`.
    ///
    /// `encrypted_length` is the length the storage layer holds for the object.
    pub(crate) fn new(
        writer: Writer,
        resolve_key: Resolve,
        encrypted_length: EncryptedLength,
    ) -> Self {
        Self {
            writer,
            resolve_key: Some(resolve_key),
            encrypted_length,
            decryptor: None,
            stored: Vec::new(),
            taken: 0,
            next: 0,
            plain: Vec::new(),
            sent: 0,
            decrypted: 0,
        }
    }

    /// End the write once every stored byte is written in and flushed
    ///
    /// An object that stopped before its last segment is refused.
    pub(crate) fn finish(self) -> Result<PlainObjectMeta, ObjectError> {
        let decryptor = self.decryptor.ok_or(ObjectError::ShortHeader)?;
        if self.next != decryptor.header().segment_count().0 {
            return Err(ObjectError::LengthMismatch {
                expected: self.encrypted_length,
                actual: EncryptedLength(self.taken),
            });
        }

        Ok(PlainObjectMeta {
            size: StorageUnits::from_bytes(self.decrypted),
            content_type: to_content_type(decryptor.metadata()),
        })
    }

    /// The stored bytes the header or the next segment is made of
    fn wanted(&self) -> Result<usize, ObjectError> {
        let Some(decryptor) = &self.decryptor else {
            return Ok(HEADER_BYTES);
        };
        if self.next == decryptor.header().segment_count().0 {
            return Err(ObjectError::TrailingBytes);
        }

        let range = decryptor.encrypted_range(SegmentIndex(self.next))?;

        Ok((range.end.0 - range.start.0) as usize)
    }

    /// Check the header, or decrypt the segment, that `stored` now holds whole
    fn decrypt_stored(&mut self) -> Result<(), PrivacyError> {
        let Some(decryptor) = &self.decryptor else {
            let resolve = self.resolve_key.take().ok_or(PrivacyError::MissingKey)?;
            let decryptor = SegmentDecryptor::try_new_with_resolver(
                resolve,
                &self.stored,
                self.encrypted_length,
            )?;
            self.decryptor = Some(decryptor);
            self.stored.clear();
            return Ok(());
        };

        decryptor.decrypt_segment(SegmentIndex(self.next), &mut self.stored)?;
        std::mem::swap(&mut self.plain, &mut self.stored);
        self.stored.clear();
        self.sent = 0;
        self.next += 1;
        self.decrypted += self.plain.len() as u64;

        Ok(())
    }

    /// Hand the decrypted segment to the inner writer before any more is taken in
    fn poll_drain(&mut self, ctx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.sent < self.plain.len() {
            let written =
                ready!(Pin::new(&mut self.writer).poll_write(ctx, &self.plain[self.sent..]))?;
            if written == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.sent += written;
        }

        Poll::Ready(Ok(()))
    }
}

impl<Writer, Resolve> AsyncWrite for DecryptingWriter<Writer, Resolve>
where
    Writer: AsyncWrite + Unpin,
    Resolve: FnOnce(u16) -> Result<ContentKey, PrivacyError> + Unpin,
{
    fn poll_write(
        self: Pin<&mut Self>,
        ctx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let writer = self.get_mut();
        ready!(writer.poll_drain(ctx))?;

        let wanted = writer.wanted().map_err(to_io_error)?;
        let take = buf.len().min(wanted - writer.stored.len());
        writer.stored.extend_from_slice(&buf[..take]);
        writer.taken += take as u64;
        if writer.stored.len() == wanted {
            writer.decrypt_stored().map_err(privacy_to_io_error)?;
        }

        Poll::Ready(Ok(take))
    }

    fn poll_flush(self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let writer = self.get_mut();
        ready!(writer.poll_drain(ctx))?;

        Pin::new(&mut writer.writer).poll_flush(ctx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let writer = self.get_mut();
        ready!(writer.poll_drain(ctx))?;

        Pin::new(&mut writer.writer).poll_shutdown(ctx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tokio::io::AsyncWriteExt;

    use tape_core::types::ContentType;
    use tape_privacy::encrypt::payload::encrypt_payload_with_segment_bytes;
    use tape_privacy::object::content_key::CONTENT_KEY_BYTES;
    use tape_privacy::object::metadata::to_metadata;
    use tape_privacy::object::types::PlaintextLength;
    use tape_privacy::segment::types::SegmentSize;

    use crate::error::{from_io_error, TapedriveError};

    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const PLAINTEXT_BYTES: usize = 150;
    const FEED_BYTES: usize = 7;

    fn key(byte: u8) -> ContentKey {
        ContentKey::new([byte; CONTENT_KEY_BYTES])
    }

    fn payload(length: usize) -> Vec<u8> {
        (0..length).map(|index| index as u8).collect()
    }

    fn encrypt_index(key_byte: u8, encryption_index: u16, payload: &[u8]) -> Vec<u8> {
        let mut encrypted = Vec::new();
        encrypt_payload_with_segment_bytes(
            &key(key_byte),
            encryption_index,
            &to_metadata(ContentType::TextPlain),
            SEGMENT_BYTES,
            payload,
            PlaintextLength(payload.len() as u64),
            &mut encrypted,
        )
        .expect("encrypt");

        encrypted
    }

    fn encrypt(payload: &[u8]) -> Vec<u8> {
        encrypt_index(1, 0, payload)
    }

    /// Feed stored bytes in small pieces, as chunk reads would
    async fn decrypt_with(
        key: ContentKey,
        stored: &[u8],
        stored_bytes: usize,
    ) -> Result<(PlainObjectMeta, Vec<u8>), TapedriveError> {
        decrypt_with_resolver(move |_| Ok(key), stored, stored_bytes).await
    }

    async fn decrypt_with_resolver<F>(
        resolve: F,
        stored: &[u8],
        stored_bytes: usize,
    ) -> Result<(PlainObjectMeta, Vec<u8>), TapedriveError>
    where
        F: FnOnce(u16) -> Result<ContentKey, PrivacyError> + Unpin,
    {
        let mut plain = Vec::new();
        let length = EncryptedLength(stored_bytes as u64);
        let mut decrypting = DecryptingWriter::new(&mut plain, resolve, length);
        for piece in stored.chunks(FEED_BYTES) {
            decrypting.write_all(piece).await.map_err(from_io_error)?;
        }
        decrypting.flush().await.map_err(from_io_error)?;
        let meta = decrypting.finish().map_err(PrivacyError::Object)?;

        Ok((meta, plain))
    }

    // an encrypted object decrypts to its payload, its size and its content type
    #[tokio::test]
    async fn decrypts() {
        let payload = payload(PLAINTEXT_BYTES);
        let encrypted = encrypt(&payload);

        let (meta, plain) = decrypt_with(key(1), &encrypted, encrypted.len())
            .await
            .expect("decrypt");

        assert_eq!(plain, payload);
        assert_eq!(meta.size, StorageUnits::from_bytes(PLAINTEXT_BYTES as u64));
        assert_eq!(meta.content_type, ContentType::TextPlain);
    }

    // header.encryption_index selects the matching object encryption key, and unknown indices propagate cleanly
    #[tokio::test]
    async fn resolves_encryption_index() {
        let payload = payload(PLAINTEXT_BYTES);
        let encrypted_v3 = encrypt_index(3, 3, &payload);

        let (_, plain) = decrypt_with_resolver(
            |idx| match idx {
                0 => Ok(key(1)),
                3 => Ok(key(3)),
                other => Err(PrivacyError::UnknownEncryptionIndex { index: other }),
            },
            &encrypted_v3,
            encrypted_v3.len(),
        )
        .await
        .expect("decrypt index 3");
        assert_eq!(plain, payload);

        let missing = decrypt_with_resolver(
            |idx| Err(PrivacyError::UnknownEncryptionIndex { index: idx }),
            &encrypted_v3,
            encrypted_v3.len(),
        )
        .await;
        assert!(matches!(
            missing,
            Err(TapedriveError::Privacy(PrivacyError::UnknownEncryptionIndex { index: 3 }))
        ));
    }

    // an empty payload decrypts to nothing
    #[tokio::test]
    async fn empty_payload() {
        let encrypted = encrypt(&[]);

        let (meta, plain) = decrypt_with(key(1), &encrypted, encrypted.len())
            .await
            .expect("decrypt");

        assert!(plain.is_empty());
        assert_eq!(meta.size, StorageUnits::zero());
    }

    // another key is refused at the header, before any plaintext
    #[tokio::test]
    async fn wrong_key() {
        let encrypted = encrypt(&payload(PLAINTEXT_BYTES));

        let refused = decrypt_with(key(2), &encrypted, encrypted.len()).await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::Object(ObjectError::WrongKey)))
        ));
    }

    // a changed segment is refused and its plaintext never reaches the writer
    #[tokio::test]
    async fn changed_segment() {
        let mut encrypted = encrypt(&payload(PLAINTEXT_BYTES));
        let last = encrypted.len() - 1;
        encrypted[last] ^= 0xFF;

        let refused = decrypt_with(key(1), &encrypted, encrypted.len()).await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::Object(
                ObjectError::SegmentAuthentication { .. }
            )))
        ));
    }

    // plain bytes fail with the marker error
    #[tokio::test]
    async fn plain_bytes() {
        let plain = payload(PLAINTEXT_BYTES);

        let refused = decrypt_with(key(1), &plain, plain.len()).await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::Object(ObjectError::BadMarker)))
        ));
    }

    // an object cut short, and one with bytes after its last segment, are refused
    #[tokio::test]
    async fn wrong_length() {
        let encrypted = encrypt(&payload(PLAINTEXT_BYTES));
        let mut padded = encrypted.clone();
        padded.push(0);
        let whole = encrypted.len();

        let cut = decrypt_with(key(1), &encrypted[..HEADER_BYTES - 1], whole).await;
        let stopped = decrypt_with(key(1), &encrypted[..whole - 1], whole).await;
        let trailing = decrypt_with(key(1), &padded, whole).await;

        assert!(matches!(
            cut,
            Err(TapedriveError::Privacy(PrivacyError::Object(ObjectError::ShortHeader)))
        ));
        assert!(matches!(
            stopped,
            Err(TapedriveError::Privacy(PrivacyError::Object(
                ObjectError::LengthMismatch { .. }
            )))
        ));
        assert!(matches!(
            trailing,
            Err(TapedriveError::Privacy(PrivacyError::Object(ObjectError::TrailingBytes)))
        ));
    }
}
