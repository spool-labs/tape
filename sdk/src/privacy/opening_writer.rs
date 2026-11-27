//! Takes the stored bytes of an encrypted file and writes its plaintext, one verified segment at a time

use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use tokio::io::AsyncWrite;

use tape_core::types::StorageUnits;
use tape_privacy::file::content_key::ContentKey;
use tape_privacy::file::errors::FileError;
use tape_privacy::file::header::HEADER_BYTES;
use tape_privacy::file::types::StoredLength;
use tape_privacy::segment::opener::SegmentOpener;
use tape_privacy::segment::types::SegmentIndex;

use crate::privacy::errors::to_io_error;
use crate::privacy::read::OpenedObject;
use crate::privacy::seal::to_content_type;

/// Opens an encrypted file as its stored bytes are written in
///
/// A segment reaches the inner writer only after its tag verifies, so no
/// unchecked plaintext leaves this writer.
pub(crate) struct OpeningWriter<Writer> {
    writer: Writer,
    key: ContentKey,
    stored_length: StoredLength,
    opener: Option<SegmentOpener>,

    stored: Vec<u8>,
    taken: u64,
    next: u64,

    plain: Vec<u8>,
    sent: usize,
    opened: u64,
}

impl<Writer: AsyncWrite + Unpin> OpeningWriter<Writer> {
    /// Open a file of `stored_length` bytes into `writer`
    ///
    /// `stored_length` is the length the storage layer holds for the file.
    pub(crate) fn new(writer: Writer, key: ContentKey, stored_length: StoredLength) -> Self {
        Self {
            writer,
            key,
            stored_length,
            opener: None,
            stored: Vec::new(),
            taken: 0,
            next: 0,
            plain: Vec::new(),
            sent: 0,
            opened: 0,
        }
    }

    /// End the open once every stored byte is written in and flushed
    ///
    /// A file that stopped before its last segment is refused.
    pub(crate) fn finish(self) -> Result<OpenedObject, FileError> {
        let opener = self.opener.ok_or(FileError::ShortHeader)?;
        if self.next != opener.header().segment_count().0 {
            return Err(FileError::LengthMismatch {
                expected: self.stored_length,
                actual: StoredLength(self.taken),
            });
        }

        Ok(OpenedObject {
            size: StorageUnits::from_bytes(self.opened),
            content_type: to_content_type(opener.metadata()),
        })
    }

    /// The stored bytes the header or the next segment is made of
    fn wanted(&self) -> Result<usize, FileError> {
        let Some(opener) = &self.opener else {
            return Ok(HEADER_BYTES);
        };
        if self.next == opener.header().segment_count().0 {
            return Err(FileError::TrailingBytes);
        }

        let range = opener.stored_range(SegmentIndex(self.next))?;

        Ok((range.end.0 - range.start.0) as usize)
    }

    /// Check the header, or open the segment, that `stored` now holds whole
    fn open_stored(&mut self) -> Result<(), FileError> {
        let Some(opener) = &self.opener else {
            let opener = SegmentOpener::try_new(&self.key, &self.stored, self.stored_length)?;
            self.opener = Some(opener);
            self.stored.clear();
            return Ok(());
        };

        opener.open_segment(SegmentIndex(self.next), &mut self.stored)?;
        std::mem::swap(&mut self.plain, &mut self.stored);
        self.stored.clear();
        self.sent = 0;
        self.next += 1;
        self.opened += self.plain.len() as u64;

        Ok(())
    }

    /// Hand the opened segment to the inner writer before any more is taken in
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

impl<Writer: AsyncWrite + Unpin> AsyncWrite for OpeningWriter<Writer> {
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
            writer.open_stored().map_err(to_io_error)?;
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
    use tape_privacy::file::content_key::CONTENT_KEY_BYTES;
    use tape_privacy::file::seal::seal_with_segment_bytes;
    use tape_privacy::file::types::PlaintextLength;
    use tape_privacy::segment::types::SegmentSize;

    use crate::error::TapedriveError;
    use crate::privacy::errors::{from_io_error, PrivacyError};
    use crate::privacy::seal::to_metadata;

    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const PLAINTEXT_BYTES: usize = 150;
    const FEED_BYTES: usize = 7;

    fn key(byte: u8) -> ContentKey {
        ContentKey::new([byte; CONTENT_KEY_BYTES])
    }

    fn payload(length: usize) -> Vec<u8> {
        (0..length).map(|index| index as u8).collect()
    }

    fn seal(payload: &[u8]) -> Vec<u8> {
        let mut sealed = Vec::new();
        seal_with_segment_bytes(
            &key(1),
            &to_metadata(ContentType::TextPlain),
            SEGMENT_BYTES,
            payload,
            PlaintextLength(payload.len() as u64),
            &mut sealed,
        )
        .expect("seal");

        sealed
    }

    /// Feed stored bytes in small pieces, as chunk reads would
    async fn open_with(
        key: ContentKey,
        stored: &[u8],
        stored_length: usize,
    ) -> Result<(OpenedObject, Vec<u8>), TapedriveError> {
        let mut plain = Vec::new();
        let length = StoredLength(stored_length as u64);
        let mut opening = OpeningWriter::new(&mut plain, key, length);
        for piece in stored.chunks(FEED_BYTES) {
            opening.write_all(piece).await.map_err(from_io_error)?;
        }
        opening.flush().await.map_err(from_io_error)?;
        let opened = opening.finish().map_err(PrivacyError::File)?;

        Ok((opened, plain))
    }

    // a sealed file opens to its payload, its size and its content type
    #[tokio::test]
    async fn opens() {
        let payload = payload(PLAINTEXT_BYTES);
        let sealed = seal(&payload);

        let (opened, plain) = open_with(key(1), &sealed, sealed.len()).await.expect("open");

        assert_eq!(plain, payload);
        assert_eq!(opened.size, StorageUnits::from_bytes(PLAINTEXT_BYTES as u64));
        assert_eq!(opened.content_type, ContentType::TextPlain);
    }

    // an empty payload opens to nothing
    #[tokio::test]
    async fn empty_payload() {
        let sealed = seal(&[]);

        let (opened, plain) = open_with(key(1), &sealed, sealed.len()).await.expect("open");

        assert!(plain.is_empty());
        assert_eq!(opened.size, StorageUnits::zero());
    }

    // another key is refused at the header, before any plaintext
    #[tokio::test]
    async fn wrong_key() {
        let sealed = seal(&payload(PLAINTEXT_BYTES));

        let refused = open_with(key(2), &sealed, sealed.len()).await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::File(FileError::WrongKey)))
        ));
    }

    // a changed segment is refused and its plaintext never reaches the writer
    #[tokio::test]
    async fn changed_segment() {
        let mut sealed = seal(&payload(PLAINTEXT_BYTES));
        let last = sealed.len() - 1;
        sealed[last] ^= 0xFF;

        let refused = open_with(key(1), &sealed, sealed.len()).await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::File(
                FileError::SegmentAuthentication { .. }
            )))
        ));
    }

    // plain bytes fail with the marker error
    #[tokio::test]
    async fn plain_bytes() {
        let plain = payload(PLAINTEXT_BYTES);

        let refused = open_with(key(1), &plain, plain.len()).await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::File(FileError::BadMarker)))
        ));
    }

    // a file cut short, and one with bytes after its last segment, are refused
    #[tokio::test]
    async fn wrong_length() {
        let sealed = seal(&payload(PLAINTEXT_BYTES));
        let mut padded = sealed.clone();
        padded.push(0);

        let cut = open_with(key(1), &sealed[..HEADER_BYTES - 1], sealed.len()).await;
        let stopped = open_with(key(1), &sealed[..sealed.len() - 1], sealed.len()).await;
        let trailing = open_with(key(1), &padded, sealed.len()).await;

        assert!(matches!(
            cut,
            Err(TapedriveError::Privacy(PrivacyError::File(FileError::ShortHeader)))
        ));
        assert!(matches!(
            stopped,
            Err(TapedriveError::Privacy(PrivacyError::File(
                FileError::LengthMismatch { .. }
            )))
        ));
        assert!(matches!(
            trailing,
            Err(TapedriveError::Privacy(PrivacyError::File(FileError::TrailingBytes)))
        ));
    }
}
