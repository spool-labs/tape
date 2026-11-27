//! Checks the head of a private object and gives its plain size and content type

use core::ops::Range;

use tape_core::types::StorageUnits;
use tape_privacy::file::types::{PlaintextOffset, StoredLength};
use tape_privacy::segment::opener::SegmentOpener;

use crate::privacy::errors::PrivacyError;
use crate::privacy::range_opener::RangeOpener;
use crate::privacy::read::OpenedObject;
use crate::privacy::read_key::ReadKey;
use crate::privacy::seal::to_content_type;

/// Opens a private object for a caller that fetches the stored bytes itself
///
/// The head is checked once, when the opener is made. A caller that wants
/// plaintext turns the opener into a `RangeOpener`.
pub struct ObjectOpener(SegmentOpener);

impl ObjectOpener {
    /// Check the head of the private object stored under a plain name
    ///
    /// `head` holds at least the first `HEADER_BYTES` bytes of the stored
    /// file, and `stored_size` is the size the tape holds for the file. The
    /// head must carry the marker and the version of an encrypted file, the
    /// hash of the content key of `name`, and a length that gives
    /// `stored_size`. Any other head fails with the `FileError` of its first
    /// failed check: `ShortHeader`, `BadMarker`, `BadVersion`, `WrongKey` for
    /// another key or another name, `LengthMismatch`, or
    /// `MetadataAuthentication` for a head changed since it was sealed.
    ///
    /// A name outside the key's path fails with `PrivacyError::OutsidePath`.
    pub fn try_new(
        key: &ReadKey,
        name: &[u8],
        head: &[u8],
        stored_size: StorageUnits,
    ) -> Result<Self, PrivacyError> {
        let content_key = key.content_key(name)?;
        let stored_length = StoredLength(stored_size.to_bytes());
        let opener = SegmentOpener::try_new(&content_key, head, stored_length)?;

        Ok(Self(opener))
    }

    /// The plain size of the object and the content type sealed in its head
    pub fn opened(&self) -> OpenedObject {
        let length = self.0.header().plaintext_length;

        OpenedObject {
            size: StorageUnits::from_bytes(length.0),
            content_type: to_content_type(self.0.metadata()),
        }
    }

    /// Start opening a plaintext byte range of the object
    ///
    /// A range that runs past the plain size, or whose ends are swapped,
    /// fails with `FileError::RangeOutOfBounds`.
    pub fn into_range(
        self,
        range: Range<PlaintextOffset>,
    ) -> Result<RangeOpener, PrivacyError> {
        RangeOpener::try_new(self.0, range)
    }
}

#[cfg(test)]
mod tests {
    use tape_core::types::ContentType;
    use tape_privacy::file::errors::FileError;
    use tape_privacy::file::header::{FIXED_HEADER_BYTES, HEADER_BYTES, MARKER};
    use tape_privacy::segment::types::DEFAULT_SEGMENT_BYTES;

    use crate::keys::operator::TapeOperator;
    use crate::keys::tape_key::TapeKey;
    use crate::privacy::sealed_object::seal_object;
    use crate::privacy::size::get_stored_size;
    use crate::privacy::testing::share_folder;

    use super::*;

    const FOLDER: &[u8] = b"notes";
    const NAME: &[u8] = b"notes/a.txt";
    const OTHER_NAME: &[u8] = b"notes/b.txt";
    const OUTSIDE: &[u8] = b"photos/a.jpg";
    const NOTE: &[u8] = b"a short note";

    /// The version byte follows the marker
    const VERSION_AT: usize = MARKER.len();

    fn read_key() -> ReadKey {
        TapeKey::generate()
            .derive_read_key()
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    /// Seal a payload as markdown under `NAME`, as a private write of it does
    async fn seal(key: &ReadKey, payload: &[u8]) -> Vec<u8> {
        seal_object(key, NAME, ContentType::TextMarkdown, payload.to_vec())
            .await
            .expect("seal the object")
            .data
    }

    fn stored_size(sealed: &[u8]) -> StorageUnits {
        StorageUnits::from_bytes(sealed.len() as u64)
    }

    /// Check the head of a sealed file as the object stored under a name
    fn try_open(key: &ReadKey, name: &[u8], sealed: &[u8]) -> Result<ObjectOpener, PrivacyError> {
        ObjectOpener::try_new(key, name, &sealed[..HEADER_BYTES], stored_size(sealed))
    }

    fn whole(size: StorageUnits) -> Range<PlaintextOffset> {
        PlaintextOffset(0)..PlaintextOffset(size.to_bytes())
    }

    /// Open a whole sealed file from its head and the stored bytes after it
    fn open_whole(key: &ReadKey, sealed: &[u8]) -> Vec<u8> {
        let opener = try_open(key, NAME, sealed).expect("check the head");
        let size = opener.opened().size;
        let mut range = opener.into_range(whole(size)).expect("start the range");
        let stored = range.stored_range();
        let fetched = &sealed[stored.start.0 as usize..stored.end.0 as usize];

        let plain = range.open_next(fetched).expect("open the stored bytes");
        range.finish().expect("finish");

        plain
    }

    // the head gives the plain size and the sealed content type, with no payload byte
    #[tokio::test]
    async fn head_alone() {
        let key = read_key();
        let sealed = seal(&key, NOTE).await;
        let plain_size = StorageUnits::from_bytes(NOTE.len() as u64);

        let opener = try_open(&key, NAME, &sealed).expect("check the head");

        assert_eq!(opener.opened().size, plain_size);
        assert_eq!(opener.opened().content_type, ContentType::TextMarkdown);
        assert_eq!(get_stored_size(plain_size).expect("stored size"), stored_size(&sealed));
    }

    // an object a private write sealed opens to its bytes, small, across segments and empty
    #[tokio::test]
    async fn opens_sealed() {
        let key = read_key();
        let long = vec![0x5Au8; 2 * DEFAULT_SEGMENT_BYTES.0 as usize + 9];

        for payload in [NOTE, long.as_slice(), b"".as_slice()] {
            let sealed = seal(&key, payload).await;

            assert_eq!(open_whole(&key, &sealed), payload);
        }
    }

    // a head longer than the header is taken by its first bytes
    #[tokio::test]
    async fn long_head() {
        let key = read_key();
        let sealed = seal(&key, NOTE).await;

        let opener = ObjectOpener::try_new(&key, NAME, &sealed, stored_size(&sealed));

        assert!(opener.is_ok());
    }

    // another cassette's key is refused as the wrong key
    #[tokio::test]
    async fn wrong_key() {
        let sealed = seal(&read_key(), NOTE).await;

        let refused = try_open(&read_key(), NAME, &sealed);

        assert!(matches!(
            refused,
            Err(PrivacyError::File(FileError::WrongKey))
        ));
    }

    // another name gives another content key, so its open is refused as the wrong key
    #[tokio::test]
    async fn wrong_name() {
        let key = read_key();
        let sealed = seal(&key, NOTE).await;

        let refused = try_open(&key, OTHER_NAME, &sealed);

        assert!(matches!(
            refused,
            Err(PrivacyError::File(FileError::WrongKey))
        ));
    }

    // the key of a folder opens an object under it and refuses a name outside it
    #[tokio::test]
    async fn folder_key() {
        let owner = read_key();
        let folder = share_folder(&owner, FOLDER);
        let sealed = seal(&owner, NOTE).await;

        let opened = try_open(&folder, NAME, &sealed);
        let outside = try_open(&folder, OUTSIDE, &sealed);

        assert!(opened.is_ok());
        assert!(matches!(outside, Err(PrivacyError::OutsidePath)));
    }

    // plain bytes are refused by the marker, and another version by its number
    #[tokio::test]
    async fn foreign_head() {
        let key = read_key();
        let sealed = seal(&key, NOTE).await;
        let plain = vec![0x42u8; sealed.len()];
        let mut newer = sealed.clone();
        newer[VERSION_AT] += 1;

        let unmarked = try_open(&key, NAME, &plain);
        let unversioned = try_open(&key, NAME, &newer);

        assert!(matches!(
            unmarked,
            Err(PrivacyError::File(FileError::BadMarker))
        ));
        assert!(matches!(
            unversioned,
            Err(PrivacyError::File(FileError::BadVersion { .. }))
        ));
    }

    // a stored size the head disagrees with is refused, one byte over and one byte under
    #[tokio::test]
    async fn wrong_size() {
        let key = read_key();
        let sealed = seal(&key, NOTE).await;
        let head = &sealed[..HEADER_BYTES];
        let size = sealed.len() as u64;

        for stored in [size - 1, size + 1] {
            let stored = StorageUnits::from_bytes(stored);

            let refused = ObjectOpener::try_new(&key, NAME, head, stored);

            assert!(matches!(
                refused,
                Err(PrivacyError::File(FileError::LengthMismatch { .. }))
            ));
        }
    }

    // a head cut short is refused
    #[tokio::test]
    async fn short_head() {
        let key = read_key();
        let sealed = seal(&key, NOTE).await;
        let cut = &sealed[..HEADER_BYTES - 1];

        let refused = ObjectOpener::try_new(&key, NAME, cut, stored_size(&sealed));

        assert!(matches!(
            refused,
            Err(PrivacyError::File(FileError::ShortHeader))
        ));
    }

    // a changed byte of the salt or of the sealed content type fails the head's own check
    #[tokio::test]
    async fn changed_head() {
        let key = read_key();
        let sealed = seal(&key, NOTE).await;

        for at in [FIXED_HEADER_BYTES - 1, FIXED_HEADER_BYTES] {
            let mut changed = sealed.clone();
            changed[at] ^= 0x01;

            let refused = try_open(&key, NAME, &changed);

            assert!(matches!(
                refused,
                Err(PrivacyError::File(FileError::MetadataAuthentication))
            ));
        }
    }
}
