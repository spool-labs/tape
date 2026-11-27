//! Seals an object held in memory as a one-track private write does, with no write

use tape_core::types::ContentType;

use crate::error::TapedriveError;
use crate::privacy::read_key::ReadKey;
use crate::privacy::seal::{seal_owned, Sealing};

/// The stored name and the stored bytes of one sealed object
pub struct SealedObject {
    /// A tape stores the object under this encrypted name
    pub name: String,
    /// A tape stores this encrypted file for the object
    pub data: Vec<u8>,
}

/// Seal an object held in memory under its plain name, and write nothing
///
/// The name is encrypted and the bytes are sealed under the content key of
/// the name, as a one-track private write seals them. The salt comes from
/// the content, so the same bytes under the same name and content type give
/// the same stored name and the same stored bytes every time.
///
/// A name outside the key's path fails with `PrivacyError::OutsidePath`.
pub async fn seal_object<Data>(
    key: &ReadKey,
    name: &[u8],
    content_type: ContentType,
    data: Data,
) -> Result<SealedObject, TapedriveError>
where
    Data: AsRef<[u8]> + Send + 'static,
{
    let sealing = Sealing::try_new(key, name)?;
    let data = seal_owned(sealing.key, content_type, data).await?;

    Ok(SealedObject {
        name: sealing.name,
        data,
    })
}

#[cfg(test)]
mod tests {
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::track::types::TrackFlags;
    use tape_core::types::StorageUnits;
    use tape_crypto::hash::hash;

    use crate::keys::operator::TapeOperator;
    use crate::keys::tape_key::TapeKey;
    use crate::privacy::errors::PrivacyError;
    use crate::privacy::etag::private_content_etag;
    use crate::privacy::seal::{is_encrypted_file, seal_bytes};
    use crate::privacy::testing::{inline_track, share_folder, Cluster};
    use crate::track::write::inline_write_fits;

    use super::*;

    const FOLDER: &[u8] = b"notes";
    const NAME: &[u8] = b"notes/a.txt";
    const OUTSIDE: &[u8] = b"photos/a.jpg";
    const NOTE: &[u8] = b"a short note";

    fn read_key(cassette: &TapeKey) -> ReadKey {
        cassette
            .derive_read_key()
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    /// Seal `NOTE` as text under a plain name
    async fn seal(key: &ReadKey, name: &[u8]) -> SealedObject {
        seal_object(key, name, ContentType::TextPlain, NOTE.to_vec())
            .await
            .expect("seal the object")
    }

    // the same object seals to the same stored name and stored bytes every time
    #[tokio::test]
    async fn repeatable() {
        let key = read_key(&TapeKey::generate());

        let first = seal(&key, NAME).await;
        let second = seal(&key, NAME).await;

        assert_eq!(first.name, second.name);
        assert_eq!(first.data, second.data);
        assert_ne!(first.name.as_bytes(), NAME);
        assert!(is_encrypted_file(&first.data));
    }

    // other bytes, another name or another content type seal to other stored bytes
    #[tokio::test]
    async fn follows_input() {
        let key = read_key(&TapeKey::generate());
        let first = seal(&key, NAME).await;

        let renamed = seal(&key, b"notes/b.txt").await;
        let changed = seal_object(&key, NAME, ContentType::TextPlain, b"a longer note".to_vec())
            .await
            .expect("seal other bytes");
        let retyped = seal_object(&key, NAME, ContentType::TextMarkdown, NOTE.to_vec())
            .await
            .expect("seal another type");

        assert_ne!(first.name, renamed.name);
        assert_ne!(first.data, renamed.data);
        assert_eq!(first.name, changed.name);
        assert_ne!(first.data, changed.data);
        assert_eq!(first.name, retyped.name);
        assert_ne!(first.data, retyped.data);
    }

    // an object seals to the stored name and stored bytes a one-track private write of it sends
    #[tokio::test]
    async fn matches_write() {
        let cassette = TapeKey::generate();
        let key = read_key(&cassette);
        let written = seal_bytes(&cassette, TrackFlags::PRIVATE, NAME, ContentType::TextPlain, NOTE)
            .await
            .expect("seal the write")
            .expect("a private write is sealed");
        let etag = private_content_etag(TAPENET_PROFILE, &key, NAME, ContentType::TextPlain, NOTE)
            .await
            .expect("the etag of the write");

        let sealed = seal(&key, NAME).await;

        assert_eq!(sealed.name, written.name);
        assert_eq!(sealed.data, written.data);
        assert!(inline_write_fits(sealed.name.as_bytes(), sealed.data.len()));
        assert_eq!(hash(&sealed.data), etag);
    }

    // a private read by plain name opens a sealed object held as a track
    #[tokio::test]
    async fn read_opens() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let key = read_key(&cassette);
        let sealed = seal(&key, NAME).await;
        let tape = cassette.address();
        let track_key = hash(sealed.name.as_bytes());
        let track = inline_track(tape, track_key, 0, TrackFlags::PRIVATE, &sealed.data);
        cluster.hold(track, &sealed.data);
        let mut plain = Vec::new();

        let opened = cluster
            .client
            .get_private_object_into(&key, NAME, &mut plain)
            .await
            .expect("read by plain name");

        assert_eq!(plain, NOTE);
        assert_eq!(opened.size, StorageUnits::from_bytes(NOTE.len() as u64));
        assert_eq!(opened.content_type, ContentType::TextPlain);
    }

    // an object with no name keeps an empty stored name
    #[tokio::test]
    async fn no_name() {
        let key = read_key(&TapeKey::generate());

        let sealed = seal(&key, b"").await;

        assert!(sealed.name.is_empty());
        assert!(is_encrypted_file(&sealed.data));
    }

    // the key of a folder seals a name under it as the tape's key does, and refuses one outside it
    #[tokio::test]
    async fn folder_key() {
        let owner = read_key(&TapeKey::generate());
        let folder = share_folder(&owner, FOLDER);
        let expected = seal(&owner, NAME).await;

        let sealed = seal(&folder, NAME).await;
        let refused = seal_object(&folder, OUTSIDE, ContentType::TextPlain, NOTE.to_vec()).await;

        assert_eq!(sealed.name, expected.name);
        assert_eq!(sealed.data, expected.data);
        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::OutsidePath))
        ));
    }
}
