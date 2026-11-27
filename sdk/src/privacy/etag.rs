//! The etag a private write would store, worked out with no write

use tape_core::encoding::ErasureCode;
use tape_core::types::ContentType;
use tape_crypto::Hash;

use crate::error::TapedriveError;
use crate::privacy::read_key::ReadKey;
use crate::privacy::seal::seal_owned;
use crate::track::write::content_etag_named;

/// Get the etag a private one-track write of these bytes would store
///
/// The bytes are sealed under the content key of the name and encoded as the
/// write would encode them, and nothing is written. The same bytes under the
/// same name and content type give the same etag every time.
pub async fn private_content_etag<Data>(
    profile: ErasureCode,
    key: &ReadKey,
    name: &[u8],
    content_type: ContentType,
    data: Data,
) -> Result<Hash, TapedriveError>
where
    Data: AsRef<[u8]> + Send + 'static,
{
    let stored = key.encrypt_name(name)?;
    let content_key = key.content_key(name)?;
    let sealed = seal_owned(content_key, content_type, data).await?;
    let computed = content_etag_named(profile, stored.as_bytes(), sealed).await?;

    Ok(computed.etag)
}

#[cfg(test)]
mod tests {
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::track::types::TrackFlags;
    use tape_crypto::hash::hash;

    use crate::keys::operator::TapeOperator;
    use crate::keys::tape_key::TapeKey;
    use crate::privacy::seal::seal_bytes;
    use crate::privacy::sealed_object::SealedObject;
    use crate::track::write::inline_write_fits;

    use super::*;

    const NAME: &[u8] = b"notes/a.txt";
    const NOTE: &[u8] = b"a short note";

    /// A payload too big for an inline write, so its write is coded
    const PAGE_BYTES: usize = 64 * 1024;

    fn read_key(cassette: &TapeKey) -> ReadKey {
        cassette
            .derive_read_key()
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    async fn etag(cassette: &TapeKey, name: &[u8], content_type: ContentType, data: &[u8]) -> Hash {
        let key = read_key(cassette);

        private_content_etag(TAPENET_PROFILE, &key, name, content_type, data.to_vec())
            .await
            .expect("private etag")
    }

    /// Seal a payload as a private write of it under `NAME` does
    async fn seal(cassette: &TapeKey, data: &[u8]) -> SealedObject {
        seal_bytes(cassette, TrackFlags::PRIVATE, NAME, ContentType::TextPlain, data)
            .await
            .expect("seal")
            .expect("a private write is sealed")
    }

    // an inline private write stores the hash of its sealed bytes as its etag
    #[tokio::test]
    async fn inline_etag() {
        let cassette = TapeKey::generate();
        let sealed = seal(&cassette, NOTE).await;

        let computed = etag(&cassette, NAME, ContentType::TextPlain, NOTE).await;

        assert!(inline_write_fits(sealed.name.as_bytes(), sealed.data.len()));
        assert_eq!(computed, hash(&sealed.data));
    }

    // a coded private write stores the commitment of its sealed bytes as its etag
    #[tokio::test]
    async fn coded_etag() {
        let cassette = TapeKey::generate();
        let page = vec![0x5Au8; PAGE_BYTES];
        let sealed = seal(&cassette, &page).await;
        let stored_name = sealed.name.clone();
        let encoded = content_etag_named(TAPENET_PROFILE, stored_name.as_bytes(), sealed.data)
            .await
            .expect("encode the sealed bytes");

        let computed = etag(&cassette, NAME, ContentType::TextPlain, &page).await;

        assert!(encoded.plan.is_some());
        assert_eq!(computed, encoded.etag);
    }

    // the same file gives the same etag, and other bytes, another name or another content type give another
    #[tokio::test]
    async fn follows_content() {
        let cassette = TapeKey::generate();

        let first = etag(&cassette, NAME, ContentType::TextPlain, NOTE).await;
        let again = etag(&cassette, NAME, ContentType::TextPlain, NOTE).await;
        let changed = etag(&cassette, NAME, ContentType::TextPlain, b"a longer note").await;
        let renamed = etag(&cassette, b"notes/b.txt", ContentType::TextPlain, NOTE).await;
        let retyped = etag(&cassette, NAME, ContentType::TextMarkdown, NOTE).await;

        assert_eq!(first, again);
        assert_ne!(first, changed);
        assert_ne!(first, renamed);
        assert_ne!(first, retyped);
    }

    // another cassette gives another etag for the same file
    #[tokio::test]
    async fn follows_key() {
        let first = etag(&TapeKey::generate(), NAME, ContentType::TextPlain, NOTE).await;
        let second = etag(&TapeKey::generate(), NAME, ContentType::TextPlain, NOTE).await;

        assert_ne!(first, second);
    }
}
