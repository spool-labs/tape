//! Decides what a write puts on chain: sealed bytes, the bytes as sent, or a refusal

use core::mem::size_of;

use tokio::task::spawn_blocking;

use tape_core::track::types::{CompressedTrack, TrackFlags};
use tape_core::types::ContentType;
use tape_privacy::file::content_digest::hash_content;
use tape_privacy::file::content_key::ContentKey;
use tape_privacy::file::header::{get_stored_length, is_well_formed};
use tape_privacy::file::metadata::{Metadata, METADATA_BYTES};
use tape_privacy::file::seal::seal_with_content_digest;
use tape_privacy::file::types::{PlaintextLength, StoredLength};
use tape_privacy::segment::types::DEFAULT_SEGMENT_BYTES;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::privacy::errors::PrivacyError;
use crate::privacy::read_key::ReadKey;
use crate::privacy::sealed_object::SealedObject;

/// The sealed metadata starts with the content type, in this many bytes
const CONTENT_TYPE_BYTES: usize = size_of::<u16>();

/// The stored name and the content key of one sealed write
pub(crate) struct Sealing {
    pub name: String,
    pub key: ContentKey,
}

impl Sealing {
    /// Work out the stored name and the content key of a plain name under a read key
    pub(crate) fn try_new(read_key: &ReadKey, name: &[u8]) -> Result<Self, PrivacyError> {
        let key = read_key.content_key(name)?;
        let name = read_key.encrypt_name(name)?;

        Ok(Self { name, key })
    }
}

/// Work out the stored name and the content key of a write the SDK seals
///
/// Returns nothing when the bytes go out as sent: the write carries no
/// private flag, or the operator gives no read key.
pub(crate) fn plan_seal(
    operator: &impl TapeOperator,
    flags: u64,
    name: &[u8],
) -> Result<Option<Sealing>, PrivacyError> {
    if !TrackFlags::is_private(flags) {
        return Ok(None);
    }
    let Some(read_key) = operator.derive_read_key()? else {
        return Ok(None);
    };

    Ok(Some(Sealing::try_new(&read_key, name)?))
}

/// Seal the bytes of a write the SDK holds whole
///
/// Returns nothing when the bytes go out as sent. A private write with no
/// read key is refused here unless its bytes are already an encrypted file.
pub(crate) async fn seal_bytes(
    operator: &impl TapeOperator,
    flags: u64,
    name: &[u8],
    content_type: ContentType,
    data: &[u8],
) -> Result<Option<SealedObject>, TapedriveError> {
    let Some(sealing) = plan_seal(operator, flags, name)? else {
        check_sent(flags, is_encrypted_file(data))?;
        return Ok(None);
    };
    let data = seal_owned(sealing.key, content_type, data.to_vec()).await?;

    Ok(Some(SealedObject {
        name: sealing.name,
        data,
    }))
}

/// Hash and seal a whole payload on a blocking thread
///
/// The salt comes from the content, so the same bytes under the same name
/// and content type seal to the same bytes every time.
pub(crate) async fn seal_owned<Data>(
    key: ContentKey,
    content_type: ContentType,
    data: Data,
) -> Result<Vec<u8>, TapedriveError>
where
    Data: AsRef<[u8]> + Send + 'static,
{
    let seal = move || seal_whole(&key, content_type, data.as_ref());
    match spawn_blocking(seal).await {
        Ok(sealed) => Ok(sealed?),
        Err(join) => Err(TapedriveError::Encoding(format!("seal task failed: {join}"))),
    }
}

/// Pack a content type into the bytes a file seals at its front
pub(crate) fn to_metadata(content_type: ContentType) -> Metadata {
    let mut metadata = [0u8; METADATA_BYTES];
    metadata[..CONTENT_TYPE_BYTES].copy_from_slice(&u16::from(content_type).to_le_bytes());

    Metadata(metadata)
}

/// Read the content type a file sealed at its front, unknown for a value this build has no type for
pub(crate) fn to_content_type(metadata: Metadata) -> ContentType {
    let mut packed = [0u8; CONTENT_TYPE_BYTES];
    packed.copy_from_slice(&metadata.0[..CONTENT_TYPE_BYTES]);

    ContentType::try_from(u16::from_le_bytes(packed)).unwrap_or(ContentType::Unknown)
}

/// Report whether bytes are laid out as an encrypted file of their own length
pub(crate) fn is_encrypted_file(data: &[u8]) -> bool {
    is_well_formed(data, StoredLength(data.len() as u64))
}

/// The content type the chain gets for bytes that go out as sent
pub(crate) fn sent_content_type(flags: u64, content_type: ContentType) -> ContentType {
    match TrackFlags::is_private(flags) {
        true => ContentType::Unknown,
        false => content_type,
    }
}

/// Refuse a private write with no read key whose bytes are no encrypted file
pub(crate) fn check_sent(flags: u64, is_encrypted: bool) -> Result<(), PrivacyError> {
    if TrackFlags::is_private(flags) && !is_encrypted {
        return Err(PrivacyError::PlainBytes);
    }

    Ok(())
}

/// Refuse a write that carried no private flag, landed private and sent these bytes
pub(crate) fn check_landed(
    flags: u64,
    track: &CompressedTrack,
    data: &[u8],
) -> Result<(), PrivacyError> {
    check_landed_as(flags, track, is_encrypted_file(data))
}

/// Refuse a write that carried no private flag, landed private and sent no encrypted file
pub(crate) fn check_landed_as(
    flags: u64,
    track: &CompressedTrack,
    is_encrypted: bool,
) -> Result<(), PrivacyError> {
    if TrackFlags::is_private(flags) || !track.is_private() || is_encrypted {
        return Ok(());
    }

    Err(PrivacyError::LandedPlain)
}

/// Seal a payload under a salt made from its content
fn seal_whole(
    key: &ContentKey,
    content_type: ContentType,
    data: &[u8],
) -> Result<Vec<u8>, PrivacyError> {
    let length = PlaintextLength(data.len() as u64);
    let stored_length = get_stored_length(length, DEFAULT_SEGMENT_BYTES)?;
    let digest = hash_content(data, DEFAULT_SEGMENT_BYTES, length)?;

    let mut sealed = Vec::with_capacity(stored_length.0 as usize);
    seal_with_content_digest(key, &to_metadata(content_type), data, digest, &mut sealed)?;

    Ok(sealed)
}

#[cfg(test)]
mod tests {
    use super::*;

    use bytemuck::Zeroable;
    use tape_crypto::address::Address;
    use tape_crypto::ed25519::Keypair;
    use tape_privacy::file::content_key::CONTENT_KEY_BYTES;
    use tape_privacy::file::open::open;
    use tape_privacy::keys::encryption_key::{EncryptionKey, ENCRYPTION_KEY_BYTES};

    use crate::keys::operator::TapeDelegate;
    use crate::keys::tape_key::TapeKey;

    const NAME: &[u8] = b"notes/a.txt";
    const PLAIN: &[u8] = b"a short note";

    fn content_key() -> ContentKey {
        ContentKey::new([0x11; CONTENT_KEY_BYTES])
    }

    fn delegate() -> TapeDelegate {
        TapeDelegate::new(Keypair::new(&mut rand::thread_rng()), Address::new_unique())
    }

    fn private_track() -> CompressedTrack {
        CompressedTrack {
            flags: TrackFlags::PRIVATE,
            ..CompressedTrack::zeroed()
        }
    }

    // the same bytes seal to the same file, and the file opens to them with their content type
    #[tokio::test]
    async fn repeatable() {
        let first = seal_owned(content_key(), ContentType::TextPlain, PLAIN.to_vec())
            .await
            .expect("first seal");
        let second = seal_owned(content_key(), ContentType::TextPlain, PLAIN.to_vec())
            .await
            .expect("second seal");
        let mut opened = Vec::new();

        let metadata = open(
            &content_key(),
            first.as_slice(),
            StoredLength(first.len() as u64),
            &mut opened,
        )
        .expect("open");

        assert_eq!(first, second);
        assert_eq!(opened, PLAIN);
        assert_eq!(to_content_type(metadata), ContentType::TextPlain);
        assert!(is_encrypted_file(&first));
    }

    // the metadata holds the content type as two little-endian bytes, then zeros
    #[test]
    fn metadata_layout() {
        let metadata = to_metadata(ContentType::TextPlain);
        let packed = u16::from(ContentType::TextPlain).to_le_bytes();

        assert_eq!(metadata.0[..CONTENT_TYPE_BYTES], packed);
        assert_eq!(metadata.0[CONTENT_TYPE_BYTES..], [0u8; METADATA_BYTES - CONTENT_TYPE_BYTES]);
        assert_eq!(to_content_type(Metadata([0xFF; METADATA_BYTES])), ContentType::Unknown);
    }

    // a write with no private flag goes out as sent, whoever writes it
    #[tokio::test]
    async fn public_write() {
        let owner = TapeKey::generate();

        let sealed = seal_bytes(&owner, TrackFlags::NONE, NAME, ContentType::TextPlain, PLAIN)
            .await
            .expect("public write");

        assert!(sealed.is_none());
    }

    // an owner's private write is sealed under an encrypted name
    #[tokio::test]
    async fn owner_seals() {
        let owner = TapeKey::generate();

        let sealed = seal_bytes(&owner, TrackFlags::PRIVATE, NAME, ContentType::TextPlain, PLAIN)
            .await
            .expect("private write")
            .expect("sealed");

        assert_ne!(sealed.name.as_bytes(), NAME);
        assert!(is_encrypted_file(&sealed.data));
    }

    // a delegate with no encryption key sends an encrypted file as it is and is refused plain bytes
    #[tokio::test]
    async fn no_key() {
        let delegate = delegate();
        let encrypted = seal_owned(content_key(), ContentType::Unknown, PLAIN.to_vec())
            .await
            .expect("seal");

        let sent = seal_bytes(&delegate, TrackFlags::PRIVATE, NAME, ContentType::Unknown, &encrypted)
            .await
            .expect("encrypted file");
        let refused = seal_bytes(&delegate, TrackFlags::PRIVATE, NAME, ContentType::Unknown, PLAIN).await;

        assert!(sent.is_none());
        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::PlainBytes))
        ));
    }

    // a delegate that was given the encryption key seals as the owner does
    #[tokio::test]
    async fn delegate_seals() {
        let mut delegate = delegate();
        delegate.set_encryption_key(EncryptionKey::new([0x42; ENCRYPTION_KEY_BYTES]));

        let sealed = seal_bytes(&delegate, TrackFlags::PRIVATE, NAME, ContentType::Unknown, PLAIN)
            .await
            .expect("private write");

        assert!(sealed.is_some());
    }

    // only plain bytes sent with no flag to a track that landed private are refused
    #[test]
    fn landed() {
        let private = private_track();
        let public = CompressedTrack::zeroed();

        assert!(matches!(
            check_landed(TrackFlags::NONE, &private, PLAIN),
            Err(PrivacyError::LandedPlain)
        ));
        assert!(check_landed(TrackFlags::PRIVATE, &private, PLAIN).is_ok());
        assert!(check_landed(TrackFlags::NONE, &public, PLAIN).is_ok());
        assert!(check_landed_as(TrackFlags::NONE, &private, true).is_ok());
    }

    // the chain gets no content type for a private write that goes out as sent
    #[test]
    fn sent_type() {
        let private = sent_content_type(TrackFlags::PRIVATE, ContentType::TextPlain);
        let public = sent_content_type(TrackFlags::NONE, ContentType::TextPlain);

        assert_eq!(private, ContentType::Unknown);
        assert_eq!(public, ContentType::TextPlain);
    }
}
