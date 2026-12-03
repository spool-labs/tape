//! Decides what a write puts on chain: encrypted bytes, the bytes as given, or a refusal

use std::io::Cursor;

use bytemuck::Zeroable;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::task::spawn_blocking;

use tape_api::instruction::MAX_NAME_LEN;
use tape_api::state::Tape;
use tape_core::track::types::{CompressedTrack, TrackFlags};
use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::hash::{hash, Hash};
use tape_digest::content_digest::ContentDigest;
use tape_privacy::encrypt::object::encrypt_whole;
use tape_privacy::encrypt::segments::SegmentEncryptor;
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::read_key::{ReadKey, MAX_NAME_BYTES};
use tape_privacy::object::content_key::ContentKey;
use tape_privacy::object::header::{
    get_encrypted_size, is_encrypted_object, is_well_formed, FIXED_HEADER_BYTES,
};
use tape_privacy::object::metadata::to_metadata;
use tape_privacy::object::types::{EncryptedLength, PlaintextLength};
use tape_privacy::segment::types::DEFAULT_SEGMENT_BYTES;
use tape_protocol::Api;
use tape_rpc::Rpc;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::stream::privacy::{EncryptingReader, StoredReader};
use crate::tapedrive::Tapedrive;

/// The privacy crate and the program share one limit on a stored name
const _: () = assert!(MAX_NAME_BYTES == MAX_NAME_LEN);

/// A write as it goes on a tape, whether the SDK encrypted it or stored it as given
pub(crate) struct StoredWrite<Payload> {
    /// The track's name, plaintext or ciphertext, and empty for a write with no name
    pub name: Vec<u8>,
    /// The chain gets this content type, which is unknown for a private write
    pub content_type: ContentType,
    /// The size of the stored payload
    pub size: StorageUnits,
    /// The stored bytes, or a reader that gives them
    pub payload: Payload,
    /// The landed check goes by this, and so does a hint about the caller's bytes
    pub encrypted_by: EncryptedBy,
    /// A large file of this write takes this `file_key_hash`, where it is known with no pass over the stored bytes
    pub file_key_hash: Option<Hash>,
}

/// Who encrypted the bytes of a write
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EncryptedBy {
    /// The SDK encrypted the bytes
    Sdk,
    /// The bytes are stored as given, and the caller gave an encrypted object
    Caller,
    /// The bytes are stored as given and are plain
    Nobody,
}

impl EncryptedBy {
    /// Refuse a write whose plain bytes landed on a private track
    pub(crate) fn check_landed(self, track: &CompressedTrack) -> Result<(), PrivacyError> {
        if self == Self::Nobody && track.is_private() {
            return Err(PrivacyError::LandedPlain);
        }

        Ok(())
    }

    /// Keep an upload plan or a track address of the caller's bytes, which a write the SDK encrypted can't use
    pub(crate) fn keep_if_unchanged<Hint>(self, hint: Option<Hint>) -> Option<Hint> {
        match self {
            Self::Sdk => None,
            Self::Caller | Self::Nobody => hint,
        }
    }
}

/// A write stores these bytes: the caller's own as given, or the object the SDK encrypted
pub(crate) enum StoredBytes<Data> {
    /// The caller's own bytes, as given
    AsGiven(Data),
    /// The object the SDK encrypted
    Encrypted(Vec<u8>),
}

impl<Data> StoredBytes<Data>
where
    Data: AsRef<[u8]> + Into<Vec<u8>>,
{
    /// Borrow the stored bytes
    pub(crate) fn as_slice(&self) -> &[u8] {
        match self {
            Self::AsGiven(data) => data.as_ref(),
            Self::Encrypted(object) => object,
        }
    }

    /// Take the stored bytes, with a copy only of bytes the caller lent
    pub(crate) fn into_vec(self) -> Vec<u8> {
        match self {
            Self::AsGiven(data) => data.into(),
            Self::Encrypted(object) => object,
        }
    }
}

/// Report whether the SDK encrypts a write: it carries the private flag and the operator gives a read key
///
/// A private name the key can't store is refused here, so a caller that asks
/// before it touches its payload fails early.
pub(crate) fn is_encrypted_write(
    operator: &impl TapeOperator,
    flags: u64,
    name: &[u8],
) -> Result<bool, PrivacyError> {
    let Some(read_key) = find_name_key(operator, flags)? else {
        return Ok(false);
    };
    read_key.encrypt_name(name)?;

    Ok(true)
}

/// Resolve the live write `ReadKey` (bound to on-chain `(tape.id, tape.rewind_count, tape.encryption_index)`)
/// when the write is private and the operator holds an encryption key.
///
/// Validates `name` before touching RPC so invalid names fail without a network round-trip.
pub(crate) async fn resolve_write_read_key<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    flags: u64,
    name: &[u8],
) -> Result<Option<ReadKey>, TapedriveError> {
    let Some(probe) = find_name_key(operator, flags)? else {
        return Ok(None);
    };
    probe.encrypt_name(name)?;
    let tape = client.get_tape(&operator.address()).await?;

    Ok(operator.derive_read_key(&tape)?)
}

/// Resolve the live write `ReadKey` once for a batch of objects.
pub(crate) async fn resolve_batch_read_key<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    flags: u64,
) -> Result<Option<ReadKey>, TapedriveError> {
    if find_name_key(operator, flags)?.is_none() {
        return Ok(None);
    }
    let tape = client.get_tape(&operator.address()).await?;

    Ok(operator.derive_read_key(&tape)?)
}

/// Derive a write `ReadKey` from an already-fetched `Tape` when the write is private.
pub(crate) fn derive_write_read_key(
    operator: &impl TapeOperator,
    tape: &Tape,
    flags: u64,
) -> Result<Option<ReadKey>, PrivacyError> {
    if !TrackFlags::is_private(flags) {
        return Ok(None);
    }

    operator.derive_read_key(tape)
}

/// Get the size a write of this plain size takes on a tape, which is its encrypted size when the SDK encrypts it
///
/// A private name the key can't store is refused here too.
pub(crate) fn get_write_size(
    operator: &impl TapeOperator,
    flags: u64,
    name: &[u8],
    size: StorageUnits,
) -> Result<StorageUnits, PrivacyError> {
    match is_encrypted_write(operator, flags, name)? {
        true => get_encrypted_size(size),
        false => Ok(size),
    }
}

/// Refuse a name that goes on chain as given and is longer than `MAX_NAME_LEN` bytes
pub(crate) fn can_store_name(name: &[u8]) -> Result<(), TapedriveError> {
    let length = name.len();
    if length > MAX_NAME_LEN {
        return Err(TapedriveError::InvalidArgument(format!(
            "name takes {length} bytes, and the limit is {MAX_NAME_LEN}"
        )));
    }

    Ok(())
}

/// Encrypt a private write the SDK holds whole, fetching the live `Tape` when encrypting
pub(crate) async fn encrypt_if_private<Blockchain: Rpc, Cluster: Api, Data>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    flags: u64,
    name: &[u8],
    content_type: ContentType,
    data: Data,
) -> Result<StoredWrite<StoredBytes<Data>>, TapedriveError>
where
    Data: AsRef<[u8]> + Into<Vec<u8>> + Send,
{
    let read_key = resolve_write_read_key(client, operator, flags, name).await?;

    encrypt_if_private_with_key(read_key.as_ref(), flags, name, content_type, data).await
}

/// Encrypt a private write the SDK holds whole using a resolved `ReadKey`, and return a public one as given
///
/// A private write is encrypted when `read_key` is present, and a name that
/// key can't store is refused. With no read key the bytes are stored as given,
/// and a private write is refused unless they are an encrypted object already.
/// A name stored as given is refused when it is too long.
///
/// A large file takes the hash of its name as its `file_key_hash`. With no
/// name, an object the SDK encrypted takes the hash of its fixed header, and
/// bytes stored as given have none until their caller hashes them.
pub(crate) async fn encrypt_if_private_with_key<Data>(
    read_key: Option<&ReadKey>,
    flags: u64,
    name: &[u8],
    content_type: ContentType,
    data: Data,
) -> Result<StoredWrite<StoredBytes<Data>>, TapedriveError>
where
    Data: AsRef<[u8]> + Into<Vec<u8>> + Send,
{
    let Some(read_key) = read_key else {
        can_store_name(name)?;
        let encrypted_by = to_encrypted_by(flags, is_encrypted_object(data.as_ref()))?;
        let file_key_hash = match name.is_empty() {
            true => None,
            false => Some(hash(name)),
        };

        return Ok(StoredWrite {
            name: name.to_vec(),
            content_type: sent_content_type(flags, content_type),
            size: StorageUnits::from_bytes(data.as_ref().len() as u64),
            payload: StoredBytes::AsGiven(data),
            encrypted_by,
            file_key_hash,
        });
    };
    let (key, encryption_index) = read_key.write_content_key(name)?;
    let name = read_key.encrypt_name(name)?.into_bytes();
    let object = encrypt_owned(key, encryption_index, content_type, data.into()).await?;
    // the plain payload's hash would let anyone confirm a guess at it, so the fixed header stands for the object
    let file_key_hash = match name.is_empty() {
        true => hash(&object[..FIXED_HEADER_BYTES]),
        false => hash(&name),
    };

    Ok(StoredWrite {
        name,
        content_type: ContentType::Unknown,
        size: StorageUnits::from_bytes(object.len() as u64),
        payload: StoredBytes::Encrypted(object),
        encrypted_by: EncryptedBy::Sdk,
        file_key_hash: Some(file_key_hash),
    })
}

/// Encrypt a private write from a reader, fetching the live `Tape` when encrypting
#[allow(clippy::too_many_arguments)]
pub(crate) async fn encrypt_reader_if_private<Blockchain: Rpc, Cluster: Api, Reader>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    flags: u64,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    digest: Option<ContentDigest>,
    reader: Reader,
) -> Result<StoredWrite<StoredReader<Reader>>, TapedriveError>
where
    Reader: AsyncRead + Unpin,
{
    if let Some(digest) = &digest {
        if digest.payload_length().0 != size.to_bytes() {
            return Err(TapedriveError::InvalidArgument(
                "the content digest was taken over a payload of another size".into(),
            ));
        }
    }
    let read_key = resolve_write_read_key(client, operator, flags, name).await?;

    encrypt_reader_if_private_with_key(
        read_key.as_ref(),
        flags,
        name,
        content_type,
        size,
        digest,
        reader,
    )
    .await
}

/// Encrypt a private write that comes from a reader of `size` plain bytes using a resolved `ReadKey`,
/// and return a public one as given
///
/// An encrypted write takes its salt from `digest` when one came and a
/// random salt otherwise, and is stored at its encrypted size. A private
/// name the key can't store is refused before the reader is read, and so is
/// a name too long to store as given.
///
/// A large file takes the hash of its name as its `file_key_hash`. With no
/// name it takes one only when a digest came: the hash of the payload for
/// bytes stored as given, and the hash of the encrypted object's fixed
/// header for a write the SDK encrypts.
pub(crate) async fn encrypt_reader_if_private_with_key<Reader>(
    read_key: Option<&ReadKey>,
    flags: u64,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    digest: Option<ContentDigest>,
    mut reader: Reader,
) -> Result<StoredWrite<StoredReader<Reader>>, TapedriveError>
where
    Reader: AsyncRead + Unpin,
{
    if let Some(digest) = &digest {
        if digest.payload_length().0 != size.to_bytes() {
            return Err(TapedriveError::InvalidArgument(
                "the content digest was taken over a payload of another size".into(),
            ));
        }
    }
    let Some(read_key) = read_key else {
        can_store_name(name)?;
        let head = read_head(&mut reader).await?;
        let is_encrypted = is_well_formed(&head, EncryptedLength(size.to_bytes()));
        let encrypted_by = to_encrypted_by(flags, is_encrypted)?;
        // this branch holds no key, so the hash of the payload is no secret of this write
        let file_key_hash = match (name.is_empty(), digest) {
            (false, Some(_) | None) => Some(hash(name)),
            (true, Some(digest)) => Some(digest.content_hash()),
            (true, None) => None,
        };

        return Ok(StoredWrite {
            name: name.to_vec(),
            content_type: sent_content_type(flags, content_type),
            size,
            payload: StoredReader::AsGiven(Cursor::new(head).chain(reader)),
            encrypted_by,
            file_key_hash,
        });
    };
    let (key, encryption_index) = read_key.write_content_key(name)?;
    let name = read_key.encrypt_name(name)?.into_bytes();

    let metadata = to_metadata(content_type);
    let is_repeatable = digest.is_some();
    let encryptor = match digest {
        Some(digest) => {
            SegmentEncryptor::try_with_content_digest(&key, encryption_index, &metadata, digest)
        }
        None => {
            let length = PlaintextLength(size.to_bytes());
            SegmentEncryptor::try_new(
                &key,
                encryption_index,
                &metadata,
                DEFAULT_SEGMENT_BYTES,
                length,
            )
        }
    }
    .map_err(PrivacyError::Object)?;
    // the fixed header comes from the digest, so an object with no name gets the same `file_key_hash` every time.
    // A random salt gives another header on every write, so a reader with no digest gets none
    let file_key_hash = match (name.is_empty(), is_repeatable) {
        (false, true | false) => Some(hash(&name)),
        (true, true) => Some(hash(&encryptor.header_bytes()[..FIXED_HEADER_BYTES])),
        (true, false) => None,
    };

    Ok(StoredWrite {
        name,
        content_type: ContentType::Unknown,
        size: StorageUnits::from_bytes(encryptor.encrypted_length().0),
        payload: StoredReader::Encrypted(EncryptingReader::new(reader, encryptor)),
        encrypted_by: EncryptedBy::Sdk,
        file_key_hash,
    })
}

/// Hash and encrypt a whole payload on a blocking thread
///
/// The salt comes from the content, so the same bytes under the same name,
/// encryption index, and content type encrypt to the same bytes every time.
pub(crate) async fn encrypt_owned<Data>(
    key: ContentKey,
    encryption_index: u16,
    content_type: ContentType,
    data: Data,
) -> Result<Vec<u8>, TapedriveError>
where
    Data: AsRef<[u8]> + Send + 'static,
{
    let encrypt = move || encrypt_whole(&key, encryption_index, content_type, data.as_ref());
    match spawn_blocking(encrypt).await {
        Ok(encrypted) => Ok(encrypted?),
        Err(join) => Err(TapedriveError::Encoding(format!("encrypt task failed: {join}"))),
    }
}

/// The content type the chain gets for bytes stored as given
pub(crate) fn sent_content_type(flags: u64, content_type: ContentType) -> ContentType {
    match TrackFlags::is_private(flags) {
        true => ContentType::Unknown,
        false => content_type,
    }
}

/// Find a read key sufficient for name encryption and presence checks (static per tape address,
/// independent of live `tape.id`, `rewind_count`, and `encryption_index`).
fn find_name_key(
    operator: &impl TapeOperator,
    flags: u64,
) -> Result<Option<ReadKey>, PrivacyError> {
    if !TrackFlags::is_private(flags) {
        return Ok(None);
    }

    operator.derive_read_key(&Tape::zeroed())
}

/// Tell who encrypted bytes the SDK stores as given, and refuse plain bytes on a private write
fn to_encrypted_by(flags: u64, is_encrypted: bool) -> Result<EncryptedBy, PrivacyError> {
    if is_encrypted {
        return Ok(EncryptedBy::Caller);
    }
    if TrackFlags::is_private(flags) {
        return Err(PrivacyError::PlainBytes);
    }

    Ok(EncryptedBy::Nobody)
}

/// Read the bytes an encrypted object's fixed header fills off the front of a reader, or fewer when it ends first
async fn read_head<Reader: AsyncRead + Unpin>(
    reader: &mut Reader,
) -> Result<Vec<u8>, TapedriveError> {
    let mut head = Vec::with_capacity(FIXED_HEADER_BYTES);
    reader
        .take(FIXED_HEADER_BYTES as u64)
        .read_to_end(&mut head)
        .await?;

    Ok(head)
}

#[cfg(test)]
mod tests {
    use super::*;

    use bytemuck::Zeroable;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::types::TapeNumber;
    use tape_crypto::address::Address;
    use tape_crypto::ed25519::{Keypair, Pubkey};
    use tape_digest::content_digest::hash_content;
    use tape_digest::types::{PayloadLength, DEFAULT_BLOCK_BYTES};
    use tape_privacy::decrypt::payload::decrypt_payload;
    use tape_privacy::encrypt::object::encrypt_object;
    use tape_privacy::keys::encryption_key::{EncryptionKey, ENCRYPTION_KEY_BYTES};
    use tape_privacy::object::content_key::CONTENT_KEY_BYTES;
    use tape_privacy::object::metadata::to_content_type;

    use crate::keys::operator::TapeDelegate;
    use crate::keys::tape_key::TapeKey;
    use crate::stream::manifest::max_track_size;
    use crate::testing::share_folder;
    use crate::track::plan::private_content_etag;
    use crate::track::register::{inline_write_fits, to_key_input};
    use crate::track::write::UNNAMED_TRACK;

    const FOLDER: &[u8] = b"notes";
    const NAME: &[u8] = b"notes/a.txt";
    const OUTSIDE: &[u8] = b"photos/a.jpg";
    const PLAIN: &[u8] = b"a short note";

    /// An operator whose read key covers one folder of its cassette
    struct FolderOperator(TapeKey);

    impl TapeOperator for FolderOperator {
        fn keypair(&self) -> &Keypair {
            self.0.keypair()
        }

        fn pubkey(&self) -> Pubkey {
            self.0.pubkey()
        }

        fn address(&self) -> Address {
            self.0.address()
        }

        fn derive_read_key(&self, tape: &Tape) -> Result<Option<ReadKey>, PrivacyError> {
            Ok(Some(share_folder(&self.0, tape, FOLDER)))
        }
    }

    fn sample_tape() -> Tape {
        Tape {
            id: TapeNumber(7),
            rewind_count: 1,
            encryption_index: 2,
            ..Tape::zeroed()
        }
    }

    fn content_key() -> ContentKey {
        ContentKey::new([0x11; CONTENT_KEY_BYTES])
    }

    fn delegate() -> TapeDelegate {
        TapeDelegate::new(Keypair::new(&mut rand::thread_rng()), Address::new_unique())
    }

    fn read_key(cassette: &TapeKey) -> ReadKey {
        cassette
            .derive_read_key(&sample_tape())
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    fn private_track() -> CompressedTrack {
        CompressedTrack {
            flags: TrackFlags::PRIVATE as u8,
            ..CompressedTrack::zeroed()
        }
    }

    /// A payload a little longer than one block, so its encrypted object has two segments
    fn payload() -> Vec<u8> {
        vec![0x5Au8; DEFAULT_BLOCK_BYTES.0 as usize + 9]
    }

    fn to_size(bytes: &[u8]) -> StorageUnits {
        StorageUnits::from_bytes(bytes.len() as u64)
    }

    /// Run the hash pass a caller runs over a payload before a digest write
    fn hash_payload(payload: &[u8]) -> ContentDigest {
        let length = PayloadLength(payload.len() as u64);

        hash_content(payload, DEFAULT_BLOCK_BYTES, length).expect("hash pass")
    }

    /// An object some other holder of a key encrypted
    async fn encrypted_object() -> Vec<u8> {
        encrypt_owned(content_key(), 0, ContentType::Unknown, PLAIN.to_vec())
            .await
            .expect("encrypt")
    }

    /// Pass a text payload that a write holds whole through the write helper
    async fn encrypt_bytes(
        operator: &impl TapeOperator,
        flags: u64,
        name: &[u8],
        bytes: &[u8],
    ) -> Result<StoredWrite<StoredBytes<Vec<u8>>>, TapedriveError> {
        let key = derive_write_read_key(operator, &sample_tape(), flags)?;
        encrypt_if_private_with_key(
            key.as_ref(),
            flags,
            name,
            ContentType::TextPlain,
            bytes.to_vec(),
        )
        .await
    }

    /// Pass a text payload that a write reads from a reader through the write helper
    async fn encrypt_reader(
        operator: &impl TapeOperator,
        flags: u64,
        name: &[u8],
        digest: Option<ContentDigest>,
        bytes: &[u8],
    ) -> Result<StoredWrite<StoredReader<Cursor<Vec<u8>>>>, TapedriveError> {
        let content_type = ContentType::TextPlain;
        let size = to_size(bytes);
        let reader = Cursor::new(bytes.to_vec());
        let key = derive_write_read_key(operator, &sample_tape(), flags)?;

        encrypt_reader_if_private_with_key(
            key.as_ref(),
            flags,
            name,
            content_type,
            size,
            digest,
            reader,
        )
        .await
    }

    /// Read everything a stored reader gives
    async fn read_all(mut reader: StoredReader<Cursor<Vec<u8>>>) -> Vec<u8> {
        let mut stored = Vec::new();
        reader
            .read_to_end(&mut stored)
            .await
            .expect("read the stored payload");

        stored
    }

    // a public write passes through: the caller's own bytes, lent or given, under the plain name and type
    #[tokio::test]
    async fn public_bytes() {
        let flags = TrackFlags::NONE;
        let content_type = ContentType::TextPlain;
        let source = PLAIN.to_vec();
        let given = PLAIN.to_vec();
        let given_at = given.as_ptr();

        let lent = encrypt_if_private_with_key(None, flags, NAME, content_type, source.as_slice())
            .await
            .expect("lent bytes");
        let owned = encrypt_if_private_with_key(None, flags, NAME, content_type, given)
            .await
            .expect("given bytes");

        assert_eq!(lent.name, NAME);
        assert_eq!(lent.content_type, ContentType::TextPlain);
        assert_eq!(lent.size, to_size(PLAIN));
        assert_eq!(lent.encrypted_by, EncryptedBy::Nobody);
        assert_eq!(lent.payload.as_slice().as_ptr(), source.as_ptr());
        assert_eq!(owned.payload.as_slice().as_ptr(), given_at);
        let taken = owned.payload.into_vec();
        assert_eq!(taken.as_ptr(), given_at);
    }

    // an owner's private write is encrypted under its encrypted name, at its encrypted size and with no content type
    #[tokio::test]
    async fn owner_encrypts() {
        let owner = TapeKey::generate();
        let stored_name = read_key(&owner).encrypt_name(NAME).expect("encrypt the name");
        let encrypted_size = get_encrypted_size(to_size(PLAIN)).expect("encrypted size");

        let stored = encrypt_bytes(&owner, TrackFlags::PRIVATE, NAME, PLAIN)
            .await
            .expect("private write");

        assert_eq!(stored.name, stored_name.as_bytes());
        assert_eq!(stored.content_type, ContentType::Unknown);
        assert_eq!(stored.size, encrypted_size);
        assert_eq!(stored.encrypted_by, EncryptedBy::Sdk);
        assert_eq!(to_size(stored.payload.as_slice()), encrypted_size);
        assert!(is_encrypted_object(stored.payload.as_slice()));
        let header =
            tape_privacy::object::header::ObjectHeader::unpack(stored.payload.as_slice())
                .expect("object header");
        assert_eq!(header.encryption_index, 2);
    }

    // an object encrypts to the stored name and stored bytes a one-track private write of it stores
    #[tokio::test]
    async fn matches_write() {
        let cassette = TapeKey::generate();
        let key = read_key(&cassette);
        let flags = TrackFlags::PRIVATE;
        let written =
            encrypt_if_private_with_key(Some(&key), flags, NAME, ContentType::TextPlain, PLAIN)
                .await
                .expect("encrypt the write");
        let etag = private_content_etag(TAPENET_PROFILE, &key, NAME, ContentType::TextPlain, PLAIN)
            .await
            .expect("the etag of the write");

        let encrypted = encrypt_object(&key, NAME, ContentType::TextPlain, PLAIN)
            .expect("encrypt the object");

        let key_input = to_key_input(&written.name, written.content_type, written.size);
        assert_eq!(encrypted.name.as_bytes(), written.name);
        assert_eq!(encrypted.data, written.payload.as_slice());
        assert!(inline_write_fits(key_input.as_slice(), encrypted.data.len()));
        assert_eq!(hash(&encrypted.data), etag);
    }

    // a delegate with no encryption key stores an encrypted object as given and is refused plain bytes
    #[tokio::test]
    async fn no_key() {
        let delegate = delegate();
        let object = encrypted_object().await;

        let given = encrypt_bytes(&delegate, TrackFlags::PRIVATE, NAME, &object)
            .await
            .expect("encrypted object");
        let refused = encrypt_bytes(&delegate, TrackFlags::PRIVATE, NAME, PLAIN).await;

        assert_eq!(given.name, NAME);
        assert_eq!(given.content_type, ContentType::Unknown);
        assert_eq!(given.size, to_size(&object));
        assert_eq!(given.encrypted_by, EncryptedBy::Caller);
        assert_eq!(given.payload.as_slice(), object);
        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::PlainBytes))
        ));
    }

    // a delegate that was given the encryption key encrypts as the owner does
    #[tokio::test]
    async fn delegate_encrypts() {
        let mut delegate = delegate();
        delegate.set_encryption_key(EncryptionKey::new([0x42; ENCRYPTION_KEY_BYTES]));
        let encrypted_size = get_encrypted_size(to_size(PLAIN)).expect("encrypted size");

        let stored = encrypt_bytes(&delegate, TrackFlags::PRIVATE, NAME, PLAIN)
            .await
            .expect("private write");

        assert_ne!(stored.name, NAME);
        assert_eq!(stored.content_type, ContentType::Unknown);
        assert_eq!(stored.size, encrypted_size);
        assert_eq!(stored.encrypted_by, EncryptedBy::Sdk);
        assert!(is_encrypted_object(stored.payload.as_slice()));
    }

    // only plain bytes that landed on a private track are refused
    #[test]
    fn landed() {
        let private = private_track();
        let public = CompressedTrack::zeroed();

        assert!(matches!(
            EncryptedBy::Nobody.check_landed(&private),
            Err(PrivacyError::LandedPlain)
        ));
        assert!(EncryptedBy::Nobody.check_landed(&public).is_ok());
        assert!(EncryptedBy::Caller.check_landed(&private).is_ok());
        assert!(EncryptedBy::Sdk.check_landed(&private).is_ok());
    }

    // a hint about the caller's bytes is dropped once the SDK encrypts them and kept while they are stored as given
    #[test]
    fn kept_hints() {
        let hint = Some(NAME);

        assert_eq!(EncryptedBy::Sdk.keep_if_unchanged(hint), None);
        assert_eq!(EncryptedBy::Caller.keep_if_unchanged(hint), hint);
        assert_eq!(EncryptedBy::Nobody.keep_if_unchanged(hint), hint);
    }

    // the chain gets no content type for a private write that is stored as given
    #[test]
    fn sent_type() {
        let private = sent_content_type(TrackFlags::PRIVATE, ContentType::TextPlain);
        let public = sent_content_type(TrackFlags::NONE, ContentType::TextPlain);

        assert_eq!(private, ContentType::Unknown);
        assert_eq!(public, ContentType::TextPlain);
    }

    // a public reader shorter or longer than the fixed header reads back unchanged, under its plain name and type
    #[tokio::test]
    async fn public_reader() {
        let owner = TapeKey::generate();
        let long = payload();
        assert!(PLAIN.len() < FIXED_HEADER_BYTES && long.len() > FIXED_HEADER_BYTES);

        for bytes in [PLAIN, long.as_slice()] {
            let stored = encrypt_reader(&owner, TrackFlags::NONE, NAME, None, bytes)
                .await
                .expect("public reader");

            assert_eq!(stored.name, NAME);
            assert_eq!(stored.content_type, ContentType::TextPlain);
            assert_eq!(stored.size, to_size(bytes));
            assert_eq!(stored.encrypted_by, EncryptedBy::Nobody);
            assert_eq!(read_all(stored.payload).await, bytes);
        }
    }

    // with no key a reader of an encrypted object passes as given, and a private reader of plain bytes is refused
    #[tokio::test]
    async fn encrypted_reader() {
        let delegate = delegate();
        let object = encrypted_object().await;

        let private = encrypt_reader(&delegate, TrackFlags::PRIVATE, NAME, None, &object)
            .await
            .expect("private encrypted object");
        let public = encrypt_reader(&delegate, TrackFlags::NONE, NAME, None, &object)
            .await
            .expect("public encrypted object");
        let refused = encrypt_reader(&delegate, TrackFlags::PRIVATE, NAME, None, PLAIN).await;

        assert_eq!(private.name, NAME);
        assert_eq!(private.content_type, ContentType::Unknown);
        assert_eq!(private.size, to_size(&object));
        assert_eq!(private.encrypted_by, EncryptedBy::Caller);
        assert_eq!(public.encrypted_by, EncryptedBy::Caller);
        assert_eq!(read_all(private.payload).await, object);
        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::PlainBytes))
        ));
    }

    // a reader with no digest is encrypted under a random salt: the object decrypts to the payload, and two passes differ
    #[tokio::test]
    async fn reader_encrypts() {
        let owner = TapeKey::generate();
        let key = read_key(&owner);
        let stored_name = key.encrypt_name(NAME).expect("encrypt the name");
        let content_key = key.content_key(NAME).expect("content key");
        let payload = payload();
        let encrypted_size = get_encrypted_size(to_size(&payload)).expect("encrypted size");
        let encrypted_length = EncryptedLength(encrypted_size.to_bytes());
        let mut plain = Vec::new();

        let first = encrypt_reader(&owner, TrackFlags::PRIVATE, NAME, None, &payload)
            .await
            .expect("first pass");
        let second = encrypt_reader(&owner, TrackFlags::PRIVATE, NAME, None, &payload)
            .await
            .expect("second pass");
        let first_object = read_all(first.payload).await;
        let second_object = read_all(second.payload).await;
        let metadata =
            decrypt_payload(&content_key, first_object.as_slice(), encrypted_length, &mut plain)
                .expect("decrypt");

        assert_eq!(first.name, stored_name.as_bytes());
        assert_eq!(first.content_type, ContentType::Unknown);
        assert_eq!(first.size, encrypted_size);
        assert_eq!(first.encrypted_by, EncryptedBy::Sdk);
        assert_eq!(to_size(&first_object), encrypted_size);
        assert_eq!(plain, payload);
        assert_eq!(to_content_type(metadata), ContentType::TextPlain);
        assert_ne!(first_object, second_object);
    }

    // a reader with a digest encrypts to the object a one-track write of the same name, type and payload stores
    #[tokio::test]
    async fn digest_reader() {
        let owner = TapeKey::generate();
        let payload = payload();
        let digest = Some(hash_payload(&payload));
        let whole = encrypt_bytes(&owner, TrackFlags::PRIVATE, NAME, &payload)
            .await
            .expect("one-track write");

        let stored = encrypt_reader(&owner, TrackFlags::PRIVATE, NAME, digest, &payload)
            .await
            .expect("digest reader");

        assert_eq!(stored.name, whole.name);
        assert_eq!(stored.content_type, ContentType::Unknown);
        assert_eq!(stored.size, whole.size);
        assert_eq!(stored.encrypted_by, EncryptedBy::Sdk);
        assert_eq!(read_all(stored.payload).await, whole.payload.as_slice());
    }

    // a digest taken over a payload of another size is refused
    #[tokio::test]
    async fn wrong_digest() {
        let owner = TapeKey::generate();
        let payload = payload();
        let digest = Some(hash_payload(&payload));
        let short = &payload[1..];

        let refused = encrypt_reader(&owner, TrackFlags::PRIVATE, NAME, digest, short).await;

        assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
    }

    // an object the SDK encrypts with no name takes its `file_key_hash` from its fixed header, never from its plain payload
    #[tokio::test]
    async fn encrypted_key_hash() {
        let owner = TapeKey::generate();
        let flags = TrackFlags::PRIVATE;
        let payload = payload();
        let digest = hash_payload(&payload);

        let whole = encrypt_bytes(&owner, flags, UNNAMED_TRACK, &payload)
            .await
            .expect("one-track write");
        let hashed = encrypt_reader(&owner, flags, UNNAMED_TRACK, Some(digest), &payload)
            .await
            .expect("digest reader");
        let unhashed = encrypt_reader(&owner, flags, UNNAMED_TRACK, None, &payload)
            .await
            .expect("random salt reader");

        let header = hash(&whole.payload.as_slice()[..FIXED_HEADER_BYTES]);
        assert!(whole.name.is_empty());
        assert!(hashed.name.is_empty());
        assert_eq!(whole.file_key_hash, Some(header));
        assert_eq!(hashed.file_key_hash, Some(header));
        assert_ne!(header, hash(&payload));
        assert_eq!(unhashed.file_key_hash, None);
    }

    // bytes with no name that are stored as given take the hash of the payload from a digest, and none without one
    #[tokio::test]
    async fn given_key_hash() {
        let owner = TapeKey::generate();
        let keyless = delegate();
        let public = TrackFlags::NONE;
        let payload = payload();
        let object = encrypted_object().await;
        let digest = Some(hash_payload(&payload));
        let object_digest = Some(hash_payload(&object));

        let whole = encrypt_bytes(&owner, public, UNNAMED_TRACK, &payload)
            .await
            .expect("public bytes");
        let hashed = encrypt_reader(&owner, public, UNNAMED_TRACK, digest, &payload)
            .await
            .expect("digest reader");
        let unhashed = encrypt_reader(&owner, public, UNNAMED_TRACK, None, &payload)
            .await
            .expect("reader with no digest");
        let caller =
            encrypt_reader(&keyless, TrackFlags::PRIVATE, UNNAMED_TRACK, object_digest, &object)
                .await
                .expect("caller's encrypted object");

        assert!(whole.name.is_empty());
        assert!(hashed.name.is_empty());
        assert_eq!(whole.file_key_hash, None);
        assert_eq!(hashed.file_key_hash, Some(hash(&payload)));
        assert_eq!(unhashed.file_key_hash, None);
        assert_eq!(caller.encrypted_by, EncryptedBy::Caller);
        assert_eq!(caller.file_key_hash, Some(hash(&object)));
    }

    // a write with a name takes the hash of its name on chain as its `file_key_hash`, plaintext or ciphertext
    #[tokio::test]
    async fn named_key_hash() {
        let owner = TapeKey::generate();
        let payload = payload();

        let public = encrypt_bytes(&owner, TrackFlags::NONE, NAME, PLAIN)
            .await
            .expect("public bytes");
        let encrypted = encrypt_bytes(&owner, TrackFlags::PRIVATE, NAME, PLAIN)
            .await
            .expect("encrypted bytes");
        let public_reader = encrypt_reader(&owner, TrackFlags::NONE, NAME, None, &payload)
            .await
            .expect("public reader");
        let encrypted_reader = encrypt_reader(&owner, TrackFlags::PRIVATE, NAME, None, &payload)
            .await
            .expect("encrypted reader");

        assert_ne!(encrypted.name, NAME);
        assert_eq!(encrypted_reader.name, encrypted.name);
        assert_eq!(public.file_key_hash, Some(hash(NAME)));
        assert_eq!(public_reader.file_key_hash, Some(hash(NAME)));
        assert_eq!(encrypted.file_key_hash, Some(hash(&encrypted.name)));
        assert_eq!(encrypted_reader.file_key_hash, Some(hash(&encrypted.name)));
    }

    // a write is placed by the size it stores, so a payload that fits a track only while plain is too big once encrypted
    #[test]
    fn write_size() {
        let owner = TapeKey::generate();
        let keyless = delegate();
        let private = TrackFlags::PRIVATE;
        let public = TrackFlags::NONE;
        let largest = max_track_size(TAPENET_PROFILE) as u64;
        let full = StorageUnits::from_bytes(largest);
        let encrypted = get_encrypted_size(full).expect("encrypted size");
        let overhead = encrypted.to_bytes() - largest;
        let fitting = StorageUnits::from_bytes(largest - overhead);
        let over = StorageUnits::from_bytes(largest - overhead + 1);

        let whole = get_write_size(&owner, private, NAME, full).expect("encrypted write");
        let fits = get_write_size(&owner, private, NAME, fitting).expect("encrypted write");
        let spills = get_write_size(&owner, private, NAME, over).expect("encrypted write");

        assert_eq!(whole, encrypted);
        assert!(fits.to_bytes() <= largest);
        assert!(spills.to_bytes() > largest);
        assert_eq!(get_write_size(&owner, public, NAME, over).expect("public write"), over);
        assert_eq!(get_write_size(&keyless, private, NAME, over).expect("no key"), over);
        assert!(is_encrypted_write(&owner, private, NAME).expect("owner's write"));
        assert!(!is_encrypted_write(&owner, public, NAME).expect("public write"));
        assert!(!is_encrypted_write(&keyless, private, NAME).expect("no key"));
    }

    // each of the four refuses a private name the key can't store, and a reader is left unread
    #[tokio::test]
    async fn refused_names() {
        let owner = TapeKey::generate();
        let folder = FolderOperator(TapeKey::generate());
        let private = TrackFlags::PRIVATE;
        let content_type = ContentType::TextPlain;
        let long = vec![b'a'; MAX_NAME_LEN];
        let size = to_size(PLAIN);
        let mut unread = Cursor::new(PLAIN.to_vec());

        let asked_long = is_encrypted_write(&owner, private, &long);
        let asked_outside = is_encrypted_write(&folder, private, OUTSIDE);
        let sized_long = get_write_size(&owner, private, &long, size);
        let sized_outside = get_write_size(&folder, private, OUTSIDE, size);
        let bytes_long = encrypt_bytes(&owner, private, &long, PLAIN).await;
        let bytes_outside = encrypt_bytes(&folder, private, OUTSIDE, PLAIN).await;
        let owner_key = derive_write_read_key(&owner, &sample_tape(), private).expect("key");
        let reader_long = encrypt_reader_if_private_with_key(
            owner_key.as_ref(),
            private,
            &long,
            content_type,
            size,
            None,
            &mut unread,
        )
        .await;
        let reader_outside = encrypt_reader(&folder, private, OUTSIDE, None, PLAIN).await;
        let inside = is_encrypted_write(&folder, private, NAME);
        let public = is_encrypted_write(&owner, TrackFlags::NONE, &long);

        assert!(matches!(asked_long, Err(PrivacyError::NameTooLong { .. })));
        assert!(matches!(asked_outside, Err(PrivacyError::OutsidePath)));
        assert!(matches!(sized_long, Err(PrivacyError::NameTooLong { .. })));
        assert!(matches!(sized_outside, Err(PrivacyError::OutsidePath)));
        assert!(matches!(
            bytes_long,
            Err(TapedriveError::Privacy(PrivacyError::NameTooLong { .. }))
        ));
        assert!(matches!(
            bytes_outside,
            Err(TapedriveError::Privacy(PrivacyError::OutsidePath))
        ));
        assert!(matches!(
            reader_long,
            Err(TapedriveError::Privacy(PrivacyError::NameTooLong { .. }))
        ));
        assert!(matches!(
            reader_outside,
            Err(TapedriveError::Privacy(PrivacyError::OutsidePath))
        ));
        assert_eq!(unread.position(), 0);
        assert!(inside.expect("a name under the folder"));
        assert!(!public.expect("a public write"));
    }

    // a name stored as given passes at the limit and is refused one byte over it, and a reader is left unread
    #[tokio::test]
    async fn name_length() {
        let owner = TapeKey::generate();
        let keyless = delegate();
        let public = TrackFlags::NONE;
        let content_type = ContentType::TextPlain;
        let fitting = vec![b'a'; MAX_NAME_LEN];
        let long = vec![b'a'; MAX_NAME_LEN + 1];
        let reason = format!("name takes {} bytes, and the limit is {MAX_NAME_LEN}", long.len());
        let object = encrypted_object().await;
        let size = to_size(PLAIN);
        let mut unread = Cursor::new(PLAIN.to_vec());

        let fits = encrypt_bytes(&owner, public, &fitting, PLAIN).await;
        let asked_long = can_store_name(&long);
        let bytes_long = encrypt_bytes(&owner, public, &long, PLAIN).await;
        let given_long = encrypt_bytes(&keyless, TrackFlags::PRIVATE, &long, &object).await;
        let reader_long = encrypt_reader_if_private_with_key(
            None,
            public,
            &long,
            content_type,
            size,
            None,
            &mut unread,
        )
        .await;

        assert!(fits.is_ok());
        assert!(can_store_name(UNNAMED_TRACK).is_ok());
        assert!(matches!(asked_long, Err(TapedriveError::InvalidArgument(told)) if told == reason));
        assert!(matches!(bytes_long, Err(TapedriveError::InvalidArgument(_))));
        assert!(matches!(given_long, Err(TapedriveError::InvalidArgument(_))));
        assert!(matches!(reader_long, Err(TapedriveError::InvalidArgument(_))));
        assert_eq!(unread.position(), 0);
    }
}
