use tape_rpc::Rpc;
use tape_api::program::tapedrive::TrackAddress;
use tape_core::track::data::BlobData;
use tape_core::track::types::CompressedTrack;
use tape_crypto::hash::hash;
use tape_crypto::prelude::Address;
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::object::content_key::ContentKey;
use tape_privacy::object::types::{EncryptedLength, PlainObjectMeta};
use tape_protocol::Api;
use tape_protocol::api::{with_file_name, with_share_token, FindTrackVersion};
use tokio::io::{AsyncWrite, AsyncWriteExt};

use super::decrypting_writer::DecryptingWriter;
use super::types::ListObjectsQuery;
use crate::error::{from_io_error, restore_object_error, TapedriveError};
use crate::metrics::{Operation, Phase};
use crate::stream::manifest::ChunkManifest;
use crate::stream::read::{read_manifest_bytes, read_manifest_into};
use crate::tapedrive::Tapedrive;
use crate::track::write::UNNAMED_TRACK;
use crate::track::{fetch_track_data, ReadRole};

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Read a named object from a bucket.
    pub async fn get_object(&self, bucket: &Address, name: &str) -> Result<Vec<u8>, TapedriveError> {
        let track = self.lookup_object(bucket, name).await?;
        let address = track.address();
        let bytes = self
            .read_known(&address, track, Operation::ReadTrack, ReadRole::Lone)
            .await?;

        // A stream's representing track is its manifest; detect and follow it.
        // (Hardening: a magic-prefixed manifest would make this unambiguous.)
        let profile = self.params().await?.profile;
        if let Ok(manifest) = ChunkManifest::from_bytes(&bytes, profile) {
            let timer = self.timer(Operation::ReadStream, Phase::Total);
            let result = read_manifest_bytes(self, &manifest, &track).await;
            let timer = match &result {
                Ok(bytes) => timer.bytes(bytes.len() as u64),
                Err(_) => timer,
            };
            timer.finish_result(&result);
            return result;
        }

        Ok(bytes)
    }

    /// Read a named object from a bucket into an async sink.
    ///
    /// Stream objects are reconstructed directly into `writer`. Direct-track
    /// objects still pass through the single-track read path.
    pub async fn get_object_into<Writer: AsyncWrite + Unpin>(
        &self,
        bucket: &Address,
        name: &str,
        mut writer: Writer,
    ) -> Result<u64, TapedriveError> {
        let track = self.lookup_object(bucket, name).await?;
        let address = track.address();
        let bytes = self
            .read_known(&address, track, Operation::ReadTrack, ReadRole::Lone)
            .await?;

        let profile = self.params().await?.profile;
        if let Ok(manifest) = ChunkManifest::from_bytes(&bytes, profile) {
            let timer = self.timer(Operation::ReadStream, Phase::Total);
            let result = read_manifest_into(self, &manifest, &track, &mut writer).await;
            timer.finish_result(&result);
            result?;
            return Ok(manifest.total_size.to_bytes());
        }

        writer.write_all(&bytes).await?;
        writer.flush().await?;
        Ok(bytes.len() as u64)
    }

    /// Read a private object by its plain name and write its plaintext into an async sink
    ///
    /// The object is found by its encrypted name on the key's tape. Nodes
    /// get the client's share token and the object's stored name.
    pub async fn get_private_object_into<Writer: AsyncWrite + Unpin>(
        &self,
        key: &ReadKey,
        name: &[u8],
        writer: Writer,
    ) -> Result<PlainObjectMeta, TapedriveError> {
        let stored = key.encrypt_name(name)?.into_bytes();
        let content_key = key.content_key(name)?;
        let tape = key.tape();
        let track_key = hash(&stored);
        let read = async {
            let track = self
                .find_track(&tape, track_key, FindTrackVersion::Latest)
                .await?;
            decrypt_track(self, track, content_key, writer).await
        };

        with_file_name(to_file_name(stored), read).await
    }

    /// Read a private track by its address and write its plaintext into an async sink
    ///
    /// `name` is the plain name the track was written under, empty for a
    /// write with no name. A stream is read by its manifest track.
    pub async fn read_private_into<Writer: AsyncWrite + Unpin>(
        &self,
        key: &ReadKey,
        track: &Address,
        name: &[u8],
        writer: Writer,
    ) -> Result<PlainObjectMeta, TapedriveError> {
        let stored = key.encrypt_name(name)?.into_bytes();
        let content_key = key.content_key(name)?;
        let read = async {
            let record = self.get_track(track).await?;
            decrypt_track(self, record, content_key, writer).await
        };

        with_file_name(to_file_name(stored), read).await
    }

    /// Read a private track by its address alone and write its plaintext into an async sink
    ///
    /// A track written with no name is recognised from its key, with no
    /// listing. Any other track takes its plain name from the tape's object
    /// listing, and the read fails with `PrivacyError::NameNotListed` when
    /// the listing holds none. A stream is read by its manifest track.
    ///
    /// A key that covers only a path decrypts no track written with no name,
    /// so its read takes the name from the listing at once.
    pub async fn read_private_track_into<Writer: AsyncWrite + Unpin>(
        &self,
        key: &ReadKey,
        track: &Address,
        writer: Writer,
    ) -> Result<PlainObjectMeta, TapedriveError> {
        let record = self.get_track(track).await?;
        // nodes serve a path token nothing until a file name is presented,
        // so only the key of a whole tape asks them whether a track has one
        let is_unnamed = key.path().is_empty() && is_unnamed_track(self, track, &record).await?;
        let stored = match is_unnamed {
            true => UNNAMED_TRACK.to_vec(),
            false => find_listed_name(self, key, &record).await?,
        };
        let name = key.decrypt_name(&stored)?;
        let content_key = key.content_key(&name)?;
        let read = decrypt_track(self, record, content_key, writer);

        with_file_name(to_file_name(stored), read).await
    }
}

/// The stored name a read presents to nodes, nothing for a write with no name
fn to_file_name(stored: Vec<u8>) -> Option<Vec<u8>> {
    match stored.is_empty() {
        true => None,
        false => Some(stored),
    }
}

/// Fetch a track, follow it when it is a stream's manifest, and decrypt what it holds
async fn decrypt_track<Blockchain: Rpc, Cluster: Api, Writer: AsyncWrite + Unpin>(
    client: &Tapedrive<Blockchain, Cluster>,
    record: CompressedTrack,
    key: ContentKey,
    writer: Writer,
) -> Result<PlainObjectMeta, TapedriveError> {
    let address = record.address();
    let bytes = client
        .read_known(&address, record, Operation::ReadTrack, ReadRole::Lone)
        .await?;

    let profile = client.params().await?.profile;
    let Ok(manifest) = ChunkManifest::from_bytes(&bytes, profile) else {
        let encrypted_length = EncryptedLength(bytes.len() as u64);
        let mut decrypting = DecryptingWriter::new(writer, key, encrypted_length);
        decrypting.write_all(&bytes).await.map_err(from_io_error)?;
        decrypting.flush().await.map_err(from_io_error)?;
        return Ok(decrypting.finish().map_err(PrivacyError::Object)?);
    };

    let encrypted_length = EncryptedLength(manifest.total_size.to_bytes());
    let mut decrypting = DecryptingWriter::new(writer, key, encrypted_length);
    let timer = client.timer(Operation::ReadStream, Phase::Total);
    let result = read_manifest_into(client, &manifest, &record, &mut decrypting).await;
    timer.finish_result(&result);
    result.map_err(restore_object_error)?;

    Ok(decrypting.finish().map_err(PrivacyError::Object)?)
}

/// Report whether a track was written with no name
///
/// The key of such a track is made from its content: the hash of an inline
/// payload, or the commitment of a coded one. The key of a named track is
/// the hash of its name.
async fn is_unnamed_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    address: &Address,
    record: &CompressedTrack,
) -> Result<bool, TapedriveError> {
    if record.is_inline() {
        return Ok(record.key == record.value_hash);
    }

    let fetch = fetch_track_data(client, *address, record.group, Operation::ReadTrack);
    let token = client.read_options.share_token;
    let BlobData::Coded(blob) = with_share_token(token, fetch).await? else {
        return Err(TapedriveError::InvalidArgument(
            "expected blob track data".into(),
        ));
    };
    if blob.get_hash() != record.value_hash {
        return Err(TapedriveError::CommitmentMismatch);
    }

    Ok(blob.commitment == record.key)
}

/// Find the stored name the tape's object listing holds for a named track
///
/// The listing starts at the key's stored path, so the key of a shared path
/// walks only the names at and under that path.
async fn find_listed_name<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    key: &ReadKey,
    record: &CompressedTrack,
) -> Result<Vec<u8>, TapedriveError> {
    let stored_path = key.encrypt_name(key.path())?.into_bytes();
    let mut query = ListObjectsQuery::new(&stored_path);
    loop {
        let page = client.list_objects(&record.tape, query).await?;
        for object in page.objects {
            if hash(&object.name) == record.key {
                return Ok(object.name);
            }
        }

        match (page.is_truncated, page.next_cursor) {
            (true, Some(cursor)) => query = ListObjectsQuery::new(&stored_path).with_cursor(cursor),
            (true, None) | (false, _) => return Err(PrivacyError::NameNotListed.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_core::track::blob::BlobEncoding;
    use tape_core::track::types::{TrackFlags, TrackKind};
    use tape_core::types::{ContentType, StorageUnits, TrackNumber};
    use tape_crypto::hash::Hash;
    use tape_privacy::encrypt::object::{encrypt_object, EncryptedObject};

    use crate::keys::operator::TapeOperator;
    use crate::keys::tape_key::TapeKey;
    use crate::testing::{inline_track, share_folder, Cluster, GET_TRACK_DATA, LIST_OBJECTS};

    use super::*;

    const FOLDER: &[u8] = b"notes";
    const NAME: &[u8] = b"notes/a.txt";
    const NOTE: &[u8] = b"a short note";

    /// A node lists this many objects in one page
    const LIST_PAGE: usize = 1_000;

    fn read_key(cassette: &TapeKey) -> ReadKey {
        cassette
            .derive_read_key()
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    /// Encrypt `NOTE` as a private write of it under a plain name does
    fn encrypt(cassette: &TapeKey, name: &[u8]) -> EncryptedObject {
        let key = read_key(cassette);

        encrypt_object(&key, name, ContentType::TextPlain, NOTE).expect("encrypt")
    }

    /// Hold the track of a private write under a plain name, and return its address
    fn hold_named(cluster: &Cluster, cassette: &TapeKey, name: &[u8]) -> Address {
        let object = encrypt(cassette, name);
        let key = hash(object.name.as_bytes());
        let track = inline_track(cassette.address(), key, 0, TrackFlags::PRIVATE, &object.data);

        cluster.hold(track, &object.data)
    }

    /// List the object of a private write under a plain name
    fn list_named(cluster: &Cluster, cassette: &TapeKey, name: &[u8]) {
        let object = encrypt(cassette, name);
        let size = StorageUnits::from_bytes(object.data.len() as u64);
        cluster.list(object.name.as_bytes(), size);
    }

    /// A coded track under a key, with the blob a node keeps for it
    fn coded_track(tape: Address, key: Hash, blob: &BlobEncoding) -> CompressedTrack {
        let mut track = inline_track(tape, key, 0, TrackFlags::PRIVATE, NOTE);
        track.kind = TrackKind::Coded as u64;
        track.value_hash = blob.get_hash();

        track
    }

    // a private read by plain name decrypts an encrypted object held as a track
    #[tokio::test]
    async fn read_decrypts() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        hold_named(&cluster, &cassette, NAME);
        let mut plain = Vec::new();

        let meta = cluster
            .client
            .get_private_object_into(&read_key(&cassette), NAME, &mut plain)
            .await
            .expect("read by plain name");

        assert_eq!(plain, NOTE);
        assert_eq!(meta.size, StorageUnits::from_bytes(NOTE.len() as u64));
        assert_eq!(meta.content_type, ContentType::TextPlain);
    }

    // a named track decrypts by its address alone, with its name taken from the listing
    #[tokio::test]
    async fn named_track() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let address = hold_named(&cluster, &cassette, NAME);
        list_named(&cluster, &cassette, NAME);
        let mut plain = Vec::new();

        let meta = cluster
            .client
            .read_private_track_into(&read_key(&cassette), &address, &mut plain)
            .await
            .expect("read by address");

        assert_eq!(plain, NOTE);
        assert_eq!(meta.size, StorageUnits::from_bytes(NOTE.len() as u64));
        assert_eq!(meta.content_type, ContentType::TextPlain);
        assert_eq!(cluster.count(LIST_OBJECTS), 1);
    }

    // a name past the first page of the listing is found on a later one
    #[tokio::test]
    async fn later_page() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let address = hold_named(&cluster, &cassette, NAME);
        list_named(&cluster, &cassette, NAME);
        // `!` sorts ahead of every byte an encrypted name holds
        for index in 0..LIST_PAGE {
            cluster.list(format!("!{index:04}").as_bytes(), StorageUnits::from_bytes(1));
        }
        let mut plain = Vec::new();

        cluster
            .client
            .read_private_track_into(&read_key(&cassette), &address, &mut plain)
            .await
            .expect("read by address");

        assert_eq!(plain, NOTE);
        assert_eq!(cluster.count(LIST_OBJECTS), 2);
    }

    // a key for a folder or for one file starts the listing at its stored path, past the rows ahead of it
    #[tokio::test]
    async fn path_start() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let address = hold_named(&cluster, &cassette, NAME);
        list_named(&cluster, &cassette, NAME);
        // `!` sorts ahead of every byte an encrypted name holds
        for index in 0..LIST_PAGE {
            cluster.list(format!("!{index:04}").as_bytes(), StorageUnits::from_bytes(1));
        }
        let folder = share_folder(&read_key(&cassette), FOLDER);
        let file = share_folder(&read_key(&cassette), NAME);
        let mut by_folder = Vec::new();
        let mut by_file = Vec::new();

        cluster
            .client
            .read_private_track_into(&folder, &address, &mut by_folder)
            .await
            .expect("read with the folder's key");
        let folder_listings = cluster.count(LIST_OBJECTS);
        cluster
            .client
            .read_private_track_into(&file, &address, &mut by_file)
            .await
            .expect("read with the file's key");

        assert_eq!(by_folder, NOTE);
        assert_eq!(by_file, NOTE);
        assert_eq!(folder_listings, 1);
        assert_eq!(cluster.count(LIST_OBJECTS), 2);
    }

    // a track written with no name decrypts with no listing
    #[tokio::test]
    async fn unnamed_track() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let object = encrypt(&cassette, UNNAMED_TRACK);
        let key = hash(&object.data);
        let track = inline_track(cassette.address(), key, 0, TrackFlags::PRIVATE, &object.data);
        let address = cluster.hold(track, &object.data);
        let mut plain = Vec::new();

        cluster
            .client
            .read_private_track_into(&read_key(&cassette), &address, &mut plain)
            .await
            .expect("read by address");

        assert!(object.name.is_empty());
        assert_eq!(plain, NOTE);
        assert_eq!(cluster.count(LIST_OBJECTS), 0);
    }

    // a named track the listing holds no name for fails with its own error and writes nothing
    #[tokio::test]
    async fn name_not_listed() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let address = hold_named(&cluster, &cassette, NAME);
        list_named(&cluster, &cassette, b"notes/other.txt");
        let mut plain = Vec::new();

        let refused = cluster
            .client
            .read_private_track_into(&read_key(&cassette), &address, &mut plain)
            .await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::NameNotListed))
        ));
        assert!(plain.is_empty());
    }

    // a key for a folder takes a track's name from the listing, and asks no node whether a track has one
    #[tokio::test]
    async fn shared_folder() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let address = hold_named(&cluster, &cassette, NAME);
        list_named(&cluster, &cassette, NAME);
        let blob = BlobEncoding {
            commitment: hash(b"commitment"),
            ..BlobEncoding::zeroed()
        };
        let mut unnamed = coded_track(cassette.address(), blob.commitment, &blob);
        unnamed.track_number = TrackNumber(1);
        let unnamed_address = cluster.hold_data(unnamed, BlobData::Coded(blob));
        let key = share_folder(&read_key(&cassette), FOLDER);
        let mut plain = Vec::new();

        cluster
            .client
            .read_private_track_into(&key, &address, &mut plain)
            .await
            .expect("read by address");
        let fetched = cluster.count(GET_TRACK_DATA);
        let refused = cluster
            .client
            .read_private_track_into(&key, &unnamed_address, &mut Vec::new())
            .await;

        assert_eq!(plain, NOTE);
        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::NameNotListed))
        ));
        assert_eq!(cluster.count(GET_TRACK_DATA), fetched);
    }

    // a coded track is unnamed when its key is the commitment of its blob
    #[tokio::test]
    async fn coded_key() {
        let cluster = Cluster::new();
        let tape = Address::new_unique();
        let blob = BlobEncoding {
            commitment: hash(b"commitment"),
            ..BlobEncoding::zeroed()
        };
        let unnamed = coded_track(tape, blob.commitment, &blob);
        let mut named = coded_track(tape, hash(b"stored name"), &blob);
        named.track_number = TrackNumber(1);
        let mut swapped = unnamed;
        swapped.track_number = TrackNumber(2);
        swapped.value_hash = hash(b"another blob");
        let unnamed_address = cluster.hold_data(unnamed, BlobData::Coded(blob));
        let named_address = cluster.hold_data(named, BlobData::Coded(blob));
        let swapped_address = cluster.hold_data(swapped, BlobData::Coded(blob));

        let is_unnamed = is_unnamed_track(&cluster.client, &unnamed_address, &unnamed).await;
        let is_named = is_unnamed_track(&cluster.client, &named_address, &named).await;
        let refused = is_unnamed_track(&cluster.client, &swapped_address, &swapped).await;

        assert!(is_unnamed.expect("unnamed track"));
        assert!(!is_named.expect("named track"));
        assert!(matches!(refused, Err(TapedriveError::CommitmentMismatch)));
    }
}
