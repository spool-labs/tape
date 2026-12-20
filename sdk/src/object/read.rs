use tape_rpc::Rpc;
use tape_api::program::tapedrive::TrackAddress;
use tape_core::track::types::{CompressedTrack, KeyKind};
use tape_crypto::prelude::Address;
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::object::types::{EncryptedLength, PlainObjectMeta};
use tape_protocol::Api;
use tape_protocol::api::{with_object_name, with_read_auth};
use tokio::io::{AsyncWrite, AsyncWriteExt};

use super::privacy::DecryptingWriter;
use crate::error::{from_io_error, restore_object_error, TapedriveError};
use crate::metrics::{Operation, Phase};
use crate::stream::manifest::ChunkManifest;
use crate::stream::read::{read_manifest_bytes, read_manifest_into};
use crate::tapedrive::Tapedrive;
use crate::track::write::UNNAMED_TRACK;
use crate::track::{query_track_name, ReadRole};

/// A private read refuses a chunk track with this reason
const CHUNK_TRACK_REFUSED: &str =
    "a chunk track holds one piece of a large object, read the object by its object track";

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Read a named object from a bucket.
    pub async fn get_object(&self, bucket: &Address, name: &str) -> Result<Vec<u8>, TapedriveError> {
        let track = self.find_track_by_name(bucket, name.as_bytes()).await?;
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
        let track = self.find_track_by_name(bucket, name.as_bytes()).await?;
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
    /// The object is found by its encrypted name on the key's tape. For
    /// folder-shared chunked objects, the stored name is attached as
    /// `x-tape-object-name` only on `KeyKind::Chunk` fetches.
    pub async fn get_private_object_into<Writer: AsyncWrite + Unpin>(
        &self,
        key: &ReadKey,
        name: &[u8],
        writer: Writer,
    ) -> Result<PlainObjectMeta, TapedriveError> {
        let stored = key.encrypt_name(name)?.into_bytes();
        let tape = key.tape();
        let auth = self.effective_read_auth(tape);
        let read = async {
            let track = self.find_track_by_name(&tape, &stored).await?;
            decrypt_track(self, track, key, name, &stored, writer).await
        };

        with_read_auth(auth, read).await
    }

    /// Read a private track by its address and write its plaintext into an async sink
    ///
    /// `name` is the plain name the track was written under, empty for a
    /// write with no name. A stream is read by its manifest track, and a
    /// `Chunk` track is refused.
    pub async fn read_private_into<Writer: AsyncWrite + Unpin>(
        &self,
        key: &ReadKey,
        track: &Address,
        name: &[u8],
        writer: Writer,
    ) -> Result<PlainObjectMeta, TapedriveError> {
        let stored = key.encrypt_name(name)?.into_bytes();
        let auth = self.effective_read_auth(key.tape());
        let read = async {
            let record = self.get_track(track).await?;
            if record.key_kind_enum() == Some(KeyKind::Chunk) {
                return Err(TapedriveError::InvalidArgument(CHUNK_TRACK_REFUSED.into()));
            }
            decrypt_track(self, record, key, name, &stored, writer).await
        };

        with_read_auth(auth, read).await
    }

    /// Read a private track by its address alone and write its plaintext into an async sink
    ///
    /// The leaf's `key_kind` says how the track is opened. A `Value` track
    /// was written with no name and takes the object encryption key of an unnamed
    /// object. A `Name` track takes its name from a node, and the read fails
    /// with `PrivacyError::NameNotListed` when a node holds none. A stream
    /// is read by its object track, and a `Chunk` track is refused.
    ///
    /// A read key that covers only a path decrypts no track written with
    /// no name, so its read of one fails with `PrivacyError::OutsidePath`.
    pub async fn read_private_track_into<Writer: AsyncWrite + Unpin>(
        &self,
        key: &ReadKey,
        track: &Address,
        writer: Writer,
    ) -> Result<PlainObjectMeta, TapedriveError> {
        let auth = self.effective_read_auth(key.tape());
        with_read_auth(auth, async {
            let record = self.get_track(track).await?;
            let stored = get_stored_name(self, &record).await?;
            let name = key.decrypt_name(&stored)?;
            decrypt_track(self, record, key, &name, &stored, writer).await
        })
        .await
    }
}

/// Stored name hint for `KeyKind::Chunk` fetches under a folder-scoped reader key.
///
/// Owners/operators pass `tape.is_operator`, single-object shares match
/// `share.key_hash == track.key_hash` directly, and `KeyKind::Name` tracks
/// resolve their stored name on the node/gateway — none of those need
/// `x-tape-object-name`.
fn chunk_object_name(key: &ReadKey, stored: &[u8]) -> Option<Vec<u8>> {
    (!key.is_owner() && key.is_folder() && !stored.is_empty()).then(|| stored.to_vec())
}

/// Fetch a track, follow it when it is a stream's manifest, and decrypt what it holds
async fn decrypt_track<Blockchain: Rpc, Cluster: Api, Writer: AsyncWrite + Unpin>(
    client: &Tapedrive<Blockchain, Cluster>,
    record: CompressedTrack,
    key: &ReadKey,
    name: &[u8],
    stored: &[u8],
    writer: Writer,
) -> Result<PlainObjectMeta, TapedriveError> {
    let address = record.address();
    let bytes = client
        .read_known(&address, record, Operation::ReadTrack, ReadRole::Lone)
        .await?;

    let profile = client.params().await?.profile;
    let Ok(manifest) = ChunkManifest::from_bytes(&bytes, profile) else {
        let encrypted_length = EncryptedLength(bytes.len() as u64);
        let mut decrypting = DecryptingWriter::new(
            writer,
            |version| key.content_key_for(name, version),
            encrypted_length,
        );
        decrypting.write_all(&bytes).await.map_err(from_io_error)?;
        decrypting.flush().await.map_err(from_io_error)?;
        return Ok(decrypting.finish().map_err(PrivacyError::Object)?);
    };

    let encrypted_length = EncryptedLength(manifest.total_size.to_bytes());
    let mut decrypting = DecryptingWriter::new(
        writer,
        |version| key.content_key_for(name, version),
        encrypted_length,
    );
    let timer = client.timer(Operation::ReadStream, Phase::Total);
    let result = with_object_name(
        chunk_object_name(key, stored),
        read_manifest_into(client, &manifest, &record, &mut decrypting),
    )
    .await;
    timer.finish_result(&result);
    result.map_err(restore_object_error)?;

    Ok(decrypting.finish().map_err(PrivacyError::Object)?)
}

/// Get the name on chain a private read by address goes by, which is empty for a track written with none
async fn get_stored_name<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    record: &CompressedTrack,
) -> Result<Vec<u8>, TapedriveError> {
    match record.key_kind_enum() {
        Some(KeyKind::Value) => Ok(UNNAMED_TRACK.to_vec()),
        Some(KeyKind::Name) => get_track_name(client, record).await,
        Some(KeyKind::Chunk) => Err(TapedriveError::InvalidArgument(CHUNK_TRACK_REFUSED.into())),
        Some(KeyKind::Share | KeyKind::System) | None => Err(TapedriveError::InvalidArgument(
            "the track's `key_kind` is neither `Name` nor `Value`, so no object encryption key opens it".into(),
        )),
    }
}

/// Get the name a node holds for a `Name` track, checked against the leaf's `key_hash`
async fn get_track_name<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    record: &CompressedTrack,
) -> Result<Vec<u8>, TapedriveError> {
    match query_track_name(client, &record.address(), record.key_hash).await {
        Ok(name) => Ok(name),
        Err(TapedriveError::NotFound) => Err(PrivacyError::NameNotListed.into()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::state::Tape;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::track::types::TrackFlags;
    use tape_core::types::{ContentType, StorageUnits, TrackNumber};
    use tape_crypto::hash::hash;
    use tape_privacy::encrypt::object::{encrypt_object, EncryptedObject};
    use tape_privacy::object::header::FIXED_HEADER_BYTES;

    use crate::keys::operator::TapeOperator;
    use crate::keys::tape_key::TapeKey;
    use crate::stream::manifest::{max_track_size, ChunkEntry, MANIFEST_VERSION};
    use crate::testing::{
        inline_track, share_file, share_folder, Cluster, GET_TRACK_DATA, GET_TRACK_NAME,
        LIST_OBJECTS,
    };

    use super::*;

    const FOLDER: &[u8] = b"notes";
    const NAME: &[u8] = b"notes/a.txt";
    const NOTE: &[u8] = b"a short note";

    fn read_key(cassette: &TapeKey) -> ReadKey {
        cassette
            .derive_read_key(&Tape::zeroed())
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    /// Encrypt `NOTE` as a private write of it under a plain name does
    fn encrypt(cassette: &TapeKey, name: &[u8]) -> EncryptedObject {
        let key = read_key(cassette);

        encrypt_object(&key, name, ContentType::TextPlain, NOTE).expect("encrypt")
    }

    /// The `Name` leaf of a private write of `NOTE` under a plain name
    fn named_leaf(cassette: &TapeKey, object: &EncryptedObject) -> CompressedTrack {
        let key_hash = hash(object.name.as_bytes());
        let flags = TrackFlags::PRIVATE;

        inline_track(cassette.address(), KeyKind::Name, key_hash, 0, flags, &object.data)
    }

    /// Hold the track of a private write under a plain name with the name a node keeps for it, and return its address
    fn hold_named(cluster: &Cluster, cassette: &TapeKey, name: &[u8]) -> Address {
        let object = encrypt(cassette, name);
        let address = cluster.hold(named_leaf(cassette, &object), &object.data);
        cluster.hold_name(address, object.name.as_bytes());

        address
    }

    /// Hold the track of a private write of `NOTE` with no name, and return its address
    fn hold_unnamed(cluster: &Cluster, cassette: &TapeKey) -> Address {
        let object = encrypt(cassette, UNNAMED_TRACK);
        let key_hash = hash(&object.data);
        let flags = TrackFlags::PRIVATE;
        let track =
            inline_track(cassette.address(), KeyKind::Value, key_hash, 1, flags, &object.data);

        cluster.hold(track, &object.data)
    }

    // a private read by plain name decrypts an encrypted object held as a track
    #[tokio::test]
    async fn read_decrypts() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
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

    // a `Name` track decrypts by its address alone, with its name taken from a node and no listing
    #[tokio::test]
    async fn named_track() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let address = hold_named(&cluster, &cassette, NAME);
        let mut plain = Vec::new();

        let meta = cluster
            .client
            .read_private_track_into(&read_key(&cassette), &address, &mut plain)
            .await
            .expect("read by address");

        assert_eq!(plain, NOTE);
        assert_eq!(meta.size, StorageUnits::from_bytes(NOTE.len() as u64));
        assert_eq!(meta.content_type, ContentType::TextPlain);
        assert_eq!(cluster.count(GET_TRACK_NAME), 1);
        assert_eq!(cluster.count(LIST_OBJECTS), 0);
    }

    // a read key for a folder or for one file reads a `Name` track under its path by address
    #[tokio::test]
    async fn path_keys() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let address = hold_named(&cluster, &cassette, NAME);
        let folder = share_folder(&cassette, &Tape::zeroed(), FOLDER);
        let file = share_file(&cassette, &Tape::zeroed(), NAME);
        let mut by_folder = Vec::new();
        let mut by_file = Vec::new();

        cluster
            .client
            .read_private_track_into(&folder, &address, &mut by_folder)
            .await
            .expect("read with the folder's key");
        cluster
            .client
            .read_private_track_into(&file, &address, &mut by_file)
            .await
            .expect("read with the file's key");

        assert_eq!(by_folder, NOTE);
        assert_eq!(by_file, NOTE);
        assert_eq!(cluster.count(GET_TRACK_NAME), 2);
        assert_eq!(cluster.count(LIST_OBJECTS), 0);
    }

    // a `Value` track decrypts under the object encryption key of an unnamed object, and no node is asked for a name
    #[tokio::test]
    async fn unnamed_track() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let address = hold_unnamed(&cluster, &cassette);
        let mut plain = Vec::new();

        cluster
            .client
            .read_private_track_into(&read_key(&cassette), &address, &mut plain)
            .await
            .expect("read by address");

        assert_eq!(plain, NOTE);
        assert_eq!(cluster.count(GET_TRACK_NAME), 0);
        assert_eq!(cluster.count(LIST_OBJECTS), 0);
    }

    // the object track of a large object with no name reads by address, with the `key_hash` its writer gave
    #[tokio::test]
    async fn unnamed_file() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let tape = cassette.address();
        let flags = TrackFlags::PRIVATE;
        let object = encrypt(&cassette, UNNAMED_TRACK);
        let file_key_hash = hash(&object.data[..FIXED_HEADER_BYTES]);
        let size = StorageUnits::from_bytes(object.data.len() as u64);
        let chunk = inline_track(tape, KeyKind::Chunk, file_key_hash, 0, flags, &object.data);
        let manifest = ChunkManifest {
            version: MANIFEST_VERSION,
            total_size: size,
            chunk_count: TrackNumber(1),
            chunk_size: StorageUnits::from_bytes(max_track_size(TAPENET_PROFILE) as u64),
            file_key_hash,
            chunks: vec![ChunkEntry { track: chunk.address(), offset: StorageUnits::zero(), size }],
        };
        let manifest = manifest.to_bytes().expect("manifest bytes");
        let file = inline_track(tape, KeyKind::Value, file_key_hash, 1, flags, &manifest);
        cluster.hold(chunk, &object.data);
        let address = cluster.hold(file, &manifest);
        let mut plain = Vec::new();

        cluster
            .client
            .read_private_track_into(&read_key(&cassette), &address, &mut plain)
            .await
            .expect("read by address");

        assert_ne!(file.key_hash, file.value_hash);
        assert_eq!(plain, NOTE);
        assert_eq!(cluster.count(GET_TRACK_NAME), 0);
    }

    // a `Name` track a node holds no name for fails with its own error and writes nothing
    #[tokio::test]
    async fn name_not_listed() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let object = encrypt(&cassette, NAME);
        let address = cluster.hold(named_leaf(&cassette, &object), &object.data);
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

    // a name a node holds for another track is refused, and no track data is fetched
    #[tokio::test]
    async fn swapped_name() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let object = encrypt(&cassette, NAME);
        let other = encrypt(&cassette, b"notes/other.txt");
        let address = cluster.hold(named_leaf(&cassette, &object), &object.data);
        cluster.hold_name(address, other.name.as_bytes());
        let mut plain = Vec::new();

        let refused = cluster
            .client
            .read_private_track_into(&read_key(&cassette), &address, &mut plain)
            .await;

        assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
        assert!(plain.is_empty());
        assert_eq!(cluster.count(GET_TRACK_DATA), 0);
    }

    // a node that answers with the name of another track is passed over, and the next node's name opens the track
    #[tokio::test]
    async fn lying_node() {
        let cluster = Cluster::with_liar();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let object = encrypt(&cassette, NAME);
        let other = encrypt(&cassette, b"notes/other.txt");
        let track = named_leaf(&cassette, &object);
        let address = cluster.hold(track, &object.data);
        cluster.hold_name(address, object.name.as_bytes());
        cluster.hold_lie(track, other.name.as_bytes());
        let mut plain = Vec::new();

        cluster
            .client
            .read_private_track_into(&read_key(&cassette), &address, &mut plain)
            .await
            .expect("read by address");

        assert_eq!(plain, NOTE);
        assert_eq!(cluster.count_lies(GET_TRACK_NAME), 1);
        assert_eq!(cluster.count(GET_TRACK_NAME), 1);
    }

    // a read key for a folder opens a `Name` track under it, and no `Value` track
    #[tokio::test]
    async fn shared_folder() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let address = hold_named(&cluster, &cassette, NAME);
        let unnamed_address = hold_unnamed(&cluster, &cassette);
        let key = share_folder(&cassette, &Tape::zeroed(), FOLDER);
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
            Err(TapedriveError::Privacy(PrivacyError::OutsidePath))
        ));
        assert_eq!(cluster.count(GET_TRACK_DATA), fetched);
    }

    // a `Chunk` track is refused with a clear error, and neither a name nor track data is asked for
    #[tokio::test]
    async fn chunk_track() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let object = encrypt(&cassette, NAME);
        let mut chunk = named_leaf(&cassette, &object);
        chunk.key_kind = KeyKind::Chunk as u8;
        let address = cluster.hold(chunk, &object.data);
        cluster.hold_name(address, object.name.as_bytes());
        let mut plain = Vec::new();

        let refused = cluster
            .client
            .read_private_track_into(&read_key(&cassette), &address, &mut plain)
            .await;

        let Err(TapedriveError::InvalidArgument(reason)) = refused else {
            panic!("a chunk track is refused");
        };
        assert!(reason.contains("chunk track"), "{reason}");
        assert!(plain.is_empty());
        assert_eq!(cluster.count(GET_TRACK_NAME), 0);
        assert_eq!(cluster.count(GET_TRACK_DATA), 0);
    }

    // a private read that takes the plain name refuses a `Chunk` track with the error the read by address gives, and fetches no track data
    #[tokio::test]
    async fn named_chunk() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let object = encrypt(&cassette, NAME);
        let mut chunk = named_leaf(&cassette, &object);
        chunk.key_kind = KeyKind::Chunk as u8;
        let address = cluster.hold(chunk, &object.data);
        let mut plain = Vec::new();

        let by_address = cluster
            .client
            .read_private_track_into(&read_key(&cassette), &address, &mut Vec::new())
            .await;
        let by_name = cluster
            .client
            .read_private_into(&read_key(&cassette), &address, NAME, &mut plain)
            .await;

        let Err(TapedriveError::InvalidArgument(expected)) = by_address else {
            panic!("a chunk track is refused by address");
        };
        let Err(TapedriveError::InvalidArgument(reason)) = by_name else {
            panic!("a chunk track is refused under a plain name");
        };
        assert_eq!(reason, expected);
        assert!(plain.is_empty());
        assert_eq!(cluster.count(GET_TRACK_DATA), 0);
    }

    // a `System` track and a leaf with no `key_kind` are refused before any track data is fetched
    #[tokio::test]
    async fn other_key_kinds() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let object = encrypt(&cassette, NAME);
        let mut system = named_leaf(&cassette, &object);
        system.key_kind = KeyKind::System as u8;
        let mut share = named_leaf(&cassette, &object);
        share.key_kind = KeyKind::Share as u8;
        share.track_number = TrackNumber(1);
        let mut unset = named_leaf(&cassette, &object);
        unset.key_kind = 0;
        unset.track_number = TrackNumber(2);

        for track in [system, share, unset] {
            let address = cluster.hold(track, &object.data);
            cluster.hold_name(address, object.name.as_bytes());

            let refused = cluster
                .client
                .read_private_track_into(&read_key(&cassette), &address, &mut Vec::new())
                .await;

            assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
        }
        assert_eq!(cluster.count(GET_TRACK_DATA), 0);
    }

    // owner and updated folder reader decrypt both v0 and v1 objects; a revoked v0-only reader fails on v1
    #[tokio::test]
    async fn decrypts_across_key_rotations() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let tape_v0 = Tape {
            id: tape_core::types::TapeNumber(11),
            rewind_count: 0,
            encryption_index: 0,
            ..Tape::zeroed()
        };
        let tape_v1 = Tape {
            encryption_index: 1,
            ..tape_v0
        };
        let owner_v0 = cassette.derive_read_key(&tape_v0).unwrap().unwrap();
        let owner_v1 = cassette.derive_read_key(&tape_v1).unwrap().unwrap();
        let reader_v0 = share_folder(&cassette, &tape_v0, FOLDER);
        let reader_v1 = share_folder(&cassette, &tape_v1, FOLDER);

        let obj_v0 = encrypt_object(&owner_v0, b"notes/v0.txt", ContentType::TextPlain, b"old data")
            .expect("encrypt v0");
        let obj_v1 = encrypt_object(&owner_v1, b"notes/v1.txt", ContentType::TextPlain, b"new data")
            .expect("encrypt v1");

        let addr_v0 = cluster.hold(
            inline_track(
                cassette.address(),
                KeyKind::Name,
                hash(obj_v0.name.as_bytes()),
                0,
                TrackFlags::PRIVATE,
                &obj_v0.data,
            ),
            &obj_v0.data,
        );
        cluster.hold_name(addr_v0, obj_v0.name.as_bytes());
        let addr_v1 = cluster.hold(
            inline_track(
                cassette.address(),
                KeyKind::Name,
                hash(obj_v1.name.as_bytes()),
                1,
                TrackFlags::PRIVATE,
                &obj_v1.data,
            ),
            &obj_v1.data,
        );
        cluster.hold_name(addr_v1, obj_v1.name.as_bytes());

        // Owner at v1 reads both v0 and v1 objects
        let mut out = Vec::new();
        cluster
            .client
            .get_private_object_into(&owner_v1, b"notes/v0.txt", &mut out)
            .await
            .expect("owner v1 reads v0");
        assert_eq!(out, b"old data");
        out.clear();
        cluster
            .client
            .get_private_object_into(&owner_v1, b"notes/v1.txt", &mut out)
            .await
            .expect("owner v1 reads v1");
        assert_eq!(out, b"new data");

        // Folder reader at v1 reads both v0 and v1 objects
        out.clear();
        cluster
            .client
            .get_private_object_into(&reader_v1, b"notes/v0.txt", &mut out)
            .await
            .expect("reader v1 reads v0");
        assert_eq!(out, b"old data");
        out.clear();
        cluster
            .client
            .get_private_object_into(&reader_v1, b"notes/v1.txt", &mut out)
            .await
            .expect("reader v1 reads v1");
        assert_eq!(out, b"new data");

        // Revoked reader holding only index 0 reads index 0, but fails with UnknownEncryptionIndex(1) on index 1
        out.clear();
        cluster
            .client
            .get_private_object_into(&reader_v0, b"notes/v0.txt", &mut out)
            .await
            .expect("reader v0 reads v0");
        assert_eq!(out, b"old data");
        out.clear();
        let refused = cluster
            .client
            .get_private_object_into(&reader_v0, b"notes/v1.txt", &mut out)
            .await;
        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::UnknownEncryptionIndex { index: 1 }))
        ));
        assert!(out.is_empty());
    }

    // private reads auto-sign ReadAuth from client.identity (or honor explicit ReadOptions::read_auth),
    // omit x-tape-object-name for owner / single-object / KeyKind::Name reads, and attach it ONLY
    // on KeyKind::Chunk fetches using a folder-scoped ReadKey
    #[tokio::test]
    async fn private_read_headers() {
        use std::sync::Arc;
        use tape_core::types::unix_now;
        use tape_crypto::SigningKey;
        use tape_protocol::api::ReadAuth;

        let mut cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let identity = Arc::new(SigningKey::generate_ml_dsa_44().expect("pq identity"));
        cluster.client.identity = Some(identity.clone());
        let owner_key = read_key(&cassette);
        let folder_key = share_folder(&cassette, &Tape::zeroed(), FOLDER);
        let file_key = share_file(&cassette, &Tape::zeroed(), NAME);
        let expected_stored = owner_key.encrypt_name(NAME).unwrap().into_bytes();
        let addr = hold_named(&cluster, &cassette, NAME);

        // 1. Owner read of KeyKind::Name auto-signs ReadAuth and sends object_name == None
        let mut plain = Vec::new();
        cluster
            .client
            .get_private_object_into(&owner_key, NAME, &mut plain)
            .await
            .expect("auto-signed get_private_object_into");
        assert_eq!(plain, NOTE);
        {
            let shelf = cluster.shelf.lock().unwrap();
            let data_auth = shelf
                .seen_read_auths
                .iter()
                .find(|(k, _)| *k == GET_TRACK_DATA)
                .and_then(|(_, a)| a.clone())
                .expect("ReadAuth stamped on get_track_data");
            assert_eq!(data_auth.signer, identity.address());
            assert!(data_auth.verify(cassette.address(), unix_now()).is_ok());
            assert!(
                shelf.seen_object_names.iter().all(|(_, n)| n.is_none()),
                "owner KeyKind::Name read must send object_name == None, got {:?}",
                shelf.seen_object_names
            );
        }

        // 2. Folder-share and single-object-share reads of a single-track KeyKind::Name also send object_name == None
        for key in [&folder_key, &file_key] {
            cluster.shelf.lock().unwrap().seen_object_names.clear();
            let mut out = Vec::new();
            cluster
                .client
                .get_private_object_into(key, NAME, &mut out)
                .await
                .expect("share single-track read");
            assert_eq!(out, NOTE);
            let shelf = cluster.shelf.lock().unwrap();
            assert!(
                shelf.seen_object_names.iter().all(|(_, n)| n.is_none()),
                "KeyKind::Name read must send object_name == None, got {:?}",
                shelf.seen_object_names
            );
        }

        // 3. Explicit ReadOptions::read_auth overrides client.identity on read_private_track_into
        let explicit_signer = SigningKey::generate_ed25519().expect("explicit");
        let explicit_auth = ReadAuth::issue_default(&explicit_signer, cassette.address());
        cluster.client.read_options.read_auth = Some(explicit_auth.clone());
        cluster.shelf.lock().unwrap().seen_read_auths.clear();
        cluster.shelf.lock().unwrap().seen_object_names.clear();

        let mut plain2 = Vec::new();
        cluster
            .client
            .read_private_track_into(&owner_key, &addr, &mut plain2)
            .await
            .expect("explicit read_auth read_private_track_into");
        assert_eq!(plain2, NOTE);
        {
            let shelf = cluster.shelf.lock().unwrap();
            let data_auth = shelf
                .seen_read_auths
                .iter()
                .find(|(k, _)| *k == GET_TRACK_DATA)
                .and_then(|(_, a)| a.clone())
                .expect("explicit ReadAuth stamped");
            assert_eq!(data_auth, explicit_auth);
            assert!(shelf.seen_object_names.iter().all(|(_, n)| n.is_none()));
        }

        // 4. Chunked object: owner & single-object share send object_name == None on chunk fetches;
        //    folder-scoped ReadKey sends None on manifest/find_track_by_name and Some(stored) on chunk fetches!
        let chunked_cluster = Cluster::new();
        let tape = cassette.address();
        let object = encrypt(&cassette, NAME);
        let stored_bytes = object.name.as_bytes().to_vec();
        let key_hash = hash(&stored_bytes);
        let size = StorageUnits::from_bytes(object.data.len() as u64);
        let chunk = inline_track(tape, KeyKind::Chunk, key_hash, 0, TrackFlags::PRIVATE, &object.data);
        let manifest = ChunkManifest {
            version: MANIFEST_VERSION,
            total_size: size,
            chunk_count: TrackNumber(1),
            chunk_size: StorageUnits::from_bytes(max_track_size(TAPENET_PROFILE) as u64),
            file_key_hash: key_hash,
            chunks: vec![ChunkEntry {
                track: chunk.address(),
                offset: StorageUnits::zero(),
                size,
            }],
        };
        let manifest_bytes = manifest.to_bytes().expect("manifest bytes");
        let manifest_track =
            inline_track(tape, KeyKind::Name, key_hash, 1, TrackFlags::PRIVATE, &manifest_bytes);
        chunked_cluster.hold(chunk, &object.data);
        let manifest_addr = chunked_cluster.hold(manifest_track, &manifest_bytes);
        chunked_cluster.hold_name(manifest_addr, &stored_bytes);

        // Owner and single-object share send object_name == None even on chunk fetches
        for key in [&owner_key, &file_key] {
            chunked_cluster.shelf.lock().unwrap().seen_object_names.clear();
            let mut out = Vec::new();
            chunked_cluster
                .client
                .get_private_object_into(key, NAME, &mut out)
                .await
                .expect("chunked read");
            assert_eq!(out, NOTE);
            let shelf = chunked_cluster.shelf.lock().unwrap();
            assert!(
                shelf.seen_object_names.iter().all(|(_, n)| n.is_none()),
                "owner/single-object chunked read must send object_name == None, got {:?}",
                shelf.seen_object_names
            );
        }

        // Folder-scoped ReadKey sends None on manifest read and Some(stored) on chunk fetch
        chunked_cluster.shelf.lock().unwrap().seen_object_names.clear();
        let mut out = Vec::new();
        chunked_cluster
            .client
            .get_private_object_into(&folder_key, NAME, &mut out)
            .await
            .expect("folder chunked read");
        assert_eq!(out, NOTE);
        {
            let shelf = chunked_cluster.shelf.lock().unwrap();
            let data_names: Vec<Option<Vec<u8>>> = shelf
                .seen_object_names
                .iter()
                .filter(|(k, _)| *k == GET_TRACK_DATA)
                .map(|(_, n)| n.clone())
                .collect();
            // First GET_TRACK_DATA is the KeyKind::Name manifest (None); second is the KeyKind::Chunk (Some(stored))
            assert_eq!(data_names, vec![None, Some(expected_stored)]);
        }
    }
}
