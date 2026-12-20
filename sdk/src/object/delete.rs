//! Deletes a file: the chunk tracks of a large one first, then its own track

use bytemuck::Zeroable;
use tape_api::program::tapedrive::TrackAddress;
use tape_api::state::Tape;
use tape_core::prelude::CompressedTrack;
use tape_core::track::types::KeyKind;
use tape_crypto::address::Address;
use tape_privacy::errors::PrivacyError;
use tape_protocol::api::{with_read_auth, ReadAuth};
use tape_protocol::Api;
use tape_rpc::Rpc;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::keys::tape_key::TapeKey;
use crate::stream::read::list_file_chunks;
use crate::tapedrive::Tapedrive;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Delete a named object from a bucket, with the chunk tracks of a large one
    pub async fn delete_object(&self, bucket: &TapeKey, name: &str) -> Result<(), TapedriveError> {
        let file = self
            .find_track_by_name(&bucket.address(), name.as_bytes())
            .await?;

        delete_file(self, bucket, file).await
    }

    /// Delete the file at a track, with the chunk tracks of a large one
    ///
    /// A large file's track is its manifest, which is read to find the
    /// chunks. Only the chunks that belong to the file are deleted: see
    /// `list_file_chunks`. The file's own track goes last, so a delete that
    /// fails partway keeps the manifest and a second call carries on.
    ///
    /// A track that is already gone counts as deleted. An immutable file is
    /// refused before any of its tracks is touched. A manifest that can't be
    /// read fails the delete and nothing is deleted. A chunk track is one
    /// piece of a file and is refused. `delete_as` deletes any one track.
    pub async fn delete_object_as(
        &self,
        operator: &impl TapeOperator,
        track: Address,
    ) -> Result<(), TapedriveError> {
        let file = match self.get_track(&track).await {
            Ok(file) => file,
            Err(TapedriveError::NotFound) => return Ok(()),
            Err(error) => return Err(error),
        };

        delete_file(self, operator, file).await
    }

    /// Delete a private object by its plain name, with the chunk tracks of a large one
    ///
    /// The operator's own read key gives the stored name, and an operator
    /// that holds none fails with `PrivacyError::MissingKey`. From there it
    /// is the delete every file goes through: see `delete_object_as`. A
    /// large object's manifest is read to find its chunks, so the client
    /// must be able to read the tape's private tracks.
    pub async fn delete_private_object(
        &self,
        operator: &impl TapeOperator,
        name: &[u8],
    ) -> Result<(), TapedriveError> {
        let key = operator
            .derive_read_key(&Tape::zeroed())?
            .ok_or(PrivacyError::MissingKey)?;
        let stored = key.encrypt_name(name)?;
        let tape = operator.address();

        let object = self.find_track_by_name(&tape, stored.as_bytes()).await?;

        delete_file(self, operator, object).await
    }
}

/// Delete a file's chunk tracks, then its own track
pub(crate) async fn delete_file<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    file: CompressedTrack,
) -> Result<(), TapedriveError> {
    if file.key_kind_enum() == Some(KeyKind::Chunk) {
        return Err(TapedriveError::InvalidArgument(
            "a chunk track holds one piece of a large file, delete the file by its file track".into(),
        ));
    }
    if file.is_immutable() {
        return Err(TapedriveError::Immutable);
    }

    let auth = file
        .is_private()
        .then(|| ReadAuth::issue_default(operator.signing_key(), operator.address()));
    let chunks = with_read_auth(auth, list_file_chunks(client, &file)).await?;
    let mutable = chunks.iter().filter(|chunk| !chunk.is_immutable());
    for track in mutable.chain([&file]) {
        match client.delete_as(operator, track.address()).await {
            Ok(()) | Err(TapedriveError::NotFound) => {}
            Err(error) => return Err(error),
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;

    use tape_core::track::types::{TrackFlags, TrackState};
    use tape_crypto::ed25519::Keypair;
    use tape_crypto::hash::hash;

    use crate::keys::operator::TapeDelegate;
    use crate::testing::{
        inline_track, manifest_client, Cluster, FIND_TRACK_BY_NAME, GET_TRACK_DATA, OTHER,
    };

    use super::*;

    const NAME: &[u8] = b"films/a.bin";
    const BYTES: &[u8] = b"stored bytes";

    /// A cassette's private write under `NAME` sends this name
    fn stored_name(cassette: &TapeKey) -> Vec<u8> {
        let key = cassette
            .derive_read_key(&Tape::zeroed())
            .expect("derive the read key")
            .expect("a cassette gives a read key");

        key.encrypt_name(NAME).expect("encrypt").into_bytes()
    }

    // an operator that holds no encryption key is refused before any request
    #[tokio::test]
    async fn missing_key() {
        let cluster = Cluster::new();
        let signer = Keypair::new(&mut rand::thread_rng());
        let delegate = TapeDelegate::new(signer, Address::new_unique());

        let refused = cluster.client.delete_private_object(&delegate, NAME).await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::MissingKey))
        ));
        assert_eq!(cluster.count(FIND_TRACK_BY_NAME), 0);
    }

    // a name the tape holds no private object under is not found, also when a public object has the plain name
    #[tokio::test]
    async fn not_found() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let tape = cassette.address();
        let public = inline_track(tape, KeyKind::Name, hash(NAME), 0, TrackFlags::NONE, BYTES);
        let address = cluster.hold(public, BYTES);
        cluster.hold_name(address, NAME);

        let missing = cluster.client.delete_private_object(&cassette, NAME).await;

        assert!(matches!(missing, Err(TapedriveError::NotFound)));
    }

    // an immutable object is refused before its manifest is read
    #[tokio::test]
    async fn immutable() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let flags = TrackFlags::PRIVATE | TrackFlags::IMMUTABLE;
        let stored = stored_name(&cassette);
        let object =
            inline_track(cassette.address(), KeyKind::Name, hash(&stored), 0, flags, BYTES);
        let address = cluster.hold(object, BYTES);
        cluster.hold_name(address, &stored);

        let refused = cluster.client.delete_private_object(&cassette, NAME).await;

        assert!(matches!(refused, Err(TapedriveError::Immutable)));
        assert_eq!(cluster.count(GET_TRACK_DATA), 0);
        assert_eq!(cluster.count(OTHER), 0);
    }

    // a chunk track handed to a file delete is refused with a clear error, and nothing of it is read or deleted
    #[tokio::test]
    async fn chunk_track() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let tape = cassette.address();
        let chunk = inline_track(tape, KeyKind::Chunk, hash(NAME), 0, TrackFlags::NONE, BYTES);
        let address = cluster.hold(chunk, BYTES);

        let refused = cluster.client.delete_object_as(&cassette, address).await;

        let Err(TapedriveError::InvalidArgument(reason)) = refused else {
            panic!("a chunk track is refused");
        };
        assert!(reason.contains("chunk track"), "{reason}");
        assert_eq!(cluster.count(GET_TRACK_DATA), 0);
        assert_eq!(cluster.count(OTHER), 0);
    }

    // an immutable object's delete is refused before any of its tracks is asked for
    #[tokio::test]
    async fn immutable_object_delete() {
        let tape_key = TapeKey::generate_ed25519().expect("tape key");
        let track = CompressedTrack {
            tape: tape_key.address(),
            state: TrackState::Certified as u8,
            flags: TrackFlags::IMMUTABLE as u8,
            ..CompressedTrack::zeroed()
        };
        let client = manifest_client(track);

        let deleted = client.delete_object_as(&tape_key, track.address()).await;

        assert!(matches!(deleted, Err(TapedriveError::Immutable)));
    }

    // delete_private_object auto-signs operator ReadAuth when reading a manifest-sized private track
    #[tokio::test]
    async fn private_manifest_auth() {
        use tape_core::encoding::TAPENET_PROFILE;
        use tape_core::types::unix_now;
        use tape_core::types::{StorageUnits, TrackNumber};
        use crate::stream::manifest::{max_track_size, ChunkEntry, ChunkManifest, MANIFEST_VERSION};

        let cluster = Cluster::new();
        assert!(cluster.client.identity.is_none());
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let stored = stored_name(&cassette);
        let key_hash = hash(&stored);
        let full = max_track_size(TAPENET_PROFILE) as u64;
        let manifest = ChunkManifest {
            version: MANIFEST_VERSION,
            total_size: StorageUnits::from_bytes(full),
            chunk_count: TrackNumber(1),
            chunk_size: StorageUnits::from_bytes(full),
            file_key_hash: key_hash,
            chunks: vec![ChunkEntry {
                track: Address::new_unique(),
                offset: StorageUnits::zero(),
                size: StorageUnits::from_bytes(full),
            }],
        };
        let manifest_bytes = manifest.to_bytes().expect("manifest bytes");
        let file = inline_track(
            cassette.address(),
            KeyKind::Name,
            key_hash,
            0,
            TrackFlags::PRIVATE,
            &manifest_bytes,
        );
        let addr = cluster.hold(file, &manifest_bytes);
        cluster.hold_name(addr, &stored);

        // Fails later at delete_as (no payer/proof on MemoryApi), AFTER reading the private manifest
        let _ = cluster.client.delete_private_object(&cassette, NAME).await;

        let shelf = cluster.shelf.lock().unwrap();
        let auth = shelf
            .seen_read_auths
            .iter()
            .find(|(k, _)| *k == GET_TRACK_DATA)
            .and_then(|(_, a)| a.clone())
            .expect("operator ReadAuth stamped on private manifest read");
        assert_eq!(auth.signer, cassette.authority());
        assert!(auth.verify(cassette.address(), unix_now()).is_ok());
    }
}
