//! Deletes a file: the chunk tracks of a large one first, then its own track

use tape_api::program::tapedrive::TrackAddress;
use tape_core::prelude::CompressedTrack;
use tape_crypto::address::Address;
use tape_crypto::hash::hash;
use tape_privacy::errors::PrivacyError;
use tape_protocol::api::FindTrackVersion;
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
        let file = self.lookup_object(&bucket.address(), name).await?;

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
    /// read fails the delete and nothing is deleted.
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
        let key = operator.derive_read_key()?.ok_or(PrivacyError::MissingKey)?;
        let stored = key.encrypt_name(name)?;
        let tape = operator.address();

        let object_key = hash(stored.as_bytes());
        let object = self
            .find_track(&tape, object_key, FindTrackVersion::Latest)
            .await?;

        delete_file(self, operator, object).await
    }
}

/// Delete a file's chunk tracks, then its own track
pub(crate) async fn delete_file<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    file: CompressedTrack,
) -> Result<(), TapedriveError> {
    if file.is_immutable() {
        return Err(TapedriveError::Immutable);
    }

    let chunks = list_file_chunks(client, &file).await?;
    // the program refuses an immutable chunk, so it stays; the file's own track goes last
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
    use tape_crypto::Hash;

    use crate::keys::operator::TapeDelegate;
    use crate::testing::{
        inline_track, manifest_client, Cluster, FIND_TRACK, GET_TRACK_DATA, OTHER,
    };

    use super::*;

    const NAME: &[u8] = b"films/a.bin";
    const BYTES: &[u8] = b"stored bytes";

    /// A cassette's private write under `NAME` gives its object track this key
    fn object_key(cassette: &TapeKey) -> Hash {
        let key = cassette
            .derive_read_key()
            .expect("derive the read key")
            .expect("a cassette gives a read key");
        let stored = key.encrypt_name(NAME).expect("encrypt");

        hash(stored.as_bytes())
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
        assert_eq!(cluster.count(FIND_TRACK), 0);
    }

    // a name the tape holds no private object under is not found
    #[tokio::test]
    async fn not_found() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let public = inline_track(cassette.address(), hash(NAME), 0, TrackFlags::NONE, BYTES);
        cluster.hold(public, BYTES);

        let missing = cluster.client.delete_private_object(&cassette, NAME).await;

        assert!(matches!(missing, Err(TapedriveError::NotFound)));
    }

    // an immutable object is refused before its manifest is read
    #[tokio::test]
    async fn immutable() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let flags = TrackFlags::PRIVATE | TrackFlags::IMMUTABLE;
        let object = inline_track(cassette.address(), object_key(&cassette), 0, flags, BYTES);
        cluster.hold(object, BYTES);

        let refused = cluster.client.delete_private_object(&cassette, NAME).await;

        assert!(matches!(refused, Err(TapedriveError::Immutable)));
        assert_eq!(cluster.count(GET_TRACK_DATA), 0);
        assert_eq!(cluster.count(OTHER), 0);
    }

    // an immutable object's delete is refused before any of its tracks is asked for
    #[tokio::test]
    async fn immutable_object_delete() {
        let tape_key = TapeKey::generate();
        let track = CompressedTrack {
            tape: tape_key.address(),
            state: TrackState::Certified as u64,
            flags: TrackFlags::IMMUTABLE,
            ..CompressedTrack::zeroed()
        };
        let client = manifest_client(track);

        let deleted = client.delete_object_as(&tape_key, track.address()).await;

        assert!(matches!(deleted, Err(TapedriveError::Immutable)));
    }
}
