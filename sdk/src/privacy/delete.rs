//! Deletes a private object by its plain name, with the chunk tracks of a stream

use tape_api::program::tapedrive::TrackAddress;
use tape_core::share::to_marker_name;
use tape_core::track::types::CompressedTrack;
use tape_crypto::address::Address;
use tape_crypto::hash::{hash, Hash};
use tape_protocol::api::FindTrackVersion;
use tape_protocol::Api;
use tape_rpc::Rpc;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::privacy::errors::PrivacyError;
use crate::tapedrive::Tapedrive;

/// A delete asks for this many tracks in one page of the tape's listing
const TRACK_LIST_PAGE: u32 = 1024;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Delete a private object by its plain name
    ///
    /// The operator's own read key gives the stored name, and an operator
    /// that holds none fails with `PrivacyError::MissingKey`. A stream's
    /// chunk tracks are deleted first, then the object's track. They carry
    /// the marker name of the object, so they are found with no read of its
    /// manifest, and the chunks of earlier writes under the name go too.
    ///
    /// An immutable object is refused before any track is touched.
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
        if object.is_immutable() {
            return Err(TapedriveError::Immutable);
        }

        let marker_name = to_marker_name(stored.as_bytes());
        let marker = hash(&marker_name);
        for chunk in list_chunk_tracks(self, &tape, marker).await? {
            self.delete_as(operator, chunk.address()).await?;
        }

        self.delete_as(operator, object.address()).await
    }
}

/// List the chunk tracks a tape holds under one marker key
///
/// An immutable chunk can't be deleted and is left out.
async fn list_chunk_tracks<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape: &Address,
    marker: Hash,
) -> Result<Vec<CompressedTrack>, TapedriveError> {
    let mut chunks = Vec::new();
    let mut cursor = None;
    loop {
        let (tracks, next) = client
            .list_tracks_by_tape(tape, cursor, TRACK_LIST_PAGE)
            .await?;
        for track in tracks {
            if track.key == marker && !track.is_immutable() {
                chunks.push(track);
            }
        }

        match next {
            Some(next) => cursor = Some(next),
            None => return Ok(chunks),
        }
    }
}

#[cfg(test)]
mod tests {
    use tape_core::track::types::TrackFlags;
    use tape_core::types::TrackNumber;
    use tape_crypto::ed25519::Keypair;

    use crate::keys::operator::TapeDelegate;
    use crate::keys::tape_key::TapeKey;
    use crate::privacy::testing::{inline_track, Cluster, FIND_TRACK, LIST_TRACKS, OTHER};

    use super::*;

    const NAME: &[u8] = b"films/a.bin";
    const BYTES: &[u8] = b"stored bytes";

    /// A cassette's private write under `NAME` gives its object track this key
    fn object_key(cassette: &TapeKey) -> Hash {
        let stored = stored_name(cassette);

        hash(stored.as_bytes())
    }

    /// A cassette's private stream under `NAME` gives its chunk tracks this key
    fn chunk_key(cassette: &TapeKey) -> Hash {
        let stored = stored_name(cassette);
        let marker_name = to_marker_name(stored.as_bytes());

        hash(&marker_name)
    }

    fn stored_name(cassette: &TapeKey) -> String {
        let key = cassette
            .derive_read_key()
            .expect("derive the read key")
            .expect("a cassette gives a read key");

        key.encrypt_name(NAME).expect("encrypt")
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
        assert_eq!(cluster.count(LIST_TRACKS), 0);
    }

    // an immutable object is refused before its chunks are looked for
    #[tokio::test]
    async fn immutable() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let flags = TrackFlags::PRIVATE | TrackFlags::IMMUTABLE;
        let object = inline_track(cassette.address(), object_key(&cassette), 0, flags, BYTES);
        cluster.hold(object, BYTES);

        let refused = cluster.client.delete_private_object(&cassette, NAME).await;

        assert!(matches!(refused, Err(TapedriveError::Immutable)));
        assert_eq!(cluster.count(LIST_TRACKS), 0);
        assert_eq!(cluster.count(OTHER), 0);
    }

    // the chunks of a name are the mutable tracks under its marker key, across listing pages
    #[tokio::test]
    async fn chunk_tracks() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let tape = cassette.address();
        let marker = chunk_key(&cassette);
        let kept = TrackFlags::PRIVATE | TrackFlags::IMMUTABLE;
        let first = inline_track(tape, marker, 0, TrackFlags::PRIVATE, BYTES);
        let other = inline_track(tape, hash(b"another file"), 1, TrackFlags::PRIVATE, BYTES);
        let fixed = inline_track(tape, marker, 2, kept, BYTES);
        let object = inline_track(tape, object_key(&cassette), 3, TrackFlags::PRIVATE, BYTES);
        let elsewhere = inline_track(Address::new_unique(), marker, 4, TrackFlags::PRIVATE, BYTES);
        for track in [first, other, fixed, object, elsewhere] {
            cluster.hold(track, BYTES);
        }
        for number in 5..5 + u64::from(TRACK_LIST_PAGE) {
            let key = hash(&number.to_le_bytes());
            let filler = inline_track(tape, key, number, TrackFlags::NONE, BYTES);
            cluster.hold(filler, BYTES);
        }
        let last_number = 5 + u64::from(TRACK_LIST_PAGE);
        let last = inline_track(tape, marker, last_number, TrackFlags::PRIVATE, BYTES);
        cluster.hold(last, BYTES);

        let chunks = list_chunk_tracks(&cluster.client, &tape, marker)
            .await
            .expect("list the chunks");

        let mut numbers = Vec::new();
        for chunk in &chunks {
            numbers.push(chunk.track_number);
        }
        assert_eq!(numbers, [TrackNumber(0), TrackNumber(last_number)]);
        assert_eq!(cluster.count(LIST_TRACKS), 2);
    }
}
