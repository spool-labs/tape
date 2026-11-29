//! Writes one queued put on its own: the track its key holds, whether the write may reuse it, the SDK write, the file it replaced.

use tape_core::track::types::{CompressedTrack, TrackFlags};
use tape_core::types::ContentType;
use tape_crypto::Hash;
use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_sdk::error::TapedriveError;
use tape_sdk::stream::manifest::ChunkManifest;
use tape_store::ops::{TapeOps, TrackOps};
use tape_store::types::{PendingOp, PendingWrite, TapeInfo};
use tape_store_api::Store;

use crate::http::handlers::resolve::resolve_object;
use crate::http::handlers::share::is_private_queued;
use super::run::WriteDrain;

impl<Db, Cluster, Blockchain> WriteDrain<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    /// Write a queued object with its `flags`, returning its track and the file it replaced
    ///
    /// The replaced file is one the write could not reuse. It is deleted
    /// later, by `clean_up`.
    pub async fn put(
        &self,
        tape: Address,
        key: &[u8],
        content_type: ContentType,
        old_track: Option<Address>,
        etag: Hash,
        flags: u64,
    ) -> Result<(Address, Option<Address>), TapedriveError> {
        // A queued Put with no payload is a corrupt row, not an outage.
        let bytes = self
            .staging
            .bytes(tape, key)
            .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))?
            .ok_or_else(|| {
                TapedriveError::InvalidArgument(format!(
                    "queued object {} on {tape} has no stored payload",
                    String::from_utf8_lossy(key)
                ))
            })?;

        let existing = match old_track {
            Some(track) => Some(track),
            None => self.indexed_track(tape, key)?,
        };
        let mut reused = None;
        if let Some(track) = existing {
            if self.can_reuse(tape, track, flags)? {
                reused = Some(track);
            }
        }
        let plan = self.staging.take_plan(&etag);
        let (_etag, track) = self
            .write_ctx
            .write_object(self.context.as_ref(), tape, key, content_type, &bytes, reused, plan, flags)
            .await?;
        // a track the write could not reuse was replaced, unless the write settled on that very track
        let replaced = match reused {
            Some(_) => None,
            None => existing.filter(|existing| *existing != track),
        };
        Ok((track, replaced))
    }

    /// Whether a put with `flags` may finish or keep the track its key holds
    ///
    /// The SDK reuses a track that holds the same bytes whatever its flags, so a put
    /// marked private would stay on a public track. It also deletes a track
    /// it replaces on the spot, so a large file's manifest is kept from it:
    /// that file is deleted by `clean_up`, a pass at a time.
    fn can_reuse(&self, tape: Address, track: Address, flags: u64) -> Result<bool, TapedriveError> {
        let (existing, tape_row) = self.get_track_and_tape(tape, track)?;
        let is_manifest_size = existing
            .as_ref()
            .is_some_and(|existing| ChunkManifest::is_size(existing.size));

        Ok(!is_manifest_size && is_same_privacy(existing.as_ref(), tape_row.as_ref(), flags))
    }

    /// The track the object index binds this key to right now.
    pub fn indexed_track(&self, tape: Address, key: &[u8]) -> Result<Option<Address>, TapedriveError> {
        let resolved = resolve_object(self.context.store.as_ref(), tape, key)
            .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))?;
        Ok(resolved.map(|object| object.track_address))
    }

    /// A track and its tape as the store and the confirmed blocks have them
    pub fn get_track_and_tape(
        &self,
        tape: Address,
        track: Address,
    ) -> Result<(Option<CompressedTrack>, Option<TapeInfo>), TapedriveError> {
        let store = self.context.store.as_ref();
        let track_row = store
            .get_track(track)
            .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))?;
        let tape_row = store
            .get_tape(tape)
            .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))?;
        Ok((
            self.context.pending.apply_to_track(track, track_row),
            self.context.pending.apply_to_tape(tape, tape_row),
        ))
    }
}

/// The track flags a queued write adds to its tape's; a delete adds none
pub fn get_flags(write: &PendingWrite) -> u64 {
    match write.op {
        PendingOp::Put { flags, .. } => flags,
        PendingOp::Delete { .. } => TrackFlags::NONE,
    }
}

/// Whether a write with `flags` lands with the privacy the `existing` track has
///
/// The write lands private when its tape is private or its flags say so. A track
/// this gateway has yet to see counts as different, so the write goes to a new track.
pub fn is_same_privacy(
    existing: Option<&CompressedTrack>,
    tape: Option<&TapeInfo>,
    flags: u64,
) -> bool {
    existing.is_some_and(|existing| existing.is_private() == is_private_queued(tape, flags))
}

#[cfg(test)]
mod tests {
    use tape_core::spooler::VirtualGroup;
    use tape_core::tape::TapeFlags;
    use tape_core::track::types::{KeyKind, TrackState, ValueKind};
    use tape_core::types::{EpochNumber, StorageUnits, TapeNumber, TrackNumber};

    use super::*;

    /// A certified track on `tape` with `flags`
    fn track_with(tape: Address, flags: u64) -> CompressedTrack {
        CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            key_hash: Hash::new_unique(),
            track_number: TrackNumber(0),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Certified as u8,
            flags: flags as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(1024),
            group: VirtualGroup(0),
            value_hash: Hash::new_unique(),
        }
    }

    // a put reuses the track its key holds only when it lands as private, or as public, as that track
    #[test]
    fn reuse_privacy() {
        let tape = Address::new_unique();
        let ordinary = TapeInfo::new(TapeNumber(1), TapeFlags::NONE, EpochNumber(100), TrackNumber(1));
        let public = track_with(tape, TrackFlags::NONE);
        let private = track_with(tape, TrackFlags::PRIVATE);

        assert!(is_same_privacy(Some(&public), Some(&ordinary), TrackFlags::NONE));
        assert!(is_same_privacy(Some(&private), Some(&ordinary), TrackFlags::PRIVATE));
        assert!(!is_same_privacy(Some(&public), Some(&ordinary), TrackFlags::PRIVATE));
        assert!(!is_same_privacy(Some(&private), Some(&ordinary), TrackFlags::NONE));
        assert!(!is_same_privacy(None, Some(&ordinary), TrackFlags::NONE));
    }

    // on a private tape a put reuses its key's track whether or not the upload marked it
    #[test]
    fn private_tape_reuse() {
        let tape = Address::new_unique();
        let private_tape = TapeInfo::new(TapeNumber(1), TapeFlags::PRIVATE, EpochNumber(100), TrackNumber(1));
        let private = track_with(tape, TrackFlags::PRIVATE);

        assert!(is_same_privacy(Some(&private), Some(&private_tape), TrackFlags::NONE));
        assert!(is_same_privacy(Some(&private), Some(&private_tape), TrackFlags::PRIVATE));
    }
}
