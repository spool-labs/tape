//! Uncertified registered coded tracks ordered by registration epoch.

use tape_store_api::Column;

use crate::types::UncertifiedTrackKey;

/// Secondary index of uncertified registered coded tracks.
///
/// Key: `UncertifiedTrackKey` (40 bytes: `[registered_epoch BE 8B][track 32B]`)
/// Value: `()`
pub struct TrackUncertifiedCol;

impl Column for TrackUncertifiedCol {
    const CF_NAME: &'static str = "track_uncertified";
    type Key = UncertifiedTrackKey;
    type Value = ();
}
