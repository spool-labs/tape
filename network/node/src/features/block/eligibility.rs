use std::collections::HashMap;

use tape_core::encoding::ErasureCode;
use tape_core::spooler::GroupIndex;
use tape_core::track::types::CompressedTrack;
use tape_core::types::EpochNumber;
use tape_crypto::Address;
use tape_protocol::ProtocolState;
use tape_store::error::TapeStoreError;
use tape_store::ops::{track_has_left, ObjectInfoOps, TapeOps};
use tape_store::types::ObjectInfo;
use tape_store::TapeStore;
use tape_store_api::Store;

/// Earliest registration epoch that can still certify in this epoch (never epoch 0).
pub(crate) fn min_certifiable_epoch(epoch: EpochNumber) -> EpochNumber {
    EpochNumber(epoch.0.saturating_sub(1).max(1))
}

/// Whether a track from the given registration epoch can certify in this epoch.
pub(crate) fn is_certifiable_epoch(registered: EpochNumber, epoch: EpochNumber) -> bool {
    !epoch.is_zero() && registered >= min_certifiable_epoch(epoch) && registered <= epoch
}

/// Whether a stored track is an uncertified coded upload on a live, non-expired
/// tape within the certifiable epoch window.
pub(crate) fn is_stored_track_certifiable<Db: Store>(
    store: &TapeStore<Db>,
    track_addr: Address,
    track: &CompressedTrack,
    epoch: EpochNumber,
) -> Result<bool, TapeStoreError> {
    if !track.is_coded() || !track.is_registered() {
        return Ok(false);
    }
    let tape = store.get_tape(track.tape)?;
    if track_has_left(tape.as_ref(), track) || tape.is_none_or(|info| info.end_epoch <= epoch) {
        return Ok(false);
    }
    Ok(matches!(
        store.get_object_info(track_addr)?,
        Some(ObjectInfo::Valid {
            registered_epoch,
            certified_epoch: None,
            ..
        }) if is_certifiable_epoch(registered_epoch, epoch)
    ))
}

/// Spool positions owned by this node in each live group of the current epoch.
pub(crate) fn owned_group_positions(
    state: &ProtocolState,
    me: Address,
    profile: ErasureCode,
) -> HashMap<GroupIndex, Vec<usize>> {
    let width = usize::from(profile.n());
    let mut owned = HashMap::new();
    for group in state.current.groups() {
        let positions: Vec<usize> = group
            .spools
            .iter()
            .take(width)
            .enumerate()
            .filter_map(|(pos, spool)| (spool.node == me).then_some(pos))
            .collect();
        if !positions.is_empty() {
            owned.insert(group.id, positions);
        }
    }
    owned
}
