use tape_core::block::{BlockTrackEntry, RECEIPTS_ROOT_DOMAIN};
use tape_crypto::hash::Sha256;
use tape_crypto::{Address, Hash};

/// Compute the canonical 32-byte `receipts_root` commitment over the exact deterministic
/// receipts named by each track's `signer_mask`.
///
/// Returns `Some(Hash::default())` when `tracks` is empty.
/// Returns `None` if `sig_lookup` is missing any required `(track, spool_index)` signature.
pub fn compute_receipts_root<B, F>(tracks: &[BlockTrackEntry], sig_lookup: F) -> Option<Hash>
where
    B: AsRef<[u8]>,
    F: Fn(&Address, u8) -> Option<B>,
{
    if tracks.is_empty() {
        return Some(Hash::default());
    }

    let mut hasher = Sha256::new();
    hasher.update(RECEIPTS_ROOT_DOMAIN);

    for entry in tracks {
        hasher.update(entry.track.as_ref());
        hasher.update(entry.signer_mask.as_bytes());

        for spool in entry.signer_mask.iter_spools() {
            let sig = sig_lookup(&entry.track, spool)?;
            hasher.update(sig.as_ref());
        }
    }

    Some(Hash::from(hasher.finish()))
}
