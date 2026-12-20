use bytemuck::{Pod, Zeroable};
use serde::{Deserialize, Serialize};
#[cfg(feature = "wincode")]
use wincode_derive::{SchemaRead, SchemaWrite};

use tape_crypto::address::Address;
use tape_crypto::hash::{hashv, Hash};

use crate::erasure::MAX_GROUP_SIZE;
use crate::spooler::GroupIndex;
use crate::types::{EpochNumber, SpoolMask};

/// Default leader turn window in Solana slots (~4s at 400ms slots).
pub const DEFAULT_LEADER_WINDOW_SLOTS: u64 = 10;

/// Localnet leader turn window in Solana slots.
pub const LOCALNET_LEADER_WINDOW_SLOTS: u64 = 4;

/// Simnet leader turn window in Solana slots.
pub const SIMNET_LEADER_WINDOW_SLOTS: u64 = 2;

/// Maximum governable leader turn window in Solana slots (~60s at 400ms slots).
pub const MAX_LEADER_WINDOW_SLOTS: u64 = 150;

/// Default finality depth in distinct leaders used for close-out sizing.
pub const DEFAULT_FINALITY_LEADERS: u64 = 7;

/// Default number of leader turns in a close-out grace window.
pub const DEFAULT_CLOSE_GRACE_TURNS: u64 = 14;

/// Default close-out grace slots scaled to `leader_window_slots`.
#[inline]
pub const fn default_close_grace_slots(leader_window_slots: u64) -> u64 {
    leader_window_slots.saturating_mul(DEFAULT_CLOSE_GRACE_TURNS)
}

/// Minimum safe close-out grace slots for `leader_window_slots`.
#[inline]
pub const fn min_close_grace_slots(leader_window_slots: u64) -> u64 {
    leader_window_slots.saturating_mul(DEFAULT_FINALITY_LEADERS)
}

/// Default grace period in slots after epoch advance for previous-epoch close-out.
pub const DEFAULT_CLOSE_GRACE_SLOTS: u64 =
    default_close_grace_slots(DEFAULT_LEADER_WINDOW_SLOTS);

/// Localnet grace period in slots after epoch advance for previous-epoch close-out.
pub const LOCALNET_CLOSE_GRACE_SLOTS: u64 =
    default_close_grace_slots(LOCALNET_LEADER_WINDOW_SLOTS);

/// Simnet grace period in slots after epoch advance for previous-epoch close-out.
pub const SIMNET_CLOSE_GRACE_SLOTS: u64 =
    default_close_grace_slots(SIMNET_LEADER_WINDOW_SLOTS);

/// Maximum number of parent block hashes in one block proposal (1 normal, up to 7 worst-case merge).
pub const MAX_BLOCK_PARENTS: usize = 8;

/// Maximum number of certified track entries in one block proposal.
/// Sized so a full block fits inside a 4,096 B Solana v1 transaction even after reserving
/// headroom for L1 transaction signatures and accounts.
pub const MAX_TRACKS_PER_BLOCK: usize = 36;

/// Domain tag for deterministic per-cycle leader schedule permutation.
pub const LEADER_SCHEDULE_DOMAIN: &[u8] = b"tape/block-leader/v1";

/// Domain tag for deterministic block identifiers.
pub const BLOCK_ID_DOMAIN: &[u8] = b"tape/block-id/v1";

/// Domain tag for off-chain track receipts signed by each spool's vote authority.
pub const RECEIPT_DOMAIN: &[u8] = b"tape/receipt/v1";

/// Domain tag for block-level receipt commitments (`receipts_root`).
pub const RECEIPTS_ROOT_DOMAIN: &[u8] = b"tape/receipts-root/v1";

/// A track proposed for certification inside a block, paired with the set of
/// spools in the group that signed receipts for it.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Pod, Zeroable, Serialize, Deserialize)]
#[cfg_attr(feature = "wincode", derive(SchemaRead, SchemaWrite))]
pub struct BlockTrackEntry {
    pub track: Address,
    pub signer_mask: SpoolMask,
}

impl BlockTrackEntry {
    pub const SIZE: usize = 32 + SpoolMask::SIZE;

    #[inline]
    pub const fn new(track: Address, signer_mask: SpoolMask) -> Self {
        Self { track, signer_mask }
    }
}

/// Deterministic scheduled leader spool index (`0..width`) for `(epoch_nonce, group, turn)`.
///
/// Permutes `0..width` once per `width`-turn cycle using Fisher-Yates seeded by SHA-256
/// over `(LEADER_SCHEDULE_DOMAIN, epoch_nonce, group, cycle)`, guaranteeing every spool
/// gets exactly one turn per cycle in an unpredictable order.
pub fn scheduled_leader(epoch_nonce: &Hash, group: GroupIndex, turn: u64, width: u8) -> u8 {
    let w = usize::from(width.clamp(1, MAX_GROUP_SIZE as u8));
    let cycle = turn / (w as u64);
    let pos = (turn % (w as u64)) as usize;

    let mut order = [0u8; MAX_GROUP_SIZE];
    let mut i = 0;
    while i < w {
        order[i] = i as u8;
        i += 1;
    }

    if w <= 1 {
        return order[0];
    }

    let seed = hashv(&[
        LEADER_SCHEDULE_DOMAIN,
        epoch_nonce.as_ref(),
        &group.pack(),
        &cycle.to_le_bytes(),
    ]);
    let bytes = seed.as_ref();

    // Fisher-Yates shuffle over 0..w using 1 byte per step (w <= 20 <= 32).
    let mut idx = w - 1;
    let mut byte_idx = 0;
    while idx > 0 {
        let j = (bytes[byte_idx] as usize) % (idx + 1);
        order.swap(idx, j);
        idx -= 1;
        byte_idx += 1;
    }

    order[pos]
}

/// Compute the canonical message hash signed by a storage node's vote authority for an off-chain track receipt.
pub fn receipt_message(epoch: EpochNumber, group: GroupIndex, track: &Address) -> Hash {
    hashv(&[
        RECEIPT_DOMAIN,
        &epoch.pack(),
        &group.pack(),
        track.as_ref(),
    ])
}

/// Compute the deterministic identifier for a block proposal.
///
/// Safe on both SBF (fixed stack slices, single `hashv` syscall) and off-chain.
#[allow(clippy::too_many_arguments)]
pub fn compute_block_id(
    epoch: EpochNumber,
    group: GroupIndex,
    turn: u64,
    leader_spool: u8,
    leader_node: &Address,
    receipts_root: &Hash,
    parents: &[Hash],
    tracks: &[BlockTrackEntry],
) -> Hash {
    let parent_bytes = bytemuck::cast_slice::<Hash, u8>(parents);
    let track_bytes = bytemuck::cast_slice::<BlockTrackEntry, u8>(tracks);
    let parent_len = (parents.len() as u16).to_le_bytes();
    let track_len = (tracks.len() as u16).to_le_bytes();
    let spool_byte = [leader_spool];

    hashv(&[
        BLOCK_ID_DOMAIN,
        &epoch.pack(),
        &group.pack(),
        &turn.to_le_bytes(),
        &spool_byte,
        leader_node.as_ref(),
        receipts_root.as_ref(),
        &parent_len,
        parent_bytes,
        &track_len,
        track_bytes,
    ])
}

#[cfg(test)]
mod tests {
    use core::mem::{align_of, size_of};

    use super::*;

    #[test]
    fn block_constants_invariants() {
        assert!(DEFAULT_LEADER_WINDOW_SLOTS >= 1 && DEFAULT_LEADER_WINDOW_SLOTS <= MAX_LEADER_WINDOW_SLOTS);
        assert!(SIMNET_LEADER_WINDOW_SLOTS <= LOCALNET_LEADER_WINDOW_SLOTS);
        assert!(LOCALNET_LEADER_WINDOW_SLOTS <= DEFAULT_LEADER_WINDOW_SLOTS);
        assert_eq!(DEFAULT_CLOSE_GRACE_SLOTS, 140);
        assert_eq!(LOCALNET_CLOSE_GRACE_SLOTS, 56);
        assert_eq!(SIMNET_CLOSE_GRACE_SLOTS, 28);
        assert_eq!(default_close_grace_slots(10), 140);
        assert_eq!(default_close_grace_slots(50), 700);
        assert_eq!(min_close_grace_slots(10), 70);
        assert_eq!(min_close_grace_slots(50), 350);
        assert!(DEFAULT_CLOSE_GRACE_SLOTS >= min_close_grace_slots(DEFAULT_LEADER_WINDOW_SLOTS));
        assert!(LOCALNET_CLOSE_GRACE_SLOTS >= min_close_grace_slots(LOCALNET_LEADER_WINDOW_SLOTS));
        assert!(SIMNET_CLOSE_GRACE_SLOTS >= min_close_grace_slots(SIMNET_LEADER_WINDOW_SLOTS));
        assert_eq!(size_of::<BlockTrackEntry>(), BlockTrackEntry::SIZE);
        assert_eq!(align_of::<BlockTrackEntry>(), 1);
    }

    // Scheduled leader covers every spool once per cycle.
    #[test]
    fn leader_schedule_coverage() {
        let nonce = Hash::from([0xAB; 32]);
        for width in [4u8, 10u8, 20u8] {
            for cycle in 0..3u64 {
                let mut seen = [false; MAX_GROUP_SIZE];
                for offset in 0..u64::from(width) {
                    let turn = cycle * u64::from(width) + offset;
                    let leader = scheduled_leader(&nonce, GroupIndex(0), turn, width);
                    assert!(leader < width);
                    assert!(!seen[leader as usize], "duplicate leader in cycle {cycle}");
                    seen[leader as usize] = true;
                }
                assert!(seen[..width as usize].iter().all(|&s| s));
            }
        }
    }

    // Block ID is deterministic and changes when any field changes.
    #[test]
    fn block_id_determinism() {
        let node = Address::new([1u8; 32]);
        let receipts = Hash::from([2u8; 32]);
        let p = [Hash::from([3u8; 32])];
        let t = [BlockTrackEntry::new(Address::new([4u8; 32]), SpoolMask::first_n(14))];

        let id1 = compute_block_id(EpochNumber(1), GroupIndex(0), 5, 2, &node, &receipts, &p, &t);
        let id2 = compute_block_id(EpochNumber(1), GroupIndex(0), 5, 2, &node, &receipts, &p, &t);
        let id3 = compute_block_id(EpochNumber(1), GroupIndex(0), 6, 2, &node, &receipts, &p, &t);
        assert_eq!(id1, id2);
        assert_ne!(id1, id3);
    }
}
