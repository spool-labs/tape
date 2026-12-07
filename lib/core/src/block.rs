/// Default target number of coded tracks per group in a certification block.
pub const DEFAULT_BLOCK_SIZE: u64 = 100;

/// Maximum target number of coded tracks per group in a certification block.
pub const MAX_BLOCK_SIZE: u64 = 2_048;

/// Maximum number of coded tracks for a single group in one certification block.
pub const MAX_GROUP_BLOCK_TRACKS: usize = 4_096;

/// Maximum bitmap size in bytes (`MAX_GROUP_BLOCK_TRACKS / 8`).
pub const MAX_BLOCK_BITMAP_BYTES: usize = 512;

/// Default upload window in slots before a block freezes.
pub const DEFAULT_UPLOAD_WINDOW: u64 = 600;

/// Maximum upload window in slots before a block freezes.
pub const MAX_UPLOAD_WINDOW: u64 = 3_600;

/// Default grace period (in slots after `AdvanceEpoch`) for previous-epoch block close-out.
pub const DEFAULT_CLOSE_GRACE_SLOTS: u64 = 30;

/// Localnet grace period (in slots after `AdvanceEpoch`) for previous-epoch block close-out.
pub const LOCALNET_CLOSE_GRACE_SLOTS: u64 = 10;

/// Simnet grace period (in slots after `AdvanceEpoch`) for previous-epoch block close-out.
pub const SIMNET_CLOSE_GRACE_SLOTS: u64 = 4;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_constants_invariants() {
        assert!(DEFAULT_BLOCK_SIZE >= 1 && DEFAULT_BLOCK_SIZE <= MAX_BLOCK_SIZE);
        assert_eq!(MAX_GROUP_BLOCK_TRACKS, MAX_BLOCK_BITMAP_BYTES * 8);
        assert!(MAX_BLOCK_SIZE as usize <= MAX_GROUP_BLOCK_TRACKS);
        assert!(DEFAULT_UPLOAD_WINDOW >= 1 && DEFAULT_UPLOAD_WINDOW <= MAX_UPLOAD_WINDOW);
        assert!(SIMNET_CLOSE_GRACE_SLOTS <= LOCALNET_CLOSE_GRACE_SLOTS);
        assert!(LOCALNET_CLOSE_GRACE_SLOTS <= DEFAULT_CLOSE_GRACE_SLOTS);
    }
}
