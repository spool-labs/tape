//! The count, the index and the plaintext size of an object's segments

use tape_digest::types::{DEFAULT_BLOCK_BYTES, MAX_BLOCK_BYTES};

/// A segment holds this many plaintext bytes unless the caller picks a size
pub const DEFAULT_SEGMENT_BYTES: SegmentSize =
    SegmentSize(DEFAULT_BLOCK_BYTES.0);

/// A reader buffers one whole segment, so no object may ask for a larger one
pub const MAX_SEGMENT_BYTES: SegmentSize = SegmentSize(MAX_BLOCK_BYTES.0);

/// The number of segments in an object, at least one
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SegmentCount(pub u64);

/// The position of one segment, counted from zero
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SegmentIndex(pub u64);

/// The plaintext bytes in every segment of an object but the last
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SegmentSize(pub u32);

impl SegmentSize {
    /// Report whether an object may use this size: nonzero and within the cap
    pub fn is_usable(self) -> bool {
        self.0 != 0 && self.0 <= MAX_SEGMENT_BYTES.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // a usable size is above zero and at most the cap
    #[test]
    fn usable() {
        assert!(!SegmentSize(0).is_usable());
        assert!(SegmentSize(1).is_usable());
        assert!(DEFAULT_SEGMENT_BYTES.is_usable());
        assert!(MAX_SEGMENT_BYTES.is_usable());
        assert!(!SegmentSize(MAX_SEGMENT_BYTES.0 + 1).is_usable());
        assert!(!SegmentSize(u32::MAX).is_usable());
    }

    // the default segment is 256 KiB and the largest is 4 MiB
    #[test]
    fn sizes() {
        assert_eq!(DEFAULT_SEGMENT_BYTES, SegmentSize(256 * 1024));
        assert_eq!(MAX_SEGMENT_BYTES, SegmentSize(4 * 1024 * 1024));
    }
}
