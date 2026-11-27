//! The count, the index and the plaintext size of a file's segments

/// A segment holds this many plaintext bytes unless the caller picks a size
pub const DEFAULT_SEGMENT_BYTES: SegmentSize = SegmentSize(256 * 1024);

/// A reader buffers one whole segment, so no file may ask for a larger one
pub const MAX_SEGMENT_BYTES: SegmentSize = SegmentSize(4 * 1024 * 1024);

/// The number of segments in a file, at least one
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SegmentCount(pub u64);

/// The position of one segment, counted from zero
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SegmentIndex(pub u64);

/// The plaintext bytes in every segment of a file but the last
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SegmentSize(pub u32);

impl SegmentSize {
    /// Report whether a file may use this size: above zero and within the cap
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
}
