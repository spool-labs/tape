//! The size and the index of a payload's blocks, and the length of a payload

/// A block holds this many bytes unless the caller picks a size
pub const DEFAULT_BLOCK_BYTES: BlockSize = BlockSize(256 * 1024);

/// A hash pass buffers one whole block, so no caller may ask for a larger one
pub const MAX_BLOCK_BYTES: BlockSize = BlockSize(4 * 1024 * 1024);

/// The bytes in every block of a payload but the last
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BlockSize(pub u32);

impl BlockSize {
    /// Report whether a block may be this size: above zero and within the cap
    pub fn is_usable(self) -> bool {
        self.0 != 0 && self.0 <= MAX_BLOCK_BYTES.0
    }
}

/// The bytes in a whole payload
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PayloadLength(pub u64);

/// The position of one block, counted from zero
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BlockIndex(pub u64);

#[cfg(test)]
mod tests {
    use super::*;

    // a usable size is above zero and at most the cap
    #[test]
    fn usable() {
        assert!(!BlockSize(0).is_usable());
        assert!(BlockSize(1).is_usable());
        assert!(DEFAULT_BLOCK_BYTES.is_usable());
        assert!(MAX_BLOCK_BYTES.is_usable());
        assert!(!BlockSize(MAX_BLOCK_BYTES.0 + 1).is_usable());
        assert!(!BlockSize(u32::MAX).is_usable());
    }
}
