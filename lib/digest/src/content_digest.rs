//! The digest of a payload: its SHA-256 and a short check for each block

use core::fmt;
use std::io::{ErrorKind, Read};

use tape_crypto::hash::{Hash, Sha256};

use crate::errors::DigestError;
use crate::types::{BlockIndex, BlockSize, PayloadLength};

/// A digest keeps this many bytes of each block's SHA-256
pub const BLOCK_CHECK_BYTES: usize = 16;

// an empty payload still has one block, so every digest holds a check
const EMPTY_PAYLOAD_BLOCKS: u64 = 1;

const PROBE_BYTES: usize = 1;

/// The SHA-256 of a whole payload, with a short check value for each block
///
/// Only `hash_content` builds one, so the block size and the length inside
/// always belong to the payload that was hashed. It takes 16 bytes of memory
/// per block.
#[derive(Clone, Eq, PartialEq)]
pub struct ContentDigest {
    block_bytes: BlockSize,
    payload_length: PayloadLength,
    content_hash: Hash,
    block_checks: Vec<[u8; BLOCK_CHECK_BYTES]>,
}

impl ContentDigest {
    /// The payload was cut into blocks of this size
    pub fn block_bytes(&self) -> BlockSize {
        self.block_bytes
    }

    /// The length of the payload
    pub fn payload_length(&self) -> PayloadLength {
        self.payload_length
    }

    /// The SHA-256 of the whole payload
    ///
    /// The hash of a payload that must stay secret lets anyone confirm a
    /// guess at its content. A caller must never store or log it for such a
    /// payload.
    pub fn content_hash(&self) -> Hash {
        self.content_hash
    }

    /// Report whether these bytes are the block the hash pass saw there
    pub fn is_block_unchanged(&self, index: BlockIndex, block: &[u8]) -> bool {
        let Ok(position) = usize::try_from(index.0) else {
            return false;
        };
        let Some(expected) = self.block_checks.get(position) else {
            return false;
        };

        *expected == get_block_check(block)
    }

    /// Report whether a hash is the SHA-256 of the whole payload
    pub fn is_content_hash(&self, content_hash: &Hash) -> bool {
        self.content_hash == *content_hash
    }
}

impl fmt::Debug for ContentDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ContentDigest(redacted)")
    }
}

/// Hash a payload of `payload_length` bytes, cut into blocks
///
/// One block is in memory at a time. A reader with more or fewer bytes than
/// the stated length is refused with `LengthMismatch`.
pub fn hash_content(
    mut reader: impl Read,
    block_bytes: BlockSize,
    payload_length: PayloadLength,
) -> Result<ContentDigest, DigestError> {
    if !block_bytes.is_usable() {
        return Err(DigestError::BadBlockSize { block_bytes });
    }

    let block_size = u64::from(block_bytes.0);
    let filled = payload_length.0.div_ceil(block_size);
    let mut hasher = Sha256::new();
    let mut block_checks = Vec::new();
    let mut block = Vec::new();
    let mut remaining = payload_length.0;
    for _ in 0..filled.max(EMPTY_PAYLOAD_BLOCKS) {
        let wanted = remaining.min(block_size);
        block.clear();
        reader
            .by_ref()
            .take(wanted)
            .read_to_end(&mut block)
            .map_err(DigestError::from_io)?;
        if block.len() as u64 != wanted {
            return Err(DigestError::LengthMismatch);
        }

        hasher.update(&block);
        block_checks.push(get_block_check(&block));
        remaining -= wanted;
    }
    if !is_at_end(&mut reader)? {
        return Err(DigestError::LengthMismatch);
    }

    Ok(ContentDigest {
        block_bytes,
        payload_length,
        content_hash: Hash(hasher.finish()),
        block_checks,
    })
}

/// Take the first bytes of a block's SHA-256 as its check value
fn get_block_check(block: &[u8]) -> [u8; BLOCK_CHECK_BYTES] {
    let mut hasher = Sha256::new();
    hasher.update(block);
    let digest = hasher.finish();
    let mut check = [0u8; BLOCK_CHECK_BYTES];
    check.copy_from_slice(&digest[..BLOCK_CHECK_BYTES]);

    check
}

/// Report whether a reader has no byte left, by trying to read one
fn is_at_end(reader: &mut impl Read) -> Result<bool, DigestError> {
    let mut probe = [0u8; PROBE_BYTES];
    match reader.read_exact(&mut probe) {
        Ok(()) => Ok(false),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(true),
        Err(error) => Err(DigestError::from_io(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::io;

    use tape_crypto::hash::hash;

    use crate::types::MAX_BLOCK_BYTES;

    const BLOCK_BYTES: BlockSize = BlockSize(64);
    const BLOCK: usize = BLOCK_BYTES.0 as usize;
    const TAIL: usize = 22;
    const PAYLOAD_BYTES: usize = 2 * BLOCK + TAIL;

    fn payload() -> Vec<u8> {
        let mut out = Vec::with_capacity(PAYLOAD_BYTES);
        for at in 0..PAYLOAD_BYTES {
            out.push((at * 31 % 251) as u8);
        }

        out
    }

    fn digest_of(bytes: &[u8]) -> ContentDigest {
        let payload_length = PayloadLength(bytes.len() as u64);

        hash_content(bytes, BLOCK_BYTES, payload_length).expect("digest")
    }

    // a reader that fails on every read
    struct BrokenReader;

    impl Read for BrokenReader {
        fn read(&mut self, _buf: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::from(ErrorKind::PermissionDenied))
        }
    }

    // a digest holds the plain SHA-256 of the payload and what it was cut by
    #[test]
    fn whole_hash() {
        let bytes = payload();

        let digest = digest_of(&bytes);

        assert_eq!(digest.content_hash(), hash(&bytes));
        assert!(digest.is_content_hash(&hash(&bytes)));
        assert!(!digest.is_content_hash(&hash(&bytes[1..])));
        assert_eq!(digest.block_bytes(), BLOCK_BYTES);
        assert_eq!(digest.payload_length().0, PAYLOAD_BYTES as u64);
    }

    // a digest holds one 16-byte check value per block, the last included
    #[test]
    fn block_checks() {
        let bytes = payload();
        let first = hash(&bytes[..BLOCK]);
        let tail = hash(&bytes[2 * BLOCK..]);

        let digest = digest_of(&bytes);

        assert_eq!(BLOCK_CHECK_BYTES, 16);
        assert_eq!(digest.block_checks.len(), 3);
        assert_eq!(digest.block_checks[0], first.0[..BLOCK_CHECK_BYTES]);
        assert_eq!(digest.block_checks[2], tail.0[..BLOCK_CHECK_BYTES]);
    }

    // each block matches at its own index and nowhere else
    #[test]
    fn unchanged_blocks() {
        let bytes = payload();
        let digest = digest_of(&bytes);
        let first = &bytes[..BLOCK];
        let second = &bytes[BLOCK..2 * BLOCK];
        let tail = &bytes[2 * BLOCK..];

        assert!(digest.is_block_unchanged(BlockIndex(0), first));
        assert!(digest.is_block_unchanged(BlockIndex(1), second));
        assert!(digest.is_block_unchanged(BlockIndex(2), tail));
        assert!(!digest.is_block_unchanged(BlockIndex(1), first));
        assert!(!digest.is_block_unchanged(BlockIndex(3), tail));
        assert!(!digest.is_block_unchanged(BlockIndex(u64::MAX), tail));
    }

    // one changed bit, a cut byte or an added byte fails a block's check
    #[test]
    fn changed_block() {
        let bytes = payload();
        let digest = digest_of(&bytes);
        let index = BlockIndex(0);
        let mut flipped = bytes[..BLOCK].to_vec();
        flipped[BLOCK - 1] ^= 0x01;

        assert!(!digest.is_block_unchanged(index, &flipped));
        assert!(!digest.is_block_unchanged(index, &bytes[..BLOCK - 1]));
        assert!(!digest.is_block_unchanged(index, &bytes[..BLOCK + 1]));
    }

    // an empty payload has one empty block and the hash of no bytes
    #[test]
    fn empty_payload() {
        let digest = digest_of(b"");

        assert!(digest.is_content_hash(&hash(b"")));
        assert_eq!(digest.block_checks.len(), 1);
        assert!(digest.is_block_unchanged(BlockIndex(0), b""));
    }

    // the same payload gives the same digest, and another cut gives another
    #[test]
    fn repeatable() {
        let bytes = payload();
        let payload_length = PayloadLength(PAYLOAD_BYTES as u64);
        let other_size = BlockSize(BLOCK_BYTES.0 + 1);

        let recut = hash_content(&bytes[..], other_size, payload_length);

        assert_eq!(digest_of(&bytes), digest_of(&bytes));
        assert_ne!(recut, Ok(digest_of(&bytes)));
        assert!(recut.is_ok());
    }

    // a reader with more or fewer bytes than the stated length is refused
    #[test]
    fn reader_length() {
        let bytes = payload();
        let shorter = PayloadLength(PAYLOAD_BYTES as u64 - 1);
        let longer = PayloadLength(PAYLOAD_BYTES as u64 + 1);

        let extra = hash_content(&bytes[..], BLOCK_BYTES, shorter);
        let missing = hash_content(&bytes[..], BLOCK_BYTES, longer);

        assert_eq!(extra, Err(DigestError::LengthMismatch));
        assert_eq!(missing, Err(DigestError::LengthMismatch));
    }

    // a read that fails gives the kind of its io error
    #[test]
    fn failed_read() {
        let payload_length = PayloadLength(PAYLOAD_BYTES as u64);

        let failed = hash_content(BrokenReader, BLOCK_BYTES, payload_length);
        let at_end = hash_content(BrokenReader, BLOCK_BYTES, PayloadLength(0));

        assert_eq!(failed, Err(DigestError::Io(ErrorKind::PermissionDenied)));
        assert_eq!(at_end, Err(DigestError::Io(ErrorKind::PermissionDenied)));
    }

    // a zero or oversized block size is refused before any byte is read
    #[test]
    fn bad_block_size() {
        let bytes = payload();
        let payload_length = PayloadLength(PAYLOAD_BYTES as u64);
        let zero = BlockSize(0);
        let large = BlockSize(MAX_BLOCK_BYTES.0 + 1);

        let zero_size = hash_content(&bytes[..], zero, payload_length);
        let large_size = hash_content(&bytes[..], large, payload_length);

        let bad_zero = DigestError::BadBlockSize { block_bytes: zero };
        let bad_large = DigestError::BadBlockSize { block_bytes: large };
        assert_eq!(zero_size, Err(bad_zero));
        assert_eq!(large_size, Err(bad_large));
    }

    // the debug form shows no hash or check byte
    #[test]
    fn redacted_debug() {
        let digest = digest_of(&payload());

        assert_eq!(format!("{digest:?}"), "ContentDigest(redacted)");
    }
}
