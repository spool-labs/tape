//! The size a private file takes on a tape, and the plain size behind a stored one

use tape_core::types::StorageUnits;
use tape_privacy::file::header::{get_max_plaintext_length, get_stored_length};
use tape_privacy::file::types::{PlaintextLength, StoredLength};
use tape_privacy::segment::types::DEFAULT_SEGMENT_BYTES;

use crate::privacy::errors::PrivacyError;

/// Get the size a private file of this plain size takes on a tape
pub fn get_stored_size(size: StorageUnits) -> Result<StorageUnits, PrivacyError> {
    let length = PlaintextLength(size.to_bytes());
    let stored = get_stored_length(length, DEFAULT_SEGMENT_BYTES)?;

    Ok(StorageUnits::from_bytes(stored.0))
}

/// Get the plain size of a private file from the size a tape stores
///
/// Both sizes assume the segment size the SDK seals with. A stored size too
/// small to hold a sealed file is refused.
pub fn get_plain_size(stored: StorageUnits) -> Result<StorageUnits, PrivacyError> {
    let length = StoredLength(stored.to_bytes());
    let plain = get_max_plaintext_length(length, DEFAULT_SEGMENT_BYTES)?;

    Ok(StorageUnits::from_bytes(plain.0))
}

#[cfg(test)]
mod tests {
    use tape_privacy::file::errors::FileError;
    use tape_privacy::file::header::HEADER_BYTES;
    use tape_privacy::file::TAG_BYTES;

    use super::*;

    /// A sealed file adds this many bytes to a payload of one segment
    const ONE_SEGMENT_OVERHEAD: u64 = (HEADER_BYTES + TAG_BYTES) as u64;

    // a private file adds the header and a tag per segment to its plain size
    #[test]
    fn stored_size() {
        let size = StorageUnits::from_bytes(1_000);
        let two_segments = StorageUnits::from_bytes(u64::from(DEFAULT_SEGMENT_BYTES.0) + 1);

        let short = get_stored_size(size).expect("one segment");
        let longer = get_stored_size(two_segments).expect("two segments");

        assert_eq!(short.to_bytes(), 1_000 + ONE_SEGMENT_OVERHEAD);
        assert_eq!(
            longer.to_bytes(),
            two_segments.to_bytes() + ONE_SEGMENT_OVERHEAD + TAG_BYTES as u64
        );
    }

    // the plain size comes back from the stored size, for an empty file and across a segment edge
    #[test]
    fn plain_size() {
        let edge = u64::from(DEFAULT_SEGMENT_BYTES.0);
        for bytes in [0, 1, 1_000, edge - 1, edge, edge + 1, 3 * edge + 7] {
            let size = StorageUnits::from_bytes(bytes);
            let stored = get_stored_size(size).expect("stored size");

            assert_eq!(get_plain_size(stored).expect("plain size"), size);
        }
    }

    // a stored size below the smallest sealed file is refused
    #[test]
    fn short_file() {
        let short = StorageUnits::from_bytes(ONE_SEGMENT_OVERHEAD - 1);

        let refused = get_plain_size(short);

        assert!(matches!(
            refused,
            Err(PrivacyError::File(FileError::BudgetTooSmall { .. }))
        ));
        assert!(get_plain_size(StorageUnits::from_bytes(0)).is_err());
    }
}
