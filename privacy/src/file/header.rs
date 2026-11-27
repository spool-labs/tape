//! The fixed header at the front of an encrypted file

use core::mem::size_of;
use core::ops::Range;

use tape_crypto::hash::{Hash, HASH_BYTES};

use crate::file::errors::FileError;
use crate::file::metadata::SEALED_METADATA_BYTES;
use crate::file::salt::{Salt, SALT_BYTES};
use crate::file::types::{PlaintextLength, StoredLength, StoredOffset};
use crate::file::TAG_BYTES;
use crate::segment::types::{SegmentCount, SegmentIndex, SegmentSize};

/// An encrypted file starts with these bytes
pub const MARKER: &[u8; MARKER_BYTES] = b"TDENC1\0\0";

/// This crate writes and reads one layout
pub const VERSION: u8 = 1;

/// This crate supports one cipher, AES-256-GCM-SIV
pub const CIPHER_AES_256_GCM_SIV: u8 = 1;

/// The fixed header is this many bytes and sits in the open
pub const FIXED_HEADER_BYTES: usize = SALT_AT + SALT_BYTES;

/// The first segment starts this many bytes into the file
pub const HEADER_BYTES: usize = FIXED_HEADER_BYTES + SEALED_METADATA_BYTES;

const MARKER_BYTES: usize = 8;
const VERSION_BYTES: usize = size_of::<u8>();
const CIPHER_BYTES: usize = size_of::<u8>();
const RESERVED_BYTES: usize = 2;
const SEGMENT_SIZE_BYTES: usize = size_of::<u32>();
const PLAINTEXT_LENGTH_BYTES: usize = size_of::<u64>();

const VERSION_AT: usize = MARKER_BYTES;
const CIPHER_AT: usize = VERSION_AT + VERSION_BYTES;
const RESERVED_AT: usize = CIPHER_AT + CIPHER_BYTES;
const SEGMENT_SIZE_AT: usize = RESERVED_AT + RESERVED_BYTES;
const PLAINTEXT_LENGTH_AT: usize = SEGMENT_SIZE_AT + SEGMENT_SIZE_BYTES;
const KEY_HASH_AT: usize = PLAINTEXT_LENGTH_AT + PLAINTEXT_LENGTH_BYTES;
const SALT_AT: usize = KEY_HASH_AT + HASH_BYTES;

const RESERVED: [u8; RESERVED_BYTES] = [0; RESERVED_BYTES];
const HEADER_LENGTH: u64 = HEADER_BYTES as u64;
const TAG_LENGTH: u64 = TAG_BYTES as u64;

// an empty payload still seals one segment, so every file has a tag to check
const EMPTY_PAYLOAD_SEGMENTS: SegmentCount = SegmentCount(1);

/// The fixed header. Every sealed piece of the file authenticates it
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FileHeader {
    pub segment_bytes: SegmentSize,
    pub plaintext_length: PlaintextLength,
    pub key_hash: Hash,
    pub salt: Salt,
}

impl FileHeader {
    /// Build the header of a payload about to be sealed
    pub fn new(
        segment_bytes: SegmentSize,
        plaintext_length: PlaintextLength,
        key_hash: Hash,
        salt: Salt,
    ) -> Self {
        Self {
            segment_bytes,
            plaintext_length,
            key_hash,
            salt,
        }
    }

    /// The number of segments, at least one even for an empty payload
    pub fn segment_count(&self) -> SegmentCount {
        count_segments(self.plaintext_length, self.segment_bytes)
    }

    /// The plaintext length of one segment, shorter for the last one
    pub fn plaintext_length_at(&self, index: SegmentIndex) -> PlaintextLength {
        let segment_size = u64::from(self.segment_bytes.0);
        let start = index.0.saturating_mul(segment_size);
        let remaining = self.plaintext_length.0.saturating_sub(start);

        PlaintextLength(remaining.min(segment_size))
    }

    /// The byte range of one stored segment in the file, tag included
    pub fn stored_range(
        &self,
        index: SegmentIndex,
    ) -> Result<Range<StoredOffset>, FileError> {
        if index.0 >= self.segment_count().0 {
            return Err(FileError::SegmentOutOfBounds { index });
        }

        let stored_segment = u64::from(self.segment_bytes.0) + TAG_LENGTH;
        let offset = index
            .0
            .checked_mul(stored_segment)
            .ok_or(FileError::PayloadTooLarge)?;
        let start = offset
            .checked_add(HEADER_LENGTH)
            .ok_or(FileError::PayloadTooLarge)?;
        let stored = self.plaintext_length_at(index).0 + TAG_LENGTH;
        let end = start
            .checked_add(stored)
            .ok_or(FileError::PayloadTooLarge)?;

        Ok(StoredOffset(start)..StoredOffset(end))
    }

    /// The stored length of the whole file
    pub fn stored_length(&self) -> Result<StoredLength, FileError> {
        get_stored_length(self.plaintext_length, self.segment_bytes)
    }

    /// Write the fixed header in its stored form
    pub fn pack(&self) -> [u8; FIXED_HEADER_BYTES] {
        let segment_bytes = self.segment_bytes.0.to_le_bytes();
        let plaintext_length = self.plaintext_length.0.to_le_bytes();
        let mut out = [0u8; FIXED_HEADER_BYTES];

        out[..VERSION_AT].copy_from_slice(MARKER);
        out[VERSION_AT] = VERSION;
        out[CIPHER_AT] = CIPHER_AES_256_GCM_SIV;
        out[RESERVED_AT..SEGMENT_SIZE_AT].copy_from_slice(&RESERVED);
        out[SEGMENT_SIZE_AT..PLAINTEXT_LENGTH_AT]
            .copy_from_slice(&segment_bytes);
        out[PLAINTEXT_LENGTH_AT..KEY_HASH_AT]
            .copy_from_slice(&plaintext_length);
        out[KEY_HASH_AT..SALT_AT].copy_from_slice(&self.key_hash.0);
        out[SALT_AT..].copy_from_slice(&self.salt.0);

        out
    }

    /// Read a fixed header and refuse any this crate can't open
    pub fn unpack(bytes: &[u8]) -> Result<Self, FileError> {
        let bytes = bytes
            .first_chunk::<FIXED_HEADER_BYTES>()
            .ok_or(FileError::ShortHeader)?;

        if &bytes[..VERSION_AT] != MARKER {
            return Err(FileError::BadMarker);
        }

        let version = bytes[VERSION_AT];
        if version != VERSION {
            return Err(FileError::BadVersion { version });
        }

        let cipher = bytes[CIPHER_AT];
        if cipher != CIPHER_AES_256_GCM_SIV {
            return Err(FileError::BadCipher { cipher });
        }

        // every tag covers the packed header, and pack writes zeros here
        if bytes[RESERVED_AT..SEGMENT_SIZE_AT] != RESERVED {
            return Err(FileError::BadReserved);
        }

        let mut segment_bytes = [0u8; SEGMENT_SIZE_BYTES];
        let stored = &bytes[SEGMENT_SIZE_AT..PLAINTEXT_LENGTH_AT];
        segment_bytes.copy_from_slice(stored);
        let segment_bytes = SegmentSize(u32::from_le_bytes(segment_bytes));
        if !segment_bytes.is_usable() {
            return Err(FileError::BadSegmentSize { segment_bytes });
        }

        let mut plaintext_length = [0u8; PLAINTEXT_LENGTH_BYTES];
        let stored = &bytes[PLAINTEXT_LENGTH_AT..KEY_HASH_AT];
        plaintext_length.copy_from_slice(stored);
        let plaintext_length = u64::from_le_bytes(plaintext_length);

        let mut key_hash = [0u8; HASH_BYTES];
        key_hash.copy_from_slice(&bytes[KEY_HASH_AT..SALT_AT]);

        let mut salt = [0u8; SALT_BYTES];
        salt.copy_from_slice(&bytes[SALT_AT..]);

        Ok(Self {
            segment_bytes,
            plaintext_length: PlaintextLength(plaintext_length),
            key_hash: Hash(key_hash),
            salt: Salt(salt),
        })
    }
}

/// Report whether bytes are laid out as an encrypted file of this length
///
/// The fixed header at the front must parse, and the stored length it
/// implies must equal `stored_length`, which is the length the storage layer
/// holds. No key is involved, so this says nothing about who sealed the
/// bytes or whether they open.
pub fn is_well_formed(header: &[u8], stored_length: StoredLength) -> bool {
    let Ok(header) = FileHeader::unpack(header) else {
        return false;
    };

    header.stored_length() == Ok(stored_length)
}

/// Get the stored length of a file that holds this much plaintext
pub fn get_stored_length(
    plaintext_length: PlaintextLength,
    segment_bytes: SegmentSize,
) -> Result<StoredLength, FileError> {
    if !segment_bytes.is_usable() {
        return Err(FileError::BadSegmentSize { segment_bytes });
    }

    let tags = count_segments(plaintext_length, segment_bytes)
        .0
        .checked_mul(TAG_LENGTH)
        .ok_or(FileError::PayloadTooLarge)?;
    let body = plaintext_length
        .0
        .checked_add(tags)
        .ok_or(FileError::PayloadTooLarge)?;
    let stored = body
        .checked_add(HEADER_LENGTH)
        .ok_or(FileError::PayloadTooLarge)?;

    Ok(StoredLength(stored))
}

/// Get the largest plaintext length that fits a stored-byte budget
///
/// For the stored length of a real file this is its exact plaintext length.
pub fn get_max_plaintext_length(
    stored_budget: StoredLength,
    segment_bytes: SegmentSize,
) -> Result<PlaintextLength, FileError> {
    if !segment_bytes.is_usable() {
        return Err(FileError::BadSegmentSize { segment_bytes });
    }

    // an empty payload still seals one segment, so the body holds one tag
    let body = stored_budget.0.saturating_sub(HEADER_LENGTH);
    if stored_budget.0 < HEADER_LENGTH || body < TAG_LENGTH {
        return Err(FileError::BudgetTooSmall { stored_budget });
    }

    // the answer fills either the last segment that starts or the one before
    let segment_size = u64::from(segment_bytes.0);
    let most = body.div_ceil(segment_size + TAG_LENGTH);
    let mut best = 0;
    for segments in [most - 1, most] {
        let tags = segments.saturating_mul(TAG_LENGTH);
        if segments == 0 || tags > body {
            continue;
        }

        let filled = segments.saturating_mul(segment_size);
        best = best.max(filled.min(body - tags));
    }

    Ok(PlaintextLength(best))
}

/// Count the segments of a payload, at least one even for an empty payload
pub fn count_segments(
    plaintext_length: PlaintextLength,
    segment_bytes: SegmentSize,
) -> SegmentCount {
    if segment_bytes.0 == 0 {
        return EMPTY_PAYLOAD_SEGMENTS;
    }

    let filled = plaintext_length.0.div_ceil(u64::from(segment_bytes.0));

    SegmentCount(filled.max(EMPTY_PAYLOAD_SEGMENTS.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::segment::types::{DEFAULT_SEGMENT_BYTES, MAX_SEGMENT_BYTES};

    const KEY_HASH: Hash = Hash([0x5A; HASH_BYTES]);
    const SALT: Salt = Salt([0xA5; SALT_BYTES]);
    const SMALL: SegmentSize = SegmentSize(64);
    const SAMPLE_LENGTH: u64 = 3_000_000;

    #[rustfmt::skip]
    const PACKED: [u8; FIXED_HEADER_BYTES] = [
        0x54, 0x44, 0x45, 0x4e, 0x43, 0x31, 0x00, 0x00,
        0x01, 0x01, 0x00, 0x00,
        0x00, 0x00, 0x04, 0x00,
        0xc0, 0xc6, 0x2d, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a,
        0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a,
        0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a,
        0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a,
        0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5,
        0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5,
        0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5,
        0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5,
    ];

    fn sample() -> FileHeader {
        let plaintext_length = PlaintextLength(SAMPLE_LENGTH);

        FileHeader::new(DEFAULT_SEGMENT_BYTES, plaintext_length, KEY_HASH, SALT)
    }

    fn small(plaintext_length: u64) -> FileHeader {
        let plaintext_length = PlaintextLength(plaintext_length);

        FileHeader::new(SMALL, plaintext_length, KEY_HASH, SALT)
    }

    fn stored(plaintext_length: u64) -> Result<StoredLength, FileError> {
        get_stored_length(PlaintextLength(plaintext_length), SMALL)
    }

    fn stored_bytes(plaintext_length: u64, segments: u64) -> StoredLength {
        StoredLength(HEADER_LENGTH + plaintext_length + segments * TAG_LENGTH)
    }

    // the sizes the README states hold
    #[test]
    fn sizes() {
        assert_eq!(FIXED_HEADER_BYTES, 88);
        assert_eq!(SEALED_METADATA_BYTES, 24);
        assert_eq!(HEADER_BYTES, 112);
        assert_eq!(DEFAULT_SEGMENT_BYTES, SegmentSize(262_144));
        assert_eq!(MAX_SEGMENT_BYTES, SegmentSize(4_194_304));
    }

    // the packed header is byte for byte the layout a file stores
    #[test]
    fn layout() {
        assert_eq!(sample().pack(), PACKED);
        assert_eq!(FileHeader::unpack(&PACKED), Ok(sample()));
    }

    // a header comes back from its packed form, with bytes after it ignored
    #[test]
    fn round_trip() {
        let mut bytes = sample().pack().to_vec();
        bytes.extend_from_slice(&[0xFF; 40]);

        let header = FileHeader::unpack(&bytes);

        assert_eq!(header, Ok(sample()));
    }

    // segment counts and the last segment's length follow the payload size
    #[test]
    fn geometry() {
        let header = sample();
        let segment_size = u64::from(DEFAULT_SEGMENT_BYTES.0);
        let last = SAMPLE_LENGTH / segment_size;
        let tail = SAMPLE_LENGTH - last * segment_size;

        let first_length = header.plaintext_length_at(SegmentIndex(0));
        let last_length = header.plaintext_length_at(SegmentIndex(last));
        let past_length = header.plaintext_length_at(SegmentIndex(last + 1));

        assert_eq!(header.segment_count(), SegmentCount(last + 1));
        assert_eq!(first_length, PlaintextLength(segment_size));
        assert_eq!(last_length, PlaintextLength(tail));
        assert_eq!(past_length, PlaintextLength(0));
    }

    // a stored segment sits after the header and the full segments ahead of it
    #[test]
    fn stored_ranges() {
        let segment_size = u64::from(SMALL.0);
        let tail_plain = 22;
        let header = small(2 * segment_size + tail_plain);
        let stored_segment = segment_size + TAG_LENGTH;
        let first_start = StoredOffset(HEADER_LENGTH);
        let first_end = StoredOffset(HEADER_LENGTH + stored_segment);
        let tail_start = HEADER_LENGTH + 2 * stored_segment;
        let tail_end = StoredOffset(tail_start + tail_plain + TAG_LENGTH);
        let tail_start = StoredOffset(tail_start);

        let first = header.stored_range(SegmentIndex(0));
        let tail = header.stored_range(SegmentIndex(2));
        let past = header.stored_range(SegmentIndex(3));

        let refused = FileError::SegmentOutOfBounds {
            index: SegmentIndex(3),
        };
        assert_eq!(first, Ok(first_start..first_end));
        assert_eq!(tail, Ok(tail_start..tail_end));
        assert_eq!(past, Err(refused));
    }

    // an empty payload still has one segment
    #[test]
    fn empty_payload() {
        let header = small(0);

        assert_eq!(header.segment_count(), SegmentCount(1));
        assert_eq!(
            header.plaintext_length_at(SegmentIndex(0)),
            PlaintextLength(0)
        );
        assert_eq!(header.stored_length(), Ok(stored_bytes(0, 1)));
    }

    // the stored length adds the header and one tag per segment
    #[test]
    fn stored_length() {
        assert_eq!(stored(1), Ok(stored_bytes(1, 1)));
        assert_eq!(stored(64), Ok(stored_bytes(64, 1)));
        assert_eq!(stored(65), Ok(stored_bytes(65, 2)));
        assert_eq!(small(200).stored_length(), Ok(stored_bytes(200, 4)));
    }

    // a plaintext length past what a u64 file can hold is refused
    #[test]
    fn huge_length() {
        let header = small(u64::MAX);
        let last = SegmentIndex(header.segment_count().0 - 1);

        assert_eq!(header.stored_length(), Err(FileError::PayloadTooLarge));
        assert_eq!(header.stored_range(last), Err(FileError::PayloadTooLarge));
    }

    // the answer for a budget fits it, and one more byte overflows it
    #[test]
    fn budget() {
        let smallest = stored_bytes(0, 1).0;

        for stored_budget in 0..=smallest + 600 {
            let budget = StoredLength(stored_budget);
            let Ok(most) = get_max_plaintext_length(budget, SMALL) else {
                assert!(stored_budget < smallest);
                continue;
            };

            let fits = stored(most.0).expect("stored length");
            let over = stored(most.0 + 1).expect("stored length");
            assert!(fits.0 <= stored_budget, "budget {stored_budget}");
            assert!(over.0 > stored_budget, "budget {stored_budget}");
        }
    }

    // the stored length of a file gives back its plaintext length
    #[test]
    fn length_inverse() {
        let sizes = [SegmentSize(1), SMALL, DEFAULT_SEGMENT_BYTES];
        for plaintext_length in [0u64, 1, 63, 64, 65, 128, 129, 4096, 1 << 30] {
            for segment_bytes in sizes {
                let plaintext_length = PlaintextLength(plaintext_length);
                let stored = get_stored_length(plaintext_length, segment_bytes)
                    .expect("stored length");

                let back = get_max_plaintext_length(stored, segment_bytes);

                assert_eq!(back, Ok(plaintext_length));
            }
        }
    }

    // bytes with another marker are refused
    #[test]
    fn bad_marker() {
        let mut bytes = sample().pack();
        bytes[0] = b'X';

        assert_eq!(FileHeader::unpack(&bytes), Err(FileError::BadMarker));
    }

    // another version is refused
    #[test]
    fn bad_version() {
        let mut bytes = sample().pack();
        bytes[VERSION_AT] = VERSION + 1;

        let refused = FileError::BadVersion {
            version: VERSION + 1,
        };
        assert_eq!(FileHeader::unpack(&bytes), Err(refused));
    }

    // every cipher id but the one for AES-256-GCM-SIV is refused, 0 included
    #[test]
    fn bad_cipher() {
        for cipher in [0, CIPHER_AES_256_GCM_SIV + 1, u8::MAX] {
            let mut bytes = sample().pack();
            bytes[CIPHER_AT] = cipher;

            let refused = FileError::BadCipher { cipher };
            assert_eq!(FileHeader::unpack(&bytes), Err(refused));
        }
    }

    // a reserved byte that is set is refused
    #[test]
    fn bad_reserved() {
        for at in RESERVED_AT..SEGMENT_SIZE_AT {
            let mut bytes = sample().pack();
            bytes[at] = 1;

            assert_eq!(FileHeader::unpack(&bytes), Err(FileError::BadReserved));
        }
    }

    // a zero segment size is refused before any math divides by it
    #[test]
    fn zero_segment() {
        let segment_bytes = SegmentSize(0);
        let mut header = sample();
        header.segment_bytes = segment_bytes;
        let budget = StoredLength(1000);

        let unpacked = FileHeader::unpack(&header.pack());
        let stored = get_stored_length(PlaintextLength(10), segment_bytes);
        let most = get_max_plaintext_length(budget, segment_bytes);

        let refused = FileError::BadSegmentSize { segment_bytes };
        assert_eq!(unpacked, Err(refused.clone()));
        assert_eq!(stored, Err(refused.clone()));
        assert_eq!(most, Err(refused));
    }

    // a segment size above the cap is refused, and the cap itself is accepted
    #[test]
    fn segment_cap() {
        let segment_bytes = SegmentSize(MAX_SEGMENT_BYTES.0 + 1);
        let mut header = sample();
        header.segment_bytes = segment_bytes;
        let mut capped = sample();
        capped.segment_bytes = MAX_SEGMENT_BYTES;
        let budget = StoredLength(1000);

        let unpacked = FileHeader::unpack(&header.pack());
        let stored = get_stored_length(PlaintextLength(10), segment_bytes);
        let most = get_max_plaintext_length(budget, segment_bytes);

        let refused = FileError::BadSegmentSize { segment_bytes };
        assert_eq!(unpacked, Err(refused.clone()));
        assert_eq!(stored, Err(refused.clone()));
        assert_eq!(most, Err(refused));
        assert_eq!(FileHeader::unpack(&capped.pack()), Ok(capped));
    }

    // bytes shorter than the fixed header are refused
    #[test]
    fn short_header() {
        let bytes = sample().pack();
        let cut = &bytes[..FIXED_HEADER_BYTES - 1];

        let refused = Err(FileError::ShortHeader);
        assert_eq!(FileHeader::unpack(cut), refused);
        assert_eq!(FileHeader::unpack(MARKER), refused);
    }

    // a header with the stored length it implies is well formed
    #[test]
    fn well_formed() {
        let header = small(200);
        let stored_length = header.stored_length().expect("stored length");

        assert!(is_well_formed(&header.pack(), stored_length));
    }

    // another stored length, a short header or a broken field is refused
    #[test]
    fn malformed() {
        let header = small(200);
        let bytes = header.pack();
        let stored_length = header.stored_length().expect("stored length");
        let longer = StoredLength(stored_length.0 + 1);
        let cut = &bytes[..FIXED_HEADER_BYTES - 1];
        let mut broken = bytes;
        broken[VERSION_AT] = VERSION + 1;

        assert!(!is_well_formed(&bytes, longer));
        assert!(!is_well_formed(cut, stored_length));
        assert!(!is_well_formed(&broken, stored_length));
    }

    // plaintext that only starts with the marker is refused
    #[test]
    fn marker_alone() {
        let mut plaintext = MARKER.to_vec();
        plaintext.extend_from_slice(&[b'a'; 300]);
        let stored_length = StoredLength(plaintext.len() as u64);

        assert!(!is_well_formed(&plaintext, stored_length));
        assert!(!is_well_formed(MARKER, StoredLength(MARKER_BYTES as u64)));
    }
}
