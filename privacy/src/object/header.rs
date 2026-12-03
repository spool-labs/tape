//! The fixed header at the front of an encrypted object

use core::mem::size_of;
use core::ops::Range;

use tape_core::types::StorageUnits;
use tape_crypto::hash::{Hash, HASH_BYTES};

use crate::errors::PrivacyError;
use crate::object::errors::ObjectError;
use crate::object::metadata::ENCRYPTED_METADATA_BYTES;
use crate::object::salt::{Salt, SALT_BYTES};
use crate::object::types::{EncryptedLength, EncryptedOffset, PlaintextLength};
use crate::object::TAG_BYTES;
use crate::segment::types::{
    SegmentCount, SegmentIndex, SegmentSize, DEFAULT_SEGMENT_BYTES,
};

/// An encrypted object starts with these bytes
pub const MARKER: &[u8; MARKER_BYTES] = b"TDENC1\0\0";

/// This crate writes and reads one layout
pub const VERSION: u8 = 1;

/// This crate supports one cipher, AES-256-GCM-SIV
pub const CIPHER_AES_256_GCM_SIV: u8 = 1;

/// The fixed header is this many bytes and sits in the open
pub const FIXED_HEADER_BYTES: usize = SALT_AT + SALT_BYTES;

/// The first segment starts this many bytes into the object
pub const HEADER_BYTES: usize = FIXED_HEADER_BYTES + ENCRYPTED_METADATA_BYTES;

const MARKER_BYTES: usize = 8;
const VERSION_BYTES: usize = size_of::<u8>();
const CIPHER_BYTES: usize = size_of::<u8>();
const ENCRYPTION_INDEX_BYTES: usize = size_of::<u16>();
const SEGMENT_SIZE_BYTES: usize = size_of::<u32>();
const PLAINTEXT_LENGTH_BYTES: usize = size_of::<u64>();

const VERSION_AT: usize = MARKER_BYTES;
const CIPHER_AT: usize = VERSION_AT + VERSION_BYTES;
const ENCRYPTION_INDEX_AT: usize = CIPHER_AT + CIPHER_BYTES;
const SEGMENT_SIZE_AT: usize = ENCRYPTION_INDEX_AT + ENCRYPTION_INDEX_BYTES;
const PLAINTEXT_LENGTH_AT: usize = SEGMENT_SIZE_AT + SEGMENT_SIZE_BYTES;
const CONTENT_KEY_HASH_AT: usize = PLAINTEXT_LENGTH_AT + PLAINTEXT_LENGTH_BYTES;
const SALT_AT: usize = CONTENT_KEY_HASH_AT + HASH_BYTES;

const HEADER_LENGTH: u64 = HEADER_BYTES as u64;
const TAG_LENGTH: u64 = TAG_BYTES as u64;

// an empty payload still encrypts one segment, so every object has a tag
// to check
const EMPTY_PAYLOAD_SEGMENTS: SegmentCount = SegmentCount(1);

/// The fixed header. Every encrypted piece of the object authenticates it
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ObjectHeader {
    pub encryption_index: u16,
    pub segment_bytes: SegmentSize,
    pub plaintext_length: PlaintextLength,
    pub content_key_hash: Hash,
    pub salt: Salt,
}

impl ObjectHeader {
    /// Build the header of a payload about to be encrypted
    pub fn new(
        encryption_index: u16,
        segment_bytes: SegmentSize,
        plaintext_length: PlaintextLength,
        content_key_hash: Hash,
        salt: Salt,
    ) -> Self {
        Self {
            encryption_index,
            segment_bytes,
            plaintext_length,
            content_key_hash,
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

    /// The byte range of one encrypted segment in the object, tag included
    pub fn encrypted_range(
        &self,
        index: SegmentIndex,
    ) -> Result<Range<EncryptedOffset>, ObjectError> {
        if index.0 >= self.segment_count().0 {
            return Err(ObjectError::SegmentOutOfBounds { index });
        }

        let encrypted_segment = u64::from(self.segment_bytes.0) + TAG_LENGTH;
        let offset = index
            .0
            .checked_mul(encrypted_segment)
            .ok_or(ObjectError::PayloadTooLarge)?;
        let start = offset
            .checked_add(HEADER_LENGTH)
            .ok_or(ObjectError::PayloadTooLarge)?;
        let encrypted = self.plaintext_length_at(index).0 + TAG_LENGTH;
        let end = start
            .checked_add(encrypted)
            .ok_or(ObjectError::PayloadTooLarge)?;

        Ok(EncryptedOffset(start)..EncryptedOffset(end))
    }

    /// The encrypted length of the whole object
    pub fn encrypted_length(&self) -> Result<EncryptedLength, ObjectError> {
        get_encrypted_length(self.plaintext_length, self.segment_bytes)
    }

    /// Write the fixed header in its stored form
    pub fn pack(&self) -> [u8; FIXED_HEADER_BYTES] {
        let encryption_index = self.encryption_index.to_le_bytes();
        let segment_bytes = self.segment_bytes.0.to_le_bytes();
        let plaintext_length = self.plaintext_length.0.to_le_bytes();
        let mut out = [0u8; FIXED_HEADER_BYTES];

        out[..VERSION_AT].copy_from_slice(MARKER);
        out[VERSION_AT] = VERSION;
        out[CIPHER_AT] = CIPHER_AES_256_GCM_SIV;
        out[ENCRYPTION_INDEX_AT..SEGMENT_SIZE_AT]
            .copy_from_slice(&encryption_index);
        out[SEGMENT_SIZE_AT..PLAINTEXT_LENGTH_AT]
            .copy_from_slice(&segment_bytes);
        out[PLAINTEXT_LENGTH_AT..CONTENT_KEY_HASH_AT]
            .copy_from_slice(&plaintext_length);
        out[CONTENT_KEY_HASH_AT..SALT_AT]
            .copy_from_slice(&self.content_key_hash.0);
        out[SALT_AT..].copy_from_slice(&self.salt.0);

        out
    }

    /// Read a fixed header and refuse any this crate can't decrypt
    pub fn unpack(bytes: &[u8]) -> Result<Self, ObjectError> {
        let bytes = bytes
            .first_chunk::<FIXED_HEADER_BYTES>()
            .ok_or(ObjectError::ShortHeader)?;

        if &bytes[..VERSION_AT] != MARKER {
            return Err(ObjectError::BadMarker);
        }

        let version = bytes[VERSION_AT];
        if version != VERSION {
            return Err(ObjectError::BadVersion { version });
        }

        let cipher = bytes[CIPHER_AT];
        if cipher != CIPHER_AES_256_GCM_SIV {
            return Err(ObjectError::BadCipher { cipher });
        }

        let mut encryption_index = [0u8; ENCRYPTION_INDEX_BYTES];
        encryption_index
            .copy_from_slice(&bytes[ENCRYPTION_INDEX_AT..SEGMENT_SIZE_AT]);
        let encryption_index = u16::from_le_bytes(encryption_index);

        let mut segment_bytes = [0u8; SEGMENT_SIZE_BYTES];
        let stored = &bytes[SEGMENT_SIZE_AT..PLAINTEXT_LENGTH_AT];
        segment_bytes.copy_from_slice(stored);
        let segment_bytes = SegmentSize(u32::from_le_bytes(segment_bytes));
        if !segment_bytes.is_usable() {
            return Err(ObjectError::BadSegmentSize { segment_bytes });
        }

        let mut plaintext_length = [0u8; PLAINTEXT_LENGTH_BYTES];
        let stored = &bytes[PLAINTEXT_LENGTH_AT..CONTENT_KEY_HASH_AT];
        plaintext_length.copy_from_slice(stored);
        let plaintext_length = u64::from_le_bytes(plaintext_length);

        let mut content_key_hash = [0u8; HASH_BYTES];
        content_key_hash.copy_from_slice(&bytes[CONTENT_KEY_HASH_AT..SALT_AT]);

        let mut salt = [0u8; SALT_BYTES];
        salt.copy_from_slice(&bytes[SALT_AT..]);

        Ok(Self {
            encryption_index,
            segment_bytes,
            plaintext_length: PlaintextLength(plaintext_length),
            content_key_hash: Hash(content_key_hash),
            salt: Salt(salt),
        })
    }
}

/// Report whether bytes are laid out as an encrypted object of this length
///
/// The fixed header at the front must parse, and the encrypted length it
/// implies must equal `encrypted_length`, which is the length the storage
/// layer holds. No key is involved, so this says nothing about who encrypted
/// the bytes or whether they decrypt.
pub fn is_well_formed(
    header: &[u8],
    encrypted_length: EncryptedLength,
) -> bool {
    let Ok(header) = ObjectHeader::unpack(header) else {
        return false;
    };

    header.encrypted_length() == Ok(encrypted_length)
}

/// Report whether bytes are an encrypted object of their own length
pub fn is_encrypted_object(data: &[u8]) -> bool {
    is_well_formed(data, EncryptedLength(data.len() as u64))
}

/// Get the encrypted length of an object that holds this much plaintext
pub fn get_encrypted_length(
    plaintext_length: PlaintextLength,
    segment_bytes: SegmentSize,
) -> Result<EncryptedLength, ObjectError> {
    if !segment_bytes.is_usable() {
        return Err(ObjectError::BadSegmentSize { segment_bytes });
    }

    let tags = count_segments(plaintext_length, segment_bytes)
        .0
        .checked_mul(TAG_LENGTH)
        .ok_or(ObjectError::PayloadTooLarge)?;
    let body = plaintext_length
        .0
        .checked_add(tags)
        .ok_or(ObjectError::PayloadTooLarge)?;
    let encrypted = body
        .checked_add(HEADER_LENGTH)
        .ok_or(ObjectError::PayloadTooLarge)?;

    Ok(EncryptedLength(encrypted))
}

/// Get the largest plaintext length that fits an encrypted-byte budget
///
/// For the encrypted length of a real object this is its exact plaintext
/// length.
pub fn get_max_plaintext_length(
    encrypted_budget: EncryptedLength,
    segment_bytes: SegmentSize,
) -> Result<PlaintextLength, ObjectError> {
    if !segment_bytes.is_usable() {
        return Err(ObjectError::BadSegmentSize { segment_bytes });
    }

    // an empty payload still encrypts one segment, so the body holds one tag
    let body = encrypted_budget.0.saturating_sub(HEADER_LENGTH);
    if encrypted_budget.0 < HEADER_LENGTH || body < TAG_LENGTH {
        return Err(ObjectError::BudgetTooSmall { encrypted_budget });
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

/// Get the size a private object of this plain size takes on a tape
pub fn get_encrypted_size(
    size: StorageUnits,
) -> Result<StorageUnits, PrivacyError> {
    let length = PlaintextLength(size.to_bytes());
    let encrypted = get_encrypted_length(length, DEFAULT_SEGMENT_BYTES)?;

    Ok(StorageUnits::from_bytes(encrypted.0))
}

/// Get the plain size of a private object from the size a tape stores
///
/// Both sizes assume the default segment size. A stored size too small to
/// hold an encrypted object is refused.
pub fn get_plain_size(
    stored: StorageUnits,
) -> Result<StorageUnits, PrivacyError> {
    let length = EncryptedLength(stored.to_bytes());
    let plain = get_max_plaintext_length(length, DEFAULT_SEGMENT_BYTES)?;

    Ok(StorageUnits::from_bytes(plain.0))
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

    use crate::segment::types::MAX_SEGMENT_BYTES;

    const CONTENT_KEY_HASH: Hash = Hash([0x5A; HASH_BYTES]);
    const SALT: Salt = Salt([0xA5; SALT_BYTES]);
    const SMALL: SegmentSize = SegmentSize(64);
    const SAMPLE_LENGTH: u64 = 3_000_000;

    // an encrypted object adds this many bytes to a payload of one segment
    const ONE_SEGMENT_OVERHEAD: u64 = HEADER_LENGTH + TAG_LENGTH;

    #[rustfmt::skip]
    const PACKED: [u8; FIXED_HEADER_BYTES] = [
        0x54, 0x44, 0x45, 0x4e, 0x43, 0x31, 0x00, 0x00,
        0x01, 0x01, 0x34, 0x12,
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

    fn sample() -> ObjectHeader {
        let plaintext_length = PlaintextLength(SAMPLE_LENGTH);

        ObjectHeader::new(
            0x1234,
            DEFAULT_SEGMENT_BYTES,
            plaintext_length,
            CONTENT_KEY_HASH,
            SALT,
        )
    }

    fn small(plaintext_length: u64) -> ObjectHeader {
        let plaintext_length = PlaintextLength(plaintext_length);

        ObjectHeader::new(0, SMALL, plaintext_length, CONTENT_KEY_HASH, SALT)
    }

    fn encrypted(
        plaintext_length: u64,
    ) -> Result<EncryptedLength, ObjectError> {
        get_encrypted_length(PlaintextLength(plaintext_length), SMALL)
    }

    fn encrypted_bytes(
        plaintext_length: u64,
        segments: u64,
    ) -> EncryptedLength {
        let tags = segments * TAG_LENGTH;

        EncryptedLength(HEADER_LENGTH + plaintext_length + tags)
    }

    // the sizes the README states hold
    #[test]
    fn sizes() {
        assert_eq!(FIXED_HEADER_BYTES, 88);
        assert_eq!(ENCRYPTED_METADATA_BYTES, 24);
        assert_eq!(HEADER_BYTES, 112);
        assert_eq!(DEFAULT_SEGMENT_BYTES, SegmentSize(262_144));
        assert_eq!(MAX_SEGMENT_BYTES, SegmentSize(4_194_304));
    }

    // the packed header is byte for byte the layout an object holds
    #[test]
    fn layout() {
        assert_eq!(sample().pack(), PACKED);
        assert_eq!(ObjectHeader::unpack(&PACKED), Ok(sample()));
    }

    // a header comes back from its packed form, with bytes after it ignored
    #[test]
    fn round_trip() {
        let mut bytes = sample().pack().to_vec();
        bytes.extend_from_slice(&[0xFF; 40]);

        let header = ObjectHeader::unpack(&bytes);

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

    // an encrypted segment follows the header and the full segments before it
    #[test]
    fn encrypted_ranges() {
        let segment_size = u64::from(SMALL.0);
        let tail_plain = 22;
        let header = small(2 * segment_size + tail_plain);
        let encrypted_segment = segment_size + TAG_LENGTH;
        let first_start = EncryptedOffset(HEADER_LENGTH);
        let first_end = EncryptedOffset(HEADER_LENGTH + encrypted_segment);
        let tail_start = HEADER_LENGTH + 2 * encrypted_segment;
        let tail_end = EncryptedOffset(tail_start + tail_plain + TAG_LENGTH);
        let tail_start = EncryptedOffset(tail_start);

        let first = header.encrypted_range(SegmentIndex(0));
        let tail = header.encrypted_range(SegmentIndex(2));
        let past = header.encrypted_range(SegmentIndex(3));

        let refused = ObjectError::SegmentOutOfBounds {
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
        assert_eq!(header.encrypted_length(), Ok(encrypted_bytes(0, 1)));
    }

    // the encrypted length adds the header and one tag per segment
    #[test]
    fn encrypted_length() {
        assert_eq!(encrypted(1), Ok(encrypted_bytes(1, 1)));
        assert_eq!(encrypted(64), Ok(encrypted_bytes(64, 1)));
        assert_eq!(encrypted(65), Ok(encrypted_bytes(65, 2)));
        assert_eq!(small(200).encrypted_length(), Ok(encrypted_bytes(200, 4)));
    }

    // a plaintext length past what an object can hold is refused
    #[test]
    fn huge_length() {
        let header = small(u64::MAX);
        let last = SegmentIndex(header.segment_count().0 - 1);

        assert_eq!(
            header.encrypted_length(),
            Err(ObjectError::PayloadTooLarge)
        );
        assert_eq!(
            header.encrypted_range(last),
            Err(ObjectError::PayloadTooLarge)
        );
    }

    // the answer for a budget fits it, and one more byte overflows it
    #[test]
    fn budget() {
        let smallest = encrypted_bytes(0, 1).0;

        for encrypted_budget in 0..=smallest + 600 {
            let budget = EncryptedLength(encrypted_budget);
            let Ok(most) = get_max_plaintext_length(budget, SMALL) else {
                assert!(encrypted_budget < smallest);
                continue;
            };

            let fits = encrypted(most.0).expect("encrypted length");
            let over = encrypted(most.0 + 1).expect("encrypted length");
            assert!(fits.0 <= encrypted_budget, "budget {encrypted_budget}");
            assert!(over.0 > encrypted_budget, "budget {encrypted_budget}");
        }
    }

    // the encrypted length of an object gives back its plaintext length
    #[test]
    fn length_inverse() {
        let sizes = [SegmentSize(1), SMALL, DEFAULT_SEGMENT_BYTES];
        for plaintext_length in [0u64, 1, 63, 64, 65, 128, 129, 4096, 1 << 30] {
            for segment_bytes in sizes {
                let plaintext_length = PlaintextLength(plaintext_length);
                let encrypted =
                    get_encrypted_length(plaintext_length, segment_bytes)
                        .expect("encrypted length");

                let back = get_max_plaintext_length(encrypted, segment_bytes);

                assert_eq!(back, Ok(plaintext_length));
            }
        }
    }

    // bytes with another marker are refused
    #[test]
    fn bad_marker() {
        let mut bytes = sample().pack();
        bytes[0] = b'X';

        assert_eq!(ObjectHeader::unpack(&bytes), Err(ObjectError::BadMarker));
    }

    // another version is refused
    #[test]
    fn bad_version() {
        let mut bytes = sample().pack();
        bytes[VERSION_AT] = VERSION + 1;

        let refused = ObjectError::BadVersion {
            version: VERSION + 1,
        };
        assert_eq!(ObjectHeader::unpack(&bytes), Err(refused));
    }

    // every cipher id but the one for AES-256-GCM-SIV is refused, 0 included
    #[test]
    fn bad_cipher() {
        for cipher in [0, CIPHER_AES_256_GCM_SIV + 1, u8::MAX] {
            let mut bytes = sample().pack();
            bytes[CIPHER_AT] = cipher;

            let refused = ObjectError::BadCipher { cipher };
            assert_eq!(ObjectHeader::unpack(&bytes), Err(refused));
        }
    }

    // encryption_index round-trips in little-endian across the full u16 range
    #[test]
    fn encryption_index_round_trip() {
        for index in [0u16, 1, 255, 256, 0x1234, u16::MAX] {
            let mut header = sample();
            header.encryption_index = index;

            let packed = header.pack();
            assert_eq!(
                &packed[ENCRYPTION_INDEX_AT..SEGMENT_SIZE_AT],
                &index.to_le_bytes()
            );
            assert_eq!(ObjectHeader::unpack(&packed), Ok(header));
        }
    }

    // a zero segment size is refused before any math divides by it
    #[test]
    fn zero_segment() {
        let segment_bytes = SegmentSize(0);
        let mut header = sample();
        header.segment_bytes = segment_bytes;
        let budget = EncryptedLength(1000);

        let unpacked = ObjectHeader::unpack(&header.pack());
        let encrypted =
            get_encrypted_length(PlaintextLength(10), segment_bytes);
        let most = get_max_plaintext_length(budget, segment_bytes);

        let refused = ObjectError::BadSegmentSize { segment_bytes };
        assert_eq!(unpacked, Err(refused.clone()));
        assert_eq!(encrypted, Err(refused.clone()));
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
        let budget = EncryptedLength(1000);

        let unpacked = ObjectHeader::unpack(&header.pack());
        let encrypted =
            get_encrypted_length(PlaintextLength(10), segment_bytes);
        let most = get_max_plaintext_length(budget, segment_bytes);

        let refused = ObjectError::BadSegmentSize { segment_bytes };
        assert_eq!(unpacked, Err(refused.clone()));
        assert_eq!(encrypted, Err(refused.clone()));
        assert_eq!(most, Err(refused));
        assert_eq!(ObjectHeader::unpack(&capped.pack()), Ok(capped));
    }

    // bytes shorter than the fixed header are refused
    #[test]
    fn short_header() {
        let bytes = sample().pack();
        let cut = &bytes[..FIXED_HEADER_BYTES - 1];

        let refused = Err(ObjectError::ShortHeader);
        assert_eq!(ObjectHeader::unpack(cut), refused);
        assert_eq!(ObjectHeader::unpack(MARKER), refused);
    }

    // a header with the encrypted length it implies is well formed
    #[test]
    fn well_formed() {
        let header = small(200);
        let encrypted_length =
            header.encrypted_length().expect("encrypted length");

        assert!(is_well_formed(&header.pack(), encrypted_length));
    }

    // another encrypted length, a short header or a broken field is refused
    #[test]
    fn malformed() {
        let header = small(200);
        let bytes = header.pack();
        let encrypted_length =
            header.encrypted_length().expect("encrypted length");
        let longer = EncryptedLength(encrypted_length.0 + 1);
        let cut = &bytes[..FIXED_HEADER_BYTES - 1];
        let mut broken = bytes;
        broken[VERSION_AT] = VERSION + 1;

        assert!(!is_well_formed(&bytes, longer));
        assert!(!is_well_formed(cut, encrypted_length));
        assert!(!is_well_formed(&broken, encrypted_length));
    }

    // plaintext that only starts with the marker is refused
    #[test]
    fn marker_alone() {
        let mut plaintext = MARKER.to_vec();
        plaintext.extend_from_slice(&[b'a'; 300]);
        let encrypted_length = EncryptedLength(plaintext.len() as u64);

        assert!(!is_well_formed(&plaintext, encrypted_length));
        assert!(!is_well_formed(MARKER, EncryptedLength(MARKER_BYTES as u64)));
    }

    // a private object adds the header and a tag per segment to its plain
    // size
    #[test]
    fn encrypted_size() {
        let size = StorageUnits::from_bytes(1_000);
        let two_segments = u64::from(DEFAULT_SEGMENT_BYTES.0) + 1;

        let short = get_encrypted_size(size).expect("one segment");
        let longer = get_encrypted_size(StorageUnits::from_bytes(two_segments))
            .expect("two segments");

        let two_tags = two_segments + ONE_SEGMENT_OVERHEAD + TAG_LENGTH;
        assert_eq!(short.to_bytes(), 1_000 + ONE_SEGMENT_OVERHEAD);
        assert_eq!(longer.to_bytes(), two_tags);
    }

    // the plain size comes back from the stored size, for an empty object
    // and across a segment edge
    #[test]
    fn plain_size() {
        let edge = u64::from(DEFAULT_SEGMENT_BYTES.0);
        for bytes in [0, 1, 1_000, edge - 1, edge, edge + 1, 3 * edge + 7] {
            let size = StorageUnits::from_bytes(bytes);
            let stored = get_encrypted_size(size).expect("encrypted size");

            assert_eq!(get_plain_size(stored).expect("plain size"), size);
        }
    }

    // a stored size below the smallest encrypted object is refused
    #[test]
    fn short_object() {
        let short = StorageUnits::from_bytes(ONE_SEGMENT_OVERHEAD - 1);

        let refused = get_plain_size(short);

        assert!(matches!(
            refused,
            Err(PrivacyError::Object(ObjectError::BudgetTooSmall { .. }))
        ));
        assert!(get_plain_size(StorageUnits::from_bytes(0)).is_err());
    }
}
