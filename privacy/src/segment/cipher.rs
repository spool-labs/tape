//! The AES-GCM-SIV calls behind one file's metadata and segments

use core::mem::size_of;

use aes_gcm_siv::aead::AeadInPlace;
use aes_gcm_siv::{Aes256GcmSiv, KeyInit, Nonce, Tag};
use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::file::content_key::{ContentKey, CONTENT_KEY_BYTES};
use crate::file::errors::FileError;
use crate::file::header::{FileHeader, FIXED_HEADER_BYTES};
use crate::file::metadata::{Metadata, METADATA_BYTES, SEALED_METADATA_BYTES};
use crate::file::salt::Salt;
use crate::file::TAG_BYTES;
use crate::segment::types::SegmentIndex;
use crate::segment::{METADATA_LABEL, SEGMENT_LABEL};

const NONCE_BYTES: usize = 12;
const INDEX_BYTES: usize = size_of::<u64>();
const ASSOCIATED_BYTES: usize = FIXED_HEADER_BYTES + INDEX_BYTES;

// the metadata key seals one message per header, so one nonce is enough
const METADATA_NONCE: [u8; NONCE_BYTES] = [0u8; NONCE_BYTES];

/// The two AES-GCM-SIV keys of one file, with the header bytes for every tag
///
/// A salt derived from the content can repeat, and with it a key and a
/// nonce. AES-GCM-SIV stays safe then: two seals of the same segment give
/// the same bytes, and two different segments show only that they differ.
/// `seal_segment` still trusts its caller to seal each index once per seal,
/// so this type stays inside the `segment` module.
pub struct SegmentCipher {
    segments: Aes256GcmSiv,
    metadata: Aes256GcmSiv,
    fixed: [u8; FIXED_HEADER_BYTES],
}

impl SegmentCipher {
    /// Derive a file's two keys from its content key and its header's salt
    pub fn try_new(
        key: &ContentKey,
        header: &FileHeader,
    ) -> Result<Self, FileError> {
        Ok(Self {
            segments: derive_cipher(key, &header.salt, SEGMENT_LABEL)?,
            metadata: derive_cipher(key, &header.salt, METADATA_LABEL)?,
            fixed: header.pack(),
        })
    }

    /// Seal the caller's bytes into the metadata field
    pub fn seal_metadata(
        &self,
        metadata: &Metadata,
    ) -> Result<[u8; SEALED_METADATA_BYTES], FileError> {
        let mut sealed = [0u8; SEALED_METADATA_BYTES];
        sealed[..METADATA_BYTES].copy_from_slice(&metadata.0);

        let tag = self
            .metadata
            .encrypt_in_place_detached(
                Nonce::from_slice(&METADATA_NONCE),
                &self.fixed,
                &mut sealed[..METADATA_BYTES],
            )
            .or(Err(FileError::MetadataSeal))?;
        sealed[METADATA_BYTES..].copy_from_slice(&tag);

        Ok(sealed)
    }

    /// Open the metadata field and give back the caller's bytes
    pub fn open_metadata(
        &self,
        sealed: &[u8; SEALED_METADATA_BYTES],
    ) -> Result<Metadata, FileError> {
        let (body, tag) = sealed.split_at(METADATA_BYTES);
        let mut metadata = Metadata::default();
        metadata.0.copy_from_slice(body);

        self.metadata
            .decrypt_in_place_detached(
                Nonce::from_slice(&METADATA_NONCE),
                &self.fixed,
                &mut metadata.0,
                Tag::from_slice(tag),
            )
            .or(Err(FileError::MetadataAuthentication))?;

        Ok(metadata)
    }

    /// Seal one segment in place and return its tag
    pub fn seal_segment(
        &self,
        index: SegmentIndex,
        segment: &mut [u8],
    ) -> Result<[u8; TAG_BYTES], FileError> {
        let nonce = build_nonce(index);
        let associated = self.associated_data(index);
        let tag = self
            .segments
            .encrypt_in_place_detached(
                Nonce::from_slice(&nonce),
                &associated,
                segment,
            )
            .or(Err(FileError::SegmentSeal { index }))?;

        Ok(tag.into())
    }

    /// Open one segment in place against its tag
    ///
    /// A failed open leaves the ciphertext in `body` untouched.
    pub fn open_segment(
        &self,
        index: SegmentIndex,
        body: &mut [u8],
        tag: &[u8; TAG_BYTES],
    ) -> Result<(), FileError> {
        let nonce = build_nonce(index);
        let associated = self.associated_data(index);

        self.segments
            .decrypt_in_place_detached(
                Nonce::from_slice(&nonce),
                &associated,
                body,
                Tag::from_slice(tag),
            )
            .or(Err(FileError::SegmentAuthentication { index }))
    }

    /// Build a segment's associated data: the fixed header, then its index
    fn associated_data(&self, index: SegmentIndex) -> [u8; ASSOCIATED_BYTES] {
        let mut associated = [0u8; ASSOCIATED_BYTES];
        associated[..FIXED_HEADER_BYTES].copy_from_slice(&self.fixed);
        associated[FIXED_HEADER_BYTES..]
            .copy_from_slice(&index.0.to_be_bytes());

        associated
    }
}

/// Derive one of a file's AES keys from the content key and the header salt
fn derive_cipher(
    key: &ContentKey,
    salt: &Salt,
    label: &[u8],
) -> Result<Aes256GcmSiv, FileError> {
    let hkdf = Hkdf::<Sha256>::new(Some(&salt.0), key.as_bytes());
    let mut derived = Zeroizing::new([0u8; CONTENT_KEY_BYTES]);
    hkdf.expand(label, derived.as_mut())
        .or(Err(FileError::KeyDerivation))?;

    Aes256GcmSiv::new_from_slice(derived.as_ref())
        .or(Err(FileError::KeyDerivation))
}

/// Build a segment's nonce: zero bytes, then the index big-endian
fn build_nonce(index: SegmentIndex) -> [u8; NONCE_BYTES] {
    let mut nonce = [0u8; NONCE_BYTES];
    nonce[NONCE_BYTES - INDEX_BYTES..].copy_from_slice(&index.0.to_be_bytes());

    nonce
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_crypto::hash::Hash;

    use crate::file::salt::SALT_BYTES;
    use crate::file::types::PlaintextLength;
    use crate::segment::types::SegmentSize;

    const INDEX: SegmentIndex = SegmentIndex(0x0102_0304_0506_0708);
    const INDEX_NONCE: [u8; NONCE_BYTES] = [0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8];
    const METADATA: Metadata = Metadata(*b"metadata");
    const PLAINTEXT: [u8; 40] = [0x70; 40];
    const RFC_NONCE: &str = "030000000000000000000000";
    const RFC_KEY: &str = "01000000000000000000000000000000\
        00000000000000000000000000000000";
    const RFC_ZERO_KEY: &str = "00000000000000000000000000000000\
        00000000000000000000000000000000";

    fn test_key() -> ContentKey {
        ContentKey::new([0x11; CONTENT_KEY_BYTES])
    }

    fn header() -> FileHeader {
        FileHeader::new(
            SegmentSize(64),
            PlaintextLength(128),
            test_key().key_hash(),
            Salt([0x44; SALT_BYTES]),
        )
    }

    fn cipher(header: &FileHeader) -> SegmentCipher {
        SegmentCipher::try_new(&test_key(), header).expect("cipher")
    }

    // seal with bare AES-256-GCM-SIV, all values in hex, as RFC 8452 lists them
    fn seal_rfc(key: &str, nonce: &str, aad: &str, plaintext: &str) -> String {
        let key = hex::decode(key).expect("key");
        let nonce = hex::decode(nonce).expect("nonce");
        let aad = hex::decode(aad).expect("aad");
        let mut result = hex::decode(plaintext).expect("plaintext");
        let cipher = Aes256GcmSiv::new_from_slice(&key).expect("cipher");

        let tag = cipher
            .encrypt_in_place_detached(
                Nonce::from_slice(&nonce),
                &aad,
                &mut result,
            )
            .expect("seal");
        result.extend_from_slice(&tag);

        hex::encode(result)
    }

    // seal with bare AES-256-GCM-SIV under a key run through HKDF by hand
    fn seal_by_hand(
        salt: &Salt,
        label: &[u8],
        nonce: &[u8; NONCE_BYTES],
        associated: &[u8],
        plaintext: &[u8],
    ) -> Vec<u8> {
        let key = test_key();
        let hkdf = Hkdf::<Sha256>::new(Some(&salt.0), key.as_bytes());
        let mut derived = [0u8; CONTENT_KEY_BYTES];
        hkdf.expand(label, &mut derived).expect("key");
        let cipher = Aes256GcmSiv::new_from_slice(&derived).expect("cipher");

        let mut sealed = plaintext.to_vec();
        let tag = cipher
            .encrypt_in_place_detached(
                Nonce::from_slice(nonce),
                associated,
                &mut sealed,
            )
            .expect("seal");
        sealed.extend_from_slice(&tag);

        sealed
    }

    // the packed header, then the test index big-endian
    fn segment_associated(header: &FileHeader) -> Vec<u8> {
        let mut associated = header.pack().to_vec();
        associated.extend_from_slice(&INDEX.0.to_be_bytes());

        associated
    }

    // seal the test plaintext at the test index and append its tag
    fn seal_segment(header: &FileHeader) -> Vec<u8> {
        let mut sealed = PLAINTEXT.to_vec();
        let tag = cipher(header)
            .seal_segment(INDEX, &mut sealed)
            .expect("seal");
        sealed.extend_from_slice(&tag);

        sealed
    }

    // every header with one field changed and the salt kept
    fn altered_headers() -> [FileHeader; 3] {
        let mut segment_bytes = header();
        segment_bytes.segment_bytes = SegmentSize(65);
        let mut plaintext_length = header();
        plaintext_length.plaintext_length = PlaintextLength(64);
        let mut key_hash = header();
        key_hash.key_hash = Hash([0x77; 32]);

        [segment_bytes, plaintext_length, key_hash]
    }

    // the cipher is AES-256-GCM-SIV as RFC 8452 appendix C.2 and C.3 pin it
    #[test]
    fn rfc_vectors() {
        let short = seal_rfc(RFC_KEY, RFC_NONCE, "", "0100000000000000");
        let with_aad = seal_rfc(
            RFC_KEY,
            RFC_NONCE,
            "01",
            "02000000000000000000000000000000\
             03000000000000000000000000000000",
        );
        let random = seal_rfc(
            "bae8e37fc83441b16034566b7a806c46\
             bb91c3c5aedb64a6c590bc84d1a5e269",
            "e4b47801afc0577e34699b9e",
            "4fbdc66f14",
            "671fdd",
        );
        let counter_wrap = seal_rfc(
            RFC_ZERO_KEY,
            "000000000000000000000000",
            "",
            "00000000000000000000000000000000\
             4db923dc793ee6497c76dcc03a98e108",
        );

        assert_eq!(short, "c2ef328e5c71c83b843122130f7364b761e0b97427e3df28");
        assert_eq!(
            with_aad,
            "07dad364bfc2b9da89116d7bef6daaaf6f255510aa654f92\
             0ac81b94e8bad365aea1bad12702e1965604374aab96dbbc"
        );
        assert_eq!(random, "0eaccb93da9bb81333aee0c785b240d319719d");
        assert_eq!(
            counter_wrap,
            "f3f80f2cf0cb2dd9c5984fcda908456cc537703b5ba70324\
             a6793a7bf218d3eaffffffff000000000000000000000000"
        );
    }

    // a repeated key and nonce seals the same segment to the same bytes
    #[test]
    fn repeated_nonce() {
        let cipher = cipher(&header());
        let mut first = PLAINTEXT;
        let mut second = PLAINTEXT;
        let mut other = PLAINTEXT;
        other[0] ^= 0x01;

        let first_tag = cipher.seal_segment(INDEX, &mut first).expect("seal");
        let second_tag = cipher.seal_segment(INDEX, &mut second).expect("seal");
        let other_tag = cipher.seal_segment(INDEX, &mut other).expect("seal");

        assert_eq!(first, second);
        assert_eq!(first_tag, second_tag);
        assert_ne!(first_tag, other_tag);
        assert_ne!(first[1..], other[1..]);
    }

    // a nonce is four zero bytes, then the index big-endian
    #[test]
    fn nonce_layout() {
        let nonce = build_nonce(INDEX);

        assert_eq!(nonce, INDEX_NONCE);
    }

    // associated data is the packed header, then the index big-endian
    #[test]
    fn associated_layout() {
        let header = header();

        let associated = cipher(&header).associated_data(INDEX);

        assert_eq!(associated[..FIXED_HEADER_BYTES], header.pack());
        assert_eq!(associated[FIXED_HEADER_BYTES..], [1, 2, 3, 4, 5, 6, 7, 8]);
    }

    // a segment and the metadata open under the header that sealed them
    #[test]
    fn round_trip() {
        let cipher = cipher(&header());
        let mut segment = PLAINTEXT;

        let tag = cipher.seal_segment(INDEX, &mut segment).expect("seal");
        let sealed = cipher.seal_metadata(&METADATA).expect("seal");
        assert_ne!(segment, PLAINTEXT);
        let opened = cipher.open_segment(INDEX, &mut segment, &tag);

        assert_eq!(opened, Ok(()));
        assert_eq!(segment, PLAINTEXT);
        assert_eq!(cipher.open_metadata(&sealed), Ok(METADATA));
    }

    // a segment's tag covers every header field, with the keys held the same
    #[test]
    fn segment_header() {
        let mut segment = PLAINTEXT;
        let tag = cipher(&header())
            .seal_segment(INDEX, &mut segment)
            .expect("seal");

        for altered in altered_headers() {
            let mut body = segment;

            let opened = cipher(&altered).open_segment(INDEX, &mut body, &tag);

            let refused = FileError::SegmentAuthentication { index: INDEX };
            assert_eq!(opened, Err(refused));
        }
    }

    // the metadata tag covers every header field, with the keys held the same
    #[test]
    fn metadata_header() {
        let sealed = cipher(&header()).seal_metadata(&METADATA).expect("seal");

        for altered in altered_headers() {
            let opened = cipher(&altered).open_metadata(&sealed);

            assert_eq!(opened, Err(FileError::MetadataAuthentication));
        }
    }

    // a segment sealed for one index fails under another
    #[test]
    fn segment_index() {
        let cipher = cipher(&header());
        let other = SegmentIndex(INDEX.0 + 1);
        let mut segment = PLAINTEXT;
        let tag = cipher.seal_segment(INDEX, &mut segment).expect("seal");

        let opened = cipher.open_segment(other, &mut segment, &tag);

        let refused = FileError::SegmentAuthentication { index: other };
        assert_eq!(opened, Err(refused));
    }

    // a failed open leaves the ciphertext as it was and writes no plaintext
    #[test]
    fn failed_open() {
        let cipher = cipher(&header());
        let mut segment = PLAINTEXT;
        let mut tag = cipher.seal_segment(INDEX, &mut segment).expect("seal");
        tag[0] ^= 0x01;
        let ciphertext = segment;

        let opened = cipher.open_segment(INDEX, &mut segment, &tag);

        assert!(opened.is_err());
        assert_eq!(segment, ciphertext);
        assert_ne!(segment, PLAINTEXT);
    }

    // a segment is sealed under the segment label's key, nonce and data
    #[test]
    fn segment_key() {
        let header = header();
        let by_hand = seal_by_hand(
            &header.salt,
            b"tapedrive/privacy/v1/segment",
            &INDEX_NONCE,
            &segment_associated(&header),
            &PLAINTEXT,
        );

        let sealed = seal_segment(&header);

        assert_eq!(sealed, by_hand);
    }

    // the metadata is sealed under the metadata label's key and a zero nonce
    #[test]
    fn metadata_key() {
        let header = header();
        let by_hand = seal_by_hand(
            &header.salt,
            b"tapedrive/privacy/v1/metadata",
            &[0u8; NONCE_BYTES],
            &header.pack(),
            &METADATA.0,
        );

        let sealed = cipher(&header).seal_metadata(&METADATA).expect("seal");

        assert_eq!(sealed[..], by_hand);
    }

    // the metadata label's key gives other bytes with all else held the same
    #[test]
    fn separate_keys() {
        let header = header();
        let other_label = seal_by_hand(
            &header.salt,
            b"tapedrive/privacy/v1/metadata",
            &INDEX_NONCE,
            &segment_associated(&header),
            &PLAINTEXT,
        );

        let sealed = seal_segment(&header);

        assert_ne!(sealed, other_label);
    }

    // another salt gives another key with the associated data held the same
    #[test]
    fn salted_keys() {
        let header = header();
        let other_salt = seal_by_hand(
            &Salt([0x45; SALT_BYTES]),
            b"tapedrive/privacy/v1/segment",
            &INDEX_NONCE,
            &segment_associated(&header),
            &PLAINTEXT,
        );

        let sealed = seal_segment(&header);

        assert_ne!(sealed, other_salt);
    }
}
