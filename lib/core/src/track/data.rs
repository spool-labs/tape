//! Track payload containers and metadata derivation.

use tape_crypto::hash::hash;
use tape_crypto::Hash;

use crate::encoding::ErasureCode;
use crate::track::blob::BlobEncoding;
use crate::track::types::{KeyKind, TrackState, ValueKind};
use crate::types::{ContentType, StorageUnits};

#[cfg(feature = "wincode")]
use serde::{Deserialize, Serialize};
#[cfg(feature = "wincode")]
use wincode_derive::{SchemaRead, SchemaWrite};

/// Owned track payload for node-side storage.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub enum BlobData {
    Inline(Vec<u8>),
    Coded(BlobEncoding),
}

impl BlobData {
    #[inline(always)]
    pub fn as_slice(&self) -> BlobDataSlice<'_> {
        match self {
            Self::Inline(bytes) => BlobDataSlice::Inline(bytes),
            Self::Coded(blob) => BlobDataSlice::Coded(*blob),
        }
    }

    #[inline(always)]
    pub fn get_hash(&self) -> Hash {
        self.as_slice().get_hash()
    }

    #[inline(always)]
    pub fn meta(&self, profile: ErasureCode) -> Option<TrackMeta> {
        self.as_slice().meta(profile)
    }
}

/// Lightweight track payload view for instruction parsing and metadata derivation.
#[derive(Clone, Copy, Debug)]
pub enum BlobDataSlice<'source> {
    Inline(&'source [u8]),
    Coded(BlobEncoding),
}

impl<'source> BlobDataSlice<'source> {
    #[inline(always)]
    pub fn size(self) -> StorageUnits {
        match self {
            Self::Inline(bytes) => StorageUnits::from_bytes(bytes.len() as u64),
            Self::Coded(blob) => blob.size,
        }
    }

    #[inline(always)]
    pub fn get_hash(self) -> Hash {
        match self {
            Self::Inline(bytes) => hash(bytes),
            Self::Coded(blob) => blob.get_hash(),
        }
    }

    #[inline(always)]
    pub fn to_owned(self) -> BlobData {
        match self {
            Self::Inline(bytes) => BlobData::Inline(bytes.to_vec()),
            Self::Coded(blob) => BlobData::Coded(blob),
        }
    }

    /// Derive the track's metadata, checking a coded blob's commitment under the network profile.
    #[inline(always)]
    pub fn meta(self, profile: ErasureCode) -> Option<TrackMeta> {
        match self {
            Self::Inline(bytes) => Some(TrackMeta::inline(bytes)),
            Self::Coded(blob) => {
                if blob.commitment_root(profile) != Some(blob.commitment) {
                    return None;
                }

                Some(TrackMeta {
                    value_kind: ValueKind::Coded,
                    size: blob.size,
                    state: TrackState::Registered,
                    value_hash: blob.get_hash(),
                })
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TrackMeta {
    pub value_kind: ValueKind,
    pub size: StorageUnits,
    pub state: TrackState,
    pub value_hash: Hash,
}

impl TrackMeta {
    /// Metadata of an inline track, which its own bytes certify.
    #[inline(always)]
    pub fn inline(bytes: &[u8]) -> Self {
        Self {
            value_kind: ValueKind::Inline,
            size: StorageUnits::from_bytes(bytes.len() as u64),
            state: TrackState::Certified,
            value_hash: hash(bytes),
        }
    }
}

/// Owned object write envelope.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub struct TrackObjectInfo {
    pub name: Vec<u8>,
    pub content_type: ContentType,
    pub logical_size: StorageUnits,
}

impl TrackObjectInfo {
    #[inline(always)]
    pub fn as_slice(&self) -> TrackObjectInfoSlice<'_> {
        TrackObjectInfoSlice {
            name: &self.name,
            content_type: self.content_type,
            logical_size: self.logical_size,
        }
    }
}

/// Borrowed object metadata attached to a named track write.
#[derive(Clone, Copy, Debug)]
pub struct TrackObjectInfoSlice<'source> {
    pub name: &'source [u8],
    pub content_type: ContentType,
    pub logical_size: StorageUnits,
}

impl<'source> TrackObjectInfoSlice<'source> {
    #[inline(always)]
    pub fn to_owned(self) -> TrackObjectInfo {
        TrackObjectInfo {
            name: self.name.to_vec(),
            content_type: self.content_type,
            logical_size: self.logical_size,
        }
    }
}

/// Owned key input of a track write. The track's `key_hash` is made from it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub enum KeyInput {
    /// A name, with the content type and logical size of its object.
    Name(TrackObjectInfo),
    /// No name. A large file's file track carries the hash its writer gives.
    Value(Option<Hash>),
    /// The `file_key_hash` of the file track a chunk track belongs to.
    Chunk(Hash),
    /// The keyring track key hash.
    Share(Hash),
}

impl KeyInput {
    #[inline(always)]
    pub fn as_slice(&self) -> KeyInputSlice<'_> {
        match self {
            Self::Name(object) => KeyInputSlice::Name(object.as_slice()),
            Self::Value(key_hash) => KeyInputSlice::Value(*key_hash),
            Self::Chunk(file_key_hash) => KeyInputSlice::Chunk(*file_key_hash),
            Self::Share(key_hash) => KeyInputSlice::Share(*key_hash),
        }
    }
}

/// Borrowed key input of a track write.
#[derive(Clone, Copy, Debug)]
pub enum KeyInputSlice<'source> {
    Name(TrackObjectInfoSlice<'source>),
    Value(Option<Hash>),
    Chunk(Hash),
    Share(Hash),
}

impl<'source> KeyInputSlice<'source> {
    #[inline(always)]
    pub fn to_owned(self) -> KeyInput {
        match self {
            Self::Name(object) => KeyInput::Name(object.to_owned()),
            Self::Value(key_hash) => KeyInput::Value(key_hash),
            Self::Chunk(file_key_hash) => KeyInput::Chunk(file_key_hash),
            Self::Share(key_hash) => KeyInput::Share(key_hash),
        }
    }
}

/// Owned track write envelope.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize, SchemaRead, SchemaWrite))]
pub struct BlobInfo {
    pub key_input: KeyInput,
    pub data: BlobData,
}

impl BlobInfo {
    #[inline(always)]
    pub fn as_slice(&self) -> BlobInfoSlice<'_> {
        BlobInfoSlice {
            key_input: self.key_input.as_slice(),
            data: self.data.as_slice(),
        }
    }
}

/// Borrowed track write envelope.
#[derive(Clone, Copy, Debug)]
pub struct BlobInfoSlice<'source> {
    pub key_input: KeyInputSlice<'source>,
    pub data: BlobDataSlice<'source>,
}

impl<'source> BlobInfoSlice<'source> {
    #[inline(always)]
    pub fn to_owned(self) -> BlobInfo {
        BlobInfo {
            key_input: self.key_input.to_owned(),
            data: self.data.to_owned(),
        }
    }
}

/// Give a write's `key_kind` and `key_hash` from its key input and the track's `value_hash`.
#[inline(always)]
pub fn get_key_hash(key_input: KeyInputSlice<'_>, value_hash: Hash) -> (KeyKind, Hash) {
    match key_input {
        KeyInputSlice::Name(object) => (KeyKind::Name, hash(object.name)),
        KeyInputSlice::Value(None) => (KeyKind::Value, value_hash),
        KeyInputSlice::Value(Some(key_hash)) => (KeyKind::Value, key_hash),
        KeyInputSlice::Chunk(file_key_hash) => (KeyKind::Chunk, file_key_hash),
        KeyInputSlice::Share(key_hash) => (KeyKind::Share, key_hash),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::erasure::MAX_GROUP_SIZE;
    use crate::types::StripeCount;

    fn sample_blob_encoding() -> BlobEncoding {
        BlobEncoding {
            size: StorageUnits::from_bytes(1024),
            commitment: Hash::from([0x22; 32]),
            stripe_size: StorageUnits::from_bytes(128),
            stripe_count: StripeCount(4),
            leaves: [Hash::from([0x33; 32]); MAX_GROUP_SIZE],
        }
    }

    fn sample_object() -> TrackObjectInfo {
        TrackObjectInfo {
            name: b"photos/cat.jpg".to_vec(),
            content_type: ContentType::ImageJpeg,
            logical_size: StorageUnits::from_bytes(1024),
        }
    }

    // a name gives `Name` and the hash of the name, whatever the value is
    #[test]
    fn named_key_hash() {
        let key_input = KeyInput::Name(sample_object());
        let value_hash = Hash::from([0x44; 32]);

        let (key_kind, key_hash) = get_key_hash(key_input.as_slice(), value_hash);

        assert_eq!(key_kind, KeyKind::Name);
        assert_eq!(key_hash, hash(b"photos/cat.jpg"));
    }

    // no key input gives `Value` and the track's `value_hash`, inline or coded
    #[test]
    fn unnamed_key_hash() {
        let inline = BlobData::Inline(b"payload".to_vec());
        let coded = BlobData::Coded(sample_blob_encoding());

        for data in [inline, coded] {
            let value_hash = data.get_hash();

            let (key_kind, key_hash) = get_key_hash(KeyInputSlice::Value(None), value_hash);

            assert_eq!(key_kind, KeyKind::Value);
            assert_eq!(key_hash, value_hash);
        }
    }

    // a hash from the writer is kept as it is, for a file track and a chunk track
    #[test]
    fn given_key_hash() {
        let given = Hash::from([0x55; 32]);
        let value_hash = Hash::from([0x44; 32]);

        let file = get_key_hash(KeyInputSlice::Value(Some(given)), value_hash);
        let chunk = get_key_hash(KeyInputSlice::Chunk(given), value_hash);
        let share = get_key_hash(KeyInputSlice::Share(given), value_hash);

        assert_eq!(file, (KeyKind::Value, given));
        assert_eq!(chunk, (KeyKind::Chunk, given));
        assert_eq!(share, (KeyKind::Share, given));
    }

    #[cfg(feature = "wincode")]
    #[test]
    fn blob_data_wincode() {
        let data = BlobData::Coded(sample_blob_encoding());
        let bytes = wincode::serialize(&data).expect("serialize");
        let recovered: BlobData = wincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(recovered, data);
    }

    // every key input round-trips inside the write envelope
    #[cfg(feature = "wincode")]
    #[test]
    fn envelope_wincode() {
        let key_inputs = [
            KeyInput::Name(sample_object()),
            KeyInput::Value(None),
            KeyInput::Value(Some(Hash::from([0x55; 32]))),
            KeyInput::Chunk(Hash::from([0x66; 32])),
            KeyInput::Share(Hash::from([0x77; 32])),
        ];

        for key_input in key_inputs {
            let blob = BlobInfo {
                key_input,
                data: BlobData::Coded(sample_blob_encoding()),
            };

            let bytes = wincode::serialize(&blob).expect("serialize");
            let recovered: BlobInfo = wincode::deserialize(&bytes).expect("deserialize");
            assert_eq!(recovered, blob);
        }
    }
}
