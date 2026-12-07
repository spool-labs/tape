//! Track protocol types and merkle proofs.

use core::mem::size_of;
use bytemuck::{Pod, Zeroable};
use num_enum::{IntoPrimitive, TryFromPrimitive};

#[cfg(feature = "wincode")]
use core::mem::MaybeUninit;
#[cfg(feature = "wincode")]
use serde::{Deserialize, Serialize};
#[cfg(feature = "wincode")]
use wincode::{
    io::{Reader, Writer},
    ReadResult, SchemaRead, SchemaWrite, WriteResult,
};

use tape_crypto::address::Address;
use tape_crypto::hash::{hashv, Hash};
use tape_crypto::merkle::{MerkleError, MerkleTree};

use crate::spooler::VirtualGroup;
use crate::types::{StorageUnits, TapeNumber, TrackNumber};
use super::archive::TRACK_TREE_HEIGHT;

pub const TRACK_LEAF: &[u8; 8] = b"TRACK\0\0\0";
pub const TRACK_CONTENT: &[u8; 8] = b"CONTENT\0";

#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, IntoPrimitive, TryFromPrimitive)]
pub enum KeyKind {
    /// A string like a file path, or an object name, that identifies a value
    Name = 1,
    /// The track's value, or hash of it, when the track has no name
    Value = 2,
    /// A chunk of a larger object
    Chunk = 3,
    /// A system track where the name or value is not meaningful
    System = 4,
    /// A signed, encrypted keyring track for a shared file or folder
    Share = 5,
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, IntoPrimitive, TryFromPrimitive)]
pub enum ValueKind {
    /// A track whose data travels in a transaction
    Inline = 0,
    /// A track whose data is erasure coded into slices
    Coded = 1,
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, IntoPrimitive, TryFromPrimitive)]
pub enum TrackState {
    /// A track that has been declared by a user, but not yet certified as available
    Registered = 0,
    /// A track that the network has certified as available
    Certified,
    /// A track that has been found to be invalid after registration
    Invalidated,
}

pub struct TrackFlags;

impl TrackFlags {
    pub const NONE: u64 = 0;
    pub const PRIVATE: u64 = 1;
    pub const IMMUTABLE: u64 = 1 << 1;

    const KNOWN: u64 = Self::PRIVATE | Self::IMMUTABLE;

    #[inline(always)]
    pub fn is_known(flags: u64) -> bool {
        flags & !Self::KNOWN == 0
    }

    #[inline(always)]
    pub fn is_private(flags: u64) -> bool {
        flags & Self::PRIVATE != 0
    }

    #[inline(always)]
    pub fn is_immutable(flags: u64) -> bool {
        flags & Self::IMMUTABLE != 0
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Pod, Zeroable)]
#[cfg_attr(feature = "wincode", derive(Serialize, Deserialize))]
pub struct CompressedTrack {
    pub tape: Address,
    pub tape_number: TapeNumber,
    pub track_number: TrackNumber,
    pub size: StorageUnits,
    pub group: VirtualGroup,
    pub key_hash: Hash,
    pub value_hash: Hash,
    pub key_kind: u8,
    pub value_kind: u8,
    pub state: u8,
    pub flags: u8,
    pub reserved: [u8; 4],
}

impl CompressedTrack {
    #[inline(always)]
    pub fn key_kind_enum(&self) -> Option<KeyKind> {
        KeyKind::try_from(self.key_kind).ok()
    }

    #[inline(always)]
    pub fn value_kind_enum(&self) -> Option<ValueKind> {
        ValueKind::try_from(self.value_kind).ok()
    }

    #[inline(always)]
    pub fn state_enum(&self) -> Option<TrackState> {
        TrackState::try_from(self.state).ok()
    }

    #[inline(always)]
    pub fn is_inline(&self) -> bool {
        matches!(self.value_kind_enum(), Some(ValueKind::Inline))
    }

    #[inline(always)]
    pub fn is_coded(&self) -> bool {
        matches!(self.value_kind_enum(), Some(ValueKind::Coded))
    }

    #[inline(always)]
    pub fn is_registered(&self) -> bool {
        matches!(self.state_enum(), Some(TrackState::Registered))
    }

    #[inline(always)]
    pub fn is_certified(&self) -> bool {
        matches!(self.state_enum(), Some(TrackState::Certified))
    }

    #[inline(always)]
    pub fn is_invalidated(&self) -> bool {
        matches!(self.state_enum(), Some(TrackState::Invalidated))
    }

    #[inline(always)]
    pub fn is_private(&self) -> bool {
        TrackFlags::is_private(u64::from(self.flags))
    }

    #[inline(always)]
    pub fn is_immutable(&self) -> bool {
        TrackFlags::is_immutable(u64::from(self.flags))
    }

    /// Return the leaf representation committed to the on-chain `Tape.tracks`
    /// Merkle tree.
    ///
    /// Non-system coded tracks are inserted on-chain as `TrackState::Registered`
    /// by `TrackWrite`, and asynchronous block certification transitions them to
    /// `TrackState::Certified` without mutating the on-chain `Tape` account.
    /// Mapping `Certified -> Registered` for non-system coded tracks reproduces
    /// the exact leaf hashed into `Tape.tracks`.
    #[inline(always)]
    pub fn onchain_leaf(mut self, is_system: bool) -> Self {
        if !is_system && self.is_coded() && self.is_certified() {
            self.state = TrackState::Registered as u8;
        }
        self
    }

    /// Whether this track is readable/visible to clients and gateways.
    ///
    /// Inline tracks are certified immediately on `TrackWrite`. Coded tracks
    /// start `TrackState::Registered` (readable immediately once slices land)
    /// and transition to `TrackState::Certified` via asynchronous block
    /// certification. Invalidated tracks and uncertified inline tracks are
    /// never readable.
    #[inline(always)]
    pub fn is_readable(&self) -> bool {
        self.is_certified() || (self.is_coded() && self.is_registered())
    }

    #[inline(always)]
    pub fn get_hash(&self) -> Hash {
        hashv(&[
            TRACK_LEAF,
            &self.content_address().to_bytes(),
            &self.track_number.pack(),
            &u64::from(self.state).to_le_bytes(),
            &self.group.pack(),
        ])
    }

    #[inline(always)]
    pub fn content_address(&self) -> Hash {
        // A leaf written before `key_kind` existed hashed a `u64` kind here, and keeps its hashes
        let kinds = [self.value_kind, self.key_kind, 0, 0, 0, 0, 0, 0];

        hashv(&[
            TRACK_CONTENT,
            &self.tape.to_bytes(),
            &self.tape_number.pack(),
            &self.key_hash.to_bytes(),
            &kinds,
            &u64::from(self.flags).to_le_bytes(),
            &self.size.pack(),
            &self.value_hash.to_bytes(),
        ])
    }

    #[inline(always)]
    pub fn pack(&self) -> PackedTrack {
        let mut out = [0u8; size_of::<Self>()];
        out.copy_from_slice(bytemuck::bytes_of(self));
        out
    }

    #[inline(always)]
    pub fn unpack(data: PackedTrack) -> Self {
        let mut value = Self::zeroed();
        bytemuck::bytes_of_mut(&mut value).copy_from_slice(&data);
        value
    }
}

#[cfg(feature = "wincode")]
impl SchemaWrite for CompressedTrack {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(size_of::<Self>())
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(&src.pack())?;
        Ok(())
    }
}

#[cfg(feature = "wincode")]
impl<'de> SchemaRead<'de> for CompressedTrack {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<Self::Dst>) -> ReadResult<()> {
        // SAFETY: `PackedTrack` is a byte-aligned repr-specified representation for
        // `CompressedTrack`, and `reader.get_t()` only reads exactly that size.
        let packed: PackedTrack = unsafe { reader.get_t()? };
        dst.write(Self::unpack(packed));
        Ok(())
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Pod, Zeroable)]
pub struct CompressedTrackProof {
    pub state: CompressedTrack,
    pub proof: [Hash; TRACK_TREE_HEIGHT],
}

pub type PackedTrack = [u8; size_of::<CompressedTrack>()];
pub type PackedTrackProof = [u8; size_of::<CompressedTrackProof>()];

impl CompressedTrackProof {
    /// Check the leaf against the tree at `position`, which `TrackArchive::position` gives
    #[inline(always)]
    pub fn verify(
        &self,
        tree: &MerkleTree<TRACK_TREE_HEIGHT>,
        position: u64,
    ) -> Result<Hash, MerkleError> {
        let mut tree = *tree;
        tree.ensure_initialized();

        let track_hash = self.get_leaf_hash()?;
        if tree.verify_hash(position, &self.proof, track_hash)? {
            Ok(track_hash)
        } else {
            Err(MerkleError::InvalidProof)
        }
    }

    /// Hash the leaf for a check against a tree. A leaf with a byte set in `reserved` is refused
    #[inline(always)]
    pub fn get_leaf_hash(&self) -> Result<Hash, MerkleError> {
        // No hash covers `reserved`, so junk there would pass with the leaf
        if u32::from_le_bytes(self.state.reserved) != 0 {
            return Err(MerkleError::InvalidProof);
        }

        Ok(self.state.get_hash())
    }

    #[inline(always)]
    pub fn pack(&self) -> PackedTrackProof {
        let mut out = [0u8; size_of::<Self>()];
        out.copy_from_slice(bytemuck::bytes_of(self));
        out
    }

    #[inline(always)]
    pub fn unpack(data: PackedTrackProof) -> Self {
        let mut value = Self::zeroed();
        bytemuck::bytes_of_mut(&mut value).copy_from_slice(&data);
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The 152-byte leaf gave the hashes with `key_kind` 0, before the field existed.
    // The last two pin `key_kind` as byte 1 of the kinds word.
    const PINNED_LEAVES: [PinnedLeaf; 14] = [
        PinnedLeaf {
            key_kind: 0,
            value_kind: 0,
            flags: 0,
            state: 0,
            content_address: "ab01dde13b8f626b5908eb3a08e7fa628c59c463c8f78a2ade78b7b2b78d6b85",
            leaf_hash: "f85badf78261c07b345cc0059e31fa06796662d52a7f6a4f4cfd02b17f38ba2d",
        },
        PinnedLeaf {
            key_kind: 0,
            value_kind: 0,
            flags: 1,
            state: 0,
            content_address: "e3d7606ca2a26ff2dbcaa9c74a04d3dd318e8dfe3d6f91c8ac00f24668f97ef7",
            leaf_hash: "3df9d25c7647e95bd42b950ec67986a356ce8a1b332417b91e72047402285102",
        },
        PinnedLeaf {
            key_kind: 0,
            value_kind: 0,
            flags: 2,
            state: 0,
            content_address: "91deb958cf050553eb53edd0de0702eaed20e9a37453144cba1092b80f8f62c2",
            leaf_hash: "9155f0ce9030de35295bbea93f36e92fa58d5e910b1dccb0b4d415dab18e51f2",
        },
        PinnedLeaf {
            key_kind: 0,
            value_kind: 0,
            flags: 3,
            state: 0,
            content_address: "f737414719d09d7d00a3d0057d8ed9caa8f8fa99473ef9f5d22e88cf838cd4af",
            leaf_hash: "4d2ef3586919449492d57daaf46701b9698d9c1345b1b0b46bd5dc65a057b5d7",
        },
        PinnedLeaf {
            key_kind: 0,
            value_kind: 0,
            flags: 0,
            state: 1,
            content_address: "ab01dde13b8f626b5908eb3a08e7fa628c59c463c8f78a2ade78b7b2b78d6b85",
            leaf_hash: "7727b4069bb40cc8e1b7fff643c99e0f9777075bdc0c4c1d834bb4e853f489bc",
        },
        PinnedLeaf {
            key_kind: 0,
            value_kind: 0,
            flags: 3,
            state: 2,
            content_address: "f737414719d09d7d00a3d0057d8ed9caa8f8fa99473ef9f5d22e88cf838cd4af",
            leaf_hash: "34b125c1c97659515ed61fec6b586885de61241f05e25b00453f43229b5db594",
        },
        PinnedLeaf {
            key_kind: 0,
            value_kind: 1,
            flags: 0,
            state: 0,
            content_address: "fb4d598add8007b40943f24eda2b3230e4395556cd776a2463bbd16366339fe0",
            leaf_hash: "c4518cfa15bfb90aa2898596056bc2b4e48a39f854502054621132a09e3907e4",
        },
        PinnedLeaf {
            key_kind: 0,
            value_kind: 1,
            flags: 1,
            state: 0,
            content_address: "992652cdba9b28b38d8c3a1cd15f98b7a6e9b349ad38fdb8abc1dcc884f93fcd",
            leaf_hash: "55fea68278a4c149b3bc199d7e5cab120df2212c9bed48c501f31b84756b8571",
        },
        PinnedLeaf {
            key_kind: 0,
            value_kind: 1,
            flags: 2,
            state: 0,
            content_address: "8dd0dd229437c4b1ee9d0829c30bbf3e9bb68a3c0e3c7b8f743e7e0b2e8f966a",
            leaf_hash: "a48e7e3ed277c07e92f8ace8b7dcdeeb478fa65ed33762b20eaa5969721d5598",
        },
        PinnedLeaf {
            key_kind: 0,
            value_kind: 1,
            flags: 3,
            state: 0,
            content_address: "826ff189bef535d621f828565c51bf79af86e50bbf0e75ac7cbb25fa1539282c",
            leaf_hash: "1e824bf20307ef50d90d08837f8433a6e3a3b9f882e2f83537be874650f98086",
        },
        PinnedLeaf {
            key_kind: 0,
            value_kind: 1,
            flags: 0,
            state: 1,
            content_address: "fb4d598add8007b40943f24eda2b3230e4395556cd776a2463bbd16366339fe0",
            leaf_hash: "b42b9eb86fa9f3025566ada150e210605220efc7b8927166cc67a4a8ffbe1fd7",
        },
        PinnedLeaf {
            key_kind: 0,
            value_kind: 1,
            flags: 3,
            state: 2,
            content_address: "826ff189bef535d621f828565c51bf79af86e50bbf0e75ac7cbb25fa1539282c",
            leaf_hash: "7c4ba029ed6e7dce79a9f081acf91518de1c6c2885901b3df119a6bb885ff4ae",
        },
        PinnedLeaf {
            key_kind: 1,
            value_kind: 0,
            flags: 0,
            state: 0,
            content_address: "81ec1b2fbc2c403d47ec8e67f055ca5de1bf3912352d4c620cd82b2fe1d3e69b",
            leaf_hash: "59111e63fcac94dc559d2719eb1b156c1c70b0520f17fd9f6dce6ebc72f2df24",
        },
        PinnedLeaf {
            key_kind: 3,
            value_kind: 1,
            flags: 0,
            state: 0,
            content_address: "f2e228ff21913820314a8c014dedad5f7f097f120ddfc88ae10f9c5fa88af975",
            leaf_hash: "8ac2d79046a0e607e8652da22649e590a3f736d06b1d41a2a1c91d8083fa47b6",
        },
    ];

    struct PinnedLeaf {
        key_kind: u8,
        value_kind: u8,
        flags: u8,
        state: u8,
        content_address: &'static str,
        leaf_hash: &'static str,
    }

    fn pinned_track(pinned: &PinnedLeaf) -> CompressedTrack {
        CompressedTrack {
            tape: Address::new([0x11; 32]),
            tape_number: TapeNumber(5),
            track_number: TrackNumber(7),
            size: StorageUnits::from_bytes(4096),
            group: VirtualGroup(3),
            key_hash: Hash([0x22; 32]),
            value_hash: Hash([0x33; 32]),
            key_kind: pinned.key_kind,
            value_kind: pinned.value_kind,
            state: pinned.state,
            flags: pinned.flags,
            reserved: [0; 4],
        }
    }

    fn to_hex(hash: Hash) -> String {
        let mut out = String::new();
        for byte in hash.to_bytes() {
            out.push_str(&format!("{byte:02x}"));
        }
        out
    }

    fn public_track() -> CompressedTrack {
        CompressedTrack {
            tape: Address::new_unique(),
            tape_number: TapeNumber(5),
            track_number: TrackNumber(7),
            size: StorageUnits::from_bytes(4096),
            group: VirtualGroup(3),
            key_hash: Hash::new_unique(),
            value_hash: Hash::new_unique(),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Registered as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
        }
    }

    // a zeroed leaf reads as a public track
    #[test]
    fn zeroed_is_public() {
        let track = CompressedTrack::zeroed();

        assert_eq!(u64::from(track.flags), TrackFlags::NONE);
        assert!(!track.is_private());
    }

    // flags are committed by the leaf hash
    #[test]
    fn flags_in_hash() {
        let public = public_track();
        let mut private = public;
        private.flags = TrackFlags::PRIVATE as u8;

        assert_ne!(public.get_hash(), private.get_hash());
        assert!(private.is_private());
    }

    // track_number is committed by the leaf hash, so two tracks with the same content differ in it
    #[test]
    fn number_in_hash() {
        let track = public_track();
        let rewritten = CompressedTrack { track_number: TrackNumber(4), ..track };

        assert_eq!(track.content_address(), rewritten.content_address());
        assert_ne!(track.get_hash(), rewritten.get_hash());
    }

    // only the private flag makes a track private
    #[test]
    fn unknown_flag_stays_public() {
        let mut track = public_track();
        track.flags = 1 << 7;

        assert!(!TrackFlags::is_known(u64::from(track.flags)));
        assert!(!track.is_private());
        assert!(!track.is_immutable());
    }

    // the two flags are known bits and each one sets only itself
    #[test]
    fn immutable_flag() {
        let mut track = public_track();
        track.flags = TrackFlags::IMMUTABLE as u8;

        assert!(TrackFlags::is_known(TrackFlags::PRIVATE | TrackFlags::IMMUTABLE));
        assert!(track.is_immutable());
        assert!(!track.is_private());
        assert!(!public_track().is_immutable());
    }

    // where a track sits and how far it got leave its content address alone
    #[test]
    fn content_address_ignores_position() {
        let track = public_track();

        let certified = CompressedTrack { state: TrackState::Certified as u8, ..track };
        let moved = CompressedTrack { group: VirtualGroup(9), ..track };
        let rewritten = CompressedTrack { track_number: TrackNumber(4), ..track };

        assert_eq!(track.content_address(), certified.content_address());
        assert_eq!(track.content_address(), moved.content_address());
        assert_eq!(track.content_address(), rewritten.content_address());
    }

    // every field that says what a track holds moves its content address
    #[test]
    fn content_address_covers_content() {
        let track = public_track();

        let changed = [
            CompressedTrack { tape: Address::new_unique(), ..track },
            CompressedTrack { tape_number: TapeNumber(6), ..track },
            CompressedTrack { key_hash: Hash::new_unique(), ..track },
            CompressedTrack { value_kind: ValueKind::Inline as u8, ..track },
            CompressedTrack { flags: TrackFlags::PRIVATE as u8, ..track },
            CompressedTrack { flags: TrackFlags::IMMUTABLE as u8, ..track },
            CompressedTrack { size: StorageUnits::from_bytes(4097), ..track },
            CompressedTrack { value_hash: Hash::new_unique(), ..track },
        ];

        for other in changed {
            assert_ne!(track.content_address(), other.content_address());
        }
    }

    // a leaf's key kind is part of its content address
    #[test]
    fn key_kind_in_address() {
        let unset = pinned_track(&PINNED_LEAVES[0]);

        for key_kind in [KeyKind::Name, KeyKind::Value, KeyKind::Chunk, KeyKind::Share] {
            let track = CompressedTrack { key_kind: key_kind as u8, ..unset };

            assert_eq!(track.key_kind_enum(), Some(key_kind));
            assert_ne!(track.content_address(), unset.content_address());
            assert_ne!(track.get_hash(), unset.get_hash());
        }
    }

    // a leaf written before `key_kind` existed keeps its content address and its
    // leaf hash, and a leaf with `key_kind` set hashes it as byte 1 of the kinds word
    #[test]
    fn pinned_hashes() {
        for pinned in &PINNED_LEAVES {
            let track = pinned_track(pinned);

            assert_eq!(to_hex(track.content_address()), pinned.content_address);
            assert_eq!(to_hex(track.get_hash()), pinned.leaf_hash);
        }
    }

    // packing round-trips every field
    #[test]
    fn pack_roundtrip() {
        let mut track = public_track();
        track.flags = TrackFlags::PRIVATE as u8;

        let restored = CompressedTrack::unpack(track.pack());

        assert_eq!(track, restored);
    }

    #[test]
    fn onchain_leaf_and_readability() {
        let registered_coded = public_track();
        assert!(registered_coded.is_readable());
        assert_eq!(registered_coded.onchain_leaf(false), registered_coded);

        let certified_coded = CompressedTrack {
            state: TrackState::Certified as u8,
            ..registered_coded
        };
        assert!(certified_coded.is_readable());
        assert_eq!(certified_coded.onchain_leaf(false), registered_coded);
        assert_eq!(certified_coded.onchain_leaf(true), certified_coded);

        let invalidated_coded = CompressedTrack {
            state: TrackState::Invalidated as u8,
            ..registered_coded
        };
        assert!(!invalidated_coded.is_readable());
        assert_eq!(invalidated_coded.onchain_leaf(false), invalidated_coded);

        let registered_inline = CompressedTrack {
            value_kind: ValueKind::Inline as u8,
            ..registered_coded
        };
        assert!(!registered_inline.is_readable());

        let certified_inline = CompressedTrack {
            state: TrackState::Certified as u8,
            ..registered_inline
        };
        assert!(certified_inline.is_readable());
        assert_eq!(certified_inline.onchain_leaf(false), certified_inline);
    }
}
