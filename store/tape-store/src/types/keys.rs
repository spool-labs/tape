//! Key types with big-endian encoding for proper lexicographic sorting
//!
//! All composite keys use big-endian encoding so a byte-ordered column walks
//! them in numeric order:
//! - EpochKey: epoch BE (8 bytes)
//! - UnitKey: empty (0 bytes)
//! - SliceKey: (spool_id BE, track_address) (34 bytes)
//! - TrackLookupKey: (tape, tape_number BE, track_number BE) (48 bytes)
//! - RemovalKey: (tape, tape_number BE, epoch BE) (48 bytes)
//! - SnapshotArtifactKey: (epoch BE, group BE, chunk BE) (24 bytes)
//! - BlockKey: (epoch BE, group BE, block_id) (48 bytes)
//! - BlockTurnKey: (epoch BE, group BE, turn BE) (24 bytes)
//! - MissingTrackKey: (position, origin, virtual group BE, track) (36 bytes)
//! - SpoolStateKey: (position, virtual group BE) (3 bytes)
//! - OwnerKey: (epoch BE, stored spool BE) (10 bytes)
//! - TrackGroupKey: (virtual group BE, track) (34 bytes)
//! - UncertifiedTrackKey: (registered_epoch BE, track) (40 bytes)
//! - ShareKey: (tape, reader, key_hash) (96 bytes)
//! - ShareByReaderKey: (reader, tape, key_hash) (96 bytes)

use std::mem::MaybeUninit;

use serde::{Deserialize, Serialize};
use tape_core::erasure::leaf_position;
use tape_core::spooler::{GroupIndex, VirtualGroup};
use tape_core::types::{EpochNumber, SpoolIndex, TapeNumber, TrackNumber};
use tape_crypto::address::Address;
use tape_crypto::Hash;
use tape_recover::track::TrackOrigin;
use wincode::error::write_length_encoding_overflow;
use wincode::{
    io::{Reader, Writer},
    ReadResult, SchemaRead, SchemaWrite, WriteResult,
};

use crate::error::TapeStoreError;

/// A spool's two key bytes, or nothing for an index two bytes can't hold.
///
/// Two bytes cover 3,276 groups of MAX_GROUP_SIZE spools. A spool past that
/// would wrap onto another group's keys, so every key refuses it.
fn spool_key(spool: SpoolIndex) -> Option<[u8; 2]> {
    u16::try_from(spool.as_u64()).ok().map(u16::to_be_bytes)
}

fn encoded_spool(spool: SpoolIndex) -> WriteResult<[u8; 2]> {
    spool_key(spool).ok_or(write_length_encoding_overflow("spool index past the two-byte key"))
}

fn spool_prefix_bytes(spool: SpoolIndex) -> Result<[u8; 2], TapeStoreError> {
    spool_key(spool).ok_or(TapeStoreError::SpoolKeyOverflow(spool))
}

/// Key for epoch-indexed data (8 bytes)
///
/// Format: [epoch BE 8 bytes]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EpochKey(pub u64);

impl EpochKey {
    pub const SIZE: usize = 8;

    pub fn new(epoch: u64) -> Self {
        Self(epoch)
    }
}

impl SchemaWrite for EpochKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        let bytes = src.0.to_be_bytes();
        writer.write_exact(&bytes)?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for EpochKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<EpochKey>) -> ReadResult<()> {
        let bytes: [u8; 8] = unsafe { reader.get_t()? };
        let epoch = u64::from_be_bytes(bytes);
        dst.write(EpochKey(epoch));
        Ok(())
    }
}

/// Singleton key (0 bytes) for entries that have exactly one value
///
/// Used for sync_cursor and similar singleton values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct UnitKey;

impl UnitKey {
    pub const SIZE: usize = 0;
}

impl SchemaWrite for UnitKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(_writer: &mut Writer, _src: &Self::Src) -> WriteResult<()> {
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for UnitKey {
    type Dst = Self;

    fn read(_reader: &mut Reader<'de>, dst: &mut MaybeUninit<UnitKey>) -> ReadResult<()> {
        dst.write(UnitKey);
        Ok(())
    }
}

/// Key for slice data (34 bytes)
///
/// Format: [spool_id BE 2 bytes][track_address 32 bytes]
///
/// Spool-first ordering enables efficient prefix iteration by spool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SliceKey {
    pub spool_id: SpoolIndex,
    pub track_address: Address,
}

impl SliceKey {
    pub const SIZE: usize = 34;

    pub fn new(spool_id: SpoolIndex, track_address: Address) -> Self {
        Self {
            spool_id,
            track_address,
        }
    }

    /// Create prefix bytes for spool-based iteration
    pub fn spool_prefix(spool_id: SpoolIndex) -> Result<[u8; 2], TapeStoreError> {
        spool_prefix_bytes(spool_id)
    }

    /// Byte range `[start, end)` covering every slice key for this spool, for a
    /// range delete or scan. `end` is `None` when the spool prefix is the maximum
    /// (`u16::MAX`) and so has no 2-byte exclusive successor.
    pub fn spool_key_range(
        spool_id: SpoolIndex,
    ) -> Result<([u8; 2], Option<[u8; 2]>), TapeStoreError> {
        let start = spool_prefix_bytes(spool_id)?;
        let end = u16::from_be_bytes(start).checked_add(1).map(u16::to_be_bytes);
        Ok((start, end))
    }
}

/// Key for tape-local ordered track lookup (48 bytes).
///
/// Format: [tape 32 bytes][tape_number BE 8 bytes][track_number BE 8 bytes]
///
/// Tape-first ordering enables efficient prefix iteration by tape, while
/// track_number ordering enables ordered tape scans for list/proof generation.
/// A tape reserved again at its old address has a new tape number, so its
/// entries sit apart from the old tape's. The address comes first, so a wrong
/// or repeated tape number never reaches another tape's entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TrackLookupKey {
    pub tape: Address,
    pub tape_number: TapeNumber,
    pub track_number: TrackNumber,
}

impl TrackLookupKey {
    pub const SIZE: usize = 48;

    pub fn new(tape: Address, tape_number: TapeNumber, track_number: TrackNumber) -> Self {
        Self {
            tape,
            tape_number,
            track_number,
        }
    }

    /// Create prefix bytes for iteration over one tape's entries.
    pub fn tape_prefix(tape: Address, tape_number: TapeNumber) -> [u8; 40] {
        let mut prefix = [0u8; 40];
        prefix[..32].copy_from_slice(&tape.to_bytes());
        prefix[32..].copy_from_slice(&tape_number.0.to_be_bytes());
        prefix
    }
}

impl SchemaWrite for TrackLookupKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(src.tape.as_ref())?;
        writer.write_exact(&src.tape_number.0.to_be_bytes())?;
        writer.write_exact(&src.track_number.0.to_be_bytes())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for TrackLookupKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<TrackLookupKey>) -> ReadResult<()> {
        let tape: [u8; 32] = unsafe { reader.get_t()? };
        let tape_number: [u8; 8] = unsafe { reader.get_t()? };
        let track_number: [u8; 8] = unsafe { reader.get_t()? };
        dst.write(TrackLookupKey {
            tape: Address::from(tape),
            tape_number: TapeNumber(u64::from_be_bytes(tape_number)),
            track_number: TrackNumber(u64::from_be_bytes(track_number)),
        });
        Ok(())
    }
}

/// Key for primary on-chain share storage (96 bytes).
///
/// Format: `[tape 32 bytes][reader 32 bytes][key_hash 32 bytes]`
///
/// Supports 32-byte prefix scans by `tape` and 64-byte prefix scans by `(tape, reader)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ShareKey {
    pub tape: Address,
    pub reader: Address,
    pub key_hash: Hash,
}

impl ShareKey {
    pub const SIZE: usize = 96;

    pub fn new(tape: Address, reader: Address, key_hash: Hash) -> Self {
        Self {
            tape,
            reader,
            key_hash,
        }
    }

    /// 32-byte prefix for scanning every share on `tape`.
    pub fn tape_prefix(tape: Address) -> [u8; 32] {
        tape.to_bytes()
    }

    /// 64-byte prefix for scanning every share granted to `reader` on `tape`.
    pub fn tape_reader_prefix(tape: Address, reader: Address) -> [u8; 64] {
        let mut prefix = [0u8; 64];
        prefix[..32].copy_from_slice(&tape.to_bytes());
        prefix[32..].copy_from_slice(&reader.to_bytes());
        prefix
    }

    /// Corresponding key in the `share_by_reader` secondary index.
    pub fn by_reader(&self) -> ShareByReaderKey {
        ShareByReaderKey::new(self.reader, self.tape, self.key_hash)
    }
}

impl SchemaWrite for ShareKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(src.tape.as_ref())?;
        writer.write_exact(src.reader.as_ref())?;
        writer.write_exact(src.key_hash.as_ref())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for ShareKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<ShareKey>) -> ReadResult<()> {
        let tape: [u8; 32] = unsafe { reader.get_t()? };
        let share_reader: [u8; 32] = unsafe { reader.get_t()? };
        let key_hash: [u8; 32] = unsafe { reader.get_t()? };
        dst.write(ShareKey {
            tape: Address::from(tape),
            reader: Address::from(share_reader),
            key_hash: Hash::from(key_hash),
        });
        Ok(())
    }
}

/// Key for secondary on-chain share index by reader (96 bytes).
///
/// Format: `[reader 32 bytes][tape 32 bytes][key_hash 32 bytes]`
///
/// Supports 32-byte prefix scans by `reader`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ShareByReaderKey {
    pub reader: Address,
    pub tape: Address,
    pub key_hash: Hash,
}

impl ShareByReaderKey {
    pub const SIZE: usize = 96;

    pub fn new(reader: Address, tape: Address, key_hash: Hash) -> Self {
        Self {
            reader,
            tape,
            key_hash,
        }
    }

    /// 32-byte prefix for scanning every share granted to `reader`.
    pub fn reader_prefix(reader: Address) -> [u8; 32] {
        reader.to_bytes()
    }

    /// Corresponding primary key in `share`.
    pub fn to_share_key(&self) -> ShareKey {
        ShareKey::new(self.tape, self.reader, self.key_hash)
    }
}

impl SchemaWrite for ShareByReaderKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(src.reader.as_ref())?;
        writer.write_exact(src.tape.as_ref())?;
        writer.write_exact(src.key_hash.as_ref())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for ShareByReaderKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<ShareByReaderKey>) -> ReadResult<()> {
        let share_reader: [u8; 32] = unsafe { reader.get_t()? };
        let tape: [u8; 32] = unsafe { reader.get_t()? };
        let key_hash: [u8; 32] = unsafe { reader.get_t()? };
        dst.write(ShareByReaderKey {
            reader: Address::from(share_reader),
            tape: Address::from(tape),
            key_hash: Hash::from(key_hash),
        });
        Ok(())
    }
}

/// Key for one tape's removals in one epoch (48 bytes).
///
/// Format: [tape 32 bytes][tape_number BE 8 bytes][epoch BE 8 bytes]
///
/// A close or a rewind removes every track of a tape at once. The address
/// comes first, as in `TrackLookupKey`, so a wrong or repeated tape number
/// never reaches another tape's entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RemovalKey {
    pub tape: Address,
    pub tape_number: TapeNumber,
    pub epoch: EpochNumber,
}

impl RemovalKey {
    pub const SIZE: usize = 48;

    pub fn new(tape: Address, tape_number: TapeNumber, epoch: EpochNumber) -> Self {
        Self {
            tape,
            tape_number,
            epoch,
        }
    }
}

impl SchemaWrite for RemovalKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(src.tape.as_ref())?;
        writer.write_exact(&src.tape_number.0.to_be_bytes())?;
        writer.write_exact(&src.epoch.0.to_be_bytes())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for RemovalKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<RemovalKey>) -> ReadResult<()> {
        let tape: [u8; 32] = unsafe { reader.get_t()? };
        let tape_number: [u8; 8] = unsafe { reader.get_t()? };
        let epoch: [u8; 8] = unsafe { reader.get_t()? };
        dst.write(RemovalKey {
            tape: Address::from(tape),
            tape_number: TapeNumber(u64::from_be_bytes(tape_number)),
            epoch: EpochNumber(u64::from_be_bytes(epoch)),
        });
        Ok(())
    }
}

impl SchemaWrite for SliceKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(&encoded_spool(src.spool_id)?)?;
        writer.write_exact(src.track_address.as_ref())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for SliceKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<SliceKey>) -> ReadResult<()> {
        let spool_bytes: [u8; 2] = unsafe { reader.get_t()? };
        let track_bytes: [u8; 32] = unsafe { reader.get_t()? };
        let spool_id = u16::from_be_bytes(spool_bytes);
        dst.write(SliceKey {
            spool_id: SpoolIndex(spool_id as u64),
            track_address: Address::from(track_bytes),
        });
        Ok(())
    }
}

/// Key for per-chunk snapshot build artifacts (24 bytes)
///
/// Format: [epoch BE 8 bytes][group BE 8 bytes][chunk BE 8 bytes]
///
/// Enables:
/// - Prefix scan by epoch (8 bytes)
/// - Prefix scan by (epoch, group) (16 bytes)
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SnapshotArtifactKey {
    pub epoch: u64,
    pub group: u64,
    pub chunk: u64,
}

impl SnapshotArtifactKey {
    pub const SIZE: usize = 24;

    pub fn new(epoch: u64, group: u64, chunk: u64) -> Self {
        Self { epoch, group, chunk }
    }

    pub fn epoch_prefix(epoch: u64) -> [u8; 8] {
        epoch.to_be_bytes()
    }

    pub fn group_prefix(epoch: u64, group: u64) -> [u8; 16] {
        let mut buf = [0u8; 16];
        buf[0..8].copy_from_slice(&epoch.to_be_bytes());
        buf[8..16].copy_from_slice(&group.to_be_bytes());
        buf
    }
}

impl SchemaWrite for SnapshotArtifactKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(&src.epoch.to_be_bytes())?;
        writer.write_exact(&src.group.to_be_bytes())?;
        writer.write_exact(&src.chunk.to_be_bytes())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for SnapshotArtifactKey {
    type Dst = Self;

    fn read(
        reader: &mut Reader<'de>,
        dst: &mut MaybeUninit<SnapshotArtifactKey>,
    ) -> ReadResult<()> {
        let epoch_bytes: [u8; 8] = unsafe { reader.get_t()? };
        let group_bytes: [u8; 8] = unsafe { reader.get_t()? };
        let chunk_bytes: [u8; 8] = unsafe { reader.get_t()? };
        dst.write(SnapshotArtifactKey {
            epoch: u64::from_be_bytes(epoch_bytes),
            group: u64::from_be_bytes(group_bytes),
            chunk: u64::from_be_bytes(chunk_bytes),
        });
        Ok(())
    }
}

/// Key for certification block proposals (48 bytes).
///
/// Format: `[epoch BE 8 bytes][group BE 8 bytes][block_id 32 bytes]`
///
/// Enables:
/// - Prefix scan / prune by epoch (8 bytes)
/// - Prefix scan by `(epoch, group)` (16 bytes)
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BlockKey {
    pub epoch: EpochNumber,
    pub group: GroupIndex,
    pub block_id: Hash,
}

impl BlockKey {
    pub const SIZE: usize = 48;
    pub const EPOCH_PREFIX_SIZE: usize = 8;
    pub const GROUP_PREFIX_SIZE: usize = 16;

    pub fn new(epoch: EpochNumber, group: GroupIndex, block_id: Hash) -> Self {
        Self {
            epoch,
            group,
            block_id,
        }
    }

    pub fn epoch_prefix(epoch: EpochNumber) -> [u8; Self::EPOCH_PREFIX_SIZE] {
        epoch.as_u64().to_be_bytes()
    }

    pub fn group_prefix(epoch: EpochNumber, group: GroupIndex) -> [u8; Self::GROUP_PREFIX_SIZE] {
        let mut buf = [0u8; Self::GROUP_PREFIX_SIZE];
        buf[0..8].copy_from_slice(&epoch.as_u64().to_be_bytes());
        buf[8..16].copy_from_slice(&group.0.to_be_bytes());
        buf
    }
}

impl SchemaWrite for BlockKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(&src.epoch.as_u64().to_be_bytes())?;
        writer.write_exact(&src.group.0.to_be_bytes())?;
        writer.write_exact(src.block_id.as_ref())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for BlockKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<BlockKey>) -> ReadResult<()> {
        let epoch_bytes: [u8; 8] = unsafe { reader.get_t()? };
        let group_bytes: [u8; 8] = unsafe { reader.get_t()? };
        let id_bytes: [u8; 32] = unsafe { reader.get_t()? };
        dst.write(BlockKey {
            epoch: EpochNumber(u64::from_be_bytes(epoch_bytes)),
            group: GroupIndex(u64::from_be_bytes(group_bytes)),
            block_id: Hash::from(id_bytes),
        });
        Ok(())
    }
}

/// Key for per-turn block equivocation index (24 bytes).
///
/// Format: `[epoch BE 8 bytes][group BE 8 bytes][turn BE 8 bytes]`
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BlockTurnKey {
    pub epoch: EpochNumber,
    pub group: GroupIndex,
    pub turn: u64,
}

impl BlockTurnKey {
    pub const SIZE: usize = 24;
    pub const EPOCH_PREFIX_SIZE: usize = 8;
    pub const GROUP_PREFIX_SIZE: usize = 16;

    pub fn new(epoch: EpochNumber, group: GroupIndex, turn: u64) -> Self {
        Self { epoch, group, turn }
    }

    pub fn epoch_prefix(epoch: EpochNumber) -> [u8; Self::EPOCH_PREFIX_SIZE] {
        epoch.as_u64().to_be_bytes()
    }

    pub fn group_prefix(epoch: EpochNumber, group: GroupIndex) -> [u8; Self::GROUP_PREFIX_SIZE] {
        let mut buf = [0u8; Self::GROUP_PREFIX_SIZE];
        buf[0..8].copy_from_slice(&epoch.as_u64().to_be_bytes());
        buf[8..16].copy_from_slice(&group.0.to_be_bytes());
        buf
    }
}

impl SchemaWrite for BlockTurnKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(&src.epoch.as_u64().to_be_bytes())?;
        writer.write_exact(&src.group.0.to_be_bytes())?;
        writer.write_exact(&src.turn.to_be_bytes())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for BlockTurnKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<BlockTurnKey>) -> ReadResult<()> {
        let epoch_bytes: [u8; 8] = unsafe { reader.get_t()? };
        let group_bytes: [u8; 8] = unsafe { reader.get_t()? };
        let turn_bytes: [u8; 8] = unsafe { reader.get_t()? };
        dst.write(BlockTurnKey {
            epoch: EpochNumber(u64::from_be_bytes(epoch_bytes)),
            group: GroupIndex(u64::from_be_bytes(group_bytes)),
            turn: u64::from_be_bytes(turn_bytes),
        });
        Ok(())
    }
}

/// Key for event log entries (20 bytes)
///
/// Format: [epoch BE 8 bytes][slot BE 8 bytes][seq BE 4 bytes]
///
/// This enables:
/// - Prefix scan by epoch (first 8 bytes)
/// - Ordered iteration by (slot, sequence) within an epoch
/// - Efficient deletion of all events for an epoch
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EventLogKey {
    pub epoch: u64,
    pub slot: u64,
    pub seq: u32,
}

impl EventLogKey {
    pub const SIZE: usize = 20;

    pub fn new(epoch: u64, slot: u64, seq: u32) -> Self {
        Self { epoch, slot, seq }
    }

    /// Create prefix bytes for epoch-based iteration (first 8 bytes).
    pub fn epoch_prefix(epoch: u64) -> [u8; 8] {
        epoch.to_be_bytes()
    }
}

impl SchemaWrite for EventLogKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(&src.epoch.to_be_bytes())?;
        writer.write_exact(&src.slot.to_be_bytes())?;
        writer.write_exact(&src.seq.to_be_bytes())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for EventLogKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<EventLogKey>) -> ReadResult<()> {
        let epoch_bytes: [u8; 8] = unsafe { reader.get_t()? };
        let slot_bytes: [u8; 8] = unsafe { reader.get_t()? };
        let seq_bytes: [u8; 4] = unsafe { reader.get_t()? };
        dst.write(EventLogKey {
            epoch: u64::from_be_bytes(epoch_bytes),
            slot: u64::from_be_bytes(slot_bytes),
            seq: u32::from_be_bytes(seq_bytes),
        });
        Ok(())
    }
}

/// Key for the per-bucket object listing index (variable length).
///
/// Format: `[bucket 32 bytes][name raw bytes]`. The bucket is a fixed 32-byte
/// prefix so per-bucket prefix scans work; the name is written as raw trailing
/// bytes (no length prefix) so keys sort in lexicographic name order — exactly
/// S3 `ListObjects` ordering.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ObjectListKey {
    pub bucket: Address,
    pub name: Vec<u8>,
}

impl ObjectListKey {
    pub fn new(bucket: Address, name: impl Into<Vec<u8>>) -> Self {
        Self {
            bucket,
            name: name.into(),
        }
    }

    /// Prefix bytes for per-bucket iteration (32 bytes).
    pub fn bucket_prefix(bucket: Address) -> [u8; 32] {
        bucket.to_bytes()
    }
}

impl SchemaWrite for ObjectListKey {
    type Src = Self;

    fn size_of(src: &Self::Src) -> WriteResult<usize> {
        Ok(32 + src.name.len())
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(src.bucket.as_ref())?;
        writer.write_exact(&src.name)?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for ObjectListKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<ObjectListKey>) -> ReadResult<()> {
        let bucket: [u8; 32] = unsafe { reader.get_t()? };
        let remaining = reader.as_slice().len();
        let name = reader.read_borrowed(remaining)?.to_vec();
        dst.write(ObjectListKey {
            bucket: Address::from(bucket),
            name,
        });
        Ok(())
    }
}

/// Key for the append-only write-authorization audit log (16 bytes).
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct AuditKey {
    /// Unsigned unix timestamp (seconds) the authorization decision was logged at.
    pub timestamp: u64,
    /// Process-monotonic sequence number; makes every key unique and orders
    /// decisions logged in the same instant by the order they were recorded.
    pub sequence: u64,
}

impl AuditKey {
    /// Encoded size of the key in bytes.
    pub const SIZE: usize = 16;

    /// Create an audit key for `timestamp` and monotonic `sequence`.
    pub fn new(timestamp: u64, sequence: u64) -> Self {
        Self { timestamp, sequence }
    }

    /// Prefix bytes for scanning all entries logged at `timestamp` (8 bytes).
    pub fn timestamp_prefix(timestamp: u64) -> [u8; 8] {
        timestamp.to_be_bytes()
    }
}

impl SchemaWrite for AuditKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(&src.timestamp.to_be_bytes())?;
        writer.write_exact(&src.sequence.to_be_bytes())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for AuditKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<AuditKey>) -> ReadResult<()> {
        // SAFETY: get_t reads a fixed 8-byte array for the Pod timestamp field; the key is a
        // known fixed width, so the source buffer is guaranteed to hold these bytes.
        let timestamp_bytes: [u8; 8] = unsafe { reader.get_t()? };
        // SAFETY: get_t reads a fixed 8-byte array for the Pod sequence field; the remaining
        // buffer is a known fixed width.
        let sequence_bytes: [u8; 8] = unsafe { reader.get_t()? };
        dst.write(AuditKey {
            timestamp: u64::from_be_bytes(timestamp_bytes),
            sequence: u64::from_be_bytes(sequence_bytes),
        });
        Ok(())
    }
}

/// Key for the ordered write-authorization policy ruleset (12 bytes).
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct PolicyRuleKey {
    /// Evaluation priority; a lower value sorts (and is listed) first.
    pub priority: u32,
    /// Stable rule identifier disambiguating rules that share a priority.
    pub id: u64,
}

impl PolicyRuleKey {
    /// Encoded size of the key in bytes.
    pub const SIZE: usize = 12;

    /// Create a policy-rule key for `priority` and rule `id`.
    pub fn new(priority: u32, id: u64) -> Self {
        Self { priority, id }
    }
}

impl SchemaWrite for PolicyRuleKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(&src.priority.to_be_bytes())?;
        writer.write_exact(&src.id.to_be_bytes())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for PolicyRuleKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<PolicyRuleKey>) -> ReadResult<()> {
        // SAFETY: get_t reads a fixed 4-byte array for the Pod priority field; the key is a
        // known fixed width, so the source buffer is guaranteed to hold these bytes.
        let priority_bytes: [u8; 4] = unsafe { reader.get_t()? };
        // SAFETY: get_t reads a fixed 8-byte array for the Pod id field; the remaining buffer
        // is a known fixed width.
        let id_bytes: [u8; 8] = unsafe { reader.get_t()? };
        dst.write(PolicyRuleKey {
            priority: u32::from_be_bytes(priority_bytes),
            id: u64::from_be_bytes(id_bytes),
        });
        Ok(())
    }
}

/// Key for an outstanding accounting-ledger reservation (48 bytes).
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct LedgerReservationKey {
    /// Unix time (seconds) the reservation was created; orders the TTL sweep.
    pub created_at: i64,
    /// Principal that owns the reservation.
    pub principal: Address,
    /// Per-principal sequence number disambiguating reservations created in the same second.
    pub sequence: u64,
}

impl LedgerReservationKey {
    /// Encoded size of the key in bytes.
    pub const SIZE: usize = 48;

    /// Create a reservation key for `created_at`, `principal`, and per-principal `sequence`.
    pub fn new(created_at: i64, principal: Address, sequence: u64) -> Self {
        Self {
            created_at,
            principal,
            sequence,
        }
    }
}

impl SchemaWrite for LedgerReservationKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        // Clamp defensively so a stray non-positive timestamp still encodes to an
        // ordered (non-wrapping) key.
        writer.write_exact(&(src.created_at.max(0) as u64).to_be_bytes())?;
        writer.write_exact(src.principal.as_ref())?;
        writer.write_exact(&src.sequence.to_be_bytes())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for LedgerReservationKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<LedgerReservationKey>) -> ReadResult<()> {
        // SAFETY: get_t reads a fixed 8-byte array for the Pod created_at field; the key is a
        // known fixed width, so the source buffer is guaranteed to hold these bytes.
        let created_bytes: [u8; 8] = unsafe { reader.get_t()? };
        // SAFETY: get_t reads a fixed 32-byte array for the Pod principal address; the
        // remaining buffer is a known fixed width.
        let principal: [u8; 32] = unsafe { reader.get_t()? };
        // SAFETY: get_t reads a fixed 8-byte array for the Pod sequence field; the remaining
        // buffer is a known fixed width.
        let sequence_bytes: [u8; 8] = unsafe { reader.get_t()? };
        dst.write(LedgerReservationKey {
            created_at: u64::from_be_bytes(created_bytes) as i64,
            principal: Address::from(principal),
            sequence: u64::from_be_bytes(sequence_bytes),
        });
        Ok(())
    }
}

/// Key for one queued S3 write: the tape address then the object key bytes, so one bucket scans together.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct PendingWriteKey {
    /// Bucket tape the write lands on.
    pub tape: Address,
    /// Object key, the on-chain track name.
    pub key: Vec<u8>,
}

impl PendingWriteKey {
    /// Create a queue key for `tape` and object `key`.
    pub fn new(tape: Address, key: Vec<u8>) -> Self {
        Self { tape, key }
    }

    /// Prefix bytes for scanning one tape's queue (32 bytes).
    pub fn tape_prefix(tape: Address) -> [u8; 32] {
        tape.to_bytes()
    }
}

impl SchemaWrite for PendingWriteKey {
    type Src = Self;

    fn size_of(src: &Self::Src) -> WriteResult<usize> {
        Ok(32 + src.key.len())
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(src.tape.as_ref())?;
        writer.write_exact(&src.key)?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for PendingWriteKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<PendingWriteKey>) -> ReadResult<()> {
        // SAFETY: get_t reads a fixed 32-byte array for the Pod tape address; the
        // key's leading field is that known fixed width.
        let tape: [u8; 32] = unsafe { reader.get_t()? };
        let remaining = reader.as_slice().len();
        let key = reader.read_borrowed(remaining)?.to_vec();
        dst.write(PendingWriteKey {
            tape: Address::from(tape),
            key,
        });
        Ok(())
    }
}

/// Key for one stored chunk of a queued object payload.
///
/// Format: `[tape 32 bytes][key_len BE 4 bytes][key bytes][chunk_index BE 4 bytes]`.
/// A payload is split across chunks so no stored value has to fit one store
/// segment. The leading tape keeps a whole-bucket scan working, and the length
/// prefix keeps one object's chunk scan out of the chunks of a key it is a
/// prefix of.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct PendingWriteChunkKey {
    /// Bucket tape the write lands on.
    pub tape: Address,
    /// Object key, the on-chain track name.
    pub key: Vec<u8>,
    /// Zero-based position of this chunk within the payload.
    pub chunk_index: u32,
}

impl PendingWriteChunkKey {
    /// Encoded size of everything but the object key: tape, key length, chunk index.
    pub const FIXED_SIZE: usize = 40;

    /// Encoded size of the object prefix's fixed part: tape and key length.
    pub const PREFIX_FIXED_SIZE: usize = 36;

    /// Create a chunk key for `tape`, object `key` and `chunk_index`.
    pub fn new(tape: Address, key: Vec<u8>, chunk_index: u32) -> Self {
        Self {
            tape,
            key,
            chunk_index,
        }
    }

    /// Prefix bytes for scanning every chunk of one object
    pub fn object_prefix(tape: Address, key: &[u8]) -> Vec<u8> {
        let mut prefix = Vec::with_capacity(Self::PREFIX_FIXED_SIZE + key.len());
        prefix.extend_from_slice(&tape.to_bytes());
        prefix.extend_from_slice(&(key.len() as u32).to_be_bytes());
        prefix.extend_from_slice(key);
        prefix
    }
}

impl SchemaWrite for PendingWriteChunkKey {
    type Src = Self;

    fn size_of(src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::FIXED_SIZE + src.key.len())
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(src.tape.as_ref())?;
        writer.write_exact(&(src.key.len() as u32).to_be_bytes())?;
        writer.write_exact(&src.key)?;
        writer.write_exact(&src.chunk_index.to_be_bytes())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for PendingWriteChunkKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<PendingWriteChunkKey>) -> ReadResult<()> {
        // SAFETY: get_t reads a fixed 32-byte array for the Pod tape address; the
        // key's leading field is that known fixed width.
        let tape: [u8; 32] = unsafe { reader.get_t()? };
        // SAFETY: get_t reads a fixed 4-byte array for the Pod key length, which
        // follows the address at a known offset.
        let key_len_bytes: [u8; 4] = unsafe { reader.get_t()? };
        let key = reader.read_borrowed(u32::from_be_bytes(key_len_bytes) as usize)?.to_vec();
        // SAFETY: get_t reads a fixed 4-byte array for the Pod chunk_index field,
        // the key's trailing fixed width.
        let chunk_index_bytes: [u8; 4] = unsafe { reader.get_t()? };
        dst.write(PendingWriteChunkKey {
            tape: Address::from(tape),
            key,
            chunk_index: u32::from_be_bytes(chunk_index_bytes),
        });
        Ok(())
    }
}

/// Key for a buffered multipart part (36 bytes).
///
/// Format: `[upload 32 bytes][part_number BE 4 bytes]`. The upload digest is a
/// fixed 32-byte prefix, so one upload's parts scan together in part-number
/// order without touching any other upload's parts.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct MultipartPartKey {
    /// Digest of the opaque upload id this part belongs to.
    pub upload: Hash,
    /// Part number (1..=10000) within the upload.
    pub part_number: u32,
}

impl MultipartPartKey {
    /// Encoded size of the key in bytes.
    pub const SIZE: usize = 36;

    /// Create a part key for `upload` and `part_number`.
    pub fn new(upload: Hash, part_number: u32) -> Self {
        Self { upload, part_number }
    }

    /// Prefix bytes for scanning every part of one upload (32 bytes).
    pub fn upload_prefix(upload: Hash) -> [u8; 32] {
        upload.0
    }
}

impl SchemaWrite for MultipartPartKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(&src.upload.0)?;
        writer.write_exact(&src.part_number.to_be_bytes())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for MultipartPartKey {
    type Dst = Self;

    fn read(reader: &mut Reader<'de>, dst: &mut MaybeUninit<MultipartPartKey>) -> ReadResult<()> {
        // SAFETY: get_t reads a fixed 32-byte array for the Pod upload digest; the key is a
        // known fixed width, so the source buffer is guaranteed to hold these bytes.
        let upload: [u8; 32] = unsafe { reader.get_t()? };
        // SAFETY: get_t reads a fixed 4-byte array for the Pod part_number field; the remaining
        // buffer is a known fixed width.
        let part_number_bytes: [u8; 4] = unsafe { reader.get_t()? };
        dst.write(MultipartPartKey {
            upload: Hash(upload),
            part_number: u32::from_be_bytes(part_number_bytes),
        });
        Ok(())
    }
}

/// Key for one stored chunk of a buffered multipart part (40 bytes).
///
/// Format: `[upload 32 bytes][part_number BE 4 bytes][chunk_index BE 4 bytes]`.
/// A part is split across chunks so no stored value has to fit one store
/// segment; the leading upload digest still scopes a whole-upload scan, and the
/// part and chunk suffixes walk a part's chunks in order.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct MultipartPartChunkKey {
    /// Digest of the opaque upload id this chunk belongs to.
    pub upload: Hash,
    /// Part number (1..=10000) within the upload.
    pub part_number: u32,
    /// Zero-based position of this chunk within the part.
    pub chunk_index: u32,
}

impl MultipartPartChunkKey {
    /// Encoded size of the key in bytes.
    pub const SIZE: usize = 40;

    /// Prefix bytes for scanning every chunk of one part (36 bytes).
    pub const PART_PREFIX_SIZE: usize = 36;

    /// Create a chunk key for `upload`, `part_number` and `chunk_index`.
    pub fn new(upload: Hash, part_number: u32, chunk_index: u32) -> Self {
        Self {
            upload,
            part_number,
            chunk_index,
        }
    }

    /// Prefix bytes for scanning every chunk of one part
    pub fn part_prefix(upload: Hash, part_number: u32) -> [u8; Self::PART_PREFIX_SIZE] {
        let mut prefix = [0u8; Self::PART_PREFIX_SIZE];
        prefix[..32].copy_from_slice(&upload.0);
        prefix[32..].copy_from_slice(&part_number.to_be_bytes());
        prefix
    }
}

impl SchemaWrite for MultipartPartChunkKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(&src.upload.0)?;
        writer.write_exact(&src.part_number.to_be_bytes())?;
        writer.write_exact(&src.chunk_index.to_be_bytes())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for MultipartPartChunkKey {
    type Dst = Self;

    fn read(
        reader: &mut Reader<'de>,
        dst: &mut MaybeUninit<MultipartPartChunkKey>,
    ) -> ReadResult<()> {
        // SAFETY: get_t reads a fixed 32-byte array for the Pod upload digest; the key is a
        // known fixed width, so the source buffer is guaranteed to hold these bytes.
        let upload: [u8; 32] = unsafe { reader.get_t()? };
        // SAFETY: get_t reads a fixed 4-byte array for the Pod part_number field; the remaining
        // buffer is a known fixed width.
        let part_number_bytes: [u8; 4] = unsafe { reader.get_t()? };
        // SAFETY: get_t reads a fixed 4-byte array for the Pod chunk_index field; the remaining
        // buffer is a known fixed width.
        let chunk_index_bytes: [u8; 4] = unsafe { reader.get_t()? };
        dst.write(MultipartPartChunkKey {
            upload: Hash(upload),
            part_number: u32::from_be_bytes(part_number_bytes),
            chunk_index: u32::from_be_bytes(chunk_index_bytes),
        });
        Ok(())
    }
}

/// Key for one missing track (36 bytes)
///
/// Format: [position 1 byte][origin 1 byte][virtual group BE 2 bytes][track 32 bytes]
///
/// Position comes first, so the stored spools a live spool carries sit in a
/// few runs of keys. The handover ones sit apart, so whether any is left is
/// one read.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct MissingTrackKey {
    pub spool: SpoolIndex,
    pub origin: TrackOrigin,
    pub track: Address,
}

impl MissingTrackKey {
    pub const SIZE: usize = 36;

    pub fn new(spool: SpoolIndex, origin: TrackOrigin, track: Address) -> Self {
        Self { spool, origin, track }
    }

    /// Write the key in its sort order
    pub fn pack(&self) -> Result<[u8; Self::SIZE], TapeStoreError> {
        let [high, low] = get_group_bytes(VirtualGroup::containing(self.spool))?;
        let mut bytes = [0u8; Self::SIZE];
        bytes[0] = get_position_byte(self.spool);
        bytes[1] = self.origin.to_byte();
        bytes[2] = high;
        bytes[3] = low;
        bytes[4..].copy_from_slice(&self.track.to_bytes());
        Ok(bytes)
    }

    /// Read a key back from its bytes
    pub fn unpack(bytes: &[u8]) -> Result<Self, TapeStoreError> {
        let bytes = <[u8; Self::SIZE]>::try_from(bytes)
            .map_err(|_| TapeStoreError::Serialization("missing track key length".into()))?;
        let Some(origin) = TrackOrigin::from_byte(bytes[1]) else {
            let error = format!("missing track origin {}", bytes[1]);
            return Err(TapeStoreError::Serialization(error));
        };
        let group = read_group(bytes[2], bytes[3]);
        let mut track = [0u8; 32];
        track.copy_from_slice(&bytes[4..]);
        Ok(Self {
            spool: group.spool_at(usize::from(bytes[0])),
            origin,
            track: Address::new(track),
        })
    }
}

/// Key for one stored spool's state (3 bytes)
///
/// Format: [position 1 byte][virtual group BE 2 bytes]
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SpoolStateKey(pub SpoolIndex);

impl SpoolStateKey {
    pub const SIZE: usize = 3;

    /// Write the key in its sort order
    pub fn pack(&self) -> Result<[u8; Self::SIZE], TapeStoreError> {
        let [high, low] = get_group_bytes(VirtualGroup::containing(self.0))?;
        Ok([get_position_byte(self.0), high, low])
    }

    /// Read a key back from its bytes
    pub fn unpack(bytes: &[u8]) -> Result<Self, TapeStoreError> {
        let [position, high, low] = <[u8; Self::SIZE]>::try_from(bytes)
            .map_err(|_| TapeStoreError::Serialization("spool state key length".into()))?;
        let group = read_group(high, low);
        Ok(Self(group.spool_at(usize::from(position))))
    }
}

/// Key for one owner in the owner_history (10 bytes)
///
/// Format: [epoch BE 8 bytes][a live group's own stored spool BE 2 bytes]
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct OwnerKey {
    pub epoch: EpochNumber,
    pub spool: SpoolIndex,
}

impl OwnerKey {
    pub const SIZE: usize = 10;

    pub fn new(epoch: EpochNumber, spool: SpoolIndex) -> Self {
        Self { epoch, spool }
    }

    /// Write the key in its sort order
    pub fn pack(&self) -> Result<[u8; Self::SIZE], TapeStoreError> {
        let mut bytes = [0u8; Self::SIZE];
        bytes[..8].copy_from_slice(&self.epoch.0.to_be_bytes());
        bytes[8..].copy_from_slice(&spool_prefix_bytes(self.spool)?);
        Ok(bytes)
    }
}

/// Key for one track in the track group index (34 bytes)
///
/// Format: [virtual group BE 2 bytes][track 32 bytes]
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct TrackGroupKey {
    pub group: VirtualGroup,
    pub track: Address,
}

impl TrackGroupKey {
    pub const SIZE: usize = 34;

    pub fn new(group: VirtualGroup, track: Address) -> Self {
        Self { group, track }
    }

    /// Write the key in its sort order
    pub fn pack(&self) -> Result<[u8; Self::SIZE], TapeStoreError> {
        let mut bytes = [0u8; Self::SIZE];
        bytes[..2].copy_from_slice(&get_group_bytes(self.group)?);
        bytes[2..].copy_from_slice(&self.track.to_bytes());
        Ok(bytes)
    }

    /// Read a key back from its bytes
    pub fn unpack(bytes: &[u8]) -> Result<Self, TapeStoreError> {
        let bytes = <[u8; Self::SIZE]>::try_from(bytes)
            .map_err(|_| TapeStoreError::Serialization("track group key length".into()))?;
        let mut track = [0u8; 32];
        track.copy_from_slice(&bytes[2..]);
        Ok(Self {
            group: read_group(bytes[0], bytes[1]),
            track: Address::new(track),
        })
    }
}

/// Key for the uncertified registered coded-track index: big-endian epoch then track address.
///
/// Big-endian epoch order allows single-epoch prefix scans and total-order epoch range scans.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct UncertifiedTrackKey {
    pub registered_epoch: EpochNumber,
    pub track: Address,
}

impl UncertifiedTrackKey {
    pub const SIZE: usize = 40;
    pub const EPOCH_PREFIX_SIZE: usize = 8;

    pub fn new(registered_epoch: EpochNumber, track: Address) -> Self {
        Self {
            registered_epoch,
            track,
        }
    }

    /// Leading 8-byte epoch prefix for single-epoch scans.
    pub fn epoch_prefix(epoch: EpochNumber) -> [u8; Self::EPOCH_PREFIX_SIZE] {
        epoch.as_u64().to_be_bytes()
    }

    /// Encode the key in its lexicographic sort order.
    pub fn to_bytes(&self) -> [u8; Self::SIZE] {
        let mut bytes = [0u8; Self::SIZE];
        bytes[..8].copy_from_slice(&self.registered_epoch.as_u64().to_be_bytes());
        bytes[8..].copy_from_slice(self.track.as_ref());
        bytes
    }

    /// Decode a key from its 40-byte representation.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, TapeStoreError> {
        let bytes = <[u8; Self::SIZE]>::try_from(bytes)
            .map_err(|_| TapeStoreError::Serialization("uncertified track key length".into()))?;
        let mut epoch_bytes = [0u8; 8];
        epoch_bytes.copy_from_slice(&bytes[..8]);
        let mut track_bytes = [0u8; 32];
        track_bytes.copy_from_slice(&bytes[8..]);
        Ok(Self {
            registered_epoch: EpochNumber(u64::from_be_bytes(epoch_bytes)),
            track: Address::new(track_bytes),
        })
    }
}

impl SchemaWrite for UncertifiedTrackKey {
    type Src = Self;

    fn size_of(_src: &Self::Src) -> WriteResult<usize> {
        Ok(Self::SIZE)
    }

    fn write(writer: &mut Writer, src: &Self::Src) -> WriteResult<()> {
        writer.write_exact(&src.to_bytes())?;
        Ok(())
    }
}

impl<'de> SchemaRead<'de> for UncertifiedTrackKey {
    type Dst = Self;

    fn read(
        reader: &mut Reader<'de>,
        dst: &mut MaybeUninit<UncertifiedTrackKey>,
    ) -> ReadResult<()> {
        // SAFETY: get_t reads a fixed 8-byte epoch and 32-byte address for the known 40-byte key.
        let epoch_bytes: [u8; 8] = unsafe { reader.get_t()? };
        let track_bytes: [u8; 32] = unsafe { reader.get_t()? };
        dst.write(UncertifiedTrackKey {
            registered_epoch: EpochNumber(u64::from_be_bytes(epoch_bytes)),
            track: Address::from(track_bytes),
        });
        Ok(())
    }
}

/// A stored spool's position in its group, one byte
fn get_position_byte(spool: SpoolIndex) -> u8 {
    leaf_position(spool).as_u64() as u8
}

/// A virtual group's two key bytes, big endian
fn get_group_bytes(group: VirtualGroup) -> Result<[u8; 2], TapeStoreError> {
    let Ok(group) = u16::try_from(group.as_u64()) else {
        let error = format!("virtual group {group} past the two-byte key");
        return Err(TapeStoreError::Serialization(error));
    };
    Ok(group.to_be_bytes())
}

fn read_group(high: u8, low: u8) -> VirtualGroup {
    VirtualGroup(u64::from(u16::from_be_bytes([high, low])))
}

#[cfg(test)]
mod tests {
    use super::*;

    // a missing track key comes back from its bytes, and keys sort by
    // position, origin, group, track
    #[test]
    fn missing_track_order() {
        let track = Address::new([9; 32]);
        let spool = VirtualGroup(300).spool_at(4);
        let low = MissingTrackKey::new(spool, TrackOrigin::Upload, track);
        let handover = MissingTrackKey { origin: TrackOrigin::Handover, ..low };
        let next_group = MissingTrackKey { spool: VirtualGroup(301).spool_at(4), ..low };
        let next_position = MissingTrackKey { spool: VirtualGroup(0).spool_at(5), ..low };

        let packed = low.pack().expect("pack");
        let pack = |key: MissingTrackKey| key.pack().expect("pack");

        assert_eq!(MissingTrackKey::unpack(&packed).expect("unpack"), low);
        assert!(packed < pack(next_group));
        assert!(pack(next_group) < pack(handover));
        assert!(pack(handover) < pack(next_position));
    }

    // a spool state key and a track group key come back from their bytes
    #[test]
    fn spool_keys_roundtrip() {
        let state = SpoolStateKey(VirtualGroup(2_047).spool_at(19));
        let indexed = TrackGroupKey::new(VirtualGroup(7), Address::new([4; 32]));

        let state_bytes = state.pack().expect("pack");
        let indexed_bytes = indexed.pack().expect("pack");

        assert_eq!(SpoolStateKey::unpack(&state_bytes).expect("unpack"), state);
        assert_eq!(TrackGroupKey::unpack(&indexed_bytes).expect("unpack"), indexed);
    }

    // a spool past the two-byte key is refused by every key that encodes it
    #[test]
    fn spool_key_overflow() {
        let last = SpoolIndex(u64::from(u16::MAX));
        let wide = SpoolIndex(u64::from(u16::MAX) + 1);
        let peer = Address::new([7u8; 32]);

        assert_eq!(SliceKey::spool_prefix(last).expect("prefix"), [0xFF, 0xFF]);
        assert_eq!(SliceKey::spool_key_range(last).expect("range"), ([0xFF, 0xFF], None));
        assert!(wincode::serialize(&SliceKey::new(last, peer)).is_ok());

        assert!(SliceKey::spool_prefix(wide).is_err());
        assert!(SliceKey::spool_key_range(wide).is_err());
        assert!(wincode::serialize(&SliceKey::new(wide, peer)).is_err());
    }

    // a reservation key round-trips at its fixed size
    #[test]
    fn reservation_encoding() {
        let key = LedgerReservationKey::new(1_700_000_123, Address::new([7u8; 32]), 9);
        let bytes = wincode::serialize(&key).expect("serialize");
        assert_eq!(bytes.len(), LedgerReservationKey::SIZE);
        let decoded: LedgerReservationKey = wincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(key, decoded);
    }

    // reservation keys sort oldest-first by created_at
    #[test]
    fn oldest_first() {
        let early = LedgerReservationKey::new(100, Address::new([0xFFu8; 32]), u64::MAX);
        let late = LedgerReservationKey::new(200, Address::new([0u8; 32]), 0);
        let early_bytes = wincode::serialize(&early).expect("serialize");
        let late_bytes = wincode::serialize(&late).expect("serialize");
        assert!(early_bytes < late_bytes, "older reservations sort first");
    }

    #[test]
    fn test_epoch_key_size() {
        let key = EpochKey::new(12345);
        let bytes = wincode::serialize(&key).unwrap();
        assert_eq!(bytes.len(), EpochKey::SIZE);
    }

    #[test]
    fn test_epoch_key_ordering() {
        let key1 = EpochKey::new(1);
        let key2 = EpochKey::new(256);

        let bytes1 = wincode::serialize(&key1).unwrap();
        let bytes2 = wincode::serialize(&key2).unwrap();

        assert!(bytes1 < bytes2);
    }

    #[test]
    fn test_epoch_key_roundtrip() {
        let key = EpochKey::new(12345);
        let bytes = wincode::serialize(&key).unwrap();
        let decoded: EpochKey = wincode::deserialize(&bytes).unwrap();
        assert_eq!(key, decoded);
    }

    #[test]
    fn test_unit_key_size() {
        let key = UnitKey;
        let bytes = wincode::serialize(&key).unwrap();
        assert_eq!(bytes.len(), UnitKey::SIZE);
    }

    #[test]
    fn test_slice_key_size() {
        let key = SliceKey::new(SpoolIndex(42), Address::new([1u8; 32]));
        let bytes = wincode::serialize(&key).unwrap();
        assert_eq!(bytes.len(), SliceKey::SIZE);
    }

    #[test]
    fn test_slice_key_ordering() {
        // Spool 1 should come before spool 100
        let key1 = SliceKey::new(SpoolIndex(1), Address::new([255u8; 32]));
        let key2 = SliceKey::new(SpoolIndex(100), Address::new([0u8; 32]));

        let bytes1 = wincode::serialize(&key1).unwrap();
        let bytes2 = wincode::serialize(&key2).unwrap();

        assert!(bytes1 < bytes2, "spool_id should be primary sort key");
    }

    #[test]
    fn test_slice_key_roundtrip() {
        let key = SliceKey::new(SpoolIndex(42), Address::new([0xAB; 32]));
        let bytes = wincode::serialize(&key).unwrap();
        let decoded: SliceKey = wincode::deserialize(&bytes).unwrap();
        assert_eq!(key, decoded);
    }

    #[test]
    fn test_track_lookup_key_size() {
        let key = TrackLookupKey::new(
            Address::new([0xAA; 32]),
            TapeNumber(7),
            TrackNumber(42),
        );
        let bytes = wincode::serialize(&key).unwrap();
        assert_eq!(bytes.len(), TrackLookupKey::SIZE);
        assert!(bytes.starts_with(&TrackLookupKey::tape_prefix(key.tape, key.tape_number)));
    }

    // keys sort by tape address, then tape number, then track number
    #[test]
    fn test_track_lookup_key_ordering() {
        let tape = Address::new([1u8; 32]);
        // 256 has a zero low byte, so a little-endian number would sort it first
        let keys = [
            TrackLookupKey::new(tape, TapeNumber(1), TrackNumber(1)),
            TrackLookupKey::new(tape, TapeNumber(1), TrackNumber(256)),
            TrackLookupKey::new(tape, TapeNumber(256), TrackNumber(0)),
            TrackLookupKey::new(Address::new([2u8; 32]), TapeNumber(0), TrackNumber(0)),
        ];

        let bytes: Vec<Vec<u8>> = keys
            .iter()
            .map(|key| wincode::serialize(key).unwrap())
            .collect();

        assert!(bytes.is_sorted());
    }

    #[test]
    fn test_track_lookup_key_roundtrip() {
        let key = TrackLookupKey::new(
            Address::new([0xCD; 32]),
            TapeNumber(0xEF),
            TrackNumber(77),
        );
        let bytes = wincode::serialize(&key).unwrap();
        let decoded: TrackLookupKey = wincode::deserialize(&bytes).unwrap();
        assert_eq!(key, decoded);
    }

    #[test]
    fn removal_key_roundtrip() {
        let key = RemovalKey::new(Address::new([0xCD; 32]), TapeNumber(0xEF), EpochNumber(77));
        let bytes = wincode::serialize(&key).unwrap();
        let decoded: RemovalKey = wincode::deserialize(&bytes).unwrap();

        assert_eq!(bytes.len(), RemovalKey::SIZE);
        assert_eq!(key, decoded);
    }

    #[test]
    fn object_list_key_roundtrip() {
        let key = ObjectListKey::new(Address::new([0x11; 32]), b"photos/2026/cat.jpg".to_vec());
        let bytes = wincode::serialize(&key).unwrap();
        let decoded: ObjectListKey = wincode::deserialize(&bytes).unwrap();
        assert_eq!(key, decoded);
        assert_eq!(bytes.len(), 32 + b"photos/2026/cat.jpg".len());
    }

    #[test]
    fn object_list_key_orders_by_name() {
        let bucket = Address::new([0x11; 32]);
        let a = wincode::serialize(&ObjectListKey::new(bucket, b"a".to_vec())).unwrap();
        let ab = wincode::serialize(&ObjectListKey::new(bucket, b"ab".to_vec())).unwrap();
        let b = wincode::serialize(&ObjectListKey::new(bucket, b"b".to_vec())).unwrap();
        assert!(a < ab && ab < b);

        // A different bucket dominates the ordering.
        let other =
            wincode::serialize(&ObjectListKey::new(Address::new([0x12; 32]), b"a".to_vec()))
                .unwrap();
        assert!(b < other);
    }

    // the audit key serializes to its fixed size
    #[test]
    fn audit_length() {
        let key = AuditKey::new(1_700_000_000, 3);
        let bytes = wincode::serialize(&key).expect("serialize");
        assert_eq!(bytes.len(), AuditKey::SIZE);
    }

    // an audit key round-trips through serialization
    #[test]
    fn audit_encoding() {
        let key = AuditKey::new(1_700_000_123, 42);
        let bytes = wincode::serialize(&key).expect("serialize");
        let decoded: AuditKey = wincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(key, decoded);
    }

    // audit keys sort by timestamp then sequence
    #[test]
    fn audit_chronological() {
        // Timestamp is the primary sort key.
        let a = wincode::serialize(&AuditKey::new(1, u64::MAX)).expect("serialize");
        let b = wincode::serialize(&AuditKey::new(256, 0)).expect("serialize");
        assert!(a < b, "timestamp should be the primary sort key");

        // Within a timestamp, sequence orders the entries.
        let s0 = wincode::serialize(&AuditKey::new(100, 0)).expect("serialize");
        let s1 = wincode::serialize(&AuditKey::new(100, 1)).expect("serialize");
        assert!(s0 < s1);

        // The timestamp prefix is the leading 8 bytes of the key.
        assert_eq!(&s0[..8], &AuditKey::timestamp_prefix(100));
    }

    // a policy-rule key round-trips at its fixed size
    #[test]
    fn policy_encoding() {
        let key = PolicyRuleKey::new(5, 42);
        let bytes = wincode::serialize(&key).expect("serialize");
        assert_eq!(bytes.len(), PolicyRuleKey::SIZE);
        let decoded: PolicyRuleKey = wincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(key, decoded);
    }

    // policy-rule keys sort by priority then id
    #[test]
    fn policy_priority() {
        // Priority is the primary sort key.
        let a = wincode::serialize(&PolicyRuleKey::new(1, u64::MAX)).expect("serialize");
        let b = wincode::serialize(&PolicyRuleKey::new(2, 0)).expect("serialize");
        assert!(a < b, "priority should be the primary sort key");

        // Within a priority, id orders the rules.
        let p0 = wincode::serialize(&PolicyRuleKey::new(10, 0)).expect("serialize");
        let p1 = wincode::serialize(&PolicyRuleKey::new(10, 1)).expect("serialize");
        assert!(p0 < p1);
    }

    // a part key round-trips at its fixed size
    #[test]
    fn part_encoding() {
        let key = MultipartPartKey::new(Hash([0x33; 32]), 7);
        let bytes = wincode::serialize(&key).expect("serialize");
        assert_eq!(bytes.len(), MultipartPartKey::SIZE);
        let decoded: MultipartPartKey = wincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(key, decoded);
    }

    // part keys group by upload then order by part number
    #[test]
    fn part_scoping() {
        let upload = Hash([0x33; 32]);
        let other = Hash([0x34; 32]);

        // The 32-byte upload digest is the leading prefix of every part key.
        let p1 = wincode::serialize(&MultipartPartKey::new(upload, 1)).expect("serialize");
        let p2 = wincode::serialize(&MultipartPartKey::new(upload, 2)).expect("serialize");
        let foreign = wincode::serialize(&MultipartPartKey::new(other, 1)).expect("serialize");
        assert_eq!(&p1[..32], &MultipartPartKey::upload_prefix(upload));
        assert!(p1 < p2, "parts sort by part number within an upload");
        assert!(p2 < foreign, "a different upload sorts past this one");
    }

    // a chunk key round-trips at its fixed size
    #[test]
    fn chunk_encoding() {
        let key = MultipartPartChunkKey::new(Hash([0x33; 32]), 7, 3);
        let bytes = wincode::serialize(&key).expect("serialize");
        assert_eq!(bytes.len(), MultipartPartChunkKey::SIZE);
        let decoded: MultipartPartChunkKey = wincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(key, decoded);
    }

    // chunk keys group by upload then part, and order by chunk index
    #[test]
    fn chunk_scoping() {
        let upload = Hash([0x33; 32]);
        let other = Hash([0x34; 32]);

        let c0 = wincode::serialize(&MultipartPartChunkKey::new(upload, 1, 0)).expect("serialize");
        let c1 = wincode::serialize(&MultipartPartChunkKey::new(upload, 1, 1)).expect("serialize");
        let next_part =
            wincode::serialize(&MultipartPartChunkKey::new(upload, 2, 0)).expect("serialize");
        let foreign = wincode::serialize(&MultipartPartChunkKey::new(other, 1, 0)).expect("serialize");

        assert_eq!(&c0[..32], &MultipartPartKey::upload_prefix(upload));
        assert_eq!(&c0[..36], &MultipartPartChunkKey::part_prefix(upload, 1));
        assert!(c0 < c1, "chunks sort by index within a part");
        assert!(c1 < next_part, "a later part sorts past this one");
        assert!(next_part < foreign, "a different upload sorts past this one");
    }

    // a queued payload chunk key round-trips, key bytes and all
    #[test]
    fn queued_chunk_encoding() {
        let key = PendingWriteChunkKey::new(Address::new([5u8; 32]), b"logs/a.txt".to_vec(), 3);
        let bytes = wincode::serialize(&key).expect("serialize");
        assert_eq!(bytes.len(), PendingWriteChunkKey::FIXED_SIZE + b"logs/a.txt".len());
        let decoded: PendingWriteChunkKey = wincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(key, decoded);
    }

    // an object's chunk prefix orders by index and never reaches a longer key
    #[test]
    fn queued_chunk_scoping() {
        let tape = Address::new([5u8; 32]);
        let prefix = PendingWriteChunkKey::object_prefix(tape, b"a");

        let c0 = wincode::serialize(&PendingWriteChunkKey::new(tape, b"a".to_vec(), 0))
            .expect("serialize");
        let c1 = wincode::serialize(&PendingWriteChunkKey::new(tape, b"a".to_vec(), 1))
            .expect("serialize");
        let longer = wincode::serialize(&PendingWriteChunkKey::new(tape, b"ab".to_vec(), 0))
            .expect("serialize");

        assert_eq!(&c0[..32], &PendingWriteKey::tape_prefix(tape));
        assert!(c0.starts_with(&prefix) && c1.starts_with(&prefix));
        assert!(c0 < c1, "chunks sort by index within an object");
        assert!(!longer.starts_with(&prefix), "a longer key is scanned separately");
    }

    // ShareKey and ShareByReaderKey encode at 96 bytes and align with their prefixes
    #[test]
    fn share_keys_encoding_and_prefixes() {
        let tape = Address::new([0x11; 32]);
        let reader = Address::new([0x22; 32]);
        let key_hash = Hash::from([0x33; 32]);

        let key = ShareKey::new(tape, reader, key_hash);
        let bytes = wincode::serialize(&key).expect("serialize ShareKey");
        assert_eq!(bytes.len(), ShareKey::SIZE);
        assert_eq!(&bytes[..32], &ShareKey::tape_prefix(tape));
        assert_eq!(&bytes[..64], &ShareKey::tape_reader_prefix(tape, reader));
        let decoded: ShareKey = wincode::deserialize(&bytes).expect("deserialize ShareKey");
        assert_eq!(decoded, key);

        let by_reader = key.by_reader();
        let rb = wincode::serialize(&by_reader).expect("serialize ShareByReaderKey");
        assert_eq!(rb.len(), ShareByReaderKey::SIZE);
        assert_eq!(&rb[..32], &ShareByReaderKey::reader_prefix(reader));
        let decoded_rb: ShareByReaderKey =
            wincode::deserialize(&rb).expect("deserialize ShareByReaderKey");
        assert_eq!(decoded_rb, by_reader);
        assert_eq!(decoded_rb.to_share_key(), key);
    }

    #[test]
    fn uncertified_track_key_encoding_and_order() {
        let track_a = Address::new([0x01; 32]);
        let track_b = Address::new([0xFF; 32]);
        let key = UncertifiedTrackKey::new(EpochNumber(256), track_a);

        let raw = key.to_bytes();
        let encoded = wincode::serialize(&key).expect("serialize");
        assert_eq!(raw.len(), UncertifiedTrackKey::SIZE);
        assert_eq!(encoded.as_slice(), &raw);
        assert_eq!(&raw[..8], &UncertifiedTrackKey::epoch_prefix(EpochNumber(256)));
        assert_eq!(UncertifiedTrackKey::from_bytes(&raw).expect("from_bytes"), key);
        assert_eq!(
            wincode::deserialize::<UncertifiedTrackKey>(&encoded).expect("deserialize"),
            key
        );

        let keys = [
            UncertifiedTrackKey::new(EpochNumber(1), track_b),
            UncertifiedTrackKey::new(EpochNumber(255), track_b),
            UncertifiedTrackKey::new(EpochNumber(256), track_a),
            UncertifiedTrackKey::new(EpochNumber(256), track_b),
        ];
        let encoded_keys: Vec<[u8; UncertifiedTrackKey::SIZE]> =
            keys.iter().map(UncertifiedTrackKey::to_bytes).collect();
        assert!(encoded_keys.is_sorted());
        assert!(UncertifiedTrackKey::from_bytes(&[0u8; 39]).is_err());
    }
}
