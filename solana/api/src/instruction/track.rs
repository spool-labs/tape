use core::mem::size_of;

use tape_core::bls::BlsSignature;
use tape_core::spooler::GroupIndex;
use tape_core::track::blob::BlobEncoding;
use tape_core::track::data::{
    BlobData, BlobDataSlice, BlobInfo, BlobInfoSlice, KeyInput, KeyInputSlice,
    TrackObjectInfo, TrackObjectInfoSlice,
};
use tape_core::track::types::{CompressedTrackProof, KeyKind, ValueKind};
use tape_core::types::{ContentType, EpochNumber, SpoolBitmap, StorageUnits, StripeCount};
use tape_crypto::address::Address;
use tape_crypto::Hash;
use tape_solana::*;

use crate::helpers::read_instruction_pod;
use crate::program::tapedrive::{self, event_pda, group_pda, system_pda};

/// Largest inline payload.
pub const MAX_INLINE_WRITE: usize = 1024;
pub const MAX_NAME_LEN: usize = 1024;

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TrackWrite {
    pub value_kind: u8,
    pub key_kind: u8,
    pub flags: [u8; 8],
    pub data_len: [u8; 2],
}

impl TrackWrite {
    /// Decode the flags carried by the wire header
    pub fn flags(&self) -> u64 {
        u64::from_le_bytes(self.flags)
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct DeleteTrack {
    pub track: CompressedTrackProof,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct CertifyTrack {
    pub track: CompressedTrackProof,
    pub bitmap: SpoolBitmap,
    pub signature: BlsSignature,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct InvalidateTrack {
    pub track: CompressedTrackProof,
    pub bitmap: SpoolBitmap,
    pub signature: BlsSignature,
}

pub fn build_track_write_ix(
    fee_payer: Address,
    signer: Address,
    tape: Address,
    blob: BlobInfo,
    flags: u64,
) -> Result<Instruction, ProgramError> {
    let (system_address, _) = system_pda();
    let (event_address, _) = event_pda();

    Ok(Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(signer.into(), true),

            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new(tape.into(), false),
            AccountMeta::new_readonly(sysvar::slot_hashes::ID, false),

            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: make_track_write(blob, flags)?,
    })
}

pub fn build_delete_track_ix(
    fee_payer: Address,
    authority: Address,
    track: CompressedTrackProof,
) -> Instruction {
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(track.state.tape.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: DeleteTrack { track }.to_bytes(),
    }
}

pub fn build_certify_track_ix(
    fee_payer: Address,
    authority: Address,
    track: CompressedTrackProof,
    epoch: EpochNumber,
    group: GroupIndex,
    bitmap: SpoolBitmap,
    signature: BlsSignature,
) -> Instruction {
    let (system_address, _) = system_pda();
    let (group_address, _) = group_pda(epoch, group);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),

            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(group_address.into(), false),
            AccountMeta::new(track.state.tape.into(), false),

            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: CertifyTrack {
            track,
            bitmap,
            signature,
        }.to_bytes(),
    }
}

pub fn build_invalidate_track_ix(
    fee_payer: Address,
    track: CompressedTrackProof,
    epoch: EpochNumber,
    group: GroupIndex,
    bitmap: SpoolBitmap,
    signature: BlsSignature,
) -> Instruction {
    let (system_address, _) = system_pda();
    let (group_address, _) = group_pda(epoch, group);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),

            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(group_address.into(), false),
            AccountMeta::new(track.state.tape.into(), false),

            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: InvalidateTrack {
            track,
            bitmap,
            signature,
        }.to_bytes(),
    }
}

pub fn parse_track_write(data: &[u8]) -> Result<(TrackWrite, BlobInfoSlice<'_>), ProgramError> {
    let (header, payload, trailer) = split_write(data)?;
    let data = parse_payload(header.value_kind, payload)?;
    let key_input = parse_key_input(header.key_kind, trailer)?;

    Ok((header, BlobInfoSlice { key_input, data }))
}

fn split_write(data: &[u8]) -> Result<(TrackWrite, &[u8], &[u8]), ProgramError> {
    if data.len() < size_of::<TrackWrite>() {
        return Err(ProgramError::InvalidInstructionData);
    }

    let (header, rest) = data.split_at(size_of::<TrackWrite>());
    let header = read_instruction_pod::<TrackWrite>(header)?;

    let data_len = u16::from_le_bytes(header.data_len) as usize;
    if rest.len() < data_len {
        return Err(ProgramError::InvalidInstructionData);
    }

    let (payload, trailer) = rest.split_at(data_len);

    Ok((header, payload, trailer))
}

fn parse_payload(value_kind: u8, payload: &[u8]) -> Result<BlobDataSlice<'_>, ProgramError> {
    let value_kind =
        ValueKind::try_from(value_kind).map_err(|_| ProgramError::InvalidInstructionData)?;

    match value_kind {
        ValueKind::Inline => parse_inline(payload),
        ValueKind::Coded => parse_coded(payload),
    }
}

fn parse_inline(payload: &[u8]) -> Result<BlobDataSlice<'_>, ProgramError> {
    if payload.len() > MAX_INLINE_WRITE {
        return Err(ProgramError::InvalidInstructionData);
    }

    Ok(BlobDataSlice::Inline(payload))
}

fn parse_coded(payload: &[u8]) -> Result<BlobDataSlice<'_>, ProgramError> {
    let blob = read_instruction_pod::<BlobEncoding>(payload)?;

    Ok(BlobDataSlice::Coded(blob))
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
struct TrackWriteObject {
    pub name_len: [u8; 2],
    pub content_type: [u8; 2],
    pub logical_size: [u8; 8],
}

pub fn track_write_ix_len(
    payload_len: usize,
    key_input: KeyInputSlice<'_>,
) -> Option<usize> {
    let trailer_len = match key_input {
        KeyInputSlice::Name(object) => {
            size_of::<TrackWriteObject>().checked_add(object.name.len())?
        }
        KeyInputSlice::Value(None) => 0,
        KeyInputSlice::Value(Some(_)) | KeyInputSlice::Chunk(_) | KeyInputSlice::Share(_) => {
            size_of::<Hash>()
        }
    };

    1usize
        .checked_add(size_of::<TrackWrite>())?
        .checked_add(payload_len)?
        .checked_add(trailer_len)
}

// A user write gives `Name`, `Value`, `Chunk` or `Share`, with the trailer that `key_kind` takes.
fn parse_key_input(key_kind: u8, trailer: &[u8]) -> Result<KeyInputSlice<'_>, ProgramError> {
    let key_kind =
        KeyKind::try_from(key_kind).map_err(|_| ProgramError::InvalidInstructionData)?;

    match key_kind {
        KeyKind::Name => parse_object(trailer),
        KeyKind::Value => parse_value(trailer),
        KeyKind::Chunk => parse_chunk(trailer),
        KeyKind::Share => parse_share(trailer),
        KeyKind::System => Err(ProgramError::InvalidInstructionData),
    }
}

// One track sends no trailer. A large file's file track sends the hash its writer gives.
fn parse_value(trailer: &[u8]) -> Result<KeyInputSlice<'_>, ProgramError> {
    if trailer.is_empty() {
        return Ok(KeyInputSlice::Value(None));
    }

    let key_hash = read_instruction_pod::<Hash>(trailer)?;

    Ok(KeyInputSlice::Value(Some(key_hash)))
}

fn parse_chunk(trailer: &[u8]) -> Result<KeyInputSlice<'_>, ProgramError> {
    let file_key_hash = read_instruction_pod::<Hash>(trailer)?;

    Ok(KeyInputSlice::Chunk(file_key_hash))
}

fn parse_share(trailer: &[u8]) -> Result<KeyInputSlice<'_>, ProgramError> {
    let key_hash = read_instruction_pod::<Hash>(trailer)?;

    Ok(KeyInputSlice::Share(key_hash))
}

fn parse_object(trailer: &[u8]) -> Result<KeyInputSlice<'_>, ProgramError> {
    if trailer.len() < size_of::<TrackWriteObject>() {
        return Err(ProgramError::InvalidInstructionData);
    }

    let (object_header, object_name) = trailer.split_at(size_of::<TrackWriteObject>());
    let object_header = read_instruction_pod::<TrackWriteObject>(object_header)?;
    let object_name_len = u16::from_le_bytes(object_header.name_len) as usize;

    check_name(object_name, object_name_len)?;

    let content_type = ContentType::try_from(u16::from_le_bytes(object_header.content_type))
        .map_err(|_| ProgramError::InvalidInstructionData)?;
    let logical_size = StorageUnits::from_bytes(u64::from_le_bytes(object_header.logical_size));

    Ok(KeyInputSlice::Name(TrackObjectInfoSlice {
        name: object_name,
        content_type,
        logical_size,
    }))
}

fn check_name(name: &[u8], expected_len: usize) -> Result<(), ProgramError> {
    if name.len() != expected_len || expected_len == 0 || expected_len > MAX_NAME_LEN {
        return Err(ProgramError::InvalidInstructionData);
    }

    Ok(())
}

#[inline(always)]
fn make_track_write(
    blob: BlobInfo,
    flags: u64,
) -> Result<Vec<u8>, ProgramError> {
    let BlobInfo { key_input, data } = blob;
    let (key_kind, trailer) = make_trailer(key_input)?;
    let (value_kind, payload) = match data {
        BlobData::Inline(bytes) => {
            if bytes.len() > MAX_INLINE_WRITE {
                return Err(ProgramError::InvalidInstructionData);
            }

            (ValueKind::Inline, bytes)
        }
        BlobData::Coded(blob) => {
            if blob.stripe_size == StorageUnits::zero() {
                return Err(ProgramError::InvalidInstructionData);
            }

            if blob.stripe_count == StripeCount::zero() {
                return Err(ProgramError::InvalidInstructionData);
            }

            (ValueKind::Coded, bytemuck::bytes_of(&blob).to_vec())
        }
    };

    let data_len = u16::try_from(payload.len())
        .map_err(|_| ProgramError::InvalidInstructionData)?;

    let mut out = TrackWrite {
        value_kind: value_kind as u8,
        key_kind: key_kind as u8,
        flags: flags.to_le_bytes(),
        data_len: data_len.to_le_bytes(),
    }
    .to_bytes();

    out.extend_from_slice(&payload);
    out.extend_from_slice(&trailer);

    Ok(out)
}

fn make_trailer(key_input: KeyInput) -> Result<(KeyKind, Vec<u8>), ProgramError> {
    match key_input {
        KeyInput::Name(object) => Ok((KeyKind::Name, make_object(object)?)),
        KeyInput::Value(None) => Ok((KeyKind::Value, Vec::new())),
        KeyInput::Value(Some(key_hash)) => Ok((KeyKind::Value, key_hash.to_bytes().to_vec())),
        KeyInput::Chunk(file_key_hash) => {
            Ok((KeyKind::Chunk, file_key_hash.to_bytes().to_vec()))
        }
        KeyInput::Share(key_hash) => {
            Ok((KeyKind::Share, key_hash.to_bytes().to_vec()))
        }
    }
}

fn make_object(object: TrackObjectInfo) -> Result<Vec<u8>, ProgramError> {
    if object.name.is_empty() || object.name.len() > MAX_NAME_LEN {
        return Err(ProgramError::InvalidInstructionData);
    }

    let object_name_len = u16::try_from(object.name.len())
        .map_err(|_| ProgramError::InvalidInstructionData)?;

    let mut out = bytemuck::bytes_of(&TrackWriteObject {
        name_len: object_name_len.to_le_bytes(),
        content_type: u16::from(object.content_type).to_le_bytes(),
        logical_size: object.logical_size.to_bytes().to_le_bytes(),
    })
    .to_vec();

    out.extend_from_slice(&object.name);

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::erasure::{MAX_GROUP_SIZE, SLICE_TREE_HEIGHT};
    use tape_core::track::types::TrackFlags;
    use tape_crypto::merkle::root_from_leaf_hashes;

    fn valid_blob(size: StorageUnits) -> BlobEncoding {
        let leaves = [Hash::from([0x11; 32]); MAX_GROUP_SIZE];
        BlobEncoding {
            size,
            commitment: root_from_leaf_hashes::<SLICE_TREE_HEIGHT>(&leaves),
            stripe_size: StorageUnits::from_bytes(128),
            stripe_count: StripeCount(1),
            leaves,
        }
    }

    // An inline write after its discriminator, with this `key_kind` byte and trailer
    fn raw_write(key_kind: u8, trailer: &[u8]) -> Vec<u8> {
        let payload = b"chunk-data";
        let header = TrackWrite {
            value_kind: ValueKind::Inline as u8,
            key_kind,
            flags: TrackFlags::NONE.to_le_bytes(),
            data_len: (payload.len() as u16).to_le_bytes(),
        };

        let mut out = bytemuck::bytes_of(&header).to_vec();
        out.extend_from_slice(payload);
        out.extend_from_slice(trailer);
        out
    }

    #[test]
    fn track_write_roundtrips_object_logical_size() {
        let manifest_size = StorageUnits::from_bytes(113);
        let logical_size = StorageUnits::from_bytes(100 * 1024 * 1024);
        let name = b"roms/100_omg.bin".to_vec();
        let blob = valid_blob(manifest_size);
        let key_input = KeyInput::Name(TrackObjectInfo {
            name: name.clone(),
            content_type: ContentType::ImageJpeg,
            logical_size,
        });

        let ix = build_track_write_ix(
            Address::new_unique(),
            Address::new_unique(),
            Address::new_unique(),
            BlobInfo {
                key_input: key_input.clone(),
                data: BlobData::Coded(blob),
            },
            TrackFlags::NONE,
        )
        .expect("track write instruction");
        assert_eq!(
            track_write_ix_len(bytemuck::bytes_of(&blob).len(), key_input.as_slice()),
            Some(ix.data.len())
        );

        let (header, parsed) = parse_track_write(&ix.data[1..]).expect("parse track write");
        assert_eq!(header.key_kind, KeyKind::Name as u8);

        let KeyInputSlice::Name(object) = parsed.key_input else {
            panic!("expected a name");
        };
        assert_eq!(object.name, name.as_slice());
        assert_eq!(object.content_type, ContentType::ImageJpeg);
        assert_eq!(object.logical_size, logical_size);

        let BlobDataSlice::Coded(parsed_blob) = parsed.data else {
            panic!("expected coded blob metadata");
        };
        assert_eq!(parsed_blob.size, manifest_size);
    }

    #[test]
    fn track_write_without_trailer_has_no_object() {
        let payload = b"chunk-data".to_vec();
        let ix = build_track_write_ix(
            Address::new_unique(),
            Address::new_unique(),
            Address::new_unique(),
            BlobInfo {
                key_input: KeyInput::Value(None),
                data: BlobData::Inline(payload.clone()),
            },
            TrackFlags::NONE,
        )
        .expect("track write instruction");
        assert_eq!(
            track_write_ix_len(payload.len(), KeyInputSlice::Value(None)),
            Some(ix.data.len())
        );

        let (header, parsed) = parse_track_write(&ix.data[1..]).expect("parse track write");
        assert_eq!(header.key_kind, KeyKind::Value as u8);
        assert!(matches!(parsed.key_input, KeyInputSlice::Value(None)));

        let BlobDataSlice::Inline(parsed_payload) = parsed.data else {
            panic!("expected inline payload");
        };
        assert_eq!(parsed_payload, payload.as_slice());
    }

    // a private write carries its flags through the wire header
    #[test]
    fn carries_flags() {
        let ix = build_track_write_ix(
            Address::new_unique(),
            Address::new_unique(),
            Address::new_unique(),
            BlobInfo {
                key_input: KeyInput::Value(None),
                data: BlobData::Inline(b"secret".to_vec()),
            },
            TrackFlags::PRIVATE,
        )
        .expect("track write instruction");

        let (header, _parsed) = parse_track_write(&ix.data[1..]).expect("parse track write");

        assert_eq!(header.flags(), TrackFlags::PRIVATE);
    }

    #[test]
    fn track_write_rejects_partial_object_trailer() {
        let mut ix = build_track_write_ix(
            Address::new_unique(),
            Address::new_unique(),
            Address::new_unique(),
            BlobInfo {
                key_input: KeyInput::Value(None),
                data: BlobData::Inline(b"chunk-data".to_vec()),
            },
            TrackFlags::NONE,
        )
        .expect("track write instruction");
        ix.data.push(0xff);

        let err = parse_track_write(&ix.data[1..]).expect_err("partial object trailer");
        assert_eq!(err, ProgramError::InvalidInstructionData);
    }

    // a writer's hash travels in the trailer, for a large file's file track and a chunk track
    #[test]
    fn hash_trailers() {
        let given = Hash::from([0x55; 32]);
        let payload = b"chunk-data".to_vec();

        for key_input in [
            KeyInput::Value(Some(given)),
            KeyInput::Chunk(given),
            KeyInput::Share(given),
        ] {
            let ix = build_track_write_ix(
                Address::new_unique(),
                Address::new_unique(),
                Address::new_unique(),
                BlobInfo {
                    key_input: key_input.clone(),
                    data: BlobData::Inline(payload.clone()),
                },
                TrackFlags::NONE,
            )
            .expect("track write instruction");
            assert_eq!(
                track_write_ix_len(payload.len(), key_input.as_slice()),
                Some(ix.data.len())
            );

            let (_header, parsed) = parse_track_write(&ix.data[1..]).expect("parse track write");
            assert_eq!(parsed.key_input.to_owned(), key_input);
        }
    }

    // a `key_kind` of 0, `System` or an unknown value is refused in a user write
    #[test]
    fn refused_key_kinds() {
        let given = [0x55; size_of::<Hash>()];
        let unknown = KeyKind::Share as u8 + 1;

        for key_kind in [0, KeyKind::System as u8, unknown, u8::MAX] {
            for trailer in [&given[..0], &given[..]] {
                let err = parse_track_write(&raw_write(key_kind, trailer)).expect_err("key kind");
                assert_eq!(err, ProgramError::InvalidInstructionData);
            }
        }
    }

    // a trailer whose length does not fit its `key_kind` is refused
    #[test]
    fn misfit_trailers() {
        let bytes = [0x55; size_of::<Hash>() + 1];
        let short = size_of::<Hash>() - 1;
        let cases = [
            (KeyKind::Name, &bytes[..0]),
            (KeyKind::Name, &bytes[..size_of::<TrackWriteObject>()]),
            (KeyKind::Value, &bytes[..short]),
            (KeyKind::Value, &bytes[..]),
            (KeyKind::Chunk, &bytes[..0]),
            (KeyKind::Chunk, &bytes[..short]),
            (KeyKind::Chunk, &bytes[..]),
            (KeyKind::Share, &bytes[..0]),
            (KeyKind::Share, &bytes[..short]),
            (KeyKind::Share, &bytes[..]),
        ];

        for (key_kind, trailer) in cases {
            let err = parse_track_write(&raw_write(key_kind as u8, trailer)).expect_err("trailer");
            assert_eq!(err, ProgramError::InvalidInstructionData);
        }
    }
}
