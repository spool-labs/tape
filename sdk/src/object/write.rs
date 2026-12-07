use tape_rpc::Rpc;
use tape_api::program::tapedrive::TrackAddress;
use tape_core::encoding::ErasureCode;
use tape_core::object::object_etag;
use tape_core::prelude::CompressedTrack;
use tape_core::track::data::{get_key_hash, KeyInputSlice, TrackMeta};
use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::prelude::Address;
use tape_protocol::Api;
use tokio::io::{AsyncRead, AsyncReadExt};
use tracing::debug;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::keys::tape_key::TapeKey;
use crate::metrics::{Operation, Phase};
use crate::object::delete::delete_file;
use crate::object::types::ObjectReceipt;
use crate::progress::{Step, UnitKind, LONE_UNIT};
use crate::stream::manifest::max_track_size;
use crate::stream::write::{store_reader, write_bytes};
use crate::track::helpers::{
    can_store_name, encrypt_if_private, get_write_size, is_encrypted_write,
};
use crate::track::plan::{check_plan_matches, encode_blob, plan_blob, UploadPlan};
use crate::track::register::{inline_write_fits, to_key_input};
use crate::track::resume::{finish_coded_track, get_coded_meta};
use crate::track::upload::upload_with_retry;
use crate::track::write::{write_encoded_track, write_stored_track};
use crate::tapedrive::Tapedrive;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Store a named object from a reader.
    ///
    /// The SDK chooses the smallest representation that fits: an atomic inline
    /// track, one coded track, or a multi-track stream. Inline tracks certify
    /// atomically on registration; coded tracks and streams return once
    /// registered on-chain and uploaded to a quorum of storage nodes.
    /// Readers for single-track objects are buffered in memory; larger objects
    /// are consumed incrementally by the stream writer.
    pub async fn store_named_object<Reader: AsyncRead + Unpin>(
        &self,
        bucket: &TapeKey,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        size: StorageUnits,
        reader: Reader,
    ) -> Result<CompressedTrack, TapedriveError> {
        let name = name.as_ref();
        let flags = self.write_options.flags;
        // a name that can't be stored is refused before the reader is read
        if !is_encrypted_write(bucket, flags, name)? {
            can_store_name(name)?;
        }
        let profile = self.params().await?.profile;
        // the stored size picks the shape, and a stream needs the reader unread
        let stored_size = get_write_size(bucket, flags, name, size)?;
        if stored_size.to_bytes() > max_track_size(profile) as u64 {
            let timer = self
                .timer(Operation::WriteStream, Phase::Total)
                .bytes(size.to_bytes());
            let result = store_reader(self, bucket, name, content_type, size, None, reader).await;
            timer.finish_result(&result);
            return result.map(|manifest| manifest.written);
        }

        let data = read_object(size, reader).await?;
        let stored = encrypt_if_private(self, bucket, flags, name, content_type, data).await?;
        let key_input = to_key_input(&stored.name, stored.content_type, stored.size);
        let mode = object_write_mode(key_input.as_slice(), stored.size, profile);
        let payload = stored.payload.into_vec();
        let written = self
            .store_track_object(bucket, &stored.name, stored.content_type, payload, mode)
            .await?;
        stored.encrypted_by.check_landed(&written)?;

        Ok(written)
    }

    /// Store bytes that fit one track as they are, inline or coded
    async fn store_track_object(
        &self,
        bucket: &TapeKey,
        name: &[u8],
        content_type: ContentType,
        data: Vec<u8>,
        mode: ObjectWriteMode,
    ) -> Result<CompressedTrack, TapedriveError> {
        if mode == ObjectWriteMode::Inline {
            return self
                .write_stored_inline(bucket, name, content_type, &data)
                .await;
        }

        let (written, plan) = self
            .write_owned_coded(bucket, name, content_type, data)
            .await?;
        upload_with_retry(self, bucket, &written, &plan, Operation::Upload).await?;
        Ok(written)
    }

    /// Write a named object into a bucket.
    pub async fn put_object(
        &self,
        bucket: &TapeKey,
        name: &str,
        data: &[u8],
        content_type: Option<&str>,
    ) -> Result<Address, TapedriveError> {
        self.put_object_with_plan(bucket, name, data, content_type, None)
            .await
    }

    /// Write a named object, reusing an encode of the same bytes.
    ///
    /// Deciding whether an object changed already costs a full encode for a
    /// coded payload, so a caller holding that plan passes it here instead of
    /// paying twice. Streaming payloads re-chunk, so they take no plan.
    pub async fn put_object_with_plan(
        &self,
        bucket: &TapeKey,
        name: &str,
        data: &[u8],
        content_type: Option<&str>,
        plan: Option<UploadPlan>,
    ) -> Result<Address, TapedriveError> {
        let content_type = content_type
            .map(ContentType::from_str)
            .unwrap_or(ContentType::Unknown);
        let name = name.as_bytes();
        let flags = self.write_options.flags;
        let largest = max_track_size(self.params().await?.profile);
        // the stored size picks the shape
        let size = StorageUnits::from_bytes(data.len() as u64);
        let stored_size = get_write_size(bucket, flags, name, size)?;
        if stored_size.to_bytes() > largest as u64 {
            // an encrypted write drops a plan of the plain bytes, so only a write stored as given is held to this
            let is_encrypted = is_encrypted_write(bucket, flags, name)?;
            debug_assert!(
                is_encrypted || plan.is_none(),
                "a whole-payload plan cannot describe a streaming write"
            );
            let timer = self
                .timer(Operation::WriteStream, Phase::Total)
                .bytes(stored_size.to_bytes());
            let result = write_bytes(self, bucket, name, content_type, data).await;
            timer.finish_result(&result);
            return Ok(result?.manifest);
        }

        let stored = encrypt_if_private(self, bucket, flags, name, content_type, data).await?;
        // a plan of the plain bytes has no use for encrypted ones
        let written = write_stored_track(
            self,
            bucket,
            None,
            &stored.name,
            stored.content_type,
            stored.payload.as_slice(),
            stored.encrypted_by.keep_if_unchanged(plan),
            flags,
        )
        .await?;
        stored.encrypted_by.check_landed(&written)?;

        Ok(written.address())
    }

    /// Write a named object track, resuming or overwriting an existing one.
    ///
    /// `existing` is the object's current track address, if the caller has it
    /// (e.g. the gateway's resolved object). A matching incomplete track is
    /// finished, a matching complete one is skipped, a different one is
    /// overwritten and deleted, and an absent one is written fresh. Callers
    /// that hold the address avoid a find_track scan on the hot path. `plan`
    /// is a plan from `content_etag_named` for these bytes, which spares the encode.
    pub async fn write_or_resume_track_as(
        &self,
        operator: &impl TapeOperator,
        name: &str,
        content_type: ContentType,
        data: &[u8],
        existing: Option<Address>,
        plan: Option<UploadPlan>,
    ) -> Result<ObjectReceipt, TapedriveError> {
        let flags = self.write_options.flags;

        let stored = encrypt_if_private(
            self, operator, flags, name.as_bytes(), content_type, data).await?;
        let payload = stored.payload.as_slice();

        // the encode gives a coded object its ETag, and the write reuses it
        let size = StorageUnits::from_bytes(payload.len() as u64);
        let key_input = to_key_input(&stored.name, stored.content_type, size);
        let is_inline = inline_write_fits(key_input.as_slice(), payload.len());
        let plan = match stored.encrypted_by.keep_if_unchanged(plan) {
            _ if is_inline => None,
            Some(plan) => {
                check_plan_matches(&plan, payload)?;
                Some(plan)
            }
            None => Some(encode_blob(self, payload.to_vec(), Operation::Write).await?),
        };
        let blob = plan.as_ref().map(plan_blob);

        let track = resume_or_write_track(
            self,
            operator,
            &stored.name,
            stored.content_type,
            payload,
            stored.encrypted_by.keep_if_unchanged(existing),
            plan,
            flags,
        )
        .await?;

        stored.encrypted_by
            .check_landed(&track)?;

        Ok(ObjectReceipt {
            name: name.to_string(),
            address: track.address(),
            bytes_written: stored.size.to_bytes(),
            etag: object_etag(&track, blob.as_ref()),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ObjectWriteMode {
    Inline,
    Coded,
    Stream,
}

/// Read an object of the declared size into memory
async fn read_object<Reader: AsyncRead + Unpin>(
    size: StorageUnits,
    reader: Reader,
) -> Result<Vec<u8>, TapedriveError> {
    let expected = size.to_bytes() as usize;
    let mut data = Vec::with_capacity(expected);
    reader
        .take(size.to_bytes().saturating_add(1))
        .read_to_end(&mut data)
        .await?;
    if data.len() != expected {
        return Err(TapedriveError::InvalidArgument(
            "object reader size did not match declared size".into(),
        ));
    }

    Ok(data)
}

/// Pick how an object is written. One above the profile's largest track streams.
fn object_write_mode(
    key_input: KeyInputSlice<'_>,
    size: StorageUnits,
    profile: ErasureCode,
) -> ObjectWriteMode {
    let bytes = size.to_bytes();
    if bytes > max_track_size(profile) as u64 {
        return ObjectWriteMode::Stream;
    }
    if inline_write_fits(key_input, bytes as usize) {
        ObjectWriteMode::Inline
    } else {
        ObjectWriteMode::Coded
    }
}

/// Resume, skip, overwrite, or write a single named track.
///
/// `existing` is where the caller located this object's current track, if any:
/// the resolved object for the gateway, find_track for an SDK append. A
/// matching certified track is returned as is; a matching registered track is
/// finished by uploading any missing slices; a missing track is written fresh.
/// A track whose content differs is overwritten: the new content is written and
/// the old track deleted.
///
/// `plan` is the encode of `data`, and an inline write has none.
async fn resume_or_write_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: &[u8],
    existing: Option<Address>,
    plan: Option<UploadPlan>,
    flags: u64,
) -> Result<CompressedTrack, TapedriveError> {
    let Some(track_address) = existing else {
        return write_encoded_track(client, operator, None, name, content_type, data, plan, flags)
            .await;
    };

    let existing_track = match client.get_track(&track_address).await {
        Ok(track) => track,
        // The located track is gone or never landed: write fresh.
        Err(TapedriveError::NotFound) => {
            return write_encoded_track(
                client,
                operator,
                None,
                name,
                content_type,
                data,
                plan,
                flags,
            )
            .await;
        }
        Err(other) => return Err(other),
    };

    // Recover the expected identity the register path produces (via
    // BlobDataSlice::meta). Inline tracks certify at register, so a matching
    // inline track is already complete.
    let size = StorageUnits::from_bytes(data.len() as u64);
    let key_input = to_key_input(name, content_type, size);
    let expected_value_hash = match &plan {
        Some(plan) => get_coded_meta(plan)?.value_hash,
        None => TrackMeta::inline(data).value_hash,
    };
    let (expected_key_kind, expected_key_hash) =
        get_key_hash(key_input.as_slice(), expected_value_hash);

    let is_same = existing_track.key_kind_enum() == Some(expected_key_kind)
        && existing_track.key_hash == expected_key_hash
        && existing_track.value_hash == expected_value_hash;
    if is_same {
        // Same content: an inline track is certified at register, so a match is
        // already complete; a coded track is finished in place (skip if certified,
        // else upload missing slices).
        return match plan {
            Some(plan) => {
                client.report(Step::Planned { kind: UnitKind::Track, sizes: vec![size] });
                finish_coded_track(client, operator, existing_track, &plan, Operation::Write, LONE_UNIT)
                    .await
            }
            None => Ok(existing_track),
        };
    }

    // Different content under this name. The identity encode is the write's
    // encode too.
    let written = write_encoded_track(
        client,
        operator,
        Some(existing_track.tape_number),
        name,
        content_type,
        data,
        plan,
        flags,
    )
    .await?;
    // Delete the old file, with the chunks of a large one; best-effort, never
    // fails the write that already landed. A failure leaves it for a later
    // overwrite or sweep. The new file is one track, so it shares no chunk
    // with the old one. An immutable old track stays, and the name now
    // resolves to the new one.
    if existing_track.is_immutable() {
        return Ok(written);
    }
    if let Err(error) = delete_file(client, operator, existing_track).await {
        debug!(%error, %track_address, "overwrite delete failed; old file left for a later delete");
    }
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use tape_api::instruction::{MAX_INLINE_WRITE, MAX_NAME_LEN};
    use tape_core::encoding::{RepParams, TAPENET_PROFILE};

    use crate::testing::Cluster;

    // an object under a plain name too long to store is refused before the reader is read or any request
    #[tokio::test]
    async fn long_name() {
        let cluster = Cluster::new();
        let bucket = TapeKey::generate();
        let long = vec![b'a'; MAX_NAME_LEN + 1];
        let payload = vec![0x5Au8; 128];
        let size = StorageUnits::from_bytes(payload.len() as u64);
        let mut unread = Cursor::new(payload);

        let refused = cluster
            .client
            .store_named_object(&bucket, &long, ContentType::Unknown, size, &mut unread)
            .await;

        assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
        assert_eq!(unread.position(), 0);
        assert!(cluster.shelf.lock().expect("shelf").requests.is_empty());
    }

    #[test]
    fn write_mode() {
        let largest = max_track_size(TAPENET_PROFILE) as u64;
        let mode = |name: &[u8], bytes: u64| {
            let size = StorageUnits::from_bytes(bytes);
            let key_input = to_key_input(name, ContentType::Unknown, size);
            object_write_mode(key_input.as_slice(), size, TAPENET_PROFILE)
        };

        assert_eq!(mode(b"tiny.txt", 0), ObjectWriteMode::Inline);
        assert_eq!(mode(b"tiny.txt", 128), ObjectWriteMode::Inline);
        // The name trailer spends part of the inline budget.
        assert_eq!(mode(b"tiny.txt", MAX_INLINE_WRITE as u64), ObjectWriteMode::Coded);
        assert_eq!(mode(b"large.bin", largest), ObjectWriteMode::Coded);
        assert_eq!(mode(b"large.bin", largest + 1), ObjectWriteMode::Stream);
    }

    // a mirror streams an object that fits one track on tapenet
    #[test]
    fn mirror_streams_sooner() {
        let mirror = ErasureCode::Replication(RepParams::new(2));
        let size = StorageUnits::from_bytes(max_track_size(mirror) as u64 + 1);
        let key_input = to_key_input(b"large.bin", ContentType::Unknown, size);
        let named = key_input.as_slice();

        assert_eq!(object_write_mode(named, size, mirror), ObjectWriteMode::Stream);
        assert_eq!(object_write_mode(named, size, TAPENET_PROFILE), ObjectWriteMode::Coded);
    }
}
