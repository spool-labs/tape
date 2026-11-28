use tokio::sync::Mutex;
use tracing::{debug, warn};

use tape_core::prelude::{CompressedTrack, StorageUnits};
use tape_core::track::mirror::ArchiveMirror;
use tape_core::types::ContentType;
use tape_crypto::prelude::{Address, Hash};
use tape_protocol::api::CertifyRes;
use tape_protocol::Api;
use tape_rpc::Rpc;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::keys::tape_key::TapeKey;
use crate::metrics::{Operation, Phase};
use crate::progress::{Step, UnitKind, LONE_UNIT};
use crate::stream::certify::certify_chunk;
use crate::tapedrive::Tapedrive;
use crate::track::certify::{
    certified_track, certify_once, certify_submit_with_retry, certify_with_retry,
    collect_certification, confirm_certifies, should_retry_certification,
};
use crate::track::helpers::encrypt_if_private;
use crate::track::plan::{check_plan_matches, encode_blob, UploadPlan};
use crate::track::register::{inline_write_fits, register_blob, register_raw};
use crate::track::upload::{upload, upload_with_retry};
use crate::transfer::uploader::UploadProgress;

pub const UNNAMED_TRACK: &[u8] = b"";
pub const UNTYPED_TRACK: ContentType = ContentType::Unknown;

#[derive(Clone)]
pub struct WrittenTrack {
    pub address: Address,
    pub track: CompressedTrack,
}

/// A completed object write: the track, and the ETag the object index will
/// record for it.
pub struct ObjectWrite {
    pub track: CompressedTrack,
    pub etag: Hash,
}

impl ObjectWrite {
    /// An inline track is its own content, so the track row carries the ETag.
    pub(crate) fn inline(track: CompressedTrack) -> Self {
        let etag = track.value_hash;
        Self { track, etag }
    }

    pub(crate) fn coded(track: CompressedTrack, commitment: Hash) -> Self {
        Self {
            track,
            etag: commitment,
        }
    }
}

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {

    /// Write an unnamed content-addressed track to an existing tape.
    ///
    /// Unnamed tracks are excluded from object listings. Returns once
    /// certification is confirmed on-chain; peers may lag briefly.
    pub async fn write_track(
        &self,
        tape_key: &TapeKey,
        data: &[u8],
    ) -> Result<CompressedTrack, TapedriveError> {
        self.write_named_track(
            tape_key,
            UNNAMED_TRACK,
            UNTYPED_TRACK,
            data,
        )
        .await
    }

    /// Write a named track to an existing tape.
    ///
    /// Named tracks on non-system tapes are materialized into object
    /// listings. Returns once certification is confirmed on-chain; peers may
    /// lag briefly.
    pub async fn write_named_track(
        &self,
        tape_key: &TapeKey,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        data: &[u8],
    ) -> Result<CompressedTrack, TapedriveError> {
        self.write_named_track_as(tape_key, name, content_type, data, None)
            .await
    }

    /// Write a named track to an existing tape.
    ///
    /// `plan` lets a caller that already encoded these bytes, deciding whether
    /// to write at all, hand that encode over instead of paying for it twice.
    pub async fn write_named_track_as(
        &self,
        operator: &impl TapeOperator,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        data: &[u8],
        plan: Option<UploadPlan>,
    ) -> Result<CompressedTrack, TapedriveError> {
        write_track_only(
            self,
            operator,
            name.as_ref(),
            content_type,
            data,
            plan,
            self.write_options.flags,
        )
        .await
    }

    /// Write unnamed raw bytes to an existing tape.
    ///
    /// Unnamed raw tracks are content-addressed and excluded from object listings.
    pub async fn write_raw(
        &self,
        tape_key: &TapeKey,
        raw: &[u8],
    ) -> Result<CompressedTrack, TapedriveError> {
        self.write_named_raw(
            tape_key,
            UNNAMED_TRACK,
            UNTYPED_TRACK,
            raw,
        )
        .await
    }

    /// Write named raw bytes to an existing tape.
    pub async fn write_named_raw(
        &self,
        tape_key: &TapeKey,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        raw: &[u8],
    ) -> Result<CompressedTrack, TapedriveError> {
        let name = name.as_ref();
        let flags = self.write_options.flags;

        let stored = encrypt_if_private(
            tape_key, flags, name, content_type, raw).await?;

        let payload = stored.payload.as_slice();
        let track = self
            .write_stored_raw(tape_key, &stored.name, stored.content_type, payload)
            .await?;

        stored.encrypted_by
            .check_landed(&track)?;

        Ok(track)
    }

    /// Write named raw bytes as they are, after the encryption step
    pub(crate) async fn write_stored_raw(
        &self,
        tape_key: &TapeKey,
        name: &[u8],
        content_type: ContentType,
        raw: &[u8],
    ) -> Result<CompressedTrack, TapedriveError> {
        if !inline_write_fits(name, raw.len()) {
            return Err(TapedriveError::InvalidArgument("raw inline write exceeds SDK transaction limit; use write_track() or write_blob()".to_string()));
        }

        let timer = self
            .timer(Operation::WriteRaw, Phase::Total)
            .bytes(raw.len() as u64);

        let result = register_raw(
            self,
            tape_key,
            name,
            content_type,
            StorageUnits::from_bytes(raw.len() as u64),
            raw,
            Operation::WriteRaw,
            self.write_options.flags,
        ).await;

        timer.finish_result(&result);

        let written = result?;
        Ok(written.track)
    }

    /// Register an unnamed blob track and return the upload plan needed to land its slices.
    ///
    /// Unnamed blob tracks are content-addressed and excluded from object listings.
    pub async fn write_blob(
        &self,
        tape_key: &TapeKey,
        data: &[u8],
    ) -> Result<(WrittenTrack, UploadPlan), TapedriveError> {
        self.write_named_blob(
            tape_key,
            UNNAMED_TRACK,
            UNTYPED_TRACK,
            data,
        )
        .await
    }

    /// Register a named blob track and return the upload plan needed to land its slices.
    pub async fn write_named_blob(
        &self,
        tape_key: &TapeKey,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        data: &[u8],
    ) -> Result<(WrittenTrack, UploadPlan), TapedriveError> {
        let name = name.as_ref();
        let flags = self.write_options.flags;

        let stored = encrypt_if_private(
            tape_key, flags, name, content_type, data).await?;

        let payload = stored.payload.into_vec();
        let (written, plan) = self
            .write_owned_blob(tape_key, &stored.name, stored.content_type, payload)
            .await?;

        stored.encrypted_by
            .check_landed(&written.track)?;

        Ok((written, plan))
    }

    /// Register a named blob track as it is, moving its bytes into the encode
    pub(crate) async fn write_owned_blob(
        &self,
        tape_key: &TapeKey,
        name: &[u8],
        content_type: ContentType,
        data: Vec<u8>,
    ) -> Result<(WrittenTrack, UploadPlan), TapedriveError> {
        let timer = self
            .timer(Operation::WriteBlob, Phase::Total)
            .bytes(data.len() as u64);
        let size = StorageUnits::from_bytes(data.len() as u64);
        let flags = self.write_options.flags;

        let result = async {
            let plan = encode_blob(self, data, Operation::WriteBlob).await?;
            register_blob(
                self,
                tape_key,
                name,
                content_type,
                size,
                plan,
                Operation::WriteBlob,
                flags,
            )
            .await
        }
        .await;

        timer.finish_result(&result);
        result
    }

    /// Upload blob slices for a previously written blob track.
    pub async fn upload(
        &self,
        written: &WrittenTrack,
        plan: &UploadPlan,
    ) -> Result<Vec<CertifyRes>, TapedriveError> {
        let bytes = plan.slices.iter().map(|slice| slice.data().len() as u64).sum();
        let timer = self
            .timer(Operation::Upload, Phase::Total)
            .bytes(bytes)
            .chunks(plan.slices.len() as u64);

        let result = upload(
            self,
            written,
            plan,
            Operation::Upload,
            &mut UploadProgress::default(),
        ).await;

        timer.finish_result(&result);
        result
    }

    /// Collect signatures and submit the certify instruction for a written track.
    pub async fn certify(
        &self,
        tape_key: &TapeKey,
        written: &WrittenTrack,
    ) -> Result<(), TapedriveError> {
        let timer = self.timer(Operation::Certify, Phase::Total).chunks(1);

        let result =
            certify_once(self, tape_key, written, Operation::Certify, &mut None, &[]).await;

        timer.finish_result(&result);
        result
    }

    /// Certify a written track using receipts returned by [`Self::upload`].
    ///
    /// Tracks already certified during registration return immediately.
    /// Otherwise this waits for certification to confirm and become visible
    /// to storage peers. Supplying upload receipts avoids recollecting them.
    pub async fn certify_with_receipts(
        &self,
        tape_key: &TapeKey,
        written: &WrittenTrack,
        receipts: &[CertifyRes],
    ) -> Result<CompressedTrack, TapedriveError> {
        self.certify_with_receipts_as(tape_key, written, receipts)
            .await
    }

    /// Certify a written track as its owner or an authorized delegate.
    pub async fn certify_with_receipts_as(
        &self,
        operator: &impl TapeOperator,
        written: &WrittenTrack,
        receipts: &[CertifyRes],
    ) -> Result<CompressedTrack, TapedriveError> {
        let timer = self.timer(Operation::Certify, Phase::Total).chunks(1);
        let result = if written.track.is_certified() {
            Ok(written.track)
        } else {
            certify_with_retry(
                self,
                operator,
                written,
                Operation::Certify,
                receipts,
            )
            .await
        };

        timer.finish_result(&result);
        result
    }
}

/// Write a track and report only the track, for callers with no object ETag to
/// answer with.
pub async fn write_track_only<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: &[u8],
    plan: Option<UploadPlan>,
    flags: u64,
) -> Result<CompressedTrack, TapedriveError> {
    write_track(client, tape_key, name, content_type, data, plan, flags)
        .await
        .map(|written| written.track)
}

/// Write a single track, registering, uploading, and certifying it
///
/// Returns once certification is confirmed on-chain. Peers may lag briefly
/// before reporting the track certified.
///
/// `plan` must be the encode of `data`; it only skips work, it does not change
/// what is written. `prepare_plan` is a pure function of the profile and the
/// bytes, so a plan from `content_etag` with this network's profile is
/// identical to the one this would otherwise build; an unpaired plan is refused.
///
/// A write that carries the private flag is encrypted when the operator gives
/// a read key, and then takes no plan. With no read key its bytes must
/// already be an encrypted object.
pub async fn write_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: &[u8],
    plan: Option<UploadPlan>,
    flags: u64,
) -> Result<ObjectWrite, TapedriveError> {
    let stored = encrypt_if_private(
        tape_key, flags, name, content_type, data).await?;

    let written = write_stored_track(
        client,
        tape_key,
        &stored.name,
        stored.content_type,
        stored.payload.as_slice(),
        stored.encrypted_by.keep_if_unchanged(plan),
        flags,
    )
    .await?;
    stored.encrypted_by.check_landed(&written.track)?;

    Ok(written)
}

/// Write a single track as it is, after the encryption step
pub(crate) async fn write_stored_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: &[u8],
    plan: Option<UploadPlan>,
    flags: u64,
) -> Result<ObjectWrite, TapedriveError> {
    if let Some(plan) = &plan {
        check_plan_matches(plan, data)?;
    }
    write_encoded_track(client, tape_key, name, content_type, data, plan, flags).await
}

/// Write a single track with a plan already known to be the encode of `data`
pub(crate) async fn write_encoded_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: &[u8],
    plan: Option<UploadPlan>,
    flags: u64,
) -> Result<ObjectWrite, TapedriveError> {
    let timer = client
        .timer(Operation::WriteTrack, Phase::Total)
        .bytes(data.len() as u64);
    let result = async {
        let size = StorageUnits::from_bytes(data.len() as u64);
        if inline_write_fits(name, data.len()) {
            let written = register_raw(
                client,
                tape_key,
                name,
                content_type,
                size,
                data,
                Operation::WriteTrack,
                flags,
            )
            .await?;
            return Ok(ObjectWrite::inline(written.track));
        }

        client.report(Step::Planned { kind: UnitKind::Track, sizes: vec![size] });

        // The tape fetched before the register carries the track tree the
        // certify proof is built against; the processed-level register lets
        // the confirmed wait ride the event fetch.
        let tape = client.get_tape(&tape_key.address()).await?;
        let mut mirror = ArchiveMirror::new(&tape.tracks);

        let plan = match plan {
            Some(plan) => plan,
            None => {
                client.report(Step::Encoding { unit: LONE_UNIT });
                encode_blob(client, data.to_vec(), Operation::WriteTrack).await?
            }
        };
        client.report(Step::Registering { unit: LONE_UNIT });
        let (written, plan) = register_blob(
            client,
            tape_key,
            name,
            content_type,
            size,
            plan,
            Operation::WriteTrack,
            flags,
        )
        .await?;
        let commitment = plan.commitment_hash;
        client.report(Step::Storing { unit: LONE_UNIT, track: written.address });

        // A register landing between the tape fetch and ours breaks the
        // mirror's sequence; those writes certify through the peer path.
        let mirrored = mirror.append(&written.track).is_ok();

        let receipts = upload_with_retry(client, &written, &plan, Operation::WriteTrack).await?;

        if !mirrored {
            let track = certify_with_retry(
                client,
                tape_key,
                &written,
                Operation::WriteTrack,
                &receipts,
            )
            .await?;
            client.report(Step::Done { track: written.address });
            return Ok(ObjectWrite::coded(track, commitment));
        }

        certify_with_mirror(
            client,
            tape_key,
            mirror,
            &written,
            Operation::WriteTrack,
            &receipts,
        )
        .await?;
        client.report(Step::Done { track: written.address });

        // The certify transaction is confirmed, so the on-chain leaf is
        // final; readers poll peers, so their visibility is not waited on.
        Ok(ObjectWrite::coded(certified_track(&written.track), commitment))
    }
    .await;
    timer.finish_result(&result);
    result
}

/// Certify a stored track against the mirror seeded before its register, and wait for the client's commitment
///
/// A failed signature collection and a certify that never confirms both go to
/// the peer-proof path, which retries.
async fn certify_with_mirror<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: ArchiveMirror,
    written: &WrittenTrack,
    operation: Operation,
    banked: &[CertifyRes],
) -> Result<(), TapedriveError> {
    let collected = match collect_certification(client, written, operation, banked).await {
        Ok(collected) => collected,
        Err(err) if should_retry_certification(&err) => {
            debug!(error = %err, "signature collection failed; falling back to peer proofs");
            return certify_submit_with_retry(client, tape_key, written, operation, None, banked)
                .await;
        }
        Err(err) => return Err(err),
    };

    let mirror = Mutex::new(mirror);
    let signature =
        certify_chunk(client, tape_key, &mirror, written, collected, banked, operation).await?;

    match confirm_certifies(client, signature.as_slice(), operation).await {
        Ok(()) => Ok(()),
        Err(err) if should_retry_certification(&err) => {
            warn!(error = %err, track = %written.address, "certify did not confirm; falling back to peer proofs");
            certify_submit_with_retry(client, tape_key, written, operation, None, banked).await
        }
        Err(err) => Err(err),
    }
}
