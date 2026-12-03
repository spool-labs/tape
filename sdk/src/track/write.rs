use tokio::sync::Mutex;
use tracing::{debug, warn};

use tape_api::program::tapedrive::TrackAddress;
use tape_core::prelude::{CompressedTrack, StorageUnits};
use tape_core::track::data::KeyInput;
use tape_core::track::mirror::ArchiveMirror;
use tape_core::types::ContentType;
use tape_protocol::api::CertifyRes;
use tape_protocol::Api;
use tape_rpc::Rpc;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::keys::tape_key::TapeKey;
use crate::metrics::{Operation, Phase};
use crate::progress::{Step, UnitKind, LONE_UNIT};
use crate::stream::certify::certify_track;
use crate::tapedrive::Tapedrive;
use crate::track::certify::{
    certified_track, certify_once, certify_submit_with_retry, certify_with_retry,
    collect_certification, confirm_certifies, should_retry_certification,
};
use crate::track::helpers::encrypt_if_private;
use crate::track::plan::{check_plan_matches, encode_blob, UploadPlan};
use crate::track::register::{inline_write_fits, register_coded, register_inline, to_key_input};
use crate::track::upload::{upload, upload_with_retry};
use crate::transfer::uploader::UploadProgress;

pub const UNNAMED_TRACK: &[u8] = b"";
pub const UNTYPED_TRACK: ContentType = ContentType::Unknown;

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
        write_track(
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

    /// Write unnamed bytes to an existing tape as an inline track.
    ///
    /// Unnamed inline tracks are content-addressed and excluded from object listings.
    pub async fn write_inline(
        &self,
        tape_key: &TapeKey,
        raw: &[u8],
    ) -> Result<CompressedTrack, TapedriveError> {
        self.write_named_inline(
            tape_key,
            UNNAMED_TRACK,
            UNTYPED_TRACK,
            raw,
        )
        .await
    }

    /// Write named bytes to an existing tape as an inline track.
    pub async fn write_named_inline(
        &self,
        tape_key: &TapeKey,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        raw: &[u8],
    ) -> Result<CompressedTrack, TapedriveError> {
        let name = name.as_ref();
        let flags = self.write_options.flags;

        let stored = encrypt_if_private(
            self, tape_key, flags, name, content_type, raw).await?;

        let payload = stored.payload.as_slice();
        let track = self
            .write_stored_inline(tape_key, &stored.name, stored.content_type, payload)
            .await?;

        stored.encrypted_by
            .check_landed(&track)?;

        Ok(track)
    }

    /// Write a named inline track as it is, after the encryption step
    pub(crate) async fn write_stored_inline(
        &self,
        tape_key: &TapeKey,
        name: &[u8],
        content_type: ContentType,
        raw: &[u8],
    ) -> Result<CompressedTrack, TapedriveError> {
        let size = StorageUnits::from_bytes(raw.len() as u64);
        let key_input = to_key_input(name, content_type, size);
        if !inline_write_fits(key_input.as_slice(), raw.len()) {
            return Err(TapedriveError::InvalidArgument("inline write exceeds SDK transaction limit; use write_track() or write_coded()".to_string()));
        }

        let timer = self
            .timer(Operation::WriteInline, Phase::Total)
            .bytes(raw.len() as u64);

        let result = register_inline(
            self,
            tape_key,
            key_input,
            raw,
            Operation::WriteInline,
            self.write_options.flags,
        ).await;

        timer.finish_result(&result);
        result
    }

    /// Register an unnamed coded track and return the upload plan needed to land its slices.
    ///
    /// Unnamed coded tracks are content-addressed and excluded from object listings.
    pub async fn write_coded(
        &self,
        tape_key: &TapeKey,
        data: &[u8],
    ) -> Result<(CompressedTrack, UploadPlan), TapedriveError> {
        self.write_named_coded(
            tape_key,
            UNNAMED_TRACK,
            UNTYPED_TRACK,
            data,
        )
        .await
    }

    /// Register a named coded track and return the upload plan needed to land its slices.
    pub async fn write_named_coded(
        &self,
        tape_key: &TapeKey,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        data: &[u8],
    ) -> Result<(CompressedTrack, UploadPlan), TapedriveError> {
        let name = name.as_ref();
        let flags = self.write_options.flags;

        let stored = encrypt_if_private(
            self, tape_key, flags, name, content_type, data).await?;

        let payload = stored.payload.into_vec();
        let (written, plan) = self
            .write_owned_coded(tape_key, &stored.name, stored.content_type, payload)
            .await?;

        stored.encrypted_by
            .check_landed(&written)?;

        Ok((written, plan))
    }

    /// Register a named coded track as it is, moving its bytes into the encode
    pub(crate) async fn write_owned_coded(
        &self,
        tape_key: &TapeKey,
        name: &[u8],
        content_type: ContentType,
        data: Vec<u8>,
    ) -> Result<(CompressedTrack, UploadPlan), TapedriveError> {
        let timer = self
            .timer(Operation::WriteCoded, Phase::Total)
            .bytes(data.len() as u64);
        let size = StorageUnits::from_bytes(data.len() as u64);
        let flags = self.write_options.flags;

        let result = async {
            let plan = encode_blob(self, data, Operation::WriteCoded).await?;
            let key_input = to_key_input(name, content_type, size);
            register_coded(self, tape_key, key_input, plan, Operation::WriteCoded, flags).await
        }
        .await;

        timer.finish_result(&result);
        result
    }

    /// Upload the slices of a previously registered coded track.
    pub async fn upload(
        &self,
        written: &CompressedTrack,
        plan: &UploadPlan,
    ) -> Result<Vec<CertifyRes>, TapedriveError> {
        let bytes = plan.slices.iter().map(|slice| slice.data().len() as u64).sum();
        let timer = self
            .timer(Operation::Upload, Phase::Total)
            .bytes(bytes)
            .chunks(plan.slices.len() as u64);

        let result = upload(
            self,
            None,
            written,
            plan,
            Operation::Upload,
            &mut UploadProgress::default(),
        )
        .await;

        timer.finish_result(&result);
        result
    }

    /// Collect signatures and submit the certify instruction for a written track.
    pub async fn certify(
        &self,
        tape_key: &TapeKey,
        written: &CompressedTrack,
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
        written: &CompressedTrack,
        receipts: &[CertifyRes],
    ) -> Result<CompressedTrack, TapedriveError> {
        self.certify_with_receipts_as(tape_key, written, receipts)
            .await
    }

    /// Certify a written track as its owner or an authorized delegate.
    pub async fn certify_with_receipts_as(
        &self,
        operator: &impl TapeOperator,
        written: &CompressedTrack,
        receipts: &[CertifyRes],
    ) -> Result<CompressedTrack, TapedriveError> {
        let timer = self.timer(Operation::Certify, Phase::Total).chunks(1);
        let result = if written.is_certified() {
            Ok(*written)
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
) -> Result<CompressedTrack, TapedriveError> {
    let stored = encrypt_if_private(
        client, tape_key, flags, name, content_type, data).await?;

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
    stored.encrypted_by.check_landed(&written)?;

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
) -> Result<CompressedTrack, TapedriveError> {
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
) -> Result<CompressedTrack, TapedriveError> {
    let size = StorageUnits::from_bytes(data.len() as u64);
    let key_input = to_key_input(name, content_type, size);

    write_key_input_track(client, tape_key, key_input, data, plan, flags).await
}

/// Write and certify a single track for any [`KeyInput`] (including `KeyInput::Share`),
/// choosing inline when it fits the transaction limit and coded otherwise.
pub(crate) async fn write_key_input_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    key_input: KeyInput,
    data: &[u8],
    plan: Option<UploadPlan>,
    flags: u64,
) -> Result<CompressedTrack, TapedriveError> {
    let timer = client
        .timer(Operation::WriteTrack, Phase::Total)
        .bytes(data.len() as u64);
    let result = async {
        let size = StorageUnits::from_bytes(data.len() as u64);
        if inline_write_fits(key_input.as_slice(), data.len()) {
            return register_inline(client, tape_key, key_input, data, Operation::WriteTrack, flags)
                .await;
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
        let (written, plan) =
            register_coded(client, tape_key, key_input, plan, Operation::WriteTrack, flags)
                .await?;
        let address = written.address();
        client.report(Step::Storing { unit: LONE_UNIT, track: address });

        // A register landing between the tape fetch and ours breaks the
        // mirror's sequence; those writes certify through the peer path.
        let mirrored = mirror.append(&written).is_ok();

        let receipts =
            upload_with_retry(client, tape_key, &written, &plan, Operation::WriteTrack).await?;

        if !mirrored {
            let track = certify_with_retry(
                client,
                tape_key,
                &written,
                Operation::WriteTrack,
                &receipts,
            )
            .await?;
            client.report(Step::Done { track: address });
            return Ok(track);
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
        client.report(Step::Done { track: address });

        // The certify transaction is confirmed, so the on-chain leaf is
        // final; readers poll peers, so their visibility is not waited on.
        Ok(certified_track(&written))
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
    written: &CompressedTrack,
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
        certify_track(client, tape_key, &mirror, written, collected, banked, operation).await?;

    match confirm_certifies(client, signature.as_slice(), operation).await {
        Ok(()) => Ok(()),
        Err(err) if should_retry_certification(&err) => {
            warn!(error = %err, track = %written.address(), "certify did not confirm; falling back to peer proofs");
            certify_submit_with_retry(client, tape_key, written, operation, None, banked).await
        }
        Err(err) => Err(err),
    }
}
