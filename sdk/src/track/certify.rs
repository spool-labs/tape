//! Collects a stored track's signatures and lands its certify transaction

use std::time::Duration;

use futures::stream::StreamExt;
use thiserror::Error;
use tokio::time::sleep;
use tracing::{debug, warn};

use tape_api::compute::CERTIFY_TRACK_CU;
use tape_api::errors::TapeError;
use tape_api::instruction::build_certify_track_ix;
use tape_core::prelude::{CompressedTrack, EpochNumber, TrackState};
use tape_core::track::mirror::ArchiveMirror;
use tape_core::track::types::CompressedTrackProof;
use tape_crypto::prelude::Address;
use tape_protocol::api::{CertifyRes, GetTrackReq};
use tape_protocol::Api;
use tape_retry::{retry_if, Backoff, RetryConfig, Retryable};
use tape_rpc::{CommitmentLevel, Rpc, RpcError, SentTransaction};
use tape_rpc_client::parse_tape_error;

use crate::error::{TapedriveError, UploadError};
use crate::keys::operator::TapeOperator;
use crate::metrics::{Operation, Phase};
use crate::tapedrive::Tapedrive;
use crate::track::upload::{ensure_on_tape, write_retry_config, POLL_INTERVAL_MS};
use crate::track::write::WrittenTrack;
use crate::track::{bootstrap_network_state, query};
use crate::transfer::certify::{CertificationCollector, CollectedSignatures};

pub(crate) async fn certify_with_retry<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    written: &WrittenTrack,
    operation: Operation,
    banked: &[CertifyRes],
) -> Result<CompressedTrack, TapedriveError> {
    certify_submit_with_retry(client, tape_key, written, operation, None, banked).await?;

    let visible = client.timer(operation, Phase::CertifyVisible).chunks(1);
    let result = wait_for_certified_track(client, &written.address).await;
    visible.finish_result(&result);
    result
}

/// Certify a written track with a proof from a mirror seeded before its
/// register, skipping the peer proof query. The submit waits for the
/// client's commitment, so success means the certify is durable. Retryable
/// failures fall back to the peer-proof path, which keeps the collected
/// signatures and refetches the proof.
pub(crate) async fn certify_with_mirror<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &ArchiveMirror,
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

    let Ok(proof) = mirror.proof_for(written.track.track_number) else {
        return certify_submit_with_retry(
            client,
            tape_key,
            written,
            operation,
            Some(collected),
            banked,
        )
        .await;
    };

    let submitted = submit_certification_with_proof(
        client,
        tape_key,
        proof,
        &collected,
        client.rpc().rpc().commitment(),
        operation,
    )
    .await;
    match submitted {
        Ok(_) => Ok(()),
        Err(err) if should_retry_certification(&err) => {
            warn!(error = %err, track = %written.address, "mirror-proof certify failed; falling back to peer proofs");
            let collected = (!needs_fresh_signatures(&err)).then_some(collected);
            certify_submit_with_retry(client, tape_key, written, operation, collected, banked).await
        }
        Err(err) => Err(err),
    }
}

/// Submit certification with retry, without waiting for peer visibility.
///
/// Signatures are collected once and reused across submit retries; the
/// proof refetches on every attempt since it must match the current tape
/// root. Only signature-scoped rejections force a fresh collection.
pub(crate) async fn certify_submit_with_retry<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    written: &WrittenTrack,
    operation: Operation,
    mut collected: Option<CollectedSignatures>,
    banked: &[CertifyRes],
) -> Result<(), TapedriveError> {
    let mut backoff = Backoff::new(write_retry_config());

    loop {
        match certify_once(client, tape_key, written, operation, &mut collected, banked).await {
            Ok(()) => return Ok(()),
            Err(err) if should_retry_certification(&err) => {
                ensure_on_tape(client, &written.track).await?;
                if needs_fresh_signatures(&err) {
                    // An epoch roll invalidates the cached committee along
                    // with the signatures; force the next collect to verify.
                    collected = None;
                    client.state().invalidate();
                }
                warn!(error = %err, track = %written.address, "certify attempt failed; retrying");
                match backoff.next_delay() {
                    Some(delay) => sleep(delay).await,
                    None => return Err(err),
                }
            }
            Err(err) => return Err(err),
        }
    }
}

/// One certification attempt: collect signatures unless the cache already
/// holds them, then submit. The cache survives across retries so a dropped
/// transaction or stale proof does not pay for a full re-collect.
pub(crate) async fn certify_once<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    written: &WrittenTrack,
    operation: Operation,
    collected: &mut Option<CollectedSignatures>,
    banked: &[CertifyRes],
) -> Result<(), TapedriveError> {
    let signatures = match collected.take() {
        Some(signatures) => signatures,
        None => collect_certification(client, written, operation, banked).await?,
    };
    let result = submit_certification(client, tape_key, written, &signatures, operation).await;
    *collected = Some(signatures);
    result
}

/// Collect the certification signatures for a stored track. Signatures sign
/// the track's leaf hash, so collection needs the slices on nodes but has no
/// dependency on other tracks' certifies.
pub(crate) async fn collect_certification<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    written: &WrittenTrack,
    operation: Operation,
    banked: &[CertifyRes],
) -> Result<CollectedSignatures, TapedriveError> {
    let collect = client.timer(operation, Phase::CertifyCollect);
    let result = async {
        let state = bootstrap_network_state(client, Some(operation)).await?;
        let collector = CertificationCollector::with_defaults();
        collector
            .collect_signatures(
                client.api.as_ref(),
                &written.address,
                written.track.group,
                &state,
                banked,
            )
            .await
            .map_err(TapedriveError::Certification)
    }
    .await;
    collect.finish_result(&result);
    result
}

/// Fetch the proof and submit the certify transaction using signatures that
/// were already collected. The proof is only valid against the tape root left
/// by the previous certify, so calls on one tape must stay ordered.
pub(crate) async fn submit_certification<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    written: &WrittenTrack,
    collected: &CollectedSignatures,
    operation: Operation,
) -> Result<(), TapedriveError> {
    let proof_timer = client.timer(operation, Phase::CertifyProof);
    let proof = query::query_track_proof(client, &written.address).await;
    proof_timer.finish_result(&proof);
    let proof = proof?;

    submit_certification_with_proof(
        client,
        tape_key,
        proof,
        collected,
        client.rpc().rpc().commitment(),
        operation,
    )
    .await
    .map(|_| ())
}

/// Submit the certify transaction for a prebuilt proof, waiting for the given
/// commitment. The proof is only valid against the tape root left by the
/// previous certify, so calls on one tape must stay ordered regardless of
/// commitment. Certifies always skip preflight: they sit on the
/// latency-sensitive write path and rejections are not expected in steady
/// state.
pub(crate) async fn submit_certification_with_proof<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    proof: CompressedTrackProof,
    collected: &CollectedSignatures,
    commitment: CommitmentLevel,
    operation: Operation,
) -> Result<Option<SentTransaction>, TapedriveError> {
    let payer = client.payer()?;
    let tape_signer = tape_key.keypair();

    let certify_ix = build_certify_track_ix(
        payer.pubkey().into(),
        tape_key.pubkey().into(),
        proof,
        EpochNumber(collected.epoch),
        collected.group,
        collected.bitmap,
        collected.aggregated_signature,
    );

    let submit = client.timer(operation, Phase::CertifySubmit);
    let sent = client
        .rpc()
        .send_instructions_with_signers_and_compute_unit_limit(
            payer,
            CERTIFY_TRACK_CU,
            vec![certify_ix],
            &[tape_signer],
            commitment,
            true,
        )
        .await;
    let result = match sent {
        Ok(signature) => Ok(Some(signature)),
        Err(err) => match parse_tape_error(&err) {
            Some(TapeError::AlreadyCertified) => Ok(None),
            _ => Err(TapedriveError::Rpc(err)),
        },
    };
    if result.is_ok() {
        // The program accepted signatures for the collected epoch, which
        // proves the cached committee is current; batches skip the next
        // trust-window system read.
        client.state().touch();
    }
    submit.finish_result(&result);
    result
}

/// Wait for certifies sent at processed to reach the client's commitment
pub(crate) async fn confirm_certifies<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    signatures: &[SentTransaction],
    operation: Operation,
) -> Result<(), TapedriveError> {
    let confirm = client
        .timer(operation, Phase::CertifyVisible)
        .chunks(signatures.len() as u64);
    let waits = signatures
        .iter()
        .map(|signature| client.rpc().rpc().wait_for_signature(signature));
    let mut result = Ok(());
    for waited in futures::future::join_all(waits).await {
        let executed = match waited {
            Ok(executed) => executed,
            Err(error) => {
                result = Err(TapedriveError::Rpc(error));
                break;
            }
        };
        if let Err(error) = executed {
            result = Err(TapedriveError::Rpc(RpcError::Transaction {
                message: error.to_string(),
                err: Some(error),
                simulated: false,
            }));
            break;
        }
    }
    confirm.finish_result(&result);
    result
}

pub(crate) async fn wait_for_certified_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    track: &Address,
) -> Result<CompressedTrack, TapedriveError> {
    let result = retry_if(
        completion_poll_config(),
        None,
        || async {
            // Race every peer and accept the first response that is already
            // certified: the fastest responder may lag the certify tx, so a
            // fresh answer from any node wins over a quick stale one.
            let peers = query::queryable_peers(client)
                .await
                .map_err(TrackCompletionError::from)?;
            let mut requests = query::race_peers(peers, |node| {
                let req = GetTrackReq { track: *track };
                async move { client.api.get_track(node, &req).await }
            });

            let mut uncertified = None;
            while let Some(result) = requests.next().await {
                if let Ok(res) = result {
                    if res.track.is_certified() {
                        return Ok(res.track);
                    }
                    uncertified = Some(res.track);
                }
            }

            match uncertified {
                Some(_) => Err(TrackCompletionError::NotCertifiedYet),
                None => Err(TrackCompletionError::Client(TapedriveError::NotFound)),
            }
        },
        should_retry_track_completion,
    )
    .await;

    match result {
        Ok(track) => Ok(track),
        Err(TrackCompletionError::Client(err)) => Err(err),
        // Nodes can trail the chain; the track account is the last word.
        Err(TrackCompletionError::NotCertifiedYet) => {
            match client.get_track(track).await {
                Ok(track) if track.is_certified() => Ok(track),
                _ => Err(TapedriveError::Upload(UploadError::Network(
                    "track never became visible as certified".into(),
                ))),
            }
        }
    }
}

/// The track leaf the on-chain certify handler writes: certification flips
/// the state to certified and changes nothing else.
pub(crate) fn certified_track(track: &CompressedTrack) -> CompressedTrack {
    let mut updated = *track;
    updated.state = TrackState::Certified.into();
    updated
}

pub(crate) fn should_retry_certification(err: &TapedriveError) -> bool {
    match err {
        TapedriveError::NotFound => true,
        TapedriveError::Certification(_) => true,
        TapedriveError::Peer(err) => err.is_retryable(),
        TapedriveError::RateLimited { .. } => true,
        TapedriveError::Rpc(rpc) => {
            matches!(
                parse_tape_error(rpc),
                Some(TapeError::BadSignature | TapeError::BadProof | TapeError::EpochChanged)
            )
                || matches!(rpc, RpcError::TransactionExpired(_))
                || rpc.is_retriable()
        }
        _ => false,
    }
}

/// True when a rejection invalidates the collected signatures themselves,
/// rather than the proof or the transaction attempt.
pub(crate) fn needs_fresh_signatures(err: &TapedriveError) -> bool {
    if is_epoch_changed(err) {
        return true;
    }

    match err {
        TapedriveError::Rpc(rpc) => matches!(parse_tape_error(rpc), Some(TapeError::BadSignature)),
        _ => false,
    }
}

/// True when the program refused because the chain's epoch moved past the one
/// the transaction addresses its group account by
pub(crate) fn is_epoch_changed(err: &TapedriveError) -> bool {
    match err {
        TapedriveError::Rpc(rpc) => {
            matches!(parse_tape_error(rpc), Some(TapeError::EpochChanged))
        }
        _ => false,
    }
}

/// Flat short poll for states that land within seconds; a backoff would
/// oversleep the arrival.
pub(crate) fn completion_poll_config() -> RetryConfig {
    RetryConfig {
        base_delay: Duration::from_millis(POLL_INTERVAL_MS),
        max_delay: Duration::from_millis(POLL_INTERVAL_MS),
        max_retries: Some(40),
    }
}

#[derive(Debug, Error)]
enum TrackCompletionError {
    #[error(transparent)]
    Client(#[from] TapedriveError),

    #[error("track not certified yet")]
    NotCertifiedYet,
}

fn should_retry_track_completion(err: &TrackCompletionError) -> bool {
    match err {
        TrackCompletionError::NotCertifiedYet => true,
        TrackCompletionError::Client(TapedriveError::NotFound) => true,
        TrackCompletionError::Client(TapedriveError::Peer(err)) => err.is_retryable(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use tape_crypto::tx::Txid;
    use tape_protocol::api::ApiError;

    use super::{
        is_epoch_changed, needs_fresh_signatures, should_retry_certification, RpcError, TapeError,
        TapedriveError,
    };

    fn rejected(error: TapeError) -> TapedriveError {
        let code = u32::from(error);
        TapedriveError::Rpc(RpcError::Transaction {
            err: None,
            message: format!("custom program error: {code:#x}"),
            simulated: false,
        })
    }

    // Certification should retry when proof visibility lags behind peer state.
    #[test]
    fn stale_proof() {
        assert!(should_retry_certification(&TapedriveError::Peer(
            ApiError::StaleTrackProof,
        )));
    }

    #[test]
    fn missing_proof() {
        assert!(should_retry_certification(&TapedriveError::NotFound));
    }

    // EpochChanged means signatures were collected against a now-stale epoch;
    // certify_with_retry must recollect from peers, not just resubmit.
    #[test]
    fn epoch_change() {
        assert!(should_retry_certification(&rejected(TapeError::EpochChanged)));
    }

    // Rejections of the signatures themselves are retryable only with a fresh collection.
    #[test]
    fn dead_signatures() {
        for error in [TapeError::BadSignature, TapeError::EpochChanged] {
            assert!(needs_fresh_signatures(&rejected(error)));
            assert!(should_retry_certification(&rejected(error)));
        }
    }

    // A stale proof and transport failures leave the collected signatures usable.
    #[test]
    fn live_signatures() {
        assert!(!needs_fresh_signatures(&rejected(TapeError::BadProof)));
        assert!(!needs_fresh_signatures(&TapedriveError::NotFound));
        assert!(!needs_fresh_signatures(&TapedriveError::Peer(
            ApiError::StaleTrackProof,
        )));
    }

    // the epoch turning under a certify reads apart from every other refusal
    #[test]
    fn epoch_turn_verdict() {
        let turned = TapedriveError::Rpc(RpcError::Request(
            "RPC response error: Error processing Instruction 1: custom program error: 0x34"
                .to_string(),
        ));
        let bad_proof = TapedriveError::Rpc(RpcError::Request(
            "RPC response error: Error processing Instruction 1: custom program error: 0x70"
                .to_string(),
        ));

        assert!(is_epoch_changed(&turned));
        assert!(!is_epoch_changed(&bad_proof));
        assert!(!is_epoch_changed(&TapedriveError::NotFound));

        // both still retry, so the run only changes which way it retries
        assert!(should_retry_certification(&turned));
        assert!(should_retry_certification(&bad_proof));
    }

    // an expired certify never landed, so a fresh one goes out on the signatures already collected
    #[test]
    fn expired_certify() {
        let expired = TapedriveError::Rpc(RpcError::TransactionExpired(Txid::default()));

        assert!(should_retry_certification(&expired));
        assert!(!needs_fresh_signatures(&expired));
    }
}
