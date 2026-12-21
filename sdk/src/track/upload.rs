//! Pushes a track's slices to its storage nodes

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use tokio::time::sleep;
use tracing::{debug, info, warn};

use tape_api::program::tapedrive::TrackAddress;
use tape_core::prelude::CompressedTrack;
use tape_crypto::address::Address;
use tape_crypto::SigningKey;
use tape_peer_manager::PeerManagerError;
use tape_protocol::api::{with_read_auth, GetTrackDataReq, ReadAuth};
use tape_protocol::Api;
use tape_retry::{Backoff, RetryConfig, Retryable};
use tape_rpc::{Rpc, RpcError};

use crate::error::{TapedriveError, UploadError};
use crate::keys::operator::TapeOperator;
use crate::metrics::{Operation, Phase};
use crate::tapedrive::Tapedrive;
use crate::track::plan::UploadPlan;
use crate::track::{bootstrap_network_state, params_of};
use crate::transfer::uploader::{DistributedUploader, SliceWithProof, UploadProgress};

/// Poll cadence for visibility and listing waits.
pub(crate) const POLL_INTERVAL_MS: u64 = 400;

/// How long to wait for a track to become visible before giving up.
const VISIBILITY_TIMEOUT: Duration = Duration::from_secs(45);

pub(crate) async fn upload_with_retry<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    written: &CompressedTrack,
    plan: &UploadPlan,
    operation: Operation,
) -> Result<(), TapedriveError> {
    // Retries push only spools that are still missing.
    let mut progress = UploadProgress::default();
    let mut backoff = Backoff::new(write_retry_config(client.write_options.max_upload_retries));
    loop {
        match upload(
            client,
            Some(operator.signing_key()),
            written,
            plan,
            operation,
            &mut progress,
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(err) if should_retry_upload(&err) => {
                ensure_on_tape(client, written).await?;
                warn!(error = %err, track = %written.address(), "upload attempt failed; retrying");
                match backoff.next_delay() {
                    Some(delay) => sleep(delay).await,
                    None => return Err(err),
                }
            }
            Err(err) if is_upload_window_expired(&err) => {
                ensure_on_tape(client, written).await?;
                return Err(err);
            }
            Err(err) => return Err(err),
        }
    }
}

/// Upload a track's slices, attempting immediately before any visibility
/// wait. Nodes ingest a register within milliseconds and slice-level
/// failures are retryable or left for recovery, so the eager attempt is
/// cheap and usually saves the whole visibility poll; only a retryable
/// failure falls back to waiting for quorum before trying again.
pub(crate) async fn upload<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    signer: Option<&SigningKey>,
    written: &CompressedTrack,
    plan: &UploadPlan,
    operation: Operation,
    progress: &mut UploadProgress,
) -> Result<(), TapedriveError> {
    let eager = upload_once(client, written, plan.slices.clone(), operation, progress).await;
    match eager {
        Ok(()) => return Ok(()),
        Err(err) if should_retry_upload(&err) => {
            debug!(error = %err, "eager upload failed; waiting for track visibility");
        }
        Err(err) => return Err(err),
    }

    let visibility = client.timer(operation, Phase::Visibility);

    let result = wait_for_visibility(client, signer, written, operation).await;

    visibility.finish_result(&result);
    result?;

    upload_once(client, written, plan.slices.clone(), operation, progress).await
}

/// End a write whose track is no longer on its tape. The tape was closed,
/// rewound or renewed after the track was registered, so no retry can store
/// it. The retry loops ask after a failed attempt.
///
/// Only the chain's answer counts. A failed read of the tape leaves the
/// caller to its retry.
pub(crate) async fn ensure_on_tape<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    track: &CompressedTrack,
) -> Result<(), TapedriveError> {
    let has_left = match client.get_tape(&track.tape).await {
        Ok(tape) => {
            tape.id != track.tape_number || track.track_number < tape.tracks.tree_start()
        }
        Err(TapedriveError::Rpc(RpcError::AccountNotFound(_))) => true,
        Err(_) => false,
    };

    match has_left {
        true => Err(TapedriveError::TrackLeftTape),
        false => Ok(()),
    }
}

pub(crate) fn write_retry_config(max_retries: Option<usize>) -> RetryConfig {
    RetryConfig {
        base_delay: Duration::from_secs(1),
        max_delay: Duration::from_secs(60),
        max_retries: max_retries.map(|n| u32::try_from(n).unwrap_or(u32::MAX)),
    }
}

async fn upload_once<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    written: &CompressedTrack,
    slices: Vec<SliceWithProof>,
    operation: Operation,
    progress: &mut UploadProgress,
) -> Result<(), TapedriveError> {
    let bytes = slices.iter().map(|slice| slice.data().len() as u64).sum();
    let chunks = slices.len() as u64;

    let locate = client.timer(operation, Phase::Locate);
    let state = bootstrap_network_state(client, Some(operation)).await;
    locate.finish_result(&state);

    let state = state?;

    let uploader = DistributedUploader::new(
        written.address(),
        written.group,
        slices,
        &state,
        client.write_options.slice_concurrency,
    )
    .map_err(TapedriveError::Upload)?
    .with_reputation(client.reputation.clone())
    .with_gate(client.push_gate.clone())
    .with_progress(client.progress.clone());

    let store = client
        .timer(operation, Phase::Store)
        .bytes(bytes)
        .chunks(chunks);

    let result = uploader
        .upload_all(client.api.clone(), progress)
        .await
        .map_err(TapedriveError::Upload);

    store.finish_result(&result);
    result
}

async fn wait_for_visibility<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    signer: Option<&SigningKey>,
    written: &CompressedTrack,
    operation: Operation,
) -> Result<(), TapedriveError> {
    let track_address = written.address();

    let (peers, required) = if client.api.is_gateway() {
        (vec![Address::default()], 1)
    } else {
        let state = bootstrap_network_state(client, Some(operation)).await?;
        let group_peers = state.group_peers(written.group);
        let required = params_of(&state)?.thresholds.certify as usize;

        let mut seen = HashSet::new();
        let peers: Vec<_> = group_peers
            .iter()
            .filter(|(_, node_id)| seen.insert(*node_id))
            .map(|(_, node_id)| *node_id)
            .collect();
        (peers, required)
    };
    let target = peers.len();

    let auth = match (written.is_private(), signer) {
        (true, Some(kp)) => Some(ReadAuth::issue_default(kp, written.tape)),
        _ => client.effective_track_read_auth(written),
    };

    let mut attempt = 0usize;
    let started = std::time::Instant::now();
    let mut first_seen: HashMap<Address, u64> = HashMap::new();

    with_read_auth(auth, async {
        loop {
            // Probe every peer concurrently: a round costs one round-trip
            // instead of one per peer.
            let probes = peers.iter().map(|node_id| async move {
                let req = GetTrackDataReq {
                    track: track_address,
                };
                match client.api.get_track_data(*node_id, &req).await {
                    Ok(_) => (*node_id, true),
                    Err(error) => {
                        debug!(
                            node = %node_id,
                            error = %error,
                            "track metadata not yet visible on node"
                        );
                        (*node_id, false)
                    }
                }
            });
            let answers = futures::future::join_all(probes).await;
            let elapsed_ms = started.elapsed().as_millis() as u64;

            // Whether owners flip together or on their own schedules is the
            // difference between one gate opening and each node catching up, and
            // only the per-node arrival time distinguishes them.
            for (node, is_visible) in &answers {
                if *is_visible && !first_seen.contains_key(node) {
                    first_seen.insert(*node, elapsed_ms);
                    debug!(
                        node = %node,
                        at_ms = elapsed_ms,
                        attempt,
                        "track became visible on node"
                    );
                }
            }

            let visible = answers.iter().filter(|(_, seen)| *seen).count();
            debug!(
                attempt,
                visible,
                required,
                target,
                elapsed_ms,
                "visibility round"
            );

            if visible >= required {
                info!(
                    visible,
                    target,
                    required,
                    attempts = attempt + 1,
                    elapsed_ms,
                    spread_ms = first_seen.values().max().copied().unwrap_or(0)
                        - first_seen.values().min().copied().unwrap_or(0),
                    "track metadata visible"
                );
                return Ok(());
            }

            attempt += 1;
            if started.elapsed() >= VISIBILITY_TIMEOUT {
                return Err(TapedriveError::Upload(UploadError::Network(format!(
                    "track metadata visible on {visible}/{target} nodes, need {required} \
                     after {:.1}s",
                    started.elapsed().as_secs_f64()
                ))));
            }

            if attempt.is_multiple_of(5) {
                warn!(
                    attempt,
                    visible,
                    target,
                    required,
                    "track metadata not yet visible on required nodes"
                );
            }

            sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
        }
    })
    .await
}

fn is_upload_window_expired(err: &TapedriveError) -> bool {
    matches!(
        err,
        TapedriveError::Upload(UploadError::UploadWindowExpired)
            | TapedriveError::Upload(UploadError::Peer(
                tape_protocol::ApiError::UploadWindowExpired
            ))
    )
}

fn should_retry_upload(err: &TapedriveError) -> bool {
    match err {
        TapedriveError::Upload(UploadError::EpochChanged { .. })
        | TapedriveError::Upload(UploadError::InsufficientQuorum { .. })
        | TapedriveError::Upload(UploadError::InsufficientSlices { .. })
        | TapedriveError::Upload(UploadError::NoNodesAvailable)
        | TapedriveError::Upload(UploadError::Network(_)) => true,
        TapedriveError::Network(PeerManagerError::Rpc(rpc_err)) => rpc_err.is_retriable(),
        TapedriveError::Upload(UploadError::Peer(err)) => err.is_retryable(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use axum::http::HeaderMap;
    use axum::routing::get;
    use axum::Router;
    use rpc_litesvm::LiteSvmRpc;
    use tape_core::types::unix_now;
    use tape_core::track::data::BlobData;
    use tape_core::track::types::{KeyKind, TrackFlags};
    use tape_crypto::hash::hash;
    use tape_protocol::api::{
        parse_authorization_header, TrackDataResponse, AUTHORIZATION_HEADER,
    };

    use crate::keys::tape_key::TapeKey;
    use crate::testing::inline_track;

    use super::*;

    // wait_for_visibility probes a gateway once per round (required = 1) and attaches operator ReadAuth for private tracks
    #[tokio::test]
    async fn gateway_visibility_probe() {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen_auth = Arc::new(Mutex::new(None));
        let count = calls.clone();
        let auth_slot = seen_auth.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("addr"));
        let router = Router::new().route(
            "/v1/tracks/{id}/data",
            get(move |headers: HeaderMap| {
                let count = count.clone();
                let auth_slot = auth_slot.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    let parsed = headers
                        .get(AUTHORIZATION_HEADER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| parse_authorization_header(s).ok().flatten());
                    *auth_slot.lock().unwrap() = parsed;
                    let resp = TrackDataResponse {
                        data: BlobData::Inline(b"ok".to_vec()),
                    };
                    wincode::serialize(&resp).expect("encode data")
                }
            }),
        );
        tokio::spawn(async move { axum::serve(listener, router).await });

        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let written = inline_track(
            cassette.address(),
            KeyKind::Name,
            hash(b"secret"),
            0,
            TrackFlags::PRIVATE,
            b"ok",
        );
        let client = Tapedrive::new_read_only(LiteSvmRpc::new())
            .with_gateway(base)
            .expect("hybrid");

        wait_for_visibility(
            &client,
            Some(cassette.signing_key()),
            &written,
            Operation::Upload,
        )
        .await
        .expect("visible via single gateway probe");

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let auth = seen_auth.lock().unwrap().clone().expect("ReadAuth stamped");
        assert_eq!(auth.signer, cassette.authority());
        assert!(auth.verify(cassette.address(), unix_now()).is_ok());
    }

    // an expired upload window is never retried, and triggers the on-tape check
    #[test]
    fn expired_window_no_retry() {
        let direct = TapedriveError::Upload(UploadError::UploadWindowExpired);
        let peer = TapedriveError::Upload(UploadError::Peer(
            tape_protocol::ApiError::UploadWindowExpired,
        ));
        assert!(!should_retry_upload(&direct));
        assert!(!should_retry_upload(&peer));
        assert!(is_upload_window_expired(&direct));
        assert!(is_upload_window_expired(&peer));
        assert!(!is_upload_window_expired(&TapedriveError::Upload(
            UploadError::Semaphore,
        )));
    }

    // closed semaphore and permanent RPC failures do not retry; transient RPC and quorum failures do
    #[test]
    fn upload_retry_predicate_boundaries() {
        assert!(!should_retry_upload(&TapedriveError::Upload(
            UploadError::Semaphore,
        )));
        assert!(!should_retry_upload(&TapedriveError::Network(
            PeerManagerError::Rpc(RpcError::AccountNotFound(Address::default())),
        )));
        assert!(!should_retry_upload(&TapedriveError::Network(
            PeerManagerError::Rpc(RpcError::Deserialization("bad account".into())),
        )));
        assert!(!should_retry_upload(&TapedriveError::Network(
            PeerManagerError::Rpc(RpcError::Internal("misconfigured".into())),
        )));

        assert!(should_retry_upload(&TapedriveError::Network(
            PeerManagerError::Rpc(RpcError::Timeout(Duration::from_secs(5))),
        )));
        assert!(should_retry_upload(&TapedriveError::Upload(
            UploadError::InsufficientQuorum { got: 1, need: 3 },
        )));
    }

    #[test]
    fn write_retry_config_respects_cap() {
        assert_eq!(write_retry_config(Some(2)).max_retries, Some(2));
        assert_eq!(write_retry_config(None).max_retries, None);
    }
}
