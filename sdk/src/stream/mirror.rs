//! Keeps the local mirror of the tape's track tree in step with the chain

use tokio::sync::Mutex;
use tracing::{debug, warn};

use tape_core::prelude::CompressedTrack;
use tape_core::track::mirror::ArchiveMirror;
use tape_core::track::types::CompressedTrackProof;
use tape_protocol::Api;
use tape_rpc::Rpc;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::tapedrive::Tapedrive;
use crate::track::write::WrittenTrack;

/// Mirror a resolved register, reseeding from chain state when the register sequence moved on
pub(crate) async fn append_to_mirror<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    written: &WrittenTrack,
) -> Result<(), TapedriveError> {
    {
        let mut guard = mirror.lock().await;
        if written.track.track_number < guard.next_number() {
            return Ok(());
        }
        if guard.append(&written.track).is_ok() {
            return Ok(());
        }
    }

    let reseeded = reseed_mirror(client, tape_key).await?;
    *mirror.lock().await = reseeded;
    debug!(
        tape = %tape_key.address(),
        track = %written.address,
        "mirror could not follow a foreign register; later proofs come from storage nodes"
    );
    Ok(())
}

/// Replay a landed certify on the mirror, reseeding when a covered track fails to apply
pub(crate) async fn apply_certified_to_mirror<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    certified: &CompressedTrack,
    proof: Option<&CompressedTrackProof>,
) -> Result<(), TapedriveError> {
    let applied = {
        let mut mirror = mirror.lock().await;
        if !mirror.covers(certified.track_number) {
            return Ok(());
        }
        match proof {
            Some(proof) => {
                mirror.apply_certified_with_proof(certified.track_number, certified, proof)
            }
            None => mirror.apply_certified(certified.track_number, certified),
        }
    };
    if applied.is_ok() {
        return Ok(());
    }

    match reseed_mirror(client, tape_key).await {
        Ok(reseeded) => *mirror.lock().await = reseeded,
        Err(err) => warn!(tape = %tape_key.address(), %err, "mirror reseed failed; later proofs fall back"),
    }
    Ok(())
}

/// Build a replacement mirror from refetched chain state. The certify stage
/// is the only mirror user once certifies begin (every register is mirrored
/// before the first proof), so the fetch runs before the caller takes the
/// mirror lock and no append can land in between; no lock is held across
/// the network await.
pub(crate) async fn reseed_mirror<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
) -> Result<ArchiveMirror, TapedriveError> {
    let tape = client.get_tape(&tape_key.address()).await?;
    Ok(ArchiveMirror::new(&tape.tracks))
}
