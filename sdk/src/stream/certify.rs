//! Certifies a run of stored tracks against the mirror

use std::collections::VecDeque;
use std::time::Duration;

use futures::stream::{self, StreamExt, TryStreamExt};
use solana_hash::Hash as Blockhash;
use solana_instruction::Instruction;
use tokio::sync::Mutex;
use tokio::time::sleep;
use tracing::{debug, warn};

use tape_api::compute::{CERTIFY_TRACK_CU, MAX_COMPUTE_UNIT_LIMIT};
use tape_api::errors::TapeError;
use tape_api::instruction::build_certify_track_ix;
use tape_core::prelude::{CompressedTrack, EpochNumber};
use tape_core::track::mirror::ArchiveMirror;
use tape_core::track::types::CompressedTrackProof;
use tape_crypto::tx::Txid;
use tape_protocol::Api;
use tape_protocol::api::CertifyRes;
use tape_rpc::{CommitmentLevel, Rpc, RpcError, SentTransaction};
use tape_rpc_client::{parse_tape_error, sign_transaction};

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::metrics::{Operation, Outcome, Phase};
use crate::progress::Step;
use crate::tapedrive::Tapedrive;
use crate::track::certify::{
    certified_track, certify_submit_with_retry, collect_certification, needs_fresh_signatures,
    should_retry_certification, submit_certification_with_proof,
};
use crate::track::write::WrittenTrack;
use crate::transfer::certify::CollectedSignatures;

use super::error::{stream_error, StreamError};
use super::mirror::{apply_certified_to_mirror, reseed_mirror};

/// Most certifies one transaction holds, by its compute budget
const MAX_CERTIFIES_PER_TRANSACTION: usize = (MAX_COMPUTE_UNIT_LIMIT / CERTIFY_TRACK_CU) as usize;

/// Certify attempts that sign again after the chain's epoch turned under a run
const EPOCH_RECOLLECT_ATTEMPTS: usize = 3;

/// Tracks signed again at once when an epoch turn stales a whole run
const RECOLLECT_CONCURRENCY: usize = 2;

/// Attempts to resubmit a conflicted certify against refetched chain state
/// before falling back to the peer-proof path.
const CERTIFY_CONFLICT_ATTEMPTS: usize = 3;

/// Delay before each conflict refetch; the interfering transaction may be
/// processed but not yet confirmed, so an immediate refetch can miss it.
const CERTIFY_CONFLICT_DELAY: Duration = Duration::from_millis(400);

/// One stored track ready to certify against the mirror.
pub(crate) struct ChunkCertification {
    pub written: WrittenTrack,
    pub collected: CollectedSignatures,
    pub receipts: Vec<CertifyRes>,
}

/// Certify a run of stored chunks against the mirror the caller holds.
///
/// The certifies go out one transaction at a time, as many to a transaction
/// as fit. On tapesvm the whole run goes out in one round trip instead.
///
/// Returns the signatures sent at processed, which the caller waits on. Each
/// track is reported done to the client's progress as its certify lands.
pub(crate) async fn certify_chunk_run<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    pending: Vec<ChunkCertification>,
    operation: Operation,
) -> Result<Vec<SentTransaction>, TapedriveError> {
    if client.rpc().rpc().is_tapesvm().await {
        return tapesvm_certify_chunk_run(client, tape_key, mirror, pending, operation).await;
    }

    certify_chunks_packed(client, tape_key, mirror, pending, operation).await
}

/// Certify one stored chunk: mirror proof first, stale proof retried, dead signatures re-collected on the peer path
pub(crate) async fn certify_chunk<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    written: &WrittenTrack,
    collected: CollectedSignatures,
    banked: &[CertifyRes],
    operation: Operation,
) -> Result<Option<SentTransaction>, TapedriveError> {
    let track_number = written.track.track_number;
    let certified = certified_track(&written.track);
    let mut has_valid_signatures = true;

    // Tracks a reseeded mirror can no longer prove go straight to the
    // fallback.
    let proof = mirror.lock().await.proof_for(track_number);
    if let Ok(proof) = proof {
        let submitted = submit_certification_with_proof(
            client,
            tape_key,
            proof,
            &collected,
            CommitmentLevel::Processed,
            operation,
        )
        .await;
        match submitted {
            Ok(signature) => {
                apply_certified_to_mirror(client, tape_key, mirror, &certified, Some(&proof))
                    .await?;
                return Ok(signature);
            }
            // A stale proof is regenerated; rejected signatures sign a past epoch and need collecting again
            Err(err) if should_retry_certification(&err) => {
                if needs_fresh_signatures(&err) {
                    has_valid_signatures = false;
                    client.state().invalidate();
                } else {
                    let retried = recertify_after_conflict(
                        client,
                        tape_key,
                        mirror,
                        &certified,
                        &collected,
                        operation,
                    )
                    .await?;
                    if let ConflictRetry::Certified(signature) = retried {
                        return Ok(signature);
                    }
                }
            }
            Err(err) => return Err(err),
        }
    }

    let signatures = has_valid_signatures.then_some(collected);
    certify_submit_with_retry(client, tape_key, written, operation, signatures, banked).await?;
    apply_certified_to_mirror(client, tape_key, mirror, &certified, None).await?;
    // The peer-proof path waits for the client's commitment itself.
    Ok(None)
}

/// One certify built against the mirror and sent, kept to replay on the mirror.
struct BuiltCertification {
    proof: CompressedTrackProof,
    certified: CompressedTrack,
}

/// What one run of the batch did.
struct TapesvmRunOutcome {
    landed: usize,
    is_epoch_changed: bool,
    signatures: Vec<SentTransaction>,
}

/// How a conflicted certify ended
enum ConflictRetry {
    /// Landed at processed, with the signature when a transaction was sent
    Certified(Option<SentTransaction>),
    /// The mirror lost step with the chain, so the peer-proof path takes over
    Fallback,
}

/// Certify a run on tapesvm in one round trip
///
/// Every proof is built against the mirror in turn, every transaction signs
/// against one blockhash, and tapesvm runs them in the order they were built.
/// An entry the chain refuses drops that track and the ones behind it back
/// onto the one-at-a-time path, which rebuilds them against the mirror as it
/// stands after the last certify that landed.
async fn tapesvm_certify_chunk_run<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    pending: Vec<ChunkCertification>,
    operation: Operation,
) -> Result<Vec<SentTransaction>, TapedriveError> {
    let mut pending = pending;
    let mut recollects = 0;
    let mut signatures = Vec::with_capacity(pending.len());
    while !pending.is_empty() {
        let outcome = tapesvm_certify_run_once(client, tape_key, mirror, &pending, operation).await?;
        signatures.extend(outcome.signatures);
        let mut refused = pending.split_off(outcome.landed);
        for landed in &pending {
            client.report(Step::Done { track: landed.written.address });
        }
        let Some(item) = refused.first() else {
            break;
        };

        // The epoch turned under the run. Every entry left signed under the
        // old one and addresses the old group account, so they sign again and
        // go back out against the mirror the run already proved them from.
        if outcome.is_epoch_changed && recollects < EPOCH_RECOLLECT_ATTEMPTS {
            recollects += 1;
            sleep(CERTIFY_CONFLICT_DELAY).await;
            client.state().invalidate();
            debug!(entries = refused.len(), attempt = recollects, "epoch turned under a certify run; signing again");
            pending = recollect_run(client, refused, operation).await?;
            continue;
        }

        // Only the refused track goes the slow way. The ones behind it are
        // still the mirror's to prove, so they go back into a run.
        let track = item.written.track.track_number;
        let item = refused.remove(0);
        let signature = certify_chunk(
            client,
            tape_key,
            mirror,
            &item.written,
            item.collected,
            &item.receipts,
            operation,
        )
        .await?;
        signatures.extend(signature);
        client.report(Step::Done { track: item.written.address });
        debug!(track = track.as_u64(), behind = refused.len(), "refused certify settled on its own");
        pending = refused;
    }

    Ok(signatures)
}

/// Build and send one run against the mirror, returning how many of its
/// entries the chain took.
///
/// The caller's mirror is advanced over the entries that landed and left
/// alone for the rest, so a refusal leaves it at the last certify the chain
/// actually ran.
async fn tapesvm_certify_run_once<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    pending: &[ChunkCertification],
    operation: Operation,
) -> Result<TapesvmRunOutcome, TapedriveError> {
    // An empty run proves nothing, so it pays for neither the mirror copy nor
    // a blockhash.
    if pending.is_empty() {
        return Ok(TapesvmRunOutcome { landed: 0, is_epoch_changed: false, signatures: Vec::new() });
    }

    let payer = client.payer()?;
    let tape_signer = tape_key.keypair();

    // Built against a copy, so a refused entry leaves the caller's mirror at
    // the last certify the chain actually ran.
    let mut working = mirror.lock().await.clone();
    let mut built = Vec::with_capacity(pending.len());
    let mut instructions = Vec::with_capacity(pending.len());
    for item in pending {
        let certified = certified_track(&item.written.track);
        let Ok(proof) = working.proof_for(certified.track_number) else {
            break;
        };
        if working
            .apply_certified_with_proof(certified.track_number, &certified, &proof)
            .is_err()
        {
            break;
        }

        instructions.push(build_certify_track_ix(
            payer.pubkey().into(),
            tape_key.pubkey().into(),
            proof,
            EpochNumber(item.collected.epoch),
            item.collected.group,
            item.collected.bitmap,
            item.collected.aggregated_signature,
        ));
        built.push(BuiltCertification { proof, certified });
    }

    // The blockhash comes after the proving, so a run the mirror can prove
    // nothing of costs no round trip and signs against a fresher one.
    if instructions.is_empty() {
        return Ok(TapesvmRunOutcome { landed: 0, is_epoch_changed: false, signatures: Vec::new() });
    }

    let blockhash = client.rpc().rpc().get_latest_blockhash().await?;
    let mut transactions = Vec::with_capacity(instructions.len());
    for certify_ix in instructions {
        transactions.push(sign_transaction(
            payer,
            &[tape_signer],
            CERTIFY_TRACK_CU,
            &[certify_ix],
            blockhash.hash,
        )?);
    }

    let submit = client
        .timer(operation, Phase::CertifySubmit)
        .chunks(transactions.len() as u64);
    let verdicts = client.rpc().rpc().send_transactions(&transactions).await;
    submit.finish(submit_outcome(&verdicts));
    let verdicts = verdicts?;

    check_verdict_count(built.len(), verdicts.len())?;

    let mut landed = 0;
    let mut is_epoch_changed = false;
    let mut signatures = Vec::with_capacity(built.len());
    for (index, (verdict, build)) in verdicts.into_iter().zip(&built).enumerate() {
        match verdict {
            Ok(txid) => signatures.push(SentTransaction {
                txid,
                last_valid: blockhash.last_valid,
            }),
            Err(err) => {
                let verdict = parse_tape_error(&err);
                // A track certified before the run reached it leaves the chain
                // holding the leaf the mirror is about to write, so the run goes on.
                if !matches!(verdict, Some(TapeError::AlreadyCertified)) {
                    is_epoch_changed = matches!(verdict, Some(TapeError::EpochChanged));
                    warn!(
                        index,
                        entries = built.len(),
                        track = build.certified.track_number.as_u64(),
                        ?verdict,
                        %err,
                        "certify run refused",
                    );
                    break;
                }
            }
        }

        apply_certified_to_mirror(client, tape_key, mirror, &build.certified, Some(&build.proof))
            .await?;
        landed = index + 1;
    }

    if landed > 0 {
        // The program accepted signatures for the collected epoch, which
        // proves the cached committee is current.
        client.state().touch();
    }

    Ok(TapesvmRunOutcome { landed, is_epoch_changed, signatures })
}

/// How a submit ended, which is refused unless the chain took an entry.
///
/// A post the chain answered and refused every entry of moved nothing, so it
/// counts the same as a post the chain would not take at all.
fn submit_outcome<Failure>(verdicts: &Result<Vec<Result<Txid, RpcError>>, Failure>) -> Outcome {
    match verdicts {
        Ok(entries) => match entries.iter().any(Result::is_ok) {
            true => Outcome::Ok,
            false => Outcome::Error,
        },
        Err(_) => Outcome::Error,
    }
}

/// Refuse a batch answer that holds a verdict for a transaction the run never sent
///
/// Every verdict is read against the certification it answers, so a count the
/// chain and the run disagree on is unusable.
fn check_verdict_count(sent: usize, answered: usize) -> Result<(), TapedriveError> {
    if sent == answered {
        return Ok(());
    }

    Err(stream_error(StreamError::Integrity(format!(
        "certify run sent {sent} transactions and the chain answered {answered}"
    ))))
}

/// Certify segments one transaction at a time, as many to a transaction as fit, on a chain that promises no batch order
async fn certify_chunks_packed<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    pending: Vec<ChunkCertification>,
    operation: Operation,
) -> Result<Vec<SentTransaction>, TapedriveError> {
    let mut signatures = Vec::with_capacity(pending.len());
    let mut pending: VecDeque<ChunkCertification> = pending.into();
    let mut recollects = 0;
    while !pending.is_empty() {
        let (instructions, built) = build_certify_pack(client, tape_key, mirror, &pending).await?;
        if built.len() > 1 {
            let payer = client.payer()?;
            let submit = client
                .timer(operation, Phase::CertifySubmit)
                .chunks(built.len() as u64);
            let sent = client
                .rpc()
                .send_instructions_with_signers_and_compute_unit_limit(
                    payer,
                    certify_units(built.len()),
                    instructions,
                    &[tape_key.keypair()],
                    CommitmentLevel::Processed,
                    true,
                )
                .await;
            submit.finish_result(&sent);
            match sent {
                Ok(signature) => {
                    client.state().touch();
                    signatures.push(signature);
                    for build in &built {
                        apply_certified_to_mirror(client, tape_key, mirror, &build.certified, Some(&build.proof))
                            .await?;
                        if let Some(item) = pending.pop_front() {
                            client.report(Step::Done { track: item.written.address });
                        }
                    }
                    continue;
                }
                Err(error) => {
                    let error = TapedriveError::Rpc(error);
                    // Every entry left signed under an epoch that turned, so all of them sign again.
                    if needs_fresh_signatures(&error) && recollects < EPOCH_RECOLLECT_ATTEMPTS {
                        recollects += 1;
                        sleep(CERTIFY_CONFLICT_DELAY).await;
                        client.state().invalidate();
                        debug!(entries = pending.len(), attempt = recollects, "certify pack signed under a past epoch; signing again");
                        pending = recollect_run(client, pending.into(), operation).await?.into();
                        continue;
                    }
                    debug!(entries = built.len(), %error, "certify pack refused; certifying its entries one at a time");
                }
            }
        }

        // A lone entry, or every entry of a refused pack, goes on its own.
        for _ in 0..built.len().max(1) {
            let Some(item) = pending.pop_front() else {
                break;
            };
            let signature = certify_chunk(
                client,
                tape_key,
                mirror,
                &item.written,
                item.collected,
                &item.receipts,
                operation,
            )
            .await?;
            signatures.extend(signature);
            client.report(Step::Done { track: item.written.address });
        }
    }

    Ok(signatures)
}

/// Build the certifies at the head of the queue that fit one transaction, each proven on a copy of the mirror
async fn build_certify_pack<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    pending: &VecDeque<ChunkCertification>,
) -> Result<(Vec<Instruction>, Vec<BuiltCertification>), TapedriveError> {
    let payer = client.payer()?;
    let tape_signer = tape_key.keypair();
    let mut working = mirror.lock().await.clone();
    let mut instructions = Vec::with_capacity(MAX_CERTIFIES_PER_TRANSACTION);
    let mut built = Vec::with_capacity(MAX_CERTIFIES_PER_TRANSACTION);
    for item in pending.iter().take(MAX_CERTIFIES_PER_TRANSACTION) {
        let certified = certified_track(&item.written.track);
        let Ok(proof) = working.proof_for(certified.track_number) else {
            break;
        };
        if working
            .apply_certified_with_proof(certified.track_number, &certified, &proof)
            .is_err()
        {
            break;
        }
        instructions.push(build_certify_track_ix(
            payer.pubkey().into(),
            tape_key.pubkey().into(),
            proof,
            EpochNumber(item.collected.epoch),
            item.collected.group,
            item.collected.bitmap,
            item.collected.aggregated_signature,
        ));
        // The size check is all a sign needs, so any blockhash measures it.
        let units = certify_units(instructions.len());
        if instructions.len() > 1
            && sign_transaction(payer, &[tape_signer], units, &instructions, Blockhash::default())
                .is_err()
        {
            instructions.pop();
            break;
        }
        built.push(BuiltCertification { proof, certified });
    }
    Ok((instructions, built))
}

/// The compute budget of a transaction that holds `count` certifies
fn certify_units(count: usize) -> u32 {
    CERTIFY_TRACK_CU.saturating_mul(u32::try_from(count).unwrap_or(u32::MAX))
}

/// Sign every entry of a run again under the epoch the chain has now.
///
/// The receipts banked at upload belong to the epoch that turned, so none of
/// them are offered back to the collector.
async fn recollect_run<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    pending: Vec<ChunkCertification>,
    operation: Operation,
) -> Result<Vec<ChunkCertification>, TapedriveError> {
    stream::iter(pending)
        .map(|item| async move {
            let collected = collect_certification(client, &item.written, operation, &[]).await?;
            Ok::<_, TapedriveError>(ChunkCertification { collected, ..item })
        })
        .buffered(RECOLLECT_CONCURRENCY)
        .try_collect()
        .await
}

/// Retry a conflicted mirror certify against refetched chain state, reusing
/// the already-collected signatures. An interfering writer stales the proof
/// between generation and execution; a mirror still in lockstep with the
/// chain regenerates a valid proof, while any tape-tree mutation the mirror
/// never saw forces a reseed that drops the track out of its provable range.
async fn recertify_after_conflict<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    certified: &CompressedTrack,
    collected: &CollectedSignatures,
    operation: Operation,
) -> Result<ConflictRetry, TapedriveError> {
    for _ in 0..CERTIFY_CONFLICT_ATTEMPTS {
        // The interfering transaction may only be processed, so give the
        // confirmed view time to include it before refetching.
        sleep(CERTIFY_CONFLICT_DELAY).await;

        let reseeded = reseed_mirror(client, tape_key).await?;
        let proof = {
            let mut mirror = mirror.lock().await;
            if reseeded.next_number() != mirror.next_number()
                || reseeded.root() != mirror.root()
            {
                *mirror = reseeded;
                return Ok(ConflictRetry::Fallback);
            }
            mirror.proof_for(certified.track_number)
        };
        let Ok(proof) = proof else {
            return Ok(ConflictRetry::Fallback);
        };

        let submitted = submit_certification_with_proof(
            client,
            tape_key,
            proof,
            collected,
            CommitmentLevel::Processed,
            operation,
        )
        .await;
        match submitted {
            Ok(signature) => {
                apply_certified_to_mirror(client, tape_key, mirror, certified, Some(&proof))
                    .await?;
                return Ok(ConflictRetry::Certified(signature));
            }
            Err(err) if should_retry_certification(&err) => {
                if needs_fresh_signatures(&err) {
                    return Ok(ConflictRetry::Fallback);
                }
            }
            Err(err) => return Err(err),
        }
    }

    Ok(ConflictRetry::Fallback)
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use peer_memory::MemoryApi;
    use rpc_litesvm::LiteSvmRpc;

    use tape_core::bls::BlsSignature;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::spooler::GroupIndex;
    use tape_core::track::archive::TrackArchive;
    use tape_core::types::bitmap::SpoolBitmap;
    use tape_core::types::TrackNumber;
    use tape_crypto::address::Address;
    use tape_crypto::ed25519::Keypair;

    use crate::keys::tape_key::TapeKey;
    use crate::testing::manifest_client;

    use super::*;

    fn txid(byte: u8) -> Txid {
        Txid::from([byte; 64])
    }

    // a run the chain took an entry of is a submit that moved something
    #[test]
    fn a_submit_with_a_landed_entry_reads_ok() {
        let verdicts: Result<_, TapedriveError> = Ok(vec![
            Err(RpcError::Request("refused".to_string())),
            Ok(txid(1)),
        ]);

        assert_eq!(submit_outcome(&verdicts), Outcome::Ok);
    }

    // a run the chain refused every entry of moved nothing
    #[test]
    fn a_submit_with_every_entry_refused_reads_refused() {
        let verdicts: Result<Vec<Result<Txid, RpcError>>, TapedriveError> = Ok(vec![
            Err(RpcError::Request("refused".to_string())),
            Err(RpcError::Request("refused".to_string())),
        ]);

        assert_eq!(submit_outcome(&verdicts), Outcome::Error);
    }

    // a run with nothing to prove asks the chain for nothing
    #[tokio::test]
    async fn an_empty_certify_run_asks_the_client_for_nothing() {
        // Every send expires the litesvm blockhash, so the blockhash standing
        // afterwards is what says the run stayed off the chain.
        let client = payer_client();
        let tape_key = TapeKey::generate();
        let mirror = Mutex::new(ArchiveMirror::new(&TrackArchive::zeroed()));
        let before = blockhash(&client).await;

        let empty = tapesvm_certify_run_once(&client, &tape_key, &mirror, &[], Operation::Upload)
            .await
            .expect("an empty run needs no chain");

        assert_eq!(empty.landed, 0);
        assert!(!empty.is_epoch_changed);
        assert_eq!(blockhash(&client).await, before);

        // The mirror holds no leaf for this chunk, so the run proves nothing of
        // it and still asks the chain for nothing.
        let unprovable = vec![chunk_certification(TrackNumber(7))];
        let outcome = tapesvm_certify_run_once(&client, &tape_key, &mirror, &unprovable, Operation::Upload)
            .await
            .expect("an unprovable run needs no chain");

        assert_eq!(outcome.landed, 0);
        assert!(!outcome.is_epoch_changed);
        assert_eq!(blockhash(&client).await, before);
    }

    // a batch answer holding a verdict per sent transaction is read
    #[test]
    fn verdict_count_matches() {
        assert!(check_verdict_count(2, 2).is_ok());
        assert!(check_verdict_count(0, 0).is_ok());
    }

    // a batch answer of another length is refused
    #[test]
    fn verdict_count_mismatch() {
        let short = check_verdict_count(2, 1).expect_err("a short answer is refused");
        let long = check_verdict_count(2, 3).expect_err("a long answer is refused");

        assert!(matches!(short, TapedriveError::Stream(_)), "{short}");
        assert!(matches!(long, TapedriveError::Stream(_)), "{long}");
    }

    // a post the chain would not take at all is refused too
    #[test]
    fn a_refused_post_reads_refused() {
        let verdicts: Result<Vec<Result<Txid, RpcError>>, TapedriveError> =
            Err(TapedriveError::Rpc(RpcError::Request("no".to_string())));

        assert_eq!(submit_outcome(&verdicts), Outcome::Error);
    }

    async fn blockhash(client: &Tapedrive<LiteSvmRpc, MemoryApi>) -> String {
        client
            .rpc()
            .rpc()
            .get_latest_blockhash()
            .await
            .expect("litesvm blockhash")
            .hash
            .to_string()
    }

    /// One stored chunk waiting to certify, at a track number the caller picks
    fn chunk_certification(track_number: TrackNumber) -> ChunkCertification {
        let mut track = CompressedTrack::zeroed();
        track.track_number = track_number;
        ChunkCertification {
            written: WrittenTrack { address: Address::new_unique(), track },
            collected: CollectedSignatures {
                aggregated_signature: BlsSignature::zeroed(),
                bitmap: SpoolBitmap::zeroed(),
                signature_count: 0,
                spool_count: usize::from(TAPENET_PROFILE.n()),
                epoch: 1,
                group: GroupIndex(0),
                responses: Vec::new(),
                failures: Vec::new(),
                early_exit: false,
            },
            receipts: Vec::new(),
        }
    }

    /// A client that can pay, so a run reaches the chain unless it returns first
    fn payer_client() -> Tapedrive<LiteSvmRpc, MemoryApi> {
        let mut client = manifest_client(CompressedTrack::zeroed());
        client.payer = Some(Keypair::new(&mut rand::thread_rng()));
        client
    }
}
