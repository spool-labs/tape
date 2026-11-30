//! Create this node's generic assignment vote from the canonical candidate.

use std::sync::Arc;

use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_core::cert::AssignmentVoteMessage;
use tape_core::system::{VoteCandidate, VoteKind};
use tape_protocol::{Api, ProtocolState};
use tape_store::ops::VoteOps;
use tokio_util::sync::CancellationToken;

use crate::context::NodeContext;
use crate::core::error::NodeError;
use crate::features::assignment::build::AssignmentCandidate;
use crate::features::vote::member_groups;

#[derive(Debug, Default)]
pub struct VoteSummary {
    pub votes: usize,
}

pub async fn create_assignment_votes<Db, Cluster, Blockchain>(
    ctx: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    state: &ProtocolState,
    candidate: &AssignmentCandidate,
    cancel: &CancellationToken,
) -> Result<VoteSummary, NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    if cancel.is_cancelled() {
        return Ok(VoteSummary::default());
    }

    let me = ctx.node_address();
    if state.find_holder(me).is_none() {
        return Ok(VoteSummary::default());
    }

    let vote = vote_candidate(candidate);
    let message =
        AssignmentVoteMessage::new(candidate.target_epoch, candidate.nonce, candidate.hash)
            .to_bytes();
    let signature = ctx
        .bls_sign(&message)
        .map_err(|e| NodeError::Store(format!("assignment bls_sign: {e:?}")))?;

    let mut votes = 0usize;
    for group in member_groups(&state, me) {
        ctx.store
            .put_vote_sig(vote, group, me, &signature)
            .map_err(|e| NodeError::Store(format!("put_vote_sig: {e}")))?;
        votes += 1;
    }

    Ok(VoteSummary { votes })
}

pub fn vote_candidate(candidate: &AssignmentCandidate) -> VoteCandidate {
    VoteCandidate {
        kind: VoteKind::Assignment,
        voting_epoch: candidate.voting_epoch,
        target_epoch: candidate.target_epoch,
        hash: candidate.hash,
    }
}

#[cfg(test)]
mod tests {
    use tape_core::system::EpochPhase;

    use super::*;
    use crate::core::ingest::IngestState;
    use crate::features::assignment::build::build_assignment;
    use crate::harness::NodeHarness;

    // a node signs the vote hash of the candidate it built, and files the
    // signature under that hash, so a proposal for any other hash gets none
    #[tokio::test]
    async fn signs_own_hash() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .phase(EpochPhase::Closing)
            .next_committee_size(20)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(0);
        ctx.ingest.publish(IngestState::AtTip);
        let cancel = CancellationToken::new();
        let state = ctx.state();
        let me = ctx.node_address();
        let candidate = build_assignment(&ctx, state.clone(), &cancel)
            .await
            .expect("build")
            .expect("a candidate");

        let summary = create_assignment_votes(&ctx, &state, &candidate, &cancel)
            .await
            .expect("votes");

        let vote = vote_candidate(&candidate);
        let group = member_groups(&state, me)[0];
        let signatures = ctx.store.iter_vote_sigs(vote, group).expect("signatures");
        let signed = AssignmentVoteMessage::new(candidate.target_epoch, candidate.nonce, candidate.hash);
        let pubkey = ctx.bls_pubkey().expect("bls pubkey");
        assert!(summary.votes > 0);
        assert_eq!(signatures.len(), 1);
        assert_eq!(signatures[0].0, me);
        assert!(signatures[0].1.verify_aggregate(signed.to_bytes(), &[pubkey]).is_ok());

        // Nothing is filed under the root, which no proposal is keyed by.
        let by_root = VoteCandidate { hash: candidate.root, ..vote };
        assert!(ctx.store.iter_vote_sigs(by_root, group).expect("signatures").is_empty());
    }
}
