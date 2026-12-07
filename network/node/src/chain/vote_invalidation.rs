use std::sync::Arc;

use tape_api::compute::{PROPOSE_INVALIDATION_CU, VOTE_INVALIDATION_CU};
use tape_api::instruction::{build_propose_invalidation_ix, build_vote_invalidation_ix};
use tape_core::spooler::GroupIndex;
use tape_core::track::types::CompressedTrackProof;
use tape_core::types::EpochNumber;
use tape_crypto::signer::Signer;
use tape_crypto::{Hash, tx::Txid};
use tape_protocol::Api;
use tape_rpc::{Rpc, RpcError};
use tape_store_api::Store;

use crate::context::NodeContext;

pub async fn submit_propose_invalidation<Db: Store, Cluster: Api, Blockchain: Rpc>(
    ctx: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    current_epoch: EpochNumber,
    track_hash: Hash,
) -> Result<Txid, RpcError> {
    let fee_payer = ctx.signer().address();
    let ix = build_propose_invalidation_ix(fee_payer, current_epoch, track_hash);

    ctx.rpc
        .simulate_then_send_with_compute_unit_limit(ctx.signer(), PROPOSE_INVALIDATION_CU, vec![ix])
        .await
}

pub async fn submit_vote_invalidation<Db: Store, Cluster: Api, Blockchain: Rpc>(
    ctx: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    current_epoch: EpochNumber,
    group: GroupIndex,
    spool_index: u64,
    proof: CompressedTrackProof,
) -> Result<Txid, RpcError> {
    let fee_payer = ctx.signer().address();
    let vote_authority = ctx.vote_authority();
    let ix = build_vote_invalidation_ix(
        fee_payer,
        vote_authority,
        current_epoch,
        group,
        spool_index,
        proof,
    );

    let extra: Vec<&dyn Signer> = if vote_authority == fee_payer {
        Vec::new()
    } else {
        vec![ctx.vote_keypair()]
    };

    ctx.rpc
        .simulate_then_send_with_signers_and_compute_unit_limit(
            ctx.signer(),
            &extra,
            VOTE_INVALIDATION_CU,
            vec![ix],
        )
        .await
}
