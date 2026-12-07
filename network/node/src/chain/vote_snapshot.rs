use std::sync::Arc;

use tape_api::compute::VOTE_SNAPSHOT_CU;
use tape_api::instruction::build_vote_snapshot_ix;
use tape_core::spooler::GroupIndex;
use tape_core::types::EpochNumber;
use tape_crypto::signer::Signer;
use tape_crypto::{Hash, tx::Txid};
use tape_protocol::Api;
use tape_rpc::{Rpc, RpcError};
use tape_store_api::Store;

use crate::context::NodeContext;

#[allow(clippy::too_many_arguments)]
pub async fn submit_vote_snapshot<Db: Store, Cluster: Api, Blockchain: Rpc>(
    ctx: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    epoch: EpochNumber,
    hash: Hash,
    snapshot_hash: Hash,
    payout_root: Hash,
    group: GroupIndex,
    spool_index: u64,
) -> Result<Txid, RpcError> {
    let fee_payer = ctx.signer().address();
    let vote_authority = ctx.vote_authority();
    let ix = build_vote_snapshot_ix(
        fee_payer,
        vote_authority,
        epoch,
        hash,
        snapshot_hash,
        payout_root,
        group,
        spool_index,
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
            VOTE_SNAPSHOT_CU,
            vec![ix],
        )
        .await
}
