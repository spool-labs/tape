use std::sync::Arc;

use tape_api::compute::VOTE_SNAPSHOT_CU;
use tape_api::instruction::build_vote_snapshot_ix;
use tape_core::spooler::GroupIndex;
use tape_core::types::EpochNumber;
use tape_crypto::{Hash, tx::Txid};
use tape_protocol::Api;
use tape_rpc::{Rpc, RpcError};
use tape_store_api::Store;

use crate::context::NodeContext;

pub async fn submit_vote_snapshot<Db: Store, Cluster: Api, Blockchain: Rpc>(
    ctx: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    epoch: EpochNumber,
    hash: Hash,
    group: GroupIndex,
    spool_index: u64,
) -> Result<Txid, RpcError> {
    let vote_authority = ctx.vote_authority();
    let ix = build_vote_snapshot_ix(
        vote_authority,
        vote_authority,
        epoch,
        hash,
        group,
        spool_index,
    );

    // `vote_keypair` pays its own fee so `VoteSnapshot` stays single-signer.
    ctx.rpc
        .simulate_then_send_with_compute_unit_limit(
            ctx.vote_keypair(),
            VOTE_SNAPSHOT_CU,
            vec![ix],
        )
        .await
}
