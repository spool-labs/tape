use std::sync::Arc;

use tape_api::compute::VOTE_ASSIGNMENT_CU;
use tape_api::instruction::build_vote_assignment_ix;
use tape_core::spooler::GroupIndex;
use tape_core::system::NodePreferences;
use tape_core::types::EpochNumber;
use tape_crypto::{Hash, tx::Txid};
use tape_protocol::Api;
use tape_rpc::{Rpc, RpcError};
use tape_store_api::Store;

use crate::context::NodeContext;

#[allow(clippy::too_many_arguments)]
pub async fn submit_vote_assignment<Db: Store, Cluster: Api, Blockchain: Rpc>(
    ctx: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    epoch: EpochNumber,
    hash: Hash,
    group: GroupIndex,
    spool_index: u64,
    root: Hash,
    settings: NodePreferences,
) -> Result<Txid, RpcError> {
    let vote_authority = ctx.vote_authority();
    let ix = build_vote_assignment_ix(
        vote_authority,
        vote_authority,
        epoch,
        hash,
        group,
        spool_index,
        root,
        settings,
    );

    // `vote_keypair` pays its own fee so `VoteAssignment` stays single-signer.
    ctx.rpc
        .simulate_then_send_with_compute_unit_limit(
            ctx.vote_keypair(),
            VOTE_ASSIGNMENT_CU,
            vec![ix],
        )
        .await
}
