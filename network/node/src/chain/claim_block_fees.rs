use std::sync::Arc;

use tape_api::compute::CLAIM_BLOCK_FEES_CU;
use tape_api::instruction::build_claim_block_fees_ix;
use tape_core::types::coin::{Coin, SOL};
use tape_core::types::EpochNumber;
use tape_crypto::{Hash, tx::Txid};
use tape_protocol::Api;
use tape_rpc::{Rpc, RpcError};
use tape_store_api::Store;

use crate::context::NodeContext;

pub async fn submit_claim_block_fees<Db: Store, Cluster: Api, Blockchain: Rpc>(
    ctx: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    epoch: EpochNumber,
    amount: Coin<SOL>,
    leaf_index: u64,
    proof: &[Hash],
    vaults: &[u8],
) -> Result<Txid, RpcError> {
    let authority = ctx.signer().address();
    let node = ctx.node_address();
    let ix = build_claim_block_fees_ix(
        authority,
        authority,
        node,
        epoch,
        amount,
        leaf_index,
        proof,
        vaults,
    )
    .map_err(|e| RpcError::Request(format!("build claim_block_fees ix: {e}")))?;

    ctx.rpc
        .simulate_then_send_with_compute_unit_limit(ctx.signer(), CLAIM_BLOCK_FEES_CU, vec![ix])
        .await
}
