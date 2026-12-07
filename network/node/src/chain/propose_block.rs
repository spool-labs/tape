use std::sync::Arc;

use tape_api::compute::PROPOSE_BLOCK_CU;
use tape_api::instruction::{ProposeBlockHeader, build_propose_block_ix};
use tape_core::spooler::GroupIndex;
use tape_core::types::{BlockNumber, EpochNumber};
use tape_crypto::tx::Txid;
use tape_protocol::Api;
use tape_rpc::{Rpc, RpcError};
use tape_store_api::Store;

use crate::context::NodeContext;

#[allow(clippy::too_many_arguments)]
pub async fn submit_propose_block<Db: Store, Cluster: Api, Blockchain: Rpc>(
    ctx: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    current_epoch: EpochNumber,
    target_epoch: EpochNumber,
    group: GroupIndex,
    block_number: BlockNumber,
    spool_index: u64,
    bit_count: u32,
    bitmap: &[u8],
) -> Result<Txid, RpcError> {
    let vote_authority = ctx.vote_authority();
    let header = ProposeBlockHeader {
        epoch: target_epoch,
        group,
        block_number,
        spool_index,
        bit_count,
        bitmap_len: bitmap.len() as u32,
    };

    let ix = build_propose_block_ix(vote_authority, current_epoch, header, bitmap)
        .map_err(|e| RpcError::Request(format!("build propose_block ix: {e}")))?;

    // vote_authority is both the fee payer and the sole signer.
    ctx.rpc
        .simulate_then_send_with_compute_unit_limit(ctx.vote_keypair(), PROPOSE_BLOCK_CU, vec![ix])
        .await
}
