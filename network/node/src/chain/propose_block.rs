use std::sync::Arc;

use tape_api::compute::PROPOSE_BLOCK_CU;
use tape_api::instruction::{build_propose_block_ix, ProposeBlockHeader};
use tape_core::block::BlockTrackEntry;
use tape_core::spooler::GroupIndex;
use tape_core::types::EpochNumber;
use tape_crypto::signer::Signer;
use tape_crypto::tx::Txid;
use tape_crypto::Hash;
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
    turn: u64,
    receipts_root: Hash,
    parents: &[Hash],
    tracks: &[BlockTrackEntry],
) -> Result<Txid, RpcError> {
    let fee_payer = ctx.signer().address();
    let vote_authority = ctx.vote_authority();
    let header = ProposeBlockHeader {
        epoch: target_epoch,
        group,
        turn,
        receipts_root,
        parent_count: parents.len() as u64,
        track_count: tracks.len() as u64,
    };

    let ix = build_propose_block_ix(vote_authority, current_epoch, header, parents, tracks)
        .map_err(|e| RpcError::Request(format!("build propose_block ix: {e}")))?;

    let extra: Vec<&dyn Signer> = if vote_authority == fee_payer {
        Vec::new()
    } else {
        vec![ctx.vote_keypair()]
    };

    ctx.rpc
        .simulate_then_send_with_signers_and_compute_unit_limit(
            ctx.signer(),
            &extra,
            PROPOSE_BLOCK_CU,
            vec![ix],
        )
        .await
}
