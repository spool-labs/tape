use std::sync::Arc;

use tape_api::compute::PROPOSE_BLOCK_CU;
use tape_api::instruction::{build_propose_block_ix, ProposeBlockHeader};
use tape_core::block::BlockTrackEntry;
use tape_core::spooler::GroupIndex;
use tape_core::types::EpochNumber;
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

    // `vote_keypair` pays its own fee so `ProposeBlock` stays single-signer
    // (required for SIMD-0759 ML-DSA-44 V2 transactions under the 8,192 B cap).
    ctx.rpc
        .simulate_then_send_with_compute_unit_limit(
            ctx.vote_keypair(),
            PROPOSE_BLOCK_CU,
            vec![ix],
        )
        .await
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_core::block::scheduled_leader;
    use tape_core::prelude::EpochPhase;
    use tape_core::spooler::GroupIndex;
    use tape_core::types::EpochNumber;
    use tape_crypto::address::Address;
    use tape_crypto::Hash;
    use tape_rpc::Rpc;

    use super::submit_propose_block;
    use crate::harness::{NodeHarness, TestContext};

    async fn lamports(ctx: &TestContext, address: &Address) -> u64 {
        ctx.rpc
            .rpc()
            .get_account(address)
            .await
            .expect("fetch account")
            .lamports
    }

    #[tokio::test]
    async fn vote_keypair_pays_own_fee_without_charging_identity() {
        let epoch = EpochNumber(1);
        let group = GroupIndex(0);
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(epoch)
            .phase(EpochPhase::Active)
            .build()
            .await
            .expect("build harness");

        let probe = harness.ctx_for(0);
        let epoch_acct = probe.rpc.get_epoch(epoch).await.expect("fetch epoch");
        let group_acct = probe.rpc.get_group(epoch, group).await.expect("fetch group");
        let leader_window = epoch_acct.preferences.leader_window_slots.max(1);
        let target_turn = 10u64;
        harness
            .rpc()
            .warp_to_slot(target_turn * leader_window)
            .expect("warp to turn start");
        let turn = target_turn;
        let width = probe.params().n();
        let pos = usize::from(scheduled_leader(&epoch_acct.nonce, group, turn, width as u8));
        let leader_vote = group_acct.spools[pos].vote_authority;

        let leader_ctx = (0..25)
            .map(|i| harness.ctx_for(i))
            .find(|ctx| ctx.vote_authority() == leader_vote)
            .expect("scheduled leader in harness");

        let identity_addr: Address = leader_ctx.pubkey().into();
        let vote_addr = leader_ctx.vote_authority();
        assert_ne!(
            identity_addr, vote_addr,
            "test requires distinct identity and vote keypairs"
        );

        let identity_before = lamports(&leader_ctx, &identity_addr).await;
        let vote_before = lamports(&leader_ctx, &vote_addr).await;

        submit_propose_block(
            &leader_ctx,
            epoch,
            epoch,
            group,
            turn,
            Hash::zeroed(),
            &[],
            &[],
        )
        .await
        .expect("propose block with vote_keypair as sole signer");

        let identity_after = lamports(&leader_ctx, &identity_addr).await;
        let vote_after = lamports(&leader_ctx, &vote_addr).await;

        assert_eq!(
            identity_after, identity_before,
            "identity wallet must not pay ProposeBlock fees"
        );
        assert!(
            vote_after < vote_before,
            "vote wallet must pay ProposeBlock fee"
        );
    }
}
