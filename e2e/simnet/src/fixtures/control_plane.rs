use anyhow::{Context, Result};
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use tape_api::compute::{
    MAX_COMPUTE_UNIT_LIMIT, PROPOSE_INVALIDATION_CU, PROPOSE_STANDBY_CU, VOTE_EVICTION_CU,
    VOTE_INVALIDATION_CU, VOTE_STANDBY_CU,
};
use tape_api::helpers::{build_authority_with_tokens_ix, build_close_ata_ix};
use tape_api::instruction::{
    build_add_to_blacklist_ix, build_advance_pool_ix, build_join_committee_ix,
    build_propose_eviction_ix, build_propose_invalidation_ix, build_propose_standby_ix,
    build_set_access_threshold_ix, build_set_block_fee_ix, build_set_block_size_ix,
    build_set_committee_size_ix, build_set_spool_groups_ix, build_set_upload_window_ix,
    build_stake_with_pool_ix, build_vote_eviction_ix, build_vote_invalidation_ix,
    build_vote_standby_ix,
};
use tape_api::program::tapedrive::{node_pda, stake_pda};
use tape_core::bft::is_supermajority;
use tape_core::spooler::GroupIndex;
use tape_core::system::{BlacklistEntry, NodeStatus};
use tape_core::track::types::CompressedTrackProof;
use tape_core::types::coin::{Coin, SOL, TAPE};
use tape_core::types::{EpochNumber, SpoolIndex};
use tape_crypto::Address;
use tracing::trace;

use crate::fixtures::err::adv_done;
use crate::gateway::TestGateway;
use crate::log::append_log;
use crate::scenario::SimnetScenario;

impl SimnetScenario<'_> {
    const CU_MED: u32 = 400_000;

    pub fn node_address(&self, index: usize) -> Pubkey {
        let authority = self.harness.nodes()[index].authority();
        let (node_address, _) = node_pda(authority.into());
        node_address.into()
    }

    pub fn stake_address(&self, index: usize) -> Pubkey {
        let authority = self.harness.nodes()[index].authority();
        let (stake_address, _) = stake_pda(authority.into());
        stake_address.into()
    }

    pub async fn stake_node(
        &self,
        node_index: usize,
        amount_tape: u64,
    ) -> Result<Pubkey> {
        trace!(
            node_index,
            amount_tape,
            "submitting stake_node instruction"
        );
        let payer = self.harness.admin();
        let node = &self.harness.nodes()[node_index];

        let authority = node.authority();
        let node_address = self.node_address(node_index);
        let amount = TAPE::parse(&amount_tape.to_string())
            .map_err(|_| anyhow::anyhow!("invalid stake amount"))?;

        let mut ixs = Vec::new();
        let payer_is_authority = payer.pubkey() == authority;
        if !payer_is_authority {
            ixs.extend(build_authority_with_tokens_ix(
                payer.pubkey().into(),
                authority.into(),
                amount,
            )?);
        }
        ixs.push(build_stake_with_pool_ix(
            payer.pubkey().into(),
            authority.into(),
            node_address.into(),
            amount,
        ));
        if !payer_is_authority {
            ixs.push(build_close_ata_ix(authority.into(), payer.pubkey().into())?);
        }

        self.harness
            .chain()
            .send_capped_with_signers_and_advance(
                payer,
                MAX_COMPUTE_UNIT_LIMIT,
                ixs,
                &[node.keypair()],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("stake node {node_index}"))?;

        trace!(node_index, "stake_node completed");
        Ok(self.stake_address(node_index))
    }

    pub async fn stake_gateway(
        &self,
        gateway: &TestGateway,
        amount_tape: u64,
    ) -> Result<Pubkey> {
        trace!(
            gateway = gateway.id(),
            amount_tape,
            "submitting stake_gateway instruction"
        );
        let payer = self.harness.admin();
        let authority = gateway.authority();
        let (node_address, _) = node_pda(authority.into());
        let (stake_address, _) = stake_pda(authority.into());
        let amount = TAPE::parse(&amount_tape.to_string())
            .map_err(|_| anyhow::anyhow!("invalid stake amount"))?;

        let mut ixs = Vec::new();
        ixs.extend(build_authority_with_tokens_ix(
            payer.pubkey().into(),
            authority.into(),
            amount,
        )?);
        ixs.push(build_stake_with_pool_ix(
            payer.pubkey().into(),
            authority.into(),
            node_address,
            amount,
        ));
        ixs.push(build_close_ata_ix(authority.into(), payer.pubkey().into())?);

        self.harness
            .chain()
            .send_capped_with_signers_and_advance(
                payer,
                MAX_COMPUTE_UNIT_LIMIT,
                ixs,
                &[gateway.keypair()],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("stake gateway {}", gateway.id()))?;

        trace!(gateway = gateway.id(), "stake_gateway completed");
        Ok(stake_address.into())
    }

    pub async fn advance_pool(&self, node_index: usize) -> Result<()> {
        trace!(node_index, "submitting advance_pool instruction");
        let payer = self.harness.admin();
        let current_epoch = self.read_system().await?.current_epoch;
        let node_address = self.node_address(node_index).into();
        let ix = build_advance_pool_ix(
            payer.pubkey().into(),
            node_address,
            current_epoch,
        );

        self.harness
            .chain()
            .send_capped_and_advance(
                payer,
                Self::CU_MED,
                vec![ix],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("advance pool for node {node_index}"))?;

        trace!(node_index, "advance_pool completed");
        Ok(())
    }

    /// Join the next epoch on the node's behalf, as its operator would. The
    /// program refuses a second join for the same epoch.
    pub async fn join_committee(&self, node_index: usize) -> Result<()> {
        trace!(node_index, "submitting join_committee instruction");
        let payer = self.harness.admin();
        let node = &self.harness.nodes()[node_index];
        let authority = node.authority();
        let current_epoch = self.read_system().await?.current_epoch;
        let node_address = self.node_address(node_index).into();
        let ix = build_join_committee_ix(
            payer.pubkey().into(),
            authority.into(),
            node_address,
            current_epoch,
        );

        self.harness
            .chain()
            .send_capped_with_signers_and_advance(
                payer,
                Self::CU_MED,
                vec![ix],
                &[node.keypair()],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("join committee for node {node_index}"))?;

        trace!(node_index, "join_committee completed");
        Ok(())
    }

    /// Submit one group's eviction votes against the node, each signed directly
    /// by a group holder's `vote_keypair`, until the eviction threshold is met.
    pub async fn vote_eviction(&self, node_index: usize, group: GroupIndex) -> Result<()> {
        let payer = self.harness.admin();
        let system = self.read_system().await?;
        let voting_epoch = system.current_epoch;
        let threshold = system
            .thresholds()
            .map_err(|e| anyhow::anyhow!("system thresholds: {e:?}"))?
            .evict as usize;
        let holders = self.read_group(voting_epoch, group).await?;
        let target: Address = self.node_address(node_index).into();
        let width = usize::from(self.harness.config().profile.n());

        let mut submitted = 0usize;
        for (position, spool) in holders.spools[..width].iter().enumerate() {
            if submitted >= threshold {
                break;
            }
            let Some((_, node)) = self
                .harness
                .nodes()
                .iter()
                .enumerate()
                .find(|(index, _)| Address::from(self.node_address(*index)) == spool.node)
            else {
                continue;
            };

            let ix = build_vote_eviction_ix(
                payer.pubkey().into(),
                node.vote_authority().into(),
                voting_epoch,
                target,
                group,
                position as u64,
            );
            self.harness
                .chain()
                .send_capped_with_signers_and_advance(
                    payer,
                    VOTE_EVICTION_CU,
                    vec![ix],
                    &[node.vote_keypair()],
                    self.harness.config().slot_advance_per_tx,
                )
                .await
                .with_context(|| {
                    format!(
                        "vote eviction of node {node_index} in group {} by spool {position}",
                        group.0
                    )
                })?;
            submitted += 1;
        }

        anyhow::ensure!(
            submitted >= threshold,
            "not enough group {} signers for eviction vote: submitted {submitted}, need {threshold}",
            group.0
        );

        Ok(())
    }

    /// Open an eviction vote against the node. The proposal is permissionless,
    /// and the vote is cast with `vote_eviction`.
    pub async fn propose_eviction(&self, node_index: usize) -> Result<()> {
        trace!(node_index, "submitting propose_eviction instruction");
        let payer = self.harness.admin();
        let current_epoch = self.read_system().await?.current_epoch;
        let node_address = self.node_address(node_index).into();
        let ix = build_propose_eviction_ix(
            payer.pubkey().into(),
            current_epoch,
            node_address,
        );

        self.harness
            .chain()
            .send_capped_and_advance(
                payer,
                Self::CU_MED,
                vec![ix],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("propose eviction of node {node_index}"))?;

        trace!(node_index, "propose_eviction completed");
        Ok(())
    }

    /// Open a standby vote for one node on one live spool of the current epoch
    pub async fn propose_standby(&self, standby_index: usize, spool: SpoolIndex) -> Result<()> {
        trace!(standby_index, %spool, "submitting propose_standby instruction");
        let payer = self.harness.admin();
        let current_epoch = self.read_system().await?.current_epoch;
        let standby = self.node_address(standby_index).into();
        let ix = build_propose_standby_ix(payer.pubkey().into(), current_epoch, standby, spool);

        self.harness
            .chain()
            .send_capped_and_advance(
                payer,
                PROPOSE_STANDBY_CU,
                vec![ix],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("propose standby node {standby_index} for {spool}"))?;

        trace!(standby_index, %spool, "propose_standby completed");
        Ok(())
    }

    /// Submit one group's standby votes for a node on a live spool, each signed
    /// directly by a group holder's `vote_keypair`, until the standby threshold is met.
    pub async fn vote_standby(
        &self,
        standby_index: usize,
        spool: SpoolIndex,
        group: GroupIndex,
    ) -> Result<()> {
        let payer = self.harness.admin();
        let system = self.read_system().await?;
        let voting_epoch = system.current_epoch;
        let threshold = system
            .thresholds()
            .map_err(|e| anyhow::anyhow!("system thresholds: {e:?}"))?
            .evict as usize;
        let holders = self.read_group(voting_epoch, group).await?;
        let standby: Address = self.node_address(standby_index).into();
        let width = usize::from(self.harness.config().profile.n());

        let mut submitted = 0usize;
        for (position, slot) in holders.spools[..width].iter().enumerate() {
            if submitted >= threshold {
                break;
            }
            let Some((_, node)) = self
                .harness
                .nodes()
                .iter()
                .enumerate()
                .find(|(index, _)| Address::from(self.node_address(*index)) == slot.node)
            else {
                continue;
            };

            let ix = build_vote_standby_ix(
                payer.pubkey().into(),
                node.vote_authority().into(),
                voting_epoch,
                standby,
                spool,
                group,
                position as u64,
            );
            self.harness
                .chain()
                .send_capped_with_signers_and_advance(
                    payer,
                    VOTE_STANDBY_CU,
                    vec![ix],
                    &[node.vote_keypair()],
                    self.harness.config().slot_advance_per_tx,
                )
                .await
                .with_context(|| {
                    format!(
                        "vote standby node {standby_index} for {spool} in group {} by spool {position}",
                        group.0
                    )
                })?;
            submitted += 1;
        }

        anyhow::ensure!(
            submitted >= threshold,
            "not enough group {} signers for standby vote: submitted {submitted}, need {threshold}",
            group.0
        );

        Ok(())
    }

    /// Propose a track invalidation and submit direct `VoteInvalidation` txs from
    /// the track's live group until the invalidation threshold is crossed.
    pub async fn vote_invalidation(&self, proof: &CompressedTrackProof) -> Result<()> {
        let payer = self.harness.admin();
        let system = self.read_system().await?;
        let voting_epoch = system.current_epoch;
        let threshold = system
            .thresholds()
            .map_err(|e| anyhow::anyhow!("system thresholds: {e:?}"))?
            .invalidate as usize;
        let live_group = system
            .live_group(proof.state.group)
            .map_err(|_| anyhow::anyhow!("no spool group is live"))?;
        let holders = self.read_group(voting_epoch, live_group).await?;
        let width = usize::from(self.harness.config().profile.n());

        let propose_ix = build_propose_invalidation_ix(
            payer.pubkey().into(),
            voting_epoch,
            proof.state.get_hash(),
        );
        self.harness
            .chain()
            .send_capped_and_advance(
                payer,
                PROPOSE_INVALIDATION_CU,
                vec![propose_ix],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .context("propose_invalidation")?;

        let mut submitted = 0usize;
        for (position, slot) in holders.spools[..width].iter().enumerate() {
            if submitted >= threshold {
                break;
            }
            let Some((_, node)) = self
                .harness
                .nodes()
                .iter()
                .enumerate()
                .find(|(index, _)| Address::from(self.node_address(*index)) == slot.node)
            else {
                continue;
            };

            let ix = build_vote_invalidation_ix(
                payer.pubkey().into(),
                node.vote_authority().into(),
                voting_epoch,
                live_group,
                position as u64,
                *proof,
            );
            self.harness
                .chain()
                .send_capped_with_signers_and_advance(
                    payer,
                    VOTE_INVALIDATION_CU,
                    vec![ix],
                    &[node.vote_keypair()],
                    self.harness.config().slot_advance_per_tx,
                )
                .await
                .with_context(|| {
                    format!(
                        "vote invalidation in group {} by spool {position}",
                        live_group.0
                    )
                })?;
            submitted += 1;
        }

        anyhow::ensure!(
            submitted >= threshold,
            "not enough group {} signers for invalidation vote: submitted {submitted}, need {threshold}",
            live_group.0
        );

        Ok(())
    }

    /// Propose a standby vote and submit group votes until a supermajority lands
    pub async fn land_standby_vote(
        &self,
        standby_index: usize,
        spool: SpoolIndex,
    ) -> Result<EpochNumber> {
        let voting = self.read_epoch().await?;
        self.propose_standby(standby_index, spool).await?;

        let mut voted = 0u64;
        for group in 0..voting.total_groups {
            self.vote_standby(standby_index, spool, GroupIndex(group))
                .await?;
            voted += 1;
            if is_supermajority(voted, voting.total_groups) {
                break;
            }
        }

        Ok(voting.id)
    }

    pub async fn advance_pool_ok(&self, node_index: usize) -> Result<()> {
        if let Err(error) = self.advance_pool(node_index).await {
            if !adv_done(&error) {
                return Err(error);
            }
            trace!(node_index, "advance_pool idempotent completion");
        }
        trace!(node_index, "advance_pool_ok complete");
        Ok(())
    }

    pub async fn advance_gateway_pool(&self, gateway: &TestGateway) -> Result<()> {
        trace!(
            gateway = gateway.id(),
            "submitting advance_gateway_pool instruction"
        );
        let payer = self.harness.admin();
        let current_epoch = self.read_system().await?.current_epoch;
        let (node_address, _) = node_pda(gateway.authority().into());
        let ix = build_advance_pool_ix(
            payer.pubkey().into(),
            node_address,
            current_epoch,
        );

        self.harness
            .chain()
            .send_capped_and_advance(
                payer,
                Self::CU_MED,
                vec![ix],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("advance pool for gateway {}", gateway.id()))?;

        trace!(gateway = gateway.id(), "advance_gateway_pool completed");
        Ok(())
    }

    pub async fn advance_gateway_pool_ok(&self, gateway: &TestGateway) -> Result<()> {
        if let Err(error) = self.advance_gateway_pool(gateway).await {
            if !adv_done(&error) {
                return Err(error);
            }
            trace!(
                gateway = gateway.id(),
                "advance_gateway_pool idempotent completion"
            );
        }
        trace!(gateway = gateway.id(), "advance_gateway_pool_ok complete");
        Ok(())
    }

    pub async fn add_to_blacklist(
        &self,
        node_index: usize,
        entry: BlacklistEntry,
    ) -> Result<()> {
        trace!(node_index, "submitting add_to_blacklist instruction");
        let payer = self.harness.admin();
        let node = &self.harness.nodes()[node_index];

        let ix = build_add_to_blacklist_ix(
            payer.pubkey().into(),
            node.authority().into(),
            self.node_address(node_index).into(),
            entry,
        );

        self.harness
            .chain()
            .send_capped_with_signers_and_advance(
                payer,
                Self::CU_MED,
                vec![ix],
                &[node.keypair()],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("add blacklist entry for node {node_index}"))?;

        trace!(node_index, "add_to_blacklist completed");
        Ok(())
    }

    pub async fn set_spool_groups(
        &self,
        node_index: usize,
        spool_groups: u64,
    ) -> Result<()> {
        let payer = self.harness.admin();
        let node = &self.harness.nodes()[node_index];

        let ix = build_set_spool_groups_ix(
            payer.pubkey().into(),
            node.authority().into(),
            self.node_address(node_index).into(),
            spool_groups,
        );

        self.harness
            .chain()
            .send_capped_with_signers_and_advance(
                payer,
                Self::CU_MED,
                vec![ix],
                &[node.keypair()],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("set spool groups for node {node_index}"))?;

        trace!(
            node_index,
            spool_groups,
            "set_spool_groups completed"
        );
        Ok(())
    }

    pub async fn set_committee_size(
        &self,
        node_index: usize,
        committee_size: u64,
    ) -> Result<()> {
        let payer = self.harness.admin();
        let node = &self.harness.nodes()[node_index];

        let ix = build_set_committee_size_ix(
            payer.pubkey().into(),
            node.authority().into(),
            self.node_address(node_index).into(),
            committee_size,
        );

        self.harness
            .chain()
            .send_capped_with_signers_and_advance(
                payer,
                Self::CU_MED,
                vec![ix],
                &[node.keypair()],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("set committee size for node {node_index}"))?;

        trace!(
            node_index,
            committee_size,
            "set_committee_size completed"
        );
        Ok(())
    }

    pub async fn set_access_threshold(
        &self,
        node_index: usize,
        amount_tape: u64,
    ) -> Result<()> {
        let payer = self.harness.admin();
        let node = &self.harness.nodes()[node_index];
        let threshold = TAPE::parse(&amount_tape.to_string())
            .map_err(|_| anyhow::anyhow!("invalid access threshold"))?;

        let ix = build_set_access_threshold_ix(
            payer.pubkey().into(),
            node.authority().into(),
            self.node_address(node_index).into(),
            threshold,
        );

        self.harness
            .chain()
            .send_capped_with_signers_and_advance(
                payer,
                Self::CU_MED,
                vec![ix],
                &[node.keypair()],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("set access threshold for node {node_index}"))?;

        trace!(
            node_index,
            amount_tape,
            "set_access_threshold completed"
        );
        Ok(())
    }

    pub async fn set_access_threshold_many(
        &self,
        node_indices: &[usize],
        amount_tape: u64,
    ) -> Result<()> {
        for &i in node_indices {
            self.set_access_threshold(i, amount_tape)
                .await
                .with_context(|| format!("set access threshold for node {i}"))?;
        }
        Ok(())
    }

    pub fn node_status(&self, index: usize) -> Option<NodeStatus> {
        let ctx = self.harness.nodes()[index].context();
        let state = ctx.state();
        if !state.epoch().is_zero() {
            Some(ctx.node_status())
        } else {
            None
        }
    }

    pub async fn stake_all(&self, amount_tape: u64) -> Result<()> {
        let all: Vec<usize> = (0..self.harness.nodes().len()).collect();
        self.stake_many(&all, amount_tape).await
    }

    pub async fn stake_many(
        &self,
        node_indices: &[usize],
        amount_tape: u64,
    ) -> Result<()> {
        trace!(
            count = node_indices.len(),
            amount_tape,
            "stake_many start"
        );
        append_log(&format!(
            "stake many start count={} amount={amount_tape}",
            node_indices.len()
        ));
        for &i in node_indices {
            self.stake_node(i, amount_tape)
                .await
                .with_context(|| format!("stake node {i}"))?;
        }
        trace!(
            count = node_indices.len(),
            "stake_many complete"
        );
        append_log("stake many done");
        Ok(())
    }

    pub async fn pool_many(&self, node_indices: &[usize]) -> Result<()> {
        trace!(count = node_indices.len(), "pool_many start");
        append_log(&format!("pool many start count={}", node_indices.len()));
        for &i in node_indices {
            self.advance_pool_ok(i)
                .await
                .with_context(|| format!("advance pool for node {i}"))?;
        }
        trace!(count = node_indices.len(), "pool_many complete");
        append_log("pool many done");
        Ok(())
    }

    pub async fn set_spool_groups_many(
        &self,
        node_indices: &[usize],
        spool_groups: u64,
    ) -> Result<()> {
        trace!(
            count = node_indices.len(),
            spool_groups,
            "set_spool_groups_many start"
        );
        append_log(&format!(
            "set spool groups many start count={} spool_groups={spool_groups}",
            node_indices.len()
        ));
        for &i in node_indices {
            self.set_spool_groups(i, spool_groups)
                .await
                .with_context(|| format!("set spool groups for node {i}"))?;
        }
        trace!(
            count = node_indices.len(),
            spool_groups,
            "set_spool_groups_many complete"
        );
        append_log("set spool groups many done");
        Ok(())
    }

    pub async fn set_committee_size_many(
        &self,
        node_indices: &[usize],
        committee_size: u64,
    ) -> Result<()> {
        trace!(
            count = node_indices.len(),
            committee_size,
            "set_committee_size_many start"
        );
        append_log(&format!(
            "set committee size many start count={} committee_size={committee_size}",
            node_indices.len()
        ));
        for &i in node_indices {
            self.set_committee_size(i, committee_size)
                .await
                .with_context(|| format!("set committee size for node {i}"))?;
        }
        trace!(
            count = node_indices.len(),
            committee_size,
            "set_committee_size_many complete"
        );
        append_log("set committee size many done");
        Ok(())
    }

    pub async fn set_block_size(&self, node_index: usize, block_size: u64) -> Result<()> {
        let payer = self.harness.admin();
        let node = &self.harness.nodes()[node_index];
        let ix = build_set_block_size_ix(
            payer.pubkey().into(),
            node.authority().into(),
            self.node_address(node_index).into(),
            block_size,
        );
        self.harness
            .chain()
            .send_capped_with_signers_and_advance(
                payer,
                Self::CU_MED,
                vec![ix],
                &[node.keypair()],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("set block_size for node {node_index}"))?;
        Ok(())
    }

    pub async fn set_upload_window(&self, node_index: usize, upload_window: u64) -> Result<()> {
        let payer = self.harness.admin();
        let node = &self.harness.nodes()[node_index];
        let ix = build_set_upload_window_ix(
            payer.pubkey().into(),
            node.authority().into(),
            self.node_address(node_index).into(),
            upload_window,
        );
        self.harness
            .chain()
            .send_capped_with_signers_and_advance(
                payer,
                Self::CU_MED,
                vec![ix],
                &[node.keypair()],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("set upload_window for node {node_index}"))?;
        Ok(())
    }

    pub async fn set_block_fee(&self, node_index: usize, block_fee: Coin<SOL>) -> Result<()> {
        let payer = self.harness.admin();
        let node = &self.harness.nodes()[node_index];
        let ix = build_set_block_fee_ix(
            payer.pubkey().into(),
            node.authority().into(),
            self.node_address(node_index).into(),
            block_fee,
        );
        self.harness
            .chain()
            .send_capped_with_signers_and_advance(
                payer,
                Self::CU_MED,
                vec![ix],
                &[node.keypair()],
                self.harness.config().slot_advance_per_tx,
            )
            .await
            .with_context(|| format!("set block_fee for node {node_index}"))?;
        Ok(())
    }
}
