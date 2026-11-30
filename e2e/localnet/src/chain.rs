use std::time::Duration;

use anyhow::{Context, Result};
use tape_rpc::{CommitmentLevel, Rpc, RpcError};
use tape_rpc_client::RpcClient;
use tape_rpc_solana::{RpcConfig, SolanaRpc};
use solana_client::nonblocking::rpc_client::RpcClient as SolRpcClient;
use solana_commitment_config::CommitmentConfig;
use solana_instruction::Instruction;
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use tape_api::compute::MAX_COMPUTE_UNIT_LIMIT;
use tape_api::errors::{ProgramError, TapeError};
use tape_api::helpers::{build_authority_with_tokens_ix, build_close_ata_ix};
use tape_api::instruction::{
    build_advance_pool_ix, build_create_archive_ix, build_create_epoch_ix,
    build_create_system_ix, build_initialize_mint_ix, build_join_committee_ix,
    build_stake_with_pool_ix, build_stage_genesis_node_ix, build_start_network_ix,
};
use tape_api::genesis::GenesisConfig;
use tape_api::program::tapedrive::node_pda;
use tape_core::types::coin::TAPE;
use tape_core::types::EpochNumber;
use tape_protocol::fetch::fetch_state_with_commitment;
use tape_protocol::{Joined, JoinedSet};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tracing::info;

const CU_MED: u32 = 400_000;
const GENESIS_EPOCH: EpochNumber = EpochNumber(1);
const BOOTSTRAP_EPOCHS: [EpochNumber; 3] = [EpochNumber(0), GENESIS_EPOCH, EpochNumber(2)];

pub struct ChainManager {
    rpc: RpcClient<SolanaRpc>,
    sol_rpc: SolRpcClient,
    admin: Keypair,
    admin_signer: CryptoKeypair,
    genesis: GenesisConfig,
}

impl ChainManager {
    pub fn new(rpc_url: &str, admin: Keypair, genesis: GenesisConfig) -> Result<Self> {
        let rpc = RpcClient::new(RpcConfig {
            endpoints: vec![rpc_url.to_string()],
            ..Default::default()
        })
        .context("create tapedrive rpc client")?;

        let sol_rpc = SolRpcClient::new_with_commitment(
            rpc_url.to_string(),
            CommitmentConfig::confirmed(),
        );
        let admin_signer = CryptoKeypair::from_solana_keypair(&admin)
            .context("convert admin keypair")?;

        Ok(Self {
            rpc,
            sol_rpc,
            admin,
            admin_signer,
            genesis,
        })
    }

    /// The genesis config this chain is created with
    pub fn genesis(&self) -> &GenesisConfig {
        &self.genesis
    }

    pub fn rpc(&self) -> &RpcClient<SolanaRpc> {
        &self.rpc
    }

    pub fn admin_pubkey(&self) -> Pubkey {
        self.admin.pubkey()
    }

    pub async fn current_epoch(&self) -> Result<EpochNumber> {
        Ok(self.rpc.get_system().await.context("get_system")?.current_epoch)
    }

    pub async fn airdrop(&self, pubkey: &Pubkey, lamports: u64) -> Result<()> {
        let sig = self
            .sol_rpc
            .request_airdrop(pubkey, lamports)
            .await
            .context("request_airdrop")?;

        for _ in 0..60 {
            let confirmed = self
                .sol_rpc
                .confirm_transaction(&sig)
                .await
                .unwrap_or(false);
            if confirmed {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        anyhow::bail!("airdrop confirmation timeout for {pubkey}");
    }

    /// Ensure chain state exists. Safe to call repeatedly against the same ledger.
    ///
    /// Programs must already be loaded via solana-test-validator --bpf-program flags.
    pub async fn ensure_chain_initialized(&self, admin_airdrop: u64) -> Result<()> {
        let admin_pub = self.admin.pubkey();
        let admin_address = Address::from(admin_pub);

        info!("airdropping SOL to admin");
        self.airdrop(&admin_pub, admin_airdrop)
            .await
            .context("airdrop admin")?;

        info!("ensuring mint exists");
        self.send_idempotent(
            "initialize_mint",
            vec![build_initialize_mint_ix(admin_address, admin_address)],
        )
        .await?;

        self.send_idempotent(
            "create_system",
            vec![build_create_system_ix(admin_address, admin_address, &self.genesis)],
        )
        .await?;

        self.send_idempotent(
            "create_archive",
            vec![build_create_archive_ix(admin_address, admin_address, &self.genesis)],
        )
        .await?;

        // Every join for epoch 2 writes to its account, so it exists before
        // the network starts.
        for epoch in BOOTSTRAP_EPOCHS {
            self.send_idempotent(
                &format!("create_epoch({})", epoch.0),
                vec![build_create_epoch_ix(admin_address, epoch)],
            )
            .await?;
        }

        self.wait_for_finalized_genesis().await?;

        info!("chain initialization complete");
        Ok(())
    }

    /// Block until genesis state is readable at Finalized commitment.
    ///
    /// Genesis txs above are confirmed at Confirmed, but each node bootstraps by
    /// reading protocol state at Finalized (see node `features/bootstrap`). On a
    /// real validator finalization lags confirmation by ~32 slots, so spawning
    /// nodes immediately races that window — they read a not-yet-finalized
    /// genesis account, get a non-retriable AccountNotFound, and exit before
    /// going healthy. (The in-process devnet finalizes instantly, so it never
    /// hits this.) Gating on the node's own first read makes the race go away.
    async fn wait_for_finalized_genesis(&self) -> Result<()> {
        for attempt in 0..120 {
            match fetch_state_with_commitment(&self.rpc, CommitmentLevel::Finalized).await {
                Ok(_) => return Ok(()),
                Err(RpcError::AccountNotFound(_)) => {
                    if attempt == 0 {
                        info!("waiting for genesis to finalize");
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => return Err(e).context("waiting for genesis to finalize"),
            }
        }
        anyhow::bail!("genesis did not finalize within 60s");
    }

    async fn send_idempotent(&self, label: &str, ixs: Vec<Instruction>) -> Result<()> {
        match self.rpc.send_instructions(&self.admin_signer, ixs).await {
            Ok(_) => {
                info!(%label, "chain setup step complete");
                Ok(())
            }
            Err(e) if is_already_initialized(&e) => {
                info!(%label, "chain setup step already complete");
                Ok(())
            }
            Err(e) => Err(e).with_context(|| label.to_string()),
        }
    }

    pub async fn stake_node(&self, authority_keypair: &Keypair, amount_tape: u64) -> Result<()> {
        let authority = authority_keypair.pubkey();
        let authority_address = Address::from(authority);
        let (node_address, _) = node_pda(authority_address);
        let amount = TAPE::parse(&amount_tape.to_string())
            .map_err(|_| anyhow::anyhow!("invalid stake amount: {amount_tape}"))?;
        let authority_signer = CryptoKeypair::from_solana_keypair(authority_keypair)
            .context("convert authority keypair")?;

        let mut ixs = Vec::new();

        let payer_is_authority = self.admin.pubkey() == authority;
        if !payer_is_authority {
            ixs.extend(build_authority_with_tokens_ix(
                self.admin.pubkey().into(),
                authority_address,
                amount,
            )?);
        }
        ixs.push(build_stake_with_pool_ix(
            self.admin.pubkey().into(),
            authority_address,
            node_address,
            amount,
        ));
        if !payer_is_authority {
            ixs.push(build_close_ata_ix(
                authority_address,
                self.admin.pubkey().into(),
            )?);
        }

        self.rpc
            .send_instructions_with_signers_and_compute_unit_limit(
                &self.admin_signer,
                MAX_COMPUTE_UNIT_LIMIT,
                ixs,
                &[&authority_signer],
                self.rpc.rpc().commitment(),
                true,
            )
            .await
            .context("stake_node")?;

        Ok(())
    }

    pub async fn ensure_node_staked(
        &self,
        authority_keypair: &Keypair,
        target_amount_tape: u64,
    ) -> Result<()> {
        let authority = authority_keypair.pubkey();
        let authority_address = Address::from(authority);
        let current_amount = match self.rpc.get_stake(&authority_address).await {
            Ok(stake) => stake.inner.amount.as_u64(),
            Err(RpcError::AccountNotFound(_)) => 0,
            Err(e) => return Err(e).context("get_stake"),
        };

        if current_amount >= target_amount_tape {
            info!(
                authority = %authority,
                current = current_amount,
                target = target_amount_tape,
                "stake already satisfied",
            );
            return Ok(());
        }

        let top_up_amount = target_amount_tape - current_amount;
        info!(
            authority = %authority,
            current = current_amount,
            target = target_amount_tape,
            top_up = top_up_amount,
            "topping up node stake",
        );

        self.stake_node(authority_keypair, top_up_amount).await
    }

    pub async fn advance_pool(&self, authority: Pubkey) -> Result<()> {
        let authority_address = Address::from(authority);
        let (node_address, _) = node_pda(authority_address);
        let current_epoch = self.rpc.get_system().await?.current_epoch;
        let ix = build_advance_pool_ix(
            self.admin.pubkey().into(),
            node_address,
            current_epoch,
        );

        let result = self
            .rpc
            .send_instructions_with_compute_unit_limit(&self.admin_signer, CU_MED, vec![ix])
            .await;

        match result {
            Ok(_) => Ok(()),
            Err(e) => {
                if is_already_advanced(&e) {
                    Ok(())
                } else {
                    Err(e).context("advance_pool")
                }
            }
        }
    }

    pub async fn start_network(
        &self,
        genesis_authorities: &[Keypair],
        spool_groups: u64,
    ) -> Result<()> {
        let system = self.rpc.get_system().await.context("get_system")?;
        if system.current_epoch != EpochNumber(0) {
            info!("network already started");
            return Ok(());
        }

        // Genesis seats one node on each spool of the first group.
        let genesis_nodes = usize::from(self.genesis.profile.n());
        if genesis_authorities.len() != genesis_nodes {
            anyhow::bail!(
                "start_network requires exactly {genesis_nodes} genesis nodes, got {}",
                genesis_authorities.len()
            );
        }
        if spool_groups == 0 {
            anyhow::bail!("spool_groups must be > 0");
        }

        // StartNetwork takes the Node accounts in group 0's order: the stake
        // each staged seat counted, descending, then the address, ascending.
        // No node holds a spool before genesis.
        let staged = JoinedSet::new(system.committee_size);
        for authority in genesis_authorities {
            let address = self
                .stage_genesis_node(authority)
                .await
                .context("stage genesis node")?;
            let node = self
                .rpc
                .get_node_by_address(&address)
                .await
                .context("get staged node")?;
            let Some(seat) = node.get_seat(GENESIS_EPOCH) else {
                anyhow::bail!("node {address} holds no seat for {GENESIS_EPOCH} after staging");
            };
            let joined = Joined {
                node: address,
                stake: seat.stake,
                preferences: node.preferences,
            };
            staged.insert(joined, false);
        }
        let mut nodes = Vec::with_capacity(genesis_nodes);
        for joined in staged.get_active() {
            nodes.push(joined.node);
        }

        let config = GenesisConfig {
            spool_groups,
            ..self.genesis
        };
        let ix = build_start_network_ix(
            self.admin.pubkey().into(),
            self.admin.pubkey().into(),
            &config,
            &nodes,
        );

        let result = self.rpc.send_instructions(&self.admin_signer, vec![ix]).await;
        match result {
            Ok(_) => {
                info!(spool_groups, "network started");
                Ok(())
            }
            Err(e) => {
                if is_bad_epoch_state(&e) {
                    info!("start_network skipped (network already live)");
                    Ok(())
                } else {
                    Err(e).context("start_network")
                }
            }
        }
    }

    /// Stage one genesis node and return its Node account's address
    async fn stage_genesis_node(&self, authority_keypair: &Keypair) -> Result<Address> {
        let authority = authority_keypair.pubkey();
        let authority_address = Address::from(authority);
        let (node_address, _) = node_pda(authority_address);
        let ix = build_stage_genesis_node_ix(
            self.admin.pubkey().into(),
            authority_address,
            node_address,
        );
        let authority_signer = CryptoKeypair::from_solana_keypair(authority_keypair)
            .context("convert authority keypair")?;

        self.rpc
            .send_instructions_with_signers(&self.admin_signer, vec![ix], &[&authority_signer])
            .await
            .context("stage_genesis_node")?;
        Ok(node_address)
    }

    pub async fn join_committee(&self, authority_keypair: &Keypair) -> Result<()> {
        let authority = authority_keypair.pubkey();
        let authority_address = Address::from(authority);
        let (node_address, _) = node_pda(authority_address);
        let current_epoch = self.current_epoch().await?;
        let ix = build_join_committee_ix(
            self.admin.pubkey().into(),
            authority_address,
            node_address,
            current_epoch,
        );
        let authority_signer = CryptoKeypair::from_solana_keypair(authority_keypair)
            .context("convert authority keypair")?;

        let result = self
            .rpc
            .send_instructions_with_signers_and_compute_unit_limit(
                &self.admin_signer,
                CU_MED,
                vec![ix],
                &[&authority_signer],
                self.rpc.rpc().commitment(),
                true,
            )
            .await;

        match result {
            Ok(_) => Ok(()),
            Err(e) => {
                if is_join_done(&e) {
                    Ok(())
                } else {
                    Err(e).context("join_committee")
                }
            }
        }
    }
}

fn program_error(error: &tape_rpc::RpcError) -> Option<ProgramError> {
    ProgramError::from_error_string(&error.to_string())
}

fn is_already_advanced(error: &tape_rpc::RpcError) -> bool {
    matches!(
        program_error(error),
        Some(ProgramError::Tape(
            TapeError::AlreadyAdvanced | TapeError::BadEpochState
        ))
    )
}

fn is_join_done(error: &tape_rpc::RpcError) -> bool {
    matches!(
        program_error(error),
        Some(ProgramError::Tape(
            TapeError::AlreadyJoined | TapeError::UnexpectedState | TapeError::NodeStale
        ))
    )
}

fn is_bad_epoch_state(error: &tape_rpc::RpcError) -> bool {
    matches!(
        program_error(error),
        Some(ProgramError::Tape(TapeError::BadEpochState))
    )
}

fn is_already_initialized(error: &tape_rpc::RpcError) -> bool {
    if matches!(
        program_error(error),
        Some(ProgramError::Tape(TapeError::UnexpectedState))
    ) {
        return true;
    }

    let message = error.to_string().to_lowercase();
    message.contains("accountalreadyinitialized")
        || message.contains("already initialized")
        || message.contains("already in use")
        || message.contains("requires an uninitialized account")
}
