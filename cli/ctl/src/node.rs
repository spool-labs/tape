//! Node lifecycle, metadata, authority rotation, staking pool, and epoch
//! preference vote operations (all 21 operator instructions + `stake` helper).

use std::path::{Path, PathBuf};
use std::str::FromStr;

use clap::ValueEnum;
use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};
use solana_instruction::Instruction;
use tape_api::compute::{
    ADVANCE_POOL_CU, CLAIM_COMMISSION_CU, JOIN_COMMITTEE_CU, SET_COMMISSION_RATE_CU,
    SET_LEADER_WINDOW_CU, SET_VOTE_AUTHORITY_CU, STAKE_WITH_POOL_CU,
};
use tape_api::consts::NAME_LENGTH;
use tape_api::genesis::GenesisConfig;
use tape_api::instruction::{
    build_advance_pool_ix, build_claim_commission_ix, build_join_committee_ix,
    build_register_node_ix, build_set_access_threshold_ix, build_set_authority_ix,
    build_set_burn_fee_bps_ix, build_set_challenge_cadence_ix, build_set_commission_ix,
    build_set_committee_size_ix, build_set_epoch_duration_ix, build_set_leader_window_slots_ix,
    build_set_max_reservation_epochs_ix, build_set_name_ix, build_set_network_address_ix,
    build_set_network_capacity_ix, build_set_network_tls_ix, build_set_spool_groups_ix,
    build_set_spool_size_ix, build_set_storage_price_ix, build_set_subsidy_decay_bps_ix,
    build_set_vote_authority_ix, build_stake_with_pool_ix,
};
use tape_api::program::prelude::TapeError;
use tape_api::program::tapedrive::node_pda;
use tape_cli_common::{ensure_signing_key, load_signing_key};
use tape_core::system::{NodeKind, NodePreferences};
use tape_core::types::coin::{Coin, TAPE};
use tape_core::types::network::NetworkAddress;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_core::types::{BasisPoints, EpochDuration, StorageUnits};
use tape_crypto::ed25519::Keypair as Ed25519Keypair;
use tape_crypto::{Address, SigningKey};
use tape_rpc_client::{TxVersion, max_wire_size_for_signers, sign_transaction, tx_wire_size};

use crate::context::Context;
use crate::error::{Error, Result, as_tape_error, is_already_initialized_runtime};

/// Genesis preference preset selectable on CLI (`register`, `preferences --preset`)
/// and in `node.yaml` / `tape-network` settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum GenesisPreset {
    #[default]
    Mainnet,
    Devnet,
    Localnet,
    Simnet,
    Custom,
}

impl GenesisPreset {
    /// A tapenet preset's genesis values; `Custom` has none of its own.
    pub fn tapenet(self) -> Option<GenesisConfig> {
        match self {
            Self::Mainnet => Some(GenesisConfig::mainnet()),
            Self::Devnet => Some(GenesisConfig::devnet()),
            Self::Localnet => Some(GenesisConfig::localnet()),
            Self::Simnet => Some(GenesisConfig::simnet()),
            Self::Custom => None,
        }
    }

    /// Resolve this preset to a concrete [`GenesisConfig`].
    ///
    /// For `Custom`, reads the cluster's `System` account to inherit its
    /// profile and trust model.
    pub async fn resolve_config(self, ctx: &Context) -> Result<GenesisConfig> {
        match self.tapenet() {
            Some(config) => Ok(config),
            None => {
                let system = ctx.rpc.get_system().await?;
                let params = system.params().map_err(|_| {
                    Error::Invalid(
                        "System account holds no valid profile and trust model".into(),
                    )
                })?;
                GenesisConfig::try_custom(params.profile, params.trust)
                    .map_err(|err| Error::Invalid(format!("custom preset: {err}")))
            }
        }
    }
}

fn is_transaction_already_processed(e: &tape_rpc::RpcError) -> bool {
    format!("{e:?}").contains("This transaction has already been processed")
}

/// Parameters for registering a storage node or gateway on-chain.
pub struct RegisterParams {
    pub kind: NodeKind,
    pub name: String,
    pub identity_path: PathBuf,
    pub vote_path: PathBuf,
    pub tls_path: PathBuf,
    pub address: String,
    pub commission_bp: u16,
}

/// Partial patch for a node's 12 future-epoch voting preferences.
///
/// Only `Some(...)` fields are translated into on-chain `Set*` instructions;
/// `None` fields are never touched or clobbered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PreferencePatch {
    pub storage_price: Option<Coin<TAPE>>,
    pub access_threshold: Option<Coin<TAPE>>,
    pub burn_fee_bps: Option<BasisPoints>,
    pub subsidy_decay_bps: Option<BasisPoints>,
    pub network_capacity_bytes: Option<StorageUnits>,
    pub committee_size: Option<u64>,
    pub spool_groups: Option<u64>,
    pub epoch_duration: Option<EpochDuration>,
    pub spool_size_bytes: Option<StorageUnits>,
    pub max_reservation_epochs: Option<u64>,
    pub challenge_cadence: Option<u64>,
    pub leader_window_slots: Option<u64>,
}

impl PreferencePatch {
    /// Construct a full patch containing all 12 fields from `prefs`.
    pub fn from_preferences(prefs: NodePreferences) -> Self {
        Self {
            storage_price: Some(prefs.storage_price),
            access_threshold: Some(prefs.access_threshold),
            burn_fee_bps: Some(prefs.burn_fee_bps),
            subsidy_decay_bps: Some(prefs.subsidy_decay_bps),
            network_capacity_bytes: Some(prefs.network_capacity),
            committee_size: Some(prefs.committee_size),
            spool_groups: Some(prefs.spool_groups),
            epoch_duration: Some(prefs.epoch_duration),
            spool_size_bytes: Some(prefs.spool_size),
            max_reservation_epochs: Some(prefs.max_reservation_epochs),
            challenge_cadence: Some(prefs.challenge_cadence),
            leader_window_slots: Some(prefs.leader_window_slots),
        }
    }

    /// Number of fields set in this patch.
    pub fn count(&self) -> usize {
        [
            self.storage_price.is_some(),
            self.access_threshold.is_some(),
            self.burn_fee_bps.is_some(),
            self.subsidy_decay_bps.is_some(),
            self.network_capacity_bytes.is_some(),
            self.committee_size.is_some(),
            self.spool_groups.is_some(),
            self.epoch_duration.is_some(),
            self.spool_size_bytes.is_some(),
            self.max_reservation_epochs.is_some(),
            self.challenge_cadence.is_some(),
            self.leader_window_slots.is_some(),
        ]
        .into_iter()
        .filter(|present| *present)
        .count()
    }

    /// True when no preference fields are set.
    pub fn is_empty(&self) -> bool {
        self.count() == 0
    }

    /// Overlay all `Some(...)` fields from this patch onto `base`.
    pub fn apply_to(&self, mut base: NodePreferences) -> NodePreferences {
        if let Some(v) = self.storage_price {
            base.storage_price = v;
        }
        if let Some(v) = self.access_threshold {
            base.access_threshold = v;
        }
        if let Some(v) = self.burn_fee_bps {
            base.burn_fee_bps = v;
        }
        if let Some(v) = self.subsidy_decay_bps {
            base.subsidy_decay_bps = v;
        }
        if let Some(v) = self.network_capacity_bytes {
            base.network_capacity = v;
        }
        if let Some(v) = self.committee_size {
            base.committee_size = v;
        }
        if let Some(v) = self.spool_groups {
            base.spool_groups = v;
        }
        if let Some(v) = self.epoch_duration {
            base.epoch_duration = v;
        }
        if let Some(v) = self.spool_size_bytes {
            base.spool_size = v;
        }
        if let Some(v) = self.max_reservation_epochs {
            base.max_reservation_epochs = v;
        }
        if let Some(v) = self.challenge_cadence {
            base.challenge_cadence = v;
        }
        if let Some(v) = self.leader_window_slots {
            base.leader_window_slots = v;
        }
        base
    }

    /// Build only the `Set*` instructions corresponding to `Some(...)` fields.
    pub fn build_instructions(
        &self,
        fee_payer: Address,
        authority: Address,
        node_address: Address,
    ) -> Vec<Instruction> {
        let mut ixs = Vec::with_capacity(self.count());
        if let Some(committee_size) = self.committee_size {
            ixs.push(build_set_committee_size_ix(
                fee_payer,
                authority,
                node_address,
                committee_size,
            ));
        }
        if let Some(spool_groups) = self.spool_groups {
            ixs.push(build_set_spool_groups_ix(
                fee_payer,
                authority,
                node_address,
                spool_groups,
            ));
        }
        if let Some(burn_fee_bps) = self.burn_fee_bps {
            ixs.push(build_set_burn_fee_bps_ix(
                fee_payer,
                authority,
                node_address,
                burn_fee_bps,
            ));
        }
        if let Some(subsidy_decay_bps) = self.subsidy_decay_bps {
            ixs.push(build_set_subsidy_decay_bps_ix(
                fee_payer,
                authority,
                node_address,
                subsidy_decay_bps,
            ));
        }
        if let Some(network_capacity) = self.network_capacity_bytes {
            ixs.push(build_set_network_capacity_ix(
                fee_payer,
                authority,
                node_address,
                network_capacity,
            ));
        }
        if let Some(storage_price) = self.storage_price {
            ixs.push(build_set_storage_price_ix(
                fee_payer,
                authority,
                node_address,
                storage_price,
            ));
        }
        if let Some(access_threshold) = self.access_threshold {
            ixs.push(build_set_access_threshold_ix(
                fee_payer,
                authority,
                node_address,
                access_threshold,
            ));
        }
        if let Some(epoch_duration) = self.epoch_duration {
            ixs.push(build_set_epoch_duration_ix(
                fee_payer,
                authority,
                node_address,
                epoch_duration,
            ));
        }
        if let Some(spool_size) = self.spool_size_bytes {
            ixs.push(build_set_spool_size_ix(
                fee_payer,
                authority,
                node_address,
                spool_size,
            ));
        }
        if let Some(max_reservation_epochs) = self.max_reservation_epochs {
            ixs.push(build_set_max_reservation_epochs_ix(
                fee_payer,
                authority,
                node_address,
                max_reservation_epochs,
            ));
        }
        if let Some(challenge_cadence) = self.challenge_cadence {
            ixs.push(build_set_challenge_cadence_ix(
                fee_payer,
                authority,
                node_address,
                challenge_cadence,
            ));
        }
        if let Some(leader_window_slots) = self.leader_window_slots {
            ixs.push(build_set_leader_window_slots_ix(
                fee_payer,
                authority,
                node_address,
                leader_window_slots,
            ));
        }
        ixs
    }
}

/// Register a node on-chain using mainnet preferences and its own identity
/// keypair as fee payer.
pub async fn register(ctx: &Context, params: RegisterParams) -> Result<()> {
    register_with_config(ctx, params, &GenesisConfig::mainnet()).await
}

/// Register a node using preferences derived from an explicit genesis config.
pub async fn register_with_config(
    ctx: &Context,
    params: RegisterParams,
    config: &GenesisConfig,
) -> Result<()> {
    register_with_preferences(ctx, params, NodePreferences::from(config)).await
}

/// Register a node using explicit node preferences.
pub async fn register_with_preferences(
    ctx: &Context,
    params: RegisterParams,
    preferences: NodePreferences,
) -> Result<()> {
    let identity = load_signing_key(&params.identity_path)?;
    let vote = ensure_signing_key(&params.vote_path, identity.scheme())?;
    let tls = ensure_ed25519_keypair(&params.tls_path)?;

    let network_address = NetworkAddress::from(&params.address)
        .map_err(|error| Error::Address(format!("{} ({error})", params.address)))?;

    let name_bytes = pack_name(&params.name)?;

    let authority = identity.address();
    let vote_authority = vote.address();
    let tls_pubkey = NetworkTlsPubkey::new(tls.pubkey().to_bytes());
    let ix = build_register_node_ix(
        authority,
        authority,
        params.kind,
        name_bytes,
        BasisPoints(u64::from(params.commission_bp)),
        network_address,
        tls_pubkey,
        vote_authority,
        preferences,
    );

    match ctx.rpc.send_instructions(&identity, vec![ix]).await {
        Ok(_) => Ok(()),
        Err(e) if is_transaction_already_processed(&e) => {
            tracing::info!("register skipped (transaction already processed)");
            Ok(())
        }
        Err(e) if is_already_initialized_runtime(&e) => {
            tracing::info!("register skipped (node already registered)");
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

/// Join the next epoch as a registered node.
pub async fn join_committee(ctx: &Context, identity_path: &Path) -> Result<()> {
    join_committee_for_node(ctx, identity_path, None).await
}

/// Join the next epoch for an explicit node PDA (or default `node_pda(identity)`).
pub async fn join_committee_for_node(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
) -> Result<()> {
    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let node_address = node_override.unwrap_or_else(|| node_pda(authority).0);
    let current_epoch = ctx.rpc.get_system().await?.current_epoch;
    let ix = build_join_committee_ix(authority, authority, node_address, current_epoch);
    match ctx
        .rpc
        .send_instructions_with_compute_unit_limit(&identity, JOIN_COMMITTEE_CU, vec![ix])
        .await
    {
        Ok(_) => Ok(()),
        Err(e) if is_transaction_already_processed(&e) => {
            tracing::info!("join_committee skipped (transaction already processed)");
            Ok(())
        }
        Err(e) => match as_tape_error(&e) {
            Some(TapeError::AlreadyJoined) => {
                tracing::info!("join_committee skipped (already joined the next epoch)");
                Ok(())
            }
            Some(TapeError::NodeStale) => {
                tracing::info!(
                    "join_committee skipped (node stale; waits on pool advance, node lifecycle will retry)"
                );
                Ok(())
            }
            _ => Err(e.into()),
        },
    }
}

/// Stake `amount_flux` TAPE (in flux units) with the node's pool.
///
/// Retained as a library helper so `tape-admin` and `tape-network` can reuse
/// node staking without duplicating instruction logic.
pub async fn stake(ctx: &Context, identity_path: &Path, amount_flux: u64) -> Result<()> {
    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let (node_address, _) = node_pda(authority);
    let amount: Coin<TAPE> = Coin::from(amount_flux);
    let ix = build_stake_with_pool_ix(authority, authority, node_address, amount);
    match ctx
        .rpc
        .send_instructions_with_compute_unit_limit(&identity, STAKE_WITH_POOL_CU, vec![ix])
        .await
    {
        Ok(_) => Ok(()),
        Err(e) if is_transaction_already_processed(&e) => {
            tracing::info!("stake skipped (transaction already processed)");
            Ok(())
        }
        Err(e) if is_already_initialized_runtime(&e) => {
            tracing::info!("stake skipped (stake account already exists)");
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

/// Advance the node's pool to the current epoch, signed & funded by `identity_path`.
pub async fn advance_pool(ctx: &Context, identity_path: &Path) -> Result<()> {
    let identity = load_signing_key(identity_path)?;
    let (node_address, _) = node_pda(identity.address());
    advance_pool_for_node(ctx, &identity, node_address).await
}

/// Permissionless `AdvancePool`: advance `node_address`'s pool to the current
/// epoch, funded by `fee_payer` (either the node's identity or any SOL payer).
pub async fn advance_pool_for_node(
    ctx: &Context,
    fee_payer: &SigningKey,
    node_address: Address,
) -> Result<()> {
    let current_epoch = ctx.rpc.get_system().await?.current_epoch;
    let ix = build_advance_pool_ix(fee_payer.address(), node_address, current_epoch);
    match ctx
        .rpc
        .send_instructions_with_compute_unit_limit(fee_payer, ADVANCE_POOL_CU, vec![ix])
        .await
    {
        Ok(_) => Ok(()),
        Err(e) if is_transaction_already_processed(&e) => {
            tracing::info!("advance_pool skipped (transaction already processed)");
            Ok(())
        }
        Err(e) => match as_tape_error(&e) {
            Some(TapeError::AlreadyAdvanced) => {
                tracing::info!("advance_pool skipped (already advanced)");
                Ok(())
            }
            Some(TapeError::BadEpochState) => {
                tracing::info!(
                    "advance_pool skipped (epoch state not ready; node lifecycle will retry)"
                );
                Ok(())
            }
            _ => Err(e.into()),
        },
    }
}

/// Claim accrued pool commission into the authority's TAPE ATA, returning the
/// amount claimed in flux (0 when nothing was accrued).
pub async fn claim_commission(ctx: &Context, identity_path: &Path) -> Result<u64> {
    claim_commission_for_node(ctx, identity_path, None).await
}

/// Claim accrued pool commission for an explicit node PDA (or default `node_pda(identity)`).
pub async fn claim_commission_for_node(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
) -> Result<u64> {
    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let node_address = node_override.unwrap_or_else(|| node_pda(authority).0);

    let accrued = ctx
        .rpc
        .get_node_by_address(&node_address)
        .await?
        .pool
        .commission
        .flux();
    if accrued == 0 {
        tracing::info!("claim_commission skipped (nothing accrued)");
        return Ok(0);
    }

    let ix = build_claim_commission_ix(authority, authority, node_address);
    match ctx
        .rpc
        .send_instructions_with_compute_unit_limit(&identity, CLAIM_COMMISSION_CU, vec![ix])
        .await
    {
        Ok(_) => Ok(accrued),
        Err(e) if is_transaction_already_processed(&e) => {
            tracing::info!("claim_commission skipped (transaction already processed)");
            Ok(0)
        }
        Err(e) => match as_tape_error(&e) {
            Some(TapeError::NoCommission) => {
                tracing::info!("claim_commission skipped (nothing accrued)");
                Ok(0)
            }
            _ => Err(e.into()),
        },
    }
}

/// Rotate the node's controlling authority (`node.authority`) to `new_authority`.
pub async fn set_authority(
    ctx: &Context,
    identity_path: &Path,
    new_authority: Address,
) -> Result<()> {
    set_authority_for_node(ctx, identity_path, None, new_authority).await
}

/// Rotate `node.authority` for an explicit node PDA (or default `node_pda(identity)`).
pub async fn set_authority_for_node(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
    new_authority: Address,
) -> Result<()> {
    if new_authority == Address::default() {
        return Err(Error::Invalid("new_authority must be nonzero".into()));
    }
    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let node_address = node_override.unwrap_or_else(|| node_pda(authority).0);
    let ix = build_set_authority_ix(authority, authority, node_address, new_authority);
    send_idempotent(ctx, &identity, None, vec![ix], "set_authority").await
}

/// Update the node's hot `vote_authority` address.
pub async fn set_vote_authority(
    ctx: &Context,
    identity_path: &Path,
    vote_authority: Address,
) -> Result<()> {
    set_vote_authority_for_node(ctx, identity_path, None, vote_authority).await
}

/// Update `vote_authority` for an explicit node PDA (or default `node_pda(identity)`).
pub async fn set_vote_authority_for_node(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
    vote_authority: Address,
) -> Result<()> {
    if vote_authority == Address::default() {
        return Err(Error::Invalid("vote_authority must be nonzero".into()));
    }
    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let node_address = node_override.unwrap_or_else(|| node_pda(authority).0);
    let ix = build_set_vote_authority_ix(authority, authority, node_address, vote_authority);
    send_idempotent(
        ctx,
        &identity,
        Some(SET_VOTE_AUTHORITY_CU),
        vec![ix],
        "set_vote_authority",
    )
    .await
}

/// Update the node's on-chain display name.
pub async fn set_name(ctx: &Context, identity_path: &Path, name: &str) -> Result<()> {
    set_name_for_node(ctx, identity_path, None, name).await
}

/// Update the display name for an explicit node PDA (or default `node_pda(identity)`).
pub async fn set_name_for_node(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
    name: &str,
) -> Result<()> {
    let _ = pack_name(name)?;
    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let node_address = node_override.unwrap_or_else(|| node_pda(authority).0);
    let ix = build_set_name_ix(authority, authority, node_address, name);
    send_idempotent(ctx, &identity, None, vec![ix], "set_name").await
}

/// Update the node's on-chain `network_address` (`host:port`).
pub async fn set_address(ctx: &Context, identity_path: &Path, address: &str) -> Result<()> {
    set_address_for_node(ctx, identity_path, None, address).await
}

/// Update `network_address` for an explicit node PDA (or default `node_pda(identity)`).
pub async fn set_address_for_node(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
    address: &str,
) -> Result<()> {
    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let node_address = node_override.unwrap_or_else(|| node_pda(authority).0);
    let network_address = NetworkAddress::from(address)
        .map_err(|error| Error::Address(format!("{address} ({error})")))?;
    let ix = build_set_network_address_ix(authority, authority, node_address, network_address);
    send_idempotent(ctx, &identity, None, vec![ix], "set_address").await
}

/// Update the node's on-chain Ed25519 TLS public key (`network_tls`).
pub async fn set_tls(
    ctx: &Context,
    identity_path: &Path,
    tls_pubkey: NetworkTlsPubkey,
) -> Result<()> {
    set_tls_for_node(ctx, identity_path, None, tls_pubkey).await
}

/// Update `network_tls` for an explicit node PDA (or default `node_pda(identity)`).
pub async fn set_tls_for_node(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
    tls_pubkey: NetworkTlsPubkey,
) -> Result<()> {
    if tls_pubkey.is_zero() {
        return Err(Error::Invalid("TLS public key must be nonzero".into()));
    }
    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let node_address = node_override.unwrap_or_else(|| node_pda(authority).0);
    let ix = build_set_network_tls_ix(authority, authority, node_address, tls_pubkey);
    send_idempotent(ctx, &identity, None, vec![ix], "set_tls").await
}

/// Load an Ed25519 TLS keypair file and extract its [`NetworkTlsPubkey`].
pub fn load_tls_pubkey(tls_path: &Path) -> Result<NetworkTlsPubkey> {
    let expanded = tape_cli_common::config::expand(tls_path);
    let kp = Ed25519Keypair::try_load_json_file(&expanded).map_err(|err| {
        Error::Keypair(format!(
            "failed to load Ed25519 TLS keypair from {}: {err}",
            expanded.display()
        ))
    })?;
    Ok(NetworkTlsPubkey::new(kp.pubkey().to_bytes()))
}

/// Parse a TLS public key from either a base58 32-byte pubkey or 64-char hex
/// (with optional `0x` prefix).
pub fn parse_tls_pubkey(raw: &str) -> Result<NetworkTlsPubkey> {
    let trimmed = raw.trim();
    let hex_candidate = trimmed.strip_prefix("0x").unwrap_or(trimmed);
    if hex_candidate.len() == 64 && hex_candidate.bytes().all(|b| b.is_ascii_hexdigit()) {
        let bytes = hex::decode(hex_candidate)
            .map_err(|err| Error::Invalid(format!("invalid hex TLS pubkey: {err}")))?;
        let arr: [u8; 32] = bytes
            .try_into()
            .map_err(|_| Error::Invalid("TLS pubkey must be 32 bytes".into()))?;
        let pk = NetworkTlsPubkey::new(arr);
        if pk.is_zero() {
            return Err(Error::Invalid("TLS public key must be nonzero".into()));
        }
        return Ok(pk);
    }

    let addr = Address::from_str(trimmed).map_err(|_| {
        Error::Invalid(format!(
            "invalid TLS pubkey '{trimmed}': expected base58 or 64-character hex"
        ))
    })?;
    let pk = NetworkTlsPubkey::new(addr.into());
    if pk.is_zero() {
        return Err(Error::Invalid("TLS public key must be nonzero".into()));
    }
    Ok(pk)
}

/// Schedule a new commission rate for the node's pool (activates two epochs ahead).
pub async fn set_commission(
    ctx: &Context,
    identity_path: &Path,
    rate: BasisPoints,
) -> Result<()> {
    set_commission_for_node(ctx, identity_path, None, rate).await
}

/// Schedule a new commission rate for an explicit node PDA.
pub async fn set_commission_for_node(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
    rate: BasisPoints,
) -> Result<()> {
    if !rate.is_valid() {
        return Err(Error::Invalid(format!(
            "commission rate must be <= {} bps",
            BasisPoints::MAX
        )));
    }
    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let node_address = node_override.unwrap_or_else(|| node_pda(authority).0);
    let ix = build_set_commission_ix(authority, authority, node_address, rate);
    send_idempotent(
        ctx,
        &identity,
        Some(SET_COMMISSION_RATE_CU),
        vec![ix],
        "set_commission",
    )
    .await
}

/// Apply a partial preference patch to the node's on-chain voting preferences.
///
/// Only `Some(...)` fields in `patch` are sent; untouched fields are never
/// clobbered. Refuses an empty patch cleanly. Automatically chunks instructions
/// if a batch would ever exceed the V1/V2 wire size cap for the signer.
pub async fn apply_preference_patch(
    ctx: &Context,
    identity_path: &Path,
    patch: &PreferencePatch,
) -> Result<usize> {
    apply_preference_patch_for_node(ctx, identity_path, None, patch).await
}

/// Apply a partial preference patch for an explicit node PDA.
pub async fn apply_preference_patch_for_node(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
    patch: &PreferencePatch,
) -> Result<usize> {
    if patch.is_empty() {
        return Err(Error::Invalid(
            "no preference flags provided; specify at least one preference or --preset".into(),
        ));
    }

    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let node_address = node_override.unwrap_or_else(|| node_pda(authority).0);
    let ixs = patch.build_instructions(authority, authority, node_address);
    let count = ixs.len();

    let batches = chunk_instructions_for_signer(&identity, ixs, ctx.rpc.tx_version())?;
    for batch in batches {
        ctx.rpc.send_instructions(&identity, batch).await?;
    }
    Ok(count)
}

/// Replace all 12 on-chain preferences with `preferences`.
pub async fn set_preferences(
    ctx: &Context,
    identity_path: &Path,
    preferences: NodePreferences,
) -> Result<()> {
    set_preferences_for_node(ctx, identity_path, None, preferences).await
}

/// Replace all 12 on-chain preferences for an explicit node PDA.
pub async fn set_preferences_for_node(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
    preferences: NodePreferences,
) -> Result<()> {
    let patch = PreferencePatch::from_preferences(preferences);
    apply_preference_patch_for_node(ctx, identity_path, node_override, &patch).await?;
    Ok(())
}

/// Update only `storage_price`.
pub async fn set_storage_price(
    ctx: &Context,
    identity_path: &Path,
    price: Coin<TAPE>,
) -> Result<()> {
    apply_preference_patch(
        ctx,
        identity_path,
        &PreferencePatch {
            storage_price: Some(price),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// Update only `access_threshold`.
pub async fn set_access_threshold(
    ctx: &Context,
    identity_path: &Path,
    threshold: Coin<TAPE>,
) -> Result<()> {
    apply_preference_patch(
        ctx,
        identity_path,
        &PreferencePatch {
            access_threshold: Some(threshold),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// Update only `burn_fee_bps`.
pub async fn set_burn_fee_bps(
    ctx: &Context,
    identity_path: &Path,
    bps: BasisPoints,
) -> Result<()> {
    apply_preference_patch(
        ctx,
        identity_path,
        &PreferencePatch {
            burn_fee_bps: Some(bps),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// Update only `subsidy_decay_bps`.
pub async fn set_subsidy_decay_bps(
    ctx: &Context,
    identity_path: &Path,
    bps: BasisPoints,
) -> Result<()> {
    apply_preference_patch(
        ctx,
        identity_path,
        &PreferencePatch {
            subsidy_decay_bps: Some(bps),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// Update only `network_capacity`.
pub async fn set_network_capacity(
    ctx: &Context,
    identity_path: &Path,
    capacity: StorageUnits,
) -> Result<()> {
    apply_preference_patch(
        ctx,
        identity_path,
        &PreferencePatch {
            network_capacity_bytes: Some(capacity),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// Update only `committee_size`.
pub async fn set_committee_size(
    ctx: &Context,
    identity_path: &Path,
    committee_size: u64,
) -> Result<()> {
    apply_preference_patch(
        ctx,
        identity_path,
        &PreferencePatch {
            committee_size: Some(committee_size),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// Update only `spool_groups`.
pub async fn set_spool_groups(
    ctx: &Context,
    identity_path: &Path,
    spool_groups: u64,
) -> Result<()> {
    apply_preference_patch(
        ctx,
        identity_path,
        &PreferencePatch {
            spool_groups: Some(spool_groups),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// Update only `epoch_duration`.
pub async fn set_epoch_duration(
    ctx: &Context,
    identity_path: &Path,
    epoch_duration: EpochDuration,
) -> Result<()> {
    apply_preference_patch(
        ctx,
        identity_path,
        &PreferencePatch {
            epoch_duration: Some(epoch_duration),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// Update only `spool_size`.
pub async fn set_spool_size(
    ctx: &Context,
    identity_path: &Path,
    spool_size: StorageUnits,
) -> Result<()> {
    apply_preference_patch(
        ctx,
        identity_path,
        &PreferencePatch {
            spool_size_bytes: Some(spool_size),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// Update only `max_reservation_epochs`.
pub async fn set_max_reservation_epochs(
    ctx: &Context,
    identity_path: &Path,
    max_reservation_epochs: u64,
) -> Result<()> {
    apply_preference_patch(
        ctx,
        identity_path,
        &PreferencePatch {
            max_reservation_epochs: Some(max_reservation_epochs),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// Update only `challenge_cadence`.
pub async fn set_challenge_cadence(
    ctx: &Context,
    identity_path: &Path,
    challenge_cadence: u64,
) -> Result<()> {
    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let (node_address, _) = node_pda(authority);
    let ix = build_set_challenge_cadence_ix(authority, authority, node_address, challenge_cadence);
    send_idempotent(ctx, &identity, None, vec![ix], "set_challenge_cadence").await
}

/// Update only `leader_window_slots`.
pub async fn set_leader_window_slots(
    ctx: &Context,
    identity_path: &Path,
    leader_window_slots: u64,
) -> Result<()> {
    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let (node_address, _) = node_pda(authority);
    let ix =
        build_set_leader_window_slots_ix(authority, authority, node_address, leader_window_slots);
    send_idempotent(
        ctx,
        &identity,
        Some(SET_LEADER_WINDOW_CU),
        vec![ix],
        "set_leader_window_slots",
    )
    .await
}

/// Partition `ixs` into the fewest batches that fit within the V1/V2 wire size
/// limit for `signer`.
pub fn chunk_instructions_for_signer(
    signer: &SigningKey,
    ixs: Vec<Instruction>,
    version: TxVersion,
) -> Result<Vec<Vec<Instruction>>> {
    if ixs.is_empty() {
        return Ok(Vec::new());
    }

    let max_bytes = max_wire_size_for_signers(signer, &[], version);

    // Fast path: check if the full batch fits in a single transaction.
    if fits_wire_size(signer, &ixs, version, max_bytes)? {
        return Ok(vec![ixs]);
    }

    let mut batches: Vec<Vec<Instruction>> = Vec::new();
    let mut current: Vec<Instruction> = Vec::new();

    for ix in ixs {
        current.push(ix);
        if !fits_wire_size(signer, &current, version, max_bytes)? {
            let overflow = current.pop().expect("just pushed");
            if current.is_empty() {
                return Err(Error::Invalid(format!(
                    "single instruction exceeds maximum transaction wire size ({max_bytes} bytes)"
                )));
            }
            batches.push(std::mem::take(&mut current));
            current.push(overflow);
            if !fits_wire_size(signer, &current, version, max_bytes)? {
                return Err(Error::Invalid(format!(
                    "single instruction exceeds maximum transaction wire size ({max_bytes} bytes)"
                )));
            }
        }
    }

    if !current.is_empty() {
        batches.push(current);
    }

    Ok(batches)
}

fn fits_wire_size(
    signer: &SigningKey,
    ixs: &[Instruction],
    version: TxVersion,
    max_bytes: usize,
) -> Result<bool> {
    let cu_limit = 200_000u32.saturating_mul(ixs.len() as u32).min(1_400_000);
    match sign_transaction(signer, &[], cu_limit, ixs, Default::default(), version) {
        Ok(wire) => Ok(tx_wire_size(&wire)? <= max_bytes),
        // `sign_transaction` rejects oversized V1 (`byte limit`) and V2
        // (`exceeds limit`) transactions directly.
        Err(tape_rpc::RpcError::Internal(msg))
            if msg.contains("byte limit") || msg.contains("exceeds limit") =>
        {
            Ok(false)
        }
        Err(err) => Err(err.into()),
    }
}

async fn send_idempotent(
    ctx: &Context,
    signer: &SigningKey,
    cu_limit: Option<u32>,
    ixs: Vec<Instruction>,
    label: &str,
) -> Result<()> {
    let result = match cu_limit {
        Some(limit) => {
            ctx.rpc
                .send_instructions_with_compute_unit_limit(signer, limit, ixs)
                .await
        }
        None => ctx.rpc.send_instructions(signer, ixs).await,
    };
    match result {
        Ok(_) => Ok(()),
        Err(e) if is_transaction_already_processed(&e) => {
            tracing::info!("{label} skipped (transaction already processed)");
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

fn ensure_ed25519_keypair(path: &Path) -> Result<Ed25519Keypair> {
    let expanded = tape_cli_common::config::expand(path);
    if expanded.exists() {
        return Ed25519Keypair::try_load_json_file(&expanded).map_err(|err| {
            Error::Keypair(format!(
                "failed to load Ed25519 keypair from {}: {err}",
                expanded.display()
            ))
        });
    }
    if let Some(parent) = expanded.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|source| Error::Io {
                path: parent.display().to_string(),
                source,
            })?;
        }
    }
    let keypair = Ed25519Keypair::new(&mut OsRng);
    let pubkey_bytes = keypair.to_keypair_bytes();
    SigningKey::Ed25519(keypair).write_keypair_file(&expanded)?;
    Ed25519Keypair::from_keypair_bytes(pubkey_bytes)
        .map_err(|err| Error::Keypair(format!("reconstruct Ed25519 keypair: {err}")))
}

fn pack_name(name: &str) -> Result<[u8; NAME_LENGTH]> {
    let src = name.as_bytes();
    if src.is_empty() {
        return Err(Error::Invalid("name must not be empty".into()));
    }
    if src.len() > NAME_LENGTH {
        return Err(Error::Invalid(format!(
            "name exceeds {NAME_LENGTH} bytes"
        )));
    }
    let mut out = [0u8; NAME_LENGTH];
    out[..src.len()].copy_from_slice(src);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use tape_crypto::SignatureScheme;
    use tape_rpc_client::{MAX_TRANSACTION_SIZE, MAX_V2_TRANSACTION_SIZE};

    use super::*;

    #[test]
    fn partial_preference_patch_emits_only_selected_instructions() {
        let authority = Address::new_unique();
        let node = node_pda(authority).0;

        let empty = PreferencePatch::default();
        assert!(empty.is_empty());
        assert_eq!(empty.build_instructions(authority, authority, node).len(), 0);

        let partial = PreferencePatch {
            storage_price: Some(TAPE::parse("1.5").unwrap()),
            access_threshold: Some(TAPE::parse("100").unwrap()),
            leader_window_slots: Some(8),
            ..Default::default()
        };
        assert_eq!(partial.count(), 3);
        let ixs = partial.build_instructions(authority, authority, node);
        assert_eq!(ixs.len(), 3);

        // Applying partial onto a base only modifies the 3 fields.
        let base = NodePreferences::from(&GenesisConfig::devnet());
        let updated = partial.apply_to(base);
        assert_eq!(updated.storage_price, TAPE::parse("1.5").unwrap());
        assert_eq!(updated.access_threshold, TAPE::parse("100").unwrap());
        assert_eq!(updated.leader_window_slots, 8);
        assert_eq!(updated.epoch_duration, base.epoch_duration);
        assert_eq!(updated.committee_size, base.committee_size);
        assert_eq!(updated.spool_groups, base.spool_groups);
    }

    #[test]
    fn all_12_preferences_fit_single_tx_for_ed25519_and_ml_dsa_44() {
        let prefs = NodePreferences::from(&GenesisConfig::devnet());
        let full_patch = PreferencePatch::from_preferences(prefs);
        assert_eq!(full_patch.count(), 12);

        for (scheme, max_cap) in [
            (SignatureScheme::Ed25519, MAX_TRANSACTION_SIZE),
            (SignatureScheme::MlDsa44, MAX_V2_TRANSACTION_SIZE),
        ] {
            let signer = SigningKey::generate(scheme).expect("generate signer");
            let authority = signer.address();
            let node = node_pda(authority).0;
            let ixs = full_patch.build_instructions(authority, authority, node);
            assert_eq!(ixs.len(), 12);

            let wire = sign_transaction(
                &signer,
                &[],
                1_400_000,
                &ixs,
                Default::default(),
                TxVersion::Auto,
            )
            .expect("sign 12 preference ixs");
            let wire_len = tx_wire_size(&wire).expect("measure wire size");
            assert!(
                wire_len <= max_cap,
                "{scheme} 12-pref tx ({wire_len} B) exceeded cap ({max_cap} B)"
            );

            let batches =
                chunk_instructions_for_signer(&signer, ixs, TxVersion::Auto).expect("chunk");
            assert_eq!(
                batches.len(),
                1,
                "{scheme} 12 preferences should fit in a single tx (got {wire_len} B)"
            );
            assert_eq!(batches[0].len(), 12);
        }
    }

    #[test]
    fn chunking_splits_oversized_batches_automatically() {
        let signer = SigningKey::generate(SignatureScheme::MlDsa44).expect("ml-dsa signer");
        // Each dummy instruction carries 2,500 bytes of data so one fits within
        // the V2 transaction size limit with an ML-DSA-44 signer, while two exceed it.
        let make_ix = || Instruction {
            program_id: tape_api::program::tapedrive::ID,
            accounts: vec![],
            data: vec![0x42; 2_500],
        };
        let ixs = vec![make_ix(), make_ix(), make_ix()];
        let batches =
            chunk_instructions_for_signer(&signer, ixs, TxVersion::Auto).expect("split batches");
        assert_eq!(batches.len(), 3);
        assert!(batches.iter().all(|b| b.len() == 1));
    }

    #[test]
    fn parse_tls_pubkey_accepts_hex_and_base58_and_rejects_zero() {
        let key = Ed25519Keypair::new(&mut OsRng);
        let expected = NetworkTlsPubkey::new(key.pubkey().to_bytes());

        // Hex (with and without 0x)
        let hex_str = expected.to_string();
        assert_eq!(parse_tls_pubkey(&hex_str).unwrap(), expected);
        assert_eq!(parse_tls_pubkey(&format!("0x{hex_str}")).unwrap(), expected);

        // Base58
        let b58_str = key.address().to_string();
        assert_eq!(parse_tls_pubkey(&b58_str).unwrap(), expected);

        // Zero rejected
        assert!(parse_tls_pubkey(&"00".repeat(32)).is_err());
        assert!(parse_tls_pubkey(&Address::default().to_string()).is_err());
    }
}
