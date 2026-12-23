//! Walletless read-only cluster and node status views.
//!
//! - `cluster(ctx)` — epoch, phase, groups, joined/holders, committee, quorum,
//!   and active epoch preferences.
//! - `show_node(ctx, authority, node_url_opt)` — on-chain `Node` record
//!   including `kind`, `network_tls`, all 12 preferences, batched SOL balances
//!   for both `authority` and `vote_authority`, plus optional live HTTP
//!   `/v1/stats` summary.
//! - `list_nodes(ctx)` — replay-based node discovery via `AddressCatalog` +
//!   batched `get_nodes_by_address`.

use std::sync::Arc;
use std::time::Duration;

use ratatui::text::{Line, Span, Text};
use reqwest::Client;
use serde::Serialize;
use tape_api::program::tapedrive::node_pda;
use tape_api::state::{Epoch, Node, System};
use tape_cli_common::{CliOutput, cluster};
use tape_cli_common::ui::format::{format_count, format_size, format_span, group_amount, shorten};
use tape_cli_common::ui::receipt::{Receipt, Row};
use tape_cli_common::ui::styled::Styled;
use tape_cli_common::ui::surface::live_columns;
use tape_cli_common::ui::table::{Align, Column, Table};
use tape_cli_common::ui::theme::{LEAD_INDENT, Theme};
use tape_core::system::{EpochPhase, NodeKind, NodePreferences};
use tape_core::thresholds::NetworkParams;
use tape_core::types::coin::{SOL, TAPE};
use tape_core::types::{EpochNumber, SlotNumber, StorageUnits};
use tape_crypto::Address;
use tape_peer_http::HttpApi;
use tape_peer_manager::PeerManager;
use tape_peer_tls::install_default_provider;
use tape_protocol::api::{NODE_STATS_PATH, NodeStats};
use tape_protocol::bootstrap::{
    BootstrapError, discover_missing_snapshot_epochs, post_snapshot_start_slot, replay_block_range,
    replay_snapshot_epochs, snapshot_filter_epoch,
};
use tape_protocol::fetch::fetch_state;
use tape_protocol::{AddressCatalog, ReaderScores};
use tape_replay::{capture_sourced, parse_and_merge_with_sources};
use tape_rpc::{CommitmentLevel, Rpc};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::context::Context;
use crate::error::{Error, Result};

const LIVE_STATS_TIMEOUT: Duration = Duration::from_secs(5);

/// Characters of a node address a narrow terminal keeps around an ellipsis.
const SHORT_ADDRESS: usize = 9;
const SHORT_NAME: usize = 16;
const SHORT_ENDPOINT: usize = 24;

/// Active voted preferences for the current epoch.
#[derive(Debug, Clone, Serialize)]
pub struct ActivePreferences {
    pub committee_size: u64,
    pub spool_groups: u64,
    pub burn_fee_bps: u64,
    pub subsidy_decay_bps: u64,
    pub network_capacity_bytes: u64,
    pub storage_price_flux: u64,
    pub access_threshold_flux: u64,
    pub epoch_duration_secs: u64,
    pub spool_size_bytes: u64,
    pub max_reservation_epochs: u64,
    pub challenge_cadence: u64,
    pub leader_window_slots: u64,
}

impl From<&NodePreferences> for ActivePreferences {
    fn from(p: &NodePreferences) -> Self {
        Self {
            committee_size: p.committee_size,
            spool_groups: p.spool_groups,
            burn_fee_bps: p.burn_fee_bps.0,
            subsidy_decay_bps: p.subsidy_decay_bps.0,
            network_capacity_bytes: p.network_capacity.0,
            storage_price_flux: p.storage_price.as_u64(),
            access_threshold_flux: p.access_threshold.as_u64(),
            epoch_duration_secs: p.epoch_duration.0,
            spool_size_bytes: p.spool_size.0,
            max_reservation_epochs: p.max_reservation_epochs,
            challenge_cadence: p.challenge_cadence,
            leader_window_slots: p.leader_window_slots,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ClusterStatus {
    pub rpc: String,
    pub profile: String,
    pub trust_model: String,
    pub current_epoch: u64,
    pub total_nodes: u64,
    pub target_group_count: u64,
    pub live_group_count: u64,
    pub current_phase: Option<String>,
    pub current_total_groups: Option<u64>,
    pub voted_spool_size_bytes: Option<u64>,
    pub voted_leader_window_slots: Option<u64>,
    pub largest_spool_bytes: Option<u64>,
    pub committee_size: u64,
    pub joined_prev: Option<u64>,
    pub joined: Option<u64>,
    pub joined_next: Option<u64>,
    pub holders_prev: Option<u64>,
    pub holders: Option<u64>,
    pub holders_next: Option<u64>,
    pub low_quorum_now: bool,
    pub low_quorum_next: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_preferences: Option<ActivePreferences>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for ClusterStatus {
    fn print_text(&self) {
        println!("cluster stats");
        println!("  rpc:                {}", self.rpc);
        println!("  profile:            {}", self.profile);
        println!("  trust model:        {}", self.trust_model);
        println!("  current epoch:      {}", self.current_epoch);
        println!(
            "  current phase:      {}",
            self.current_phase.as_deref().unwrap_or("-")
        );
        println!("  total nodes:        {}", self.total_nodes);
        println!("  target groups:      {}", self.target_group_count);
        println!("  live groups:        {}", self.live_group_count);
        println!(
            "  epoch groups:       {}",
            fmt_opt_u64(self.current_total_groups)
        );
        println!(
            "  spool size (voted): {}",
            fmt_voted_spool_size(self.voted_spool_size_bytes)
        );
        println!(
            "  leader window:      {}",
            fmt_opt_u64(self.voted_leader_window_slots)
        );
        println!(
            "  largest live spool: {}",
            fmt_opt_bytes(self.largest_spool_bytes)
        );
        println!("  committee size:     {}", self.committee_size);
        println!("  joined (prev):      {}", fmt_opt_u64(self.joined_prev));
        println!("  joined (curr):      {}", fmt_opt_u64(self.joined));
        println!("  joined (next):      {}", fmt_opt_u64(self.joined_next));
        println!("  holders (prev):     {}", fmt_opt_u64(self.holders_prev));
        println!("  holders (curr):     {}", fmt_opt_u64(self.holders));
        println!("  holders (next):     {}", fmt_opt_u64(self.holders_next));
        println!("  low quorum now:     {}", yes_no(self.low_quorum_now));
        println!("  low quorum next:    {}", yes_no(self.low_quorum_next));
        if let Some(url) = &self.explorer {
            println!("  explorer:           {url}");
        }
        if let Some(prefs) = &self.active_preferences {
            println!("active preferences:");
            println!("  {:<23}{}", "committee size:", prefs.committee_size);
            println!("  {:<23}{}", "spool groups:", prefs.spool_groups);
            println!("  {:<23}{}", "burn fee (bps):", prefs.burn_fee_bps);
            println!("  {:<23}{}", "subsidy decay (bps):", prefs.subsidy_decay_bps);
            println!(
                "  {:<23}{}",
                "network capacity:",
                StorageUnits(prefs.network_capacity_bytes).human()
            );
            println!(
                "  {:<23}{} TAPE ({} flux)",
                "storage price:",
                TAPE(prefs.storage_price_flux).as_string(),
                prefs.storage_price_flux
            );
            println!(
                "  {:<23}{} TAPE ({} flux)",
                "access threshold:",
                TAPE(prefs.access_threshold_flux).as_string(),
                prefs.access_threshold_flux
            );
            println!("  {:<23}{}", "epoch duration (s):", prefs.epoch_duration_secs);
            println!(
                "  {:<23}{}",
                "spool size:",
                fmt_voted_spool_size(Some(prefs.spool_size_bytes))
            );
            println!(
                "  {:<23}{}",
                "longest reservation:",
                prefs.max_reservation_epochs
            );
            println!("  {:<23}{}", "challenge cadence:", prefs.challenge_cadence);
            println!(
                "  {:<23}{}",
                "leader window (slots):",
                prefs.leader_window_slots
            );
        }
    }
}

impl Styled for ClusterStatus {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let mut facts = vec![format!("epoch {}", self.current_epoch)];
        if let Some(phase) = &self.current_phase {
            facts.push(phase.clone());
        }

        let groups = match self.current_total_groups {
            Some(epoch_groups) => format!(
                "{} live / {} target (epoch {epoch_groups})",
                self.live_group_count, self.target_group_count
            ),
            None => format!(
                "{} live / {} target",
                self.live_group_count, self.target_group_count
            ),
        };
        let quorum = if !self.low_quorum_now && !self.low_quorum_next {
            "ok".to_string()
        } else {
            format!(
                "now {}, next {}",
                if self.low_quorum_now { "low" } else { "ok" },
                if self.low_quorum_next { "low" } else { "ok" }
            )
        };

        let mut rows = vec![
            Row::text("rpc", &self.rpc),
            Row::text("profile", &format!("{} ({})", self.profile, self.trust_model)),
            Row::text("groups", &groups),
            Row::text("nodes", &format_count(self.total_nodes as usize)),
            Row::text("committee", &format_count(self.committee_size as usize)),
            Row::text(
                "joined",
                &format!(
                    "prev {} · curr {} · next {}",
                    fmt_opt_u64(self.joined_prev),
                    fmt_opt_u64(self.joined),
                    fmt_opt_u64(self.joined_next),
                ),
            ),
            Row::text(
                "holders",
                &format!(
                    "prev {} · curr {} · next {}",
                    fmt_opt_u64(self.holders_prev),
                    fmt_opt_u64(self.holders),
                    fmt_opt_u64(self.holders_next),
                ),
            ),
            Row::text("quorum", &quorum),
        ];

        if let Some(largest) = self.largest_spool_bytes {
            rows.push(Row::text(
                "largest spool",
                &format_size(StorageUnits::from_bytes(largest)),
            ));
        }

        if let Some(prefs) = &self.active_preferences {
            rows.push(Row::text(
                "epoch duration",
                &format_span(Duration::from_secs(prefs.epoch_duration_secs)),
            ));
            rows.push(Row::text(
                "storage price",
                &format!("{} TAPE", group_amount(&TAPE(prefs.storage_price_flux).as_string())),
            ));
            rows.push(Row::text(
                "access threshold",
                &format!(
                    "{} TAPE",
                    group_amount(&TAPE(prefs.access_threshold_flux).as_string())
                ),
            ));
            rows.push(Row::text(
                "network capacity",
                &format_size(StorageUnits::from_bytes(prefs.network_capacity_bytes)),
            ));
            rows.push(Row::text(
                "spool size",
                &fmt_styled_spool_size(prefs.spool_size_bytes),
            ));
            rows.push(Row::text(
                "leader window",
                &format!("{} slots", format_count(prefs.leader_window_slots as usize)),
            ));
            rows.push(Row::text(
                "challenge cadence",
                &format!("{} slots", format_count(prefs.challenge_cadence as usize)),
            ));
            rows.push(Row::text(
                "burn / decay",
                &format!("{} bps / {} bps", prefs.burn_fee_bps, prefs.subsidy_decay_bps),
            ));
            rows.push(Row::text(
                "max reservation",
                &format!("{} epochs", prefs.max_reservation_epochs),
            ));
        }

        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }

        Receipt {
            headline: "cluster".to_string(),
            facts,
            rows,
        }
        .to_view(theme)
    }
}

/// Fetch a cluster-wide status snapshot (walletless read-only).
pub async fn cluster(ctx: &Context) -> Result<ClusterStatus> {
    let system = ctx.rpc.get_system().await?;
    let params = network_params(&system)?;
    let current_epoch = system.current_epoch;
    let prev_epoch = current_epoch.prev();
    let next_epoch = current_epoch.next();

    let current_epoch_account = epoch_account(ctx, current_epoch).await?;
    let largest_spool = match &current_epoch_account {
        Some(epoch) => largest_spool(ctx, epoch).await?,
        None => None,
    };
    let prev_epoch_account = epoch_account(ctx, prev_epoch).await?;
    let next_epoch_account = epoch_account(ctx, next_epoch).await?;

    let joined = current_epoch_account.as_ref().map(|epoch| epoch.joined_count);
    let joined_next = next_epoch_account.as_ref().map(|epoch| epoch.joined_count);
    let least = u64::from(params.profile.n());

    let explorer = if current_epoch.0 > 0 {
        ctx.explorer_epoch_url(current_epoch.0)
    } else {
        ctx.explorer_url.clone()
    };

    Ok(ClusterStatus {
        rpc: ctx.rpc_url.clone(),
        profile: params.profile.to_string(),
        trust_model: params.trust.to_string(),
        current_epoch: current_epoch.0,
        total_nodes: system.total_nodes,
        target_group_count: system.target_group_count,
        live_group_count: system.live_group_count,
        current_phase: current_epoch_account
            .as_ref()
            .map(|epoch| phase_label(epoch.state.phase)),
        current_total_groups: current_epoch_account
            .as_ref()
            .map(|epoch| epoch.total_groups),
        voted_spool_size_bytes: current_epoch_account
            .as_ref()
            .map(|epoch| epoch.preferences.spool_size.0),
        voted_leader_window_slots: current_epoch_account
            .as_ref()
            .map(|epoch| epoch.preferences.leader_window_slots),
        largest_spool_bytes: largest_spool.map(|size| size.0),
        committee_size: system.committee_size,
        joined_prev: prev_epoch_account.as_ref().map(|epoch| epoch.joined_count),
        joined,
        joined_next,
        holders_prev: prev_epoch_account.as_ref().map(|epoch| epoch.active_count),
        holders: current_epoch_account.as_ref().map(|epoch| epoch.active_count),
        holders_next: next_epoch_account.as_ref().map(|epoch| epoch.active_count),
        low_quorum_now: joined.unwrap_or(0) < least,
        low_quorum_next: joined_next.unwrap_or(0) < least,
        active_preferences: current_epoch_account
            .as_ref()
            .map(|epoch| ActivePreferences::from(&epoch.preferences)),
        explorer,
    })
}

#[derive(Debug, Clone, Serialize)]
pub struct NodeRow {
    pub id: u64,
    pub node_address: String,
    pub authority: String,
    pub kind: String,
    pub name: String,
    pub address: String,
    pub network_tls: String,
    pub stake_flux: u64,
    pub commission_flux: u64,
    pub registered_epoch: u64,
    /// Spools on the node's seat for the current epoch; zero with no seat.
    pub spools: u64,
    /// The node's seat records a join for the next epoch.
    pub has_joined_next: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct NodeList {
    pub count: usize,
    pub nodes: Vec<NodeRow>,
}

impl NodeList {
    fn table(&self, is_short: bool) -> Table {
        let mut rows = Vec::with_capacity(self.nodes.len());
        for row in &self.nodes {
            let node = if is_short {
                shorten(&row.node_address, SHORT_ADDRESS)
            } else {
                row.node_address.clone()
            };
            let name = if is_short {
                shorten(&row.name, SHORT_NAME)
            } else {
                row.name.clone()
            };
            let stake = format!("{} TAPE", group_amount(&TAPE(row.stake_flux).as_string()));
            let comm = format!(
                "{} TAPE",
                group_amount(&TAPE(row.commission_flux).as_string())
            );
            let address = if is_short {
                shorten(&row.address, SHORT_ENDPOINT)
            } else {
                row.address.clone()
            };
            rows.push(vec![
                vec![Span::raw(node)],
                vec![Span::raw(row.kind.clone())],
                vec![Span::raw(name)],
                vec![Span::raw(stake)],
                vec![Span::raw(comm)],
                vec![Span::raw(address)],
            ]);
        }
        Table {
            columns: vec![
                Column { heading: "NODE".to_string(), align: Align::Left },
                Column { heading: "KIND".to_string(), align: Align::Left },
                Column { heading: "NAME".to_string(), align: Align::Left },
                Column { heading: "STAKE".to_string(), align: Align::Right },
                Column { heading: "COMM".to_string(), align: Align::Right },
                Column { heading: "ADDRESS".to_string(), align: Align::Left },
            ],
            rows,
        }
    }
}

impl Styled for NodeList {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        if self.nodes.is_empty() {
            let indent = " ".repeat(usize::from(LEAD_INDENT));
            let none = format!("{indent}no registered nodes");
            return Text::from(Line::from(Span::styled(none, theme.dim)));
        }
        let full = self.table(false).to_text(theme);
        if full.width() <= usize::from(live_columns()) {
            return full;
        }
        self.table(true).to_text(theme)
    }
}

impl CliOutput for NodeList {
    fn print_text(&self) {
        println!(
            "{:>4}  {:<7}  {:<44}  {:<20}  {:<40}  {:>18}  {:>16}  {:>5}  {:>6}  {:<4}",
            "ID", "KIND", "AUTHORITY", "NAME", "ADDRESS", "STAKE", "COMMISSION", "REG", "SPOOLS", "NEXT"
        );
        for row in &self.nodes {
            let flag = if row.has_joined_next { "Y" } else { "-" };
            println!(
                "{:>4}  {:<7}  {:<44}  {:<20}  {:<40}  {:>18}  {:>16}  {:>5}  {:>6}  {:<4}",
                row.id,
                row.kind,
                row.authority,
                row.name,
                row.address,
                TAPE(row.stake_flux).as_string(),
                TAPE(row.commission_flux).as_string(),
                row.registered_epoch,
                row.spools,
                flag,
            );
        }
    }
}

/// Discover and list registered nodes via snapshot/block replay into
/// `AddressCatalog` + batched `get_nodes_by_address`.
pub async fn list_nodes(ctx: &Context) -> Result<NodeList> {
    let state = fetch_state(&ctx.rpc).await?;
    let current_epoch = state.epoch();

    let mut catalog = AddressCatalog::default();
    catalog.seed_holders(&state);

    if let Err(error) = discover_nodes_via_replay(ctx, &state, &mut catalog).await {
        warn!(%error, "replay-based node discovery incomplete; showing known holders and partial replay results");
    }

    let addresses = catalog.nodes();
    let fetched = ctx.rpc.get_nodes_by_address(&addresses).await?;
    let mut nodes: Vec<_> = addresses
        .into_iter()
        .zip(fetched)
        .filter_map(|(addr, node)| node.map(|n| (addr, n)))
        .collect();
    nodes.sort_by_key(|(_, n)| n.id.0);

    let rows = nodes
        .into_iter()
        .map(|(node_addr, node)| NodeRow {
            id: node.id.0,
            node_address: node_addr.to_string(),
            authority: node.authority.to_string(),
            kind: node_kind_label(&node),
            name: name_string(&node.metadata.name),
            address: address_string(&node.metadata.network_address),
            network_tls: node.metadata.network_tls.to_string(),
            stake_flux: node.pool.stake.as_u64(),
            commission_flux: node.pool.commission.as_u64(),
            registered_epoch: node.registered_epoch.0,
            spools: node.get_seat(current_epoch).map_or(0, |seat| seat.spools),
            has_joined_next: node.get_seat(current_epoch.next()).is_some(),
        })
        .collect::<Vec<_>>();

    Ok(NodeList {
        count: rows.len(),
        nodes: rows,
    })
}

async fn discover_nodes_via_replay(
    ctx: &Context,
    state: &tape_protocol::ProtocolState,
    catalog: &mut AddressCatalog,
) -> std::result::Result<(), BootstrapError> {
    // At Epoch 0 (pre-genesis, before `StartNetwork`), `start_slot` is 0 and no
    // epoch blocks exist yet — replaying from `get_first_available_block()` would
    // scan unrelated cluster history.
    if state.epoch() == EpochNumber(0) || state.current.epoch.start_slot == SlotNumber(0) {
        return Ok(());
    }

    let profile = match state.system.params() {
        Ok(params) => params.profile,
        Err(_) => return Ok(()),
    };
    let cancel = CancellationToken::new();

    // Tapedrive's public CLI RPC endpoints (`devnet.tape.network`,
    // `edgenet.tape.network`) intentionally refuse raw block-scanning methods
    // (`getSlot`, `getBlocks`, `getBlock`). When the context also carries a
    // full Solana RPC fallback, run replay against the full endpoints directly.
    let replay_client = replay_rpc_client(ctx);
    let rpc = replay_client.as_ref().unwrap_or(&ctx.rpc);

    let epochs = discover_missing_snapshot_epochs(
        rpc,
        state.epoch(),
        None,
        CommitmentLevel::Finalized,
    )
    .await?;

    let mut last_snapshot = None;
    if !epochs.is_empty() {
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.resolve_peers(state);
        let api = Arc::new(HttpApi::with_default_timeouts(peer_manager));
        let mut scores = ReaderScores::default();

        last_snapshot = replay_snapshot_epochs(
            rpc,
            &api,
            state,
            &epochs,
            CommitmentLevel::Finalized,
            &mut scores,
            &cancel,
            |_epoch, decoded| {
                catalog.apply_snapshot_log(&decoded.log);
                async { Ok::<(), BootstrapError>(()) }
            },
        )
        .await?;
    }

    let (snapshot_epoch, snapshot_end, handoff, mut block_epoch) = match last_snapshot {
        Some((epoch, end_slot)) => {
            let start = post_snapshot_start_slot(
                rpc,
                state,
                epoch,
                end_slot,
                CommitmentLevel::Finalized,
            )
            .await?;
            (Some(epoch), Some(end_slot), start, epoch)
        }
        None => (None, None, state.current.epoch.start_slot, state.epoch()),
    };

    let start = match rpc.get_first_available_block().await {
        Ok(first) if first > handoff.0 => SlotNumber(first),
        _ => handoff,
    };
    let tip = SlotNumber(rpc.get_slot().await?);

    replay_block_range(rpc, start, tip, &cancel, |slot, block| {
        let filter = snapshot_filter_epoch(snapshot_epoch, snapshot_end, slot);
        let outcome = parse_and_merge_with_sources(&block, profile)
            .and_then(|sourced| capture_sourced(block_epoch, filter, &sourced, profile))
            .map_err(|source| BootstrapError::Parse { slot, source })
            .map(|captured| {
                block_epoch = captured.next_epoch;
                for ev in &captured.events {
                    catalog.apply_replayable_event(&ev.record.event);
                }
            });
        async move { outcome }
    })
    .await?;

    Ok(())
}

/// Build an RPC client excluding Tapedrive's public CLI RPC endpoints when
/// full Solana RPC endpoints are also configured, since public CLI RPCs do not
/// serve `getSlot`/`getBlocks`/`getBlock`.
fn replay_rpc_client(ctx: &Context) -> Option<tape_rpc_client::RpcClient<tape_rpc_solana::SolanaRpc>> {
    let filtered: Vec<String> = ctx
        .rpc_endpoints
        .iter()
        .filter(|ep| {
            let trimmed = ep.trim().trim_end_matches('/');
            trimmed != cluster::TAPEDRIVE_DEVNET && trimmed != cluster::TAPEDRIVE_EDGENET
        })
        .cloned()
        .collect();
    if filtered.is_empty() || filtered.len() == ctx.rpc_endpoints.len() {
        return None;
    }
    let config = tape_rpc_solana::RpcConfig {
        endpoints: filtered,
        ..Default::default()
    };
    tape_rpc_client::RpcClient::new(config).ok()
}

/// Optional live runtime stats fetched from a node's HTTP `/v1/stats` endpoint.
#[derive(Debug, Clone, Serialize)]
pub struct LiveNodeStats {
    pub url: String,
    pub version: String,
    pub store_engine: String,
    pub current_epoch: u64,
    pub owned_spools: u64,
    pub tracks_stored: u64,
    pub slices_stored: u64,
    pub store_disk_bytes: u64,
    pub free_disk_bytes: Option<u64>,
    pub ingest_state: String,
    pub ingest_lag_slots: u64,
    pub bootstrap_done: bool,
    pub bootstrap_phase: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ready_spools: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scanning_spools: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing_tracks: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NodeShow {
    pub id: u64,
    pub node_address: String,
    pub kind: String,
    pub authority: String,
    pub authority_sol_lamports: u64,
    pub vote_authority: String,
    pub vote_authority_sol_lamports: u64,
    pub name: String,
    pub network_address: String,
    pub network_tls: String,
    pub registered_epoch: u64,
    pub suspended_until: u64,
    pub latest_advance_epoch: u64,
    pub latest_sync_epoch: u64,
    pub stake_flux: u64,
    pub rewards_flux: u64,
    pub commission_flux: u64,
    pub commission_rate_bps: u64,
    pub shares: u64,
    pub committee_size: u64,
    pub spool_groups: u64,
    pub burn_fee_bps: u64,
    pub subsidy_decay_bps: u64,
    pub network_capacity_bytes: u64,
    pub storage_price_flux: u64,
    pub access_threshold_flux: u64,
    pub epoch_duration_secs: u64,
    pub spool_size_bytes: u64,
    pub max_reservation_epochs: u64,
    pub challenge_cadence: u64,
    pub leader_window_slots: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_stats: Option<LiveNodeStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for NodeShow {
    fn print_text(&self) {
        println!("{:<21}{}", "id:", self.id);
        println!("{:<21}{}", "node pda:", self.node_address);
        println!("{:<21}{}", "kind:", self.kind);
        println!("{:<21}{}", "authority:", self.authority);
        println!(
            "{:<21}{} SOL ({} lamports)",
            "authority balance:",
            SOL(self.authority_sol_lamports).as_string(),
            self.authority_sol_lamports
        );
        println!("{:<21}{}", "vote authority:", self.vote_authority);
        println!(
            "{:<21}{} SOL ({} lamports)",
            "vote balance:",
            SOL(self.vote_authority_sol_lamports).as_string(),
            self.vote_authority_sol_lamports
        );
        println!("{:<21}{}", "name:", self.name);
        println!("{:<21}{}", "network address:", self.network_address);
        println!("{:<21}{}", "network tls:", self.network_tls);
        println!("{:<21}{}", "registered epoch:", self.registered_epoch);
        println!("{:<21}{}", "suspended until:", self.suspended_until);
        println!("{:<21}{}", "latest sync epoch:", self.latest_sync_epoch);
        if let Some(url) = &self.explorer {
            println!("{:<21}{url}", "explorer:");
        }
        println!("pool:");
        println!("  {:<23}{}", "stake:", TAPE(self.stake_flux).as_string());
        println!("  {:<23}{}", "rewards:", TAPE(self.rewards_flux).as_string());
        println!(
            "  {:<23}{}",
            "commission:",
            TAPE(self.commission_flux).as_string()
        );
        println!(
            "  {:<23}{}",
            "commission rate (bps):",
            self.commission_rate_bps
        );
        println!("  {:<23}{}", "shares:", self.shares);
        println!("  {:<23}{}", "advanced through:", self.latest_advance_epoch);
        println!("preferences:");
        println!("  {:<23}{}", "committee size:", self.committee_size);
        println!("  {:<23}{}", "spool groups:", self.spool_groups);
        println!("  {:<23}{}", "burn fee (bps):", self.burn_fee_bps);
        println!("  {:<23}{}", "subsidy decay (bps):", self.subsidy_decay_bps);
        println!("  {:<23}{}", "network capacity:", self.network_capacity_bytes);
        println!("  {:<23}{}", "storage price (flux):", self.storage_price_flux);
        println!(
            "  {:<23}{}",
            "access threshold:",
            self.access_threshold_flux
        );
        println!("  {:<23}{}", "epoch duration (s):", self.epoch_duration_secs);
        println!("  {:<23}{}", "spool size:", self.spool_size_bytes);
        println!(
            "  {:<23}{}",
            "longest reservation:",
            self.max_reservation_epochs
        );
        println!("  {:<23}{}", "challenge cadence:", self.challenge_cadence);
        println!(
            "  {:<23}{}",
            "leader window (slots):",
            self.leader_window_slots
        );
        if let Some(live) = &self.live_stats {
            println!("live stats ({}):", live.url);
            println!("  {:<23}{}", "version:", live.version);
            println!("  {:<23}{}", "store engine:", live.store_engine);
            println!("  {:<23}{}", "current epoch:", live.current_epoch);
            println!("  {:<23}{}", "bootstrap:", if live.bootstrap_done { "ready".to_string() } else { live.bootstrap_phase.clone() });
            println!(
                "  {:<23}{} (lag {} slots)",
                "ingest:",
                live.ingest_state, live.ingest_lag_slots
            );
            println!("  {:<23}{}", "owned spools:", live.owned_spools);
            if let (Some(ready), Some(scanning)) = (live.ready_spools, live.scanning_spools) {
                println!("  {:<23}{ready} ready, {scanning} scanning", "spool status:");
            }
            println!(
                "  {:<23}{} tracks, {} slices",
                "stored:",
                live.tracks_stored, live.slices_stored
            );
            if let Some(missing) = live.missing_tracks {
                println!("  {:<23}{missing}", "missing tracks:");
            }
            println!(
                "  {:<23}{} used, {} free",
                "disk:",
                StorageUnits(live.store_disk_bytes).human(),
                fmt_opt_bytes(live.free_disk_bytes)
            );
        }
    }
}

impl Styled for NodeShow {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let display_name = if self.name.is_empty() {
            format!("#{}", self.id)
        } else {
            self.name.clone()
        };
        let stake_text = format!("{} TAPE", group_amount(&TAPE(self.stake_flux).as_string()));
        let facts = vec![display_name, self.kind.clone(), stake_text.clone()];

        let mut rows = vec![
            Row::text("node", &self.node_address),
            Row::text("authority", &self.authority),
            Row::text("vote authority", &self.vote_authority),
            Row::text("address", &self.network_address),
            Row::text("tls", &self.network_tls),
            Row::text(
                "stake",
                &format!("{stake_text} ({} shares)", format_count(self.shares as usize)),
            ),
            Row::text(
                "commission",
                &format!(
                    "{} TAPE ({} bps)",
                    group_amount(&TAPE(self.commission_flux).as_string()),
                    self.commission_rate_bps
                ),
            ),
            Row::text(
                "rewards",
                &format!("{} TAPE", group_amount(&TAPE(self.rewards_flux).as_string())),
            ),
            Row::text(
                "identity balance",
                &format!("{} SOL", group_amount(&SOL(self.authority_sol_lamports).as_string())),
            ),
            Row::text(
                "vote balance",
                &format!(
                    "{} SOL",
                    group_amount(&SOL(self.vote_authority_sol_lamports).as_string())
                ),
            ),
            Row::text(
                "epochs",
                &format!(
                    "registered {} · advanced {} · synced {}",
                    self.registered_epoch, self.latest_advance_epoch, self.latest_sync_epoch
                ),
            ),
        ];

        if self.suspended_until > 0 {
            rows.push(Row::text(
                "suspended until",
                &format!("epoch {}", self.suspended_until),
            ));
        }

        rows.push(Row::text(
            "preferences",
            &format!(
                "committee {} · groups {} · epoch {} · price {} TAPE",
                self.committee_size,
                self.spool_groups,
                format_span(Duration::from_secs(self.epoch_duration_secs)),
                group_amount(&TAPE(self.storage_price_flux).as_string()),
            ),
        ));
        rows.push(Row::text(
            "limits",
            &format!(
                "spool {} · cap {} · window {} slots · cadence {} slots",
                fmt_styled_spool_size(self.spool_size_bytes),
                format_size(StorageUnits::from_bytes(self.network_capacity_bytes)),
                format_count(self.leader_window_slots as usize),
                format_count(self.challenge_cadence as usize),
            ),
        ));
        rows.push(Row::text(
            "economics",
            &format!(
                "burn {} bps · decay {} bps · access {} TAPE · max res {} ep",
                self.burn_fee_bps,
                self.subsidy_decay_bps,
                group_amount(&TAPE(self.access_threshold_flux).as_string()),
                self.max_reservation_epochs,
            ),
        ));

        if let Some(live) = &self.live_stats {
            rows.push(Row::text("live stats", &live.url));
            rows.push(Row::text(
                "version",
                &format!("{} ({})", live.version, live.store_engine),
            ));
            rows.push(Row::text(
                "bootstrap",
                if live.bootstrap_done {
                    "ready"
                } else {
                    &live.bootstrap_phase
                },
            ));
            rows.push(Row::text(
                "ingest",
                &format!("{} (lag {} slots)", live.ingest_state, live.ingest_lag_slots),
            ));
            let spools = match (live.ready_spools, live.scanning_spools) {
                (Some(ready), Some(scanning)) => {
                    format!("{} owned ({ready} ready, {scanning} scanning)", live.owned_spools)
                }
                _ => format!("{} owned", live.owned_spools),
            };
            rows.push(Row::text("spools", &spools));
            let stored = match live.missing_tracks {
                Some(missing) if missing > 0 => format!(
                    "{} tracks, {} slices ({missing} missing)",
                    format_count(live.tracks_stored as usize),
                    format_count(live.slices_stored as usize),
                ),
                _ => format!(
                    "{} tracks, {} slices",
                    format_count(live.tracks_stored as usize),
                    format_count(live.slices_stored as usize),
                ),
            };
            rows.push(Row::text("stored", &stored));
            rows.push(Row::text(
                "disk",
                &format!(
                    "{} used, {} free",
                    format_size(StorageUnits::from_bytes(live.store_disk_bytes)),
                    fmt_styled_opt_bytes(live.free_disk_bytes),
                ),
            ));
        }

        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }

        Receipt {
            headline: "node".to_string(),
            facts,
            rows,
        }
        .to_view(theme)
    }
}

/// Fetch one node account by authority, plus SOL balances of both `authority`
/// and `vote_authority` (batched in one `getMultipleAccounts` call), and
/// optional live HTTP `/v1/stats` summary when `node_url` is provided.
pub async fn show_node(
    ctx: &Context,
    authority: &Address,
    node_url: Option<&str>,
) -> Result<NodeShow> {
    let (node_address, _) = node_pda(*authority);
    show_node_by_address(ctx, &node_address, node_url).await
}

/// Same as [`show_node`], addressed directly by the Node PDA (works even after
/// `SetAuthority` rotation).
pub async fn show_node_by_address(
    ctx: &Context,
    node_address: &Address,
    node_url: Option<&str>,
) -> Result<NodeShow> {
    let node = ctx.rpc.get_node_by_address(node_address).await?;
    let (authority_sol_lamports, vote_authority_sol_lamports) =
        fetch_sol_balances(ctx, node.authority, node.metadata.vote_authority).await?;

    let live_stats = match node_url {
        Some(url) => Some(fetch_live_stats(url).await?),
        None => None,
    };

    let node_addr_str = node_address.to_string();
    let explorer = ctx.explorer_account_url(&node_addr_str);

    Ok(NodeShow {
        id: node.id.0,
        node_address: node_addr_str,
        kind: node_kind_label(&node),
        authority: node.authority.to_string(),
        authority_sol_lamports,
        vote_authority: node.metadata.vote_authority.to_string(),
        vote_authority_sol_lamports,
        name: name_string(&node.metadata.name),
        network_address: address_string(&node.metadata.network_address),
        network_tls: node.metadata.network_tls.to_string(),
        registered_epoch: node.registered_epoch.0,
        suspended_until: node.suspended_until.0,
        latest_advance_epoch: node.latest_advance_epoch.0,
        latest_sync_epoch: node.latest_sync_epoch.0,
        stake_flux: node.pool.stake.as_u64(),
        rewards_flux: node.pool.rewards.as_u64(),
        commission_flux: node.pool.commission.as_u64(),
        commission_rate_bps: node.pool.commission_rate.0,
        shares: node.pool.shares.as_u64(),
        committee_size: node.preferences.committee_size,
        spool_groups: node.preferences.spool_groups,
        burn_fee_bps: node.preferences.burn_fee_bps.0,
        subsidy_decay_bps: node.preferences.subsidy_decay_bps.0,
        network_capacity_bytes: node.preferences.network_capacity.0,
        storage_price_flux: node.preferences.storage_price.as_u64(),
        access_threshold_flux: node.preferences.access_threshold.as_u64(),
        epoch_duration_secs: node.preferences.epoch_duration.0,
        spool_size_bytes: node.preferences.spool_size.0,
        max_reservation_epochs: node.preferences.max_reservation_epochs,
        challenge_cadence: node.preferences.challenge_cadence,
        leader_window_slots: node.preferences.leader_window_slots,
        live_stats,
        explorer,
    })
}

async fn fetch_sol_balances(
    ctx: &Context,
    authority: Address,
    vote_authority: Address,
) -> Result<(u64, u64)> {
    let accounts = ctx
        .rpc
        .rpc()
        .get_multiple_accounts(&[authority, vote_authority])
        .await?;
    let auth_lamports = accounts
        .first()
        .and_then(|acc| acc.as_ref())
        .map(|acc| acc.lamports)
        .unwrap_or(0);
    let vote_lamports = accounts
        .get(1)
        .and_then(|acc| acc.as_ref())
        .map(|acc| acc.lamports)
        .unwrap_or(0);
    Ok((auth_lamports, vote_lamports))
}

async fn fetch_live_stats(node_url: &str) -> Result<LiveNodeStats> {
    install_default_provider();
    let base = node_url.trim().trim_end_matches('/');
    let url = format!("{base}{NODE_STATS_PATH}");
    let client = Client::builder()
        .timeout(LIVE_STATS_TIMEOUT)
        .build()
        .map_err(|err| Error::Http(format!("build http client: {err}")))?;
    let response = client
        .get(&url)
        .send()
        .await
        .map_err(|err| Error::Http(format!("fetch live stats from {url}: {err}")))?;
    let status = response.status();
    if !status.is_success() {
        return Err(Error::Http(format!(
            "fetch live stats from {url}: HTTP {status}"
        )));
    }
    let stats: NodeStats = response
        .json()
        .await
        .map_err(|err| Error::Http(format!("decode live stats from {url}: {err}")))?;

    Ok(LiveNodeStats {
        url,
        version: stats.version,
        store_engine: stats.store_engine,
        current_epoch: stats.current_epoch,
        owned_spools: stats.owned_spools,
        tracks_stored: stats.tracks_stored,
        slices_stored: stats.slices_stored,
        store_disk_bytes: stats.store_disk_bytes,
        free_disk_bytes: stats.free_disk_bytes,
        ingest_state: stats.ingest_state,
        ingest_lag_slots: stats.ingest_lag_slots,
        bootstrap_done: stats.bootstrap_done,
        bootstrap_phase: stats.bootstrap_phase,
        ready_spools: stats.ready_spools,
        scanning_spools: stats.scanning_spools,
        missing_tracks: stats.missing_tracks,
    })
}

fn network_params(system: &System) -> Result<NetworkParams> {
    system.params().map_err(|_| {
        Error::Invalid("the System account holds no valid profile and trust model".into())
    })
}

fn node_kind_label(node: &Node) -> String {
    match node.kind() {
        Some(NodeKind::Storage) => "storage".into(),
        Some(NodeKind::Gateway) => "gateway".into(),
        None => format!("unknown({})", node.kind),
    }
}

fn address_string(address: &tape_core::types::network::NetworkAddress) -> String {
    address.authority().unwrap_or_else(|e| format!("<bad:{e}>"))
}

fn name_string(bytes: &[u8; 32]) -> String {
    let end = bytes.iter().position(|b| *b == 0).unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..end]).into_owned()
}

fn yes_no(b: bool) -> &'static str {
    if b { "yes" } else { "no" }
}

fn fmt_opt_u64(value: Option<u64>) -> String {
    value.map(|v| v.to_string()).unwrap_or_else(|| "-".into())
}

fn fmt_opt_bytes(value: Option<u64>) -> String {
    value
        .map(|bytes| StorageUnits(bytes).human())
        .unwrap_or_else(|| "-".into())
}

fn fmt_voted_spool_size(value: Option<u64>) -> String {
    match value {
        Some(0) => "no preference".into(),
        Some(_) | None => fmt_opt_bytes(value),
    }
}

fn fmt_styled_spool_size(bytes: u64) -> String {
    if bytes == 0 {
        "no preference".into()
    } else {
        format_size(StorageUnits::from_bytes(bytes))
    }
}

fn fmt_styled_opt_bytes(value: Option<u64>) -> String {
    value
        .map(|bytes| format_size(StorageUnits::from_bytes(bytes)))
        .unwrap_or_else(|| "-".into())
}

async fn epoch_account(ctx: &Context, epoch: EpochNumber) -> Result<Option<Epoch>> {
    match ctx.rpc.get_epoch(epoch).await {
        Ok(epoch) => Ok(Some(epoch)),
        Err(tape_rpc::RpcError::AccountNotFound(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn largest_spool(ctx: &Context, epoch: &Epoch) -> Result<Option<StorageUnits>> {
    match ctx.rpc.get_groups(epoch.id, epoch.total_groups).await {
        Ok(groups) => Ok(groups.iter().map(|group| group.size).max()),
        Err(tape_rpc::RpcError::AccountNotFound(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn phase_label(phase: u64) -> String {
    EpochPhase::try_from(phase)
        .map(|phase| format!("{phase:?}"))
        .unwrap_or_else(|_| format!("Unknown({phase})"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drawn(text: Text<'static>) -> Vec<String> {
        text.lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect()
    }

    fn sample_cluster(phase: Option<&str>) -> ClusterStatus {
        ClusterStatus {
            rpc: "https://rpc.devnet.tape.network".to_string(),
            profile: "RS(4,2)".to_string(),
            trust_model: "BFT".to_string(),
            current_epoch: 42,
            total_nodes: 18,
            target_group_count: 4,
            live_group_count: 4,
            current_phase: phase.map(str::to_string),
            current_total_groups: Some(4),
            voted_spool_size_bytes: Some(StorageUnits::GB),
            voted_leader_window_slots: Some(8),
            largest_spool_bytes: Some(StorageUnits::MB * 512),
            committee_size: 16,
            joined_prev: Some(15),
            joined: Some(16),
            joined_next: Some(16),
            holders_prev: Some(15),
            holders: Some(16),
            holders_next: Some(16),
            low_quorum_now: false,
            low_quorum_next: false,
            active_preferences: Some(ActivePreferences {
                committee_size: 16,
                spool_groups: 4,
                burn_fee_bps: 500,
                subsidy_decay_bps: 100,
                network_capacity_bytes: StorageUnits::GB * 1024,
                storage_price_flux: 10 * TAPE::SCALE,
                access_threshold_flux: 100 * TAPE::SCALE,
                epoch_duration_secs: 3_600,
                spool_size_bytes: StorageUnits::GB,
                max_reservation_epochs: 120,
                challenge_cadence: 64,
                leader_window_slots: 8,
            }),
            explorer: Some("https://explorer.tape.network/account/epoch/42".to_string()),
        }
    }

    #[test]
    fn cluster_status_styled_receipt_with_and_without_phase() {
        let with_phase = drawn(sample_cluster(Some("Active")).styled(&Theme::bare()));
        assert_eq!(with_phase[0], "  cluster   epoch 42   Active");
        assert!(with_phase.iter().any(|l| l.contains("rpc") && l.contains("rpc.devnet.tape.network")));
        assert!(with_phase.iter().any(|l| l.contains("epoch duration") && l.contains("1h")));
        assert!(with_phase.iter().any(|l| l.contains("storage price") && l.contains("10")));
        assert!(with_phase.iter().any(|l| l.contains("explorer") && l.contains("/account/epoch/42")));

        let no_phase = drawn(sample_cluster(None).styled(&Theme::bare()));
        assert_eq!(no_phase[0], "  cluster   epoch 42");
    }

    #[test]
    fn node_show_styled_receipt_with_live_stats() {
        let show = NodeShow {
            id: 7,
            node_address: "NodePda111".to_string(),
            kind: "storage".to_string(),
            authority: "Auth111".to_string(),
            authority_sol_lamports: 2 * SOL::SCALE,
            vote_authority: "Vote111".to_string(),
            vote_authority_sol_lamports: SOL::SCALE / 2,
            name: "alpha-1".to_string(),
            network_address: "10.0.0.1:3420".to_string(),
            network_tls: "Tls111".to_string(),
            registered_epoch: 1,
            suspended_until: 0,
            latest_advance_epoch: 41,
            latest_sync_epoch: 42,
            stake_flux: 1_500 * TAPE::SCALE,
            rewards_flux: 25 * TAPE::SCALE,
            commission_flux: 5 * TAPE::SCALE,
            commission_rate_bps: 500,
            shares: 1_500,
            committee_size: 16,
            spool_groups: 4,
            burn_fee_bps: 500,
            subsidy_decay_bps: 100,
            network_capacity_bytes: StorageUnits::GB * 1024,
            storage_price_flux: 10 * TAPE::SCALE,
            access_threshold_flux: 100 * TAPE::SCALE,
            epoch_duration_secs: 3_600,
            spool_size_bytes: StorageUnits::GB,
            max_reservation_epochs: 120,
            challenge_cadence: 64,
            leader_window_slots: 8,
            live_stats: Some(LiveNodeStats {
                url: "http://127.0.0.1:3420/v1/stats".to_string(),
                version: "0.4.0".to_string(),
                store_engine: "rocksdb".to_string(),
                current_epoch: 42,
                owned_spools: 2,
                tracks_stored: 1_250,
                slices_stored: 5_000,
                store_disk_bytes: StorageUnits::MB * 256,
                free_disk_bytes: Some(StorageUnits::GB * 100),
                ingest_state: "synced".to_string(),
                ingest_lag_slots: 0,
                bootstrap_done: true,
                bootstrap_phase: "done".to_string(),
                ready_spools: Some(2),
                scanning_spools: Some(0),
                missing_tracks: Some(0),
            }),
            explorer: Some("https://explorer.tape.network/account/NodePda111".to_string()),
        };

        let lines = drawn(show.styled(&Theme::bare()));
        assert!(lines[0].starts_with("  node   alpha-1   storage   1,500"), "headline: {}", lines[0]);
        assert!(lines.iter().any(|l| l.contains("node") && l.contains("NodePda111")));
        assert!(lines.iter().any(|l| l.contains("vote authority") && l.contains("Vote111")));
        assert!(lines.iter().any(|l| l.contains("identity balance") && l.contains("SOL")));
        assert!(lines.iter().any(|l| l.contains("live stats") && l.contains("/v1/stats")));
        assert!(lines.iter().any(|l| l.contains("bootstrap") && l.contains("ready")));
        assert!(lines.iter().any(|l| l.contains("explorer") && l.contains("/account/NodePda111")));
    }

    #[test]
    fn node_list_styled_empty_and_adaptive_table() {
        let empty = NodeList { count: 0, nodes: Vec::new() };
        assert_eq!(drawn(empty.styled(&Theme::bare())), ["  no registered nodes"]);

        let list = NodeList {
            count: 1,
            nodes: vec![NodeRow {
                id: 1,
                node_address: "3d3tD4T3CDzCHCYeXCcihSYHAHtsLEaVsJyFBgSzN9KH".to_string(),
                authority: "5oNDL3swdJJF1g9DzJiZ4ynHXgszjAEpUkxVYejchzrY".to_string(),
                kind: "storage".to_string(),
                name: "very-long-operator-node-name".to_string(),
                address: "storage-node-01.prod.example.com:3420".to_string(),
                network_tls: "Tls111".to_string(),
                stake_flux: 2_500 * TAPE::SCALE,
                commission_flux: 12 * TAPE::SCALE,
                registered_epoch: 1,
                spools: 2,
                has_joined_next: true,
            }],
        };

        let full = drawn(list.table(false).to_text(&Theme::bare()));
        assert_eq!(full.len(), 2);
        assert!(
            full[0].contains("NODE")
                && full[0].contains("KIND")
                && full[0].contains("NAME")
                && full[0].contains("STAKE")
                && full[0].contains("COMM")
                && full[0].contains("ADDRESS")
        );
        assert!(full[1].contains("3d3tD4T3CDzCHCYeXCcihSYHAHtsLEaVsJyFBgSzN9KH"));
        assert!(full[1].contains("storage-node-01.prod.example.com:3420"));

        let short = drawn(list.table(true).to_text(&Theme::bare()));
        assert!(short[1].contains("3d3t…N9KH"), "short row: {}", short[1]);
        assert!(short[1].contains('…'));
        assert!(short[1].len() < full[1].len());
    }
}
