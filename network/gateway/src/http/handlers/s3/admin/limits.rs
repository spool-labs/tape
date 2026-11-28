//! Sets what bounds writes: the kill switch, the default budget, and each principal's budget and ledger.

use axum::extract::{Json, Path, State};
use serde::{Deserialize, Serialize};

use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store::ops::{AuthStateOps, LedgerOps};
use tape_store::types::{BudgetLimits, LedgerEntry};
use tape_store_api::Store;

use crate::http::handlers::s3::accounting::with_ledger_lock;
use super::routes::{AdminError, AdminState, audit_admin, parse_address};

#[derive(Deserialize, Serialize)]
pub struct KillSwitchView {
    is_kill_switch_engaged: bool,
}

#[derive(Deserialize, Serialize)]
pub struct BudgetView {
    sol_per_day: u64,
    bytes_per_day: u64,
    puts_per_hour: u32,
    max_concurrent_multipart: u32,
}

/// A principal's accounting ledger: outstanding reservations, windowed committed
/// usage, lifetime meters, and any per-principal budget override
#[derive(Serialize)]
pub struct LedgerView {
    principal: String,
    /// Per-principal budget override, or `null` when the principal uses the
    /// default budget
    budget_override: Option<BudgetView>,
    writes_reserved: u32,
    bytes_reserved: u64,
    sol_reserved: u64,
    writes_committed_hour: u32,
    bytes_committed_day: u64,
    sol_committed_day: u64,
    writes_total: u64,
    bytes_total: u64,
    onchain_ops_total: u64,
    sol_spent_total: u64,
    capacity_consumed_total: u64,
}

impl From<BudgetLimits> for BudgetView {
    fn from(limits: BudgetLimits) -> Self {
        Self {
            sol_per_day: limits.sol_per_day,
            bytes_per_day: limits.bytes_per_day,
            puts_per_hour: limits.puts_per_hour,
            max_concurrent_multipart: limits.max_concurrent_multipart,
        }
    }
}

impl LedgerView {
    fn from_entry(principal: &Address, entry: &LedgerEntry) -> Self {
        Self {
            principal: principal.to_string(),
            budget_override: entry.budget_override.map(BudgetView::from),
            writes_reserved: entry.writes_reserved,
            bytes_reserved: entry.bytes_reserved,
            sol_reserved: entry.sol_reserved,
            writes_committed_hour: entry.writes_committed,
            bytes_committed_day: entry.bytes_committed,
            sol_committed_day: entry.sol_committed,
            writes_total: entry.writes_total,
            bytes_total: entry.bytes_total,
            onchain_ops_total: entry.onchain_ops_total,
            sol_spent_total: entry.sol_spent_total,
            capacity_consumed_total: entry.capacity_consumed_total,
        }
    }
}

// Kill switch

/// `GET /kill-switch` — report whether all writes are paused
pub async fn get_kill_switch<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
) -> Result<Json<KillSwitchView>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let is_kill_switch_engaged = state
        .context
        .store
        .is_write_killed()
        .map_err(|error| AdminError::internal(format!("auth state: {error}")))?;
    Ok(Json(KillSwitchView {
        is_kill_switch_engaged,
    }))
}

/// `POST /kill-switch` — engage or release the global write kill switch
pub async fn set_kill_switch<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
    Json(request): Json<KillSwitchView>,
) -> Result<Json<KillSwitchView>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let store = state.context.store.as_ref();
    with_ledger_lock(&state.accounting, || {
        store.set_kill_switch(request.is_kill_switch_engaged)
    })
    .map_err(|error| AdminError::internal(format!("auth state: {error}")))?;
    audit_admin(
        store,
        &state.accounting,
        Address::default(),
        format!("kill_switch engaged={}", request.is_kill_switch_engaged),
    )?;
    Ok(Json(KillSwitchView {
        is_kill_switch_engaged: request.is_kill_switch_engaged,
    }))
}

// Budgets

/// `GET /budgets` — the persisted default-budget override, or the YAML defaults
/// when no override is set
pub async fn get_budgets<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
) -> Result<Json<BudgetView>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let auth_state = state
        .context
        .store
        .get_auth_state()
        .map_err(|error| AdminError::internal(format!("auth state: {error}")))?;
    let view = match auth_state.default_budget {
        Some(budget) => BudgetView::from(budget),
        None => {
            let defaults = &state.context.config.gateway.s3.write.budgets;
            BudgetView {
                sol_per_day: defaults.sol_per_day,
                bytes_per_day: defaults.bytes_per_day,
                puts_per_hour: defaults.puts_per_hour,
                max_concurrent_multipart: defaults.max_concurrent_multipart,
            }
        }
    };
    Ok(Json(view))
}

/// `PUT /budgets` — persist a default-budget override (enforced by the accounting
/// ledger.
pub async fn set_budgets<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
    Json(request): Json<BudgetView>,
) -> Result<Json<BudgetView>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let limits = BudgetLimits {
        sol_per_day: request.sol_per_day,
        bytes_per_day: request.bytes_per_day,
        puts_per_hour: request.puts_per_hour,
        max_concurrent_multipart: request.max_concurrent_multipart,
    };
    let store = state.context.store.as_ref();
    with_ledger_lock(&state.accounting, || store.set_default_budget(limits))
        .map_err(|error| AdminError::internal(format!("auth state: {error}")))?;
    audit_admin(
        store,
        &state.accounting,
        Address::default(),
        format!(
            "set_default_budget sol_per_day={} bytes_per_day={} puts_per_hour={} max_concurrent_multipart={}",
            request.sol_per_day, request.bytes_per_day, request.puts_per_hour, request.max_concurrent_multipart
        ),
    )?;
    Ok(Json(request))
}

// Per-principal accounting ledger

/// `GET /ledger/{principal}` — a principal's accounting usage and budget override
pub async fn get_ledger<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
    Path(principal): Path<String>,
) -> Result<Json<LedgerView>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let principal = parse_address(&principal, "principal")?;
    let entry = state
        .context
        .store
        .get_ledger(&principal)
        .map_err(|error| AdminError::internal(format!("ledger store: {error}")))?;
    Ok(Json(LedgerView::from_entry(&principal, &entry)))
}

/// `PUT /ledger/{principal}/budget` — set a per-principal budget override (takes
/// precedence over the default for that principal)
pub async fn set_principal_budget<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
    Path(principal): Path<String>,
    Json(request): Json<BudgetView>,
) -> Result<Json<BudgetView>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let principal = parse_address(&principal, "principal")?;
    let limits = BudgetLimits {
        sol_per_day: request.sol_per_day,
        bytes_per_day: request.bytes_per_day,
        puts_per_hour: request.puts_per_hour,
        max_concurrent_multipart: request.max_concurrent_multipart,
    };
    let store = state.context.store.as_ref();
    with_ledger_lock(&state.accounting, || {
        store.set_principal_budget(&principal, Some(limits))
    })
    .map_err(|error| AdminError::internal(format!("ledger store: {error}")))?;
    audit_admin(
        store,
        &state.accounting,
        principal,
        format!(
            "set_principal_budget sol_per_day={} bytes_per_day={} puts_per_hour={} max_concurrent_multipart={}",
            request.sol_per_day, request.bytes_per_day, request.puts_per_hour, request.max_concurrent_multipart
        ),
    )?;
    Ok(Json(request))
}

/// `DELETE /ledger/{principal}/budget` — clear a per-principal budget override
/// (the principal falls back to the default budget)
pub async fn clear_principal_budget<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
    Path(principal): Path<String>,
) -> Result<Json<LedgerView>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let principal = parse_address(&principal, "principal")?;
    let store = state.context.store.as_ref();
    with_ledger_lock(&state.accounting, || store.set_principal_budget(&principal, None))
        .map_err(|error| AdminError::internal(format!("ledger store: {error}")))?;
    audit_admin(store, &state.accounting, principal, "clear_principal_budget".to_string())?;
    let entry = store
        .get_ledger(&principal)
        .map_err(|error| AdminError::internal(format!("ledger store: {error}")))?;
    Ok(Json(LedgerView::from_entry(&principal, &entry)))
}
