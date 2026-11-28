//! Routes the admin control plane: its state, the router, the operator-token gate, and the error, audit entry and address parsing every handler shares.

use std::sync::Arc;

use axum::Router;
use axum::extract::{Json, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use serde_json::json;

use tape_crypto::address::Address;
use tape_node::context::NodeContext;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store::TapeStore;
use tape_store::ops::AuditOps;
use tape_store::types::{AuditDecision, AuditEntry, AuditOp};
use tape_store_api::Store;

use crate::drain::health::DrainStatus;
use crate::http::handlers::s3::accounting::Accounting;
use crate::http::handlers::s3::clock::now_unix;
use crate::http::handlers::s3::sigv4::constant_time_eq;
use crate::staging::StagingStore;
use super::credentials::{
    create_credential, list_credentials, revoke_credential, set_credential_grade,
};
use super::limits::{
    clear_principal_budget, get_budgets, get_kill_switch, get_ledger, set_budgets,
    set_kill_switch, set_principal_budget,
};
use super::pending::get_pending;
use super::policy::{create_policy_rule, delete_policy_rule, list_policy_rules};

/// Shared state for the admin control-plane router.
pub struct AdminState<Db: Store, Cluster: Api, Blockchain: Rpc> {
    /// Node context shared by every admin handler: the backing store plus gateway config
    pub context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    /// Accounting state shared with the S3 data plane: its ledger lock serializes
    /// control-plane mutations against live reserve/commit, and its sequence
    /// counter keeps audit keys unique.
    pub accounting: Arc<Accounting>,
    /// The durable write queue, for the byte totals `/pending` reports.
    pub staging: Arc<StagingStore<Db>>,
    /// What the drain last published about its own health.
    pub drain_status: Arc<DrainStatus>,
}

/// A JSON-rendered admin error: `{ "error": "<message>" }` with an HTTP status
#[derive(Debug)]
pub struct AdminError {
    status: StatusCode,
    message: String,
}

impl<Db: Store, Cluster: Api, Blockchain: Rpc> Clone for AdminState<Db, Cluster, Blockchain> {
    fn clone(&self) -> Self {
        Self {
            context: self.context.clone(),
            accounting: self.accounting.clone(),
            staging: self.staging.clone(),
            drain_status: self.drain_status.clone(),
        }
    }
}

impl AdminError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, message)
    }
}

impl IntoResponse for AdminError {
    fn into_response(self) -> Response {
        if self.status.is_server_error() {
            tracing::error!(status = %self.status, "s3 admin error: {}", self.message);
        }
        (self.status, Json(json!({ "error": self.message }))).into_response()
    }
}

/// Build the admin control-plane router, gated by the operator-token middleware
pub fn admin_router<Db, Cluster, Blockchain>(
    state: AdminState<Db, Cluster, Blockchain>,
) -> Router
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    Router::new()
        .route(
            "/credentials",
            post(create_credential::<Db, Cluster, Blockchain>)
                .get(list_credentials::<Db, Cluster, Blockchain>),
        )
        .route(
            "/credentials/{access_key_id}",
            delete(revoke_credential::<Db, Cluster, Blockchain>),
        )
        .route(
            "/credentials/{access_key_id}/grade",
            put(set_credential_grade::<Db, Cluster, Blockchain>),
        )
        .route(
            "/policy/rules",
            post(create_policy_rule::<Db, Cluster, Blockchain>)
                .get(list_policy_rules::<Db, Cluster, Blockchain>),
        )
        .route(
            "/policy/rules/{priority}/{id}",
            delete(delete_policy_rule::<Db, Cluster, Blockchain>),
        )
        .route(
            "/kill-switch",
            get(get_kill_switch::<Db, Cluster, Blockchain>)
                .post(set_kill_switch::<Db, Cluster, Blockchain>),
        )
        .route(
            "/budgets",
            get(get_budgets::<Db, Cluster, Blockchain>)
                .put(set_budgets::<Db, Cluster, Blockchain>),
        )
        .route("/pending", get(get_pending::<Db, Cluster, Blockchain>))
        .route(
            "/ledger/{principal}",
            get(get_ledger::<Db, Cluster, Blockchain>),
        )
        .route(
            "/ledger/{principal}/budget",
            put(set_principal_budget::<Db, Cluster, Blockchain>)
                .delete(clear_principal_budget::<Db, Cluster, Blockchain>),
        )
        .with_state(state.clone())
        .layer(from_fn_with_state(
            state,
            operator_auth::<Db, Cluster, Blockchain>,
        ))
}

/// Append an admin-mutation entry to the audit log. The mutation has already
/// been applied durably; a failure to record it surfaces as a 500 so the
/// operator notices the missing audit trail
pub fn audit_admin<S: Store>(
    store: &TapeStore<S>,
    accounting: &Accounting,
    principal: Address,
    reason: String,
) -> Result<(), AdminError> {
    let entry = AuditEntry {
        timestamp: now_unix(),
        principal,
        bucket: Address::default(),
        op: AuditOp::Admin,
        decision: AuditDecision::Allow,
        reason,
    };
    store
        .append_audit(&entry, accounting.next_audit_sequence())
        .map_err(|error| AdminError::internal(format!("audit log unavailable: {error}")))
}

/// Parse a required base58 Address field, mapping a parse failure to a 400
pub fn parse_address(value: &str, field: &str) -> Result<Address, AdminError> {
    value
        .parse()
        .map_err(|_| AdminError::bad_request(format!("invalid {field} address")))
}

/// Operator-token gate. Requires `Authorization: Bearer <operator_token>` to
/// match `gateway.s3.write.admin.operator_token` in constant time. Fail-closed:
/// when no token is configured, every request is rejected (the listener should
/// not have been started, but this is the belt-and-braces second gate)
async fn operator_auth<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
    request: Request,
    next: Next,
) -> Response
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let configured = state
        .context
        .config
        .gateway
        .s3
        .write
        .admin
        .operator_token
        .as_deref()
        .filter(|token| !token.is_empty());

    let Some(configured) = configured else {
        return AdminError::new(
            StatusCode::FORBIDDEN,
            "admin control plane is not configured (no operator token)",
        )
        .into_response();
    };

    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim);

    match presented {
        Some(token) if constant_time_eq(token.as_bytes(), configured.as_bytes()) => {
            next.run(request).await
        }
        Some(_) | None => {
            AdminError::new(StatusCode::FORBIDDEN, "invalid or missing operator token")
                .into_response()
        }
    }
}
