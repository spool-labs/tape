//! Adds, removes and lists policy rules.

use axum::extract::{Json, Path, State};
use serde::{Deserialize, Serialize};

use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store::ops::{AuthStateOps, PolicyOps};
use tape_store::types::{PolicyAction, PolicyEffect, PolicyRule, PolicyRuleKey};
use tape_store_api::Store;

use crate::http::handlers::s3::accounting::with_ledger_lock;
use super::routes::{AdminError, AdminState, audit_admin, parse_address};

#[derive(Deserialize)]
pub struct CreatePolicyRuleRequest {
    priority: u32,
    id: u64,
    #[serde(default)]
    principal: Option<String>,
    #[serde(default)]
    bucket: Option<String>,
    action: PolicyActionSpec,
    effect: PolicyEffectSpec,
    reason: String,
}

#[derive(Serialize)]
pub struct PolicyRuleView {
    priority: u32,
    id: u64,
    principal: Option<String>,
    bucket: Option<String>,
    action: String,
    effect: String,
    reason: String,
}

#[derive(Serialize)]
pub struct DeleteRuleResponse {
    priority: u32,
    id: u64,
    is_deleted: bool,
}

// Policy

/// `POST /policy/rules` — add or overwrite a policy rule; bumps the policy version
pub async fn create_policy_rule<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
    Json(request): Json<CreatePolicyRuleRequest>,
) -> Result<Json<PolicyRuleView>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let principal = parse_optional_address(request.principal.as_deref(), "principal")?;
    let bucket = parse_optional_address(request.bucket.as_deref(), "bucket")?;
    let rule = PolicyRule {
        principal,
        bucket,
        action: request.action.into(),
        effect: request.effect.into(),
        reason: request.reason,
    };
    let key = PolicyRuleKey::new(request.priority, request.id);

    let store = state.context.store.as_ref();
    store
        .put_policy_rule(key, &rule)
        .map_err(|error| AdminError::internal(format!("policy store: {error}")))?;
    let version = with_ledger_lock(&state.accounting, || store.bump_policy_version())
        .map_err(|error| AdminError::internal(format!("policy store: {error}")))?;
    audit_admin(
        store,
        &state.accounting,
        principal.unwrap_or_default(),
        format!(
            "put_policy_rule priority={} id={} effect={:?} version={version}",
            request.priority, request.id, rule.effect
        ),
    )?;

    Ok(Json(view_policy_rule(key, &rule)))
}

/// `DELETE /policy/rules/{priority}/{id}` — remove a rule; bumps the policy version
pub async fn delete_policy_rule<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
    Path((priority, id)): Path<(u32, u64)>,
) -> Result<Json<DeleteRuleResponse>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let key = PolicyRuleKey::new(priority, id);
    let store = state.context.store.as_ref();
    let was_present = store
        .delete_policy_rule(&key)
        .map_err(|error| AdminError::internal(format!("policy store: {error}")))?;
    if !was_present {
        return Err(AdminError::not_found("no such policy rule"));
    }
    let version = with_ledger_lock(&state.accounting, || store.bump_policy_version())
        .map_err(|error| AdminError::internal(format!("policy store: {error}")))?;
    audit_admin(
        store,
        &state.accounting,
        Address::default(),
        format!("delete_policy_rule priority={priority} id={id} version={version}"),
    )?;
    Ok(Json(DeleteRuleResponse {
        priority,
        id,
        is_deleted: true,
    }))
}

/// `GET /policy/rules` — list the ruleset in priority order
pub async fn list_policy_rules<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
) -> Result<Json<Vec<PolicyRuleView>>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let rules = state
        .context
        .store
        .list_policy_rules()
        .map_err(|error| AdminError::internal(format!("policy store: {error}")))?;
    let mut views: Vec<PolicyRuleView> = Vec::new();
    for (key, rule) in &rules {
        views.push(view_policy_rule(*key, rule));
    }
    Ok(Json(views))
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum PolicyActionSpec {
    Any,
    Put,
    Delete,
    Multipart,
    Read,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum PolicyEffectSpec {
    Allow,
    Deny,
}

impl From<PolicyActionSpec> for PolicyAction {
    fn from(spec: PolicyActionSpec) -> Self {
        match spec {
            PolicyActionSpec::Any => PolicyAction::Any,
            PolicyActionSpec::Put => PolicyAction::Put,
            PolicyActionSpec::Delete => PolicyAction::Delete,
            PolicyActionSpec::Multipart => PolicyAction::Multipart,
            PolicyActionSpec::Read => PolicyAction::Read,
        }
    }
}

impl From<PolicyEffectSpec> for PolicyEffect {
    fn from(spec: PolicyEffectSpec) -> Self {
        match spec {
            PolicyEffectSpec::Allow => PolicyEffect::Allow,
            PolicyEffectSpec::Deny => PolicyEffect::Deny,
        }
    }
}

/// Build a PolicyRuleView from a stored rule and its key
fn view_policy_rule(key: PolicyRuleKey, rule: &PolicyRule) -> PolicyRuleView {
    PolicyRuleView {
        priority: key.priority,
        id: key.id,
        principal: rule.principal.map(|address| address.to_string()),
        bucket: rule.bucket.map(|address| address.to_string()),
        action: match rule.action {
            PolicyAction::Any => "any",
            PolicyAction::Put => "put",
            PolicyAction::Delete => "delete",
            PolicyAction::Multipart => "multipart",
            PolicyAction::Read => "read",
        }
        .to_string(),
        effect: match rule.effect {
            PolicyEffect::Allow => "allow",
            PolicyEffect::Deny => "deny",
        }
        .to_string(),
        reason: rule.reason.clone(),
    }
}

/// Parse an optional base58 Address field
fn parse_optional_address(value: Option<&str>, field: &str) -> Result<Option<Address>, AdminError> {
    match value {
        Some(value) => Ok(Some(parse_address(value, field)?)),
        None => Ok(None),
    }
}
