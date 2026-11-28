//! Issues, revokes, grades and lists S3 credentials.

use axum::extract::{Json, Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store::ops::CredentialOps;
use tape_store::types::{Credential, CredentialCaps, CredentialScope, CredentialStatus};
use tape_store_api::Store;

use crate::http::handlers::s3::authz::peppered_secret_hmac;
use super::routes::{AdminError, AdminState, audit_admin, parse_address};

#[derive(Deserialize)]
pub struct CreateCredentialRequest {
    /// Access key id clients embed in their credential scope
    access_key_id: String,
    /// Secret the client signs with; only its peppered HMAC is stored
    secret_access_key: String,
    /// Owner authority pubkey this credential acts on behalf of
    principal: String,
    /// Buckets this credential may write to; omitted allows any owned bucket
    #[serde(default)]
    scope: ScopeSpec,
    /// Write operations this credential may perform
    caps: CapsSpec,
    /// Optional expiry as a unix timestamp; omitted never expires
    #[serde(default)]
    not_after: Option<i64>,
    /// Metering grade this key reads under; omitted uses the operator default
    #[serde(default)]
    grade: Option<String>,
}

#[derive(Deserialize)]
pub struct SetGradeRequest {
    /// Grade to assign; null clears the assignment back to the default
    grade: Option<String>,
}

#[derive(Serialize)]
pub struct CredentialSummary {
    access_key_id: String,
    principal: String,
    status: String,
    caps: CapsView,
    scope: ScopeView,
    not_after: Option<i64>,
    grade: Option<String>,
}

#[derive(Serialize)]
pub struct RevokeResponse {
    access_key_id: String,
    is_revoked: bool,
}

// Credentials

/// `POST /credentials` — issue or rotate a credential
pub async fn create_credential<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
    Json(request): Json<CreateCredentialRequest>,
) -> Result<Json<CredentialSummary>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let pepper = state
        .context
        .config
        .gateway
        .s3
        .write
        .pepper
        .as_deref()
        .filter(|pepper| !pepper.is_empty())
        .ok_or_else(|| {
            AdminError::new(
                StatusCode::PRECONDITION_FAILED,
                "server pepper is not configured (gateway.s3.write.pepper); cannot issue credentials",
            )
        })?;

    if request.access_key_id.is_empty() {
        return Err(AdminError::bad_request("access_key_id must not be empty"));
    }
    if request.secret_access_key.is_empty() {
        return Err(AdminError::bad_request("secret_access_key must not be empty"));
    }
    let principal = parse_address(&request.principal, "principal")?;
    let scope = request.scope.try_into_scope()?;
    let caps = CredentialCaps {
        can_put: request.caps.can_put,
        can_delete: request.caps.can_delete,
        can_multipart: request.caps.can_multipart,
        can_read: request.caps.can_read,
    };
    if let Some(grade) = request.grade.as_deref() {
        require_known_grade(&state, grade)?;
    }
    let credential = Credential {
        secret_hmac: peppered_secret_hmac(pepper, &request.secret_access_key),
        principal,
        scope,
        caps,
        status: CredentialStatus::Active,
        not_after: request.not_after,
        grade: request.grade,
    };

    let store = state.context.store.as_ref();
    store
        .put_credential(&request.access_key_id, &credential)
        .map_err(|error| AdminError::internal(format!("credential store: {error}")))?;
    audit_admin(
        store,
        &state.accounting,
        principal,
        format!("issue_credential access_key_id={}", request.access_key_id),
    )?;

    Ok(Json(summarize_credential(&request.access_key_id, &credential)))
}

/// `DELETE /credentials/{access_key_id}` — revoke a credential (durable, instant)
pub async fn revoke_credential<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
    Path(access_key_id): Path<String>,
) -> Result<Json<RevokeResponse>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let store = state.context.store.as_ref();
    let was_present = store
        .revoke_credential(&access_key_id)
        .map_err(|error| AdminError::internal(format!("credential store: {error}")))?;
    if !was_present {
        return Err(AdminError::not_found("no such credential"));
    }
    audit_admin(
        store,
        &state.accounting,
        Address::default(),
        format!("revoke_credential access_key_id={access_key_id}"),
    )?;
    Ok(Json(RevokeResponse {
        access_key_id,
        is_revoked: true,
    }))
}

/// `PUT /credentials/{access_key_id}/grade` — assign or clear the metering
/// grade a credential reads under. Applies on the next read; no restart.
pub async fn set_credential_grade<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
    Path(access_key_id): Path<String>,
    Json(request): Json<SetGradeRequest>,
) -> Result<Json<CredentialSummary>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    if let Some(grade) = request.grade.as_deref() {
        require_known_grade(&state, grade)?;
    }
    let store = state.context.store.as_ref();
    let mut credential = store
        .get_credential(&access_key_id)
        .map_err(|error| AdminError::internal(format!("credential store: {error}")))?
        .ok_or_else(|| AdminError::not_found("no such credential"))?;
    credential.grade = request.grade;
    store
        .put_credential(&access_key_id, &credential)
        .map_err(|error| AdminError::internal(format!("credential store: {error}")))?;
    audit_admin(
        store,
        &state.accounting,
        credential.principal,
        format!(
            "set_credential_grade access_key_id={access_key_id} grade={}",
            credential.grade.as_deref().unwrap_or("default")
        ),
    )?;
    Ok(Json(summarize_credential(&access_key_id, &credential)))
}

/// `GET /credentials` — list credentials (never the secret HMAC)
pub async fn list_credentials<Db, Cluster, Blockchain>(
    State(state): State<AdminState<Db, Cluster, Blockchain>>,
) -> Result<Json<Vec<CredentialSummary>>, AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let credentials = state
        .context
        .store
        .list_credentials()
        .map_err(|error| AdminError::internal(format!("credential store: {error}")))?;
    let mut summaries: Vec<CredentialSummary> = Vec::new();
    for (id, credential) in &credentials {
        summaries.push(summarize_credential(id, credential));
    }
    Ok(Json(summaries))
}

#[derive(Default, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
enum ScopeSpec {
    /// Any bucket whose on-chain authority is this credential's principal
    #[default]
    AnyOwned,
    /// An explicit allow-list of bucket tape addresses (base58)
    Buckets { buckets: Vec<String> },
}

#[derive(Deserialize)]
struct CapsSpec {
    #[serde(default)]
    can_put: bool,
    #[serde(default)]
    can_delete: bool,
    #[serde(default)]
    can_multipart: bool,
    #[serde(default)]
    can_read: bool,
}

#[derive(Serialize)]
struct CapsView {
    can_put: bool,
    can_delete: bool,
    can_multipart: bool,
    can_read: bool,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
enum ScopeView {
    AnyOwned,
    Buckets { buckets: Vec<String> },
}

impl ScopeSpec {
    fn try_into_scope(self) -> Result<CredentialScope, AdminError> {
        match self {
            ScopeSpec::AnyOwned => Ok(CredentialScope::AnyOwned),
            ScopeSpec::Buckets { buckets } => {
                let mut parsed: Vec<Address> = Vec::new();
                for bucket in &buckets {
                    parsed.push(parse_address(bucket, "scope bucket")?);
                }
                Ok(CredentialScope::Buckets(parsed))
            }
        }
    }
}

/// Reject a grade name that is not defined under `gateway.metering.grades`
fn require_known_grade<Db, Cluster, Blockchain>(
    state: &AdminState<Db, Cluster, Blockchain>,
    grade: &str,
) -> Result<(), AdminError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    if state
        .context
        .config
        .gateway
        .metering
        .grades
        .contains_key(grade)
    {
        Ok(())
    } else {
        Err(AdminError::bad_request(format!(
            "unknown metering grade `{grade}`"
        )))
    }
}

/// Build a CredentialSummary from a stored credential, omitting the secret
/// HMAC
fn summarize_credential(access_key_id: &str, credential: &Credential) -> CredentialSummary {
    let scope = match &credential.scope {
        CredentialScope::AnyOwned => ScopeView::AnyOwned,
        CredentialScope::Buckets(buckets) => {
            let mut names: Vec<String> = Vec::new();
            for bucket in buckets {
                names.push(bucket.to_string());
            }
            ScopeView::Buckets { buckets: names }
        }
    };
    CredentialSummary {
        access_key_id: access_key_id.to_string(),
        principal: credential.principal.to_string(),
        status: match credential.status {
            CredentialStatus::Active => "active",
            CredentialStatus::Revoked => "revoked",
        }
        .to_string(),
        caps: CapsView {
            can_put: credential.caps.can_put,
            can_delete: credential.caps.can_delete,
            can_multipart: credential.caps.can_multipart,
            can_read: credential.caps.can_read,
        },
        scope,
        not_after: credential.not_after,
        grade: credential.grade.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // an unset scope defaults to AnyOwned
    #[test]
    fn scope_default() {
        assert!(matches!(
            ScopeSpec::default().try_into_scope().expect("test setup"),
            CredentialScope::AnyOwned
        ));
    }

    // an explicit bucket scope parses and rejects bad addresses
    #[test]
    fn scope_buckets() {
        let spec = ScopeSpec::Buckets {
            buckets: vec!["11111111111111111111111111111111".to_string()],
        };
        match spec.try_into_scope().expect("test setup") {
            CredentialScope::Buckets(buckets) => assert_eq!(buckets.len(), 1),
            CredentialScope::AnyOwned => panic!("expected explicit buckets"),
        }

        let bad = ScopeSpec::Buckets {
            buckets: vec!["not-an-address!".to_string()],
        };
        assert!(bad.try_into_scope().is_err());
    }
}
