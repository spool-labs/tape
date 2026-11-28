//! Handles ListBuckets, HeadBucket, CreateBucket and DeleteBucket.

use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use tape_api::program::tapedrive::tape_pda;
use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store::ops::{CredentialOps, TapeOps};
use tape_store::types::CredentialScope;
use tape_store_api::Store;

use crate::http::state::AppState;
use super::authz::Auth;
use super::clock::now_unix;
use super::error::S3Error;
use super::resolve::{bucket_name, parse_bucket};
use super::response::xml_ok_response;
use super::xml::{BucketEntry, Owner, list_all_my_buckets_body};

/// `GET /` -> ListBuckets
///
/// Authenticated and scoped to the caller: a `CredentialScope::Buckets(...)`
/// credential lists exactly its allow-listed bucket addresses.
pub async fn list_buckets<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Extension(auth): Extension<Auth>,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let access_key_id = match auth {
        Auth::Verified(principal) => principal.access_key_id,
        Auth::Anonymous => {
            return Err(S3Error::AccessDenied(
                "ListBuckets requires authentication".to_string(),
            ));
        }
    };

    // The caller's credential (its owner authority + scope) drives the listing.
    let resolved = match state.context.store.get_credential(&access_key_id) {
        Ok(Some(credential)) if credential.is_usable(now_unix()) => {
            Some((credential.principal, credential.scope))
        }
        Ok(Some(_)) => {
            return Err(S3Error::AccessDenied("credential is not usable".to_string()));
        }
        Ok(None) => None,
        Err(error) => {
            tracing::warn!(%error, "s3 ListBuckets: credential store unavailable");
            return Err(S3Error::Internal("credential store unavailable".to_string()));
        }
    };

    let owner = Owner {
        id: access_key_id.clone(),
        display_name: access_key_id,
    };

    let buckets: Vec<BucketEntry> = match resolved {
        Some((_, CredentialScope::Buckets(addresses))) => addresses
            .into_iter()
            .map(|address| BucketEntry {
                name: bucket_name(address),
                creation_date: 0,
            })
            .collect(),
        Some((principal, CredentialScope::AnyOwned)) => {
            let (tape, _) = tape_pda(principal);
            // A tape's row outlives its expiry, and an expired tape is no bucket.
            let current_epoch = state.context.state().epoch();
            let reserved = state
                .context
                .store
                .get_tape(tape)
                .map_err(|error| {
                    tracing::warn!(%error, "s3 ListBuckets: tape store unavailable");
                    S3Error::Internal("tape store unavailable".to_string())
                })?
                .is_some_and(|info| info.end_epoch > current_epoch);
            if reserved {
                vec![BucketEntry {
                    name: bucket_name(tape),
                    creation_date: 0,
                }]
            } else {
                Vec::new()
            }
        }
        None => Vec::new(),
    };

    Ok(xml_ok_response(list_all_my_buckets_body(&owner, &buckets)))
}

/// `HEAD /{bucket}` -> HeadBucket
pub async fn head_bucket<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(bucket): Path<String>,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    // HeadBucket has no body, so any resolution failure is reported as 404.
    let tape = parse_bucket(&bucket)?;
    match bucket_exists(&state, tape).await {
        true => Ok(StatusCode::OK.into_response()),
        false => Err(S3Error::NoSuchBucket),
    }
}

/// `PUT /{bucket}` -> CreateBucket; a reserved tape answers BucketAlreadyOwnedByYou, which clients take as success
pub async fn create_bucket<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(bucket): Path<String>,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let tape = parse_bucket(&bucket)
        .map_err(|_| S3Error::InvalidBucketName(format!("{bucket} is not a tape address")))?;
    if bucket_exists(&state, tape).await {
        return Err(S3Error::BucketAlreadyOwnedByYou);
    }
    Err(S3Error::InvalidBucketName(format!(
        "no tape at {bucket}; a bucket is a tape, reserved on chain"
    )))
}

/// `DELETE /{bucket}` -> DeleteBucket. The program lets only a tape's owner
/// close it, and the gateway writes with a delegate key.
pub async fn delete_bucket(Path(bucket): Path<String>) -> Result<Response, S3Error> {
    parse_bucket(&bucket)?;
    Err(S3Error::NotImplemented(
        "DeleteBucket: a bucket is a tape, and only its owner can close it, with `tape close`"
            .to_string(),
    ))
}

/// A bucket is a tape; it exists iff its tape account resolves on-chain.
async fn bucket_exists<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: Address,
) -> bool
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    state.context.rpc.get_tape_by_address(&tape).await.is_ok()
}
