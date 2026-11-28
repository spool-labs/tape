//! Handles DeleteObject and DeleteObjects.

use axum::body::Bytes;
use axum::response::Response;

use tape_core::track::types::TrackFlags;
use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store_api::Store;

use crate::http::state::AppState;
use super::authz::{Auth, WriteOp, authorize_write};
use super::conditional::Preconditions;
use super::error::S3Error;
use super::resolve::parse_bucket;
use super::response::xml_ok_response;
use super::stored_names::{StoredNames, delete_held};
use super::upload::landing::check_conditional_write;
use super::write_error::write_not_implemented;
use super::xml::{DeleteErrorEntry, delete_result_body, parse_delete_objects};

/// S3 caps a DeleteObjects request at 1000 keys
const MAX_DELETE_OBJECTS: usize = 1000;

/// `POST /{bucket}?delete` -> DeleteObjects; a failing key becomes an Error entry, not a failed batch
pub async fn delete_objects<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    bucket: &str,
    body: &Bytes,
) -> Result<Response, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    if state.write_ctx.is_none() {
        return Err(write_not_implemented(false, "DeleteObjects"));
    }
    // From here on failures are reported per key.
    let tape = parse_bucket(bucket)?;
    let body_text = std::str::from_utf8(body).map_err(|_| {
        S3Error::InvalidRequest("DeleteObjects body is not valid UTF-8".to_string())
    })?;
    let (keys, quiet) = parse_delete_objects(body_text).map_err(S3Error::InvalidRequest)?;
    if keys.len() > MAX_DELETE_OBJECTS {
        return Err(S3Error::InvalidRequest(format!(
            "DeleteObjects lists {} objects; the limit is {MAX_DELETE_OBJECTS}",
            keys.len()
        )));
    }

    // One delete at a time, since each rewrites the tape's track tree.
    let mut deleted = Vec::new();
    let mut errors = Vec::new();
    for key in keys {
        match delete_object_impl(state, auth, tape, &key, &Preconditions::default()).await {
            Ok(()) => {
                if !quiet {
                    deleted.push(key);
                }
            }
            Err(error) => errors.push(DeleteErrorEntry {
                code: error.code(),
                message: error.message(),
                key,
            }),
        }
    }

    Ok(xml_ok_response(delete_result_body(&deleted, &errors)))
}

pub async fn delete_object_impl<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    auth: &Auth,
    tape: Address,
    key: &str,
    preconditions: &Preconditions,
) -> Result<(), S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    // Writes require a configured delegate keypair; without one the gateway
    // holds no key any tape can authorize.
    if state.write_ctx.is_none() {
        return Err(write_not_implemented(false, "DeleteObject"));
    }

    // On a tape whose encryption key this gateway holds, the key can hold a
    // public object or a private one, and the delete takes whichever is there.
    let read_key = state.encryption_keys.read_key(tape);
    let names = StoredNames::try_new(read_key, key, TrackFlags::NONE)?;

    // Authorization chokepoint runs before the existence check so an
    // unauthorized caller cannot probe which keys exist via the response code.
    let permit = authorize_write(state, auth, tape, key, WriteOp::Delete, 0).await?;
    let store = state.context.store.as_ref();
    let staging = state.staging.as_ref();
    let pending = state.context.pending.as_ref();

    // The bucket lock holds from the condition to the enqueue it decides.
    let _guard = staging.lock_tape(tape).await;
    if let Err(error) =
        check_conditional_write(store, staging, pending, preconditions, tape, &names)
    {
        permit.refund(state);
        return Err(error);
    }

    match delete_held(store, staging, pending, tape, &names).await {
        Ok(true) => {
            permit.commit(state, 0);
            Ok(())
        }
        // DeleteObject is idempotent: nothing queued and nothing indexed is already deleted.
        Ok(false) => {
            permit.refund(state);
            Ok(())
        }
        Err(error) => {
            permit.refund(state);
            Err(error)
        }
    }
}
