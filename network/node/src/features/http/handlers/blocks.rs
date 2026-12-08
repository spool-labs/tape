//! Block certification peer endpoints: receipt push and block receipt bundle fetch.
//!
//! Both routes require an authenticated `ActivePeer` mTLS connection.

use std::str::FromStr;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use tape_crypto::Hash;
use tape_protocol::api::{BlockResponse, SubmitReceiptsRequest, BINARY_CONTENT};
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store_api::Store;

use crate::features::http::auth::ActivePeer;
use crate::features::http::error::RouteError;
use crate::features::http::state::AppState;

/// Accept a batch of signed track receipts from an active group peer (`POST /v1/blocks/receipts`).
pub async fn submit_receipts<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    active_peer: ActivePeer,
    body: Bytes,
) -> Result<StatusCode, RouteError> {
    let request: SubmitReceiptsRequest = wincode::deserialize(&body)
        .map_err(|error| RouteError::BadRequest(format!("block receipts request: {error}")))?;

    if !state
        .context
        .blocks
        .submit_incoming(active_peer.node, request.receipts)
    {
        return Ok(StatusCode::SERVICE_UNAVAILABLE);
    }

    Ok(StatusCode::ACCEPTED)
}

/// Serve the cached receipt bundle backing a proposed block (`GET /v1/blocks/{block_id}`).
pub async fn get_block<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    _active_peer: ActivePeer,
    Path(block_id_str): Path<String>,
) -> Result<impl IntoResponse, RouteError> {
    let block_id = Hash::from_str(&block_id_str)
        .map_err(|error| RouteError::BadRequest(format!("invalid block_id: {error}")))?;

    let receipts = state
        .context
        .blocks
        .get_block_receipts(&block_id)
        .ok_or(RouteError::NotFound)?;

    let body = wincode::serialize(&BlockResponse { block_id, receipts })
        .map_err(|error| RouteError::Internal(format!("block response: {error}")))?;

    Ok((StatusCode::OK, [(header::CONTENT_TYPE, BINARY_CONTENT)], body))
}
