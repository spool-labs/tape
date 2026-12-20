//! Production Solana RPC client with retry and failover capabilities.

use crate::config::RpcConfig;
use crate::selector::{EndpointCursor, EndpointSelector};
use crate::status::{StatusBatch, Waited};
use async_trait::async_trait;
use solana_account::Account;
use solana_account_decoder::{UiAccount, UiAccountEncoding};
use solana_client::client_error::{ClientError, ClientErrorKind};
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_client::rpc_config::{RpcAccountInfoConfig, RpcBlockConfig, RpcSendTransactionConfig, RpcSimulateTransactionConfig, RpcTransactionConfig};
use solana_client::rpc_request::{RpcError as SolanaRpcError, RpcRequest, RpcResponseErrorData};
use solana_client::rpc_response::{Response, RpcSimulateTransactionResult};
use solana_commitment_config::{CommitmentConfig, CommitmentLevel};
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_signature::Signature;
use solana_transaction::versioned::VersionedTransaction;
use solana_transaction::TransactionError;
use solana_transaction_status::option_serializer::OptionSerializer;
use solana_transaction_status::{
    EncodedConfirmedTransactionWithStatusMeta, TransactionDetails,
    UiTransactionEncoding,
};
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;
use tape_rpc::{
    BlockWindow, LatestBlockhash, Rpc, RpcError, SentTransaction, SimulationResult,
    WireTransaction,
};
use tape_core::types::BlockHeight;
use tape_crypto::address::Address;
use tape_replay::wire::Block;
use tape_crypto::tx::Txid;

/// A confirmation wait gives up after this long, in case the chain stops finalizing
const CONFIRMATION_DEADLINE: Duration = Duration::from_secs(180);

/// Production Solana RPC client with retry and failover capabilities.
///
/// Wraps the Solana RpcClient with automatic retry logic and endpoint failover.
/// All operations automatically retry on transient errors and failover to backup
/// endpoints when necessary.
///
/// # Example
///
/// ```ignore
/// use tape_rpc_solana::{SolanaRpc, RpcConfig};
/// use tape_rpc::Rpc;
///
/// let config = RpcConfig {
///     endpoints: vec!["https://api.mainnet-beta.solana.com".to_string()],
///     ..Default::default()
/// };
/// let rpc = SolanaRpc::new(config)?;
///
/// let slot = rpc.get_slot().await?;
/// ```
pub struct SolanaRpc {
    /// Endpoint, retry, and strategy settings this client was built with
    config: RpcConfig,
    /// Decides which endpoint each operation runs on
    selector: Mutex<EndpointSelector>,
    /// One client per configured endpoint, so switching endpoints never
    /// rebuilds a client or drops its connection pool
    clients: Vec<Arc<RpcClient>>,
    /// Used by getBlock, which owns its request so the body is deserialised
    /// once. Shared across endpoints, since reqwest pools per host.
    http: reqwest::Client,
    /// Whether the endpoints are a tapesvm daemon, probed on first ask. A
    /// backend does not change kind under a client, so one probe settles it.
    is_tapesvm: tokio::sync::OnceCell<bool>,
    /// Every transaction waiting on confirmation shares one status call per tick
    statuses: Arc<StatusBatch>,
    /// Prometheus counters, absent when no registry is installed
    #[cfg(feature = "metrics")]
    metrics: Option<Arc<crate::metrics::RpcMetrics>>,
}

impl SolanaRpc {
    /// Creates a new SolanaRpc with the given configuration.
    ///
    /// # Errors
    /// Returns an error if the configuration is invalid (e.g., no endpoints).
    pub fn new(config: RpcConfig) -> Result<Self, RpcError> {
        if config.endpoints.is_empty() {
            return Err(RpcError::Internal("No endpoints configured".to_string()));
        }

        let commitment = CommitmentConfig {
            commitment: config.commitment,
        };

        let clients = config
            .endpoints
            .iter()
            .map(|endpoint| Arc::new(RpcClient::new_with_commitment(endpoint.clone(), commitment)))
            .collect();

        let selector = EndpointSelector::new(
            config.endpoints.len(),
            config.strategy,
            config.retry.max_endpoint_attempts,
            config.retry.endpoint_cooldown,
        );

        #[cfg(feature = "metrics")]
        let metrics = {
            if let Some(registry) = tape_metrics::MetricsRegistry::get() {
                let metrics = Arc::new(crate::metrics::RpcMetrics::new(
                    registry.prometheus_registry(),
                ));
                metrics.set_endpoints_configured(config.endpoints.len());
                metrics.set_current_endpoint(0);
                Some(metrics)
            } else {
                None
            }
        };

        Ok(Self {
            config,
            selector: Mutex::new(selector),
            clients,
            // Compression is already on through solana-rpc-client's reqwest
            // features, and Accepts::default() enables whatever is compiled in.
            // Declared here anyway so this path does not depend on another
            // crate's feature list to keep decompressing getBlock.
            http: reqwest::Client::new(),
            is_tapesvm: tokio::sync::OnceCell::new(),
            statuses: Arc::new(StatusBatch::new()),
            #[cfg(feature = "metrics")]
            metrics,
        })
    }

    /// Whether the endpoints behind this client are a tapesvm daemon
    ///
    /// A tapesvm daemon serves `getMembership`; an agave validator answers it
    /// method not found. Anything that fails to answer at all is read as
    /// agave, which costs nothing but the one round trip.
    async fn tapesvm_probe(&self) -> bool {
        self.with_retry_at("getMembership", |index| {
            tapesvm_probe_membership(&self.http, &self.config.endpoints[index])
        })
        .await
        .unwrap_or(false)
    }

    /// Send a run of transactions to a tapesvm daemon as one JSON-RPC batch
    ///
    /// The daemon runs each call before it answers the next, so the run lands
    /// in the order it was built.
    async fn tapesvm_send_transactions(
        &self,
        transactions: &[VersionedTransaction],
    ) -> Result<Vec<Result<Txid, RpcError>>, RpcError> {
        if transactions.is_empty() {
            return Ok(Vec::new());
        }

        let body = send_batch_request(transactions)?;
        let count = transactions.len();

        let (mut sent, endpoint) = self
            .with_retry_where("sendTransaction:batch", Some(self.config.timeout), |index| {
                send_batch(
                    &self.http,
                    &self.config.endpoints[index],
                    &body,
                    count,
                )
            })
            .await?;

        let txids: Vec<Option<Txid>> = transactions
            .iter()
            .map(|tx| tx.signatures.first().copied().map(Txid::from))
            .collect();
        self.settle_replayed(endpoint, &mut sent, &txids).await;

        Ok(sent)
    }

    /// Send a run of wire transactions to a tapesvm daemon as one JSON-RPC batch
    ///
    /// The daemon runs each call before it answers the next, so the run lands
    /// in the order it was built.
    async fn tapesvm_send_wire_transactions(
        &self,
        transactions: &[WireTransaction],
    ) -> Result<Vec<Result<Txid, RpcError>>, RpcError> {
        if transactions.is_empty() {
            return Ok(Vec::new());
        }

        let body = send_wire_batch_request(transactions)?;
        let count = transactions.len();

        let (mut sent, endpoint) = self
            .with_retry_where("sendTransaction:batch", Some(self.config.timeout), |index| {
                send_batch(
                    &self.http,
                    &self.config.endpoints[index],
                    &body,
                    count,
                )
            })
            .await?;

        let txids: Vec<Option<Txid>> = transactions.iter().map(|tx| tx.txid().ok()).collect();
        self.settle_replayed(endpoint, &mut sent, &txids).await;

        Ok(sent)
    }

    /// Read the chain's own verdict for every entry it answered as replayed
    ///
    /// A retried post replays transactions the chain already ran, and the
    /// refusal says only that it ran them. The signature status says how each
    /// one ended, so a refused transaction whose reply was lost stays refused.
    /// An entry the chain holds no status for is left refused for the caller
    /// to send again.
    ///
    /// The status read stays on the endpoint the batch went to. Any other
    /// endpoint holds its own history, and an entry it has never seen would
    /// come back refused after it had already landed.
    async fn settle_replayed(
        &self,
        endpoint: usize,
        sent: &mut [Result<Txid, RpcError>],
        txids: &[Option<Txid>],
    ) {
        let mut replayed = Vec::new();
        for (index, verdict) in sent.iter().enumerate() {
            let Err(err) = verdict else { continue };
            if !is_already_processed(err) {
                continue;
            }
            let Some(txid) = txids.get(index).copied().flatten() else {
                continue;
            };
            replayed.push((index, txid));
        }

        if replayed.is_empty() {
            return;
        }

        // Agave accepts base58 index_key (`[hash || 0xff * 32]`) in getSignatureStatuses.
        let signatures: Vec<Signature> = replayed
            .iter()
            .map(|(_, txid)| Signature::from(txid.to_bytes()))
            .collect();
        let Ok(statuses) = self.signature_statuses_at(endpoint, &signatures).await else {
            return;
        };

        for ((index, txid), status) in replayed.into_iter().zip(statuses) {
            // The chain has no status for it, so nothing here says it landed.
            let Some(status) = status else { continue };
            sent[index] = match status {
                Ok(()) => Ok(txid),
                Err(error) => Err(RpcError::Transaction {
                    message: error.to_string(),
                    err: Some(error),
                    program: None,
                    simulated: false,
                }),
            };
        }
    }

    /// The status one endpoint holds for each signature, in the order asked
    ///
    /// Retries stay on that endpoint, since a failover would answer from
    /// another node's history.
    async fn signature_statuses_at(
        &self,
        endpoint: usize,
        signatures: &[Signature],
    ) -> Result<Vec<Option<Result<(), TransactionError>>>, RpcError> {
        let client = self.clients[endpoint].clone();
        let mut backoff = tape_retry::Backoff::new(self.config.retry.to_retry_config());

        loop {
            let attempt = tokio::time::timeout(
                self.config.timeout,
                client.get_signature_statuses(signatures),
            )
            .await;

            let error = match attempt {
                Ok(Ok(response)) => {
                    return Ok(response
                        .value
                        .into_iter()
                        .map(|status| status.map(|status| status.status))
                        .collect())
                }
                Ok(Err(error)) => Self::convert_error(error),
                Err(_elapsed) => RpcError::Timeout(self.config.timeout),
            };

            if !error.is_retriable() {
                return Err(error);
            }

            match backoff.next_delay() {
                Some(delay) => tokio::time::sleep(delay).await,
                None => return Err(error),
            }
        }
    }

    /// Wait until a sent transaction reaches `commitment` or expires, returning how it executed
    async fn confirm(
        &self,
        signature: Signature,
        last_valid: BlockHeight,
        commitment: CommitmentLevel,
    ) -> Result<Result<(), TransactionError>, RpcError> {
        // Probes before the steady cadence, aligned so the grid still lands on
        // 200 ms. A chain that confirms in single-digit milliseconds is caught by
        // the second probe instead of waiting out a full interval; a slot-paced
        // chain is caught at 200 and 400 exactly as before, so the slow case pays
        // four extra status calls and no extra latency.
        let (ramp, steady) = confirm_cadence();
        let commitment = CommitmentConfig { commitment };

        let waiting = self.with_retry_where("waitForSignature", None, |index| {
            let client = &self.clients[index];
            async move {
                let waited = self
                    .statuses
                    .wait(client, signature, last_valid, commitment, ramp, steady)
                    .await
                    .map_err(Self::convert_error)?;

                match waited {
                    Waited::Landed(executed) => Ok(executed),
                    Waited::Expired => Err(RpcError::TransactionExpired(signature.into())),
                }
            }
        });

        match tokio::time::timeout(CONFIRMATION_DEADLINE, waiting).await {
            Ok(waited) => waited.map(|(executed, _endpoint)| executed),
            Err(_elapsed) => Err(RpcError::Timeout(CONFIRMATION_DEADLINE)),
        }
    }

    /// Get a reference to the configuration.
    pub fn config(&self) -> &RpcConfig {
        &self.config
    }

    /// Pick the endpoint a fresh operation starts on
    fn start_operation(&self) -> EndpointCursor {
        let (cursor, _is_restored) = self
            .selector
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .start_operation();

        // Endpoint urls carry an api key in the query string, and the metrics
        // endpoint is served publicly.
        #[cfg(feature = "metrics")]
        if _is_restored {
            tracing::info!(
                endpoint = %redact_url_query(&self.config.endpoints[cursor.index()]),
                "Restoring RPC endpoint"
            );
            if let Some(metrics) = &self.metrics {
                metrics.set_current_endpoint(cursor.index());
            }
        }

        cursor
    }

    /// Rotate a failing operation to the next endpoint.
    ///
    /// Returns `true` when the cursor rotated to an untried endpoint, or
    /// `false` when the rotation budget or endpoint list is exhausted.
    fn fail_over(&self, cursor: &mut EndpointCursor) -> bool {
        #[cfg(feature = "metrics")]
        let old_index = cursor.index();

        let is_rotated = self
            .selector
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .fail_over(cursor);
        if !is_rotated {
            return false;
        }

        // Endpoint urls carry an api key in the query string, and the metrics
        // endpoint is served publicly.
        #[cfg(feature = "metrics")]
        {
            tracing::info!(
                endpoint = %redact_url_query(&self.config.endpoints[cursor.index()]),
                "Switching RPC endpoint"
            );
            if let Some(metrics) = &self.metrics {
                metrics.record_failover(
                    &redact_url_query(&self.config.endpoints[old_index]),
                    "endpoint_error",
                );
                metrics.set_current_endpoint(cursor.index());
            }
        }

        true
    }

    /// Drive one RPC operation: pick an endpoint, run the call with a
    /// timeout, and retry with backoff and failover until it succeeds or the
    /// retry budget runs out
    async fn with_retry<Value, Call, CallFuture>(
        &self,
        method: &str,
        call: Call,
    ) -> Result<Value, RpcError>
    where
        Call: Fn(Arc<RpcClient>) -> CallFuture,
        CallFuture: Future<Output = Result<Value, RpcError>>,
    {
        self.with_retry_at(method, |index| call(self.clients[index].clone()))
            .await
    }

    /// Same failover, backoff and metrics, handing the callback the endpoint
    /// index so a caller can reach the url rather than the typed client.
    async fn with_retry_at<Value, Call, CallFuture>(
        &self,
        method: &str,
        call: Call,
    ) -> Result<Value, RpcError>
    where
        Call: Fn(usize) -> CallFuture,
        CallFuture: Future<Output = Result<Value, RpcError>>,
    {
        let (value, _endpoint) = self
            .with_retry_where(method, Some(self.config.timeout), call)
            .await?;
        Ok(value)
    }

    /// Same again, also reporting which endpoint answered, for a caller whose
    /// follow-up read only makes sense against that one.
    async fn with_retry_where<Value, Call, CallFuture>(
        &self,
        method: &str,
        attempt_timeout: Option<Duration>,
        call: Call,
    ) -> Result<(Value, usize), RpcError>
    where
        Call: Fn(usize) -> CallFuture,
        CallFuture: Future<Output = Result<Value, RpcError>>,
    {
        #[cfg(feature = "metrics")]
        let timer = tape_metrics::OperationTimer::new();

        let mut backoff = tape_retry::Backoff::new(self.config.retry.to_retry_config());
        let mut cursor = self.start_operation();

        loop {
            let attempt = call(cursor.index());
            let outcome = match attempt_timeout {
                Some(limit) => tokio::time::timeout(limit, attempt).await,
                None => Ok(attempt.await),
            };
            match outcome {
                Ok(Ok(value)) => {
                    #[cfg(feature = "metrics")]
                    if let Some(metrics) = &self.metrics {
                        metrics.record_request(method, "success", timer.elapsed_secs());
                    }

                    return Ok((value, cursor.index()));
                }
                Ok(Err(error)) => {
                    self.handle_error(method, error, &mut backoff, &mut cursor)
                        .await?;
                }
                Err(_elapsed) => {
                    self.handle_timeout(method, &mut backoff, &mut cursor)
                        .await?;
                }
            }
        }
    }

    /// Handle error and determine if retry should continue.
    ///
    /// Failover is best-effort: if all endpoints have been tried, we still
    /// retry on the current endpoint using backoff. Backoff is the sole
    /// authority on when to stop retrying.
    async fn handle_error(
        &self,
        _method: &str,
        err: RpcError,
        backoff: &mut tape_retry::Backoff,
        cursor: &mut EndpointCursor,
    ) -> Result<(), RpcError> {
        #[cfg(feature = "metrics")]
        tracing::warn!(
            category = err.category(),
            retriable = err.is_retriable(),
            error = %err,
            "RPC operation failed"
        );

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            metrics.record_error(_method, err.category());
        }

        // Non-retriable errors normally return immediately, unless the error
        // indicates an endpoint-specific problem (e.g. MissingTxMetadata) and
        // an untried failover endpoint is available.
        if !err.is_retriable() {
            if err.should_failover() && self.fail_over(cursor) {
                #[cfg(feature = "metrics")]
                if let Some(metrics) = &self.metrics {
                    metrics.record_retry(_method, err.category());
                }
                return Ok(());
            }
            return Err(err);
        }

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            metrics.record_retry(_method, err.category());
        }

        // Try failover if appropriate (best-effort, if exhausted, we still
        // retry on the current endpoint via backoff below)
        if err.should_failover() {
            self.fail_over(cursor);
        }

        // Backoff controls when to stop retrying
        if let Some(delay) = backoff.next_delay() {
            #[cfg(feature = "metrics")]
            tracing::debug!(
                attempt = backoff.attempt(),
                delay_ms = delay.as_millis(),
                "Retrying after error"
            );

            tokio::time::sleep(delay).await;
            Ok(())
        } else {
            // Max retries exceeded
            Err(err)
        }
    }

    /// Handle timeout and determine if retry should continue.
    ///
    /// Failover is best-effort: if all endpoints have been tried, we still
    /// retry on the current endpoint using backoff.
    async fn handle_timeout(
        &self,
        _method: &str,
        backoff: &mut tape_retry::Backoff,
        cursor: &mut EndpointCursor,
    ) -> Result<(), RpcError> {
        let timeout_err = RpcError::Timeout(self.config.timeout);

        #[cfg(feature = "metrics")]
        tracing::warn!(
            timeout = ?self.config.timeout,
            "RPC operation timed out"
        );

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            metrics.record_error(_method, "timeout");
            metrics.record_retry(_method, "timeout");
        }

        // Try failover on timeout (best-effort)
        self.fail_over(cursor);

        // Backoff controls when to stop retrying
        if let Some(delay) = backoff.next_delay() {
            #[cfg(feature = "metrics")]
            tracing::debug!(
                attempt = backoff.attempt(),
                delay_ms = delay.as_millis(),
                "Retrying after timeout"
            );

            tokio::time::sleep(delay).await;
            Ok(())
        } else {
            Err(timeout_err)
        }
    }

    /// Convert a ClientError to RpcError.
    fn convert_error(err: ClientError) -> RpcError {
        let err_str = flatten_error(&err);

        // Check for specific error types
        if err_str.contains("blockhash not found") || err_str.contains("Blockhash not found") {
            return RpcError::BlockhashExpired;
        }

        let simulated = matches!(
            err.kind(),
            ClientErrorKind::RpcError(SolanaRpcError::RpcResponseError {
                data: RpcResponseErrorData::SendTransactionPreflightFailure(_),
                ..
            })
        );

        if let Some(tx_error) = err.get_transaction_error() {
            let display = tx_error.to_string();
            let message = if err_str.contains(&display) {
                err_str
            } else {
                format!("{display}; {err_str}")
            };
            return RpcError::Transaction {
                err: Some(tx_error),
                program: None,
                message,
                simulated,
            };
        }

        if err_str.contains("Transaction simulation failed") {
            return RpcError::Transaction {
                err: None,
                program: None,
                message: err_str,
                simulated: true,
            };
        }

        // Default to Request error with the error message
        RpcError::Request(err_str)
    }

    /// Convert a getTransaction ClientError, mapping lookup misses to
    /// TransactionNotFound.
    fn convert_transaction_error(err: ClientError, txid: Txid) -> RpcError {
        let err_str = err.to_string();
        if err_str.contains("not found") {
            return RpcError::TransactionNotFound(txid);
        }

        Self::convert_error(err)
    }
}

/// The `getBlock` request body.
///
/// `json` encoding and full transaction details are what make the response
/// shape fixed enough to deserialise without the untagged enums. Rewards are
/// declined outright rather than dropped after parsing.
fn block_request(slot: u64, commitment: CommitmentLevel) -> Result<serde_json::Value, RpcError> {
    let config = RpcBlockConfig {
        commitment: Some(CommitmentConfig { commitment }),
        ..BLOCK_CONFIG
    };
    let config = serde_json::to_value(config)
        .map_err(|error| RpcError::Internal(format!("getBlock config: {error}")))?;

    Ok(serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getBlock",
        "params": [slot, config],
    }))
}

/// The config both account reads send. A server that has not reached
/// `min_slot` refuses the read.
fn account_config(commitment: CommitmentLevel, min_slot: Option<u64>) -> RpcAccountInfoConfig {
    RpcAccountInfoConfig {
        encoding: Some(UiAccountEncoding::Base64Zstd),
        commitment: Some(CommitmentConfig { commitment }),
        data_slice: None,
        min_context_slot: min_slot,
    }
}

/// Serialises to exactly the params `block_request` sends; commitment is
/// filled in per call from the configured level.
const BLOCK_CONFIG: RpcBlockConfig = RpcBlockConfig {
    // Base64: the transaction arrives as bytes, not a tree of strings to walk.
    encoding: Some(UiTransactionEncoding::Base64),
    transaction_details: Some(TransactionDetails::Full),
    rewards: Some(false),
    commitment: None,
    max_supported_transaction_version: Some(2),
};

/// Serialises to exactly the config `get_transaction` sends; commitment is
/// filled in per call from the configured level.
const TRANSACTION_CONFIG: RpcTransactionConfig = RpcTransactionConfig {
    // Base64: the event comes out of the inner instructions, and the tapesvm daemon refuses json.
    encoding: Some(UiTransactionEncoding::Base64),
    commitment: None,
    max_supported_transaction_version: Some(2),
};

/// Post one JSON-RPC body and hand the response body to `decode`.
///
/// The typed client walks the whole body into a `serde_json::Value` and back
/// out through `from_value`, so every field is built whether or not anything
/// reads it. Balances alone are 40% of a mainnet block. Here the body reaches
/// the decoder as bytes and goes straight into the fields it consumes.
async fn post_json<Decoded>(
    http: &reqwest::Client,
    endpoint: &str,
    method: &str,
    body: &serde_json::Value,
    decode: impl FnOnce(&[u8]) -> Result<Decoded, RpcError>,
) -> Result<Decoded, RpcError> {
    let response = http
        .post(endpoint)
        .json(body)
        .send()
        .await
        // reqwest renders transport failures as "error sending request ...",
        // which is already what the retriable and failover checks look for.
        .map_err(|error| RpcError::Request(error.to_string()))?;

    let status = response.status();
    let payload = response
        .bytes()
        .await
        .map_err(|error| RpcError::Request(error.to_string()))?;

    if !status.is_success() {
        // Holds the status code, so 429 and 5xx stay retriable.
        return Err(RpcError::Request(format!(
            "{method} http {}: {}",
            status.as_u16(),
            String::from_utf8_lossy(&payload[..payload.len().min(256)])
        )));
    }

    decode(&payload)
}

/// Fetch one block, deserialising the response body a single time.
async fn fetch_block(
    http: &reqwest::Client,
    endpoint: &str,
    slot: u64,
    commitment: CommitmentLevel,
) -> Result<Block, RpcError> {
    let request = block_request(slot, commitment)?;

    post_json(http, endpoint, "getBlock", &request, decode_block_response).await
}

/// Turn a `getBlock` response body into a block or the matching error.
fn decode_block_response(body: &[u8]) -> Result<Block, RpcError> {
    let envelope: BlockEnvelope = serde_json::from_slice(body)
        .map_err(|error| RpcError::Deserialization(error.to_string()))?;

    if let Some(error) = envelope.error {
        return Err(match error.code {
            JSON_RPC_SERVER_ERROR_SLOT_SKIPPED => RpcError::SlotSkipped,
            // The chain has the block; this backend cannot serve it yet
            JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE => RpcError::BlockNotAvailable,
            // The rooted check declined to call it a skip, so this backend lost it
            JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_SLOT_SKIPPED => RpcError::BlockPruned,
            _ => RpcError::Request(error.message),
        });
    }

    // A null result is how a cluster reports a block it does not hold. The
    // typed path could only see this as a deserialisation failure.
    envelope.result.ok_or(RpcError::BlockNotAvailable)
}

#[derive(serde::Deserialize)]
struct BlockEnvelope {
    #[serde(default)]
    result: Option<Block>,
    #[serde(default)]
    error: Option<JsonRpcError>,
}

#[derive(serde::Deserialize)]
struct JsonRpcError {
    #[serde(default)]
    code: i64,
    #[serde(default)]
    message: String,
    /// What agave puts the failed transaction's own error in
    #[serde(default)]
    data: Option<serde_json::Value>,
}

/// Ask one endpoint for its membership and read which chain answered.
///
/// Transport and HTTP failures come back as errors so the caller fails over;
/// a JSON-RPC refusal is an answer, and it says this is an agave validator.
async fn tapesvm_probe_membership(http: &reqwest::Client, endpoint: &str) -> Result<bool, RpcError> {
    let request = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": TAPESVM_MEMBERSHIP_METHOD,
        "params": [],
    });

    post_json(http, endpoint, TAPESVM_MEMBERSHIP_METHOD, &request, |body| {
        Ok(tapesvm_serves_membership(body))
    })
    .await
}

/// True when a getMembership reply came from a daemon that serves it
fn tapesvm_serves_membership(body: &[u8]) -> bool {
    let reply: TapesvmMembershipReply = match serde_json::from_slice(body) {
        Ok(reply) => reply,
        Err(_) => return false,
    };

    reply.error.is_none() && reply.result.is_some()
}

/// What a getMembership post answers with, read only for which half is filled.
#[derive(serde::Deserialize)]
struct TapesvmMembershipReply {
    #[serde(default)]
    result: Option<serde_json::Value>,
    #[serde(default)]
    error: Option<JsonRpcError>,
}

/// Build the JSON-RPC body for a single wire `sendTransaction` call.
fn send_wire_request(
    transaction: &WireTransaction,
    skip_preflight: bool,
) -> Result<serde_json::Value, RpcError> {
    let encoded = transaction
        .to_base64()
        .map_err(|error| RpcError::Internal(format!("encode transaction: {error}")))?;

    Ok(serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "sendTransaction",
        "params": [
            encoded,
            {
                "encoding": "base64",
                "skipPreflight": skip_preflight,
            },
        ],
    }))
}

/// Turn a single `sendTransaction` response body into a txid or classified error.
fn decode_send_response(body: &[u8]) -> Result<Txid, RpcError> {
    let envelope: SingleSendEnvelope = serde_json::from_slice(body)
        .map_err(|error| RpcError::Deserialization(error.to_string()))?;

    decode_send_entry(envelope.result, envelope.error)
}

/// Build the JSON-RPC body for a wire `simulateTransaction` call.
fn simulate_wire_request(
    transaction: &WireTransaction,
    commitment: CommitmentLevel,
) -> Result<serde_json::Value, RpcError> {
    let encoded = transaction
        .to_base64()
        .map_err(|error| RpcError::Internal(format!("encode transaction: {error}")))?;

    Ok(serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "simulateTransaction",
        "params": [
            encoded,
            {
                "encoding": "base64",
                "sigVerify": false,
                "replaceRecentBlockhash": true,
                "commitment": commitment,
            },
        ],
    }))
}

/// Turn a `simulateTransaction` response body into a simulation result or classified error.
fn decode_simulate_response(body: &[u8]) -> Result<SimulationResult, RpcError> {
    let envelope: SimulateEnvelope = serde_json::from_slice(body)
        .map_err(|error| RpcError::Deserialization(error.to_string()))?;

    if let Some(error) = envelope.error {
        return Err(decode_entry_error(error));
    }

    let response = envelope.result.ok_or_else(|| {
        RpcError::Deserialization(
            "simulateTransaction response has neither result nor error".into(),
        )
    })?;
    let value = response.value;

    Ok(SimulationResult {
        err: value.err.map(Into::into),
        units_consumed: value.units_consumed,
    })
}

/// Build the JSON-RPC batch body for a run of wire sends, one call per
/// transaction with its index as the id.
fn send_wire_batch_request(
    transactions: &[WireTransaction],
) -> Result<serde_json::Value, RpcError> {
    let mut calls = Vec::with_capacity(transactions.len());
    for (index, transaction) in transactions.iter().enumerate() {
        let encoded = transaction
            .to_base64()
            .map_err(|error| RpcError::Internal(format!("encode transaction: {error}")))?;
        calls.push(serde_json::json!({
            "jsonrpc": "2.0",
            "id": index,
            "method": "sendTransaction",
            "params": [
                encoded,
                {
                    "encoding": "base64",
                    "skipPreflight": true,
                },
            ],
        }));
    }

    Ok(serde_json::Value::Array(calls))
}

/// Build the JSON-RPC batch body for a run of sends, one call per
/// transaction with its index as the id.
fn send_batch_request(
    transactions: &[VersionedTransaction],
) -> Result<serde_json::Value, RpcError> {
    let mut calls = Vec::with_capacity(transactions.len());
    for (index, transaction) in transactions.iter().enumerate() {
        let encoded = wincode_tx::serialize(transaction)
            .map_err(|error| RpcError::Internal(format!("encode transaction: {error}")))?;
        calls.push(serde_json::json!({
            "jsonrpc": "2.0",
            "id": index,
            "method": "sendTransaction",
            "params": [
                base64::encode(encoded),
                {
                    "encoding": "base64",
                    "skipPreflight": true,
                },
            ],
        }));
    }

    Ok(serde_json::Value::Array(calls))
}

/// Post one batch of sends and read a verdict per transaction.
async fn send_batch(
    http: &reqwest::Client,
    endpoint: &str,
    body: &serde_json::Value,
    count: usize,
) -> Result<Vec<Result<Txid, RpcError>>, RpcError> {
    post_json(http, endpoint, "sendTransaction batch", body, |payload| {
        decode_send_batch_response(payload, count)
    })
    .await
}

/// Turn a batch reply into one verdict per call, placed by the id it answers.
///
/// JSON-RPC lets a server answer a batch in any order, so nothing is read off
/// an entry's position.
fn decode_send_batch_response(
    body: &[u8],
    count: usize,
) -> Result<Vec<Result<Txid, RpcError>>, RpcError> {
    let reply: SendBatchReply = serde_json::from_slice(body)
        .map_err(|error| RpcError::Deserialization(error.to_string()))?;

    // A server that refuses the batch outright answers with one error object.
    let envelopes = match reply {
        SendBatchReply::Batch(envelopes) => envelopes,
        SendBatchReply::Refusal(failure) => {
            let message = match failure.error {
                Some(error) => error.message,
                None => "sendTransaction batch answered a single result".to_string(),
            };
            return Err(RpcError::Request(message));
        }
    };

    let mut verdicts: Vec<Option<Result<Txid, RpcError>>> = (0..count).map(|_| None).collect();
    for envelope in envelopes {
        let id = envelope.id.ok_or_else(|| {
            RpcError::Deserialization("sendTransaction batch answered without an id".into())
        })?;
        let slot = verdicts.get_mut(id).ok_or_else(|| {
            RpcError::Deserialization(format!(
                "sendTransaction batch answered id {id} of {count} calls"
            ))
        })?;
        if slot.is_some() {
            return Err(RpcError::Deserialization(format!(
                "sendTransaction batch answered id {id} twice"
            )));
        }
        *slot = Some(decode_send_entry(envelope.result, envelope.error));
    }

    let mut out = Vec::with_capacity(count);
    for (index, verdict) in verdicts.into_iter().enumerate() {
        out.push(verdict.ok_or_else(|| {
            RpcError::Deserialization(format!("sendTransaction batch left id {index} unanswered"))
        })?);
    }

    Ok(out)
}

/// One entry's verdict, classified the way a single send's rejection is.
fn decode_send_entry(
    result: Option<String>,
    error: Option<JsonRpcError>,
) -> Result<Txid, RpcError> {
    if let Some(error) = error {
        return Err(decode_entry_error(error));
    }

    let raw = result.ok_or_else(|| {
        RpcError::Deserialization("sendTransaction response has neither result nor error".into())
    })?;
    Txid::parse_str(&raw)
        .ok_or_else(|| RpcError::Deserialization(format!("send txid: invalid txid {raw}")))
}

/// Read one entry's refusal as the program verdict it holds.
///
/// agave puts the failed transaction's own error under `data`, and a daemon
/// that executes the send outright puts it in the message. Either way the
/// entry comes back as a transaction error, so no caller reads the text.
fn decode_entry_error(error: JsonRpcError) -> RpcError {
    let data = error
        .data
        .and_then(|data| serde_json::from_value::<RpcSimulateTransactionResult>(data).ok())
        .map(RpcResponseErrorData::SendTransactionPreflightFailure)
        .unwrap_or(RpcResponseErrorData::Empty);

    let client_error = ClientError::from(ClientErrorKind::RpcError(
        SolanaRpcError::RpcResponseError {
            code: error.code,
            message: error.message,
            data,
        },
    ));

    let converted = SolanaRpc::convert_error(client_error);
    if let RpcError::Request(message) = &converted {
        if tape_rpc::looks_like_transaction_error(message) {
            return RpcError::Transaction {
                err: None,
                program: None,
                message: message.clone(),
                simulated: false,
            };
        }
    }

    converted
}

/// What a batch post answers with: one entry per call, or one refusal.
#[derive(serde::Deserialize)]
#[serde(untagged)]
enum SendBatchReply {
    Batch(Vec<SendEnvelope>),
    Refusal(SendEnvelope),
}

/// True when the chain is reporting a transaction it has already run.
///
/// A batch post that timed out or lost its answer is retried whole, so every
/// transaction of it that did run comes back this way. agave and the tapesvm
/// daemon word it differently, so both texts are matched.
fn is_already_processed(err: &RpcError) -> bool {
    let text = err.to_string();
    text.contains("already processed") || text.contains("already been processed")
}

#[derive(serde::Deserialize)]
struct SingleSendEnvelope {
    #[serde(default)]
    result: Option<String>,
    #[serde(default)]
    error: Option<JsonRpcError>,
}

#[derive(serde::Deserialize)]
struct SimulateEnvelope {
    #[serde(default)]
    result: Option<Response<RpcSimulateTransactionResult>>,
    #[serde(default)]
    error: Option<JsonRpcError>,
}

#[derive(serde::Deserialize)]
struct SendEnvelope {
    #[serde(default)]
    id: Option<usize>,
    #[serde(default)]
    result: Option<String>,
    #[serde(default)]
    error: Option<JsonRpcError>,
}

/// The method only a tapesvm daemon serves, which is what tells the two apart
const TAPESVM_MEMBERSHIP_METHOD: &str = "getMembership";

/// agave's getBlock error codes
const JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE: i64 = -32004;
const JSON_RPC_SERVER_ERROR_SLOT_SKIPPED: i64 = -32007;
const JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_SLOT_SKIPPED: i64 = -32009;

/// Send a transaction and poll its signature status at a short fixed cadence.
/// The library confirm loop polls every 500ms, which adds up to half a slot of
/// pure sleep per transaction on top of confirmation itself.
/// Confirmation probe schedule: the ramp, then the steady cadence it settles to.
///
/// Overridable for cadence sweeps against a chain whose slot time has changed:
/// `TAPE_CONFIRM_RAMP_MS=5,15,50,130` and `TAPE_CONFIRM_POLL_MS=200` reproduce
/// the defaults. Parsed once; a malformed value falls back to the default
/// rather than failing the send.
fn confirm_cadence() -> (&'static [u64], u64) {
    static CADENCE: OnceLock<(Vec<u64>, u64)> = OnceLock::new();
    const DEFAULT_RAMP: [u64; 4] = [5, 15, 50, 130];
    const DEFAULT_POLL: u64 = 200;

    let (ramp, steady) = CADENCE.get_or_init(|| {
        let ramp = std::env::var("TAPE_CONFIRM_RAMP_MS")
            .ok()
            .and_then(|raw| {
                raw.split(',')
                    .map(|part| part.trim().parse::<u64>().ok())
                    .collect::<Option<Vec<_>>>()
            })
            .filter(|parsed: &Vec<u64>| !parsed.is_empty())
            .unwrap_or_else(|| DEFAULT_RAMP.to_vec());
        let steady = std::env::var("TAPE_CONFIRM_POLL_MS")
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .filter(|ms| *ms > 0)
            .unwrap_or(DEFAULT_POLL);
        (ramp, steady)
    });
    (ramp.as_slice(), *steady)
}

// ============================================================================
// Rpc trait implementation
// ============================================================================

#[async_trait]
impl Rpc for SolanaRpc {
    fn commitment(&self) -> CommitmentLevel {
        self.config.commitment
    }

    async fn is_tapesvm(&self) -> bool {
        *self
            .is_tapesvm
            .get_or_init(|| self.tapesvm_probe())
            .await
    }

    async fn get_slot(&self) -> Result<u64, RpcError> {
        self.with_retry("getSlot", |client| async move {
            client
                .get_slot()
                .await
                .map_err(Self::convert_error)
        })
        .await
    }

    async fn get_finalized_slot(&self) -> Result<u64, RpcError> {
        let commitment = CommitmentConfig::finalized();

        self.with_retry("getSlot:finalized", move |client| async move {
            client
                .get_slot_with_commitment(commitment)
                .await
                .map_err(Self::convert_error)
        })
        .await
    }

    async fn get_confirmed_slot(&self) -> Result<u64, RpcError> {
        let commitment = CommitmentConfig::confirmed();

        self.with_retry("getSlot:confirmed", move |client| async move {
            client
                .get_slot_with_commitment(commitment)
                .await
                .map_err(Self::convert_error)
        })
        .await
    }

    async fn get_first_available_block(&self) -> Result<u64, RpcError> {
        self.with_retry("getFirstAvailableBlock", |client| async move {
            client
                .get_first_available_block()
                .await
                .map_err(Self::convert_error)
        })
        .await
    }

    async fn get_latest_blockhash(&self) -> Result<LatestBlockhash, RpcError> {
        self.with_retry("getLatestBlockhash", |client| async move {
            let (hash, last_valid) = client
                .get_latest_blockhash_with_commitment(client.commitment())
                .await
                .map_err(Self::convert_error)?;

            Ok(LatestBlockhash {
                hash,
                last_valid: BlockHeight(last_valid),
            })
        })
        .await
    }

    async fn get_genesis_hash(&self) -> Result<Hash, RpcError> {
        self.with_retry("getGenesisHash", |client| async move {
            client
                .get_genesis_hash()
                .await
                .map_err(Self::convert_error)
        })
        .await
    }

    async fn get_block(&self, slot: u64) -> Result<Block, RpcError> {
        self.with_retry_at("getBlock", |index| {
            fetch_block(
                &self.http,
                &self.config.endpoints[index],
                slot,
                self.config.commitment,
            )
        })
        .await
    }

    async fn get_blocks(&self, start: u64, end: u64) -> Result<Vec<u64>, RpcError> {
        let commitment = CommitmentConfig {
            commitment: self.config.commitment,
        };

        self.with_retry("getBlocks", move |client| async move {
            client
                .get_blocks_with_commitment(start, Some(end), commitment)
                .await
                .map_err(Self::convert_error)
        })
        .await
    }

    /// Both calls run on one endpoint, so the tip that caps an empty window
    /// comes from the member that listed it.
    async fn get_block_window(&self, start: u64, end: u64) -> Result<BlockWindow, RpcError> {
        let commitment = CommitmentConfig {
            commitment: self.config.commitment,
        };

        self.with_retry_at("getBlocks", |index| {
            let client = self.clients[index].clone();
            async move {
                let produced = client
                    .get_blocks_with_commitment(start, Some(end), commitment)
                    .await
                    .map_err(Self::convert_error)?;

                if !produced.is_empty() {
                    return Ok(BlockWindow { produced, tip: None });
                }

                let tip = client
                    .get_slot()
                    .await
                    .map_err(Self::convert_error)?;

                Ok(BlockWindow {
                    produced,
                    tip: Some(tip),
                })
            }
        })
        .await
    }

    async fn get_transaction(
        &self,
        txid: &Txid,
    ) -> Result<EncodedConfirmedTransactionWithStatusMeta, RpcError> {
        let txid = *txid;
        // `solana-client` formats `Signature` as base58; for V2 transactions that
        // is the padded `index_key` (`[blake3_hash || 0xff * 32]`), which Agave
        // accepts in `getTransaction` alongside 64-char hex.
        let signature: Signature = txid.into();
        let config = RpcTransactionConfig {
            commitment: Some(CommitmentConfig {
                commitment: self.config.commitment,
            }),
            ..TRANSACTION_CONFIG
        };

        self.with_retry("getTransaction", move |client| async move {
            let tx = client
                .get_transaction_with_config(&signature, config)
                .await
                .map_err(|error| Self::convert_transaction_error(error, txid))?;
            let has_inner_instructions = tx
                .transaction
                .meta
                .as_ref()
                .is_some_and(|meta| matches!(meta.inner_instructions, OptionSerializer::Some(_)));
            if !has_inner_instructions {
                return Err(RpcError::MissingTxMetadata);
            }
            Ok(tx)
        })
        .await
    }

    async fn get_block_height(&self) -> Result<u64, RpcError> {
        self.with_retry("getBlockHeight", |client| async move {
            client
                .get_block_height()
                .await
                .map_err(Self::convert_error)
        })
        .await
    }

    async fn get_account(&self, pubkey: &Address) -> Result<Account, RpcError> {
        self.get_account_with_commitment(pubkey, self.config.commitment, None)
            .await
    }

    async fn get_account_with_commitment(
        &self,
        pubkey: &Address,
        commitment: CommitmentLevel,
        min_slot: Option<u64>,
    ) -> Result<Account, RpcError> {
        let pubkey = *pubkey;
        let solana_pubkey: Pubkey = pubkey.into();
        let config = account_config(commitment, min_slot);

        // The typed call reports every failure as a missing account, a refused
        // connection included, so the request is sent and read here.
        let response: Option<Response<Option<UiAccount>>> = self
            .with_retry("getAccount", move |client| {
                let params = serde_json::json!([solana_pubkey.to_string(), config]);
                async move {
                    client
                        .send(RpcRequest::GetAccountInfo, params)
                        .await
                        .map_err(Self::convert_error)
                }
            })
            .await?;

        let account = response
            .and_then(|response| response.value)
            .ok_or(RpcError::AccountNotFound(pubkey))?;

        account.to_account().ok_or_else(|| {
            RpcError::Deserialization("account was not binary-decodable".to_string())
        })
    }

    async fn get_multiple_accounts(
        &self,
        pubkeys: &[Address],
    ) -> Result<Vec<Option<Account>>, RpcError> {
        self.get_multiple_accounts_with_commitment(pubkeys, self.config.commitment, None)
            .await
    }

    async fn get_multiple_accounts_with_commitment(
        &self,
        pubkeys: &[Address],
        commitment: CommitmentLevel,
        min_slot: Option<u64>,
    ) -> Result<Vec<Option<Account>>, RpcError> {
        let solana_pubkeys: Vec<Pubkey> = pubkeys.iter().copied().map(Into::into).collect();
        let config = account_config(commitment, min_slot);

        let response = self
            .with_retry("getMultipleAccounts", move |client| {
                let pubkeys = solana_pubkeys.clone();
                let config = config.clone();
                async move {
                    client
                        .get_multiple_ui_accounts_with_config(&pubkeys, config)
                        .await
                        .map_err(Self::convert_error)
                }
            })
            .await?;

        response
            .value
            .into_iter()
            .map(|account| match account {
                Some(account) => account.to_account().map(Some).ok_or_else(|| {
                    RpcError::Deserialization("account was not binary-decodable".to_string())
                }),
                None => Ok(None),
            })
            .collect()
    }

    async fn send_transaction(
        &self,
        transaction: &VersionedTransaction,
    ) -> Result<Txid, RpcError> {
        let transaction = Arc::new(transaction.clone());

        let signature = self
            .with_retry("sendTransaction", move |client| {
                let transaction = transaction.clone();
                async move {
                    client
                        .send_transaction(transaction.as_ref())
                        .await
                        .map_err(Self::convert_error)
                }
            })
            .await?;

        Ok(signature.into())
    }

    async fn send_transactions(
        &self,
        transactions: &[VersionedTransaction],
    ) -> Result<Vec<Result<Txid, RpcError>>, RpcError> {
        if self.is_tapesvm().await {
            return self.tapesvm_send_transactions(transactions).await;
        }

        let mut sent = Vec::with_capacity(transactions.len());
        for transaction in transactions {
            sent.push(self.send_transaction(transaction).await);
        }

        Ok(sent)
    }

    async fn simulate_transaction(
        &self,
        transaction: &VersionedTransaction,
    ) -> Result<SimulationResult, RpcError> {
        let transaction = Arc::new(transaction.clone());
        let config = RpcSimulateTransactionConfig {
            sig_verify: false,
            replace_recent_blockhash: true,
            commitment: Some(CommitmentConfig {
                commitment: self.config.commitment,
            }),
            ..RpcSimulateTransactionConfig::default()
        };

        self.with_retry("simulateTransaction", move |client| {
            let transaction = transaction.clone();
            let config = config.clone();
            async move {
                let response = client
                    .simulate_transaction_with_config(transaction.as_ref(), config)
                    .await
                    .map_err(Self::convert_error)?;

                let value = response.value;
                Ok(SimulationResult {
                    err: value.err.map(Into::into),
                    units_consumed: value.units_consumed,
                })
            }
        })
        .await
    }

    async fn send_and_confirm_transaction(
        &self,
        transaction: &VersionedTransaction,
        last_valid: BlockHeight,
        commitment: CommitmentLevel,
        skip_preflight: bool,
    ) -> Result<Txid, RpcError> {
        let config = RpcSendTransactionConfig {
            // Hot write paths skip preflight (well-formed transactions,
            // failures read from signature status); other paths keep it.
            skip_preflight,
            ..RpcSendTransactionConfig::default()
        };

        let signature = self
            .with_retry("sendAndConfirmTransaction", |client| async move {
                client
                    .send_transaction_with_config(transaction, config)
                    .await
                    .map_err(Self::convert_error)
            })
            .await?;

        self.confirm(signature, last_valid, commitment)
            .await?
            .map_err(|error| Self::convert_error(error.into()))?;

        Ok(signature.into())
    }

    async fn send_wire_transaction(
        &self,
        transaction: &WireTransaction,
    ) -> Result<Txid, RpcError> {
        let body = send_wire_request(transaction, false)?;

        self.with_retry_at("sendTransaction", |index| {
            post_json(
                &self.http,
                &self.config.endpoints[index],
                "sendTransaction",
                &body,
                decode_send_response,
            )
        })
        .await
    }

    async fn send_wire_transactions(
        &self,
        transactions: &[WireTransaction],
    ) -> Result<Vec<Result<Txid, RpcError>>, RpcError> {
        if self.is_tapesvm().await {
            return self.tapesvm_send_wire_transactions(transactions).await;
        }

        let mut sent = Vec::with_capacity(transactions.len());
        for transaction in transactions {
            sent.push(self.send_wire_transaction(transaction).await);
        }

        Ok(sent)
    }

    async fn simulate_wire_transaction(
        &self,
        transaction: &WireTransaction,
    ) -> Result<SimulationResult, RpcError> {
        let body = simulate_wire_request(transaction, self.config.commitment)?;

        self.with_retry_at("simulateTransaction", |index| {
            post_json(
                &self.http,
                &self.config.endpoints[index],
                "simulateTransaction",
                &body,
                decode_simulate_response,
            )
        })
        .await
    }

    async fn send_and_confirm_wire_transaction(
        &self,
        transaction: &WireTransaction,
        last_valid: BlockHeight,
        commitment: CommitmentLevel,
        skip_preflight: bool,
    ) -> Result<Txid, RpcError> {
        let body = send_wire_request(transaction, skip_preflight)?;

        let txid = self
            .with_retry_at("sendAndConfirmTransaction", |index| {
                post_json(
                    &self.http,
                    &self.config.endpoints[index],
                    "sendTransaction",
                    &body,
                    decode_send_response,
                )
            })
            .await?;

        // Agave accepts base58 index_key (`[hash || 0xff * 32]`) in getSignatureStatuses.
        self.confirm(Signature::from(txid.to_bytes()), last_valid, commitment)
            .await?
            .map_err(|error| Self::convert_error(error.into()))?;

        Ok(txid)
    }

    async fn get_signature_status(
        &self,
        txid: &Txid,
    ) -> Result<Option<Result<(), TransactionError>>, RpcError> {
        let signature: Signature = (*txid).into();

        self.with_retry("getSignatureStatus", move |client| async move {
            client
                .get_signature_status(&signature)
                .await
                .map_err(Self::convert_error)
        })
        .await
    }

    async fn wait_for_signature(
        &self,
        sent: &SentTransaction,
    ) -> Result<Result<(), TransactionError>, RpcError> {
        self.confirm(sent.txid.into(), sent.last_valid, self.config.commitment)
            .await
    }
}

fn flatten_error(err: &(dyn std::error::Error + 'static)) -> String {
    let mut out = err.to_string();
    let mut source = err.source();
    while let Some(inner) = source {
        let inner = inner.to_string();
        // The solana RPC error renders its full text at multiple levels of the
        // chain, so skip a source already contained in the message.
        if !out.contains(inner.as_str()) {
            out.push_str(": ");
            out.push_str(&inner);
        }
        source = source.and_then(|err| err.source());
    }
    redact_url_query(&drop_program_log_dump(&out))
}

/// Drop the solana program-execution log dump ("; N log messages: ...") the RPC
/// error appends. The classified instruction error is enough on its own; the
/// dump is duplicated across the error chain and only adds noise to node logs.
fn drop_program_log_dump(msg: &str) -> String {
    match msg.find("log messages:") {
        Some(pos) => msg[..pos]
            .trim_end()
            .trim_end_matches(|c: char| c.is_ascii_digit() || c == ';' || c == ' ')
            .to_string(),
        None => msg.to_string(),
    }
}

/// Strip query strings from URLs embedded in text; they carry credentials
/// (`?api=<key>`) and end up in logs.
pub fn redact_url_query(msg: &str) -> String {
    let mut out = String::with_capacity(msg.len());
    let mut rest = msg;
    while let Some(pos) = rest.find('?') {
        let (head, tail) = rest.split_at(pos);
        out.push_str(head);
        let in_url = head
            .rsplit(|c: char| c.is_whitespace() || c == '(')
            .next()
            .is_some_and(|token| token.starts_with("http://") || token.starts_with("https://"));
        if in_url {
            let end = tail
                .find([')', ']', '"', '\'', ' ', '\t', '\n'])
                .unwrap_or(tail.len());
            out.push_str("?<redacted>");
            rest = &tail[end..];
        } else {
            out.push('?');
            rest = &tail[1..];
        }
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_replay::wire::Transaction;
    use tape_replay::{pair_events, ParseError};
    use tape_rpc::looks_like_transaction_error;
    use solana_instruction_error::InstructionError;
    use solana_transaction::TransactionError;
    use crate::selector::EndpointStrategy;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

/// The inner client's reqwest timeout against an endpoint that never answers
const HANG_TIMEOUT: Duration = Duration::from_millis(200);

/// A stand-in JSON-RPC endpoint, answering one reply per method until dropped.
///
/// One request per connection, which is all reqwest needs to reach it.
struct MockEndpoint {
    url: String,
    served: Arc<Mutex<Vec<String>>>,
    requests: Arc<Mutex<Vec<serde_json::Value>>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockEndpoint {
    async fn start<Answer>(answer: Answer) -> Self
    where
        Answer: Fn(&str) -> serde_json::Value + Send + Sync + 'static,
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock endpoint binds");
        let url = format!("http://{}", listener.local_addr().expect("mock endpoint address"));
        let served = Arc::new(Mutex::new(Vec::new()));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let answer = Arc::new(answer);

        let task = tokio::spawn({
            let served = served.clone();
            let requests = requests.clone();
            async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let answer = answer.clone();
                    let served = served.clone();
                    let requests = requests.clone();
                    tokio::spawn(async move { serve_one(stream, answer, served, requests).await });
                }
            }
        });

        Self { url, served, requests, task }
    }

    /// Methods this endpoint answered, in the order they arrived
    fn served(&self) -> Vec<String> {
        self.served
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Raw JSON-RPC request bodies this endpoint received, in arrival order
    fn requests(&self) -> Vec<serde_json::Value> {
        self.requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Drop for MockEndpoint {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Read one JSON-RPC post off the connection, answer it, and close.
async fn serve_one(
    mut stream: tokio::net::TcpStream,
    answer: Arc<dyn Fn(&str) -> serde_json::Value + Send + Sync>,
    served: Arc<Mutex<Vec<String>>>,
    requests: Arc<Mutex<Vec<serde_json::Value>>>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut buffer = Vec::new();
    let mut scratch = [0u8; 4096];
    let body = loop {
        match stream.read(&mut scratch).await {
            Ok(0) | Err(_) => return,
            Ok(read) => buffer.extend_from_slice(&scratch[..read]),
        }

        let Some(head_end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") else {
            continue;
        };
        let head = String::from_utf8_lossy(&buffer[..head_end]).to_lowercase();
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .and_then(|raw| raw.trim().parse::<usize>().ok())
            .unwrap_or(0);
        let start = head_end + 4;
        if buffer.len() >= start + length {
            break buffer[start..start + length].to_vec();
        }
    };

    let request: serde_json::Value = serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
    requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(request.clone());
    // A batch post is an array of calls, and every call of one batch is the
    // same method here.
    let call = match request.as_array().and_then(|calls| calls.first()) {
        Some(first) => first,
        None => &request,
    };
    let method = call
        .get("method")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string();
    served
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(method.clone());

    let payload = serde_json::to_vec(&answer(&method)).expect("mock reply encodes");
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    let _ = stream.write_all(head.as_bytes()).await;
    let _ = stream.write_all(&payload).await;
    let _ = stream.flush().await;
}

/// A client pointed at these mock endpoints, starting on the earliest one
fn client_for(endpoints: &[&MockEndpoint], strategy: EndpointStrategy) -> SolanaRpc {
    SolanaRpc::new(RpcConfig {
        endpoints: endpoints.iter().map(|mock| mock.url.clone()).collect(),
        strategy,
        timeout: Duration::from_secs(5),
        retry: crate::config::RpcRetryConfig {
            max_retries: 0,
            ..crate::config::RpcRetryConfig::default()
        },
        ..RpcConfig::default()
    })
    .expect("client builds")
}

/// What a tapesvm daemon answers a getMembership with
fn tapesvm_reply(method: &str) -> serde_json::Value {
    match method {
        "getMembership" => serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "version": 1, "members": [], "registered": [] },
        }),
        _ => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": null }),
    }
}

/// What an agave validator answers a method it does not have with
fn agave_reply(method: &str) -> serde_json::Value {
    match method {
        "getMembership" => serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "error": { "code": -32601, "message": "Method not found" },
        }),
        _ => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": null }),
    }
}

// a daemon that serves getMembership is tapesvm
#[tokio::test]
async fn tapesvm_answer_reads_as_tapesvm() {
    let mock = MockEndpoint::start(tapesvm_reply).await;
    let client = client_for(&[&mock], EndpointStrategy::PreferPrimary);

    assert!(client.is_tapesvm().await);
    // The probe settles once, so a second ask costs no round trip.
    assert!(client.is_tapesvm().await);
    assert_eq!(mock.served(), vec!["getMembership".to_string()]);
}

// an agave validator answers getMembership method not found
#[tokio::test]
async fn agave_answer_reads_as_agave() {
    let mock = MockEndpoint::start(agave_reply).await;
    let client = client_for(&[&mock], EndpointStrategy::PreferPrimary);

    assert!(!client.is_tapesvm().await);
}

/// The last block height the dropped transactions in these tests can land in
const LAST_VALID: BlockHeight = BlockHeight(1_000);

/// Each attempt's limit in these tests, far shorter than a confirmation wait
const ATTEMPT_TIMEOUT: Duration = Duration::from_millis(200);

/// A chain that never sees `signature` land, finalized at its last valid
/// height on the first height read and one block past it after that
fn dropping_member(signature: Signature) -> impl Fn(&str) -> serde_json::Value + Send + Sync + 'static {
    let reads = AtomicUsize::new(0);
    move |method: &str| match method {
        "sendTransaction" => serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": signature.to_string(),
        }),
        "getSignatureStatuses" => serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "context": { "slot": 1 }, "value": [serde_json::Value::Null] },
        }),
        "getBlockHeight" => {
            let height = match reads.fetch_add(1, Ordering::Relaxed) {
                0 => LAST_VALID,
                _ => LAST_VALID.next(),
            };
            serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": height.as_u64() })
        }
        _ => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": null }),
    }
}

/// A client over this url whose attempts time out fast and never retry
fn short_attempts(url: String) -> SolanaRpc {
    SolanaRpc::new(RpcConfig {
        endpoints: vec![url],
        timeout: ATTEMPT_TIMEOUT,
        retry: crate::config::RpcRetryConfig {
            max_retries: 0,
            ..crate::config::RpcRetryConfig::default()
        },
        ..RpcConfig::default()
    })
    .expect("client builds")
}

// a dropped send goes out once and expires, its wait outlasting the attempt timeout
#[tokio::test]
async fn dropped_send() {
    let transaction = signed_transaction(21);
    let txid: Txid = transaction.signatures[0].into();
    let member = MockEndpoint::start(dropping_member(transaction.signatures[0])).await;
    let client = short_attempts(member.url.clone());
    let started = Instant::now();

    let sent = client
        .send_and_confirm_transaction(&transaction, LAST_VALID, CommitmentLevel::Confirmed, true)
        .await;

    assert!(matches!(sent, Err(RpcError::TransactionExpired(expired)) if expired == txid), "{sent:?}");
    assert!(started.elapsed() > ATTEMPT_TIMEOUT);
    let served = member.served();
    let sends = served.iter().filter(|method| *method == "sendTransaction").count();
    assert_eq!(sends, 1);
}

// a wait on a signature the chain never saw land ends expired
#[tokio::test]
async fn dropped_wait() {
    let signature = Signature::from([23; 64]);
    let member = MockEndpoint::start(dropping_member(signature)).await;
    let client = short_attempts(member.url.clone());
    let sent = SentTransaction {
        txid: signature.into(),
        last_valid: LAST_VALID,
    };

    let waited = client.wait_for_signature(&sent).await;

    assert!(matches!(waited, Err(RpcError::TransactionExpired(expired)) if expired == sent.txid), "{waited:?}");
}

/// A stand-in endpoint that answers every post with one raw HTTP response
async fn serve_status(status: u16, body: &'static str) -> (String, tokio::task::JoinHandle<()>) {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("mock endpoint binds");
    let url = format!("http://{}", listener.local_addr().expect("mock endpoint address"));
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let head = format!(
                "HTTP/1.1 {status} Status\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(head.as_bytes()).await;
            let _ = stream.write_all(body.as_bytes()).await;
            let _ = stream.flush().await;
        }
    });

    (url, task)
}

// one post handler serves every raw call, and a refusal carries the method it refused
#[tokio::test]
async fn refused_post_status() {
    let (url, task) = serve_status(429, "slow down").await;
    let http = reqwest::Client::new();

    let refused = post_json(&http, &url, "getBlock", &serde_json::json!({}), |_| {
        Ok::<(), RpcError>(())
    })
    .await
    .expect_err("a 429 is a refusal");

    assert_eq!(
        refused.to_string(),
        RpcError::Request("getBlock http 429: slow down".to_string()).to_string()
    );
    assert!(refused.is_retriable(), "a rate limit is a retry: {refused}");
    task.abort();
}

/// A member that answers every getAccountInfo with this account
fn account_member(account: serde_json::Value) -> impl Fn(&str) -> serde_json::Value + Send + Sync + 'static {
    move |_method: &str| serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": { "context": { "slot": 1 }, "value": account },
    })
}

/// The account `account_member` holds in these tests
fn held_account() -> serde_json::Value {
    serde_json::json!({
        "lamports": 5,
        "data": ["AQID", "base64"],
        "owner": "11111111111111111111111111111111",
        "executable": false,
        "rentEpoch": 0,
        "space": 3,
    })
}

/// A url that refuses every connection
async fn dead_url() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a free port binds");
    format!("http://{}", listener.local_addr().expect("free port address"))
}

/// A url that takes every connection and never answers
async fn hanging_url() -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a free port binds");
    let url = format!("http://{}", listener.local_addr().expect("free port address"));
    let task = tokio::spawn(async move {
        // A held stream keeps its connection open with nothing sent back.
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });

    (url, task)
}

/// A client over these urls that retries once, with almost no wait
fn client_at(endpoints: Vec<String>) -> SolanaRpc {
    SolanaRpc::new(RpcConfig {
        endpoints,
        strategy: EndpointStrategy::PreferPrimary,
        timeout: Duration::from_secs(5),
        retry: crate::config::RpcRetryConfig {
            max_retries: 1,
            min_backoff: Duration::from_millis(1),
            ..crate::config::RpcRetryConfig::default()
        },
        ..RpcConfig::default()
    })
    .expect("client builds")
}

// an account the endpoint holds comes back decoded
#[tokio::test]
async fn held_account_decodes() {
    let mock = MockEndpoint::start(account_member(held_account())).await;
    let client = client_for(&[&mock], EndpointStrategy::PreferPrimary);

    let account = client
        .get_account(&Address::new_unique())
        .await
        .expect("the endpoint holds the account");

    assert_eq!(account.lamports, 5);
    assert_eq!(account.data, vec![1, 2, 3]);
    assert_eq!(mock.served(), vec!["getAccountInfo".to_string()]);
}

// an answer with no account in it is the only missing account
#[tokio::test]
async fn empty_answer_missing_account() {
    let address = Address::new_unique();
    let empty = MockEndpoint::start(account_member(serde_json::Value::Null)).await;
    let null = MockEndpoint::start(agave_reply).await;

    for mock in [&empty, &null] {
        let client = client_for(&[mock], EndpointStrategy::PreferPrimary);
        let missing = client
            .get_account(&address)
            .await
            .expect_err("the endpoint holds no account");

        assert!(
            matches!(missing, RpcError::AccountNotFound(found) if found == address),
            "an empty answer reads as a missing account: {missing}"
        );
    }
}

// an endpoint that refuses the connection says nothing about the account
#[tokio::test]
async fn dead_endpoint_fails() {
    let client = client_at(vec![dead_url().await]);

    let failed = client
        .get_account(&Address::new_unique())
        .await
        .expect_err("nothing listens");

    assert!(matches!(failed, RpcError::Request(_)), "a refused connection is a failed request: {failed}");
    assert!(failed.is_retriable(), "a refused connection is a retry: {failed}");
    assert!(failed.should_failover(), "a refused connection moves to the next endpoint: {failed}");
}

// a call that reqwest's own timer cuts off moves to the next endpoint
#[tokio::test]
async fn hanging_endpoint() {
    let (url, task) = hanging_url().await;
    let inner = RpcClient::new_with_timeout(url, HANG_TIMEOUT);

    let error = inner.get_slot().await.expect_err("nothing answers");
    let converted = SolanaRpc::convert_error(error);

    assert!(converted.to_string().contains("timed out"), "reqwest's timer fired: {converted}");
    assert!(converted.should_failover(), "a timed out call moves to the next endpoint: {converted}");
    task.abort();
}

// an account read moves on to the next endpoint when the first one is dead
#[tokio::test]
async fn account_read_failover() {
    let live = MockEndpoint::start(account_member(held_account())).await;
    let client = client_at(vec![dead_url().await, live.url.clone()]);

    let account = client
        .get_account(&Address::new_unique())
        .await
        .expect("the second endpoint answers");

    assert_eq!(account.lamports, 5);
    assert_eq!(live.served(), vec!["getAccountInfo".to_string()]);
}

/// A member behind the asked slot on its first answer, holding this account after it
fn lagging_member(account: serde_json::Value) -> impl Fn(&str) -> serde_json::Value + Send + Sync + 'static {
    let asked = AtomicUsize::new(0);
    move |_method: &str| match asked.fetch_add(1, Ordering::Relaxed) {
        0 => serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "error": {
                "code": -32016,
                "message": "Minimum context slot has not been reached",
                "data": { "contextSlot": 41 },
            },
        }),
        _ => serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "context": { "slot": 42 }, "value": account.clone() },
        }),
    }
}

// a member behind the asked slot is asked again on the same endpoint
#[tokio::test]
async fn behind_min_slot_retries() {
    let mock = MockEndpoint::start(lagging_member(held_account())).await;
    let client = client_at(vec![mock.url.clone()]);

    let account = client
        .get_account_with_commitment(&Address::new_unique(), CommitmentLevel::Confirmed, Some(42))
        .await
        .expect("the member catches up");

    assert_eq!(account.lamports, 5);
    assert_eq!(mock.served(), vec!["getAccountInfo".to_string(); 2]);
}

/// A member that holds no block in the window and reports this tip
fn empty_member(tip: u64) -> impl Fn(&str) -> serde_json::Value + Send + Sync + 'static {
    move |method: &str| match method {
        "getBlocks" => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": [] }),
        "getSlot" => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": tip }),
        _ => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": null }),
    }
}

// the tip capping an empty window comes from the member that listed it
#[tokio::test]
async fn empty_window_member_cap() {
    let lagging = MockEndpoint::start(empty_member(1_000)).await;
    let current = MockEndpoint::start(empty_member(5_096)).await;
    let client = client_for(&[&lagging, &current], EndpointStrategy::RoundRobin);

    let first = client
        .get_block_window(1_000, 5_096)
        .await
        .expect("the window is listed");
    let second = client
        .get_block_window(1_000, 5_096)
        .await
        .expect("the window is listed");

    // Round robin starts the first pass on the second endpoint, so the two
    // passes read one member each.
    assert_eq!(first.tip, Some(5_096));
    assert_eq!(second.tip, Some(1_000));
    assert_eq!(lagging.served(), vec!["getBlocks".to_string(), "getSlot".to_string()]);
    assert_eq!(current.served(), vec!["getBlocks".to_string(), "getSlot".to_string()]);
}

/// One transaction with a signature the mock can answer for
fn signed_transaction(byte: u8) -> VersionedTransaction {
    VersionedTransaction {
        signatures: vec![Signature::from([byte; 64])],
        ..VersionedTransaction::default()
    }
}

/// A chain that answers a replayed send, with this status for the signature
fn replaying_member(status: serde_json::Value) -> impl Fn(&str) -> serde_json::Value + Send + Sync + 'static {
    move |method: &str| match method {
        "getSignatureStatuses" => serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "context": { "slot": 100 }, "value": [status] },
        }),
        _ => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": null }),
    }
}

/// The batch reply agave sends for a transaction it has already run
fn already_processed_batch() -> serde_json::Value {
    serde_json::json!([{
        "jsonrpc": "2.0",
        "id": 0,
        "error": {
            "code": -32002,
            "message": "This transaction has already been processed",
        },
    }])
}

// a replayed send that ran clean the first time reads as landed
#[tokio::test]
async fn replayed_send_landed() {
    let landed = serde_json::json!({
        "slot": 100,
        "confirmations": serde_json::Value::Null,
        "err": serde_json::Value::Null,
        "status": { "Ok": serde_json::Value::Null },
        "confirmationStatus": "confirmed",
    });
    let batch = already_processed_batch();
    let member = MockEndpoint::start(move |method: &str| match method {
        "sendTransaction" => batch.clone(),
        other => replaying_member(landed.clone())(other),
    })
    .await;
    let client = client_for(&[&member], EndpointStrategy::PreferPrimary);

    let sent = client
        .tapesvm_send_transactions(&[signed_transaction(7)])
        .await
        .expect("the batch is answered");

    assert!(sent[0].is_ok(), "a clean replay is a landed entry: {sent:?}");
}

// a replayed send the chain refused the first time stays refused
#[tokio::test]
async fn replayed_send_refused() {
    let refused = serde_json::json!({
        "slot": 100,
        "confirmations": serde_json::Value::Null,
        "err": { "InstructionError": [0, { "Custom": 116 }] },
        "status": { "Err": { "InstructionError": [0, { "Custom": 116 }] } },
        "confirmationStatus": "confirmed",
    });
    let batch = already_processed_batch();
    let member = MockEndpoint::start(move |method: &str| match method {
        "sendTransaction" => batch.clone(),
        other => replaying_member(refused.clone())(other),
    })
    .await;
    let client = client_for(&[&member], EndpointStrategy::PreferPrimary);

    let sent = client
        .tapesvm_send_transactions(&[signed_transaction(9)])
        .await
        .expect("the batch is answered");

    let Err(error) = &sent[0] else {
        panic!("a refused first execution is not a landed entry: {sent:?}");
    };
    assert_eq!(error.custom_program_error(), Some(116));
}

// the endpoint that answered the batch also answers for its replayed entries
#[tokio::test]
async fn replayed_send_same_endpoint() {
    let landed = serde_json::json!({
        "slot": 100,
        "confirmations": serde_json::Value::Null,
        "err": serde_json::Value::Null,
        "status": { "Ok": serde_json::Value::Null },
        "confirmationStatus": "confirmed",
    });
    let batch = already_processed_batch();
    // The ring's next endpoint ran none of these transactions, so it holds no
    // status for them.
    let other = MockEndpoint::start(replaying_member(serde_json::Value::Null)).await;
    let member = MockEndpoint::start(move |method: &str| match method {
        "sendTransaction" => batch.clone(),
        asked => replaying_member(landed.clone())(asked),
    })
    .await;
    let client = client_for(&[&other, &member], EndpointStrategy::RoundRobin);

    let sent = client
        .tapesvm_send_transactions(&[signed_transaction(11)])
        .await
        .expect("the batch is answered");

    assert!(sent[0].is_ok(), "a clean replay is a landed entry: {sent:?}");
    assert_eq!(
        member.served(),
        vec!["sendTransaction".to_string(), "getSignatureStatuses".to_string()]
    );
    assert!(other.served().is_empty(), "{:?}", other.served());
}

// a member holding the window keeps its tip to itself, which saves the round trip
#[tokio::test]
async fn listed_window_skips_tip() {
    let member = MockEndpoint::start(|method: &str| match method {
        "getBlocks" => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": [1_001, 1_002] }),
        _ => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": 5_096 }),
    })
    .await;
    let client = client_for(&[&member], EndpointStrategy::PreferPrimary);

    let window = client
        .get_block_window(1_000, 5_096)
        .await
        .expect("the window is listed");

    assert_eq!(window.produced, vec![1_001, 1_002]);
    assert_eq!(window.tip, None);
    assert_eq!(member.served(), vec!["getBlocks".to_string()]);
}

    #[test]
    fn test_client_creation() {
        let config = RpcConfig::default();
        let client = SolanaRpc::new(config);
        assert!(client.is_ok());
    }

    // Redacts query parameters from endpoint URLs in error text.
    #[test]
    fn redacts_url_query() {
        let msg = "HTTP status server error (502 Bad Gateway) for url (http://143.198.31.76:8899/?api=18a91636db43f5602b706be879b3ad531c32b8248871ee50)";
        let redacted = redact_url_query(msg);
        assert_eq!(
            redacted,
            "HTTP status server error (502 Bad Gateway) for url (http://143.198.31.76:8899/?<redacted>)"
        );

        let plain = "was the slot skipped? maybe";
        assert_eq!(redact_url_query(plain), plain);
    }

    // a bare endpoint url is redacted before it reaches a log or a metric label
    #[test]
    fn redacts_bare_endpoint_url() {
        let endpoint = "https://devnet.helius-rpc.com/?api-key=3109787a-400a-407d";
        assert_eq!(
            redact_url_query(endpoint),
            "https://devnet.helius-rpc.com/?<redacted>"
        );

        let keyless = "http://127.0.0.1:8899";
        assert_eq!(redact_url_query(keyless), keyless);
    }

    #[test]
    fn test_client_creation_no_endpoints() {
        let config = RpcConfig {
            endpoints: vec![],
            ..Default::default()
        };
        let client = SolanaRpc::new(config);
        assert!(client.is_err());
    }

    #[tokio::test]
    async fn test_commitment_config() {
        let config = RpcConfig {
            commitment: CommitmentLevel::Finalized,
            ..Default::default()
        };
        let client = SolanaRpc::new(config).unwrap();
        assert_eq!(client.commitment(), CommitmentLevel::Finalized);
    }

    // Block request JSON matches the config sent by the typed client.
    #[test]
    fn block_request_config_shape() {
        let request = block_request(77, CommitmentLevel::Confirmed).expect("config encodes");
        let params = &request["params"];

        assert_eq!(request["method"], "getBlock");
        assert_eq!(params[0], 77);
        assert_eq!(params[1]["encoding"], "base64");
        assert_eq!(params[1]["transactionDetails"], "full");
        assert_eq!(params[1]["rewards"], false);
        assert_eq!(params[1]["maxSupportedTransactionVersion"], 2);
        // Rendered by Display, so pin the wire spelling rather than trust it.
        assert_eq!(params[1]["commitment"], "confirmed");
    }

    // a pinned read carries its slot to the server, and an unpinned one sends none
    #[test]
    fn account_config_min_slot() {
        let pinned = serde_json::to_value(account_config(CommitmentLevel::Confirmed, Some(42)))
            .expect("config encodes");
        let unpinned = serde_json::to_value(account_config(CommitmentLevel::Confirmed, None))
            .expect("config encodes");

        assert_eq!(pinned["minContextSlot"], 42);
        assert_eq!(pinned["commitment"], "confirmed");
        assert!(unpinned["minContextSlot"].is_null());
    }

    // json is refused by the tapesvm daemon, which leaves the register event unreadable
    #[test]
    fn transaction_request_asks_for_base64() {
        let config = RpcTransactionConfig {
            commitment: Some(CommitmentConfig {
                commitment: CommitmentLevel::Confirmed,
            }),
            ..TRANSACTION_CONFIG
        };

        let params = serde_json::to_value(config).expect("config encodes");

        assert_eq!(params["encoding"], "base64");
        assert_eq!(params["maxSupportedTransactionVersion"], 2);
        assert_eq!(params["commitment"], "confirmed");
    }

    // a batch reply is placed by the id it answers, whatever order it arrives in
    #[test]
    fn batch_replies_land_by_id() {
        let first = Signature::from([1u8; 64]).to_string();
        let second = Signature::from([2u8; 64]).to_string();
        let third = Signature::from([3u8; 64]).to_string();
        let body = format!(
            r#"[{{"jsonrpc":"2.0","id":2,"result":"{third}"}},
                {{"jsonrpc":"2.0","id":0,"result":"{first}"}},
                {{"jsonrpc":"2.0","id":1,"result":"{second}"}}]"#
        );

        let verdicts = decode_send_batch_response(body.as_bytes(), 3).expect("batch decodes");

        let landed: Vec<String> = verdicts
            .into_iter()
            .map(|verdict| verdict.expect("entry sent").to_string())
            .collect();
        assert_eq!(landed, vec![first, second, third]);
    }

    // one rejected entry stays that entry's, and the sends around it still report their signatures
    #[test]
    fn batch_entry_error_isolated() {
        let first = Signature::from([1u8; 64]).to_string();
        let third = Signature::from([3u8; 64]).to_string();
        let body = format!(
            r#"[{{"jsonrpc":"2.0","id":0,"result":"{first}"}},
                {{"jsonrpc":"2.0","id":1,"error":{{"code":-32002,
                  "message":"Error processing Instruction 0: custom program error: 0x74"}}}},
                {{"jsonrpc":"2.0","id":2,"result":"{third}"}}]"#
        );

        let mut verdicts = decode_send_batch_response(body.as_bytes(), 3).expect("batch decodes");

        let rejected = verdicts.remove(1).expect_err("the middle entry was rejected");
        // A daemon that runs the send answers with the verdict in the message
        // and no data beside it, which is still a transaction error.
        assert!(
            matches!(rejected, RpcError::Transaction { err: None, .. }),
            "the program's rejection has to survive into the entry: {rejected}"
        );
        assert!(looks_like_transaction_error(&rejected.to_string()));
        assert!(verdicts[0].is_ok());
        assert!(verdicts[1].is_ok());
    }

    // agave puts the failed transaction's own error under the entry's data
    #[test]
    fn batch_entry_tx_error() {
        let body = br#"[{"jsonrpc":"2.0","id":0,"error":{"code":-32002,
            "message":"Transaction simulation failed",
            "data":{"err":{"InstructionError":[0,{"Custom":116}]},
                    "logs":[],"accounts":null,"unitsConsumed":0}}}]"#;

        let mut verdicts = decode_send_batch_response(body, 1).expect("batch decodes");

        let rejected = verdicts.remove(0).expect_err("the entry was rejected");
        assert!(matches!(
            rejected,
            RpcError::Transaction { err: Some(_), .. }
        ));
        assert_eq!(rejected.custom_program_error(), Some(116));
    }

    // a replayed transaction the chain already ran reads as that transaction landing
    #[test]
    fn already_processed_landed() {
        let refusal = RpcError::Request(
            "RPC response error -32002: transaction already processed; ".to_string(),
        );

        assert!(is_already_processed(&refusal));
        assert!(!is_already_processed(&RpcError::Request("boom".to_string())));
    }

    // agave words it its own way, and a retried batch has to read that too
    #[test]
    fn agave_already_processed() {
        let refusal = RpcError::Request(
            "RPC response error -32002: This transaction has already been processed".to_string(),
        );

        assert!(is_already_processed(&refusal));
    }

    // a reply short of the calls it answers fails the whole batch
    #[test]
    fn batch_reply_missing_entry() {
        let first = Signature::from([1u8; 64]).to_string();
        let body = format!(r#"[{{"jsonrpc":"2.0","id":0,"result":"{first}"}}]"#);

        assert!(decode_send_batch_response(body.as_bytes(), 2).is_err());
    }

    // every call of the batch asks for the same base64 send the single path does
    #[test]
    fn batch_request_shape() {
        let transaction = VersionedTransaction::default();

        let request = send_batch_request(&[transaction.clone(), transaction]).expect("encodes");

        assert_eq!(request[0]["id"], 0);
        assert_eq!(request[1]["id"], 1);
        assert_eq!(request[1]["method"], "sendTransaction");
        assert_eq!(request[1]["params"][1]["encoding"], "base64");
        assert_eq!(request[1]["params"][1]["skipPreflight"], true);
    }

    // a batch entry's base64 holds the wire bytes the typed client sends, which
    // is what the endpoint reads a transaction back out of
    #[test]
    fn batch_entry_encodes_the_transaction() {
        let transaction = signed_transaction(3);

        let request = send_batch_request(&[transaction.clone()]).expect("encodes");

        let encoded = request[0]["params"][0].as_str().expect("base64 parameter");
        let bytes = base64::decode(encoded).expect("base64 decodes");
        let decoded: VersionedTransaction =
            wincode_tx::deserialize(&bytes).expect("wire bytes decode");
        assert_eq!(decoded, transaction);
    }

    // A null JSON-RPC result decodes as RpcError::BlockNotAvailable.
    #[test]
    fn null_block_not_available() {
        let body = br#"{"jsonrpc":"2.0","result":null,"id":1}"#;

        assert!(matches!(
            decode_block_response(body),
            Err(RpcError::BlockNotAvailable)
        ));
    }

    // A skipped-slot JSON-RPC error preserves its skipped-slot classification.
    #[test]
    fn skipped_slot_error_preserved() {
        let body = br#"{"jsonrpc":"2.0","error":{"code":-32007,
            "message":"Slot 12345 was skipped, or missing due to ledger jump to recent snapshot"},
            "id":1}"#;

        let error = decode_block_response(body).expect_err("skipped slot is an error");

        // The ingest loop skips the slot off this, so the message must survive.
        assert!(error.is_skipped_slot(), "got {error:?}");
    }

    // a slot the backend lost is retried in place
    #[test]
    fn long_term_storage_miss() {
        let body = br#"{"jsonrpc":"2.0","error":{"code":-32009,
            "message":"Slot 12345 was skipped, or missing in long-term storage"},
            "id":1}"#;

        let error = decode_block_response(body).expect_err("a missing slot is an error");

        assert!(matches!(error, RpcError::BlockPruned), "got {error:?}");
        assert!(error.is_retriable(), "got {error:?}");
        assert!(!error.should_failover(), "got {error:?}");
        assert!(!error.is_skipped_slot(), "got {error:?}");
    }

    #[test]
    fn rate_limit_error_stays_retriable() {
        let body = br#"{"jsonrpc":"2.0","error":{"code":429,"message":"Too Many Requests"},"id":1}"#;

        let error = decode_block_response(body).expect_err("rate limit is an error");

        assert!(error.is_retriable(), "got {error:?}");
    }

    // Block response JSON decodes into the replay parser shape.
    #[test]
    fn block_result_parser_shape() {
        let body = br#"{"jsonrpc":"2.0","id":1,"result":{
            "blockhash":"abc","previousBlockhash":"def","parentSlot":41,"blockTime":1700,
            "rewards":[],
            "transactions":[{
              "transaction":["AQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUBAAECBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAQEBAAMBAgM=","base64"],
              "meta":{"err":null,"preBalances":[1],"postBalances":[2],
                 "logMessages":["Program k1 invoke [1]"]}
            }]}}"#;

        let block = decode_block_response(body).expect("valid block");

        assert_eq!(block.blockhash, "abc");
        assert_eq!(block.parent_slot, 41);
        let txs = block.transactions.expect("transactions");
        assert!(!txs[0].is_failed());
        // Two keys: the fee payer, which is also the only account, and the
        // program the one instruction calls.
        assert_eq!(txs[0].transaction.message.account_keys.len(), 2);
        assert_eq!(txs[0].transaction.message.instructions.len(), 1);
    }

    /// The throwaway devnet program behind the fixtures. It emits an event as
    /// tapedrive does, by calling its own instruction with its PDA as signer.
    const FIXTURE_PROGRAM: &str = "BmUMxVBqx75YgJ4e65GPpSCjTTVQAJaepBC83iG9WmSV";
    /// The PDA that signs the fixture program's event instruction
    const FIXTURE_EVENT_ADDRESS: &str = "CGKmu8AUBpJkk9WvycWkQHKVpw3Y2VxgpaG7hS88S8eJ";
    /// First data byte of the fixture program's event instruction
    const FIXTURE_EVENT_TAG: u8 = 1;
    /// Every payload the fixture program emits opens with these bytes
    const FIXTURE_PAYLOAD_TAG: [u8; 8] = [0xE0, 0x1E, 0x5E, 0x1F, 0xA1, 0xB2, 0xC3, 0xD4];

    /// A payload as the fixture program fills it: the tag, then each byte's own position
    fn fixture_payload(len: usize) -> Vec<u8> {
        let mut payload = FIXTURE_PAYLOAD_TAG.to_vec();
        for position in payload.len()..len {
            payload.push(position as u8);
        }
        payload
    }

    /// The one transaction a fixture holds, through the decode `get_block` runs
    fn fixture_transaction(body: &[u8]) -> Transaction {
        let block = decode_block_response(body).expect("fixture decodes");
        let mut transactions = block.transactions.expect("transactions");
        assert_eq!(transactions.len(), 1);
        transactions.remove(0)
    }

    /// The inner instructions of a real `getBlock` response arrive whole, and
    /// the events pair with the top-level instruction that emitted them
    fn assert_fixture_events(body: &[u8], emitter_index: usize, expected: &[Vec<u8>]) {
        let program: Address = FIXTURE_PROGRAM.parse().expect("program id");
        let event_address: Address = FIXTURE_EVENT_ADDRESS.parse().expect("event address");
        let tx = fixture_transaction(body);
        let keys = tx.get_account_keys();
        let meta = tx.meta.as_ref().expect("meta");
        let sets = meta.inner_instructions.as_deref().expect("inner instructions");

        assert!(!tx.is_failed());
        assert_eq!(sets.len(), 1);
        assert_eq!(usize::from(sets[0].index), emitter_index);
        assert_eq!(sets[0].instructions.len(), expected.len());
        for (inner, payload) in sets[0].instructions.iter().zip(expected) {
            assert_eq!(keys[usize::from(inner.program_id_index)], program);
            assert_eq!(inner.accounts.len(), 1);
            assert_eq!(keys[usize::from(inner.accounts[0])], event_address);
            assert_eq!(inner.data[0], FIXTURE_EVENT_TAG);
            assert_eq!(&inner.data[1..], payload.as_slice());
            assert_eq!(inner.stack_height, Some(2));
        }

        let paired = pair_events(&tx, &keys, program, FIXTURE_EVENT_TAG).expect("events pair");

        let emitter = &tx.transaction.message.instructions[emitter_index];
        assert_eq!(keys[usize::from(emitter.program_id_index)], program);
        assert_eq!(paired.len(), 1);
        assert_eq!(paired[0].instruction.data, emitter.data);
        assert_eq!(paired[0].events, expected);
    }

    // devnet slot 528165307: one event of 300 bytes behind 13 KB of logs
    #[test]
    fn real_event() {
        let body = include_bytes!("../tests/fixtures/self_call_one_event.json");

        assert_fixture_events(body, 0, &[fixture_payload(300)]);
    }

    // devnet slot 528165374: the event of the last instruction, after 50 memos
    #[test]
    fn real_event_after_memos() {
        let body = include_bytes!("../tests/fixtures/self_call_after_memos.json");

        assert_fixture_events(body, 51, &[fixture_payload(300)]);
    }

    // devnet slot 528165563: eight events of 200 bytes from one instruction
    #[test]
    fn real_eight_events() {
        let body = include_bytes!("../tests/fixtures/self_call_eight_events.json");

        assert_fixture_events(body, 1, &vec![fixture_payload(200); 8]);
    }

    // devnet slot 528165307, a version 1 transaction of another project: a
    // call two levels down follows its caller, with a stack height on each
    #[test]
    fn real_nested_calls() {
        let caller: Address = "pytd2yyk641x7ak7mkaasSJVXh6YYZnC7wTmtgAyxPt"
            .parse()
            .expect("caller id");
        let callee: Address = "11111111111111111111111111111111".parse().expect("callee id");
        // First data byte of the transfer the caller makes
        let transfer_tag = 2;
        let tx = fixture_transaction(include_bytes!("../tests/fixtures/nested_calls.json"));
        let keys = tx.get_account_keys();
        let meta = tx.meta.as_ref().expect("meta");
        let sets = meta.inner_instructions.as_deref().expect("inner instructions");

        assert_eq!(sets.len(), 13);
        for set in sets {
            assert_eq!(set.instructions.len(), 2);
            assert_eq!(keys[usize::from(set.instructions[0].program_id_index)], caller);
            assert_eq!(set.instructions[0].stack_height, Some(2));
            assert_eq!(keys[usize::from(set.instructions[1].program_id_index)], callee);
            assert_eq!(set.instructions[1].stack_height, Some(3));
        }

        // Read for the caller, it is 13 instructions reached by CPI with no
        // event. Read for the callee with the transfer as its event, every
        // event sits under another program.
        let reached = pair_events(&tx, &keys, caller, 0xFF).expect("calls pair");
        let orphaned = pair_events(&tx, &keys, callee, transfer_tag);

        assert_eq!(reached.len(), 13);
        assert!(matches!(orphaned, Err(ParseError::OrphanEvent)));
    }

    // Non-JSON response bodies map to RpcError::Deserialization.
    #[test]
    fn garbage_body_deser_error() {
        assert!(matches!(
            decode_block_response(b"not json"),
            Err(RpcError::Deserialization(_))
        ));
    }

    // convert_error maps structured Solana TransactionError variants.
    #[test]
    fn convert_structured_tx_error() {
        let tx_error = TransactionError::InstructionError(
            1,
            InstructionError::Custom(0x12),
        );
        let error = ClientError::from(ClientErrorKind::TransactionError(tx_error));

        let converted = SolanaRpc::convert_error(error);

        match converted {
            RpcError::Transaction {
                err,
                message,
                simulated,
                ..
            } => {
                assert_eq!(
                    err,
                    Some(TransactionError::InstructionError(
                        1,
                        InstructionError::Custom(0x12),
                    ))
                );
                assert!(!simulated, "on-chain TransactionError must not be marked simulated");
                assert!(message.contains("Error processing Instruction 1"));
                assert!(message.contains("custom program error: 0x12"));
            }
            other => panic!("expected transaction error, got {other:?}"),
        }
    }

    // convert_error marks preflight simulation failures as simulated: true.
    #[test]
    fn convert_preflight_simulation_error_marks_simulated() {
        let tx_error = TransactionError::InstructionError(
            0,
            InstructionError::Custom(0x22),
        );
        let preflight = ClientError::from(ClientErrorKind::RpcError(
            SolanaRpcError::RpcResponseError {
                code: -32002,
                message: "Transaction simulation failed: Error processing Instruction 0".into(),
                data: RpcResponseErrorData::SendTransactionPreflightFailure(
                    RpcSimulateTransactionResult {
                        err: Some(tx_error.clone().into()),
                        logs: Some(vec![]),
                        accounts: None,
                        units_consumed: Some(1_000),
                        return_data: None,
                        inner_instructions: None,
                        replacement_blockhash: None,
                        loaded_accounts_data_size: None,
                        fee: None,
                        pre_balances: None,
                        post_balances: None,
                        pre_token_balances: None,
                        post_token_balances: None,
                        loaded_addresses: None,
                    },
                ),
            },
        ));
        let converted = SolanaRpc::convert_error(preflight);
        assert!(matches!(
            converted,
            RpcError::Transaction {
                err: Some(ref e),
                simulated: true,
                ..
            } if *e == tx_error
        ));

        let flattened_sim = ClientError::from(ClientErrorKind::RpcError(
            SolanaRpcError::RpcResponseError {
                code: -32002,
                message: "Transaction simulation failed: insufficient funds".into(),
                data: RpcResponseErrorData::Empty,
            },
        ));
        let converted = SolanaRpc::convert_error(flattened_sim);
        assert!(matches!(
            converted,
            RpcError::Transaction {
                err: None,
                simulated: true,
                ..
            }
        ));
    }

    // convert_transaction_error does not treat unsupported transaction version as not found.
    #[test]
    fn convert_transaction_error_version_unsupported_is_request_error() {
        let txid = Txid::default();
        let unsupported = ClientError::from(ClientErrorKind::RpcError(
            SolanaRpcError::RpcResponseError {
                code: -32015,
                message: "Transaction version not supported".into(),
                data: RpcResponseErrorData::Empty,
            },
        ));

        let converted = SolanaRpc::convert_transaction_error(unsupported, txid);
        assert!(
            matches!(converted, RpcError::Request(_)),
            "expected Request error, got {converted:?}"
        );
        assert!(!converted.is_retriable());

        let not_found = ClientError::from(ClientErrorKind::RpcError(
            SolanaRpcError::RpcResponseError {
                code: -32004,
                message: "Transaction not found".into(),
                data: RpcResponseErrorData::Empty,
            },
        ));
        assert!(matches!(
            SolanaRpc::convert_transaction_error(not_found, txid),
            RpcError::TransactionNotFound(id) if id == txid
        ));
    }

    // MissingTxMetadata fails fast on a 1-endpoint client, and fails over once per untried endpoint on multi-endpoint clients.
    #[tokio::test]
    async fn missing_tx_metadata_single_and_multi_endpoint_failover() {
        // 1-endpoint client fails fast on attempt 1.
        let single = client_at(vec!["http://127.0.0.1:1".into()]);
        let single_calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = single_calls.clone();
        let err = single
            .with_retry_at("getTransaction", move |_idx| {
                let calls = calls_ref.clone();
                async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Err::<u64, _>(RpcError::MissingTxMetadata)
                }
            })
            .await
            .expect_err("single endpoint must fail immediately");
        assert!(matches!(err, RpcError::MissingTxMetadata));
        assert_eq!(single_calls.load(Ordering::Relaxed), 1);

        // 2-endpoint client rotates from endpoint 0 to endpoint 1 and succeeds if endpoint 1 succeeds.
        let dual_ok = client_at(vec![
            "http://127.0.0.1:1".into(),
            "http://127.0.0.1:2".into(),
        ]);
        let visited_ok = Arc::new(Mutex::new(Vec::new()));
        let visited_ref = visited_ok.clone();
        let value = dual_ok
            .with_retry_at("getTransaction", move |idx| {
                let visited = visited_ref.clone();
                async move {
                    visited.lock().unwrap().push(idx);
                    if idx == 0 {
                        Err(RpcError::MissingTxMetadata)
                    } else {
                        Ok(42u64)
                    }
                }
            })
            .await
            .expect("second endpoint should succeed");
        assert_eq!(value, 42);
        assert_eq!(*visited_ok.lock().unwrap(), vec![0, 1]);

        // 2-endpoint client stops after trying each endpoint once when both lack metadata.
        let dual_fail = client_at(vec![
            "http://127.0.0.1:1".into(),
            "http://127.0.0.1:2".into(),
        ]);
        let visited_fail = Arc::new(Mutex::new(Vec::new()));
        let visited_ref = visited_fail.clone();
        let err = dual_fail
            .with_retry_at("getTransaction", move |idx| {
                let visited = visited_ref.clone();
                async move {
                    visited.lock().unwrap().push(idx);
                    Err::<u64, _>(RpcError::MissingTxMetadata)
                }
            })
            .await
            .expect_err("all endpoints missing metadata must fail");
        assert!(matches!(err, RpcError::MissingTxMetadata));
        assert_eq!(*visited_fail.lock().unwrap(), vec![0, 1]);
    }

    // convert_error preserves BlockhashNotFound as BlockhashExpired.
    #[test]
    fn convert_blockhash_expired() {
        let error = ClientError::from(ClientErrorKind::TransactionError(
            TransactionError::BlockhashNotFound,
        ));

        let converted = SolanaRpc::convert_error(error);

        assert!(matches!(converted, RpcError::BlockhashExpired));
    }

    /// Build a sample V2 wire transaction carrying an ML-DSA-44 typed signature
    fn sample_v2_wire_transaction() -> (WireTransaction, Txid) {
        use solana_instruction::Instruction;
        use solana_message::v1::{Message as V1Message, TransactionConfig};
        use tape_tx_v2::{TypedSignature, V2Transaction};

        let payer = Pubkey::new_unique();
        let program = Pubkey::new_unique();
        let ix = Instruction::new_with_bytes(program, &[0xde, 0xad, 0xbe, 0xef], vec![]);
        let message = V1Message::try_compile_with_config(
            &payer,
            &[ix],
            Hash::new_unique(),
            TransactionConfig::empty().with_compute_unit_limit(200_000),
        )
        .expect("compile v1 message");
        let sig = TypedSignature::try_ml_dsa_44(252, vec![0xaa; 1312], vec![0xbb; 2420])
            .expect("valid ml-dsa-44 signature");
        let v2_tx = V2Transaction::try_from_parts(message, vec![sig]).expect("build v2 tx");
        let txid = v2_tx.txid().expect("v2 txid");
        (WireTransaction::from(v2_tx), txid)
    }

    // send_wire_transaction posts base64 V2 wire bytes and parses a 64-char hex txid response
    #[tokio::test]
    async fn send_wire_v2_parses_hex_txid() {
        let (wire_tx, expected_txid) = sample_v2_wire_transaction();
        let expected_hex = expected_txid.to_string();
        assert_eq!(expected_hex.len(), 64);

        let reply_hex = expected_hex.clone();
        let mock = MockEndpoint::start(move |method: &str| match method {
            "sendTransaction" => serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": reply_hex,
            }),
            _ => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": null }),
        })
        .await;
        let client = client_for(&[&mock], EndpointStrategy::PreferPrimary);

        let txid = client
            .send_wire_transaction(&wire_tx)
            .await
            .expect("v2 wire send succeeds");

        assert_eq!(txid, expected_txid);
        let requests = mock.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["method"], "sendTransaction");
        assert_eq!(requests[0]["params"][0], wire_tx.to_base64().expect("base64"));
        assert_eq!(requests[0]["params"][1]["encoding"], "base64");
        assert_eq!(requests[0]["params"][1]["skipPreflight"], false);
    }

    // send_and_confirm_wire_transaction accepts a 64-char hex txid and confirms via index_key
    #[tokio::test]
    async fn send_and_confirm_wire_v2_confirms() {
        let (wire_tx, expected_txid) = sample_v2_wire_transaction();
        let reply_hex = expected_txid.to_string();
        let mock = MockEndpoint::start(move |method: &str| match method {
            "sendTransaction" => serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": reply_hex,
            }),
            "getBlockHeight" => serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": 500,
            }),
            "getSignatureStatuses" => serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": {
                    "context": { "slot": 100 },
                    "value": [{
                        "slot": 100,
                        "confirmations": null,
                        "err": null,
                        "status": { "Ok": null },
                        "confirmationStatus": "confirmed",
                    }]
                }
            }),
            _ => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": null }),
        })
        .await;
        let client = client_for(&[&mock], EndpointStrategy::PreferPrimary);

        let confirmed = client
            .send_and_confirm_wire_transaction(
                &wire_tx,
                LAST_VALID,
                CommitmentLevel::Confirmed,
                true,
            )
            .await
            .expect("v2 send and confirm succeeds");

        assert_eq!(confirmed, expected_txid);
        let requests = mock.requests();
        assert_eq!(requests[0]["method"], "sendTransaction");
        assert_eq!(requests[0]["params"][1]["skipPreflight"], true);
        let status_req = requests
            .iter()
            .find(|req| req["method"] == "getSignatureStatuses")
            .expect("getSignatureStatuses was called");
        assert_eq!(
            status_req["params"][0][0],
            Signature::from(expected_txid.to_bytes()).to_string()
        );
    }

    // simulate_wire_transaction posts base64 V2 wire bytes and parses unitsConsumed and err
    #[tokio::test]
    async fn simulate_wire_v2_parses_units_and_err() {
        let (wire_tx, _) = sample_v2_wire_transaction();

        let ok_mock = MockEndpoint::start(|method: &str| match method {
            "simulateTransaction" => serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": {
                    "context": { "slot": 42 },
                    "value": {
                        "err": null,
                        "logs": ["Program log: ok"],
                        "accounts": null,
                        "unitsConsumed": 48_123,
                    }
                }
            }),
            _ => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": null }),
        })
        .await;
        let ok_client = client_for(&[&ok_mock], EndpointStrategy::PreferPrimary);

        let sim_ok = ok_client
            .simulate_wire_transaction(&wire_tx)
            .await
            .expect("v2 simulation succeeds");
        assert!(sim_ok.err.is_none());
        assert_eq!(sim_ok.units_consumed, Some(48_123));

        let req = &ok_mock.requests()[0];
        assert_eq!(req["method"], "simulateTransaction");
        assert_eq!(req["params"][0], wire_tx.to_base64().expect("base64"));
        assert_eq!(req["params"][1]["encoding"], "base64");
        assert_eq!(req["params"][1]["sigVerify"], false);
        assert_eq!(req["params"][1]["replaceRecentBlockhash"], true);
        assert_eq!(req["params"][1]["commitment"], "confirmed");

        let err_mock = MockEndpoint::start(|method: &str| match method {
            "simulateTransaction" => serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": {
                    "context": { "slot": 43 },
                    "value": {
                        "err": { "InstructionError": [0, { "Custom": 77 }] },
                        "logs": [],
                        "accounts": null,
                        "unitsConsumed": 12_345,
                    }
                }
            }),
            _ => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": null }),
        })
        .await;
        let err_client = client_for(&[&err_mock], EndpointStrategy::PreferPrimary);

        let sim_err = err_client
            .simulate_wire_transaction(&wire_tx)
            .await
            .expect("failed simulation still returns SimulationResult");
        assert_eq!(
            sim_err.err,
            Some(TransactionError::InstructionError(0, InstructionError::Custom(77)))
        );
        assert_eq!(sim_err.units_consumed, Some(12_345));
    }

    // tapesvm_send_wire_transactions settles replayed V2 transactions via WireTransaction::txid()
    #[tokio::test]
    async fn tapesvm_wire_batch_settles_replayed_v2() {
        let (wire_tx, expected_txid) = sample_v2_wire_transaction();
        let landed = serde_json::json!({
            "slot": 100,
            "confirmations": serde_json::Value::Null,
            "err": serde_json::Value::Null,
            "status": { "Ok": serde_json::Value::Null },
            "confirmationStatus": "confirmed",
        });
        let batch = already_processed_batch();
        let member = MockEndpoint::start(move |method: &str| match method {
            "sendTransaction" => batch.clone(),
            other => replaying_member(landed.clone())(other),
        })
        .await;
        let client = client_for(&[&member], EndpointStrategy::PreferPrimary);

        let sent = client
            .tapesvm_send_wire_transactions(&[wire_tx])
            .await
            .expect("v2 batch answered");

        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].as_ref().ok(), Some(&expected_txid));
    }

    // get_block and get_transaction send maxSupportedTransactionVersion: 2 on the wire
    #[tokio::test]
    async fn get_block_and_get_transaction_send_version_2() {
        let (wire_tx, v2_txid) = sample_v2_wire_transaction();
        let v2_b64 = wire_tx.to_base64().expect("v2 base64");
        let mock = MockEndpoint::start(move |method: &str| match method {
            "getBlock" => serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": {
                    "blockhash": "abc",
                    "previousBlockhash": "def",
                    "parentSlot": 10,
                    "blockTime": 1_700_000_000,
                    "transactions": [{
                        "transaction": [v2_b64, "base64"],
                        "meta": { "err": null }
                    }]
                }
            }),
            "getTransaction" => serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": {
                    "slot": 11,
                    "blockTime": 1_700_000_000,
                    "version": 2,
                    "transaction": [v2_b64, "base64"],
                    "meta": {
                        "err": null,
                        "status": { "Ok": null },
                        "fee": 5000,
                        "preBalances": [100],
                        "postBalances": [95],
                        "innerInstructions": [],
                        "logMessages": [],
                        "preTokenBalances": [],
                        "postTokenBalances": [],
                        "rewards": []
                    }
                }
            }),
            _ => serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": null }),
        })
        .await;
        let client = client_for(&[&mock], EndpointStrategy::PreferPrimary);

        let block = client.get_block(11).await.expect("get_block decodes v2");
        let txs = block.transactions.expect("block has tx");
        assert_eq!(txs[0].transaction.txid, Some(v2_txid));

        let fetched = client
            .get_transaction(&v2_txid)
            .await
            .expect("get_transaction decodes v2");
        assert_eq!(fetched.slot, 11);
        let decoded = Transaction::try_from(fetched.transaction).expect("replay decodes v2 tx");
        assert_eq!(decoded.transaction.txid, Some(v2_txid));

        let requests = mock.requests();
        assert_eq!(requests[0]["method"], "getBlock");
        assert_eq!(requests[0]["params"][1]["maxSupportedTransactionVersion"], 2);
        assert_eq!(requests[1]["method"], "getTransaction");
        assert_eq!(requests[1]["params"][1]["maxSupportedTransactionVersion"], 2);
        assert_eq!(requests[1]["params"][1]["encoding"], "base64");
    }

    // get_transaction returns MissingTxMetadata when innerInstructions is omitted, failing fast on 1 endpoint and failing over on 2.
    #[tokio::test]
    async fn get_transaction_missing_inner_instructions_fails_over() {
        let (wire_v2, v2_txid) = sample_v2_wire_transaction();
        let v2_b64 = wire_v2.to_base64().expect("encode v2 base64");

        let stripped_b64 = v2_b64.clone();
        let stripped_mock = MockEndpoint::start(move |_| serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "slot": 11,
                "blockTime": 1_700_000_000,
                "version": 2,
                "transaction": [stripped_b64, "base64"],
                "meta": {
                    "err": null,
                    "status": { "Ok": null },
                    "fee": 5000,
                    "preBalances": [100],
                    "postBalances": [95],
                    "innerInstructions": null,
                    "logMessages": [],
                    "preTokenBalances": [],
                    "postTokenBalances": [],
                    "rewards": []
                }
            }
        }))
        .await;

        let full_b64 = v2_b64;
        let full_mock = MockEndpoint::start(move |_| serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "slot": 11,
                "blockTime": 1_700_000_000,
                "version": 2,
                "transaction": [full_b64, "base64"],
                "meta": {
                    "err": null,
                    "status": { "Ok": null },
                    "fee": 5000,
                    "preBalances": [100],
                    "postBalances": [95],
                    "innerInstructions": [],
                    "logMessages": [],
                    "preTokenBalances": [],
                    "postTokenBalances": [],
                    "rewards": []
                }
            }
        }))
        .await;

        // Single endpoint lacking innerInstructions fails immediately with MissingTxMetadata.
        let single = client_for(&[&stripped_mock], EndpointStrategy::PreferPrimary);
        let err = single
            .get_transaction(&v2_txid)
            .await
            .expect_err("missing innerInstructions must fail");
        assert!(matches!(err, RpcError::MissingTxMetadata));
        assert_eq!(stripped_mock.requests().len(), 1);

        // Two endpoints: primary lacks innerInstructions, backup has them -> fails over and succeeds.
        let dual = client_for(&[&stripped_mock, &full_mock], EndpointStrategy::PreferPrimary);
        let fetched = dual
            .get_transaction(&v2_txid)
            .await
            .expect("should fail over to endpoint with innerInstructions");
        assert_eq!(fetched.slot, 11);
        assert_eq!(stripped_mock.requests().len(), 2);
        assert_eq!(full_mock.requests().len(), 1);
    }
}
