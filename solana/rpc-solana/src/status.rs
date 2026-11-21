//! Signature status polls shared by every transaction waiting on confirmation

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use solana_client::client_error::Result as ClientResult;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_commitment_config::CommitmentConfig;
use solana_signature::Signature;
use solana_transaction::TransactionError;
use solana_transaction_status::TransactionStatus;
use tape_core::types::BlockHeight;

/// getSignatureStatuses answers at most this many signatures per call
const MAX_SIGNATURES_PER_CALL: usize = 256;

/// A poll that started this close before a waiter was due still answers it
const DUE_GRACE: Duration = Duration::from_millis(1);

/// One poll in this many reads the finalized height, to stay under the public RPC's per-caller limit
const HEIGHT_EVERY: u64 = 10;

/// How a waited transaction ended
#[derive(Debug, PartialEq, Eq)]
pub enum Waited {
    /// It reached the commitment, and this is how it executed
    Landed(Result<(), TransactionError>),
    /// The chain finalized past its last valid block height and it never landed
    Expired,
}

/// One waited signature and the last poll that answered it
struct Waiter {
    waits: usize,
    answer: Option<Answer>,
}

/// What one poll read for a signature
#[derive(Clone)]
struct Answer {
    started: Instant,
    status: Option<TransactionStatus>,
    finalized: Option<BlockHeight>,
}

/// Polls every signature in flight on one client with a single call per tick
pub struct StatusBatch {
    waiters: Mutex<HashMap<Signature, Waiter>>,
    /// Polls take turns and count themselves
    poll: tokio::sync::Mutex<u64>,
    origin: Instant,
}

/// Keeps a signature in the batch until its wait ends or is dropped
struct Registration<'batch> {
    batch: &'batch StatusBatch,
    signature: Signature,
}

impl StatusBatch {
    /// An empty batch
    pub fn new() -> Self {
        Self {
            waiters: Mutex::new(HashMap::new()),
            poll: tokio::sync::Mutex::new(0),
            origin: Instant::now(),
        }
    }

    /// Wait until `signature` reaches `commitment` or expires, probing on the ramp and then on the shared `steady` ms grid
    pub async fn wait(
        &self,
        client: &RpcClient,
        signature: Signature,
        last_valid_block_height: BlockHeight,
        commitment: CommitmentConfig,
        ramp: &[u64],
        steady: u64,
    ) -> ClientResult<Waited> {
        let _registration = self.register(signature);
        let mut due = Instant::now();
        let mut probe = 0usize;
        loop {
            let answer = self.probe(client, signature, due).await?;
            if let Some(waited) = answer.outcome(commitment, last_valid_block_height) {
                return Ok(waited);
            }
            // Waiters past the ramp share one grid, so one of them polls for all.
            due = match ramp.get(probe) {
                Some(ms) => Instant::now() + Duration::from_millis(*ms),
                None => self.next_tick(steady),
            };
            probe += 1;
            tokio::time::sleep_until(due.into()).await;
        }
    }

    fn register(&self, signature: Signature) -> Registration<'_> {
        let mut waiters = self.lock();
        let waiter = waiters.entry(signature).or_insert(Waiter {
            waits: 0,
            answer: None,
        });
        waiter.waits += 1;
        Registration { batch: self, signature }
    }

    fn deregister(&self, signature: &Signature) {
        let mut waiters = self.lock();
        let Some(waiter) = waiters.get_mut(signature) else {
            return;
        };
        waiter.waits -= 1;
        if waiter.waits == 0 {
            waiters.remove(signature);
        }
    }

    /// Answer from the latest poll, polling every waiter when none has run since `due`
    async fn probe(
        &self,
        client: &RpcClient,
        signature: Signature,
        due: Instant,
    ) -> ClientResult<Answer> {
        let mut polls = self.poll.lock().await;
        if let Some(answer) = self.answer_since(&signature, due) {
            return Ok(answer);
        }

        let reads_height = *polls % HEIGHT_EVERY == 0;
        *polls += 1;
        let started = Instant::now();
        // The height is read before the statuses on the same client, so an
        // empty status paired with it proves that every block that could hold
        // the transaction was final. A failed read only holds a wait open.
        let mut finalized = None;
        if reads_height {
            let read = client
                .get_block_height_with_commitment(CommitmentConfig::finalized())
                .await;
            finalized = read.ok().map(BlockHeight);
        }
        let signatures: Vec<Signature> = self.lock().keys().copied().collect();
        let mut statuses = Vec::with_capacity(signatures.len());

        for chunk in signatures.chunks(MAX_SIGNATURES_PER_CALL) {
            statuses.extend(client.get_signature_statuses_with_history(chunk).await?.value);
        }

        let mut waiters = self.lock();
        // A signature the reply left out gets no height, so it never expires
        let mut own = Answer {
            started,
            status: None,
            finalized: None,
        };
        for (polled, status) in signatures.iter().zip(statuses) {
            let answer = Answer {
                started,
                status,
                finalized,
            };
            if *polled == signature {
                own = answer.clone();
            }
            if let Some(waiter) = waiters.get_mut(polled) {
                waiter.answer = Some(answer);
            }
        }
        Ok(own)
    }

    fn answer_since(&self, signature: &Signature, due: Instant) -> Option<Answer> {
        let waiters = self.lock();
        let answer = waiters.get(signature)?.answer.as_ref()?;
        (answer.started + DUE_GRACE >= due).then(|| answer.clone())
    }

    fn next_tick(&self, steady: u64) -> Instant {
        let steady = steady.max(1);
        let elapsed = self.origin.elapsed().as_millis() as u64;
        self.origin + Duration::from_millis(elapsed - elapsed % steady + steady)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<Signature, Waiter>> {
        self.waiters.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Default for StatusBatch {
    fn default() -> Self {
        Self::new()
    }
}

impl Answer {
    /// How the wait ends on this answer, or None while it goes on
    ///
    /// Only an empty status expires a wait. A status below the commitment
    /// means the transaction landed, however far the chain has moved on.
    fn outcome(
        &self,
        commitment: CommitmentConfig,
        last_valid_block_height: BlockHeight,
    ) -> Option<Waited> {
        match &self.status {
            Some(status) => status
                .satisfies_commitment(commitment)
                .then(|| Waited::Landed(status.status.clone())),
            None => self
                .finalized
                .is_some_and(|height| height > last_valid_block_height)
                .then_some(Waited::Expired),
        }
    }
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.batch.deregister(&self.signature);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    use async_trait::async_trait;
    use serde_json::{json, Value};
    use solana_client::client_error::{ClientErrorKind, Result as SenderResult};
    use solana_client::rpc_client::RpcClientConfig;
    use solana_client::rpc_request::RpcRequest;
    use solana_client::rpc_sender::{RpcSender, RpcTransportStats};

    use super::*;

    const RAMP: [u64; 4] = [5, 15, 50, 130];
    const STEADY: u64 = 200;
    const IN_FLIGHT: usize = 16;
    const ROUND_TRIP: Duration = Duration::from_millis(2);
    const LAST_VALID: BlockHeight = BlockHeight(1_000);
    /// Several polls run in this long
    const OPEN: Duration = Duration::from_millis(600);
    /// Never, for the length of a test
    const NEVER: Duration = Duration::from_secs(3_600);

    /// Answers every height read with `height`, and every status call with `pending` until `confirm_at`
    struct CountingSender {
        polls: Arc<AtomicUsize>,
        reads: Arc<AtomicUsize>,
        /// None fails every height read
        height: Option<BlockHeight>,
        pending: Value,
        confirm_at: Instant,
    }

    #[async_trait]
    impl RpcSender for CountingSender {
        async fn send(&self, request: RpcRequest, params: Value) -> SenderResult<Value> {
            tokio::time::sleep(ROUND_TRIP).await;
            if request == RpcRequest::GetBlockHeight {
                assert_eq!(params[0]["commitment"], "finalized");
                self.reads.fetch_add(1, Ordering::SeqCst);
                let height = self.height.ok_or(ClientErrorKind::Custom("height unavailable".into()))?;
                return Ok(json!(height.as_u64()));
            }

            assert_eq!(request, RpcRequest::GetSignatureStatuses);
            self.polls.fetch_add(1, Ordering::SeqCst);
            let count = params[0].as_array().expect("signature list").len();
            let status = match Instant::now() >= self.confirm_at {
                true => status("finalized"),
                false => self.pending.clone(),
            };
            Ok(json!({"context": {"slot": 1}, "value": vec![status; count]}))
        }

        fn get_transport_stats(&self) -> RpcTransportStats {
            RpcTransportStats::default()
        }

        fn url(&self) -> String {
            "counting".into()
        }
    }

    /// A clean status at this confirmation level
    fn status(confirmation: &str) -> Value {
        json!({
            "slot": 1,
            "confirmations": null,
            "status": {"Ok": null},
            "err": null,
            "confirmationStatus": confirmation,
        })
    }

    /// A chain finalized at `height` that holds `pending` for `confirm_after`
    fn chain(height: Option<BlockHeight>, pending: Value, confirm_after: Duration) -> CountingSender {
        CountingSender {
            polls: Arc::new(AtomicUsize::new(0)),
            reads: Arc::new(AtomicUsize::new(0)),
            height,
            pending,
            confirm_at: Instant::now() + confirm_after,
        }
    }

    fn client(sender: CountingSender) -> Arc<RpcClient> {
        let config = RpcClientConfig::with_commitment(CommitmentConfig::confirmed());
        Arc::new(RpcClient::new_sender(sender, config))
    }

    /// Wait at confirmed on a transaction whose last valid height is `LAST_VALID`
    async fn wait(batch: &StatusBatch, client: &RpcClient, signature: Signature) -> ClientResult<Waited> {
        let commitment = CommitmentConfig::confirmed();
        batch
            .wait(client, signature, LAST_VALID, commitment, &RAMP, STEADY)
            .await
    }

    /// Whether a lone wait on this chain is still going after `OPEN`
    async fn is_open(height: Option<BlockHeight>, pending: Value) -> bool {
        let client = client(chain(height, pending, NEVER));
        let batch = StatusBatch::new();

        let waited = tokio::time::timeout(OPEN, wait(&batch, &client, Signature::from([1; 64]))).await;

        waited.is_err()
    }

    // many transactions in flight share one status call per tick, and one poll in ten reads the height
    #[tokio::test]
    async fn one_call_per_tick() {
        let sender = chain(Some(LAST_VALID), Value::Null, Duration::from_millis(300));
        let polls = sender.polls.clone();
        let reads = sender.reads.clone();
        let client = client(sender);
        let batch = Arc::new(StatusBatch::new());

        let mut waits = Vec::new();
        for index in 0..IN_FLIGHT {
            let signature = Signature::from([index as u8 + 1; 64]);
            let client = client.clone();
            let batch = batch.clone();
            waits.push(tokio::spawn(async move { wait(&batch, &client, signature).await }));
        }
        for wait in waits {
            let waited = wait.await.expect("wait task").expect("status call");
            assert_eq!(waited, Waited::Landed(Ok(())));
        }

        let polls = polls.load(Ordering::SeqCst);
        assert!(polls < IN_FLIGHT, "{polls} status calls");
        assert_eq!(reads.load(Ordering::SeqCst), polls.div_ceil(HEIGHT_EVERY as usize));
    }

    // an empty status with a finalized height past the last valid height ends expired
    #[tokio::test]
    async fn dropped_expires() {
        let client = client(chain(Some(LAST_VALID.next()), Value::Null, NEVER));
        let batch = StatusBatch::new();

        let waited = wait(&batch, &client, Signature::from([1; 64])).await;

        assert_eq!(waited.expect("status call"), Waited::Expired);
    }

    // a finalized height equal to the last valid height keeps the wait open
    #[tokio::test]
    async fn equal_height() {
        assert!(is_open(Some(LAST_VALID), Value::Null).await);
    }

    // a status below the commitment keeps the wait open, however far the chain has moved on
    #[tokio::test]
    async fn processed_waits() {
        assert!(is_open(Some(LAST_VALID.next()), status("processed")).await);
    }

    // a failed height read neither ends nor fails the wait
    #[tokio::test]
    async fn failed_height() {
        assert!(is_open(None, Value::Null).await);
    }
}
