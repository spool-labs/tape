use std::future::Future;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use tape_rpc::{InstructionError, RpcError, looks_like_transaction_error};
use tape_rpc_client::parse_tape_error;
use tape_api::errors::{TapeError, is_account_state_pending_error};
use tape_crypto::tx::Txid;
use tape_retry::{Backoff, backoff_or_cancel};

use crate::core::ingest::IngestBus;

/// Block until the next state update or cancellation, for retries whose
/// precondition only flips when a new block is ingested. Returns true when the
/// task should stop (cancelled, or the state channel closed).
pub async fn wait_for_state_change<State>(
    state_rx: &mut watch::Receiver<State>,
    cancel: &CancellationToken,
) -> bool {
    // Both branches are cancellation-safe: neither leaves partial state behind.
    tokio::select! {
        _ = cancel.cancelled() => true,
        changed = state_rx.changed() => changed.is_err(),
    }
}

/// Spawn a detached consensus submit into the given slot, unless a submit of
/// that kind is still in flight. A finished handle is left in place and the next
/// call overwrites it, so a failed submit is naturally re-driven on the next
/// block or heartbeat. This keeps the submit off the manager event loop while
/// still deduping the per-block and per-heartbeat re-fire.
pub fn spawn_guarded<F>(slot: &mut Option<JoinHandle<()>>, task: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    if slot.as_ref().is_some_and(|handle| !handle.is_finished()) {
        return;
    }
    *slot = Some(tokio::spawn(task.in_current_span()));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxRejectionKind {
    /// A transaction raced with local state propagation and should be retried
    /// after the node observes the newer on-chain state.
    KnownStaleState,
    /// Another node already created or finalized the same on-chain state.
    KnownContention,
    /// On-chain program returned a typed TapeError.
    Program(TapeError),
    /// Transaction execution failed, but the error was not recognized.
    UnknownExecution,
    /// RPC/transport failure before transaction execution completed.
    Transport,
}

/// Outcome of a Solana transaction submission attempt.
pub enum TxOutcome {
    /// Transaction confirmed on chain.
    Confirmed(Txid),
    /// Transaction was rejected or failed before confirmation.
    Rejected {
        kind: TxRejectionKind,
        err: RpcError,
    },
    /// Submit was refused because the local block ingestor is not caught up
    /// to the finalized dispatch edge. The submit future was never polled.
    SkippedStale,
}

/// Classify the result of `rpc.send_instructions()`.
///
/// Parses program errors from the RPC error string, and separates expected
/// contention/stale-state rejections from true transport failures.
pub fn classify_tx(result: Result<Txid, RpcError>) -> TxOutcome {
    match result {
        Ok(sig) => TxOutcome::Confirmed(sig),
        Err(err) => TxOutcome::Rejected {
            kind: classify_rejection(&err),
            err,
        },
    }
}

pub fn classify_rejection(err: &RpcError) -> TxRejectionKind {
    if let Some(tape_err) = parse_tape_error(err) {
        return TxRejectionKind::Program(tape_err);
    }

    if let Some(kind) = classify_instruction_error(err) {
        return kind;
    }

    let Some(msg) = transaction_error_message(err) else {
        return TxRejectionKind::Transport;
    };

    if is_known_contention_error(msg) {
        return TxRejectionKind::KnownContention;
    }

    if is_known_stale_state_error(msg) || is_account_state_pending_error(msg) {
        return TxRejectionKind::KnownStaleState;
    }

    TxRejectionKind::UnknownExecution
}

/// Classify from the structured runtime error when the RPC reported one.
/// Message matching below stays as the fallback for proxies that flatten
/// errors into text, and for conditions only visible in program logs.
fn classify_instruction_error(err: &RpcError) -> Option<TxRejectionKind> {
    match err.instruction_error()? {
        InstructionError::AccountAlreadyInitialized => Some(TxRejectionKind::KnownContention),
        InstructionError::UninitializedAccount
        | InstructionError::InvalidAccountData
        | InstructionError::InvalidAccountOwner => Some(TxRejectionKind::KnownStaleState),
        _ => None,
    }
}

fn transaction_error_message(err: &RpcError) -> Option<&str> {
    match err {
        RpcError::Transaction { message, .. } => Some(message),
        RpcError::Request(msg) if looks_like_transaction_error(msg) => Some(msg),
        _ => None,
    }
}

fn is_known_contention_error(msg: &str) -> bool {
    let msg = msg.to_ascii_lowercase();
    msg.contains("accountalreadyinitialized")
        || msg.contains("already initialized")
        || msg.contains("requires an uninitialized account")
}

fn is_known_stale_state_error(msg: &str) -> bool {
    let msg = msg.to_ascii_lowercase();
    msg.contains("account has invalid address")
        || msg.contains("invalid account data")
        || msg.contains("invalid account owner")
        || msg.contains("accountnotinitialized")
        || msg.contains("could not find account")
}

/// Funnel every protocol-changing transaction through here. If the
/// ingestor is not caught up to the finalized dispatch edge, the submit
/// future is dropped without being polled and the outcome is skipped-stale.
/// Otherwise the future is awaited and its result classified. The action label
/// makes the burn observable per submitter and outcome.
pub async fn submit_if_at_tip<F>(ingest: &IngestBus, action: &'static str, submit: F) -> TxOutcome
where
    F: Future<Output = Result<Txid, RpcError>>,
{
    let outcome = if ingest.is_at_tip() {
        classify_tx(submit.await)
    } else {
        TxOutcome::SkippedStale
    };
    record_lifecycle_tx(action, outcome.metric_label(), outcome.sent_label());
    outcome
}

/// How a looping task should pace its next retry after a rejection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryPace {
    /// The precondition flips on a specific new block; wait for the next state change.
    StateChange,
    /// A transient condition (stale view, contention, transport) that clears over
    /// several blocks with no single observable signal; back off rather than fire
    /// on every block.
    Backoff,
}

impl TxOutcome {
    /// Prometheus outcome label for this submission result.
    fn metric_label(&self) -> &'static str {
        match self {
            TxOutcome::Confirmed(_) => "confirmed",
            TxOutcome::SkippedStale => "skipped_stale",
            TxOutcome::Rejected { kind, .. } => match kind {
                TxRejectionKind::KnownContention => "contention",
                TxRejectionKind::KnownStaleState => "stale",
                TxRejectionKind::Program(_) => "program_error",
                TxRejectionKind::UnknownExecution => "unknown",
                TxRejectionKind::Transport => "transport",
            },
        }
    }

    /// Prometheus label for whether this outcome cost a transaction fee. A
    /// rejection the simulation caught never reached the chain, and a submit
    /// refused for stale ingest was never built, so neither was paid for.
    fn sent_label(&self) -> &'static str {
        match self {
            TxOutcome::Confirmed(_) => "true",
            TxOutcome::SkippedStale => "false",
            TxOutcome::Rejected { err, .. } => {
                if err.is_simulated() {
                    "false"
                } else {
                    "true"
                }
            }
        }
    }

    /// Retry pacing for this outcome. A program error flips on a specific,
    /// observable state change, so it waits on state; every other rejection is a
    /// transient view/contention condition that clears over several blocks, so it
    /// backs off instead of resubmitting on every block.
    pub fn retry_pace(&self) -> RetryPace {
        match self {
            TxOutcome::Rejected {
                kind: TxRejectionKind::Program(_),
                ..
            } => RetryPace::StateChange,
            _ => RetryPace::Backoff,
        }
    }
}

/// Wait for the next retry according to the chosen pace, or cancellation.
/// Returns true when the task should stop (cancelled, or the state channel closed).
pub async fn wait_by_pace<State>(
    pace: RetryPace,
    backoff: &mut Backoff,
    state_rx: &mut watch::Receiver<State>,
    cancel: &CancellationToken,
) -> bool {
    match pace {
        RetryPace::StateChange => wait_for_state_change(state_rx, cancel).await,
        RetryPace::Backoff => backoff_or_cancel(backoff, cancel).await,
    }
}

/// Count one lifecycle or consensus transaction submission by action, outcome,
/// and whether it reached the chain and paid a fee.
#[cfg(feature = "metrics")]
fn record_lifecycle_tx(action: &str, outcome: &str, sent: &str) {
    if let Some(counter) = lifecycle_tx_counter() {
        counter.with_label_values(&[action, outcome, sent]).inc();
    }
}

#[cfg(not(feature = "metrics"))]
fn record_lifecycle_tx(_action: &str, _outcome: &str, _sent: &str) {}

/// Lazily build and register the lifecycle transaction counter in the default
/// registry. None if a counter of the same name is already registered, in which
/// case that registration is authoritative.
#[cfg(feature = "metrics")]
fn lifecycle_tx_counter() -> Option<&'static tape_metrics::IntCounterVec> {
    use std::sync::OnceLock;
    static COUNTER: OnceLock<Option<tape_metrics::IntCounterVec>> = OnceLock::new();
    COUNTER
        .get_or_init(|| {
            let counter = tape_metrics::IntCounterVec::new(
                tape_metrics::prometheus::Opts::new(
                    "tape_node_lifecycle_tx_total",
                    "Lifecycle and consensus transaction submissions by action, outcome, and whether they were sent",
                ),
                &["action", "outcome", "sent"],
            )
            .ok()?;
            tape_metrics::prometheus::default_registry()
                .register(Box::new(counter.clone()))
                .ok()?;
            Some(counter)
        })
        .as_ref()
}


#[cfg(test)]
mod tests {
    use super::*;
    use tape_rpc::TransactionError;
    use solana_signature::Signature;
    use std::time::Duration;

    fn test_txid(byte: u8) -> Txid {
        Signature::from([byte; 64]).into()
    }

    fn text_error(message: &str) -> RpcError {
        RpcError::Transaction {
            err: None,
            program: None,
            message: message.to_string(),
            simulated: false,
        }
    }

    #[test]
    fn confirmed() {
        let sig = test_txid(1);
        let outcome = classify_tx(Ok(sig));
        assert!(matches!(outcome, TxOutcome::Confirmed(_)));
    }

    #[test]
    fn program_error() {
        let err = text_error("custom program error: 0x51");
        let outcome = classify_tx(Err(err));
        assert!(matches!(
            outcome,
            TxOutcome::Rejected {
                kind: TxRejectionKind::Program(TapeError::AlreadySynced),
                ..
            }
        ));
    }

    #[test]
    fn pool_accounting_failed_program_error() {
        let err = text_error("custom program error: 0x67");
        let outcome = classify_tx(Err(err));
        assert!(matches!(
            outcome,
            TxOutcome::Rejected {
                kind: TxRejectionKind::Program(TapeError::PoolAccountingFailed),
                ..
            }
        ));
    }

    #[test]
    fn sent_label_separates_free_rejections() {
        let landed = classify_tx(Err(text_error("custom program error: 0x51")));
        assert_eq!(landed.sent_label(), "true");

        let dropped = classify_tx(Err(RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                1,
                InstructionError::AccountAlreadyInitialized,
            )),
            program: None,
            message: "instruction requires an uninitialized account".to_string(),
            simulated: true,
        }));
        assert_eq!(dropped.metric_label(), "contention");
        assert_eq!(dropped.sent_label(), "false");

        assert_eq!(classify_tx(Ok(test_txid(4))).sent_label(), "true");
        assert_eq!(TxOutcome::SkippedStale.sent_label(), "false");
    }

    #[test]
    fn transport_error() {
        let err = RpcError::Timeout(Duration::from_secs(5));
        let outcome = classify_tx(Err(err));
        assert!(matches!(
            outcome,
            TxOutcome::Rejected {
                kind: TxRejectionKind::Transport,
                ..
            }
        ));
    }

    #[test]
    fn unparseable_tx_error() {
        let err = text_error("unknown error 999");
        let outcome = classify_tx(Err(err));
        assert!(matches!(
            outcome,
            TxOutcome::Rejected {
                kind: TxRejectionKind::UnknownExecution,
                ..
            }
        ));
    }

    // AccountAlreadyInitialized is classified as contention.
    #[test]
    fn already_initialized_contention() {
        let err = text_error(
            "Error processing Instruction 1: instruction requires an uninitialized account",
        );
        let outcome = classify_tx(Err(err));
        assert!(matches!(
            outcome,
            TxOutcome::Rejected {
                kind: TxRejectionKind::KnownContention,
                ..
            }
        ));
    }

    #[test]
    fn structured_contention_and_stale_state() {
        let contention = RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                1,
                InstructionError::AccountAlreadyInitialized,
            )),
            program: None,
            message: "Error processing Instruction 1: instruction requires an uninitialized account"
                .to_string(),
            simulated: false,
        };
        assert!(matches!(
            classify_rejection(&contention),
            TxRejectionKind::KnownContention
        ));

        let stale = RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                1,
                InstructionError::InvalidAccountData,
            )),
            program: None,
            message: "Error processing Instruction 1: invalid account data for instruction"
                .to_string(),
            simulated: false,
        };
        assert!(matches!(
            classify_rejection(&stale),
            TxRejectionKind::KnownStaleState
        ));

        let budget = RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                1,
                InstructionError::ComputationalBudgetExceeded,
            )),
            program: None,
            message: "Error processing Instruction 1: Computational budget exceeded".to_string(),
            simulated: false,
        };
        assert!(matches!(
            classify_rejection(&budget),
            TxRejectionKind::UnknownExecution
        ));
    }

    // InvalidAccountData is classified as stale state.
    #[test]
    fn invalid_account_stale_state() {
        let err = text_error(
            "Error processing Instruction 1: invalid account data for instruction",
        );
        let outcome = classify_tx(Err(err));
        assert!(matches!(
            outcome,
            TxOutcome::Rejected {
                kind: TxRejectionKind::KnownStaleState,
                ..
            }
        ));
    }

    // submit_if_at_tip skips submission without polling while catching up.
    #[tokio::test]
    async fn submit_skips_when_catching() {
        let bus = IngestBus::new();
        let polled = std::sync::atomic::AtomicBool::new(false);

        let outcome = submit_if_at_tip(&bus, "test", async {
            polled.store(true, std::sync::atomic::Ordering::Relaxed);
            Ok(test_txid(2))
        })
        .await;

        assert!(matches!(outcome, TxOutcome::SkippedStale));
        assert!(!polled.load(std::sync::atomic::Ordering::Relaxed));
    }

    // submit_if_at_tip runs the transaction when at tip.
    #[tokio::test]
    async fn submit_passes_at_tip() {
        let bus = IngestBus::new();
        bus.publish(crate::core::ingest::IngestState::AtTip);

        let sig = test_txid(3);
        let outcome = submit_if_at_tip(&bus, "test", async move { Ok(sig) }).await;

        assert!(matches!(outcome, TxOutcome::Confirmed(_)));
    }

    // submit_if_at_tip classifies program errors from failed submissions.
    #[tokio::test]
    async fn submit_classifies_program_error() {
        let bus = IngestBus::new();
        bus.publish(crate::core::ingest::IngestState::AtTip);

        let outcome = submit_if_at_tip(&bus, "test", async {
            Err(text_error("custom program error: 0x51"))
        })
        .await;

        assert!(matches!(
            outcome,
            TxOutcome::Rejected {
                kind: TxRejectionKind::Program(TapeError::AlreadySynced),
                ..
            }
        ));
    }
}
