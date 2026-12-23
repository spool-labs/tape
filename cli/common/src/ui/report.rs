//! Shared CLI failure translation and terminal reporting.
//!
//! Walks the typed `std::error::Error::source()` chain to translate on-chain
//! [`TapeError`] codes and [`RpcError`] conditions into concise, actionable
//! messages without stringly-typed guesswork, while keeping `-v` verbose
//! diagnostics 100% lossless.

use std::error::Error as StdError;
use std::time::Duration;

use tape_rpc::{InstructionError, RpcError, TransactionError};

use crate::cluster;
use crate::style;
use crate::tape_error::as_tape_error;
use crate::ui::console::Console;
use crate::ui::failure::Failure;
use crate::ui::format::format_elapsed;

/// Environmental context attached to a CLI failure report.
#[derive(Debug, Clone, Default)]
pub struct ErrorReportContext<'a> {
    pub rpc_endpoints: &'a [String],
    pub gateway_url: Option<&'a str>,
    pub verbose: bool,
}

/// Optional caller-supplied overrides for CLI-specific typed errors
/// (for example, SDK-level peer/upload errors that `tape-cli-common` does not depend on).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ErrorAdvice {
    pub cause: Option<String>,
    pub hint: Option<String>,
}

/// Structured, user-facing failure presentation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PresentedError {
    pub cause: String,
    pub hint: Option<String>,
    pub detail: Option<String>,
}

/// Translate `error` into a user-facing [`PresentedError`] using typed
/// `source()` chain inspection and `ctx`.
pub fn present_error(
    error: &(dyn StdError + 'static),
    ctx: &ErrorReportContext<'_>,
) -> PresentedError {
    present_error_with_advice(error, ctx, None)
}

/// Translate `error` into a user-facing [`PresentedError`], allowing a caller
/// to provide CLI-specific [`ErrorAdvice`] for higher-level typed errors.
pub fn present_error_with_advice(
    error: &(dyn StdError + 'static),
    ctx: &ErrorReportContext<'_>,
    advice: Option<ErrorAdvice>,
) -> PresentedError {
    let rpc = find_rpc_error(error);
    let (rpc_cause, rpc_hint) = match rpc {
        Some(rpc) => translate_rpc(rpc, ctx),
        None => (None, None),
    };

    let (advice_cause, advice_hint) = match advice {
        Some(a) => (a.cause, a.hint),
        None => (None, None),
    };

    let cause = advice_cause
        .or(rpc_cause)
        .unwrap_or_else(|| error.to_string());
    let hint = advice_hint.or(rpc_hint);
    let detail = if ctx.verbose {
        Some(format_verbose_detail(error, rpc, ctx))
    } else {
        None
    };

    PresentedError {
        cause,
        hint,
        detail,
    }
}

/// Report a command failure to stderr: styled block on a live terminal, plain
/// lines anywhere else, plus full lossless detail when `ctx.verbose` is set.
pub fn report_failure(
    console: &Console,
    command: &str,
    elapsed: Duration,
    error: &(dyn StdError + 'static),
    ctx: &ErrorReportContext<'_>,
) {
    report_failure_with_advice(console, command, elapsed, error, ctx, None);
}

/// Same as [`report_failure`], accepting optional CLI-specific [`ErrorAdvice`].
pub fn report_failure_with_advice(
    console: &Console,
    command: &str,
    elapsed: Duration,
    error: &(dyn StdError + 'static),
    ctx: &ErrorReportContext<'_>,
    advice: Option<ErrorAdvice>,
) {
    let presented = present_error_with_advice(error, ctx, advice);

    if console.is_live() {
        let headline = if command.is_empty() {
            format!("failed after {}", format_elapsed(elapsed))
        } else {
            format!("{command} failed after {}", format_elapsed(elapsed))
        };
        let failure = Failure {
            headline,
            cause: presented.cause.clone(),
            hint: presented.hint.clone(),
        };
        if console.report(&failure).is_ok() {
            if let Some(detail) = &presented.detail {
                print_detail_lines(detail);
            }
            return;
        }
    }

    let mut cause_lines = presented.cause.split('\n');
    if let Some(first) = cause_lines.next() {
        eprintln!("error: {}", style::error(first.trim_end_matches('\r')));
        for rest in cause_lines {
            eprintln!("       {}", rest.trim_end_matches('\r'));
        }
    }
    if let Some(hint) = &presented.hint {
        let mut hint_lines = hint.split('\n');
        if let Some(first) = hint_lines.next() {
            eprintln!("hint: {}", first.trim_end_matches('\r'));
            for rest in hint_lines {
                eprintln!("      {}", rest.trim_end_matches('\r'));
            }
        }
    }
    if let Some(detail) = &presented.detail {
        print_detail_lines(detail);
    }
}

fn print_detail_lines(detail: &str) {
    for line in detail.split('\n') {
        eprintln!("{}", line.trim_end_matches('\r'));
    }
}

fn find_rpc_error<'a>(error: &'a (dyn StdError + 'static)) -> Option<&'a RpcError> {
    let mut current: Option<&(dyn StdError + 'static)> = Some(error);
    while let Some(err) = current {
        if let Some(rpc) = err.downcast_ref::<RpcError>() {
            return Some(rpc);
        }
        current = err.source();
    }
    None
}

fn translate_rpc(rpc: &RpcError, ctx: &ErrorReportContext<'_>) -> (Option<String>, Option<String>) {
    if let Some(tape_err) = as_tape_error(rpc) {
        let mut cause = tape_err.user_message().to_string();
        if rpc.is_simulated() {
            cause.push_str(" (simulation rejected before sending; no fee spent)");
        }
        return (Some(cause), None);
    }

    let endpoints = format_endpoints(ctx.rpc_endpoints);

    match rpc {
        RpcError::MissingTxMetadata => {
            let hint = match endpoints {
                Some(ep) => format!(
                    "this RPC server ({ep}) does not store extended transaction metadata (your transaction may have landed); pass --url or set TAPE_RPC_URL to another RPC"
                ),
                None => "this RPC server does not store extended transaction metadata (your transaction may have landed); pass --url or set TAPE_RPC_URL to another RPC".to_string(),
            };
            (Some(rpc.to_string()), Some(hint))
        }
        RpcError::BlockPruned => {
            let hint = match endpoints {
                Some(ep) => format!(
                    "this RPC server ({ep}) pruned older blocks; pass --url or set TAPE_RPC_URL to a full-history RPC"
                ),
                None => "this RPC server pruned older blocks; pass --url or set TAPE_RPC_URL to a full-history RPC".to_string(),
            };
            (Some(rpc.to_string()), Some(hint))
        }
        RpcError::Request(msg) if is_rpc_rate_limited(msg) => {
            let hint = match endpoints {
                Some(ep) => format!(
                    "the RPC endpoint ({ep}) is rate-limiting requests; pass --url or set TAPE_RPC_URL to use another RPC"
                ),
                None => "the RPC endpoint is rate-limiting requests; pass --url or set TAPE_RPC_URL to use another RPC".to_string(),
            };
            (None, Some(hint))
        }
        RpcError::Request(msg)
            if !cluster::is_edgenet_endpoints(ctx.rpc_endpoints)
                && is_unsupported_v2_tx_error(msg) =>
        {
            (
                None,
                Some(
                    "V2 transactions (ML-DSA-44 keys) are currently only supported on Edgenet; pass -u e for Edgenet or use an Ed25519 keypair on Devnet (`tape keygen`)"
                        .to_string(),
                ),
            )
        }
        RpcError::Timeout(_) | RpcError::Request(_) | RpcError::AllEndpointsFailed { .. } => {
            let hint = endpoints.map(|ep| {
                format!(
                    "active RPC endpoint(s): {ep}; pass --url or set TAPE_RPC_URL to use another RPC"
                )
            });
            (None, hint)
        }
        RpcError::Transaction {
            err,
            message,
            simulated,
            ..
        } if is_insufficient_funds_tx_error(err.as_ref(), message) => {
            let hint = match cluster::faucet_url_for_endpoints(ctx.rpc_endpoints) {
                Some(url) if *simulated => Some(format!(
                    "fund the wallet at {url} and run again (simulation rejected before sending; no fee spent)"
                )),
                Some(url) => Some(format!("fund the wallet at {url} and run again")),
                None if *simulated => {
                    Some("simulation rejected before sending; no fee spent".to_string())
                }
                None => None,
            };
            (None, hint)
        }
        RpcError::Transaction { simulated: true, .. } => (
            None,
            Some("simulation rejected before sending; no fee spent".to_string()),
        ),
        _ => (None, None),
    }
}

/// True when a transaction failure indicates an unfunded fee payer or
/// insufficient SOL/token balance.
fn is_insufficient_funds_tx_error(err: Option<&TransactionError>, message: &str) -> bool {
    if matches!(
        err,
        Some(
            TransactionError::AccountNotFound
                | TransactionError::InsufficientFundsForFee
                | TransactionError::InsufficientFundsForRent { .. }
                | TransactionError::InstructionError(_, InstructionError::InsufficientFunds)
        )
    ) {
        return true;
    }
    let lower = message.to_ascii_lowercase();
    lower.contains("attempt to debit an account but found no record of a prior credit")
        || lower.contains("insufficient lamports")
        || lower.contains("insufficient funds")
        || lower.contains("not enough sol to pay for fee")
}

fn format_endpoints(endpoints: &[String]) -> Option<String> {
    if endpoints.is_empty() {
        None
    } else {
        Some(endpoints.join(", "))
    }
}

/// True when an `RpcError::Request` message looks like an RPC rejecting a V2
/// (ML-DSA-44) wire transaction on a cluster that only supports legacy/V0/V1.
fn is_unsupported_v2_tx_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("unsupported transaction version")
        || lower.contains("invalid transaction version")
        || (lower.contains("transaction") && lower.contains("failed to deserialize"))
        || (lower.contains("version 2") && lower.contains("not supported"))
}

/// True when an `RpcError::Request` message indicates HTTP 429 / RPC rate limiting.
///
/// Uses token boundaries for `429` so arbitrary numbers (like `slot 4290`) never
/// trigger false positives.
fn is_rpc_rate_limited(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("too many requests")
        || lower.contains("rate limit")
        || lower.contains("quota exceeded")
        || lower.contains("request limit exceeded")
        || lower.contains("credit limit exceeded")
        || lower.contains("daily limit exceeded")
        || contains_status_code(&lower, "429")
}

/// True when `msg` contains `code` bounded on both sides by start/end of string
/// or a non-alphanumeric ASCII byte.
fn contains_status_code(msg: &str, code: &str) -> bool {
    let bytes = msg.as_bytes();
    let mut offset = 0;
    while let Some(pos) = msg[offset..].find(code) {
        let start = offset + pos;
        let end = start + code.len();
        let left_ok = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
        let right_ok = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
        if left_ok && right_ok {
            return true;
        }
        offset = start + 1;
    }
    false
}

fn format_verbose_detail(
    error: &(dyn StdError + 'static),
    rpc: Option<&RpcError>,
    ctx: &ErrorReportContext<'_>,
) -> String {
    let mut lines = Vec::new();

    lines.push(format!("detail: raw error: {error}"));
    let mut source = error.source();
    while let Some(inner) = source {
        lines.push(format!("  caused by: {inner}"));
        source = inner.source();
    }

    if let Some(rpc) = rpc {
        if let Some(tape_err) = as_tape_error(rpc) {
            lines.push(format!(
                "  tape error: {tape_err:?} ({:#04x})",
                tape_err as u32
            ));
        }
        if let RpcError::Transaction {
            err,
            program,
            simulated,
            ..
        } = rpc
        {
            let mut parts = vec![format!("simulated={simulated}")];
            if let Some(program) = program {
                parts.push(format!("program={program}"));
            }
            if let Some(runtime_err) = err {
                parts.push(format!("runtime={runtime_err:?}"));
            }
            lines.push(format!("  transaction: {}", parts.join(", ")));
        }
    }

    if let Some(ep) = format_endpoints(ctx.rpc_endpoints) {
        lines.push(format!("  rpc endpoints: {ep}"));
    }
    if let Some(gw) = ctx.gateway_url {
        lines.push(format!("  gateway: {gw}"));
    }

    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use tape_api::program::prelude::TapeError;
    use tape_crypto::Address;
    use tape_rpc::{InstructionError, TransactionError};
    use thiserror::Error;

    use super::*;

    #[derive(Debug, Error)]
    enum WrapperError {
        #[error("rpc: {0}")]
        Rpc(#[from] RpcError),
        #[error("other: {0}")]
        Other(String),
    }

    #[test]
    fn translates_tapedrive_error_and_notes_simulation() {
        let err = WrapperError::Rpc(RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                0,
                InstructionError::Custom(TapeError::TapeExpired as u32),
            )),
            program: Some(tape_api::program::tapedrive::ID.into()),
            message: "Error processing Instruction 0: custom program error: 0x22".to_string(),
            simulated: true,
        });

        let presented = present_error(&err, &ErrorReportContext::default());
        assert_eq!(
            presented.cause,
            "Tape has expired (simulation rejected before sending; no fee spent)"
        );
        assert_eq!(presented.hint, None);
        assert_eq!(presented.detail, None);
    }

    #[test]
    fn does_not_misclassify_spl_token_error_as_tape_error() {
        let spl_token: Address = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
            .parse()
            .expect("spl token id");
        let err = WrapperError::Rpc(RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                0,
                InstructionError::Custom(0x10),
            )),
            program: Some(spl_token),
            message: "Error processing Instruction 0: custom program error: 0x10".to_string(),
            simulated: false,
        });

        let presented = present_error(&err, &ErrorReportContext::default());
        assert!(
            presented.cause.contains("custom program error: 0x10"),
            "got: {}",
            presented.cause
        );
        assert!(!presented.cause.contains("unexpected state"));
    }

    #[test]
    fn missing_tx_metadata_and_block_pruned_hints() {
        let endpoints = vec!["https://rpc.example".to_string()];
        let ctx = ErrorReportContext {
            rpc_endpoints: &endpoints,
            gateway_url: None,
            verbose: false,
        };

        let meta = present_error(&WrapperError::Rpc(RpcError::MissingTxMetadata), &ctx);
        let meta_hint = meta.hint.expect("missing tx metadata hint");
        assert!(meta_hint.contains("extended transaction metadata"));
        assert!(meta_hint.contains("your transaction may have landed"));
        assert!(meta_hint.contains("https://rpc.example"));

        let pruned = present_error(&WrapperError::Rpc(RpcError::BlockPruned), &ctx);
        let pruned_hint = pruned.hint.expect("block pruned hint");
        assert!(pruned_hint.contains("pruned older blocks"));
        assert!(pruned_hint.contains("full-history RPC"));
        assert!(pruned_hint.contains("https://rpc.example"));
    }

    #[test]
    fn rate_limit_hint_is_typed_and_token_bounded() {
        let endpoints = vec!["https://api.devnet.solana.com".to_string()];
        let ctx = ErrorReportContext {
            rpc_endpoints: &endpoints,
            gateway_url: None,
            verbose: false,
        };

        // True RPC HTTP 429 triggers the RPC rate-limit hint.
        let rpc_429 = WrapperError::Rpc(RpcError::Request("HTTP 429 Too Many Requests".into()));
        let presented = present_error(&rpc_429, &ctx);
        let hint = presented.hint.expect("rpc 429 hint");
        assert!(hint.contains("rate-limiting requests"));
        assert!(hint.contains("https://api.devnet.solana.com"));

        // Non-RPC error mentioning "429" must NOT blame Solana RPC.
        let non_rpc = WrapperError::Other("peer returned 429 too many requests".into());
        assert_eq!(present_error(&non_rpc, &ctx).hint, None);

        // RPC error containing "429" inside a larger number must NOT match 429.
        let embedded = WrapperError::Rpc(RpcError::Request("slot 4290 failed".into()));
        let embedded_hint = present_error(&embedded, &ctx).hint.expect("endpoint hint");
        assert!(!embedded_hint.contains("rate-limiting"));
        assert!(embedded_hint.contains("https://api.devnet.solana.com"));
    }

    #[test]
    fn timeout_and_exhausted_include_active_rpc_endpoints() {
        let endpoints = vec![
            "https://devnet.tape.network".to_string(),
            "https://api.devnet.solana.com".to_string(),
        ];
        let ctx = ErrorReportContext {
            rpc_endpoints: &endpoints,
            gateway_url: None,
            verbose: false,
        };

        let timeout = present_error(&WrapperError::Rpc(RpcError::Timeout(Duration::from_secs(10))), &ctx);
        let hint = timeout.hint.expect("timeout hint");
        assert!(hint.contains("https://devnet.tape.network"));
        assert!(hint.contains("https://api.devnet.solana.com"));

        let exhausted = present_error(
            &WrapperError::Rpc(RpcError::AllEndpointsFailed { attempts: 3 }),
            &ctx,
        );
        let hint = exhausted.hint.expect("exhausted hint");
        assert!(hint.contains("https://devnet.tape.network"));
    }

    #[test]
    fn verbose_includes_full_lossless_detail() {
        let endpoints = vec!["https://devnet.tape.network".to_string()];
        let ctx = ErrorReportContext {
            rpc_endpoints: &endpoints,
            gateway_url: Some("https://gw.tape.network"),
            verbose: true,
        };
        let err = WrapperError::Rpc(RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                0,
                InstructionError::Custom(TapeError::NodeStale as u32),
            )),
            program: Some(tape_api::program::tapedrive::ID.into()),
            message: "Error processing Instruction 0: custom program error: 0x50".to_string(),
            simulated: true,
        });

        let presented = present_error(&err, &ctx);
        assert_eq!(
            presented.cause,
            "Node is behind - run advance-pool first (simulation rejected before sending; no fee spent)"
        );
        let detail = presented.detail.expect("verbose detail");
        assert!(detail.contains("raw error:"), "{detail}");
        assert!(detail.contains("caused by:"), "{detail}");
        assert!(detail.contains("NodeStale"), "{detail}");
        assert!(detail.contains("0x50"), "{detail}");
        assert!(detail.contains("simulated=true"), "{detail}");
        assert!(detail.contains("program="), "{detail}");
        assert!(detail.contains("https://devnet.tape.network"), "{detail}");
        assert!(detail.contains("https://gw.tape.network"), "{detail}");
    }

    #[test]
    fn caller_advice_overrides_cause_and_hint() {
        let err = WrapperError::Other("rate limited".into());
        let advice = ErrorAdvice {
            cause: Some("gateway rate-limited the request".into()),
            hint: Some("wait briefly and retry".into()),
        };
        let presented = present_error_with_advice(&err, &ErrorReportContext::default(), Some(advice));
        assert_eq!(presented.cause, "gateway rate-limited the request");
        assert_eq!(presented.hint.as_deref(), Some("wait briefly and retry"));
    }

    #[test]
    fn insufficient_funds_tx_error_attaches_cluster_faucet_hint() {
        let edgenet_endpoints = vec![cluster::TAPEDRIVE_EDGENET.to_string()];
        let edgenet_ctx = ErrorReportContext {
            rpc_endpoints: &edgenet_endpoints,
            gateway_url: None,
            verbose: false,
        };
        let devnet_endpoints = vec![cluster::DEVNET.to_string()];
        let devnet_ctx = ErrorReportContext {
            rpc_endpoints: &devnet_endpoints,
            gateway_url: None,
            verbose: false,
        };
        let local_endpoints = vec![cluster::LOCALHOST.to_string()];
        let local_ctx = ErrorReportContext {
            rpc_endpoints: &local_endpoints,
            gateway_url: None,
            verbose: false,
        };

        // Unfunded fee payer reported as structured TransactionError::AccountNotFound.
        let unfunded_fee_payer = WrapperError::Rpc(RpcError::Transaction {
            err: Some(TransactionError::AccountNotFound),
            program: None,
            message: "Transaction simulation failed: Attempt to debit an account but found no record of a prior credit.".to_string(),
            simulated: true,
        });

        let edge_hint = present_error(&unfunded_fee_payer, &edgenet_ctx)
            .hint
            .expect("edgenet faucet hint");
        assert!(edge_hint.contains(cluster::EDGENET_FAUCET_URL), "{edge_hint}");
        assert!(edge_hint.contains("no fee spent"), "{edge_hint}");

        let dev_hint = present_error(&unfunded_fee_payer, &devnet_ctx)
            .hint
            .expect("devnet faucet hint");
        assert!(dev_hint.contains(cluster::DEVNET_FAUCET_URL), "{dev_hint}");

        let local_hint = present_error(&unfunded_fee_payer, &local_ctx)
            .hint
            .expect("local simulation hint");
        assert!(!local_hint.contains("http"), "{local_hint}");
        assert!(local_hint.contains("no fee spent"), "{local_hint}");

        // Non-simulated System program insufficient lamports log.
        let insufficient_lamports = WrapperError::Rpc(RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                0,
                InstructionError::Custom(1),
            )),
            program: None,
            message: "Transfer: insufficient lamports 0, need 890880".to_string(),
            simulated: false,
        });
        assert_eq!(
            present_error(&insufficient_lamports, &edgenet_ctx).hint.as_deref(),
            Some("fund the wallet at https://tape.network/edgenet and run again")
        );
        assert_eq!(
            present_error(&insufficient_lamports, &devnet_ctx).hint.as_deref(),
            Some("fund the wallet at https://docs.tape.network/tapenet/access#get-tape and run again")
        );
        assert_eq!(present_error(&insufficient_lamports, &local_ctx).hint, None);
    }

    #[test]
    fn unsupported_v2_tx_error_hints_edgenet_on_non_edgenet_clusters() {
        let devnet_endpoints = vec![
            cluster::TAPEDRIVE_DEVNET.to_string(),
            cluster::DEVNET.to_string(),
        ];
        let devnet_ctx = ErrorReportContext {
            rpc_endpoints: &devnet_endpoints,
            gateway_url: None,
            verbose: false,
        };
        let edgenet_endpoints = vec![
            cluster::TAPEDRIVE_EDGENET.to_string(),
            cluster::EDGENET.to_string(),
        ];
        let edgenet_ctx = ErrorReportContext {
            rpc_endpoints: &edgenet_endpoints,
            gateway_url: None,
            verbose: false,
        };

        let err = WrapperError::Rpc(RpcError::Request(
            "invalid transaction: failed to deserialize".to_string(),
        ));
        let dev_hint = present_error(&err, &devnet_ctx)
            .hint
            .expect("v2 hint on devnet");
        assert!(dev_hint.contains("ML-DSA-44"), "{dev_hint}");
        assert!(dev_hint.contains("-u e"), "{dev_hint}");
        assert!(dev_hint.contains("Ed25519"), "{dev_hint}");

        // On Edgenet, do not claim V2 transactions are unsupported.
        let edge_hint = present_error(&err, &edgenet_ctx)
            .hint
            .expect("generic rpc hint on edgenet");
        assert!(!edge_hint.contains("ML-DSA-44"), "{edge_hint}");
    }
}
