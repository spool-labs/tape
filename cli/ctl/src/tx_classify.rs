//! Pure RPC transaction rejection classification.
//!
//! Ported from `tape-node` so operator commands (such as BFT voting and
//! blacklist proof refresh) can classify structured and flattened RPC errors
//! without depending on the storage-node runtime.

use tape_api::errors::{TapeError, is_account_state_pending_error};
use tape_rpc::{InstructionError, RpcError, looks_like_transaction_error};
use tape_rpc_client::parse_tape_error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxRejectionKind {
    /// A transaction raced with local state propagation and should be retried
    /// after observing newer on-chain state.
    KnownStaleState,
    /// Another actor already created or finalized the same on-chain state.
    KnownContention,
    /// On-chain program returned a typed `TapeError`.
    Program(TapeError),
    /// Transaction execution failed, but the error was not recognized.
    UnknownExecution,
    /// RPC/transport failure before transaction execution completed.
    Transport,
}

/// Classify a rejected RPC error into program error, contention, stale state,
/// unknown execution failure, or transport failure.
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tape_rpc::TransactionError;

    use super::*;

    fn text_error(message: &str) -> RpcError {
        RpcError::Transaction {
            err: None,
            program: None,
            message: message.to_string(),
            simulated: false,
        }
    }

    #[test]
    fn classifies_program_contention_stale_and_transport() {
        let program = text_error("custom program error: 0x51");
        assert_eq!(
            classify_rejection(&program),
            TxRejectionKind::Program(TapeError::AlreadySynced)
        );

        let contention = RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                1,
                InstructionError::AccountAlreadyInitialized,
            )),
            program: None,
            message: "instruction requires an uninitialized account".to_string(),
            simulated: true,
        };
        assert_eq!(
            classify_rejection(&contention),
            TxRejectionKind::KnownContention
        );

        let stale = RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                1,
                InstructionError::InvalidAccountData,
            )),
            program: None,
            message: "invalid account data".to_string(),
            simulated: false,
        };
        assert_eq!(
            classify_rejection(&stale),
            TxRejectionKind::KnownStaleState
        );

        let transport = RpcError::Timeout(Duration::from_secs(5));
        assert_eq!(classify_rejection(&transport), TxRejectionKind::Transport);

        let unknown = text_error("unknown error 999");
        assert_eq!(
            classify_rejection(&unknown),
            TxRejectionKind::UnknownExecution
        );
    }
}
