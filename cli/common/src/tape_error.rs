//! Typed extraction of tapedrive program errors from a `tape_rpc::RpcError`.
//!
//! Delegates to [`tape_rpc_client::parse_tape_error`], which inspects the
//! structured `InstructionError::Custom(code)` and respects the failing
//! instruction's program ID so non-tapedrive custom errors (e.g. SPL Token)
//! are never misclassified as [`TapeError`].

use tape_api::program::prelude::TapeError;
use tape_rpc::InstructionError;

/// Extract a typed `TapeError` from an `RpcError` if the underlying cause
/// is a custom program error from the tapedrive program. Returns `None`
/// for all other shapes (transport, deserialization, non-tape program,
/// etc.).
pub fn as_tape_error(error: &tape_rpc::RpcError) -> Option<TapeError> {
    tape_rpc_client::parse_tape_error(error)
}

/// `AccountAlreadyInitialized` comes from the Solana runtime (not
/// tapedrive), so it's not a `TapeError`. Checks the structured
/// [`InstructionError`] first and falls back to string matching only
/// when the RPC did not report a structured transaction error.
pub fn is_already_initialized_runtime(error: &tape_rpc::RpcError) -> bool {
    if let Some(ix_err) = error.instruction_error() {
        return matches!(ix_err, InstructionError::AccountAlreadyInitialized);
    }
    if error.transaction_error().is_some() {
        return false;
    }
    let s = format!("{error:?}");
    s.contains("AccountAlreadyInitialized")
        || s.contains("already initialized")
        || s.contains("Account already initialized")
        || s.contains("requires an uninitialized account")
}

#[cfg(test)]
mod tests {
    use tape_crypto::Address;
    use tape_rpc::{RpcError, TransactionError};

    use super::*;

    #[test]
    fn as_tape_error_is_program_aware() {
        let spl_token: Address = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
            .parse()
            .expect("spl token id");
        let spl_err = RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                0,
                InstructionError::Custom(0x10),
            )),
            program: Some(spl_token),
            message: "Error processing Instruction 0: custom program error: 0x10".to_string(),
            simulated: false,
        };
        assert_eq!(as_tape_error(&spl_err), None);

        let tapedrive_err = RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                1,
                InstructionError::Custom(0x22),
            )),
            program: Some(tape_api::program::tapedrive::ID.into()),
            message: "Error processing Instruction 1: custom program error: 0x22".to_string(),
            simulated: false,
        };
        assert_eq!(as_tape_error(&tapedrive_err), Some(TapeError::TapeExpired));
    }

    #[test]
    fn is_already_initialized_prefers_structured_error() {
        let structured_match = RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                0,
                InstructionError::AccountAlreadyInitialized,
            )),
            program: None,
            message: "unrelated message".to_string(),
            simulated: true,
        };
        assert!(is_already_initialized_runtime(&structured_match));

        let structured_other = RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                0,
                InstructionError::Custom(0x10),
            )),
            program: None,
            message: "log mentioned already initialized".to_string(),
            simulated: false,
        };
        assert!(!is_already_initialized_runtime(&structured_other));

        let unstructured_fallback = RpcError::Transaction {
            err: None,
            program: None,
            message: "Allocate: account Address { ... } already initialized".to_string(),
            simulated: false,
        };
        assert!(is_already_initialized_runtime(&unstructured_fallback));
    }
}
