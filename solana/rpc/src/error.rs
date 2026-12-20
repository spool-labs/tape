//! RPC error types
//!
//! This module provides error types for RPC operations that are
//! implementation-agnostic. Specific implementations (like `tape-rpc-solana`)
//! convert their internal errors into these types.

use std::time::Duration;
use solana_instruction_error::InstructionError;
use solana_transaction_error::TransactionError;
use thiserror::Error;
use tape_crypto::address::Address;
use tape_crypto::tx::Txid;

/// Errors from RPC operations
///
/// These error types are designed to be implementation-agnostic so they
/// can be used by any RPC implementation (Solana, mock, test, etc.).
#[derive(Debug, Error)]
pub enum RpcError {
    /// RPC request failed with an error message
    #[error("RPC request failed: {0}")]
    Request(String),

    /// Request timed out
    #[error("Request timeout after {0:?}")]
    Timeout(Duration),

    /// Block exists at the requested slot but is not yet available from the RPC node
    #[error("Block not available yet")]
    BlockNotAvailable,

    /// All configured endpoints have been exhausted
    #[error("All endpoints exhausted after {attempts} attempts")]
    AllEndpointsFailed { attempts: u32 },

    /// Account does not exist at the given address
    #[error("Account not found: {0}")]
    AccountNotFound(Address),

    /// Transaction does not exist for the given signature
    #[error("Transaction not found: {0}")]
    TransactionNotFound(Txid),

    /// Failed to deserialize account data
    #[error("Deserialization failed: {0}")]
    Deserialization(String),

    /// Transaction execution failed
    #[error("Transaction failed: {message}")]
    Transaction {
        /// Structured runtime error when the RPC reported one.
        err: Option<TransactionError>,

        /// Program that owned the failing instruction, when known from the
        /// submitted instructions.
        program: Option<Address>,

        /// Full error text, including logs when available.
        message: String,

        /// True when the failure came from simulating the transaction before
        /// sending it, so nothing was submitted and no fee was charged.
        simulated: bool,
    },

    /// Blockhash has expired (transaction too old)
    #[error("Blockhash expired")]
    BlockhashExpired,

    /// The chain finalized past the transaction's last valid block height and the transaction never landed
    #[error("Transaction expired before it landed: {0}")]
    TransactionExpired(Txid),

    /// The rooted chain has no block at the slot asked for
    #[error("slot skipped")]
    SlotSkipped,

    /// This endpoint's long-term storage has no block at the slot and did not
    /// call the slot skipped either, so another endpoint may still hold it
    #[error("block missing from this endpoint's history")]
    BlockPruned,

    /// The RPC endpoint returned a transaction without inner instructions
    /// (extended transaction metadata is disabled on this RPC server).
    #[error("RPC endpoint omitted inner instructions (extended transaction metadata)")]
    MissingTxMetadata,

    /// Internal error (configuration, setup, etc.)
    #[error("Internal error: {0}")]
    Internal(String),
}

impl RpcError {
    /// Determines if this error should be retried
    pub fn is_retriable(&self) -> bool {
        match self {
            // Retriable errors
            RpcError::Timeout(_) => true,
            RpcError::BlockNotAvailable => true,
            RpcError::BlockPruned => true,
            RpcError::Request(msg) => is_retriable_message(msg),
            RpcError::SlotSkipped => false,

            // Non-retriable errors
            RpcError::AccountNotFound(_) => false,
            RpcError::TransactionNotFound(_) => false,
            RpcError::Deserialization(_) => false,
            RpcError::Transaction { .. } => false,
            RpcError::BlockhashExpired => false,
            RpcError::TransactionExpired(_) => false,
            RpcError::MissingTxMetadata => false,
            RpcError::AllEndpointsFailed { .. } => false,
            RpcError::Internal(_) => false,
        }
    }

    /// Should we try a different endpoint?
    pub fn should_failover(&self) -> bool {
        match self {
            RpcError::Timeout(_) => true,
            RpcError::BlockNotAvailable => false,
            // Answered for every skipped slot in deep history too, so it says
            // nothing about the endpoint; the fetch loop settles it on the chain.
            RpcError::BlockPruned => false,
            RpcError::SlotSkipped => false,
            RpcError::MissingTxMetadata => true,
            RpcError::Request(msg) => is_endpoint_error_message(msg),
            RpcError::AccountNotFound(_) => false,
            RpcError::TransactionNotFound(_) => false,
            RpcError::Deserialization(_) => false,
            RpcError::Transaction { .. } => false,
            RpcError::BlockhashExpired => false,
            RpcError::TransactionExpired(_) => false,
            RpcError::AllEndpointsFailed { .. } => false,
            RpcError::Internal(_) => false,
        }
    }

    /// Category for metrics
    pub fn category(&self) -> &'static str {
        match self {
            RpcError::Timeout(_) => "timeout",
            RpcError::BlockNotAvailable => "block_not_available",
            RpcError::BlockPruned => "block_pruned",
            RpcError::SlotSkipped => "slot_skipped",
            RpcError::MissingTxMetadata => "missing_tx_metadata",
            RpcError::Request(_) => "rpc_error",
            RpcError::AccountNotFound(_) => "not_found",
            RpcError::TransactionNotFound(_) => "not_found",
            RpcError::Deserialization(_) => "deser_error",
            RpcError::Transaction { .. } => "tx_error",
            RpcError::BlockhashExpired => "blockhash_expired",
            RpcError::TransactionExpired(_) => "transaction_expired",
            RpcError::AllEndpointsFailed { .. } => "exhausted",
            RpcError::Internal(_) => "internal",
        }
    }

    /// Structured runtime error, when the failure came from transaction
    /// execution and the RPC reported one.
    pub fn transaction_error(&self) -> Option<&TransactionError> {
        match self {
            RpcError::Transaction { err, .. } => err.as_ref(),
            _ => None,
        }
    }

    /// Program that owned the failing instruction, when known.
    pub fn program(&self) -> Option<Address> {
        match self {
            RpcError::Transaction { program, .. } => *program,
            _ => None,
        }
    }

    /// Instruction-level error, when an instruction in the transaction failed.
    pub fn instruction_error(&self) -> Option<&InstructionError> {
        match self.transaction_error()? {
            TransactionError::InstructionError(_, err) => Some(err),
            _ => None,
        }
    }

    /// True when this failure was reported by a pre-send simulation rather
    /// than by execution, meaning the transaction never landed and cost
    /// nothing.
    pub fn is_simulated(&self) -> bool {
        matches!(self, RpcError::Transaction { simulated: true, .. })
    }

    /// Custom program error code, when an instruction failed with one.
    pub fn custom_program_error(&self) -> Option<u32> {
        match self.instruction_error()? {
            InstructionError::Custom(code) => Some(*code),
            _ => None,
        }
    }

    /// True when a transaction ran out of compute units, whether reported by
    /// preflight simulation or by on-chain execution.
    ///
    /// The runtime reports an exhausted meter two different ways. A budget
    /// checked before the program runs gives ComputationalBudgetExceeded, but
    /// an SBF program that runs out mid-execution halts the VM and surfaces as
    /// ProgramFailedToComplete. Missing the second variant leaves every
    /// on-chain exhaustion unrecognised, so the measured-limit retry in
    /// send_capped never fires and the limit has to be raised by hand instead.
    pub fn is_compute_budget_exceeded(&self) -> bool {
        matches!(
            self.instruction_error(),
            Some(InstructionError::ComputationalBudgetExceeded)
                | Some(InstructionError::ProgramFailedToComplete)
        )
    }

    /// Check if this error indicates a skipped slot.
    pub fn is_skipped_slot(&self) -> bool {
        matches!(self, RpcError::SlotSkipped)
    }
}

/// True when `msg` contains `code` bounded on both sides by start/end of
/// string or a non-alphanumeric ASCII byte.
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

/// Check if error message indicates a retriable condition.
fn is_retriable_message(msg: &str) -> bool {
    let msg = msg.to_lowercase();
    msg.contains("node is behind")
        || msg.contains("minimum context slot")
        || msg.contains("block not available")
        || msg.contains("not yet available for slot")
        || msg.contains("timeout")
        || msg.contains("timed out")
        || msg.contains("too many requests")
        || msg.contains("rate limit")
        || msg.contains("quota exceeded")
        || msg.contains("request limit exceeded")
        || msg.contains("credit limit exceeded")
        || msg.contains("daily limit exceeded")
        || msg.contains("connection")
        || msg.contains("network")
        || msg.contains("reset by peer")
        || msg.contains("error sending request")
        || msg.contains("bad gateway")
        || msg.contains("service unavailable")
        || msg.contains("gateway timeout")
        || contains_status_code(&msg, "429")
        || contains_status_code(&msg, "502")
        || contains_status_code(&msg, "503")
        || contains_status_code(&msg, "504")
}

/// Check if error message suggests trying a different endpoint
fn is_endpoint_error_message(msg: &str) -> bool {
    let msg = msg.to_lowercase();
    msg.contains("timeout")
        || msg.contains("timed out")
        || msg.contains("error sending request")
        || msg.contains("node is behind")
        || msg.contains("too many requests")
        || msg.contains("rate limit")
        || msg.contains("connection")
        || msg.contains("bad gateway")
        || msg.contains("service unavailable")
        || msg.contains("gateway timeout")
        || contains_status_code(&msg, "502")
        || contains_status_code(&msg, "503")
        || contains_status_code(&msg, "504")
        || contains_status_code(&msg, "429")
}

/// True when a flattened error message reads like a transaction execution
/// failure rather than a transport or RPC-layer problem.
pub fn looks_like_transaction_error(msg: &str) -> bool {
    msg.contains("Error processing Instruction")
        || msg.contains("InstructionError")
        || msg.contains("custom program error")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_status_race_is_retriable() {
        let err = RpcError::Request("Block status not yet available for slot 6549".into());
        assert!(err.is_retriable(), "a slot the validator has not committed yet is a retry");
    }

    #[test]
    fn behind_min_slot_is_retriable() {
        let err = RpcError::Request(
            "RPC response error -32016: Minimum context slot has not been reached".into(),
        );
        assert!(err.is_retriable(), "a server behind the asked slot catches up");
        assert!(!err.should_failover());
    }

    #[test]
    fn test_error_categories() {
        assert_eq!(RpcError::Timeout(Duration::from_secs(1)).category(), "timeout");
        assert_eq!(RpcError::BlockNotAvailable.category(), "block_not_available");
        assert_eq!(
            RpcError::AccountNotFound(Address::default()).category(),
            "not_found"
        );
        assert_eq!(
            RpcError::Deserialization("test".to_string()).category(),
            "deser_error"
        );
    }

    #[test]
    fn test_retriable_classification() {
        assert!(RpcError::Timeout(Duration::from_secs(1)).is_retriable());
        assert!(RpcError::BlockNotAvailable.is_retriable());
        assert!(!RpcError::BlockhashExpired.is_retriable());
        assert!(!RpcError::MissingTxMetadata.is_retriable());
        assert!(!RpcError::AccountNotFound(Address::default()).is_retriable());
        assert!(!RpcError::Deserialization("test".to_string()).is_retriable());
    }

    #[test]
    fn test_failover_classification() {
        assert!(RpcError::Timeout(Duration::from_secs(1)).should_failover());
        assert!(RpcError::MissingTxMetadata.should_failover());
        assert!(!RpcError::BlockNotAvailable.should_failover());
        assert!(!RpcError::BlockhashExpired.should_failover());
        assert!(!RpcError::AccountNotFound(Address::default()).should_failover());
    }

    #[test]
    fn test_retriable_messages() {
        assert!(RpcError::Request("connection reset".to_string()).is_retriable());
        assert!(RpcError::Request("rate limit exceeded".to_string()).is_retriable());
        assert!(RpcError::Request("quota exceeded".to_string()).is_retriable());
        assert!(RpcError::Request("request limit exceeded".to_string()).is_retriable());
        assert!(RpcError::Request("credit limit exceeded".to_string()).is_retriable());
        assert!(RpcError::Request("daily limit exceeded".to_string()).is_retriable());
        assert!(!RpcError::Request("invalid account".to_string()).is_retriable());
        assert!(!RpcError::Request("Blockhash not found".to_string()).is_retriable());
        assert!(!RpcError::Request("max account data size exceeded".to_string()).is_retriable());
    }

    #[test]
    fn test_retriable_http_status_codes() {
        // Public Solana devnet returns these as plain integers in error text.
        for msg in [
            "getBlock http 429: slow down",
            "(502 Bad Gateway)",
            "status: 503 Service Unavailable",
            "Gateway Timeout (504)",
            "HTTP status code 429",
            "HTTP status server error (502 Bad Gateway) for url (http://cache:8899/)",
            "Service Unavailable",
            "Gateway Timeout",
        ] {
            let err = RpcError::Request(msg.into());
            assert!(err.is_retriable(), "{msg} must be retriable");
            assert!(err.should_failover(), "{msg} must fail over");
        }
        assert!(
            RpcError::Request("request timed out".into()).is_retriable(),
            "timed out variant must be retriable"
        );
        // Embedded digits inside larger numbers must not trigger status-code matching.
        for msg in ["slot 503123", "size 4290", "slot 1503", "height 50400"] {
            let err = RpcError::Request(msg.into());
            assert!(!err.is_retriable(), "{msg} must not be retriable");
            assert!(!err.should_failover(), "{msg} must not fail over");
        }
        assert!(
            !RpcError::Request("compute budget exceeded".into()).is_retriable(),
            "compute budget exceeded is a deterministic tx failure, not retriable"
        );
    }

    #[test]
    fn missing_tx_metadata_classification() {
        let err = RpcError::MissingTxMetadata;
        assert!(!err.is_retriable());
        assert!(err.should_failover());
        assert_eq!(err.category(), "missing_tx_metadata");
    }

    #[test]
    fn transaction_not_found_display_is_clean() {
        let txid = Txid::default();
        assert_eq!(
            RpcError::TransactionNotFound(txid).to_string(),
            format!("Transaction not found: {txid}")
        );
    }

    #[test]
    fn structured_transaction_error_accessors() {
        let budget = RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                1,
                InstructionError::ComputationalBudgetExceeded,
            )),
            program: None,
            message: "Error processing Instruction 1: Computational budget exceeded".to_string(),
            simulated: false,
        };
        assert!(budget.is_compute_budget_exceeded());
        assert_eq!(budget.custom_program_error(), None);

        let program_addr = Address::new_unique();
        let program = RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                0,
                InstructionError::Custom(0x10),
            )),
            program: Some(program_addr),
            message: "Error processing Instruction 0: custom program error: 0x10".to_string(),
            simulated: false,
        };
        assert!(!program.is_compute_budget_exceeded());
        assert_eq!(program.custom_program_error(), Some(0x10));
        assert_eq!(program.program(), Some(program_addr));

        let unstructured = RpcError::Transaction {
            err: None,
            program: None,
            message: "Transaction simulation failed".to_string(),
            simulated: false,
        };
        assert!(!unstructured.is_compute_budget_exceeded());
        assert_eq!(unstructured.transaction_error(), None);
        assert_eq!(unstructured.program(), None);

        assert!(!RpcError::BlockhashExpired.is_compute_budget_exceeded());
    }

    // a request that never got an answer moves to the next endpoint
    #[test]
    fn transport_failure() {
        let messages = [
            "error sending request for url (http://127.0.0.1:8899/): operation timed out",
            "error sending request for url (https://rpc.example/): client error (Connect): dns error: failed to lookup address information",
            "Operation timed out (os error 60)",
        ];

        for msg in messages {
            let err = RpcError::Request(msg.into());
            assert!(err.is_retriable(), "{msg}");
            assert!(err.should_failover(), "{msg}");
        }
    }

    // a pruned block is retried in place, since a skipped slot answers the same way
    #[test]
    fn pruned_block() {
        assert!(RpcError::BlockPruned.is_retriable());
        assert!(!RpcError::BlockPruned.should_failover());
        assert!(!RpcError::BlockPruned.is_skipped_slot());
        assert_eq!(RpcError::BlockPruned.category(), "block_pruned");
    }

    // an expired transaction is final, so it is never retried and never a failover
    #[test]
    fn transaction_expired() {
        let expired = RpcError::TransactionExpired(Txid::default());

        assert!(!expired.is_retriable());
        assert!(!expired.should_failover());
    }

    // a skip is a typed answer, never retried and never a failover
    #[test]
    fn skipped_slot() {
        assert!(RpcError::SlotSkipped.is_skipped_slot());
        assert!(!RpcError::SlotSkipped.is_retriable());
        assert!(!RpcError::SlotSkipped.should_failover());
        assert!(!RpcError::BlockNotAvailable.is_skipped_slot());
        assert!(!RpcError::Request("slot was skipped".to_string()).is_skipped_slot());
    }
}
