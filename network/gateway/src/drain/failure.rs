//! Sorts a failed chain call into busy, transient or permanent.

use tape_rpc::RpcError;
use tape_sdk::error::TapedriveError;

/// Program errors that fail the same way until an operator acts.
const PERMANENT_TRANSACTION_ERRORS: &[&str] = &[
    "insufficient funds",
    "insufficient lamports",
    "insufficient capacity",
    "account already in use",
    "invalid account data for instruction",
    "invalid instruction data",
];

/// Transport and cluster failures the typed variants do not separate.
const TRANSIENT_TRANSACTION_ERRORS: &[&str] = &[
    "blockhash",
    "unreachable",
    "connection",
    "timed out",
    "timeout",
    "quorum",
];

/// Chain messages that mean a write lease is changing hands
const CHAIN_BUSY_ERRORS: &[&str] = &["not the writer", "write token", "short of a quorum"];

/// What a failure does to an entry's next attempt
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    /// The chain is between writers and takes the write again within milliseconds.
    Busy,
    /// Clears on its own once the cluster or a peer is back.
    Transient,
    /// Fails the same way until an operator acts.
    Permanent,
}

/// Sort one failure into the class that decides its retry
pub fn classify(error: &TapedriveError) -> Failure {
    match error {
        TapedriveError::Rpc(rpc_error) => classify_rpc(rpc_error),
        TapedriveError::Network(_) => Failure::Transient,
        TapedriveError::Peer(_) => Failure::Transient,
        TapedriveError::RateLimited { .. } => Failure::Transient,
        TapedriveError::Io(_) => Failure::Transient,
        TapedriveError::Upload(_) => Failure::Transient,
        TapedriveError::Download(_) => Failure::Transient,
        TapedriveError::NotFound => Failure::Transient,
        TapedriveError::Immutable => Failure::Permanent,
        TapedriveError::TrackLeftTape => Failure::Permanent,
        TapedriveError::InsufficientCapacity { .. } => Failure::Permanent,
        TapedriveError::CommitmentMismatch => Failure::Permanent,
        TapedriveError::MissingPayer => Failure::Permanent,
        TapedriveError::Encoding(_) => Failure::Permanent,
        TapedriveError::InvalidArgument(_) => Failure::Permanent,
        TapedriveError::Stream(_) => Failure::Permanent,
        TapedriveError::Privacy(_) => Failure::Permanent,
        TapedriveError::ReaderNotRegistered(_) => Failure::Permanent,
    }
}

/// Sort one RPC failure
fn classify_rpc(error: &RpcError) -> Failure {
    match error {
        RpcError::Transaction { message, .. }
        | RpcError::Request(message)
        | RpcError::Internal(message) => classify_message(message),
        RpcError::Timeout(_) => Failure::Transient,
        RpcError::BlockNotAvailable => Failure::Transient,
        RpcError::BlockPruned => Failure::Transient,
        RpcError::AllEndpointsFailed { .. } => Failure::Transient,
        RpcError::AccountNotFound(_) => Failure::Transient,
        RpcError::TransactionNotFound(_) => Failure::Transient,
        RpcError::BlockhashExpired => Failure::Transient,
        RpcError::TransactionExpired(_) => Failure::Transient,
        RpcError::MissingTxMetadata => Failure::Transient,
        RpcError::SlotSkipped => Failure::Permanent,
        RpcError::Deserialization(_) => Failure::Permanent,
    }
}

/// Sort a chain failure by its message; an unrecognised one stays transient
fn classify_message(message: &str) -> Failure {
    if is_chain_busy(message) {
        return Failure::Busy;
    }
    let message = message.to_lowercase();
    for permanent in PERMANENT_TRANSACTION_ERRORS {
        if message.contains(permanent) {
            return Failure::Permanent;
        }
    }
    for transient in TRANSIENT_TRANSACTION_ERRORS {
        if message.contains(transient) {
            return Failure::Transient;
        }
    }
    Failure::Transient
}

/// Whether a chain message reports a write lease changing hands
fn is_chain_busy(message: &str) -> bool {
    let message = message.to_lowercase();
    for busy in CHAIN_BUSY_ERRORS {
        if message.contains(busy) {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use tape_core::types::StorageUnits;
    use tape_crypto::tx::Txid;
    use tape_privacy::errors::PrivacyError;
    use tape_sdk::error::UploadError;

    use crate::drain::retry::RETRY_MIN;

    use super::*;

    // transport, cluster and peer failures clear on their own
    #[test]
    fn transient_errors() {
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Timeout(RETRY_MIN))),
            Failure::Transient
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::AllEndpointsFailed { attempts: 3 })),
            Failure::Transient
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Request("502".into()))),
            Failure::Transient
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Request("connection reset".into()))),
            Failure::Transient
        );
        assert_eq!(
            classify(&TapedriveError::Upload(UploadError::InsufficientQuorum {
                got: 1,
                need: 14,
            })),
            Failure::Transient
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::BlockhashExpired)),
            Failure::Transient
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::TransactionExpired(Txid::default()))),
            Failure::Transient
        );
        assert_eq!(classify(&TapedriveError::NotFound), Failure::Transient);
        assert_eq!(classify(&transaction_error("Blockhash not found")), Failure::Transient);
        assert_eq!(classify(&transaction_error("peer was unreachable")), Failure::Transient);
    }

    // funds, capacity and authorization failures need an operator
    #[test]
    fn permanent_errors() {
        assert_eq!(
            classify(&TapedriveError::InsufficientCapacity {
                need: StorageUnits::from_bytes(2),
                available: StorageUnits::from_bytes(1),
            }),
            Failure::Permanent
        );
        assert_eq!(
            classify(&TapedriveError::InvalidArgument("name too long".into())),
            Failure::Permanent
        );
        assert_eq!(
            classify(&TapedriveError::InvalidArgument(
                "queued object a.txt has no stored payload".into()
            )),
            Failure::Permanent
        );
        assert_eq!(classify(&TapedriveError::MissingPayer), Failure::Permanent);
        assert_eq!(classify(&TapedriveError::Immutable), Failure::Permanent);
        assert_eq!(classify(&TapedriveError::TrackLeftTape), Failure::Permanent);
        assert_eq!(
            classify(&TapedriveError::Privacy(PrivacyError::PlainBytes)),
            Failure::Permanent
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::SlotSkipped)),
            Failure::Permanent
        );
        assert_eq!(
            classify(&transaction_error("Transfer: insufficient lamports 100, need 5000")),
            Failure::Permanent
        );
        assert_eq!(
            classify(&transaction_error(
                "Error processing Instruction 0: invalid account data for instruction"
            )),
            Failure::Permanent
        );
        assert_eq!(
            classify(&transaction_error("Allocate: account already in use")),
            Failure::Permanent
        );
    }

    // the chain refuses its own writes while its lease flaps, then takes them milliseconds later
    #[test]
    fn busy_errors() {
        assert_eq!(
            classify(&transaction_error("the log is short of a quorum")),
            Failure::Busy
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Internal(
                "nobody holds the write token".into()
            ))),
            Failure::Busy
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Request(
                "RPC request failed: not the writer".into()
            ))),
            Failure::Busy
        );
        assert_eq!(
            classify(&transaction_error("Transfer: insufficient funds 1, need 5000")),
            Failure::Permanent
        );
        assert_eq!(classify(&transaction_error("request timed out")), Failure::Transient);
    }

    // a program refusal reaching the drain untyped still parks the entry
    #[test]
    fn program_refusal_parks() {
        let refusal = "RPC error: RPC request failed: RPC response error -32002: Error processing \
                       Instruction 0: invalid instruction data; Program 4iG5 failed: invalid \
                       instruction data;  tape=7vQf";

        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Request(refusal.into()))),
            Failure::Permanent
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Internal(
                "Transfer: insufficient funds 1, need 5000".into()
            ))),
            Failure::Permanent
        );
    }

    fn transaction_error(message: &str) -> TapedriveError {
        TapedriveError::Rpc(RpcError::Transaction {
            err: None,
            program: None,
            message: message.to_string(),
            simulated: false,
        })
    }
}
