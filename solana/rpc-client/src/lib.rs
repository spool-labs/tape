//! # tape-rpc-client
//!
//! RPC client library for querying Tapedrive on-chain program state.
//!
//! This crate provides a convenient interface for:
//! - Fetching Tapedrive account state (System, Epoch, Nodes, Tapes, etc.)
//! - Submitting transactions to Tapedrive programs
//! - Automatic retry and failover via the underlying tape-rpc-solana layer
//!
//! ## Generic RPC Pattern
//!
//! `RpcClient<R: Rpc>` is generic over the RPC implementation, enabling:
//!
//! - **Production**: `RpcClient<SolanaRpc>` with retry/failover
//! - **Testing/Simulation**: `RpcClient<R>` with a custom `Rpc` backend
//!
//! ## Example
//!
//! ```ignore
//! use tape_rpc_client::RpcClient;
//! use tape_rpc_solana::RpcConfig;
//! use solana_keypair::Keypair;
//! use solana_signer::Signer;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Configure the client (uses SolanaRpc internally)
//!     let config = RpcConfig {
//!         endpoints: vec!["https://api.mainnet-beta.solana.com".to_string()],
//!         ..Default::default()
//!     };
//!
//!     let client = RpcClient::new(config)?;
//!
//!     // Fetch singleton accounts
//!     let system = client.get_system().await?;
//!     let epoch = client.get_epoch().await?;
//!
//!     // Fetch parameterized accounts
//!     let authority = Keypair::new().pubkey();
//!     let node = client.get_node(&authority).await?;
//!
//!     println!("Node: {:?}", node);
//!
//!     Ok(())
//! }
//! ```
//!
//! ## Testing with a Custom Backend
//!
//! ```ignore
//! use tape_rpc_client::RpcClient;
//! use rpc_litesvm::LiteSvmRpc;
//!
//! #[tokio::test]
//! async fn test_with_custom_rpc() {
//!     let rpc = LiteSvmRpc::new();
//!     let client = RpcClient::from_rpc(rpc);
//!
//!     // Same API as production!
//!     let slot = client.get_slot().await.unwrap();
//! }
//! ```
//!
//! ## Submitting Transactions
//!
//! ```ignore
//! use tape_rpc_client::RpcClient;
//! use solana_keypair::Keypair;
//! use solana_signer::Signer;
//! use solana_system_interface::instruction as system_instruction;
//! # use tape_api::instruction::*; // Assuming tape-api provides instruction builders
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let client = RpcClient::new(Default::default())?;
//! let payer = Keypair::new();
//!
//! // Build instruction using tape-api (example)
//! # let ix = system_instruction::transfer(&payer.pubkey(), &payer.pubkey(), 0);
//! // let ix = build_register_node_ix(&payer.pubkey(), "my-node");
//!
//! // Submit with automatic retry and confirmation
//! let signature = client.send_instructions(&payer, vec![ix]).await?;
//! println!("Transaction confirmed: {}", signature);
//! # Ok(())
//! # }
//! ```

mod accounts;
mod client;
mod snapshot;
mod transactions;

use tape_rpc::{RpcError, looks_like_transaction_error};
use tape_api::errors::{ProgramError, TapeError};

/// Try to decode a typed `TapeError` from an RPC transaction error.
///
/// Reads the structured error when the RPC reported one, and falls back to
/// message parsing for proxies that flatten errors into text. When the
/// failing instruction's program is known and is not the tapedrive program,
/// returns `None` so errors from other programs (such as SPL Token) are not
/// misclassified as `TapeError`.
pub fn parse_tape_error(err: &RpcError) -> Option<TapeError> {
    if let Some(program) = err.program() {
        if program != tape_api::program::tapedrive::ID.into() {
            return None;
        }
    }

    if let Some(code) = err.custom_program_error() {
        return TapeError::from_code(code);
    }

    let msg = match err {
        RpcError::Transaction { err: None, message, .. } => message,
        RpcError::Request(msg) if looks_like_transaction_error(msg) => msg,
        _ => return None,
    };

    match ProgramError::from_error_string(msg) {
        Some(ProgramError::Tape(e)) => Some(e),
        _ => None,
    }
}

#[cfg(feature = "metrics")]
pub mod metrics;

// Public exports
pub use accounts::EpochBatch;
pub use client::RpcClient;
pub use solana_message::v1::MAX_TRANSACTION_SIZE;
pub use tape_tx_v2::MAX_V2_TRANSACTION_SIZE;
pub use transactions::{
    max_wire_size_for_signers, sign_transaction, sign_transaction_with_config, tx_wire_size,
    TxVersion,
};

#[cfg(test)]
mod tests {
    use super::*;
    use tape_rpc::{InstructionError, RpcError, TransactionError};
    use tape_api::errors::TapeError;

    fn program_error(code: u32) -> RpcError {
        RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                0,
                InstructionError::Custom(code),
            )),
            program: None,
            message: format!("custom program error: {code:#x}"),
            simulated: false,
        }
    }

    #[test]
    fn parse_structured() {
        assert_eq!(
            parse_tape_error(&program_error(0x52)),
            Some(TapeError::AlreadyAdvanced)
        );
        assert_eq!(
            parse_tape_error(&program_error(0x74)),
            Some(TapeError::AlreadyCertified)
        );
        assert_eq!(parse_tape_error(&program_error(0x999)), None);
    }

    #[test]
    fn parse_respects_failing_program() {
        let spl_token: tape_crypto::address::Address =
            "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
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
        assert_eq!(parse_tape_error(&spl_err), None);

        let tapedrive_err = RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                1,
                InstructionError::Custom(0x22),
            )),
            program: Some(tape_api::program::tapedrive::ID.into()),
            message: "Error processing Instruction 1: custom program error: 0x22".to_string(),
            simulated: false,
        };
        assert_eq!(
            parse_tape_error(&tapedrive_err),
            Some(TapeError::TapeExpired)
        );
    }

    #[test]
    fn parse_flattened_hex() {
        let err = RpcError::Transaction {
            err: None,
            program: None,
            message: "custom program error: 0x52".to_string(),
            simulated: false,
        };
        assert_eq!(parse_tape_error(&err), Some(TapeError::AlreadyAdvanced));
    }

    #[test]
    fn parse_flattened_decimal() {
        let err = RpcError::Transaction {
            err: None,
            program: None,
            message: "TransactionError::InstructionError(0, Custom(81))".to_string(),
            simulated: false,
        };
        assert_eq!(parse_tape_error(&err), Some(TapeError::AlreadySynced));
    }

    #[test]
    fn skip_non_tx() {
        let err = RpcError::Request("boom".to_string());
        assert_eq!(parse_tape_error(&err), None);
    }

    #[test]
    fn parse_program_error_from_request() {
        let err = RpcError::Request(
            "RPC request failed: Error processing Instruction 1: custom program error: 0x12"
                .to_string(),
        );
        assert_eq!(parse_tape_error(&err), Some(TapeError::BadSignature));
    }

    #[test]
    fn skip_request_with_unrelated_hex() {
        let err = RpcError::Request("connection reset from 0x12".to_string());
        assert_eq!(parse_tape_error(&err), None);
    }
}
