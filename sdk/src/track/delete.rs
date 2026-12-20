use std::time::Duration;

use tape_rpc::{Rpc, RpcError};
use tape_rpc_client::parse_tape_error;
use tape_api::compute::DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT;
use tape_api::errors::TapeError;
use tape_api::instruction::build_delete_track_ix;
use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_retry::{retry_if, RetryConfig, Retryable};

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::keys::tape_key::TapeKey;
use crate::utils::send_or_fund_authority;
use crate::tapedrive::Tapedrive;
use crate::track::query;
use crate::track::register::should_sign_with_payer_delegate;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Delete a concrete track version and free its capacity on the tape.
    pub async fn delete(&self, tape_key: &TapeKey, track: Address) -> Result<(), TapedriveError> {
        self.delete_as(tape_key, track).await
    }

    /// Delete a concrete track version as an arbitrary TapeOperator
    ///
    /// A delete that follows a recent mutation of the same tape sees stale
    /// proofs until peers catch up with the chain, so the whole fetch-proof
    /// and submit attempt retries until visibility recovers.
    pub async fn delete_as(
        &self,
        operator: &impl TapeOperator,
        track: Address,
    ) -> Result<(), TapedriveError> {
        retry_if(
            delete_retry_config(),
            None,
            || self.delete_once(operator, track),
            should_retry_delete,
        )
        .await
    }

    async fn delete_once(
        &self,
        operator: &impl TapeOperator,
        track: Address,
    ) -> Result<(), TapedriveError> {
        let payer = self.payer()?;
        let proof = query::query_track_proof(self, &track).await?;
        // The program accepts a delegate's key on every tape that delegates to
        // it, so the operator's tape is the only bound on what the key deletes.
        if proof.state.tape != operator.address() {
            return Err(TapedriveError::InvalidArgument(
                "track is on another tape".to_string(),
            ));
        }
        // The program refuses this delete, so no transaction is sent for it.
        if proof.state.is_immutable() {
            return Err(TapedriveError::Immutable);
        }

        if should_sign_with_payer_delegate(self, operator).await? {
            let ix = build_delete_track_ix(payer.address(), payer.address(), proof);
            self.rpc().send_instructions(payer, vec![ix]).await?;
            return Ok(());
        }

        let tape_signer = operator.signing_key();
        let authority = operator.authority();
        send_or_fund_authority(
            self.rpc(),
            payer,
            tape_signer,
            DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT,
            None,
            self.rpc().rpc().commitment(),
            true,
            |fee_payer| Ok(vec![build_delete_track_ix(fee_payer, authority, proof)]),
        )
        .await?;

        Ok(())
    }
}

/// A delete retries while proof visibility lags the chain, and when its
/// transaction loses a proof race with another mutation of the same tape or
/// expires before it lands
fn should_retry_delete(err: &TapedriveError) -> bool {
    match err {
        TapedriveError::Peer(err) => err.is_retryable(),
        TapedriveError::RateLimited { .. } => true,
        TapedriveError::Rpc(rpc) => {
            matches!(parse_tape_error(rpc), Some(TapeError::BadProof))
                || matches!(
                    rpc,
                    RpcError::TransactionExpired(_) | RpcError::BlockhashExpired
                )
                || rpc.is_retriable()
        }
        _ => false,
    }
}

fn delete_retry_config() -> RetryConfig {
    RetryConfig {
        base_delay: Duration::from_millis(250),
        max_delay: Duration::from_secs(2),
        max_retries: Some(20),
    }
}

#[cfg(test)]
mod tests {
    use tape_crypto::tx::Txid;
    use tape_protocol::api::ApiError;
    use tape_rpc::RpcError;

    use super::should_retry_delete;
    use crate::error::TapedriveError;

    // stale proof visibility retries; a genuinely missing track does not
    #[test]
    fn retry_predicate() {
        assert!(should_retry_delete(&TapedriveError::Peer(
            ApiError::StaleTrackProof
        )));
        assert!(!should_retry_delete(&TapedriveError::NotFound));
    }

    // a delete refused for an immutable track fails at once
    #[test]
    fn immutable_no_retry() {
        assert!(!should_retry_delete(&TapedriveError::Immutable));
    }

    // an expired delete never landed, so a fresh one goes out
    #[test]
    fn expired_retry() {
        let expired = TapedriveError::Rpc(RpcError::TransactionExpired(Txid::default()));

        assert!(should_retry_delete(&expired));
        assert!(should_retry_delete(&TapedriveError::Rpc(
            RpcError::BlockhashExpired
        )));
        assert!(!should_retry_delete(&TapedriveError::Rpc(
            RpcError::MissingTxMetadata
        )));
    }
}
