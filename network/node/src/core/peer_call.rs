use std::future::Future;

use tape_crypto::Address;
use tape_protocol::api::ApiError;
use tape_retry::{retry_if, RetryConfig, Retryable};
use tokio_util::sync::CancellationToken;
use tracing::info;

pub async fn call_peer<T, F, Fut>(
    retry: RetryConfig,
    node: Address,
    cancel: Option<&CancellationToken>,
    f: F,
) -> Result<T, ApiError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, ApiError>>,
{
    retry_if(
        retry,
        cancel,
        f,
        |e| {
            info!("peer call to {} failed: {e}", node);
            ApiError::is_retryable(e)
        },
    )
    .await
}
