//! Chain-side discovery of which snapshot epochs this node needs to replay.
//!
//! Delegates to `tape_protocol::bootstrap::discover_missing_snapshot_epochs` so
//! nodes, gateways, explorer, and the dashboard share one discovery rule.

use tape_core::types::EpochNumber;
use tape_protocol::bootstrap::discover_missing_snapshot_epochs;
use tape_protocol::Api;
use tape_rpc::{CommitmentLevel, Rpc};
use tape_store::ops::MetaOps;
use tape_store_api::Store;
use tracing::debug;

use crate::context::NodeContext;
use crate::core::error::NodeError;

/// Compute the ordered range of snapshot epochs this node still needs to
/// replay, oldest -> newest.
pub async fn discover_missing_epochs<Db, Cluster, Blockchain>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    current: EpochNumber,
) -> Result<Vec<EpochNumber>, NodeError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let cursor = context
        .store
        .get_bootstrap_target_epoch()
        .map_err(|error| NodeError::Store(format!("get_bootstrap_target_epoch: {error}")))?;

    let epochs = discover_missing_snapshot_epochs(
        &context.rpc,
        current,
        cursor,
        CommitmentLevel::Confirmed,
    )
    .await
    .map_err(NodeError::Rpc)?;

    debug!(
        cursor = cursor.map(|e| e.0),
        current = current.0,
        count = epochs.len(),
        "bootstrap: epochs to replay"
    );
    Ok(epochs)
}

#[cfg(test)]
mod tests {
    use tape_api::program::tapedrive::{self, snapshot_tape_pda};
    use tape_api::state::Tape;
    use tape_core::types::EpochNumber;
    use tape_store::ops::MetaOps;

    use super::discover_missing_epochs;
    use crate::harness::{NodeHarness, TestContext};

    async fn context_at(epoch: EpochNumber) -> TestContext {
        NodeHarness::builder()
            .nodes(25)
            .epoch(epoch)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness")
            .ctx_for(0)
    }

    fn write_snapshot_tape(context: &TestContext, epoch: EpochNumber) {
        let tape = Tape::snapshot(epoch);
        let (address, _) = snapshot_tape_pda(epoch);
        context
            .rpc
            .rpc()
            .set_account_data(address, tapedrive::ID, &tape.pack())
            .expect("write snapshot tape");
    }

    #[tokio::test]
    async fn empty_when_no_finalized_snapshots() {
        let context = context_at(EpochNumber(3)).await;
        // No snapshot tape written for prev or prev-prev.
        let epochs = discover_missing_epochs(context.as_ref(), context.state().epoch())
            .await
            .unwrap();
        assert!(epochs.is_empty());
    }

    #[tokio::test]
    async fn empty_at_epoch_zero() {
        let context = context_at(EpochNumber(0)).await;
        let epochs = discover_missing_epochs(context.as_ref(), context.state().epoch())
            .await
            .unwrap();
        assert!(epochs.is_empty());
    }

    // Without a sync cursor, discovery starts from the first snapshot epoch.
    #[tokio::test]
    async fn range_without_cursor() {
        let context = context_at(EpochNumber(4)).await;
        // prev (3) has a finalized snapshot tape, no cursor -> start = 0.
        write_snapshot_tape(&context, EpochNumber(3));

        let epochs = discover_missing_epochs(context.as_ref(), context.state().epoch())
            .await
            .unwrap();
        assert_eq!(
            epochs,
            vec![
                EpochNumber(0),
                EpochNumber(1),
                EpochNumber(2),
                EpochNumber(3),
            ]
        );
    }

    // Falls back to epoch-2 when the previous epoch snapshot is missing.
    #[tokio::test]
    async fn fallback_to_prev_prev() {
        let context = context_at(EpochNumber(5)).await;
        // prev (4) has no snapshot tape, prev_prev (3) does.
        write_snapshot_tape(&context, EpochNumber(3));

        let epochs = discover_missing_epochs(context.as_ref(), context.state().epoch())
            .await
            .unwrap();
        assert_eq!(epochs.last(), Some(&EpochNumber(3)));
        assert_eq!(epochs.len(), 4);
    }

    #[tokio::test]
    async fn resumes_from_cursor() {
        let context = context_at(EpochNumber(10)).await;
        write_snapshot_tape(&context, EpochNumber(9));
        context
            .store
            .set_bootstrap_target_epoch(EpochNumber(6))
            .unwrap();

        let epochs = discover_missing_epochs(context.as_ref(), context.state().epoch())
            .await
            .unwrap();
        assert_eq!(
            epochs,
            vec![
                EpochNumber(7),
                EpochNumber(8),
                EpochNumber(9),
            ]
        );
    }

    #[tokio::test]
    async fn empty_when_cursor_caught_up() {
        let context = context_at(EpochNumber(10)).await;
        write_snapshot_tape(&context, EpochNumber(9));
        // Cursor already at or past the newest finalized epoch.
        context
            .store
            .set_bootstrap_target_epoch(EpochNumber(9))
            .unwrap();

        let epochs = discover_missing_epochs(context.as_ref(), context.state().epoch())
            .await
            .unwrap();
        assert!(epochs.is_empty());
    }

    #[tokio::test]
    async fn prev_prev_missing_returns_empty() {
        let context = context_at(EpochNumber(5)).await;
        // Neither prev (4) nor prev_prev (3) has a snapshot tape.

        let epochs = discover_missing_epochs(context.as_ref(), context.state().epoch())
            .await
            .unwrap();
        assert!(epochs.is_empty());
    }
}
