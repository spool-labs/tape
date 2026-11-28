//! Deletes a file from its tape, for a queued delete and for the file a landed put replaced, under the bucket lock and the per-pass limit.

use std::time::Duration;

use tokio::time::timeout;
use tracing::{debug, warn};

use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_sdk::error::TapedriveError;
use tape_store::types::{PendingOp, PendingWrite};
use tape_store_api::Store;

use super::run::WriteDrain;

/// One delete runs this long in a pass, so a large file's chunks don't hold every bucket's work
const DELETE_PASS_LIMIT: Duration = Duration::from_secs(20);

impl<Db, Cluster, Blockchain> WriteDrain<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    /// Delete the file a queued delete is for, returning its track once the delete is finished
    ///
    /// A key that is already gone is a success.
    pub async fn delete(
        &self,
        tape: Address,
        key: &[u8],
        landed: Option<Address>,
    ) -> Result<Option<Address>, TapedriveError> {
        let track = match landed {
            Some(track) => Some(track),
            None => self.indexed_track(tape, key)?,
        };
        let Some(track) = track else {
            return Ok(Some(Address::default()));
        };

        match self.delete_file(tape, track).await? {
            true => Ok(Some(track)),
            false => Ok(None),
        }
    }

    /// Delete the file a landed put replaced, returning whether nothing is left to clean up
    ///
    /// A large file takes several passes. A cleanup that fails is given up,
    /// and the old file stays on the tape for a sweep.
    pub async fn clean_up(&self, tape: Address, key: &[u8], write: &PendingWrite) -> bool {
        let PendingOp::Put { old_track: Some(old_track), .. } = write.op else {
            return true;
        };
        if self.is_paused() {
            return false;
        }

        match self.delete_file(tape, old_track).await {
            Ok(false) => return false,
            Ok(true) => {}
            Err(error) => {
                debug!(%error, %tape, %old_track, "s3 drain: overwrite delete failed, old file left for a sweep");
            }
        }
        self.set_replaced(tape, key, write, None);
        true
    }

    /// Record the file a put replaced, so `clean_up` deletes it before the entry is reaped
    ///
    /// A put that replaced nothing, or kept the track its key held, records nothing.
    pub fn set_replaced(&self, tape: Address, key: &[u8], write: &PendingWrite, replaced: Option<Address>) {
        if let Err(error) = self.staging.set_old_track(tape, key, write.seq, replaced) {
            warn!(%error, %tape, "s3 drain: recording a replaced file failed");
        }
    }

    /// Delete the file at `track` with its chunks, returning whether the delete finished
    ///
    /// An upload holds the bucket's lock for its whole write, so a delete
    /// under the same lock never runs against one that reuses the file's
    /// chunks, and a busy bucket is left for a later pass. A large file stops
    /// at `DELETE_PASS_LIMIT` and carries on in a later pass, since its
    /// manifest goes last.
    async fn delete_file(&self, tape: Address, track: Address) -> Result<bool, TapedriveError> {
        let Some(_guard) = self.staging.try_lock_tape(tape) else {
            return Ok(false);
        };
        let delete = self.write_ctx.delete_object(self.context.as_ref(), tape, track);
        match timeout(DELETE_PASS_LIMIT, delete).await {
            Ok(Ok(())) | Ok(Err(TapedriveError::NotFound)) => Ok(true),
            Ok(Err(error)) => Err(error),
            Err(_) => Ok(false),
        }
    }
}
