//! Makes one entry's chain attempt and applies its result to the queue row: landed, dropped, backed off, parked.

use std::time::{Duration, Instant};

use tracing::warn;

use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_sdk::error::TapedriveError;
use tape_store::types::{PendingOp, PendingState, PendingWrite};
use tape_store_api::Store;

use crate::metrics;
use super::failure::{Failure, classify};
use super::retry::MAX_ATTEMPTS;
use super::run::WriteDrain;

/// How often one bucket's transient outage is logged, however many entries hit it.
const OUTAGE_LOG_INTERVAL: Duration = Duration::from_secs(60);

impl<Db, Cluster, Blockchain> WriteDrain<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    /// Try the chain write for one entry, honouring its backoff.
    pub async fn attempt(&self, tape: Address, key: &[u8], write: &PendingWrite) -> bool {
        if self.is_paused() || !self.retries.is_due(tape, key) {
            return false;
        }

        match self.write_chain(tape, key, write).await {
            Ok(Some(track)) => self.landed(tape, key, write, track),
            // a delete that found its bucket busy, or ran to its limit, carries on in the next pass
            Ok(None) => {}
            Err(TapedriveError::Immutable) => return self.drop_refused(tape, key, write),
            Err(TapedriveError::TrackLeftTape) => return self.drop_left(tape, key, write),
            Err(error) => self.record_failure(tape, key, write, &error),
        }
        // The index has not seen the write yet, so the entry stays.
        false
    }

    /// Drop a queued delete of an immutable track. The chain never takes it,
    /// and the entry would hide the object for as long as it stayed.
    fn drop_refused(&self, tape: Address, key: &[u8], write: &PendingWrite) -> bool {
        warn!(
            %tape,
            key = %String::from_utf8_lossy(key),
            "s3 drain: delete dropped, the track is immutable"
        );
        if let Err(error) = self.staging.remove(tape, key, write.seq) {
            warn!(%error, %tape, "s3 drain: dropping a refused delete failed");
            return false;
        }
        self.retries.clear(tape, key);
        true
    }

    /// Drop a queued write whose tape was closed, rewound or renewed while the
    /// write was in flight. Its track left the tape before it certified, and
    /// the write was accepted for the tape as it was.
    pub fn drop_left(&self, tape: Address, key: &[u8], write: &PendingWrite) -> bool {
        warn!(
            %tape,
            key = %String::from_utf8_lossy(key),
            "s3 drain: write dropped, its tape was closed, rewound or renewed in mid-write"
        );
        if let Err(error) = self.staging.remove(tape, key, write.seq) {
            warn!(%error, %tape, "s3 drain: dropping a write its tape left behind failed");
            return false;
        }
        self.retries.clear(tape, key);
        true
    }

    /// Record that an entry's write reached the chain as `track`
    pub fn landed(&self, tape: Address, key: &[u8], write: &PendingWrite, track: Address) {
        self.retries.clear(tape, key);
        metrics::inc_pending_write("landed");
        // Superseded in flight: the track went to the entry that replaced it.
        if let Err(error) =
            self.staging.set_state(tape, key, write.seq, PendingState::Landed { track })
        {
            warn!(%error, %tape, "s3 drain: marking an entry landed failed");
        }
    }

    /// Perform one entry's chain operation, returning the track it settled on, or nothing for a delete that is not finished
    async fn write_chain(
        &self,
        tape: Address,
        key: &[u8],
        write: &PendingWrite,
    ) -> Result<Option<Address>, TapedriveError> {
        match write.op {
            PendingOp::Put { content_type, old_track, etag, flags, .. } => {
                let (track, replaced) =
                    self.put(tape, key, content_type, old_track, etag, flags).await?;
                self.set_replaced(tape, key, write, replaced);
                Ok(Some(track))
            }
            PendingOp::Delete { track } => self.delete(tape, key, track).await,
        }
    }

    /// Record a failed attempt and back off; only permanent failures count towards parking.
    pub fn record_failure(
        &self,
        tape: Address,
        key: &[u8],
        write: &PendingWrite,
        error: &TapedriveError,
    ) {
        let failure = classify(error);
        let attempts = self.retries.back_off(tape, key, failure);
        match failure {
            Failure::Busy | Failure::Transient => {
                self.log_outage(tape, error);
                return;
            }
            Failure::Permanent => {}
        }

        warn!(
            %error,
            %tape,
            key = %String::from_utf8_lossy(key),
            attempts,
            "s3 drain: chain write rejected, will retry"
        );
        if attempts < MAX_ATTEMPTS {
            return;
        }
        if matches!(write.state, PendingState::Failed { .. }) {
            return;
        }
        metrics::inc_pending_write("failed");
        let state = PendingState::Failed {
            error: error.to_string(),
            attempts,
        };
        if let Err(store_error) = self.staging.set_state(tape, key, write.seq, state) {
            warn!(%store_error, %tape, "s3 drain: marking an entry failed did not stick");
        }
    }

    /// Log one bucket's outage at most once a minute.
    fn log_outage(&self, tape: Address, error: &TapedriveError) {
        let Ok(mut logged) = self.outage_logged.lock() else {
            return;
        };
        let now = Instant::now();
        match logged.get(&tape) {
            Some(last) if now.duration_since(*last) < OUTAGE_LOG_INTERVAL => return,
            Some(_) => {}
            None => {}
        }
        logged.insert(tape, now);
        warn!(%error, %tape, "s3 drain: chain unreachable, queue holding");
    }

}
