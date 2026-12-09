//! Error types for API operations.

use std::time::Duration;
use tape_core::types::StorageUnits;
use tape_crypto::Address;
use tape_peer::score::PeerOutcome;
use tape_retry::Retryable;

#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("node not found in directory: {0:?}")]
    NodeUnresolved(Address),

    #[error("not found")]
    NotFound,

    #[error("connection failed: {0}")]
    ConnectionFailed(String),

    #[error("request timed out")]
    Timeout,

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("server error {status}: {message}")]
    ServerError { status: u16, message: String },

    #[error("rate limited")]
    RateLimited { retry_after: Option<Duration> },

    #[error("not responsible for this spool")]
    NotResponsible,

    #[error("object blacklisted by peer")]
    BlacklistedObject,

    #[error("not in committee")]
    NotInCommittee,

    #[error("stale track proof")]
    StaleTrackProof,

    #[error("upload window expired")]
    UploadWindowExpired,

    #[error("peer error: {0}")]
    Other(String),
}

impl Retryable for ApiError {
    fn is_retryable(&self) -> bool {
        match self {
            Self::ConnectionFailed(_)
            | Self::Timeout
            | Self::StaleTrackProof
            | Self::RateLimited { .. } => true,
            Self::ServerError { status, .. } => matches!(status, 408 | 500 | 502 | 503 | 504),
            Self::NotFound
            | Self::NotResponsible
            | Self::BlacklistedObject
            | Self::NotInCommittee
            | Self::UploadWindowExpired
            | Self::NodeUnresolved(_)
            | Self::Serialization(_)
            | Self::Other(_) => false,
        }
    }
}

/// How a peer did in a call that failed: one that answered it doesn't hold
/// the data worked; anything else is the peer down, too slow, or refusing
pub fn get_call_outcome(error: &ApiError, elapsed: Duration) -> PeerOutcome {
    let bytes = StorageUnits(0);
    match error {
        ApiError::NotFound | ApiError::NotResponsible | ApiError::UploadWindowExpired => {
            PeerOutcome::Worked { bytes, elapsed }
        }
        ApiError::ConnectionFailed(_) | ApiError::NodeUnresolved(_) => {
            PeerOutcome::Down
        }
        ApiError::Timeout => PeerOutcome::TooSlow,
        ApiError::RateLimited { retry_after } => {
            PeerOutcome::Refused { wait: *retry_after }
        }
        ApiError::Serialization(_)
        | ApiError::ServerError { .. }
        | ApiError::BlacklistedObject
        | ApiError::NotInCommittee
        | ApiError::StaleTrackProof
        | ApiError::Other(_) => PeerOutcome::Refused { wait: None },
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tape_core::types::StorageUnits;
    use tape_peer::score::PeerOutcome;
    use tape_retry::Retryable;

    use super::{get_call_outcome, ApiError};

    // a peer that holds none of it worked; a refusal keeps the wait it asked
    // for, and a timeout is too slow
    #[test]
    fn call_outcomes() {
        let elapsed = Duration::from_secs(1);
        let wait = Some(Duration::from_secs(9));
        let limited = ApiError::RateLimited { retry_after: wait };
        let worked = PeerOutcome::Worked { bytes: StorageUnits(0), elapsed };

        assert_eq!(get_call_outcome(&ApiError::NotResponsible, elapsed), worked);
        let refused = PeerOutcome::Refused { wait };
        assert_eq!(get_call_outcome(&limited, elapsed), refused);
        let slow = get_call_outcome(&ApiError::Timeout, elapsed);
        assert_eq!(slow, PeerOutcome::TooSlow);
    }

    // A stale proof is a transient view mismatch and should be retried.
    #[test]
    fn stale_track_proof_is_retryable() {
        assert!(ApiError::StaleTrackProof.is_retryable());
    }

    #[test]
    fn blacklisted_object_is_not_retryable() {
        assert!(!ApiError::BlacklistedObject.is_retryable());
    }

    // UploadWindowExpired is non-retryable and classified as worked.
    #[test]
    fn upload_window_expired_outcome() {
        let elapsed = Duration::from_secs(1);
        let worked = PeerOutcome::Worked { bytes: StorageUnits(0), elapsed };
        assert!(!ApiError::UploadWindowExpired.is_retryable());
        assert_eq!(get_call_outcome(&ApiError::UploadWindowExpired, elapsed), worked);
    }
}
