//! Error types for SDK operations.

use std::io;
use std::time::Duration;

use tape_core::types::{SpoolIndex, StorageUnits};
use tape_crypto::address::Address;
use tape_digest::errors::DigestError;
use tape_privacy::errors::PrivacyError;
use tape_privacy::object::errors::ObjectError;
use tape_protocol::ApiError;
use thiserror::Error;
use tape_rpc::RpcError;

use tape_peer_manager::PeerManagerError;

/// Errors that can occur during client operations.
#[derive(Debug, Error)]
pub enum ClientError {
    #[error("{0}")]
    Download(#[from] DownloadError),

    #[error("decoding error: {0}")]
    Decoding(String),
}

/// Errors that can occur during upload.
#[derive(Debug, Error)]
pub enum UploadError {
    #[error("insufficient quorum: got {got}, need {need}")]
    InsufficientQuorum { got: usize, need: usize },

    #[error("insufficient slices: got {got}, need {need}")]
    InsufficientSlices { got: usize, need: usize },

    #[error("{0}")]
    Peer(#[from] ApiError),

    #[error("no nodes available")]
    NoNodesAvailable,

    #[error("semaphore error")]
    Semaphore,

    #[error("slice encoding failed: {0}")]
    Encoding(String),

    #[error("network error: {0}")]
    Network(String),

    #[error("invalid slice count: expected {expected}, got {got}")]
    InvalidSliceCount { expected: usize, got: usize },

    #[error("epoch changed during upload: {not_responsible} slices rejected")]
    EpochChanged { not_responsible: usize },

    #[error("upload window expired; register a new track to upload again")]
    UploadWindowExpired,

    #[error("network state holds no valid encoding profile and trust model")]
    NoNetworkParams,
}

/// Errors that can occur during download.
#[derive(Debug, Error)]
pub enum DownloadError {
    #[error("insufficient slices: got {got}, need {need}")]
    InsufficientSlices { got: usize, need: usize },

    #[error("node error: {0}")]
    Node(String),

    #[error("no nodes available")]
    NoNodesAvailable,

    #[error("slice verification failed")]
    VerificationFailed,

    #[error("slice decoding failed: {0}")]
    Decoding(String),

    #[error("invalid slice index: {0}")]
    InvalidSliceIndex(SpoolIndex),
}

/// Errors from the high-level [`Tapedrive`](crate::Tapedrive) client.
#[derive(Debug, Error)]
pub enum TapedriveError {
    #[error("a payer keypair is required for this operation")]
    MissingPayer,

    #[error("{0}")]
    Rpc(#[from] RpcError),

    #[error("upload failed: {0}")]
    Upload(#[from] UploadError),

    #[error("download failed: {0}")]
    Download(#[from] ClientError),

    #[error("network error: {0}")]
    Network(#[from] PeerManagerError),

    #[error("{0}")]
    Peer(ApiError),

    #[error("rate limited")]
    RateLimited { retry_after: Option<Duration> },

    #[error("encoding error: {0}")]
    Encoding(String),

    #[error("commitment mismatch")]
    CommitmentMismatch,

    #[error("not found")]
    NotFound,

    #[error("track is immutable and can't be deleted")]
    Immutable,

    #[error("the track left its tape: the tape was closed, rewound or renewed")]
    TrackLeftTape,

    #[error("insufficient capacity: need {need}, available {available}")]
    InsufficientCapacity {
        need: StorageUnits,
        available: StorageUnits,
    },

    #[error("{0}")]
    InvalidArgument(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Stream(String),

    #[error("privacy error: {0}")]
    Privacy(#[from] PrivacyError),

    #[error("reader {0} has not registered a post-quantum encryption key on-chain")]
    ReaderNotRegistered(Address),
}

/// Rate limiting gets its own variant so callers can back off without string matching.
impl From<ApiError> for TapedriveError {
    fn from(error: ApiError) -> Self {
        match error {
            ApiError::RateLimited { retry_after } => Self::RateLimited { retry_after },
            other => Self::Peer(other),
        }
    }
}

/// Carry an object error through a reader that encrypts or a writer that decrypts
pub(crate) fn to_io_error(error: ObjectError) -> io::Error {
    io::Error::other(error)
}

/// Carry a privacy error through a writer that decrypts
pub(crate) fn privacy_to_io_error(error: PrivacyError) -> io::Error {
    io::Error::other(error)
}

/// Bring an object or privacy error back out of a write or a read that failed on io
pub(crate) fn restore_object_error(error: TapedriveError) -> TapedriveError {
    let TapedriveError::Io(error) = error else {
        return error;
    };

    from_io_error(error)
}

/// Bring an object or privacy error back out of an io error
pub(crate) fn from_io_error(error: io::Error) -> TapedriveError {
    let is_privacy = error
        .get_ref()
        .is_some_and(|inner| inner.is::<PrivacyError>() || inner.is::<ObjectError>());
    if !is_privacy {
        return TapedriveError::Io(error);
    }

    let inner = error.into_inner().expect("checked inner error");
    match inner.downcast::<PrivacyError>() {
        Ok(privacy_error) => TapedriveError::Privacy(*privacy_error),
        Err(inner) => match inner.downcast::<ObjectError>() {
            Ok(object_error) => PrivacyError::Object(*object_error).into(),
            Err(_) => unreachable!("checked inner error type"),
        },
    }
}

/// Bring a refused hash pass back out of an io error, as the object error an encrypted write gives for it
pub(crate) fn restore_digest_error(error: TapedriveError) -> TapedriveError {
    let TapedriveError::Io(error) = error else {
        return error;
    };
    let Some(inner) = error.get_ref() else {
        return TapedriveError::Io(error);
    };

    match inner.downcast_ref::<DigestError>() {
        Some(refused) => PrivacyError::Object(ObjectError::from_digest(refused.clone())).into(),
        None => TapedriveError::Io(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // an object error survives the trip through an io error
    #[test]
    fn object_error_round_trip() {
        let carried = to_io_error(ObjectError::ContentChanged);

        let restored = restore_object_error(TapedriveError::Io(carried));

        assert!(matches!(
            restored,
            TapedriveError::Privacy(PrivacyError::Object(ObjectError::ContentChanged))
        ));
    }

    // an io error that carries no object error stays an io error
    #[test]
    fn plain_io_error() {
        let plain = io::Error::other("disk");

        let restored = restore_object_error(TapedriveError::Io(plain));

        assert!(matches!(restored, TapedriveError::Io(_)));
    }

    // a refused hash pass comes back as its object error, and a plain io error stays one
    #[test]
    fn digest_error_round_trip() {
        let carried = io::Error::other(DigestError::LengthMismatch);
        let plain = io::Error::other("disk");

        let restored = restore_digest_error(TapedriveError::Io(carried));
        let kept = restore_digest_error(TapedriveError::Io(plain));

        assert!(matches!(
            restored,
            TapedriveError::Privacy(PrivacyError::Object(ObjectError::PayloadLength))
        ));
        assert!(matches!(kept, TapedriveError::Io(_)));
    }

    // rate limited api errors map to the dedicated variant
    #[test]
    fn rate_limited() {
        let error = TapedriveError::from(ApiError::RateLimited {
            retry_after: Some(Duration::from_secs(3)),
        });
        assert!(matches!(
            error,
            TapedriveError::RateLimited { retry_after: Some(retry) } if retry.as_secs() == 3
        ));

        let error = TapedriveError::from(ApiError::NotFound);
        assert!(matches!(error, TapedriveError::Peer(ApiError::NotFound)));
    }

    #[test]
    fn display_avoids_duplicate_prefixes() {
        let rpc = TapedriveError::Rpc(RpcError::Request("boom".into())).to_string();
        assert_eq!(rpc, "RPC request failed: boom");

        let download =
            TapedriveError::Download(ClientError::Download(DownloadError::NoNodesAvailable))
                .to_string();
        assert_eq!(download, "download failed: no nodes available");

        let peer = TapedriveError::Peer(ApiError::Other("nope".into())).to_string();
        assert_eq!(peer, "peer error: nope");

        let upload_peer =
            TapedriveError::Upload(UploadError::Peer(ApiError::Other("nope".into()))).to_string();
        assert_eq!(upload_peer, "upload failed: peer error: nope");

        let stream = TapedriveError::Stream("manifest error: bad header".into()).to_string();
        assert_eq!(stream, "manifest error: bad header");
    }
}
