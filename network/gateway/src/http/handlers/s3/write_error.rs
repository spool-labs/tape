//! Maps a failed write onto the S3 error it answers with.

use std::time::Duration;

use tape_api::instruction::MAX_NAME_LEN;
use tape_privacy::errors::PrivacyError;
use tape_protocol::api::ApiError;
use tape_rpc::RpcError;
use tape_sdk::error::{TapedriveError, UploadError};

use super::error::S3Error;
use super::stored_names::immutable_object;
use super::upload::chunked::is_digest_mismatch;
use super::upload::private::plain_private_upload;

pub fn s3_write_error(error: TapedriveError) -> S3Error {
    if is_operator_auth_failure(&error) {
        tracing::warn!(%error, "s3 write denied: tape has not delegated to this gateway");
        return S3Error::AccessDenied(
            "the bucket tape has not delegated writes to this gateway".to_string(),
        );
    }
    match error {
        TapedriveError::InvalidArgument(message) => S3Error::InvalidRequest(message),
        TapedriveError::NotFound => S3Error::NoSuchKey,
        TapedriveError::Immutable => immutable_object(),
        TapedriveError::Io(error) if is_digest_mismatch(&error) => S3Error::ContentSha256Mismatch,
        // A peer rate limit surfaces from the write pipeline wrapped in the
        // upload error, and from reads as the dedicated variant.
        TapedriveError::RateLimited { retry_after }
        | TapedriveError::Upload(UploadError::Peer(ApiError::RateLimited { retry_after })) => {
            S3Error::slow_down(retry_after.unwrap_or(Duration::from_secs(1)))
        }
        // The write engine found plain bytes going to a private track.
        TapedriveError::Privacy(PrivacyError::PlainBytes | PrivacyError::LandedPlain) => {
            plain_private_upload()
        }
        // A name grows when it is encrypted, so an object key under the limit can pass it.
        TapedriveError::Privacy(PrivacyError::NameTooLong { length }) => S3Error::InvalidRequest(
            format!("object key takes {length} bytes once encrypted, and the limit is {MAX_NAME_LEN}"),
        ),
        other @ (TapedriveError::MissingPayer
        | TapedriveError::Privacy(_)
        | TapedriveError::Rpc(_)
        | TapedriveError::Upload(_)
        | TapedriveError::Download(_)
        | TapedriveError::Certification(_)
        | TapedriveError::Network(_)
        | TapedriveError::Peer(_)
        | TapedriveError::Encoding(_)
        | TapedriveError::CommitmentMismatch
        | TapedriveError::InsufficientCapacity { .. }
        | TapedriveError::TrackLeftTape
        | TapedriveError::Io(_)
        | TapedriveError::Stream(_)
        | TapedriveError::ReaderKeyNotRegistered(_)) => S3Error::Internal(other.to_string()),
    }
}

/// Build the `NotImplemented` error for a *write* operation, distinguishing
/// whether delegate signing is even possible.
pub fn write_not_implemented(writes_enabled: bool, operation: &str) -> S3Error {
    if writes_enabled {
        S3Error::NotImplemented(format!("S3 {operation} is not implemented yet"))
    } else {
        S3Error::NotImplemented(format!(
            "S3 {operation} is unavailable: no delegate key configured (gateway.s3.delegate_key)"
        ))
    }
}

/// Whether a write-pipeline error is an on-chain operator-authorization
/// rejection.
fn is_operator_auth_failure(error: &TapedriveError) -> bool {
    match error {
        TapedriveError::Rpc(RpcError::Transaction { message, .. }) => {
            message.to_ascii_lowercase().contains("invalid account data")
        }
        TapedriveError::Rpc(_)
        | TapedriveError::MissingPayer
        | TapedriveError::Upload(_)
        | TapedriveError::Download(_)
        | TapedriveError::Certification(_)
        | TapedriveError::Network(_)
        | TapedriveError::Peer(_)
        | TapedriveError::Encoding(_)
        | TapedriveError::CommitmentMismatch
        | TapedriveError::NotFound
        | TapedriveError::Immutable
        | TapedriveError::TrackLeftTape
        | TapedriveError::RateLimited { .. }
        | TapedriveError::InsufficientCapacity { .. }
        | TapedriveError::InvalidArgument(_)
        | TapedriveError::Io(_)
        | TapedriveError::Stream(_)
        | TapedriveError::Privacy(_)
        | TapedriveError::ReaderKeyNotRegistered(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // write-pipeline errors map onto the S3 surface
    #[test]
    fn error_mapping() {
        // A bad name/oversized inline payload is a client error.
        assert!(matches!(
            s3_write_error(TapedriveError::InvalidArgument("bad name".into())),
            S3Error::InvalidRequest(_)
        ));
        // A missing track (e.g. already deleted) maps to NoSuchKey.
        assert!(matches!(
            s3_write_error(TapedriveError::NotFound),
            S3Error::NoSuchKey
        ));
        // A delete of an immutable object is denied, as S3 Object Lock answers.
        assert!(matches!(
            s3_write_error(TapedriveError::Immutable),
            S3Error::AccessDenied(_)
        ));
        // An on-chain operator-authorization rejection (the tape has not
        // delegated writes to this gateway) surfaces as a transaction error whose
        // message carries the program's `InvalidAccountData`; it maps to
        // AccessDenied (403), not InternalError.
        assert!(matches!(
            s3_write_error(TapedriveError::Rpc(RpcError::Transaction {
                err: None,
                message: "Error processing Instruction 0: invalid account data for instruction"
                    .into(),
                simulated: false,
            })),
            S3Error::AccessDenied(_)
        ));
        // A genuine transaction failure that is *not* the operator-auth signal
        // stays an InternalError — only the recognized signal is re-mapped.
        assert!(matches!(
            s3_write_error(TapedriveError::Rpc(RpcError::Transaction {
                err: None,
                message: "blockhash expired".into(),
                simulated: false,
            })),
            S3Error::Internal(_)
        ));
        // Everything else collapses to InternalError.
        assert!(matches!(
            s3_write_error(TapedriveError::CommitmentMismatch),
            S3Error::Internal(_)
        ));
    }

    // plain bytes the write engine refused for a private track are a client error, and so is a key too long once encrypted
    #[test]
    fn privacy_errors() {
        let refused = s3_write_error(PrivacyError::PlainBytes.into());
        let landed = s3_write_error(PrivacyError::LandedPlain.into());
        let long = s3_write_error(PrivacyError::NameTooLong { length: MAX_NAME_LEN + 1 }.into());
        let other = s3_write_error(PrivacyError::MissingKey.into());

        assert!(matches!(refused, S3Error::InvalidRequest(_)));
        assert!(matches!(landed, S3Error::InvalidRequest(_)));
        assert!(matches!(long, S3Error::InvalidRequest(_)));
        assert!(matches!(other, S3Error::Internal(_)));
    }
}
