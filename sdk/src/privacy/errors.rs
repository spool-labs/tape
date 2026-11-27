//! The reasons a private write or read is refused

use std::io;

use thiserror::Error;

use tape_api::instruction::MAX_NAME_LEN;
use tape_privacy::file::errors::FileError;
use tape_privacy::keys::errors::KeyError;
use tape_privacy::names::errors::NameError;
use tape_privacy::share::errors::ShareError;

use crate::error::TapedriveError;

/// The reasons a private write or read is refused
#[derive(Debug, Error)]
pub enum PrivacyError {
    #[error("a private write needs an encryption key, or bytes that are already an encrypted file")]
    PlainBytes,

    #[error("this operator holds no encryption key")]
    MissingKey,

    #[error("name is outside the path this read key opens")]
    OutsidePath,

    #[error("encrypted name is {length} bytes, the limit is {MAX_NAME_LEN}")]
    NameTooLong { length: usize },

    #[error("share token does not belong to this share file")]
    BadToken,

    #[error("the track landed private with plain bytes, set the private flag on writes to this tape")]
    LandedPlain,

    #[error("the tape's object listing holds no name for this track")]
    NameNotListed,

    #[error(transparent)]
    Key(#[from] KeyError),

    #[error(transparent)]
    Name(#[from] NameError),

    #[error(transparent)]
    File(#[from] FileError),

    #[error(transparent)]
    Share(#[from] ShareError),
}

/// Carry a file error through a reader or a writer that seals or opens
pub(crate) fn to_io_error(error: FileError) -> io::Error {
    io::Error::other(error)
}

/// Bring a file error back out of a write or a read that failed on io
pub(crate) fn restore_file_error(error: TapedriveError) -> TapedriveError {
    let TapedriveError::Io(error) = error else {
        return error;
    };

    from_io_error(error)
}

/// Bring a file error back out of an io error
pub(crate) fn from_io_error(error: io::Error) -> TapedriveError {
    let Some(inner) = error.get_ref() else {
        return TapedriveError::Io(error);
    };

    match inner.downcast_ref::<FileError>() {
        Some(file_error) => PrivacyError::File(file_error.clone()).into(),
        None => TapedriveError::Io(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // a file error survives the trip through an io error
    #[test]
    fn file_error_round_trip() {
        let carried = to_io_error(FileError::ContentChanged);

        let restored = restore_file_error(TapedriveError::Io(carried));

        assert!(matches!(
            restored,
            TapedriveError::Privacy(PrivacyError::File(FileError::ContentChanged))
        ));
    }

    // an io error that carries no file error stays an io error
    #[test]
    fn plain_io_error() {
        let plain = io::Error::other("disk");

        let restored = restore_file_error(TapedriveError::Io(plain));

        assert!(matches!(restored, TapedriveError::Io(_)));
    }
}
