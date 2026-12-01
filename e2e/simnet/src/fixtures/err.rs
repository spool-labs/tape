use anyhow::Error;
use tape_api::errors::{ProgramError, TapeError};

fn program_error(error: &Error) -> Option<ProgramError> {
    for cause in error.chain() {
        if let Some(code) = ProgramError::from_error_string(&cause.to_string()) {
            return Some(code);
        }
    }
    None
}

/// True when pool advancement was already processed for current epoch.
pub fn adv_done(error: &Error) -> bool {
    matches!(
        program_error(error),
        Some(ProgramError::Tape(TapeError::AlreadyAdvanced))
    )
}

/// True when the program refused a second join for the same epoch.
pub fn is_already_joined(error: &Error) -> bool {
    matches!(
        program_error(error),
        Some(ProgramError::Tape(TapeError::AlreadyJoined))
    )
}
