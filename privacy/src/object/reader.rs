//! The reader check that encryption and decryption share

use std::io::{ErrorKind, Read};

use crate::object::errors::ObjectError;

const PROBE_BYTES: usize = 1;

/// Report whether a reader has no byte left, by trying to read one
pub fn is_at_end(reader: &mut impl Read) -> Result<bool, ObjectError> {
    let mut probe = [0u8; PROBE_BYTES];
    match reader.read_exact(&mut probe) {
        Ok(()) => Ok(false),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(true),
        Err(error) => Err(ObjectError::from_io(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // a reader is at its end once every byte is read
    #[test]
    fn at_end() {
        let mut empty = &b""[..];
        let mut full = &b"x"[..];

        assert_eq!(is_at_end(&mut empty), Ok(true));
        assert_eq!(is_at_end(&mut full), Ok(false));
        assert_eq!(is_at_end(&mut full), Ok(true));
    }
}
