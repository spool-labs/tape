//! Every key on a tape goes through the one derivation here

use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::keys::errors::KeyError;

/// Derive a key with HKDF-SHA256 and no salt
///
/// The HKDF info is the label followed by the context.
pub fn derive_key<const SIZE: usize>(
    key: &[u8],
    label: &[u8],
    context: &[u8],
) -> Result<Zeroizing<[u8; SIZE]>, KeyError> {
    let hkdf = Hkdf::<Sha256>::new(None, key);
    let mut derived = Zeroizing::new([0u8; SIZE]);
    hkdf.expand_multi_info(&[label, context], derived.as_mut())
        .or(Err(KeyError::Derivation))?;

    Ok(derived)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHORT: usize = 32;
    const LONG: usize = 64;
    const KEY: [u8; SHORT] = [0x0B; SHORT];

    // HKDF-SHA256 gives at most 255 blocks of 32 bytes
    const TOO_LONG: usize = 255 * 32 + 1;

    // RFC 5869 test case 3: no salt and no info
    const RFC_KEY: [u8; 22] = [0x0B; 22];
    const RFC_BYTES: usize = 42;
    const RFC_OUTPUT: &str = "8da4e775a563c18f715f802a063c5a31\
        b8a11f5c5ee1879ec3454e5f3c738d2d9d201395faa4b61a96c8";

    // the derivation matches the RFC 5869 vector that has no salt
    #[test]
    fn rfc_vector() {
        let derived = derive_key::<RFC_BYTES>(&RFC_KEY, b"", b"").expect("key");

        assert_eq!(hex::encode(*derived), RFC_OUTPUT);
    }

    // the info is the label and the context joined, wherever the split is
    #[test]
    fn joined_info() {
        let split = derive_key::<SHORT>(&KEY, b"label", b"context");
        let whole = derive_key::<SHORT>(&KEY, b"labelcontext", b"");

        assert_eq!(split, whole);
        assert!(split.is_ok());
    }

    // another label, context or input key gives another output
    #[test]
    fn separated() {
        let other = [0x0C; SHORT];

        let base = derive_key::<SHORT>(&KEY, b"a", b"x").expect("key");
        let label = derive_key::<SHORT>(&KEY, b"b", b"x").expect("key");
        let context = derive_key::<SHORT>(&KEY, b"a", b"y").expect("key");
        let key = derive_key::<SHORT>(&other, b"a", b"x").expect("key");

        assert_ne!(*base, *label);
        assert_ne!(*base, *context);
        assert_ne!(*base, *key);
    }

    // a 64-byte output starts with the 32-byte output of the same inputs
    #[test]
    fn long_output() {
        let short = derive_key::<SHORT>(&KEY, b"label", b"").expect("key");
        let long = derive_key::<LONG>(&KEY, b"label", b"").expect("key");

        assert_eq!(long[..SHORT], short[..]);
        assert_ne!(long[SHORT..], short[..]);
    }

    // an output longer than HKDF-SHA256 allows is refused
    #[test]
    fn too_long() {
        let derived = derive_key::<TOO_LONG>(&KEY, b"label", b"");

        assert_eq!(derived.err(), Some(KeyError::Derivation));
    }
}
