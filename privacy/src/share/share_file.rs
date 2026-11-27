//! The share file: a token, a path and one path key locked to a reader

use core::fmt;
use core::mem::size_of;

use aes_siv::siv::Aes256Siv;
use aes_siv::KeyInit;

use tape_crypto::ed25519::{Keypair, Pubkey};

use crate::keys::path_key::PathKey;
use crate::names::name::encrypt_name;
use crate::share::errors::ShareError;
use crate::share::lock::{open_key, seal_key, LOCK_BYTES};
use crate::share::lock_secret::LockSecret;

/// This crate writes and reads one share file layout
pub const SHARE_VERSION: u8 = 1;

const LENGTH_BYTES: usize = size_of::<u16>();

// the share-path key belongs to one path, so its SIV needs nothing else
const NO_ASSOCIATED_DATA: [&[u8]; 0] = [];

/// The contents of a share file after its reader opens it
pub struct ShareFile {
    /// The share token. This crate never looks inside it
    pub token: Vec<u8>,
    /// The shared path in plain bytes
    pub path: Vec<u8>,
    /// The shared path in its encrypted form
    pub encrypted_path: Vec<u8>,
    /// The key of the shared path
    pub key: PathKey,
}

impl fmt::Debug for ShareFile {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ShareFile(redacted)")
    }
}

/// Write a share file for one reader's keypair to open
///
/// `start` is the path key the owner starts from, the top path key for a
/// whole tape. The shared key and the encrypted path both come from `start`
/// and `path` here, so they always belong together.
pub fn seal_share(
    token: &[u8],
    start: &PathKey,
    path: &[u8],
    reader: &Pubkey,
) -> Result<Vec<u8>, ShareError> {
    let secret = LockSecret::try_new()?;

    seal_share_with_secret(token, start, path, reader, secret)
}

/// Write a share file under a lock secret from the caller
pub fn seal_share_with_secret(
    token: &[u8],
    start: &PathKey,
    path: &[u8],
    reader: &Pubkey,
    secret: LockSecret,
) -> Result<Vec<u8>, ShareError> {
    let key = start.descend(path)?;
    let encrypted_path = encrypt_name(start, path)?;
    let sealed_path = seal_path(&key, path)?;

    let mut share = vec![SHARE_VERSION];
    push_field(&mut share, token, ShareError::TokenTooLong)?;
    push_field(&mut share, encrypted_path.as_bytes(), ShareError::PathTooLong)?;
    let lock = seal_key(&key, reader, &share, secret)?;
    share.extend_from_slice(&lock);
    push_field(&mut share, &sealed_path, ShareError::PathTooLong)?;

    Ok(share)
}

/// Open a share file with the reader's keypair
pub fn open_share(
    bytes: &[u8],
    reader: &Keypair,
) -> Result<ShareFile, ShareError> {
    let (token, rest) = split_front(bytes)?;
    let (encrypted_path, rest) = split_field(rest)?;
    let front = &bytes[..bytes.len() - rest.len()];
    let (lock, rest) = rest
        .split_first_chunk::<LOCK_BYTES>()
        .ok_or(ShareError::Truncated)?;
    let (sealed_path, rest) = split_field(rest)?;
    if !rest.is_empty() {
        return Err(ShareError::TrailingBytes);
    }

    let key = open_key(lock, reader, front)?;
    let path = open_path(&key, sealed_path)?;

    Ok(ShareFile {
        token: token.to_vec(),
        path,
        encrypted_path: encrypted_path.to_vec(),
        key,
    })
}

/// Read the token off a share file without the reader's key
///
/// Nothing checks the token here. `open_share` fails on a share file whose
/// token was changed.
pub fn read_token(bytes: &[u8]) -> Result<Vec<u8>, ShareError> {
    let (token, _) = split_front(bytes)?;

    Ok(token.to_vec())
}

/// Append a field as its length in two little-endian bytes, then its bytes
fn push_field(
    out: &mut Vec<u8>,
    field: &[u8],
    too_long: ShareError,
) -> Result<(), ShareError> {
    let length = u16::try_from(field.len()).or(Err(too_long))?;
    out.extend_from_slice(&length.to_le_bytes());
    out.extend_from_slice(field);

    Ok(())
}

/// Check the version byte and split the token off the front
fn split_front(bytes: &[u8]) -> Result<(&[u8], &[u8]), ShareError> {
    let (version, rest) = bytes.split_first().ok_or(ShareError::Truncated)?;
    if *version != SHARE_VERSION {
        return Err(ShareError::BadVersion { version: *version });
    }

    split_field(rest)
}

/// Split one length-prefixed field off the front
fn split_field(bytes: &[u8]) -> Result<(&[u8], &[u8]), ShareError> {
    let (length, rest) = bytes
        .split_first_chunk::<LENGTH_BYTES>()
        .ok_or(ShareError::Truncated)?;
    let length = usize::from(u16::from_le_bytes(*length));

    rest.split_at_checked(length).ok_or(ShareError::Truncated)
}

fn seal_path(key: &PathKey, path: &[u8]) -> Result<Vec<u8>, ShareError> {
    let share_path_key = key.share_path_key()?;
    let mut cipher = Aes256Siv::new_from_slice(share_path_key.as_bytes())
        .or(Err(ShareError::Seal))?;

    cipher
        .encrypt(NO_ASSOCIATED_DATA, path)
        .or(Err(ShareError::Seal))
}

fn open_path(key: &PathKey, sealed: &[u8]) -> Result<Vec<u8>, ShareError> {
    let share_path_key = key.share_path_key()?;
    let mut cipher = Aes256Siv::new_from_slice(share_path_key.as_bytes())
        .or(Err(ShareError::PathOpenFailed))?;

    cipher
        .decrypt(NO_ASSOCIATED_DATA, sealed)
        .or(Err(ShareError::PathOpenFailed))
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_crypto::ed25519::SecretKey;

    use crate::keys::path_key::PATH_KEY_BYTES;
    use crate::share::lock::{LOCK_NONCE_BYTES, X25519_KEY_BYTES};

    const TOKEN: &[u8] = b"an opaque share token";
    const PATH: &[u8] = b"photos/2024";
    const EPHEMERAL: [u8; X25519_KEY_BYTES] = [0x55; X25519_KEY_BYTES];
    const NONCE: [u8; LOCK_NONCE_BYTES] = [0x66; LOCK_NONCE_BYTES];
    const SIV_BYTES: usize = 16;
    const VERSION_BYTES: usize = 1;
    const TOKEN_AT: usize = VERSION_BYTES + LENGTH_BYTES;
    const LONGEST_FIELD: usize = u16::MAX as usize;

    fn reader(byte: u8) -> Keypair {
        Keypair::from_secret(SecretKey::from_bytes([byte; 32]))
    }

    fn top() -> PathKey {
        PathKey::new([0x21; PATH_KEY_BYTES])
    }

    fn encrypted_path() -> String {
        encrypt_name(&top(), PATH).expect("encrypted path")
    }

    fn seal_for(reader: &Keypair) -> Vec<u8> {
        seal_share(TOKEN, &top(), PATH, &reader.pubkey()).expect("seal")
    }

    fn seal_fixed(reader: &Keypair) -> Vec<u8> {
        let secret = LockSecret::from_fixed(EPHEMERAL, NONCE);
        let pubkey = reader.pubkey();

        seal_share_with_secret(TOKEN, &top(), PATH, &pubkey, secret)
            .expect("seal")
    }

    fn lock_start() -> usize {
        TOKEN_AT + TOKEN.len() + LENGTH_BYTES + encrypted_path().len()
    }

    // a share file gives its reader the token, both paths and the path's key
    #[test]
    fn round_trip() {
        let reader = reader(1);
        let share = seal_for(&reader);
        let key = top().descend(PATH).expect("path key");

        let opened = open_share(&share, &reader).expect("open");

        assert_eq!(opened.token, TOKEN);
        assert_eq!(opened.path, PATH);
        assert_eq!(opened.encrypted_path, encrypted_path().as_bytes());
        assert_eq!(opened.key.as_bytes(), key.as_bytes());
    }

    // a share of the empty path hands over the starting key itself
    #[test]
    fn whole_tape() {
        let reader = reader(1);
        let share = seal_share(TOKEN, &top(), b"", &reader.pubkey())
            .expect("seal");

        let opened = open_share(&share, &reader).expect("open");

        assert!(opened.path.is_empty());
        assert!(opened.encrypted_path.is_empty());
        assert_eq!(opened.key.as_bytes(), top().as_bytes());
    }

    // the bytes sit in the documented order with the documented lengths
    #[test]
    fn layout() {
        let share = seal_fixed(&reader(1));
        let encrypted = encrypted_path();
        let token_end = TOKEN_AT + TOKEN.len();
        let lock_start = lock_start();
        let lock_end = lock_start + LOCK_BYTES;
        let sealed_bytes = PATH.len() + SIV_BYTES;

        let token_length = &share[VERSION_BYTES..TOKEN_AT];
        let token = &share[TOKEN_AT..token_end];
        let encrypted_length = &share[token_end..token_end + LENGTH_BYTES];
        let encrypted_path = &share[token_end + LENGTH_BYTES..lock_start];
        let path_length = &share[lock_end..lock_end + LENGTH_BYTES];

        assert_eq!(share[0], SHARE_VERSION);
        assert_eq!(token_length, (TOKEN.len() as u16).to_le_bytes());
        assert_eq!(token, TOKEN);
        assert_eq!(encrypted_length, (encrypted.len() as u16).to_le_bytes());
        assert_eq!(encrypted_path, encrypted.as_bytes());
        assert_eq!(path_length, (sealed_bytes as u16).to_le_bytes());
        assert_eq!(share.len(), lock_end + LENGTH_BYTES + sealed_bytes);
    }

    // the debug form shows no token, path or key byte
    #[test]
    fn redacted_debug() {
        let reader = reader(1);
        let opened = open_share(&seal_for(&reader), &reader).expect("open");

        assert_eq!(format!("{opened:?}"), "ShareFile(redacted)");
    }

    // the token reads without the reader's key
    #[test]
    fn token_alone() {
        let share = seal_for(&reader(1));

        assert_eq!(read_token(&share), Ok(TOKEN.to_vec()));
    }

    // another reader's keypair does not open the share file
    #[test]
    fn wrong_reader() {
        let share = seal_for(&reader(1));

        let opened = open_share(&share, &reader(2));

        assert_eq!(opened.err(), Some(ShareError::OpenFailed));
    }

    // a changed token fails the lock
    #[test]
    fn altered_token() {
        let reader = reader(1);
        let mut share = seal_for(&reader);
        share[TOKEN_AT] ^= 0x01;

        let opened = open_share(&share, &reader);

        assert_eq!(opened.err(), Some(ShareError::OpenFailed));
    }

    // a changed encrypted path fails the lock
    #[test]
    fn altered_encrypted() {
        let reader = reader(1);
        let mut share = seal_for(&reader);
        share[lock_start() - 1] ^= 0x01;

        let opened = open_share(&share, &reader);

        assert_eq!(opened.err(), Some(ShareError::OpenFailed));
    }

    // a changed sealed path fails to open under the shared key
    #[test]
    fn altered_path() {
        let reader = reader(1);
        let mut share = seal_for(&reader);
        let last = share.len() - 1;
        share[last] ^= 0x01;

        let opened = open_share(&share, &reader);

        assert_eq!(opened.err(), Some(ShareError::PathOpenFailed));
    }

    // one flipped byte anywhere in the share file fails the open
    #[test]
    fn flipped_byte() {
        let reader = reader(1);
        let share = seal_fixed(&reader);

        for at in 0..share.len() {
            let mut altered = share.clone();
            altered[at] ^= 0x01;

            assert!(open_share(&altered, &reader).is_err(), "byte {at}");
        }
    }

    // a sealed path from a share of another path is refused
    #[test]
    fn foreign_path() {
        let reader = reader(1);
        let mut share = seal_for(&reader);
        let other = seal_share(TOKEN, &top(), b"photos/2025", &reader.pubkey())
            .expect("seal");
        let sealed_path = lock_start() + LOCK_BYTES;
        share.truncate(sealed_path);
        share.extend_from_slice(&other[sealed_path..]);

        let opened = open_share(&share, &reader);

        assert_eq!(opened.err(), Some(ShareError::PathOpenFailed));
    }

    // a share file cut anywhere is refused
    #[test]
    fn truncated() {
        let reader = reader(1);
        let share = seal_fixed(&reader);

        for kept in 0..share.len() {
            let opened = open_share(&share[..kept], &reader);

            assert_eq!(opened.err(), Some(ShareError::Truncated), "{kept}");
        }
    }

    // bytes after the sealed path are refused
    #[test]
    fn trailing_bytes() {
        let reader = reader(1);
        let mut share = seal_for(&reader);
        share.push(0);

        let opened = open_share(&share, &reader);

        assert_eq!(opened.err(), Some(ShareError::TrailingBytes));
    }

    // another version is refused, with or without the reader's key
    #[test]
    fn bad_version() {
        let reader = reader(1);
        let mut share = seal_for(&reader);
        share[0] = SHARE_VERSION + 1;

        let refused = ShareError::BadVersion {
            version: SHARE_VERSION + 1,
        };
        assert_eq!(open_share(&share, &reader).err(), Some(refused));
        assert_eq!(read_token(&share), Err(refused));
    }

    // two share files for the same reader and path differ
    #[test]
    fn fresh_shares() {
        let reader = reader(1);

        assert_ne!(seal_for(&reader), seal_for(&reader));
    }

    // a fixed secret and nonce give the same share file every time
    #[test]
    fn fixed_secret() {
        let reader = reader(1);

        assert_eq!(seal_fixed(&reader), seal_fixed(&reader));
    }

    // a token or path too long for a two-byte length is refused
    #[test]
    fn too_long() {
        let reader = reader(1).pubkey();
        let long = vec![b'a'; LONGEST_FIELD + 1];
        let longest_token = &long[..LONGEST_FIELD];

        let token = seal_share(&long, &top(), PATH, &reader);
        let fits = seal_share(longest_token, &top(), PATH, &reader);
        let path = seal_share(TOKEN, &top(), &long, &reader);

        assert_eq!(token, Err(ShareError::TokenTooLong));
        assert!(fits.is_ok());
        assert_eq!(path, Err(ShareError::PathTooLong));
    }
}
