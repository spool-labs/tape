//! The share file: a token, a path and one path key encrypted to a reader

use core::fmt;
use core::mem::size_of;

use aes_siv::siv::Aes256Siv;
use aes_siv::KeyInit;

use tape_core::share::ShareToken;
use tape_crypto::ed25519::{Keypair, Pubkey};

use crate::errors::PrivacyError;
use crate::keys::path_key::PathKey;
use crate::keys::read_key::ReadKey;
use crate::names::name::encrypt_name;
use crate::share::errors::ShareError;
use crate::share::lock::{decrypt_key, encrypt_key, LOCK_BYTES};
use crate::share::lock_secret::LockSecret;

/// This crate writes and reads one share file layout
pub const SHARE_VERSION: u8 = 1;

const LENGTH_BYTES: usize = size_of::<u16>();

// the share-path key belongs to one path, so its SIV needs nothing else
const NO_ASSOCIATED_DATA: [&[u8]; 0] = [];

/// The contents of a share file after its reader decrypts it
pub struct ShareFile {
    /// The share token in its packed bytes, which `decrypt_share` never parses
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

/// A share file gives its reader this token and this read key
#[derive(Debug)]
pub struct DecryptedShare {
    /// The share token the reader presents to nodes and gateways
    pub token: ShareToken,
    /// The read key of the shared path, on the token's tape
    pub read_key: ReadKey,
}

/// Write a share file that one reader's keypair decrypts
///
/// `start` is the path key the owner starts from, the top path key for a
/// whole tape. The shared key and the encrypted path both come from `start`
/// and `path` here, so they always belong together.
pub fn encrypt_share(
    token: &[u8],
    start: &PathKey,
    path: &[u8],
    reader: &Pubkey,
) -> Result<Vec<u8>, ShareError> {
    let secret = LockSecret::try_new()?;

    encrypt_share_with_secret(token, start, path, reader, secret)
}

/// Write a share file under a lock secret from the caller
pub fn encrypt_share_with_secret(
    token: &[u8],
    start: &PathKey,
    path: &[u8],
    reader: &Pubkey,
    secret: LockSecret,
) -> Result<Vec<u8>, ShareError> {
    let key = start.descend(path)?;
    let encrypted_path = encrypt_name(start, path)?;
    let path_ciphertext = encrypt_plain_path(&key, path)?;

    let mut share = vec![SHARE_VERSION];
    push_field(&mut share, token, ShareError::TokenTooLong)?;
    push_field(&mut share, encrypted_path.as_bytes(), ShareError::PathTooLong)?;
    let lock = encrypt_key(&key, reader, &share, secret)?;
    share.extend_from_slice(&lock);
    push_field(&mut share, &path_ciphertext, ShareError::PathTooLong)?;

    Ok(share)
}

/// Decrypt a share file with the reader's keypair
pub fn decrypt_share(
    bytes: &[u8],
    reader: &Keypair,
) -> Result<ShareFile, ShareError> {
    let (token, rest) = split_front(bytes)?;
    let (encrypted_path, rest) = split_field(rest)?;
    let front = &bytes[..bytes.len() - rest.len()];
    let (lock, rest) = rest
        .split_first_chunk::<LOCK_BYTES>()
        .ok_or(ShareError::Truncated)?;
    let (path_ciphertext, rest) = split_field(rest)?;
    if !rest.is_empty() {
        return Err(ShareError::TrailingBytes);
    }

    let key = decrypt_key(lock, reader, front)?;
    let path = decrypt_plain_path(&key, path_ciphertext)?;

    Ok(ShareFile {
        token: token.to_vec(),
        path,
        encrypted_path: encrypted_path.to_vec(),
        key,
    })
}

/// Open a share file with the reader's keypair
///
/// Returns the share token and the read key of the shared path. A share
/// file locked to another reader, or changed since it was made, fails with
/// `PrivacyError::Share`. One whose token is malformed fails with
/// `PrivacyError::BadToken`.
pub fn open_share_file(
    bytes: &[u8],
    reader: &Keypair,
) -> Result<DecryptedShare, PrivacyError> {
    let share = decrypt_share(bytes, reader)?;
    let token =
        ShareToken::unpack(&share.token).or(Err(PrivacyError::BadToken))?;
    let read_key = ReadKey::from_share(token.tape, share)?;

    Ok(DecryptedShare { token, read_key })
}

/// Read the token off a share file without the reader's key
///
/// Nothing checks the token here. `decrypt_share` fails on a share file
/// whose token was changed.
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

fn encrypt_plain_path(
    key: &PathKey,
    path: &[u8],
) -> Result<Vec<u8>, ShareError> {
    let share_path_key = key.share_path_key()?;
    let mut cipher = Aes256Siv::new_from_slice(share_path_key.as_bytes())
        .or(Err(ShareError::Encryption))?;

    cipher
        .encrypt(NO_ASSOCIATED_DATA, path)
        .or(Err(ShareError::Encryption))
}

fn decrypt_plain_path(
    key: &PathKey,
    ciphertext: &[u8],
) -> Result<Vec<u8>, ShareError> {
    let share_path_key = key.share_path_key()?;
    let mut cipher = Aes256Siv::new_from_slice(share_path_key.as_bytes())
        .or(Err(ShareError::PathDecryptionFailed))?;

    cipher
        .decrypt(NO_ASSOCIATED_DATA, ciphertext)
        .or(Err(ShareError::PathDecryptionFailed))
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_core::share::ALL_TRACKS;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_crypto::address::Address;
    use tape_crypto::ed25519::SecretKey;
    use tape_crypto::hash::{hash, Hash};

    use crate::keys::encryption_key::{EncryptionKey, ENCRYPTION_KEY_BYTES};
    use crate::keys::path_key::PATH_KEY_BYTES;
    use crate::share::lock::{LOCK_NONCE_BYTES, X25519_KEY_BYTES};

    const TOKEN: &[u8] = b"an opaque share token";
    const PATH: &[u8] = b"photos/2024";
    const FILE: &[u8] = b"photos/2024/a.jpg";
    const OUTSIDE: &[u8] = b"photos/2025/b.jpg";
    const EXPIRY: i64 = 1_900_000_000;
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

    fn encrypt_for(reader: &Keypair) -> Vec<u8> {
        encrypt_share(TOKEN, &top(), PATH, &reader.pubkey()).expect("encrypt")
    }

    fn encrypt_fixed(reader: &Keypair) -> Vec<u8> {
        let secret = LockSecret::from_fixed(EPHEMERAL, NONCE);
        let pubkey = reader.pubkey();

        encrypt_share_with_secret(TOKEN, &top(), PATH, &pubkey, secret)
            .expect("encrypt")
    }

    fn lock_start() -> usize {
        TOKEN_AT + TOKEN.len() + LENGTH_BYTES + encrypted_path().len()
    }

    // the read key an owner holds for a whole tape
    fn owner_key(tape: Address) -> ReadKey {
        let key = EncryptionKey::new([0x42; ENCRYPTION_KEY_BYTES]);

        ReadKey::from_encryption_key(&key, tape).expect("tape read key")
    }

    // sign a token for one reader on a tape
    fn issue_token(
        tape: Address,
        track_key: Hash,
        reader: &Keypair,
    ) -> ShareToken {
        let signer = Keypair::from_secret(SecretKey::from_bytes([9; 32]));
        let reader = NetworkTlsPubkey::new(reader.pubkey().to_bytes());

        ShareToken::issue(
            &signer,
            tape,
            track_key,
            reader,
            Hash::default(),
            EXPIRY,
        )
    }

    // write the share file of a path around these token bytes
    fn share_path(
        tape: Address,
        token: &[u8],
        path: &[u8],
        reader: &Keypair,
    ) -> Vec<u8> {
        owner_key(tape)
            .encrypt_share(token, path, &reader.pubkey())
            .expect("encrypt the share file")
    }

    // write the share file of the folder, with a token for that folder
    fn share_folder(tape: Address, reader: &Keypair) -> (ShareToken, Vec<u8>) {
        let token = issue_token(tape, hash(b"the stored folder"), reader);
        let share = share_path(tape, &token.pack(), PATH, reader);

        (token, share)
    }

    // a share file gives its reader the token, both paths and the path's key
    #[test]
    fn round_trip() {
        let reader = reader(1);
        let share = encrypt_for(&reader);
        let key = top().descend(PATH).expect("path key");

        let decrypted = decrypt_share(&share, &reader).expect("decrypt");

        assert_eq!(decrypted.token, TOKEN);
        assert_eq!(decrypted.path, PATH);
        assert_eq!(decrypted.encrypted_path, encrypted_path().as_bytes());
        assert_eq!(decrypted.key.as_bytes(), key.as_bytes());
    }

    // a share of the empty path hands over the starting key itself
    #[test]
    fn whole_tape() {
        let reader = reader(1);
        let share = encrypt_share(TOKEN, &top(), b"", &reader.pubkey())
            .expect("encrypt");

        let decrypted = decrypt_share(&share, &reader).expect("decrypt");

        assert!(decrypted.path.is_empty());
        assert!(decrypted.encrypted_path.is_empty());
        assert_eq!(decrypted.key.as_bytes(), top().as_bytes());
    }

    // the bytes sit in the documented order with the documented lengths
    #[test]
    fn layout() {
        let share = encrypt_fixed(&reader(1));
        let encrypted = encrypted_path();
        let token_end = TOKEN_AT + TOKEN.len();
        let lock_start = lock_start();
        let lock_end = lock_start + LOCK_BYTES;
        let ciphertext_bytes = PATH.len() + SIV_BYTES;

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
        assert_eq!(path_length, (ciphertext_bytes as u16).to_le_bytes());
        assert_eq!(share.len(), lock_end + LENGTH_BYTES + ciphertext_bytes);
    }

    // the debug form shows no token, path or key byte
    #[test]
    fn redacted_debug() {
        let reader = reader(1);
        let decrypted = decrypt_share(&encrypt_for(&reader), &reader)
            .expect("decrypt");

        assert_eq!(format!("{decrypted:?}"), "ShareFile(redacted)");
    }

    // the token reads without the reader's key
    #[test]
    fn token_alone() {
        let share = encrypt_for(&reader(1));

        assert_eq!(read_token(&share), Ok(TOKEN.to_vec()));
    }

    // another reader's keypair does not decrypt the share file
    #[test]
    fn wrong_reader() {
        let share = encrypt_for(&reader(1));

        let decrypted = decrypt_share(&share, &reader(2));

        assert_eq!(decrypted.err(), Some(ShareError::DecryptionFailed));
    }

    // a changed token fails the lock
    #[test]
    fn altered_token() {
        let reader = reader(1);
        let mut share = encrypt_for(&reader);
        share[TOKEN_AT] ^= 0x01;

        let decrypted = decrypt_share(&share, &reader);

        assert_eq!(decrypted.err(), Some(ShareError::DecryptionFailed));
    }

    // a changed encrypted path fails the lock
    #[test]
    fn altered_encrypted() {
        let reader = reader(1);
        let mut share = encrypt_for(&reader);
        share[lock_start() - 1] ^= 0x01;

        let decrypted = decrypt_share(&share, &reader);

        assert_eq!(decrypted.err(), Some(ShareError::DecryptionFailed));
    }

    // a changed path ciphertext fails to decrypt under the shared key
    #[test]
    fn altered_path() {
        let reader = reader(1);
        let mut share = encrypt_for(&reader);
        let last = share.len() - 1;
        share[last] ^= 0x01;

        let decrypted = decrypt_share(&share, &reader);

        assert_eq!(decrypted.err(), Some(ShareError::PathDecryptionFailed));
    }

    // one flipped byte anywhere in the share file fails the decryption
    #[test]
    fn flipped_byte() {
        let reader = reader(1);
        let share = encrypt_fixed(&reader);

        for at in 0..share.len() {
            let mut altered = share.clone();
            altered[at] ^= 0x01;

            assert!(decrypt_share(&altered, &reader).is_err(), "byte {at}");
        }
    }

    // a path ciphertext from a share of another path is refused
    #[test]
    fn foreign_path() {
        let reader = reader(1);
        let mut share = encrypt_for(&reader);
        let other =
            encrypt_share(TOKEN, &top(), b"photos/2025", &reader.pubkey())
                .expect("encrypt");
        let ciphertext_at = lock_start() + LOCK_BYTES;
        share.truncate(ciphertext_at);
        share.extend_from_slice(&other[ciphertext_at..]);

        let decrypted = decrypt_share(&share, &reader);

        assert_eq!(decrypted.err(), Some(ShareError::PathDecryptionFailed));
    }

    // a share file cut anywhere is refused
    #[test]
    fn truncated() {
        let reader = reader(1);
        let share = encrypt_fixed(&reader);

        for kept in 0..share.len() {
            let decrypted = decrypt_share(&share[..kept], &reader);

            assert_eq!(decrypted.err(), Some(ShareError::Truncated), "{kept}");
        }
    }

    // bytes after the path ciphertext are refused
    #[test]
    fn trailing_bytes() {
        let reader = reader(1);
        let mut share = encrypt_for(&reader);
        share.push(0);

        let decrypted = decrypt_share(&share, &reader);

        assert_eq!(decrypted.err(), Some(ShareError::TrailingBytes));
    }

    // another version is refused, with or without the reader's key
    #[test]
    fn bad_version() {
        let reader = reader(1);
        let mut share = encrypt_for(&reader);
        share[0] = SHARE_VERSION + 1;

        let refused = ShareError::BadVersion {
            version: SHARE_VERSION + 1,
        };
        assert_eq!(decrypt_share(&share, &reader).err(), Some(refused));
        assert_eq!(read_token(&share), Err(refused));
    }

    // two share files for the same reader and path differ
    #[test]
    fn fresh_shares() {
        let reader = reader(1);

        assert_ne!(encrypt_for(&reader), encrypt_for(&reader));
    }

    // a fixed secret and nonce give the same share file every time
    #[test]
    fn fixed_secret() {
        let reader = reader(1);

        assert_eq!(encrypt_fixed(&reader), encrypt_fixed(&reader));
    }

    // a token or path too long for a two-byte length is refused
    #[test]
    fn too_long() {
        let reader = reader(1).pubkey();
        let long = vec![b'a'; LONGEST_FIELD + 1];
        let longest_token = &long[..LONGEST_FIELD];

        let token = encrypt_share(&long, &top(), PATH, &reader);
        let fits = encrypt_share(longest_token, &top(), PATH, &reader);
        let path = encrypt_share(TOKEN, &top(), &long, &reader);

        assert_eq!(token, Err(ShareError::TokenTooLong));
        assert!(fits.is_ok());
        assert_eq!(path, Err(ShareError::PathTooLong));
    }

    // an opened share file gives the token and a key that reads the shared
    // path as the owner's key does
    #[test]
    fn opened_folder() {
        let tape = Address::new_unique();
        let owner = owner_key(tape);
        let reader = reader(1);
        let (token, share) = share_folder(tape, &reader);

        let shared = open_share_file(&share, &reader).expect("open the share");

        let key = shared.read_key;
        let stored = key.encrypt_name(FILE).expect("encrypt under the folder");
        let by_owner = owner.encrypt_name(FILE).expect("encrypt as the owner");
        let plain = key.decrypt_name(stored.as_bytes()).expect("decrypt");
        let shared_content = key.content_key(FILE).expect("shared content");
        let owner_content = owner.content_key(FILE).expect("owner content");
        assert_eq!(shared.token, token);
        assert_eq!(key.tape(), tape);
        assert_eq!(key.path(), PATH);
        assert_eq!(stored, by_owner);
        assert_eq!(plain, FILE);
        assert_eq!(shared_content.key_hash(), owner_content.key_hash());
    }

    // the key of a shared folder covers no name outside it
    #[test]
    fn opened_outside() {
        let tape = Address::new_unique();
        let reader = reader(1);
        let (_, share) = share_folder(tape, &reader);
        let stored_outside =
            owner_key(tape).encrypt_name(OUTSIDE).expect("encrypt outside");

        let shared = open_share_file(&share, &reader).expect("open the share");

        let encrypted = shared.read_key.encrypt_name(OUTSIDE);
        let decrypted = shared.read_key.decrypt_name(stored_outside.as_bytes());
        assert!(matches!(encrypted, Err(PrivacyError::OutsidePath)));
        assert!(matches!(decrypted, Err(PrivacyError::OutsidePath)));
    }

    // a share of the whole tape gives the read key the owner holds
    #[test]
    fn opened_tape() {
        let tape = Address::new_unique();
        let reader = reader(1);
        let token = issue_token(tape, ALL_TRACKS, &reader);
        let share = share_path(tape, &token.pack(), b"", &reader);

        let shared = open_share_file(&share, &reader).expect("open the share");

        let stored = shared.read_key.encrypt_name(FILE).expect("encrypt");
        let by_owner = owner_key(tape).encrypt_name(FILE).expect("as owner");
        assert!(shared.read_key.path().is_empty());
        assert_eq!(stored, by_owner);
    }

    // another reader's keypair does not open the share file
    #[test]
    fn opened_wrong_reader() {
        let (_, share) = share_folder(Address::new_unique(), &reader(1));

        let refused = open_share_file(&share, &reader(2));

        assert!(matches!(
            refused,
            Err(PrivacyError::Share(ShareError::DecryptionFailed))
        ));
    }

    // a share file with one byte changed anywhere does not open
    #[test]
    fn opened_altered() {
        let reader = reader(1);
        let (_, share) = share_folder(Address::new_unique(), &reader);

        for at in 0..share.len() {
            let mut altered = share.clone();
            altered[at] ^= 0x01;

            assert!(open_share_file(&altered, &reader).is_err(), "byte {at}");
        }
    }

    // a share file whose token is no share token is refused
    #[test]
    fn bad_token() {
        let reader = reader(1);
        let share = share_path(Address::new_unique(), TOKEN, PATH, &reader);

        let refused = open_share_file(&share, &reader);

        assert!(matches!(refused, Err(PrivacyError::BadToken)));
    }

    // the key a share file gives covers only its path, so it writes no share
    // file of its own
    #[test]
    fn share_refused() {
        let reader = reader(1);
        let (token, share) = share_folder(Address::new_unique(), &reader);
        let key = open_share_file(&share, &reader)
            .expect("open the share")
            .read_key;

        let refused = key.encrypt_share(&token.pack(), FILE, &reader.pubkey());

        assert!(matches!(refused, Err(PrivacyError::MissingKey)));
    }
}
