//! The lock that encrypts a path key to a reader's Ed25519 public key

use aes_gcm::aead::AeadInPlace;
use aes_gcm::{Aes256Gcm, KeyInit, Nonce, Tag};
use curve25519_dalek::edwards::CompressedEdwardsY;
use hkdf::Hkdf;
use sha2::{Digest, Sha256, Sha512};
use x25519_dalek::{PublicKey, SharedSecret, StaticSecret};
use zeroize::{Zeroize, Zeroizing};

use tape_crypto::ed25519::{Keypair, Pubkey};
use tape_crypto::hash::hashv;

use crate::keys::errors::KeyError;
use crate::keys::path_key::{PathKey, PATH_KEY_BYTES};
use crate::share::errors::ShareError;
use crate::share::lock_secret::LockSecret;

/// HKDF info for the key that encrypts a lock
pub const LOCK_LABEL: &[u8] = b"tapedrive/privacy/v1/lock";

/// An X25519 public key or secret is this many bytes
pub const X25519_KEY_BYTES: usize = 32;

/// A lock carries an AES-GCM nonce of this many bytes
pub const LOCK_NONCE_BYTES: usize = 12;

/// A lock ends with an AES-GCM tag of this many bytes
pub const LOCK_TAG_BYTES: usize = 16;

/// A lock is this many bytes: public key, nonce, encrypted path key and tag
pub const LOCK_BYTES: usize = TAG_AT + LOCK_TAG_BYTES;

const NONCE_AT: usize = X25519_KEY_BYTES;
const KEY_AT: usize = NONCE_AT + LOCK_NONCE_BYTES;
const TAG_AT: usize = KEY_AT + PATH_KEY_BYTES;

/// Encrypt a path key to a reader's public key, with no help from the reader
///
/// The secret is used up, so each lock has its own.
pub fn encrypt_key(
    key: &PathKey,
    reader: &Pubkey,
    associated_data: &[u8],
    secret: LockSecret,
) -> Result<[u8; LOCK_BYTES], ShareError> {
    let reader = convert_public(reader)?;
    let ephemeral = PublicKey::from(secret.ephemeral());
    let shared = secret.ephemeral().diffie_hellman(&reader);
    if !shared.was_contributory() {
        return Err(ShareError::LowOrder);
    }
    let cipher = derive_cipher(&shared, &ephemeral, &reader)?;

    let mut encrypted_key = Zeroizing::new(*key.as_bytes());
    let tag = cipher
        .encrypt_in_place_detached(
            Nonce::from_slice(secret.nonce()),
            associated_data,
            encrypted_key.as_mut(),
        )
        .or(Err(ShareError::Encryption))?;

    let mut lock = [0u8; LOCK_BYTES];
    lock[..NONCE_AT].copy_from_slice(ephemeral.as_bytes());
    lock[NONCE_AT..KEY_AT].copy_from_slice(secret.nonce());
    lock[KEY_AT..TAG_AT].copy_from_slice(encrypted_key.as_ref());
    lock[TAG_AT..].copy_from_slice(&tag);

    Ok(lock)
}

/// Decrypt a lock with the reader's keypair
pub fn decrypt_key(
    lock: &[u8; LOCK_BYTES],
    reader: &Keypair,
    associated_data: &[u8],
) -> Result<PathKey, ShareError> {
    let mut ephemeral = [0u8; X25519_KEY_BYTES];
    ephemeral.copy_from_slice(&lock[..NONCE_AT]);
    let ephemeral = PublicKey::from(ephemeral);

    let secret = convert_secret(reader);
    let shared = secret.diffie_hellman(&ephemeral);
    if !shared.was_contributory() {
        return Err(ShareError::LowOrder);
    }
    let cipher = derive_cipher(&shared, &ephemeral, &PublicKey::from(&secret))?;

    let mut key = Zeroizing::new([0u8; PATH_KEY_BYTES]);
    key.copy_from_slice(&lock[KEY_AT..TAG_AT]);
    cipher
        .decrypt_in_place_detached(
            Nonce::from_slice(&lock[NONCE_AT..KEY_AT]),
            associated_data,
            key.as_mut(),
            Tag::from_slice(&lock[TAG_AT..]),
        )
        .or(Err(ShareError::DecryptionFailed))?;

    Ok(PathKey::new(*key))
}

/// Convert an Ed25519 public key to the X25519 public key of the same point
fn convert_public(reader: &Pubkey) -> Result<PublicKey, ShareError> {
    // a `Pubkey` holds only bytes that decompress, so the error is never seen
    let point = CompressedEdwardsY(reader.to_bytes())
        .decompress()
        .ok_or(ShareError::Encryption)?;

    Ok(PublicKey::from(point.to_montgomery().to_bytes()))
}

/// Convert an Ed25519 keypair to the X25519 secret of the same point
fn convert_secret(reader: &Keypair) -> StaticSecret {
    // Ed25519 takes its scalar from the first half of the SHA-512 of the
    // seed, and X25519 clamps those bytes the same way
    let mut digest = Sha512::digest(reader.secret_key().as_bytes());
    let mut scalar = Zeroizing::new([0u8; X25519_KEY_BYTES]);
    scalar.copy_from_slice(&digest[..X25519_KEY_BYTES]);
    digest.as_mut_slice().zeroize();

    StaticSecret::from(*scalar)
}

/// Derive a lock's AES key from the shared secret and both public keys
fn derive_cipher(
    shared: &SharedSecret,
    ephemeral: &PublicKey,
    reader: &PublicKey,
) -> Result<Aes256Gcm, ShareError> {
    let failed = ShareError::Key(KeyError::Derivation);
    let salt = hashv(&[ephemeral.as_bytes(), reader.as_bytes()]);
    let hkdf = Hkdf::<Sha256>::new(Some(&salt.0), shared.as_bytes());
    let mut derived = Zeroizing::new([0u8; PATH_KEY_BYTES]);
    hkdf.expand(LOCK_LABEL, derived.as_mut()).or(Err(failed))?;

    Aes256Gcm::new_from_slice(derived.as_ref()).or(Err(failed))
}

#[cfg(test)]
mod tests {
    use super::*;

    use curve25519_dalek::constants::EIGHT_TORSION;

    use tape_crypto::ed25519::SecretKey;

    const ASSOCIATED: &[u8] = b"front of the share file";
    const EPHEMERAL: [u8; X25519_KEY_BYTES] = [0x55; X25519_KEY_BYTES];
    const NONCE: [u8; LOCK_NONCE_BYTES] = [0x66; LOCK_NONCE_BYTES];
    const RUN_BYTES: usize = 4;

    // every u-coordinate X25519 maps to zero: 0, 1, p - 1, p, p + 1 and the
    // two points of order 8
    const LOW_ORDER: [&str; 7] = [
        "0000000000000000000000000000000000000000000000000000000000000000",
        "0100000000000000000000000000000000000000000000000000000000000000",
        "ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
        "edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
        "eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
        "e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800",
        "5f9c95bca3508c24b1d0b1559c83ef5b04445cc4581c8e86d8224eddd09f1157",
    ];

    fn reader(byte: u8) -> Keypair {
        Keypair::from_secret(SecretKey::from_bytes([byte; 32]))
    }

    fn path_key() -> PathKey {
        let mut bytes = [0u8; PATH_KEY_BYTES];
        for (at, byte) in bytes.iter_mut().enumerate() {
            *byte = 0xA0 + at as u8;
        }

        PathKey::new(bytes)
    }

    fn fixed_secret() -> LockSecret {
        LockSecret::from_fixed(EPHEMERAL, NONCE)
    }

    fn encrypt_fixed(reader: &Keypair) -> [u8; LOCK_BYTES] {
        let key = path_key();
        let pubkey = reader.pubkey();

        encrypt_key(&key, &pubkey, ASSOCIATED, fixed_secret()).expect("encrypt")
    }

    fn encrypt_fresh(reader: &Keypair) -> [u8; LOCK_BYTES] {
        let key = path_key();
        let pubkey = reader.pubkey();
        let secret = LockSecret::try_new().expect("secret");

        encrypt_key(&key, &pubkey, ASSOCIATED, secret).expect("encrypt")
    }

    // a lock encrypted to a public key decrypts with the matching keypair
    #[test]
    fn round_trip() {
        let reader = reader(1);
        let lock = encrypt_fresh(&reader);

        let decrypted =
            decrypt_key(&lock, &reader, ASSOCIATED).expect("decrypt");

        assert_eq!(decrypted.as_bytes(), path_key().as_bytes());
    }

    // a lock is 92 bytes and starts with the ephemeral key, then the nonce
    #[test]
    fn layout() {
        let lock = encrypt_fixed(&reader(1));
        let ephemeral = PublicKey::from(&StaticSecret::from(EPHEMERAL));

        assert_eq!(LOCK_BYTES, 92);
        assert_eq!(lock[..NONCE_AT], ephemeral.as_bytes()[..]);
        assert_eq!(lock[NONCE_AT..KEY_AT], NONCE);
    }

    // the X25519 public key of a keypair matches its converted public key
    #[test]
    fn conversion() {
        let reader = reader(1);

        let from_secret = PublicKey::from(&convert_secret(&reader));
        let from_public = convert_public(&reader.pubkey()).expect("public");

        assert_eq!(from_secret.as_bytes(), from_public.as_bytes());
    }

    // another reader's keypair does not decrypt the lock
    #[test]
    fn wrong_reader() {
        let lock = encrypt_fixed(&reader(1));

        let decrypted = decrypt_key(&lock, &reader(2), ASSOCIATED);

        assert_eq!(decrypted.err(), Some(ShareError::DecryptionFailed));
    }

    // other associated data does not decrypt the lock
    #[test]
    fn wrong_associated() {
        let reader = reader(1);
        let lock = encrypt_fixed(&reader);

        let decrypted = decrypt_key(&lock, &reader, b"another front");

        assert_eq!(decrypted.err(), Some(ShareError::DecryptionFailed));
    }

    // any changed bit of the lock fails to decrypt, the unused top bit included
    #[test]
    fn altered() {
        let reader = reader(1);
        let lock = encrypt_fixed(&reader);

        for at in 0..LOCK_BYTES {
            for bit in [0x01u8, 0x80] {
                let mut altered = lock;
                altered[at] ^= bit;

                let decrypted = decrypt_key(&altered, &reader, ASSOCIATED);

                assert!(decrypted.is_err(), "byte {at} bit {bit}");
            }
        }
    }

    // two locks for one key and reader differ in every part
    #[test]
    fn fresh_locks() {
        let reader = reader(1);

        let first = encrypt_fresh(&reader);
        let second = encrypt_fresh(&reader);

        assert_ne!(first[..NONCE_AT], second[..NONCE_AT]);
        assert_ne!(first[NONCE_AT..KEY_AT], second[NONCE_AT..KEY_AT]);
        assert_ne!(first[KEY_AT..TAG_AT], second[KEY_AT..TAG_AT]);
        assert_ne!(first[TAG_AT..], second[TAG_AT..]);
    }

    // a fixed secret and nonce give the same lock every time
    #[test]
    fn fixed_lock() {
        let reader = reader(1);

        assert_eq!(encrypt_fixed(&reader), encrypt_fixed(&reader));
    }

    // no run of four path key bytes shows anywhere in the lock
    #[test]
    fn encrypted_bytes() {
        let lock = encrypt_fixed(&reader(1));
        let key = path_key();

        for run in key.as_bytes().windows(RUN_BYTES) {
            for window in lock.windows(RUN_BYTES) {
                assert_ne!(window, run);
            }
        }
    }

    // a lock to any of the eight low-order Ed25519 points is refused
    #[test]
    fn low_order_reader() {
        for point in EIGHT_TORSION {
            let bytes = point.compress().to_bytes();
            let pubkey = Pubkey::from_bytes(bytes).expect("curve point");
            let key = path_key();

            let lock = encrypt_key(&key, &pubkey, ASSOCIATED, fixed_secret());

            assert_eq!(lock.err(), Some(ShareError::LowOrder), "{bytes:?}");
        }
    }

    // a lock with a low-order ephemeral key is refused before decryption
    #[test]
    fn low_order_ephemeral() {
        let reader = reader(1);

        for point in LOW_ORDER {
            let mut lock = encrypt_fixed(&reader);
            hex::decode_to_slice(point, &mut lock[..NONCE_AT]).expect("hex");

            let decrypted = decrypt_key(&lock, &reader, ASSOCIATED);

            assert_eq!(decrypted.err(), Some(ShareError::LowOrder), "{point}");
        }
    }
}
