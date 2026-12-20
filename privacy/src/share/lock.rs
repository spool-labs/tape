//! Hybrid ML-KEM-768 and X25519 lock that encrypts a key to a reader

use aes_gcm::aead::AeadInPlace;
use aes_gcm::{Aes256Gcm, KeyInit, Nonce, Tag};
#[cfg(test)]
use curve25519_dalek::edwards::CompressedEdwardsY;
use hkdf::Hkdf;
use ml_kem::kem::{Decapsulate, EncapsulationKey};
use ml_kem::{
    Ciphertext, EncapsulateDeterministic, Encoded, EncodedSizeUser, KemCore, MlKem768,
    MlKem768Params, B32,
};
use sha2::{Digest, Sha256, Sha512};
use x25519_dalek::{PublicKey, SharedSecret, StaticSecret};
use zeroize::{Zeroize, Zeroizing};

use tape_crypto::ed25519::Keypair;
#[cfg(test)]
use tape_crypto::ed25519::Pubkey;
use tape_crypto::hash::hashv;
use tape_crypto::SigningKey;

use crate::keys::errors::KeyError;
use crate::share::errors::ShareError;
use crate::share::lock_secret::LockSecret;

/// HKDF info for deterministic ML-KEM-768 keypair derivation from a reader seed
pub const READER_MLKEM_LABEL: &[u8] = b"tapedrive/privacy/v1/reader-mlkem768";

/// HKDF info for deterministic X25519 key derivation from a reader seed
pub const READER_X25519_LABEL: &[u8] = b"tapedrive/privacy/v1/reader-x25519";

/// HKDF info for the hybrid ML-KEM-768 and X25519 lock cipher key
pub const LOCK_LABEL: &[u8] = b"tapedrive/privacy/v2/lock-mlkem768-x25519";

/// Encoded ML-KEM-768 encapsulation key length in bytes
pub const MLKEM768_EK_BYTES: usize = 1184;

/// Encoded ML-KEM-768 ciphertext length in bytes
pub const MLKEM768_CT_BYTES: usize = 1088;

/// ML-KEM-768 encapsulation seed length in bytes
pub const MLKEM768_SEED_BYTES: usize = 32;

/// ML-KEM-768 shared secret length in bytes
pub const MLKEM768_SS_BYTES: usize = 32;

/// Encoded X25519 public key or secret length in bytes
pub const X25519_KEY_BYTES: usize = 32;

/// Packed hybrid reader public key length (`mlkem_ek || x25519_pk`)
pub const MLKEM768_X25519_EK_BYTES: usize = MLKEM768_EK_BYTES + X25519_KEY_BYTES;

/// Lock AES-GCM nonce length in bytes
pub const LOCK_NONCE_BYTES: usize = 12;

/// Encrypted key length in bytes
pub const LOCK_KEY_BYTES: usize = 32;

/// Lock AES-GCM tag length in bytes
pub const LOCK_TAG_BYTES: usize = 16;

/// Packed hybrid lock length:
/// `mlkem_ct || x25519_ephemeral_pk || nonce || encrypted_key || tag`
pub const LOCK_BYTES: usize = TAG_AT + LOCK_TAG_BYTES;

const X25519_AT: usize = MLKEM768_CT_BYTES;
const NONCE_AT: usize = X25519_AT + X25519_KEY_BYTES;
const KEY_AT: usize = NONCE_AT + LOCK_NONCE_BYTES;
const TAG_AT: usize = KEY_AT + LOCK_KEY_BYTES;

const MLKEM_Q: u16 = 3329;
const MLKEM768_POLY_VEC_BYTES: usize = 3 * 384;

/// Deterministically derive a reader's ML-KEM-768 encapsulation key from their signing key seed.
pub fn reader_mlkem_encapsulation_key(reader: &SigningKey) -> [u8; MLKEM768_EK_BYTES] {
    let (_dk, ek) = derive_reader_mlkem_keypair(reader.seed_bytes())
        .expect("HKDF-SHA256 output derivation never fails");
    let encoded = ek.as_bytes();
    let mut out = [0u8; MLKEM768_EK_BYTES];
    out.copy_from_slice(encoded.as_slice());
    out
}

/// Deterministically derive a reader's X25519 public key from their signing key seed.
pub fn reader_x25519_public_key(reader: &SigningKey) -> [u8; X25519_KEY_BYTES] {
    let secret = derive_reader_x25519_secret(reader.seed_bytes())
        .expect("HKDF-SHA256 output derivation never fails");
    *PublicKey::from(&secret).as_bytes()
}

/// Deterministically derive a reader's packed hybrid public key (`mlkem_ek || x25519_pk`).
pub fn reader_hybrid_public_key(reader: &SigningKey) -> [u8; MLKEM768_X25519_EK_BYTES] {
    let mlkem_ek = reader_mlkem_encapsulation_key(reader);
    let x25519_pk = reader_x25519_public_key(reader);
    let mut out = [0u8; MLKEM768_X25519_EK_BYTES];
    out[..MLKEM768_EK_BYTES].copy_from_slice(&mlkem_ek);
    out[MLKEM768_EK_BYTES..].copy_from_slice(&x25519_pk);
    out
}

/// Validate an encoded ML-KEM-768 encapsulation key:
/// reject all-zero keys and any polynomial coefficient at or above the modulus.
pub fn validate_mlkem_encapsulation_key(
    ek_bytes: &[u8; MLKEM768_EK_BYTES],
) -> Result<(), ShareError> {
    if ek_bytes.iter().all(|&b| b == 0) {
        return Err(ShareError::InvalidReaderKey);
    }

    for chunk in ek_bytes[..MLKEM768_POLY_VEC_BYTES].as_chunks::<3>().0 {
        let c0 = u16::from(chunk[0]) | (u16::from(chunk[1] & 0x0f) << 8);
        let c1 = (u16::from(chunk[1]) >> 4) | (u16::from(chunk[2]) << 4);
        if c0 >= MLKEM_Q || c1 >= MLKEM_Q {
            return Err(ShareError::InvalidReaderKey);
        }
    }

    Ok(())
}

/// Validate an encoded X25519 public key by rejecting all-zero and low-order points.
pub fn validate_x25519_public_key(
    pk_bytes: &[u8; X25519_KEY_BYTES],
) -> Result<(), ShareError> {
    if pk_bytes.iter().all(|&b| b == 0) {
        return Err(ShareError::InvalidReaderKey);
    }

    // Clamping all-zero bytes yields a pure power-of-two scalar, which is coprime
    // to both prime subgroup orders and clears only low-order torsion points.
    let probe = StaticSecret::from([0u8; X25519_KEY_BYTES]);
    let shared = probe.diffie_hellman(&PublicKey::from(*pk_bytes));
    if !shared.was_contributory() {
        return Err(ShareError::InvalidReaderKey);
    }

    Ok(())
}

/// Validate a packed hybrid reader key (`mlkem_ek || x25519_pk`) and split its parts.
pub fn validate_hybrid_public_key(
    bytes: &[u8],
) -> Result<([u8; MLKEM768_EK_BYTES], [u8; X25519_KEY_BYTES]), ShareError> {
    if bytes.len() != MLKEM768_X25519_EK_BYTES {
        return Err(ShareError::InvalidReaderKey);
    }

    let mut mlkem_ek = [0u8; MLKEM768_EK_BYTES];
    let mut x25519_pk = [0u8; X25519_KEY_BYTES];
    mlkem_ek.copy_from_slice(&bytes[..MLKEM768_EK_BYTES]);
    x25519_pk.copy_from_slice(&bytes[MLKEM768_EK_BYTES..]);

    validate_mlkem_encapsulation_key(&mlkem_ek)?;
    validate_x25519_public_key(&x25519_pk)?;

    Ok((mlkem_ek, x25519_pk))
}

/// Encrypt a key to a reader's hybrid `(X25519, ML-KEM-768)` public keys with explicit AAD.
///
/// The secret is consumed so each lock uses fresh ephemeral randomness and nonce.
pub fn encrypt_key(
    secret_key: &[u8; LOCK_KEY_BYTES],
    reader_x25519_pk: &[u8; X25519_KEY_BYTES],
    ml_kem_ek: &[u8; MLKEM768_EK_BYTES],
    associated_data: &[u8],
    secret: LockSecret,
) -> Result<[u8; LOCK_BYTES], ShareError> {
    validate_mlkem_encapsulation_key(ml_kem_ek)?;

    let reader_x25519 = PublicKey::from(*reader_x25519_pk);
    let ephemeral = PublicKey::from(secret.ephemeral());
    let ss_cl = secret.ephemeral().diffie_hellman(&reader_x25519);
    if !ss_cl.was_contributory() {
        return Err(ShareError::LowOrder);
    }

    let encoded_ek = Encoded::<EncapsulationKey<MlKem768Params>>::try_from(ml_kem_ek.as_slice())
        .or(Err(ShareError::InvalidReaderKey))?;
    let ek = EncapsulationKey::<MlKem768Params>::from_bytes(&encoded_ek);

    let mut mlkem_seed = B32::from(*secret.mlkem_seed());
    let encaps_res = ek.encapsulate_deterministic(&mlkem_seed);
    mlkem_seed.as_mut_slice().zeroize();
    let (mlkem_ct, mut ss_pq) = encaps_res.or(Err(ShareError::Encryption))?;

    let cipher_res = derive_cipher(
        ss_pq.as_slice(),
        &ss_cl,
        mlkem_ct.as_slice(),
        ml_kem_ek.as_slice(),
        &ephemeral,
        &reader_x25519,
    );
    ss_pq.as_mut_slice().zeroize();
    let cipher = cipher_res?;

    let mut encrypted_key = Zeroizing::new(*secret_key);
    let tag = cipher
        .encrypt_in_place_detached(
            Nonce::from_slice(secret.nonce()),
            associated_data,
            encrypted_key.as_mut(),
        )
        .or(Err(ShareError::Encryption))?;

    let mut lock = [0u8; LOCK_BYTES];
    lock[..X25519_AT].copy_from_slice(mlkem_ct.as_slice());
    lock[X25519_AT..NONCE_AT].copy_from_slice(ephemeral.as_bytes());
    lock[NONCE_AT..KEY_AT].copy_from_slice(secret.nonce());
    lock[KEY_AT..TAG_AT].copy_from_slice(encrypted_key.as_ref());
    lock[TAG_AT..].copy_from_slice(&tag);

    Ok(lock)
}

/// Decrypt a hybrid lock with a reader's signing key (Ed25519 or ML-DSA-44) and explicit AAD.
pub fn decrypt_key(
    lock: &[u8; LOCK_BYTES],
    reader: &SigningKey,
    associated_data: &[u8],
) -> Result<Zeroizing<[u8; LOCK_KEY_BYTES]>, ShareError> {
    let seed = reader.seed_bytes();
    let secret = derive_reader_x25519_secret(seed)?;
    let (dk, ek) = derive_reader_mlkem_keypair(seed)?;
    decrypt_key_with_secrets(lock, &secret, &dk, &ek, associated_data)
}

/// Decrypt a legacy Ed25519-converted hybrid lock (`KEY_ALG = 2`) for backwards compatibility.
pub(crate) fn decrypt_key_legacy_ed25519(
    lock: &[u8; LOCK_BYTES],
    reader: &Keypair,
    associated_data: &[u8],
) -> Result<Zeroizing<[u8; LOCK_KEY_BYTES]>, ShareError> {
    let secret = convert_secret(reader);
    let (dk, ek) = derive_reader_mlkem_keypair(reader.secret_key().as_bytes())?;
    decrypt_key_with_secrets(lock, &secret, &dk, &ek, associated_data)
}

#[cfg(test)]
pub(crate) fn encrypt_key_legacy_ed25519(
    secret_key: &[u8; LOCK_KEY_BYTES],
    reader: &Pubkey,
    ml_kem_ek: &[u8; MLKEM768_EK_BYTES],
    associated_data: &[u8],
    secret: LockSecret,
) -> Result<[u8; LOCK_BYTES], ShareError> {
    let reader_x25519 = convert_public(reader)?;
    encrypt_key(
        secret_key,
        reader_x25519.as_bytes(),
        ml_kem_ek,
        associated_data,
        secret,
    )
}

fn decrypt_key_with_secrets(
    lock: &[u8; LOCK_BYTES],
    secret: &StaticSecret,
    dk: &<MlKem768 as KemCore>::DecapsulationKey,
    ek: &<MlKem768 as KemCore>::EncapsulationKey,
    associated_data: &[u8],
) -> Result<Zeroizing<[u8; LOCK_KEY_BYTES]>, ShareError> {
    let mlkem_ct_bytes = &lock[..X25519_AT];

    let mut ephemeral = [0u8; X25519_KEY_BYTES];
    ephemeral.copy_from_slice(&lock[X25519_AT..NONCE_AT]);
    let ephemeral = PublicKey::from(ephemeral);

    let reader_x25519 = PublicKey::from(secret);
    let ss_cl = secret.diffie_hellman(&ephemeral);
    if !ss_cl.was_contributory() {
        return Err(ShareError::LowOrder);
    }

    let ek_bytes = ek.as_bytes();
    let ct = Ciphertext::<MlKem768>::try_from(mlkem_ct_bytes)
        .or(Err(ShareError::DecryptionFailed))?;
    let mut ss_pq = dk
        .decapsulate(&ct)
        .or(Err(ShareError::DecryptionFailed))?;

    let cipher_res = derive_cipher(
        ss_pq.as_slice(),
        &ss_cl,
        mlkem_ct_bytes,
        ek_bytes.as_slice(),
        &ephemeral,
        &reader_x25519,
    );
    ss_pq.as_mut_slice().zeroize();
    let cipher = cipher_res?;

    let mut key = Zeroizing::new([0u8; LOCK_KEY_BYTES]);
    key.copy_from_slice(&lock[KEY_AT..TAG_AT]);
    cipher
        .decrypt_in_place_detached(
            Nonce::from_slice(&lock[NONCE_AT..KEY_AT]),
            associated_data,
            key.as_mut(),
            Tag::from_slice(&lock[TAG_AT..]),
        )
        .or(Err(ShareError::DecryptionFailed))?;

    Ok(key)
}

/// Deterministically derive a reader's ML-KEM-768 keypair from their secret seed.
fn derive_reader_mlkem_keypair(
    seed: &[u8; 32],
) -> Result<
    (
        <MlKem768 as KemCore>::DecapsulationKey,
        <MlKem768 as KemCore>::EncapsulationKey,
    ),
    ShareError,
> {
    let failed = ShareError::Key(KeyError::Derivation);
    let hkdf = Hkdf::<Sha256>::new(None, seed);
    let mut okm = Zeroizing::new([0u8; 64]);
    hkdf.expand(READER_MLKEM_LABEL, okm.as_mut())
        .or(Err(failed))?;

    let mut d = B32::default();
    let mut z = B32::default();
    d.as_mut_slice().copy_from_slice(&okm[..32]);
    z.as_mut_slice().copy_from_slice(&okm[32..64]);

    let keypair = MlKem768::generate_deterministic(&d, &z);
    d.as_mut_slice().zeroize();
    z.as_mut_slice().zeroize();

    Ok(keypair)
}

/// Deterministically derive a reader's X25519 static secret from their secret seed.
fn derive_reader_x25519_secret(seed: &[u8; 32]) -> Result<StaticSecret, ShareError> {
    let failed = ShareError::Key(KeyError::Derivation);
    let hkdf = Hkdf::<Sha256>::new(None, seed);
    let mut okm = Zeroizing::new([0u8; X25519_KEY_BYTES]);
    hkdf.expand(READER_X25519_LABEL, okm.as_mut())
        .or(Err(failed))?;

    Ok(StaticSecret::from(*okm))
}

/// Convert an Ed25519 public key to the X25519 public key of the same point.
#[cfg(test)]
fn convert_public(reader: &Pubkey) -> Result<PublicKey, ShareError> {
    let point = CompressedEdwardsY(reader.to_bytes())
        .decompress()
        .ok_or(ShareError::Encryption)?;

    Ok(PublicKey::from(point.to_montgomery().to_bytes()))
}

/// Convert an Ed25519 keypair to the X25519 secret of the same point for legacy locks.
fn convert_secret(reader: &Keypair) -> StaticSecret {
    let mut digest = Sha512::digest(reader.secret_key().as_bytes());
    let mut scalar = Zeroizing::new([0u8; X25519_KEY_BYTES]);
    scalar.copy_from_slice(&digest[..X25519_KEY_BYTES]);
    digest.as_mut_slice().zeroize();

    StaticSecret::from(*scalar)
}

/// Derive a hybrid lock's AES-256-GCM cipher from both shared secrets and transcripts.
fn derive_cipher(
    ss_pq: &[u8],
    ss_cl: &SharedSecret,
    mlkem_ct: &[u8],
    mlkem_ek: &[u8],
    ephemeral: &PublicKey,
    reader_x25519: &PublicKey,
) -> Result<Aes256Gcm, ShareError> {
    let failed = ShareError::Key(KeyError::Derivation);
    let salt = hashv(&[
        mlkem_ct,
        mlkem_ek,
        ephemeral.as_bytes(),
        reader_x25519.as_bytes(),
    ]);

    let mut ikm = Zeroizing::new([0u8; MLKEM768_SS_BYTES + X25519_KEY_BYTES]);
    ikm[..MLKEM768_SS_BYTES].copy_from_slice(ss_pq);
    ikm[MLKEM768_SS_BYTES..].copy_from_slice(ss_cl.as_bytes());

    let hkdf = Hkdf::<Sha256>::new(Some(&salt.0), ikm.as_ref());
    let mut derived = Zeroizing::new([0u8; LOCK_KEY_BYTES]);
    hkdf.expand(LOCK_LABEL, derived.as_mut()).or(Err(failed))?;

    Aes256Gcm::new_from_slice(derived.as_ref()).or(Err(failed))
}

#[cfg(test)]
mod tests {
    use super::*;

    use curve25519_dalek::constants::EIGHT_TORSION;

    use tape_crypto::ed25519::SecretKey;
    use tape_crypto::SignatureScheme;

    const ASSOCIATED: &[u8] = b"keyring header + reader + alg";
    const EPHEMERAL: [u8; X25519_KEY_BYTES] = [0x55; X25519_KEY_BYTES];
    const MLKEM_SEED: [u8; MLKEM768_SEED_BYTES] = [0x77; MLKEM768_SEED_BYTES];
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

    fn ed_reader(byte: u8) -> SigningKey {
        SigningKey::from_seed(SignatureScheme::Ed25519, [byte; 32]).expect("ed reader")
    }

    fn pq_reader(byte: u8) -> SigningKey {
        SigningKey::from_seed(SignatureScheme::MlDsa44, [byte; 32]).expect("pq reader")
    }

    fn sample_key() -> [u8; LOCK_KEY_BYTES] {
        let mut bytes = [0u8; LOCK_KEY_BYTES];
        for (at, byte) in bytes.iter_mut().enumerate() {
            *byte = 0xA0 + at as u8;
        }

        bytes
    }

    fn fixed_secret() -> LockSecret {
        LockSecret::from_fixed(EPHEMERAL, MLKEM_SEED, NONCE)
    }

    fn encrypt_fixed(reader: &SigningKey) -> [u8; LOCK_BYTES] {
        let key = sample_key();
        let x25519_pk = reader_x25519_public_key(reader);
        let ek = reader_mlkem_encapsulation_key(reader);

        encrypt_key(&key, &x25519_pk, &ek, ASSOCIATED, fixed_secret()).expect("encrypt")
    }

    fn encrypt_fresh(reader: &SigningKey) -> [u8; LOCK_BYTES] {
        let key = sample_key();
        let x25519_pk = reader_x25519_public_key(reader);
        let ek = reader_mlkem_encapsulation_key(reader);
        let secret = LockSecret::try_new().expect("secret");

        encrypt_key(&key, &x25519_pk, &ek, ASSOCIATED, secret).expect("encrypt")
    }

    // locks encrypted to Ed25519 and ML-DSA-44 readers decrypt with matching keys
    #[test]
    fn round_trip_both_schemes() {
        for reader in [ed_reader(1), pq_reader(1)] {
            let lock = encrypt_fresh(&reader);
            let decrypted = decrypt_key(&lock, &reader, ASSOCIATED).expect("decrypt");
            assert_eq!(*decrypted, sample_key());
        }
    }

    // legacy Ed25519-converted locks still decrypt via the legacy path
    #[test]
    fn legacy_ed25519_round_trip() {
        let kp = Keypair::from_secret(SecretKey::from_bytes([1u8; 32]));
        let sk = SigningKey::Ed25519(kp.clone());
        let ek = reader_mlkem_encapsulation_key(&sk);
        let lock = encrypt_key_legacy_ed25519(
            &sample_key(),
            &kp.pubkey(),
            &ek,
            ASSOCIATED,
            fixed_secret(),
        )
        .expect("legacy encrypt");

        let decrypted =
            decrypt_key_legacy_ed25519(&lock, &kp, ASSOCIATED).expect("legacy decrypt");
        assert_eq!(*decrypted, sample_key());

        // New unified decrypt_key uses HKDF-derived X25519 and must not match legacy locks.
        assert_eq!(
            decrypt_key(&lock, &sk, ASSOCIATED).err(),
            Some(ShareError::DecryptionFailed)
        );
    }

    // a hybrid lock packs mlkem_ct, x25519_eph_pk, nonce, ciphertext, and tag
    #[test]
    fn layout() {
        let lock = encrypt_fixed(&ed_reader(1));
        let ephemeral = PublicKey::from(&StaticSecret::from(EPHEMERAL));

        assert_eq!(LOCK_BYTES, 1180);
        assert_eq!(MLKEM768_EK_BYTES, 1184);
        assert_eq!(MLKEM768_CT_BYTES, 1088);
        assert_eq!(MLKEM768_X25519_EK_BYTES, 1216);
        assert_eq!(lock[X25519_AT..NONCE_AT], ephemeral.as_bytes()[..]);
        assert_eq!(lock[NONCE_AT..KEY_AT], NONCE);
    }

    // deterministic hybrid key derivation is stable, distinct across seeds, and validates cleanly
    #[test]
    fn deterministic_hybrid_derivation() {
        let ed1 = ed_reader(1);
        let pq1 = pq_reader(1);
        let ed2 = ed_reader(2);

        let ek1_a = reader_mlkem_encapsulation_key(&ed1);
        let ek1_b = reader_mlkem_encapsulation_key(&pq1);
        let ek2 = reader_mlkem_encapsulation_key(&ed2);

        assert_eq!(ek1_a, ek1_b);
        assert_ne!(ek1_a, ek2);
        assert!(validate_mlkem_encapsulation_key(&ek1_a).is_ok());

        let x1_a = reader_x25519_public_key(&ed1);
        let x1_b = reader_x25519_public_key(&pq1);
        let x2 = reader_x25519_public_key(&ed2);

        assert_eq!(x1_a, x1_b);
        assert_ne!(x1_a, x2);
        assert!(validate_x25519_public_key(&x1_a).is_ok());

        let packed = reader_hybrid_public_key(&pq1);
        let (split_ek, split_x) = validate_hybrid_public_key(&packed).expect("valid hybrid");
        assert_eq!(split_ek, ek1_b);
        assert_eq!(split_x, x1_b);
    }

    // invalid hybrid keys (wrong length, bad ML-KEM, zero or low-order X25519) are rejected
    #[test]
    fn rejects_invalid_hybrid_keys() {
        let r = pq_reader(1);
        let valid = reader_hybrid_public_key(&r);

        // Wrong lengths
        assert_eq!(
            validate_hybrid_public_key(&valid[..MLKEM768_EK_BYTES]).err(),
            Some(ShareError::InvalidReaderKey)
        );
        let mut too_long = valid.to_vec();
        too_long.push(0);
        assert_eq!(
            validate_hybrid_public_key(&too_long).err(),
            Some(ShareError::InvalidReaderKey)
        );

        // Zero X25519 tail
        let mut zero_x = valid;
        zero_x[MLKEM768_EK_BYTES..].fill(0);
        assert_eq!(
            validate_hybrid_public_key(&zero_x).err(),
            Some(ShareError::InvalidReaderKey)
        );

        // All low-order X25519 points rejected
        for point in LOW_ORDER {
            let mut bad = valid;
            hex::decode_to_slice(point, &mut bad[MLKEM768_EK_BYTES..]).expect("hex");
            assert_eq!(
                validate_hybrid_public_key(&bad).err(),
                Some(ShareError::InvalidReaderKey),
                "{point}"
            );
        }

        // Zero ML-KEM prefix
        let mut zero_mlkem = valid;
        zero_mlkem[..MLKEM768_EK_BYTES].fill(0);
        assert_eq!(
            validate_hybrid_public_key(&zero_mlkem).err(),
            Some(ShareError::InvalidReaderKey)
        );
    }

    // invalid ML-KEM-768 encapsulation keys are rejected
    #[test]
    fn rejects_invalid_mlkem_ek() {
        let r = ed_reader(1);
        let key = sample_key();
        let x25519_pk = reader_x25519_public_key(&r);

        // All-zero key
        let zero_ek = [0u8; MLKEM768_EK_BYTES];
        assert_eq!(
            encrypt_key(&key, &x25519_pk, &zero_ek, ASSOCIATED, fixed_secret()).err(),
            Some(ShareError::InvalidReaderKey)
        );

        // Non-canonical first coefficient at modulus
        let mut bad_c0 = reader_mlkem_encapsulation_key(&r);
        bad_c0[0] = (MLKEM_Q & 0xff) as u8;
        bad_c0[1] = (bad_c0[1] & 0xf0) | ((MLKEM_Q >> 8) as u8 & 0x0f);
        assert_eq!(
            encrypt_key(&key, &x25519_pk, &bad_c0, ASSOCIATED, fixed_secret()).err(),
            Some(ShareError::InvalidReaderKey)
        );

        // Non-canonical second coefficient in last polynomial chunk
        let mut bad_c1 = reader_mlkem_encapsulation_key(&r);
        bad_c1[MLKEM768_POLY_VEC_BYTES - 2] |= 0xf0;
        bad_c1[MLKEM768_POLY_VEC_BYTES - 1] = 0xff;
        assert_eq!(
            encrypt_key(&key, &x25519_pk, &bad_c1, ASSOCIATED, fixed_secret()).err(),
            Some(ShareError::InvalidReaderKey)
        );
    }

    // legacy Ed25519 secret and public conversions agree on the same point
    #[test]
    fn legacy_conversion() {
        let kp = Keypair::from_secret(SecretKey::from_bytes([1u8; 32]));

        let from_secret = PublicKey::from(&convert_secret(&kp));
        let from_public = convert_public(&kp.pubkey()).expect("public");

        assert_eq!(from_secret.as_bytes(), from_public.as_bytes());
    }

    // another reader's signing key does not decrypt the lock
    #[test]
    fn wrong_reader() {
        let lock = encrypt_fixed(&ed_reader(1));

        assert_eq!(
            decrypt_key(&lock, &ed_reader(2), ASSOCIATED).err(),
            Some(ShareError::DecryptionFailed)
        );
        assert_eq!(
            decrypt_key(&lock, &pq_reader(2), ASSOCIATED).err(),
            Some(ShareError::DecryptionFailed)
        );
    }

    // other associated data does not decrypt the lock
    #[test]
    fn wrong_associated() {
        let reader = pq_reader(1);
        let lock = encrypt_fixed(&reader);

        let decrypted = decrypt_key(&lock, &reader, b"another front");

        assert_eq!(decrypted.err(), Some(ShareError::DecryptionFailed));
    }

    // corrupted mlkem_ct, x25519_eph_pk, nonce, ciphertext, or tag fails decryption
    #[test]
    fn altered() {
        let reader = pq_reader(1);
        let lock = encrypt_fixed(&reader);

        let mut positions: Vec<usize> = vec![0, 1, 100, 544, MLKEM768_CT_BYTES - 1];
        positions.extend(X25519_AT..LOCK_BYTES);

        for at in positions {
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
        let reader = ed_reader(1);

        let first = encrypt_fresh(&reader);
        let second = encrypt_fresh(&reader);

        assert_ne!(first[..X25519_AT], second[..X25519_AT]);
        assert_ne!(first[X25519_AT..NONCE_AT], second[X25519_AT..NONCE_AT]);
        assert_ne!(first[NONCE_AT..KEY_AT], second[NONCE_AT..KEY_AT]);
        assert_ne!(first[KEY_AT..TAG_AT], second[KEY_AT..TAG_AT]);
        assert_ne!(first[TAG_AT..], second[TAG_AT..]);
    }

    // a fixed secret and nonce give the same lock every time
    #[test]
    fn fixed_lock() {
        let reader = pq_reader(1);

        assert_eq!(encrypt_fixed(&reader), encrypt_fixed(&reader));
    }

    // no run of secret key bytes shows anywhere in the lock
    #[test]
    fn encrypted_bytes() {
        let lock = encrypt_fixed(&ed_reader(1));
        let key = sample_key();

        for run in key.windows(RUN_BYTES) {
            for window in lock.windows(RUN_BYTES) {
                assert_ne!(window, run);
            }
        }
    }

    // a lock to any low-order X25519 or torsion point is refused
    #[test]
    fn low_order_reader() {
        let valid_ek = reader_mlkem_encapsulation_key(&ed_reader(1));
        let key = sample_key();

        for point in LOW_ORDER {
            let mut pk = [0u8; X25519_KEY_BYTES];
            hex::decode_to_slice(point, &mut pk).expect("hex");
            let lock = encrypt_key(&key, &pk, &valid_ek, ASSOCIATED, fixed_secret());
            assert_eq!(lock.err(), Some(ShareError::LowOrder), "{point}");
        }

        for point in EIGHT_TORSION {
            let mont = point.to_montgomery().to_bytes();
            let lock = encrypt_key(&key, &mont, &valid_ek, ASSOCIATED, fixed_secret());
            assert_eq!(lock.err(), Some(ShareError::LowOrder), "{mont:?}");
        }
    }

    // a lock with a low-order ephemeral key is refused before decryption
    #[test]
    fn low_order_ephemeral() {
        let reader = pq_reader(1);

        for point in LOW_ORDER {
            let mut lock = encrypt_fixed(&reader);
            hex::decode_to_slice(point, &mut lock[X25519_AT..NONCE_AT]).expect("hex");

            let decrypted = decrypt_key(&lock, &reader, ASSOCIATED);

            assert_eq!(decrypted.err(), Some(ShareError::LowOrder), "{point}");
        }
    }
}
