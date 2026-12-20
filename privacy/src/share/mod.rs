//! Signed, encrypted keyrings and per-reader hybrid ML-KEM-768 + X25519 locks

pub mod errors;
pub mod keyring;
pub mod lock;
pub mod lock_secret;

pub use keyring::{
    build_keyring, decrypt_keyring_as_owner, decrypt_keyring_as_reader, encrypt_scope,
    KeyringHeader, OwnerKeyringInfo, ReaderEncryptionKey, KEY_ALG_MLKEM768_X25519_AES256GCM,
    KEY_ALG_MLKEM768_X25519_HYBRID, SIG_ALG_ED25519, SIG_ALG_ML_DSA_44,
};
pub use lock::{
    reader_hybrid_public_key, reader_mlkem_encapsulation_key, reader_x25519_public_key,
    validate_hybrid_public_key, validate_mlkem_encapsulation_key, validate_x25519_public_key,
    LOCK_BYTES, MLKEM768_CT_BYTES, MLKEM768_EK_BYTES, MLKEM768_X25519_EK_BYTES, X25519_KEY_BYTES,
};
