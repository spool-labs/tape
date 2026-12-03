//! A client that encrypts for itself, for uploads through a gateway that holds no encryption key

// Only some of the tests that share this module encrypt anything.
#![allow(dead_code)]

use tape_api::state::Tape;
use tape_digest::content_digest::hash_content;
use tape_digest::types::{PayloadLength, DEFAULT_BLOCK_BYTES};
use tape_privacy::decrypt::payload::decrypt_payload;
use tape_privacy::encrypt::payload::encrypt_payload_with_digest;
use tape_privacy::keys::encryption_key::EncryptionKey;
use tape_privacy::object::content_key::ContentKey;
use tape_privacy::object::header::is_well_formed;
use tape_privacy::object::metadata::Metadata;
use tape_privacy::object::types::EncryptedLength;
use tape_sdk::keys::tape_key::TapeKey;

/// The content key a cassette gives the object with this plain name at the tape's current key version
pub fn content_key(cassette: &TapeKey, tape: &Tape, name: &[u8]) -> ContentKey {
    let encryption_key =
        EncryptionKey::from_cassette(cassette.keypair().secret_key()).expect("encryption key");
    let encryption_index =
        u16::try_from(tape.encryption_index).expect("encryption index fits u16");
    let top = encryption_key
        .content_top_key(
            &cassette.address(),
            tape.id.as_u64(),
            tape.rewind_count,
            encryption_index,
        )
        .expect("content top key");
    let path = top.descend(name).expect("content path key");

    path.content_key().expect("content key")
}

/// Encrypt a payload under its name's content key, with no content type
///
/// The salt comes from the content, as it does when the SDK encrypts bytes it holds whole.
pub fn encrypt_object(cassette: &TapeKey, tape: &Tape, name: &[u8], plain: &[u8]) -> Vec<u8> {
    let key = content_key(cassette, tape, name);
    let encryption_index =
        u16::try_from(tape.encryption_index).expect("encryption index fits u16");
    let length = PayloadLength(plain.len() as u64);
    let digest = hash_content(plain, DEFAULT_BLOCK_BYTES, length).expect("hash pass");
    let mut stored = Vec::new();
    encrypt_payload_with_digest(
        &key,
        encryption_index,
        &Metadata::default(),
        plain,
        digest,
        &mut stored,
    )
    .expect("encrypt");

    stored
}

/// Decrypt stored bytes with their name's content key
pub fn decrypt_object(cassette: &TapeKey, tape: &Tape, name: &[u8], stored: &[u8]) -> Vec<u8> {
    let key = content_key(cassette, tape, name);
    let mut plain = Vec::new();
    decrypt_payload(&key, stored, EncryptedLength(stored.len() as u64), &mut plain)
        .expect("decrypt");

    plain
}

/// Whether stored bytes are laid out as an encrypted object
pub fn is_encrypted_object(stored: &[u8]) -> bool {
    is_well_formed(stored, EncryptedLength(stored.len() as u64))
}
