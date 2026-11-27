//! A client that encrypts for itself, for uploads through a gateway that holds no encryption key

// Only some of the tests that share this module seal anything.
#![allow(dead_code)]

use tape_privacy::file::content_digest::hash_content;
use tape_privacy::file::content_key::ContentKey;
use tape_privacy::file::header::is_well_formed;
use tape_privacy::file::metadata::Metadata;
use tape_privacy::file::open::open;
use tape_privacy::file::seal::seal_with_content_digest;
use tape_privacy::file::types::{PlaintextLength, StoredLength};
use tape_privacy::keys::encryption_key::EncryptionKey;
use tape_privacy::segment::types::DEFAULT_SEGMENT_BYTES;
use tape_sdk::keys::tape_key::TapeKey;

/// The content key a cassette gives the file with this plain name
pub fn content_key(cassette: &TapeKey, name: &[u8]) -> ContentKey {
    let encryption_key =
        EncryptionKey::from_cassette(cassette.keypair().secret_key()).expect("encryption key");
    let top = encryption_key.top_key(&cassette.address()).expect("top key");
    let path = top.descend(name).expect("path key");

    path.content_key().expect("content key")
}

/// Seal a payload under its name's content key, with no content type
///
/// The salt comes from the content, as it does when the SDK seals bytes it holds whole.
pub fn seal_file(cassette: &TapeKey, name: &[u8], plain: &[u8]) -> Vec<u8> {
    let key = content_key(cassette, name);
    let length = PlaintextLength(plain.len() as u64);
    let digest = hash_content(plain, DEFAULT_SEGMENT_BYTES, length).expect("hash pass");
    let mut stored = Vec::new();
    seal_with_content_digest(&key, &Metadata::default(), plain, digest, &mut stored).expect("seal");

    stored
}

/// Open stored bytes with their name's content key
pub fn open_file(cassette: &TapeKey, name: &[u8], stored: &[u8]) -> Vec<u8> {
    let key = content_key(cassette, name);
    let mut plain = Vec::new();
    open(&key, stored, StoredLength(stored.len() as u64), &mut plain).expect("open");

    plain
}

/// Whether stored bytes are laid out as an encrypted file
pub fn is_encrypted_file(stored: &[u8]) -> bool {
    is_well_formed(stored, StoredLength(stored.len() as u64))
}
