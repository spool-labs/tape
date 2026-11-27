//! Checks the crate against the fixed inputs and outputs in
//! `tests/vectors.json`
//!
//! The file and share vectors need a fixed salt and a fixed lock secret, and
//! those entry points exist only in this crate's test build.

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use tape_crypto::address::Address;
    use tape_crypto::ed25519::{Keypair, SecretKey};

    use crate::file::content_digest::hash_content;
    use crate::file::content_key::ContentKey;
    use crate::file::header::is_well_formed;
    use crate::file::metadata::Metadata;
    use crate::file::open::open;
    use crate::file::salt::Salt;
    use crate::file::seal::{seal_segments, seal_with_content_digest};
    use crate::file::types::{PlaintextLength, StoredLength};
    use crate::keys::encryption_key::EncryptionKey;
    use crate::keys::path_key::PathKey;
    use crate::names::name::{decrypt_name, encrypt_name};
    use crate::segment::opener::open_metadata;
    use crate::segment::sealer::SegmentSealer;
    use crate::segment::types::SegmentSize;
    use crate::share::lock_secret::LockSecret;
    use crate::share::share_file::{
        open_share, read_token, seal_share_with_secret,
    };

    const VECTORS: &str = include_str!("../tests/vectors.json");

    fn vectors() -> Value {
        serde_json::from_str(VECTORS).expect("vectors.json parses")
    }

    fn entries(value: &Value, field: &str) -> Vec<Value> {
        value[field].as_array().expect(field).clone()
    }

    fn text(value: &Value, field: &str) -> String {
        value[field].as_str().expect(field).to_string()
    }

    fn bytes(value: &Value, field: &str) -> Vec<u8> {
        hex::decode(text(value, field)).expect(field)
    }

    fn array<const SIZE: usize>(value: &Value, field: &str) -> [u8; SIZE] {
        bytes(value, field).try_into().expect(field)
    }

    fn top_key(vectors: &Value) -> PathKey {
        PathKey::new(array(&vectors["top_key"], "top_key"))
    }

    fn segment_size(vector: &Value) -> SegmentSize {
        let size = vector["segment_bytes"].as_u64().expect("segment_bytes");

        SegmentSize(u32::try_from(size).expect("segment_bytes"))
    }

    // the cassette seed gives the encryption key
    #[test]
    fn encryption_key() {
        let vector = &vectors()["encryption_key"];
        let seed = SecretKey::from_bytes(array(vector, "cassette_seed"));

        let key = EncryptionKey::from_cassette(&seed).expect("encryption key");

        assert_eq!(key.as_bytes()[..], bytes(vector, "encryption_key"));
    }

    // the encryption key and the tape address give the top key
    #[test]
    fn top() {
        let vector = &vectors()["top_key"];
        let key = EncryptionKey::new(array(vector, "encryption_key"));
        let tape = Address::new(array(vector, "tape"));

        let top = key.top_key(&tape).expect("top key");

        assert_eq!(top.as_bytes()[..], bytes(vector, "top_key"));
    }

    // each parent key and part give the child key
    #[test]
    fn child_keys() {
        for vector in entries(&vectors(), "child_keys") {
            let parent = PathKey::new(array(&vector, "parent"));
            let part = text(&vector, "part");

            let child = parent.child(part.as_bytes()).expect("child key");

            assert_eq!(child.as_bytes()[..], bytes(&vector, "child"), "{part}");
        }
    }

    // each name gives its path key and the three keys that come from it
    #[test]
    fn path_keys() {
        let vectors = vectors();
        let top = top_key(&vectors);

        for vector in entries(&vectors, "path_keys") {
            let name = text(&vector, "name");

            let key = top.descend(name.as_bytes()).expect("path key");
            let names = key.names_key().expect("names key");
            let content = key.content_key().expect("content key");
            let share = key.share_path_key().expect("share-path key");

            assert_eq!(key.as_bytes()[..], bytes(&vector, "path_key"));
            assert_eq!(names.as_bytes()[..], bytes(&vector, "names_key"));
            assert_eq!(content.as_bytes()[..], bytes(&vector, "content_key"));
            assert_eq!(share.as_bytes()[..], bytes(&vector, "share_path_key"));
        }
    }

    // each name encrypts to its fixed form and decrypts back
    #[test]
    fn names() {
        let vectors = vectors();
        let top = top_key(&vectors);

        for vector in entries(&vectors, "names") {
            let name = text(&vector, "name");
            let encrypted = text(&vector, "encrypted");

            let sealed = encrypt_name(&top, name.as_bytes());
            let opened = decrypt_name(&top, encrypted.as_bytes());

            assert_eq!(sealed, Ok(encrypted), "{name}");
            assert_eq!(opened, Ok(name.into_bytes()));
        }
    }

    // each file seals to its fixed bytes under its fixed salt
    #[test]
    fn sealed_files() {
        for vector in entries(&vectors(), "files") {
            let key = ContentKey::new(array(&vector, "content_key"));
            let metadata = Metadata(array(&vector, "metadata"));
            let plaintext = bytes(&vector, "plaintext");
            let expected = bytes(&vector, "sealed");
            let sealer = SegmentSealer::try_with_salt(
                &key,
                &metadata,
                segment_size(&vector),
                PlaintextLength(plaintext.len() as u64),
                Salt(array(&vector, "salt")),
            )
            .expect("sealer");

            let mut sealed = Vec::new();
            let stored =
                seal_segments(sealer, plaintext.as_slice(), &mut sealed);

            assert_eq!(sealed, expected);
            assert_eq!(stored, Ok(StoredLength(expected.len() as u64)));
        }
    }

    // each content file's salt and sealed bytes follow from its inputs
    #[test]
    fn content_files() {
        for vector in entries(&vectors(), "content_files") {
            let key = ContentKey::new(array(&vector, "content_key"));
            let metadata = Metadata(array(&vector, "metadata"));
            let segment_bytes = segment_size(&vector);
            let plaintext = bytes(&vector, "plaintext");
            let plaintext_length = PlaintextLength(plaintext.len() as u64);
            let content_hash = array(&vector, "content_hash");
            let expected = bytes(&vector, "sealed");

            let digest = hash_content(
                plaintext.as_slice(),
                segment_bytes,
                plaintext_length,
            )
            .expect("digest");
            let is_hashed = digest.is_content_hash(&content_hash.into());
            let salt = digest.derive_salt(&key, &metadata);
            let mut sealed = Vec::new();
            let stored = seal_with_content_digest(
                &key,
                &metadata,
                plaintext.as_slice(),
                digest,
                &mut sealed,
            );

            assert!(is_hashed);
            assert_eq!(salt, Ok(Salt(array(&vector, "salt"))));
            assert_eq!(sealed, expected);
            assert_eq!(stored, Ok(StoredLength(expected.len() as u64)));
        }
    }

    // each fixed file opens to its plaintext and its metadata
    #[test]
    fn opened_files() {
        let vectors = vectors();
        let mut files = entries(&vectors, "files");
        files.extend(entries(&vectors, "content_files"));

        for vector in files {
            let key = ContentKey::new(array(&vector, "content_key"));
            let metadata = Metadata(array(&vector, "metadata"));
            let sealed = bytes(&vector, "sealed");
            let stored_length = StoredLength(sealed.len() as u64);

            let mut opened = Vec::new();
            let whole =
                open(&key, sealed.as_slice(), stored_length, &mut opened);

            assert_eq!(opened, bytes(&vector, "plaintext"));
            assert_eq!(whole, Ok(metadata));
            assert_eq!(open_metadata(&key, &sealed), Ok(metadata));
            assert!(is_well_formed(&sealed, stored_length));
        }
    }

    // the share file seals to its fixed bytes from the top key and the path
    #[test]
    fn sealed_share() {
        let vectors = vectors();
        let vector = &vectors["share"];
        let secret = SecretKey::from_bytes(array(vector, "reader_seed"));
        let reader = Keypair::from_secret(secret);
        let pubkey = reader.pubkey();
        let path = text(vector, "path");
        let lock_secret = LockSecret::from_fixed(
            array(vector, "ephemeral_secret"),
            array(vector, "nonce"),
        );

        let sealed = seal_share_with_secret(
            &bytes(vector, "token"),
            &top_key(&vectors),
            path.as_bytes(),
            &pubkey,
            lock_secret,
        );

        assert_eq!(pubkey.to_bytes()[..], bytes(vector, "reader_public"));
        assert_eq!(sealed, Ok(bytes(vector, "share_file")));
    }

    // the fixed share file opens to its token, both paths and the path's key
    #[test]
    fn opened_share() {
        let vectors = vectors();
        let vector = &vectors["share"];
        let secret = SecretKey::from_bytes(array(vector, "reader_seed"));
        let reader = Keypair::from_secret(secret);
        let share = bytes(vector, "share_file");
        let token = bytes(vector, "token");

        let opened = open_share(&share, &reader).expect("open");

        assert_eq!(read_token(&share), Ok(token.clone()));
        assert_eq!(opened.token, token);
        assert_eq!(opened.path, text(vector, "path").as_bytes());
        assert_eq!(
            opened.encrypted_path,
            text(vector, "encrypted_path").as_bytes()
        );
        assert_eq!(opened.key.as_bytes()[..], bytes(vector, "path_key"));
    }
}
