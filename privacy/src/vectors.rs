//! Checks the crate against the fixed inputs and outputs in
//! `tests/vectors.json`
//!
//! The object and keyring vectors need fixed salts, nonces, and lock secrets,
//! and those entry points exist only in this crate's test build.

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};
    use zeroize::Zeroizing;

    use tape_crypto::address::Address;
    use tape_crypto::ed25519::SecretKey;
    use tape_crypto::hash::Hash;
    use tape_crypto::{SignatureScheme, SigningKey};
    use tape_digest::content_digest::hash_content;
    use tape_digest::types::{BlockSize, PayloadLength};

    use crate::decrypt::payload::decrypt_payload;
    use crate::decrypt::segments::decrypt_metadata;
    use crate::encrypt::payload::{
        encrypt_payload_with_digest, encrypt_segments,
    };
    use crate::encrypt::segments::SegmentEncryptor;
    use crate::keys::encryption_key::EncryptionKey;
    use crate::keys::path_key::{ContentPathKey, NamesPathKey};
    use crate::names::name::{decrypt_name, encrypt_name};
    use crate::object::content_key::ContentKey;
    use crate::object::header::{is_well_formed, ObjectHeader};
    use crate::object::metadata::Metadata;
    use crate::object::salt::{derive_salt, Salt};
    use crate::object::types::{EncryptedLength, PlaintextLength};
    use crate::segment::types::SegmentSize;
    use crate::share::keyring::{
        build_keyring_with_randomness, decrypt_keyring_as_owner,
        decrypt_keyring_as_reader, KeyringHeader, ReaderEncryptionKey,
    };
    use crate::share::lock::{reader_mlkem_encapsulation_key, reader_x25519_public_key};
    use crate::share::lock_secret::LockSecret;

    const VECTORS: &str = include_str!("../tests/vectors.json");

    // the vectors file keeps an object's encrypted bytes under this field name
    const ENCRYPTED_FIELD: &str = "sealed";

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

    fn u16_field(value: &Value, field: &str) -> u16 {
        u16::try_from(value[field].as_u64().expect(field)).expect(field)
    }

    fn u64_field(value: &Value, field: &str) -> u64 {
        value[field].as_u64().expect(field)
    }

    fn names_top_key(vectors: &Value) -> NamesPathKey {
        NamesPathKey::new(array(&vectors["names_top_key"], "names_top_key"))
    }

    fn content_top_key(vectors: &Value) -> ContentPathKey {
        ContentPathKey::new(array(
            &vectors["content_top_key"],
            "content_top_key",
        ))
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

    // the encryption key and tape address give the static names_top_key and
    // keyring_owner_key
    #[test]
    fn names_top_and_owner_key() {
        let vectors = vectors();
        let vector = &vectors["names_top_key"];
        let key = EncryptionKey::new(array(vector, "encryption_key"));
        let tape = Address::new(array(vector, "tape"));

        let names_top = key.names_top_key(&tape).expect("names top");
        let owner_key = key.keyring_owner_key(&tape).expect("owner key");

        assert_eq!(names_top.as_bytes()[..], bytes(vector, "names_top_key"));
        assert_eq!(
            owner_key.as_bytes()[..],
            bytes(&vectors["keyring_owner_key"], "keyring_owner_key")
        );
    }

    // the encryption key and (tape, tape_number, tape_rewind_count,
    // encryption_index) give the versioned content_top_key
    #[test]
    fn content_top() {
        let vector = &vectors()["content_top_key"];
        let key = EncryptionKey::new(array(vector, "encryption_key"));
        let tape = Address::new(array(vector, "tape"));
        let tape_number = u64_field(vector, "tape_number");
        let tape_rewind_count = u64_field(vector, "tape_generation");
        let encryption_index = u16_field(vector, "key_version");

        let top = key
            .content_top_key(&tape, tape_number, tape_rewind_count, encryption_index)
            .expect("content top");

        assert_eq!(top.as_bytes()[..], bytes(vector, "content_top_key"));
    }

    // each parent key and part give the child key in both trees
    #[test]
    fn child_keys() {
        let vectors = vectors();

        for vector in entries(&vectors, "names_child_keys") {
            let parent = NamesPathKey::new(array(&vector, "parent"));
            let part = text(&vector, "part");

            let child = parent.child(part.as_bytes()).expect("names child");

            assert_eq!(child.as_bytes()[..], bytes(&vector, "child"), "{part}");
        }

        for vector in entries(&vectors, "content_child_keys") {
            let parent = ContentPathKey::new(array(&vector, "parent"));
            let part = text(&vector, "part");

            let child = parent.child(part.as_bytes()).expect("content child");

            assert_eq!(child.as_bytes()[..], bytes(&vector, "child"), "{part}");
        }
    }

    // each name gives its names_path_key, names_key, content_path_key, and
    // content_key
    #[test]
    fn path_keys() {
        let vectors = vectors();
        let names_top = names_top_key(&vectors);
        let content_top = content_top_key(&vectors);

        for vector in entries(&vectors, "path_keys") {
            let name = text(&vector, "name");

            let n_key = names_top.descend(name.as_bytes()).expect("names path");
            let names = n_key.names_key().expect("names key");
            let c_key =
                content_top.descend(name.as_bytes()).expect("content path");
            let content = content_top.file_key(name.as_bytes()).expect("content key");

            assert_eq!(
                n_key.as_bytes()[..],
                bytes(&vector, "names_path_key"),
                "{name}"
            );
            assert_eq!(
                names.as_bytes()[..],
                bytes(&vector, "names_key"),
                "{name}"
            );
            assert_eq!(
                c_key.as_bytes()[..],
                bytes(&vector, "content_path_key"),
                "{name}"
            );
            assert_eq!(
                content.as_bytes()[..],
                bytes(&vector, "content_key"),
                "{name}"
            );
        }
    }

    // each name encrypts to its fixed form and decrypts back
    #[test]
    fn names() {
        let vectors = vectors();
        let top = names_top_key(&vectors);

        for vector in entries(&vectors, "names") {
            let name = text(&vector, "name");
            let expected = text(&vector, "encrypted");

            let encrypted = encrypt_name(&top, name.as_bytes());
            let decrypted = decrypt_name(&top, expected.as_bytes());

            assert_eq!(encrypted, Ok(expected), "{name}");
            assert_eq!(decrypted, Ok(name.into_bytes()));
        }
    }

    // each object encrypts to its fixed bytes under its fixed salt and
    // encryption_index
    #[test]
    fn encrypted_objects() {
        for vector in entries(&vectors(), "files") {
            let key = ContentKey::new(array(&vector, "content_key"));
            let encryption_index = u16_field(&vector, "key_version");
            let metadata = Metadata(array(&vector, "metadata"));
            let plaintext = bytes(&vector, "plaintext");
            let expected = bytes(&vector, ENCRYPTED_FIELD);
            let encryptor = SegmentEncryptor::try_with_salt(
                &key,
                encryption_index,
                &metadata,
                segment_size(&vector),
                PlaintextLength(plaintext.len() as u64),
                Salt(array(&vector, "salt")),
            )
            .expect("encryptor");

            let mut encrypted = Vec::new();
            let length = encrypt_segments(
                encryptor,
                plaintext.as_slice(),
                &mut encrypted,
            );

            assert_eq!(encrypted, expected);
            assert_eq!(length, Ok(EncryptedLength(expected.len() as u64)));
        }
    }

    // each content object's salt and encrypted bytes follow from its inputs
    #[test]
    fn content_objects() {
        for vector in entries(&vectors(), "content_files") {
            let key = ContentKey::new(array(&vector, "content_key"));
            let encryption_index = u16_field(&vector, "key_version");
            let metadata = Metadata(array(&vector, "metadata"));
            let block_bytes = BlockSize(segment_size(&vector).0);
            let plaintext = bytes(&vector, "plaintext");
            let payload_length = PayloadLength(plaintext.len() as u64);
            let content_hash = array(&vector, "content_hash");
            let expected = bytes(&vector, ENCRYPTED_FIELD);

            let digest = hash_content(
                plaintext.as_slice(),
                block_bytes,
                payload_length,
            )
            .expect("digest");
            let is_hashed = digest.is_content_hash(&content_hash.into());
            let salt = derive_salt(&digest, &key, &metadata);
            let mut encrypted = Vec::new();
            let length = encrypt_payload_with_digest(
                &key,
                encryption_index,
                &metadata,
                plaintext.as_slice(),
                digest,
                &mut encrypted,
            );

            assert!(is_hashed);
            assert_eq!(salt, Ok(Salt(array(&vector, "salt"))));
            assert_eq!(encrypted, expected);
            assert_eq!(length, Ok(EncryptedLength(expected.len() as u64)));
        }
    }

    // each fixed object decrypts to its plaintext, encryption_index, and metadata
    #[test]
    fn decrypted_objects() {
        let vectors = vectors();
        let mut objects = entries(&vectors, "files");
        objects.extend(entries(&vectors, "content_files"));

        for vector in objects {
            let key = ContentKey::new(array(&vector, "content_key"));
            let encryption_index = u16_field(&vector, "key_version");
            let metadata = Metadata(array(&vector, "metadata"));
            let encrypted = bytes(&vector, ENCRYPTED_FIELD);
            let encrypted_length = EncryptedLength(encrypted.len() as u64);

            let header = ObjectHeader::unpack(&encrypted).expect("header");
            let mut decrypted = Vec::new();
            let whole = decrypt_payload(
                &key,
                encrypted.as_slice(),
                encrypted_length,
                &mut decrypted,
            );

            assert_eq!(header.encryption_index, encryption_index);
            assert_eq!(decrypted, bytes(&vector, "plaintext"));
            assert_eq!(whole, Ok(metadata));
            assert_eq!(decrypt_metadata(&key, &encrypted), Ok(metadata));
            assert!(is_well_formed(&encrypted, encrypted_length));
        }
    }

    // the keyring vector matches byte for byte and decrypts for both reader and
    // owner
    #[test]
    fn keyring_vector() {
        let vectors = vectors();
        let vector = &vectors["keyring"];
        let enc_key =
            EncryptionKey::new(array(&vectors["encryption_key"], "encryption_key"));
        let tape = Address::new(array(vector, "tape"));
        let tape_number = u64_field(vector, "tape_number");
        let tape_rewind_count = u64_field(vector, "tape_generation");
        let encryption_index = u16_field(vector, "key_version");
        let signer = SigningKey::from_seed(
            SignatureScheme::Ed25519,
            array(vector, "signer_seed"),
        )
        .expect("signer");
        let reader = SigningKey::from_seed(
            SignatureScheme::Ed25519,
            array(vector, "reader_seed"),
        )
        .expect("reader");
        let plain_path = text(vector, "plain_path");
        let is_folder = vector["is_folder"].as_bool().expect("is_folder");
        let lock_secret = LockSecret::from_fixed(
            array(vector, "ephemeral_secret"),
            array(vector, "mlkem_seed"),
            array(vector, "reader_nonce"),
        );
        let reader_key = ReaderEncryptionKey::from_signing_key(&reader);
        assert_eq!(
            reader_key.ml_kem_ek[..],
            bytes(vector, "reader_mlkem_ek")
        );
        assert_eq!(
            reader_key.x25519_pk[..],
            bytes(vector, "reader_x25519_pk")
        );

        let built = build_keyring_with_randomness(
            &signer,
            &enc_key,
            tape,
            tape_number,
            tape_rewind_count,
            encryption_index,
            plain_path.as_bytes(),
            is_folder,
            &[reader_key],
            Zeroizing::new(array(vector, "keyring_key")),
            array(vector, "owner_nonce"),
            array(vector, "scope_nonce"),
            vec![lock_secret],
        )
        .expect("build keyring");

        let expected = bytes(vector, "keyring_bytes");
        assert_eq!(signer.address().to_bytes()[..], bytes(vector, "signer_public"));
        assert_eq!(reader.address().to_bytes()[..], bytes(vector, "reader_public"));
        assert_eq!(built, expected);

        let header = KeyringHeader::unpack(&built).expect("header");
        let expected_scope_hash = Hash(array(vector, "scope_hash"));
        assert_eq!(header.scope_hash, expected_scope_hash);

        let rk = decrypt_keyring_as_reader(
            &built,
            &reader,
            tape,
            tape_number,
            tape_rewind_count,
            encryption_index,
            expected_scope_hash,
            signer.address(),
            Address::default(),
        )
        .expect("decrypt reader");
        assert_eq!(rk.plain_path(), plain_path.as_bytes());
        assert_eq!(rk.encrypted_scope(), text(vector, "encrypted_scope"));
        assert_eq!(rk.is_folder(), is_folder);
        assert_eq!(rk.encryption_index(), encryption_index);

        let owner_info = decrypt_keyring_as_owner(
            &built,
            &enc_key,
            tape,
            tape_number,
            tape_rewind_count,
        )
        .expect("decrypt owner");
        assert_eq!(owner_info.plain_path, plain_path.as_bytes());
        assert_eq!(owner_info.encrypted_scope, text(vector, "encrypted_scope"));
        assert_eq!(owner_info.is_folder, is_folder);
        assert_eq!(owner_info.encryption_index, encryption_index);
        assert_eq!(owner_info.readers, vec![reader.address()]);
    }

    // Helper to regenerate `tests/vectors.json` when intentionally updating
    // format vectors. Run with:
    //   cargo test -p tape-privacy regenerate_vectors -- --ignored --nocapture
    #[test]
    #[ignore]
    fn regenerate_vectors() {
        let cassette_seed: [u8; 32] = core::array::from_fn(|i| i as u8);
        let enc_key = EncryptionKey::from_cassette(&SecretKey::from_bytes(
            cassette_seed,
        ))
        .expect("enc key");
        let tape_bytes: [u8; 32] = core::array::from_fn(|i| 0xa0 + i as u8);
        let tape = Address::new(tape_bytes);
        let tape_number: u64 = 42;
        let tape_rewind_count: u64 = 0;
        let encryption_index: u16 = 0;

        let names_top = enc_key.names_top_key(&tape).expect("names top");
        let content_top = enc_key
            .content_top_key(&tape, tape_number, tape_rewind_count, encryption_index)
            .expect("content top");
        let owner_key = enc_key.keyring_owner_key(&tape).expect("owner key");

        let n_photos = names_top.child(b"photos").expect("n_photos");
        let n_2024 = n_photos.child(b"2024").expect("n_2024");
        let n_a = n_2024.child(b"a.jpg").expect("n_a");
        let n_empty = names_top.child(b"").expect("n_empty");

        let c_photos = content_top.child(b"photos").expect("c_photos");
        let c_2024 = c_photos.child(b"2024").expect("c_2024");
        let c_a = c_2024.child(b"a.jpg").expect("c_a");
        let c_empty = content_top.child(b"").expect("c_empty");

        let path_names = [
            "",
            "notes.txt",
            "photos/2024",
            "photos/2024/a.jpg",
            "a//b",
            "photos/",
        ];
        let path_keys_json: Vec<Value> = path_names
            .iter()
            .map(|name| {
                let nk = names_top.descend(name.as_bytes()).expect("nk");
                let names_k = nk.names_key().expect("names_k");
                let ck = content_top.descend(name.as_bytes()).expect("ck");
                let content_k = content_top.file_key(name.as_bytes()).expect("content_k");
                json!({
                    "name": name,
                    "names_path_key": hex::encode(nk.as_bytes()),
                    "names_key": hex::encode(names_k.as_bytes()),
                    "content_path_key": hex::encode(ck.as_bytes()),
                    "content_key": hex::encode(content_k.as_bytes()),
                })
            })
            .collect();

        let test_names = [
            "notes.txt",
            "photos/2024/a.jpg",
            "photos/2024/b.jpg",
            "docs/2024/a.jpg",
            "photos/",
            "/leading",
            "a//b",
            "",
            "café/日本語.txt",
        ];
        let names_json: Vec<Value> = test_names
            .iter()
            .map(|name| {
                json!({
                    "name": name,
                    "encrypted": encrypt_name(&names_top, name.as_bytes()).expect("enc"),
                })
            })
            .collect();

        let notes_ck = content_top
            .file_key(b"notes.txt")
            .expect("notes ck");
        let notes_ck_v1 = enc_key
            .content_top_key(&tape, tape_number, tape_rewind_count, 1)
            .expect("v1")
            .file_key(b"notes.txt")
            .expect("notes ck v1");

        let fox = b"The quick brown fox jumps over the lazy dog";
        let meta1 = Metadata([1, 2, 3, 4, 5, 6, 7, 8]);
        let meta0 = Metadata([0; 8]);
        let salt1 = Salt(core::array::from_fn(|i| 0x60 + i as u8));
        let salt2 = Salt(core::array::from_fn(|i| 0x80 + i as u8));

        let encrypt_salted = |ck: &ContentKey, kv: u16, meta: Metadata, salt: Salt, pt: &[u8]| {
            let enc = SegmentEncryptor::try_with_salt(
                ck,
                kv,
                &meta,
                SegmentSize(16),
                PlaintextLength(pt.len() as u64),
                salt,
            )
            .expect("enc");
            let mut out = Vec::new();
            encrypt_segments(enc, pt, &mut out).expect("segs");
            json!({
                "content_key": hex::encode(ck.as_bytes()),
                "key_version": kv,
                "salt": hex::encode(salt.0),
                "segment_bytes": 16,
                "metadata": hex::encode(meta.0),
                "plaintext": hex::encode(pt),
                "sealed": hex::encode(out),
            })
        };

        let encrypt_digest = |ck: &ContentKey, kv: u16, meta: Metadata, pt: &[u8]| {
            let digest = hash_content(
                pt,
                BlockSize(16),
                PayloadLength(pt.len() as u64),
            )
            .expect("digest");
            let salt = derive_salt(&digest, ck, &meta).expect("salt");
            let content_hash = digest.content_hash();
            let mut out = Vec::new();
            encrypt_payload_with_digest(ck, kv, &meta, pt, digest, &mut out)
                .expect("enc");
            json!({
                "content_key": hex::encode(ck.as_bytes()),
                "key_version": kv,
                "segment_bytes": 16,
                "metadata": hex::encode(meta.0),
                "plaintext": hex::encode(pt),
                "content_hash": hex::encode(content_hash.0),
                "salt": hex::encode(salt.0),
                "sealed": hex::encode(out),
            })
        };

        let signer_seed: [u8; 32] = core::array::from_fn(|i| 0x20 + i as u8);
        let signer =
            SigningKey::from_seed(SignatureScheme::Ed25519, signer_seed).expect("signer");
        let reader_seed: [u8; 32] = core::array::from_fn(|i| 0x40 + i as u8);
        let reader =
            SigningKey::from_seed(SignatureScheme::Ed25519, reader_seed).expect("reader");
        let keyring_key: [u8; 32] = core::array::from_fn(|i| 0x90 + i as u8);
        let owner_nonce: [u8; 12] = core::array::from_fn(|i| 0xb0 + i as u8);
        let scope_nonce: [u8; 12] = core::array::from_fn(|i| 0xd0 + i as u8);
        let ephemeral_secret: [u8; 32] = core::array::from_fn(|i| 0xc0 + i as u8);
        let mlkem_seed: [u8; 32] = core::array::from_fn(|i| 0x70 + i as u8);
        let reader_nonce: [u8; 12] = core::array::from_fn(|i| 0xe0 + i as u8);
        let reader_mlkem_ek = reader_mlkem_encapsulation_key(&reader);
        let reader_x25519_pk = reader_x25519_public_key(&reader);
        let reader_key = ReaderEncryptionKey::from_signing_key(&reader);

        let kr_bytes = build_keyring_with_randomness(
            &signer,
            &enc_key,
            tape,
            tape_number,
            tape_rewind_count,
            1,
            b"photos/2024",
            true,
            &[reader_key],
            Zeroizing::new(keyring_key),
            owner_nonce,
            scope_nonce,
            vec![LockSecret::from_fixed(ephemeral_secret, mlkem_seed, reader_nonce)],
        )
        .expect("keyring");
        let kr_hdr = KeyringHeader::unpack(&kr_bytes).expect("hdr");
        let kr_enc_scope = format!(
            "{}/",
            encrypt_name(&names_top, b"photos/2024").expect("enc scope")
        );

        let root = json!({
            "note": "Byte strings are lowercase hex. Names, name parts and encrypted names are UTF-8 text.",
            "encryption_key": {
                "cassette_seed": hex::encode(cassette_seed),
                "encryption_key": hex::encode(enc_key.as_bytes()),
            },
            "names_top_key": {
                "encryption_key": hex::encode(enc_key.as_bytes()),
                "tape": hex::encode(tape_bytes),
                "names_top_key": hex::encode(names_top.as_bytes()),
            },
            "keyring_owner_key": {
                "encryption_key": hex::encode(enc_key.as_bytes()),
                "tape": hex::encode(tape_bytes),
                "keyring_owner_key": hex::encode(owner_key.as_bytes()),
            },
            "content_top_key": {
                "encryption_key": hex::encode(enc_key.as_bytes()),
                "tape": hex::encode(tape_bytes),
                "tape_number": tape_number,
                "tape_generation": tape_rewind_count,
                "key_version": encryption_index,
                "content_top_key": hex::encode(content_top.as_bytes()),
            },
            "names_child_keys": [
                { "parent": hex::encode(names_top.as_bytes()), "part": "photos", "child": hex::encode(n_photos.as_bytes()) },
                { "parent": hex::encode(n_photos.as_bytes()), "part": "2024", "child": hex::encode(n_2024.as_bytes()) },
                { "parent": hex::encode(n_2024.as_bytes()), "part": "a.jpg", "child": hex::encode(n_a.as_bytes()) },
                { "parent": hex::encode(names_top.as_bytes()), "part": "", "child": hex::encode(n_empty.as_bytes()) },
            ],
            "content_child_keys": [
                { "parent": hex::encode(content_top.as_bytes()), "part": "photos", "child": hex::encode(c_photos.as_bytes()) },
                { "parent": hex::encode(c_photos.as_bytes()), "part": "2024", "child": hex::encode(c_2024.as_bytes()) },
                { "parent": hex::encode(c_2024.as_bytes()), "part": "a.jpg", "child": hex::encode(c_a.as_bytes()) },
                { "parent": hex::encode(content_top.as_bytes()), "part": "", "child": hex::encode(c_empty.as_bytes()) },
            ],
            "path_keys": path_keys_json,
            "names": names_json,
            "files": [
                encrypt_salted(&notes_ck, 0, meta1, salt1, fox),
                encrypt_salted(&notes_ck_v1, 1, meta0, salt2, b""),
            ],
            "content_files": [
                encrypt_digest(&notes_ck, 0, meta1, fox),
                encrypt_digest(&notes_ck_v1, 1, meta0, b""),
            ],
            "keyring": {
                "tape": hex::encode(tape_bytes),
                "tape_number": tape_number,
                "tape_generation": tape_rewind_count,
                "key_version": 1,
                "signer_seed": hex::encode(signer_seed),
                "signer_public": hex::encode(signer.address().to_bytes()),
                "reader_seed": hex::encode(reader_seed),
                "reader_public": hex::encode(reader.address().to_bytes()),
                "reader_mlkem_ek": hex::encode(reader_mlkem_ek),
                "reader_x25519_pk": hex::encode(reader_x25519_pk),
                "keyring_key": hex::encode(keyring_key),
                "owner_nonce": hex::encode(owner_nonce),
                "scope_nonce": hex::encode(scope_nonce),
                "ephemeral_secret": hex::encode(ephemeral_secret),
                "mlkem_seed": hex::encode(mlkem_seed),
                "reader_nonce": hex::encode(reader_nonce),
                "plain_path": "photos/2024",
                "is_folder": true,
                "encrypted_scope": kr_enc_scope,
                "scope_hash": hex::encode(kr_hdr.scope_hash.0),
                "keyring_bytes": hex::encode(kr_bytes),
            },
        });

        let formatted = serde_json::to_string_pretty(&root).expect("json");
        std::fs::write("tests/vectors.json", format!("{formatted}\n"))
            .expect("write vectors.json");
    }
}
