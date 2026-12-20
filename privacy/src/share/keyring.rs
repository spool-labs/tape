//! Signed, encrypted keyring track format (`KeyKind::Share`)
//!
//! A keyring stores encrypted keys and scope metadata for one shared file or
//! folder on a tape at a specific `encryption_index`. All cryptographic
//! primitives are pure Rust and `wasm32`-clean (zero `std::time`, filesystem,
//! or IO).

use aes_gcm::aead::AeadInPlace;
use aes_gcm::{Aes256Gcm, KeyInit, Nonce, Tag};
use rand::rngs::OsRng;
use rand::RngCore;
use zeroize::Zeroizing;

use tape_crypto::address::Address;
use tape_crypto::ed25519::consts::ED25519_SIG_LEN;
use tape_crypto::hash::{hash, Hash, HASH_BYTES};
use tape_crypto::ml_dsa::consts::{ML_DSA_44_BUMP_LEN, ML_DSA_44_PUBKEY_LEN, ML_DSA_44_SIG_LEN};
use tape_crypto::{SignatureScheme, Signer, SigningKey, TypedSignatureData};

use crate::keys::encryption_key::{EncryptionKey, KeyringOwnerKey};
use crate::keys::path_key::{
    ContentPathKey, NamesPathKey, PATH_KEY_BYTES, SEPARATOR,
};
use crate::keys::read_key::{ReadKey, ReaderScope};
use crate::names::name::encrypt_name;
use crate::object::content_key::ContentKey;
use crate::share::errors::ShareError;
use crate::share::lock::{
    decrypt_key, decrypt_key_legacy_ed25519, encrypt_key, reader_mlkem_encapsulation_key,
    reader_x25519_public_key, validate_hybrid_public_key, LOCK_BYTES, LOCK_KEY_BYTES,
    LOCK_NONCE_BYTES, LOCK_TAG_BYTES, MLKEM768_EK_BYTES, X25519_KEY_BYTES,
};
use crate::share::lock_secret::LockSecret;

/// Every keyring starts with these marker bytes
pub const KEYRING_MARKER: &[u8; 8] = b"TDKEY1\0\0";

/// Supported keyring binary format version
pub const KEYRING_VERSION: u8 = 1;

/// Ed25519 signature algorithm tag
pub const SIG_ALG_ED25519: u8 = 1;

/// ML-DSA-44 signature algorithm tag
pub const SIG_ALG_ML_DSA_44: u8 = 2;

/// Legacy hybrid ML-KEM-768 and Ed25519-converted X25519 key encryption tag.
///
/// Accepted on decryption for Ed25519 readers; new keyrings write
/// `KEY_ALG_MLKEM768_X25519_HYBRID`.
pub const KEY_ALG_MLKEM768_X25519_AES256GCM: u8 = 2;

/// Unified hybrid ML-KEM-768 and seed-derived X25519 key encryption tag.
///
/// Works identically for Ed25519 and ML-DSA-44 readers.
pub const KEY_ALG_MLKEM768_X25519_HYBRID: u8 = 3;

/// Domain separation prefix covered by the keyring signature
pub const KEYRING_SIG_DOMAIN: &[u8; 10] = b"KEYRING_V1";

/// Size of a packed `KeyringHeader` in bytes
pub const KEYRING_HEADER_BYTES: usize = 124;

/// Size of the random keyring key in bytes
pub const KEYRING_KEY_BYTES: usize = LOCK_KEY_BYTES;

/// Size of the owner-encrypted keyring key (nonce, ciphertext, and tag)
pub const OWNER_ENCRYPTED_KEYRING_KEY_BYTES: usize =
    LOCK_NONCE_BYTES + KEYRING_KEY_BYTES + LOCK_TAG_BYTES;

/// Size of the trailing Ed25519 signature in bytes
pub const KEYRING_SIGNATURE_BYTES: usize = SignatureScheme::Ed25519.data_len();

/// Size of the trailing ML-DSA-44 signature payload (`bump || public_key || signature`)
pub const KEYRING_ML_DSA_44_SIGNATURE_BYTES: usize = SignatureScheme::MlDsa44.data_len();

const ADDRESS_BYTES: usize = 32;
const ENTRY_AAD_BYTES: usize = KEYRING_HEADER_BYTES + ADDRESS_BYTES + 1;
const MIN_SCOPE_CT_BYTES: usize = LOCK_NONCE_BYTES + LOCK_TAG_BYTES;

/// Fixed authenticated header at the front of every keyring
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyringHeader {
    pub keyring_version: u8,
    pub sig_alg: u8,
    pub encryption_index: u16,
    pub tape: Address,
    pub tape_number: u64,
    pub tape_rewind_count: u64,
    pub scope_hash: Hash,
    pub signer: Address,
}

impl KeyringHeader {
    /// Serialize the header into its canonical wire representation
    pub fn pack(&self) -> [u8; KEYRING_HEADER_BYTES] {
        let mut out = [0u8; KEYRING_HEADER_BYTES];
        out[0..8].copy_from_slice(KEYRING_MARKER);
        out[8] = self.keyring_version;
        out[9] = self.sig_alg;
        out[10..12].copy_from_slice(&self.encryption_index.to_le_bytes());
        out[12..44].copy_from_slice(self.tape.as_bytes());
        out[44..52].copy_from_slice(&self.tape_number.to_le_bytes());
        out[52..60].copy_from_slice(&self.tape_rewind_count.to_le_bytes());
        out[60..92].copy_from_slice(&self.scope_hash.0);
        out[92..124].copy_from_slice(self.signer.as_bytes());
        out
    }

    /// Parse and validate a packed keyring header
    pub fn unpack(bytes: &[u8]) -> Result<Self, ShareError> {
        let raw = bytes
            .first_chunk::<KEYRING_HEADER_BYTES>()
            .ok_or(ShareError::Truncated)?;

        if &raw[0..8] != KEYRING_MARKER {
            return Err(ShareError::BadMarker);
        }

        let keyring_version = raw[8];
        if keyring_version != KEYRING_VERSION {
            return Err(ShareError::BadVersion {
                version: keyring_version,
            });
        }

        let sig_alg = raw[9];
        scheme_for_sig_alg(sig_alg)?;

        let encryption_index = u16::from_le_bytes([raw[10], raw[11]]);

        let mut tape = [0u8; ADDRESS_BYTES];
        tape.copy_from_slice(&raw[12..44]);

        let mut tape_number = [0u8; 8];
        tape_number.copy_from_slice(&raw[44..52]);

        let mut tape_rewind_count = [0u8; 8];
        tape_rewind_count.copy_from_slice(&raw[52..60]);

        let mut scope_hash = [0u8; HASH_BYTES];
        scope_hash.copy_from_slice(&raw[60..92]);

        let mut signer = [0u8; ADDRESS_BYTES];
        signer.copy_from_slice(&raw[92..124]);

        Ok(Self {
            keyring_version,
            sig_alg,
            encryption_index,
            tape: Address::new(tape),
            tape_number: u64::from_le_bytes(tape_number),
            tape_rewind_count: u64::from_le_bytes(tape_rewind_count),
            scope_hash: Hash(scope_hash),
            signer: Address::new(signer),
        })
    }
}

/// Metadata recovered by the tape owner via `decrypt_keyring_as_owner`
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnerKeyringInfo {
    /// Plaintext scope path (never ends with `/`)
    pub plain_path: Vec<u8>,
    /// Exact encrypted scope string (trailing `/` iff folder)
    pub encrypted_scope: String,
    /// Whether this scope is a folder (`true`) or single file (`false`)
    pub is_folder: bool,
    /// Encryption index stored in the keyring header
    pub encryption_index: u16,
    /// `hash(encrypted_scope.as_bytes())`
    pub scope_hash: Hash,
    /// Signer address recorded in the keyring header
    pub signer: Address,
    /// Sorted reader addresses present in the keyring
    pub readers: Vec<Address>,
}

/// A reader's on-chain address paired with their hybrid ML-KEM-768 and X25519 public keys.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReaderEncryptionKey {
    pub reader: Address,
    pub ml_kem_ek: [u8; MLKEM768_EK_BYTES],
    pub x25519_pk: [u8; X25519_KEY_BYTES],
}

impl ReaderEncryptionKey {
    /// Derive a reader's public encryption keys from their signing key.
    pub fn from_signing_key(key: &SigningKey) -> Self {
        Self {
            reader: key.address(),
            ml_kem_ek: reader_mlkem_encapsulation_key(key),
            x25519_pk: reader_x25519_public_key(key),
        }
    }

    /// Parse and validate a reader's packed hybrid public key bytes.
    pub fn from_hybrid_bytes(reader: Address, bytes: &[u8]) -> Result<Self, ShareError> {
        let (ml_kem_ek, x25519_pk) = validate_hybrid_public_key(bytes)?;
        Ok(Self {
            reader,
            ml_kem_ek,
            x25519_pk,
        })
    }
}

/// Normalize a plain scope path and derive its encrypted scope string and
/// `scope_hash`.
///
/// - When `is_folder == true`, a single trailing `/` is stripped from
///   `plain_path` if present, and `encrypted_scope` ends with `/`.
/// - When `is_folder == false`, `plain_path` must not end with `/`, and
///   `encrypted_scope` never ends with `/`.
/// - Empty paths (and whole-tape `/`) are rejected with `ShareError::InvalidScope`.
pub fn encrypt_scope(
    names_top: &NamesPathKey,
    plain_path: &[u8],
    is_folder: bool,
) -> Result<(Vec<u8>, String, Hash), ShareError> {
    let normalized = if is_folder {
        plain_path.strip_suffix(&[SEPARATOR]).unwrap_or(plain_path)
    } else {
        if plain_path.ends_with(&[SEPARATOR]) {
            return Err(ShareError::InvalidScope);
        }
        plain_path
    };

    if normalized.is_empty() || normalized.ends_with(&[SEPARATOR]) {
        return Err(ShareError::InvalidScope);
    }

    let encrypted_base = encrypt_name(names_top, normalized)?;
    let encrypted_scope = if is_folder {
        let mut s = String::with_capacity(encrypted_base.len() + 1);
        s.push_str(&encrypted_base);
        s.push(char::from(SEPARATOR));
        s
    } else {
        encrypted_base
    };

    let scope_hash = hash(encrypted_scope.as_bytes());

    Ok((normalized.to_vec(), encrypted_scope, scope_hash))
}

/// Build a signed, encrypted keyring for one shared file or folder scope.
///
/// Deterministically derives `names_path_key` (for folders) and object
/// encryption keys for indices `0..=encryption_index` from `encryption_key`
/// and the tape context, encrypts a fresh random `keyring_key` to the owner
/// and to each unique reader (sorted by reader address), encrypts `ScopeInfo`,
/// and signs the keyring with `signer`.
#[allow(clippy::too_many_arguments)]
pub fn build_keyring(
    signer: &dyn Signer,
    encryption_key: &EncryptionKey,
    tape: Address,
    tape_number: u64,
    tape_rewind_count: u64,
    encryption_index: u16,
    plain_path: &[u8],
    is_folder: bool,
    readers: &[ReaderEncryptionKey],
) -> Result<Vec<u8>, ShareError> {
    let mut keyring_key = Zeroizing::new([0u8; KEYRING_KEY_BYTES]);
    OsRng
        .try_fill_bytes(keyring_key.as_mut())
        .or(Err(ShareError::Random))?;

    let mut owner_nonce = [0u8; LOCK_NONCE_BYTES];
    OsRng
        .try_fill_bytes(&mut owner_nonce)
        .or(Err(ShareError::Random))?;

    let mut scope_nonce = [0u8; LOCK_NONCE_BYTES];
    OsRng
        .try_fill_bytes(&mut scope_nonce)
        .or(Err(ShareError::Random))?;

    let mut sorted_readers = readers.to_vec();
    sorted_readers.sort_unstable_by_key(|r| r.reader.to_bytes());
    sorted_readers.dedup_by_key(|r| r.reader.to_bytes());

    let mut secrets = Vec::with_capacity(sorted_readers.len());
    for _ in 0..sorted_readers.len() {
        secrets.push(LockSecret::try_new()?);
    }

    build_keyring_with_randomness(
        signer,
        encryption_key,
        tape,
        tape_number,
        tape_rewind_count,
        encryption_index,
        plain_path,
        is_folder,
        &sorted_readers,
        keyring_key,
        owner_nonce,
        scope_nonce,
        secrets,
    )
}

/// Deterministic builder for test vectors and internal use.
/// `sorted_readers` must already be sorted ascending and deduplicated, with
/// `reader_secrets.len() == sorted_readers.len()`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_keyring_with_randomness(
    signer: &dyn Signer,
    encryption_key: &EncryptionKey,
    tape: Address,
    tape_number: u64,
    tape_rewind_count: u64,
    encryption_index: u16,
    plain_path: &[u8],
    is_folder: bool,
    sorted_readers: &[ReaderEncryptionKey],
    keyring_key: Zeroizing<[u8; KEYRING_KEY_BYTES]>,
    owner_nonce: [u8; LOCK_NONCE_BYTES],
    scope_nonce: [u8; LOCK_NONCE_BYTES],
    reader_secrets: Vec<LockSecret>,
) -> Result<Vec<u8>, ShareError> {
    if sorted_readers.len() != reader_secrets.len() {
        return Err(ShareError::Malformed);
    }

    let scheme = SignatureScheme::try_from(signer.scheme())
        .map_err(|_| ShareError::BadSigAlg { alg: signer.scheme() })?;
    let sig_alg = sig_alg_for_scheme(scheme);

    let names_top = encryption_key.names_top_key(&tape)?;
    let (normalized_path, encrypted_scope, scope_hash) =
        encrypt_scope(&names_top, plain_path, is_folder)?;

    if normalized_path.len() > usize::from(u16::MAX)
        || encrypted_scope.len() > usize::from(u16::MAX)
    {
        return Err(ShareError::PathTooLong);
    }

    let names_path_key = if is_folder {
        Some(*names_top.descend(&normalized_path)?.as_bytes())
    } else {
        None
    };

    let index_count = usize::from(encryption_index) + 1;
    let mut content_keys = Vec::with_capacity(index_count);
    for idx in 0..=encryption_index {
        let top = encryption_key.content_top_key(
            &tape,
            tape_number,
            tape_rewind_count,
            idx,
        )?;
        if is_folder {
            content_keys.push(*top.descend(&normalized_path)?.as_bytes());
        } else {
            content_keys.push(*top.file_key(&normalized_path)?.as_bytes());
        }
    }

    let header = KeyringHeader {
        keyring_version: KEYRING_VERSION,
        sig_alg,
        encryption_index,
        tape,
        tape_number,
        tape_rewind_count,
        scope_hash,
        signer: signer.address(),
    };
    let header_bytes = header.pack();

    let owner_key = encryption_key.keyring_owner_key(&tape)?;
    let owner_encrypted = encrypt_owner_keyring_key(
        &owner_key,
        &keyring_key,
        &owner_nonce,
        &header_bytes,
    )?;

    let scope_plain = encode_scope_info(
        &normalized_path,
        encrypted_scope.as_bytes(),
        names_path_key.as_ref(),
        &content_keys,
    )?;
    let scope_ciphertext = encrypt_scope_info(
        &keyring_key,
        &scope_nonce,
        &header_bytes,
        &scope_plain,
    )?;

    let entries_count =
        u32::try_from(sorted_readers.len()).or(Err(ShareError::Malformed))?;
    let scope_ct_len =
        u32::try_from(scope_ciphertext.len()).or(Err(ShareError::Malformed))?;

    let entry_wire_size = ADDRESS_BYTES + 1 + 2 + LOCK_BYTES;
    let total_capacity = KEYRING_HEADER_BYTES
        + OWNER_ENCRYPTED_KEYRING_KEY_BYTES
        + 4
        + sorted_readers.len() * entry_wire_size
        + 4
        + scope_ciphertext.len()
        + scheme.data_len();
    let mut out = Vec::with_capacity(total_capacity);

    out.extend_from_slice(&header_bytes);
    out.extend_from_slice(&owner_encrypted);
    out.extend_from_slice(&entries_count.to_le_bytes());

    for (reader_key, secret) in sorted_readers.iter().zip(reader_secrets) {
        let reader_addr = reader_key.reader;
        let aad = entry_aad(
            &header_bytes,
            &reader_addr,
            KEY_ALG_MLKEM768_X25519_HYBRID,
        );
        let encrypted = encrypt_key(
            &keyring_key,
            &reader_key.x25519_pk,
            &reader_key.ml_kem_ek,
            &aad,
            secret,
        )?;
        let encrypted_len =
            u16::try_from(encrypted.len()).or(Err(ShareError::Malformed))?;

        out.extend_from_slice(reader_addr.as_bytes());
        out.push(KEY_ALG_MLKEM768_X25519_HYBRID);
        out.extend_from_slice(&encrypted_len.to_le_bytes());
        out.extend_from_slice(&encrypted);
    }

    out.extend_from_slice(&scope_ct_len.to_le_bytes());
    out.extend_from_slice(&scope_ciphertext);

    let sig_body = sign_keyring_payload(signer, scheme, &out)?;
    out.extend_from_slice(&sig_body);

    Ok(out)
}

/// Verify a keyring and decrypt it as an authorized third-party reader.
///
/// Performs zero-node-trust verification:
/// 1. Validates wire structure (no truncation, no trailing bytes, sorted entries).
/// 2. Verifies header matches `(expected_tape, expected_tape_number,
///    expected_tape_rewind_count, expected_encryption_index, expected_scope_hash)`.
/// 3. Verifies `header.signer` is `tape_authority` or non-default `tape_delegate`.
/// 4. Verifies Ed25519 or ML-DSA-44 signature over `KEYRING_V1 || payload`.
/// 5. Decrypts `reader`'s entry, decrypts `ScopeInfo`, verifies
///    `hash(encrypted_scope) == expected_scope_hash` and
///    `content_keys.len() == encryption_index + 1`.
/// 6. Returns a scoped `ReadKey`.
#[allow(clippy::too_many_arguments)]
pub fn decrypt_keyring_as_reader(
    bytes: &[u8],
    reader: &SigningKey,
    expected_tape: Address,
    expected_tape_number: u64,
    expected_tape_rewind_count: u64,
    expected_encryption_index: u16,
    expected_scope_hash: Hash,
    tape_authority: Address,
    tape_delegate: Address,
) -> Result<ReadKey, ShareError> {
    let parsed = parse_keyring(bytes)?;
    let header = parsed.header;

    if header.tape != expected_tape {
        return Err(ShareError::WrongTape);
    }
    if header.tape_number != expected_tape_number {
        return Err(ShareError::WrongTapeNumber);
    }
    if header.tape_rewind_count != expected_tape_rewind_count {
        return Err(ShareError::WrongTapeRewindCount);
    }
    if header.encryption_index != expected_encryption_index {
        return Err(ShareError::WrongEncryptionIndex);
    }
    if header.scope_hash != expected_scope_hash {
        return Err(ShareError::ScopeMismatch);
    }

    let is_operator = header.signer == tape_authority
        || (tape_delegate != Address::default() && header.signer == tape_delegate);
    if !is_operator {
        return Err(ShareError::SignerNotOperator);
    }

    verify_keyring_signature(&header.signer, &parsed.signature, parsed.payload)?;

    let reader_addr = reader.address();
    let idx = parsed
        .entries
        .binary_search_by_key(&reader_addr.to_bytes(), |e| e.reader.to_bytes())
        .or(Err(ShareError::ReaderNotFound))?;
    let entry = &parsed.entries[idx];

    let aad = entry_aad(parsed.header_bytes, &entry.reader, entry.key_alg);
    let keyring_key = match entry.key_alg {
        KEY_ALG_MLKEM768_X25519_HYBRID => {
            let lock: &[u8; LOCK_BYTES] =
                entry.encrypted_key.try_into().or(Err(ShareError::Malformed))?;
            decrypt_key(lock, reader, &aad)?
        }
        KEY_ALG_MLKEM768_X25519_AES256GCM => {
            let ed25519 = reader
                .as_ed25519()
                .ok_or(ShareError::BadKeyAlg { alg: entry.key_alg })?;
            let lock: &[u8; LOCK_BYTES] =
                entry.encrypted_key.try_into().or(Err(ShareError::Malformed))?;
            decrypt_key_legacy_ed25519(lock, ed25519, &aad)?
        }
        alg => return Err(ShareError::BadKeyAlg { alg }),
    };

    let scope_plain = decrypt_scope_info(
        &keyring_key,
        parsed.header_bytes,
        parsed.scope_ciphertext,
    )?;
    let scope = decode_scope_info(&scope_plain, header.encryption_index)?;

    if hash(scope.encrypted_scope.as_bytes()) != expected_scope_hash {
        return Err(ShareError::ScopeMismatch);
    }

    let reader_scope = match scope.names_path_key {
        Some(names_key) => ReaderScope::Folder {
            names_key: NamesPathKey::new(names_key),
            content_keys: scope
                .content_keys
                .into_iter()
                .map(ContentPathKey::new)
                .collect(),
        },
        None => ReaderScope::File {
            content_keys: scope
                .content_keys
                .into_iter()
                .map(ContentKey::new)
                .collect(),
        },
    };

    Ok(ReadKey::from_reader_scope(
        header.tape,
        header.tape_number,
        header.tape_rewind_count,
        header.encryption_index,
        scope.plain_path,
        scope.encrypted_scope,
        reader_scope,
    ))
}

/// Decrypt a keyring as the tape owner/gateway holding `EncryptionKey`.
///
/// Decrypts the owner-encrypted keyring key using
/// `encryption_key.keyring_owner_key(&tape)` to recover the scope's plaintext
/// path, encrypted scope, folder flag, encryption index, signer, and current
/// reader list.
pub fn decrypt_keyring_as_owner(
    bytes: &[u8],
    encryption_key: &EncryptionKey,
    expected_tape: Address,
    expected_tape_number: u64,
    expected_tape_rewind_count: u64,
) -> Result<OwnerKeyringInfo, ShareError> {
    let parsed = parse_keyring(bytes)?;
    let header = parsed.header;

    if header.tape != expected_tape {
        return Err(ShareError::WrongTape);
    }
    if header.tape_number != expected_tape_number {
        return Err(ShareError::WrongTapeNumber);
    }
    if header.tape_rewind_count != expected_tape_rewind_count {
        return Err(ShareError::WrongTapeRewindCount);
    }

    verify_keyring_signature(&header.signer, &parsed.signature, parsed.payload)?;

    let owner_key = encryption_key.keyring_owner_key(&header.tape)?;
    let keyring_key = decrypt_owner_keyring_key(
        &owner_key,
        parsed.owner_encrypted_keyring_key,
        parsed.header_bytes,
    )?;

    let scope_plain = decrypt_scope_info(
        &keyring_key,
        parsed.header_bytes,
        parsed.scope_ciphertext,
    )?;
    let scope = decode_scope_info(&scope_plain, header.encryption_index)?;

    if hash(scope.encrypted_scope.as_bytes()) != header.scope_hash {
        return Err(ShareError::ScopeMismatch);
    }

    let is_folder = scope.names_path_key.is_some();
    let readers = parsed.entries.iter().map(|e| e.reader).collect();

    Ok(OwnerKeyringInfo {
        plain_path: scope.plain_path,
        encrypted_scope: scope.encrypted_scope,
        is_folder,
        encryption_index: header.encryption_index,
        scope_hash: header.scope_hash,
        signer: header.signer,
        readers,
    })
}

struct ParsedEntry<'a> {
    reader: Address,
    key_alg: u8,
    encrypted_key: &'a [u8],
}

struct ParsedKeyring<'a> {
    header: KeyringHeader,
    header_bytes: &'a [u8; KEYRING_HEADER_BYTES],
    owner_encrypted_keyring_key: &'a [u8; OWNER_ENCRYPTED_KEYRING_KEY_BYTES],
    entries: Vec<ParsedEntry<'a>>,
    scope_ciphertext: &'a [u8],
    payload: &'a [u8],
    signature: TypedSignatureData,
}

struct DecodedScopeInfo {
    plain_path: Vec<u8>,
    encrypted_scope: String,
    names_path_key: Option<[u8; PATH_KEY_BYTES]>,
    content_keys: Vec<[u8; PATH_KEY_BYTES]>,
}

fn parse_keyring(bytes: &[u8]) -> Result<ParsedKeyring<'_>, ShareError> {
    let (header_bytes, rest) = bytes
        .split_first_chunk::<KEYRING_HEADER_BYTES>()
        .ok_or(ShareError::Truncated)?;
    let header = KeyringHeader::unpack(header_bytes)?;

    let (owner_encrypted_keyring_key, rest) = rest
        .split_first_chunk::<OWNER_ENCRYPTED_KEYRING_KEY_BYTES>()
        .ok_or(ShareError::Truncated)?;

    let (entries_count_bytes, mut rest) = rest
        .split_first_chunk::<4>()
        .ok_or(ShareError::Truncated)?;
    let entries_count = u32::from_le_bytes(*entries_count_bytes) as usize;

    // Each entry requires at least 35 bytes on the wire (32 + 1 + 2), so cap
    // pre-allocation to avoid OOM on crafted counts.
    const MIN_ENTRY_WIRE_BYTES: usize = ADDRESS_BYTES + 1 + 2;
    let max_possible = rest.len() / MIN_ENTRY_WIRE_BYTES;
    if entries_count > max_possible {
        return Err(ShareError::Truncated);
    }

    let mut entries = Vec::with_capacity(entries_count);
    let mut prev_reader: Option<[u8; ADDRESS_BYTES]> = None;
    for _ in 0..entries_count {
        let (reader_bytes, after_reader) = rest
            .split_first_chunk::<ADDRESS_BYTES>()
            .ok_or(ShareError::Truncated)?;
        if let Some(prev) = prev_reader {
            if *reader_bytes <= prev {
                return Err(ShareError::Malformed);
            }
        }
        prev_reader = Some(*reader_bytes);

        let (&key_alg, after_alg) = after_reader
            .split_first()
            .ok_or(ShareError::Truncated)?;
        let (len_bytes, after_len) = after_alg
            .split_first_chunk::<2>()
            .ok_or(ShareError::Truncated)?;
        let encrypted_len = usize::from(u16::from_le_bytes(*len_bytes));
        let (encrypted_key, next) = after_len
            .split_at_checked(encrypted_len)
            .ok_or(ShareError::Truncated)?;

        entries.push(ParsedEntry {
            reader: Address::new(*reader_bytes),
            key_alg,
            encrypted_key,
        });
        rest = next;
    }

    let (scope_ct_len_bytes, rest) = rest
        .split_first_chunk::<4>()
        .ok_or(ShareError::Truncated)?;
    let scope_ct_len = u32::from_le_bytes(*scope_ct_len_bytes) as usize;
    if scope_ct_len < MIN_SCOPE_CT_BYTES {
        return Err(ShareError::Malformed);
    }
    let (scope_ciphertext, rest) = rest
        .split_at_checked(scope_ct_len)
        .ok_or(ShareError::Truncated)?;

    let scheme = scheme_for_sig_alg(header.sig_alg)?;
    let sig_len = scheme.data_len();
    let payload_len = bytes.len() - rest.len();
    let (signature_bytes, trailing) = rest
        .split_at_checked(sig_len)
        .ok_or(ShareError::Truncated)?;
    if !trailing.is_empty() {
        return Err(ShareError::TrailingBytes);
    }
    let signature = decode_signature_body(scheme, signature_bytes)?;

    Ok(ParsedKeyring {
        header,
        header_bytes,
        owner_encrypted_keyring_key,
        entries,
        scope_ciphertext,
        payload: &bytes[..payload_len],
        signature,
    })
}

fn entry_aad(
    header_bytes: &[u8; KEYRING_HEADER_BYTES],
    reader: &Address,
    key_alg: u8,
) -> [u8; ENTRY_AAD_BYTES] {
    let mut aad = [0u8; ENTRY_AAD_BYTES];
    aad[..KEYRING_HEADER_BYTES].copy_from_slice(header_bytes);
    aad[KEYRING_HEADER_BYTES..KEYRING_HEADER_BYTES + ADDRESS_BYTES]
        .copy_from_slice(reader.as_bytes());
    aad[ENTRY_AAD_BYTES - 1] = key_alg;
    aad
}

fn encrypt_owner_keyring_key(
    owner_key: &KeyringOwnerKey,
    keyring_key: &[u8; KEYRING_KEY_BYTES],
    nonce: &[u8; LOCK_NONCE_BYTES],
    header_bytes: &[u8; KEYRING_HEADER_BYTES],
) -> Result<[u8; OWNER_ENCRYPTED_KEYRING_KEY_BYTES], ShareError> {
    let cipher = Aes256Gcm::new_from_slice(owner_key.as_bytes())
        .or(Err(ShareError::Encryption))?;
    let mut buf = Zeroizing::new(*keyring_key);
    let tag = cipher
        .encrypt_in_place_detached(
            Nonce::from_slice(nonce),
            header_bytes,
            buf.as_mut(),
        )
        .or(Err(ShareError::Encryption))?;

    let mut out = [0u8; OWNER_ENCRYPTED_KEYRING_KEY_BYTES];
    out[..LOCK_NONCE_BYTES].copy_from_slice(nonce);
    out[LOCK_NONCE_BYTES..LOCK_NONCE_BYTES + KEYRING_KEY_BYTES]
        .copy_from_slice(buf.as_ref());
    out[LOCK_NONCE_BYTES + KEYRING_KEY_BYTES..].copy_from_slice(&tag);

    Ok(out)
}

fn decrypt_owner_keyring_key(
    owner_key: &KeyringOwnerKey,
    encrypted: &[u8; OWNER_ENCRYPTED_KEYRING_KEY_BYTES],
    header_bytes: &[u8; KEYRING_HEADER_BYTES],
) -> Result<Zeroizing<[u8; KEYRING_KEY_BYTES]>, ShareError> {
    let cipher = Aes256Gcm::new_from_slice(owner_key.as_bytes())
        .or(Err(ShareError::DecryptionFailed))?;
    let nonce = &encrypted[..LOCK_NONCE_BYTES];
    let mut keyring_key = Zeroizing::new([0u8; KEYRING_KEY_BYTES]);
    keyring_key.copy_from_slice(
        &encrypted[LOCK_NONCE_BYTES..LOCK_NONCE_BYTES + KEYRING_KEY_BYTES],
    );
    let tag = &encrypted[LOCK_NONCE_BYTES + KEYRING_KEY_BYTES..];

    cipher
        .decrypt_in_place_detached(
            Nonce::from_slice(nonce),
            header_bytes,
            keyring_key.as_mut(),
            Tag::from_slice(tag),
        )
        .or(Err(ShareError::DecryptionFailed))?;

    Ok(keyring_key)
}

fn encode_scope_info(
    plain_path: &[u8],
    encrypted_scope: &[u8],
    names_path_key: Option<&[u8; PATH_KEY_BYTES]>,
    content_keys: &[[u8; PATH_KEY_BYTES]],
) -> Result<Zeroizing<Vec<u8>>, ShareError> {
    let plain_len =
        u16::try_from(plain_path.len()).or(Err(ShareError::PathTooLong))?;
    let enc_len =
        u16::try_from(encrypted_scope.len()).or(Err(ShareError::PathTooLong))?;
    let count =
        u32::try_from(content_keys.len()).or(Err(ShareError::Malformed))?;

    let cap = 2
        + plain_path.len()
        + 2
        + encrypted_scope.len()
        + 1
        + names_path_key.map_or(0, |_| PATH_KEY_BYTES)
        + 4
        + content_keys.len() * PATH_KEY_BYTES;
    let mut buf = Zeroizing::new(Vec::with_capacity(cap));

    buf.extend_from_slice(&plain_len.to_le_bytes());
    buf.extend_from_slice(plain_path);
    buf.extend_from_slice(&enc_len.to_le_bytes());
    buf.extend_from_slice(encrypted_scope);
    match names_path_key {
        Some(key) => {
            buf.push(1);
            buf.extend_from_slice(key);
        }
        None => buf.push(0),
    }
    buf.extend_from_slice(&count.to_le_bytes());
    for key in content_keys {
        buf.extend_from_slice(key);
    }

    Ok(buf)
}

fn decode_scope_info(
    bytes: &[u8],
    expected_encryption_index: u16,
) -> Result<DecodedScopeInfo, ShareError> {
    let (plain_len_bytes, rest) = bytes
        .split_first_chunk::<2>()
        .ok_or(ShareError::Malformed)?;
    let plain_len = usize::from(u16::from_le_bytes(*plain_len_bytes));
    let (plain_path, rest) = rest
        .split_at_checked(plain_len)
        .ok_or(ShareError::Malformed)?;

    let (enc_len_bytes, rest) = rest
        .split_first_chunk::<2>()
        .ok_or(ShareError::Malformed)?;
    let enc_len = usize::from(u16::from_le_bytes(*enc_len_bytes));
    let (encrypted_scope_bytes, rest) = rest
        .split_at_checked(enc_len)
        .ok_or(ShareError::Malformed)?;

    let (&has_names_key, rest) =
        rest.split_first().ok_or(ShareError::Malformed)?;
    let (names_path_key, rest) = match has_names_key {
        0 => (None, rest),
        1 => {
            let (nk, rest) = rest
                .split_first_chunk::<PATH_KEY_BYTES>()
                .ok_or(ShareError::Malformed)?;
            (Some(*nk), rest)
        }
        _ => return Err(ShareError::Malformed),
    };

    let (count_bytes, mut rest) = rest
        .split_first_chunk::<4>()
        .ok_or(ShareError::Malformed)?;
    let count = u32::from_le_bytes(*count_bytes) as usize;
    let expected_count = usize::from(expected_encryption_index) + 1;
    if count != expected_count {
        return Err(ShareError::Malformed);
    }

    let mut content_keys = Vec::with_capacity(count);
    for _ in 0..count {
        let (ck, next) = rest
            .split_first_chunk::<PATH_KEY_BYTES>()
            .ok_or(ShareError::Malformed)?;
        content_keys.push(*ck);
        rest = next;
    }

    if !rest.is_empty() {
        return Err(ShareError::Malformed);
    }

    if plain_path.is_empty() || plain_path.ends_with(&[SEPARATOR]) {
        return Err(ShareError::Malformed);
    }

    let encrypted_scope =
        String::from_utf8(encrypted_scope_bytes.to_vec())
            .or(Err(ShareError::Malformed))?;
    if encrypted_scope.is_empty() {
        return Err(ShareError::Malformed);
    }

    let is_folder = encrypted_scope.ends_with(char::from(SEPARATOR));
    if is_folder != names_path_key.is_some() {
        return Err(ShareError::Malformed);
    }

    Ok(DecodedScopeInfo {
        plain_path: plain_path.to_vec(),
        encrypted_scope,
        names_path_key,
        content_keys,
    })
}

fn encrypt_scope_info(
    keyring_key: &[u8; KEYRING_KEY_BYTES],
    nonce: &[u8; LOCK_NONCE_BYTES],
    header_bytes: &[u8; KEYRING_HEADER_BYTES],
    plaintext: &[u8],
) -> Result<Vec<u8>, ShareError> {
    let cipher = Aes256Gcm::new_from_slice(keyring_key)
        .or(Err(ShareError::Encryption))?;
    let mut out =
        Vec::with_capacity(LOCK_NONCE_BYTES + plaintext.len() + LOCK_TAG_BYTES);
    out.extend_from_slice(nonce);
    out.extend_from_slice(plaintext);

    let tag = cipher
        .encrypt_in_place_detached(
            Nonce::from_slice(nonce),
            header_bytes,
            &mut out[LOCK_NONCE_BYTES..],
        )
        .or(Err(ShareError::Encryption))?;
    out.extend_from_slice(&tag);

    Ok(out)
}

fn decrypt_scope_info(
    keyring_key: &[u8; KEYRING_KEY_BYTES],
    header_bytes: &[u8; KEYRING_HEADER_BYTES],
    ciphertext: &[u8],
) -> Result<Zeroizing<Vec<u8>>, ShareError> {
    if ciphertext.len() < MIN_SCOPE_CT_BYTES {
        return Err(ShareError::Malformed);
    }

    let cipher = Aes256Gcm::new_from_slice(keyring_key)
        .or(Err(ShareError::DecryptionFailed))?;
    let nonce = &ciphertext[..LOCK_NONCE_BYTES];
    let body_end = ciphertext.len() - LOCK_TAG_BYTES;
    let tag = &ciphertext[body_end..];
    let mut plain = Zeroizing::new(ciphertext[LOCK_NONCE_BYTES..body_end].to_vec());

    cipher
        .decrypt_in_place_detached(
            Nonce::from_slice(nonce),
            header_bytes,
            plain.as_mut_slice(),
            Tag::from_slice(tag),
        )
        .or(Err(ShareError::DecryptionFailed))?;

    Ok(plain)
}

fn sig_alg_for_scheme(scheme: SignatureScheme) -> u8 {
    match scheme {
        SignatureScheme::Ed25519 => SIG_ALG_ED25519,
        SignatureScheme::MlDsa44 => SIG_ALG_ML_DSA_44,
    }
}

fn scheme_for_sig_alg(sig_alg: u8) -> Result<SignatureScheme, ShareError> {
    match sig_alg {
        SIG_ALG_ED25519 => Ok(SignatureScheme::Ed25519),
        SIG_ALG_ML_DSA_44 => Ok(SignatureScheme::MlDsa44),
        alg => Err(ShareError::BadSigAlg { alg }),
    }
}

fn encode_signature_body(signature: &TypedSignatureData) -> Vec<u8> {
    let mut out = Vec::with_capacity(signature.scheme().data_len());
    match signature {
        TypedSignatureData::Ed25519(raw) => out.extend_from_slice(raw),
        TypedSignatureData::MlDsa44 {
            bump,
            public_key,
            signature,
        } => {
            out.push(*bump);
            out.extend_from_slice(public_key.as_slice());
            out.extend_from_slice(signature.as_slice());
        }
    }
    out
}

fn decode_signature_body(
    scheme: SignatureScheme,
    bytes: &[u8],
) -> Result<TypedSignatureData, ShareError> {
    if bytes.len() != scheme.data_len() {
        return Err(ShareError::BadSignature);
    }
    match scheme {
        SignatureScheme::Ed25519 => {
            let mut sig = [0u8; ED25519_SIG_LEN];
            sig.copy_from_slice(bytes);
            Ok(TypedSignatureData::Ed25519(sig))
        }
        SignatureScheme::MlDsa44 => {
            let bump = bytes[0];
            let pk_start = ML_DSA_44_BUMP_LEN;
            let pk_end = pk_start + ML_DSA_44_PUBKEY_LEN;

            let mut public_key = Box::new([0u8; ML_DSA_44_PUBKEY_LEN]);
            public_key.copy_from_slice(&bytes[pk_start..pk_end]);

            let mut signature = Box::new([0u8; ML_DSA_44_SIG_LEN]);
            signature.copy_from_slice(&bytes[pk_end..]);

            Ok(TypedSignatureData::MlDsa44 {
                bump,
                public_key,
                signature,
            })
        }
    }
}

fn signing_message(payload: &[u8]) -> Vec<u8> {
    let mut msg = Vec::with_capacity(KEYRING_SIG_DOMAIN.len() + payload.len());
    msg.extend_from_slice(KEYRING_SIG_DOMAIN);
    msg.extend_from_slice(payload);
    msg
}

fn sign_keyring_payload(
    signer: &dyn Signer,
    expected_scheme: SignatureScheme,
    payload: &[u8],
) -> Result<Vec<u8>, ShareError> {
    let msg = signing_message(payload);
    let typed_sig = signer
        .sign_typed(&msg)
        .map_err(|_| ShareError::BadSignature)?;
    if typed_sig.scheme() != expected_scheme {
        return Err(ShareError::BadSigAlg {
            alg: sig_alg_for_scheme(typed_sig.scheme()),
        });
    }
    Ok(encode_signature_body(&typed_sig))
}

fn verify_keyring_signature(
    signer: &Address,
    signature: &TypedSignatureData,
    payload: &[u8],
) -> Result<(), ShareError> {
    let msg = signing_message(payload);
    signature
        .verify(signer, &msg)
        .map_err(|_| ShareError::BadSignature)
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_core::types::{ContentType, StorageUnits};

    use crate::decrypt::header::EncryptedHeader;
    use crate::encrypt::object::encrypt_object;
    use crate::errors::PrivacyError;
    use crate::keys::encryption_key::ENCRYPTION_KEY_BYTES;
    use crate::object::header::HEADER_BYTES;
    use crate::object::types::PlaintextOffset;
    use crate::share::lock::{encrypt_key_legacy_ed25519, reader_hybrid_public_key};

    const TAPE_NUM: u64 = 42;
    const TAPE_REWIND: u64 = 0;

    fn kp(seed_byte: u8) -> SigningKey {
        SigningKey::from_seed(SignatureScheme::Ed25519, [seed_byte; 32]).expect("ed25519 key")
    }

    fn pq_kp(seed_byte: u8) -> SigningKey {
        SigningKey::from_seed(SignatureScheme::MlDsa44, [seed_byte; 32]).expect("ml-dsa-44 key")
    }

    fn key_for(scheme: SignatureScheme, seed_byte: u8) -> SigningKey {
        SigningKey::from_seed(scheme, [seed_byte; 32]).expect("signing key")
    }

    fn kp_u16(id: u16) -> SigningKey {
        let mut seed = [0u8; 32];
        seed[..2].copy_from_slice(&id.to_le_bytes());
        seed[31] = 0x5A;
        SigningKey::from_seed(SignatureScheme::Ed25519, seed).expect("ed25519 key")
    }

    fn rk_of(key: &SigningKey) -> ReaderEncryptionKey {
        ReaderEncryptionKey::from_signing_key(key)
    }

    fn enc_key() -> EncryptionKey {
        EncryptionKey::new([0x42; ENCRYPTION_KEY_BYTES])
    }

    fn decrypt_object(key: &ReadKey, name: &[u8], data: &[u8]) -> Result<Vec<u8>, PrivacyError> {
        let size = StorageUnits::from_bytes(data.len() as u64);
        let hdr = EncryptedHeader::try_new(key, name, &data[..HEADER_BYTES], size)?;
        let plain_len = hdr.meta().size.to_bytes();
        let mut range = hdr.into_range(PlaintextOffset(0)..PlaintextOffset(plain_len))?;
        let stored = range.byte_range();
        let slice = &data[stored.start.0 as usize..stored.end.0 as usize];
        let out = range.decrypt_next(slice)?;
        range.finish()?;
        Ok(out)
    }

    // folder share round-trip: build -> decrypt as reader -> decrypt names & objects
    #[test]
    fn folder_share_round_trip() {
        let tape = Address::new_unique();
        let authority = kp(1);
        let delegate = kp(2);
        let alice = kp(10);
        let bob = kp(11);
        let ek = enc_key();

        let owner_v0 =
            ReadKey::from_encryption_key(&ek, tape, TAPE_NUM, TAPE_REWIND, 0)
                .expect("owner");
        let obj_v0 =
            encrypt_object(&owner_v0, b"photos/a.jpg", ContentType::ImageJpeg, b"img0")
                .expect("enc v0");

        let keyring = build_keyring(
            &delegate,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            0,
            b"photos/",
            true,
            &[rk_of(&bob), rk_of(&alice)],
        )
        .expect("build keyring");

        let hdr = KeyringHeader::unpack(&keyring).expect("header");
        assert_eq!(hdr.encryption_index, 0);
        assert_eq!(hdr.tape, tape);
        assert_eq!(hdr.tape_number, TAPE_NUM);
        assert_eq!(hdr.tape_rewind_count, TAPE_REWIND);
        assert_eq!(hdr.signer, delegate.address());

        for reader in [&alice, &bob] {
            let rk = decrypt_keyring_as_reader(
                &keyring,
                reader,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                delegate.address(),
            )
            .expect("decrypt reader");

            assert!(rk.is_folder());
            assert_eq!(rk.plain_path(), b"photos");
            assert!(rk.encrypted_scope().ends_with('/'));
            assert_eq!(
                rk.decrypt_name(obj_v0.name.as_bytes()).expect("dec name"),
                b"photos/a.jpg"
            );
            assert_eq!(
                decrypt_object(&rk, b"photos/a.jpg", &obj_v0.data).expect("dec obj"),
                b"img0"
            );
        }
    }

    // single-file share round-trip: reader decrypts only that file, no names_path_key
    #[test]
    fn file_share_round_trip() {
        let tape = Address::new_unique();
        let authority = kp(1);
        let alice = kp(10);
        let ek = enc_key();

        let owner =
            ReadKey::from_encryption_key(&ek, tape, TAPE_NUM, TAPE_REWIND, 0)
                .expect("owner");
        let shared =
            encrypt_object(&owner, b"notes/a.txt", ContentType::TextPlain, b"secret")
                .expect("enc");
        let sibling =
            encrypt_object(&owner, b"notes/b.txt", ContentType::TextPlain, b"other")
                .expect("enc sibling");

        let keyring = build_keyring(
            &authority,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            0,
            b"notes/a.txt",
            false,
            &[rk_of(&alice)],
        )
        .expect("build");
        let hdr = KeyringHeader::unpack(&keyring).expect("hdr");

        let rk = decrypt_keyring_as_reader(
            &keyring,
            &alice,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            0,
            hdr.scope_hash,
            authority.address(),
            Address::default(),
        )
        .expect("decrypt");

        assert!(!rk.is_folder());
        assert_eq!(rk.plain_path(), b"notes/a.txt");
        assert!(!rk.encrypted_scope().ends_with('/'));
        assert_eq!(rk.encrypted_scope(), shared.name);
        assert_eq!(
            decrypt_object(&rk, b"notes/a.txt", &shared.data).expect("dec"),
            b"secret"
        );
        assert!(matches!(
            decrypt_object(&rk, b"notes/b.txt", &sibling.data),
            Err(PrivacyError::OutsidePath)
        ));
        assert!(matches!(
            rk.decrypt_name(sibling.name.as_bytes()),
            Err(PrivacyError::OutsidePath)
        ));
    }

    // forward secrecy across encryption_index bumps: revoked Alice cannot decrypt
    // K1 or index-1 files, while remaining Bob reads both index-0 and index-1 files
    #[test]
    fn forward_secrecy_key_rotation() {
        let tape = Address::new_unique();
        let authority = kp(1);
        let alice = kp(10);
        let bob = kp(11);
        let ek = enc_key();

        let owner_v0 =
            ReadKey::from_encryption_key(&ek, tape, TAPE_NUM, TAPE_REWIND, 0)
                .expect("v0");
        let a_v0 = encrypt_object(
            &owner_v0,
            b"photos/a.jpg",
            ContentType::ImageJpeg,
            b"pre-revoke",
        )
        .expect("enc a");

        // K0 has Alice and Bob
        let k0 = build_keyring(
            &authority,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            0,
            b"photos",
            true,
            &[rk_of(&alice), rk_of(&bob)],
        )
        .expect("k0");
        let h0 = KeyringHeader::unpack(&k0).expect("h0");

        let alice_k0 = decrypt_keyring_as_reader(
            &k0,
            &alice,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            0,
            h0.scope_hash,
            authority.address(),
            Address::default(),
        )
        .expect("alice k0");

        // Revoke Alice: build K1 with Bob only at encryption_index = 1
        let k1 = build_keyring(
            &authority,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            1,
            b"photos",
            true,
            &[rk_of(&bob)],
        )
        .expect("k1");
        let h1 = KeyringHeader::unpack(&k1).expect("h1");
        assert_eq!(h0.scope_hash, h1.scope_hash);

        // Write b.jpg at v1
        let owner_v1 = owner_v0.with_encryption_index(1).expect("v1");
        let b_v1 = encrypt_object(
            &owner_v1,
            b"photos/b.jpg",
            ContentType::ImageJpeg,
            b"post-revoke",
        )
        .expect("enc b");

        // Alice cannot decrypt K1
        let alice_k1 = decrypt_keyring_as_reader(
            &k1,
            &alice,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            1,
            h1.scope_hash,
            authority.address(),
            Address::default(),
        );
        assert_eq!(alice_k1.err(), Some(ShareError::ReaderNotFound));

        // Even with raw ciphertext of b_v1, Alice's old K0 key fails with UnknownEncryptionIndex
        let alice_read_v1 = decrypt_object(&alice_k0, b"photos/b.jpg", &b_v1.data);
        assert!(matches!(
            alice_read_v1,
            Err(PrivacyError::UnknownEncryptionIndex { index: 1 })
        ));

        // Bob decrypts K1 and decrypts BOTH v0 and v1 files
        let bob_k1 = decrypt_keyring_as_reader(
            &k1,
            &bob,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            1,
            h1.scope_hash,
            authority.address(),
            Address::default(),
        )
        .expect("bob k1");
        assert_eq!(
            decrypt_object(&bob_k1, b"photos/a.jpg", &a_v0.data).expect("v0"),
            b"pre-revoke"
        );
        assert_eq!(
            decrypt_object(&bob_k1, b"photos/b.jpg", &b_v1.data).expect("v1"),
            b"post-revoke"
        );

        // Owner at v1 (or v0!) reads both v0 and v1 dynamically
        assert_eq!(
            decrypt_object(&owner_v1, b"photos/a.jpg", &a_v0.data).expect("owner v0"),
            b"pre-revoke"
        );
        assert_eq!(
            decrypt_object(&owner_v0, b"photos/b.jpg", &b_v1.data).expect("owner v1"),
            b"post-revoke"
        );
    }

    // forward secrecy across tape_number and tape_rewind_count changes (rewind/renew/re-reserve)
    #[test]
    fn forward_secrecy_tape_reset() {
        let tape = Address::new_unique();
        let authority = kp(1);
        let alice = kp(10);
        let ek = enc_key();

        let k_gen0 = build_keyring(
            &authority,
            &ek,
            tape,
            42,
            0,
            0,
            b"photos",
            true,
            &[rk_of(&alice)],
        )
        .expect("k0");
        let h0 = KeyringHeader::unpack(&k_gen0).expect("h0");
        let alice_old = decrypt_keyring_as_reader(
            &k_gen0,
            &alice,
            tape,
            42,
            0,
            0,
            h0.scope_hash,
            authority.address(),
            Address::default(),
        )
        .expect("alice old");

        // After rewind (rewind_count 0 -> 1, encryption_index resets to 0)
        let owner_rewound =
            ReadKey::from_encryption_key(&ek, tape, 42, 1, 0).expect("rewound");
        let post_rewind = encrypt_object(
            &owner_rewound,
            b"photos/a.jpg",
            ContentType::ImageJpeg,
            b"after rewind",
        )
        .expect("enc");
        assert!(matches!(
            decrypt_object(&alice_old, b"photos/a.jpg", &post_rewind.data),
            Err(PrivacyError::Object(crate::object::errors::ObjectError::WrongKey))
        ));

        // After close + re-reserve (tape_number 42 -> 43, rewind_count 0, encryption_index 0)
        let owner_new_num =
            ReadKey::from_encryption_key(&ek, tape, 43, 0, 0).expect("re-reserved");
        let post_rereserve = encrypt_object(
            &owner_new_num,
            b"photos/a.jpg",
            ContentType::ImageJpeg,
            b"after close",
        )
        .expect("enc");
        assert!(matches!(
            decrypt_object(&alice_old, b"photos/a.jpg", &post_rereserve.data),
            Err(PrivacyError::Object(crate::object::errors::ObjectError::WrongKey))
        ));

        // Old keyring is also rejected when decrypted against new rewind_count or tape_number
        assert_eq!(
            decrypt_keyring_as_reader(
                &k_gen0,
                &alice,
                tape,
                42,
                1,
                0,
                h0.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::WrongTapeRewindCount)
        );
        assert_eq!(
            decrypt_keyring_as_reader(
                &k_gen0,
                &alice,
                tape,
                43,
                0,
                0,
                h0.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::WrongTapeNumber)
        );
    }

    // owner can decrypt keyring via owner-encrypted keyring key
    #[test]
    fn owner_decrypt() {
        let tape = Address::new_unique();
        let delegate = kp(2);
        let alice = kp(10);
        let bob = kp(11);
        let ek = enc_key();

        let keyring = build_keyring(
            &delegate,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            2,
            b"taxes/2025/",
            true,
            &[rk_of(&bob), rk_of(&alice)],
        )
        .expect("build");

        let info = decrypt_keyring_as_owner(&keyring, &ek, tape, TAPE_NUM, TAPE_REWIND)
            .expect("owner decrypt");
        assert_eq!(info.plain_path, b"taxes/2025");
        assert!(info.is_folder);
        assert!(info.encrypted_scope.ends_with('/'));
        assert_eq!(info.encryption_index, 2);
        assert_eq!(info.signer, delegate.address());
        assert_eq!(info.readers.len(), 2);
        assert!(info.readers.contains(&alice.address()));
        assert!(info.readers.contains(&bob.address()));

        // Wrong encryption key cannot decrypt owner-encrypted keyring key
        let wrong_ek = EncryptionKey::new([0x99; ENCRYPTION_KEY_BYTES]);
        assert_eq!(
            decrypt_keyring_as_owner(&keyring, &wrong_ek, tape, TAPE_NUM, TAPE_REWIND)
                .err(),
            Some(ShareError::DecryptionFailed)
        );
    }

    // wrong signer, wrong tape, wrong version, wrong scope, tampered bytes,
    // truncated bytes, and trailing bytes are all rejected
    #[test]
    fn tamper_and_validation_checks() {
        let tape = Address::new_unique();
        let authority = kp(1);
        let stranger = kp(99);
        let alice = kp(10);
        let ek = enc_key();

        let keyring = build_keyring(
            &authority,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            1,
            b"docs/secret.pdf",
            false,
            &[rk_of(&alice)],
        )
        .expect("build");
        let hdr = KeyringHeader::unpack(&keyring).expect("hdr");

        // Wrong tape
        assert_eq!(
            decrypt_keyring_as_reader(
                &keyring,
                &alice,
                Address::new_unique(),
                TAPE_NUM,
                TAPE_REWIND,
                1,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::WrongTape)
        );

        // Wrong encryption index
        assert_eq!(
            decrypt_keyring_as_reader(
                &keyring,
                &alice,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                2,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::WrongEncryptionIndex)
        );

        // Wrong scope hash
        assert_eq!(
            decrypt_keyring_as_reader(
                &keyring,
                &alice,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                1,
                hash(b"wrong"),
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::ScopeMismatch)
        );

        // Stranger signer
        let forged = build_keyring(
            &stranger,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            1,
            b"docs/secret.pdf",
            false,
            &[rk_of(&alice)],
        )
        .expect("forged");
        assert_eq!(
            decrypt_keyring_as_reader(
                &forged,
                &alice,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                1,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::SignerNotOperator)
        );

        // Flipping any single byte anywhere fails decryption
        for at in 0..keyring.len() {
            let mut altered = keyring.clone();
            altered[at] ^= 0x01;
            let res = decrypt_keyring_as_reader(
                &altered,
                &alice,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                1,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            );
            assert!(res.is_err(), "flipped byte {at} should fail");
        }

        // Truncated keyring fails
        for cut in [0, 7, KEYRING_HEADER_BYTES - 1, keyring.len() - 1] {
            let res = decrypt_keyring_as_reader(
                &keyring[..cut],
                &alice,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                1,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            );
            assert_eq!(res.err(), Some(ShareError::Truncated), "cut {cut}");
        }

        // Trailing byte fails
        let mut padded = keyring.clone();
        padded.push(0);
        assert_eq!(
            decrypt_keyring_as_reader(
                &padded,
                &alice,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                1,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::TrailingBytes)
        );
    }

    // invalid scopes (empty, root slash, file ending with slash) are refused
    #[test]
    fn invalid_scopes_refused() {
        let tape = Address::new_unique();
        let authority = kp(1);
        let alice = kp(10);
        let ek = enc_key();

        for (path, is_folder) in [
            (&b""[..], false),
            (&b""[..], true),
            (&b"/"[..], false),
            (&b"/"[..], true),
            (&b"photos/"[..], false),
            (&b"photos//"[..], true),
        ] {
            let err = build_keyring(
                &authority,
                &ek,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                path,
                is_folder,
                &[rk_of(&alice)],
            )
            .err();
            assert_eq!(err, Some(ShareError::InvalidScope));
        }
    }

    // scales cleanly to >100 readers (sorted, deduplicated, binary-searchable)
    #[test]
    fn many_readers() {
        let tape = Address::new_unique();
        let authority = kp(1);
        let ek = enc_key();

        let readers: Vec<SigningKey> = (0u16..150).map(kp_u16).collect();
        let mut reader_keys: Vec<ReaderEncryptionKey> =
            readers.iter().map(ReaderEncryptionKey::from_signing_key).collect();
        // include a duplicate to confirm deduplication
        reader_keys.push(ReaderEncryptionKey::from_signing_key(&readers[42]));

        let keyring = build_keyring(
            &authority,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            3,
            b"shared",
            true,
            &reader_keys,
        )
        .expect("build 150-reader keyring");
        let hdr = KeyringHeader::unpack(&keyring).expect("hdr");

        let info = decrypt_keyring_as_owner(&keyring, &ek, tape, TAPE_NUM, TAPE_REWIND)
            .expect("owner decrypt");
        assert_eq!(info.readers.len(), 150);

        for idx in [0, 42, 75, 149] {
            let rk = decrypt_keyring_as_reader(
                &keyring,
                &readers[idx],
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                3,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .expect("reader decrypt");
            assert_eq!(rk.plain_path(), b"shared");
            assert_eq!(rk.encryption_index(), 3);
        }

        // Non-member fails with ReaderNotFound
        let outsider = kp_u16(999);
        assert_eq!(
            decrypt_keyring_as_reader(
                &keyring,
                &outsider,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                3,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::ReaderNotFound)
        );
    }

    // legacy key_alg = 1 is rejected, and corrupted ML-KEM / X25519 lock components
    // or invalid ML-KEM encapsulation keys fail cleanly
    #[test]
    fn hybrid_pq_security_checks() {
        let tape = Address::new_unique();
        let authority = kp(1);
        let alice = kp(10);
        let bob = kp(11);
        let ek = enc_key();

        let keyring = build_keyring(
            &authority,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            0,
            b"photos/",
            true,
            &[rk_of(&alice)],
        )
        .expect("build");
        let hdr = KeyringHeader::unpack(&keyring).expect("hdr");

        // Offset of first entry's key_alg byte
        let entry_alg_at = KEYRING_HEADER_BYTES + OWNER_ENCRYPTED_KEYRING_KEY_BYTES + 4 + ADDRESS_BYTES;
        let entry_lock_at = entry_alg_at + 1 + 2;
        let sig_at = keyring.len() - KEYRING_SIGNATURE_BYTES;

        assert_eq!(keyring[entry_alg_at], KEY_ALG_MLKEM768_X25519_HYBRID);

        // Helper to re-sign a mutated keyring with authority so we exercise lock/alg validation
        let resign = |mut buf: Vec<u8>| -> Vec<u8> {
            let sig = sign_keyring_payload(&authority, SignatureScheme::Ed25519, &buf[..sig_at])
                .expect("resign");
            buf[sig_at..].copy_from_slice(&sig);
            buf
        };

        // 1. Legacy key_alg == 1 is rejected with BadKeyAlg { alg: 1 }
        let mut legacy = keyring.clone();
        legacy[entry_alg_at] = 1;
        let legacy = resign(legacy);
        assert_eq!(
            decrypt_keyring_as_reader(
                &legacy,
                &alice,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::BadKeyAlg { alg: 1 })
        );

        // 2. Corrupted ML-KEM ciphertext inside validly-signed keyring fails decryption
        let mut bad_mlkem = keyring.clone();
        bad_mlkem[entry_lock_at] ^= 0x01;
        let bad_mlkem = resign(bad_mlkem);
        assert_eq!(
            decrypt_keyring_as_reader(
                &bad_mlkem,
                &alice,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::DecryptionFailed)
        );

        // 3. Corrupted X25519 ephemeral pk inside validly-signed keyring fails decryption
        let mut bad_x25519 = keyring.clone();
        bad_x25519[entry_lock_at + crate::share::lock::MLKEM768_CT_BYTES] ^= 0x01;
        let bad_x25519 = resign(bad_x25519);
        assert_eq!(
            decrypt_keyring_as_reader(
                &bad_x25519,
                &alice,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::DecryptionFailed)
        );

        // 4. Mismatched reader ML-KEM EK fails decryption
        let mismatched = ReaderEncryptionKey {
            reader: alice.address(),
            ml_kem_ek: reader_mlkem_encapsulation_key(&bob),
            x25519_pk: reader_x25519_public_key(&alice),
        };
        let mismatched_kr = build_keyring(
            &authority,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            0,
            b"photos/",
            true,
            &[mismatched],
        )
        .expect("build mismatched");
        assert_eq!(
            decrypt_keyring_as_reader(
                &mismatched_kr,
                &alice,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::DecryptionFailed)
        );

        // 5. Mismatched reader X25519 pk fails decryption
        let mismatched_x25519 = ReaderEncryptionKey {
            reader: alice.address(),
            ml_kem_ek: reader_mlkem_encapsulation_key(&alice),
            x25519_pk: reader_x25519_public_key(&bob),
        };
        let mismatched_x25519_kr = build_keyring(
            &authority,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            0,
            b"photos/",
            true,
            &[mismatched_x25519],
        )
        .expect("build mismatched x25519");
        assert_eq!(
            decrypt_keyring_as_reader(
                &mismatched_x25519_kr,
                &alice,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::DecryptionFailed)
        );

        // 6. Invalid ML-KEM EK rejected at build_keyring
        let mut bad_ek = reader_mlkem_encapsulation_key(&alice);
        bad_ek[0] = 0x01;
        bad_ek[1] = (bad_ek[1] & 0xf0) | 0x0d;
        let invalid_rk = ReaderEncryptionKey {
            reader: alice.address(),
            ml_kem_ek: bad_ek,
            x25519_pk: reader_x25519_public_key(&alice),
        };
        assert_eq!(
            build_keyring(
                &authority,
                &ek,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                b"photos/",
                true,
                &[invalid_rk],
            )
            .err(),
            Some(ShareError::InvalidReaderKey)
        );
    }

    // all four operator/reader signature scheme combinations round-trip cleanly
    #[test]
    fn all_four_scheme_combinations() {
        let schemes = [SignatureScheme::Ed25519, SignatureScheme::MlDsa44];
        let tape = Address::new_unique();
        let ek = enc_key();

        let owner_v0 =
            ReadKey::from_encryption_key(&ek, tape, TAPE_NUM, TAPE_REWIND, 0).expect("owner");
        let obj = encrypt_object(&owner_v0, b"photos/a.jpg", ContentType::ImageJpeg, b"hello pq")
            .expect("encrypt object");

        for op_scheme in schemes {
            for reader_scheme in schemes {
                let operator = key_for(op_scheme, 1);
                let reader = key_for(reader_scheme, 10);

                // Parse reader key via packed hybrid bytes to exercise the PDA path too
                let packed = reader_hybrid_public_key(&reader);
                let reader_key =
                    ReaderEncryptionKey::from_hybrid_bytes(reader.address(), &packed)
                        .expect("from hybrid bytes");
                assert_eq!(reader_key, rk_of(&reader));

                let keyring = build_keyring(
                    &operator,
                    &ek,
                    tape,
                    TAPE_NUM,
                    TAPE_REWIND,
                    0,
                    b"photos/",
                    true,
                    &[reader_key],
                )
                .expect("build keyring");

                let hdr = KeyringHeader::unpack(&keyring).expect("unpack header");
                assert_eq!(hdr.sig_alg, sig_alg_for_scheme(op_scheme));
                assert_eq!(hdr.signer, operator.address());

                let rk = decrypt_keyring_as_reader(
                    &keyring,
                    &reader,
                    tape,
                    TAPE_NUM,
                    TAPE_REWIND,
                    0,
                    hdr.scope_hash,
                    operator.address(),
                    Address::default(),
                )
                .expect("decrypt as reader");

                assert!(rk.is_folder());
                assert_eq!(rk.plain_path(), b"photos");
                assert_eq!(
                    rk.decrypt_name(obj.name.as_bytes()).expect("decrypt name"),
                    b"photos/a.jpg"
                );
                assert_eq!(
                    decrypt_object(&rk, b"photos/a.jpg", &obj.data).expect("decrypt object"),
                    b"hello pq"
                );

                let owner_info =
                    decrypt_keyring_as_owner(&keyring, &ek, tape, TAPE_NUM, TAPE_REWIND)
                        .expect("decrypt as owner");
                assert_eq!(owner_info.signer, operator.address());
                assert_eq!(owner_info.readers, vec![reader.address()]);
                assert_eq!(owner_info.plain_path, b"photos");
            }
        }
    }

    // one ML-DSA-44 signed keyring serves both Ed25519 and ML-DSA-44 readers together
    #[test]
    fn mixed_readers_with_ml_dsa_operator() {
        let tape = Address::new_unique();
        let authority = kp(1);
        let pq_delegate = pq_kp(2);
        let ed_reader = kp(10);
        let pq_reader = pq_kp(11);
        let ek = enc_key();

        let keyring = build_keyring(
            &pq_delegate,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            1,
            b"shared/report.txt",
            false,
            &[rk_of(&pq_reader), rk_of(&ed_reader)],
        )
        .expect("build mixed keyring");
        let hdr = KeyringHeader::unpack(&keyring).expect("hdr");
        assert_eq!(hdr.sig_alg, SIG_ALG_ML_DSA_44);
        assert_eq!(hdr.signer, pq_delegate.address());

        for reader in [&ed_reader, &pq_reader] {
            let rk = decrypt_keyring_as_reader(
                &keyring,
                reader,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                1,
                hdr.scope_hash,
                authority.address(),
                pq_delegate.address(),
            )
            .expect("reader decrypt");
            assert!(!rk.is_folder());
            assert_eq!(rk.plain_path(), b"shared/report.txt");
            assert_eq!(rk.encryption_index(), 1);
        }
    }

    // tampering with ML-DSA-44 signed keyrings (signature, signer, lock, aad, framing) is rejected
    #[test]
    fn ml_dsa_44_tamper_and_validation_checks() {
        let tape = Address::new_unique();
        let authority = pq_kp(1);
        let stranger = pq_kp(99);
        let reader = pq_kp(10);
        let ek = enc_key();

        let keyring = build_keyring(
            &authority,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            0,
            b"vault/doc.pdf",
            false,
            &[rk_of(&reader)],
        )
        .expect("build pq keyring");
        let hdr = KeyringHeader::unpack(&keyring).expect("hdr");
        assert_eq!(hdr.sig_alg, SIG_ALG_ML_DSA_44);

        let sig_at = keyring.len() - KEYRING_ML_DSA_44_SIGNATURE_BYTES;
        let entry_alg_at =
            KEYRING_HEADER_BYTES + OWNER_ENCRYPTED_KEYRING_KEY_BYTES + 4 + ADDRESS_BYTES;
        let entry_lock_at = entry_alg_at + 1 + 2;

        // Tamper signature bump, inline pubkey, and raw signature bytes
        for pos in [
            sig_at,
            sig_at + ML_DSA_44_BUMP_LEN,
            sig_at + ML_DSA_44_BUMP_LEN + ML_DSA_44_PUBKEY_LEN - 1,
            sig_at + ML_DSA_44_BUMP_LEN + ML_DSA_44_PUBKEY_LEN,
            keyring.len() - 1,
        ] {
            let mut altered = keyring.clone();
            altered[pos] ^= 0x01;
            let err = decrypt_keyring_as_reader(
                &altered,
                &reader,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err();
            assert_eq!(err, Some(ShareError::BadSignature), "pos {pos}");

            let owner_err =
                decrypt_keyring_as_owner(&altered, &ek, tape, TAPE_NUM, TAPE_REWIND).err();
            assert_eq!(owner_err, Some(ShareError::BadSignature), "owner pos {pos}");
        }

        // Tamper payload bytes (header signer, lock, scope) without re-signing
        for pos in [12, 92, entry_alg_at, entry_lock_at, sig_at - 1] {
            let mut altered = keyring.clone();
            altered[pos] ^= 0x01;
            let res = decrypt_keyring_as_reader(
                &altered,
                &reader,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            );
            assert!(res.is_err(), "payload pos {pos}");
        }

        // Unauthorized ML-DSA-44 signer is rejected as SignerNotOperator
        let forged = build_keyring(
            &stranger,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            0,
            b"vault/doc.pdf",
            false,
            &[rk_of(&reader)],
        )
        .expect("forged");
        assert_eq!(
            decrypt_keyring_as_reader(
                &forged,
                &reader,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::SignerNotOperator)
        );

        // Truncated or padded ML-DSA-44 signature fails cleanly
        assert_eq!(
            decrypt_keyring_as_reader(
                &keyring[..keyring.len() - 1],
                &reader,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::Truncated)
        );
        let mut padded = keyring.clone();
        padded.push(0);
        assert_eq!(
            decrypt_keyring_as_reader(
                &padded,
                &reader,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::TrailingBytes)
        );

        // Re-signed tampering of lock fails decryption
        let mut bad_lock = keyring.clone();
        bad_lock[entry_lock_at] ^= 0x01;
        let new_sig = sign_keyring_payload(&authority, SignatureScheme::MlDsa44, &bad_lock[..sig_at])
            .expect("resign pq");
        bad_lock[sig_at..].copy_from_slice(&new_sig);
        assert_eq!(
            decrypt_keyring_as_reader(
                &bad_lock,
                &reader,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::DecryptionFailed)
        );

        // Unsupported sig_alg tags rejected by KeyringHeader::unpack
        for bad_sig_alg in [0u8, 3u8, 255u8] {
            let mut raw = hdr.pack();
            raw[9] = bad_sig_alg;
            assert_eq!(
                KeyringHeader::unpack(&raw).err(),
                Some(ShareError::BadSigAlg { alg: bad_sig_alg })
            );
        }

        // Scheme confusion: ML-DSA-44 signer PDA paired with SIG_ALG_ED25519 is rejected
        let ed_authority = kp(5);
        let mut confused_ed = build_keyring(
            &ed_authority,
            &ek,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            0,
            b"vault/doc.pdf",
            false,
            &[rk_of(&reader)],
        )
        .expect("ed keyring");
        // Overwrite signer with off-curve ML-DSA-44 address while keeping SIG_ALG_ED25519
        confused_ed[92..124].copy_from_slice(authority.address().as_bytes());
        assert_eq!(
            decrypt_keyring_as_reader(
                &confused_ed,
                &reader,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::BadSignature)
        );

        // Scheme confusion: Ed25519 address paired with SIG_ALG_ML_DSA_44 is rejected
        let mut confused_pq = keyring.clone();
        confused_pq[92..124].copy_from_slice(ed_authority.address().as_bytes());
        assert_eq!(
            decrypt_keyring_as_reader(
                &confused_pq,
                &reader,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                hdr.scope_hash,
                ed_authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::BadSignature)
        );
    }

    // legacy KEY_ALG = 2 entries remain decryptable by Ed25519 readers and rejected by ML-DSA-44 readers
    #[test]
    fn legacy_key_alg_2_backwards_compatibility() {
        let tape = Address::new_unique();
        let authority = kp(1);
        let ed_reader = kp(10);
        let pq_reader = pq_kp(11);
        let ek = enc_key();

        let keyring_key = Zeroizing::new([0x7Au8; KEYRING_KEY_BYTES]);
        let owner_nonce = [0x11u8; LOCK_NONCE_BYTES];
        let scope_nonce = [0x22u8; LOCK_NONCE_BYTES];

        let names_top = ek.names_top_key(&tape).expect("names");
        let (normalized_path, encrypted_scope, scope_hash) =
            encrypt_scope(&names_top, b"legacy/file.txt", false).expect("scope");
        let content_key = *ek
            .content_top_key(&tape, TAPE_NUM, TAPE_REWIND, 0)
            .expect("top")
            .file_key(&normalized_path)
            .expect("file key")
            .as_bytes();

        let header = KeyringHeader {
            keyring_version: KEYRING_VERSION,
            sig_alg: SIG_ALG_ED25519,
            encryption_index: 0,
            tape,
            tape_number: TAPE_NUM,
            tape_rewind_count: TAPE_REWIND,
            scope_hash,
            signer: authority.address(),
        };
        let header_bytes = header.pack();
        let owner_key = ek.keyring_owner_key(&tape).expect("owner key");
        let owner_encrypted =
            encrypt_owner_keyring_key(&owner_key, &keyring_key, &owner_nonce, &header_bytes)
                .expect("owner enc");
        let scope_plain = encode_scope_info(
            &normalized_path,
            encrypted_scope.as_bytes(),
            None,
            &[content_key],
        )
        .expect("scope plain");
        let scope_ct =
            encrypt_scope_info(&keyring_key, &scope_nonce, &header_bytes, &scope_plain)
                .expect("scope ct");

        let ed_kp = ed_reader.as_ed25519().expect("ed25519");
        let ed_aad = entry_aad(
            &header_bytes,
            &ed_reader.address(),
            KEY_ALG_MLKEM768_X25519_AES256GCM,
        );
        let ed_lock = encrypt_key_legacy_ed25519(
            &keyring_key,
            &ed_kp.pubkey(),
            &reader_mlkem_encapsulation_key(&ed_reader),
            &ed_aad,
            LockSecret::try_new().expect("secret"),
        )
        .expect("legacy lock");

        // Build a sorted two-entry legacy keyring (Ed25519 + ML-DSA-44 with legacy alg 2)
        let mut entries: Vec<(Address, [u8; LOCK_BYTES])> = vec![
            (ed_reader.address(), ed_lock),
            (pq_reader.address(), [0xCCu8; LOCK_BYTES]),
        ];
        entries.sort_unstable_by_key(|(addr, _)| addr.to_bytes());

        let mut buf = Vec::new();
        buf.extend_from_slice(&header_bytes);
        buf.extend_from_slice(&owner_encrypted);
        buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for (addr, lock) in entries {
            buf.extend_from_slice(addr.as_bytes());
            buf.push(KEY_ALG_MLKEM768_X25519_AES256GCM);
            buf.extend_from_slice(&(lock.len() as u16).to_le_bytes());
            buf.extend_from_slice(&lock);
        }
        buf.extend_from_slice(&(scope_ct.len() as u32).to_le_bytes());
        buf.extend_from_slice(&scope_ct);
        let sig = sign_keyring_payload(&authority, SignatureScheme::Ed25519, &buf).expect("sign");
        buf.extend_from_slice(&sig);

        // Ed25519 reader decrypts the legacy KEY_ALG = 2 entry cleanly
        let rk = decrypt_keyring_as_reader(
            &buf,
            &ed_reader,
            tape,
            TAPE_NUM,
            TAPE_REWIND,
            0,
            scope_hash,
            authority.address(),
            Address::default(),
        )
        .expect("ed25519 decrypt legacy");
        assert_eq!(rk.plain_path(), b"legacy/file.txt");

        // ML-DSA-44 reader rejects KEY_ALG = 2 with BadKeyAlg
        assert_eq!(
            decrypt_keyring_as_reader(
                &buf,
                &pq_reader,
                tape,
                TAPE_NUM,
                TAPE_REWIND,
                0,
                scope_hash,
                authority.address(),
                Address::default(),
            )
            .err(),
            Some(ShareError::BadKeyAlg {
                alg: KEY_ALG_MLKEM768_X25519_AES256GCM
            })
        );
    }
}
