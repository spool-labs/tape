//! Owner-signed token that lets one reader fetch private tracks on a tape

use core::mem::size_of;

use bytemuck::{Pod, Zeroable};
use tape_crypto::address::Address;
use tape_crypto::ed25519::consts::ED25519_SIG_LEN;
use tape_crypto::ed25519::sig_verify;
#[cfg(not(target_os = "solana"))]
use tape_crypto::ed25519::{Keypair, Signature};
use tape_crypto::hash::{hash, Hash, HASH_BYTES};

use crate::track::types::KeyKind;
use crate::types::tls::NetworkTlsPubkey;

/// The signature covers this domain tag, ahead of the token fields
pub const SHARE_V1: &[u8; 8] = b"SHARE_V1";

/// The reader's per-request signature covers this domain tag
pub const READ_V1: &[u8; 7] = b"READ_V1";

/// A read request may expire at most this many seconds after now
pub const MAX_READ_REQUEST_TTL: i64 = 300;

/// Separates the read request's fields; no field may contain it
#[cfg(not(target_os = "solana"))]
const READ_FIELD_SEPARATOR: u8 = 0x00;

/// A token with this `key_hash` opens every track on the tape
pub const ALL_TRACKS: Hash = Hash([0u8; HASH_BYTES]);

/// A folder path ends with this byte
pub const FOLDER_END: u8 = b'/';

/// The signature covers the domain tag and every field ahead of it
pub const SHARE_MESSAGE_BYTES: usize = SHARE_V1.len() + size_of::<ShareToken>() - ED25519_SIG_LEN;

/// Share token bound to one reader identity, one `key_hash`, and one tape nonce
#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Pod, Zeroable)]
pub struct ShareToken {
    pub tape: Address,
    pub key_hash: Hash,
    pub reader: NetworkTlsPubkey,
    pub signer: Address,
    pub nonce: Hash,
    pub expiry: i64,
    pub signature: [u8; ED25519_SIG_LEN],
}

/// A node checks a token against this tape state and connection
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShareContext {
    pub tape: Address,
    pub tape_authority: Address,
    pub tape_delegate: Address,
    pub nonce: Hash,
    pub key_hash: Hash,
    pub key_kind: Option<KeyKind>,
    pub reader: NetworkTlsPubkey,
    pub now: i64,
}

/// The reasons for refusing a share token
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShareError {
    WrongTape,
    SignerNotOperator,
    Revoked,
    Expired,
    WrongReader,
    WrongKey,
    WrongName,
    BadSignature,
    Malformed,
    RequestExpired,
    RequestTooFarAhead,
    RequestSignature,
}

impl ShareError {
    /// Short reason, safe to return to the caller
    pub fn reason(&self) -> &'static str {
        match self {
            ShareError::WrongTape => "share token is for another tape",
            ShareError::SignerNotOperator => "share token signer does not operate this tape",
            ShareError::Revoked => "share token was revoked",
            ShareError::Expired => "share token has expired",
            ShareError::WrongReader => "share token is for another reader",
            ShareError::WrongKey => "share token is for another track",
            ShareError::WrongName => "file name is for another track",
            ShareError::BadSignature => "share token signature is invalid",
            ShareError::Malformed => "share token is malformed",
            ShareError::RequestExpired => "read request has expired",
            ShareError::RequestTooFarAhead => "read request expiry is too far ahead",
            ShareError::RequestSignature => "read request signature is invalid",
        }
    }
}

impl ShareToken {
    /// Sign a token with the tape's authority or delegate key
    #[cfg(not(target_os = "solana"))]
    pub fn issue(
        signer: &Keypair,
        tape: Address,
        key_hash: Hash,
        reader: NetworkTlsPubkey,
        nonce: Hash,
        expiry: i64,
    ) -> Self {
        let mut token = Self {
            tape,
            key_hash,
            reader,
            signer: signer.pubkey().address(),
            nonce,
            expiry,
            signature: [0u8; ED25519_SIG_LEN],
        };

        token.signature = signer.sign(&token.signing_message()).to_bytes();
        token
    }

    /// The signer signs these bytes and the verifier rebuilds them
    pub fn signing_message(&self) -> [u8; SHARE_MESSAGE_BYTES] {
        let fields = &bytemuck::bytes_of(self)[..size_of::<ShareToken>() - ED25519_SIG_LEN];

        let mut out = [0u8; SHARE_MESSAGE_BYTES];
        out[..SHARE_V1.len()].copy_from_slice(SHARE_V1);
        out[SHARE_V1.len()..].copy_from_slice(fields);
        out
    }

    /// Verify the token against the tape, connection and presented file name before a node serves a private track
    pub fn verify(&self, context: &ShareContext, name: Option<&[u8]>) -> Result<(), ShareError> {
        if self.tape != context.tape {
            return Err(ShareError::WrongTape);
        }

        let is_operator = self.signer == context.tape_authority
            || (context.tape_delegate != Address::default()
                && self.signer == context.tape_delegate);
        if !is_operator {
            return Err(ShareError::SignerNotOperator);
        }

        if self.nonce != context.nonce {
            return Err(ShareError::Revoked);
        }

        if self.expiry <= context.now {
            return Err(ShareError::Expired);
        }

        if self.reader != context.reader {
            return Err(ShareError::WrongReader);
        }

        self.verify_key_hash(context, name)?;

        sig_verify(&self.signer.to_bytes(), &self.signature, &self.signing_message())
            .map_err(|_| ShareError::BadSignature)
    }

    /// Check that the token opens a leaf, by the leaf's own `key_hash` or by the path of the named file
    fn verify_key_hash(&self, context: &ShareContext, name: Option<&[u8]>) -> Result<(), ShareError> {
        if self.key_hash == ALL_TRACKS {
            return Ok(());
        }

        // A `Value` or `System` leaf, and a leaf with `key_kind` 0, takes a whole-tape token
        if !matches!(context.key_kind, Some(KeyKind::Name | KeyKind::Chunk)) {
            return Err(ShareError::WrongKey);
        }

        if self.key_hash == context.key_hash {
            return Ok(());
        }

        let name = name.ok_or(ShareError::WrongKey)?;
        if context.key_hash != hash(name) {
            return Err(ShareError::WrongName);
        }
        if !is_path_covering(self.key_hash, name) {
            return Err(ShareError::WrongKey);
        }

        Ok(())
    }

    /// Serialize for the wire
    pub fn pack(&self) -> [u8; size_of::<ShareToken>()] {
        let mut out = [0u8; size_of::<ShareToken>()];
        out.copy_from_slice(bytemuck::bytes_of(self));
        out
    }

    /// Parse from the wire
    pub fn unpack(bytes: &[u8]) -> Result<Self, ShareError> {
        bytemuck::try_pod_read_unaligned(bytes).map_err(|_| ShareError::Malformed)
    }
}

/// A request signed by the token's reader, binding the reader key to one call
#[cfg(not(target_os = "solana"))]
pub struct ReadRequest {
    pub method: String,
    pub path: String,
    pub expiry: i64,
}

#[cfg(not(target_os = "solana"))]
impl ReadRequest {
    /// Bind one method, path, and expiry into a request for the reader to sign
    pub fn new(method: &str, path: &str, expiry: i64) -> Self {
        Self {
            method: method.to_ascii_uppercase(),
            path: path.to_string(),
            expiry,
        }
    }

    /// The reader signs these bytes and the verifier rebuilds them
    pub fn signing_message(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(
            READ_V1.len() + self.method.len() + self.path.len() + 2 + size_of::<i64>(),
        );

        out.extend_from_slice(READ_V1);
        out.extend_from_slice(self.method.as_bytes());
        out.push(READ_FIELD_SEPARATOR);
        out.extend_from_slice(self.path.as_bytes());
        out.push(READ_FIELD_SEPARATOR);
        out.extend_from_slice(&self.expiry.to_le_bytes());

        out
    }

    /// Sign one call with the token's reader key
    pub fn sign(keypair: &Keypair, method: &str, path: &str, expiry: i64) -> Signature {
        keypair.sign(&Self::new(method, path, expiry).signing_message())
    }

    /// Check a presented request against the token's reader and the local clock
    pub fn verify(
        reader: &NetworkTlsPubkey,
        method: &str,
        path: &str,
        expiry: i64,
        signature: &Signature,
        now: i64,
    ) -> Result<(), ShareError> {
        if expiry <= now {
            return Err(ShareError::RequestExpired);
        }

        if expiry > now.saturating_add(MAX_READ_REQUEST_TTL) {
            return Err(ShareError::RequestTooFarAhead);
        }

        let message = Self::new(method, path, expiry).signing_message();
        sig_verify(reader.as_bytes(), &signature.to_bytes(), &message)
            .map_err(|_| ShareError::RequestSignature)
    }
}

/// Whether a path covers a file: the path is the file's stored name or a folder above it
pub fn is_path_covering(path_key: Hash, name: &[u8]) -> bool {
    if path_key == hash(name) {
        return true;
    }

    for (position, byte) in name.iter().enumerate() {
        if *byte == FOLDER_END && path_key == hash(&name[..=position]) {
            return true;
        }
    }

    false
}

/// Current unix time in seconds; token expiry is judged by the local clock
#[cfg(not(target_os = "solana"))]
pub fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    use rand::rngs::OsRng;

    const EXPIRY: i64 = 1_800_000_000;
    const REQUEST_PATH: &str = "/object/abc";

    fn context(token: &ShareToken) -> ShareContext {
        ShareContext {
            tape: token.tape,
            tape_authority: token.signer,
            tape_delegate: Address::default(),
            nonce: token.nonce,
            key_hash: token.key_hash,
            key_kind: Some(KeyKind::Name),
            reader: token.reader,
            now: token.expiry - 1,
        }
    }

    fn request() -> (Keypair, NetworkTlsPubkey, Signature) {
        let reader = Keypair::new(&mut OsRng);
        let pubkey = NetworkTlsPubkey::new(reader.pubkey().to_bytes());
        let signature = ReadRequest::sign(&reader, "GET", REQUEST_PATH, EXPIRY);

        (reader, pubkey, signature)
    }

    fn sample(key_hash: Hash) -> ShareToken {
        ShareToken::issue(
            &Keypair::new(&mut OsRng),
            Address::new_unique(),
            key_hash,
            NetworkTlsPubkey::new([0x13; 32]),
            Hash([0x07; 32]),
            EXPIRY,
        )
    }

    fn verify_named(token: &ShareToken, key_hash: Hash, name: &[u8]) -> Result<(), ShareError> {
        let mut context = context(token);
        context.key_hash = key_hash;

        token.verify(&context, Some(name))
    }

    fn chunk_context(token: &ShareToken, file_key_hash: Hash) -> ShareContext {
        let mut context = context(token);
        context.key_hash = file_key_hash;
        context.key_kind = Some(KeyKind::Chunk);

        context
    }

    // a freshly issued token passes every check
    #[test]
    fn accepts_valid() {
        let token = sample(Hash([0x42; 32]));

        assert_eq!(token.verify(&context(&token), None), Ok(()));
    }

    // a token round-trips through its packed form
    #[test]
    fn pack_roundtrip() {
        let token = sample(Hash([0x42; 32]));

        assert_eq!(ShareToken::unpack(&token.pack()), Ok(token));
        assert_eq!(token.pack().len(), 232);
    }

    // the delegate can sign tokens too
    #[test]
    fn accepts_delegate() {
        let token = sample(Hash([0x42; 32]));
        let mut context = context(&token);
        context.tape_authority = Address::new_unique();
        context.tape_delegate = token.signer;

        assert_eq!(token.verify(&context, None), Ok(()));
    }

    // advancing the tape's nonce revokes outstanding tokens
    #[test]
    fn revoked() {
        let token = sample(Hash([0x42; 32]));
        let mut context = context(&token);
        context.nonce = Hash([0x08; 32]);

        assert_eq!(token.verify(&context, None), Err(ShareError::Revoked));
    }

    // an expired token is refused
    #[test]
    fn expired() {
        let token = sample(Hash([0x42; 32]));
        let mut context = context(&token);
        context.now = token.expiry;

        assert_eq!(token.verify(&context, None), Err(ShareError::Expired));
    }

    // a token is refused for any other reader
    #[test]
    fn wrong_reader() {
        let token = sample(Hash([0x42; 32]));
        let mut context = context(&token);
        context.reader = NetworkTlsPubkey::new([0x99; 32]);

        assert_eq!(token.verify(&context, None), Err(ShareError::WrongReader));
    }

    // a token does not open a different track on the same tape
    #[test]
    fn wrong_key() {
        let token = sample(Hash([0x42; 32]));
        let mut context = context(&token);
        context.key_hash = Hash([0x01; 32]);

        assert_eq!(token.verify(&context, None), Err(ShareError::WrongKey));
    }

    // a signer who does not operate the tape is refused
    #[test]
    fn stranger_signature() {
        let token = sample(Hash([0x42; 32]));
        let mut context = context(&token);
        context.tape_authority = Address::new_unique();

        assert_eq!(token.verify(&context, None), Err(ShareError::SignerNotOperator));
    }

    // tampering with a signed field breaks the signature
    #[test]
    fn tampered_field() {
        let mut token = sample(Hash([0x42; 32]));
        let context = context(&token);
        token.expiry += 1;

        assert_eq!(token.verify(&context, None), Err(ShareError::BadSignature));
    }

    // an all-tracks token opens every track on its tape, whatever its `key_kind`
    #[test]
    fn all_tracks() {
        let token = sample(ALL_TRACKS);
        let key_kinds = [
            Some(KeyKind::Name),
            Some(KeyKind::Value),
            Some(KeyKind::Chunk),
            Some(KeyKind::System),
            None,
        ];

        for key_kind in key_kinds {
            let mut context = context(&token);
            context.key_hash = Hash([0x66; 32]);
            context.key_kind = key_kind;

            assert_eq!(token.verify(&context, None), Ok(()));
        }
    }

    // a token for the `key_hash` of a `Value` or `System` leaf, or of a leaf with `key_kind` 0, opens nothing
    #[test]
    fn unshared_kinds() {
        let name = b"photos/a.jpg";
        let file = sample(hash(name));
        let folder = sample(hash(b"photos/"));

        for key_kind in [Some(KeyKind::Value), Some(KeyKind::System), None] {
            let mut own = context(&file);
            own.key_kind = key_kind;
            assert_eq!(file.verify(&own, None), Err(ShareError::WrongKey));

            let mut named = context(&folder);
            named.key_hash = hash(name);
            named.key_kind = key_kind;
            assert_eq!(folder.verify(&named, Some(name)), Err(ShareError::WrongKey));
        }
    }

    // a token for a track's own `key_hash` opens it whether or not a name is presented
    #[test]
    fn own_key() {
        let key = hash(b"notes.txt");
        let token = sample(key);

        assert_eq!(token.verify(&context(&token), None), Ok(()));
        assert_eq!(verify_named(&token, key, b"other.txt"), Ok(()));
    }

    // a file token opens the file's own track and its chunk tracks with no name presented, and no other file
    #[test]
    fn file_token() {
        let name = b"photos/a.jpg";
        let other = b"photos/b.jpg";
        let token = sample(hash(name));

        assert_eq!(verify_named(&token, hash(name), name), Ok(()));
        assert_eq!(token.verify(&chunk_context(&token, hash(name)), None), Ok(()));
        assert_eq!(verify_named(&token, hash(other), other), Err(ShareError::WrongKey));
        assert_eq!(
            token.verify(&chunk_context(&token, hash(other)), None),
            Err(ShareError::WrongKey),
        );
    }

    // a folder token opens a file in the folder, a file in a subfolder and a chunk track
    #[test]
    fn folder_token() {
        let name = b"photos/a.jpg";
        let nested = b"photos/2024/b.jpg";
        let token = sample(hash(b"photos/"));

        assert_eq!(verify_named(&token, hash(name), name), Ok(()));
        assert_eq!(verify_named(&token, hash(nested), nested), Ok(()));
        assert_eq!(token.verify(&chunk_context(&token, hash(nested)), Some(nested)), Ok(()));
    }

    // a folder token stops at its slash, so `photos/` leaves `photos2/a` closed
    #[test]
    fn sibling_folder() {
        let name = b"photos2/a";
        let token = sample(hash(b"photos/"));

        assert_eq!(verify_named(&token, hash(name), name), Err(ShareError::WrongKey));
    }

    // a path with no closing slash is one file, so `photos` leaves `photos/a` closed
    #[test]
    fn slashless_path() {
        let name = b"photos/a";
        let token = sample(hash(b"photos"));

        assert_eq!(verify_named(&token, hash(name), name), Err(ShareError::WrongKey));
    }

    // a folder token opens nothing until the reader presents a name
    #[test]
    fn folder_unnamed() {
        let token = sample(hash(b"photos/"));
        let mut context = context(&token);
        context.key_hash = hash(b"photos/a.jpg");

        assert_eq!(token.verify(&context, None), Err(ShareError::WrongKey));
    }

    // a name the track was never written under is refused
    #[test]
    fn wrong_name() {
        let token = sample(hash(b"photos/"));

        let checked = verify_named(&token, hash(b"notes/b.txt"), b"photos/a.jpg");

        assert_eq!(checked, Err(ShareError::WrongName));
    }

    // an all-tracks token opens a track under any presented name
    #[test]
    fn all_tracks_named() {
        let token = sample(ALL_TRACKS);

        assert_eq!(verify_named(&token, Hash([0x66; 32]), b"photos/a.jpg"), Ok(()));
    }

    // a signed request passes at a clock inside its window
    #[test]
    fn signed_request() {
        let (_reader, pubkey, signature) = request();

        let checked = ReadRequest::verify(&pubkey, "GET", REQUEST_PATH, EXPIRY, &signature, EXPIRY - 10);

        assert_eq!(checked, Ok(()));
    }

    // the method is signed, so the same signature does not open another verb
    #[test]
    fn other_method() {
        let (_reader, pubkey, signature) = request();

        let checked = ReadRequest::verify(&pubkey, "HEAD", REQUEST_PATH, EXPIRY, &signature, EXPIRY - 10);

        assert_eq!(checked, Err(ShareError::RequestSignature));
    }

    // the path is signed, so the same signature does not open another object
    #[test]
    fn other_path() {
        let (_reader, pubkey, signature) = request();

        let checked = ReadRequest::verify(&pubkey, "GET", "/object/def", EXPIRY, &signature, EXPIRY - 10);

        assert_eq!(checked, Err(ShareError::RequestSignature));
    }

    // a request is refused from its expiry second on, matching the token's boundary
    #[test]
    fn stale_request() {
        let (_reader, pubkey, signature) = request();

        let checked = ReadRequest::verify(&pubkey, "GET", REQUEST_PATH, EXPIRY, &signature, EXPIRY);

        assert_eq!(checked, Err(ShareError::RequestExpired));
    }

    // an expiry further ahead than the window allows is refused
    #[test]
    fn distant_request() {
        let reader = Keypair::new(&mut OsRng);
        let pubkey = NetworkTlsPubkey::new(reader.pubkey().to_bytes());
        let expiry = EXPIRY + MAX_READ_REQUEST_TTL + 1;
        let signature = ReadRequest::sign(&reader, "GET", REQUEST_PATH, expiry);

        let checked = ReadRequest::verify(&pubkey, "GET", REQUEST_PATH, expiry, &signature, EXPIRY);

        assert_eq!(checked, Err(ShareError::RequestTooFarAhead));
    }

    // a request signed by any other key is refused
    #[test]
    fn other_reader() {
        let (_reader, _pubkey, signature) = request();
        let stranger = Keypair::new(&mut OsRng);
        let pubkey = NetworkTlsPubkey::new(stranger.pubkey().to_bytes());

        let checked = ReadRequest::verify(&pubkey, "GET", REQUEST_PATH, EXPIRY, &signature, EXPIRY - 10);

        assert_eq!(checked, Err(ShareError::RequestSignature));
    }

    // a lowercase method signs the same message as its uppercase form
    #[test]
    fn method_case() {
        let (reader, pubkey, signature) = request();
        let lowercase = ReadRequest::sign(&reader, "get", REQUEST_PATH, EXPIRY);

        assert_eq!(lowercase.to_bytes(), signature.to_bytes());

        let checked = ReadRequest::verify(&pubkey, "get", REQUEST_PATH, EXPIRY, &signature, EXPIRY - 10);

        assert_eq!(checked, Ok(()));
    }
}
