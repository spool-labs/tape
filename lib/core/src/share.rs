//! Operator authorization for delegated gateways, keyring addressing, and signed read requests.

use core::mem::size_of;

use bytemuck::{Pod, Zeroable};
use tape_crypto::address::Address;
use tape_crypto::ed25519::consts::ED25519_SIG_LEN;
use tape_crypto::ed25519::sig_verify;
#[cfg(not(target_os = "solana"))]
use tape_crypto::ed25519::{Keypair, Signature};
use tape_crypto::hash::{hash, hashv, Hash};

use crate::types::tls::NetworkTlsPubkey;

/// The operator auth signature covers this domain tag, ahead of the struct fields.
pub const OP_AUTH_V1: &[u8; 10] = b"OP_AUTH_V1";

/// The reader's per-request signature covers this domain tag.
pub const READ_V1: &[u8; 7] = b"READ_V1";

/// Domain tag for deriving a scope's keyring track `key_hash`.
pub const SHARE_KEYRING_DOMAIN: &[u8; 13] = b"SHARE_KEYRING";

/// A read request may expire at most this many seconds after now.
pub const MAX_READ_REQUEST_TTL: i64 = 300;

/// Separates the read request's fields; no field may contain it.
#[cfg(not(target_os = "solana"))]
const READ_FIELD_SEPARATOR: u8 = 0x00;

/// A folder path ends with this byte.
pub const FOLDER_END: u8 = b'/';

/// The operator auth signature covers the domain tag and every field ahead of `signature`.
pub const OP_AUTH_MESSAGE_BYTES: usize =
    OP_AUTH_V1.len() + size_of::<OperatorAuth>() - ED25519_SIG_LEN;

/// Short-lived offline authorization signed by a tape's authority or delegate,
/// letting a gateway whose mTLS identity differs from `tape.delegate` perform
/// operator reads on the tape.
#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Pod, Zeroable)]
pub struct OperatorAuth {
    pub tape: Address,
    pub gateway: NetworkTlsPubkey,
    pub signer: Address,
    pub expiry: i64,
    pub signature: [u8; ED25519_SIG_LEN],
}

/// Reasons for refusing an `OperatorAuth` header or signed `ReadRequest`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShareError {
    WrongTape,
    SignerNotOperator,
    Expired,
    WrongGateway,
    BadSignature,
    Malformed,
    RequestExpired,
    RequestTooFarAhead,
    RequestSignature,
}

impl ShareError {
    /// Short reason, safe to return to the caller.
    pub fn reason(&self) -> &'static str {
        match self {
            ShareError::WrongTape => "operator auth is for another tape",
            ShareError::SignerNotOperator => "operator auth signer does not operate this tape",
            ShareError::Expired => "operator auth has expired",
            ShareError::WrongGateway => "operator auth is for another gateway",
            ShareError::BadSignature => "operator auth signature is invalid",
            ShareError::Malformed => "operator auth is malformed",
            ShareError::RequestExpired => "read request has expired",
            ShareError::RequestTooFarAhead => "read request expiry is too far ahead",
            ShareError::RequestSignature => "read request signature is invalid",
        }
    }
}

impl OperatorAuth {
    /// Sign an authorization with the tape's authority or delegate key.
    #[cfg(not(target_os = "solana"))]
    pub fn issue(
        signer: &Keypair,
        tape: Address,
        gateway: NetworkTlsPubkey,
        expiry: i64,
    ) -> Self {
        let mut auth = Self {
            tape,
            gateway,
            signer: signer.pubkey().address(),
            expiry,
            signature: [0u8; ED25519_SIG_LEN],
        };

        auth.signature = signer.sign(&auth.signing_message()).to_bytes();
        auth
    }

    /// The signer signs these bytes and the verifier rebuilds them.
    pub fn signing_message(&self) -> [u8; OP_AUTH_MESSAGE_BYTES] {
        let fields = &bytemuck::bytes_of(self)[..size_of::<OperatorAuth>() - ED25519_SIG_LEN];

        let mut out = [0u8; OP_AUTH_MESSAGE_BYTES];
        out[..OP_AUTH_V1.len()].copy_from_slice(OP_AUTH_V1);
        out[OP_AUTH_V1.len()..].copy_from_slice(fields);
        out
    }

    /// Verify the authorization against the tape, its current operators, the
    /// presenting gateway's mTLS pubkey, and the local clock.
    pub fn verify(
        &self,
        tape: Address,
        tape_authority: Address,
        tape_delegate: Address,
        gateway: NetworkTlsPubkey,
        now: i64,
    ) -> Result<(), ShareError> {
        if self.tape != tape {
            return Err(ShareError::WrongTape);
        }

        let is_operator = self.signer == tape_authority
            || (tape_delegate != Address::default() && self.signer == tape_delegate);
        if !is_operator {
            return Err(ShareError::SignerNotOperator);
        }

        if self.expiry <= now {
            return Err(ShareError::Expired);
        }

        if self.gateway != gateway {
            return Err(ShareError::WrongGateway);
        }

        sig_verify(&self.signer.to_bytes(), &self.signature, &self.signing_message())
            .map_err(|_| ShareError::BadSignature)
    }

    /// Serialize for the wire (168 bytes).
    pub fn pack(&self) -> [u8; size_of::<OperatorAuth>()] {
        let mut out = [0u8; size_of::<OperatorAuth>()];
        out.copy_from_slice(bytemuck::bytes_of(self));
        out
    }

    /// Parse from the wire.
    pub fn unpack(bytes: &[u8]) -> Result<Self, ShareError> {
        bytemuck::try_pod_read_unaligned(bytes).map_err(|_| ShareError::Malformed)
    }
}

/// Derive the `KeyKind::Share` track `key_hash` for a shared scope at `encryption_index`.
pub fn keyring_key_hash(scope_hash: Hash, encryption_index: u16) -> Hash {
    hashv(&[
        SHARE_KEYRING_DOMAIN,
        scope_hash.as_ref(),
        &encryption_index.to_le_bytes(),
    ])
}

/// A request signed by a reader, binding the reader key to one HTTP call.
#[cfg(not(target_os = "solana"))]
pub struct ReadRequest {
    pub method: String,
    pub path: String,
    pub expiry: i64,
}

#[cfg(not(target_os = "solana"))]
impl ReadRequest {
    /// Bind one method, path, and expiry into a request for the reader to sign.
    pub fn new(method: &str, path: &str, expiry: i64) -> Self {
        Self {
            method: method.to_ascii_uppercase(),
            path: path.to_string(),
            expiry,
        }
    }

    /// The reader signs these bytes and the verifier rebuilds them.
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

    /// Sign one call with the reader key.
    pub fn sign(keypair: &Keypair, method: &str, path: &str, expiry: i64) -> Signature {
        keypair.sign(&Self::new(method, path, expiry).signing_message())
    }

    /// Check a presented request against the reader's public key and the local clock.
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

/// Whether a path covers a file: the path is the file's stored name or a folder above it.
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

/// Current unix time in seconds; expiry is judged by the local clock.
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

    fn sample_auth() -> (OperatorAuth, Address, NetworkTlsPubkey) {
        let signer = Keypair::new(&mut OsRng);
        let tape = Address::new_unique();
        let gateway = NetworkTlsPubkey::new([0x13; 32]);
        let auth = OperatorAuth::issue(&signer, tape, gateway, EXPIRY);
        (auth, tape, gateway)
    }

    fn request() -> (Keypair, NetworkTlsPubkey, Signature) {
        let reader = Keypair::new(&mut OsRng);
        let pubkey = NetworkTlsPubkey::new(reader.pubkey().to_bytes());
        let signature = ReadRequest::sign(&reader, "GET", REQUEST_PATH, EXPIRY);

        (reader, pubkey, signature)
    }

    // a freshly issued operator auth passes every check
    #[test]
    fn operator_auth_accepts_valid() {
        let (auth, tape, gateway) = sample_auth();

        assert_eq!(
            auth.verify(tape, auth.signer, Address::default(), gateway, EXPIRY - 1),
            Ok(()),
        );
    }

    // operator auth is 168 bytes and round-trips through pack/unpack
    #[test]
    fn operator_auth_pack_roundtrip() {
        let (auth, _, _) = sample_auth();

        assert_eq!(size_of::<OperatorAuth>(), 168);
        assert_eq!(auth.pack().len(), 168);
        assert_eq!(OperatorAuth::unpack(&auth.pack()), Ok(auth));
        assert_eq!(OperatorAuth::unpack(&[0u8; 167]), Err(ShareError::Malformed));
    }

    // the delegate can sign operator auth too
    #[test]
    fn operator_auth_accepts_delegate() {
        let (auth, tape, gateway) = sample_auth();

        assert_eq!(
            auth.verify(tape, Address::new_unique(), auth.signer, gateway, EXPIRY - 1),
            Ok(()),
        );
    }

    // wrong tape is refused
    #[test]
    fn operator_auth_wrong_tape() {
        let (auth, _, gateway) = sample_auth();

        assert_eq!(
            auth.verify(Address::new_unique(), auth.signer, Address::default(), gateway, EXPIRY - 1),
            Err(ShareError::WrongTape),
        );
    }

    // stranger signer is refused
    #[test]
    fn operator_auth_stranger_signer() {
        let (auth, tape, gateway) = sample_auth();

        assert_eq!(
            auth.verify(tape, Address::new_unique(), Address::default(), gateway, EXPIRY - 1),
            Err(ShareError::SignerNotOperator),
        );
    }

    // expired operator auth is refused at and after expiry
    #[test]
    fn operator_auth_expired() {
        let (auth, tape, gateway) = sample_auth();

        assert_eq!(
            auth.verify(tape, auth.signer, Address::default(), gateway, EXPIRY),
            Err(ShareError::Expired),
        );
    }

    // wrong gateway mTLS pubkey is refused
    #[test]
    fn operator_auth_wrong_gateway() {
        let (auth, tape, _) = sample_auth();
        let other = NetworkTlsPubkey::new([0x99; 32]);

        assert_eq!(
            auth.verify(tape, auth.signer, Address::default(), other, EXPIRY - 1),
            Err(ShareError::WrongGateway),
        );
    }

    // tampering with a signed field breaks the signature
    #[test]
    fn operator_auth_tampered_field() {
        let (mut auth, tape, gateway) = sample_auth();
        auth.expiry += 1;

        assert_eq!(
            auth.verify(tape, auth.signer, Address::default(), gateway, EXPIRY - 1),
            Err(ShareError::BadSignature),
        );
    }

    // keyring_key_hash binds the domain, scope_hash, and encryption_index
    #[test]
    fn keyring_key_hash_derivation() {
        let scope_a = hash(b"photos/");
        let scope_b = hash(b"taxes/");

        let v0 = keyring_key_hash(scope_a, 0);
        let v1 = keyring_key_hash(scope_a, 1);
        let other = keyring_key_hash(scope_b, 0);

        assert_eq!(v0, hashv(&[b"SHARE_KEYRING", scope_a.as_ref(), &0u16.to_le_bytes()]));
        assert_ne!(v0, v1);
        assert_ne!(v0, other);
    }

    // is_path_covering matches exact file or parent folder with trailing slash only
    #[test]
    fn path_covering() {
        assert!(is_path_covering(hash(b"photos/a.jpg"), b"photos/a.jpg"));
        assert!(is_path_covering(hash(b"photos/"), b"photos/a.jpg"));
        assert!(is_path_covering(hash(b"photos/"), b"photos/2024/b.jpg"));
        assert!(!is_path_covering(hash(b"photos/"), b"photos2/a.jpg"));
        assert!(!is_path_covering(hash(b"photos"), b"photos/a.jpg"));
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

    // a request is refused from its expiry second on, matching the auth's boundary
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
