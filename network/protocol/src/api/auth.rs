//! Private-read authorization (`ReadAuth`) and HTTP header / task-local helpers.
//!
//! - `Authorization: Tapedrive <base64(ReadAuth)>` carries the 136-byte Ed25519-signed read proof.
//! - `x-tape-object-name` is an internal O(1) hint attached only for folder-shared `KeyKind::Chunk`
//!   slice fetches so storage nodes can verify `hash(name) == track.key_hash` and folder coverage.

use std::fmt;
use std::future::Future;
use std::mem::size_of;

use tape_core::types::unix_now;
use tape_crypto::address::Address;
use tape_crypto::ed25519::{Keypair, Pubkey, Signature};

/// Domain tag prefixed to the bytes signed by a `ReadAuth` holder.
pub const READ_AUTH_V1: &[u8; 12] = b"READ_AUTH_V1";

/// Maximum accepted lifetime of a `ReadAuth` token in seconds (5 minutes).
pub const READ_AUTH_MAX_TTL_SECS: i64 = 300;

/// Default lifetime issued by clients (4 minutes, leaving 60s of clock-skew headroom under the cap).
pub const READ_AUTH_DEFAULT_TTL_SECS: i64 = 240;

/// Serialized wire size of a `ReadAuth` (136 bytes: tape + signer + expiry + signature).
pub const READ_AUTH_BYTES: usize = Address::LEN + Address::LEN + size_of::<i64>() + Signature::LEN;

/// Byte length of the signed `ReadAuth` message (84 bytes: domain tag + tape + signer + expiry).
pub const READ_AUTH_MESSAGE_BYTES: usize =
    READ_AUTH_V1.len() + Address::LEN + Address::LEN + size_of::<i64>();

/// Standard HTTP Authorization header carrying `Tapedrive <base64(ReadAuth)>`.
pub const AUTHORIZATION_HEADER: &str = "authorization";

/// Authorization scheme prefix for Tapedrive `ReadAuth` tokens.
///
/// Checked strictly so `Authorization: AWS4-HMAC-SHA256 ...` (S3 SigV4) and other
/// HTTP auth schemes coexist without collision.
pub const AUTHORIZATION_SCHEME: &str = "Tapedrive";

/// Internal header carrying the base64 stored name of the object a folder-shared chunk fetch belongs to.
pub const OBJECT_NAME_HEADER: &str = "x-tape-object-name";

/// Short-lived Ed25519 authorization scoped to `(tape, signer, expiry)`.
///
/// Signed by a tape's authority, its delegate, or an active `Share.reader`, and
/// carried in `Authorization: Tapedrive <base64(ReadAuth)>`. Gateways verify it
/// at the edge and forward the exact same header to upstream storage nodes over
/// their own staked mTLS connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReadAuth {
    pub tape: Address,
    pub signer: Address,
    pub expiry: i64,
    pub signature: Signature,
}

/// Reasons for refusing a `ReadAuth` token or `x-tape-object-name` header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthError {
    WrongTape,
    Expired,
    TooFarAhead,
    BadSignature,
    Malformed,
}

impl AuthError {
    /// Short reason, safe to return to the caller.
    pub fn reason(&self) -> &'static str {
        match self {
            AuthError::WrongTape => "read auth is for another tape",
            AuthError::Expired => "read auth has expired",
            AuthError::TooFarAhead => "read auth expiry is too far ahead",
            AuthError::BadSignature => "read auth signature is invalid",
            AuthError::Malformed => "read auth is malformed",
        }
    }
}

impl fmt::Display for AuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.reason())
    }
}

impl std::error::Error for AuthError {}

fn build_signing_message(
    tape: Address,
    signer: Address,
    expiry: i64,
) -> [u8; READ_AUTH_MESSAGE_BYTES] {
    let mut out = [0u8; READ_AUTH_MESSAGE_BYTES];
    let mut offset = 0;

    out[offset..offset + READ_AUTH_V1.len()].copy_from_slice(READ_AUTH_V1);
    offset += READ_AUTH_V1.len();

    out[offset..offset + Address::LEN].copy_from_slice(tape.as_ref());
    offset += Address::LEN;

    out[offset..offset + Address::LEN].copy_from_slice(signer.as_ref());
    offset += Address::LEN;

    out[offset..offset + size_of::<i64>()].copy_from_slice(&expiry.to_le_bytes());
    out
}

impl ReadAuth {
    /// Sign a `ReadAuth` scoped to `tape` expiring at `expiry` (Unix seconds).
    pub fn issue(signer: &Keypair, tape: Address, expiry: i64) -> Self {
        let signer_addr = signer.pubkey().address();
        let msg = build_signing_message(tape, signer_addr, expiry);
        let signature = signer.sign(&msg);

        Self {
            tape,
            signer: signer_addr,
            expiry,
            signature,
        }
    }

    /// Sign a `ReadAuth` expiring `ttl_secs` seconds from the local clock.
    pub fn issue_with_ttl(signer: &Keypair, tape: Address, ttl_secs: i64) -> Self {
        Self::issue(signer, tape, unix_now().saturating_add(ttl_secs))
    }

    /// Sign a `ReadAuth` with the default lifetime ([`READ_AUTH_DEFAULT_TTL_SECS`]).
    pub fn issue_default(signer: &Keypair, tape: Address) -> Self {
        Self::issue_with_ttl(signer, tape, READ_AUTH_DEFAULT_TTL_SECS)
    }

    /// The canonical message signed by `self.signer`:
    /// `b"READ_AUTH_V1" || tape || signer || expiry.to_le_bytes()`.
    pub fn signing_message(&self) -> [u8; READ_AUTH_MESSAGE_BYTES] {
        build_signing_message(self.tape, self.signer, self.expiry)
    }

    /// Verify tape binding, expiry window (`now < expiry <= now + READ_AUTH_MAX_TTL_SECS`),
    /// and the Ed25519 signature of `self.signer`.
    ///
    /// Callers must additionally authorize `self.signer` against the tape's operators
    /// (`authority` / `delegate`) or active `Share` grants covering the requested track.
    pub fn verify(&self, tape: Address, now: i64) -> Result<(), AuthError> {
        if self.tape != tape {
            return Err(AuthError::WrongTape);
        }

        if self.expiry <= now {
            return Err(AuthError::Expired);
        }

        if self.expiry > now.saturating_add(READ_AUTH_MAX_TTL_SECS) {
            return Err(AuthError::TooFarAhead);
        }

        let pk = Pubkey::try_from(self.signer).map_err(|_| AuthError::BadSignature)?;
        self.signature
            .verify(&self.signing_message(), &pk)
            .map_err(|_| AuthError::BadSignature)
    }

    /// Serialize for the wire (136 bytes: tape || signer || expiry_le || signature).
    pub fn pack(&self) -> [u8; READ_AUTH_BYTES] {
        let mut out = [0u8; READ_AUTH_BYTES];
        out[0..32].copy_from_slice(self.tape.as_ref());
        out[32..64].copy_from_slice(self.signer.as_ref());
        out[64..72].copy_from_slice(&self.expiry.to_le_bytes());
        out[72..136].copy_from_slice(&self.signature.to_bytes());
        out
    }

    /// Parse from the wire (136 bytes: tape || signer || expiry_le || signature).
    pub fn unpack(bytes: &[u8]) -> Result<Self, AuthError> {
        if bytes.len() != READ_AUTH_BYTES {
            return Err(AuthError::Malformed);
        }

        let tape_bytes: [u8; 32] = bytes[0..32].try_into().map_err(|_| AuthError::Malformed)?;
        let signer_bytes: [u8; 32] = bytes[32..64].try_into().map_err(|_| AuthError::Malformed)?;
        let expiry_bytes: [u8; 8] = bytes[64..72].try_into().map_err(|_| AuthError::Malformed)?;
        let sig_bytes: [u8; 64] = bytes[72..136].try_into().map_err(|_| AuthError::Malformed)?;

        let signature = Signature::from_bytes(sig_bytes).map_err(|_| AuthError::Malformed)?;

        Ok(Self {
            tape: Address::new(tape_bytes),
            signer: Address::new(signer_bytes),
            expiry: i64::from_le_bytes(expiry_bytes),
            signature,
        })
    }
}

tokio::task_local! {
    static READ_AUTH: ReadAuth;
    static OBJECT_NAME: Vec<u8>;
}

/// Run a future with a `ReadAuth` in scope so outbound peer/gateway requests carry
/// `Authorization: Tapedrive <base64(ReadAuth)>`.
pub async fn with_read_auth<F: Future>(auth: Option<ReadAuth>, future: F) -> F::Output {
    match auth {
        Some(auth) => READ_AUTH.scope(auth, future).await,
        None => future.await,
    }
}

/// The `ReadAuth` in scope, if any.
pub fn current_read_auth() -> Option<ReadAuth> {
    READ_AUTH.try_with(|auth| *auth).ok()
}

/// Run a future with an object's stored name in scope so outbound peer/gateway requests carry
/// `x-tape-object-name` for folder-shared chunk fetches.
pub async fn with_object_name<F: Future>(name: Option<Vec<u8>>, future: F) -> F::Output {
    match name {
        Some(name) => OBJECT_NAME.scope(name, future).await,
        None => future.await,
    }
}

/// The stored object name in scope, if any.
pub fn current_object_name() -> Option<Vec<u8>> {
    OBJECT_NAME.try_with(|name| name.clone()).ok()
}

/// Base64-encode a 136-byte `ReadAuth` payload.
pub fn encode_read_auth(auth: &ReadAuth) -> String {
    base64::encode(auth.pack())
}

/// Decode a base64 `ReadAuth` payload.
pub fn decode_read_auth(value: &str) -> Result<ReadAuth, AuthError> {
    let bytes = base64::decode(value).map_err(|_| AuthError::Malformed)?;
    ReadAuth::unpack(&bytes)
}

/// Format a `ReadAuth` as an HTTP `Authorization` header value: `Tapedrive <base64(ReadAuth)>`.
pub fn format_authorization_header(auth: &ReadAuth) -> String {
    format!("{AUTHORIZATION_SCHEME} {}", encode_read_auth(auth))
}

/// Parse an HTTP `Authorization` header value for a Tapedrive `ReadAuth` token.
///
/// Returns:
/// - `Ok(None)` if the header uses another scheme (for example `AWS4-HMAC-SHA256 ...`, `Bearer ...`,
///   or is empty), so S3 SigV4 and other schemes coexist cleanly.
/// - `Ok(Some(auth))` if the scheme is `Tapedrive` and the base64 payload unpacks to 136 bytes.
/// - `Err(AuthError::Malformed)` if the scheme is `Tapedrive` but the token is missing or invalid.
pub fn parse_authorization_header(value: &str) -> Result<Option<ReadAuth>, AuthError> {
    let trimmed = value.trim();
    let (scheme, rest) = match trimmed.split_once(|c: char| c.is_ascii_whitespace()) {
        Some((scheme, rest)) => (scheme, rest.trim_start()),
        None => (trimmed, ""),
    };

    if !scheme.eq_ignore_ascii_case(AUTHORIZATION_SCHEME) {
        return Ok(None);
    }

    if rest.is_empty() {
        return Err(AuthError::Malformed);
    }

    decode_read_auth(rest).map(Some)
}

/// Base64-encode a stored object name for the `x-tape-object-name` header.
pub fn encode_object_name(name: &[u8]) -> String {
    base64::encode(name)
}

/// Base64-decode a stored object name from the `x-tape-object-name` header.
pub fn decode_object_name(value: &str) -> Result<Vec<u8>, AuthError> {
    base64::decode(value).map_err(|_| AuthError::Malformed)
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_crypto::ed25519::SecretKey;

    const NOW: i64 = 1_800_000_000;
    const EXPIRY: i64 = NOW + 60;

    fn keypair(seed: u8) -> Keypair {
        Keypair::from_secret(SecretKey::from_bytes([seed; 32]))
    }

    fn sample_auth() -> (ReadAuth, Address) {
        let signer = keypair(0x0b);
        let tape = Address::new_unique();
        let auth = ReadAuth::issue(&signer, tape, EXPIRY);
        (auth, tape)
    }

    // a freshly issued read auth passes verification within its TTL window
    #[test]
    fn read_auth_accepts_valid() {
        let (auth, tape) = sample_auth();

        assert_eq!(auth.verify(tape, NOW), Ok(()));
        assert_eq!(auth.verify(tape, EXPIRY - 1), Ok(()));
    }

    // read auth is exactly 136 bytes on the wire and round-trips through pack/unpack
    #[test]
    fn read_auth_pack_roundtrip() {
        let (auth, _) = sample_auth();
        let packed = auth.pack();

        assert_eq!(READ_AUTH_BYTES, 136);
        assert_eq!(READ_AUTH_MESSAGE_BYTES, 84);
        assert_eq!(packed.len(), 136);
        assert_eq!(&packed[0..32], auth.tape.as_ref());
        assert_eq!(&packed[32..64], auth.signer.as_ref());
        assert_eq!(&packed[64..72], &auth.expiry.to_le_bytes());
        assert_eq!(&packed[72..136], &auth.signature.to_bytes());
        assert_eq!(ReadAuth::unpack(&packed), Ok(auth));
        assert_eq!(ReadAuth::unpack(&[0u8; 135]), Err(AuthError::Malformed));
        assert_eq!(ReadAuth::unpack(&[0u8; 137]), Err(AuthError::Malformed));
    }

    // signing message matches b"READ_AUTH_V1" || tape || signer || expiry.to_le_bytes()
    #[test]
    fn read_auth_signing_message_layout() {
        let (auth, tape) = sample_auth();
        let mut expected = Vec::with_capacity(84);
        expected.extend_from_slice(b"READ_AUTH_V1");
        expected.extend_from_slice(tape.as_ref());
        expected.extend_from_slice(auth.signer.as_ref());
        expected.extend_from_slice(&EXPIRY.to_le_bytes());

        assert_eq!(auth.signing_message().as_slice(), expected.as_slice());
    }

    // wrong tape is refused
    #[test]
    fn read_auth_wrong_tape() {
        let (auth, _) = sample_auth();

        assert_eq!(
            auth.verify(Address::new_unique(), NOW),
            Err(AuthError::WrongTape)
        );
    }

    // expired read auth is refused at and after expiry
    #[test]
    fn read_auth_expired() {
        let (auth, tape) = sample_auth();

        assert_eq!(auth.verify(tape, EXPIRY), Err(AuthError::Expired));
        assert_eq!(auth.verify(tape, EXPIRY + 1), Err(AuthError::Expired));
    }

    // expiry further ahead than READ_AUTH_MAX_TTL_SECS is refused; exact boundary passes
    #[test]
    fn read_auth_max_ttl_enforced() {
        let signer = keypair(0x0c);
        let tape = Address::new_unique();

        let at_limit = ReadAuth::issue(&signer, tape, NOW + READ_AUTH_MAX_TTL_SECS);
        assert_eq!(at_limit.verify(tape, NOW), Ok(()));

        let past_limit = ReadAuth::issue(&signer, tape, NOW + READ_AUTH_MAX_TTL_SECS + 1);
        assert_eq!(past_limit.verify(tape, NOW), Err(AuthError::TooFarAhead));
    }

    // issue_default produces a token that passes verify against unix_now()
    #[test]
    fn read_auth_issue_default_verifies() {
        let signer = keypair(0x0d);
        let tape = Address::new_unique();
        let auth = ReadAuth::issue_default(&signer, tape);

        assert_eq!(auth.verify(tape, unix_now()), Ok(()));
    }

    // tampering with any signed field or substituting another signer breaks the signature
    #[test]
    fn read_auth_tampered_fields() {
        let (mut auth, tape) = sample_auth();
        auth.expiry += 1;
        assert_eq!(auth.verify(tape, NOW), Err(AuthError::BadSignature));

        let (mut auth, tape) = sample_auth();
        auth.signer = keypair(0x0e).pubkey().address();
        assert_eq!(auth.verify(tape, NOW), Err(AuthError::BadSignature));

        let (mut auth, tape) = sample_auth();
        let mut sig_bytes = auth.signature.to_bytes();
        sig_bytes[0] ^= 0xff;
        auth.signature = Signature::from_bytes(sig_bytes).expect("valid signature bytes");
        assert_eq!(auth.verify(tape, NOW), Err(AuthError::BadSignature));
    }

    // a non-ed25519 off-curve PDA signer address fails verification cleanly as BadSignature
    #[test]
    fn read_auth_rejects_pda_signer() {
        let (mut auth, tape) = sample_auth();
        let (pda, _bump) = Address::find_program_address(&[b"not-a-pubkey"], Address::new_unique());
        assert!(Pubkey::try_from(pda).is_err());

        auth.signer = pda;
        assert_eq!(auth.verify(tape, NOW), Err(AuthError::BadSignature));
    }

    // AuthError Display matches reason()
    #[test]
    fn auth_error_display() {
        for err in [
            AuthError::WrongTape,
            AuthError::Expired,
            AuthError::TooFarAhead,
            AuthError::BadSignature,
            AuthError::Malformed,
        ] {
            assert_eq!(err.to_string(), err.reason());
        }
    }

    // a read auth round-trips through base64 and Authorization header formatting
    #[test]
    fn authorization_roundtrip() {
        let (auth, _) = sample_auth();

        assert_eq!(decode_read_auth(&encode_read_auth(&auth)), Ok(auth));

        let header = format_authorization_header(&auth);
        assert!(header.starts_with("Tapedrive "));
        assert_eq!(parse_authorization_header(&header), Ok(Some(auth)));

        // Scheme matching is ASCII case-insensitive per RFC 9110.
        let lower = format!("tapedrive {}", encode_read_auth(&auth));
        assert_eq!(parse_authorization_header(&lower), Ok(Some(auth)));
    }

    // non-Tapedrive Authorization schemes return Ok(None) cleanly
    #[test]
    fn ignores_other_authorization_schemes() {
        assert_eq!(
            parse_authorization_header(
                "AWS4-HMAC-SHA256 Credential=AKIA/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abcd"
            ),
            Ok(None)
        );
        assert_eq!(parse_authorization_header("Bearer some-token"), Ok(None));
        assert_eq!(parse_authorization_header("Basic dXNlcjpwYXNz"), Ok(None));
        assert_eq!(parse_authorization_header("TapedriveOther abc"), Ok(None));
        assert_eq!(parse_authorization_header(""), Ok(None));
    }

    // malformed Tapedrive headers are rejected with AuthError::Malformed
    #[test]
    fn rejects_malformed_tapedrive_authorization() {
        let (auth, _) = sample_auth();
        let valid = encode_read_auth(&auth);

        assert_eq!(decode_read_auth("not base64!"), Err(AuthError::Malformed));
        assert_eq!(decode_read_auth("YWJj"), Err(AuthError::Malformed));

        assert_eq!(
            parse_authorization_header("Tapedrive"),
            Err(AuthError::Malformed)
        );
        assert_eq!(
            parse_authorization_header("Tapedrive   "),
            Err(AuthError::Malformed)
        );
        assert_eq!(
            parse_authorization_header("Tapedrive not-base64!"),
            Err(AuthError::Malformed)
        );
        assert_eq!(
            parse_authorization_header("Tapedrive YWJj"),
            Err(AuthError::Malformed)
        );
        assert_eq!(
            parse_authorization_header(&format!("Tapedrive {valid} extra")),
            Err(AuthError::Malformed)
        );
    }

    // the read auth is visible inside its scope and absent outside one
    #[tokio::test]
    async fn read_auth_scope() {
        let (auth, _) = sample_auth();

        assert_eq!(current_read_auth(), None);
        let seen = with_read_auth(Some(auth), async { current_read_auth() }).await;
        assert_eq!(seen, Some(auth));
        assert_eq!(current_read_auth(), None);
    }

    // an object name round-trips through its header encoding, zero bytes included
    #[test]
    fn object_name_roundtrip() {
        let name = b"\0photos/a.jpg".to_vec();

        assert_eq!(decode_object_name(&encode_object_name(&name)), Ok(name));
        assert_eq!(decode_object_name("not base64!"), Err(AuthError::Malformed));
    }

    // the object name is visible inside its scope and absent outside one
    #[tokio::test]
    async fn object_name_scope() {
        let name = b"photos/a.jpg".to_vec();

        assert_eq!(current_object_name(), None);
        let seen = with_object_name(Some(name.clone()), async { current_object_name() }).await;
        assert_eq!(seen, Some(name));
        assert_eq!(current_object_name(), None);
    }
}
