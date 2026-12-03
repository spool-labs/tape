//! Operator authorization and file name headers, which the peer client stamps from the values
//! in scope, and the signed reader headers for non-mTLS gateway calls.

use std::future::Future;
use std::time::Duration;

use tape_core::share::{unix_now, OperatorAuth, ReadRequest, ShareError};
use tape_crypto::address::Address;
use tape_crypto::ed25519::consts::ED25519_SIG_LEN;
use tape_crypto::ed25519::{Keypair, Signature};

tokio::task_local! {
    static OPERATOR_AUTH: OperatorAuth;
    static FILE_NAME: Vec<u8>;
}

/// Header carrying the base64 `OperatorAuth` to the node that serves the bytes
pub const OPERATOR_AUTH_HEADER: &str = "x-tape-operator-auth";

/// Header carrying the base64 stored name of the file a fetch belongs to
pub const FILE_NAME_HEADER: &str = "x-tape-file-name";

/// Header carrying the base58 reader public key (`Address`) for non-mTLS gateway reads
pub const READER_HEADER: &str = "x-tape-reader";

/// Header carrying the unix second when the reader's signature expires
pub const READ_EXPIRY_HEADER: &str = "x-tape-read-expiry";

/// Header carrying the reader's base64 signature over this call
pub const READ_SIGNATURE_HEADER: &str = "x-tape-read-signature";

/// Run a future with an `OperatorAuth` in scope, so peer requests inside it carry the header
pub async fn with_operator_auth<F: Future>(auth: Option<OperatorAuth>, future: F) -> F::Output {
    match auth {
        Some(auth) => OPERATOR_AUTH.scope(auth, future).await,
        None => future.await,
    }
}

/// The `OperatorAuth` in scope, if any
pub fn current_operator_auth() -> Option<OperatorAuth> {
    OPERATOR_AUTH.try_with(|auth| *auth).ok()
}

/// Run a future with a file name in scope, so peer requests inside it present the name
pub async fn with_file_name<F: Future>(name: Option<Vec<u8>>, future: F) -> F::Output {
    match name {
        Some(name) => FILE_NAME.scope(name, future).await,
        None => future.await,
    }
}

/// The file name in scope, if any
pub fn current_file_name() -> Option<Vec<u8>> {
    FILE_NAME.try_with(|name| name.clone()).ok()
}

/// Encode an `OperatorAuth` for the header
pub fn encode_operator_auth(auth: &OperatorAuth) -> String {
    base64::encode(auth.pack())
}

/// Decode an `OperatorAuth` from the header
pub fn decode_operator_auth(value: &str) -> Result<OperatorAuth, ShareError> {
    let bytes = base64::decode(value).map_err(|_| ShareError::Malformed)?;

    OperatorAuth::unpack(&bytes)
}

/// Encode a file name for the header
pub fn encode_file_name(name: &[u8]) -> String {
    base64::encode(name)
}

/// Decode a file name from the header
pub fn decode_file_name(value: &str) -> Result<Vec<u8>, ShareError> {
    base64::decode(value).map_err(|_| ShareError::Malformed)
}

/// Encode a reader public key (`Address`) for the header
pub fn encode_reader(reader: &Address) -> String {
    reader.to_string()
}

/// Decode a reader public key (`Address`) from the header
pub fn decode_reader(value: &str) -> Result<Address, ShareError> {
    value.parse().map_err(|_| ShareError::Malformed)
}

/// Encode the expiry for the header
pub fn encode_read_expiry(expiry: i64) -> String {
    expiry.to_string()
}

/// Decode the expiry from the header
pub fn decode_read_expiry(value: &str) -> Result<i64, ShareError> {
    value.parse().map_err(|_| ShareError::Malformed)
}

/// Encode a reader's request signature for the header
pub fn encode_read_signature(signature: &Signature) -> String {
    base64::encode(signature.to_bytes())
}

/// Decode a reader's request signature from the header
pub fn decode_read_signature(value: &str) -> Result<Signature, ShareError> {
    let bytes = base64::decode(value).map_err(|_| ShareError::Malformed)?;
    let bytes: [u8; ED25519_SIG_LEN] = bytes.try_into().map_err(|_| ShareError::Malformed)?;

    Signature::from_bytes(bytes).map_err(|_| ShareError::Malformed)
}

/// Build the three headers for one private-track call to the gateway
///
/// The signature covers the method and path, so each set opens only the call it was made for, and expires within `ttl`.
pub fn read_request_headers(
    reader: &Keypair,
    method: &str,
    path: &str,
    ttl: Duration,
) -> [(&'static str, String); 3] {
    let expiry = unix_now().saturating_add(ttl.as_secs() as i64);
    let signature = ReadRequest::sign(reader, method, path, expiry);

    [
        (READER_HEADER, encode_reader(&reader.pubkey().address())),
        (READ_EXPIRY_HEADER, encode_read_expiry(expiry)),
        (READ_SIGNATURE_HEADER, encode_read_signature(&signature)),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    use bytemuck::Zeroable;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_crypto::ed25519::SecretKey;

    // an operator auth round-trips through its header encoding
    #[test]
    fn header_roundtrip() {
        let auth = OperatorAuth::zeroed();

        assert_eq!(decode_operator_auth(&encode_operator_auth(&auth)), Ok(auth));
    }

    // junk in the header is refused
    #[test]
    fn rejects_junk() {
        assert_eq!(decode_operator_auth("not base64!"), Err(ShareError::Malformed));
        assert_eq!(decode_operator_auth("YWJj"), Err(ShareError::Malformed));
        assert_eq!(decode_reader("not-base58!"), Err(ShareError::Malformed));
    }

    // the operator auth is visible inside its scope and absent outside one
    #[tokio::test]
    async fn scope() {
        let auth = OperatorAuth::zeroed();

        assert_eq!(current_operator_auth(), None);
        let seen = with_operator_auth(Some(auth), async { current_operator_auth() }).await;
        assert_eq!(seen, Some(auth));
        assert_eq!(current_operator_auth(), None);
    }

    // a file name round-trips through its header encoding, zero bytes included
    #[test]
    fn name_roundtrip() {
        let name = b"\0photos/a.jpg".to_vec();

        assert_eq!(decode_file_name(&encode_file_name(&name)), Ok(name));
        assert_eq!(decode_file_name("not base64!"), Err(ShareError::Malformed));
    }

    // the file name is visible inside its scope and absent outside one
    #[tokio::test]
    async fn name_scope() {
        let name = b"photos/a.jpg".to_vec();

        assert_eq!(current_file_name(), None);
        let seen = with_file_name(Some(name.clone()), async { current_file_name() }).await;
        assert_eq!(seen, Some(name));
        assert_eq!(current_file_name(), None);
    }

    // a reader's headers verify against their reader address
    #[test]
    fn request_headers() {
        let reader = Keypair::from_secret(SecretKey::from_bytes([0x0b; 32]));
        let expected_reader = reader.pubkey().address();

        let headers = read_request_headers(&reader, "GET", "/object/abc", Duration::from_secs(60));

        assert_eq!(headers[0].0, READER_HEADER);
        let decoded_reader = decode_reader(&headers[0].1).expect("reader decodes");
        assert_eq!(decoded_reader, expected_reader);

        assert_eq!(headers[1].0, READ_EXPIRY_HEADER);
        let expiry = decode_read_expiry(&headers[1].1).expect("expiry decodes");
        assert_eq!(headers[2].0, READ_SIGNATURE_HEADER);
        let signature = decode_read_signature(&headers[2].1).expect("signature decodes");

        let tls_key = NetworkTlsPubkey::new(decoded_reader.to_bytes());
        let checked = ReadRequest::verify(&tls_key, "GET", "/object/abc", expiry, &signature, unix_now());

        assert_eq!(checked, Ok(()));
    }

    // junk in the signature and expiry headers is refused
    #[test]
    fn rejects_bad_request() {
        assert_eq!(decode_read_expiry("soon"), Err(ShareError::Malformed));
        assert_eq!(decode_read_signature("YWJj"), Err(ShareError::Malformed));
    }
}
