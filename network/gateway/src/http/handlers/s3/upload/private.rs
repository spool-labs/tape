//! Holds the rules for a private upload: the keys that encrypt it here, its encrypted size, the refusal of one that arrives plain.

use tokio::io::{AsyncRead, AsyncReadExt};

use tape_core::track::types::TrackFlags;
use tape_core::types::StorageUnits;
use tape_crypto::address::Address;
use tape_privacy::errors::PrivacyError;
use tape_privacy::object::errors::ObjectError;
use tape_privacy::object::header::{get_encrypted_size, is_well_formed, FIXED_HEADER_BYTES};
use tape_privacy::object::types::EncryptedLength;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store_api::Store;

use crate::encryption_keys::TapeKeys;
use crate::http::handlers::s3::error::S3Error;
use crate::http::handlers::s3::write_error::s3_write_error;
use crate::http::state::AppState;

/// Get the keys that encrypt a write with `flags` to `tape`
///
/// Only a private write to a tape with an encryption key at this gateway is encrypted.
pub fn get_encryption_keys<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: Address,
    flags: u64,
) -> Option<&TapeKeys>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let keys = state.encryption_keys.get(tape)?;
    TrackFlags::is_private(flags).then_some(keys)
}

/// Get the size a plain upload of `size` bytes takes on its tape once encrypted
pub fn get_encrypted_upload_size(size: u64) -> Result<u64, S3Error> {
    match get_encrypted_size(StorageUnits::from_bytes(size)) {
        Ok(stored) => Ok(stored.to_bytes()),
        Err(PrivacyError::Object(ObjectError::PayloadTooLarge)) => Err(S3Error::EntityTooLarge(
            format!("object size {size} is too large to encrypt"),
        )),
        Err(error) => Err(s3_write_error(error.into())),
    }
}

/// Read the head of a private upload's body and refuse one that is no encrypted object
///
/// A public upload gives an empty head and its body stays unread.
pub async fn read_private_head<Reader: AsyncRead + Unpin>(
    flags: u64,
    size: u64,
    reader: &mut Reader,
) -> Result<Vec<u8>, S3Error> {
    if !TrackFlags::is_private(flags) {
        return Ok(Vec::new());
    }

    let mut head = Vec::with_capacity(FIXED_HEADER_BYTES);
    reader
        .take(FIXED_HEADER_BYTES as u64)
        .read_to_end(&mut head)
        .await
        .map_err(|error| S3Error::InvalidRequest(format!("request body: {error}")))?;
    check_private_body(flags, &head, size)?;

    Ok(head)
}

/// Refuse a private upload whose bytes are no encrypted object of `size` bytes
///
/// This gateway holds no encryption key for the tape, so a private object has
/// to arrive encrypted. `head` holds at least the object's fixed header.
pub fn check_private_body(flags: u64, head: &[u8], size: u64) -> Result<(), S3Error> {
    if !TrackFlags::is_private(flags) || is_well_formed(head, EncryptedLength(size)) {
        return Ok(());
    }

    Err(plain_private_upload())
}

/// The answer to a private upload that arrived in the clear
pub fn plain_private_upload() -> S3Error {
    S3Error::InvalidRequest(
        "a private object must be uploaded encrypted: this gateway holds no encryption key for the bucket"
            .to_string(),
    )
}

#[cfg(test)]
mod tests {
    use tape_privacy::encrypt::payload::encrypt_payload;
    use tape_privacy::object::TAG_BYTES;
    use tape_privacy::object::content_key::{ContentKey, CONTENT_KEY_BYTES};
    use tape_privacy::object::header::HEADER_BYTES;
    use tape_privacy::object::metadata::Metadata;
    use tape_privacy::object::types::PlaintextLength;

    use super::*;

    const PLAIN_BODY: &[u8] = b"a note nobody should read";
    const PLAIN_NOTE: &[u8] = b"the plan nobody else should read";

    fn encrypted_body() -> Vec<u8> {
        let key = ContentKey::new([0x11; CONTENT_KEY_BYTES]);
        let length = PlaintextLength(PLAIN_BODY.len() as u64);
        let mut encrypted = Vec::new();
        encrypt_payload(&key, 0, &Metadata::default(), PLAIN_BODY, length, &mut encrypted)
            .expect("encrypt");

        encrypted
    }

    // a private upload passes only as an encrypted object of its own length, and a public one passes as it is
    #[test]
    fn private_body() {
        let encrypted = encrypted_body();
        let size = encrypted.len() as u64;
        let plain_size = PLAIN_BODY.len() as u64;

        assert!(check_private_body(TrackFlags::PRIVATE, &encrypted, size).is_ok());
        assert!(check_private_body(TrackFlags::NONE, PLAIN_BODY, plain_size).is_ok());
        assert!(matches!(
            check_private_body(TrackFlags::PRIVATE, PLAIN_BODY, plain_size),
            Err(S3Error::InvalidRequest(_))
        ));
        assert!(matches!(
            check_private_body(TrackFlags::PRIVATE, &encrypted, size + 1),
            Err(S3Error::InvalidRequest(_))
        ));
        assert!(matches!(
            check_private_body(TrackFlags::PRIVATE, &[], 0),
            Err(S3Error::InvalidRequest(_))
        ));
    }

    // the head of a private body is read and checked, and a public body stays unread
    #[tokio::test]
    async fn private_head() {
        let encrypted = encrypted_body();
        let size = encrypted.len() as u64;
        let mut private = encrypted.as_slice();
        let mut public = PLAIN_BODY;
        let mut plain = PLAIN_BODY;

        let head = read_private_head(TrackFlags::PRIVATE, size, &mut private).await;
        let unread = read_private_head(TrackFlags::NONE, size, &mut public).await;
        let refused = read_private_head(TrackFlags::PRIVATE, size, &mut plain).await;

        assert_eq!(head.expect("encrypted head"), encrypted[..FIXED_HEADER_BYTES]);
        assert_eq!(private, &encrypted[FIXED_HEADER_BYTES..]);
        assert!(unread.expect("public head").is_empty());
        assert_eq!(public, PLAIN_BODY);
        assert!(matches!(refused, Err(S3Error::InvalidRequest(_))));
    }

    // an encrypted object is its plain size plus the header and a tag per segment
    #[test]
    fn encrypted_sizes() {
        let empty = get_encrypted_upload_size(0).expect("empty");
        let note = get_encrypted_upload_size(PLAIN_NOTE.len() as u64).expect("note");

        assert_eq!(empty, (HEADER_BYTES + TAG_BYTES) as u64);
        assert_eq!(note, empty + PLAIN_NOTE.len() as u64);
    }
}
