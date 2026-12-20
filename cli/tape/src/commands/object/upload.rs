//! Prepares one written file: the track flags, its content type, the size it takes on the tape, and the put

use std::path::Path;

use tokio::fs::metadata;

use tape_core::track::types::TrackFlags;
use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_privacy::object::header::get_encrypted_size;
use tape_sdk::keys::tape_key::TapeKey;

use crate::context::CliSdk;
use crate::error::{Error, Result};

/// What a private object's output says about sharing it
pub const SHARE_HINT: &str =
    "`tape share <PATH> --reader <KEY>` shares on-chain with a `tape reader` key";

/// Get the track flags a write command asks for, which are private unless it was passed `--public`
pub fn track_flags(is_public: bool, is_immutable: bool) -> u64 {
    let mut flags = TrackFlags::NONE;
    if !is_public {
        flags |= TrackFlags::PRIVATE;
    }
    if is_immutable {
        flags |= TrackFlags::IMMUTABLE;
    }
    flags
}

pub fn infer_content_type(
    explicit: Option<&str>,
    file: Option<&Path>,
    object_name: &str,
    is_message: bool,
) -> ContentType {
    if let Some(content_type) = explicit {
        return ContentType::from_str(content_type);
    }

    if let Some(content_type) = file.and_then(content_type_from_path) {
        return content_type;
    }

    if let Some(content_type) = content_type_from_path(Path::new(object_name)) {
        return content_type;
    }

    if is_message {
        return ContentType::TextPlain;
    }

    ContentType::Unknown
}

pub fn content_type_from_path(path: &Path) -> Option<ContentType> {
    let raw = mime_guess::from_path(path).first_raw()?;
    let content_type = ContentType::from_str(raw);
    if content_type == ContentType::Unknown {
        None
    } else {
        Some(content_type)
    }
}

/// Get the size a write takes on the tape, which is the encrypted size for a private write
pub fn get_write_size(flags: u64, size: StorageUnits) -> Result<StorageUnits> {
    if !TrackFlags::is_private(flags) {
        return Ok(size);
    }

    get_encrypted_size(size).map_err(|error| Error::Invalid(format!("encrypted size: {error}")))
}

/// Write one file as a named object
///
/// The file goes to the SDK whole, which encrypts a private one and picks one
/// track or a stream by its stored size.
pub async fn put_file_object(
    sdk: &CliSdk,
    key: &TapeKey,
    name: &str,
    path: &Path,
    content_type: ContentType,
) -> Result<(Address, u64)> {
    let metadata = metadata(path).await.map_err(|source| Error::Io {
        path: path.display().to_string(),
        source,
    })?;
    let address = sdk
        .put_file(key, name.as_bytes(), content_type, path)
        .await
        .map_err(|error| Error::from_write(&format!("put_file {}", path.display()), &error))?;

    Ok((address, metadata.len()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The size of the plain file the private fixtures stand for
    const PLAIN_BYTES: u64 = 10_240;

    /// The size a private file of `PLAIN_BYTES` takes on the tape
    fn encrypted_size() -> StorageUnits {
        get_encrypted_size(StorageUnits::from_bytes(PLAIN_BYTES)).expect("encrypted size")
    }

    // a write is private until --public takes the private flag off, and --immutable sets its own flag
    #[test]
    fn flag_switches() {
        assert_eq!(track_flags(false, false), TrackFlags::PRIVATE);
        assert_eq!(track_flags(true, false), TrackFlags::NONE);
        assert_eq!(track_flags(false, true), TrackFlags::PRIVATE | TrackFlags::IMMUTABLE);
        assert_eq!(track_flags(true, true), TrackFlags::IMMUTABLE);
    }

    // a public write is stored at its own size, and a private one at its encrypted size
    #[test]
    fn write_size() {
        let size = StorageUnits::from_bytes(PLAIN_BYTES);

        let public = get_write_size(TrackFlags::NONE, size).expect("public size");
        let private = get_write_size(TrackFlags::PRIVATE, size).expect("private size");

        assert_eq!(public, size);
        assert_eq!(private, encrypted_size());
    }
}
