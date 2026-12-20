//! Writes a file from disk: one track when its stored size fits one, a stream otherwise

use std::fs;
use std::io;
use std::path::Path;

use tokio::fs::{metadata, read, File};
use tokio::task::spawn_blocking;

use tape_api::program::tapedrive::TrackAddress;
use tape_core::prelude::CompressedTrack;
use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_digest::content_digest::{hash_content, ContentDigest};
use tape_digest::errors::DigestError;
use tape_digest::types::{PayloadLength, DEFAULT_BLOCK_BYTES};
use tape_protocol::Api;
use tape_rpc::Rpc;

use crate::error::{restore_digest_error, TapedriveError};
use crate::keys::operator::TapeOperator;
use crate::metrics::{Operation, Phase};
use crate::stream::manifest::max_track_size;
use crate::stream::write::write_reader;
use crate::tapedrive::Tapedrive;
use crate::track::helpers::{
    can_store_name, encrypt_if_private, get_write_size, is_encrypted_write,
};
use crate::track::resume::resume_track;
use crate::track::write::write_stored_track;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Write a file from disk, and return its track address
    ///
    /// The file is stat'ed once. When its stored size fits one track it is
    /// read whole and written as one track. A larger file streams from a
    /// second open, so it is never whole in memory.
    ///
    /// A write that carries the private flag is encrypted when the operator
    /// gives a read key, as `put_object` encrypts, and its encrypted size
    /// picks the shape. With no read key the bytes are stored as given, and
    /// a private write must then already be an encrypted object.
    ///
    /// An empty name writes a file with no name. A large file with no name
    /// takes a hash pass on a blocking thread first. Stored as given, its
    /// file track takes the hash of its bytes as its `key_hash`. Encrypted,
    /// it takes the hash of the encrypted object's fixed header. A large
    /// file the SDK encrypts takes the hash pass even with a name, since its
    /// salt comes from it. The same file under the same name and content
    /// type gives the same stored bytes either way, so a write with
    /// `WriteOptions.resume` on finishes or reuses what an earlier write of
    /// it left on the tape.
    pub async fn put_file(
        &self,
        operator: &impl TapeOperator,
        name: &[u8],
        content_type: ContentType,
        path: &Path,
    ) -> Result<Address, TapedriveError> {
        let flags = self.write_options.flags;
        // a name that can't be stored is refused before the file is touched
        if !is_encrypted_write(operator, flags, name)? {
            can_store_name(name)?;
        }

        let size = StorageUnits::from_bytes(metadata(path).await?.len());
        let profile = self.params().await?.profile;
        let stored_size = get_write_size(operator, flags, name, size)?;
        if stored_size.to_bytes() > max_track_size(profile) as u64 {
            return put_file_stream(self, operator, name, content_type, path, size).await;
        }

        let data = read(path).await?;
        put_file_track(self, operator, name, content_type, data).await
    }
}

/// Write a file too large for one track as a stream
async fn put_file_stream<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    path: &Path,
    size: StorageUnits,
) -> Result<Address, TapedriveError> {
    let flags = client.write_options.flags;
    // a file the SDK encrypts takes its salt from the hash pass, and a file with no name its file track's `key_hash`
    let digest = match (is_encrypted_write(operator, flags, name)?, name.is_empty()) {
        // a refused pass reads as the object error an encrypted write gives for it
        (true, true) | (true, false) => {
            Some(hash_file(path, size).await.map_err(restore_digest_error)?)
        }
        (false, true) => Some(hash_file(path, size).await?),
        (false, false) => None,
    };
    let file = File::open(path).await?;

    let timer = client
        .timer(Operation::WriteStream, Phase::Total)
        .bytes(size.to_bytes());
    let result = write_reader(client, operator, name, content_type, size, digest, file).await;
    timer.finish_result(&result);

    Ok(result?.manifest)
}

/// Write a file that fits one track as it goes on the tape, and check what landed
async fn put_file_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: Vec<u8>,
) -> Result<Address, TapedriveError> {
    let flags = client.write_options.flags;
    let stored = encrypt_if_private(client, operator, flags, name, content_type, data).await?;
    let payload = stored.payload.as_slice();
    let track =
        store_file_track(client, operator, &stored.name, stored.content_type, payload).await?;
    stored.encrypted_by.check_landed(&track)?;

    Ok(track.address())
}

/// Write one track as it is, or on a resume finish or reuse the one the tape holds
async fn store_file_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: &[u8],
) -> Result<CompressedTrack, TapedriveError> {
    let flags = client.write_options.flags;
    if client.write_options.resume {
        return resume_track(client, operator, name, content_type, data, flags).await;
    }
    write_stored_track(client, operator, name, content_type, data, None, flags).await
}

/// Run the hash pass over a file on disk, on a blocking thread
///
/// A pass that is refused fails with an io error. An encrypted write gets
/// its object error back from `restore_digest_error`.
async fn hash_file(path: &Path, size: StorageUnits) -> Result<ContentDigest, TapedriveError> {
    let owned = path.to_path_buf();
    let length = PayloadLength(size.to_bytes());
    let hash = move || hash_path(&owned, length);
    match spawn_blocking(hash).await {
        Ok(digest) => Ok(digest?),
        Err(join) => Err(TapedriveError::Encoding(format!("hash task failed: {join}"))),
    }
}

/// Hash the bytes of a file in blocks of the default size, so it is never whole in memory
fn hash_path(path: &Path, length: PayloadLength) -> io::Result<ContentDigest> {
    let file = fs::File::open(path)?;
    match hash_content(file, DEFAULT_BLOCK_BYTES, length) {
        Ok(digest) => Ok(digest),
        // a read that failed keeps its kind, and the refusal rides inside for an encrypted write to restore
        Err(DigestError::Io(kind)) => Err(io::Error::new(kind, DigestError::Io(kind))),
        Err(error @ (DigestError::BadBlockSize { .. } | DigestError::LengthMismatch)) => {
            Err(io::Error::other(error))
        }
    }
}

#[cfg(test)]
mod tests {
    use tape_api::instruction::MAX_NAME_LEN;
    use tape_core::track::types::TrackFlags;
    use tape_crypto::ed25519::Keypair;
    use tape_crypto::hash::hash;
    use tape_privacy::errors::PrivacyError;
    use tempfile::tempdir;

    use crate::keys::operator::TapeDelegate;
    use crate::keys::tape_key::TapeKey;
    use crate::testing::{Client, Cluster};
    use crate::track::write::UNTYPED_TRACK;
    use crate::config::WriteOptions;

    use super::*;

    const NAME: &[u8] = b"films/a.bin";

    /// A client whose writes carry the private flag
    fn private_client() -> Client {
        let options = WriteOptions {
            flags: TrackFlags::PRIVATE,
            ..WriteOptions::default()
        };

        Cluster::new().client.with_write_options(options)
    }

    // a file that can't be read fails with the io error, encrypted or as given, before any request
    #[tokio::test]
    async fn missing_file() {
        let cluster = Cluster::new();
        let private = private_client();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let missing = Path::new("no-such-file");

        let given = cluster
            .client
            .put_file(&cassette, NAME, UNTYPED_TRACK, missing)
            .await;
        let encrypted = private
            .put_file(&cassette, NAME, UNTYPED_TRACK, missing)
            .await;

        assert!(matches!(given, Err(TapedriveError::Io(_))));
        assert!(matches!(encrypted, Err(TapedriveError::Io(_))));
        assert!(cluster.shelf.lock().expect("shelf").requests.is_empty());
    }

    // a private name too long to store is refused before the file is touched
    #[tokio::test]
    async fn long_name() {
        let private = private_client();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let long = vec![b'a'; MAX_NAME_LEN];
        let missing = Path::new("no-such-file");

        let refused = private
            .put_file(&cassette, &long, UNTYPED_TRACK, missing)
            .await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::NameTooLong { .. }))
        ));
    }

    // a plain name at the limit reaches the file, and one a byte longer is refused before the file is touched
    #[tokio::test]
    async fn long_plain_name() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let fitting = vec![b'a'; MAX_NAME_LEN];
        let long = vec![b'a'; MAX_NAME_LEN + 1];
        let missing = Path::new("no-such-file");

        let reached = cluster
            .client
            .put_file(&cassette, &fitting, UNTYPED_TRACK, missing)
            .await;
        let refused = cluster
            .client
            .put_file(&cassette, &long, UNTYPED_TRACK, missing)
            .await;

        assert!(matches!(reached, Err(TapedriveError::Io(_))));
        assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
        assert!(cluster.shelf.lock().expect("shelf").requests.is_empty());
    }

    // a private write with no read key is stored as given, so a plain file is refused
    #[tokio::test]
    async fn plain_private() {
        let client = private_client();
        let signer = Keypair::new(&mut rand::thread_rng());
        let delegate = TapeDelegate::new(signer, Address::new_unique());
        let folder = tempdir().expect("scratch folder");
        let path = folder.path().join("plain.bin");
        fs::write(&path, b"plain bytes").expect("write file");

        let refused = client.put_file(&delegate, NAME, UNTYPED_TRACK, &path).await;

        assert!(matches!(refused, Err(TapedriveError::Privacy(_))));
    }

    // the hash pass over a file gives the digest of its bytes
    #[tokio::test]
    async fn file_digest() {
        let folder = tempdir().expect("scratch folder");
        let path = folder.path().join("digest.bin");
        let bytes = vec![0x5Au8; DEFAULT_BLOCK_BYTES.0 as usize + 9];
        fs::write(&path, &bytes).expect("write file");
        let size = StorageUnits::from_bytes(bytes.len() as u64);
        let length = PayloadLength(bytes.len() as u64);
        let expected = hash_content(bytes.as_slice(), DEFAULT_BLOCK_BYTES, length).expect("digest");

        let digest = hash_file(&path, size).await.expect("hash file");

        assert_eq!(digest, expected);
    }

    // a wrong length fails with an io error as given, and with an object error once an encrypted write restores it
    #[tokio::test]
    async fn wrong_length() {
        let folder = tempdir().expect("scratch folder");
        let path = folder.path().join("short.bin");
        fs::write(&path, b"two bytes or more").expect("write file");
        let size = StorageUnits::from_bytes(1);

        let given = hash_file(&path, size).await;
        let encrypted = hash_file(&path, size).await.map_err(restore_digest_error);

        assert!(matches!(given, Err(TapedriveError::Io(_))));
        assert!(matches!(encrypted, Err(TapedriveError::Privacy(PrivacyError::Object(_)))));
    }

    // a file's content hash is the hash of its bytes held in memory
    #[tokio::test]
    async fn payload_hash() {
        let folder = tempdir().expect("scratch folder");
        let path = folder.path().join("payload.bin");
        let bytes = vec![0xA5u8; 3 * 1024 * 1024 + 7];
        fs::write(&path, &bytes).expect("write file");
        let size = StorageUnits::from_bytes(bytes.len() as u64);

        let digest = hash_file(&path, size).await.expect("hash file");

        assert_eq!(digest.content_hash(), hash(&bytes));
    }
}
