//! Writes a private file from disk: one track when its sealed size fits one, a stream otherwise

use std::fs;
use std::path::Path;

use tokio::fs::{metadata, read, File};
use tokio::task::spawn_blocking;

use tape_api::program::tapedrive::TrackAddress;
use tape_core::encoding::ErasureCode;
use tape_core::track::types::TrackFlags;
use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_privacy::file::content_digest::{hash_content, ContentDigest};
use tape_privacy::file::types::PlaintextLength;
use tape_privacy::segment::types::DEFAULT_SEGMENT_BYTES;
use tape_protocol::Api;
use tape_rpc::Rpc;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::privacy::errors::PrivacyError;
use crate::privacy::seal::{plan_seal, seal_owned};
use crate::privacy::size::get_stored_size;
use crate::stream::manifest::max_track_size;
use crate::tapedrive::Tapedrive;
use crate::track::write::{resume_track, write_stored_track, UNTYPED_TRACK};

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Write a file from disk as a private object, and return its track address
    ///
    /// The file is stat'ed once. When its sealed size fits one track it is
    /// read whole and sealed as `put_object` seals. A larger file takes a
    /// hash pass on a blocking thread and then streams from a second open, so
    /// it is never whole in memory. The same file under the same name and
    /// content type gives the same stored bytes either way, so a write with
    /// `WriteOptions.resume` on finishes or reuses what an earlier write of
    /// it left on the tape.
    ///
    /// An empty name writes a track with no name. The write must carry the
    /// private flag and the operator must give a read key. A write with no
    /// private flag is refused with `TapedriveError::InvalidArgument`, and an
    /// operator with no read key fails with `PrivacyError::MissingKey`. Both
    /// fail before the file is read.
    pub async fn put_private_file(
        &self,
        operator: &impl TapeOperator,
        name: &[u8],
        content_type: ContentType,
        path: &Path,
    ) -> Result<Address, TapedriveError> {
        let flags = self.write_options.flags;
        if !TrackFlags::is_private(flags) {
            return Err(TapedriveError::InvalidArgument(
                "a private file is sealed, and this write carries no private flag".into(),
            ));
        }
        let sealing = plan_seal(operator, flags, name)?.ok_or(PrivacyError::MissingKey)?;

        let size = StorageUnits::from_bytes(metadata(path).await?.len());
        let profile = self.params().await?.profile;
        if !fits_one_track(size, profile)? {
            let digest = hash_file(path, size).await?;
            let file = File::open(path).await?;
            let receipt = self
                .write_named_stream_with_digest(operator, name, content_type, digest, file)
                .await?;
            return Ok(receipt.manifest);
        }

        let data = read(path).await?;
        let sealed = seal_owned(sealing.key, content_type, data).await?;
        let stored = sealing.name.as_bytes();
        if self.write_options.resume {
            let track =
                resume_track(self, operator, stored, UNTYPED_TRACK, &sealed, flags).await?;
            return Ok(track.address());
        }
        let written = write_stored_track(
            self,
            operator,
            stored,
            UNTYPED_TRACK,
            &sealed,
            None,
            flags,
        )
        .await?;

        Ok(written.track.address())
    }
}

/// Report whether a private file of this plain size fits one track, by its sealed size
fn fits_one_track(size: StorageUnits, profile: ErasureCode) -> Result<bool, PrivacyError> {
    let stored = get_stored_size(size)?;

    Ok(stored.to_bytes() <= max_track_size(profile) as u64)
}

/// Run the hash pass over a file on disk, on a blocking thread
async fn hash_file(path: &Path, size: StorageUnits) -> Result<ContentDigest, TapedriveError> {
    let owned = path.to_path_buf();
    let length = PlaintextLength(size.to_bytes());
    let hash = move || hash_path(&owned, length);
    match spawn_blocking(hash).await {
        Ok(digest) => digest,
        Err(join) => Err(TapedriveError::Encoding(format!("hash task failed: {join}"))),
    }
}

/// Hash the bytes of a file, cut into segments as a seal cuts them
fn hash_path(path: &Path, length: PlaintextLength) -> Result<ContentDigest, TapedriveError> {
    let file = fs::File::open(path)?;
    let digest = hash_content(file, DEFAULT_SEGMENT_BYTES, length).map_err(PrivacyError::File)?;

    Ok(digest)
}

#[cfg(test)]
mod tests {
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_crypto::ed25519::Keypair;
    use tape_privacy::file::errors::FileError;
    use tempfile::tempdir;

    use crate::keys::operator::TapeDelegate;
    use crate::keys::tape_key::TapeKey;
    use crate::privacy::testing::{Client, Cluster};
    use crate::write_options::WriteOptions;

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

    fn largest() -> u64 {
        max_track_size(TAPENET_PROFILE) as u64
    }

    fn fits(bytes: u64) -> bool {
        let size = StorageUnits::from_bytes(bytes);

        fits_one_track(size, TAPENET_PROFILE).expect("sealed size")
    }

    // a write that carries no private flag is refused before the file is read
    #[tokio::test]
    async fn no_private_flag() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let missing = Path::new("no-such-file");

        let refused = cluster
            .client
            .put_private_file(&cassette, NAME, UNTYPED_TRACK, missing)
            .await;

        assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
        assert!(cluster.shelf.lock().expect("shelf").requests.is_empty());
    }

    // an operator that holds no encryption key is refused before the file is read
    #[tokio::test]
    async fn missing_key() {
        let client = private_client();
        let signer = Keypair::new(&mut rand::thread_rng());
        let delegate = TapeDelegate::new(signer, Address::new_unique());
        let missing = Path::new("no-such-file");

        let refused = client
            .put_private_file(&delegate, NAME, UNTYPED_TRACK, missing)
            .await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::MissingKey))
        ));
    }

    // a file that can't be read fails with the io error, for a write that passed both checks
    #[tokio::test]
    async fn missing_file() {
        let client = private_client();
        let cassette = TapeKey::generate();
        let missing = Path::new("no-such-file");

        let refused = client
            .put_private_file(&cassette, NAME, UNTYPED_TRACK, missing)
            .await;

        assert!(matches!(refused, Err(TapedriveError::Io(_))));
    }

    // a file is placed by its sealed size, so one that fits a track only while plain streams
    #[test]
    fn sealed_fit() {
        let sealed = get_stored_size(StorageUnits::from_bytes(largest())).expect("sealed size");
        let overhead = sealed.to_bytes() - largest();
        let fitting = largest() - overhead;

        assert!(fits(0));
        assert!(fits(fitting));
        assert!(!fits(fitting + 1));
        assert!(!fits(largest()));
    }

    // the hash pass over a file gives the digest of its bytes, and a wrong length is refused
    #[tokio::test]
    async fn file_digest() {
        let folder = tempdir().expect("scratch folder");
        let path = folder.path().join("digest.bin");
        let bytes = vec![0x5Au8; DEFAULT_SEGMENT_BYTES.0 as usize + 9];
        fs::write(&path, &bytes).expect("write file");
        let size = StorageUnits::from_bytes(bytes.len() as u64);
        let length = PlaintextLength(bytes.len() as u64);
        let expected =
            hash_content(bytes.as_slice(), DEFAULT_SEGMENT_BYTES, length).expect("digest");

        let digest = hash_file(&path, size).await.expect("hash file");
        let short = hash_file(&path, StorageUnits::from_bytes(1)).await;

        assert_eq!(digest, expected);
        assert!(matches!(
            short,
            Err(TapedriveError::Privacy(PrivacyError::File(FileError::PayloadLength)))
        ));
    }
}
