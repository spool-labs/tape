//! Finds the metadata of a private object by its plain name

use tape_core::types::StorageUnits;
use tape_protocol::Api;
use tape_rpc::Rpc;

use crate::error::TapedriveError;
use crate::object::ObjectMeta;
use crate::privacy::read_key::ReadKey;
use crate::privacy::size::get_plain_size;
use crate::tapedrive::Tapedrive;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Fetch the metadata of a private object by its plain name, with no bytes read
    ///
    /// The size is the plain size, worked out from the stored one. The
    /// content type is the one the chain holds, since the real one is sealed
    /// inside the file.
    pub async fn head_private_object(
        &self,
        key: &ReadKey,
        name: &[u8],
    ) -> Result<ObjectMeta, TapedriveError> {
        let stored = key.encrypt_name(name)?;
        let meta = self.head_object(&key.tape(), &stored).await?;
        let size = get_plain_size(StorageUnits::from_bytes(meta.size))?;

        Ok(ObjectMeta {
            size: size.to_bytes(),
            ..meta
        })
    }
}

#[cfg(test)]
mod tests {
    use tape_crypto::hash::hash;
    use tape_privacy::file::errors::FileError;

    use crate::keys::operator::TapeOperator;
    use crate::keys::tape_key::TapeKey;
    use crate::privacy::errors::PrivacyError;
    use crate::privacy::size::get_stored_size;
    use crate::privacy::testing::{Cluster, GET_TRACK_DATA, LIST_OBJECTS};

    use super::*;

    const NAME: &[u8] = b"notes/a.txt";
    const PLAIN_BYTES: u64 = 10_240;

    fn read_key() -> ReadKey {
        TapeKey::generate()
            .derive_read_key()
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    // a head by plain name gives the plain size and the listed etag, and fetches no track data
    #[tokio::test]
    async fn plain_size() {
        let key = read_key();
        let cluster = Cluster::new();
        let stored = key.encrypt_name(NAME).expect("encrypt");
        let plain = StorageUnits::from_bytes(PLAIN_BYTES);
        let sealed = get_stored_size(plain).expect("sealed size");
        let listed = cluster.list(stored.as_bytes(), sealed);

        let meta = cluster
            .client
            .head_private_object(&key, NAME)
            .await
            .expect("head by plain name");

        assert_eq!(meta.size, PLAIN_BYTES);
        assert_eq!(meta.etag, hash(stored.as_bytes()));
        assert_eq!(meta.content_type, listed.content_type);
        assert_eq!(cluster.count(LIST_OBJECTS), 1);
        assert_eq!(cluster.count(GET_TRACK_DATA), 0);
    }

    // a name the tape holds no private object under is not found, also when a public object has it
    #[tokio::test]
    async fn not_found() {
        let key = read_key();
        let cluster = Cluster::new();
        cluster.list(NAME, StorageUnits::from_bytes(PLAIN_BYTES));

        let missing = cluster.client.head_private_object(&key, NAME).await;

        assert!(matches!(missing, Err(TapedriveError::NotFound)));
    }

    // an object too small to be a sealed file has no plain size
    #[tokio::test]
    async fn short_file() {
        let key = read_key();
        let cluster = Cluster::new();
        let stored = key.encrypt_name(NAME).expect("encrypt");
        cluster.list(stored.as_bytes(), StorageUnits::from_bytes(1));

        let refused = cluster.client.head_private_object(&key, NAME).await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::File(FileError::BudgetTooSmall { .. })))
        ));
    }
}
