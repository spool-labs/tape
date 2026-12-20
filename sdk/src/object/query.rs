use std::time::Instant;

use tape_rpc::Rpc;
use tape_core::types::StorageUnits;
use tape_crypto::prelude::Address;
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::object::header::get_plain_size;
use tape_protocol::Api;
use tape_protocol::api::{ApiError, ListObjectsReq, ListObjectsRes};

use super::types::{ListObjectsQuery, ListedObject, ObjectListPage, ObjectMeta};
use crate::bootstrap::counts_against_peer;
use crate::error::TapedriveError;
use crate::tapedrive::Tapedrive;
use crate::track::queryable_peers;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Fetch metadata for a named object without downloading its data.
    pub async fn head_object(
        &self,
        bucket: &Address,
        name: &str,
    ) -> Result<ObjectMeta, TapedriveError> {
        let entry = self.lookup_object_entry(bucket, name.as_bytes()).await?;
        Ok(ObjectMeta {
            size: entry.size.to_bytes(),
            etag: entry.etag,
            content_type: entry.content_type,
            block_time: entry.block_time,
            slot: entry.slot,
        })
    }

    /// Fetch the metadata of a private object by its plain name, with no bytes read
    ///
    /// The size is the plain size, worked out from the stored one. The
    /// content type is the one the chain holds, since the real one is
    /// encrypted inside the object.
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

    /// List one page of objects in a bucket.
    pub async fn list_objects(
        &self,
        bucket: &Address,
        query: ListObjectsQuery,
    ) -> Result<ObjectListPage, TapedriveError> {
        let page = self
            .list_object_page(
                bucket,
                &query.prefix,
                query.delimiter.as_deref(),
                query.cursor,
                query.limit,
            )
            .await?;

        Ok(ObjectListPage {
            objects: page.objects.into_iter().map(ListedObject::from).collect(),
            common_prefixes: page.common_prefixes,
            next_cursor: page.next_cursor,
            is_truncated: page.is_truncated,
        })
    }

    async fn lookup_object_entry(
        &self,
        bucket: &Address,
        name: &[u8],
    ) -> Result<ListedObject, TapedriveError> {
        let page = self
            .list_objects(bucket, ListObjectsQuery::new(name).with_limit(1))
            .await?;

        page.objects
            .into_iter()
            .find(|object| object.name == name)
            .ok_or(TapedriveError::NotFound)
    }

    async fn list_object_page(
        &self,
        bucket: &Address,
        prefix: &[u8],
        delimiter: Option<&[u8]>,
        cursor: Option<Vec<u8>>,
        limit: u32,
    ) -> Result<ListObjectsRes, TapedriveError> {
        let peers = queryable_peers(self).await?;
        // The best peer is asked first, and each outcome feeds the order of the next listing
        let ordered = self.reputation.order(&peers);
        let mut last_error = None;
        let mut saw_not_found = false;

        for node in ordered {
            let req = ListObjectsReq {
                bucket: *bucket,
                prefix: prefix.to_vec(),
                delimiter: delimiter.map(|value| value.to_vec()),
                cursor: cursor.clone(),
                limit,
            };
            let started = Instant::now();
            let error = match self.api.list_objects(node, &req).await {
                Ok(res) => {
                    self.reputation.record_success(node, started.elapsed());
                    return Ok(res);
                }
                Err(error) => error,
            };

            // A peer that answers "no" is healthy, as in the track ladder
            match counts_against_peer(&error) {
                true => self.reputation.record_failure(node),
                false => self.reputation.record_success(node, started.elapsed()),
            }
            match error {
                ApiError::NotFound => saw_not_found = true,
                error => last_error = Some(error),
            }
        }

        Err(finish_object_peer_query(last_error, saw_not_found))
    }
}

fn finish_object_peer_query(last_error: Option<ApiError>, saw_not_found: bool) -> TapedriveError {
    if let Some(error) = last_error {
        TapedriveError::from(error)
    } else if saw_not_found {
        TapedriveError::NotFound
    } else {
        TapedriveError::Peer(ApiError::Other("no responsive peers available".into()))
    }
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::state::Tape;
    use tape_crypto::hash::hash;
    use tape_privacy::errors::PrivacyError;
    use tape_privacy::object::errors::ObjectError;
    use tape_privacy::object::header::get_encrypted_size;

    use crate::bootstrap::QUARANTINE_THRESHOLD;
    use crate::keys::operator::TapeOperator;
    use crate::keys::tape_key::TapeKey;
    use crate::testing::{Cluster, GET_TRACK_DATA, LIST_OBJECTS};

    use super::*;

    const NAME: &[u8] = b"notes/a.txt";
    const PLAIN_BYTES: u64 = 10_240;

    fn read_key() -> ReadKey {
        TapeKey::generate_ed25519().expect("tape key")
            .derive_read_key(&Tape::zeroed())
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
        let encrypted = get_encrypted_size(plain).expect("encrypted size");
        let listed = cluster.list(stored.as_bytes(), encrypted);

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

    // an object too small to be an encrypted one has no plain size
    #[tokio::test]
    async fn short_object() {
        let key = read_key();
        let cluster = Cluster::new();
        let stored = key.encrypt_name(NAME).expect("encrypt");
        cluster.list(stored.as_bytes(), StorageUnits::from_bytes(1));

        let refused = cluster.client.head_private_object(&key, NAME).await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::Object(ObjectError::BudgetTooSmall { .. })))
        ));
    }

    // a listing asks the peer the reputation table ranks first: a timed peer leads, a quarantined one trails
    #[tokio::test]
    async fn reputation_order() {
        let bucket = Address::new_unique();

        let timed = Cluster::with_liar();
        timed
            .client
            .list_objects(&bucket, ListObjectsQuery::new(NAME))
            .await
            .expect("the timed peer answers");

        assert_eq!(timed.count_lies(LIST_OBJECTS), 1);
        assert_eq!(timed.count(LIST_OBJECTS), 0);

        let quarantined = Cluster::with_liar();
        let liar = quarantined.liar_node.expect("liar");
        for _ in 0..QUARANTINE_THRESHOLD {
            quarantined.client.reputation.record_failure(liar);
        }
        quarantined
            .client
            .list_objects(&bucket, ListObjectsQuery::new(NAME))
            .await
            .expect("the other peer answers");

        assert_eq!(quarantined.count_lies(LIST_OBJECTS), 0);
        assert_eq!(quarantined.count(LIST_OBJECTS), 1);
    }

    // a listing passes over a peer that times out, and records the outcome of both peers
    #[tokio::test]
    async fn dead_peer() {
        let cluster = Cluster::with_liar();
        let liar = cluster.liar_node.expect("liar");
        cluster.liar.lock().expect("liar").is_down = true;
        cluster.list(NAME, StorageUnits::from_bytes(PLAIN_BYTES));

        let page = cluster
            .client
            .list_objects(&Address::new_unique(), ListObjectsQuery::new(NAME))
            .await
            .expect("the live peer answers");

        let state = cluster.client.reputation.snapshot().expect("reputation");
        assert_eq!(page.objects.len(), 1);
        assert_eq!(cluster.count_lies(LIST_OBJECTS), 1);
        assert_eq!(cluster.count(LIST_OBJECTS), 1);
        assert_eq!(state.peers[&liar].consecutive_failures, 1);
        assert_eq!(state.peers.len(), 2);
    }
}
