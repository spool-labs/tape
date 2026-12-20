//! Lands an object's bytes on its tape: size limits, queue path, stream path, checks under the bucket lock, permit settlement.

use std::future::Future;
use std::io;
use std::time::Duration;

use axum::body::Bytes;
use tokio::io::AsyncRead;
use tokio::join;
use tokio::task::JoinHandle;

use tape_core::encoding::ErasureCode;
use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::Hash;
use tape_crypto::address::Address;
use tape_node::features::ingest::pending_tracks::PendingTracks;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_sdk::error::TapedriveError;
use tape_sdk::stream::manifest::{max_single_tape_stream_size, max_track_size};
use tape_sdk::track::plan::content_etag_named;
use tape_store::TapeStore;
use tape_store_api::Store;

use crate::http::handlers::resolve::resolve_object;
use crate::http::handlers::s3::authz::WritePermit;
use crate::http::handlers::s3::clock::now_unix;
use crate::http::handlers::s3::conditional::{Preconditions, check_write};
use crate::http::handlers::s3::error::S3Error;
use crate::http::handlers::s3::stored_names::{
    StoredNames, check_twin, get_current_etag, remove_twin,
};
use crate::http::handlers::s3::write::S3WriteContext;
use crate::http::handlers::s3::write_error::s3_write_error;
use crate::http::state::AppState;
use crate::staging::StagingStore;
use super::body::{body_producer_error, stop_producer};

/// Seconds an S3 client waits before retrying a write the queue had no room for.
const QUEUE_FULL_RETRY_AFTER: Duration = Duration::from_secs(5);

/// The largest object this gateway writes: the configured ceiling, held to
/// the per-stream limit of the network's code
pub fn max_object_size(configured: usize, profile: ErasureCode) -> u64 {
    (configured as u64).min(max_single_tape_stream_size(profile))
}

/// Objects past this size stream onto segment tracks at the request
///
/// The drain writes anything over one track as a stream, and a stream's ETag
/// is its manifest's. Only an object that fits one track can be queued and
/// answered up front with the single-track ETag the index will record.
pub fn stream_threshold(max_buffered_bytes: usize, profile: ErasureCode) -> u64 {
    (max_buffered_bytes as u64).min(max_track_size(profile) as u64)
}

/// Refuse a write the queue has no room for, before any budget is reserved.
pub fn check_queue_budget<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    size: u64,
) -> Result<(), S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let max_queued_bytes = state.context.config.gateway.s3.max_queued_bytes;
    if state.staging.is_over_budget(size, max_queued_bytes) {
        return Err(S3Error::slow_down(QUEUE_FULL_RETRY_AFTER));
    }
    Ok(())
}

/// Queue a buffered object and acknowledge it with the ETag the index will record.
///
/// The queued entry keeps `flags` for the drain's write and for reads while it waits.
pub async fn enqueue_put<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    permit: WritePermit,
    tape: Address,
    names: &StoredNames,
    content_type: ContentType,
    flags: u64,
    data: Bytes,
    preconditions: &Preconditions,
) -> Result<Hash, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let size = data.len() as u64;
    let queued = queue_put(
        state.context.store.as_ref(),
        state.staging.as_ref(),
        state.context.pending.as_ref(),
        state.context.params().profile,
        tape,
        names,
        content_type,
        flags,
        data,
        preconditions,
    )
    .await;
    settle(permit, state, size, queued)
}

/// Stream an object onto segment tracks under the bucket lock and record the landed put
///
/// The bytes go out as the reader gives them, under `names.name`. `producer`
/// is the request-body task feeding `reader`, when there is one. The object's
/// tracks get `flags` added to the tape's flags.
pub async fn stream_object<Db, Cluster, Blockchain, Reader>(
    state: &AppState<Db, Cluster, Blockchain>,
    write_ctx: &S3WriteContext,
    permit: WritePermit,
    tape: Address,
    names: &StoredNames,
    content_type: ContentType,
    flags: u64,
    size: u64,
    preconditions: &Preconditions,
    reader: Reader,
    producer: Option<JoinHandle<io::Result<()>>>,
    resume: bool,
) -> Result<Hash, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
    Reader: AsyncRead + Unpin,
{
    let write = write_ctx.write_object_stream(
        state.context.as_ref(),
        tape,
        names.name.as_bytes(),
        content_type,
        StorageUnits::from_bytes(size),
        reader,
        resume,
        flags,
    );
    land_stream(
        state,
        permit,
        tape,
        names,
        content_type,
        flags,
        size,
        preconditions,
        write,
        producer,
        resume,
    )
    .await
}

/// Run one stream write under the bucket lock and record the put it lands
///
/// `write` gives the ETag and the manifest track of an object stored under
/// `names.name` at `size` bytes. It runs once the lock is held and the write
/// is weighed against what the S3 key holds. `producer` is the request-body
/// task feeding it, when there is one. A failed producer is the root cause of
/// a failed write.
pub async fn land_stream<Db, Cluster, Blockchain, Write>(
    state: &AppState<Db, Cluster, Blockchain>,
    permit: WritePermit,
    tape: Address,
    names: &StoredNames,
    content_type: ContentType,
    flags: u64,
    size: u64,
    preconditions: &Preconditions,
    write: Write,
    producer: Option<JoinHandle<io::Result<()>>>,
    is_resumed: bool,
) -> Result<Hash, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
    Write: Future<Output = Result<(Hash, Address), TapedriveError>>,
{
    let store = state.context.store.as_ref();
    let staging = state.staging.as_ref();
    let pending = state.context.pending.as_ref();

    // The bucket lock spans the chain write so the key cannot change under the condition.
    let _guard = staging.lock_tape(tape).await;
    if let Err(error) = check_put(store, staging, pending, preconditions, tape, names) {
        permit.refund(state);
        if let Some(producer) = producer {
            stop_producer(producer).await;
        }
        return Err(error);
    }

    let (written, produced) = match producer {
        Some(producer) => {
            let (written, produced) = join!(write, producer);
            (written, Some(produced))
        }
        None => (write.await, None),
    };
    let (etag, manifest) = match written {
        Ok(written) => {
            permit.commit(state, size);
            written
        }
        Err(error) => {
            permit.refund(state);
            let body_error = produced.and_then(body_producer_error);
            return Err(body_error.unwrap_or_else(|| s3_write_error(error)));
        }
    };
    let name = names.name.as_bytes();
    // a resumed upload can share chunks with the file it replaces, so that file stays for a sweep
    let replaced = match is_resumed {
        true => None,
        false => find_replaced(store, staging, tape, name, manifest)?,
    };
    staging
        .enqueue_landed_put(tape, name, size, content_type, etag, now_unix(), manifest, flags, replaced)
        .await
        .map_err(|error| S3Error::Internal(error.to_string()))?;
    remove_twin(store, staging, pending, tape, names).await?;
    Ok(etag)
}

/// Weigh a write's conditional headers against the ETag of the object its S3 key holds, the write queue first.
pub fn check_conditional_write<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    pending: &PendingTracks,
    preconditions: &Preconditions,
    tape: Address,
    names: &StoredNames,
) -> Result<(), S3Error> {
    if !preconditions.has_tag_condition() {
        return Ok(());
    }
    let current = get_current_etag(store, staging, pending, tape, names)?;
    check_write(preconditions, current)
}

/// Commit the permit on a successful buffered write; refund and map the error
/// otherwise.
pub fn settle<T, E, Db, Cluster, Blockchain>(
    permit: WritePermit,
    state: &AppState<Db, Cluster, Blockchain>,
    size: u64,
    result: Result<T, E>,
) -> Result<T, E>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    match &result {
        Ok(_) => permit.commit(state, size),
        Err(_) => permit.refund(state),
    }
    result
}

/// Queue an object under its stored name in place of whatever its S3 key held, and return the ETag the index will record
async fn queue_put<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    pending: &PendingTracks,
    profile: ErasureCode,
    tape: Address,
    names: &StoredNames,
    content_type: ContentType,
    flags: u64,
    data: Bytes,
    preconditions: &Preconditions,
) -> Result<Hash, S3Error> {
    // The name trailer shares the inline budget with the payload, so the
    // ETag has to follow the same inline-or-coded decision the write makes.
    let name = names.name.as_bytes();
    let computed = content_etag_named(profile, name, data.clone())
        .await
        .map_err(s3_write_error)?;

    // Two conditional writes on one key are decided one after the other.
    let _guard = staging.lock_tape(tape).await;
    check_put(store, staging, pending, preconditions, tape, names)?;

    // The enqueue wakes the drain, so the encode goes in first.
    if let Some(plan) = computed.plan {
        staging.stage_plan(computed.etag, plan);
    }
    staging
        .enqueue_put(tape, name, Vec::from(data), content_type, computed.etag, now_unix(), flags)
        .await
        .map_err(|error| S3Error::Internal(error.to_string()))?;
    remove_twin(store, staging, pending, tape, names).await?;

    Ok(computed.etag)
}

/// Weigh a put against what its S3 key holds: its conditional headers, then an
/// object of the other kind that the put could not remove
fn check_put<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    pending: &PendingTracks,
    preconditions: &Preconditions,
    tape: Address,
    names: &StoredNames,
) -> Result<(), S3Error> {
    check_conditional_write(store, staging, pending, preconditions, tape, names)?;
    check_twin(store, staging, pending, tape, names)
}

/// Find the track a stored name held before a streamed upload landed on it as `landed`
///
/// The queue answers first, since it is ahead of the object index.
fn find_replaced<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    tape: Address,
    name: &[u8],
    landed: Address,
) -> Result<Option<Address>, S3Error> {
    let queued = staging
        .landed_put_track(tape, name)
        .map_err(|error| S3Error::Internal(error.to_string()))?;
    let held = match queued {
        Some(track) => Some(track),
        None => resolve_object(store, tape, name)
            .map_err(|error| S3Error::Internal(error.to_string()))?
            .map(|object| object.track_address),
    };

    Ok(held.filter(|held| *held != landed))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::tape::TapeFlags;
    use tape_core::track::types::TrackFlags;
    use tape_core::types::{EpochNumber, TapeNumber, TrackNumber};
    use tape_node::config::gateway::S3Config;
    use tape_privacy::decrypt::header::EncryptedHeader;
    use tape_privacy::encrypt::object::encrypt_object;
    use tape_privacy::keys::read_key::ReadKey;
    use tape_privacy::object::header::HEADER_BYTES;
    use tape_privacy::object::types::PlaintextOffset;
    use tape_sdk::keys::operator::TapeOperator;
    use tape_sdk::keys::tape_key::TapeKey;
    use tape_sdk::track::plan::private_content_etag;
    use tape_store::ops::{ObjectListOps, TapeOps};
    use tape_store::types::{ObjectListEntry, PendingOp, PendingWrite, TapeInfo};
    use tape_store_memory::MemoryStore;

    use crate::encryption_keys::TapeKeys;
    use crate::http::handlers::s3::listing::merged::find_subslice;
    use crate::http::handlers::s3::upload::private::get_encrypted_upload_size;
    use super::*;

    const S3_KEY: &str = "notes/2026/plan.txt";
    const PLAIN_NOTE: &[u8] = b"the plan nobody else should read";
    const TAPE_NUMBER: TapeNumber = TapeNumber(1);

    /// One tape's stores, with nothing confirmed and nothing queued
    struct Stores {
        tape: Address,
        store: Arc<TapeStore<MemoryStore>>,
        staging: StagingStore<MemoryStore>,
        pending: PendingTracks,
    }

    fn stores() -> Stores {
        let tape = Address::new_unique();
        let store = Arc::new(TapeStore::new(MemoryStore::new()));
        let staging = StagingStore::try_new(store.clone()).expect("open queue");
        let row = TapeInfo::new(TAPE_NUMBER, TapeFlags::NONE, EpochNumber(100), TrackNumber(0));
        store.put_tape(tape, row).expect("tape row");

        Stores {
            tape,
            store,
            staging,
            pending: PendingTracks::new(),
        }
    }

    /// Index an object under a stored name, as a write that landed and certified
    fn index_object(stores: &Stores, name: &str, etag: Hash) {
        let entry = ObjectListEntry {
            size: StorageUnits::from_bytes(10),
            etag,
            block_time: Some(1),
            slot: Default::default(),
            data_tape: stores.tape,
            tape_number: TAPE_NUMBER,
            track_number: TrackNumber(1),
            track: Address::new_unique(),
            value_kind: 0,
            content_type: ContentType::Unknown,
        };
        stores
            .store
            .put_object_entry(stores.tape, name.as_bytes(), entry)
            .expect("index entry");
    }

    fn tape_keys() -> TapeKeys {
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let enc_key = cassette
            .encryption_key()
            .expect("derive encryption key")
            .expect("a cassette gives an encryption key");
        TapeKeys::try_new(cassette.address(), enc_key).expect("tape keys")
    }

    fn read_key_at(keys: &TapeKeys, encryption_index: u16) -> ReadKey {
        keys.read_key_for(TAPE_NUMBER.as_u64(), 0, encryption_index)
            .expect("read key")
    }

    async fn put(
        stores: &Stores,
        names: &StoredNames,
        flags: u64,
        data: Vec<u8>,
        preconditions: &Preconditions,
    ) -> Result<Hash, S3Error> {
        queue_put(
            &stores.store,
            &stores.staging,
            &stores.pending,
            TAPENET_PROFILE,
            stores.tape,
            names,
            ContentType::Unknown,
            flags,
            Bytes::from(data),
            preconditions,
        )
        .await
    }

    /// Queue a plain private body as the gateway does with the tape's key: encrypted
    /// under its S3 key, under its encrypted name
    async fn put_encrypted(
        stores: &Stores,
        keys: &TapeKeys,
        read_key: &ReadKey,
        body: &[u8],
        preconditions: &Preconditions,
    ) -> Result<Hash, S3Error> {
        let names = StoredNames::try_new(Some(keys), S3_KEY, TrackFlags::PRIVATE)?;
        let encrypted =
            encrypt_object(read_key, S3_KEY.as_bytes(), ContentType::TextPlain, body.to_vec())
                .map_err(TapedriveError::from)
                .map_err(s3_write_error)?;

        put(stores, &names, TrackFlags::PRIVATE, encrypted.data, preconditions).await
    }

    fn queued_row(stores: &Stores, name: &str) -> (PendingWrite, Vec<u8>) {
        let write = stores
            .staging
            .entry(stores.tape, name.as_bytes())
            .expect("queue entry")
            .expect("a queued write");
        let bytes = stores
            .staging
            .bytes(stores.tape, name.as_bytes())
            .expect("queued bytes")
            .expect("a queued payload");

        (write, bytes)
    }

    /// Decrypt stored bytes as the object under a plain name, with the SDK's header and range
    fn decrypt_stored(read_key: &ReadKey, name: &str, stored: &[u8]) -> (Vec<u8>, ContentType) {
        let stored_size = StorageUnits::from_bytes(stored.len() as u64);
        let head = &stored[..HEADER_BYTES];
        let header = EncryptedHeader::try_new(read_key, name.as_bytes(), head, stored_size)
            .expect("check the head");
        let meta = header.meta();
        let whole = PlaintextOffset(0)..PlaintextOffset(meta.size.to_bytes());
        let mut range = header.into_range(whole).expect("start the range");
        let span = range.byte_range();
        let fetched = &stored[span.start.0 as usize..span.end.0 as usize];
        let plain = range.decrypt_next(fetched).expect("decrypt the stored bytes");
        range.finish().expect("finish the decrypt");

        (plain, meta.content_type)
    }

    // one track caps the queue path even when the buffer is larger
    #[test]
    fn threshold() {
        let track = max_track_size(TAPENET_PROFILE) as u64;
        let buffer = 256 * 1024 * 1024;
        assert!(track < buffer as u64);
        assert_eq!(stream_threshold(buffer, TAPENET_PROFILE), track);
        assert_eq!(stream_threshold(5 * 1024 * 1024, TAPENET_PROFILE), 5 * 1024 * 1024);
    }

    // the object ceiling holds to the network's per-stream limit
    #[test]
    fn object_ceiling() {
        let stream_limit = max_single_tape_stream_size(TAPENET_PROFILE);
        assert_eq!(max_object_size(usize::MAX, TAPENET_PROFILE), stream_limit);
        assert_eq!(max_object_size(1024, TAPENET_PROFILE), 1024);
        let default = S3Config::default().max_object_bytes as u64;
        assert_eq!(default, 4 * 1024 * 1024 * 1024 * 1024);
        assert!(stream_limit < default);
    }

    // the queue holds a plain private upload encrypted under its encrypted name, and the SDK decrypts it under the same key and plain name
    #[tokio::test]
    async fn encrypted_put_decrypts() {
        let stores = stores();
        let keys = tape_keys();
        let read_key = read_key_at(&keys, 0);
        let stored_name = keys.encrypt_name(S3_KEY.as_bytes()).expect("encrypt the key");
        let preconditions = Preconditions::default();

        let etag = put_encrypted(&stores, &keys, &read_key, PLAIN_NOTE, &preconditions)
            .await
            .expect("queue the encrypted put");

        let (write, stored) = queued_row(&stores, &stored_name);
        let (plain, content_type) = decrypt_stored(&read_key, S3_KEY, &stored);
        assert_eq!(plain, PLAIN_NOTE);
        assert_eq!(content_type, ContentType::TextPlain);
        assert!(find_subslice(&stored, PLAIN_NOTE).is_none());
        let stored_size = get_encrypted_upload_size(PLAIN_NOTE.len() as u64).expect("encrypted size");
        assert_eq!(stored.len() as u64, stored_size);
        let PendingOp::Put { etag: queued_etag, size, content_type, flags, .. } = write.op else {
            panic!("the encrypted upload should queue a put");
        };
        assert_eq!(queued_etag, etag);
        assert_eq!(size, stored.len() as u64);
        assert_eq!(content_type, ContentType::Unknown);
        assert!(TrackFlags::is_private(flags));
        assert!(stores.staging.entry(stores.tape, S3_KEY.as_bytes()).expect("entry").is_none());
    }

    // bumping encryption_index stamps the new index on write while keeping the same stored name and decrypting across indices
    #[tokio::test]
    async fn encrypted_put_across_encryption_indices() {
        let stores = stores();
        let keys = tape_keys();
        let rk_v0 = read_key_at(&keys, 0);
        let rk_v1 = read_key_at(&keys, 1);
        let stored_name = keys.encrypt_name(S3_KEY.as_bytes()).expect("encrypt the key");
        let preconditions = Preconditions::default();

        let etag_v0 = put_encrypted(&stores, &keys, &rk_v0, PLAIN_NOTE, &preconditions)
            .await
            .expect("v0 put");
        let (_, stored_v0) = queued_row(&stores, &stored_name);

        let etag_v1 = put_encrypted(&stores, &keys, &rk_v1, PLAIN_NOTE, &preconditions)
            .await
            .expect("v1 put");
        let (_, stored_v1) = queued_row(&stores, &stored_name);

        // Same plaintext produces distinct ciphertext/ETag across key versions, while v1 ReadKey decrypts both.
        assert_ne!(etag_v0, etag_v1);
        assert_ne!(stored_v0, stored_v1);
        assert_eq!(decrypt_stored(&rk_v1, S3_KEY, &stored_v0).0, PLAIN_NOTE);
        assert_eq!(decrypt_stored(&rk_v1, S3_KEY, &stored_v1).0, PLAIN_NOTE);
    }

    // the same plain upload queues the same stored bytes and gets the ETag a private write of it stores
    #[tokio::test]
    async fn encrypted_put_repeats() {
        let stores = stores();
        let keys = tape_keys();
        let read_key = read_key_at(&keys, 0);
        let stored_name = keys.encrypt_name(S3_KEY.as_bytes()).expect("encrypt the key");
        let preconditions = Preconditions::default();
        let expected = private_content_etag(
            TAPENET_PROFILE,
            &read_key,
            S3_KEY.as_bytes(),
            ContentType::TextPlain,
            PLAIN_NOTE.to_vec(),
        )
        .await
        .expect("the etag of a private write");

        let first = put_encrypted(&stores, &keys, &read_key, PLAIN_NOTE, &preconditions).await;
        let (_, first_stored) = queued_row(&stores, &stored_name);
        let again = put_encrypted(&stores, &keys, &read_key, PLAIN_NOTE, &preconditions).await;
        let (_, again_stored) = queued_row(&stores, &stored_name);
        let changed =
            put_encrypted(&stores, &keys, &read_key, b"another plan", &preconditions).await;

        assert_eq!(first.expect("first put"), expected);
        assert_eq!(again.expect("second put"), expected);
        assert_eq!(first_stored, again_stored);
        assert_ne!(changed.expect("changed put"), expected);
    }

    // a private put takes the place of the public object under its plain name, and a public put of the private one
    #[tokio::test]
    async fn put_replaces_twin() {
        let private_over_public = stores();
        let public_over_private = stores();
        let keys = tape_keys();
        let read_key = read_key_at(&keys, 0);
        let stored_name = keys.encrypt_name(S3_KEY.as_bytes()).expect("encrypt the key");
        let public = StoredNames::try_new(Some(&keys), S3_KEY, TrackFlags::NONE).expect("names");
        let preconditions = Preconditions::default();
        index_object(&private_over_public, S3_KEY, Hash([1u8; 32]));
        index_object(&public_over_private, &stored_name, Hash([1u8; 32]));

        put_encrypted(&private_over_public, &keys, &read_key, PLAIN_NOTE, &preconditions)
            .await
            .expect("private put");
        put(&public_over_private, &public, TrackFlags::NONE, PLAIN_NOTE.to_vec(), &preconditions)
            .await
            .expect("public put");

        let staging = &private_over_public.staging;
        let tape = private_over_public.tape;
        assert!(staging.is_deleted(tape, S3_KEY.as_bytes()).expect("plain name"));
        assert!(!staging.is_deleted(tape, stored_name.as_bytes()).expect("stored name"));
        let staging = &public_over_private.staging;
        let tape = public_over_private.tape;
        assert!(staging.is_deleted(tape, stored_name.as_bytes()).expect("stored name"));
        let (_, plain) = queued_row(&public_over_private, S3_KEY);
        assert_eq!(plain, PLAIN_NOTE);
    }

    // a put on a tape with no key lands under its S3 key as sent and touches no other name
    #[tokio::test]
    async fn unkeyed_put() {
        let stores = stores();
        let names = StoredNames::try_new(None, S3_KEY, TrackFlags::NONE).expect("names");
        let preconditions = Preconditions::default();

        put(&stores, &names, TrackFlags::NONE, PLAIN_NOTE.to_vec(), &preconditions)
            .await
            .expect("public put");

        let (_, stored) = queued_row(&stores, S3_KEY);
        assert_eq!(stored, PLAIN_NOTE);
        assert_eq!(stores.staging.entries(stores.tape).expect("entries").len(), 1);
    }

    // a create-only private put is refused when its key holds a public object, and nothing is queued
    #[tokio::test]
    async fn conditional_twin() {
        let stores = stores();
        let keys = tape_keys();
        let read_key = read_key_at(&keys, 0);
        let create_only = Preconditions {
            if_none_match: Some("*".to_string()),
            ..Default::default()
        };
        index_object(&stores, S3_KEY, Hash([1u8; 32]));

        let refused = put_encrypted(&stores, &keys, &read_key, PLAIN_NOTE, &create_only).await;

        assert!(matches!(refused, Err(S3Error::PreconditionFailed)));
        assert!(stores.staging.entries(stores.tape).expect("entries").is_empty());
    }
}
