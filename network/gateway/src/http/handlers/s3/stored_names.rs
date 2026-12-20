//! Works out the stored names of an S3 key on a tape, and replaces or deletes the object under them
//!
//! A tape stores an object under its S3 key. When this gateway holds the
//! tape's encryption key, a private object sits under the encrypted form of
//! its S3 key and a public one under the S3 key itself. One S3 key holds one
//! object, so a put removes the object of the other kind and a delete removes
//! whichever is there.

use tape_api::instruction::MAX_NAME_LEN;
use tape_core::tape::TapeFlags;
use tape_core::track::types::TrackFlags;
use tape_crypto::Hash;
use tape_crypto::address::Address;
use tape_node::features::ingest::pending_tracks::PendingTracks;
use tape_privacy::errors::PrivacyError;
use tape_store::TapeStore;
use tape_store::error::TapeStoreError;
use tape_store::ops::{TapeOps, TrackOps};
use tape_store::types::PendingOp;
use tape_store_api::Store;

use crate::encryption_keys::TapeKeys;
use crate::http::handlers::resolve::{resolve_object_with_pending, resolve_readable_with_pending};
use crate::staging::StagingStore;
use super::error::S3Error;

/// One S3 key's stored names on a tape
pub struct StoredNames {
    /// A write lands under this name
    pub name: String,
    /// The S3 key's object of the other kind sits under this name. Only a
    /// tape with an encryption key at this gateway has one
    pub twin: Option<String>,
}

impl StoredNames {
    /// Work out where a write with `flags` to an S3 key lands
    ///
    /// `keys` is the tape's static key bundle when this gateway holds the tape's
    /// encryption key. A private write then lands under the encrypted key,
    /// and one whose encrypted key is too long to store is refused. With no
    /// keys every write lands under the S3 key as it was sent.
    pub fn try_new(keys: Option<&TapeKeys>, key: &str, flags: u64) -> Result<Self, S3Error> {
        let Some(keys) = keys else {
            return Ok(Self {
                name: key.to_string(),
                twin: None,
            });
        };

        let encrypted = encrypt_key(keys, key)?;
        let (name, other) = match TrackFlags::is_private(flags) {
            true => (encrypted.ok_or_else(long_key)?, Some(key.to_string())),
            false => (key.to_string(), encrypted),
        };

        // A key made of empty parts encrypts to itself and has one stored name.
        let twin = match other {
            Some(other) if other != name => Some(other),
            Some(_) | None => None,
        };
        Ok(Self { name, twin })
    }

    /// List every stored name of the S3 key, the write's own name first
    pub fn all(&self) -> Vec<&str> {
        let mut names = vec![self.name.as_str()];
        names.extend(self.twin.as_deref());

        names
    }
}

/// Encrypt an S3 key into the name its private object is stored under
///
/// Returns nothing for a key too long to store once encrypted. No private
/// object sits under such a key.
pub fn encrypt_key(keys: &TapeKeys, key: &str) -> Result<Option<String>, S3Error> {
    let encrypted = keys.encrypt_name(key.as_bytes());
    if let Err(PrivacyError::NameTooLong { .. }) = encrypted {
        return Ok(None);
    }

    match encrypted {
        Ok(stored) => Ok(Some(stored)),
        Err(error) => Err(S3Error::Internal(format!("encrypt object key: {error}"))),
    }
}

/// Get the ETag of the object stored under an S3 key now, looking in the write queue first
pub fn get_current_etag<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    pending: &PendingTracks,
    tape: Address,
    names: &StoredNames,
) -> Result<Option<Hash>, S3Error> {
    for name in names.all() {
        let readable =
            resolve_readable_with_pending(store, staging, pending, tape, name.as_bytes())
                .map_err(store_error)?;
        if let Some(readable) = readable {
            return Ok(Some(readable.etag()));
        }
    }

    Ok(None)
}

/// Refuse a put whose S3 key holds an object of the other kind that the chain won't delete
///
/// The put would leave the key with two objects. The caller holds the tape's write lock.
pub fn check_twin<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    pending: &PendingTracks,
    tape: Address,
    names: &StoredNames,
) -> Result<(), S3Error> {
    let Some(twin) = names.twin.as_deref() else {
        return Ok(());
    };
    if !is_held(store, staging, pending, tape, twin)? {
        return Ok(());
    }
    if is_immutable(store, pending, tape, twin)? {
        return Err(S3Error::AccessDenied(
            "the key holds an immutable object, and this write can't replace it".to_string(),
        ));
    }

    Ok(())
}

/// Queue a delete of the object of the other kind a put's S3 key held, so the key keeps one object
///
/// The caller holds the tape's write lock and has queued or landed the put.
pub async fn remove_twin<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    pending: &PendingTracks,
    tape: Address,
    names: &StoredNames,
) -> Result<(), S3Error> {
    let Some(twin) = names.twin.as_deref() else {
        return Ok(());
    };
    if !is_held(store, staging, pending, tape, twin)? {
        return Ok(());
    }

    staging
        .enqueue_delete(tape, twin.as_bytes())
        .await
        .map_err(store_error)
}

/// Queue a delete of every object an S3 key holds, and report whether it held one
///
/// An immutable object refuses the whole delete: the chain refuses it, and a
/// queued one would hide the object for nothing. The caller holds the tape's
/// write lock.
pub async fn delete_held<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    pending: &PendingTracks,
    tape: Address,
    names: &StoredNames,
) -> Result<bool, S3Error> {
    let mut held = Vec::new();
    for name in names.all() {
        if is_held(store, staging, pending, tape, name)? {
            held.push(name);
        }
    }
    for name in &held {
        if is_immutable(store, pending, tape, name)? {
            return Err(immutable_object());
        }
    }

    // Hidden from readers the moment this is queued.
    for name in &held {
        staging
            .enqueue_delete(tape, name.as_bytes())
            .await
            .map_err(store_error)?;
    }

    Ok(!held.is_empty())
}

/// S3 Object Lock answers a delete of a locked object with 403
pub fn immutable_object() -> S3Error {
    S3Error::AccessDenied("the object is immutable and can't be deleted".to_string())
}

/// Whether a stored name has anything to delete
fn is_held<Db: Store>(
    store: &TapeStore<Db>,
    staging: &StagingStore<Db>,
    pending: &PendingTracks,
    tape: Address,
    name: &str,
) -> Result<bool, S3Error> {
    // A queued put is there whatever the index holds, and a queued delete hides what it holds.
    let queued = staging.entry(tape, name.as_bytes()).map_err(store_error)?;
    if let Some(write) = queued {
        return Ok(matches!(write.op, PendingOp::Put { .. }));
    }

    let indexed =
        resolve_object_with_pending(store, pending, tape, name.as_bytes()).map_err(store_error)?;
    Ok(indexed.is_some())
}

/// Whether the object under a stored name can't be deleted: every track on an
/// immutable tape, and any track written with the flag
fn is_immutable<Db: Store>(
    store: &TapeStore<Db>,
    pending: &PendingTracks,
    tape: Address,
    name: &str,
) -> Result<bool, S3Error> {
    let in_store = store.get_tape(tape).map_err(store_error)?;
    let info = pending.apply_to_tape(tape, in_store);
    if info.is_some_and(|info| TapeFlags::is_immutable(info.flags)) {
        return Ok(true);
    }

    let indexed =
        resolve_object_with_pending(store, pending, tape, name.as_bytes()).map_err(store_error)?;
    let Some(resolved) = indexed else {
        return Ok(false);
    };
    let in_store = store.get_track(resolved.track_address).map_err(store_error)?;
    let track = pending.apply_to_track(resolved.track_address, in_store);
    Ok(track.is_some_and(|track| track.is_immutable()))
}

/// The answer to a private upload whose key can't be stored once encrypted
fn long_key() -> S3Error {
    S3Error::InvalidRequest(format!(
        "object key takes more than {MAX_NAME_LEN} bytes once encrypted"
    ))
}

fn store_error(error: TapeStoreError) -> S3Error {
    S3Error::Internal(format!("object lookup: {error}"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tape_api::program::tapedrive::TrackAddress;
    use tape_core::spooler::VirtualGroup;
    use tape_core::track::types::{CompressedTrack, KeyKind, TrackState, ValueKind};
    use tape_core::types::{ContentType, EpochNumber, StorageUnits, TapeNumber, TrackNumber};
    use tape_sdk::keys::operator::TapeOperator;
    use tape_sdk::keys::tape_key::TapeKey;
    use tape_store::ops::ObjectListOps;
    use tape_store::types::{ObjectListEntry, TapeInfo};
    use tape_store_memory::MemoryStore;

    use super::*;

    const KEY: &str = "photos/2026/a.jpg";
    const TAPE_NUMBER: TapeNumber = TapeNumber(1);

    /// A tape's stores, with nothing confirmed and nothing queued
    struct Shelf {
        tape: Address,
        store: Arc<TapeStore<MemoryStore>>,
        staging: StagingStore<MemoryStore>,
        pending: PendingTracks,
    }

    impl Shelf {
        /// A tape reserved with `flags`
        fn new(flags: u64) -> Self {
            let tape = Address::new_unique();
            let store = Arc::new(TapeStore::new(MemoryStore::new()));
            let staging = StagingStore::try_new(store.clone()).expect("open queue");
            let row = TapeInfo::new(TAPE_NUMBER, flags, EpochNumber(100), TrackNumber(0));
            store.put_tape(tape, row).expect("tape row");

            Self {
                tape,
                store,
                staging,
                pending: PendingTracks::new(),
            }
        }

        /// Index a certified object under a stored name, on a track with `flags`
        fn index(&self, name: &str, flags: u64, etag: Hash) {
            let track = CompressedTrack {
                tape: self.tape,
                tape_number: TAPE_NUMBER,
                key_hash: Hash::new_unique(),
                track_number: TrackNumber(1),
                key_kind: KeyKind::Name as u8,
                value_kind: ValueKind::Coded as u8,
                state: TrackState::Certified as u8,
                flags: flags as u8,
                reserved: [0; 4],
                size: StorageUnits::from_bytes(10),
                group: VirtualGroup(0),
                value_hash: Hash::new_unique(),
            };
            let address = track.address();
            self.store.put_track(address, track).expect("track row");
            let entry = ObjectListEntry {
                size: StorageUnits::from_bytes(10),
                etag,
                block_time: Some(1),
                slot: Default::default(),
                data_tape: self.tape,
                tape_number: TAPE_NUMBER,
                track_number: TrackNumber(1),
                track: address,
                value_kind: ValueKind::Coded as u64,
                content_type: ContentType::Unknown,
            };
            self.store
                .put_object_entry(self.tape, name.as_bytes(), entry)
                .expect("index entry");
        }

        /// Queue a put under a stored name
        async fn queue(&self, name: &str, etag: Hash) {
            self.staging
                .enqueue_put(
                    self.tape,
                    name.as_bytes(),
                    b"queued".to_vec(),
                    ContentType::Unknown,
                    etag,
                    1_700_000_000,
                    TrackFlags::NONE,
                )
                .await
                .expect("enqueue put");
        }

        fn is_delete_queued(&self, name: &str) -> bool {
            self.staging
                .is_deleted(self.tape, name.as_bytes())
                .expect("queue entry")
        }

        fn has_entry(&self, name: &str) -> bool {
            self.staging
                .entry(self.tape, name.as_bytes())
                .expect("queue entry")
                .is_some()
        }

        fn etag(&self, names: &StoredNames) -> Option<Hash> {
            get_current_etag(&self.store, &self.staging, &self.pending, self.tape, names)
                .expect("current etag")
        }

        fn check(&self, names: &StoredNames) -> Result<(), S3Error> {
            check_twin(&self.store, &self.staging, &self.pending, self.tape, names)
        }

        async fn remove(&self, names: &StoredNames) {
            remove_twin(&self.store, &self.staging, &self.pending, self.tape, names)
                .await
                .expect("remove twin");
        }

        async fn delete(&self, names: &StoredNames) -> Result<bool, S3Error> {
            delete_held(&self.store, &self.staging, &self.pending, self.tape, names).await
        }
    }

    fn tape_keys() -> TapeKeys {
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let enc_key = cassette
            .encryption_key()
            .expect("derive encryption key")
            .expect("a cassette gives an encryption key");
        TapeKeys::try_new(cassette.address(), enc_key).expect("tape keys")
    }

    fn private_names(keys: &TapeKeys) -> StoredNames {
        StoredNames::try_new(Some(keys), KEY, TrackFlags::PRIVATE).expect("private names")
    }

    fn public_names(keys: &TapeKeys) -> StoredNames {
        StoredNames::try_new(Some(keys), KEY, TrackFlags::NONE).expect("public names")
    }

    // with no encryption key every write lands under its S3 key and has no twin
    #[test]
    fn no_key() {
        let private = StoredNames::try_new(None, KEY, TrackFlags::PRIVATE).expect("names");
        let public = StoredNames::try_new(None, KEY, TrackFlags::NONE).expect("names");

        assert_eq!(private.name, KEY);
        assert!(private.twin.is_none());
        assert_eq!(public.name, KEY);
        assert_eq!(public.all(), vec![KEY]);
    }

    // with the key a private write lands under the encrypted key, and a public one under the plain key
    #[test]
    fn keyed_names() {
        let keys = tape_keys();
        let encrypted = keys.encrypt_name(KEY.as_bytes()).expect("encrypt");

        let private = private_names(&keys);
        let public = public_names(&keys);

        let decrypted = keys.decrypt_name(private.name.as_bytes());
        assert_eq!(private.name, encrypted);
        assert_eq!(private.twin.as_deref(), Some(KEY));
        assert_eq!(public.name, KEY);
        assert_eq!(public.twin.as_deref(), Some(encrypted.as_str()));
        assert_eq!(public.all(), vec![KEY, encrypted.as_str()]);
        assert_eq!(decrypted.expect("decrypt"), KEY.as_bytes());
    }

    // a key made of empty parts encrypts to itself, so it has one stored name
    #[test]
    fn empty_parts() {
        let keys = tape_keys();

        let private = StoredNames::try_new(Some(&keys), "//", TrackFlags::PRIVATE);
        let public = StoredNames::try_new(Some(&keys), "//", TrackFlags::NONE);

        let private = private.expect("private names");
        assert_eq!(private.name, "//");
        assert!(private.twin.is_none());
        assert!(public.expect("public names").twin.is_none());
    }

    // a key too long once encrypted refuses a private write, and a public one has no twin
    #[test]
    fn long_keys() {
        let keys = tape_keys();
        let long = "k".repeat(MAX_NAME_LEN);

        let private = StoredNames::try_new(Some(&keys), &long, TrackFlags::PRIVATE);
        let public = StoredNames::try_new(Some(&keys), &long, TrackFlags::NONE);

        assert!(matches!(private, Err(S3Error::InvalidRequest(_))));
        let public = public.expect("public names");
        assert_eq!(public.name, long);
        assert!(public.twin.is_none());
        assert_eq!(encrypt_key(&keys, &long).expect("encrypt"), None);
    }

    // a private put removes the public object stored under the same plain name
    #[tokio::test]
    async fn private_removes_public() {
        let shelf = Shelf::new(TapeFlags::NONE);
        let names = private_names(&tape_keys());
        shelf.index(KEY, TrackFlags::NONE, Hash([1u8; 32]));
        shelf.queue(&names.name, Hash([2u8; 32])).await;

        shelf.check(&names).expect("the public object can go");
        shelf.remove(&names).await;

        assert!(shelf.is_delete_queued(KEY));
        assert!(!shelf.is_delete_queued(&names.name));
        assert_eq!(shelf.etag(&names), Some(Hash([2u8; 32])));
    }

    // a public put removes the private object stored under the name's encrypted form
    #[tokio::test]
    async fn public_removes_private() {
        let shelf = Shelf::new(TapeFlags::NONE);
        let keys = tape_keys();
        let names = public_names(&keys);
        let encrypted = private_names(&keys).name;
        shelf.index(&encrypted, TrackFlags::PRIVATE, Hash([1u8; 32]));
        shelf.queue(KEY, Hash([2u8; 32])).await;

        shelf.remove(&names).await;

        assert!(shelf.is_delete_queued(&encrypted));
        assert!(!shelf.is_delete_queued(KEY));
    }

    // a put whose key holds no object of the other kind queues no delete
    #[tokio::test]
    async fn no_twin_object() {
        let shelf = Shelf::new(TapeFlags::NONE);
        let names = private_names(&tape_keys());
        shelf.queue(&names.name, Hash([2u8; 32])).await;

        shelf.remove(&names).await;

        assert!(!shelf.has_entry(KEY));
    }

    // a twin still waiting in the write queue is removed too
    #[tokio::test]
    async fn queued_twin() {
        let shelf = Shelf::new(TapeFlags::NONE);
        let names = private_names(&tape_keys());
        shelf.queue(KEY, Hash([1u8; 32])).await;

        shelf.remove(&names).await;

        assert!(shelf.is_delete_queued(KEY));
    }

    // a put is refused when its key holds an immutable object of the other kind
    #[tokio::test]
    async fn immutable_twin() {
        let flagged = Shelf::new(TapeFlags::NONE);
        let locked = Shelf::new(TapeFlags::IMMUTABLE);
        let empty = Shelf::new(TapeFlags::IMMUTABLE);
        let names = private_names(&tape_keys());
        flagged.index(KEY, TrackFlags::IMMUTABLE, Hash([1u8; 32]));
        locked.index(KEY, TrackFlags::NONE, Hash([1u8; 32]));

        assert!(matches!(flagged.check(&names), Err(S3Error::AccessDenied(_))));
        assert!(matches!(locked.check(&names), Err(S3Error::AccessDenied(_))));
        assert!(empty.check(&names).is_ok());
    }

    // the current etag comes from whichever stored name holds the key's object
    #[tokio::test]
    async fn etag_of_either() {
        let private = Shelf::new(TapeFlags::NONE);
        let public = Shelf::new(TapeFlags::NONE);
        let empty = Shelf::new(TapeFlags::NONE);
        let names = private_names(&tape_keys());
        private.index(&names.name, TrackFlags::PRIVATE, Hash([1u8; 32]));
        public.index(KEY, TrackFlags::NONE, Hash([2u8; 32]));

        assert_eq!(private.etag(&names), Some(Hash([1u8; 32])));
        assert_eq!(public.etag(&names), Some(Hash([2u8; 32])));
        assert_eq!(empty.etag(&names), None);
    }

    // a delete by plain name removes the private object, the public one, or both
    #[tokio::test]
    async fn delete_either() {
        let keys = tape_keys();
        let names = public_names(&keys);
        let encrypted = private_names(&keys).name;
        let private = Shelf::new(TapeFlags::NONE);
        let public = Shelf::new(TapeFlags::NONE);
        let both = Shelf::new(TapeFlags::NONE);
        private.index(&encrypted, TrackFlags::PRIVATE, Hash([1u8; 32]));
        public.index(KEY, TrackFlags::NONE, Hash([2u8; 32]));
        both.index(&encrypted, TrackFlags::PRIVATE, Hash([1u8; 32]));
        both.queue(KEY, Hash([2u8; 32])).await;

        assert!(private.delete(&names).await.expect("delete the private object"));
        assert!(public.delete(&names).await.expect("delete the public object"));
        assert!(both.delete(&names).await.expect("delete both"));

        assert!(private.is_delete_queued(&encrypted));
        assert!(!private.has_entry(KEY));
        assert!(public.is_delete_queued(KEY));
        assert!(!public.has_entry(&encrypted));
        assert!(both.is_delete_queued(&encrypted));
        assert!(both.is_delete_queued(KEY));
    }

    // a delete of a key that holds nothing queues nothing, also after an earlier delete
    #[tokio::test]
    async fn delete_absent() {
        let shelf = Shelf::new(TapeFlags::NONE);
        let names = public_names(&tape_keys());
        shelf.index(KEY, TrackFlags::NONE, Hash([1u8; 32]));

        let first = shelf.delete(&names).await.expect("first delete");
        let again = shelf.delete(&names).await.expect("second delete");
        let other = Shelf::new(TapeFlags::NONE);
        let absent = other.delete(&names).await.expect("absent delete");

        assert!(first);
        assert!(!again);
        assert!(!absent);
        assert!(!other.has_entry(KEY));
    }

    // an immutable object refuses the whole delete, and its deletable twin stays as it was
    #[tokio::test]
    async fn delete_immutable() {
        let keys = tape_keys();
        let names = public_names(&keys);
        let encrypted = private_names(&keys).name;
        let shelf = Shelf::new(TapeFlags::NONE);
        shelf.index(&encrypted, TrackFlags::PRIVATE | TrackFlags::IMMUTABLE, Hash([1u8; 32]));
        shelf.queue(KEY, Hash([2u8; 32])).await;

        let refused = shelf.delete(&names).await;

        assert!(matches!(refused, Err(S3Error::AccessDenied(_))));
        assert!(!shelf.is_delete_queued(KEY));
        assert!(!shelf.has_entry(&encrypted));
    }
}
