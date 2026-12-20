//! Lists the bucket's objects of the kind being synced, matches one and finds the stale ones

use std::collections::{BTreeMap, HashSet};

use tape_crypto::Hash;
use tape_privacy::keys::read_key::ReadKey;
use tape_sdk::object::{ListObjectsQuery, PlainListPage};

use crate::commands::object::list::render_bytes;
use crate::context::CliSdk;
use crate::error::{Error, Result};

/// Every remote object under the prefix of the kind being synced, keyed by
/// plain name, with the size and etag needed for change detection.
///
/// A private sync compares against the private objects and any other sync
/// against the rest, so a file is never matched with an object of the other kind.
pub async fn list_remote_objects(
    sdk: &CliSdk,
    read_key: &ReadKey,
    prefix: &str,
    is_private: bool,
) -> Result<BTreeMap<String, (u64, Hash)>> {
    let mut remote = BTreeMap::new();
    let mut cursor = None;

    loop {
        let mut query = ListObjectsQuery::new(prefix);
        if let Some(cursor) = cursor {
            query = query.with_cursor(cursor);
        }
        let page = sdk
            .list_objects_with_key(read_key, query)
            .await
            .map_err(|e| Error::Sdk(format!("list_objects_with_key: {e}")))?;

        let is_truncated = page.is_truncated;
        cursor = page.next_cursor.clone();
        add_remote_objects(&mut remote, page, is_private);
        if !is_truncated {
            return Ok(remote);
        }
    }
}

/// Whether a local etag matches the remote object's size and etag.
pub fn remote_matches(etag: &Hash, size: u64, remote: Option<&(u64, Hash)>) -> bool {
    remote.is_some_and(|(remote_size, remote_etag)| *remote_size == size && remote_etag == etag)
}

/// Get the remote objects a prune deletes: the ones with no local file
///
/// The remote objects are all of the kind being synced, so a public sync
/// leaves private objects alone and a private sync leaves public ones alone.
pub fn get_stale_names(
    remote: &BTreeMap<String, (u64, Hash)>,
    local_names: &HashSet<String>,
) -> Vec<String> {
    let mut stale = Vec::new();
    for name in remote.keys() {
        if !local_names.contains(name) {
            stale.push(name.clone());
        }
    }
    stale
}

/// Add one page's objects of the kind being synced to the remote objects
///
/// The listing gives a private object under its plain name and at its plain size.
fn add_remote_objects(
    remote: &mut BTreeMap<String, (u64, Hash)>,
    page: PlainListPage,
    is_private: bool,
) {
    let objects = match is_private {
        true => page.private_objects,
        false => page.objects,
    };
    for object in objects {
        remote.insert(
            render_bytes(&object.name),
            (object.size.to_bytes(), object.etag),
        );
    }
}

#[cfg(test)]
mod tests {
    use tape_core::types::{ContentType, SlotNumber, StorageUnits, TrackNumber};
    use tape_crypto::address::Address;
    use tape_privacy::object::header::get_encrypted_size;
    use tape_sdk::object::{ListedObject, ObjectListPage};

    use crate::commands::object::list::to_plain_page;
    use super::*;

    /// The size of the plain file the private fixtures stand for
    const PLAIN_BYTES: u64 = 10_240;

    /// The size a private file of `PLAIN_BYTES` takes on the tape
    fn encrypted_size() -> StorageUnits {
        get_encrypted_size(StorageUnits::from_bytes(PLAIN_BYTES)).expect("encrypted size")
    }

    /// An object of `PLAIN_BYTES` as a listing gives it
    fn object(name: &[u8]) -> ListedObject {
        ListedObject {
            name: name.to_vec(),
            size: StorageUnits::from_bytes(PLAIN_BYTES),
            etag: Hash::from([7u8; 32]),
            block_time: None,
            slot: SlotNumber(0),
            data_tape: Address::default(),
            track_number: TrackNumber(0),
            track: Address::default(),
            value_kind: 0,
            content_type: ContentType::TextPlain,
        }
    }

    /// One page of a listing that holds these private and public objects
    fn page(private: &[&[u8]], public: &[&[u8]]) -> PlainListPage {
        let mut page = to_plain_page(ObjectListPage {
            objects: Vec::new(),
            common_prefixes: Vec::new(),
            next_cursor: None,
            is_truncated: false,
        });
        for name in private {
            page.private_objects.push(object(name));
        }
        for name in public {
            page.objects.push(object(name));
        }

        page
    }

    fn names(names: &[&str]) -> HashSet<String> {
        let mut held = HashSet::new();
        for name in names {
            held.insert(name.to_string());
        }

        held
    }

    // a sync compares a file against the object of its kind and plain name, at its plain size
    #[test]
    fn private_remote() {
        let etag = Hash::from([7u8; 32]);
        let mut private = BTreeMap::new();
        let mut public = BTreeMap::new();

        add_remote_objects(&mut private, page(&[b"site/a.txt"], &[b"site/b.txt"]), true);
        add_remote_objects(&mut public, page(&[b"site/a.txt"], &[b"site/b.txt"]), false);

        assert!(remote_matches(&etag, PLAIN_BYTES, private.get("site/a.txt")));
        assert!(!remote_matches(&etag, encrypted_size().to_bytes(), private.get("site/a.txt")));
        assert!(!private.contains_key("site/b.txt"));
        assert!(remote_matches(&etag, PLAIN_BYTES, public.get("site/b.txt")));
        assert!(!public.contains_key("site/a.txt"));
    }

    // a prune removes the stale files of the kind being synced and leaves the other kind alone
    #[test]
    fn prune_kind() {
        let local = names(&["site/kept.txt"]);
        let private_names: [&[u8]; 2] = [b"site/kept.txt", b"site/old-private.txt"];
        let public_names: [&[u8]; 2] = [b"site/kept.txt", b"site/old-public.txt"];
        let mut private = BTreeMap::new();
        let mut public = BTreeMap::new();
        add_remote_objects(&mut private, page(&private_names, &public_names), true);
        add_remote_objects(&mut public, page(&private_names, &public_names), false);

        let private_stale = get_stale_names(&private, &local);
        let public_stale = get_stale_names(&public, &local);

        assert_eq!(private_stale, ["site/old-private.txt"]);
        assert_eq!(public_stale, ["site/old-public.txt"]);
    }
}
