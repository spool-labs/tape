//! Lists a bucket under plain names for a caller this gateway decrypts private objects for
//!
//! Names are encrypted one part at a time, so the objects of a plain folder
//! sit under two stored prefixes: the folder itself for public objects, and
//! its encrypted form for private ones. A page reads the rows under both,
//! decrypts the names and orders the rows by plain name, which is the byte
//! order S3 promises. The prefix, the delimiter, the start key and the key
//! budget all apply to plain names, and no index of plain names is stored.
//!
//! This first version reads every row under the prefix for each page, which
//! suits a tape of some tens of thousands of objects. A walk that goes down
//! folder by folder can take its place with no change a client sees.

use std::collections::BTreeMap;

use tape_core::types::StorageUnits;
use tape_crypto::address::Address;
use tape_privacy::keys::path_key::SEPARATOR;
use tape_privacy::object::header::get_plain_size;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store_api::Store;

use crate::encryption_keys::TapeKeys;
use crate::http::state::AppState;
use crate::http::handlers::s3::error::S3Error;
use super::merged::{MergedListing, find_subslice, list_objects_merged};
use crate::http::handlers::s3::stored_names::encrypt_key;
use crate::http::handlers::s3::xml::ObjectEntry;

/// A read of stored rows with this budget takes every row under its prefix
const EVERY_ROW: usize = usize::MAX;

/// List one page of a bucket under plain names
///
/// `keys` holds the tape's static names path key, which a caller gets by passing
/// the private-read check. The stored rows come from the index with the write
/// queue merged in, as every listing's do. `start` is where the page begins,
/// itself included, and `max_keys` holds objects and folders together.
pub fn list_objects_decrypted<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
    keys: &TapeKeys,
    bucket: Address,
    prefix: &str,
    delimiter: Option<&str>,
    start: Option<&[u8]>,
    max_keys: usize,
) -> Result<MergedListing, S3Error>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let mut stored_rows = Vec::new();
    for stored_prefix in get_stored_prefixes(keys, prefix)? {
        let stored_prefix = stored_prefix.as_bytes();
        let stored = list_objects_merged(state, bucket, stored_prefix, None, None, EVERY_ROW)?;
        stored_rows.extend(stored.contents);
    }

    let prefix = prefix.as_bytes();
    let delimiter = delimiter.map(str::as_bytes);
    let rows = decrypt_rows(keys, stored_rows, prefix);
    Ok(take_page(rows, prefix, delimiter, start, max_keys))
}

/// One listed object as a caller sees it
///
/// A row whose stored name decrypted shows its plain name and its plain size.
struct ShownRow {
    is_decrypted: bool,
    entry: ObjectEntry,
}

/// Get the stored prefixes that hold the objects under a plain prefix
///
/// Private objects sit under the encrypted folder of the prefix, and the rest
/// under the prefix itself. A prefix with no folder ends inside the first
/// name part, which can't be encrypted, so the whole tape is read. A folder
/// too long to store once encrypted holds no private object.
fn get_stored_prefixes(keys: &TapeKeys, prefix: &str) -> Result<Vec<String>, S3Error> {
    let separator = char::from(SEPARATOR);
    let Some((folder, _)) = prefix.rsplit_once(separator) else {
        return Ok(vec![String::new()]);
    };
    let Some(mut encrypted) = encrypt_key(keys, folder)? else {
        return Ok(vec![prefix.to_string()]);
    };
    encrypted.push(separator);

    // A folder made of empty parts encrypts to itself, and one read covers both kinds.
    if prefix.starts_with(&encrypted) {
        return Ok(vec![encrypted]);
    }
    Ok(vec![prefix.to_string(), encrypted])
}

/// Decrypt stored rows and keep the ones under a plain prefix, in the byte order of the names they show
///
/// When one plain name holds an object of each kind, the private one is listed.
fn decrypt_rows(
    keys: &TapeKeys,
    stored_rows: Vec<ObjectEntry>,
    prefix: &[u8],
) -> BTreeMap<Vec<u8>, ShownRow> {
    let mut rows = BTreeMap::new();
    for stored in stored_rows {
        let (name, row) = decrypt_row(keys, stored);
        if !name.starts_with(prefix) {
            continue;
        }

        match rows.get(&name) {
            Some(ShownRow { is_decrypted: true, .. }) => {}
            Some(ShownRow { is_decrypted: false, .. }) | None => {
                rows.insert(name, row);
            }
        }
    }

    rows
}

/// Work out the name and the size one stored row shows
///
/// A row whose stored name the key decrypts shows its plain name and its plain
/// size. Any other row shows as it is stored: one that was never encrypted,
/// one another key encrypted, and one too small to hold an encrypted object.
fn decrypt_row(keys: &TapeKeys, stored: ObjectEntry) -> (Vec<u8>, ShownRow) {
    let stored_name = stored.key.as_bytes();
    let decrypted = keys.decrypt_listed_name(stored_name);
    let plain_size = get_plain_size(StorageUnits::from_bytes(stored.size));
    let (Some(plain_name), Ok(plain_size)) = (decrypted, plain_size) else {
        let row = ShownRow {
            is_decrypted: false,
            entry: stored,
        };
        return (row.entry.key.as_bytes().to_vec(), row);
    };

    let entry = ObjectEntry {
        key: String::from_utf8_lossy(&plain_name).into_owned(),
        size: plain_size.to_bytes(),
        ..stored
    };
    let row = ShownRow {
        is_decrypted: true,
        entry,
    };
    (plain_name, row)
}

/// Cut one page out of the rows a caller sees
///
/// The page begins at the start key, itself included, as a page of stored
/// names does. A name that holds the delimiter after the prefix is rolled
/// into its folder. Objects and folders share the key budget, and the first
/// one that finds no room is where the next page begins.
fn take_page(
    mut rows: BTreeMap<Vec<u8>, ShownRow>,
    prefix: &[u8],
    delimiter: Option<&[u8]>,
    start: Option<&[u8]>,
    max_keys: usize,
) -> MergedListing {
    let first = match start {
        Some(start) if start > prefix => start,
        Some(_) | None => prefix,
    };
    let mut page = MergedListing {
        contents: Vec::new(),
        common_prefixes: Vec::new(),
        next: None,
        is_truncated: false,
    };

    let mut last_folder = None;
    for (name, row) in rows.split_off(first) {
        let folder = find_folder(&name, prefix, delimiter);
        if folder.is_some() && folder == last_folder {
            continue;
        }
        if page.contents.len() + page.common_prefixes.len() >= max_keys {
            page.next = Some(folder.unwrap_or(name));
            page.is_truncated = true;
            break;
        }

        match &folder {
            Some(folder) => page.common_prefixes.push(to_text(folder)),
            None => page.contents.push(row.entry),
        }
        last_folder = folder;
    }

    page
}

/// Find the folder a name is rolled into: the name up to the end of its first delimiter after the prefix
fn find_folder(name: &[u8], prefix: &[u8], delimiter: Option<&[u8]>) -> Option<Vec<u8>> {
    let delimiter = delimiter?;
    let rest = name.get(prefix.len()..)?;
    let at = find_subslice(rest, delimiter)?;

    Some(name[..prefix.len() + at + delimiter.len()].to_vec())
}

fn to_text(name: &[u8]) -> String {
    String::from_utf8_lossy(name).into_owned()
}

#[cfg(test)]
mod tests {
    use tape_api::instruction::MAX_NAME_LEN;
    use tape_privacy::object::header::get_encrypted_size;
    use tape_sdk::keys::operator::TapeOperator;
    use tape_sdk::keys::tape_key::TapeKey;

    use crate::http::handlers::s3::xml::STORAGE_CLASS_STANDARD;
    use super::*;

    const SLASH: Option<&str> = Some("/");

    /// The tests store every private object at this plain size
    const PLAIN_BYTES: u64 = 10_240;

    /// The tests store every public object at this size
    const PUBLIC_BYTES: u64 = 77;

    /// A page with this budget holds every row of the tests' tape
    const WHOLE: usize = 1_000;

    /// The stored rows of one tape, and the key that decrypts its private names
    struct Tape {
        read_key: TapeKeys,
        stored: Vec<ObjectEntry>,
    }

    impl Tape {
        fn new() -> Self {
            let cassette = TapeKey::generate_ed25519().expect("tape key");
            let enc_key = cassette
                .encryption_key()
                .expect("derive encryption key")
                .expect("a cassette gives an encryption key");
            let read_key = TapeKeys::try_new(cassette.address(), enc_key).expect("tape keys");

            Self {
                read_key,
                stored: Vec::new(),
            }
        }

        /// A tape with objects of both kinds at the root and in two folders
        fn mixed() -> Self {
            let mut tape = Self::new();
            tape.put_private("alpha.txt");
            tape.put_public("beta.txt");
            tape.put_private("docs/plan.txt");
            tape.put_public("docs/readme.txt");
            tape.put_private("photos/2024/a.jpg");
            tape.put_public("photos/2020/c.jpg");
            tape.put_private("photos/20.txt");
            tape.put_private("zeta.bin");

            tape
        }

        /// Store a public object under its own name
        fn put_public(&mut self, name: &str) {
            self.stored.push(row(name, PUBLIC_BYTES));
        }

        /// Store a private object under the encrypted form of its plain name, at its encrypted size
        fn put_private(&mut self, name: &str) -> String {
            let stored_name = self.read_key.encrypt_name(name.as_bytes()).expect("encrypt");
            let size = get_encrypted_size(StorageUnits::from_bytes(PLAIN_BYTES)).expect("size");
            self.stored.push(row(&stored_name, size.to_bytes()));

            stored_name
        }

        /// List one page as the gateway does: read the rows under each stored prefix, then decrypt them
        fn list(
            &self,
            prefix: &str,
            delimiter: Option<&str>,
            start: Option<&[u8]>,
            max_keys: usize,
        ) -> MergedListing {
            let mut stored_rows = Vec::new();
            let stored_prefixes = get_stored_prefixes(&self.read_key, prefix).expect("prefixes");
            for stored_prefix in &stored_prefixes {
                for stored in &self.stored {
                    if stored.key.starts_with(stored_prefix) {
                        stored_rows.push(row(&stored.key, stored.size));
                    }
                }
            }
            let prefix = prefix.as_bytes();
            let rows = decrypt_rows(&self.read_key, stored_rows, prefix);

            take_page(rows, prefix, delimiter.map(str::as_bytes), start, max_keys)
        }
    }

    /// One stored row, with an ETag made from its stored name
    fn row(stored_name: &str, size: u64) -> ObjectEntry {
        ObjectEntry {
            key: stored_name.to_string(),
            last_modified: Some(1),
            etag: format!("etag-of-{stored_name}"),
            size,
            storage_class: STORAGE_CLASS_STANDARD,
        }
    }

    fn keys(page: &MergedListing) -> Vec<&str> {
        let mut keys = Vec::new();
        for entry in &page.contents {
            keys.push(entry.key.as_str());
        }

        keys
    }

    // the whole tape lists in the byte order of plain names, with plain sizes for private objects and the stored rows' ETags
    #[test]
    fn plain_order() {
        let tape = Tape::mixed();
        let stored_alpha = tape.read_key.encrypt_name(b"alpha.txt").expect("encrypt");

        let page = tape.list("", None, None, WHOLE);

        assert_eq!(
            keys(&page),
            [
                "alpha.txt",
                "beta.txt",
                "docs/plan.txt",
                "docs/readme.txt",
                "photos/20.txt",
                "photos/2020/c.jpg",
                "photos/2024/a.jpg",
                "zeta.bin",
            ]
        );
        assert_eq!(page.contents[0].size, PLAIN_BYTES);
        assert_eq!(page.contents[0].etag, format!("etag-of-{stored_alpha}"));
        assert_eq!(page.contents[1].size, PUBLIC_BYTES);
        assert_eq!(page.contents[1].etag, "etag-of-beta.txt");
        assert!(page.common_prefixes.is_empty());
        assert!(!page.is_truncated);
        assert_eq!(page.next, None);
    }

    // a folder lists the objects of both kinds under it, and a prefix that ends inside a name part keeps the rows under it
    #[test]
    fn prefixes() {
        let tape = Tape::mixed();

        let docs = tape.list("docs/", None, None, WHOLE);
        let inside_part = tape.list("photos/20", None, None, WHOLE);
        let first_part = tape.list("do", None, None, WHOLE);
        let one = tape.list("docs/plan.txt", None, None, WHOLE);
        let none = tape.list("nothing/", None, None, WHOLE);

        assert_eq!(keys(&docs), ["docs/plan.txt", "docs/readme.txt"]);
        assert_eq!(
            keys(&inside_part),
            ["photos/20.txt", "photos/2020/c.jpg", "photos/2024/a.jpg"]
        );
        assert_eq!(keys(&first_part), ["docs/plan.txt", "docs/readme.txt"]);
        assert_eq!(keys(&one), ["docs/plan.txt"]);
        assert!(none.contents.is_empty());
    }

    // a delimiter rolls plain names into folders, at the root, under a folder and under a prefix inside a part
    #[test]
    fn folders() {
        let tape = Tape::mixed();

        let root = tape.list("", SLASH, None, WHOLE);
        let photos = tape.list("photos/", SLASH, None, WHOLE);
        let inside_part = tape.list("pho", SLASH, None, WHOLE);

        assert_eq!(keys(&root), ["alpha.txt", "beta.txt", "zeta.bin"]);
        assert_eq!(root.common_prefixes, ["docs/", "photos/"]);
        assert_eq!(keys(&photos), ["photos/20.txt"]);
        assert_eq!(photos.common_prefixes, ["photos/2020/", "photos/2024/"]);
        assert!(inside_part.contents.is_empty());
        assert_eq!(inside_part.common_prefixes, ["photos/"]);
    }

    // any delimiter works, since it is applied to plain names
    #[test]
    fn other_delimiter() {
        let mut tape = Tape::new();
        tape.put_private("2026-01-notes");
        tape.put_private("2026-02-notes");
        tape.put_public("2027-01-notes");
        tape.put_private("readme");

        let by_dash = tape.list("", Some("-"), None, WHOLE);
        let by_month = tape.list("2026-", Some("-"), None, WHOLE);

        assert_eq!(keys(&by_dash), ["readme"]);
        assert_eq!(by_dash.common_prefixes, ["2026-", "2027-"]);
        assert_eq!(by_month.common_prefixes, ["2026-01-", "2026-02-"]);
    }

    // pages hold the key budget, the cursor is the first row left out, and every row comes back once in order
    #[test]
    fn paging() {
        let tape = Tape::mixed();
        let whole = tape.list("", None, None, WHOLE);
        let budget = 3;

        let mut listed = Vec::new();
        let mut cursors = Vec::new();
        let mut start: Option<Vec<u8>> = None;
        loop {
            let page = tape.list("", None, start.as_deref(), budget);
            for entry in &page.contents {
                listed.push(entry.key.clone());
            }
            if !page.is_truncated {
                assert_eq!(page.next, None);
                break;
            }
            assert_eq!(page.contents.len(), budget);
            cursors.push(page.next.clone().expect("a cursor"));
            start = page.next;
        }

        assert_eq!(listed, keys(&whole));
        assert_eq!(cursors, [b"docs/readme.txt".to_vec(), b"photos/2024/a.jpg".to_vec()]);
    }

    // objects and folders share the budget, a folder left out is the cursor, and a page that fits exactly is not truncated
    #[test]
    fn folder_budget() {
        let tape = Tape::mixed();

        let first = tape.list("", SLASH, None, 3);
        let second = tape.list("", SLASH, first.next.as_deref(), 3);
        let exact = tape.list("", SLASH, None, 5);

        assert_eq!(keys(&first), ["alpha.txt", "beta.txt"]);
        assert_eq!(first.common_prefixes, ["docs/"]);
        assert!(first.is_truncated);
        assert_eq!(first.next.as_deref(), Some(b"photos/".as_slice()));
        assert_eq!(keys(&second), ["zeta.bin"]);
        assert_eq!(second.common_prefixes, ["photos/"]);
        assert!(!second.is_truncated);
        assert_eq!(exact.contents.len() + exact.common_prefixes.len(), 5);
        assert!(!exact.is_truncated);
    }

    // a start key is a plain name: the page begins at it, and one ahead of the prefix is passed over
    #[test]
    fn start_key() {
        let tape = Tape::mixed();

        let from_object = tape.list("", None, Some(b"docs/readme.txt"), WHOLE);
        let between = tape.list("", None, Some(b"c"), 2);
        let in_folder = tape.list("", SLASH, Some(b"photos/2021"), WHOLE);
        let ahead = tape.list("docs/", None, Some(b"alpha.txt"), WHOLE);

        assert_eq!(from_object.contents[0].key, "docs/readme.txt");
        assert_eq!(from_object.contents.len(), 5);
        assert_eq!(keys(&between), ["docs/plan.txt", "docs/readme.txt"]);
        assert!(between.is_truncated);
        assert_eq!(in_folder.common_prefixes, ["photos/"]);
        assert_eq!(keys(&in_folder), ["zeta.bin"]);
        assert_eq!(keys(&ahead), ["docs/plan.txt", "docs/readme.txt"]);
    }

    // a name another key encrypted and a row too small to be an encrypted object show as stored, and sit under no plain folder
    #[test]
    fn undecrypted_rows() {
        let mut tape = Tape::new();
        let other = Tape::new();
        let foreign = other.read_key.encrypt_name(b"docs/theirs.txt").expect("encrypt");
        let short = tape.read_key.encrypt_name(b"docs/short.txt").expect("encrypt");
        tape.stored.push(row(&foreign, PUBLIC_BYTES));
        tape.stored.push(row(&short, 1));
        tape.put_private("docs/plan.txt");

        let root = tape.list("", None, None, WHOLE);
        let docs = tape.list("docs/", None, None, WHOLE);

        let mut as_stored = vec![foreign.as_str(), short.as_str(), "docs/plan.txt"];
        as_stored.sort();
        assert_eq!(keys(&root), as_stored);
        assert_eq!(keys(&docs), ["docs/plan.txt"]);
        for entry in &root.contents {
            let is_plan = entry.key == "docs/plan.txt";
            assert_eq!(entry.size == PLAIN_BYTES, is_plan, "{}", entry.key);
        }
    }

    // a plain name that holds an object of each kind lists once, as the private one, whichever row is read first
    #[test]
    fn one_entry() {
        let mut private_first = Tape::new();
        let mut public_first = Tape::new();
        let first_stored = private_first.put_private("docs/plan.txt");
        private_first.put_public("docs/plan.txt");
        public_first.put_public("docs/plan.txt");
        let second_stored = public_first.put_private("docs/plan.txt");

        for (tape, stored_name) in [(private_first, first_stored), (public_first, second_stored)] {
            let root = tape.list("", None, None, WHOLE);
            let docs = tape.list("docs/", None, None, WHOLE);

            for page in [root, docs] {
                assert_eq!(keys(&page), ["docs/plan.txt"]);
                assert_eq!(page.contents[0].size, PLAIN_BYTES);
                assert_eq!(page.contents[0].etag, format!("etag-of-{stored_name}"));
            }
        }
    }

    // a prefix with no folder reads the whole tape, a folder reads itself and its encrypted form, and empty parts read once
    #[test]
    fn stored_prefixes() {
        let tape = Tape::new();
        let stored = tape.read_key.encrypt_name(b"photos/2024/a.jpg").expect("encrypt");
        let long_folder = format!("{}/", "f".repeat(MAX_NAME_LEN));

        let whole = get_stored_prefixes(&tape.read_key, "").expect("prefixes");
        let first_part = get_stored_prefixes(&tape.read_key, "pho").expect("prefixes");
        let folder = get_stored_prefixes(&tape.read_key, "photos/2024/").expect("prefixes");
        let inside = get_stored_prefixes(&tape.read_key, "photos/2024/a").expect("prefixes");
        let empty_parts = get_stored_prefixes(&tape.read_key, "/x").expect("prefixes");
        let too_long = get_stored_prefixes(&tape.read_key, &long_folder).expect("prefixes");

        assert_eq!(whole, [""]);
        assert_eq!(first_part, [""]);
        assert_eq!(folder.len(), 2);
        assert_eq!(folder[0], "photos/2024/");
        assert!(stored.starts_with(&folder[1]));
        assert_eq!(inside, ["photos/2024/a", folder[1].as_str()]);
        assert_eq!(empty_parts, ["/"]);
        assert_eq!(too_long, [long_folder.as_str()]);
    }
}
