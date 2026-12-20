//! Lists a tape for a reader that holds a read key, with private objects under their plain names

use core::cmp::Ordering;

use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::path_key::SEPARATOR;
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::object::header::get_plain_size;
use tape_protocol::Api;
use tape_rpc::Rpc;

use super::types::{ListObjectsQuery, ListedObject, ObjectListPage, PlainListPage};
use crate::error::TapedriveError;
use crate::tapedrive::Tapedrive;

/// A listing that drops rows outside its prefix asks the network for at least this many rows at once
const FILTER_SCAN_ROWS: u32 = 1_000;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// List one page of the key's tape under a plain prefix
    ///
    /// Private objects sit under the encrypted folder of the prefix and the
    /// rest under the prefix itself, so a folder takes two listings, one
    /// after the other. Rows keep the order the network stores them in. A
    /// page holds up to `limit` objects and folders, and the cursor of a
    /// truncated page continues the listing in a later call.
    ///
    /// A prefix that ends inside a name part lists the folder around it and
    /// keeps the rows under the prefix. The delimiter can only be `/`, and
    /// any other is refused with `TapedriveError::InvalidArgument`. A folder
    /// that holds objects of both kinds can come back on two pages.
    ///
    /// A key for one path also decrypts the object at the path itself. A
    /// listing of that path as a folder starts with this object when the
    /// tape holds it, so the key of one shared object lists that object.
    pub async fn list_objects_with_key(
        &self,
        key: &ReadKey,
        query: ListObjectsQuery,
    ) -> Result<PlainListPage, TapedriveError> {
        check_delimiter(query.delimiter.as_deref())?;
        let ranges = get_stored_prefixes(key, &query.prefix)?;
        let cursor = query.cursor.as_deref();
        let mut position = Position::try_from_cursor(cursor, ranges.len())?;
        let limit = query.limit.max(1) as usize;
        let tape = key.tape();

        let mut page = PlainListPage::new();
        if let Some(row) = find_own_object(self, key, &query).await? {
            page.push_row(row);
        }
        while let Some(range) = ranges.get(position.range) {
            let room = limit - page.count_rows();
            let stored_query = ListObjectsQuery {
                prefix: range.clone(),
                delimiter: query.delimiter.clone(),
                cursor: position.start.take(),
                limit: count_wanted_rows(room, &query.prefix),
            };
            let listed = self.list_objects(&tape, stored_query).await?;
            let next = position.get_next(&listed);
            let rows = decrypt_rows(key, listed);

            position = match page.fill_rows(rows, &query.prefix, limit) {
                Some(start) => position.move_to(start),
                None => next,
            };
            // a full page ends here when its stored prefix holds more, and
            // one row of the next stored prefix tells the same at its end
            if page.count_rows() == limit && position.start.is_some() {
                page.next_cursor = Some(position.to_cursor());
                page.is_truncated = true;
                return Ok(page);
            }
        }

        Ok(page)
    }
}

impl PlainListPage {
    /// Start a page that holds no row
    fn new() -> Self {
        Self {
            private_objects: Vec::new(),
            objects: Vec::new(),
            common_prefixes: Vec::new(),
            next_cursor: None,
            is_truncated: false,
        }
    }

    /// Add the rows under a plain prefix until the page holds `limit` rows
    ///
    /// Returns the stored name of the first row that found no room.
    fn fill_rows(&mut self, rows: Vec<Row>, prefix: &[u8], limit: usize) -> Option<Vec<u8>> {
        for row in rows {
            if !row.get_name().starts_with(prefix) || self.has_folder(&row) {
                continue;
            }
            if self.count_rows() == limit {
                return Some(row.get_start().to_vec());
            }
            self.push_row(row);
        }

        None
    }

    /// Report whether the page already holds the folder of a row
    fn has_folder(&self, row: &Row) -> bool {
        let RowKind::Folder(_) = &row.kind else {
            return false;
        };
        for held in &self.common_prefixes {
            if held == row.get_name() {
                return true;
            }
        }

        false
    }

    /// Count the objects and folders the page holds
    fn count_rows(&self) -> usize {
        self.private_objects.len() + self.objects.len() + self.common_prefixes.len()
    }

    /// Add a row to the list of its kind
    ///
    /// An object whose stored size no encrypted object can have stays as the
    /// network lists it.
    fn push_row(&mut self, row: Row) {
        match (row.kind, row.plain) {
            (RowKind::Object(object), Some(name)) => match get_plain_size(object.size) {
                Ok(size) => self.private_objects.push(ListedObject { name, size, ..object }),
                Err(_) => self.objects.push(object),
            },
            (RowKind::Object(object), None) => self.objects.push(object),
            (RowKind::Folder(_), Some(folder)) => self.common_prefixes.push(folder),
            (RowKind::Folder(folder), None) => self.common_prefixes.push(folder),
        }
    }
}

/// Check the delimiter of a listing, which can only be the separator of name parts
fn check_delimiter(delimiter: Option<&[u8]>) -> Result<(), TapedriveError> {
    match delimiter {
        None => Ok(()),
        Some(delimiter) if delimiter == [SEPARATOR] => Ok(()),
        Some(_) => Err(TapedriveError::InvalidArgument(
            "a listing with a read key takes `/` as its only delimiter".into(),
        )),
    }
}

/// Get the stored prefixes that hold the objects under a plain prefix, in the order a listing walks them
///
/// Private objects sit under the encrypted folder of the prefix, and the
/// rest sit under the prefix itself. A prefix with no folder lists the whole
/// tape once, since the part it ends in can't be encrypted. A single-file
/// share queried at its own path is resolved directly by `find_own_object`.
fn get_stored_prefixes(key: &ReadKey, prefix: &[u8]) -> Result<Vec<Vec<u8>>, PrivacyError> {
    if !key.is_folder() {
        let stripped = prefix.strip_suffix(&[SEPARATOR]).unwrap_or(prefix);
        if !stripped.is_empty() && stripped == key.plain_path() {
            return Ok(Vec::new());
        }
    }

    let folder = get_folder(prefix);
    let Some((_, parts)) = folder.split_last() else {
        return Ok(vec![Vec::new()]);
    };

    let encrypted = if key.is_folder() && !key.plain_path().is_empty() && parts == key.plain_path() {
        key.encrypted_scope().as_bytes().to_vec()
    } else {
        let mut encrypted = key.encrypt_name(parts)?.into_bytes();
        encrypted.push(SEPARATOR);
        encrypted
    };
    // a folder made of empty parts encrypts to itself, and one listing covers both kinds
    if prefix.starts_with(&encrypted) {
        return Ok(vec![encrypted]);
    }

    Ok(vec![prefix.to_vec(), encrypted])
}

/// Get the part of a prefix made of whole name parts, with its closing separator
fn get_folder(prefix: &[u8]) -> &[u8] {
    match prefix.iter().rposition(is_separator) {
        Some(at) => &prefix[..=at],
        None => &[],
    }
}

fn is_separator(byte: &u8) -> bool {
    *byte == SEPARATOR
}

/// Find the object at a single-file share's own path, for a listing of that path
///
/// A single-file share covers only the exact file and has no folder key, so
/// listing its path (with or without a trailing `/`) looks up that stored name.
async fn find_own_object<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    key: &ReadKey,
    query: &ListObjectsQuery,
) -> Result<Option<Row>, TapedriveError> {
    if key.is_folder() || query.cursor.is_some() {
        return Ok(None);
    }
    let path = query.prefix.strip_suffix(&[SEPARATOR]).unwrap_or(&query.prefix);
    if path.is_empty() || path != key.plain_path() {
        return Ok(None);
    }

    let stored = key.encrypted_scope().as_bytes();
    let lookup = ListObjectsQuery::new(stored).with_limit(1);
    let listed = client.list_objects(&key.tape(), lookup).await?;
    for object in listed.objects {
        if object.name == stored {
            let plain = Some(path.to_vec());
            return Ok(Some(Row { plain, kind: RowKind::Object(object) }));
        }
    }

    Ok(None)
}

/// Count the rows to ask the network for, when a page has room for `room` more
///
/// A full page asks for one row, which tells whether another stored prefix
/// holds anything. A prefix that ends inside a name part drops rows, so its
/// listing asks for more at once.
fn count_wanted_rows(room: usize, prefix: &[u8]) -> u32 {
    let wanted = u32::try_from(room).unwrap_or(u32::MAX).max(1);
    match get_folder(prefix).len() == prefix.len() {
        true => wanted,
        false => wanted.max(FILTER_SCAN_ROWS),
    }
}

/// Decrypt the names of one network page's rows, in the order the network stores them
fn decrypt_rows(key: &ReadKey, listed: ObjectListPage) -> Vec<Row> {
    let mut rows = Vec::with_capacity(listed.objects.len() + listed.common_prefixes.len());
    for object in listed.objects {
        let plain = key.decrypt_listed_name(&object.name);
        rows.push(Row { plain, kind: RowKind::Object(object) });
    }
    for folder in listed.common_prefixes {
        let plain = decrypt_folder(key, &folder);
        rows.push(Row { plain, kind: RowKind::Folder(folder) });
    }
    rows.sort_by(compare_starts);

    rows
}

/// Decrypt a folder the network rolled up, when it is an encrypted one
fn decrypt_folder(key: &ReadKey, stored: &[u8]) -> Option<Vec<u8>> {
    let Some((&SEPARATOR, parts)) = stored.split_last() else {
        return None;
    };
    let mut plain = key.decrypt_listed_name(parts)?;
    plain.push(SEPARATOR);

    Some(plain)
}

fn compare_starts(left: &Row, right: &Row) -> Ordering {
    left.get_start().cmp(right.get_start())
}

/// A listing goes on from here: in one of its stored prefixes, at a stored name
struct Position {
    range: usize,
    start: Option<Vec<u8>>,
}

impl Position {
    /// Read the cursor of an earlier page, or start the listing when there is none
    fn try_from_cursor(cursor: Option<&[u8]>, ranges: usize) -> Result<Self, TapedriveError> {
        let Some((range, start)) = cursor.and_then(<[u8]>::split_first) else {
            return Ok(Self { range: 0, start: None });
        };

        let range = usize::from(*range);
        if range >= ranges {
            return Err(TapedriveError::InvalidArgument(
                "cursor belongs to another listing".into(),
            ));
        }
        let start = match start.is_empty() {
            true => None,
            false => Some(start.to_vec()),
        };

        Ok(Self { range, start })
    }

    /// Get where the listing goes on after a network page: further in this stored prefix, or at the next one
    fn get_next(&self, listed: &ObjectListPage) -> Self {
        match (listed.is_truncated, &listed.next_cursor) {
            (true, Some(next)) => self.move_to(next.clone()),
            (true, None) | (false, _) => Self { range: self.range + 1, start: None },
        }
    }

    /// Get the position at a stored name of this stored prefix
    fn move_to(&self, start: Vec<u8>) -> Self {
        Self { range: self.range, start: Some(start) }
    }

    /// Build the cursor that continues the listing here
    fn to_cursor(&self) -> Vec<u8> {
        let start = self.start.as_deref().unwrap_or_default();
        let mut cursor = Vec::with_capacity(1 + start.len());
        // a listing walks two stored prefixes at most
        cursor.push(self.range as u8);
        cursor.extend_from_slice(start);

        cursor
    }
}

/// One row of a network page, with its plain name when the key decrypts the stored one
struct Row {
    plain: Option<Vec<u8>>,
    kind: RowKind,
}

impl Row {
    /// Get the stored name a listing starts at to come back to this row
    fn get_start(&self) -> &[u8] {
        match &self.kind {
            RowKind::Object(object) => &object.name,
            RowKind::Folder(folder) => folder,
        }
    }

    /// Get the name the row shows: its plain name, or its stored name when the key decrypts none
    fn get_name(&self) -> &[u8] {
        match &self.plain {
            Some(plain) => plain,
            None => self.get_start(),
        }
    }
}

/// A row of a network page is an object, or a folder the network rolled up
enum RowKind {
    Object(ListedObject),
    Folder(Vec<u8>),
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::state::Tape;
    use tape_core::types::StorageUnits;
    use tape_crypto::hash::hash;
    use tape_privacy::object::header::get_encrypted_size;

    use crate::keys::operator::TapeOperator;
    use crate::keys::tape_key::TapeKey;
    use crate::testing::{share_file, share_folder, Cluster, LIST_OBJECTS};

    use super::*;

    const SLASH: &[u8] = b"/";

    /// The tests list every private object at this plain size
    const PLAIN_BYTES: u64 = 10_240;

    /// The tests list every public object at this stored size
    const PUBLIC_BYTES: u64 = 77;

    fn cassette_and_key() -> (TapeKey, ReadKey) {
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let key = cassette
            .derive_read_key(&Tape::zeroed())
            .expect("derive the read key")
            .expect("a cassette gives a read key");
        (cassette, key)
    }

    fn read_key() -> ReadKey {
        cassette_and_key().1
    }

    fn encrypted_size() -> StorageUnits {
        get_encrypted_size(StorageUnits::from_bytes(PLAIN_BYTES)).expect("encrypted size")
    }

    /// List a public object under its own name
    fn put_public(cluster: &Cluster, name: &[u8]) {
        cluster.list(name, StorageUnits::from_bytes(PUBLIC_BYTES));
    }

    /// List a private object under the encrypted form of its plain name, at its encrypted size
    fn put_private(cluster: &Cluster, key: &ReadKey, name: &[u8]) -> Vec<u8> {
        let stored = key.encrypt_name(name).expect("encrypt").into_bytes();
        cluster.list(&stored, encrypted_size());

        stored
    }

    async fn list(cluster: &Cluster, key: &ReadKey, query: ListObjectsQuery) -> PlainListPage {
        cluster
            .client
            .list_objects_with_key(key, query)
            .await
            .expect("list with the key")
    }

    fn names(objects: &[ListedObject]) -> Vec<Vec<u8>> {
        let mut names = Vec::new();
        for object in objects {
            names.push(object.name.clone());
        }
        names.sort();

        names
    }

    fn sorted(folders: &[Vec<u8>]) -> Vec<Vec<u8>> {
        let mut sorted = folders.to_vec();
        sorted.sort();

        sorted
    }

    /// A tape with public and private objects in two folders and at the root
    fn tape(key: &ReadKey) -> Cluster {
        let cluster = Cluster::new();
        put_public(&cluster, b"docs/readme.txt");
        put_public(&cluster, b"photos/2020/c.jpg");
        put_public(&cluster, b"top.txt");
        put_private(&cluster, key, b"docs/plan.txt");
        put_private(&cluster, key, b"photos/2024/a.jpg");
        put_private(&cluster, key, b"photos/1999/b.jpg");
        put_private(&cluster, key, b"photos/20.txt");
        put_private(&cluster, key, b"secret.txt");

        cluster
    }

    // the whole tape lists in one network page: private objects under plain names and sizes, the rest as stored
    #[tokio::test]
    async fn whole_tape() {
        let key = read_key();
        let cluster = tape(&key);

        let page = list(&cluster, &key, ListObjectsQuery::default()).await;

        assert_eq!(
            names(&page.private_objects),
            [
                b"docs/plan.txt".to_vec(),
                b"photos/1999/b.jpg".to_vec(),
                b"photos/20.txt".to_vec(),
                b"photos/2024/a.jpg".to_vec(),
                b"secret.txt".to_vec(),
            ]
        );
        assert_eq!(
            names(&page.objects),
            [b"docs/readme.txt".to_vec(), b"photos/2020/c.jpg".to_vec(), b"top.txt".to_vec()]
        );
        for object in &page.private_objects {
            assert_eq!(object.size, StorageUnits::from_bytes(PLAIN_BYTES));
        }
        for object in &page.objects {
            assert_eq!(object.size, StorageUnits::from_bytes(PUBLIC_BYTES));
        }
        assert!(page.common_prefixes.is_empty());
        assert!(!page.is_truncated);
        assert_eq!(page.next_cursor, None);
        assert_eq!(cluster.count(LIST_OBJECTS), 1);
    }

    // a private row keeps what the network lists for it, apart from its name and size
    #[tokio::test]
    async fn private_row() {
        let key = read_key();
        let cluster = Cluster::new();
        let stored = put_private(&cluster, &key, b"docs/plan.txt");

        let page = list(&cluster, &key, ListObjectsQuery::default()).await;

        let row = &page.private_objects[0];
        assert_eq!(row.name, b"docs/plan.txt");
        assert_eq!(row.etag, hash(&stored));
        assert!(page.objects.is_empty());
    }

    // rows keep the order of their stored names
    #[tokio::test]
    async fn stored_order() {
        let key = read_key();
        let cluster = Cluster::new();
        let mut stored = vec![
            put_private(&cluster, &key, b"a.txt"),
            put_private(&cluster, &key, b"b.txt"),
            put_private(&cluster, &key, b"c.txt"),
        ];
        stored.sort();

        let page = list(&cluster, &key, ListObjectsQuery::default()).await;

        let mut listed = Vec::new();
        for object in &page.private_objects {
            listed.push(key.encrypt_name(&object.name).expect("encrypt").into_bytes());
        }
        assert_eq!(listed, stored);
    }

    // a folder takes two listings: the plain prefix for public objects, the encrypted folder for private ones
    #[tokio::test]
    async fn folder() {
        let key = read_key();
        let cluster = tape(&key);

        let page = list(&cluster, &key, ListObjectsQuery::new("docs/")).await;

        assert_eq!(names(&page.private_objects), [b"docs/plan.txt".to_vec()]);
        assert_eq!(names(&page.objects), [b"docs/readme.txt".to_vec()]);
        assert!(!page.is_truncated);
        assert_eq!(cluster.count(LIST_OBJECTS), 2);
    }

    // a prefix that ends inside a name part keeps the rows under it, in a folder and at the root
    #[tokio::test]
    async fn partial_prefix() {
        let key = read_key();
        let cluster = tape(&key);

        let nested = list(&cluster, &key, ListObjectsQuery::new("photos/20")).await;
        let root = list(&cluster, &key, ListObjectsQuery::new("se")).await;

        assert_eq!(
            names(&nested.private_objects),
            [b"photos/20.txt".to_vec(), b"photos/2024/a.jpg".to_vec()]
        );
        assert_eq!(names(&nested.objects), [b"photos/2020/c.jpg".to_vec()]);
        assert_eq!(names(&root.private_objects), [b"secret.txt".to_vec()]);
        assert!(root.objects.is_empty());
        assert!(!nested.is_truncated);
        assert!(!root.is_truncated);
    }

    // folders come back under plain names, and a folder both kinds share shows once in a page
    #[tokio::test]
    async fn folders() {
        let key = read_key();
        let cluster = tape(&key);
        let by_folder = ListObjectsQuery::default().with_delimiter(SLASH);
        let in_photos = ListObjectsQuery::new("photos/").with_delimiter(SLASH);
        let in_part = ListObjectsQuery::new("pho").with_delimiter(SLASH);

        let root = list(&cluster, &key, by_folder).await;
        let nested = list(&cluster, &key, in_photos).await;
        let partial = list(&cluster, &key, in_part).await;

        assert_eq!(sorted(&root.common_prefixes), [b"docs/".to_vec(), b"photos/".to_vec()]);
        assert_eq!(names(&root.private_objects), [b"secret.txt".to_vec()]);
        assert_eq!(names(&root.objects), [b"top.txt".to_vec()]);
        assert_eq!(
            sorted(&nested.common_prefixes),
            [b"photos/1999/".to_vec(), b"photos/2020/".to_vec(), b"photos/2024/".to_vec()]
        );
        assert_eq!(names(&nested.private_objects), [b"photos/20.txt".to_vec()]);
        assert_eq!(partial.common_prefixes, [b"photos/".to_vec()]);
        assert!(partial.private_objects.is_empty());
    }

    // the key of a shared folder lists that folder under plain names, and refuses a folder outside it
    #[tokio::test]
    async fn shared_folder() {
        let (cassette, owner) = cassette_and_key();
        let cluster = tape(&owner);
        let key = share_folder(&cassette, &Tape::zeroed(), b"photos");
        let in_photos = ListObjectsQuery::new("photos/").with_delimiter(SLASH);
        let in_docs = ListObjectsQuery::new("docs/");

        let flat = list(&cluster, &key, ListObjectsQuery::new("photos/")).await;
        let grouped = list(&cluster, &key, in_photos).await;
        let outside = cluster.client.list_objects_with_key(&key, in_docs).await;

        assert_eq!(
            names(&flat.private_objects),
            [b"photos/1999/b.jpg".to_vec(), b"photos/20.txt".to_vec(), b"photos/2024/a.jpg".to_vec()]
        );
        assert_eq!(names(&flat.objects), [b"photos/2020/c.jpg".to_vec()]);
        assert_eq!(
            sorted(&grouped.common_prefixes),
            [b"photos/1999/".to_vec(), b"photos/2020/".to_vec(), b"photos/2024/".to_vec()]
        );
        assert_eq!(names(&grouped.private_objects), [b"photos/20.txt".to_vec()]);
        assert!(matches!(
            outside,
            Err(TapedriveError::Privacy(PrivacyError::OutsidePath))
        ));
    }

    // the key of one shared object lists that object, by folder, flat and on a page of one row
    #[tokio::test]
    async fn shared_object() {
        let (cassette, owner) = cassette_and_key();
        let cluster = tape(&owner);
        let key = share_file(&cassette, &Tape::zeroed(), b"photos/20.txt");
        let flat = ListObjectsQuery::new("photos/20.txt/");
        let exact = ListObjectsQuery::new("photos/20.txt");
        let by_folder = flat.clone().with_delimiter(SLASH);
        let one = flat.clone().with_limit(1);

        let grouped = list(&cluster, &key, by_folder).await;
        let listed = list(&cluster, &key, flat).await;
        let exact_page = list(&cluster, &key, exact).await;
        let single = list(&cluster, &key, one).await;

        for page in [grouped, listed, exact_page, single] {
            assert_eq!(names(&page.private_objects), [b"photos/20.txt".to_vec()]);
            assert_eq!(page.private_objects[0].size, StorageUnits::from_bytes(PLAIN_BYTES));
            assert!(page.objects.is_empty());
            assert!(page.common_prefixes.is_empty());
            assert!(!page.is_truncated);
        }
    }

    // a folder share for `photos/` does not leak a sibling file literally named `photos`,
    // while a single-file share for `photos` lists only that file
    #[tokio::test]
    async fn own_object() {
        let (cassette, owner) = cassette_and_key();
        let cluster = tape(&owner);
        put_private(&cluster, &owner, b"photos");
        let folder_key = share_folder(&cassette, &Tape::zeroed(), b"photos");
        let file_key = share_file(&cassette, &Tape::zeroed(), b"photos");

        let by_folder = list(&cluster, &folder_key, ListObjectsQuery::new("photos/")).await;
        let by_file = list(&cluster, &file_key, ListObjectsQuery::new("photos")).await;
        let as_owner = list(&cluster, &owner, ListObjectsQuery::new("photos/")).await;

        assert_eq!(by_folder.private_objects.len(), 3);
        assert_eq!(as_owner.private_objects.len(), 3);
        assert_eq!(names(&by_file.private_objects), [b"photos".to_vec()]);
        assert!(!by_file.is_truncated);
    }

    // a delimiter other than the separator is refused before any request
    #[tokio::test]
    async fn other_delimiter() {
        let key = read_key();
        let cluster = tape(&key);
        let by_dash = ListObjectsQuery::default().with_delimiter("-");
        let by_nothing = ListObjectsQuery::default().with_delimiter("");

        let dash = cluster.client.list_objects_with_key(&key, by_dash).await;
        let nothing = cluster.client.list_objects_with_key(&key, by_nothing).await;

        assert!(matches!(dash, Err(TapedriveError::InvalidArgument(_))));
        assert!(matches!(nothing, Err(TapedriveError::InvalidArgument(_))));
        assert_eq!(cluster.count(LIST_OBJECTS), 0);
    }

    // pages hold the limit, their cursors walk both listings, and every row comes back once
    #[tokio::test]
    async fn paging() {
        let key = read_key();
        let cluster = tape(&key);
        let whole = list(&cluster, &key, ListObjectsQuery::new("photos/")).await;
        let limit = 2;

        let mut private = Vec::new();
        let mut public = Vec::new();
        let mut cursor = None;
        let mut pages = 0;
        loop {
            let mut query = ListObjectsQuery::new("photos/").with_limit(limit);
            if let Some(cursor) = cursor {
                query = query.with_cursor(cursor);
            }
            let page = list(&cluster, &key, query).await;
            pages += 1;
            private.extend(page.private_objects.clone());
            public.extend(page.objects.clone());
            if !page.is_truncated {
                assert_eq!(page.next_cursor, None);
                break;
            }
            assert_eq!(page.count_rows(), limit as usize);
            cursor = page.next_cursor;
        }

        assert_eq!(pages, 2);
        assert_eq!(names(&private), names(&whole.private_objects));
        assert_eq!(names(&public), names(&whole.objects));
        assert_eq!(private.len(), 3);
        assert_eq!(public.len(), 1);
    }

    // a page that fills as the first listing ends is truncated only when the second one holds a row
    #[tokio::test]
    async fn page_edge() {
        let key = read_key();
        let cluster = tape(&key);
        let one = ListObjectsQuery::new("docs/").with_limit(1);
        let both = ListObjectsQuery::new("docs/").with_limit(2);

        let first = list(&cluster, &key, one.clone()).await;
        let cursor = first.next_cursor.clone().expect("a cursor");
        let second = list(&cluster, &key, one.with_cursor(cursor)).await;
        let whole = list(&cluster, &key, both).await;

        assert_eq!(names(&first.objects), [b"docs/readme.txt".to_vec()]);
        assert!(first.is_truncated);
        assert_eq!(names(&second.private_objects), [b"docs/plan.txt".to_vec()]);
        assert!(!second.is_truncated);
        assert_eq!(whole.count_rows(), 2);
        assert!(!whole.is_truncated);
        assert_eq!(whole.next_cursor, None);
    }

    // a page of a filtered listing fills up from as many network pages as it takes
    #[tokio::test]
    async fn filtered_page() {
        let key = read_key();
        let cluster = Cluster::new();
        for index in 0..FILTER_SCAN_ROWS + 5 {
            put_public(&cluster, format!("aa/{index:05}").as_bytes());
        }
        put_public(&cluster, b"zz-first");
        put_public(&cluster, b"zz-second");
        let one = ListObjectsQuery::new("zz").with_limit(1);

        let first = list(&cluster, &key, one.clone()).await;
        let scans = cluster.count(LIST_OBJECTS);
        let cursor = first.next_cursor.clone().expect("a cursor");
        let second = list(&cluster, &key, one.with_cursor(cursor)).await;

        assert_eq!(names(&first.objects), [b"zz-first".to_vec()]);
        assert!(first.is_truncated);
        assert_eq!(scans, 2);
        assert_eq!(names(&second.objects), [b"zz-second".to_vec()]);
        assert!(!second.is_truncated);
    }

    // a row another key encrypted, or one too small to be an encrypted object, stays as the network lists it
    #[tokio::test]
    async fn undecrypted_rows() {
        let key = read_key();
        let other = read_key();
        let cluster = Cluster::new();
        let foreign = put_private(&cluster, &other, b"docs/theirs.txt");
        let short = key.encrypt_name(b"docs/short.txt").expect("encrypt").into_bytes();
        cluster.list(&short, StorageUnits::from_bytes(1));

        let root = list(&cluster, &key, ListObjectsQuery::default()).await;
        let docs = list(&cluster, &key, ListObjectsQuery::new("docs/")).await;

        let mut stored = vec![foreign, short.clone()];
        stored.sort();
        assert!(root.private_objects.is_empty());
        assert_eq!(names(&root.objects), stored);
        assert_eq!(names(&docs.objects), [short]);
        assert_eq!(docs.objects[0].size, StorageUnits::from_bytes(1));
    }

    // a cursor that points past the listings of its prefix is refused
    #[tokio::test]
    async fn foreign_cursor() {
        let key = read_key();
        let cluster = tape(&key);
        let query = ListObjectsQuery::default().with_cursor(vec![1]);

        let refused = cluster.client.list_objects_with_key(&key, query).await;

        assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
    }

    // a prefix with no folder lists the whole tape once, and a folder lists itself and its encrypted form
    #[test]
    fn stored_prefixes() {
        let key = read_key();
        let stored = key.encrypt_name(b"photos/2024/a.jpg").expect("encrypt");

        let whole = get_stored_prefixes(&key, b"").expect("prefixes");
        let partial = get_stored_prefixes(&key, b"pho").expect("prefixes");
        let folder = get_stored_prefixes(&key, b"photos/2024/").expect("prefixes");
        let inside = get_stored_prefixes(&key, b"photos/2024/a").expect("prefixes");

        assert_eq!(whole, [b"".to_vec()]);
        assert_eq!(partial, [b"".to_vec()]);
        assert_eq!(folder.len(), 2);
        assert_eq!(folder[0], b"photos/2024/");
        assert!(stored.as_bytes().starts_with(&folder[1]));
        assert_eq!(inside[0], b"photos/2024/a");
        assert_eq!(inside[1], folder[1]);
    }

    // a folder made of empty parts encrypts to itself, and one listing covers it
    #[test]
    fn empty_folder() {
        let key = read_key();

        let prefixes = get_stored_prefixes(&key, b"/x").expect("prefixes");

        assert_eq!(prefixes, [b"/".to_vec()]);
    }
}
