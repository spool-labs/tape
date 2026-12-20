//! Runs `tape object ls`: the query, one page, the rows and the table

use std::collections::HashSet;
use std::path::Path;

use ratatui::text::{Line, Span, Text};
use serde::Serialize;

use tape_core::types::StorageUnits;
use tape_crypto::address::Address;
use tape_privacy::keys::read_key::ReadKey;
use tape_sdk::object::{ListObjectsQuery, ListedObject, ObjectListPage, PlainListPage};

use crate::context::{CliSdk, Context};
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::ui::format::format_size;
use crate::ui::styled::Styled;
use crate::ui::table::{Align, Cell, Column, Table};
use crate::ui::theme::{Theme, LEAD_INDENT};
use super::bucket::{
    derive_owner_read_key, discover_reader_shares, resolve_bucket_address, scope_list_prefix,
    select_read_key_for_prefix, select_read_keys_under_prefix,
};

/// What a head and a listing show for a private object's content type, which is encrypted inside the object
pub const ENCRYPTED_TYPE: &str = "encrypted";

/// What a table shows where a row has nothing for a column
const NONE: &str = "-";

/// A listing groups the objects below the next of these into one folder line
const FOLDER_DELIMITER: &str = "/";

#[derive(Serialize)]
pub struct ListObjectsOutput {
    pub bucket_address: String,
    pub prefix: String,
    pub is_recursive: bool,
    pub count: usize,
    pub objects: Vec<ListedObjectOutput>,
    pub common_prefixes: Vec<String>,
    pub next_cursor: Option<String>,
    pub is_truncated: bool,
}

#[derive(Serialize)]
pub struct ListedObjectOutput {
    pub name: String,
    pub size: u64,
    pub etag: String,
    pub content_type: String,
    #[serde(rename = "private")]
    pub is_private: bool,
    pub last_modified: Option<i64>,
    pub slot: u64,
    pub data_tape: String,
    pub track_number: u64,
    pub track: String,
    pub value_kind: u64,
}

impl CliOutput for ListObjectsOutput {
    fn print_text(&self) {
        if self.objects.is_empty() && self.common_prefixes.is_empty() {
            println!("no objects");
        } else {
            let ct_width = self
                .objects
                .iter()
                .map(|object| object.content_type.len())
                .chain(std::iter::once("CONTENT-TYPE".len()))
                .max()
                .unwrap_or("CONTENT-TYPE".len());
            println!("{:<6}  {:>12}  {:<ct_width$}  NAME", "TYPE", "SIZE", "CONTENT-TYPE");
            for prefix in &self.common_prefixes {
                println!("{:<6}  {:>12}  {:<ct_width$}  {}", "prefix", "-", "-", prefix);
            }
            for object in &self.objects {
                println!(
                    "{:<6}  {:>12}  {:<ct_width$}  {}",
                    "object", object.size, object.content_type, object.name
                );
            }
        }

        if self.is_truncated {
            println!(
                "next cursor (hex): {}",
                self.next_cursor.as_deref().unwrap_or("")
            );
        }
    }
}

impl Styled for ListObjectsOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let indent = " ".repeat(usize::from(LEAD_INDENT));
        if self.objects.is_empty() && self.common_prefixes.is_empty() {
            return Text::from(Line::from(Span::styled(format!("{indent}no objects"), theme.dim)));
        }

        let mut rows = Vec::new();
        for prefix in &self.common_prefixes {
            rows.push(vec![dim_cell(NONE, theme), dim_cell(NONE, theme), plain_cell(prefix)]);
        }
        for object in &self.objects {
            let size = format_size(StorageUnits::from_bytes(object.size));
            rows.push(vec![
                plain_cell(&size),
                dim_cell(&object.content_type, theme),
                plain_cell(&object.name),
            ]);
        }
        let table = Table {
            columns: vec![
                Column { heading: "SIZE".to_string(), align: Align::Right },
                Column { heading: "TYPE".to_string(), align: Align::Left },
                Column { heading: "NAME".to_string(), align: Align::Left },
            ],
            rows,
        };

        let mut text = table.to_text(theme);
        if self.is_truncated {
            let cursor = self.next_cursor.as_deref().unwrap_or_default();
            let more = format!("{indent}more with --cursor {cursor}");
            text.lines.push(Line::from(Span::styled(more, theme.dim)));
        }
        text
    }
}

pub async fn run_list(
    ctx: &Context,
    prefix: Option<String>,
    is_recursive: bool,
    limit: Option<u32>,
    cursor: Option<String>,
    bucket_flag: Option<&str>,
    tape_flag: Option<&Path>,
) -> Result<ListObjectsOutput> {
    if limit == Some(0) {
        return Err(Error::Invalid("--limit must be > 0".into()));
    }
    let cursor = match cursor {
        Some(cursor) => Some(decode_cursor(&cursor)?),
        None => None,
    };

    let bucket = resolve_bucket_address(ctx, bucket_flag, tape_flag)?;

    let (prefix_value, page) = if let Some(key) = ctx.find_cassette(tape_flag, bucket)? {
        let sdk = ctx.operator_sdk(&key)?;
        let (_, read_key) = derive_owner_read_key(&sdk, &key).await?;
        let prefix_value = prefix.unwrap_or_default();
        let query = list_query(&prefix_value, is_recursive, limit, cursor);
        let page = sdk
            .list_objects_with_key(&read_key, query)
            .await
            .map_err(|e| Error::Sdk(format!("list_objects_with_key: {e}")))?;
        (prefix_value, page)
    } else if let Some((reader_sdk, keys)) = discover_reader_shares(ctx, &bucket).await? {
        list_as_reader(&reader_sdk, &bucket, &keys, prefix, is_recursive, limit, cursor).await?
    } else {
        let sdk = ctx.sdk()?;
        let prefix_value = prefix.unwrap_or_default();
        let query = list_query(&prefix_value, is_recursive, limit, cursor);
        let page = list_as_stored(&sdk, &bucket, query).await?;
        (prefix_value, page)
    };

    let next_cursor = page.next_cursor.as_ref().map(|cursor| encode_cursor(cursor));
    let is_truncated = page.is_truncated;
    let common_prefixes = render_folders(&page.common_prefixes);
    let objects = render_objects(page);

    Ok(ListObjectsOutput {
        bucket_address: bucket.to_string(),
        prefix: prefix_value,
        is_recursive,
        count: objects.len() + common_prefixes.len(),
        objects,
        common_prefixes,
        next_cursor,
        is_truncated,
    })
}

/// List objects on a remote tape for a reader holding one or more active on-chain shares.
async fn list_as_reader(
    sdk: &CliSdk,
    bucket: &Address,
    keys: &[ReadKey],
    prefix: Option<String>,
    is_recursive: bool,
    limit: Option<u32>,
    cursor: Option<Vec<u8>>,
) -> Result<(String, PlainListPage)> {
    if let Some(prefix_value) = prefix {
        if let Some(read_key) = select_read_key_for_prefix(keys, prefix_value.as_bytes()) {
            let query = list_query(&prefix_value, is_recursive, limit, cursor);
            let page = sdk
                .list_objects_with_key(read_key, query)
                .await
                .map_err(|e| Error::Sdk(format!("list_objects_with_key: {e}")))?;
            return Ok((prefix_value, page));
        }

        let under = select_read_keys_under_prefix(keys, prefix_value.as_bytes());
        if !under.is_empty() {
            if cursor.is_some() {
                return Err(Error::Invalid(
                    "--cursor requires a prefix covered by a single share".into(),
                ));
            }
            let page = list_across_scopes(sdk, &under, is_recursive, limit).await?;
            return Ok((prefix_value, page));
        }

        let query = list_query(&prefix_value, is_recursive, limit, cursor);
        let page = list_as_stored(sdk, bucket, query).await?;
        return Ok((prefix_value, page));
    }

    let scopes = select_read_keys_under_prefix(keys, b"");
    if scopes.len() == 1 {
        let scope_prefix = scope_list_prefix(scopes[0]);
        let query = list_query(&scope_prefix, is_recursive, limit, cursor);
        let page = sdk
            .list_objects_with_key(scopes[0], query)
            .await
            .map_err(|e| Error::Sdk(format!("list_objects_with_key: {e}")))?;
        return Ok((scope_prefix, page));
    }

    if cursor.is_some() {
        return Err(Error::Invalid(
            "--cursor requires a prefix when listing multiple shared scopes".into(),
        ));
    }
    let page = list_across_scopes(sdk, &scopes, is_recursive, limit).await?;
    Ok((String::new(), page))
}

/// List across multiple non-redundant shared scopes and merge into one deduplicated page.
async fn list_across_scopes(
    sdk: &CliSdk,
    keys: &[&ReadKey],
    is_recursive: bool,
    limit: Option<u32>,
) -> Result<PlainListPage> {
    let mut merged = PlainListPage {
        private_objects: Vec::new(),
        objects: Vec::new(),
        common_prefixes: Vec::new(),
        next_cursor: None,
        is_truncated: false,
    };
    let mut seen_objects = HashSet::new();
    let mut seen_prefixes = HashSet::new();
    let cap = limit.map(|l| l as usize);

    for key in keys {
        let remaining = match cap {
            Some(cap) => {
                let current = merged.private_objects.len()
                    + merged.objects.len()
                    + merged.common_prefixes.len();
                if current >= cap {
                    merged.is_truncated = true;
                    break;
                }
                Some((cap - current) as u32)
            }
            None => None,
        };

        let scope_prefix = scope_list_prefix(key);
        let query = list_query(&scope_prefix, is_recursive, remaining, None);
        let page = sdk
            .list_objects_with_key(key, query)
            .await
            .map_err(|e| Error::Sdk(format!("list_objects_with_key: {e}")))?;
        if page.is_truncated {
            merged.is_truncated = true;
        }
        for object in page.private_objects {
            if seen_objects.insert((object.track, object.name.clone())) {
                merged.private_objects.push(object);
            }
        }
        for object in page.objects {
            if seen_objects.insert((object.track, object.name.clone())) {
                merged.objects.push(object);
            }
        }
        for folder in page.common_prefixes {
            if seen_prefixes.insert(folder.clone()) {
                merged.common_prefixes.push(folder);
            }
        }
    }

    Ok(merged)
}

/// Wrap a page of the network's listing, where no key decrypted a private object
pub fn to_plain_page(page: ObjectListPage) -> PlainListPage {
    PlainListPage {
        private_objects: Vec::new(),
        objects: page.objects,
        common_prefixes: page.common_prefixes,
        next_cursor: page.next_cursor,
        is_truncated: page.is_truncated,
    }
}

pub fn render_bytes(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn plain_cell(text: &str) -> Cell {
    vec![Span::raw(text.to_string())]
}

fn dim_cell(text: &str, theme: &Theme) -> Cell {
    vec![Span::styled(text.to_string(), theme.dim)]
}

fn decode_cursor(cursor: &str) -> Result<Vec<u8>> {
    hex::decode(cursor).map_err(|e| Error::Invalid(format!("invalid --cursor; expected hex: {e}")))
}

/// Build the query of one listing page
///
/// A listing groups by folder, so everything below the next `/` under the
/// prefix comes back as one folder. A recursive one asks for every object
/// under the prefix.
fn list_query(
    prefix: &str,
    is_recursive: bool,
    limit: Option<u32>,
    cursor: Option<Vec<u8>>,
) -> ListObjectsQuery {
    let mut query = ListObjectsQuery::new(prefix);
    if !is_recursive {
        query = query.with_delimiter(FOLDER_DELIMITER);
    }
    if let Some(cursor) = cursor {
        query = query.with_cursor(cursor);
    }
    if let Some(limit) = limit {
        query = query.with_limit(limit);
    }

    query
}

/// List one page as the network stores it, for a bucket whose cassette is elsewhere
async fn list_as_stored(
    sdk: &CliSdk,
    bucket: &Address,
    query: ListObjectsQuery,
) -> Result<PlainListPage> {
    let page = sdk
        .list_objects(bucket, query)
        .await
        .map_err(|e| Error::Sdk(format!("list_objects: {e}")))?;

    Ok(to_plain_page(page))
}

fn encode_cursor(cursor: &[u8]) -> String {
    hex::encode(cursor)
}

/// Render the folders of a page, sorted for display
fn render_folders(folders: &[Vec<u8>]) -> Vec<String> {
    let mut rendered: Vec<String> = folders.iter().map(|folder| render_bytes(folder)).collect();
    rendered.sort();
    rendered
}

/// Render the objects of a page, sorted by plain name for display
fn render_objects(page: PlainListPage) -> Vec<ListedObjectOutput> {
    let mut objects = Vec::with_capacity(page.private_objects.len() + page.objects.len());
    for object in page.private_objects {
        objects.push(render_object(object, true));
    }
    for object in page.objects {
        objects.push(render_object(object, false));
    }
    objects.sort_by(|left, right| left.name.cmp(&right.name));
    objects
}

/// Render one row of a listing
///
/// A private object comes under its plain name and at its plain size, and
/// its content type shows as encrypted.
fn render_object(object: ListedObject, is_private: bool) -> ListedObjectOutput {
    let content_type = match is_private {
        true => ENCRYPTED_TYPE,
        false => object.content_type.to_str(),
    };

    ListedObjectOutput {
        name: render_bytes(&object.name),
        size: object.size.to_bytes(),
        etag: object.etag.to_string(),
        content_type: content_type.to_string(),
        is_private,
        last_modified: object.block_time,
        slot: object.slot.0,
        data_tape: object.data_tape.to_string(),
        track_number: object.track_number.0,
        track: object.track.to_string(),
        value_kind: object.value_kind,
    }
}

#[cfg(test)]
mod tests {
    use tape_core::types::{ContentType, SlotNumber, TrackNumber};
    use tape_crypto::Hash;

    use super::*;

    fn lines(text: Text<'static>) -> Vec<String> {
        let mut lines = Vec::new();
        for line in text.lines {
            lines.push(line.to_string().trim_end().to_string());
        }
        lines
    }

    /// The size of the plain file the private fixtures stand for
    const PLAIN_BYTES: u64 = 10_240;

    fn listed(name: &str, size: u64) -> ListedObjectOutput {
        ListedObjectOutput {
            name: name.to_string(),
            size,
            etag: String::new(),
            content_type: "text/plain".to_string(),
            is_private: false,
            last_modified: None,
            slot: 0,
            data_tape: String::new(),
            track_number: 0,
            track: String::new(),
            value_kind: 0,
        }
    }

    fn listing(objects: Vec<ListedObjectOutput>, prefixes: &[&str]) -> ListObjectsOutput {
        ListObjectsOutput {
            bucket_address: String::new(),
            prefix: String::new(),
            is_recursive: false,
            count: objects.len() + prefixes.len(),
            objects,
            common_prefixes: prefixes.iter().map(|prefix| prefix.to_string()).collect(),
            next_cursor: None,
            is_truncated: false,
        }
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

    // a page renders both lists as one, sorted by plain name, with a private row's content type encrypted
    #[test]
    fn listed_rows() {
        let page = page(&[b"notes/b.txt", b"notes/d.txt"], &[b"notes/c.txt", b"notes/a.txt"]);

        let rows = render_objects(page);

        let mut shown = Vec::new();
        for row in &rows {
            shown.push((row.name.as_str(), row.is_private, row.content_type.as_str()));
        }
        assert_eq!(
            shown,
            [
                ("notes/a.txt", false, "text/plain"),
                ("notes/b.txt", true, ENCRYPTED_TYPE),
                ("notes/c.txt", false, "text/plain"),
                ("notes/d.txt", true, ENCRYPTED_TYPE),
            ]
        );
        assert_eq!(rows[1].size, PLAIN_BYTES);
    }

    // the folders of a page render sorted
    #[test]
    fn listed_folders() {
        let folders = [b"photos/".to_vec(), b"docs/".to_vec()];

        assert_eq!(render_folders(&folders), ["docs/", "photos/"]);
    }

    // a listing groups by folder on `/`, and keeps the prefix, the limit and the cursor it was given
    #[test]
    fn grouped_query() {
        let query = list_query("photos/", false, Some(5), Some(b"photos/b".to_vec()));

        assert_eq!(query.prefix, b"photos/");
        assert_eq!(query.delimiter.as_deref(), Some(&b"/"[..]));
        assert_eq!(query.limit, 5);
        assert_eq!(query.cursor.as_deref(), Some(&b"photos/b"[..]));
    }

    // a recursive listing asks for every object under the prefix, with no grouping
    #[test]
    fn recursive_query() {
        let query = list_query("photos/", true, None, None);

        assert_eq!(query, ListObjectsQuery::new("photos/"));
        assert_eq!(query.delimiter, None);
    }

    // a listing's JSON says whether it was recursive, and holds no delimiter
    #[test]
    fn listing_fields() {
        let mut listing = listing(Vec::new(), &[]);
        listing.is_recursive = true;

        let json = serde_json::to_value(&listing).expect("serialize the listing");

        assert_eq!(json["is_recursive"], true);
        assert!(json.get("delimiter").is_none());
    }

    // a page the network listed holds no private object
    #[test]
    fn stored_page() {
        let stored = ObjectListPage {
            objects: vec![object(b"docs/readme.txt")],
            common_prefixes: vec![b"photos/".to_vec()],
            next_cursor: Some(b"docs/z".to_vec()),
            is_truncated: true,
        };

        let page = to_plain_page(stored);

        assert!(page.private_objects.is_empty());
        assert_eq!(page.objects, [object(b"docs/readme.txt")]);
        assert_eq!(page.common_prefixes, [b"photos/".to_vec()]);
        assert_eq!(page.next_cursor.as_deref(), Some(&b"docs/z"[..]));
        assert!(page.is_truncated);
    }

    // a listing is a table: prefixes first with nothing for a size, then each object
    #[test]
    fn listing_table() {
        let listing = listing(vec![listed("notes.txt", 10_240)], &["photos/"]);

        assert_eq!(
            lines(listing.styled(&Theme::bare())),
            [
                "      SIZE  TYPE        NAME",
                "         -  -           photos/",
                "  10.0 KiB  text/plain  notes.txt"
            ]
        );
    }

    // an empty listing says so on one line
    #[test]
    fn empty_listing() {
        assert_eq!(lines(listing(Vec::new(), &[]).styled(&Theme::bare())), ["  no objects"]);
    }

    // a listing cut short ends with how to ask for the rest
    #[test]
    fn truncated_listing() {
        let mut listing = listing(vec![listed("notes.txt", 3)], &[]);
        listing.is_truncated = true;
        listing.next_cursor = Some("6e6f".to_string());

        let lines = lines(listing.styled(&Theme::bare()));

        assert_eq!(lines.last().map(String::as_str), Some("  more with --cursor 6e6f"));
    }
}
