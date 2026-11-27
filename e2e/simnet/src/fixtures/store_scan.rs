//! Walks a whole store for bytes it should not hold

use anyhow::{Context, Result};
use tape_store::columns::ALL_COLUMN_FAMILIES;
use tape_store::TapeStore;
use tape_store_api::Store;

/// List the column families of a store that hold `needle` in a key or a value
///
/// Every row of every column family is read as the engine stores it.
pub fn find_in_store<Db: Store>(
    store: &TapeStore<Db>,
    needle: &[u8],
) -> Result<Vec<&'static str>> {
    let engine = store.inner().inner();
    let mut found = Vec::new();
    for family in ALL_COLUMN_FAMILIES {
        let rows = engine
            .iter(family)
            .with_context(|| format!("walk column family {family}"))?;
        for (key, value) in rows {
            if holds(&key, needle) || holds(&value, needle) {
                found.push(*family);
                break;
            }
        }
    }

    Ok(found)
}

/// Whether `haystack` holds `needle` as one run of bytes
pub fn holds(haystack: &[u8], needle: &[u8]) -> bool {
    let Some(first) = needle.first() else {
        return true;
    };
    if haystack.len() < needle.len() {
        return false;
    }

    // most positions fail on the first byte, which spares the full compare
    for at in 0..=haystack.len() - needle.len() {
        if haystack[at] == *first && haystack[at..].starts_with(needle) {
            return true;
        }
    }

    false
}
