//! Local etag cache for `object sync`. A coded etag costs a full erasure
//! encode, so entries keyed by object name remember the etag last computed
//! for a file, along with the plaintext digest of the bytes it was computed
//! from.
//!
//! That gives two ladders. A file whose size and mtime are unchanged answers
//! the unchanged check without reading anything. A file whose mtime moved but
//! whose bytes did not answers it for the cost of one plaintext hash instead of
//! a full erasure encode, which is the common case after a checkout, an rsync,
//! or any rebuild that rewrites identical content.
//!
//! Modification times are stored in nanoseconds. Truncating to milliseconds
//! made a same-size rewrite inside one millisecond invisible, so sync skipped a
//! file that had genuinely changed.
//!
//! The cache is an optimization: any load or save failure degrades to computing
//! etags as before.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use tape_crypto::Hash;
use tape_crypto::hash::hash;

#[derive(Serialize, Deserialize, Clone, Copy)]
struct CacheEntry {
    size: u64,
    mtime_ns: u64,
    /// Digest of the file's bytes, so a file that was only touched can reuse
    /// its etag without re-encoding.
    content: Hash,
    etag: Hash,
}

/// Bumped whenever an entry's meaning changes, so a stale file resets rather
/// than being reinterpreted. Millisecond mtimes read as nanoseconds would
/// silently reintroduce the skipped-file bug this cache exists to avoid.
const SCHEMA_VERSION: u32 = 2;

#[derive(Serialize, Deserialize)]
struct CacheFile {
    version: u32,
    entries: HashMap<String, CacheEntry>,
}

impl Default for CacheFile {
    fn default() -> Self {
        Self {
            version: SCHEMA_VERSION,
            entries: HashMap::new(),
        }
    }
}

pub struct SyncCache {
    file: CacheFile,
    path: PathBuf,
    dirty: bool,
}

impl SyncCache {
    /// Open the cache for a sync root, keyed by its canonical path so the
    /// same directory maps to the same cache wherever the command runs.
    pub fn open(directory: &Path) -> Self {
        let canonical = directory
            .canonicalize()
            .unwrap_or_else(|_| directory.to_path_buf());
        let key = hash(canonical.to_string_lossy().as_bytes());
        let path = cache_dir().join(format!("{key}.json"));
        let file = fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<CacheFile>(&bytes).ok())
            .filter(|file| file.version == SCHEMA_VERSION)
            .unwrap_or_default();
        Self {
            file,
            path,
            dirty: false,
        }
    }

    /// The cached etag for an object whose size and mtime are unchanged, which
    /// answers without reading the file at all.
    pub fn etag_if_stat_matches(&self, name: &str, size: u64, mtime_ns: u64) -> Option<Hash> {
        if mtime_ns == 0 {
            return None;
        }
        self.file
            .entries
            .get(name)
            .filter(|entry| entry.size == size && entry.mtime_ns == mtime_ns)
            .map(|entry| entry.etag)
    }

    /// The cached etag for an object whose bytes hash to `content`, whatever
    /// its mtime now reads, restamping that mtime so the next run answers from
    /// the stat alone.
    ///
    /// This is the rung for a file that was rewritten or touched with identical
    /// content, and it costs the plaintext hash the caller already computed
    /// rather than the erasure encode a fresh etag would need.
    pub fn etag_if_content_matches(
        &mut self,
        name: &str,
        size: u64,
        mtime_ns: u64,
        content: Hash,
    ) -> Option<Hash> {
        let entry = self
            .file
            .entries
            .get_mut(name)
            .filter(|entry| entry.size == size && entry.content == content)?;

        if mtime_ns != 0 && entry.mtime_ns != mtime_ns {
            entry.mtime_ns = mtime_ns;
            self.dirty = true;
        }
        Some(entry.etag)
    }

    /// Record an etag against the bytes and mtime it was computed from. An
    /// unknown mtime is never cached.
    pub fn insert(&mut self, name: String, size: u64, mtime_ns: u64, content: Hash, etag: Hash) {
        if mtime_ns == 0 {
            return;
        }
        self.file.entries.insert(
            name,
            CacheEntry {
                size,
                mtime_ns,
                content,
                etag,
            },
        );
        self.dirty = true;
    }

    /// Drop entries for objects no longer present in the sync set.
    pub fn retain(&mut self, names: &HashSet<String>) {
        let before = self.file.entries.len();
        self.file.entries.retain(|name, _| names.contains(name));
        if self.file.entries.len() != before {
            self.dirty = true;
        }
    }

    /// Persist if anything changed. Best effort: a failed save only means
    /// the next run recomputes.
    pub fn save(&self) {
        if !self.dirty {
            return;
        }
        let Ok(bytes) = serde_json::to_vec(&self.file) else {
            return;
        };
        if let Some(parent) = self.path.parent() {
            if fs::create_dir_all(parent).is_err() {
                return;
            }
        }
        let tmp = self.path.with_extension("json.tmp");
        if fs::write(&tmp, bytes).is_ok() {
            let _ = fs::rename(&tmp, &self.path);
        }
    }
}

fn cache_dir() -> PathBuf {
    crate::config::base_dir().join("sync-cache")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty() -> SyncCache {
        SyncCache {
            file: CacheFile::default(),
            path: PathBuf::from("/dev/null"),
            dirty: false,
        }
    }

    fn entry_roundtrip(cache: &mut SyncCache) {
        let etag = Hash::from([7u8; 32]);
        let content = Hash::from([9u8; 32]);
        cache.insert("site/app.css".into(), 10, 1000, content, etag);

        assert_eq!(cache.etag_if_stat_matches("site/app.css", 10, 1000), Some(etag));
        assert_eq!(cache.etag_if_stat_matches("site/app.css", 11, 1000), None);
        assert_eq!(cache.etag_if_stat_matches("site/app.css", 10, 1001), None);
        assert_eq!(cache.etag_if_stat_matches("missing", 10, 1000), None);
    }

    // Cache hit requires both file size and mtime to match.
    #[test]
    fn get_requires_size_and_mtime() {
        let mut cache = empty();
        entry_roundtrip(&mut cache);
    }

    #[test]
    fn unknown_mtime_is_never_cached() {
        let mut cache = empty();
        cache.insert("a".into(), 1, 0, Hash::from([8u8; 32]), Hash::from([1u8; 32]));
        assert!(cache.file.entries.is_empty());
        assert_eq!(cache.etag_if_stat_matches("a", 1, 0), None);
    }

    // A touched file whose bytes did not change reuses its etag, which is the
    // whole point of storing the plaintext digest. The hit restamps the mtime
    // so the next run answers from the stat alone.
    #[test]
    fn moved_mtime() {
        let mut cache = empty();
        let etag = Hash::from([7u8; 32]);
        let content = Hash::from([9u8; 32]);
        cache.insert("a".into(), 10, 1000, content, etag);

        assert_eq!(cache.etag_if_stat_matches("a", 10, 2000), None);
        assert_eq!(cache.etag_if_content_matches("a", 10, 2000, content), Some(etag));
        assert_eq!(cache.etag_if_stat_matches("a", 10, 2000), Some(etag));
    }

    // Different bytes must miss even at the same size, which is the case
    // millisecond mtimes used to hide.
    #[test]
    fn content_mismatch() {
        let mut cache = empty();
        cache.insert("a".into(), 10, 1000, Hash::from([9u8; 32]), Hash::from([7u8; 32]));

        assert_eq!(cache.etag_if_content_matches("a", 10, 1000, Hash::from([1u8; 32])), None);
        assert_eq!(cache.etag_if_content_matches("a", 11, 1000, Hash::from([9u8; 32])), None);
        assert_eq!(cache.etag_if_content_matches("missing", 10, 1000, Hash::from([9u8; 32])), None);
    }

    #[test]
    fn retain_prunes_departed_objects() {
        let mut cache = empty();
        cache.insert("keep".into(), 1, 1, Hash::from([3u8; 32]), Hash::from([1u8; 32]));
        cache.insert("drop".into(), 1, 1, Hash::from([4u8; 32]), Hash::from([2u8; 32]));

        let names = HashSet::from(["keep".to_string()]);
        cache.retain(&names);

        assert!(cache.etag_if_stat_matches("keep", 1, 1).is_some());
        assert!(cache.etag_if_stat_matches("drop", 1, 1).is_none());
    }

    // Entries written under an older meaning must be discarded, not read as if
    // they meant what they mean now.
    #[test]
    fn stale_schema() {
        let dir = std::env::temp_dir().join(format!("etag-cache-stale-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("cache.json");
        std::fs::write(&path, br#"{"version":1,"entries":{}}"#).unwrap();

        let file = std::fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<CacheFile>(&bytes).ok())
            .filter(|file| file.version == SCHEMA_VERSION);

        assert!(file.is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn save_and_reopen_roundtrip() {
        let dir = std::env::temp_dir().join(format!("etag-cache-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();

        let mut cache = SyncCache::open(&dir);
        cache.path = dir.join("cache.json");
        let etag = Hash::from([9u8; 32]);
        let content = Hash::from([5u8; 32]);
        cache.insert("obj".into(), 5, 500, content, etag);
        cache.save();

        let reloaded: CacheFile =
            serde_json::from_slice(&std::fs::read(dir.join("cache.json")).unwrap()).unwrap();
        assert_eq!(reloaded.entries.get("obj").map(|e| e.etag), Some(etag));
        assert_eq!(reloaded.entries.get("obj").map(|e| e.content), Some(content));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
