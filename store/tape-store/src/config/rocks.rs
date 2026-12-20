//! Column family and database configuration for the RocksDB bench arm
//!
//! - **BlockBased**: Every column family. This is the only table format that
//!   honors the `Store` trait's ordered-iteration contract (`iter_from` from
//!   an arbitrary start key); hash-based formats silently return empty seek
//!   iterators for flushed data.
//! - **BlobDB**: Large values (slices up to 32 MiB) to reduce write amplification
//! - **Prefix Extractors**: Only on CFs whose access pattern is a prefix scan;
//!   CFs that need total-order iteration get none

use super::BULK_COLUMN_FAMILIES;
use tape_store_rocks::{
    key_index_family, Cache, ColumnFamilyConfig, ColumnFamilyDescriptor, Options,
};

// Re-export rocksdb types needed for configuration
use rocksdb;

/// Block cache size for one RocksDB instance
///
/// One cache is shared by every column family on the instance. RocksDB hands a
/// table factory its own 32 MiB cache when none is set, so without this the two
/// instances would carry a private cache per family: roughly a gigabyte of
/// capacity that nothing bounds and that fills as the store grows.
const BLOCK_CACHE_BYTES: usize = 96 * 1024 * 1024;

/// Ceiling on memtable memory across all column families of one instance
///
/// Per-family write buffers only bound one family at a time. With 28 families
/// on the metadata volume, the sum is what matters on a small box, and RocksDB
/// leaves it unbounded unless this is set. Crossing it flushes the largest
/// memtable rather than stalling writes.
const TOTAL_WRITE_BUFFER_BYTES: usize = 128 * 1024 * 1024;

/// Create optimized column family configurations for all TapeStore column families
///
/// Returns a vector of `ColumnFamilyDescriptor` instances, one for each column family
/// in the tape-store. Each CF is configured based on its access patterns and data characteristics.
///
/// # Column Family Configurations
///
/// ## Metadata Columns
/// - `meta` - String keys, arbitrary values
/// - `tape` - 32-byte Address keys
/// - `track` - 32-byte Address keys, packed compressed-track values
/// - `track_lookup` - 48-byte ordered tape track index with 32-byte tape prefix
/// - `track_group_index` - 34-byte key, virtual group then track
/// - `track_uncertified` - 40-byte key, registered epoch then track
/// - `track_data` - 32-byte Address keys, local track payload values
/// - `object_info` - 32-byte Address keys
/// - `object_metadata` - 32-byte Address keys, named object reverse lookup
///
/// ## Sync Columns
/// - `sync_cursor` - Singleton (0-byte key)
/// - `gc` - String keys
///
/// ## Spool Columns (NOT epoch-namespaced)
/// - `spool_missing_track` - 36-byte MissingTrackKey with a 2-byte position and origin prefix
/// - `spool_state` - 3-byte key, position then virtual group
/// - `spool_owner_history` - 10-byte key, epoch then stored spool
///
/// ## Slice Data Column (BlobDB)
/// - `slice` - 34-byte SliceKey, large (~1MB) values (BlobDB with 2-byte prefix)
///
/// ## Event Log Column
/// - `event_log` - 20-byte EventLogKey with 8-byte epoch prefix (BlockBased)
///
/// ## Block Certification Columns
/// - `block_proposal` - 48-byte BlockKey (`[epoch 8B][group 8B][block_id 32B]`, BlockBased)
/// - `block_turn` - 24-byte BlockTurnKey (`[epoch 8B][group 8B][turn 8B]`, BlockBased)
/// - `pending_object_overwrite` - 32-byte track Address key (BlockBased)
///
/// ## Snapshot Coordination Columns
/// - `snapshot_artifact` - 24-byte key with 16-byte group prefix (BlobDB)
///
/// ## S3 Write-Authorization Columns
/// - `credential` - String access-key-id keys, Credential values (BlockBased)
/// - `audit_log` - 12-byte AuditKey, total-order (BlockBased, no prefix extractor)
pub fn create_tape_store_configs() -> Vec<ColumnFamilyDescriptor> {
    let cache = Cache::new_lru_cache(BLOCK_CACHE_BYTES);
    tape_store_column_configs(&cache)
        .into_iter()
        .map(ColumnFamilyConfig::build)
        .collect()
}

/// Every column family's shape, unbuilt, over one instance-wide cache
///
/// A caller opening these for something other than a node run overlays its own
/// sizing with `with_options` before building them, which is how the bench arm
/// gets a cache and a compaction budget fit for its box. The shapes themselves,
/// prefix extractors and blob thresholds and which family sits on which volume,
/// are what the node runs and are not a caller's to change.
pub fn tape_store_column_configs(cache: &Cache) -> Vec<ColumnFamilyConfig> {
    vec![
        // Meta - variable-size keys and values, infrequent access
        ColumnFamilyConfig::new("meta")
            .with_block_based(cache),

        // Tape - 32-byte Address keys, small TapeInfo values
        ColumnFamilyConfig::new("tape")
            .with_block_based(cache),

        // Track - 32-byte Address keys, PackedTrack values.
        // Total-order iteration is load-bearing (sizing, GC, spool scans);
        // no prefix extractor.
        ColumnFamilyConfig::new("track")
            .with_block_based(cache),

        // Track lookup - ordered by (tape, tape_number, track_number)
        // 32-byte tape prefix for efficient per-tape scans
        ColumnFamilyConfig::new("track_lookup")
            .with_block_based(cache)
            .with_prefix_extractor(32),

        // Track group index - 34-byte key, read a page at a time
        // across runs of groups, so no prefix extractor
        ColumnFamilyConfig::new("track_group_index")
            .with_block_based(cache),

        // Track data - 32-byte Address keys, local payload values
        ColumnFamilyConfig::new("track_data")
            .with_block_based(cache),

        // Object info - 32-byte Address keys, ObjectInfo values
        ColumnFamilyConfig::new("object_info")
            .with_block_based(cache),

        // Object metadata - 32-byte Address keys, ObjectMetadata values
        ColumnFamilyConfig::new("object_metadata")
            .with_block_based(cache),

        // Object list - per-bucket S3 listing index ([bucket 32B][name var])
        // 32-byte bucket prefix for efficient per-bucket prefix scans
        ColumnFamilyConfig::new("object_list")
            .with_block_based(cache)
            .with_prefix_extractor(32),

        // Sync cursor - singleton (empty key)
        ColumnFamilyConfig::new("sync_cursor")
            .with_block_based(cache),

        // GC progress - String keys
        ColumnFamilyConfig::new("gc")
            .with_block_based(cache),

        // Spool missing track - 36-byte MissingTrackKey, read in runs of virtual groups
        // 2-byte position and origin prefix
        ColumnFamilyConfig::new("spool_missing_track")
            .with_block_based(cache)
            .with_prefix_extractor(2),

        // Spool state - 3-byte key, position then virtual group
        ColumnFamilyConfig::new("spool_state")
            .with_block_based(cache),

        // Spool owner history - 10-byte key, epoch then stored spool
        ColumnFamilyConfig::new("spool_owner_history")
            .with_block_based(cache),

        // Slice - 34-byte SliceKey, large (~1MB) values
        // 2-byte spool prefix for iteration by spool
        ColumnFamilyConfig::new("slice")
            .with_block_based(cache)
            .with_blob_db(256 * 1024) // 256 KiB threshold
            .with_prefix_extractor(2),

        // Event log - 20-byte EventLogKey (epoch 8B + slot 8B + seq 4B)
        // 8-byte epoch prefix for efficient per-epoch scanning and deletion
        ColumnFamilyConfig::new("event_log")
            .with_block_based(cache)
            .with_prefix_extractor(8),

        // Snapshot artifacts - staged local slices indexed by (epoch, group, chunk)
        ColumnFamilyConfig::new("snapshot_artifact")
            .with_block_based(cache)
            .with_blob_db(256 * 1024)
            .with_prefix_extractor(16),

        // Credential - S3 write credentials keyed by access key id (String).
        // Point lookups by access key id; total-order iteration for admin listing.
        ColumnFamilyConfig::new("credential")
            .with_block_based(cache),

        // Policy rules - ordered write-authorization ruleset ([priority 4B][id 8B]).
        ColumnFamilyConfig::new("policy_rule")
            .with_block_based(cache),

        // Auth state - singleton write-authorization control state (kill switch,
        // policy version, default-budget override). 0-byte key.
        ColumnFamilyConfig::new("auth_state")
            .with_block_based(cache),

        // Audit log - append-only authorize decisions ([timestamp 8B][seq 4B]).
        ColumnFamilyConfig::new("audit_log")
            .with_block_based(cache),

        // Ledger - per-principal accounting row keyed by 32-byte owner Address.
        ColumnFamilyConfig::new("ledger")
            .with_block_based(cache),

        // Ledger reservations - outstanding budget holds
        // ([created_at 8B][principal 32B][seq 8B]).
        ColumnFamilyConfig::new("ledger_reservation")
            .with_block_based(cache),

        // S3 multipart upload metadata keyed by upload id (String).
        ColumnFamilyConfig::new("s3_multipart_upload")
            .with_block_based(cache),

        // S3 multipart part metadata keyed by ([upload 32B][part_number 4B]).
        // 32-byte upload prefix for scoped per-upload scans; small values.
        ColumnFamilyConfig::new("s3_multipart_part")
            .with_block_based(cache)
            .with_prefix_extractor(32),

        // S3 multipart part payloads keyed identically to their metadata; large
        // values held only until completion/abort.
        ColumnFamilyConfig::new("s3_multipart_part_data")
            .with_block_based(cache)
            .with_blob_db(256 * 1024)
            .with_prefix_extractor(32),

        // S3 pending writes keyed by ([tape 32B][object key]); small values.
        ColumnFamilyConfig::new("s3_pending_write")
            .with_block_based(cache),

        // S3 pending write payloads in 8 MiB chunks, keyed by
        // ([tape 32B][key length 4B][object key][chunk 4B]); held only until
        // the write lands.
        ColumnFamilyConfig::new("s3_pending_write_data")
            .with_block_based(cache)
            .with_blob_db(256 * 1024),

        // Removal log - 48-byte RemovalKey ([tape 32B][tape_number 8B][epoch 8B]),
        // a row per tape closed or rewound in an epoch.
        // The prune walks the whole column, so no prefix extractor.
        ColumnFamilyConfig::new("removal_log")
            .with_block_based(cache),

        // Share - 96-byte ShareKey ([tape 32B][reader 32B][key_hash 32B]),
        // 32-byte tape prefix for per-tape and per-(tape, reader) scans.
        ColumnFamilyConfig::new("share")
            .with_block_based(cache)
            .with_prefix_extractor(32),

        // Share by reader - 96-byte ShareByReaderKey ([reader 32B][tape 32B][key_hash 32B]),
        // 32-byte reader prefix for per-reader scans.
        ColumnFamilyConfig::new("share_by_reader")
            .with_block_based(cache)
            .with_prefix_extractor(32),

        // Certification block proposals - 48-byte key ([epoch 8B][group 8B][block_id 32B]).
        // Scanned by both 8-byte epoch prefix (prune) and 16-byte group prefix, so no prefix extractor.
        ColumnFamilyConfig::new("block_proposal")
            .with_block_based(cache),

        // Per-turn block equivocation guard - 24-byte key ([epoch 8B][group 8B][turn 8B]).
        ColumnFamilyConfig::new("block_turn")
            .with_block_based(cache),

        // Parked coded named-object overwrites awaiting block certification (32-byte track key).
        ColumnFamilyConfig::new("pending_object_overwrite")
            .with_block_based(cache),

        // Uncertified registered coded tracks - 40-byte key ([registered_epoch 8B][track 32B]).
        // Total-order epoch range scans require no prefix extractor.
        ColumnFamilyConfig::new("track_uncertified")
            .with_block_based(cache),
    ]
}


/// Column family configurations for the metadata (fast volume) store
pub fn create_metadata_store_configs() -> Vec<ColumnFamilyDescriptor> {
    create_tape_store_configs()
        .into_iter()
        .filter(|cf| !BULK_COLUMN_FAMILIES.contains(&cf.name()))
        .collect()
}

/// Bulk families whose keys RocksDB mirrors in a small family beside them
///
/// A count or a key listing over slices would otherwise load every slice it
/// touches from the blob files. See `RocksStore::with_key_index`.
pub const KEY_INDEXED_FAMILIES: &[&str] = &["slice"];

/// Column family configurations for the bulk (large volume) store
///
/// The tape store's bulk families, then the mirror family of each key-indexed
/// one, which has to share its instance so the two are written in one batch.
pub fn create_bulk_store_configs() -> Vec<ColumnFamilyDescriptor> {
    let cache = Cache::new_lru_cache(BLOCK_CACHE_BYTES);

    let mut configs = Vec::new();
    for config in tape_store_column_configs(&cache) {
        if BULK_COLUMN_FAMILIES.contains(&config.name()) {
            configs.push(config.build());
        }
    }
    for family in KEY_INDEXED_FAMILIES {
        let mirror = ColumnFamilyConfig::new(key_index_family(family)).with_block_based(&cache);
        configs.push(mirror.build());
    }
    configs
}

/// Cap on total write-ahead-log size, so a write burst cannot balloon the volume
const MAX_TOTAL_WAL_SIZE_BYTES: u64 = 1024 * 1024 * 1024;

/// Default compaction rate for the metadata volume, sized for a fast device
pub const DEFAULT_META_COMPACTION_MB_PER_SEC: u64 = 200;

/// Default compaction rate for the bulk volume
pub const DEFAULT_BULK_COMPACTION_MB_PER_SEC: u64 = 100;

/// Create database-wide options for TapeStore
///
/// Returns a configured Options instance with settings optimized for the
/// TapeStore workload: 64 MiB write buffers, parallelism scaled to CPU count,
/// LZ4 compression, the given compaction rate limit, and a bounded WAL. A rate
/// of 0 leaves compaction unpaced.
pub fn create_db_options(compaction_mb_per_sec: u64) -> Options {
    let mut options = base_db_options();

    // RocksDB divides by the rate it is handed, and on x86 a rate of 0 kills
    // the process as the store opens. No limiter is what 0 asks for.
    if compaction_mb_per_sec == 0 {
        return options;
    }

    // Rate limiting for compaction to prevent I/O spikes
    // set_ratelimiter(rate_bytes_per_sec, refill_period_us, fairness)
    let rate_limit_bytes_per_sec = compaction_mb_per_sec
        .saturating_mul(1024 * 1024)
        .min(i64::MAX as u64) as i64;
    options.set_ratelimiter(rate_limit_bytes_per_sec, 100_000, 10);

    options
}

/// Create options for a secondary instance, which never flushes or compacts
/// and so carries no compaction rate limiter
pub fn create_secondary_db_options() -> Options {
    base_db_options()
}

fn base_db_options() -> Options {
    let mut options = Options::default();

    // Basic database options
    options.create_if_missing(true);
    options.create_missing_column_families(true);

    // Memory and write buffer tuning
    // 64 MiB per write buffer, up to 4 buffers per CF, bounded in total
    options.set_write_buffer_size(64 * 1024 * 1024);
    options.set_max_write_buffer_number(4);
    options.set_min_write_buffer_number_to_merge(2);
    options.set_db_write_buffer_size(TOTAL_WRITE_BUFFER_BYTES);

    // Parallelism - scale with CPU count
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4) as i32;
    options.increase_parallelism(cpus);
    options.set_max_background_jobs(cpus);

    // Compression - LZ4 is fast and good enough
    options.set_compression_type(rocksdb::DBCompressionType::Lz4);

    // Bound the WAL so a write burst cannot fill the fast volume
    options.set_max_total_wal_size(MAX_TOTAL_WAL_SIZE_BYTES);

    options
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::columns::ALL_COLUMN_FAMILIES;

    // every family tape-store declares is configured, in the declared order
    #[test]
    fn test_config_names() {
        let configs = create_tape_store_configs();
        let names: Vec<&str> = configs.iter().map(|cf| cf.name()).collect();

        assert_eq!(names, ALL_COLUMN_FAMILIES);
    }

    #[test]
    fn test_db_options() {
        let opts = create_db_options(DEFAULT_META_COMPACTION_MB_PER_SEC);
        drop(opts);
    }

    // the two volumes split every column family with no overlap
    #[test]
    fn test_volume_partition() {
        let meta: Vec<String> = create_metadata_store_configs()
            .iter()
            .map(|cf| cf.name().to_string())
            .collect();
        let bulk: Vec<String> = create_bulk_store_configs()
            .iter()
            .map(|cf| cf.name().to_string())
            .collect();

        // The two volumes partition every column family with no overlap, and
        // the bulk volume also carries the slice keys mirror.
        assert_eq!(meta.len() + bulk.len(), create_tape_store_configs().len() + 1);
        assert_eq!(
            bulk,
            vec!["track_data", "slice", "snapshot_artifact", "slice_keys"]
        );
        assert!(meta.iter().all(|cf| !BULK_COLUMN_FAMILIES.contains(&cf.as_str())));
    }

    // a mirrored family sits on the bulk volume, where its mirror is opened
    #[test]
    fn mirrors_on_bulk() {
        for family in KEY_INDEXED_FAMILIES {
            assert!(BULK_COLUMN_FAMILIES.contains(family));
        }
    }
}
