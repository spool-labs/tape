//! Type definitions for tape-store
//!
//! This module provides all the types used throughout the tape-store crate:
//! - Enums: NodeStatus, ObjectInfo
//! - Keys: EpochKey, UnitKey, SliceKey, TrackLookupKey, vote/snapshot keys
//! - Values: TapeInfo, PackedTrack, snapshot artifacts
mod enums;
pub mod keys;
pub mod slice;
mod values;

// Re-export enum types
pub use enums::{
    AuditDecision, AuditOp, CredentialScope, CredentialStatus, ObjectInfo, PolicyAction,
    PolicyEffect, SystemObjectKind,
};

// Re-export key types
pub use keys::{
    AuditKey, BlockBitmapKey, BlockNumberKey, EpochKey, EventLogKey, LedgerReservationKey,
    MultipartPartChunkKey, MultipartPartKey, ObjectListKey, PendingWriteChunkKey, PendingWriteKey,
    PolicyRuleKey, RemovalKey, ShareByReaderKey, ShareKey, SliceKey, SnapshotArtifactKey,
    TrackHeightKey, TrackLookupKey, UnitKey,
};

// Re-export value types
pub use values::{
    AppliedMigration, AuditEntry, AuthState, BlockBitmapRecord, BlockCursor, BlockCut,
    BudgetLimits, CountedTrack, Credential, CredentialCaps, EpochBlockMeta, LedgerEntry,
    LedgerReservation, MultipartPart, MultipartPartChunk, MultipartUpload, MULTIPART_CHUNK_BYTES,
    ObjectListEntry, ObjectMetadata, PendingOp, PendingState, PendingWrite, PendingWriteChunk,
    PENDING_WRITE_CHUNK_BYTES, PolicyRule, ShareRecord, SliceWrite, SnapshotArtifact, TapeInfo,
    TrackHeightEntry,
};
