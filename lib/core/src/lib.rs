#![allow(unexpected_cfgs)]

pub mod bft;
pub mod block;
pub mod encoding;
pub mod erasure;
pub mod share;
pub mod object;
pub mod track;
pub mod spooler;
pub mod staking;
pub mod system;
pub mod types;
pub mod snapshot;
pub mod tape;
pub mod thresholds;
mod macros;

pub mod prelude {
    pub use crate::encoding::{EncodingProfile, ErasureCode, TAPENET_PROFILE};
    pub use crate::thresholds::{validate_profile, NetworkParams, Thresholds, TrustModel};
    pub use crate::object::object_etag;
    pub use crate::types::{GroupIndex, SpoolIndex, VirtualGroup};
    pub use crate::system::{EpochPhase, EpochState, NodeStatus, VoteKind};
    pub use crate::track::blob::BlobEncoding;
    pub use crate::track::data::{
        BlobData, BlobDataSlice, BlobInfo, BlobInfoSlice, KeyInput, KeyInputSlice,
        TrackObjectInfo, TrackObjectInfoSlice,
    };
    pub use crate::track::types::{CompressedTrack, KeyKind, TrackState, ValueKind};
    pub use crate::types::{
        BlockNumber, ChunkNumber, ContentType, EpochNumber, NodeId, SlotNumber, StorageUnits,
        StripeCount, TapeNumber, TrackNumber,
    };
}
