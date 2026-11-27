//! Enum types for tape-store

use serde::{Deserialize, Serialize};
use wincode_derive::{SchemaRead, SchemaWrite};

use tape_core::types::{EpochNumber, SlotNumber};
use tape_crypto::address::Address;

use super::values::CountedTrack;

/// System-owned object categories.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, SchemaRead, SchemaWrite)]
pub enum SystemObjectKind {
    Snapshot { epoch: EpochNumber },
    History,
    Blacklist,
}

/// Information about a tracked object
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, SchemaRead, SchemaWrite)]
pub enum ObjectInfo {
    /// Object has been blacklisted
    Blacklisted,

    /// Track invalidated on chain in `epoch`. The assignment round of that
    /// epoch still counts a track registered and certified before it, and
    /// `counted` keeps what the round counts it by until the epoch is over.
    Invalid {
        epoch: EpochNumber,
        slot: SlotNumber,
        counted: Option<CountedTrack>,
    },

    /// Object is valid
    Valid {
        track_address: Address,
        registered_epoch: EpochNumber,
        certified_epoch: Option<EpochNumber>,
        slot: SlotNumber,
    },

    /// System/protocol track. These are live protocol metadata and are not
    /// counted as user objects for assignment sizing.
    System {
        kind: SystemObjectKind,
        track_address: Address,
        registered_epoch: EpochNumber,
        certified_epoch: Option<EpochNumber>,
        slot: SlotNumber,
    },

    /// Track deleted on chain in `deleted_epoch`. The assignment round of that
    /// epoch still counts it, so its record stays until the epoch is over.
    Deleted {
        kind: Option<SystemObjectKind>,
        track_address: Address,
        registered_epoch: EpochNumber,
        certified_epoch: EpochNumber,
        deleted_epoch: EpochNumber,
    },
}

/// The set of buckets a credential is permitted to write to.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, SchemaRead, SchemaWrite, Serialize)]
pub enum CredentialScope {
    /// Any bucket whose on-chain authority is this credential's principal
    AnyOwned,
    /// An explicit allow-list of bucket tape addresses
    Buckets(Vec<Address>),
}

/// Lifecycle status of a credential. Revocation is a durable flip to `Revoked`,
/// effective immediately and fail-closed (a revoked credential never authorizes).
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, SchemaRead, SchemaWrite, Serialize)]
pub enum CredentialStatus {
    /// The credential may authorize writes (subject to its other constraints)
    Active,
    /// The credential is permanently disabled
    Revoked,
}

/// The kind of write operation an audit decision concerns.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, SchemaRead, SchemaWrite, Serialize)]
pub enum AuditOp {
    /// `PutObject`
    Put,
    /// `DeleteObject`
    Delete,
    /// `CreateMultipartUpload`
    CreateMultipart,
    /// `UploadPart`
    UploadPart,
    /// `CompleteMultipartUpload`
    CompleteMultipart,
    /// `AbortMultipartUpload`
    Abort,
    /// An admin control-plane mutation.
    Admin,
}

/// The effect a policy rule asserts when it matches a write request.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, SchemaRead, SchemaWrite, Serialize)]
pub enum PolicyEffect {
    /// The matched request is permitted (unless another matching rule denies it)
    Allow,
    /// The matched request is rejected; the rule's reason is logged
    Deny,
}

/// The action a policy rule matches.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, SchemaRead, SchemaWrite, Serialize)]
pub enum PolicyAction {
    /// Matches any write action
    Any,
    /// Matches `PutObject`
    Put,
    /// Matches `DeleteObject`
    Delete,
    /// Matches the multipart-upload lifecycle (create / upload-part / complete)
    Multipart,
    /// Matches reading a private object
    Read,
}

/// The outcome an audit entry records for a write-authorization decision
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, SchemaRead, SchemaWrite, Serialize)]
pub enum AuditDecision {
    /// The write was admitted
    Allow,
    /// The write was rejected (the `reason` field carries the cause)
    Deny,
}

impl ObjectInfo {
    pub fn is_certified(&self) -> bool {
        matches!(
            self,
            ObjectInfo::Valid {
                certified_epoch: Some(_),
                ..
            } | ObjectInfo::System {
                    kind: SystemObjectKind::Snapshot { .. },
                    ..
                }
                | ObjectInfo::System {
                    certified_epoch: Some(_),
                    ..
                }
        )
    }

    pub fn is_live(&self) -> bool {
        matches!(
            self,
            ObjectInfo::Valid { .. } | ObjectInfo::System { .. }
        )
    }

    /// The last epoch whose assignment round counts a track that is no
    /// longer live: the one it was deleted or invalidated in
    ///
    /// Until that epoch is over the track keeps its row, its data and its
    /// slices. A live track has none, and neither has a track no round counted.
    pub fn counted_through(&self) -> Option<EpochNumber> {
        match self {
            ObjectInfo::Deleted {
                kind: None,
                deleted_epoch,
                ..
            } => Some(*deleted_epoch),
            ObjectInfo::Invalid {
                epoch,
                counted: Some(_),
                ..
            } => Some(*epoch),
            ObjectInfo::Deleted { kind: Some(_), .. }
            | ObjectInfo::Invalid { counted: None, .. }
            | ObjectInfo::Valid { .. }
            | ObjectInfo::System { .. }
            | ObjectInfo::Blacklisted => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use tape_crypto::address::Address;

    use super::*;

    #[test]
    fn object_info_roundtrip() {
        use tape_core::types::SlotNumber;

        let infos = vec![
            ObjectInfo::Blacklisted,
            ObjectInfo::Invalid {
                epoch: EpochNumber(10),
                slot: SlotNumber(100),
                counted: None,
            },
            ObjectInfo::Invalid {
                epoch: EpochNumber(10),
                slot: SlotNumber(100),
                counted: Some(CountedTrack {
                    track_address: Address::new([6u8; 32]),
                    registered_epoch: EpochNumber(5),
                    certified_epoch: EpochNumber(6),
                }),
            },
            ObjectInfo::Valid {
                track_address: Address::new([1u8; 32]),
                registered_epoch: EpochNumber(5),
                certified_epoch: Some(EpochNumber(6)),
                slot: SlotNumber(50),
            },
            ObjectInfo::Valid {
                track_address: Address::new([2u8; 32]),
                registered_epoch: EpochNumber(7),
                certified_epoch: None,
                slot: SlotNumber(70),
            },
            ObjectInfo::System {
                kind: SystemObjectKind::Snapshot {
                    epoch: EpochNumber(8),
                },
                track_address: Address::new([3u8; 32]),
                registered_epoch: EpochNumber(8),
                certified_epoch: None,
                slot: SlotNumber(80),
            },
            ObjectInfo::System {
                kind: SystemObjectKind::History,
                track_address: Address::new([4u8; 32]),
                registered_epoch: EpochNumber(8),
                certified_epoch: Some(EpochNumber(8)),
                slot: SlotNumber(80),
            },
            ObjectInfo::Deleted {
                kind: None,
                track_address: Address::new([5u8; 32]),
                registered_epoch: EpochNumber(5),
                certified_epoch: EpochNumber(6),
                deleted_epoch: EpochNumber(9),
            },
            ObjectInfo::Deleted {
                kind: Some(SystemObjectKind::Blacklist),
                track_address: Address::new([6u8; 32]),
                registered_epoch: EpochNumber(5),
                certified_epoch: EpochNumber(5),
                deleted_epoch: EpochNumber(9),
            },
        ];

        for info in infos {
            let bytes = wincode::serialize(&info).unwrap();
            let decoded: ObjectInfo = wincode::deserialize(&bytes).unwrap();
            assert_eq!(info, decoded);
        }
    }

    // a deleted track gets no repair and is served no more
    #[test]
    fn deleted_is_gone() {
        let info = ObjectInfo::Deleted {
            kind: None,
            track_address: Address::new([1u8; 32]),
            registered_epoch: EpochNumber(5),
            certified_epoch: EpochNumber(6),
            deleted_epoch: EpochNumber(9),
        };

        assert!(!info.is_certified());
        assert!(!info.is_live());
    }

    // a track a round still counts is kept through the epoch it was deleted or invalidated in
    #[test]
    fn counted_through() {
        let counted = CountedTrack {
            track_address: Address::new([1u8; 32]),
            registered_epoch: EpochNumber(5),
            certified_epoch: EpochNumber(6),
        };
        let deleted = ObjectInfo::Deleted {
            kind: None,
            track_address: Address::new([1u8; 32]),
            registered_epoch: EpochNumber(5),
            certified_epoch: EpochNumber(6),
            deleted_epoch: EpochNumber(9),
        };
        let invalid = |counted| ObjectInfo::Invalid { epoch: EpochNumber(9), slot: SlotNumber(90), counted };
        let valid = ObjectInfo::Valid {
            track_address: Address::new([1u8; 32]),
            registered_epoch: EpochNumber(5),
            certified_epoch: Some(EpochNumber(6)),
            slot: SlotNumber(50),
        };

        assert_eq!(deleted.counted_through(), Some(EpochNumber(9)));
        assert_eq!(invalid(Some(counted)).counted_through(), Some(EpochNumber(9)));
        assert_eq!(invalid(None).counted_through(), None);
        assert_eq!(valid.counted_through(), None);
    }

    // credential scope round-trips through serialization
    #[test]
    fn scope() {
        let scopes = vec![
            CredentialScope::AnyOwned,
            CredentialScope::Buckets(vec![]),
            CredentialScope::Buckets(vec![Address::new([1u8; 32]), Address::new([2u8; 32])]),
        ];
        for scope in scopes {
            let bytes = wincode::serialize(&scope).expect("serialize");
            let decoded: CredentialScope = wincode::deserialize(&bytes).expect("deserialize");
            assert_eq!(scope, decoded);
        }
    }

    // status, audit, and policy enums round-trip
    #[test]
    fn enum_roundtrip() {
        for status in [CredentialStatus::Active, CredentialStatus::Revoked] {
            let bytes = wincode::serialize(&status).expect("serialize");
            assert_eq!(
                wincode::deserialize::<CredentialStatus>(&bytes).expect("deserialize"),
                status
            );
        }
        for op in [
            AuditOp::Put,
            AuditOp::Delete,
            AuditOp::CreateMultipart,
            AuditOp::UploadPart,
            AuditOp::CompleteMultipart,
            AuditOp::Abort,
            AuditOp::Admin,
        ] {
            let bytes = wincode::serialize(&op).expect("serialize");
            assert_eq!(wincode::deserialize::<AuditOp>(&bytes).expect("deserialize"), op);
        }
        for decision in [AuditDecision::Allow, AuditDecision::Deny] {
            let bytes = wincode::serialize(&decision).expect("serialize");
            assert_eq!(
                wincode::deserialize::<AuditDecision>(&bytes).expect("deserialize"),
                decision
            );
        }
        for effect in [PolicyEffect::Allow, PolicyEffect::Deny] {
            let bytes = wincode::serialize(&effect).expect("serialize");
            assert_eq!(
                wincode::deserialize::<PolicyEffect>(&bytes).expect("deserialize"),
                effect
            );
        }
        for action in [
            PolicyAction::Any,
            PolicyAction::Put,
            PolicyAction::Delete,
            PolicyAction::Multipart,
        ] {
            let bytes = wincode::serialize(&action).expect("serialize");
            assert_eq!(
                wincode::deserialize::<PolicyAction>(&bytes).expect("deserialize"),
                action
            );
        }
    }
}
