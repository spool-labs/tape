use tape_solana::{Error, IntoPrimitive, TryFromPrimitive};

/// Tapedrive program errors (range: 0x10-0x7F).
///
/// Used both on-chain (in the program) and off-chain (in clients).
#[repr(u32)]
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq, IntoPrimitive, TryFromPrimitive)]
pub enum TapeError {
    // General
    #[error("unexpected state")]
    UnexpectedState = 0x10,

    // Crypto
    #[error("bad signature")]
    BadSignature = 0x12,
    #[error("invalid reader key")]
    InvalidReader = 0x13,

    // Archive
    #[error("no capacity")]
    NoCapacity = 0x20,
    #[error("no space")]
    NoSpace = 0x21,
    #[error("tape expired")]
    TapeExpired = 0x22,
    #[error("tape not expired")]
    TapeNotExpired = 0x23,
    #[error("not empty")]
    NotEmpty = 0x24,
    #[error("epoch inside a schedule row")]
    MidRow = 0x25,
    #[error("tape immutable")]
    TapeImmutable = 0x26,
    #[error("encryption index overflow")]
    EncryptionIndexOverflow = 0x27,

    // Epoch
    #[error("bad epoch state")]
    BadEpochState = 0x30,
    #[error("too soon")]
    TooSoon = 0x31,
    #[error("bad schedule")]
    BadSchedule = 0x32,
    #[error("bad epoch id")]
    BadEpochId = 0x33,
    #[error("epoch changed")]
    EpochChanged = 0x34,
    #[error("too late")]
    TooLate = 0x35,
    // Committee
    #[error("no quorum")]
    NoQuorum = 0x40,
    #[error("no signers")]
    NoSigners = 0x41,
    #[error("bad member")]
    BadMember = 0x42,
    #[error("not in committee")]
    NotInCommittee = 0x43,
    #[error("bad spool hash")]
    BadSpoolHash = 0x44,
    #[error("insufficient committee")]
    InsufficientCommittee = 0x45,
    #[error("committee full")]
    CommitteeFull = 0x46,
    #[error("no seat")]
    NoSeat = 0x47,
    #[error("bad settings")]
    BadSettings = 0x48,
    #[error("bad vote hash")]
    BadVoteHash = 0x49,

    // Node
    #[error("node stale")]
    NodeStale = 0x50,
    #[error("already synced")]
    AlreadySynced = 0x51,
    #[error("already advanced")]
    AlreadyAdvanced = 0x52,
    #[error("node suspended")]
    NodeSuspended = 0x53,
    #[error("rewards overflow")]
    RewardsOverflow = 0x54,
    #[error("no commission")]
    NoCommission = 0x55,
    #[error("assignment incomplete")]
    AssignmentIncomplete = 0x56,
    #[error("not a storage node")]
    NotStorageNode = 0x57,
    #[error("already joined")]
    AlreadyJoined = 0x58,

    // Staking
    #[error("staking failed")]
    StakingFailed = 0x60,
    #[error("bad stake state")]
    BadStakeState = 0x61,
    #[error("not staked")]
    NotStaked = 0x62,
    #[error("epoch mismatch")]
    EpochMismatch = 0x63,
    #[error("rate missing")]
    RateMissing = 0x64,
    #[error("epoch not reached")]
    EpochNotReached = 0x65,
    #[error("zero shares")]
    ZeroShares = 0x66,
    #[error("pool accounting failed")]
    PoolAccountingFailed = 0x67,

    // Commitment
    #[error("bad proof")]
    BadProof = 0x70,
    #[error("invalid commitment")]
    InvalidCommitment = 0x72,
    #[error("already invalidated")]
    AlreadyInvalidated = 0x73,
    #[error("already certified")]
    AlreadyCertified = 0x74,
    #[error("already signed")]
    AlreadySigned = 0x75,
    #[error("track immutable")]
    TrackImmutable = 0x76,

    // Block & Fees
    #[error("already claimed")]
    AlreadyClaimed = 0x77,
    #[error("insufficient vault funds")]
    InsufficientVaultFunds = 0x79,
    #[error("duplicate vault")]
    DuplicateVault = 0x7A,
}

impl From<TapeError> for solana_program::program_error::ProgramError {
    fn from(e: TapeError) -> Self {
        solana_program::program_error::ProgramError::Custom(e as u32)
    }
}

// Client-only code (not compiled for BPF)
#[cfg(not(target_os = "solana"))]
impl TapeError {
    /// Decode from a raw error code
    pub fn from_code(code: u32) -> Option<Self> {
        Self::try_from(code).ok()
    }

    /// Parse from error string like "Custom(0x30)"
    pub fn from_error_string(s: &str) -> Option<Self> {
        let code = parse_error_code(s)?;
        Self::from_code(code)
    }

    /// Errors that indicate the operation already completed
    pub fn is_already_done(&self) -> bool {
        matches!(
            self,
            Self::BadEpochState
                | Self::AlreadyAdvanced
                | Self::AlreadySynced
                | Self::AlreadyJoined
                | Self::AlreadyInvalidated
                | Self::AlreadyCertified
                | Self::AlreadyClaimed
                | Self::UnexpectedState
        )
    }

    /// Errors that indicate retry later
    pub fn is_retriable(&self) -> bool {
        matches!(
            self,
            Self::TooSoon
                | Self::InsufficientCommittee
                | Self::AssignmentIncomplete
        )
    }

    /// Action required before retrying
    pub fn required_action(&self) -> Option<RequiredAction> {
        match self {
            Self::NodeStale => Some(RequiredAction::AdvancePool),
            _ => None,
        }
    }

    /// User-friendly message for CLI/UI
    pub fn user_message(&self) -> &'static str {
        match self {
            Self::UnexpectedState => "The account is in an unexpected state",
            Self::BadSignature => "Invalid signature",
            Self::InvalidReader => "Invalid reader encryption key",
            Self::NoCapacity => "No storage capacity available",
            Self::NoSpace => "Insufficient space on tape",
            Self::TapeExpired => "Tape has expired",
            Self::TapeNotExpired => "Tape has not expired yet",
            Self::NotEmpty => "Tape is not empty",
            Self::MidRow => "Epoch falls inside a schedule row",
            Self::TapeImmutable => "Tape is immutable and can't be rewound, or closed before it expires",
            Self::EncryptionIndexOverflow => "Tape encryption index reached its maximum",
            Self::BadEpochState => "Epoch is not in the expected phase",
            Self::TooSoon => "Please wait - epoch duration has not elapsed",
            Self::BadSchedule => "Invalid schedule",
            Self::BadEpochId => "Invalid epoch ID",
            Self::EpochChanged => "Epoch advanced during operation",
            Self::TooLate => "Close-out grace window has elapsed",
            Self::NoQuorum => "Quorum not reached",
            Self::NoSigners => "No signers provided",
            Self::BadMember => "Invalid committee member",
            Self::NotInCommittee => "Node is not in the committee",
            Self::BadSpoolHash => "Spool hash mismatch",
            Self::InsufficientCommittee => "Not enough committee members",
            Self::CommitteeFull => "Committee already holds as many nodes as its size allows",
            Self::NoSeat => "Node has not joined the target epoch",
            Self::BadSettings => "Settings result is outside the allowed bounds",
            Self::BadVoteHash => "Assignment root and settings do not hash to the vote hash",
            Self::NodeStale => "Node is behind - run advance-pool first",
            Self::NodeSuspended => "Node is suspended from the committee for this epoch",
            Self::AlreadySynced => "Node has already synced",
            Self::AssignmentIncomplete => "Next epoch assignment is incomplete",
            Self::NotStorageNode => "Only a storage node can join the committee",
            Self::AlreadyJoined => "Node has already joined the next epoch",
            Self::AlreadyAdvanced => "Already advanced",
            Self::RewardsOverflow => "Rewards calculation overflow",
            Self::NoCommission => "No commission to claim",
            Self::StakingFailed => "Staking operation failed",
            Self::BadStakeState => "Invalid stake state",
            Self::NotStaked => "Not staked",
            Self::EpochMismatch => "Epoch mismatch",
            Self::RateMissing => "Rate not found",
            Self::EpochNotReached => "Target epoch not reached",
            Self::ZeroShares => "Cannot operate on zero shares",
            Self::PoolAccountingFailed => "Pool accounting failed during advance",
            Self::BadProof => "Invalid proof",
            Self::InvalidCommitment => "Leaf hashes do not match commitment root",
            Self::AlreadyInvalidated => "Track already invalidated",
            Self::AlreadyCertified => "Track already certified",
            Self::AlreadySigned => "Snapshot group has already signed",
            Self::TrackImmutable => "Track is immutable and can't be deleted",
            Self::AlreadyClaimed => "Block fees for this epoch were already claimed",
            Self::InsufficientVaultFunds => "Fee vaults lack enough SOL to cover payout",
            Self::DuplicateVault => "Duplicate fee vault passed to claim instruction",
        }
    }
}

#[cfg(not(target_os = "solana"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequiredAction {
    AdvancePool,
}

#[cfg(not(target_os = "solana"))]
pub fn parse_error_code(s: &str) -> Option<u32> {
    // Try hex format: "0x30" or "Custom(0x30)"
    if let Some(start) = s.find("0x") {
        let hex: String = s[start + 2..]
            .chars()
            .take_while(|c| c.is_ascii_hexdigit())
            .collect();
        if !hex.is_empty() {
            return u32::from_str_radix(&hex, 16).ok();
        }
    }
    // Try decimal format: "Custom(48)"
    if let Some(start) = s.find("Custom(") {
        let num: String = s[start + 7..]
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect();
        if !num.is_empty() {
            return num.parse().ok();
        }
    }
    None
}
