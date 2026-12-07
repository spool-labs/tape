/// Hard runtime ceiling on compute units for a single transaction.
pub const MAX_COMPUTE_UNIT_LIMIT: u32 = 1_400_000;

/// Per-instruction budget for a send that sets no limit of its own. A v1
/// transaction with no limit in its config gets zero compute units.
pub const DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT: u32 = 200_000;

/// Hard runtime ceiling on the account data a single transaction can load. A
/// v1 transaction with no limit in its config can load nothing.
pub const MAX_LOADED_ACCOUNTS_DATA_SIZE: u32 = 64 * 1024 * 1024;

/// Headroom added on top of a simulation-measured compute unit consumption
/// before resending, as a percentage of the measured value.
pub const MEASURED_CU_HEADROOM_PERCENT: u64 = 25;

// The program's `tests/limits.rs` measures the worst case of every instruction
// that works on seats. Their budgets leave room above it for the cost its
// bounds leave out: 1,500 CU for each missed bump when the program derives an
// address. Each event an instruction emits is one call to the program itself,
// about 2,800 CU, and the measured figures include it.

// On-chain votes, block proposals/fee claims, and node setting updates.
pub const PROPOSE_BLOCK_CU:        u32 =  50_000;
pub const CLAIM_BLOCK_FEES_CU:     u32 =  50_000;
pub const FINALIZE_SNAPSHOT_CU:    u32 = 100_000;
pub const VOTE_SNAPSHOT_CU:        u32 = 100_000;
pub const VOTE_ASSIGNMENT_CU:      u32 = 100_000;
pub const VOTE_EVICTION_CU:        u32 = 100_000;
pub const VOTE_STANDBY_CU:         u32 = 100_000;
pub const PROPOSE_INVALIDATION_CU: u32 =  50_000;
pub const VOTE_INVALIDATION_CU:    u32 = 100_000;
pub const SET_VOTE_AUTHORITY_CU:   u32 =  15_000;
pub const SET_BLOCK_SIZE_CU:       u32 =  15_000;
pub const SET_UPLOAD_WINDOW_CU:    u32 =  15_000;
pub const SET_BLOCK_FEE_CU:        u32 =  15_000;

// CPI-bearing: AdvanceEpoch moves the subsidy release through SPL Token, and
// FinalizeGroup creates the Group account. ~23k and ~30k CU measured.
pub const ADVANCE_EPOCH_CU:    u32    = 100_000;
pub const FINALIZE_GROUP_CU:   u32    = 100_000;

// CPI-bearing: stake / unstake call into the staking program and SPL Token.
pub const STAKE_WITH_POOL_CU:  u32    = 150_000;
pub const UNSTAKE_FROM_POOL_CU: u32   = 150_000;

// Mid-weight on-chain logic (merkle proofs, multi-account writes).
pub const TRACK_WRITE_CU:         u32 = 100_000;
pub const COMMIT_EPOCH_CU:        u32 =  50_000;
pub const ADVANCE_POOL_CU:        u32 =  50_000;
pub const SETTLE_SPOOL_CU:        u32 =  50_000;
pub const SYNC_SPOOL_CU:          u32 =  30_000;
pub const JOIN_COMMITTEE_CU:      u32 =  50_000;
pub const CREATE_EPOCH_CU:        u32 =  50_000;

// Proposing allocates a Proposal account for every live group: ~15k CU measured
// for an assignment proposal and ~13k for a standby proposal.
pub const PROPOSE_SNAPSHOT_CU:    u32 = 100_000;
pub const PROPOSE_ASSIGNMENT_CU:  u32 = 100_000;
pub const PROPOSE_EVICTION_CU:    u32 = 100_000;
pub const PROPOSE_STANDBY_CU:     u32 = 100_000;
pub const RESIZE_ARCHIVE_CU:      u32 =  30_000;

// Lightweight: small mutations + scheduled-state writes.
pub const REQUEST_STAKE_UNLOCK_CU: u32 = 25_000;
pub const CLAIM_COMMISSION_CU:     u32 = 15_000;
pub const SET_COMMISSION_RATE_CU:  u32 = 10_000;
pub const CREATE_PERMISSION_CU:    u32 = 50_000;
pub const CLOSE_PERMISSION_CU:     u32 = 25_000;
pub const ROTATE_TAPE_KEY_CU:      u32 = 20_000;
pub const REGISTER_READER_CU:      u32 = 50_000;
pub const CLOSE_READER_CU:         u32 = 25_000;
