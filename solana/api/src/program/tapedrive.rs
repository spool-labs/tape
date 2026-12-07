use const_crypto::ed25519;
use solana_program::pubkey::Pubkey;
use tape_core::{
    spooler::GroupIndex,
    track::types::CompressedTrack,
    types::{coin::TAPE, BasisPoints, EpochNumber, StorageUnits},
};
use tape_crypto::{Address, Hash};
pub use tape_core::block::{
    DEFAULT_BLOCK_FEE, MAX_BLOCK_FEE
};

use super::token::MINT_ADDRESS;

pub const MIN_STORAGE_CAPACITY:   usize = 1 << 30; // 1GiB
pub const MIN_STORAGE_PRICE:      usize = 1;       // per GiB in TAPE per epoch

pub const DEFAULT_STORAGE_CAPACITY:    StorageUnits = StorageUnits(100 * StorageUnits::TB);
pub const DEFAULT_STORAGE_PRICE:               TAPE = TAPE(954); // ~1 TAPE / TiB-epoch
pub const DEFAULT_BURN_FEE_BPS:         BasisPoints = BasisPoints(1_000);
pub const DEFAULT_SUBSIDY_DECAY_BPS:    BasisPoints = BasisPoints(100);
pub const MAX_SUBSIDY_DECAY_BPS:        BasisPoints = BasisPoints(500);

pub const EPOCH_VALUES:           usize = 4;    // Epoch N, N+1, N+2, N+3
pub const SEAT_COUNT:             usize = 3;    // Epoch N-1, N, N+1

tape_solana::declare_id!("Bw16tK3tLoCpEHGCTmrdtgbXKiYUmDxkqi15ciwdhUGd");

pub const PROGRAM_ID: [u8; 32] =
    unsafe { *(&id() as *const Pubkey as *const [u8; 32]) };
pub const SPL_TOKEN_PROGRAM_ID: [u8; 32] =
    unsafe { *(&spl_token::ID as *const Pubkey as *const [u8; 32]) };
pub const ASSOCIATED_TOKEN_ACCOUNT_PROGRAM_ID: [u8; 32] =
    unsafe { *(&spl_associated_token_account::ID as *const Pubkey as *const [u8; 32]) };

pub const SYSTEM:               &[u8] = b"system";
pub const ARCHIVE:              &[u8] = b"archive";
pub const SUBSIDY:              &[u8] = b"subsidy";
pub const EPOCH:                &[u8] = b"epoch";
pub const GROUP:                &[u8] = b"group";
pub const NODE:                 &[u8] = b"node";
pub const BLACKLIST:            &[u8] = b"blacklist";
pub const HISTORY:              &[u8] = b"history";
pub const CASSETTE:             &[u8] = b"cassette";
pub const TRACK:                &[u8] = b"track";
pub const STAKE:                &[u8] = b"stake";
pub const STAKE_AUTHORITY:      &[u8] = b"stake_authority";
pub const PROPOSAL:             &[u8] = b"proposal";
pub const PROPOSAL_SNAPSHOT:    &[u8] = b"snapshot";
pub const PROPOSAL_ASSIGNMENT:  &[u8] = b"assignment";
pub const PROPOSAL_EVICTION:    &[u8] = b"eviction";
pub const PROPOSAL_STANDBY:     &[u8] = b"standby";
pub const PROPOSAL_INVALIDATE:  &[u8] = b"invalidate";
pub const VOTE:                 &[u8] = b"vote";
pub const FEE_VAULT:            &[u8] = b"fee_vault";
pub const SNAPSHOT_TAPE:        &[u8] = b"snapshot_tape";
pub const EVENT:                &[u8] = b"event";
pub const PERMISSION:           &[u8] = b"permission";
pub const READER:               &[u8] = b"reader";

pub const SYSTEM_ADDRESS: Address =
    Address::new(ed25519::derive_program_address(&[SYSTEM], &PROGRAM_ID).0);

pub const SYSTEM_BUMP: u8 =
    ed25519::derive_program_address(&[SYSTEM], &PROGRAM_ID).1;

pub const ARCHIVE_ADDRESS: Address =
    Address::new(ed25519::derive_program_address(&[ARCHIVE], &PROGRAM_ID).0);

pub const ARCHIVE_BUMP: u8 =
    ed25519::derive_program_address(&[ARCHIVE], &PROGRAM_ID).1;

pub const SUBSIDY_ADDRESS: Address =
    Address::new(ed25519::derive_program_address(&[SUBSIDY], &PROGRAM_ID).0);

pub const SUBSIDY_BUMP: u8 =
    ed25519::derive_program_address(&[SUBSIDY], &PROGRAM_ID).1;

pub const STAKE_AUTHORITY_ADDRESS: Address =
    Address::new(ed25519::derive_program_address(&[STAKE_AUTHORITY], &PROGRAM_ID).0);

pub const STAKE_AUTHORITY_BUMP: u8 =
    ed25519::derive_program_address(&[STAKE_AUTHORITY], &PROGRAM_ID).1;

pub const EVENT_ADDRESS: Address =
    Address::new(ed25519::derive_program_address(&[EVENT], &PROGRAM_ID).0);

pub const EVENT_BUMP: u8 =
    ed25519::derive_program_address(&[EVENT], &PROGRAM_ID).1;

pub const ARCHIVE_ATA: Address = Address::new(
    ed25519::derive_program_address(
        &[
            ARCHIVE_ADDRESS.as_bytes(),
            &SPL_TOKEN_PROGRAM_ID,
            MINT_ADDRESS.as_bytes(),
        ],
        &ASSOCIATED_TOKEN_ACCOUNT_PROGRAM_ID,
    )
    .0,
);

pub const ARCHIVE_ATA_BUMP: u8 =
    ed25519::derive_program_address(
        &[
            ARCHIVE_ADDRESS.as_bytes(),
            &SPL_TOKEN_PROGRAM_ID,
            MINT_ADDRESS.as_bytes(),
        ],
        &ASSOCIATED_TOKEN_ACCOUNT_PROGRAM_ID,
    )
    .1;

pub const SUBSIDY_ATA: Address = Address::new(
    ed25519::derive_program_address(
        &[
            SUBSIDY_ADDRESS.as_bytes(),
            &SPL_TOKEN_PROGRAM_ID,
            MINT_ADDRESS.as_bytes(),
        ],
        &ASSOCIATED_TOKEN_ACCOUNT_PROGRAM_ID,
    )
    .0,
);

pub const SUBSIDY_ATA_BUMP: u8 =
    ed25519::derive_program_address(
        &[
            SUBSIDY_ADDRESS.as_bytes(),
            &SPL_TOKEN_PROGRAM_ID,
            MINT_ADDRESS.as_bytes(),
        ],
        &ASSOCIATED_TOKEN_ACCOUNT_PROGRAM_ID,
    )
    .1;

// ====================================================================
// PDA Functions
// ====================================================================

#[cfg(debug_assertions)]
pub fn system_pda() -> (Address, u8) {
    Address::find_program_address(&[SYSTEM], id())
}

#[cfg(not(debug_assertions))]
#[inline(always)]
pub fn system_pda() -> (Address, u8) {
    (SYSTEM_ADDRESS, SYSTEM_BUMP)
}

#[inline(always)]
pub fn epoch_pda(epoch: EpochNumber) -> (Address, u8) {
    Address::find_program_address(&[EPOCH, &epoch.pack()], id())
}

#[inline(always)]
pub fn group_pda(epoch: EpochNumber, group: GroupIndex) -> (Address, u8) {
    Address::find_program_address(&[GROUP, &epoch.pack(), &group.pack()], id())
}

#[cfg(debug_assertions)]
#[inline(always)]
pub fn archive_pda() -> (Address, u8) {
    Address::find_program_address(&[ARCHIVE], id())
}

#[cfg(not(debug_assertions))]
#[inline(always)]
pub fn archive_pda() -> (Address, u8) {
    (ARCHIVE_ADDRESS, ARCHIVE_BUMP)
}

#[cfg(debug_assertions)]
#[inline(always)]
pub fn subsidy_pda() -> (Address, u8) {
    Address::find_program_address(&[SUBSIDY], id())
}

#[cfg(not(debug_assertions))]
#[inline(always)]
pub fn subsidy_pda() -> (Address, u8) {
    (SUBSIDY_ADDRESS, SUBSIDY_BUMP)
}

#[cfg(debug_assertions)]
#[inline(always)]
pub fn archive_ata() -> (Address, u8) {
    Address::find_program_address(
        &[
            ARCHIVE_ADDRESS.as_ref(),
            spl_token::ID.as_ref(),
            MINT_ADDRESS.as_ref(),
        ],
        spl_associated_token_account::ID,
    )
}

#[cfg(not(debug_assertions))]
#[inline(always)]
pub fn archive_ata() -> (Address, u8) {
    (ARCHIVE_ATA, ARCHIVE_ATA_BUMP)
}

#[cfg(debug_assertions)]
#[inline(always)]
pub fn subsidy_ata() -> (Address, u8) {
    Address::find_program_address(
        &[
            SUBSIDY_ADDRESS.as_ref(),
            spl_token::ID.as_ref(),
            MINT_ADDRESS.as_ref(),
        ],
        spl_associated_token_account::ID,
    )
}

#[cfg(not(debug_assertions))]
#[inline(always)]
pub fn subsidy_ata() -> (Address, u8) {
    (SUBSIDY_ATA, SUBSIDY_ATA_BUMP)
}

#[inline(always)]
pub fn node_pda(authority: Address) -> (Address, u8) {
    Address::find_program_address(&[NODE, authority.as_ref()], id())
}

#[inline(always)]
pub fn stake_pda(authority: Address) -> (Address, u8) {
    Address::find_program_address(&[STAKE, authority.as_ref()], id())
}

#[cfg(debug_assertions)]
#[inline(always)]
pub fn stake_authority_pda() -> (Address, u8) {
    Address::find_program_address(&[STAKE_AUTHORITY], id())
}

#[cfg(not(debug_assertions))]
#[inline(always)]
pub fn stake_authority_pda() -> (Address, u8) {
    (STAKE_AUTHORITY_ADDRESS, STAKE_AUTHORITY_BUMP)
}

#[inline(always)]
pub fn history_pda(node: Address) -> (Address, u8) {
    Address::find_program_address(&[HISTORY, node.as_ref()], id())
}

#[inline(always)]
pub fn tape_pda(authority: Address) -> (Address, u8) {
    Address::find_program_address(&[CASSETTE, authority.as_ref()], id())
}

#[inline(always)]
pub fn track_pda(track: &CompressedTrack) -> (Address, u8) {
    Address::find_program_address(
        &[
            TRACK,
            track.content_address().as_ref(),
            &track.track_number.pack(),
        ],
        id(),
    )
}

pub trait TrackAddress {
    fn address(&self) -> Address;
}

impl TrackAddress for CompressedTrack {
    #[inline(always)]
    fn address(&self) -> Address {
        track_pda(self).0
    }
}

#[inline(always)]
pub fn blacklist_pda(node: Address) -> (Address, u8) {
    Address::find_program_address(&[BLACKLIST, node.as_ref()], id())
}

#[inline(always)]
pub fn snapshot_tape_pda(epoch: EpochNumber) -> (Address, u8) {
    Address::find_program_address(&[SNAPSHOT_TAPE, &epoch.pack()], id())
}

#[cfg(debug_assertions)]
#[inline(always)]
pub fn event_pda() -> (Address, u8) {
    Address::find_program_address(&[EVENT], id())
}

#[cfg(not(debug_assertions))]
#[inline(always)]
pub fn event_pda() -> (Address, u8) {
    (EVENT_ADDRESS, EVENT_BUMP)
}

#[inline(always)]
pub fn snapshot_proposal_pda(voting: EpochNumber, target: EpochNumber, hash: Hash) -> (Address, u8) {
    Address::find_program_address(&[PROPOSAL, PROPOSAL_SNAPSHOT, &voting.pack(), &target.pack(), hash.as_ref()], id())
}

#[inline(always)]
pub fn assignment_proposal_pda(voting: EpochNumber, target: EpochNumber, hash: Hash) -> (Address, u8) {
    Address::find_program_address(&[PROPOSAL, PROPOSAL_ASSIGNMENT, &voting.pack(), &target.pack(), hash.as_ref()], id())
}

#[inline(always)]
pub fn eviction_proposal_pda(voting: EpochNumber, target: EpochNumber, node: Address) -> (Address, u8) {
    Address::find_program_address(&[PROPOSAL, PROPOSAL_EVICTION, &voting.pack(), &target.pack(), node.as_ref()], id())
}

#[inline(always)]
pub fn standby_proposal_pda(voting: EpochNumber, target: EpochNumber, hash: Hash) -> (Address, u8) {
    Address::find_program_address(&[PROPOSAL, PROPOSAL_STANDBY, &voting.pack(), &target.pack(), hash.as_ref()], id())
}

#[inline(always)]
pub fn invalidation_proposal_pda(voting: EpochNumber, hash: Hash) -> (Address, u8) {
    Address::find_program_address(&[PROPOSAL, PROPOSAL_INVALIDATE, &voting.pack(), hash.as_ref()], id())
}

#[inline(always)]
pub fn vote_pda(proposal: Address, group: GroupIndex) -> (Address, u8) {
    Address::find_program_address(&[VOTE, proposal.as_ref(), &group.pack()], id())
}

#[inline(always)]
pub fn fee_vault_pda(vault_index: u8) -> (Address, u8) {
    Address::find_program_address(&[FEE_VAULT, &[vault_index]], id())
}

#[inline(always)]
pub fn permission_pda(tape: Address, reader: Address, key_hash: Hash) -> (Address, u8) {
    Address::find_program_address(
        &[PERMISSION, tape.as_ref(), reader.as_ref(), key_hash.as_ref()],
        id(),
    )
}

#[inline(always)]
pub fn reader_pda(reader: Address) -> (Address, u8) {
    Address::find_program_address(&[READER, reader.as_ref()], id())
}

#[cfg(test)]
mod tests {
    use solana_program::pubkey::Pubkey;
    use tape_core::spooler::VirtualGroup;
    use tape_core::types::{TapeNumber, TrackNumber};

    use super::*;

    #[test]
    fn test_pda_against_consts() {
        // These tests, as nonsensical as they seem, are to ensure that the PDAs generated by the
        // consts match the ones generated by the official functions. The consts are generated by
        // external deps, so if we straight up use the consts, we are trusting that the external
        // deps are working as expected, which is not a good idea. Always be testing.

        let (pda, bump) = system_pda();
        assert_eq!(pda, SYSTEM_ADDRESS);
        assert_eq!(bump, SYSTEM_BUMP);

        let (pda, bump) = archive_pda();
        assert_eq!(pda, ARCHIVE_ADDRESS);
        assert_eq!(bump, ARCHIVE_BUMP);

        let (pda, bump) = archive_ata();
        assert_eq!(pda, ARCHIVE_ATA);
        assert_eq!(bump, ARCHIVE_ATA_BUMP);

        let (pda, bump) = stake_authority_pda();
        assert_eq!(pda, STAKE_AUTHORITY_ADDRESS);
        assert_eq!(bump, STAKE_AUTHORITY_BUMP);

        let (pda, bump) = event_pda();
        assert_eq!(pda, EVENT_ADDRESS);
        assert_eq!(bump, EVENT_BUMP);
    }

    #[test]
    fn epoch_scoped_pdas_distinct() {
        let epoch = EpochNumber(42);
        let group = GroupIndex(7);

        let (epoch_pda_addr, _) = epoch_pda(epoch);
        let (group_addr, _) = group_pda(epoch, group);
        let (snapshot_tape, _) = snapshot_tape_pda(epoch);

        assert_ne!(epoch_pda_addr, group_addr);
        assert_ne!(snapshot_tape, epoch_pda_addr);

        // Different epochs produce distinct addresses.
        let other = EpochNumber(43);
        let (epoch_pda_other, _) = epoch_pda(other);
        let (group_other, _) = group_pda(other, group);
        assert_ne!(epoch_pda_addr, epoch_pda_other);
        assert_ne!(group_addr, group_other);

        // Different groups within the same epoch are distinct.
        let (group_neighbor, _) = group_pda(epoch, GroupIndex(8));
        assert_ne!(group_addr, group_neighbor);

        // PDAs are reproducible.
        let (epoch_recomputed, epoch_bump) =
            Pubkey::find_program_address(&[EPOCH, &epoch.pack()], &id());
        let (epoch_check, expected_bump) = epoch_pda(epoch);
        assert_eq!(epoch_check, Address::from(epoch_recomputed));
        assert_eq!(expected_bump, epoch_bump);
    }

    fn track() -> CompressedTrack {
        CompressedTrack {
            tape: Address::new([1u8; 32]),
            tape_number: TapeNumber(6),
            track_number: TrackNumber(3),
            size: StorageUnits(1024),
            group: VirtualGroup(4),
            key_hash: Hash([2u8; 32]),
            value_hash: Hash([5u8; 32]),
            key_kind: 1,
            value_kind: 1,
            state: 0,
            flags: 0,
            reserved: [0; 4],
        }
    }

    #[test]
    fn track_pda_ignores_state_and_group() {
        let track = track();

        let certified = CompressedTrack { state: 1, ..track };
        let moved = CompressedTrack { group: VirtualGroup(9), ..track };

        assert_eq!(track_pda(&track), track_pda(&certified));
        assert_eq!(track_pda(&track), track_pda(&moved));
        assert_eq!(track.address(), track_pda(&track).0);
    }

    // the same content written twice gives two tracks with two addresses
    #[test]
    fn track_pda_one_per_track() {
        let track = track();
        let rewritten = CompressedTrack { track_number: TrackNumber(4), ..track };

        assert_eq!(track.content_address(), rewritten.content_address());
        assert_ne!(track.address(), rewritten.address());
    }

    #[test]
    fn track_pda_covers_fixed_fields() {
        let track = track();

        let changed = [
            CompressedTrack { tape: Address::new([7u8; 32]), ..track },
            CompressedTrack { tape_number: TapeNumber(7), ..track },
            CompressedTrack { track_number: TrackNumber(4), ..track },
            CompressedTrack { key_hash: Hash([7u8; 32]), ..track },
            CompressedTrack { key_kind: 2, ..track },
            CompressedTrack { value_kind: 0, ..track },
            CompressedTrack { flags: 1, ..track },
            CompressedTrack { size: StorageUnits(1025), ..track },
            CompressedTrack { value_hash: Hash([7u8; 32]), ..track },
        ];

        for other in changed {
            assert_ne!(track.address(), other.address());
        }
    }

    #[test]
    fn permission_pda_distinct_per_seed() {
        let tape = Address::new([1u8; 32]);
        let reader = Address::new([2u8; 32]);
        let key_hash = Hash([3u8; 32]);

        let (pda, bump) = permission_pda(tape, reader, key_hash);
        let (recomputed, recomputed_bump) = Pubkey::find_program_address(
            &[PERMISSION, tape.as_ref(), reader.as_ref(), key_hash.as_ref()],
            &id(),
        );
        assert_eq!(pda, Address::from(recomputed));
        assert_eq!(bump, recomputed_bump);

        assert_ne!(pda, permission_pda(Address::new([9u8; 32]), reader, key_hash).0);
        assert_ne!(pda, permission_pda(tape, Address::new([9u8; 32]), key_hash).0);
        assert_ne!(pda, permission_pda(tape, reader, Hash([9u8; 32])).0);
    }

    #[test]
    fn reader_pda_distinct_per_reader() {
        let reader = Address::new([2u8; 32]);
        let (pda, bump) = reader_pda(reader);
        let (recomputed, recomputed_bump) =
            Pubkey::find_program_address(&[READER, reader.as_ref()], &id());
        assert_eq!(pda, Address::from(recomputed));
        assert_eq!(bump, recomputed_bump);

        assert_ne!(pda, reader_pda(Address::new([9u8; 32])).0);
    }
}
