use tape_solana::*;
use tape_core::types::TapeNumber;
use tape_crypto::address::Address;
use tape_crypto::hash::Hash;

use super::AccountType;

/// On-chain access grant binding one reader to one file or folder scope on a tape.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct Share {
    /// Tape account address this grant applies to.
    pub tape: Address,

    /// Tape's monotonic `Tape.id` at creation time.
    pub tape_number: TapeNumber,

    /// Tape's `Tape.rewind_count` at creation time.
    pub tape_rewind_count: u64,

    /// Reader identity.
    pub reader: Address,

    /// Hash of the shared scope.
    pub key_hash: Hash,

    /// Operator who created this grant.
    pub signer: Address,

    /// Account that paid rent for this PDA and receives the refund on close.
    pub rent_payer: Address,

    /// Unix timestamp after which this grant is expired.
    pub expiry: i64,
}

impl Share {
    /// Whether this grant is still active for the given tape state and unix timestamp.
    #[inline(always)]
    pub fn is_active(&self, tape_number: TapeNumber, tape_rewind_count: u64, now: i64) -> bool {
        self.tape_number == tape_number
            && self.tape_rewind_count == tape_rewind_count
            && now < self.expiry
    }
}

tape_solana::state!(AccountType, Share);

#[cfg(test)]
mod tests {
    use core::mem::size_of;
    use super::*;

    #[test]
    fn share_layout_and_discriminator() {
        assert_eq!(AccountType::Share as u8, 11);
        assert_eq!(size_of::<Share>(), 184);

        let share = Share {
            tape: Address::new([1u8; 32]),
            tape_number: TapeNumber(42),
            tape_rewind_count: 3,
            reader: Address::new([2u8; 32]),
            key_hash: Hash([3u8; 32]),
            signer: Address::new([4u8; 32]),
            rent_payer: Address::new([5u8; 32]),
            expiry: 1_900_000_000,
        };

        let packed = share.pack();
        assert_eq!(packed.len(), 192);
        assert_eq!(packed[0], AccountType::Share as u8);

        let unpacked = Share::unpack_with_discriminator(&packed).expect("unpack");
        assert_eq!(*unpacked, share);
    }

    #[test]
    fn share_is_active_checks() {
        let share = Share {
            tape_number: TapeNumber(7),
            tape_rewind_count: 2,
            expiry: 1_000,
            ..Share::zeroed()
        };

        assert!(share.is_active(TapeNumber(7), 2, 999));
        assert!(!share.is_active(TapeNumber(7), 2, 1_000));
        assert!(!share.is_active(TapeNumber(8), 2, 999));
        assert!(!share.is_active(TapeNumber(7), 3, 999));
    }
}
