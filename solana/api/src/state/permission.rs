use tape_solana::*;
use tape_core::types::TapeNumber;
use tape_crypto::address::Address;
use tape_crypto::hash::Hash;

use super::AccountType;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct Permission {
    /// Tape account address this permission applies to.
    pub tape: Address,

    /// Tape's monotonic id.
    pub tape_number: TapeNumber,

    /// Tape's rewind count at creation time.
    pub tape_rewind_count: u64,

    /// Reader identity.
    pub reader: Address,

    /// Hash of the shared scope.
    pub key_hash: Hash,

    /// Operator who created this permission.
    pub signer: Address,

    /// Account that paid rent for this PDA and receives the refund on close.
    pub rent_payer: Address,

    /// Unix timestamp after which this permission is expired.
    pub expiry: i64,
}

impl Permission {
    /// Whether this permission is still active for the given tape state and unix timestamp.
    #[inline(always)]
    pub fn is_active(&self, tape_number: TapeNumber, tape_rewind_count: u64, now: i64) -> bool {
        self.tape_number == tape_number
            && self.tape_rewind_count == tape_rewind_count
            && now < self.expiry
    }

    /// Whether the given authority or delegate is the signer of this permission.
    #[inline(always)]
    pub fn is_signer_active(&self, authority: Address, delegate: Address) -> bool {
        self.signer == authority || (delegate != Address::default() && self.signer == delegate)
    }
}

tape_solana::state!(AccountType, Permission);

#[cfg(test)]
mod tests {
    use core::mem::size_of;
    use super::*;

    #[test]
    fn permission_layout_and_discriminator() {
        assert_eq!(AccountType::Permission as u8, 11);
        assert_eq!(size_of::<Permission>(), 184);

        let permission = Permission {
            tape: Address::new([1u8; 32]),
            tape_number: TapeNumber(42),
            tape_rewind_count: 3,
            reader: Address::new([2u8; 32]),
            key_hash: Hash([3u8; 32]),
            signer: Address::new([4u8; 32]),
            rent_payer: Address::new([5u8; 32]),
            expiry: 1_900_000_000,
        };

        let packed = permission.pack();
        assert_eq!(packed.len(), 192);
        assert_eq!(packed[0], AccountType::Permission as u8);

        let unpacked = Permission::unpack_with_discriminator(&packed).expect("unpack");
        assert_eq!(*unpacked, permission);
    }

    #[test]
    fn permission_is_active_checks() {
        let permission = Permission {
            tape_number: TapeNumber(7),
            tape_rewind_count: 2,
            expiry: 1_000,
            ..Permission::zeroed()
        };

        assert!(permission.is_active(TapeNumber(7), 2, 999));
        assert!(!permission.is_active(TapeNumber(7), 2, 1_000));
        assert!(!permission.is_active(TapeNumber(8), 2, 999));
        assert!(!permission.is_active(TapeNumber(7), 3, 999));
    }
}
