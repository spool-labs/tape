use tape_solana::*;

use super::AccountType;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct FeeVault {
    /// The index of the vault
    pub vault_index: u64,
}

tape_solana::state!(AccountType, FeeVault);

#[cfg(test)]
mod tests {
    use core::mem::{align_of, size_of};

    use super::*;

    #[test]
    fn fee_vault_layout() {
        assert_eq!(size_of::<FeeVault>(), 8);
        assert_eq!(align_of::<FeeVault>(), 8);
    }
}
