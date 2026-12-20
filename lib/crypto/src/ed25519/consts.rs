pub const ED25519_SEED_LEN: usize = 32;
pub const ED25519_PUBKEY_LEN: usize = 32;
pub const ED25519_SIG_LEN: usize = 64;
pub const ED25519_KEYPAIR_LEN: usize = 64;
pub const ED25519_TYPED_SIG_LEN: usize = 1 + ED25519_SIG_LEN;
pub const ED25519_SCHEME: u8 = 0x00;

/// Compressed base point
pub const G: [u8; 32] = [
    88, 102, 102, 102, 102, 102, 102, 102, 102, 102, 102, 102, 102, 102, 102, 102,
    102, 102, 102, 102, 102, 102, 102, 102, 102, 102, 102, 102, 102, 102, 102, 102,
];

