pub const ML_DSA_44_SEED_LEN: usize = 32;
pub const ML_DSA_44_PUBKEY_LEN: usize = 1312;
pub const ML_DSA_44_SIG_LEN: usize = 2420;
pub const ML_DSA_44_BUMP_LEN: usize = 1;
pub const ML_DSA_44_TYPED_SIG_LEN: usize =
    1 + ML_DSA_44_BUMP_LEN + ML_DSA_44_PUBKEY_LEN + ML_DSA_44_SIG_LEN;
pub const ML_DSA_44_SCHEME: u8 = 0x01;

/// Domain separation prefix for deriving the ML-DSA-44 key generation seed.
pub const KEY_DERIVATION_DOMAIN: &[u8] = b"solana-ml-dsa-44-key-derive-v1";

/// PDA seed prefix for typed signer addresses.
pub const TYPED_SIGNER_SEED: &[u8] = b"typed-signer";
