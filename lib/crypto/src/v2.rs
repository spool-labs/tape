#![allow(unexpected_cfgs)]

//! V2 transaction identifier index-key helpers.

#[cfg(not(target_os = "solana"))]
use core::str::FromStr;

#[cfg(not(target_os = "solana"))]
use solana_signature::Signature as SolanaRuntimeSignature;

use crate::tx::Txid;

/// Padding byte filling the upper half of a V2 transaction index key.
pub const INDEX_KEY_PADDING: u8 = 0xff;

impl Txid {
    /// Padding byte used in the upper half of a V2 transaction index key.
    pub const INDEX_KEY_PADDING: u8 = INDEX_KEY_PADDING;

    /// Pack a V2 transaction message hash into a transaction index key.
    pub const fn from_v2_hash(hash: [u8; 32]) -> Self {
        let mut bytes = [INDEX_KEY_PADDING; Self::LEN];
        let mut index = 0;
        while index < 32 {
            bytes[index] = hash[index];
            index += 1;
        }
        Self::new(bytes)
    }

    /// Extract the V2 hash if the upper half matches the padding byte.
    pub const fn v2_hash(&self) -> Option<[u8; 32]> {
        let raw = self.as_bytes();
        let mut index = 32;
        while index < Self::LEN {
            if raw[index] != INDEX_KEY_PADDING {
                return None;
            }
            index += 1;
        }

        let mut hash = [0u8; 32];
        let mut copy_index = 0;
        while copy_index < 32 {
            hash[copy_index] = raw[copy_index];
            copy_index += 1;
        }
        Some(hash)
    }

    /// Encode a V2 transaction hash as lowercase hex.
    pub fn to_hex(hash: &[u8; 32]) -> String {
        hex::encode(hash)
    }

    /// Decode a hex string (case-insensitive) into a V2 hash.
    pub fn from_hex(encoded: &str) -> Option<[u8; 32]> {
        if encoded.len() != Self::LEN {
            return None;
        }
        let mut hash = [0u8; 32];
        hex::decode_to_slice(encoded, &mut hash).ok()?;
        Some(hash)
    }

    /// Parse either a hex V2 transaction hash or a base58 Ed25519 signature.
    #[cfg(not(target_os = "solana"))]
    pub fn parse_str(input: &str) -> Option<Self> {
        if let Some(hash) = Self::from_hex(input) {
            return Some(Self::from_v2_hash(hash));
        }
        SolanaRuntimeSignature::from_str(input).ok().map(Self::from)
    }
}

#[cfg(all(test, not(target_os = "solana")))]
mod tests {
    use solana_keypair::Keypair as SolanaKeypair;
    use solana_signer::Signer as SolanaSigner;

    use crate::tx::Txid;

    use super::INDEX_KEY_PADDING;

    // V2 hashes pack with 0xff padding and extract back losslessly
    #[test]
    fn v2_index_key() {
        let hash = [0xab; 32];

        let txid = Txid::from_v2_hash(hash);

        assert_eq!(&txid.as_bytes()[..32], &hash);
        assert_eq!(&txid.as_bytes()[32..], &[INDEX_KEY_PADDING; 32]);
        assert_eq!(txid.v2_hash(), Some(hash));
    }

    // Non-padded bytes are not treated as V2 hashes
    #[test]
    fn partial_padding() {
        let mut bytes = [INDEX_KEY_PADDING; 64];
        bytes[63] = 0xfe;

        let txid = Txid::new(bytes);

        assert_eq!(txid.v2_hash(), None);
    }

    // Hex encoding and decoding round-trip lowercase and uppercase strings
    #[test]
    fn hex_roundtrip() {
        let mut hash = [0u8; 32];
        for (index, byte) in hash.iter_mut().enumerate() {
            *byte = index as u8 * 7 + 3;
        }

        let lower = Txid::to_hex(&hash);
        let upper = lower.to_uppercase();

        assert_eq!(lower.len(), 64);
        assert_eq!(Txid::from_hex(&lower), Some(hash));
        assert_eq!(Txid::from_hex(&upper), Some(hash));
    }

    // Malformed hex lengths and characters are rejected
    #[test]
    fn invalid_hex() {
        let short = "aa".repeat(31);
        let long = "aa".repeat(33);
        let bad_char = format!("{}g", "a".repeat(63));
        let non_ascii = format!("{}é", "a".repeat(62));

        assert_eq!(Txid::from_hex(""), None);
        assert_eq!(Txid::from_hex(&short), None);
        assert_eq!(Txid::from_hex(&long), None);
        assert_eq!(Txid::from_hex(&bad_char), None);
        assert_eq!(Txid::from_hex(&non_ascii), None);
    }

    // V2 Txid displays as lowercase hex and parses back via parse_str
    #[test]
    fn v2_display() {
        let hash = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54,
            0x32, 0x10, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb,
            0xcc, 0xdd, 0xee, 0xff,
        ];
        let txid = Txid::from_v2_hash(hash);

        let rendered = txid.to_string();

        assert_eq!(rendered, Txid::to_hex(&hash));
        assert_eq!(Txid::parse_str(&rendered), Some(txid));
        assert_eq!(Txid::parse_str(&rendered.to_uppercase()), Some(txid));
    }

    // Ed25519 signatures keep base58 Display formatting and parse back via parse_str
    #[test]
    fn ed25519_display() {
        let keypair = SolanaKeypair::new();
        let signature = keypair.sign_message(b"ed25519 display check");
        let txid = Txid::from(signature);

        let rendered = txid.to_string();

        assert_eq!(txid.v2_hash(), None);
        assert_eq!(rendered, signature.to_string());
        assert_eq!(Txid::parse_str(&rendered), Some(txid));
        assert_eq!(Txid::parse_str("not-a-valid-txid"), None);
    }
}
