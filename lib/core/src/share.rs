//! Share keyring addressing, path-scope matching, and local clock helpers.

use tape_crypto::hash::{hash, hashv, Hash};

/// Domain tag for deriving a scope's keyring track `key_hash`.
pub const SHARE_KEYRING_DOMAIN: &[u8; 13] = b"SHARE_KEYRING";

/// A folder path ends with this byte.
pub const FOLDER_END: u8 = b'/';

/// Derive the `KeyKind::Share` track `key_hash` for a shared scope at `encryption_index`.
pub fn keyring_key_hash(scope_hash: Hash, encryption_index: u16) -> Hash {
    hashv(&[
        SHARE_KEYRING_DOMAIN,
        scope_hash.as_ref(),
        &encryption_index.to_le_bytes(),
    ])
}

/// Whether a path covers an object: the path is the object's stored name or a folder above it.
pub fn is_path_covering(path_key: Hash, name: &[u8]) -> bool {
    if path_key == hash(name) {
        return true;
    }

    for (position, byte) in name.iter().enumerate() {
        if *byte == FOLDER_END && path_key == hash(&name[..=position]) {
            return true;
        }
    }

    false
}

/// Current unix time in seconds; expiry is judged by the local clock.
#[cfg(not(target_os = "solana"))]
pub fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    // keyring_key_hash binds the domain, scope_hash, and encryption_index
    #[test]
    fn keyring_key_hash_derivation() {
        let scope_a = hash(b"photos/");
        let scope_b = hash(b"taxes/");

        let v0 = keyring_key_hash(scope_a, 0);
        let v1 = keyring_key_hash(scope_a, 1);
        let other = keyring_key_hash(scope_b, 0);

        assert_eq!(
            v0,
            hashv(&[b"SHARE_KEYRING", scope_a.as_ref(), &0u16.to_le_bytes()])
        );
        assert_ne!(v0, v1);
        assert_ne!(v0, other);
    }

    // is_path_covering matches exact object or parent folder with trailing slash only
    #[test]
    fn path_covering() {
        assert!(is_path_covering(hash(b"photos/a.jpg"), b"photos/a.jpg"));
        assert!(is_path_covering(hash(b"photos/"), b"photos/a.jpg"));
        assert!(is_path_covering(hash(b"photos/"), b"photos/2024/b.jpg"));
        assert!(!is_path_covering(hash(b"photos/"), b"photos2/a.jpg"));
        assert!(!is_path_covering(hash(b"photos"), b"photos/a.jpg"));
    }
}
