//! Opens a share file with the reader key it is locked to

use tape_core::share::ShareToken;
use tape_crypto::ed25519::Keypair;
use tape_privacy::share::share_file::open_share;

use crate::privacy::errors::PrivacyError;
use crate::privacy::read_key::ReadKey;

/// A share file gives its reader this token and this read key
#[derive(Debug)]
pub struct OpenedShare {
    /// The share token the reader presents to nodes and gateways
    pub token: ShareToken,
    /// The read key of the shared path, on the token's tape
    pub read_key: ReadKey,
}

/// Open a share file with the reader's keypair
///
/// A share file locked to another reader, or changed since it was made,
/// fails with `PrivacyError::Share`. One whose token is malformed fails with
/// `PrivacyError::BadToken`.
pub fn open_share_file(bytes: &[u8], reader: &Keypair) -> Result<OpenedShare, PrivacyError> {
    let share = open_share(bytes, reader)?;
    let token = ShareToken::unpack(&share.token).or(Err(PrivacyError::BadToken))?;
    let read_key = ReadKey::from_share(token.tape, share)?;

    Ok(OpenedShare { token, read_key })
}

#[cfg(test)]
mod tests {
    use tape_core::share::ALL_TRACKS;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_crypto::hash::{hash, Hash};
    use tape_privacy::share::errors::ShareError;

    use crate::keys::operator::TapeOperator;
    use crate::keys::tape_key::TapeKey;

    use super::*;

    const FOLDER: &[u8] = b"photos/2024";
    const FILE: &[u8] = b"photos/2024/a.jpg";
    const OUTSIDE: &[u8] = b"photos/2025/b.jpg";
    const EXPIRY: i64 = 1_900_000_000;

    fn reader() -> Keypair {
        Keypair::new(&mut rand::thread_rng())
    }

    fn tape_key(cassette: &TapeKey) -> ReadKey {
        cassette
            .derive_read_key()
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    /// Sign a token for one reader on the cassette's tape
    fn token(cassette: &TapeKey, track_key: Hash, reader: &Keypair) -> ShareToken {
        ShareToken::issue(
            cassette.keypair(),
            cassette.address(),
            track_key,
            NetworkTlsPubkey::new(reader.pubkey().to_bytes()),
            Hash::default(),
            EXPIRY,
        )
    }

    /// Write the share file of a path around these token bytes
    fn seal(cassette: &TapeKey, token: &[u8], path: &[u8], reader: &Keypair) -> Vec<u8> {
        tape_key(cassette)
            .seal_share(token, path, &reader.pubkey())
            .expect("seal the share file")
    }

    /// Write the share file of the folder, with a token for that folder
    fn share_folder(cassette: &TapeKey, reader: &Keypair) -> (ShareToken, Vec<u8>) {
        let token = token(cassette, hash(b"the stored folder"), reader);
        let share = seal(cassette, &token.pack(), FOLDER, reader);

        (token, share)
    }

    // a share file gives its reader the token and a key that reads the shared path as the owner's key does
    #[test]
    fn round_trip() {
        let cassette = TapeKey::generate();
        let owner = tape_key(&cassette);
        let reader = reader();
        let (token, share) = share_folder(&cassette, &reader);

        let opened = open_share_file(&share, &reader).expect("open the share file");

        let stored = opened.read_key.encrypt_name(FILE).expect("encrypt under the folder");
        let shared_content = opened.read_key.content_key(FILE).expect("shared content key");
        let owner_content = owner.content_key(FILE).expect("owner content key");
        assert_eq!(opened.token, token);
        assert_eq!(opened.read_key.tape(), cassette.address());
        assert_eq!(opened.read_key.path(), FOLDER);
        assert_eq!(stored, owner.encrypt_name(FILE).expect("encrypt as the owner"));
        assert_eq!(opened.read_key.decrypt_name(stored.as_bytes()).expect("decrypt"), FILE);
        assert_eq!(shared_content.key_hash(), owner_content.key_hash());
    }

    // the key of a shared folder opens no name outside it
    #[test]
    fn outside_path() {
        let cassette = TapeKey::generate();
        let reader = reader();
        let (_, share) = share_folder(&cassette, &reader);
        let stored_outside = tape_key(&cassette).encrypt_name(OUTSIDE).expect("encrypt outside");

        let opened = open_share_file(&share, &reader).expect("open the share file");

        let encrypted = opened.read_key.encrypt_name(OUTSIDE);
        let decrypted = opened.read_key.decrypt_name(stored_outside.as_bytes());
        assert!(matches!(encrypted, Err(PrivacyError::OutsidePath)));
        assert!(matches!(decrypted, Err(PrivacyError::OutsidePath)));
    }

    // a share of the whole tape gives the read key the owner holds
    #[test]
    fn whole_tape() {
        let cassette = TapeKey::generate();
        let reader = reader();
        let token = token(&cassette, ALL_TRACKS, &reader);
        let share = seal(&cassette, &token.pack(), b"", &reader);

        let opened = open_share_file(&share, &reader).expect("open the share file");

        let stored = opened.read_key.encrypt_name(FILE).expect("encrypt");
        assert!(opened.read_key.path().is_empty());
        assert_eq!(stored, tape_key(&cassette).encrypt_name(FILE).expect("encrypt as the owner"));
    }

    // another reader's keypair does not open the share file
    #[test]
    fn wrong_reader() {
        let cassette = TapeKey::generate();
        let (_, share) = share_folder(&cassette, &reader());

        let refused = open_share_file(&share, &reader());

        assert!(matches!(
            refused,
            Err(PrivacyError::Share(ShareError::OpenFailed))
        ));
    }

    // a share file with one byte changed anywhere does not open
    #[test]
    fn altered_bytes() {
        let cassette = TapeKey::generate();
        let reader = reader();
        let (_, share) = share_folder(&cassette, &reader);

        for at in 0..share.len() {
            let mut altered = share.clone();
            altered[at] ^= 0x01;

            assert!(open_share_file(&altered, &reader).is_err(), "byte {at}");
        }
    }

    // a share file whose token is no share token is refused
    #[test]
    fn bad_token() {
        let cassette = TapeKey::generate();
        let reader = reader();
        let share = seal(&cassette, b"no share token", FOLDER, &reader);

        let refused = open_share_file(&share, &reader);

        assert!(matches!(refused, Err(PrivacyError::BadToken)));
    }

    // the key a share file gives covers only its path, so it writes no share file of its own
    #[test]
    fn sealing_refused() {
        let cassette = TapeKey::generate();
        let reader = reader();
        let (token, share) = share_folder(&cassette, &reader);
        let opened = open_share_file(&share, &reader).expect("open the share file");

        let refused = opened.read_key.seal_share(&token.pack(), FILE, &reader.pubkey());

        assert!(matches!(refused, Err(PrivacyError::MissingKey)));
    }
}
