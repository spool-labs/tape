use std::time::Duration;

use tape_rpc::Rpc;
use tape_api::instruction::build_advance_tape_nonce_ix;
use tape_core::share::{unix_now, ShareToken, ALL_TRACKS, FOLDER_END};
use tape_core::types::tls::NetworkTlsPubkey;
use tape_crypto::ed25519::Pubkey;
use tape_crypto::hash::{hash, Hash};
use tape_privacy::errors::PrivacyError;
use tape_protocol::Api;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::tapedrive::Tapedrive;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Sign a share token that lets one reader fetch the tracks under one `key_hash`, or every track with `ALL_TRACKS`
    ///
    /// A token for one `key_hash` opens the `Name` track that holds it and
    /// that file's `Chunk` tracks. A track written with no name opens only
    /// with `ALL_TRACKS`.
    pub async fn share(
        &self,
        operator: &impl TapeOperator,
        key_hash: Hash,
        reader: NetworkTlsPubkey,
        ttl: Duration,
    ) -> Result<ShareToken, TapedriveError> {
        let tape = self.get_tape(&operator.address()).await?;
        let expiry = unix_now().saturating_add(ttl.as_secs() as i64);

        Ok(ShareToken::issue(
            operator.keypair(),
            operator.address(),
            key_hash,
            reader,
            tape.nonce,
            expiry,
        ))
    }

    /// Make a share file that lets one reader read one path of a tape's private objects
    ///
    /// A path that ends with `/` is a folder, and the share covers every
    /// object under it, those added later included. Any other path is one
    /// object, with every later write under its name. An empty path is the
    /// whole tape, the only share whose token covers every track.
    ///
    /// The file holds a token for the path, signed as `share` signs one, and
    /// the key of the path, locked to the reader's key. An operator with no
    /// encryption key fails with `PrivacyError::MissingKey`.
    pub async fn share_path(
        &self,
        operator: &impl TapeOperator,
        path: &[u8],
        reader: NetworkTlsPubkey,
        ttl: Duration,
    ) -> Result<Vec<u8>, TapedriveError> {
        let read_key = operator.derive_read_key()?.ok_or(PrivacyError::MissingKey)?;
        let key_path = get_key_path(path)?;
        // a folder path ends with an empty part, which stays empty when
        // encrypted, so its stored form keeps the separator that ends it
        let key_hash = match path.is_empty() {
            true => ALL_TRACKS,
            false => hash(read_key.encrypt_name(path)?.as_bytes()),
        };
        let Ok(lock) = Pubkey::from_bytes(reader.into_bytes()) else {
            return Err(TapedriveError::InvalidArgument(
                "reader key is no ed25519 public key".into(),
            ));
        };

        let token = self.share(operator, key_hash, reader, ttl).await?;

        Ok(read_key.encrypt_share(&token.pack(), key_path, &lock)?)
    }

    /// Revoke every shared token on a tape by advancing its nonce
    pub async fn revoke_shared_tokens(
        &self,
        operator: &impl TapeOperator,
    ) -> Result<(), TapedriveError> {
        let payer = self.payer()?;
        let ix = build_advance_tape_nonce_ix(
            payer.pubkey().into(),
            operator.pubkey().into(),
            operator.address(),
        );

        self.rpc()
            .send_instructions_with_signers(payer, vec![ix], &[operator.keypair()])
            .await?;

        Ok(())
    }
}

/// Get the path a share's key reads: the shared path, with a folder's closing separator taken off
///
/// A folder with no name is refused, since the path left over is the whole tape's.
fn get_key_path(path: &[u8]) -> Result<&[u8], TapedriveError> {
    let Some((&FOLDER_END, folder)) = path.split_last() else {
        return Ok(path);
    };
    if folder.is_empty() {
        return Err(TapedriveError::InvalidArgument(
            "a shared folder needs a name ahead of its `/`".into(),
        ));
    }

    Ok(folder)
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use rpc_litesvm::LiteSvmRpc;
    use tape_api::program::tapedrive;
    use tape_api::state::Tape;
    use tape_core::share::ShareContext;
    use tape_core::track::types::KeyKind;
    use tape_crypto::address::Address;
    use tape_crypto::ed25519::Keypair;
    use tape_peer_http::HttpApi;
    use tape_privacy::keys::read_key::ReadKey;
    use tape_privacy::share::errors::ShareError;
    use tape_privacy::share::share_file::{open_share_file, DecryptedShare};

    use crate::keys::operator::TapeDelegate;
    use crate::keys::tape_key::TapeKey;

    use super::*;

    const FOLDER: &[u8] = b"photos/";
    const FILE: &[u8] = b"photos/2024/a.jpg";
    const SIBLING: &[u8] = b"photos2/a.jpg";
    const OUTSIDE: &[u8] = b"notes/b.txt";
    const TTL: Duration = Duration::from_secs(3600);

    /// The tape's nonce, which every token on it carries
    const NONCE: Hash = Hash([0x07; 32]);

    type Client = Tapedrive<LiteSvmRpc, HttpApi>;

    /// A client whose chain holds the cassette's tape
    fn client(cassette: &TapeKey) -> Client {
        let rpc = LiteSvmRpc::new();
        let mut tape = Tape::zeroed();
        tape.authority = cassette.pubkey().into();
        tape.nonce = NONCE;
        rpc.set_account_data(cassette.address(), tapedrive::ID, &tape.pack())
            .expect("put the tape on chain");

        Tapedrive::new_read_only(rpc)
    }

    fn reader() -> Keypair {
        Keypair::new(&mut rand::thread_rng())
    }

    fn to_tls(reader: &Keypair) -> NetworkTlsPubkey {
        NetworkTlsPubkey::new(reader.pubkey().to_bytes())
    }

    fn owner_key(cassette: &TapeKey) -> ReadKey {
        cassette
            .derive_read_key()
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    fn stored_name(cassette: &TapeKey, name: &[u8]) -> Vec<u8> {
        owner_key(cassette).encrypt_name(name).expect("encrypt").into_bytes()
    }

    /// Share a path with a reader, and open the share file as that reader
    async fn share(cassette: &TapeKey, path: &[u8], reader: &Keypair) -> DecryptedShare {
        let bytes = client(cassette)
            .share_path(cassette, path, to_tls(reader), TTL)
            .await
            .expect("share the path");

        open_share_file(&bytes, reader).expect("open the share file")
    }

    /// Check a token as a node does for a leaf with this `key_kind` and `key_hash`, with the name the reader presents
    fn is_allowed(
        cassette: &TapeKey,
        token: &ShareToken,
        key_kind: KeyKind,
        key_hash: Hash,
        name: &[u8],
    ) -> bool {
        let context = ShareContext {
            tape: cassette.address(),
            tape_authority: cassette.pubkey().into(),
            tape_delegate: Address::default(),
            nonce: NONCE,
            key_hash,
            key_kind: Some(key_kind),
            reader: token.reader,
            now: unix_now(),
        };

        token.verify(&context, Some(name)).is_ok()
    }

    // a folder share carries a token for the folder's stored path and the folder's key
    #[tokio::test]
    async fn folder() {
        let cassette = TapeKey::generate();
        let reader = reader();
        let inside = stored_name(&cassette, FILE);
        let sibling = stored_name(&cassette, SIBLING);

        let shared = share(&cassette, FOLDER, &reader).await;

        let mut stored_folder = stored_name(&cassette, b"photos");
        stored_folder.push(FOLDER_END);
        assert_eq!(shared.token.key_hash, hash(&stored_folder));
        assert_eq!(shared.token.tape, cassette.address());
        assert_eq!(shared.token.reader, to_tls(&reader));
        assert_eq!(shared.token.nonce, NONCE);
        assert!(is_allowed(&cassette, &shared.token, KeyKind::Name, hash(&inside), &inside));
        assert!(is_allowed(&cassette, &shared.token, KeyKind::Chunk, hash(&inside), &inside));
        assert!(!is_allowed(&cassette, &shared.token, KeyKind::Value, hash(&inside), &inside));
        assert!(!is_allowed(&cassette, &shared.token, KeyKind::Name, hash(&sibling), &sibling));
        assert_eq!(shared.read_key.path(), b"photos");
        assert_eq!(shared.read_key.encrypt_name(FILE).expect("encrypt").into_bytes(), inside);
        assert!(matches!(
            shared.read_key.encrypt_name(SIBLING),
            Err(PrivacyError::OutsidePath)
        ));
    }

    // a file share carries a token for the file's stored name and the file's key
    #[tokio::test]
    async fn file() {
        let cassette = TapeKey::generate();
        let reader = reader();
        let stored = stored_name(&cassette, FILE);
        let other = stored_name(&cassette, b"photos/2024/b.jpg");

        let shared = share(&cassette, FILE, &reader).await;

        let shared_content = shared.read_key.content_key(FILE).expect("shared content key");
        let owner_content = owner_key(&cassette).content_key(FILE).expect("owner content key");
        assert_eq!(shared.token.key_hash, hash(&stored));
        assert!(is_allowed(&cassette, &shared.token, KeyKind::Name, hash(&stored), &stored));
        assert!(is_allowed(&cassette, &shared.token, KeyKind::Chunk, hash(&stored), &stored));
        assert!(!is_allowed(&cassette, &shared.token, KeyKind::Value, hash(&stored), &stored));
        assert!(!is_allowed(&cassette, &shared.token, KeyKind::Name, hash(&other), &other));
        assert_eq!(shared.read_key.path(), FILE);
        assert_eq!(shared_content.get_hash(), owner_content.get_hash());
    }

    // an empty path shares the whole tape: a token for every track and the tape's top key
    #[tokio::test]
    async fn whole_tape() {
        let cassette = TapeKey::generate();
        let reader = reader();
        let outside = stored_name(&cassette, OUTSIDE);

        let shared = share(&cassette, b"", &reader).await;

        assert_eq!(shared.token.key_hash, ALL_TRACKS);
        assert!(is_allowed(&cassette, &shared.token, KeyKind::Name, hash(&outside), &outside));
        assert!(is_allowed(&cassette, &shared.token, KeyKind::Value, hash(&outside), &outside));
        assert!(shared.read_key.path().is_empty());
        assert_eq!(shared.read_key.encrypt_name(OUTSIDE).expect("encrypt").into_bytes(), outside);
    }

    // an operator with no encryption key makes no share file
    #[tokio::test]
    async fn no_key() {
        let cassette = TapeKey::generate();
        let delegate = TapeDelegate::new(reader(), cassette.address());

        let refused = client(&cassette)
            .share_path(&delegate, FILE, to_tls(&reader()), TTL)
            .await;

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::MissingKey))
        ));
    }

    // a share file decrypts for the reader it was made for and for no other
    #[tokio::test]
    async fn one_reader() {
        let cassette = TapeKey::generate();
        let bytes = client(&cassette)
            .share_path(&cassette, FOLDER, to_tls(&reader()), TTL)
            .await
            .expect("share the folder");

        let refused = open_share_file(&bytes, &reader());

        assert!(matches!(
            refused,
            Err(PrivacyError::Share(ShareError::DecryptionFailed))
        ));
    }

    // a folder with no name is refused, since its key would be the whole tape's
    #[tokio::test]
    async fn nameless_folder() {
        let cassette = TapeKey::generate();

        let refused = client(&cassette)
            .share_path(&cassette, b"/", to_tls(&reader()), TTL)
            .await;

        assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
    }

    // a folder's key path drops the closing separator, and any other path is its own
    #[test]
    fn key_path() {
        assert_eq!(get_key_path(b"photos/").expect("folder"), b"photos");
        assert_eq!(get_key_path(b"photos/2024/").expect("folder"), b"photos/2024");
        assert_eq!(get_key_path(FILE).expect("file"), FILE);
        assert_eq!(get_key_path(b"").expect("whole tape"), b"");
        assert!(get_key_path(b"/").is_err());
    }
}
