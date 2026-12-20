//! Loads each configured tape's encryption key at startup and derives static name keys
//! and dynamic per-`TapeInfo` content read keys for the S3 handlers.

use std::collections::HashMap;
use std::path::Path;

use tape_crypto::address::Address;
use tape_node::config::gateway::S3Config;
use tape_node::core::error::NodeError;
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::encryption_key::EncryptionKey;
use tape_privacy::keys::path_key::NamesPathKey;
use tape_privacy::keys::read_key::{ReadKey, MAX_NAME_BYTES};
use tape_privacy::names::name::{decrypt_name, encrypt_name};
use tape_sdk::keys::helpers::{load_encryption_key, HelperError};
use tape_store::types::TapeInfo;
use tracing::info;

use crate::http::handlers::s3::write::S3WriteContext;

/// One tape's master encryption key and its static top names path key.
///
/// Names never rotate for a given tape address, so `names_key` is derived once at
/// startup and used for name encryption/decryption and S3 object listings. Object
/// encryption keys depend on the tape's live `(tape_number, rewind_count,
/// encryption_index)` and are built dynamically via [`Self::read_key`].
pub struct TapeKeys {
    tape: Address,
    /// Master encryption key of the tape (also passed to the SDK for encrypted streams)
    pub encryption_key: EncryptionKey,
    /// Static top names path key for this tape (never rotates)
    pub names_key: NamesPathKey,
}

impl TapeKeys {
    /// Derive a tape's static names path key from its master encryption key.
    pub fn try_new(tape: Address, encryption_key: EncryptionKey) -> Result<Self, PrivacyError> {
        let names_key = encryption_key.names_top_key(&tape)?;
        Ok(Self {
            tape,
            encryption_key,
            names_key,
        })
    }

    /// The tape address these keys belong to.
    pub fn tape(&self) -> Address {
        self.tape
    }

    /// Encrypt a plain name into its static stored name (never rotates).
    pub fn encrypt_name(&self, name: &[u8]) -> Result<String, PrivacyError> {
        let stored = encrypt_name(&self.names_key, name)?;
        if stored.len() > MAX_NAME_BYTES {
            return Err(PrivacyError::NameTooLong {
                length: stored.len(),
            });
        }
        Ok(stored)
    }

    /// Decrypt a stored name into its plain name.
    pub fn decrypt_name(&self, stored: &[u8]) -> Result<Vec<u8>, PrivacyError> {
        Ok(decrypt_name(&self.names_key, stored)?)
    }

    /// Decrypt a listed stored name, returning `None` for plain or foreign names.
    pub fn decrypt_listed_name(&self, stored: &[u8]) -> Option<Vec<u8>> {
        let plain = self.decrypt_name(stored).ok()?;
        // A name made of empty parts decrypts to itself and holds nothing encrypted.
        match plain == stored {
            true => None,
            false => Some(plain),
        }
    }

    /// Build a dynamic `ReadKey` from live `TapeInfo` (`id`, `rewind_count`, `encryption_index`).
    ///
    /// Writes encrypt under `info.encryption_index`; decrypted reads automatically
    /// resolve any historical `header.encryption_index` for this `(id, rewind_count)`.
    pub fn read_key(&self, info: &TapeInfo) -> Result<ReadKey, PrivacyError> {
        self.read_key_for(info.id.as_u64(), info.rewind_count, info.encryption_index)
    }

    /// Build a dynamic `ReadKey` for explicit `(tape_number, tape_rewind_count, encryption_index)`.
    pub fn read_key_for(
        &self,
        tape_number: u64,
        tape_rewind_count: u64,
        encryption_index: u16,
    ) -> Result<ReadKey, PrivacyError> {
        ReadKey::from_encryption_key(
            &self.encryption_key,
            self.tape,
            tape_number,
            tape_rewind_count,
            encryption_index,
        )
    }
}

/// Maps a tape to its encryption key and static names key, loaded once at startup.
#[derive(Default)]
pub struct EncryptionKeys {
    by_tape: HashMap<Address, TapeKeys>,
}

impl EncryptionKeys {
    /// Load every key file listed under `gateway.s3.encryption_keys`
    ///
    /// The gateway refuses to start when this fails: a listed file can't be
    /// loaded, or keys are set with no delegate key to write with.
    pub fn try_load(s3_config: &S3Config) -> Result<Self, NodeError> {
        if s3_config.encryption_keys.is_empty() {
            return Ok(Self::default());
        }
        let Some(delegate_key) = s3_config.delegate_key.as_deref() else {
            return Err(NodeError::Config(
                "gateway.s3.encryption_keys needs gateway.s3.delegate_key".to_string(),
            ));
        };
        // Validate the delegate key file up front, before binding listeners.
        let _write_ctx = S3WriteContext::load(delegate_key)?;

        Self::try_load_with_delegate(s3_config, true)
    }

    /// Load every key file listed under `gateway.s3.encryption_keys` when the
    /// caller has already loaded (and validated) the optional delegate signer.
    pub fn try_load_with_delegate(
        s3_config: &S3Config,
        has_delegate: bool,
    ) -> Result<Self, NodeError> {
        if s3_config.encryption_keys.is_empty() {
            return Ok(Self::default());
        }
        if !has_delegate {
            return Err(NodeError::Config(
                "gateway.s3.encryption_keys needs gateway.s3.delegate_key".to_string(),
            ));
        }

        let mut by_tape = HashMap::new();
        for (tape, file) in &s3_config.encryption_keys {
            let keys = load_tape_keys(*tape, file)?;
            info!(%tape, file = %file.display(), "s3 encryption key loaded");
            by_tape.insert(*tape, keys);
        }

        Ok(Self { by_tape })
    }

    /// The keys of a tape, when this gateway holds the tape's encryption key
    pub fn get(&self, tape: Address) -> Option<&TapeKeys> {
        self.by_tape.get(&tape)
    }

    /// Derive a dynamic `ReadKey` for `tape` from live `TapeInfo`, when this
    /// gateway holds the tape's encryption key.
    pub fn read_key(&self, tape: Address, info: &TapeInfo) -> Result<Option<ReadKey>, PrivacyError> {
        self.get(tape).map(|keys| keys.read_key(info)).transpose()
    }
}

/// Load one tape's key file and derive its static names path key.
fn load_tape_keys(tape: Address, file: &Path) -> Result<TapeKeys, NodeError> {
    let encryption_key = match load_encryption_key(file) {
        Ok(encryption_key) => encryption_key,
        Err(error) => {
            let reason = describe(&error);
            return Err(NodeError::Config(format!(
                "gateway.s3.encryption_keys: key file {file:?} of tape {tape}: {reason}"
            )));
        }
    };
    TapeKeys::try_new(tape, encryption_key).map_err(|error| {
        NodeError::Config(format!(
            "gateway.s3.encryption_keys: names key of tape {tape}: {error}"
        ))
    })
}

/// Say why a key file failed to load, with nothing from inside the file
///
/// A parse error can quote what the file holds, so it is left out.
fn describe(error: &HelperError) -> String {
    match error {
        HelperError::FileRead { message, .. } | HelperError::FileWrite { message, .. } => {
            message.clone()
        }
        HelperError::InvalidLength {
            expected, actual, ..
        } => format!("the file holds {actual} bytes, and an encryption key is {expected}"),
        HelperError::JsonParse { .. }
        | HelperError::KeypairFile(_)
        | HelperError::Signing(_)
        | HelperError::InvalidHex { .. }
        | HelperError::NodeHoldsNoSpool(_)
        | HelperError::RpcClient(_) => "the file holds no JSON array of bytes".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use tape_api::state::Tape;
    use tape_core::types::{ContentType, EpochNumber, StorageUnits, TapeNumber, TrackNumber};
    use tape_node::config::node::NodeConfig;
    use tape_privacy::decrypt::header::EncryptedHeader;
    use tape_privacy::encrypt::object::encrypt_object;
    use tape_privacy::object::header::HEADER_BYTES;
    use tape_privacy::object::types::PlaintextOffset;
    use tape_sdk::keys::helpers::{ensure_ed25519_keypair, save_encryption_key};
    use tape_sdk::keys::operator::TapeOperator;
    use tape_sdk::keys::tape_key::TapeKey;
    use tempfile::{tempdir, TempDir};

    use super::*;

    const NAME: &[u8] = b"notes/2026/a.txt";

    /// A cassette, its encryption key in a file, and a delegate key file beside it
    struct Fixture {
        folder: TempDir,
        cassette: TapeKey,
        key_file: PathBuf,
        delegate_file: PathBuf,
    }

    fn fixture() -> Fixture {
        let folder = tempdir().expect("scratch folder");
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let key_file = folder.path().join("tape.key");
        let delegate_file = folder.path().join("delegate.json");
        let encryption_key = EncryptionKey::from_signing_key(cassette.signing_key())
            .expect("the cassette's encryption key");
        save_encryption_key(&encryption_key, &key_file).expect("save the key file");
        ensure_ed25519_keypair(&delegate_file).expect("write the delegate key file");

        Fixture {
            folder,
            cassette,
            key_file,
            delegate_file,
        }
    }

    /// An S3 config that lists one key file for one tape
    fn config(tape: Address, key_file: &Path, delegate_file: Option<&Path>) -> S3Config {
        let mut s3_config = S3Config {
            delegate_key: delegate_file.map(Path::to_path_buf),
            ..S3Config::default()
        };
        s3_config.encryption_keys.insert(tape, key_file.to_path_buf());

        s3_config
    }

    fn refusal(loaded: Result<EncryptionKeys, NodeError>) -> String {
        match loaded {
            Ok(_) => String::new(),
            Err(error) => error.to_string(),
        }
    }

    fn tape_info(id: u64, rewind_count: u64, encryption_index: u16) -> TapeInfo {
        TapeInfo {
            rewind_count,
            encryption_index,
            ..TapeInfo::new(TapeNumber(id), 0, EpochNumber(100), TrackNumber(1))
        }
    }

    fn onchain_tape(id: u64, rewind_count: u64, encryption_index: u16) -> Tape {
        Tape {
            id: TapeNumber(id),
            flags: 0,
            authority: Address::default(),
            rewind_count,
            encryption_index: u64::from(encryption_index),
            ..Tape::snapshot(EpochNumber(0))
        }
    }

    // the config maps a tape address to a key file, and no keys are set by default
    #[test]
    fn config_shape() {
        let tape = Address::new_unique();
        let yaml = format!(
            "gateway:\n  s3:\n    encryption_keys:\n      {tape}: /etc/tape/photos.key\n"
        );

        let listed = NodeConfig::from_yaml_str(&yaml).expect("config loads");
        let unset = NodeConfig::from_yaml_str("gateway:\n  s3:\n    enabled: true\n")
            .expect("config loads");
        let junk = NodeConfig::from_yaml_str(
            "gateway:\n  s3:\n    encryption_keys:\n      photos: /etc/tape/photos.key\n",
        );

        let keys = &listed.gateway.s3.encryption_keys;
        assert_eq!(keys.get(&tape), Some(&PathBuf::from("/etc/tape/photos.key")));
        assert_eq!(keys.len(), 1);
        assert!(unset.gateway.s3.encryption_keys.is_empty());
        assert!(junk.is_err());
    }

    // a gateway with no keys set loads none, with or without a delegate key
    #[test]
    fn no_keys() {
        let keys = EncryptionKeys::try_load(&S3Config::default()).expect("load");
        let info = tape_info(1, 0, 0);

        assert!(keys.get(Address::new_unique()).is_none());
        assert!(keys.read_key(Address::new_unique(), &info).expect("ok").is_none());
    }

    // a listed tape matches the owner's static names and dynamic object encryption keys across encryption_index bumps
    #[test]
    fn owner_dynamic_keys_across_rotations() {
        let fixture = fixture();
        let tape = fixture.cassette.address();
        let s3_config = config(tape, &fixture.key_file, Some(&fixture.delegate_file));
        let keys = EncryptionKeys::try_load(&s3_config).expect("load");
        let tape_keys = keys.get(tape).expect("loaded tape keys");

        let info_v0 = tape_info(42, 0, 0);
        let info_v1 = tape_info(42, 0, 1);
        let info_v2 = tape_info(42, 0, 2);

        let owner_v0 = fixture
            .cassette
            .derive_read_key(&onchain_tape(42, 0, 0))
            .expect("derive v0")
            .expect("cassette gives read key");
        let owner_v1 = fixture
            .cassette
            .derive_read_key(&onchain_tape(42, 0, 1))
            .expect("derive v1")
            .expect("cassette gives read key");

        // Names stay identical across versions and match TapeKeys::encrypt_name.
        let stored_name = tape_keys.encrypt_name(NAME).expect("gateway name");
        assert_eq!(stored_name, owner_v0.encrypt_name(NAME).expect("owner v0 name"));
        assert_eq!(stored_name, owner_v1.encrypt_name(NAME).expect("owner v1 name"));
        assert_eq!(
            tape_keys.decrypt_name(stored_name.as_bytes()).expect("decrypt name"),
            NAME,
        );

        // Encrypt at v0 and v1 using live TapeInfo.
        let rk_v0 = keys.read_key(tape, &info_v0).expect("ok").expect("rk v0");
        let rk_v1 = keys.read_key(tape, &info_v1).expect("ok").expect("rk v1");
        let rk_v2 = keys.read_key(tape, &info_v2).expect("ok").expect("rk v2");
        assert_eq!(rk_v0.tape(), tape);
        assert_eq!(rk_v0.encryption_index(), 0);
        assert_eq!(rk_v1.encryption_index(), 1);
        assert_eq!(
            rk_v1.content_key(NAME).expect("gw v1").as_bytes(),
            owner_v1.content_key(NAME).expect("owner v1").as_bytes(),
        );
        assert_ne!(
            rk_v0.content_key(NAME).expect("gw v0").as_bytes(),
            rk_v1.content_key(NAME).expect("gw v1").as_bytes(),
        );

        let enc_v0 = encrypt_object(&rk_v0, NAME, ContentType::TextPlain, b"v0 body").expect("enc v0");
        let enc_v1 = encrypt_object(&rk_v1, NAME, ContentType::TextPlain, b"v1 body").expect("enc v1");

        // A dynamic ReadKey built at live v2 transparently decrypts both v0 and v1 objects.
        for (enc, expected_version, expected_plain) in [
            (&enc_v0.data, 0u16, b"v0 body".as_slice()),
            (&enc_v1.data, 1u16, b"v1 body".as_slice()),
        ] {
            let stored_size = StorageUnits::from_bytes(enc.len() as u64);
            let header = EncryptedHeader::try_new(&rk_v2, NAME, &enc[..HEADER_BYTES], stored_size)
                .expect("header");
            assert_eq!(header.encryption_index(), expected_version);
            let meta = header.meta();
            let mut range = header
                .into_range(PlaintextOffset(0)..PlaintextOffset(meta.size.to_bytes()))
                .expect("range");
            let span = range.byte_range();
            let plain = range
                .decrypt_next(&enc[span.start.0 as usize..span.end.0 as usize])
                .expect("decrypt");
            range.finish().expect("finish");
            assert_eq!(plain, expected_plain);
        }

        assert!(keys.read_key(Address::new_unique(), &info_v0).expect("ok").is_none());
    }

    // keys set with no delegate key are refused
    #[test]
    fn needs_delegate() {
        let fixture = fixture();
        let tape = fixture.cassette.address();
        let missing = fixture.folder.path().join("no-delegate.json");

        let unset = EncryptionKeys::try_load(&config(tape, &fixture.key_file, None));
        let unreadable = EncryptionKeys::try_load(&config(tape, &fixture.key_file, Some(&missing)));

        assert!(refusal(unset).contains("gateway.s3.delegate_key"));
        assert!(unreadable.is_err());
    }

    // a listed file that is missing or holds no key is refused
    #[test]
    fn unloadable_file() {
        let fixture = fixture();
        let tape = fixture.cassette.address();
        let delegate = Some(fixture.delegate_file.as_path());
        let missing = fixture.folder.path().join("missing.key");
        let short = fixture.folder.path().join("short.key");
        fs::write(&short, "[1, 2, 3]").expect("write a short key");

        let absent = EncryptionKeys::try_load(&config(tape, &missing, delegate));
        let cut = EncryptionKeys::try_load(&config(tape, &short, delegate));

        assert!(refusal(absent).contains("missing.key"));
        assert!(refusal(cut).contains("3 bytes"));
    }

    // a key file in another encoding is refused, and the refusal quotes nothing the file holds
    #[test]
    fn no_key_bytes() {
        let fixture = fixture();
        let tape = fixture.cassette.address();
        let delegate = Some(fixture.delegate_file.as_path());
        let secret = "5ca1ab1e".repeat(8);
        let hex_file = fixture.folder.path().join("hex.key");
        fs::write(&hex_file, format!("\"{secret}\"")).expect("write a hex key");

        let refused = refusal(EncryptionKeys::try_load(&config(tape, &hex_file, delegate)));

        assert!(refused.contains("hex.key"));
        assert!(!refused.contains(&secret));
    }
}
