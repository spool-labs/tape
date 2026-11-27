//! Loads each configured tape's encryption key at startup and hands it to the S3 handlers

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use tape_crypto::address::Address;
use tape_node::config::gateway::S3Config;
use tape_node::core::error::NodeError;
use tape_privacy::keys::encryption_key::EncryptionKey;
use tape_privacy::keys::read_key::ReadKey;
use tape_sdk::keys::helpers::{load_encryption_key, HelperError};
use tracing::info;

use crate::http::handlers::s3::write::S3WriteContext;

/// One tape's encryption key, and the read key of the whole tape made from it
pub struct TapeKeys {
    /// The SDK encrypts a stream under this key as it writes it
    pub encryption_key: EncryptionKey,
    /// Encrypts an object held in memory, encrypts and decrypts names, and decrypts reads
    pub read_key: Arc<ReadKey>,
}

/// Maps a tape to its keys, each loaded once at startup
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
        let write_ctx = S3WriteContext::load(delegate_key)?;

        let mut by_tape = HashMap::new();
        for (tape, file) in &s3_config.encryption_keys {
            let keys = load_tape_keys(&write_ctx, *tape, file)?;
            info!(%tape, file = %file.display(), "s3 encryption key loaded");
            by_tape.insert(*tape, keys);
        }

        Ok(Self { by_tape })
    }

    /// The keys of a tape, when this gateway holds the tape's encryption key
    pub fn get(&self, tape: Address) -> Option<&TapeKeys> {
        self.by_tape.get(&tape)
    }

    /// The read key of a whole tape, when this gateway holds the tape's encryption key
    pub fn read_key(&self, tape: Address) -> Option<&ReadKey> {
        Some(self.get(tape)?.read_key.as_ref())
    }
}

/// Load one tape's key file and derive the read key of the whole tape
fn load_tape_keys(
    write_ctx: &S3WriteContext,
    tape: Address,
    file: &Path,
) -> Result<TapeKeys, NodeError> {
    let encryption_key = match load_encryption_key(file) {
        Ok(encryption_key) => encryption_key,
        Err(error) => {
            let reason = describe(&error);
            return Err(NodeError::Config(format!(
                "gateway.s3.encryption_keys: key file {file:?} of tape {tape}: {reason}"
            )));
        }
    };
    let read_key = match write_ctx.derive_read_key(tape, &encryption_key) {
        Ok(read_key) => read_key,
        Err(error) => {
            return Err(NodeError::Config(format!(
                "gateway.s3.encryption_keys: read key of tape {tape}: {error}"
            )));
        }
    };

    Ok(TapeKeys {
        encryption_key,
        read_key: Arc::new(read_key),
    })
}

/// Say why a key file failed to load, with nothing from inside the file
///
/// A parse error can quote what the file holds, so it is left out.
fn describe(error: &HelperError) -> String {
    match error {
        HelperError::FileRead { message, .. } => message.clone(),
        HelperError::InvalidLength {
            expected, actual, ..
        } => format!("the file holds {actual} bytes, and an encryption key is {expected}"),
        HelperError::JsonParse { .. }
        | HelperError::KeypairFile(_)
        | HelperError::InvalidHex { .. }
        | HelperError::NodeNotInCommittee(_)
        | HelperError::RpcClient(_) => "the file holds no JSON array of bytes".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use tape_node::config::node::NodeConfig;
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
        let cassette = TapeKey::generate();
        let key_file = folder.path().join("tape.key");
        let delegate_file = folder.path().join("delegate.json");
        let encryption_key = EncryptionKey::from_cassette(cassette.keypair().secret_key())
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

        assert!(keys.get(Address::new_unique()).is_none());
        assert!(keys.read_key(Address::new_unique()).is_none());
    }

    // a listed tape gets the read key its owner derives, and another tape gets none
    #[test]
    fn owner_read_key() {
        let fixture = fixture();
        let tape = fixture.cassette.address();
        let s3_config = config(tape, &fixture.key_file, Some(&fixture.delegate_file));
        let owner = fixture
            .cassette
            .derive_read_key()
            .expect("derive the owner's read key")
            .expect("a cassette gives a read key");

        let keys = EncryptionKeys::try_load(&s3_config).expect("load");

        let read_key = keys.read_key(tape).expect("the tape's read key");
        assert_eq!(read_key.tape(), tape);
        assert_eq!(
            read_key.encrypt_name(NAME).expect("gateway name"),
            owner.encrypt_name(NAME).expect("owner name"),
        );
        assert!(keys.get(tape).is_some());
        assert!(keys.read_key(Address::new_unique()).is_none());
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
