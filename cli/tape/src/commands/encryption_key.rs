//! `tape encryption-key` writes the active tape's encryption key to a file, for a gateway to load.

use std::path::Path;

use serde::Serialize;
use tape_sdk::keys::helpers::save_encryption_key;

use crate::cassette;
use crate::context::Context;
use crate::error::{Error, Result};
use crate::output::CliOutput;

use super::output_file::create_output_guard;

#[derive(Serialize)]
pub struct EncryptionKeyOutput {
    pub tape_address: String,
    pub key_file: String,
}

impl CliOutput for EncryptionKeyOutput {
    fn print_text(&self) {
        println!("{}", self.key_file);
    }
}

/// Write the active tape's encryption key to a key file
///
/// The key is the one in the `--encryption-key` file when one was given, and
/// the one made from the cassette when none was.
pub async fn run(ctx: &Context, out: &Path, overwrite: bool) -> Result<EncryptionKeyOutput> {
    let cassette_path = ctx.require_cassette(None)?;
    let supplied = ctx.encryption_key_path.as_deref();
    let tape_key = cassette::load_with_key(&cassette_path, supplied)?;
    let key = tape_key
        .get_encryption_key()
        .map_err(|error| Error::Other(format!("encryption key: {error}")))?;

    create_output_guard(out, overwrite).await?;
    save_encryption_key(&key, out).map_err(|source| Error::Io {
        path: out.display().to_string(),
        source,
    })?;

    Ok(EncryptionKeyOutput {
        tape_address: tape_key.address().to_string(),
        key_file: out.display().to_string(),
    })
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use serde_json::json;
    use tape_api::state::Tape;
    use tape_core::types::{EpochNumber, TapeNumber};
    use tape_privacy::keys::encryption_key::{EncryptionKey, ENCRYPTION_KEY_BYTES};
    use tape_sdk::keys::helpers::load_encryption_key;
    use tape_sdk::keys::tape_key::TapeKey;
    use tape_sdk::{SignatureScheme, SigningKey};

    use crate::config::CliConfig;
    use crate::output::OutputFormat;
    use crate::ui::console::Console;

    use super::*;

    const NAME: &[u8] = b"notes/a.txt";
    const CASSETTE_FILE: &str = "cassette.json";
    const KEY_FILE: &str = "tape.key";
    const OLD_CONTENT: &[u8] = b"an older file";

    fn scratch(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("tape-key-{name}-{}", std::process::id()));
        fs::create_dir_all(&root).expect("create scratch");

        root
    }

    /// Build a context whose active tape is a new cassette saved under `root`
    fn context(root: &Path, encryption_key_path: Option<PathBuf>) -> Context {
        let cassette_path = root.join(CASSETTE_FILE);
        cassette::save(
            &cassette::generate(SignatureScheme::Ed25519).expect("generate cassette"),
            &cassette_path,
        )
        .expect("save cassette");

        Context {
            rpc_endpoints: Vec::new(),
            gateway_url: None,
            payer: Ok(SigningKey::generate_ed25519().expect("generate payer")),
            payer_path: PathBuf::new(),
            config_path: PathBuf::new(),
            config: CliConfig::default(),
            active_cassette: Some(cassette_path),
            encryption_key_path,
            site_domain: String::new(),
            explorer_url: None,
            output: OutputFormat::Text,
            console: Console::detect(true),
            metrics: None,
        }
    }

    fn sample_tape() -> Tape {
        Tape {
            id: TapeNumber(1),
            flags: 0,
            rewind_count: 0,
            encryption_index: 0,
            ..Tape::snapshot(EpochNumber(0))
        }
    }

    fn stored_name(key: &TapeKey) -> String {
        cassette::derive_read_key(key, &sample_tape())
            .expect("read key")
            .encrypt_name(NAME)
            .expect("encrypt")
    }

    // with no key file given, a cassette that loads the written file encrypts as the cassette alone does
    #[tokio::test]
    async fn cassette_key() {
        let root = scratch("cassette");
        let ctx = context(&root, None);
        let cassette_path = root.join(CASSETTE_FILE);
        let out = root.join(KEY_FILE);

        run(&ctx, &out, false).await.expect("write the key file");
        let alone = cassette::load(&cassette_path).expect("load cassette");
        let keyed = cassette::load_with_key(&cassette_path, Some(&out)).expect("load the key file");

        assert_eq!(stored_name(&keyed), stored_name(&alone));
        fs::remove_dir_all(&root).expect("clean scratch");
    }

    // with a key file given, the written file loads back to that key
    #[tokio::test]
    async fn supplied_key() {
        let root = scratch("supplied");
        let supplied_file = root.join("supplied.key");
        let supplied = EncryptionKey::new([0x42; ENCRYPTION_KEY_BYTES]);
        save_encryption_key(&supplied, &supplied_file).expect("save the supplied key");
        let ctx = context(&root, Some(supplied_file));
        let out = root.join(KEY_FILE);

        run(&ctx, &out, false).await.expect("write the key file");
        let loaded = load_encryption_key(&out).expect("load the key file");

        assert_eq!(loaded.as_bytes(), supplied.as_bytes());
        fs::remove_dir_all(&root).expect("clean scratch");
    }

    // a file that is already there stays as it is until overwrite is asked for
    #[tokio::test]
    async fn existing_file() {
        let root = scratch("existing");
        let ctx = context(&root, None);
        let out = root.join(KEY_FILE);
        fs::write(&out, OLD_CONTENT).expect("write the older file");

        let refused = run(&ctx, &out, false).await;
        let kept = fs::read(&out).expect("read the kept file");
        let replaced = run(&ctx, &out, true).await;

        assert!(refused.is_err());
        assert_eq!(kept, OLD_CONTENT);
        assert!(replaced.is_ok());
        assert!(load_encryption_key(&out).is_ok());
        fs::remove_dir_all(&root).expect("clean scratch");
    }

    // the text output is the file's path, and the JSON output adds only the tape address
    #[tokio::test]
    async fn keyless_output() {
        let root = scratch("output");
        let ctx = context(&root, None);
        let out = root.join(KEY_FILE);
        let path = out.display().to_string();

        let output = run(&ctx, &out, false).await.expect("write the key file");
        let tape = cassette::load(&root.join(CASSETTE_FILE)).expect("load cassette").address();
        let json = serde_json::to_value(&output).expect("serialize the output");

        assert_eq!(output.key_file, path);
        assert_eq!(json, json!({ "tape_address": tape.to_string(), "key_file": path }));
        fs::remove_dir_all(&root).expect("clean scratch");
    }
}
