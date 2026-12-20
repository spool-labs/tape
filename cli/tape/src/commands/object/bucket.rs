//! Resolves the bucket a subcommand works on: the name check, its address, its read key,
//! its tape's flags, reader share discovery/scope selection, and the client that writes to it.

use std::path::Path;
use std::str::FromStr;

use tape_api::state::Tape;
use tape_core::tape::TapeFlags;
use tape_core::track::types::TrackFlags;
use tape_crypto::address::Address;
use tape_privacy::keys::read_key::ReadKey;
use tape_sdk::config::WriteOptions;
use tape_sdk::keys::tape_key::TapeKey;

use crate::cassette;
use crate::config;
use crate::context::{CliSdk, Context};
use crate::error::{Error, Result};
use crate::reader;

pub fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(Error::Invalid("object name must not be empty".into()));
    }
    Ok(())
}

/// Resolve the target bucket address from `--bucket <ADDR>`, `--tape <PATH_OR_ADDR>`, or the active tape.
pub fn resolve_bucket_address(
    ctx: &Context,
    bucket_flag: Option<&str>,
    tape_flag: Option<&Path>,
) -> Result<Address> {
    if let Some(bucket) = bucket_flag {
        return Address::from_str(bucket)
            .map_err(|e| Error::Invalid(format!("invalid --bucket address: {e}")));
    }
    if let Some(tape) = tape_flag {
        let expanded = config::expand(tape);
        if !expanded.exists() {
            if let Some(addr) = tape.to_str().and_then(|s| Address::from_str(s).ok()) {
                return Ok(addr);
            }
        }
        return Ok(cassette::load(&expanded)?.address());
    }
    let path = ctx.require_cassette(None)?;
    Ok(cassette::load(&path)?.address())
}

/// Fetch live on-chain `Tape` state and derive the owner's `ReadKey` at current `(id, rewind_count, encryption_index)`.
pub async fn derive_owner_read_key(
    sdk: &CliSdk,
    key: &TapeKey,
) -> Result<(Tape, ReadKey)> {
    let tape = sdk
        .get_tape(&key.address())
        .await
        .map_err(|e| Error::Sdk(format!("get_tape: {e}")))?;
    let read_key = cassette::derive_read_key(key, &tape)?;
    Ok((tape, read_key))
}

/// Discover and decrypt all active on-chain shares granted to this machine's reader key on `bucket`.
///
/// Returns `Ok(None)` when this machine has no reader key on disk yet or holds no active share on `bucket`.
pub async fn discover_reader_shares(
    ctx: &Context,
    bucket: &Address,
) -> Result<Option<(CliSdk, Vec<ReadKey>)>> {
    if !reader::default_path().exists() {
        return Ok(None);
    }
    let reader_kp = reader::load_with_default_scheme(ctx.default_key_scheme())?;
    let sdk = ctx.reader_sdk()?;
    let keys = sdk
        .decrypt_shares(bucket, &reader_kp)
        .await
        .map_err(|e| Error::Sdk(format!("decrypt_shares: {e}")))?;
    if keys.is_empty() {
        return Ok(None);
    }
    Ok(Some((sdk, keys)))
}

/// Report whether `key` covers reading or heading the plain object `name`.
pub fn read_key_covers_name(key: &ReadKey, name: &[u8]) -> bool {
    if key.is_owner() {
        return true;
    }
    let scope = key.plain_path();
    if !key.is_folder() {
        return name == scope;
    }
    name.strip_prefix(scope)
        .is_some_and(|rest| rest.starts_with(b"/"))
}

/// Pick the most specific `ReadKey` covering the plain object `name`.
pub fn select_read_key_for_name<'a>(keys: &'a [ReadKey], name: &[u8]) -> Option<&'a ReadKey> {
    keys.iter()
        .filter(|key| read_key_covers_name(key, name))
        .max_by_key(|key| (!key.is_folder(), key.plain_path().len()))
}

/// Report whether `key` directly covers a listing rooted at `prefix`.
pub fn read_key_covers_prefix(key: &ReadKey, prefix: &[u8]) -> bool {
    if key.is_owner() {
        return true;
    }
    let scope = key.plain_path();
    if !key.is_folder() {
        let stripped = prefix.strip_suffix(b"/").unwrap_or(prefix);
        return !stripped.is_empty() && stripped == scope;
    }
    prefix
        .strip_prefix(scope)
        .is_some_and(|rest| rest.starts_with(b"/"))
}

/// Pick the most specific `ReadKey` directly covering a listing at `prefix`.
pub fn select_read_key_for_prefix<'a>(keys: &'a [ReadKey], prefix: &[u8]) -> Option<&'a ReadKey> {
    keys.iter()
        .filter(|key| read_key_covers_prefix(key, prefix))
        .max_by_key(|key| (!key.is_folder(), key.plain_path().len()))
}

/// Default listing prefix for a `ReadKey`: `""` for whole tape, `"<path>/"` for a folder, `"<path>"` for a single file.
pub fn scope_list_prefix(key: &ReadKey) -> String {
    let path = key.plain_path();
    if path.is_empty() {
        return String::new();
    }
    let base = String::from_utf8_lossy(path);
    if key.is_folder() {
        format!("{base}/")
    } else {
        base.into_owned()
    }
}

/// Select non-redundant `ReadKey`s whose scopes fall under `prefix` (all non-redundant scopes when `prefix` is empty).
///
/// If a reader holds both a parent folder share (e.g. `photos/`) and a child share (`photos/2024/` or `photos/a.jpg`),
/// the child share is omitted so callers never list or duplicate the same entries twice.
pub fn select_read_keys_under_prefix<'a>(keys: &'a [ReadKey], prefix: &[u8]) -> Vec<&'a ReadKey> {
    let mut matching: Vec<&'a ReadKey> = keys
        .iter()
        .filter(|key| {
            let scope = scope_list_prefix(key);
            prefix.is_empty() || scope.as_bytes().starts_with(prefix)
        })
        .collect();
    // Place shallower folders before deeper folders and files so parent scopes are kept first.
    matching.sort_by(|a, b| {
        a.plain_path()
            .len()
            .cmp(&b.plain_path().len())
            .then_with(|| (!a.is_folder()).cmp(&(!b.is_folder())))
            .then_with(|| a.plain_path().cmp(b.plain_path()))
    });

    let mut kept: Vec<&'a ReadKey> = Vec::with_capacity(matching.len());
    for candidate in matching {
        let covered = kept.iter().any(|parent| {
            if !parent.is_folder() {
                return !candidate.is_folder() && parent.plain_path() == candidate.plain_path();
            }
            if parent.plain_path().is_empty() {
                return true;
            }
            if candidate.is_folder() && parent.plain_path() == candidate.plain_path() {
                return true;
            }
            read_key_covers_name(parent, candidate.plain_path())
        });
        if !covered {
            kept.push(candidate);
        }
    }

    kept
}

/// Resolve the tape keypair and build a write-configured SDK client.
///
/// The tape's flags are read once, and a private tape makes every write
/// private. `is_public` says the command was passed `--public`, which a
/// private tape refuses.
pub async fn write_client(
    ctx: &Context,
    tape: Option<&Path>,
    options: WriteOptions,
    is_public: bool,
) -> Result<(TapeKey, CliSdk)> {
    let path = ctx.require_cassette(tape)?;
    let key = ctx.load_cassette(&path)?;
    let sdk = ctx.sdk()?;
    let tape_flags = get_tape_flags(&sdk, &key.address()).await?;
    let flags = add_tape_flags(options.flags, tape_flags, is_public)?;
    let sdk = sdk.with_write_options(WriteOptions { flags, ..options });
    Ok((key, sdk))
}

/// Add the private flag to a command's writes when its tape is private
///
/// A private tape makes every track private, so a command that was passed
/// `--public` is refused there before it writes anything.
pub fn add_tape_flags(flags: u64, tape_flags: u64, is_public: bool) -> Result<u64> {
    if !TapeFlags::is_private(tape_flags) {
        return Ok(flags);
    }
    if is_public {
        return Err(Error::PublicOnPrivateTape);
    }

    Ok(flags | TrackFlags::PRIVATE)
}

/// Report whether a tape is private, so a bare name on it goes straight to the private call
///
/// On any other tape a bare name goes to the public call first, and to the
/// private one when the public call reports not found.
pub async fn is_private_tape(sdk: &CliSdk, tape: &Address) -> Result<bool> {
    let flags = get_tape_flags(sdk, tape).await?;

    Ok(TapeFlags::is_private(flags))
}

/// Fetch the flags of the tape a command works on
async fn get_tape_flags(sdk: &CliSdk, tape: &Address) -> Result<u64> {
    let tape = sdk
        .get_tape(tape)
        .await
        .map_err(|e| Error::Sdk(format!("get_tape: {e}")))?;
    Ok(tape.flags)
}

#[cfg(test)]
mod tests {
    use tape_crypto::hash::hash;
    use tape_privacy::keys::encryption_key::{EncryptionKey, ENCRYPTION_KEY_BYTES};
    use tape_privacy::share::keyring::{
        build_keyring, decrypt_keyring_as_reader, encrypt_scope, ReaderEncryptionKey,
    };
    use tape_sdk::SigningKey;

    use super::*;

    fn make_reader_key(
        owner: &SigningKey,
        enc: &EncryptionKey,
        tape: Address,
        reader: &SigningKey,
        path: &[u8],
        is_folder: bool,
    ) -> ReadKey {
        let names_top = enc.names_top_key(&tape).expect("names top");
        let (_, _, scope_hash) = encrypt_scope(&names_top, path, is_folder).expect("scope");
        let bytes = build_keyring(
            owner,
            enc,
            tape,
            1,
            0,
            0,
            path,
            is_folder,
            &[ReaderEncryptionKey::from_signing_key(reader)],
        )
        .expect("build keyring");
        let decrypted = decrypt_keyring_as_reader(
            &bytes,
            reader,
            tape,
            1,
            0,
            0,
            scope_hash,
            owner.address(),
            Address::default(),
        )
        .expect("decrypt keyring");
        assert_eq!(hash(decrypted.encrypted_scope().as_bytes()), scope_hash);
        decrypted
    }

    /// The flags a write with no `--public` gets on a tape
    fn added(flags: u64, tape_flags: u64) -> u64 {
        add_tape_flags(flags, tape_flags, false).expect("a write with no --public")
    }

    // a write to a private tape gets the private flag, and one to any other tape keeps its flags
    #[test]
    fn tape_flags() {
        let both = TrackFlags::PRIVATE | TrackFlags::IMMUTABLE;

        assert_eq!(added(TrackFlags::NONE, TapeFlags::PRIVATE), TrackFlags::PRIVATE);
        assert_eq!(added(TrackFlags::IMMUTABLE, TapeFlags::PRIVATE), both);
        assert_eq!(added(TrackFlags::NONE, TapeFlags::NONE), TrackFlags::NONE);
        assert_eq!(added(TrackFlags::PRIVATE, TapeFlags::NONE), TrackFlags::PRIVATE);
        assert_eq!(added(TrackFlags::NONE, TapeFlags::IMMUTABLE), TrackFlags::NONE);
    }

    // --public is refused on a private tape, and writes a public track on any other tape
    #[test]
    fn public_refused() {
        let private_tape = TapeFlags::PRIVATE | TapeFlags::IMMUTABLE;

        let refused = add_tape_flags(TrackFlags::NONE, TapeFlags::PRIVATE, true);
        let refused_immutable = add_tape_flags(TrackFlags::IMMUTABLE, private_tape, true);
        let public = add_tape_flags(TrackFlags::NONE, TapeFlags::IMMUTABLE, true);

        assert!(matches!(refused, Err(Error::PublicOnPrivateTape)));
        assert!(matches!(refused_immutable, Err(Error::PublicOnPrivateTape)));
        assert!(matches!(public, Ok(TrackFlags::NONE)));
    }

    // reader scope selection picks exact/deepest covering key for names and prefixes
    #[test]
    fn reader_scope_selection() {
        let owner = SigningKey::generate_ed25519().expect("owner");
        let reader = SigningKey::generate_ed25519().expect("reader");
        let enc = EncryptionKey::new([0x33; ENCRYPTION_KEY_BYTES]);
        let tape = owner.address();

        let photos = make_reader_key(&owner, &enc, tape, &reader, b"photos/", true);
        let photos_2024 = make_reader_key(&owner, &enc, tape, &reader, b"photos/2024/", true);
        let note = make_reader_key(&owner, &enc, tape, &reader, b"notes.txt", false);
        let exact_photo = make_reader_key(&owner, &enc, tape, &reader, b"photos/2024/a.jpg", false);
        let keys = vec![photos, photos_2024, note, exact_photo];

        // Exact file match beats folder shares; deeper folder beats shallower folder.
        let picked_exact = select_read_key_for_name(&keys, b"photos/2024/a.jpg").expect("exact");
        assert!(!picked_exact.is_folder());
        assert_eq!(picked_exact.plain_path(), b"photos/2024/a.jpg");

        let picked_2024 = select_read_key_for_name(&keys, b"photos/2024/b.jpg").expect("2024");
        assert!(picked_2024.is_folder());
        assert_eq!(picked_2024.plain_path(), b"photos/2024");

        let picked_photos = select_read_key_for_name(&keys, b"photos/root.jpg").expect("photos");
        assert_eq!(picked_photos.plain_path(), b"photos");

        let picked_note = select_read_key_for_name(&keys, b"notes.txt").expect("note");
        assert!(!picked_note.is_folder());

        // Sibling prefix or folder name without slash is NOT covered.
        assert!(select_read_key_for_name(&keys, b"photosets/a.jpg").is_none());
        assert!(select_read_key_for_name(&keys, b"photos").is_none());
        assert!(select_read_key_for_name(&keys, b"notes.txt/child").is_none());

        // Prefix selection for `ls`
        let prefix_photos = select_read_key_for_prefix(&keys, b"photos/").expect("photos/");
        assert_eq!(prefix_photos.plain_path(), b"photos");
        let prefix_sub = select_read_key_for_prefix(&keys, b"photos/2024/a").expect("sub");
        assert_eq!(prefix_sub.plain_path(), b"photos/2024");
        let prefix_note = select_read_key_for_prefix(&keys, b"notes.txt").expect("notes.txt");
        assert_eq!(prefix_note.plain_path(), b"notes.txt");
        assert!(select_read_key_for_prefix(&keys, b"taxes/").is_none());

        // Non-redundant scope pruning for multi-scope `ls`
        let root_scopes = select_read_keys_under_prefix(&keys, b"");
        let labels: Vec<String> = root_scopes.into_iter().map(scope_list_prefix).collect();
        assert_eq!(labels, ["photos/", "notes.txt"]);
    }

    // descendant scopes under a requested prefix are selected without duplicates
    #[test]
    fn descendant_scopes_under_prefix() {
        let owner = SigningKey::generate_ml_dsa_44().expect("owner");
        let reader = SigningKey::generate_ml_dsa_44().expect("reader");
        let enc = EncryptionKey::new([0x44; ENCRYPTION_KEY_BYTES]);
        let tape = owner.address();

        let sub1 = make_reader_key(&owner, &enc, tape, &reader, b"work/2024/", true);
        let sub2 = make_reader_key(&owner, &enc, tape, &reader, b"work/readme.md", false);
        let other = make_reader_key(&owner, &enc, tape, &reader, b"personal/", true);
        let keys = vec![sub1, sub2, other];

        assert!(select_read_key_for_prefix(&keys, b"work/").is_none());
        let under_work: Vec<String> = select_read_keys_under_prefix(&keys, b"work/")
            .into_iter()
            .map(scope_list_prefix)
            .collect();
        assert_eq!(under_work, ["work/2024/", "work/readme.md"]);
    }
}
