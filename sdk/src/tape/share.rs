//! On-chain permissions and signed encrypted keyring tracks.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, Instant};

use futures::stream::{FuturesUnordered, StreamExt};
use solana_instruction::Instruction;
use tracing::{debug, warn};

use tape_api::compute::{CLOSE_PERMISSION_CU, ROTATE_TAPE_KEY_CU};
use tape_api::instruction::{
    build_close_permission_ix, build_create_permission_ix, build_rotate_tape_key_ix,
};
use tape_api::program::tapedrive::{self, permission_pda, TrackAddress};
use tape_api::state::{Permission, Tape};
use tape_core::share::{keyring_key_hash, FOLDER_END};
use tape_core::track::data::KeyInput;
use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags};
use tape_core::types::{unix_now, StorageUnits, TapeNumber, TrackNumber};
use crate::stream::manifest::MAX_TRACKS_PER_TAPE;
use tape_crypto::address::Address;
use tape_crypto::hash::Hash;
use tape_crypto::{Signer, SigningKey};
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::encryption_key::EncryptionKey;
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::share::errors::ShareError;
use tape_privacy::share::keyring::{
    build_keyring, decrypt_keyring_as_owner, decrypt_keyring_as_reader, encrypt_scope,
    KeyringHeader, ReaderEncryptionKey,
};
use tape_protocol::api::{
    with_read_auth, ApiError, FindTrackVersion, ListSharesByReaderReq, ListSharesByTapeReq,
    ReadAuth, ShareListItem,
};
use tape_protocol::Api;
use tape_rpc::{Rpc, RpcError};
use tape_rpc_client::TxVersion;

use crate::bootstrap::counts_against_peer;
use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::metrics::Operation;
use crate::utils::fits_wire_size;
use crate::tape::reader::{
    fetch_verified_readers, validate_reader, MAX_ACCOUNTS_PER_CALL,
};
use crate::tapedrive::Tapedrive;
use crate::track::resume::load_verified_tracks;
use crate::track::write::write_key_input_track;
use crate::track::{queryable_peers, ReadRole};

/// Minimum peer fan-out when listing shares so no single rogue node can omit grants.
const MIN_SHARE_FAN_OUT: usize = 3;

/// Maximum `ClosePermission` instructions packed into a single transaction.
const MAX_CLOSES_PER_TX: usize = 16;

/// Verified on-chain share grant for one reader on one file or folder scope of a tape.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShareInfo {
    pub address: Address,
    pub tape: Address,
    pub tape_number: TapeNumber,
    pub tape_rewind_count: u64,
    pub reader: Address,
    pub key_hash: Hash,
    pub signer: Address,
    pub rent_payer: Address,
    pub expiry: i64,
}

impl ShareInfo {
    fn from_onchain(address: Address, share: &Permission) -> Self {
        Self {
            address,
            tape: share.tape,
            tape_number: share.tape_number,
            tape_rewind_count: share.tape_rewind_count,
            reader: share.reader,
            key_hash: share.key_hash,
            signer: share.signer,
            rent_payer: share.rent_payer,
            expiry: share.expiry,
        }
    }
}

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Share a named file (`b"notes.txt"`) or folder (`b"photos/"`) with `reader` for `ttl`.
    ///
    /// Executes Solana first, then Tapedrive, then best-effort cleanup:
    /// 1. Creates the on-chain `Permission` PDA (atomically closing any existing PDA at the same
    ///    address first and refunding its original `rent_payer`).
    /// 2. Builds, signs, and writes the updated `KeyKind::Share` keyring track at
    ///    the tape's current `encryption_index` containing all active readers for this scope.
    /// 3. On mutable tapes, best-effort deletes the previous keyring track for this scope and
    ///    `encryption_index`.
    pub async fn share(
        &self,
        operator: &impl TapeOperator,
        path: &[u8],
        reader: Address,
        ttl: Duration,
    ) -> Result<ShareInfo, TapedriveError> {
        let payer = self.payer()?;
        let encryption_key = operator
            .encryption_key()?
            .ok_or(PrivacyError::MissingKey)?;
        let reader_addr = validate_reader_address(reader)?;
        let ttl_secs = validate_ttl(ttl)?;

        let tape_addr = operator.address();
        let (normalized_path, is_folder, scope_hash) =
            parse_and_encrypt_scope(&encryption_key, &tape_addr, path)?;

        // Fail closed before creating any Permission PDA if the target reader has not registered
        // a valid hybrid Reader PDA on-chain.
        let (target_rk, target_key) = self
            .get_reader(&reader_addr)
            .await?
            .ok_or(TapedriveError::ReaderNotRegistered(reader_addr))?;
        let target_reader_key = validate_reader(reader_addr, &target_rk, &target_key)?;

        let auth = ReadAuth::issue_default(operator.signing_key(), tape_addr);
        with_read_auth(Some(auth), async {
            let tape = self.get_tape(&tape_addr).await?;
            let encryption_index = to_encryption_index(tape.encryption_index)?;

            // Discover existing active readers for this scope (from peer share listings and any
            // existing keyring track) and verify every candidate PDA directly against Solana.
            let mut candidate_readers: HashSet<Address> = HashSet::new();
            for item in fan_out_shares_by_tape(self, tape_addr).await? {
                if item.tape == tape_addr && item.key_hash == scope_hash {
                    candidate_readers.insert(item.reader);
                }
            }

            let target_keyring_hash = keyring_key_hash(scope_hash, encryption_index);
            let prev_track = match self
                .find_track(
                    &tape_addr,
                    target_keyring_hash,
                    KeyKind::Share,
                    FindTrackVersion::Latest,
                )
                .await
            {
                Ok(track) => {
                    if let Ok(bytes) = self
                        .read_known(&track.address(), track, Operation::ReadTrack, ReadRole::Lone)
                        .await
                    {
                        if let Ok(info) = decrypt_keyring_as_owner(
                            &bytes,
                            &encryption_key,
                            tape_addr,
                            tape.id.as_u64(),
                            tape.rewind_count,
                        ) {
                            if info.encryption_index == encryption_index
                                && info.scope_hash == scope_hash
                            {
                                candidate_readers.extend(info.readers);
                            }
                        }
                    }
                    Some(track)
                }
                Err(TapedriveError::NotFound) => None,
                Err(error) => return Err(error),
            };

            let candidates: Vec<(Address, Address, Hash)> = candidate_readers
                .into_iter()
                .map(|r| (tape_addr, r, scope_hash))
                .collect();
            let now = unix_now();
            let verified_existing = fetch_verified_shares(self, &candidates).await?;

            // Step 1 (Solana first): close any existing PDA at `(tape, reader, scope_hash)` and
            // create the new immutable Permission PDA atomically.
            let (share_address, _) = permission_pda(tape_addr, reader, scope_hash);
            let payer_addr = payer.address();
            let signer_addr = operator.authority();

            let mut ixs = Vec::with_capacity(2);
            if let Some(existing) = fetch_optional_permission(self, share_address).await? {
                ixs.push(build_close_permission_ix(
                    payer_addr,
                    signer_addr,
                    tape_addr,
                    share_address,
                    existing.rent_payer,
                ));
            }

            let expiry = unix_now().saturating_add(ttl_secs);
            ixs.push(build_create_permission_ix(
                payer_addr,
                signer_addr,
                tape_addr,
                reader,
                scope_hash,
                expiry,
            ));

            self.rpc()
                .send_instructions_with_signers(payer, ixs, &[operator.signing_key()])
                .await?;

            let created = Permission {
                tape: tape_addr,
                tape_number: tape.id,
                tape_rewind_count: tape.rewind_count,
                reader,
                key_hash: scope_hash,
                signer: signer_addr,
                rent_payer: payer_addr,
                expiry,
            };

            // Step 2 (Tapedrive second): build and write the updated keyring track.
            let active_readers = resolve_share_keyring_readers(
                self,
                &verified_existing,
                tape_addr,
                scope_hash,
                &created,
                now,
                reader,
                target_reader_key,
            )
            .await?;

            let keyring_bytes = build_keyring(
                operator.signing_key(),
                &encryption_key,
                tape_addr,
                created.tape_number.as_u64(),
                created.tape_rewind_count,
                encryption_index,
                &normalized_path,
                is_folder,
                &active_readers,
            )
            .map_err(PrivacyError::Share)?;

            write_key_input_track(
                self,
                operator,
                KeyInput::Share(target_keyring_hash),
                &keyring_bytes,
                None,
                TrackFlags::PRIVATE,
            )
            .await?;

            // Step 3 (Cleanup, mutable tapes only): best-effort delete previous keyring track.
            if !tape.is_immutable() {
                if let Some(prev) = prev_track {
                    if !prev.is_immutable() {
                        if let Err(error) = self.delete_as(operator, prev.address()).await {
                            debug!(
                                %error,
                                track = %prev.address(),
                                "best-effort delete of previous keyring track failed"
                            );
                        }
                    }
                }
            }

            Ok(ShareInfo::from_onchain(share_address, &created))
        })
        .await
    }

    /// Revoke `reader`'s access to `path` using Prepare -> Commit -> Cleanup.
    ///
    /// - If the `Permission` PDA is already stale (from an earlier rewind/renew/tape incarnation),
    ///   closes the PDA without rotating `encryption_index`.
    /// - Otherwise, prepares new `K_next` keyrings at `encryption_index + 1` for every surviving
    ///   active scope on the tape before atomically closing the target `Permission` PDA and rotating
    ///   `Tape.encryption_index` on Solana. On mutable tapes, best-effort deletes old `K_curr` tracks.
    pub async fn unshare(
        &self,
        operator: &impl TapeOperator,
        path: &[u8],
        reader: Address,
    ) -> Result<(), TapedriveError> {
        let payer = self.payer()?;
        let encryption_key = operator
            .encryption_key()?
            .ok_or(PrivacyError::MissingKey)?;

        let tape_addr = operator.address();
        let (normalized_path, is_folder, target_scope_hash) =
            parse_and_encrypt_scope(&encryption_key, &tape_addr, path)?;

        let (target_addr, _) = permission_pda(tape_addr, reader, target_scope_hash);
        let target_share = fetch_optional_permission(self, target_addr)
            .await?
            .ok_or(TapedriveError::NotFound)?;

        let tape = self.get_tape(&tape_addr).await?;
        let payer_addr = payer.address();
        let signer_addr = operator.authority();

        // Stale PDAs from an earlier tape incarnation already have rotated object encryption keys;
        // close them cleanly without bumping `encryption_index`.
        if target_share.tape_number != tape.id
            || target_share.tape_rewind_count != tape.rewind_count
        {
            let ix = build_close_permission_ix(
                payer_addr,
                signer_addr,
                tape_addr,
                target_addr,
                target_share.rent_payer,
            );
            self.rpc()
                .send_instructions_with_signers(payer, vec![ix], &[operator.signing_key()])
                .await?;
            return Ok(());
        }

        // Discover all active shares and scopes without trusting a single node.
        let auth = ReadAuth::issue_default(operator.signing_key(), tape_addr);
        with_read_auth(Some(auth), async {
            let mut discovered = discover_tape_shares(self, &encryption_key, tape_addr).await?;
            discovered
                .scopes
                .entry(target_scope_hash)
                .or_insert_with(|| ScopeMeta {
                    plain_path: normalized_path,
                    is_folder,
                });

            let current_index = to_encryption_index(discovered.tape.encryption_index)?;
            let next_index = current_index.checked_add(1).ok_or_else(|| {
                TapedriveError::InvalidArgument("tape encryption_index reached u16::MAX".into())
            })?;

            // Prepare: group remaining active readers by scope, excluding the revoked share,
            // batch-fetch their verified on-chain Reader PDAs, and build all `K_next` keyring
            // payloads in memory so capacity can be checked before touching Solana.
            let surviving_by_scope =
                resolve_unshare_keyring_readers(self, &discovered.active_shares, target_addr)
                    .await?;

            let mut planned_keyrings: Vec<(Hash, Vec<u8>)> = Vec::new();
            for (scope_hash, readers) in surviving_by_scope {
                let Some(meta) = discovered
                    .scopes
                    .get(&scope_hash)
                    .or_else(|| discovered.fallback_scopes.get(&scope_hash))
                else {
                    debug!(
                        tape = %tape_addr,
                        scope = %scope_hash,
                        "unshare: skipping orphaned permission scope with no keyring metadata"
                    );
                    continue;
                };
                let keyring_bytes = build_keyring(
                    operator.signing_key(),
                    &encryption_key,
                    tape_addr,
                    discovered.tape.id.as_u64(),
                    discovered.tape.rewind_count,
                    next_index,
                    &meta.plain_path,
                    meta.is_folder,
                    &readers,
                )
                .map_err(PrivacyError::Share)?;
                planned_keyrings.push((keyring_key_hash(scope_hash, next_index), keyring_bytes));
            }

            preflight_keyring_writes(&discovered.tape, &planned_keyrings)?;

            // Commit FIRST: ClosePermission + CAS RotateTapeKey in one atomic Solana transaction.
            // Rotating before writing `K_next` guarantees a failed or racing unshare never leaks
            // future key material for an unrotated index.
            let ixs = vec![
                build_close_permission_ix(
                    payer_addr,
                    signer_addr,
                    tape_addr,
                    target_addr,
                    target_share.rent_payer,
                ),
                build_rotate_tape_key_ix(
                    payer_addr,
                    signer_addr,
                    tape_addr,
                    u64::from(current_index),
                ),
            ];
            self.rpc()
                .send_instructions_with_signers(payer, ixs, &[operator.signing_key()])
                .await?;

            // Publish `K_next` at `index + 1` for every surviving scope. If a write fails after
            // Solana rotated, the revoked reader is already locked out and the owner can finish
            // publishing missing keyrings via `sync_keyrings`.
            for (key_hash, keyring_bytes) in planned_keyrings {
                write_key_input_track(
                    self,
                    operator,
                    KeyInput::Share(key_hash),
                    &keyring_bytes,
                    None,
                    TrackFlags::PRIVATE,
                )
                .await?;
            }

            // Cleanup (mutable tapes only): best-effort delete old K_curr tracks.
            cleanup_keyring_tracks(self, operator, &discovered.tape, &discovered.curr_keyring_tracks)
                .await;

            Ok(())
        })
        .await
    }

    /// Publish any missing keyring tracks at the tape's current `encryption_index`
    /// for active scopes with surviving readers.
    ///
    /// Idempotent recovery companion to `unshare`: if `unshare` rotated the tape key
    /// on Solana and then failed while uploading `K_next` (for example due to a transient
    /// network failure or raced `NoSpace`), calling `sync_keyrings` after resolving the
    /// issue writes the missing current-index keyrings without rotating again.
    pub async fn sync_keyrings(
        &self,
        operator: &impl TapeOperator,
    ) -> Result<(), TapedriveError> {
        let _payer = self.payer()?;
        let encryption_key = operator
            .encryption_key()?
            .ok_or(PrivacyError::MissingKey)?;

        let tape_addr = operator.address();
        let auth = ReadAuth::issue_default(operator.signing_key(), tape_addr);
        with_read_auth(Some(auth), async {
            let discovered = discover_tape_shares(self, &encryption_key, tape_addr).await?;
            let current_index = to_encryption_index(discovered.tape.encryption_index)?;

            let active_by_scope = resolve_unshare_keyring_readers(
                self,
                &discovered.active_shares,
                Address::default(),
            )
            .await?;

            let mut planned_keyrings: Vec<(Hash, Vec<u8>)> = Vec::new();
            for (scope_hash, readers) in active_by_scope {
                if discovered.scopes.contains_key(&scope_hash) {
                    continue;
                }
                let Some(meta) = discovered.fallback_scopes.get(&scope_hash) else {
                    warn!(
                        tape = %tape_addr,
                        scope = %scope_hash,
                        "sync_keyrings: skipping active scope with no recoverable keyring metadata"
                    );
                    continue;
                };
                let keyring_bytes = build_keyring(
                    operator.signing_key(),
                    &encryption_key,
                    tape_addr,
                    discovered.tape.id.as_u64(),
                    discovered.tape.rewind_count,
                    current_index,
                    &meta.plain_path,
                    meta.is_folder,
                    &readers,
                )
                .map_err(PrivacyError::Share)?;
                planned_keyrings.push((
                    keyring_key_hash(scope_hash, current_index),
                    keyring_bytes,
                ));
            }

            preflight_keyring_writes(&discovered.tape, &planned_keyrings)?;

            for (key_hash, keyring_bytes) in planned_keyrings {
                write_key_input_track(
                    self,
                    operator,
                    KeyInput::Share(key_hash),
                    &keyring_bytes,
                    None,
                    TrackFlags::PRIVATE,
                )
                .await?;
            }

            Ok(())
        })
        .await
    }

    /// Revoke all shares on the operator's tape and rotate `Tape.encryption_index`.
    ///
    /// Discovers all shares via multi-peer fan-out, Merkle-verified `KeyKind::Share` tracks,
    /// and Solana `getMultipleAccounts`, closes every `Permission` PDA (putting `RotateTapeKey` in the
    /// first transaction when any share belongs to the current tape incarnation), and on mutable
    /// tapes best-effort deletes old keyring tracks.
    pub async fn unshare_all(
        &self,
        operator: &impl TapeOperator,
    ) -> Result<(), TapedriveError> {
        let payer = self.payer()?;
        let encryption_key = operator
            .encryption_key()?
            .ok_or(PrivacyError::MissingKey)?;

        let tape_addr = operator.address();
        let auth = ReadAuth::issue_default(operator.signing_key(), tape_addr);
        with_read_auth(Some(auth), async {
            let discovered = discover_tape_shares(self, &encryption_key, tape_addr).await?;

            let mut shares_to_close: Vec<(Address, Permission)> = Vec::new();
            let mut seen = HashSet::new();
            for (addr, share) in discovered
                .active_shares
                .iter()
                .chain(discovered.stale_shares.iter())
            {
                if seen.insert(*addr) {
                    shares_to_close.push((*addr, *share));
                }
            }

            let needs_rotate = shares_to_close.iter().any(|(_, s)| {
                s.tape_number == discovered.tape.id
                    && s.tape_rewind_count == discovered.tape.rewind_count
            });

            let current_index = if needs_rotate {
                let current_index = to_encryption_index(discovered.tape.encryption_index)?;
                current_index.checked_add(1).ok_or_else(|| {
                    TapedriveError::InvalidArgument("tape encryption_index reached u16::MAX".into())
                })?;
                Some(current_index)
            } else {
                None
            };

            let payer_addr = payer.address();
            let signer_addr = operator.authority();

            if !shares_to_close.is_empty() {
                let close_ixs: Vec<Instruction> = shares_to_close
                    .iter()
                    .map(|(addr, share)| {
                        build_close_permission_ix(
                            payer_addr,
                            signer_addr,
                            tape_addr,
                            *addr,
                            share.rent_payer,
                        )
                    })
                    .collect();
                let rotate_ix = current_index.map(|idx| {
                    build_rotate_tape_key_ix(payer_addr, signer_addr, tape_addr, u64::from(idx))
                });
                let batches = pack_close_batches(
                    payer,
                    operator.signing_key(),
                    close_ixs,
                    rotate_ix,
                    self.rpc().tx_version(),
                )?;

                for batch in batches {
                    self.rpc()
                        .send_instructions_with_signers(payer, batch, &[operator.signing_key()])
                        .await?;
                }
            }

            cleanup_keyring_tracks(self, operator, &discovered.tape, &discovered.curr_keyring_tracks)
                .await;

            Ok(())
        })
        .await
    }

    /// List all active, unexpired, Solana-verified shares on `tape`.
    pub async fn list_shared(&self, tape: &Address) -> Result<Vec<ShareInfo>, TapedriveError> {
        let tape_account = self.get_tape(tape).await?;
        let items = fan_out_shares_by_tape(self, *tape).await?;

        let mut seen = HashSet::new();
        let mut candidates = Vec::new();
        for item in items {
            if item.tape == *tape && seen.insert((item.reader, item.key_hash)) {
                candidates.push((*tape, item.reader, item.key_hash));
            }
        }

        let now = unix_now();
        let verified = fetch_verified_shares(self, &candidates).await?;
        let mut out: Vec<ShareInfo> = verified
            .into_iter()
            .filter(|(_, share)| {
                share.tape == *tape
                    && share.is_active(tape_account.id, tape_account.rewind_count, now)
                    && share.is_signer_active(tape_account.authority, tape_account.delegate)
            })
            .map(|(addr, share)| ShareInfo::from_onchain(addr, &share))
            .collect();
        out.sort_by_key(|s| (s.key_hash.0, s.reader.to_bytes()));

        Ok(out)
    }

    /// List all active, unexpired, Solana-verified shares granted to `reader` across tapes.
    pub async fn list_shared_with(
        &self,
        reader: &Address,
    ) -> Result<Vec<ShareInfo>, TapedriveError> {
        let items = fan_out_shares_by_reader(self, *reader).await?;

        let mut seen = HashSet::new();
        let mut candidates = Vec::new();
        for item in items {
            if item.reader == *reader && seen.insert((item.tape, item.key_hash)) {
                candidates.push((item.tape, *reader, item.key_hash));
            }
        }

        let verified_shares: Vec<(Address, Permission)> = fetch_verified_shares(self, &candidates)
            .await?
            .into_iter()
            .filter(|(_, share)| share.reader == *reader)
            .collect();
        if verified_shares.is_empty() {
            return Ok(Vec::new());
        }

        let unique_tapes: Vec<Address> = {
            let mut set = HashSet::new();
            verified_shares
                .iter()
                .filter_map(|(_, s)| set.insert(s.tape).then_some(s.tape))
                .collect()
        };
        let tapes = fetch_verified_tapes(self, &unique_tapes).await?;

        let now = unix_now();
        let mut out: Vec<ShareInfo> = verified_shares
            .into_iter()
            .filter_map(|(addr, share)| {
                let tape = tapes.get(&share.tape)?;
                (share.is_active(tape.id, tape.rewind_count, now)
                    && share.is_signer_active(tape.authority, tape.delegate))
                    .then(|| ShareInfo::from_onchain(addr, &share))
            })
            .collect();
        out.sort_by_key(|s| (s.tape.to_bytes(), s.key_hash.0));

        Ok(out)
    }

    /// Decrypt a single share grant as `reader`, performing zero-node-trust verification against
    /// the live on-chain `Tape` account and the signed keyring track.
    pub async fn decrypt_share(
        &self,
        share: &ShareInfo,
        reader: &SigningKey,
    ) -> Result<ReadKey, TapedriveError> {
        if share.reader != reader.address() {
            return Err(TapedriveError::InvalidArgument(
                "share belongs to another reader".into(),
            ));
        }

        let tape = self.get_tape(&share.tape).await?;
        decrypt_share_with_tape(self, &tape, share, reader).await
    }

    /// Discover and decrypt all active, verified shares for `reader` on `tape`.
    pub async fn decrypt_shares(
        &self,
        tape: &Address,
        reader: &SigningKey,
    ) -> Result<Vec<ReadKey>, TapedriveError> {
        let reader_addr = reader.address();
        let shares: Vec<ShareInfo> = self
            .list_shared_with(&reader_addr)
            .await?
            .into_iter()
            .filter(|share| share.tape == *tape)
            .collect();
        if shares.is_empty() {
            return Ok(Vec::new());
        }

        let tape_account = self.get_tape(tape).await?;
        let mut keys = Vec::with_capacity(shares.len());
        for share in &shares {
            match decrypt_share_with_tape(self, &tape_account, share, reader).await {
                Ok(read_key) => keys.push(read_key),
                Err(
                    err @ (TapedriveError::NotFound
                    | TapedriveError::Privacy(PrivacyError::Share(ShareError::ReaderNotFound))),
                ) => {
                    debug!(
                        tape = %tape,
                        scope = %share.key_hash,
                        error = %err,
                        "decrypt_shares: skipping orphaned or excluded share"
                    );
                }
                Err(err) => return Err(err),
            }
        }

        Ok(keys)
    }
}

struct ScopeMeta {
    plain_path: Vec<u8>,
    is_folder: bool,
}

struct DiscoveredTapeShares {
    tape: Tape,
    active_shares: Vec<(Address, Permission)>,
    stale_shares: Vec<(Address, Permission)>,
    scopes: HashMap<Hash, ScopeMeta>,
    fallback_scopes: HashMap<Hash, ScopeMeta>,
    curr_keyring_tracks: Vec<CompressedTrack>,
}

/// Preflight check that `tape` has enough remaining capacity and track slots for `keyrings`
/// before committing a rotation transaction on Solana.
fn preflight_keyring_writes(
    tape: &Tape,
    keyrings: &[(Hash, Vec<u8>)],
) -> Result<(), TapedriveError> {
    if keyrings.is_empty() {
        return Ok(());
    }
    let mut need = StorageUnits::from_bytes(0);
    for (_, bytes) in keyrings {
        need = need
            .checked_add(StorageUnits::from_bytes(bytes.len() as u64))
            .ok_or_else(|| TapedriveError::InvalidArgument("keyring batch size overflow".into()))?;
    }
    let available = tape.capacity.saturating_sub(tape.used);
    if need > available {
        return Err(TapedriveError::InsufficientCapacity { need, available });
    }
    let used_tracks = TrackNumber(tape.tracks.tree.next_index);
    let available_tracks = TrackNumber(MAX_TRACKS_PER_TAPE).saturating_sub(used_tracks);
    let tracks_needed = TrackNumber(keyrings.len() as u64);
    if tracks_needed > available_tracks {
        return Err(TapedriveError::InsufficientCapacity { need, available });
    }
    Ok(())
}

/// Resolve verified post-quantum reader encryption keys for `share()`, batch-fetching
/// existing active readers' `Reader` PDAs and skipping any whose PDA was closed or invalid.
#[allow(clippy::too_many_arguments)]
async fn resolve_share_keyring_readers<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    verified_existing: &[(Address, Permission)],
    tape_addr: Address,
    scope_hash: Hash,
    created: &Permission,
    now: i64,
    target_reader: Address,
    target_reader_key: ReaderEncryptionKey,
) -> Result<Vec<ReaderEncryptionKey>, TapedriveError> {
    let mut existing_addrs = Vec::with_capacity(verified_existing.len());
    let mut seen = HashSet::with_capacity(verified_existing.len());
    for (_, share) in verified_existing {
        if share.tape == tape_addr
            && share.key_hash == scope_hash
            && share.reader != target_reader
            && share.is_active(created.tape_number, created.tape_rewind_count, now)
            && seen.insert(share.reader)
        {
            existing_addrs.push(share.reader);
        }
    }

    let verified_keys = fetch_verified_readers(client, &existing_addrs).await?;
    let mut active_readers = Vec::with_capacity(verified_keys.len() + 1);
    for addr in existing_addrs {
        if let Some(key) = verified_keys.get(&addr) {
            active_readers.push(key.clone());
        } else {
            debug!(
                reader = %addr,
                "skipping existing active reader whose Reader PDA is missing or invalid"
            );
        }
    }
    active_readers.push(target_reader_key);

    Ok(active_readers)
}

/// Resolve verified post-quantum reader encryption keys per surviving scope for `unshare()`,
/// batch-fetching all surviving readers' `Reader` PDAs and skipping any whose PDA was
/// closed or invalid.
async fn resolve_unshare_keyring_readers<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    active_shares: &[(Address, Permission)],
    revoked_share_addr: Address,
) -> Result<BTreeMap<Hash, Vec<ReaderEncryptionKey>>, TapedriveError> {
    let mut by_scope: BTreeMap<Hash, Vec<Address>> = BTreeMap::new();
    let mut all_surviving: Vec<Address> = Vec::new();
    for (addr, share) in active_shares {
        if *addr == revoked_share_addr {
            continue;
        }
        by_scope.entry(share.key_hash).or_default().push(share.reader);
        all_surviving.push(share.reader);
    }

    if all_surviving.is_empty() {
        return Ok(BTreeMap::new());
    }

    let verified_keys = fetch_verified_readers(client, &all_surviving).await?;
    let mut surviving_by_scope: BTreeMap<Hash, Vec<ReaderEncryptionKey>> = BTreeMap::new();
    for (scope_hash, reader_addrs) in by_scope {
        let mut readers = Vec::with_capacity(reader_addrs.len());
        let mut seen = HashSet::with_capacity(reader_addrs.len());
        for reader_addr in reader_addrs {
            if !seen.insert(reader_addr) {
                continue;
            }
            if let Some(key) = verified_keys.get(&reader_addr) {
                readers.push(key.clone());
            } else {
                debug!(
                    reader = %reader_addr,
                    "skipping surviving reader whose Reader PDA is missing or invalid during unshare"
                );
            }
        }
        if !readers.is_empty() {
            surviving_by_scope.insert(scope_hash, readers);
        }
    }

    Ok(surviving_by_scope)
}

async fn decrypt_share_with_tape<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape: &Tape,
    share: &ShareInfo,
    reader: &SigningKey,
) -> Result<ReadKey, TapedriveError> {
    if share.tape_number != tape.id {
        return Err(PrivacyError::Share(ShareError::WrongTapeNumber).into());
    }
    if share.tape_rewind_count != tape.rewind_count {
        return Err(PrivacyError::Share(ShareError::WrongTapeRewindCount).into());
    }
    if unix_now() >= share.expiry {
        return Err(TapedriveError::InvalidArgument("share has expired".into()));
    }

    let encryption_index = to_encryption_index(tape.encryption_index)?;
    let target_key_hash = keyring_key_hash(share.key_hash, encryption_index);
    let auth = ReadAuth::issue_default(reader, share.tape);
    let bytes = with_read_auth(Some(auth), async {
        let track = client
            .find_track(
                &share.tape,
                target_key_hash,
                KeyKind::Share,
                FindTrackVersion::Latest,
            )
            .await?;

        if track.tape != share.tape
            || track.key_hash != target_key_hash
            || track.key_kind_enum() != Some(KeyKind::Share)
            || !track.is_readable()
        {
            return Err(TapedriveError::InvalidArgument(
                "peer returned an invalid keyring track".into(),
            ));
        }

        client
            .read_known(&track.address(), track, Operation::ReadTrack, ReadRole::Lone)
            .await
    })
    .await?;

    let read_key = decrypt_keyring_as_reader(
        &bytes,
        reader,
        share.tape,
        tape.id.as_u64(),
        tape.rewind_count,
        encryption_index,
        share.key_hash,
        tape.authority,
        tape.delegate,
    )
    .map_err(PrivacyError::Share)?;

    Ok(read_key)
}

/// Zero-single-node-trust discovery of all shares and current keyring scopes on `tape_addr`.
async fn discover_tape_shares<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    encryption_key: &EncryptionKey,
    tape_addr: Address,
) -> Result<DiscoveredTapeShares, TapedriveError> {
    let (tape, verified_tracks) = load_verified_tracks(client, tape_addr).await?;
    let current_index = to_encryption_index(tape.encryption_index)?;

    let mut candidates: HashSet<(Address, Hash)> = HashSet::new();
    for item in fan_out_shares_by_tape(client, tape_addr).await? {
        if item.tape == tape_addr {
            candidates.insert((item.reader, item.key_hash));
        }
    }

    // Group readable `KeyKind::Share` tracks by `key_hash`, keeping all tracks for cleanup
    // and reading the latest track per `key_hash` to recover scopes and readers via the owner-encrypted keyring key.
    let mut latest_by_key_hash: HashMap<Hash, CompressedTrack> = HashMap::new();
    let mut all_by_key_hash: HashMap<Hash, Vec<CompressedTrack>> = HashMap::new();
    for track in verified_tracks {
        if track.key_kind_enum() != Some(KeyKind::Share) || !track.is_readable() {
            continue;
        }
        all_by_key_hash
            .entry(track.key_hash)
            .or_default()
            .push(track);
        latest_by_key_hash
            .entry(track.key_hash)
            .and_modify(|existing| {
                if track.track_number > existing.track_number {
                    *existing = track;
                }
            })
            .or_insert(track);
    }

    let mut scopes: HashMap<Hash, ScopeMeta> = HashMap::new();
    let mut fallback_scopes: HashMap<Hash, ScopeMeta> = HashMap::new();
    let mut fallback_index: HashMap<Hash, u16> = HashMap::new();
    let mut curr_keyring_tracks: Vec<CompressedTrack> = Vec::new();
    for (track_key_hash, track) in latest_by_key_hash {
        let bytes = match client
            .read_known(&track.address(), track, Operation::ReadTrack, ReadRole::Lone)
            .await
        {
            Ok(bytes) => bytes,
            Err(error) => {
                warn!(
                    tape = %tape_addr,
                    track = %track.address(),
                    error = %error,
                    "discover_tape_shares: skipping unreadable keyring track"
                );
                continue;
            }
        };

        let Ok(header) = KeyringHeader::unpack(&bytes) else {
            continue;
        };
        if header.encryption_index > current_index {
            continue;
        }

        let info = match decrypt_keyring_as_owner(
            &bytes,
            encryption_key,
            tape_addr,
            tape.id.as_u64(),
            tape.rewind_count,
        ) {
            Ok(info) => info,
            Err(error) => {
                // Only skip unopenable keyrings written by a non-authority (e.g. a
                // delegate using a different encryption key). If an authority-signed
                // keyring cannot be opened, fail hard so a wrong `--encryption-key`
                // never silently drops surviving scopes during `unshare`.
                if header.signer == tape.authority {
                    return Err(PrivacyError::Share(error).into());
                }
                warn!(
                    tape = %tape_addr,
                    track = %track.address(),
                    signer = %header.signer,
                    error = %error,
                    "discover_tape_shares: skipping delegate keyring that owner key cannot decrypt"
                );
                continue;
            }
        };
        if info.encryption_index != header.encryption_index
            || keyring_key_hash(info.scope_hash, info.encryption_index) != track_key_hash
        {
            continue;
        }

        for r in info.readers {
            candidates.insert((r, info.scope_hash));
        }

        if info.encryption_index == current_index {
            scopes.insert(
                info.scope_hash,
                ScopeMeta {
                    plain_path: info.plain_path,
                    is_folder: info.is_folder,
                },
            );
            if let Some(tracks) = all_by_key_hash.remove(&track_key_hash) {
                curr_keyring_tracks.extend(tracks);
            }
        } else {
            // Keep latest prior-index scope metadata as fallback for `sync_keyrings`
            // if a previous rotation failed before publishing `current_index`.
            let replace = fallback_index
                .get(&info.scope_hash)
                .is_none_or(|&prev| info.encryption_index > prev);
            if replace {
                fallback_index.insert(info.scope_hash, info.encryption_index);
                fallback_scopes.insert(
                    info.scope_hash,
                    ScopeMeta {
                        plain_path: info.plain_path,
                        is_folder: info.is_folder,
                    },
                );
            }
        }
    }

    let candidate_list: Vec<(Address, Address, Hash)> = candidates
        .into_iter()
        .map(|(r, kh)| (tape_addr, r, kh))
        .collect();
    let verified = fetch_verified_shares(client, &candidate_list).await?;

    let now = unix_now();
    let mut active_shares = Vec::new();
    let mut stale_shares = Vec::new();
    for (addr, share) in verified {
        if share.tape != tape_addr {
            continue;
        }
        if share.is_active(tape.id, tape.rewind_count, now)
            && share.is_signer_active(tape.authority, tape.delegate)
        {
            active_shares.push((addr, share));
        } else {
            stale_shares.push((addr, share));
        }
    }

    Ok(DiscoveredTapeShares {
        tape,
        active_shares,
        stale_shares,
        scopes,
        fallback_scopes,
        curr_keyring_tracks,
    })
}

async fn cleanup_keyring_tracks<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    tape: &Tape,
    tracks: &[CompressedTrack],
) {
    if tape.is_immutable() {
        return;
    }

    for track in tracks {
        if track.is_immutable() {
            continue;
        }
        if let Err(error) = client.delete_as(operator, track.address()).await {
            debug!(
                %error,
                track = %track.address(),
                "best-effort delete of old keyring track failed"
            );
        }
    }
}

/// Pack `ClosePermission` instructions (plus optional `RotateTapeKey` in the first transaction) into
/// batches that fit both `MAX_CLOSES_PER_TX` and Solana's transaction size limit.
fn pack_close_batches(
    payer: &SigningKey,
    operator_signer: &SigningKey,
    close_ixs: Vec<Instruction>,
    rotate_ix: Option<Instruction>,
    tx_version: TxVersion,
) -> Result<Vec<Vec<Instruction>>, TapedriveError> {
    let extra_signers: &[&dyn Signer] = if payer.address() == operator_signer.address() {
        &[]
    } else {
        &[operator_signer]
    };
    let mut batches: Vec<Vec<Instruction>> = Vec::new();
    let mut current: Vec<Instruction> = Vec::new();
    let mut pending_rotate = rotate_ix;

    for ix in close_ixs {
        let mut trial = current.clone();
        trial.push(ix.clone());
        if let Some(rotate) = &pending_rotate {
            trial.push(rotate.clone());
        }

        let close_count = current.len() + 1;
        let cu = CLOSE_PERMISSION_CU
            .saturating_mul(close_count as u32)
            .saturating_add(if pending_rotate.is_some() {
                ROTATE_TAPE_KEY_CU
            } else {
                0
            });
        let fits = close_count <= MAX_CLOSES_PER_TX
            && fits_wire_size(payer, extra_signers, cu, &trial, tx_version);

        if fits || current.is_empty() {
            current.push(ix);
        } else {
            if let Some(rotate) = pending_rotate.take() {
                current.push(rotate);
            }
            batches.push(std::mem::take(&mut current));
            current.push(ix);
        }
    }

    if !current.is_empty() {
        if let Some(rotate) = pending_rotate.take() {
            current.push(rotate);
        }
        batches.push(current);
    } else if let Some(rotate) = pending_rotate.take() {
        batches.push(vec![rotate]);
    }

    Ok(batches)
}

async fn fan_out_shares_by_tape<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape: Address,
) -> Result<Vec<ShareListItem>, TapedriveError> {
    fan_out_share_query(client, move |node| {
        let req = ListSharesByTapeReq { tape };
        async move { client.api.list_shares_by_tape(node, &req).await.map(|r| r.shares) }
    })
    .await
}

async fn fan_out_shares_by_reader<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    reader: Address,
) -> Result<Vec<ShareListItem>, TapedriveError> {
    fan_out_share_query(client, move |node| {
        let req = ListSharesByReaderReq { reader };
        async move {
            client
                .api
                .list_shares_by_reader(node, &req)
                .await
                .map(|r| r.shares)
        }
    })
    .await
}

/// Query multiple peers in parallel and return the union of all returned `ShareListItem`s so
/// no single rogue peer can omit shares.
async fn fan_out_share_query<Blockchain, Cluster, PeerFuture>(
    client: &Tapedrive<Blockchain, Cluster>,
    call: impl Fn(Address) -> PeerFuture,
) -> Result<Vec<ShareListItem>, TapedriveError>
where
    Blockchain: Rpc,
    Cluster: Api,
    PeerFuture: std::future::Future<Output = Result<Vec<ShareListItem>, ApiError>>,
{
    let peers = queryable_peers(client).await?;
    let ordered = client.reputation.order(&peers);
    let target_successes = client
        .read_options
        .query_fan_out
        .max(MIN_SHARE_FAN_OUT)
        .min(ordered.len());

    let mut launched = 0usize;
    let mut successes = 0usize;
    let mut last_error: Option<ApiError> = None;
    let mut items = Vec::new();
    let mut pending = FuturesUnordered::new();

    let launch = |index: usize, pending: &mut FuturesUnordered<_>| {
        let node = ordered[index];
        let started = Instant::now();
        let fut = call(node);
        pending.push(async move { (node, started, fut.await) });
    };

    while launched < target_successes {
        launch(launched, &mut pending);
        launched += 1;
    }

    while let Some((node, started, result)) = pending.next().await {
        match result {
            Ok(shares) => {
                client.reputation.record_success(node, started.elapsed());
                successes += 1;
                items.extend(shares);
            }
            Err(error) => {
                match counts_against_peer(&error) {
                    true => client.reputation.record_failure(node),
                    false => client.reputation.record_success(node, started.elapsed()),
                }
                last_error = Some(error);
                if launched < ordered.len() {
                    launch(launched, &mut pending);
                    launched += 1;
                }
            }
        }
    }

    if successes > 0 {
        return Ok(items);
    }

    match last_error {
        Some(error) => Err(TapedriveError::from(error)),
        None => Err(TapedriveError::Peer(ApiError::Other(
            "no responsive peers available".into(),
        ))),
    }
}

/// Fetch a single optional `Permission` account from Solana, validating owner and discriminator.
async fn fetch_optional_permission<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    address: Address,
) -> Result<Option<Permission>, TapedriveError> {
    match client.rpc().rpc().get_account(&address).await {
        Ok(account) => {
            if account.owner != tapedrive::ID || account.data.is_empty() {
                return Ok(None);
            }
            let permission = Permission::unpack_with_discriminator(&account.data)
                .copied()
                .map_err(|e| TapedriveError::Rpc(RpcError::Deserialization(e.to_string())))?;
            Ok(Some(permission))
        }
        Err(RpcError::AccountNotFound(_)) => Ok(None),
        Err(error) => Err(TapedriveError::Rpc(error)),
    }
}

/// Batch-verify candidate `(tape, reader, key_hash)` `Permission` PDAs on Solana via
/// `getMultipleAccounts` (in chunks of at most 100).
async fn fetch_verified_shares<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    candidates: &[(Address, Address, Hash)],
) -> Result<Vec<(Address, Permission)>, TapedriveError> {
    if candidates.is_empty() {
        return Ok(Vec::new());
    }

    let mut seen = HashSet::with_capacity(candidates.len());
    let mut addresses = Vec::with_capacity(candidates.len());
    for &(tape, reader, key_hash) in candidates {
        let (addr, _) = permission_pda(tape, reader, key_hash);
        if seen.insert(addr) {
            addresses.push(addr);
        }
    }

    let mut verified = Vec::new();
    for chunk in addresses.chunks(MAX_ACCOUNTS_PER_CALL) {
        let accounts = client
            .rpc()
            .rpc()
            .get_multiple_accounts(chunk)
            .await
            .map_err(TapedriveError::Rpc)?;
        if accounts.len() != chunk.len() {
            return Err(TapedriveError::Rpc(RpcError::Deserialization(format!(
                "permission batch returned {} accounts, expected {}",
                accounts.len(),
                chunk.len()
            ))));
        }

        for (&addr, account) in chunk.iter().zip(accounts) {
            let Some(account) = account else {
                continue;
            };
            if account.owner != tapedrive::ID || account.data.is_empty() {
                continue;
            }
            let Ok(permission) = Permission::unpack_with_discriminator(&account.data).copied() else {
                continue;
            };
            if permission_pda(permission.tape, permission.reader, permission.key_hash).0 != addr {
                continue;
            }
            verified.push((addr, permission));
        }
    }

    Ok(verified)
}

/// Batch-fetch `Tape` accounts from Solana via `getMultipleAccounts` (in chunks of at most 100).
async fn fetch_verified_tapes<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    addresses: &[Address],
) -> Result<HashMap<Address, Tape>, TapedriveError> {
    let mut tapes = HashMap::with_capacity(addresses.len());
    for chunk in addresses.chunks(MAX_ACCOUNTS_PER_CALL) {
        let accounts = client
            .rpc()
            .rpc()
            .get_multiple_accounts(chunk)
            .await
            .map_err(TapedriveError::Rpc)?;
        if accounts.len() != chunk.len() {
            return Err(TapedriveError::Rpc(RpcError::Deserialization(format!(
                "tape batch returned {} accounts, expected {}",
                accounts.len(),
                chunk.len()
            ))));
        }

        for (&addr, account) in chunk.iter().zip(accounts) {
            let Some(account) = account else {
                continue;
            };
            if account.owner != tapedrive::ID || account.data.is_empty() {
                continue;
            }
            let Ok(tape) = Tape::unpack_with_discriminator(&account.data).copied() else {
                continue;
            };
            tapes.insert(addr, tape);
        }
    }

    Ok(tapes)
}

fn validate_reader_address(reader: Address) -> Result<Address, TapedriveError> {
    if reader == Address::default() {
        return Err(TapedriveError::InvalidArgument(
            "reader address cannot be zero".into(),
        ));
    }
    Ok(reader)
}

fn validate_ttl(ttl: Duration) -> Result<i64, TapedriveError> {
    let secs = ttl.as_secs();
    if secs == 0 {
        return Err(TapedriveError::InvalidArgument(
            "share ttl must be at least 1 second".into(),
        ));
    }
    i64::try_from(secs).map_err(|_| TapedriveError::InvalidArgument("share ttl overflows i64".into()))
}

fn to_encryption_index(encryption_index: u64) -> Result<u16, TapedriveError> {
    u16::try_from(encryption_index).map_err(|_| {
        TapedriveError::InvalidArgument(format!(
            "encryption index {encryption_index} exceeds u16::MAX"
        ))
    })
}

fn parse_and_encrypt_scope(
    encryption_key: &EncryptionKey,
    tape: &Address,
    path: &[u8],
) -> Result<(Vec<u8>, bool, Hash), TapedriveError> {
    if path.is_empty() || path == [FOLDER_END] {
        return Err(TapedriveError::InvalidArgument(
            "shared path must be a non-empty file or folder path".into(),
        ));
    }
    let is_folder = path.ends_with(&[FOLDER_END]);
    let names_top = encryption_key
        .names_top_key(tape)
        .map_err(PrivacyError::Key)?;
    let (normalized_path, _encrypted_scope, scope_hash) =
        encrypt_scope(&names_top, path, is_folder).map_err(PrivacyError::Share)?;

    Ok((normalized_path, is_folder, scope_hash))
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::program::tapedrive::reader_pda;
    use tape_api::state::{
        Permission, Reader, MLKEM768_X25519_EK_BYTES, READER_ALG_MLKEM768_X25519,
    };
    use tape_core::types::{EpochNumber, StorageUnits, TapeNumber};
    use tape_crypto::hash::hash;
    use tape_crypto::{SignatureScheme, SigningKey};
    use tape_privacy::share::{
        reader_hybrid_public_key, KEY_ALG_MLKEM768_X25519_HYBRID, LOCK_BYTES,
    };

    use crate::keys::operator::TapeDelegate;
    use crate::keys::tape_key::TapeKey;
    use crate::testing::{inline_track, Cluster};

    use super::*;

    const FOLDER: &[u8] = b"photos/";
    const FILE: &[u8] = b"photos/2024/a.jpg";
    const SIBLING: &[u8] = b"photos2/a.jpg";
    const TTL: Duration = Duration::from_secs(3600);

    fn make_tape(cassette: &TapeKey, id: u64, rewind_count: u64, encryption_index: u64) -> Tape {
        Tape {
            id: TapeNumber(id),
            authority: cassette.authority(),
            capacity: StorageUnits::mb(10),
            active_epoch: EpochNumber(1),
            expiry_epoch: EpochNumber(100),
            rewind_count,
            encryption_index,
            ..Tape::zeroed()
        }
    }

    fn put_tape(cluster: &Cluster, cassette: &TapeKey, tape: &Tape) {
        cluster
            .client
            .rpc()
            .rpc()
            .set_account_data(cassette.address(), tapedrive::ID, &tape.pack())
            .expect("put tape");
    }

    fn put_share(cluster: &Cluster, share: &Permission) -> Address {
        let (addr, _) = permission_pda(share.tape, share.reader, share.key_hash);
        cluster
            .client
            .rpc()
            .rpc()
            .set_account_data(addr, tapedrive::ID, &share.pack())
            .expect("put permission");
        addr
    }

    fn to_list_item(share: &Permission) -> ShareListItem {
        ShareListItem {
            tape: share.tape,
            tape_number: share.tape_number,
            tape_rewind_count: share.tape_rewind_count,
            reader: share.reader,
            key_hash: share.key_hash,
            signer: share.signer,
            rent_payer: share.rent_payer,
            expiry: share.expiry,
        }
    }

    fn make_share(
        tape_addr: Address,
        tape: &Tape,
        reader: Address,
        key_hash: Hash,
        expiry: i64,
    ) -> Permission {
        Permission {
            tape: tape_addr,
            tape_number: tape.id,
            tape_rewind_count: tape.rewind_count,
            reader,
            key_hash,
            signer: tape.authority,
            rent_payer: tape.authority,
            expiry,
        }
    }

    fn new_ed_key() -> SigningKey {
        SigningKey::generate_ed25519().expect("ed25519 key")
    }

    fn new_pq_key() -> SigningKey {
        SigningKey::generate_ml_dsa_44().expect("ml-dsa-44 key")
    }

    fn new_tape_key() -> TapeKey {
        TapeKey::generate_ed25519().expect("tape key")
    }

    // input validation refuses empty path, "/", zero ttl, zero reader, and missing encryption key
    #[tokio::test]
    async fn share_validates_inputs() {
        let cluster = Cluster::new();
        let payer = new_ed_key();
        let client = cluster.client.with_payer(payer);
        let cassette = new_tape_key();
        let reader = new_pq_key();
        let reader_addr = reader.address();

        // empty path and "/" refused
        assert!(matches!(
            client.share(&cassette, b"", reader_addr, TTL).await,
            Err(TapedriveError::InvalidArgument(_))
        ));
        assert!(matches!(
            client.share(&cassette, b"/", reader_addr, TTL).await,
            Err(TapedriveError::InvalidArgument(_))
        ));
        // zero ttl refused
        assert!(matches!(
            client
                .share(&cassette, FOLDER, reader_addr, Duration::ZERO)
                .await,
            Err(TapedriveError::InvalidArgument(_))
        ));
        // zero reader address refused
        assert!(matches!(
            client.share(&cassette, FOLDER, Address::default(), TTL).await,
            Err(TapedriveError::InvalidArgument(_))
        ));
        // keyless delegate refused with MissingKey
        let delegate = TapeDelegate::new(new_ed_key(), cassette.address());
        assert!(matches!(
            client.share(&delegate, FILE, reader_addr, TTL).await,
            Err(TapedriveError::Privacy(PrivacyError::MissingKey))
        ));
    }

    // list_shared & list_shared_with fan out across peers, reject fake/stale/expired grants via Solana
    #[tokio::test]
    async fn list_shared_verifies_onchain() {
        let cluster = Cluster::with_liar();
        let cassette = new_tape_key();
        let tape = make_tape(&cassette, 42, 2, 1);
        put_tape(&cluster, &cassette, &tape);

        let alice = new_ed_key().address();
        let bob = new_pq_key().address();
        let fake_reader = new_ed_key().address();

        let now = unix_now();
        let active = make_share(cassette.address(), &tape, alice, hash(b"scope-a"), now + 3600);
        let active_addr = put_share(&cluster, &active);

        let expired = make_share(cassette.address(), &tape, bob, hash(b"scope-b"), now - 10);
        put_share(&cluster, &expired);

        let stale_gen = Permission {
            tape_rewind_count: 1,
            ..make_share(cassette.address(), &tape, bob, hash(b"scope-c"), now + 3600)
        };
        put_share(&cluster, &stale_gen);

        // Fake share exists ONLY on the liar peer, never on Solana.
        let fake = make_share(cassette.address(), &tape, fake_reader, hash(b"fake"), now + 3600);

        // Honest peer knows active + expired + stale; liar omits active and injects fake.
        {
            let mut shelf = cluster.shelf.lock().unwrap();
            shelf.shares.push(to_list_item(&active));
            shelf.shares.push(to_list_item(&expired));
            shelf.shares.push(to_list_item(&stale_gen));
        }
        {
            let mut liar = cluster.liar.lock().unwrap();
            liar.shares.push(to_list_item(&fake));
        }

        let by_tape = cluster
            .client
            .list_shared(&cassette.address())
            .await
            .expect("list_shared");
        assert_eq!(by_tape.len(), 1);
        assert_eq!(by_tape[0].address, active_addr);
        assert_eq!(by_tape[0].reader, alice);
        assert_eq!(by_tape[0].tape_number, TapeNumber(42));
        assert_eq!(by_tape[0].tape_rewind_count, 2);

        let by_reader = cluster
            .client
            .list_shared_with(&alice)
            .await
            .expect("list_shared_with alice");
        assert_eq!(by_reader, by_tape);

        let for_bob = cluster
            .client
            .list_shared_with(&bob)
            .await
            .expect("list_shared_with bob");
        assert!(for_bob.is_empty());

        let for_fake = cluster
            .client
            .list_shared_with(&fake_reader)
            .await
            .expect("list_shared_with fake");
        assert!(for_fake.is_empty());
    }

    // decrypt_share & decrypt_shares verify keyring against live Tape and reject wrong reader / wrong signer / tampered scope
    #[tokio::test]
    async fn decrypt_shares_roundtrip() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate(SignatureScheme::MlDsa44).expect("pq cassette");
        let tape = make_tape(&cassette, 7, 1, 2);
        put_tape(&cluster, &cassette, &tape);

        let reader = new_pq_key();
        let other_reader = new_ed_key();
        let enc = cassette.encryption_key().unwrap().unwrap();
        let (_, _, folder_scope) =
            parse_and_encrypt_scope(&enc, &cassette.address(), FOLDER).unwrap();
        let (_, _, file_scope) =
            parse_and_encrypt_scope(&enc, &cassette.address(), FILE).unwrap();

        let now = unix_now();
        let folder_share = make_share(
            cassette.address(),
            &tape,
            reader.address(),
            folder_scope,
            now + 3600,
        );
        let file_share = make_share(
            cassette.address(),
            &tape,
            reader.address(),
            file_scope,
            now + 3600,
        );
        let folder_addr = put_share(&cluster, &folder_share);
        put_share(&cluster, &file_share);

        {
            let mut shelf = cluster.shelf.lock().unwrap();
            shelf.shares.push(to_list_item(&folder_share));
            shelf.shares.push(to_list_item(&file_share));
        }

        // Build and hold keyring tracks at encryption_index = 2
        let reader_ek = ReaderEncryptionKey::from_signing_key(&reader);
        let folder_keyring = build_keyring(
            cassette.signing_key(),
            &enc,
            cassette.address(),
            7,
            1,
            2,
            b"photos",
            true,
            std::slice::from_ref(&reader_ek),
        )
        .expect("folder keyring");
        let file_keyring = build_keyring(
            cassette.signing_key(),
            &enc,
            cassette.address(),
            7,
            1,
            2,
            FILE,
            false,
            std::slice::from_ref(&reader_ek),
        )
        .expect("file keyring");

        cluster.hold(
            inline_track(
                cassette.address(),
                KeyKind::Share,
                keyring_key_hash(folder_scope, 2),
                0,
                TrackFlags::PRIVATE,
                &folder_keyring,
            ),
            &folder_keyring,
        );
        cluster.hold(
            inline_track(
                cassette.address(),
                KeyKind::Share,
                keyring_key_hash(file_scope, 2),
                1,
                TrackFlags::PRIVATE,
                &file_keyring,
            ),
            &file_keyring,
        );

        let folder_info = ShareInfo::from_onchain(folder_addr, &folder_share);
        let decrypted_folder = cluster
            .client
            .decrypt_share(&folder_info, &reader)
            .await
            .expect("decrypt folder share");
        assert!(decrypted_folder.is_folder());
        assert_eq!(decrypted_folder.plain_path(), b"photos");
        assert_eq!(decrypted_folder.encryption_index(), 2);
        assert!(decrypted_folder.encrypt_name(FILE).is_ok());
        assert!(matches!(
            decrypted_folder.encrypt_name(SIBLING),
            Err(PrivacyError::OutsidePath)
        ));

        // Wrong reader is refused
        assert!(matches!(
            cluster.client.decrypt_share(&folder_info, &other_reader).await,
            Err(TapedriveError::InvalidArgument(_))
        ));

        // decrypt_shares discovers and decrypts both shares on the tape
        let all = cluster
            .client
            .decrypt_shares(&cassette.address(), &reader)
            .await
            .expect("decrypt_shares");
        assert_eq!(all.len(), 2);
        assert!(all.iter().any(|k| k.is_folder() && k.plain_path() == b"photos"));
        assert!(all.iter().any(|k| !k.is_folder() && k.plain_path() == FILE));

        // Expired share info is refused
        let expired_info = ShareInfo {
            expiry: now - 1,
            ..folder_info
        };
        assert!(matches!(
            cluster.client.decrypt_share(&expired_info, &reader).await,
            Err(TapedriveError::InvalidArgument(_))
        ));

        // Stale rewind_count share info is refused
        let stale_info = ShareInfo {
            tape_rewind_count: 0,
            ..folder_info
        };
        assert!(matches!(
            cluster.client.decrypt_share(&stale_info, &reader).await,
            Err(TapedriveError::Privacy(PrivacyError::Share(
                ShareError::WrongTapeRewindCount
            )))
        ));
    }

    // decrypt_share auto-signs ReadAuth as reader even when client.identity is None
    #[tokio::test]
    async fn decrypt_share_auto_auth() {
        use crate::testing::GET_TRACK_DATA;

        let cluster = Cluster::new();
        assert!(cluster.client.identity.is_none());
        let cassette = new_tape_key();
        let tape = make_tape(&cassette, 3, 0, 0);
        put_tape(&cluster, &cassette, &tape);

        let reader = new_pq_key();
        let enc = cassette.encryption_key().unwrap().unwrap();
        let (_, _, scope) = parse_and_encrypt_scope(&enc, &cassette.address(), FOLDER).unwrap();
        let share = make_share(
            cassette.address(),
            &tape,
            reader.address(),
            scope,
            unix_now() + 3600,
        );
        let share_addr = put_share(&cluster, &share);
        let keyring = build_keyring(
            cassette.signing_key(),
            &enc,
            cassette.address(),
            3,
            0,
            0,
            b"photos",
            true,
            &[ReaderEncryptionKey::from_signing_key(&reader)],
        )
        .unwrap();
        cluster.hold(
            inline_track(
                cassette.address(),
                KeyKind::Share,
                keyring_key_hash(scope, 0),
                0,
                TrackFlags::PRIVATE,
                &keyring,
            ),
            &keyring,
        );

        let info = ShareInfo::from_onchain(share_addr, &share);
        cluster
            .client
            .decrypt_share(&info, &reader)
            .await
            .expect("decrypt_share");

        let shelf = cluster.shelf.lock().unwrap();
        let auth = shelf
            .seen_read_auths
            .iter()
            .find(|(k, _)| *k == GET_TRACK_DATA)
            .and_then(|(_, a)| a.clone())
            .expect("reader ReadAuth stamped on keyring fetch");
        assert_eq!(auth.signer, reader.address());
        assert!(auth.verify(cassette.address(), unix_now()).is_ok());
    }

    // unshare_all auto-signs ReadAuth as operator when reading keyring tracks even with client.identity == None
    #[tokio::test]
    async fn unshare_all_auto_auth() {
        use crate::testing::GET_TRACK_DATA;

        let mut cluster = Cluster::new();
        let payer = new_ed_key();
        cluster.client.payer = Some(payer);
        assert!(cluster.client.identity.is_none());

        let cassette = new_tape_key();
        let enc = cassette.encryption_key().unwrap().unwrap();
        let alice = new_ed_key();
        let (_, _, scope) = parse_and_encrypt_scope(&enc, &cassette.address(), FOLDER).unwrap();
        let mut tape = make_tape(&cassette, 8, 0, 0);
        let keyring = build_keyring(
            cassette.signing_key(),
            &enc,
            cassette.address(),
            8,
            0,
            0,
            b"photos",
            true,
            &[ReaderEncryptionKey::from_signing_key(&alice)],
        )
        .unwrap();
        let track = inline_track(
            cassette.address(),
            KeyKind::Share,
            keyring_key_hash(scope, 0),
            0,
            TrackFlags::PRIVATE,
            &keyring,
        );
        tape.tracks.append(&track).unwrap();
        put_tape(&cluster, &cassette, &tape);
        cluster.hold(track, &keyring);

        // No Permission PDAs on Solana => unshare_all finishes cleanly after reading the keyring track
        cluster.client.unshare_all(&cassette).await.expect("unshare_all");

        let shelf = cluster.shelf.lock().unwrap();
        let auth = shelf
            .seen_read_auths
            .iter()
            .find(|(k, _)| *k == GET_TRACK_DATA)
            .and_then(|(_, a)| a.clone())
            .expect("operator ReadAuth stamped on keyring fetch");
        assert_eq!(auth.signer, cassette.authority());
        assert!(auth.verify(cassette.address(), unix_now()).is_ok());
    }

    // pack_close_batches splits large close sets while putting RotateTapeKey in the first batch
    #[test]
    fn pack_close_batches_rotate_first() {
        let payer = new_ed_key();
        let op = new_ed_key();
        let tape = Address::new_unique();
        let payer_addr = payer.address();
        let op_addr = op.address();

        let close_ixs: Vec<Instruction> = (0..25)
            .map(|_| {
                build_close_permission_ix(
                    payer_addr,
                    op_addr,
                    tape,
                    Address::new_unique(),
                    Address::new_unique(),
                )
            })
            .collect();
        let rotate_ix = build_rotate_tape_key_ix(payer_addr, op_addr, tape, 0);

        let batches = pack_close_batches(
            &payer,
            &op,
            close_ixs,
            Some(rotate_ix.clone()),
            TxVersion::Auto,
        )
        .expect("pack batches");
        assert!(batches.len() >= 2);
        assert_eq!(batches[0].last(), Some(&rotate_ix));
        let total_ixs: usize = batches.iter().map(Vec::len).sum();
        assert_eq!(total_ixs, 26);
    }

    // discover_tape_shares catches active scopes and readers omitted by peers via Merkle-verified KeyKind::Share tracks and skips old versions
    #[tokio::test]
    async fn discover_merkle_keyrings() {
        let cluster = Cluster::new();
        let cassette = new_tape_key();
        let enc = cassette.encryption_key().unwrap().unwrap();
        let alice = new_ed_key();
        let bob = new_pq_key();

        let (_, _, photos_scope) =
            parse_and_encrypt_scope(&enc, &cassette.address(), b"photos/").unwrap();
        let (_, _, taxes_scope) =
            parse_and_encrypt_scope(&enc, &cassette.address(), b"taxes/").unwrap();

        let mut tape = make_tape(&cassette, 9, 0, 1);

        // Historical K_v0 keyring (e.g. left behind on an immutable tape)
        let photos_k0 = build_keyring(
            cassette.signing_key(),
            &enc,
            cassette.address(),
            9,
            0,
            0,
            b"photos",
            true,
            &[ReaderEncryptionKey::from_signing_key(&alice)],
        )
        .unwrap();
        let track_k0 = inline_track(
            cassette.address(),
            KeyKind::Share,
            keyring_key_hash(photos_scope, 0),
            0,
            TrackFlags::PRIVATE | TrackFlags::IMMUTABLE,
            &photos_k0,
        );

        // Current K_v1 keyring for `taxes/` (omitted completely from shelf.shares!)
        let taxes_k1 = build_keyring(
            cassette.signing_key(),
            &enc,
            cassette.address(),
            9,
            0,
            1,
            b"taxes",
            true,
            &[ReaderEncryptionKey::from_signing_key(&bob)],
        )
        .unwrap();
        let track_k1 = inline_track(
            cassette.address(),
            KeyKind::Share,
            keyring_key_hash(taxes_scope, 1),
            1,
            TrackFlags::PRIVATE,
            &taxes_k1,
        );

        tape.tracks.append(&track_k0).unwrap();
        tape.tracks.append(&track_k1).unwrap();
        put_tape(&cluster, &cassette, &tape);

        cluster.hold(track_k0, &photos_k0);
        cluster.hold(track_k1, &taxes_k1);

        // Bob's Permission PDA exists on Solana, but shelf.shares is completely empty (rogue omission).
        let now = unix_now();
        let bob_share = make_share(
            cassette.address(),
            &tape,
            bob.address(),
            taxes_scope,
            now + 3600,
        );
        let bob_addr = put_share(&cluster, &bob_share);

        let discovered = discover_tape_shares(&cluster.client, &enc, cassette.address())
            .await
            .expect("discover");

        assert_eq!(discovered.active_shares.len(), 1);
        assert_eq!(discovered.active_shares[0].0, bob_addr);
        assert_eq!(discovered.active_shares[0].1.reader, bob.address());
        assert_eq!(discovered.scopes.len(), 1);
        let taxes_meta = discovered.scopes.get(&taxes_scope).expect("taxes scope recovered");
        assert_eq!(taxes_meta.plain_path, b"taxes");
        assert!(taxes_meta.is_folder);
        // Only the v1 keyring track is queued for cleanup, never historical v0
        assert_eq!(discovered.curr_keyring_tracks.len(), 1);
        assert_eq!(discovered.curr_keyring_tracks[0].track_number, track_k1.track_number);
    }

    // decrypt_share refuses a keyring signed by a revoked delegate and skips an uncertified keyring from a liar
    #[tokio::test]
    async fn decrypt_share_rejects_untrusted() {
        let cluster = Cluster::with_liar();
        let cassette = new_tape_key();
        let old_delegate = new_ed_key();
        let reader = new_ed_key();
        let enc = cassette.encryption_key().unwrap().unwrap();
        let (_, _, scope) = parse_and_encrypt_scope(&enc, &cassette.address(), FOLDER).unwrap();

        let tape = make_tape(&cassette, 5, 0, 0);
        put_tape(&cluster, &cassette, &tape);

        let now = unix_now();
        let share = make_share(
            cassette.address(),
            &tape,
            reader.address(),
            scope,
            now + 3600,
        );
        let share_addr = put_share(&cluster, &share);
        let share_info = ShareInfo::from_onchain(share_addr, &share);

        // Liar serves an uncertified KeyKind::Share track; honest peer serves a keyring signed by old_delegate
        let revoked_keyring = build_keyring(
            &old_delegate,
            &enc,
            cassette.address(),
            5,
            0,
            0,
            b"photos",
            true,
            &[ReaderEncryptionKey::from_signing_key(&reader)],
        )
        .unwrap();
        let mut uncertified = inline_track(
            cassette.address(),
            KeyKind::Share,
            keyring_key_hash(scope, 0),
            0,
            TrackFlags::PRIVATE,
            &revoked_keyring,
        );
        uncertified.state = tape_core::track::types::TrackState::Registered as u8;
        cluster.liar.lock().unwrap().tracks.push(uncertified);

        let certified_revoked = inline_track(
            cassette.address(),
            KeyKind::Share,
            keyring_key_hash(scope, 0),
            1,
            TrackFlags::PRIVATE,
            &revoked_keyring,
        );
        cluster.hold(certified_revoked, &revoked_keyring);

        // Uncertified track on liar is skipped; honest peer's track fails SignerNotOperator
        let refused = cluster.client.decrypt_share(&share_info, &reader).await;
        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::Share(
                ShareError::SignerNotOperator
            )))
        ));
    }

    fn put_reader(cluster: &Cluster, reader: &SigningKey) -> Address {
        use tape_api::dynamic::DynamicState;
        use tape_core::types::Tail;
        let ek = reader_hybrid_public_key(reader);
        let rk = Reader {
            reader: reader.address(),
            alg: READER_ALG_MLKEM768_X25519,
            updated_at: 1_900_000_000,
            key: Tail::new(ek.len() as u64, ek.len() as u64),
        };
        let (pda, _) = reader_pda(reader.address(), READER_ALG_MLKEM768_X25519);
        cluster
            .client
            .rpc()
            .rpc()
            .set_account_data(pda, tapedrive::ID, &rk.pack_with(&ek))
            .expect("put reader");
        pda
    }

    // share() fails closed with ReaderNotRegistered (or InvalidArgument for bad key) BEFORE creating any Permission PDA
    #[tokio::test]
    async fn share_requires_valid_reader() {
        let cluster = Cluster::new();
        let payer = new_ed_key();
        let cassette = new_tape_key();
        let tape = make_tape(&cassette, 11, 0, 0);
        put_tape(&cluster, &cassette, &tape);

        let client = cluster.client.with_payer(payer);
        let enc = cassette.encryption_key().unwrap().unwrap();
        let (_, _, scope_hash) =
            parse_and_encrypt_scope(&enc, &cassette.address(), FOLDER).unwrap();

        // 1. Unregistered reader -> ReaderNotRegistered, no Permission PDA created.
        let unregistered = new_pq_key();
        let err = client
            .share(&cassette, FOLDER, unregistered.address(), TTL)
            .await
            .expect_err("unregistered reader must fail closed");
        assert!(matches!(
            err,
            TapedriveError::ReaderNotRegistered(addr) if addr == unregistered.address()
        ));
        let (unreg_perm_pda, _) = permission_pda(cassette.address(), unregistered.address(), scope_hash);
        assert!(fetch_optional_permission(&client, unreg_perm_pda)
            .await
            .expect("check permission pda")
            .is_none());

        // 2. Reader with unsupported alg -> InvalidArgument, no Permission PDA created.
        use tape_api::dynamic::DynamicState;
        use tape_core::types::Tail;
        let bad_alg_reader = new_ed_key();
        let bad_alg_ek = reader_hybrid_public_key(&bad_alg_reader);
        let bad_alg_rk = Reader {
            reader: bad_alg_reader.address(),
            alg: 99,
            updated_at: 1_900_000_000,
            key: Tail::new(bad_alg_ek.len() as u64, bad_alg_ek.len() as u64),
        };
        let (bad_alg_pda, _) = reader_pda(bad_alg_reader.address(), READER_ALG_MLKEM768_X25519);
        client
            .rpc()
            .rpc()
            .set_account_data(
                bad_alg_pda,
                tapedrive::ID,
                &bad_alg_rk.pack_with(&bad_alg_ek),
            )
            .expect("put bad alg");
        let err = client
            .share(&cassette, FOLDER, bad_alg_reader.address(), TTL)
            .await
            .expect_err("bad alg must fail");
        assert!(matches!(err, TapedriveError::InvalidArgument(_)));
        let (bad_alg_perm_pda, _) =
            permission_pda(cassette.address(), bad_alg_reader.address(), scope_hash);
        assert!(fetch_optional_permission(&client, bad_alg_perm_pda)
            .await
            .expect("check permission pda")
            .is_none());

        // 3. Reader with corrupt hybrid encapsulation key -> InvalidArgument, no Permission PDA created.
        let bad_ek_reader = new_ed_key();
        let bad_ek = [0xFFu8; MLKEM768_X25519_EK_BYTES];
        let bad_ek_rk = Reader {
            reader: bad_ek_reader.address(),
            alg: READER_ALG_MLKEM768_X25519,
            updated_at: 1_900_000_000,
            key: Tail::new(bad_ek.len() as u64, bad_ek.len() as u64),
        };
        let (bad_ek_pda, _) = reader_pda(bad_ek_reader.address(), READER_ALG_MLKEM768_X25519);
        client
            .rpc()
            .rpc()
            .set_account_data(bad_ek_pda, tapedrive::ID, &bad_ek_rk.pack_with(&bad_ek))
            .expect("put bad ek");
        let err = client
            .share(&cassette, FOLDER, bad_ek_reader.address(), TTL)
            .await
            .expect_err("invalid hybrid key must fail");
        assert!(matches!(err, TapedriveError::InvalidArgument(_)));
        let (bad_ek_perm_pda, _) =
            permission_pda(cassette.address(), bad_ek_reader.address(), scope_hash);
        assert!(fetch_optional_permission(&client, bad_ek_perm_pda)
            .await
            .expect("check permission pda")
            .is_none());
    }

    // share() and unshare() skip existing readers whose Reader PDA was closed, while building
    // valid hybrid PQ keyrings that decrypt cleanly through decrypt_share for surviving readers
    #[tokio::test]
    async fn share_skips_closed_readers() {
        let cluster = Cluster::new();
        let cassette = new_tape_key();
        let tape = make_tape(&cassette, 12, 0, 0);
        put_tape(&cluster, &cassette, &tape);

        let alice = new_pq_key();
        let bob_closed = new_ed_key();
        let carol = new_ed_key();
        // Only alice and carol have active on-chain Reader PDAs; bob closed his.
        put_reader(&cluster, &alice);
        put_reader(&cluster, &carol);

        let enc = cassette.encryption_key().unwrap().unwrap();
        let (_, _, photos_scope) =
            parse_and_encrypt_scope(&enc, &cassette.address(), FOLDER).unwrap();
        let (_, _, taxes_scope) =
            parse_and_encrypt_scope(&enc, &cassette.address(), b"taxes/").unwrap();
        let now = unix_now();

        let alice_share = make_share(cassette.address(), &tape, alice.address(), photos_scope, now + 3600);
        let bob_share = make_share(cassette.address(), &tape, bob_closed.address(), photos_scope, now + 3600);
        let carol_share = make_share(cassette.address(), &tape, carol.address(), photos_scope, now + 3600);
        let bob_taxes_share = make_share(cassette.address(), &tape, bob_closed.address(), taxes_scope, now + 3600);

        let alice_addr = put_share(&cluster, &alice_share);
        let bob_addr = put_share(&cluster, &bob_share);
        let carol_addr = put_share(&cluster, &carol_share);
        let bob_taxes_addr = put_share(&cluster, &bob_taxes_share);

        // share() path: adding carol while alice is registered and bob closed his Reader
        let verified_existing = vec![(alice_addr, alice_share), (bob_addr, bob_share)];
        let (carol_rk, carol_key_bytes) = cluster
            .client
            .get_reader(&carol.address())
            .await
            .expect("get carol rk")
            .expect("carol rk present");
        let carol_key =
            validate_reader(carol.address(), &carol_rk, &carol_key_bytes).expect("validate carol");

        let share_readers = resolve_share_keyring_readers(
            &cluster.client,
            &verified_existing,
            cassette.address(),
            photos_scope,
            &carol_share,
            now,
            carol.address(),
            carol_key,
        )
        .await
        .expect("resolve share readers");
        assert_eq!(share_readers.len(), 2);
        assert!(share_readers.iter().any(|r| r.reader == alice.address()));
        assert!(share_readers.iter().any(|r| r.reader == carol.address()));
        assert!(!share_readers.iter().any(|r| r.reader == bob_closed.address()));

        let keyring_bytes = build_keyring(
            cassette.signing_key(),
            &enc,
            cassette.address(),
            12,
            0,
            0,
            b"photos",
            true,
            &share_readers,
        )
        .expect("build hybrid pq keyring");
        assert!(keyring_bytes.len() > 2 * LOCK_BYTES);
        let owner_info = decrypt_keyring_as_owner(&keyring_bytes, &enc, cassette.address(), 12, 0)
            .expect("owner decrypt");
        assert_eq!(owner_info.readers.len(), 2);
        assert!(owner_info.readers.contains(&alice.address()));
        assert!(owner_info.readers.contains(&carol.address()));
        assert!(!owner_info.readers.contains(&bob_closed.address()));
        assert_eq!(KEY_ALG_MLKEM768_X25519_HYBRID, 3);

        cluster.hold(
            inline_track(
                cassette.address(),
                KeyKind::Share,
                keyring_key_hash(photos_scope, 0),
                0,
                TrackFlags::PRIVATE,
                &keyring_bytes,
            ),
            &keyring_bytes,
        );

        // Both alice and carol round-trip through decrypt_share; bob_closed fails ReaderNotFound.
        let alice_read = cluster
            .client
            .decrypt_share(&ShareInfo::from_onchain(alice_addr, &alice_share), &alice)
            .await
            .expect("alice decrypts hybrid pq keyring");
        let carol_read = cluster
            .client
            .decrypt_share(&ShareInfo::from_onchain(carol_addr, &carol_share), &carol)
            .await
            .expect("carol decrypts hybrid pq keyring");
        assert_eq!(alice_read.plain_path(), b"photos");
        assert_eq!(carol_read.plain_path(), b"photos");
        assert!(matches!(
            cluster
                .client
                .decrypt_share(&ShareInfo::from_onchain(bob_addr, &bob_share), &bob_closed)
                .await,
            Err(TapedriveError::Privacy(PrivacyError::Share(
                ShareError::ReaderNotFound
            )))
        ));

        // unshare() path: revoking carol keeps alice, skips bob_closed, and omits taxes scope
        let active_shares = vec![
            (alice_addr, alice_share),
            (bob_addr, bob_share),
            (carol_addr, carol_share),
            (bob_taxes_addr, bob_taxes_share),
        ];
        let surviving = resolve_unshare_keyring_readers(&cluster.client, &active_shares, carol_addr)
            .await
            .expect("resolve unshare readers");
        assert_eq!(surviving.len(), 1);
        let photos_surviving = surviving.get(&photos_scope).expect("photos scope kept");
        assert_eq!(photos_surviving.len(), 1);
        assert_eq!(photos_surviving[0].reader, alice.address());
        assert!(!surviving.contains_key(&taxes_scope));

        // Build K_next at encryption_index = 1 and confirm alice decrypts while carol/bob cannot.
        let rotated_tape = make_tape(&cassette, 12, 0, 1);
        put_tape(&cluster, &cassette, &rotated_tape);
        let k_next = build_keyring(
            cassette.signing_key(),
            &enc,
            cassette.address(),
            12,
            0,
            1,
            b"photos",
            true,
            photos_surviving,
        )
        .expect("build k_next hybrid pq keyring");
        cluster.hold(
            inline_track(
                cassette.address(),
                KeyKind::Share,
                keyring_key_hash(photos_scope, 1),
                1,
                TrackFlags::PRIVATE,
                &k_next,
            ),
            &k_next,
        );
        let alice_next = cluster
            .client
            .decrypt_share(&ShareInfo::from_onchain(alice_addr, &alice_share), &alice)
            .await
            .expect("alice decrypts k_next");
        assert_eq!(alice_next.encryption_index(), 1);
        assert!(matches!(
            cluster
                .client
                .decrypt_share(&ShareInfo::from_onchain(carol_addr, &carol_share), &carol)
                .await,
            Err(TapedriveError::Privacy(PrivacyError::Share(
                ShareError::ReaderNotFound
            )))
        ));
    }

    // Unopenable delegate-signed keyrings are skipped, while unopenable authority keyrings fail hard.
    #[tokio::test]
    async fn delegate_keyring_skipped() {
        let cluster = Cluster::new();
        let cassette = new_tape_key();
        let delegate = new_ed_key();
        let other_enc = new_tape_key().encryption_key().unwrap().unwrap();
        let enc = cassette.encryption_key().unwrap().unwrap();
        let alice = new_ed_key();
        let (_, _, photos_scope) =
            parse_and_encrypt_scope(&enc, &cassette.address(), FOLDER).unwrap();
        let (_, _, other_scope) =
            parse_and_encrypt_scope(&other_enc, &cassette.address(), b"secret/").unwrap();

        let mut tape = make_tape(&cassette, 21, 0, 0);
        tape.delegate = delegate.address();

        let owner_kr = build_keyring(
            cassette.signing_key(),
            &enc,
            cassette.address(),
            21,
            0,
            0,
            b"photos",
            true,
            &[ReaderEncryptionKey::from_signing_key(&alice)],
        )
        .unwrap();
        let delegate_kr = build_keyring(
            &delegate,
            &other_enc,
            cassette.address(),
            21,
            0,
            0,
            b"secret",
            true,
            &[ReaderEncryptionKey::from_signing_key(&alice)],
        )
        .unwrap();

        let t0 = inline_track(
            cassette.address(),
            KeyKind::Share,
            keyring_key_hash(photos_scope, 0),
            0,
            TrackFlags::PRIVATE,
            &owner_kr,
        );
        let t1 = inline_track(
            cassette.address(),
            KeyKind::Share,
            keyring_key_hash(other_scope, 0),
            1,
            TrackFlags::PRIVATE,
            &delegate_kr,
        );
        tape.tracks.append(&t0).unwrap();
        tape.tracks.append(&t1).unwrap();
        put_tape(&cluster, &cassette, &tape);
        cluster.hold(t0, &owner_kr);
        cluster.hold(t1, &delegate_kr);

        let discovered = discover_tape_shares(&cluster.client, &enc, cassette.address())
            .await
            .expect("delegate keyring skipped");
        assert_eq!(discovered.scopes.len(), 1);
        assert!(discovered.scopes.contains_key(&photos_scope));

        // Wrong encryption key against an authority-signed keyring must still fail hard.
        let err = discover_tape_shares(&cluster.client, &other_enc, cassette.address())
            .await
            .err()
            .expect("authority keyring failure must propagate");
        assert!(matches!(err, TapedriveError::Privacy(PrivacyError::Share(_))));
    }

    // Shares signed by a revoked delegate are treated as stale and omitted from list_shared.
    #[tokio::test]
    async fn revoked_delegate_shares_ignored() {
        let cluster = Cluster::new();
        let cassette = new_tape_key();
        let old_delegate = new_ed_key();
        let alice = new_ed_key();
        let enc = cassette.encryption_key().unwrap().unwrap();
        let (_, _, scope) = parse_and_encrypt_scope(&enc, &cassette.address(), FOLDER).unwrap();

        let tape = make_tape(&cassette, 22, 0, 0);
        put_tape(&cluster, &cassette, &tape);

        let mut share = make_share(
            cassette.address(),
            &tape,
            alice.address(),
            scope,
            unix_now() + 3600,
        );
        share.signer = old_delegate.address();
        let share_addr = put_share(&cluster, &share);
        cluster.shelf.lock().unwrap().shares.push(to_list_item(&share));

        let listed = cluster.client.list_shared(&cassette.address()).await.unwrap();
        assert!(listed.is_empty());

        let discovered = discover_tape_shares(&cluster.client, &enc, cassette.address())
            .await
            .unwrap();
        assert!(discovered.active_shares.is_empty());
        assert_eq!(discovered.stale_shares.len(), 1);
        assert_eq!(discovered.stale_shares[0].0, share_addr);
    }

    // preflight_keyring_writes rejects tapes without enough byte capacity or track slots.
    #[test]
    fn preflight_rejects_full_tape() {
        let cassette = new_tape_key();
        let mut tape = make_tape(&cassette, 23, 0, 0);
        tape.capacity = StorageUnits::from_bytes(100);
        tape.used = StorageUnits::from_bytes(90);

        let err = preflight_keyring_writes(&tape, &[(Hash::default(), vec![0u8; 20])])
            .expect_err("insufficient bytes");
        assert!(matches!(err, TapedriveError::InsufficientCapacity { .. }));

        tape.capacity = StorageUnits::from_bytes(10_000);
        tape.used = StorageUnits::from_bytes(0);
        tape.tracks.tree.next_index = MAX_TRACKS_PER_TAPE;
        let err = preflight_keyring_writes(&tape, &[(Hash::default(), vec![0u8; 10])])
            .expect_err("insufficient track slots");
        assert!(matches!(err, TapedriveError::InsufficientCapacity { .. }));
    }

    // Prior-index keyrings populate fallback_scopes and recover active readers without polluting scopes.
    #[tokio::test]
    async fn discover_fallback_scope() {
        let cluster = Cluster::new();
        let cassette = new_tape_key();
        let enc = cassette.encryption_key().unwrap().unwrap();
        let alice = new_ed_key();
        let (_, _, scope) = parse_and_encrypt_scope(&enc, &cassette.address(), FOLDER).unwrap();

        let mut tape = make_tape(&cassette, 24, 0, 1);
        let k0 = build_keyring(
            cassette.signing_key(),
            &enc,
            cassette.address(),
            24,
            0,
            0,
            b"photos",
            true,
            &[ReaderEncryptionKey::from_signing_key(&alice)],
        )
        .unwrap();
        let t0 = inline_track(
            cassette.address(),
            KeyKind::Share,
            keyring_key_hash(scope, 0),
            0,
            TrackFlags::PRIVATE,
            &k0,
        );
        tape.tracks.append(&t0).unwrap();
        put_tape(&cluster, &cassette, &tape);
        cluster.hold(t0, &k0);

        let share = make_share(
            cassette.address(),
            &tape,
            alice.address(),
            scope,
            unix_now() + 3600,
        );
        put_share(&cluster, &share);

        let discovered = discover_tape_shares(&cluster.client, &enc, cassette.address())
            .await
            .unwrap();
        assert!(discovered.scopes.is_empty());
        assert_eq!(discovered.active_shares.len(), 1);
        let meta = discovered
            .fallback_scopes
            .get(&scope)
            .expect("fallback scope recovered");
        assert_eq!(meta.plain_path, b"photos");
        assert!(meta.is_folder);
    }

    #[test]
    fn encryption_index_overflow_returns_invalid_argument() {
        assert_eq!(to_encryption_index(u64::from(u16::MAX)).unwrap(), u16::MAX);
        let err = to_encryption_index(u64::from(u16::MAX) + 1)
            .expect_err("overflowing encryption_index must fail");
        assert!(matches!(err, TapedriveError::InvalidArgument(_)));
        assert!(err.to_string().contains("65536"));
    }
}
