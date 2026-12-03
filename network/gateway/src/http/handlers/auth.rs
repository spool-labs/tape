//! Private-read authorization (`Authorization: Tapedrive <ReadAuth>`),
//! verbatim upstream forwarding context, delegated S3 `ReadAuth` issuance,
//! and on-chain share listing routes.
//!
//! End-user gateway clients present `Authorization: Tapedrive <base64(ReadAuth)>`
//! (and, only for raw chunk slice fetches under a folder share, `x-tape-object-name`).
//! The gateway verifies the proof at the edge against `tape.is_operator` or active
//! on-chain `Share` grants in the local store + pending overlay, then forwards the
//! exact same `ReadAuth` header upstream to storage nodes over its own staked mTLS
//! connection — no `tape.delegate` key is required on public or paid gateways.

use std::future::Future;

use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use tape_core::share::{is_path_covering, unix_now};
use tape_core::tape::TapeFlags;
use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags};
use tape_core::types::tls::NetworkTlsPubkey;
use tape_crypto::address::Address;
use tape_node::features::block::pending_tracks::PendingTracks;
use tape_node::features::http::handlers::share::{
    active_share_items_by_reader, active_share_items_by_tape,
};
use tape_node::features::http::privacy::{lookup_track_object_name, share_covers_track};
use tape_protocol::Api;
use tape_protocol::api::{
    AUTHORIZATION_HEADER, AuthError, ListSharesResponse, OBJECT_NAME_HEADER,
    READ_AUTH_DEFAULT_TTL_SECS, ReadAuth, decode_object_name, parse_authorization_header,
    with_object_name, with_read_auth,
};
use tape_rpc::Rpc;
use tape_store::TapeStore;
use tape_store::ops::{TapeOps, track_has_left};
use tape_store::types::TapeInfo;
use tape_store_api::Store;

use crate::http::error::RouteError;
use crate::http::handlers::s3::write::S3WriteContext;
use crate::http::handlers::track::parse_address;
use crate::http::handlers::{binary_response, store_error};
use crate::http::state::AppState;

/// Verified upstream forwarding context produced by gateway edge authorization
/// (or by delegated S3 `ReadAuth` issuance).
///
/// Public reads produce `UpstreamAuth::default()` (`read_auth: None, object_name: None`).
/// Private reads carry the `ReadAuth` to forward verbatim as `Authorization: Tapedrive ...`
/// plus the stored object name to attach as `x-tape-object-name` on folder-shared
/// `KeyKind::Chunk` upstream fetches.
///
/// Streaming response bodies must clone and capture `UpstreamAuth` inside each
/// lazy/spawned chunk future so task-locals are never dropped when the handler
/// returns `Response`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct UpstreamAuth {
    pub read_auth: Option<ReadAuth>,
    pub object_name: Option<Vec<u8>>,
}

impl UpstreamAuth {
    /// Wrap a delegated `ReadAuth` (used by S3 Flow #4; operators never need `x-tape-object-name`).
    pub fn for_read_auth(read_auth: Option<ReadAuth>) -> Self {
        Self {
            read_auth,
            object_name: None,
        }
    }

    /// Run `future` with `self.read_auth` and `self.object_name` installed in task-locals
    /// so outbound peer requests carry `Authorization: Tapedrive ...` and `x-tape-object-name`.
    pub async fn scope<F: Future>(self, future: F) -> F::Output {
        with_read_auth(self.read_auth, with_object_name(self.object_name, future)).await
    }
}

/// Admit a read of one track and return the [`UpstreamAuth`] to forward to storage nodes.
///
/// A public track passes with `UpstreamAuth::default()`. A private track requires
/// `Authorization: Tapedrive <base64(ReadAuth)>` signed by either a tape operator
/// (`authority` or `delegate`) or an active, unexpired on-chain `Share` grant covering
/// `track`. The verified `ReadAuth` is returned verbatim so even non-delegate gateways
/// forward it upstream over their own staked mTLS connection.
///
/// By-name routes (`/bucket/{tape}/{key}`, `/site/{tape}/{path}`) pass the object's stored
/// name as `name`. By-address routes (`/object/{track}`, `/v1/tracks/{id}/...`) pass `None`:
/// `KeyKind::Name` resolves automatically from `ObjectMetadataCol` / `PendingTracks`, while
/// `KeyKind::Chunk` folder shares read `x-tape-object-name`.
pub fn authorize_signed_read<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    headers: &HeaderMap,
    track_addr: Address,
    track: &CompressedTrack,
    name: Option<&[u8]>,
) -> Result<UpstreamAuth, RouteError> {
    if !track.is_private() {
        return Ok(UpstreamAuth::default());
    }

    let tape = tape_for_track(state, track)?;
    admit_signed_track_read(
        state.context.store.as_ref(),
        state.context.pending.as_ref(),
        headers,
        &tape,
        track_addr,
        track,
        name,
        unix_now(),
    )
}

/// Admit a read of an object the write queue still holds.
///
/// The object lands as a `Name` track whose `key_hash` is `hash(name)`, with its tape's flags
/// and its own `flags`, so when either makes it private it takes the same `ReadAuth` its
/// track will.
pub fn authorize_signed_queued_read<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    headers: &HeaderMap,
    tape: Address,
    name: &[u8],
    flags: u64,
) -> Result<(), RouteError> {
    let info = tape_info(state, tape)?;
    admit_signed_queued_read(
        state.context.store.as_ref(),
        state.context.pending.as_ref(),
        info.as_ref(),
        flags,
        headers,
        tape,
        name,
        unix_now(),
    )
}

/// Active, unexpired share grants on a tape (`GET /v1/tapes/{tape_id}/shares`).
pub async fn list_shares_by_tape<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(tape_id): Path<String>,
) -> Result<impl IntoResponse, RouteError> {
    list_shares_by_tape_at(
        state.context.store.as_ref(),
        state.context.pending.as_ref(),
        &tape_id,
        unix_now(),
    )
}

/// Active, unexpired share grants issued to a reader (`GET /v1/readers/{reader_id}/shares`).
pub async fn list_shares_by_reader<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(reader_id): Path<String>,
) -> Result<impl IntoResponse, RouteError> {
    list_shares_by_reader_at(
        state.context.store.as_ref(),
        state.context.pending.as_ref(),
        &reader_id,
        unix_now(),
    )
}

fn list_shares_by_tape_at<Db: Store>(
    store: &TapeStore<Db>,
    pending: &PendingTracks,
    tape_id: &str,
    now: i64,
) -> Result<Response, RouteError> {
    let tape = parse_address(tape_id, "tape id")?;
    let shares = active_share_items_by_tape(store, pending, tape, now).map_err(store_error)?;
    Ok(binary_response(&ListSharesResponse { shares })?.into_response())
}

fn list_shares_by_reader_at<Db: Store>(
    store: &TapeStore<Db>,
    pending: &PendingTracks,
    reader_id: &str,
    now: i64,
) -> Result<Response, RouteError> {
    let reader = parse_address(reader_id, "reader id")?;
    let shares = active_share_items_by_reader(store, pending, reader, now).map_err(store_error)?;
    Ok(binary_response(&ListSharesResponse { shares })?.into_response())
}

/// Whether a tape's writes land private. A tape this gateway hasn't seen counts as private.
pub fn is_private_tape(info: Option<&TapeInfo>) -> bool {
    info.is_none_or(|info| TapeFlags::is_private(info.flags))
}

/// Whether a queued object lands private: its tape is private, or its upload marked it with `flags`.
pub fn is_private_queued(info: Option<&TapeInfo>, flags: u64) -> bool {
    is_private_tape(info) || TrackFlags::is_private(flags)
}

/// Add the private flag to a write's flags when the store shows its tape as private.
pub fn with_tape_privacy(info: Option<&TapeInfo>, flags: u64) -> u64 {
    match info.is_some_and(|info| TapeFlags::is_private(info.flags)) {
        true => flags | TrackFlags::PRIVATE,
        false => flags,
    }
}

/// Load a tape with pending writes applied.
pub fn tape_info<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: Address,
) -> Result<Option<TapeInfo>, RouteError> {
    let in_store = state
        .context
        .store
        .get_tape(tape)
        .map_err(|error| RouteError::Internal(format!("get tape: {error}")))?;

    Ok(state.context.pending.apply_to_tape(tape, in_store))
}

/// Load a track's tape with pending writes applied.
pub fn tape_for_track<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    track: &CompressedTrack,
) -> Result<TapeInfo, RouteError> {
    tape_info(state, track.tape)?.ok_or_else(unknown_tape)
}

/// Sign a short-lived `ReadAuth` for this gateway's delegated S3 upstream fetches (Flow #4).
///
/// A tape whose authority or delegate matches this gateway's configured `write_ctx`
/// signer lets it issue a `ReadAuth` scoped to `tape`.
pub fn delegate_read_auth<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: Address,
    info: &TapeInfo,
) -> Option<ReadAuth> {
    issue_delegate_read_auth(state.write_ctx.as_deref(), tape, info, unix_now())
}

fn issue_delegate_read_auth(
    write_ctx: Option<&S3WriteContext>,
    tape: Address,
    info: &TapeInfo,
    now: i64,
) -> Option<ReadAuth> {
    let write_ctx = write_ctx?;
    let signer_tls = NetworkTlsPubkey::new(write_ctx.delegate_address().to_bytes());
    if !info.is_operator(signer_tls) {
        return None;
    }

    let expiry = now.saturating_add(READ_AUTH_DEFAULT_TTL_SECS);
    write_ctx.issue_read_auth(tape, expiry).ok()
}

#[allow(clippy::too_many_arguments)]
fn admit_signed_track_read<Db: Store>(
    store: &TapeStore<Db>,
    pending: &PendingTracks,
    headers: &HeaderMap,
    info: &TapeInfo,
    track_addr: Address,
    track: &CompressedTrack,
    name: Option<&[u8]>,
    now: i64,
) -> Result<UpstreamAuth, RouteError> {
    if !track.is_private() {
        return Ok(UpstreamAuth::default());
    }

    if track.is_invalidated() {
        return Err(RouteError::Forbidden("track has been invalidated".into()));
    }

    if track_has_left(Some(info), track) {
        return Err(RouteError::Forbidden(
            "track is no longer on this tape".into(),
        ));
    }

    let auth = verify_read_auth(headers, track.tape, now)?;
    let header_name = read_object_name(headers)?;
    let resolved_name = match name {
        Some(name) => Some(name.to_vec()),
        None if matches!(track.key_kind_enum(), Some(KeyKind::Name)) => {
            lookup_track_object_name(store, pending, track_addr)
                .map_err(store_error)?
                .or(header_name)
        }
        None => header_name,
    };

    let signer_tls = NetworkTlsPubkey::new(auth.signer.to_bytes());
    if info.is_operator(signer_tls) {
        return Ok(UpstreamAuth {
            read_auth: Some(auth),
            object_name: resolved_name,
        });
    }

    let shares = pending
        .active_shares_for_tape_and_reader(store, track.tape, info, auth.signer, now)
        .map_err(store_error)?;

    if share_covers_track(&shares, info, track, resolved_name.as_deref()) {
        Ok(UpstreamAuth {
            read_auth: Some(auth),
            object_name: resolved_name,
        })
    } else {
        Err(RouteError::Forbidden("private track access denied".into()))
    }
}

#[allow(clippy::too_many_arguments)]
fn admit_signed_queued_read<Db: Store>(
    store: &TapeStore<Db>,
    pending: &PendingTracks,
    info: Option<&TapeInfo>,
    flags: u64,
    headers: &HeaderMap,
    tape: Address,
    name: &[u8],
    now: i64,
) -> Result<(), RouteError> {
    if !is_private_queued(info, flags) {
        return Ok(());
    }

    let info = info.ok_or_else(unknown_tape)?;
    let auth = verify_read_auth(headers, tape, now)?;

    if info.is_operator(NetworkTlsPubkey::new(auth.signer.to_bytes())) {
        return Ok(());
    }

    let shares = pending
        .active_shares_for_tape_and_reader(store, tape, info, auth.signer, now)
        .map_err(store_error)?;

    if shares.iter().any(|(key, _)| is_path_covering(key.key_hash, name)) {
        Ok(())
    } else {
        Err(RouteError::Forbidden("private track access denied".into()))
    }
}

/// Extract and verify `Authorization: Tapedrive <base64(ReadAuth)>` for `tape` at `now`.
fn verify_read_auth(headers: &HeaderMap, tape: Address, now: i64) -> Result<ReadAuth, RouteError> {
    let raw = headers
        .get(AUTHORIZATION_HEADER)
        .ok_or_else(|| {
            RouteError::Forbidden(format!(
                "private track requires {AUTHORIZATION_HEADER}: Tapedrive"
            ))
        })?
        .to_str()
        .map_err(|_| forbidden(AuthError::Malformed))?;

    let auth = parse_authorization_header(raw)
        .map_err(forbidden)?
        .ok_or_else(|| {
            RouteError::Forbidden(format!(
                "private track requires {AUTHORIZATION_HEADER}: Tapedrive"
            ))
        })?;

    auth.verify(tape, now).map_err(forbidden)?;
    Ok(auth)
}

pub fn unknown_tape() -> RouteError {
    RouteError::Forbidden("tape is not known to this gateway".into())
}

/// Parse the optional `x-tape-object-name` header of a by-address read.
fn read_object_name(headers: &HeaderMap) -> Result<Option<Vec<u8>>, RouteError> {
    let Some(value) = headers.get(OBJECT_NAME_HEADER) else {
        return Ok(None);
    };
    let encoded = value.to_str().map_err(|_| forbidden(AuthError::Malformed))?;
    decode_object_name(encoded).map(Some).map_err(forbidden)
}

fn forbidden(error: AuthError) -> RouteError {
    RouteError::Forbidden(error.reason().into())
}

#[cfg(test)]
mod tests {
    use super::*;

    use axum::body::to_bytes;
    use axum::http::StatusCode;
    use tape_core::share::keyring_key_hash;
    use tape_core::snapshot::replay::ReplayTrackObject;
    use tape_core::spooler::VirtualGroup;
    use tape_core::track::data::BlobData;
    use tape_core::track::types::{KeyKind, TrackState, ValueKind};
    use tape_core::types::{
        ContentType, EpochNumber, SlotNumber, StorageUnits, TapeNumber, TrackNumber,
    };
    use tape_crypto::Hash;
    use tape_crypto::ed25519::{Keypair, SecretKey, Signature};
    use tape_crypto::hash::hash;
    use tape_protocol::api::{
        READ_AUTH_MAX_TTL_SECS, encode_object_name, format_authorization_header,
    };
    use tape_sdk::keys::helpers::ensure_ed25519_keypair;
    use tape_store::ops::{ObjectMetadataOps, ShareOps};
    use tape_store::types::{ObjectMetadata, ShareKey, ShareRecord};
    use tape_store_memory::MemoryStore;
    use tempfile::tempdir;

    const NOW: i64 = 1_800_000_000;
    const FOLDER: &[u8] = b"photos/";
    const FOLDER_FILE: &[u8] = b"photos/a.jpg";

    fn keypair(seed: u8) -> Keypair {
        Keypair::from_secret(SecretKey::from_bytes([seed; 32]))
    }

    fn authority() -> Keypair {
        keypair(0x09)
    }

    fn delegate() -> Keypair {
        keypair(0x0a)
    }

    fn reader() -> Keypair {
        keypair(0x0b)
    }

    fn tape_row(flags: u64) -> TapeInfo {
        TapeInfo {
            authority: authority().pubkey().address(),
            delegate: delegate().pubkey().address(),
            rewind_count: 1,
            encryption_index: 2,
            ..TapeInfo::new(TapeNumber(1), flags, EpochNumber(10), TrackNumber(5))
        }
    }

    fn signed_headers_at(signer: &Keypair, tape: Address, expiry: i64) -> (ReadAuth, HeaderMap) {
        let auth = ReadAuth::issue(signer, tape, expiry);
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION_HEADER,
            format_authorization_header(&auth)
                .parse()
                .expect("header value"),
        );
        (auth, headers)
    }

    fn private_track(tape: Address, key_hash: Hash, key_kind: KeyKind) -> CompressedTrack {
        CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            key_hash,
            track_number: TrackNumber(0),
            key_kind: key_kind as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::PRIVATE as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(1024),
            group: VirtualGroup(0),
            value_hash: Hash::new_unique(),
        }
    }

    fn active_share(expiry: i64) -> ShareRecord {
        ShareRecord {
            tape_number: TapeNumber(1),
            tape_rewind_count: 1,
            signer: authority().pubkey().address(),
            rent_payer: authority().pubkey().address(),
            expiry,
        }
    }

    struct Env {
        store: TapeStore<MemoryStore>,
        pending: PendingTracks,
        tape: Address,
    }

    impl Env {
        fn new() -> Self {
            Self {
                store: TapeStore::new(MemoryStore::new()),
                pending: PendingTracks::new(),
                tape: Address::new_unique(),
            }
        }

        fn grant_store(&self, reader: Address, scope_hash: Hash, record: ShareRecord) {
            self.store
                .put_share(ShareKey::new(self.tape, reader, scope_hash), record)
                .expect("put share");
        }

        fn grant_pending(
            &self,
            slot: u64,
            reader: Address,
            scope_hash: Hash,
            record: ShareRecord,
        ) {
            self.pending.apply_share_created(
                SlotNumber(slot),
                ShareKey::new(self.tape, reader, scope_hash),
                record,
            );
        }

        fn admit_queued(
            &self,
            info: Option<&TapeInfo>,
            flags: u64,
            headers: &HeaderMap,
            name: &[u8],
            now: i64,
        ) -> Result<(), RouteError> {
            admit_signed_queued_read(
                &self.store,
                &self.pending,
                info,
                flags,
                headers,
                self.tape,
                name,
                now,
            )
        }

        fn admit_track(
            &self,
            info: &TapeInfo,
            headers: &HeaderMap,
            track_addr: Address,
            track: &CompressedTrack,
            name: Option<&[u8]>,
            now: i64,
        ) -> Result<UpstreamAuth, RouteError> {
            admit_signed_track_read(
                &self.store,
                &self.pending,
                headers,
                info,
                track_addr,
                track,
                name,
                now,
            )
        }
    }

    // valid Authorization: Tapedrive header verifies; missing, non-Tapedrive, expired, wrong-tape, tampered, or malformed headers are refused
    #[test]
    fn verify_read_auth_header_cases() {
        let tape = Address::new_unique();
        let (auth, headers) = signed_headers_at(&reader(), tape, NOW + 60);

        assert_eq!(verify_read_auth(&headers, tape, NOW).expect("valid"), auth);

        // Missing header
        let missing = verify_read_auth(&HeaderMap::new(), tape, NOW).expect_err("missing");
        assert!(missing.to_string().contains(AUTHORIZATION_HEADER));

        // Non-Tapedrive scheme (e.g. S3 SigV4) is not malformed, just insufficient for a private native read
        let mut sigv4 = HeaderMap::new();
        sigv4.insert(
            AUTHORIZATION_HEADER,
            "AWS4-HMAC-SHA256 Credential=AKIA/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abcd"
                .parse()
                .unwrap(),
        );
        assert!(matches!(
            verify_read_auth(&sigv4, tape, NOW),
            Err(RouteError::Forbidden(_))
        ));

        // Malformed Tapedrive header
        let mut bad = HeaderMap::new();
        bad.insert(AUTHORIZATION_HEADER, "Tapedrive not-base64!".parse().unwrap());
        assert!(matches!(
            verify_read_auth(&bad, tape, NOW),
            Err(RouteError::Forbidden(_))
        ));

        // Wrong tape, expired, too far ahead, tampered signature
        assert!(matches!(
            verify_read_auth(&headers, Address::new_unique(), NOW),
            Err(RouteError::Forbidden(_))
        ));
        assert!(matches!(
            verify_read_auth(&headers, tape, NOW + 60),
            Err(RouteError::Forbidden(_))
        ));
        let (_, too_far) = signed_headers_at(&reader(), tape, NOW + READ_AUTH_MAX_TTL_SECS + 1);
        assert!(matches!(
            verify_read_auth(&too_far, tape, NOW),
            Err(RouteError::Forbidden(_))
        ));

        let mut tampered = auth;
        let mut sig = tampered.signature.to_bytes();
        sig[0] ^= 0xff;
        tampered.signature = Signature::from_bytes(sig).expect("sig");
        let mut tampered_headers = HeaderMap::new();
        tampered_headers.insert(
            AUTHORIZATION_HEADER,
            format_authorization_header(&tampered).parse().unwrap(),
        );
        assert!(matches!(
            verify_read_auth(&tampered_headers, tape, NOW),
            Err(RouteError::Forbidden(_))
        ));
    }

    // authority and delegate can read any private track (including Value/System) and queued object,
    // and the exact client ReadAuth is returned verbatim for upstream forwarding (no delegate key needed on gateway!)
    #[test]
    fn operator_reads_any_private_track_and_forwards_read_auth_verbatim() {
        let env = Env::new();
        let info = tape_row(TapeFlags::PRIVATE);

        for op in [authority(), delegate()] {
            let (expected_auth, headers) = signed_headers_at(&op, env.tape, NOW + 60);
            for kind in [
                KeyKind::Name,
                KeyKind::Chunk,
                KeyKind::Share,
                KeyKind::Value,
                KeyKind::System,
            ] {
                let track = private_track(env.tape, Hash::new_unique(), kind);
                let forwarded = env
                    .admit_track(&info, &headers, Address::new_unique(), &track, None, NOW)
                    .expect("operator admitted");
                assert_eq!(forwarded.read_auth, Some(expected_auth));
            }
            assert!(
                env.admit_queued(Some(&info), TrackFlags::NONE, &headers, b"notes.txt", NOW)
                    .is_ok()
            );
        }
    }

    // a queued object on a public tape needs no reader headers
    #[test]
    fn queued_public() {
        let env = Env::new();
        let info = tape_row(TapeFlags::NONE);

        assert!(
            env.admit_queued(
                Some(&info),
                TrackFlags::NONE,
                &HeaderMap::new(),
                b"notes.txt",
                NOW
            )
            .is_ok()
        );
    }

    // a queued object on a private tape is refused to an unsigned caller
    #[test]
    fn queued_private_unsigned() {
        let env = Env::new();
        let info = tape_row(TapeFlags::PRIVATE);

        let refused = env.admit_queued(
            Some(&info),
            TrackFlags::NONE,
            &HeaderMap::new(),
            b"notes.txt",
            NOW,
        );

        assert!(matches!(refused, Err(RouteError::Forbidden(_))));
    }

    // a reader with an active share reads a queued private object and is refused for other names
    #[test]
    fn queued_private_signed_and_other_key() {
        let env = Env::new();
        let info = tape_row(TapeFlags::PRIVATE);
        let reader_addr = reader().pubkey().address();
        let (_, headers) = signed_headers_at(&reader(), env.tape, NOW + 60);
        env.grant_store(reader_addr, hash(b"notes.txt"), active_share(NOW + 120));

        assert!(
            env.admit_queued(Some(&info), TrackFlags::NONE, &headers, b"notes.txt", NOW)
                .is_ok()
        );
        assert!(matches!(
            env.admit_queued(Some(&info), TrackFlags::NONE, &headers, b"other.txt", NOW),
            Err(RouteError::Forbidden(_))
        ));
    }

    // a queued object on a tape the gateway hasn't seen is refused, even to a signed caller
    #[test]
    fn queued_unknown_tape() {
        let env = Env::new();
        let (_, headers) = signed_headers_at(&reader(), env.tape, NOW + 60);

        assert!(matches!(
            env.admit_queued(None, TrackFlags::NONE, &headers, b"notes.txt", NOW),
            Err(RouteError::Forbidden(_))
        ));
    }

    // a queued object lands private when its tape is private, when its upload marked it, or
    // when the gateway hasn't seen its tape
    #[test]
    fn queued_privacy() {
        let public = tape_row(TapeFlags::NONE);
        let immutable = tape_row(TapeFlags::IMMUTABLE);
        let private = tape_row(TapeFlags::PRIVATE);

        assert!(!is_private_queued(Some(&public), TrackFlags::NONE));
        assert!(!is_private_queued(Some(&immutable), TrackFlags::IMMUTABLE));
        assert!(is_private_queued(Some(&public), TrackFlags::PRIVATE));
        assert!(is_private_queued(Some(&private), TrackFlags::NONE));
        assert!(is_private_queued(Some(&private), TrackFlags::PRIVATE));
        assert!(is_private_queued(None, TrackFlags::NONE));
    }

    // a queued object marked private on a public tape requires an active share
    #[test]
    fn queued_marked_private() {
        let env = Env::new();
        let info = tape_row(TapeFlags::NONE);
        let reader_addr = reader().pubkey().address();
        let (_, headers) = signed_headers_at(&reader(), env.tape, NOW + 60);

        assert!(matches!(
            env.admit_queued(
                Some(&info),
                TrackFlags::PRIVATE,
                &HeaderMap::new(),
                b"notes.txt",
                NOW
            ),
            Err(RouteError::Forbidden(_))
        ));
        assert!(matches!(
            env.admit_queued(Some(&info), TrackFlags::PRIVATE, &headers, b"notes.txt", NOW),
            Err(RouteError::Forbidden(_))
        ));

        env.grant_pending(7, reader_addr, hash(b"notes.txt"), active_share(NOW + 120));
        assert!(
            env.admit_queued(Some(&info), TrackFlags::PRIVATE, &headers, b"notes.txt", NOW)
                .is_ok()
        );
        assert!(matches!(
            env.admit_queued(Some(&info), TrackFlags::PRIVATE, &headers, b"other.txt", NOW),
            Err(RouteError::Forbidden(_))
        ));
    }

    // a folder share reads a queued private object in its folder, and none outside it
    #[test]
    fn queued_folder() {
        let env = Env::new();
        let info = tape_row(TapeFlags::PRIVATE);
        let reader_addr = reader().pubkey().address();
        let (_, headers) = signed_headers_at(&reader(), env.tape, NOW + 60);
        env.grant_pending(10, reader_addr, hash(FOLDER), active_share(NOW + 120));

        assert!(
            env.admit_queued(Some(&info), TrackFlags::NONE, &headers, FOLDER_FILE, NOW)
                .is_ok()
        );
        assert!(matches!(
            env.admit_queued(Some(&info), TrackFlags::NONE, &headers, b"photos2/a.jpg", NOW),
            Err(RouteError::Forbidden(_))
        ));
        assert!(matches!(
            env.admit_queued(Some(&info), TrackFlags::NONE, &headers, b"notes.txt", NOW),
            Err(RouteError::Forbidden(_))
        ));
    }

    // folder shares resolve KeyKind::Name via URL or ObjectMetadataCol/PendingTracks (zero header!),
    // KeyKind::Chunk via x-tape-object-name, and forward both ReadAuth and object_name upstream
    #[test]
    fn folder_share_by_name_metadata_and_header() {
        let env = Env::new();
        let info = tape_row(TapeFlags::PRIVATE);
        let reader_addr = reader().pubkey().address();
        env.grant_store(reader_addr, hash(FOLDER), active_share(NOW + 120));

        let (bob_auth, headers) = signed_headers_at(&reader(), env.tape, NOW + 60);
        let photo_addr = Address::new_unique();
        let pending_photo_addr = Address::new_unique();
        let unindexed_photo_addr = Address::new_unique();
        let chunk_addr = Address::new_unique();
        let sibling_addr = Address::new_unique();

        let photo = private_track(env.tape, hash(FOLDER_FILE), KeyKind::Name);
        let pending_photo = private_track(env.tape, hash(b"photos/pending.jpg"), KeyKind::Name);
        let chunk = private_track(env.tape, hash(FOLDER_FILE), KeyKind::Chunk);
        let sibling = private_track(env.tape, hash(b"photos2/a.jpg"), KeyKind::Name);

        env.store
            .put_object_metadata(
                photo_addr,
                ObjectMetadata {
                    name: FOLDER_FILE.to_vec(),
                    content_type: ContentType::ImageJpeg,
                },
            )
            .expect("put metadata");
        env.pending.apply_register_with_object(
            SlotNumber(4),
            pending_photo_addr,
            pending_photo,
            BlobData::Inline(vec![1]),
            Some(ReplayTrackObject {
                name: b"photos/pending.jpg".to_vec(),
                content_type: ContentType::ImageJpeg,
                logical_size: StorageUnits::from_bytes(1),
            }),
            Some(NOW),
        );

        // By-name route passes name directly and returns both ReadAuth and object_name for chunk fetches.
        let by_name = env
            .admit_track(&info, &headers, unindexed_photo_addr, &photo, Some(FOLDER_FILE), NOW)
            .expect("by-name allowed");
        assert_eq!(by_name.read_auth, Some(bob_auth));
        assert_eq!(by_name.object_name.as_deref(), Some(FOLDER_FILE));

        assert!(matches!(
            env.admit_track(
                &info,
                &headers,
                sibling_addr,
                &sibling,
                Some(b"photos2/a.jpg"),
                NOW
            ),
            Err(RouteError::Forbidden(_))
        ));

        // By-address KeyKind::Name resolves automatically from ObjectMetadataCol and PendingTracks (no header needed!)
        let from_meta = env
            .admit_track(&info, &headers, photo_addr, &photo, None, NOW)
            .expect("resolved from ObjectMetadataCol");
        assert_eq!(from_meta.read_auth, Some(bob_auth));
        assert_eq!(from_meta.object_name.as_deref(), Some(FOLDER_FILE));

        let from_pending = env
            .admit_track(&info, &headers, pending_photo_addr, &pending_photo, None, NOW)
            .expect("resolved from PendingTracks");
        assert_eq!(from_pending.read_auth, Some(bob_auth));
        assert_eq!(
            from_pending.object_name.as_deref(),
            Some(b"photos/pending.jpg".as_slice())
        );

        // KeyKind::Chunk by-address route requires x-tape-object-name header.
        assert!(matches!(
            env.admit_track(&info, &headers, chunk_addr, &chunk, None, NOW),
            Err(RouteError::Forbidden(_))
        ));

        let mut with_header = headers.clone();
        with_header.insert(
            OBJECT_NAME_HEADER,
            encode_object_name(FOLDER_FILE)
                .parse()
                .expect("header value"),
        );
        let chunk_admitted = env
            .admit_track(&info, &with_header, chunk_addr, &chunk, None, NOW)
            .expect("chunk allowed with header");
        assert_eq!(chunk_admitted.read_auth, Some(bob_auth));
        assert_eq!(chunk_admitted.object_name.as_deref(), Some(FOLDER_FILE));

        // Spoofed header pointing at another track's key_hash is refused.
        assert!(matches!(
            env.admit_track(&info, &with_header, sibling_addr, &sibling, None, NOW),
            Err(RouteError::Forbidden(_))
        ));

        // Junk base64 in header is refused.
        let mut junk = headers;
        junk.insert(
            OBJECT_NAME_HEADER,
            "not base64!".parse().expect("header value"),
        );
        assert!(matches!(
            env.admit_track(&info, &junk, photo_addr, &photo, None, NOW),
            Err(RouteError::Forbidden(_))
        ));
    }

    // a file share opens Name and Chunk tracks without x-tape-object-name, and refuses Value/System
    #[test]
    fn file_share_and_refused_kinds() {
        let env = Env::new();
        let info = tape_row(TapeFlags::PRIVATE);
        let reader_addr = reader().pubkey().address();
        let scope = hash(FOLDER_FILE);
        env.grant_store(reader_addr, scope, active_share(NOW + 120));
        let (bob_auth, headers) = signed_headers_at(&reader(), env.tape, NOW + 60);

        for allowed in [KeyKind::Name, KeyKind::Chunk] {
            let track = private_track(env.tape, scope, allowed);
            let upstream = env
                .admit_track(&info, &headers, Address::new_unique(), &track, None, NOW)
                .expect("exact file share allowed");
            assert_eq!(upstream.read_auth, Some(bob_auth));
        }
        let other = private_track(env.tape, hash(b"photos/b.jpg"), KeyKind::Chunk);
        assert!(matches!(
            env.admit_track(&info, &headers, Address::new_unique(), &other, None, NOW),
            Err(RouteError::Forbidden(_))
        ));

        for refused_kind in [KeyKind::Value, KeyKind::System] {
            let track = private_track(env.tape, scope, refused_kind);
            assert!(matches!(
                env.admit_track(&info, &headers, Address::new_unique(), &track, None, NOW),
                Err(RouteError::Forbidden(_))
            ));
        }
    }

    // KeyKind::Share keyring matches ONLY current tape.encryption_index (and rejects stale, staged, or child keyrings)
    #[test]
    fn keyring_share_matches_current_encryption_index_only() {
        let env = Env::new();
        let info = tape_row(TapeFlags::PRIVATE); // encryption_index = 2
        let reader_addr = reader().pubkey().address();
        let folder_scope = hash(FOLDER);
        env.grant_store(reader_addr, folder_scope, active_share(NOW + 120));
        let (_, headers) = signed_headers_at(&reader(), env.tape, NOW + 60);

        let curr = private_track(env.tape, keyring_key_hash(folder_scope, 2), KeyKind::Share);
        assert!(
            env.admit_track(&info, &headers, Address::new_unique(), &curr, None, NOW)
                .is_ok()
        );

        for bad_version in [0u16, 1u16, 3u16] {
            let bad = private_track(
                env.tape,
                keyring_key_hash(folder_scope, bad_version),
                KeyKind::Share,
            );
            assert!(matches!(
                env.admit_track(&info, &headers, Address::new_unique(), &bad, None, NOW),
                Err(RouteError::Forbidden(_))
            ));
        }

        let child = private_track(
            env.tape,
            keyring_key_hash(hash(b"photos/sub/"), 2),
            KeyKind::Share,
        );
        assert!(matches!(
            env.admit_track(&info, &headers, Address::new_unique(), &child, None, NOW),
            Err(RouteError::Forbidden(_))
        ));
    }

    // expired, wrong-rewind-count, wrong-tape-number, rolled-back pending, invalidated, and rewound tracks are refused
    #[test]
    fn rejects_stale_expired_invalidated_and_left() {
        let env = Env::new();
        let mut info = tape_row(TapeFlags::PRIVATE);
        info.tree_start = TrackNumber(2);
        let reader_addr = reader().pubkey().address();
        let scope = hash(b"notes.txt");
        let (_, headers) = signed_headers_at(&reader(), env.tape, NOW + 60);

        let track_addr = Address::new_unique();
        let mut track = private_track(env.tape, scope, KeyKind::Name);
        track.track_number = TrackNumber(3);

        // Pending share works, and disappears if its slot rolls back.
        env.grant_pending(15, reader_addr, scope, active_share(NOW + 120));
        assert!(
            env.admit_track(&info, &headers, track_addr, &track, None, NOW)
                .is_ok()
        );
        env.pending.drop_slot(SlotNumber(15));
        assert!(matches!(
            env.admit_track(&info, &headers, track_addr, &track, None, NOW),
            Err(RouteError::Forbidden(_))
        ));

        // Expired at exact boundary (now == expiry) is refused.
        env.grant_store(reader_addr, scope, active_share(NOW + 120));
        let (_, headers_at_expiry) = signed_headers_at(&reader(), env.tape, NOW + 180);
        assert!(matches!(
            env.admit_track(&info, &headers_at_expiry, track_addr, &track, None, NOW + 120),
            Err(RouteError::Forbidden(_))
        ));

        // Stale rewind_count is refused.
        env.grant_store(
            reader_addr,
            scope,
            ShareRecord {
                tape_rewind_count: 0,
                ..active_share(NOW + 120)
            },
        );
        assert!(matches!(
            env.admit_track(&info, &headers, track_addr, &track, None, NOW),
            Err(RouteError::Forbidden(_))
        ));

        // Stale tape_number is refused.
        env.grant_store(
            reader_addr,
            scope,
            ShareRecord {
                tape_number: TapeNumber(99),
                ..active_share(NOW + 120)
            },
        );
        assert!(matches!(
            env.admit_track(&info, &headers, track_addr, &track, None, NOW),
            Err(RouteError::Forbidden(_))
        ));

        // Invalidated and rewound tracks are refused even for the operator.
        let (_, op_headers) = signed_headers_at(&authority(), env.tape, NOW + 60);
        let mut invalidated = track;
        invalidated.state = TrackState::Invalidated as u8;
        assert!(matches!(
            env.admit_track(&info, &op_headers, track_addr, &invalidated, None, NOW),
            Err(RouteError::Forbidden(_))
        ));
        let mut rewound = track;
        rewound.track_number = TrackNumber(1);
        assert!(matches!(
            env.admit_track(&info, &op_headers, track_addr, &rewound, None, NOW),
            Err(RouteError::Forbidden(_))
        ));
    }

    // delegated S3 gateway signs ReadAuth only when its write_ctx signer operates the tape
    #[test]
    fn delegated_s3_gateway_read_auth() {
        let dir = tempdir().expect("tempdir");
        let delegate_path = dir.path().join("delegate.json");
        let signer_kp = ensure_ed25519_keypair(&delegate_path).expect("write delegate keypair");
        let write_ctx = S3WriteContext::load(&delegate_path).expect("load write_ctx");
        let tape = Address::new_unique();

        // Matches tape.delegate -> issues valid ReadAuth.
        let delegated_info = TapeInfo {
            authority: Address::new_unique(),
            delegate: signer_kp.pubkey().address(),
            ..tape_row(TapeFlags::PRIVATE)
        };
        let auth = issue_delegate_read_auth(Some(&write_ctx), tape, &delegated_info, NOW)
            .expect("delegated tape gets read auth");
        assert_eq!(auth.verify(tape, NOW), Ok(()));
        assert_eq!(auth.signer, signer_kp.pubkey().address());
        assert_eq!(auth.expiry, NOW + READ_AUTH_DEFAULT_TTL_SECS);

        // Matches tape.authority -> also issues valid ReadAuth.
        let authority_info = TapeInfo {
            authority: signer_kp.pubkey().address(),
            delegate: Address::default(),
            ..tape_row(TapeFlags::PRIVATE)
        };
        let auth = issue_delegate_read_auth(Some(&write_ctx), tape, &authority_info, NOW)
            .expect("authority tape gets read auth");
        assert_eq!(auth.verify(tape, NOW), Ok(()));

        // Unrelated tape or no delegate key -> returns None.
        let other_info = TapeInfo {
            authority: Address::new_unique(),
            delegate: Address::new_unique(),
            ..tape_row(TapeFlags::PRIVATE)
        };
        assert!(issue_delegate_read_auth(Some(&write_ctx), tape, &other_info, NOW).is_none());
        assert!(issue_delegate_read_auth(None, tape, &delegated_info, NOW).is_none());
    }

    // share list endpoints return active store+pending shares and reject invalid addresses
    #[tokio::test]
    async fn share_list_routes() {
        let env = Env::new();
        let tape_b = Address::new_unique();
        let alice = Address::new_unique();
        let bob = Address::new_unique();

        env.store
            .put_tape(env.tape, tape_row(TapeFlags::PRIVATE))
            .expect("put tape");
        env.pending.apply_reserve(
            SlotNumber(2),
            tape_b,
            TapeInfo {
                id: TapeNumber(2),
                rewind_count: 0,
                ..tape_row(TapeFlags::PRIVATE)
            },
        );

        let scope_a = hash(b"notes.txt");
        let scope_b = hash(FOLDER);
        let expired_scope = hash(b"expired.txt");
        env.grant_store(alice, scope_a, active_share(NOW + 300));
        env.grant_store(alice, expired_scope, active_share(NOW - 1));
        env.grant_pending(3, bob, scope_b, active_share(NOW + 300));
        env.pending.apply_share_created(
            SlotNumber(3),
            ShareKey::new(tape_b, alice, scope_b),
            ShareRecord {
                tape_number: TapeNumber(2),
                tape_rewind_count: 0,
                ..active_share(NOW + 300)
            },
        );

        let by_tape_resp =
            list_shares_by_tape_at(&env.store, &env.pending, &env.tape.to_string(), NOW)
                .expect("by tape");
        assert_eq!(by_tape_resp.status(), StatusCode::OK);
        let bytes = to_bytes(by_tape_resp.into_body(), usize::MAX)
            .await
            .expect("body");
        let by_tape: ListSharesResponse = wincode::deserialize(&bytes).expect("decode");
        assert_eq!(by_tape.shares.len(), 2);
        assert!(
            by_tape
                .shares
                .iter()
                .any(|s| s.reader == alice && s.key_hash == scope_a)
        );
        assert!(
            by_tape
                .shares
                .iter()
                .any(|s| s.reader == bob && s.key_hash == scope_b)
        );

        let by_reader_resp =
            list_shares_by_reader_at(&env.store, &env.pending, &alice.to_string(), NOW)
                .expect("by reader");
        assert_eq!(by_reader_resp.status(), StatusCode::OK);
        let bytes = to_bytes(by_reader_resp.into_body(), usize::MAX)
            .await
            .expect("body");
        let by_reader: ListSharesResponse = wincode::deserialize(&bytes).expect("decode");
        assert_eq!(by_reader.shares.len(), 2);
        assert!(
            by_reader
                .shares
                .iter()
                .any(|s| s.tape == env.tape && s.key_hash == scope_a)
        );
        assert!(
            by_reader
                .shares
                .iter()
                .any(|s| s.tape == tape_b && s.key_hash == scope_b)
        );

        assert!(matches!(
            list_shares_by_tape_at(&env.store, &env.pending, "not-a-tape", NOW),
            Err(RouteError::BadRequest(_))
        ));
        assert!(matches!(
            list_shares_by_reader_at(&env.store, &env.pending, "not-a-reader", NOW),
            Err(RouteError::BadRequest(_))
        ));
    }
}
