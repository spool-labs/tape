//! Reader-signed authorization for private tracks on the gateway's own routes,
//! delegated gateway `OperatorAuth` issuance, and on-chain share listing routes.
//!
//! Gateway clients have no client certificate, so the reader presents
//! `x-tape-reader` alongside a signed `ReadRequest` (`x-tape-read-expiry` and
//! `x-tape-read-signature`) checked against the tape's operators and active
//! on-chain `Share` grants in the local store + pending overlay.

use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, Method};
use axum::response::{IntoResponse, Response};
use tape_core::share::{is_path_covering, unix_now, OperatorAuth, ReadRequest, ShareError};
use tape_core::tape::TapeFlags;
use tape_core::track::types::{CompressedTrack, TrackFlags};
use tape_core::types::tls::NetworkTlsPubkey;
use tape_crypto::address::Address;
use tape_crypto::ed25519::Signature;
use tape_node::features::block::pending_tracks::PendingTracks;
use tape_node::features::http::handlers::share::{
    active_share_items_by_reader, active_share_items_by_tape,
};
use tape_node::features::http::share::share_covers_track;
use tape_protocol::Api;
use tape_protocol::api::{
    decode_file_name, decode_read_expiry, decode_read_signature, decode_reader, FILE_NAME_HEADER,
    ListSharesResponse, READER_HEADER, READ_EXPIRY_HEADER, READ_SIGNATURE_HEADER,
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

/// An `OperatorAuth` the gateway signs for itself stays valid this long, enough for a multi-chunk stream read
pub(crate) const SELF_OPERATOR_AUTH_TTL: Duration = Duration::from_secs(300);

/// Admit a read of one track and return the `OperatorAuth` for its upstream fetch
///
/// A public track passes with no auth. A private one needs `x-tape-reader` plus
/// the reader's signature over this call, backed by either operator identity
/// (`authority` or `delegate`) or an active, unexpired on-chain `Share` grant,
/// and then fetches under the gateway's own `OperatorAuth`.
/// A by-name route passes the object's name as `name`. A by-address route passes
/// none, and the file name header answers.
pub fn authorize_signed_read<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    headers: &HeaderMap,
    method: &Method,
    path: &str,
    track: &CompressedTrack,
    name: Option<&[u8]>,
) -> Result<Option<OperatorAuth>, RouteError> {
    if !track.is_private() {
        return Ok(None);
    }

    let tape = tape_for_track(state, track)?;
    admit_signed_track_read(
        state.context.store.as_ref(),
        state.context.pending.as_ref(),
        headers,
        method,
        path,
        &tape,
        track,
        name,
        unix_now(),
    )?;

    Ok(node_operator_auth(state, track.tape, &tape))
}

/// Admit a read of an object the write queue still holds
///
/// The object lands as a `Name` track whose `key_hash` is `hash(name)`, with its tape's flags
/// and its own `flags`, so when either makes it private it takes the same signed read its
/// track will.
pub fn authorize_signed_queued_read<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    headers: &HeaderMap,
    method: &Method,
    path: &str,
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
        method,
        path,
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

/// Whether a tape's writes land private. A tape this gateway hasn't seen counts as private
pub fn is_private_tape(info: Option<&TapeInfo>) -> bool {
    info.is_none_or(|info| TapeFlags::is_private(info.flags))
}

/// Whether a queued object lands private: its tape is private, or its upload marked it with `flags`
pub fn is_private_queued(info: Option<&TapeInfo>, flags: u64) -> bool {
    is_private_tape(info) || TrackFlags::is_private(flags)
}

/// Add the private flag to a write's flags when the store shows its tape as private
pub fn with_tape_privacy(info: Option<&TapeInfo>, flags: u64) -> u64 {
    match info.is_some_and(|info| TapeFlags::is_private(info.flags)) {
        true => flags | TrackFlags::PRIVATE,
        false => flags,
    }
}

/// Load a tape with pending writes applied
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

/// Load a track's tape with pending writes applied
pub fn tape_for_track<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    track: &CompressedTrack,
) -> Result<TapeInfo, RouteError> {
    tape_info(state, track.tape)?.ok_or_else(unknown_tape)
}

/// Sign a short-lived `OperatorAuth` for this gateway's upstream fetches from nodes
///
/// A tape whose authority or delegate matches this gateway's configured `write_ctx`
/// signer lets it issue an `OperatorAuth` bound to `(tape, gateway_mTLS_pubkey)`.
pub fn node_operator_auth<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: Address,
    info: &TapeInfo,
) -> Option<OperatorAuth> {
    issue_node_operator_auth(
        state.write_ctx.as_deref(),
        state.context.tls_pubkey(),
        tape,
        info,
        unix_now(),
    )
}

fn issue_node_operator_auth(
    write_ctx: Option<&S3WriteContext>,
    gateway_tls: NetworkTlsPubkey,
    tape: Address,
    info: &TapeInfo,
    now: i64,
) -> Option<OperatorAuth> {
    let write_ctx = write_ctx?;
    let signer_tls = NetworkTlsPubkey::new(write_ctx.delegate_address().to_bytes());
    if !info.is_operator(signer_tls) {
        return None;
    }

    let expiry = now.saturating_add(SELF_OPERATOR_AUTH_TTL.as_secs() as i64);
    write_ctx.issue_operator_auth(tape, gateway_tls, expiry).ok()
}

#[allow(clippy::too_many_arguments)]
fn admit_signed_track_read<Db: Store>(
    store: &TapeStore<Db>,
    pending: &PendingTracks,
    headers: &HeaderMap,
    method: &Method,
    path: &str,
    info: &TapeInfo,
    track: &CompressedTrack,
    name: Option<&[u8]>,
    now: i64,
) -> Result<(), RouteError> {
    if !track.is_private() {
        return Ok(());
    }

    if track.is_invalidated() {
        return Err(RouteError::Forbidden("track has been invalidated".into()));
    }

    if track_has_left(Some(info), track) {
        return Err(RouteError::Forbidden("track is no longer on this tape".into()));
    }

    let (reader, reader_tls) = verify_reader_request(headers, method, path, now)?;

    if info.is_operator(reader_tls) {
        return Ok(());
    }

    let file_name = match name {
        Some(name) => Some(name.to_vec()),
        None => read_file_name(headers)?,
    };

    let shares = pending
        .active_shares_for_tape_and_reader(store, track.tape, info, reader, now)
        .map_err(store_error)?;

    if share_covers_track(&shares, info, track, file_name.as_deref()) {
        Ok(())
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
    method: &Method,
    path: &str,
    tape: Address,
    name: &[u8],
    now: i64,
) -> Result<(), RouteError> {
    if !is_private_queued(info, flags) {
        return Ok(());
    }

    let info = info.ok_or_else(unknown_tape)?;
    let (reader, reader_tls) = verify_reader_request(headers, method, path, now)?;

    if info.is_operator(reader_tls) {
        return Ok(());
    }

    let shares = pending
        .active_shares_for_tape_and_reader(store, tape, info, reader, now)
        .map_err(store_error)?;

    if shares.iter().any(|(key, _)| is_path_covering(key.key_hash, name)) {
        Ok(())
    } else {
        Err(RouteError::Forbidden("private track access denied".into()))
    }
}

/// Extract and verify `x-tape-reader` + `ReadRequest` signature against the caller's method/path.
fn verify_reader_request(
    headers: &HeaderMap,
    method: &Method,
    path: &str,
    now: i64,
) -> Result<(Address, NetworkTlsPubkey), RouteError> {
    let (reader, expiry, signature) = read_headers(headers)?;
    let reader_tls = NetworkTlsPubkey::new(reader.to_bytes());
    ReadRequest::verify(&reader_tls, method.as_str(), path, expiry, &signature, now)
        .map_err(forbidden)?;

    Ok((reader, reader_tls))
}

pub fn unknown_tape() -> RouteError {
    RouteError::Forbidden("tape is not known to this gateway".into())
}

/// Parse the three required headers of a private-track read
fn read_headers(headers: &HeaderMap) -> Result<(Address, i64, Signature), RouteError> {
    let reader = decode_reader(header(headers, READER_HEADER)?).map_err(forbidden)?;
    let expiry = decode_read_expiry(header(headers, READ_EXPIRY_HEADER)?).map_err(forbidden)?;
    let signature =
        decode_read_signature(header(headers, READ_SIGNATURE_HEADER)?).map_err(forbidden)?;

    Ok((reader, expiry, signature))
}

/// Parse the file name header of a by-address read, which a reader may leave out
fn read_file_name(headers: &HeaderMap) -> Result<Option<Vec<u8>>, RouteError> {
    headers
        .get(FILE_NAME_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(decode_file_name)
        .transpose()
        .map_err(forbidden)
}

/// One header, refused as a whole when the caller left it out
fn header<'headers>(
    headers: &'headers HeaderMap,
    name: &'static str,
) -> Result<&'headers str, RouteError> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| RouteError::Forbidden(format!("private track requires {name}")))
}

fn forbidden(error: ShareError) -> RouteError {
    RouteError::Forbidden(error.reason().into())
}

#[cfg(test)]
mod tests {
    use super::*;

    use axum::body::to_bytes;
    use axum::http::StatusCode;
    use tape_core::share::keyring_key_hash;
    use tape_core::spooler::VirtualGroup;
    use tape_core::track::types::{KeyKind, TrackState, ValueKind};
    use tape_core::types::{EpochNumber, SlotNumber, StorageUnits, TapeNumber, TrackNumber};
    use tape_crypto::Hash;
    use tape_crypto::ed25519::{Keypair, SecretKey};
    use tape_crypto::hash::hash;
    use tape_protocol::api::{
        encode_file_name, encode_read_expiry, encode_read_signature, encode_reader,
        read_request_headers,
    };
    use tape_sdk::keys::helpers::ensure_ed25519_keypair;
    use tape_store::ops::ShareOps;
    use tape_store::types::{ShareKey, ShareRecord};
    use tape_store_memory::MemoryStore;
    use tempfile::tempdir;

    const NOW: i64 = 1_800_000_000;
    const QUEUED_PATH: &str = "/bucket/tape/notes.txt";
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

    fn signed_headers_at(signer: &Keypair, path: &str, expiry: i64) -> HeaderMap {
        let sig = ReadRequest::sign(signer, "GET", path, expiry);
        let mut headers = HeaderMap::new();
        headers.insert(
            READER_HEADER,
            encode_reader(&signer.pubkey().address())
                .parse()
                .expect("header value"),
        );
        headers.insert(
            READ_EXPIRY_HEADER,
            encode_read_expiry(expiry).parse().expect("header value"),
        );
        headers.insert(
            READ_SIGNATURE_HEADER,
            encode_read_signature(&sig).parse().expect("header value"),
        );
        headers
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

        fn grant_pending(&self, slot: u64, reader: Address, scope_hash: Hash, record: ShareRecord) {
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
                &Method::GET,
                QUEUED_PATH,
                self.tape,
                name,
                now,
            )
        }

        fn admit_track(
            &self,
            info: &TapeInfo,
            headers: &HeaderMap,
            track: &CompressedTrack,
            name: Option<&[u8]>,
            now: i64,
        ) -> Result<(), RouteError> {
            admit_signed_track_read(
                &self.store,
                &self.pending,
                headers,
                &Method::GET,
                QUEUED_PATH,
                info,
                track,
                name,
                now,
            )
        }
    }

    fn reader_headers() -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in
            read_request_headers(&reader(), "GET", "/object/abc", Duration::from_secs(60))
        {
            headers.insert(name, value.parse().expect("header value"));
        }
        headers
    }

    // a reader's three headers parse back into the signed values
    #[test]
    fn parses_headers() {
        let headers = reader_headers();

        let (parsed_reader, _, _) = read_headers(&headers).expect("headers parse");
        assert_eq!(parsed_reader, reader().pubkey().address());
    }

    // a refusal for a missing header includes the header
    #[test]
    fn missing_header() {
        let mut headers = reader_headers();
        headers.remove(READ_SIGNATURE_HEADER);

        let refused = read_headers(&headers).expect_err("missing signature is refused");

        assert!(refused.to_string().contains(READ_SIGNATURE_HEADER));
    }

    // junk in a header is refused
    #[test]
    fn junk_header() {
        let mut headers = reader_headers();
        headers.insert(READ_EXPIRY_HEADER, "soon".parse().expect("header value"));
        assert!(read_headers(&headers).is_err());

        let mut bad_reader = reader_headers();
        bad_reader.insert(READER_HEADER, "not-base58!".parse().expect("header value"));
        assert!(read_headers(&bad_reader).is_err());
    }

    // authority and delegate can read any private track (including Value/System) and queued object
    #[test]
    fn operator_reads_any_private_track_and_queued() {
        let env = Env::new();
        let info = tape_row(TapeFlags::PRIVATE);

        for op in [authority(), delegate()] {
            let headers = signed_headers_at(&op, QUEUED_PATH, NOW + 60);
            for kind in [
                KeyKind::Name,
                KeyKind::Chunk,
                KeyKind::Share,
                KeyKind::Value,
                KeyKind::System,
            ] {
                let track = private_track(env.tape, Hash::new_unique(), kind);
                assert!(env.admit_track(&info, &headers, &track, None, NOW).is_ok());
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
            env.admit_queued(Some(&info), TrackFlags::NONE, &HeaderMap::new(), b"notes.txt", NOW)
                .is_ok()
        );
    }

    // a queued object on a private tape is refused to an unsigned caller
    #[test]
    fn queued_private_unsigned() {
        let env = Env::new();
        let info = tape_row(TapeFlags::PRIVATE);

        let refused =
            env.admit_queued(Some(&info), TrackFlags::NONE, &HeaderMap::new(), b"notes.txt", NOW);

        assert!(matches!(refused, Err(RouteError::Forbidden(_))));
    }

    // a reader with an active share reads a queued private object and is refused for other names
    #[test]
    fn queued_private_signed_and_other_key() {
        let env = Env::new();
        let info = tape_row(TapeFlags::PRIVATE);
        let reader_addr = reader().pubkey().address();
        let headers = signed_headers_at(&reader(), QUEUED_PATH, NOW + 60);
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
        let headers = signed_headers_at(&reader(), QUEUED_PATH, NOW + 60);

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
        let headers = signed_headers_at(&reader(), QUEUED_PATH, NOW + 60);

        assert!(matches!(
            env.admit_queued(Some(&info), TrackFlags::PRIVATE, &HeaderMap::new(), b"notes.txt", NOW),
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
        let headers = signed_headers_at(&reader(), QUEUED_PATH, NOW + 60);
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

    // a folder share opens files by name and by x-tape-file-name header, and refuses siblings/missing/junk headers
    #[test]
    fn folder_share_by_name_and_header() {
        let env = Env::new();
        let info = tape_row(TapeFlags::PRIVATE);
        let reader_addr = reader().pubkey().address();
        env.grant_store(reader_addr, hash(FOLDER), active_share(NOW + 120));

        let headers = signed_headers_at(&reader(), QUEUED_PATH, NOW + 60);
        let photo = private_track(env.tape, hash(FOLDER_FILE), KeyKind::Name);
        let chunk = private_track(env.tape, hash(FOLDER_FILE), KeyKind::Chunk);
        let sibling = private_track(env.tape, hash(b"photos2/a.jpg"), KeyKind::Name);

        // By-name route passes name directly.
        assert!(env.admit_track(&info, &headers, &photo, Some(FOLDER_FILE), NOW).is_ok());
        assert!(matches!(
            env.admit_track(&info, &headers, &sibling, Some(b"photos2/a.jpg"), NOW),
            Err(RouteError::Forbidden(_))
        ));

        // By-address route needs x-tape-file-name header.
        assert!(matches!(
            env.admit_track(&info, &headers, &photo, None, NOW),
            Err(RouteError::Forbidden(_))
        ));

        let mut with_header = headers.clone();
        with_header.insert(
            FILE_NAME_HEADER,
            encode_file_name(FOLDER_FILE).parse().expect("header value"),
        );
        assert!(env.admit_track(&info, &with_header, &photo, None, NOW).is_ok());
        assert!(env.admit_track(&info, &with_header, &chunk, None, NOW).is_ok());
        // Spoofed header pointing at another track's key_hash is refused.
        assert!(matches!(
            env.admit_track(&info, &with_header, &sibling, None, NOW),
            Err(RouteError::Forbidden(_))
        ));

        // Junk base64 in header is refused.
        let mut junk = headers;
        junk.insert(FILE_NAME_HEADER, "not base64!".parse().expect("header value"));
        assert!(matches!(
            env.admit_track(&info, &junk, &photo, None, NOW),
            Err(RouteError::Forbidden(_))
        ));
    }

    // a file share opens Name and Chunk tracks without x-tape-file-name, and refuses Value/System
    #[test]
    fn file_share_and_refused_kinds() {
        let env = Env::new();
        let info = tape_row(TapeFlags::PRIVATE);
        let reader_addr = reader().pubkey().address();
        let scope = hash(FOLDER_FILE);
        env.grant_store(reader_addr, scope, active_share(NOW + 120));
        let headers = signed_headers_at(&reader(), QUEUED_PATH, NOW + 60);

        for allowed in [KeyKind::Name, KeyKind::Chunk] {
            let track = private_track(env.tape, scope, allowed);
            assert!(env.admit_track(&info, &headers, &track, None, NOW).is_ok());
        }
        let other = private_track(env.tape, hash(b"photos/b.jpg"), KeyKind::Chunk);
        assert!(matches!(
            env.admit_track(&info, &headers, &other, None, NOW),
            Err(RouteError::Forbidden(_))
        ));

        for refused_kind in [KeyKind::Value, KeyKind::System] {
            let track = private_track(env.tape, scope, refused_kind);
            assert!(matches!(
                env.admit_track(&info, &headers, &track, None, NOW),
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
        let headers = signed_headers_at(&reader(), QUEUED_PATH, NOW + 60);

        let curr = private_track(env.tape, keyring_key_hash(folder_scope, 2), KeyKind::Share);
        assert!(env.admit_track(&info, &headers, &curr, None, NOW).is_ok());

        for bad_version in [0u16, 1u16, 3u16] {
            let bad = private_track(
                env.tape,
                keyring_key_hash(folder_scope, bad_version),
                KeyKind::Share,
            );
            assert!(matches!(
                env.admit_track(&info, &headers, &bad, None, NOW),
                Err(RouteError::Forbidden(_))
            ));
        }

        let child = private_track(
            env.tape,
            keyring_key_hash(hash(b"photos/sub/"), 2),
            KeyKind::Share,
        );
        assert!(matches!(
            env.admit_track(&info, &headers, &child, None, NOW),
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
        let headers = signed_headers_at(&reader(), QUEUED_PATH, NOW + 60);

        let mut track = private_track(env.tape, scope, KeyKind::Name);
        track.track_number = TrackNumber(3);

        // Pending share works, and disappears if its slot rolls back.
        env.grant_pending(15, reader_addr, scope, active_share(NOW + 120));
        assert!(env.admit_track(&info, &headers, &track, None, NOW).is_ok());
        env.pending.drop_slot(SlotNumber(15));
        assert!(matches!(
            env.admit_track(&info, &headers, &track, None, NOW),
            Err(RouteError::Forbidden(_))
        ));

        // Expired at exact boundary (now == expiry) is refused.
        env.grant_store(reader_addr, scope, active_share(NOW + 120));
        let headers_at_expiry = signed_headers_at(&reader(), QUEUED_PATH, NOW + 180);
        assert!(matches!(
            env.admit_track(&info, &headers_at_expiry, &track, None, NOW + 120),
            Err(RouteError::Forbidden(_))
        ));

        // Stale rewind_count is refused.
        env.grant_store(
            reader_addr,
            scope,
            ShareRecord { tape_rewind_count: 0, ..active_share(NOW + 120) },
        );
        assert!(matches!(
            env.admit_track(&info, &headers, &track, None, NOW),
            Err(RouteError::Forbidden(_))
        ));

        // Stale tape_number is refused.
        env.grant_store(
            reader_addr,
            scope,
            ShareRecord { tape_number: TapeNumber(99), ..active_share(NOW + 120) },
        );
        assert!(matches!(
            env.admit_track(&info, &headers, &track, None, NOW),
            Err(RouteError::Forbidden(_))
        ));

        // Invalidated and rewound tracks are refused even for the operator.
        let op_headers = signed_headers_at(&authority(), QUEUED_PATH, NOW + 60);
        let mut invalidated = track;
        invalidated.state = TrackState::Invalidated as u8;
        assert!(matches!(
            env.admit_track(&info, &op_headers, &invalidated, None, NOW),
            Err(RouteError::Forbidden(_))
        ));
        let mut rewound = track;
        rewound.track_number = TrackNumber(1);
        assert!(matches!(
            env.admit_track(&info, &op_headers, &rewound, None, NOW),
            Err(RouteError::Forbidden(_))
        ));
    }

    // delegated gateway signs OperatorAuth only when its write_ctx signer operates the tape
    #[test]
    fn delegated_gateway_operator_auth() {
        let dir = tempdir().expect("tempdir");
        let delegate_path = dir.path().join("delegate.json");
        let signer_kp = ensure_ed25519_keypair(&delegate_path).expect("write delegate keypair");
        let write_ctx = S3WriteContext::load(&delegate_path).expect("load write_ctx");
        let gateway_tls = NetworkTlsPubkey::new([0x77; 32]);
        let tape = Address::new_unique();

        // Matches tape.delegate -> issues valid OperatorAuth.
        let delegated_info = TapeInfo {
            authority: Address::new_unique(),
            delegate: signer_kp.pubkey().address(),
            ..tape_row(TapeFlags::PRIVATE)
        };
        let auth = issue_node_operator_auth(Some(&write_ctx), gateway_tls, tape, &delegated_info, NOW)
            .expect("delegated tape gets operator auth");
        assert_eq!(
            auth.verify(tape, delegated_info.authority, delegated_info.delegate, gateway_tls, NOW),
            Ok(()),
        );
        assert_eq!(auth.expiry, NOW + SELF_OPERATOR_AUTH_TTL.as_secs() as i64);

        // Matches tape.authority -> also issues valid OperatorAuth.
        let authority_info = TapeInfo {
            authority: signer_kp.pubkey().address(),
            delegate: Address::default(),
            ..tape_row(TapeFlags::PRIVATE)
        };
        let auth = issue_node_operator_auth(Some(&write_ctx), gateway_tls, tape, &authority_info, NOW)
            .expect("authority tape gets operator auth");
        assert_eq!(
            auth.verify(tape, authority_info.authority, authority_info.delegate, gateway_tls, NOW),
            Ok(()),
        );

        // Unrelated tape -> returns None.
        let other_info = TapeInfo {
            authority: Address::new_unique(),
            delegate: Address::new_unique(),
            ..tape_row(TapeFlags::PRIVATE)
        };
        assert!(
            issue_node_operator_auth(Some(&write_ctx), gateway_tls, tape, &other_info, NOW).is_none()
        );
        assert!(issue_node_operator_auth(None, gateway_tls, tape, &delegated_info, NOW).is_none());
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
        assert!(by_tape.shares.iter().any(|s| s.reader == alice && s.key_hash == scope_a));
        assert!(by_tape.shares.iter().any(|s| s.reader == bob && s.key_hash == scope_b));

        let by_reader_resp =
            list_shares_by_reader_at(&env.store, &env.pending, &alice.to_string(), NOW)
                .expect("by reader");
        assert_eq!(by_reader_resp.status(), StatusCode::OK);
        let bytes = to_bytes(by_reader_resp.into_body(), usize::MAX)
            .await
            .expect("body");
        let by_reader: ListSharesResponse = wincode::deserialize(&bytes).expect("decode");
        assert_eq!(by_reader.shares.len(), 2);
        assert!(by_reader.shares.iter().any(|s| s.tape == env.tape && s.key_hash == scope_a));
        assert!(by_reader.shares.iter().any(|s| s.tape == tape_b && s.key_hash == scope_b));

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
