//! On-chain share listing endpoints (`GET /v1/tapes/{tape_id}/shares` and `GET /v1/readers/{reader_id}/shares`).

use axum::extract::{Path, State};
use axum::response::{IntoResponse, Response};
use tape_core::types::unix_now;
use tape_node::features::ingest::pending_tracks::PendingTracks;
use tape_node::features::http::handlers::share::{
    active_share_items_by_reader, active_share_items_by_tape,
};
use tape_protocol::Api;
use tape_protocol::api::ListSharesResponse;
use tape_rpc::Rpc;
use tape_store::TapeStore;
use tape_store_api::Store;

use crate::http::error::RouteError;
use crate::http::handlers::track::parse_address;
use crate::http::handlers::{binary_response, store_error};
use crate::http::state::AppState;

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

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;
    use axum::http::StatusCode;
    use tape_core::tape::TapeFlags;
    use tape_core::types::{EpochNumber, SlotNumber, TapeNumber, TrackNumber};
    use tape_crypto::address::Address;
    use tape_crypto::hash::hash;
    use tape_store::ops::{ShareOps, TapeOps};
    use tape_store::types::{ShareKey, ShareRecord, TapeInfo};
    use tape_store_memory::MemoryStore;

    use super::*;

    const NOW: i64 = 1_800_000_000;
    const FOLDER: &[u8] = b"photos/";

    fn tape_row(id: u64, rewind_count: u64) -> TapeInfo {
        TapeInfo {
            authority: Address::new_unique(),
            delegate: Address::new_unique(),
            rewind_count,
            encryption_index: 2,
            ..TapeInfo::new(TapeNumber(id), TapeFlags::PRIVATE, EpochNumber(10), TrackNumber(5))
        }
    }

    fn active_share(tape_number: u64, rewind_count: u64, expiry: i64) -> ShareRecord {
        let authority = Address::new_unique();
        ShareRecord {
            tape_number: TapeNumber(tape_number),
            tape_rewind_count: rewind_count,
            signer: authority,
            rent_payer: authority,
            expiry,
        }
    }

    // share list endpoints return active store+pending shares and reject invalid addresses
    #[tokio::test]
    async fn share_list_routes() {
        let store = TapeStore::new(MemoryStore::new());
        let pending = PendingTracks::new();
        let tape_a = Address::new_unique();
        let tape_b = Address::new_unique();
        let alice = Address::new_unique();
        let bob = Address::new_unique();

        store
            .put_tape(tape_a, tape_row(1, 1))
            .expect("put tape");
        pending.apply_reserve(SlotNumber(2), tape_b, tape_row(2, 0));

        let scope_a = hash(b"notes.txt");
        let scope_b = hash(FOLDER);
        let expired_scope = hash(b"expired.txt");
        store
            .put_share(
                ShareKey::new(tape_a, alice, scope_a),
                active_share(1, 1, NOW + 300),
            )
            .expect("put share");
        store
            .put_share(
                ShareKey::new(tape_a, alice, expired_scope),
                active_share(1, 1, NOW - 1),
            )
            .expect("put expired");
        pending.apply_share_created(
            SlotNumber(3),
            ShareKey::new(tape_a, bob, scope_b),
            active_share(1, 1, NOW + 300),
        );
        pending.apply_share_created(
            SlotNumber(3),
            ShareKey::new(tape_b, alice, scope_b),
            active_share(2, 0, NOW + 300),
        );

        let by_tape_resp =
            list_shares_by_tape_at(&store, &pending, &tape_a.to_string(), NOW).expect("by tape");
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
            list_shares_by_reader_at(&store, &pending, &alice.to_string(), NOW).expect("by reader");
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
                .any(|s| s.tape == tape_a && s.key_hash == scope_a)
        );
        assert!(
            by_reader
                .shares
                .iter()
                .any(|s| s.tape == tape_b && s.key_hash == scope_b)
        );

        assert!(matches!(
            list_shares_by_tape_at(&store, &pending, "not-a-tape", NOW),
            Err(RouteError::BadRequest(_))
        ));
        assert!(matches!(
            list_shares_by_reader_at(&store, &pending, "not-a-reader", NOW),
            Err(RouteError::BadRequest(_))
        ));
    }
}
