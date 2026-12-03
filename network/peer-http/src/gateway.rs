//! Gateway-backed implementation of the storage-node `Api` trait.
//!
//! Read calls are sent to a single gateway base URL. The `node` argument is
//! accepted for compatibility with existing SDK read paths, but the gateway
//! performs the actual storage-node lookup and fetch.

use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tape_core::track::types::{CompressedTrack, CompressedTrackProof};
use tape_crypto::Address;
use tape_protocol::Api;
use tape_protocol::api::*;

use crate::http_util::{
    check_status, map_reqwest, stamp_private_read_headers, stamp_request_id,
};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(120);

/// The gateway route that reads an object by bucket and key starts with this segment
const GATEWAY_BUCKET_SEGMENT: &str = "bucket";

#[derive(Clone)]
pub struct GatewayApi {
    client: reqwest::Client,
    base_url: String,
}

impl GatewayApi {
    pub fn new(base_url: impl Into<String>) -> Result<Self, ApiError> {
        let client = reqwest::Client::builder()
            .timeout(DEFAULT_TIMEOUT)
            .build()
            .map_err(|error| ApiError::Other(format!("gateway client build: {error}")))?;
        Self::with_client(base_url, client)
    }

    pub fn with_client(
        base_url: impl Into<String>,
        client: reqwest::Client,
    ) -> Result<Self, ApiError> {
        let base_url = normalize_base_url(base_url.into())?;
        Ok(Self { client, base_url })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Fetch exact decoded bytes for one track from the gateway public API.
    pub async fn get_track_bytes(&self, track: Address) -> Result<Vec<u8>, ApiError> {
        self.get_private_bytes(gateway_track_url(&track.to_string())).await
    }

    /// Fetch logical object bytes for a representing track from the gateway
    /// public API. If the track is an SDK chunk manifest, the gateway follows it.
    pub async fn get_object_bytes(&self, track: Address) -> Result<Vec<u8>, ApiError> {
        self.get_private_bytes(gateway_object_url(&track.to_string())).await
    }

    /// Fetch a byte window of the logical object for a representing track:
    /// `len` bytes starting at `start`. A window whose end runs past the
    /// object is clamped, so the result can be shorter than `len`; a `start`
    /// at or past the object end surfaces the gateway's `416` as a
    /// `ServerError` with status 416.
    pub async fn get_object_bytes_range(
        &self,
        track: Address,
        start: u64,
        len: u64,
    ) -> Result<Vec<u8>, ApiError> {
        if len == 0 {
            return Err(ApiError::Other("empty byte range".to_string()));
        }
        let end_inclusive = start.saturating_add(len - 1);

        let response = stamp_private_read_headers(
            self.client
                .get(self.url(gateway_object_url(&track.to_string())))
                .header("range", format!("bytes={start}-{end_inclusive}")),
        )
        .send()
        .await
        .map_err(map_reqwest)?;
        let response = check_status(response).await?;
        if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
            return Err(ApiError::Other(format!(
                "expected 206 partial content, got {}",
                response.status()
            )));
        }
        let bytes = response.bytes().await.map_err(map_reqwest)?;
        Ok(bytes.to_vec())
    }

    /// Fetch an object's bytes by bucket and key in one request
    pub async fn get_bucket_object_bytes(&self, tape: Address, key: &str) -> Result<Vec<u8>, ApiError> {
        let url = self.bucket_object_url(tape, key)?;
        let response = stamp_private_read_headers(self.client.get(url))
            .send()
            .await
            .map_err(map_reqwest)?;
        let response = check_status(response).await?;
        let bytes = response.bytes().await.map_err(map_reqwest)?;
        Ok(bytes.to_vec())
    }

    /// Copy a representing track's object bytes into a sink as they arrive
    pub async fn copy_object_into<Writer: AsyncWrite + Unpin>(
        &self,
        track: Address,
        writer: &mut Writer,
    ) -> Result<u64, ApiError> {
        self.copy_into(self.url(gateway_object_url(&track.to_string())), writer).await
    }

    /// Copy an object's bytes by bucket and key into a sink as they arrive
    pub async fn copy_bucket_object_into<Writer: AsyncWrite + Unpin>(
        &self,
        tape: Address,
        key: &str,
        writer: &mut Writer,
    ) -> Result<u64, ApiError> {
        let url = self.bucket_object_url(tape, key)?;
        self.copy_into(url.to_string(), writer).await
    }

    async fn copy_into<Writer: AsyncWrite + Unpin>(&self, url: String, writer: &mut Writer) -> Result<u64, ApiError> {
        let response = stamp_private_read_headers(self.client.get(url))
            .send()
            .await
            .map_err(map_reqwest)?;
        let mut response = check_status(response).await?;
        let mut copied = 0u64;
        while let Some(frame) = response.chunk().await.map_err(map_reqwest)? {
            writer
                .write_all(&frame)
                .await
                .map_err(|error| ApiError::Other(format!("object sink: {error}")))?;
            copied += frame.len() as u64;
        }
        writer
            .flush()
            .await
            .map_err(|error| ApiError::Other(format!("object sink: {error}")))?;
        Ok(copied)
    }

    fn bucket_object_url(&self, tape: Address, key: &str) -> Result<reqwest::Url, ApiError> {
        let mut url = reqwest::Url::parse(&self.base_url)
            .map_err(|error| ApiError::Other(format!("gateway url: {error}")))?;
        url.path_segments_mut()
            .map_err(|_| ApiError::Other("gateway url cannot take a path".into()))?
            .pop_if_empty()
            .push(GATEWAY_BUCKET_SEGMENT)
            .push(&tape.to_string())
            .extend(key.split('/'));
        Ok(url)
    }

    fn url(&self, path: String) -> String {
        format!("{}{}", self.base_url, path)
    }

    async fn get_bytes(&self, path: String) -> Result<Vec<u8>, ApiError> {
        Ok(self.get_body(path).await?.to_vec())
    }

    async fn get_body(&self, path: String) -> Result<Bytes, ApiError> {
        let response = stamp_request_id(self.client.get(self.url(path)))
            .send()
            .await
            .map_err(map_reqwest)?;
        let response = check_status(response).await?;
        response.bytes().await.map_err(map_reqwest)
    }

    async fn get_private_bytes(&self, path: String) -> Result<Vec<u8>, ApiError> {
        Ok(self.get_private_body(path).await?.to_vec())
    }

    async fn get_private_body(&self, path: String) -> Result<Bytes, ApiError> {
        let response = stamp_private_read_headers(self.client.get(self.url(path)))
            .send()
            .await
            .map_err(map_reqwest)?;
        let response = check_status(response).await?;
        response.bytes().await.map_err(map_reqwest)
    }

    async fn post_wincode<Req: wincode::SchemaWrite<Src = Req>>(
        &self,
        path: String,
        request: &Req,
    ) -> Result<Vec<u8>, ApiError> {
        let body =
            wincode::serialize(request).map_err(|e| ApiError::Serialization(e.to_string()))?;
        let response = stamp_request_id(
            self.client
                .post(self.url(path))
                .header("content-type", BINARY_CONTENT)
                .body(body),
        )
        .send()
        .await
        .map_err(map_reqwest)?;
        let response = check_status(response).await?;
        let bytes = response.bytes().await.map_err(map_reqwest)?;
        Ok(bytes.to_vec())
    }
}

#[async_trait]
impl Api for GatewayApi {
    fn is_gateway(&self) -> bool {
        true
    }

    async fn put_slice(&self, _node: Address, _req: &PutSliceReq) -> Result<PutSliceRes, ApiError> {
        Err(unsupported("put_slice"))
    }

    async fn get_slice(&self, _node: Address, req: &GetSliceReq) -> Result<GetSliceRes, ApiError> {
        let data = self
            .get_private_body(slice_url(&req.track.to_string(), req.spool))
            .await?;
        Ok(GetSliceRes { data })
    }

    async fn get_slice_window(&self, _node: Address, _req: &GetSliceWindowReq) -> Result<GetSliceWindowRes, ApiError> {
        Err(unsupported("get_slice_window"))
    }

    async fn get_track(&self, _node: Address, req: &GetTrackReq) -> Result<GetTrackRes, ApiError> {
        let bytes = self.get_bytes(track_url(&req.track.to_string())).await?;
        let wire: TrackResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(GetTrackRes {
            track: CompressedTrack::unpack(wire.track),
        })
    }

    async fn get_track_by_number(
        &self,
        _node: Address,
        req: &GetTrackByNumberReq,
    ) -> Result<GetTrackByNumberRes, ApiError> {
        let bytes = self
            .get_bytes(tape_track_url(&req.tape.to_string(), req.track_number))
            .await?;
        let wire: TrackResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(GetTrackByNumberRes {
            track: CompressedTrack::unpack(wire.track),
        })
    }

    async fn find_track(
        &self,
        _node: Address,
        req: &FindTrackReq,
    ) -> Result<FindTrackRes, ApiError> {
        let wire_req = FindTrackRequest {
            key_hash: req.key_hash,
            key_kind: req.key_kind.into(),
            version: req.version.clone(),
        };
        let bytes = self
            .post_wincode(find_track_url(&req.tape.to_string()), &wire_req)
            .await?;
        let wire: TrackResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(FindTrackRes {
            track: CompressedTrack::unpack(wire.track),
        })
    }

    async fn find_track_by_name(
        &self,
        _node: Address,
        req: &FindTrackByNameReq,
    ) -> Result<FindTrackByNameRes, ApiError> {
        let wire_req = FindTrackByNameRequest {
            name: req.name.clone(),
        };
        let bytes = self
            .post_wincode(find_track_by_name_url(&req.tape.to_string()), &wire_req)
            .await?;
        let wire: TrackResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(FindTrackByNameRes {
            track: CompressedTrack::unpack(wire.track),
        })
    }

    async fn list_tracks_by_tape(
        &self,
        _node: Address,
        req: &ListTracksByTapeReq,
    ) -> Result<ListTracksByTapeRes, ApiError> {
        let wire_req = ListTracksByTapeRequest {
            cursor: req.cursor,
            limit: req.limit,
        };
        let bytes = self
            .post_wincode(list_tracks_by_tape_url(&req.tape.to_string()), &wire_req)
            .await?;
        let wire: ListTracksByTapeResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(ListTracksByTapeRes {
            tracks: wire
                .tracks
                .into_iter()
                .map(CompressedTrack::unpack)
                .collect(),
            next_cursor: wire.next_cursor,
        })
    }

    async fn list_objects(
        &self,
        _node: Address,
        req: &ListObjectsReq,
    ) -> Result<ListObjectsRes, ApiError> {
        let wire_req = ListObjectsRequest {
            prefix: req.prefix.clone(),
            delimiter: req.delimiter.clone(),
            cursor: req.cursor.clone(),
            limit: req.limit,
        };
        let bytes = self
            .post_wincode(list_objects_url(&req.bucket.to_string()), &wire_req)
            .await?;
        let wire: ListObjectsResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(ListObjectsRes {
            objects: wire.objects,
            common_prefixes: wire.common_prefixes,
            next_cursor: wire.next_cursor,
            is_truncated: wire.is_truncated,
        })
    }

    async fn list_shares_by_tape(
        &self,
        _node: Address,
        req: &ListSharesByTapeReq,
    ) -> Result<ListSharesByTapeRes, ApiError> {
        let bytes = self
            .get_bytes(list_shares_by_tape_url(&req.tape.to_string()))
            .await?;
        let wire: ListSharesResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(ListSharesByTapeRes {
            shares: wire.shares,
        })
    }

    async fn list_shares_by_reader(
        &self,
        _node: Address,
        req: &ListSharesByReaderReq,
    ) -> Result<ListSharesByReaderRes, ApiError> {
        let bytes = self
            .get_bytes(list_shares_by_reader_url(&req.reader.to_string()))
            .await?;
        let wire: ListSharesResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(ListSharesByReaderRes {
            shares: wire.shares,
        })
    }

    async fn get_track_data(
        &self,
        _node: Address,
        req: &GetTrackDataReq,
    ) -> Result<GetTrackDataRes, ApiError> {
        let bytes = self
            .get_private_bytes(track_data_url(&req.track.to_string()))
            .await?;
        let wire: TrackDataResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(GetTrackDataRes { data: wire.data })
    }

    async fn get_track_proof(
        &self,
        _node: Address,
        req: &GetTrackProofReq,
    ) -> Result<GetTrackProofRes, ApiError> {
        let bytes = self
            .get_bytes(track_proof_url(&req.track.to_string()))
            .await?;
        let wire: TrackProofResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(GetTrackProofRes {
            proof: CompressedTrackProof::unpack(wire.proof),
        })
    }

    async fn get_track_name(
        &self,
        _node: Address,
        req: &GetTrackNameReq,
    ) -> Result<GetTrackNameRes, ApiError> {
        let bytes = self
            .get_bytes(track_name_url(&req.track.to_string()))
            .await?;
        let wire: TrackNameResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(GetTrackNameRes {
            name: wire.name,
            content_type: wire.content_type,
        })
    }

    async fn sync_slices(
        &self,
        _node: Address,
        _req: &SyncSlicesReq,
    ) -> Result<SyncSlicesRes, ApiError> {
        Err(unsupported("sync_slices"))
    }

    async fn sync_track_data(
        &self,
        _node: Address,
        _req: &SyncTrackDataReq,
    ) -> Result<SyncTrackDataRes, ApiError> {
        Err(unsupported("sync_track_data"))
    }

    async fn repair(&self, _node: Address, _req: &RepairReq) -> Result<RepairRes, ApiError> {
        Err(unsupported("repair"))
    }

    async fn certify(&self, _node: Address, _req: &CertifyReq) -> Result<CertifyRes, ApiError> {
        Err(unsupported("certify"))
    }

    async fn invalidate(
        &self,
        _node: Address,
        _req: &InvalidateReq,
    ) -> Result<InvalidateRes, ApiError> {
        Err(unsupported("invalidate"))
    }

    async fn vote(&self, _node: Address, _req: &VoteReq) -> Result<VoteRes, ApiError> {
        Err(unsupported("vote"))
    }

    async fn challenge(&self, _node: Address, _req: &ChallengeReq) -> Result<ChallengeRes, ApiError> {
        Err(unsupported("challenge"))
    }

    async fn get_health(
        &self,
        _node: Address,
        _req: &GetHealthReq,
    ) -> Result<GetHealthRes, ApiError> {
        let response = stamp_request_id(self.client.get(self.url(NODE_HEALTH_PATH.to_string())))
            .send()
            .await
            .map_err(map_reqwest)?;
        Ok(GetHealthRes {
            ok: response.status().is_success(),
        })
    }

}

fn normalize_base_url(mut base_url: String) -> Result<String, ApiError> {
    while base_url.ends_with('/') {
        base_url.pop();
    }
    if base_url.is_empty() {
        return Err(ApiError::Other("gateway base URL is empty".into()));
    }
    Ok(base_url)
}

fn unsupported(op: &str) -> ApiError {
    ApiError::Other(format!("gateway api does not support {op}"))
}

fn gateway_track_url(track_id: &str) -> String {
    format!("/track/{track_id}")
}

fn gateway_object_url(track_id: &str) -> String {
    format!("/object/{track_id}")
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::routing::get;
    use tape_crypto::Address;

    use super::{GatewayApi, gateway_object_url, gateway_track_url};

    const OBJECT_BYTES: usize = 1 << 20;

    fn object_body() -> Vec<u8> {
        (0..OBJECT_BYTES).map(|index| (index % 251) as u8).collect()
    }

    // an object copies into a sink frame by frame
    #[tokio::test]
    async fn object_into_sink() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("address"));
        let router = Router::new()
            .route("/object/{track}", get(|| async { object_body() }))
            .route("/bucket/{tape}/{*key}", get(|| async { object_body() }));
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        let api = GatewayApi::new(base).expect("client");
        let mut sink = Vec::new();

        let copied = api.copy_object_into(Address::new_unique(), &mut sink).await.expect("copy");

        server.abort();
        assert_eq!(copied, OBJECT_BYTES as u64);
        assert_eq!(sink, object_body());
    }

    // a bucket key keeps its slashes as path segments and escapes the rest
    #[test]
    fn bucket_object_url() {
        let api = GatewayApi::new("http://127.0.0.1:3000/api").expect("client");
        let tape = Address::new_unique();

        let url = api.bucket_object_url(tape, "photos/june final.png").expect("url");

        assert_eq!(url.path(), format!("/api/bucket/{tape}/photos/june%20final.png"));
    }

    #[test]
    fn normalizes_base_url() {
        let api = GatewayApi::new("http://127.0.0.1:3000///").unwrap();
        assert_eq!(api.base_url(), "http://127.0.0.1:3000");
    }

    #[test]
    fn decoded_byte_urls_are_unversioned() {
        assert_eq!(gateway_track_url("abc"), "/track/abc");
        assert_eq!(gateway_object_url("abc"), "/object/abc");
    }

    #[tokio::test]
    async fn gateway_lists_shares() {
        use tape_core::types::TapeNumber;
        use tape_crypto::Hash;
        use tape_protocol::Api;
        use tape_protocol::api::{
            ListSharesByReaderReq, ListSharesByTapeReq, ListSharesResponse, ShareListItem,
            READER_SHARES_LIST_PATH, TAPE_SHARES_LIST_PATH,
        };

        let tape = Address::new_unique();
        let reader = Address::new_unique();
        let item = ShareListItem {
            tape,
            tape_number: TapeNumber(5),
            tape_rewind_count: 1,
            reader,
            key_hash: Hash::from([0x22; 32]),
            signer: Address::new_unique(),
            rent_payer: Address::new_unique(),
            expiry: 1_900_000_000,
        };
        let body = wincode::serialize(&ListSharesResponse { shares: vec![item] }).unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("address"));
        let b1 = body.clone();
        let b2 = body;
        let router = Router::new()
            .route(TAPE_SHARES_LIST_PATH, get(move || async move { b1.clone() }))
            .route(READER_SHARES_LIST_PATH, get(move || async move { b2.clone() }));
        let server = tokio::spawn(async move { axum::serve(listener, router).await });

        let api = GatewayApi::new(base).expect("client");
        let by_tape = api
            .list_shares_by_tape(Address::default(), &ListSharesByTapeReq { tape })
            .await
            .expect("by tape");
        let by_reader = api
            .list_shares_by_reader(Address::default(), &ListSharesByReaderReq { reader })
            .await
            .expect("by reader");

        server.abort();
        assert_eq!(by_tape.shares, vec![item]);
        assert_eq!(by_reader.shares, vec![item]);
    }

    // private-read GatewayApi methods stamp x-request-id, Authorization, and x-tape-object-name,
    // while catalog/metadata/health endpoints stamp x-request-id only and never leak ReadAuth
    #[tokio::test]
    async fn gateway_stamps_read_auth_and_object_name() {
        use std::sync::{Arc, Mutex};

        use axum::http::{HeaderMap, StatusCode};
        use tape_core::types::SpoolIndex;
        use tape_crypto::ed25519::{Keypair, SecretKey};
        use tape_protocol::Api;
        use tape_protocol::api::{
            decode_object_name, parse_authorization_header, with_object_name, with_read_auth,
            with_request_id, GetHealthReq, GetSliceReq, GetTrackDataReq, ListSharesByTapeReq,
            ListSharesResponse, ReadAuth, TrackDataResponse, AUTHORIZATION_HEADER,
            NODE_HEALTH_PATH, OBJECT_NAME_HEADER, REQUEST_ID_HEADER, TAPE_SHARES_LIST_PATH,
        };

        let signer = Keypair::from_secret(SecretKey::from_bytes([0x0c; 32]));
        let tape = Address::new_unique();
        let track = Address::new_unique();
        let auth = ReadAuth::issue(&signer, tape, 1_900_000_000);
        let object_name = b"docs/secret.pdf".to_vec();
        let track_data_body = wincode::serialize(&TrackDataResponse {
            data: tape_core::prelude::BlobData::Inline(b"inline".to_vec()),
        })
        .unwrap();
        let shares_body =
            wincode::serialize(&ListSharesResponse { shares: Vec::new() }).unwrap();

        type CapturedHeaders = (Option<String>, Option<String>, Option<String>);
        let captured = Arc::new(Mutex::new(Vec::<(&'static str, CapturedHeaders)>::new()));
        let record = {
            let captured = captured.clone();
            move |tag: &'static str, headers: &HeaderMap| {
                let req_id = headers
                    .get(REQUEST_ID_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                let auth_val = headers
                    .get(AUTHORIZATION_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                let name_val = headers
                    .get(OBJECT_NAME_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                captured
                    .lock()
                    .expect("lock")
                    .push((tag, (req_id, auth_val, name_val)));
            }
        };

        let r1 = record.clone();
        let r2 = record.clone();
        let r3 = record.clone();
        let r4 = record.clone();
        let r5 = record.clone();
        let r6 = record.clone();
        let r7 = record.clone();
        let router = Router::new()
            .route(
                "/v1/tracks/{track}/slices/{spool}",
                get(move |headers: HeaderMap| async move {
                    r1("get_slice", &headers);
                    b"slice".to_vec()
                }),
            )
            .route(
                "/v1/tracks/{track}/data",
                get(move |headers: HeaderMap| {
                    let body = track_data_body.clone();
                    async move {
                        r2("get_track_data", &headers);
                        body
                    }
                }),
            )
            .route(
                "/object/{track}",
                get(move |headers: HeaderMap| async move {
                    let is_range = headers.contains_key("range");
                    r3("get_object", &headers);
                    if is_range {
                        (StatusCode::PARTIAL_CONTENT, b"part".to_vec())
                    } else {
                        (StatusCode::OK, b"object".to_vec())
                    }
                }),
            )
            .route(
                "/track/{track}",
                get(move |headers: HeaderMap| async move {
                    r4("get_track_bytes", &headers);
                    b"track".to_vec()
                }),
            )
            .route(
                "/bucket/{tape}/{*key}",
                get(move |headers: HeaderMap| async move {
                    r5("get_bucket_object", &headers);
                    b"bucket-object".to_vec()
                }),
            )
            .route(
                TAPE_SHARES_LIST_PATH,
                get(move |headers: HeaderMap| {
                    let body = shares_body.clone();
                    async move {
                        r6("list_shares", &headers);
                        body
                    }
                }),
            )
            .route(
                NODE_HEALTH_PATH,
                get(move |headers: HeaderMap| async move {
                    r7("get_health", &headers);
                    StatusCode::OK
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("address"));
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        let api = GatewayApi::new(base).expect("client");

        with_request_id(
            "gw-req-456".to_string(),
            with_read_auth(
                Some(auth),
                with_object_name(Some(object_name.clone()), async {
                    let slice = api
                        .get_slice(Address::default(), &GetSliceReq { track, spool: SpoolIndex(0) })
                        .await
                        .expect("get_slice");
                    assert_eq!(slice.data.as_ref(), b"slice");

                    let data = api
                        .get_track_data(Address::default(), &GetTrackDataReq { track })
                        .await
                        .expect("get_track_data");
                    assert_eq!(
                        data.data,
                        tape_core::prelude::BlobData::Inline(b"inline".to_vec())
                    );

                    let obj = api.get_object_bytes(track).await.expect("get_object_bytes");
                    assert_eq!(obj, b"object");

                    let range = api.get_object_bytes_range(track, 0, 4).await.expect("range");
                    assert_eq!(range, b"part");

                    let trk = api.get_track_bytes(track).await.expect("get_track_bytes");
                    assert_eq!(trk, b"track");

                    let bkt = api
                        .get_bucket_object_bytes(tape, "docs/secret.pdf")
                        .await
                        .expect("get_bucket_object_bytes");
                    assert_eq!(bkt, b"bucket-object");

                    let mut sink = Vec::new();
                    api.copy_object_into(track, &mut sink).await.expect("copy_object_into");
                    assert_eq!(sink, b"object");

                    let shares = api
                        .list_shares_by_tape(Address::default(), &ListSharesByTapeReq { tape })
                        .await
                        .expect("list_shares");
                    assert!(shares.shares.is_empty());

                    let health = api
                        .get_health(Address::default(), &GetHealthReq)
                        .await
                        .expect("get_health");
                    assert!(health.ok);
                }),
            ),
        )
        .await;

        server.abort();

        let seen = captured.lock().expect("lock");
        assert_eq!(seen.len(), 9);
        for (tag, (req_id, auth_hdr, name_hdr)) in seen.iter() {
            assert_eq!(req_id.as_deref(), Some("gw-req-456"), "{tag} missing x-request-id");
            match *tag {
                "get_slice"
                | "get_track_data"
                | "get_object"
                | "get_track_bytes"
                | "get_bucket_object" => {
                    let auth_hdr = auth_hdr.as_deref().expect("Authorization present");
                    let name_hdr = name_hdr.as_deref().expect("x-tape-object-name present");
                    assert_eq!(parse_authorization_header(auth_hdr), Ok(Some(auth)));
                    assert_eq!(decode_object_name(name_hdr), Ok(object_name.clone()));
                }
                "list_shares" | "get_health" => {
                    assert!(auth_hdr.is_none(), "{tag} must not leak Authorization");
                    assert!(name_hdr.is_none(), "{tag} must not leak x-tape-object-name");
                }
                other => panic!("unexpected tag {other}"),
            }
        }
    }
}
