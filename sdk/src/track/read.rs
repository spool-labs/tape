use std::collections::HashMap;

use bytemuck::Zeroable;
use bytes::Bytes;

use tape_rpc::Rpc;
use tape_api::state::Epoch;
use tape_core::prelude::{SpoolIndex, BlobData, VirtualGroup};
use tape_core::spooler::GroupFold;
use tape_core::track::types::CompressedTrack;
use tape_crypto::prelude::{Address, Hash};
use tape_crypto::hash::hash;
use tape_peer_manager::PeerNode;
use tape_protocol::api::{with_read_auth, ApiError, GetTrackDataReq};
use tape_protocol::{Api, EpochBundle, ProtocolState};
use tokio::task::spawn_blocking;

use crate::codec::decoder::BlobDecoder;
use crate::codec::encoder::BlobEncoder;
use crate::error::{ClientError, DownloadError, TapedriveError};
use crate::metrics::{Operation, Phase};
use crate::progress::{Step, UnitKind, LONE_UNIT};
use crate::tapedrive::Tapedrive;
use crate::track::{bootstrap_network_state, network_params, params_of};
use crate::transfer::downloader::ParallelDownloader;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    pub async fn read(&self, track: &Address) -> Result<Vec<u8>, TapedriveError> {
        self.read_as(track, Operation::ReadTrack).await
    }

    pub(crate) async fn read_as(
        &self,
        track: &Address,
        operation: Operation,
    ) -> Result<Vec<u8>, TapedriveError> {
        read_track(self, track, None, operation, ReadRole::Lone).await
    }

    /// Read a track whose record the caller already holds
    pub(crate) async fn read_known(
        &self,
        track: &Address,
        record: CompressedTrack,
        operation: Operation,
        role: ReadRole,
    ) -> Result<Vec<u8>, TapedriveError> {
        read_track(self, track, Some(record), operation, role).await
    }

    /// Verify that `data` matches the on-chain commitment for a track.
    pub async fn verify(&self, track: &Address, data: &[u8]) -> Result<bool, TapedriveError> {
        let timer = self
            .timer(Operation::Verify, Phase::Total)
            .bytes(data.len() as u64);
        let result = verify_track_data(self, track, data).await;
        timer.finish_result(&result);
        result
    }
}

pub fn localize_slices(group: VirtualGroup, slices: &[(SpoolIndex, Bytes)]) -> Vec<(SpoolIndex, &[u8])> {
    let base = group.base_spool();
    slices
        .iter()
        .map(|(global_idx, data)| (*global_idx - base, data.as_ref()))
        .collect()
}

/// What a track read is to the transfer it runs in
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadRole {
    /// The whole transfer, unless the track turns out to be a stream's manifest
    Lone,
    /// A part of a larger read, whose caller reports where it belongs
    Part,
}

pub async fn read_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    track: &Address,
    known: Option<CompressedTrack>,
    operation: Operation,
    role: ReadRole,
) -> Result<Vec<u8>, TapedriveError> {
    let total = client.timer(operation, Phase::Total);
    let result = async {
        bootstrap_network_state(client, Some(operation)).await?;

        let track_info = match known {
            Some(track_info) => track_info,
            None => {
                let metadata = client.timer(operation, Phase::TrackMetadata);
                let track_info = client.get_track(track).await;
                metadata.finish_result(&track_info);
                track_info?
            }
        };

        let auth = client.effective_track_read_auth(&track_info);
        with_read_auth(auth, async {
            let data = client.timer(operation, Phase::BlobData);
            let track_data = fetch_track_data(client, *track, track_info.group, operation).await;
            data.finish_result(&track_data);
            let track_data = track_data?;

            if track_info.is_inline() {
                let BlobData::Inline(bytes) = track_data else {
                    return Err(TapedriveError::InvalidArgument(
                        "expected raw track data".into(),
                    ));
                };
                if hash(&bytes) != track_info.value_hash {
                    return Err(TapedriveError::CommitmentMismatch);
                }
                return Ok(bytes);
            }

            let BlobData::Coded(blob) = track_data else {
                return Err(TapedriveError::InvalidArgument(
                    "expected blob track data".into(),
                ));
            };
            if blob.get_hash() != track_info.value_hash {
                return Err(TapedriveError::CommitmentMismatch);
            }

            // A stream's manifest is registered at the size of its stream, so a coded
            // track whose blob is another size is one, and its stream plans itself.
            if role == ReadRole::Lone && blob.size == track_info.size {
                client.report(Step::Planned { kind: UnitKind::Track, sizes: vec![track_info.size] });
                client.report(Step::Fetching { unit: LONE_UNIT, track: *track });
            }

            let group = track_info.group;

            let locate = client.timer(operation, Phase::Locate);
            let state = bootstrap_network_state(client, Some(operation)).await;
            locate.finish_result(&state);

            let state = state?;
            let profile = params_of(&state)?.profile;
            let k = usize::from(profile.k());
            let download = client.timer(operation, Phase::Download);

            let slices = download_slices(client, *track, state.group_peers(group), k).await;
            let slices = match slices {
                Ok(slices) => Ok(slices),
                // This epoch's holders fell short, so ask the nodes that held the
                // group last epoch. They keep serving it while the new ones pull.
                Err(error) => match previous_group_peers(client, &state, group).await {
                    Some(previous) => download_slices(client, *track, previous, k).await,
                    None => Err(error),
                },
            }
            .map_err(ClientError::Download);

            let download = match &slices {
                Ok(slices) => download
                    .bytes(slices.iter().map(|(_, data)| data.len() as u64).sum())
                    .chunks(slices.len() as u64),
                Err(_) => download,
            };
            download.finish_result(&slices);
            let slices = slices?;

            let decode = client.timer(operation, Phase::Decode);
            let data = spawn_blocking(move || {
                BlobDecoder::try_new(profile)?.decode(&localize_slices(group, &slices))
            })
            .await
            .map_err(|error| TapedriveError::Download(ClientError::Decoding(error.to_string())))
            .and_then(|data| data.map_err(|e| TapedriveError::Download(ClientError::Decoding(e.to_string()))));
            let decode = match &data {
                Ok(data) => decode.bytes(data.len() as u64),
                Err(_) => decode,
            };
            decode.finish_result(&data);

            if data.is_ok() {
                client.report(Step::Done { track: *track });
            }

            data
        })
        .await
    }
    .await;

    let total = match &result {
        Ok(data) => total.bytes(data.len() as u64),
        Err(_) => total,
    };
    total.finish_result(&result);
    result
}

pub async fn verify_track_data<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    track: &Address,
    data: &[u8],
) -> Result<bool, TapedriveError> {
    let profile = network_params(client, Some(Operation::Verify)).await?.profile;

    let metadata = client.timer(Operation::Verify, Phase::TrackMetadata);
    let track_info = client.get_track(track).await;
    metadata.finish_result(&track_info);
    let track_info = track_info?;

    if track_info.is_inline() {
        return Ok(hash(data) == track_info.value_hash);
    }

    let data_timer = client.timer(Operation::Verify, Phase::BlobData);
    let auth = client.effective_track_read_auth(&track_info);
    let track_data = with_read_auth(
        auth,
        fetch_track_data(client, *track, track_info.group, Operation::Verify),
    )
    .await;
    data_timer.finish_result(&track_data);
    let BlobData::Coded(blob) = track_data? else {
        return Err(TapedriveError::InvalidArgument(
            "expected blob track data".into(),
        ));
    };
    if blob.get_hash() != track_info.value_hash {
        return Err(TapedriveError::CommitmentMismatch);
    }

    let encode = client
        .timer(Operation::Verify, Phase::Encode)
        .bytes(data.len() as u64);
    let result = BlobEncoder::try_new(profile)
        .and_then(|mut encoder| encoder.encode_with_root(data.to_vec()))
        .map_err(|e| TapedriveError::Encoding(e.to_string()));
    encode.finish_result(&result);
    let (_, root) = result?;

    let computed: Hash = root;
    Ok(computed == blob.commitment)
}

/// Fetch enough of a track's slices from the given holders to decode it
async fn download_slices<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    track: Address,
    holders: Vec<(SpoolIndex, Address)>,
    k: usize,
) -> Result<Vec<(SpoolIndex, Bytes)>, DownloadError> {
    let slice_to_node: HashMap<SpoolIndex, Address> = holders.into_iter().collect();

    ParallelDownloader::new(
        track,
        slice_to_node,
        k,
        client.read_options.slice_concurrency.unwrap_or(k + 1),
    )
    .with_reputation(client.reputation.clone())
    .with_progress(client.progress.clone())
    .download_enough_slices(client.api.as_ref())
    .await
}

/// The nodes that held a virtual group last epoch, by the group's stored spools
///
/// Read from the chain only when this epoch's holders fall short, so a read
/// that succeeds pays nothing for it. After the group count changes, the nodes
/// that held a group's data keep serving it while any new holders pull.
async fn previous_group_peers<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    state: &ProtocolState,
    group: VirtualGroup,
) -> Option<Vec<(SpoolIndex, Address)>> {
    if state.epoch().is_zero() {
        return None;
    }

    let system = &state.system;
    let previous = GroupFold::new(system.previous_group_count)?;
    let account = client
        .rpc()
        .get_group(state.epoch().prev(), previous.live_group(group))
        .await
        .ok()?;

    // A node that left the groups is in no current entry, so the directory
    // learns how to reach it from last epoch's entry. A current holder's
    // entry wins.
    let entries = EpochBundle::new(Epoch::zeroed(), vec![account]);
    for holder in entries.holders() {
        if state.find_holder(holder.node).is_none() {
            client.peer_manager.add_peer(PeerNode::from_holder(holder));
        }
    }

    let width = usize::from(system.code().ok()?.n());
    let peers: Vec<(SpoolIndex, Address)> = account
        .spools
        .iter()
        .take(width)
        .enumerate()
        .filter(|(_, spool)| spool.node != Address::default())
        .map(|(position, spool)| (group.spool_at(position), spool.node))
        .collect();

    (!peers.is_empty()).then_some(peers)
}

pub(crate) async fn fetch_track_data<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    track: Address,
    group: VirtualGroup,
    operation: Operation,
) -> Result<BlobData, TapedriveError> {
    if client.api.is_gateway() {
        let req = GetTrackDataReq { track };
        return match client.api.get_track_data(Address::default(), &req).await {
            Ok(res) => Ok(res.data),
            Err(ApiError::NotFound) => Err(TapedriveError::NotFound),
            Err(error) => Err(TapedriveError::from(error)),
        };
    }

    let state = bootstrap_network_state(client, Some(operation)).await?;

    let mut peers = Vec::new();
    let mut saw_not_found = false;
    let mut last_error = None;
    for (_, node_id) in state.group_peers(group) {
        if peers.contains(&node_id) {
            continue;
        }
        peers.push(node_id);

        let req = GetTrackDataReq { track };
        match client.api.get_track_data(node_id, &req).await {
            Ok(res) => return Ok(res.data),
            Err(ApiError::NotFound) => saw_not_found = true,
            Err(ApiError::NotResponsible) => {}
            Err(error) => last_error = Some(error),
        }
    }

    // None of this epoch's holders had it, so ask the nodes that held the
    // group last epoch. They keep an inline payload the new ones still pull.
    for (_, node_id) in previous_group_peers(client, &state, group).await.unwrap_or_default() {
        if peers.contains(&node_id) {
            continue;
        }
        peers.push(node_id);

        let req = GetTrackDataReq { track };
        if let Ok(res) = client.api.get_track_data(node_id, &req).await {
            return Ok(res.data);
        }
    }

    if let Some(error) = last_error {
        Err(TapedriveError::from(error))
    } else if saw_not_found {
        Err(TapedriveError::NotFound)
    } else {
        Err(TapedriveError::Peer(ApiError::Other(
            "no responsible peer returned track data".into(),
        )))
    }
}

#[cfg(test)]
mod tests {
    use rpc_litesvm::LiteSvmRpc;
    use tape_api::program::tapedrive::{self, group_pda};
    use tape_api::state::{Group, System};
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::spooler::GroupIndex;
    use tape_core::system::Spool;
    use tape_core::thresholds::TrustModel;
    use tape_core::types::EpochNumber;
    use tape_core::types::network::NetworkAddress;

    use super::*;

    const EPOCH: EpochNumber = EpochNumber(3);
    const GROUP: GroupIndex = GroupIndex(0);

    fn to_local(port: u16) -> NetworkAddress {
        NetworkAddress::new_ipv4([127, 0, 0, 1], port)
    }

    /// The only group of an epoch, held by these nodes at these ports
    fn held_group(epoch: EpochNumber, holders: &[(Address, u16)]) -> Group {
        let mut group = Group {
            id: GROUP,
            epoch,
            ..Group::zeroed()
        };
        for (position, (node, port)) in holders.iter().enumerate() {
            group.spools[position] = Spool {
                node: *node,
                network_address: to_local(*port),
                ..Spool::zeroed()
            };
        }

        group
    }

    // a node that left the groups is reached at last epoch's entry, and a current holder keeps its own
    #[tokio::test]
    async fn left_node_entry() {
        let stayed = Address::new_unique();
        let left = Address::new_unique();
        let older = held_group(EPOCH.prev().prev(), &[(left, 1)]);
        let previous = held_group(EPOCH.prev(), &[(stayed, 2), (left, 3)]);
        let current = held_group(EPOCH, &[(stayed, 4)]);

        let system = System {
            profile: TAPENET_PROFILE.into(),
            trust_model: TrustModel::Permissionless.into(),
            previous_group_count: 1,
            ..System::zeroed()
        };
        let epoch = Epoch {
            id: EPOCH,
            total_groups: 1,
            ..Epoch::zeroed()
        };
        let state = ProtocolState::new(system, EpochBundle::new(epoch, vec![current]));

        let rpc = LiteSvmRpc::new();
        let (address, _) = group_pda(EPOCH.prev(), GROUP);
        rpc.set_account_data(address, tapedrive::ID, &previous.pack())
            .expect("put last epoch's group on chain");
        let client = Tapedrive::new_read_only(rpc);
        // the directory keeps what it learned in an older epoch
        let learned = EpochBundle::new(Epoch::zeroed(), vec![older]);
        for holder in learned.holders() {
            client.peer_manager.add_peer(PeerNode::from_holder(holder));
        }
        client.peer_manager.resolve_peers(&state);

        let peers = previous_group_peers(&client, &state, VirtualGroup(0)).await;

        assert_eq!(peers.expect("last epoch's holders").len(), 2);
        assert_eq!(client.peer_manager.resolve(left), Some(to_local(3)));
        assert_eq!(client.peer_manager.resolve(stayed), Some(to_local(4)));
    }

    // fetch_track_data sends a single request when using a gateway transport instead of retrying per group peer
    #[tokio::test]
    async fn gateway_fetch_track_data_single_request() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        use axum::http::StatusCode;
        use axum::routing::get;
        use axum::Router;

        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("addr"));
        let router = Router::new().route(
            "/v1/tracks/{id}/data",
            get(move || {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    StatusCode::NOT_FOUND
                }
            }),
        );
        tokio::spawn(async move { axum::serve(listener, router).await });

        let group = held_group(
            EPOCH,
            &[
                (Address::new_unique(), 1),
                (Address::new_unique(), 2),
                (Address::new_unique(), 3),
                (Address::new_unique(), 4),
            ],
        );
        let system = System {
            profile: TAPENET_PROFILE.into(),
            trust_model: TrustModel::Permissionless.into(),
            ..System::zeroed()
        };
        let epoch = Epoch {
            id: EPOCH,
            total_groups: 1,
            ..Epoch::zeroed()
        };
        let state = ProtocolState::new(system, EpochBundle::new(epoch, vec![group]));

        let client = Tapedrive::new_read_only(LiteSvmRpc::new())
            .with_gateway(base)
            .expect("hybrid");
        client.store_state(state);

        let err = fetch_track_data(&client, Address::new_unique(), VirtualGroup(0), Operation::ReadTrack)
            .await
            .expect_err("404 from gateway");

        assert!(matches!(err, TapedriveError::NotFound));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
