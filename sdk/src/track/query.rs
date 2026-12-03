use std::time::Instant;

use futures::stream::{FuturesUnordered, StreamExt};
use tape_rpc::Rpc;
use tokio::time::{Instant as TokioInstant, sleep};
use tape_api::program::tapedrive::TrackAddress;
use tape_core::track::types::{CompressedTrack, CompressedTrackProof, KeyKind};
use tape_crypto::address::Address;
use tape_crypto::hash::hash;
use tape_crypto::Hash;
use tape_core::types::TrackNumber;
use tape_protocol::api::{
    ApiError, FindTrackByNameReq, FindTrackByNameRes, FindTrackReq, FindTrackRes,
    FindTrackVersion, GetTrackByNumberReq, GetTrackByNumberRes, GetTrackNameReq,
    GetTrackNameRes, GetTrackProofReq, GetTrackProofRes, GetTrackReq, GetTrackRes,
    ListTracksByTapeReq, ListTracksByTapeRes,
};
use tape_protocol::Api;

use crate::bootstrap::{HEDGE_DELAY, counts_against_peer};
use crate::error::TapedriveError;
use crate::tapedrive::Tapedrive;
use crate::track::bootstrap_network_state;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {

    /// Fetch a track's current compressed state from peers.
    pub async fn get_track(&self, track: &Address) -> Result<CompressedTrack, TapedriveError> {
        query_track(self, track).await
    }

    /// Fetch a track by its version number under a tape.
    pub async fn get_track_by_number(
        &self,
        tape: &Address,
        track_number: TrackNumber,
    ) -> Result<CompressedTrack, TapedriveError> {
        query_track_by_number(self, tape, track_number).await
    }

    /// Find a track by its `key_hash` and `key_kind` under a tape.
    ///
    /// A file track and its chunk tracks hold the same `key_hash`, so the
    /// `key_kind` says which of them is asked for.
    pub async fn find_track(
        &self,
        tape: &Address,
        key_hash: Hash,
        key_kind: KeyKind,
        version: FindTrackVersion,
    ) -> Result<CompressedTrack, TapedriveError> {
        query_find_track(self, tape, key_hash, key_kind, version).await
    }

    /// Find the latest track written under a name on a tape.
    ///
    /// The name is the name on chain: plaintext for a public track and
    /// ciphertext for a private one. The answer is checked against the
    /// name: the leaf sits on this tape, its `key_kind` is `Name` and its
    /// `key_hash` is the hash of the name.
    pub async fn find_track_by_name(
        &self,
        tape: &Address,
        name: &[u8],
    ) -> Result<CompressedTrack, TapedriveError> {
        query_find_track_by_name(self, tape, name).await
    }

    /// List tracks on a tape, ordered by track number, with pagination.
    pub async fn list_tracks_by_tape(
        &self,
        tape: &Address,
        cursor: Option<TrackNumber>,
        limit: u32,
    ) -> Result<(Vec<CompressedTrack>, Option<TrackNumber>), TapedriveError> {
        query_tracks_by_tape(self, tape, cursor, limit).await
    }

    /// Fetch a verifiable proof for a track (used to delete it).
    pub async fn get_track_proof(
        &self,
        track: &Address,
    ) -> Result<CompressedTrackProof, TapedriveError> {
        query_track_proof(self, track).await
    }
}

pub(crate) async fn queryable_peers<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
) -> Result<Vec<Address>, TapedriveError> {
    // A gateway answers for every node, so one placeholder peer means one request
    if client.api.is_gateway() {
        return Ok(vec![Address::default()]);
    }

    let state = bootstrap_network_state(client, None).await?;
    // The holders are indexed by node, so each one is listed once
    let peers: Vec<Address> = state.current.holders().map(|holder| holder.node).collect();

    if peers.is_empty() {
        return Err(TapedriveError::Peer(ApiError::Other(
            "no node holds a spool in the current epoch".into(),
        )));
    }

    Ok(peers)
}

/// Race one request per peer, yielding results in completion order. The
/// caller returns on the first useful response; dropping the stream cancels
/// the rest.
pub(crate) fn race_peers<PeerFuture>(
    peers: Vec<Address>,
    call: impl Fn(Address) -> PeerFuture,
) -> FuturesUnordered<PeerFuture>
where
    PeerFuture: std::future::Future,
{
    peers.into_iter().map(call).collect()
}

/// Ask peers in a widening ladder rather than all at once.
///
/// The old behaviour sent one request per peer, so every metadata lookup
/// asked every node that holds a spool and rediscovered the dead ones. Here
/// the best few peers are asked first and the circle widens only while nobody
/// has answered, which keeps the latency of a race without its cost.
///
/// Outcomes feed reputation, so the ordering improves as the client runs.
pub(crate) async fn query_ladder<Blockchain, Cluster, PeerFuture, AcceptFuture, T>(
    client: &Tapedrive<Blockchain, Cluster>,
    call: impl Fn(Address) -> PeerFuture,
    accept: impl Fn(T) -> AcceptFuture,
) -> Result<T, TapedriveError>
where
    Blockchain: Rpc,
    Cluster: Api,
    PeerFuture: std::future::Future<Output = Result<T, ApiError>>,
    AcceptFuture: std::future::Future<Output = Result<Option<T>, TapedriveError>>,
{
    let peers = queryable_peers(client).await?;
    let ordered = client.reputation.order(&peers);
    let width = client.read_options.query_fan_out.max(1);

    let mut saw_not_found = false;
    let mut last_error = None;
    let mut launched = 0usize;
    let mut pending = FuturesUnordered::new();

    let launch = |index: usize, pending: &mut FuturesUnordered<_>| {
        let node = ordered[index];
        let started = Instant::now();
        let future = call(node);
        pending.push(async move { (node, started, future.await) });
    };

    while launched < width.min(ordered.len()) {
        launch(launched, &mut pending);
        launched += 1;
    }

    let hedge = sleep(HEDGE_DELAY);
    tokio::pin!(hedge);

    loop {
        tokio::select! {
            biased;

            // Safe: next() is cancellation-safe, an unfinished request stays in the set
            Some((node, started, result)) = pending.next() => {
                match result {
                    Ok(value) => {
                        client.reputation.record_success(node, started.elapsed());
                        match accept(value).await? {
                            Some(accepted) => return Ok(accepted),
                            None => last_error = Some(ApiError::StaleTrackProof),
                        }
                    }
                    Err(error) => {
                        // A peer that answers "no" is healthy, it simply lacks
                        // the record, and the same goes for backpressure or a
                        // spool it does not own.
                        match counts_against_peer(&error) {
                            true => client.reputation.record_failure(node),
                            false => client.reputation.record_success(node, started.elapsed()),
                        }
                        // Absence is reported as absence, not as the last
                        // transport error, so it stays out of the error slot.
                        match error {
                            ApiError::NotFound => saw_not_found = true,
                            error => last_error = Some(error),
                        }
                        // The slot is free, so take the next peer straight away.
                        // Waiting out the hedge here would spend it on a peer we
                        // already know did not answer.
                        if launched < ordered.len() {
                            launch(launched, &mut pending);
                            launched += 1;
                            hedge.as_mut().reset(TokioInstant::now() + HEDGE_DELAY);
                        }
                    }
                }
            }

            // Safe: the sleep is pinned, so a lost race resumes it
            _ = &mut hedge, if launched < ordered.len() => {
                launch(launched, &mut pending);
                launched += 1;
                hedge.as_mut().reset(TokioInstant::now() + HEDGE_DELAY);
            }

            else => break,
        }
    }

    Err(finish_peer_query(last_error, saw_not_found))
}

fn finish_peer_query(last_error: Option<ApiError>, saw_not_found: bool) -> TapedriveError {
    if let Some(error) = last_error {
        TapedriveError::from(error)
    } else if saw_not_found {
        TapedriveError::NotFound
    } else {
        TapedriveError::Peer(ApiError::Other(
            "no responsive peers available".into(),
        ))
    }
}

pub async fn query_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    track: &Address,
) -> Result<CompressedTrack, TapedriveError> {
    query_ladder(
        client,
        |node| {
            let req = GetTrackReq { track: *track };
            async move { client.api.get_track(node, &req).await }
        },
        |res: GetTrackRes| async move { Ok(Some(res)) },
    )
    .await
    .map(|res| res.track)
}

pub async fn query_track_by_number<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape: &Address,
    track_number: TrackNumber,
) -> Result<CompressedTrack, TapedriveError> {
    query_ladder(
        client,
        |node| {
            let req = GetTrackByNumberReq { tape: *tape, track_number };
            async move { client.api.get_track_by_number(node, &req).await }
        },
        |res: GetTrackByNumberRes| async move { Ok(Some(res)) },
    )
    .await
    .map(|res| res.track)
}

pub async fn query_find_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape: &Address,
    key_hash: Hash,
    key_kind: KeyKind,
    version: FindTrackVersion,
) -> Result<CompressedTrack, TapedriveError> {
    query_ladder(
        client,
        |node| {
            let req = FindTrackReq {
                tape: *tape,
                key_hash,
                key_kind,
                version: version.clone(),
            };
            async move { client.api.find_track(node, &req).await }
        },
        |res: FindTrackRes| async move {
            if key_kind == KeyKind::Share {
                let valid = res.track.tape == *tape
                    && res.track.key_hash == key_hash
                    && res.track.key_kind_enum() == Some(KeyKind::Share)
                    && res.track.is_certified();
                return Ok(valid.then_some(res));
            }
            Ok(Some(res))
        },
    )
    .await
    .map(|res| res.track)
}

pub async fn query_find_track_by_name<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape: &Address,
    name: &[u8],
) -> Result<CompressedTrack, TapedriveError> {
    let key_hash = hash(name);
    let found = query_ladder(
        client,
        |node| {
            let req = FindTrackByNameReq {
                tape: *tape,
                name: name.to_vec(),
            };
            async move { client.api.find_track_by_name(node, &req).await }
        },
        // The peer picks the leaf it sends, so one that stands for another name is passed over.
        |res: FindTrackByNameRes| async move {
            let is_named = res.track.tape == *tape
                && res.track.key_kind_enum() == Some(KeyKind::Name)
                && res.track.key_hash == key_hash;
            match is_named {
                true => Ok(Some(res)),
                false => Ok(None),
            }
        },
    )
    .await;

    match found {
        Ok(res) => Ok(res.track),
        Err(error) => Err(to_wrong_answer(
            error,
            "a node answered a lookup by name with a track of another name",
        )),
    }
}

/// Get the name a `Name` track was written under, plaintext or ciphertext
///
/// `key_hash` is the leaf's, and a name that hashes to another value is
/// passed over. A node that holds no name for the track answers not found.
pub async fn query_track_name<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    track: &Address,
    key_hash: Hash,
) -> Result<Vec<u8>, TapedriveError> {
    let found = query_ladder(
        client,
        |node| {
            let req = GetTrackNameReq { track: *track };
            async move { client.api.get_track_name(node, &req).await }
        },
        // The peer picks the name it sends, so one that belongs to another track is passed over.
        |res: GetTrackNameRes| async move {
            match hash(&res.name) == key_hash {
                true => Ok(Some(res)),
                false => Ok(None),
            }
        },
    )
    .await;

    match found {
        Ok(res) => Ok(res.name),
        Err(error) => Err(to_wrong_answer(
            error,
            "a node answered with the name of another track",
        )),
    }
}

pub async fn query_tracks_by_tape<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape: &Address,
    cursor: Option<TrackNumber>,
    limit: u32,
) -> Result<(Vec<CompressedTrack>, Option<TrackNumber>), TapedriveError> {
    query_ladder(
        client,
        |node| {
            let req = ListTracksByTapeReq {
                tape: *tape,
                cursor,
                limit,
            };
            async move { client.api.list_tracks_by_tape(node, &req).await }
        },
        |res: ListTracksByTapeRes| async move { Ok(Some(res)) },
    )
    .await
    .map(|res| (res.tracks, res.next_cursor))
}

pub async fn query_track_proof<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    track: &Address,
) -> Result<CompressedTrackProof, TapedriveError> {
    query_ladder(
        client,
        |node| {
            let req = GetTrackProofReq { track: *track };
            async move { client.api.get_track_proof(node, &req).await }
        },
        // A proof can be honestly served and still be stale, so it is checked
        // against the tape before it counts as an answer. Rejecting one keeps
        // the ladder going rather than failing the query.
        |res: GetTrackProofRes| async move {
            // The peer picks the proof it sends, so one for another track is passed over.
            if res.proof.state.address() != *track {
                return Ok(None);
            }
            let tape = client
                .rpc()
                .get_tape_by_address(&res.proof.state.tape)
                .await
                .map_err(TapedriveError::Rpc)?;
            match tape.tracks.verify(&res.proof).is_ok() {
                true => Ok(Some(res)),
                false => Ok(None),
            }
        },
    )
    .await
    .map(|res| res.proof)
}

/// Give a lookup its own error when every answer it got was passed over
fn to_wrong_answer(error: TapedriveError, reason: &str) -> TapedriveError {
    // the ladder reports an answer its caller passed over as a stale proof
    if matches!(error, TapedriveError::Peer(ApiError::StaleTrackProof)) {
        return TapedriveError::InvalidArgument(reason.into());
    }

    error
}

#[cfg(test)]
mod tests {
    use tape_core::track::types::TrackFlags;

    use crate::testing::{inline_track, Cluster, FIND_TRACK, FIND_TRACK_BY_NAME};

    use super::*;

    const NAME: &[u8] = b"films/a.bin";
    const BYTES: &[u8] = b"stored bytes";

    /// Hold a public inline track of `BYTES` under `NAME`, as a node does once it lands
    fn hold_named(cluster: &Cluster, tape: Address, key_kind: KeyKind, key_hash: Hash) -> CompressedTrack {
        let track = inline_track(tape, key_kind, key_hash, 0, TrackFlags::NONE, BYTES);
        let address = cluster.hold(track, BYTES);
        cluster.hold_name(address, NAME);

        track
    }

    // a lookup by name gives the `Name` leaf whose `key_hash` is the hash of the name, in one request
    #[tokio::test]
    async fn named_leaf() {
        let cluster = Cluster::new();
        let tape = Address::new_unique();
        let held = hold_named(&cluster, tape, KeyKind::Name, hash(NAME));

        let found = cluster.client.find_track_by_name(&tape, NAME).await;
        let missing = cluster.client.find_track_by_name(&tape, b"films/b.bin").await;

        assert_eq!(found.expect("lookup by name"), held);
        assert!(matches!(missing, Err(TapedriveError::NotFound)));
        assert_eq!(cluster.count(FIND_TRACK_BY_NAME), 2);
        assert_eq!(cluster.count(FIND_TRACK), 0);
    }

    // a lookup by name refuses a leaf whose `key_hash` is the hash of another name
    #[tokio::test]
    async fn other_key_hash() {
        let cluster = Cluster::new();
        let tape = Address::new_unique();
        hold_named(&cluster, tape, KeyKind::Name, hash(b"films/b.bin"));

        let refused = cluster.client.find_track_by_name(&tape, NAME).await;

        assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
    }

    // a lookup by name refuses a leaf of another `key_kind`, also when it holds the hash of the name
    #[tokio::test]
    async fn other_key_kind() {
        let kinds = [KeyKind::Value, KeyKind::Chunk, KeyKind::System];

        for key_kind in kinds {
            let cluster = Cluster::new();
            let tape = Address::new_unique();
            hold_named(&cluster, tape, key_kind, hash(NAME));

            let refused = cluster.client.find_track_by_name(&tape, NAME).await;

            assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
        }
    }

    // a lookup by name passes over a node that answers with a leaf of another name, and takes the next node's leaf
    #[tokio::test]
    async fn lying_node() {
        let cluster = Cluster::with_liar();
        let tape = Address::new_unique();
        let held = hold_named(&cluster, tape, KeyKind::Name, hash(NAME));
        let other_key_hash = hash(b"films/b.bin");
        let other = inline_track(tape, KeyKind::Name, other_key_hash, 1, TrackFlags::NONE, BYTES);
        cluster.hold_lie(other, NAME);

        let found = cluster.client.find_track_by_name(&tape, NAME).await;

        assert_eq!(found.expect("lookup by name"), held);
        assert_eq!(cluster.count_lies(FIND_TRACK_BY_NAME), 1);
        assert_eq!(cluster.count(FIND_TRACK_BY_NAME), 1);
    }

    // a lookup by `key_hash` gives the leaf of the `key_kind` asked for, file track or chunk track
    #[tokio::test]
    async fn asked_key_kind() {
        let cluster = Cluster::new();
        let tape = Address::new_unique();
        let key_hash = hash(NAME);
        let flags = TrackFlags::NONE;
        let file = inline_track(tape, KeyKind::Name, key_hash, 0, flags, BYTES);
        let chunk = inline_track(tape, KeyKind::Chunk, key_hash, 1, flags, BYTES);
        cluster.hold(file, BYTES);
        cluster.hold(chunk, BYTES);
        let latest = FindTrackVersion::Latest;

        let by_name = cluster.client.find_track(&tape, key_hash, KeyKind::Name, latest.clone()).await;
        let by_chunk = cluster.client.find_track(&tape, key_hash, KeyKind::Chunk, latest.clone()).await;
        let by_value = cluster.client.find_track(&tape, key_hash, KeyKind::Value, latest).await;

        assert_eq!(by_name.expect("file track"), file);
        assert_eq!(by_chunk.expect("chunk track"), chunk);
        assert!(matches!(by_value, Err(TapedriveError::NotFound)));
    }
}
