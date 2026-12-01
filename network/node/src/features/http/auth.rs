//! Application-layer peer authorization.
//!
//! The TLS layer ([`super::peer_identity::PeerIdentityAcceptor`]) captures the
//! client cert's SPKI as a [`PeerIdentity`] and attaches it to every request
//! on that connection. This module turns that raw identity into request-scoped
//! peer capabilities:
//! - [`ActivePeer`]: the cert maps to a node that holds a spool in the current
//!   or the previous epoch, or is in the next epoch's active set.
//! - [`StakedPeer`]: the cert maps to a registered node whose stake satisfies
//!   the local node's access threshold.
//!
//! Nothing on chain keeps a TLS key to one node. Each capability goes to the
//! node that earns it among those that carry the key, so a node registered
//! under another node's key takes nothing from it.
//!
//! Committee-only handlers declare `_active_peer: ActivePeer`; hard-gated read
//! handlers declare `_staked_peer: StakedPeer`; threshold-conditioned routes
//! declare `MaybeStakedPeer` and apply the local threshold explicitly. Axum's
//! extractor machinery returns `403 FORBIDDEN` if the relevant hard-gate
//! extension is absent, which happens when:
//! - the request came in on the HTTP listener (no client cert, no mTLS),
//! - the client dialled HTTPS without presenting a cert,
//! - the client cert's SPKI doesn't map to any known node, or
//! - the mapped node lacks the required committee membership or access stake.
//!
//! The HTTPS listener installs [`authorize_peer`] as a middleware layer so the
//! check runs on every request. The HTTP listener omits it, so these extractors
//! are unreachable from the plaintext side regardless of what the caller does.

use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::Response;

use tape_peer_manager::PeerNode;
use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_core::types::coin::{Coin, TAPE};
use tape_core::types::tls::NetworkTlsPubkey;
use tape_crypto::Address;
use tape_protocol::{Api, ProtocolState};
use tracing::trace;

use crate::core::atlas::AtlasBuffer;

use super::peer_identity::PeerIdentity;
use super::state::AppState;

/// A request caller authenticated as a committee peer via mTLS.
///
/// Present in request extensions only when the handshake yielded a client cert
/// whose SPKI maps to a known node account that holds a spool in the current
/// or the previous epoch, or is in the next epoch's active set.
#[derive(Clone, Copy, Debug)]
pub struct ActivePeer {
    pub node: Address,
    pub tls_pubkey: NetworkTlsPubkey,
}

/// A request caller authenticated as a stake-qualified read peer via mTLS.
#[derive(Clone, Copy, Debug)]
pub struct StakedPeer {
    pub node: Address,
    pub tls_pubkey: NetworkTlsPubkey,
    pub stake: Coin<TAPE>,
}

/// Optional stake-qualified peer capability.
#[derive(Clone, Copy, Debug)]
pub struct MaybeStakedPeer(pub Option<StakedPeer>);

/// Optional committee-peer capability.
#[derive(Clone, Copy, Debug)]
pub struct MaybeActivePeer(pub Option<ActivePeer>);

/// A request caller authenticated as a configured atlas observer via mTLS.
///
/// Observers are operator-configured identities (the atlas collector), not
/// registered nodes; the allowlist lives in the https config.
#[derive(Clone, Copy, Debug)]
pub struct ObserverPeer {
    pub tls_pubkey: NetworkTlsPubkey,
}

/// The observer capability for a connection identity, when its client cert is
/// on the atlas allowlist. Shared by the node's peer authorization and the
/// gateway's dedicated observe listener so the check cannot drift.
pub fn observer_capability(atlas: &AtlasBuffer, identity: PeerIdentity) -> Option<ObserverPeer> {
    let tls_pubkey = identity.pubkey()?;
    atlas.is_observer(tls_pubkey).then_some(ObserverPeer { tls_pubkey })
}

impl<S> axum::extract::FromRequestParts<S> for ActivePeer
where
    S: Send + Sync,
{
    type Rejection = StatusCode;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        parts
            .extensions
            .get::<ActivePeer>()
            .copied()
            .ok_or(StatusCode::FORBIDDEN)
    }
}

impl<S> axum::extract::FromRequestParts<S> for StakedPeer
where
    S: Send + Sync,
{
    type Rejection = StatusCode;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        parts
            .extensions
            .get::<StakedPeer>()
            .copied()
            .ok_or(StatusCode::FORBIDDEN)
    }
}

impl<S> axum::extract::FromRequestParts<S> for ObserverPeer
where
    S: Send + Sync,
{
    type Rejection = StatusCode;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        parts
            .extensions
            .get::<ObserverPeer>()
            .copied()
            .ok_or(StatusCode::FORBIDDEN)
    }
}

impl<S> axum::extract::FromRequestParts<S> for MaybeStakedPeer
where
    S: Send + Sync,
{
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        Ok(Self(parts.extensions.get::<StakedPeer>().copied()))
    }
}

impl<S> axum::extract::FromRequestParts<S> for MaybeActivePeer
where
    S: Send + Sync,
{
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        Ok(Self(parts.extensions.get::<ActivePeer>().copied()))
    }
}

/// Middleware: read the connection's `PeerIdentity`, map it to known node
/// accounts, and inject [`ActivePeer`] and/or [`StakedPeer`] capabilities when
/// the node satisfies those classes. Always calls `next` — gated handlers 403
/// via their extractors when the relevant capability is absent.
pub async fn authorize_peer<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    mut req: Request,
    next: Next,
) -> Response
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let identity = req
        .extensions()
        .get::<PeerIdentity>()
        .copied()
        .unwrap_or_default();

    if let Some(observer) = observer_capability(&state.context.atlas, identity) {
        req.extensions_mut().insert(observer);
    }
    if let Some(tls_pubkey) = identity.pubkey() {
        let peers = state.context.peer_manager.peers_for_tls_pubkey(tls_pubkey);
        let threshold = local_access_threshold(&state);
        let active = find_committee_peer(&peers, &state.context.state());
        let staked = find_most_staked(&peers);

        if let Some(node) = active {
            req.extensions_mut().insert(ActivePeer { node, tls_pubkey });
        }
        if let Some(peer) = staked {
            if peer.stake >= threshold {
                req.extensions_mut().insert(StakedPeer {
                    node: peer.node,
                    tls_pubkey,
                    stake: peer.stake,
                });
            }
        }

        if peers.is_empty() {
            trace!(tls_pubkey = %tls_pubkey, "peer auth rejected unknown tls pubkey");
        } else {
            trace!(
                tls_pubkey = %tls_pubkey,
                nodes = peers.len(),
                active = ?active,
                access_threshold = threshold.0,
                "peer auth resolved"
            );
        }
    } else {
        trace!("peer auth anonymous request");
    }

    next.run(req).await
}

pub fn local_access_threshold<Db, Cluster, Blockchain>(
    state: &AppState<Db, Cluster, Blockchain>,
) -> Coin<TAPE>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    state
        .context
        .peer_manager
        .get(state.context.node_address())
        .map(|peer| peer.preferences.access_threshold)
        .unwrap_or(TAPE(0))
}

/// Find the committee peer among the nodes that carry one TLS key, the lowest
/// address when several are.
fn find_committee_peer(peers: &[PeerNode], state: &ProtocolState) -> Option<Address> {
    for peer in peers {
        if state.is_committee_peer(peer.node) {
            return Some(peer.node);
        }
    }
    None
}

/// Find the node with the most stake among the nodes that carry one TLS key,
/// the lowest address on a tie.
fn find_most_staked(peers: &[PeerNode]) -> Option<&PeerNode> {
    let mut most: Option<&PeerNode> = None;
    for peer in peers {
        match most {
            Some(staked) if staked.stake >= peer.stake => {}
            Some(_) | None => most = Some(peer),
        }
    }
    most
}

#[cfg(test)]
mod tests {
    use tape_core::types::coin::TAPE;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_core::types::EpochNumber;
    use tape_crypto::Address;
    use tape_peer_manager::PeerNode;

    use super::{find_committee_peer, find_most_staked};
    use crate::harness::NodeHarness;

    // a node with no spool and no stake, registered under a holder's TLS key
    // at a lower address, takes neither check from the holder
    #[tokio::test]
    async fn squatter_on_tls_key() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(7);
        ctx.refresh_peers().await.expect("refresh peers");
        let state = ctx.state();
        let holder = Address::from(harness.node(0).node_address);
        let mut low = [0u8; 32];
        low[31] = 1;
        let squatter = Address::new(low);
        let key = NetworkTlsPubkey::new_unique();
        assert!(state.find_holder(holder).is_some());
        assert!(squatter < holder);

        let mut entry = ctx.peer_manager.get(holder).expect("holder entry");
        assert!(entry.stake > TAPE(0));
        entry.tls_pubkey = key;
        ctx.peer_manager.add_peer(entry.clone());
        ctx.peer_manager.add_peer(PeerNode {
            node: squatter,
            stake: TAPE(0),
            ..entry
        });

        let peers = ctx.peer_manager.peers_for_tls_pubkey(key);
        let staked = find_most_staked(&peers).expect("a staked peer");

        assert_eq!(peers[0].node, squatter);
        assert_eq!(find_committee_peer(&peers, &state), Some(holder));
        assert_eq!(staked.node, holder);
    }

    // a key no node carries, or only nodes outside the committee carry,
    // passes neither check
    #[tokio::test]
    async fn unknown_tls_key() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(7);
        ctx.refresh_peers().await.expect("refresh peers");
        let state = ctx.state();
        let key = NetworkTlsPubkey::new_unique();

        let unset = ctx.peer_manager.peers_for_tls_pubkey(NetworkTlsPubkey::default());
        assert!(unset.is_empty());
        assert!(find_committee_peer(&unset, &state).is_none());
        assert!(find_most_staked(&unset).is_none());

        let holder = Address::from(harness.node(0).node_address);
        let entry = ctx.peer_manager.get(holder).expect("holder entry");
        ctx.peer_manager.add_peer(PeerNode {
            node: Address::new_unique(),
            tls_pubkey: key,
            stake: TAPE(0),
            ..entry
        });

        let outside = ctx.peer_manager.peers_for_tls_pubkey(key);
        assert_eq!(outside.len(), 1);
        assert!(find_committee_peer(&outside, &state).is_none());
    }
}
