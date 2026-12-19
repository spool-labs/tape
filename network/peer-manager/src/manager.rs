use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, MutexGuard, PoisonError};

use tape_rpc::{Rpc, RpcError};
use tape_rpc_client::RpcClient;
use tape_core::types::network::NetworkAddress;
use tape_core::types::tls::{NetworkTlsPubkey, NETWORK_TLS_PUBKEY_LEN};
use tape_crypto::Address;
use tape_protocol::{EpochBundle, ProtocolState, fetch::fetch_state};

use crate::PeerNode;

#[derive(Debug, thiserror::Error)]
pub enum PeerManagerError {
    #[error("rpc: {0}")]
    Rpc(#[from] RpcError),
}

/// The peer directory: how to reach each node
///
/// It plays no part in deciding who is a member. A storage node loads the
/// Node accounts, patches the entries from parsed instructions, and takes a
/// Group entry only for a holder it does not know. A reader that loads no
/// Node accounts fills it from the Group entries alone.
pub struct PeerManager {
    directory: Mutex<Directory>,
}

impl Default for PeerManager {
    fn default() -> Self {
        Self::new()
    }
}

impl PeerManager {
    pub fn new() -> Self {
        Self {
            directory: Mutex::new(Directory::default()),
        }
    }

    /// Fill the directory from the Group entries of the previous and the
    /// current epoch.
    ///
    /// An entry carries the address and keys its group took when it was
    /// finalized, and the current epoch's entry wins. A peer already in the
    /// directory keeps its preferences, stake and name.
    pub fn resolve_peers(&self, state: &ProtocolState) {
        let mut directory = self.lock();
        if let Some(previous) = &state.previous {
            directory.upsert_holders(previous);
        }
        directory.upsert_holders(&state.current);
    }

    /// Add the holders of the current and the previous epoch that the
    /// directory does not know.
    ///
    /// A storage node calls this in place of `resolve_peers`. A Group entry
    /// is as old as its group, and the node's own entry may carry an address
    /// or key from a later instruction, so a known peer stays as it is.
    pub fn add_unknown_holders(&self, state: &ProtocolState) {
        let mut directory = self.lock();
        directory.add_unknown_holders(&state.current);
        if let Some(previous) = &state.previous {
            directory.add_unknown_holders(previous);
        }
    }

    /// Fetch current protocol state and fill the directory from its groups.
    pub async fn bootstrap<R: Rpc>(
        &self,
        rpc: &RpcClient<R>,
    ) -> Result<ProtocolState, PeerManagerError> {
        let state = fetch_state(rpc).await?;
        self.resolve_peers(&state);
        Ok(state)
    }

    // Peer lookup

    /// Resolve a node's network address.
    pub fn resolve(&self, node: Address) -> Option<NetworkAddress> {
        self.lock().peers.get(&node).map(|p| p.network_address)
    }

    /// Get a full PeerNode by node account address.
    pub fn get(&self, node: Address) -> Option<PeerNode> {
        self.lock().peers.get(&node).cloned()
    }

    /// Reverse lookup: list every peer whose on-chain `network_tls` is the
    /// given key, in address order.
    ///
    /// Nothing on chain keeps a key to one node, so the caller picks among
    /// them by what its check needs. An unset key lists no peer.
    pub fn peers_for_tls_pubkey(&self, tls_pubkey: NetworkTlsPubkey) -> Vec<PeerNode> {
        let directory = self.lock();
        let Some(nodes) = directory.by_tls.get(tls_pubkey.as_bytes()) else {
            return Vec::new();
        };

        let mut peers = Vec::with_capacity(nodes.len());
        for node in nodes {
            if let Some(peer) = directory.peers.get(node) {
                peers.push(peer.clone());
            }
        }
        peers
    }

    /// Check if a node is in the trusted set.
    pub fn contains(&self, node: Address) -> bool {
        self.lock().peers.contains_key(&node)
    }

    /// Count the peers in the directory.
    pub fn count(&self) -> usize {
        self.lock().peers.len()
    }

    /// Return all trusted peers.
    pub fn all(&self) -> Vec<PeerNode> {
        self.lock().peers.values().cloned().collect()
    }

    /// Insert or update a peer.
    pub fn add_peer(&self, peer: PeerNode) {
        self.lock().insert(peer);
    }

    /// Insert a newly registered peer, or refresh an existing entry's
    /// metadata. An existing entry keeps its stake, which comes from the Node
    /// account load and from pool advances. A registration carries none.
    pub fn upsert_registered(&self, mut peer: PeerNode) {
        if let Some(existing) = self.get(peer.node) {
            peer.stake = existing.stake;
        }
        self.add_peer(peer);
    }

    /// Apply a single-field change to a cached peer. An unknown node is
    /// skipped: only registration or the bootstrap scan creates entries.
    pub fn patch_peer(&self, node: Address, patch: impl FnOnce(&mut PeerNode)) {
        let Some(mut peer) = self.get(node) else {
            return;
        };
        patch(&mut peer);
        self.add_peer(peer);
    }

    /// Fetch live `Node` accounts for the given addresses (unioned with any
    /// peers already cached) via batched `getMultipleAccounts` and merge them
    /// into the peer cache.
    ///
    /// Keeps gateway/read peers that hold no spool discoverable from event
    /// replay without `getProgramAccounts`.
    pub async fn refresh_nodes_by_address<R: Rpc>(
        &self,
        rpc: &RpcClient<R>,
        addresses: &[Address],
    ) -> Result<(), PeerManagerError> {
        let mut candidates: BTreeSet<Address> = addresses.iter().copied().collect();
        {
            let directory = self.lock();
            candidates.extend(directory.peers.keys().copied());
        }
        candidates.remove(&Address::default());

        if candidates.is_empty() {
            return Ok(());
        }

        let ordered: Vec<Address> = candidates.into_iter().collect();
        let accounts = rpc.get_nodes_by_address(&ordered).await?;

        let mut directory = self.lock();
        for (address, maybe_node) in ordered.into_iter().zip(accounts) {
            let Some(node) = maybe_node else {
                continue;
            };
            directory.insert(PeerNode {
                node: address,
                vote_authority: node.metadata.vote_authority,
                tls_pubkey: node.metadata.network_tls,
                network_address: node.metadata.network_address,
                preferences: node.preferences,
                stake: node.pool.stake,
                name: node.metadata.name,
            });
        }
        Ok(())
    }

    // No call panics while it holds the lock, so a poisoned lock still guards
    // a whole directory.
    fn lock(&self) -> MutexGuard<'_, Directory> {
        self.directory.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Every known peer, with the TLS keys that lead back to them
#[derive(Default)]
struct Directory {
    peers: HashMap<Address, PeerNode>,
    /// The nodes registered under each TLS key. Nothing on chain keeps two
    /// nodes from registering the same key.
    by_tls: HashMap<[u8; NETWORK_TLS_PUBKEY_LEN], BTreeSet<Address>>,
}

impl Directory {
    fn upsert_holders(&mut self, bundle: &EpochBundle) {
        for holder in bundle.holders() {
            let mut peer = PeerNode::from_holder(holder);
            if let Some(known) = self.peers.get(&holder.node) {
                peer.preferences = known.preferences;
                peer.stake = known.stake;
                peer.name = known.name;
            }
            self.insert(peer);
        }
    }

    fn add_unknown_holders(&mut self, bundle: &EpochBundle) {
        for holder in bundle.holders() {
            if !self.peers.contains_key(&holder.node) {
                self.insert(PeerNode::from_holder(holder));
            }
        }
    }

    fn insert(&mut self, peer: PeerNode) {
        let node = peer.node;
        let tls_pubkey = peer.tls_pubkey;

        if let Some(earlier) = self.peers.insert(node, peer) {
            if earlier.tls_pubkey == tls_pubkey {
                return;
            }
            self.unlink_tls(earlier.tls_pubkey, node);
        }

        // An unset key belongs to no node, so no certificate maps to it.
        if !tls_pubkey.is_zero() {
            self.by_tls.entry(tls_pubkey.into_bytes()).or_default().insert(node);
        }
    }

    fn unlink_tls(&mut self, tls_pubkey: NetworkTlsPubkey, node: Address) {
        let key = tls_pubkey.into_bytes();
        let Some(nodes) = self.by_tls.get_mut(&key) else {
            return;
        };
        nodes.remove(&node);
        if nodes.is_empty() {
            self.by_tls.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytemuck::Zeroable;
    use tape_api::state::{Epoch, Group};
    use tape_core::erasure::MAX_GROUP_SIZE;
    use tape_core::spooler::GroupIndex;
    use tape_core::system::Spool;
    use tape_core::types::EpochNumber;
    use tape_core::types::coin::TAPE;

    fn address(byte: u8) -> Address {
        let mut bytes = [0u8; 32];
        bytes[0] = byte;
        Address::new(bytes)
    }

    // a registration upsert refreshes metadata but never touches stake
    #[test]
    fn upsert_registered_preserves_stake() {
        let manager = PeerManager::new();
        let node = address(1);

        let staked = make_peer(node, 4000).with_stake(TAPE(500));
        manager.add_peer(staked);

        let mut reregistered = make_peer(node, 5000);
        reregistered.name[0] = b'x';
        manager.upsert_registered(reregistered);

        let peer = manager.get(node).expect("peer");
        assert_eq!(peer.stake, TAPE(500));
        assert_eq!(peer.network_address, NetworkAddress::new_ipv4([127, 0, 0, 1], 5000));
        assert_eq!(peer.name[0], b'x');

        let fresh = address(2);
        manager.upsert_registered(make_peer(fresh, 6000));
        assert_eq!(manager.get(fresh).expect("fresh peer").stake, TAPE(0));
    }

    // patches apply one field to known peers and skip unknown nodes
    #[test]
    fn patch_peer_updates_known_only() {
        let manager = PeerManager::new();
        let node = address(1);
        manager.add_peer(make_peer(node, 4000).with_stake(TAPE(100)));

        manager.patch_peer(node, |peer| peer.stake = TAPE(900));
        assert_eq!(manager.get(node).expect("peer").stake, TAPE(900));

        let unknown = address(9);
        manager.patch_peer(unknown, |peer| peer.stake = TAPE(1));
        assert!(manager.get(unknown).is_none());
    }

    fn make_peer(node: Address, port: u16) -> PeerNode {
        PeerNode {
            node,
            vote_authority: Address::default(),
            tls_pubkey: NetworkTlsPubkey::new_unique(),
            network_address: NetworkAddress::new_ipv4([127, 0, 0, 1], port),
            preferences: Zeroable::zeroed(),
            stake: TAPE(0),
            name: [0u8; 32],
        }
    }

    fn tls_key(byte: u8) -> NetworkTlsPubkey {
        NetworkTlsPubkey::new([byte; NETWORK_TLS_PUBKEY_LEN])
    }

    /// The nodes the directory lists under a TLS key
    fn nodes_for(pm: &PeerManager, tls_pubkey: NetworkTlsPubkey) -> Vec<Address> {
        let mut nodes = Vec::new();
        for peer in pm.peers_for_tls_pubkey(tls_pubkey) {
            nodes.push(peer.node);
        }
        nodes
    }

    /// One epoch whose single group is held by `owner`, reached at `port`
    /// under `tls_pubkey`
    fn bundle(
        epoch: EpochNumber,
        owner: Address,
        port: u16,
        tls_pubkey: NetworkTlsPubkey,
    ) -> EpochBundle {
        let mut group = Group {
            epoch,
            id: GroupIndex(0),
            ..Group::zeroed()
        };
        for i in 0..MAX_GROUP_SIZE {
            group.spools[i] = Spool {
                node: owner,
                network_address: NetworkAddress::new_ipv4([127, 0, 0, 1], port),
                network_tls: tls_pubkey,
                ..Spool::zeroed()
            };
        }
        let epoch = Epoch {
            id: epoch,
            total_groups: 1,
            ..Epoch::zeroed()
        };
        EpochBundle::new(epoch, vec![group])
    }

    #[test]
    fn add_and_resolve() {
        let pm = PeerManager::new();
        let node = address(1);
        assert!(pm.resolve(node).is_none());

        pm.add_peer(make_peer(node, 8001));
        assert!(pm.resolve(node).is_some());
    }

    #[test]
    fn add_overwrites() {
        let pm = PeerManager::new();
        let node = address(1);
        pm.add_peer(make_peer(node, 8001));
        pm.add_peer(make_peer(node, 9001));
        let addr = pm.resolve(node).unwrap();
        assert_eq!(addr, NetworkAddress::new_ipv4([127, 0, 0, 1], 9001));
    }

    #[test]
    fn contains_and_get() {
        let pm = PeerManager::new();
        let node = address(5);
        pm.add_peer(make_peer(node, 8005));
        assert!(pm.contains(node));
        assert!(!pm.contains(address(6)));

        let peer = pm.get(node).unwrap();
        assert_eq!(peer.node, node);
    }

    // peers_for_tls_pubkey resolves the registered peer.
    #[test]
    fn tls_pubkey_lookup() {
        let pm = PeerManager::new();
        let node = address(8);
        let peer = make_peer(node, 8008);
        let tls = peer.tls_pubkey;
        pm.add_peer(peer);

        assert_eq!(nodes_for(&pm, tls), vec![node]);
    }

    // a reader with no Node accounts reaches a holder at its group entry
    #[test]
    fn group_entries() {
        let pm = PeerManager::new();
        let node = address(1);
        let current = bundle(EpochNumber(3), node, 8001, tls_key(1));
        let state = ProtocolState::new(Zeroable::zeroed(), current);

        pm.resolve_peers(&state);

        let peer = pm.get(node).expect("peer");
        assert_eq!(peer.network_address, NetworkAddress::new_ipv4([127, 0, 0, 1], 8001));
        assert_eq!(peer.tls_pubkey, tls_key(1));
        assert_eq!(peer.stake, TAPE(0));
        assert_eq!(nodes_for(&pm, tls_key(1)), vec![node]);
    }

    // the current epoch's entry wins, and last epoch's holders stay reachable
    #[test]
    fn previous_entries() {
        let pm = PeerManager::new();
        let stayed = address(1);
        let left = address(2);
        let current = bundle(EpochNumber(3), stayed, 9001, tls_key(3));
        let mut state = ProtocolState::new(Zeroable::zeroed(), current);
        state.previous = Some(bundle(EpochNumber(2), left, 8002, tls_key(2)));
        pm.add_peer(make_peer(stayed, 8001));

        pm.resolve_peers(&state);

        assert_eq!(pm.resolve(stayed), Some(NetworkAddress::new_ipv4([127, 0, 0, 1], 9001)));
        assert_eq!(pm.resolve(left), Some(NetworkAddress::new_ipv4([127, 0, 0, 1], 8002)));
        assert_eq!(nodes_for(&pm, tls_key(2)), vec![left]);
    }

    // a node keeps the entry it holds for a known peer, and takes the Group
    // entry of a holder it does not know, the current epoch's first
    #[test]
    fn unknown_holders() {
        let pm = PeerManager::new();
        let known = address(1);
        let unknown = address(2);
        let mut state = ProtocolState::new(
            Zeroable::zeroed(),
            bundle(EpochNumber(3), known, 9001, tls_key(3)),
        );
        state.previous = Some(bundle(EpochNumber(2), unknown, 8002, tls_key(2)));
        let mut patched = make_peer(known, 8001).with_stake(TAPE(500));
        patched.tls_pubkey = tls_key(1);
        pm.add_peer(patched);

        pm.add_unknown_holders(&state);

        let peer = pm.get(known).expect("known peer");
        assert_eq!(peer.network_address, NetworkAddress::new_ipv4([127, 0, 0, 1], 8001));
        assert_eq!(peer.tls_pubkey, tls_key(1));
        assert_eq!(peer.stake, TAPE(500));
        assert!(nodes_for(&pm, tls_key(3)).is_empty());
        assert_eq!(pm.resolve(unknown), Some(NetworkAddress::new_ipv4([127, 0, 0, 1], 8002)));
        assert_eq!(nodes_for(&pm, tls_key(2)), vec![unknown]);

        // A holder of both epochs is added at its current entry.
        let both = PeerManager::new();
        state.previous = Some(bundle(EpochNumber(2), known, 8002, tls_key(2)));
        both.add_unknown_holders(&state);
        assert_eq!(both.resolve(known), Some(NetworkAddress::new_ipv4([127, 0, 0, 1], 9001)));
    }

    // a group entry changes how a known peer is reached and nothing else
    #[test]
    fn entries_keep_stake() {
        let pm = PeerManager::new();
        let node = address(1);
        let mut known = make_peer(node, 4000).with_stake(TAPE(500));
        known.name[0] = b'x';
        pm.add_peer(known);
        let current = bundle(EpochNumber(3), node, 8001, tls_key(1));

        pm.resolve_peers(&ProtocolState::new(Zeroable::zeroed(), current));

        let peer = pm.get(node).expect("peer");
        assert_eq!(peer.network_address, NetworkAddress::new_ipv4([127, 0, 0, 1], 8001));
        assert_eq!(peer.stake, TAPE(500));
        assert_eq!(peer.name[0], b'x');
    }

    // a changed TLS key resolves under the new key and no longer under the old one
    #[test]
    fn tls_key_change() {
        let pm = PeerManager::new();
        let node = address(1);
        let mut peer = make_peer(node, 8001);
        peer.tls_pubkey = tls_key(1);
        pm.add_peer(peer);

        pm.patch_peer(node, |peer| peer.tls_pubkey = tls_key(2));

        assert!(nodes_for(&pm, tls_key(1)).is_empty());
        assert_eq!(nodes_for(&pm, tls_key(2)), vec![node]);
    }

    // a TLS key lists every node that carries it, in address order, until a
    // node moves off the key
    #[test]
    fn shared_tls_key() {
        let pm = PeerManager::new();
        for node in [address(2), address(1)] {
            let mut peer = make_peer(node, 8001);
            peer.tls_pubkey = tls_key(7);
            pm.add_peer(peer);
        }
        assert_eq!(nodes_for(&pm, tls_key(7)), vec![address(1), address(2)]);

        pm.patch_peer(address(1), |peer| peer.tls_pubkey = tls_key(8));

        assert_eq!(nodes_for(&pm, tls_key(7)), vec![address(2)]);
        assert_eq!(nodes_for(&pm, tls_key(8)), vec![address(1)]);
    }

    // an unset TLS key maps back to no node
    #[test]
    fn unset_tls_key() {
        let pm = PeerManager::new();
        let mut peer = make_peer(address(1), 8001);
        peer.tls_pubkey = NetworkTlsPubkey::default();
        pm.add_peer(peer);

        assert!(pm.contains(address(1)));
        assert!(pm.peers_for_tls_pubkey(NetworkTlsPubkey::default()).is_empty());
    }
}
