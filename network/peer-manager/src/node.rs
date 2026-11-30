use bytemuck::Zeroable;
use tape_core::bls::BlsPubkey;
use tape_core::system::NodePreferences;
use tape_core::types::coin::{Coin, TAPE};
use tape_core::types::network::NetworkAddress;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_crypto::address::Address;
use tape_protocol::Holder;

#[derive(Clone, Debug)]
pub struct PeerNode {
    pub node: Address,
    pub bls_pubkey: BlsPubkey,
    pub tls_pubkey: NetworkTlsPubkey,
    pub network_address: NetworkAddress,
    pub preferences: NodePreferences,
    pub stake: Coin<TAPE>,
    pub name: [u8; 32],
}

impl PeerNode {
    /// Build a peer from a Group entry, which carries no preferences, stake
    /// or name
    pub fn from_holder(holder: &Holder) -> Self {
        Self {
            node: holder.node,
            bls_pubkey: holder.bls_pubkey,
            tls_pubkey: holder.network_tls,
            network_address: holder.network_address,
            preferences: NodePreferences::zeroed(),
            stake: TAPE(0),
            name: [0u8; 32],
        }
    }

    pub fn with_stake(mut self, stake: Coin<TAPE>) -> Self {
        self.stake = stake;
        self
    }
}
