use std::sync::Arc;

use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use tape_core::types::NodeId;

#[derive(Debug)]
pub struct HarnessNode {
    pub index: usize,
    pub node_id: NodeId,
    pub authority: Pubkey,
    pub vote_authority: Pubkey,
    pub node_address: Pubkey,
    keypair: Arc<Keypair>,
    vote_keypair: Arc<Keypair>,
}

impl HarnessNode {
    pub fn new(
        index: usize,
        node_id: NodeId,
        authority: Pubkey,
        vote_authority: Pubkey,
        node_address: Pubkey,
        keypair: Arc<Keypair>,
        vote_keypair: Arc<Keypair>,
    ) -> Self {
        Self {
            index,
            node_id,
            authority,
            vote_authority,
            node_address,
            keypair,
            vote_keypair,
        }
    }

    pub fn keypair(&self) -> &Keypair {
        self.keypair.as_ref()
    }

    pub fn vote_keypair(&self) -> &Keypair {
        self.vote_keypair.as_ref()
    }
}
