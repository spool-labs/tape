use tape_rpc::{Rpc, RpcError};
use tape_rpc_client::RpcClient;
use tape_api::consts::NAME_LENGTH;
use tape_api::instruction::build_register_node_ix;
use tape_core::system::{NodeKind, NodePreferences};
use tape_core::types::BasisPoints;
use tape_core::types::network::NetworkAddress;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_crypto::Address;
use tape_crypto::SigningKey;
use tape_crypto::tx::Txid;

#[allow(clippy::too_many_arguments)]
pub async fn submit_register_node<Blockchain: Rpc>(
    rpc: &RpcClient<Blockchain>,
    keypair: &SigningKey,
    kind: NodeKind,
    name: [u8; NAME_LENGTH],
    commission: BasisPoints,
    network_address: NetworkAddress,
    network_tls: NetworkTlsPubkey,
    vote_authority: Address,
    preferences: NodePreferences,
) -> Result<Txid, RpcError> {
    let authority = keypair.address();

    let ix = build_register_node_ix(
        authority,
        authority,
        kind,
        name,
        commission,
        network_address,
        network_tls,
        vote_authority,
        preferences,
    );

    rpc.send_instructions(keypair, vec![ix]).await
}

#[cfg(test)]
mod tests {
    use tape_rpc_client::RpcClient;
    use tape_api::genesis::GenesisConfig;
    use tape_api::utils::to_name;
    use tape_core::system::{NodeKind, NodePreferences};
    use tape_core::types::BasisPoints;
    use tape_core::types::network::NetworkAddress;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_core::types::EpochNumber;
    use tape_crypto::ed25519::Keypair;
    use tape_crypto::{SignatureScheme, SigningKey};

    use super::submit_register_node;
    use crate::harness::NodeHarness;

    #[tokio::test]
    async fn success() {
        let harness = NodeHarness::builder()
            .nodes(20)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");

        let mut rng = rand::thread_rng();
        let keypair = SigningKey::generate(SignatureScheme::Ed25519).expect("keypair");
        let authority = keypair.address().into();
        harness
            .rpc()
            .airdrop(&authority, 10_000_000_000)
            .expect("airdrop");

        let vote_keypair = SigningKey::generate(SignatureScheme::Ed25519).expect("vote keypair");
        let vote_authority = vote_keypair.address();
        let name = to_name("test-register");
        let commission = BasisPoints(500);
        let address = NetworkAddress::new_ipv4([10, 0, 0, 1], 443);
        let tls_keypair = Keypair::new(&mut rng);
        let network_tls = NetworkTlsPubkey::new(tls_keypair.pubkey().to_bytes());

        let rpc = RpcClient::from_rpc(harness.rpc().clone());
        let preferences = NodePreferences::from(&GenesisConfig::simnet());
        submit_register_node(
            &rpc,
            &keypair,
            NodeKind::Gateway,
            name,
            commission,
            address,
            network_tls,
            vote_authority,
            preferences,
        )
        .await
        .expect("register node");

        let node = rpc.get_node(&keypair.address()).await.expect("get node");
        assert_eq!(node.kind(), Some(NodeKind::Gateway));
        assert_eq!(node.metadata.vote_authority, vote_authority);
        assert_eq!(node.metadata.network_address, address);
        assert_eq!(node.metadata.network_tls, network_tls);
        assert_eq!(node.pool.commission_rate, commission);
    }
}
