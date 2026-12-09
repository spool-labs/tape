use std::path::PathBuf;
use std::str::FromStr;

use tape_rpc::Rpc;
use tape_rpc_client::RpcClient;
use rpc_litesvm::LiteSvmRpc;
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use tape_api::genesis::GenesisConfig;
use tape_api::instruction::{
    build_create_archive_ix, build_create_epoch_ix, build_create_system_ix,
    build_initialize_mint_ix, TapeInstruction,
};
use tape_api::prelude::{EpochNumber, TAPENET_PROFILE};
use tape_api::program::tapedrive::{EVENT_ADDRESS, PROGRAM_ID};
use tape_replay::wire::Transaction;
use tape_replay::{parse_and_merge, parse_events, ParsedInstruction, TapedriveEvent};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as TapeKeypair;

fn workspace_root() -> PathBuf {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    PathBuf::from(manifest_dir)
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn deploy_path(name: &str) -> PathBuf {
    workspace_root().join("target/deploy").join(format!("{name}.so"))
}

fn external_program_path(name: &str) -> PathBuf {
    workspace_root().join("test/elfs").join(format!("{name}.so"))
}

// Initializes the Tapedrive system with deployed programs on LiteSVM.
#[tokio::test]
async fn initialize_system() {
    let rpc = LiteSvmRpc::new();

    // Load on-chain programs expected by tapedrive instruction flows.
    rpc.add_program_from_file(tape_api::program::tapedrive::ID, deploy_path("tapedrive"))
        .expect("load tapedrive program");
    rpc.add_program_from_file(tape_api::program::token::ID, deploy_path("token"))
        .expect("load token program");
    rpc.add_program_from_file(tape_api::program::exchange::ID, deploy_path("exchange"))
        .expect("load exchange program");
    rpc.add_program_from_file(tape_api::program::staking::ID, deploy_path("staking"))
        .expect("load staking program");

    // Metaplex program used by token metadata interactions.
    let mpl_id = Pubkey::from_str("metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s")
        .expect("valid mpl program id");
    rpc.add_program_from_file(mpl_id, external_program_path("mpl_token_metadata"))
        .expect("load mpl token metadata program");

    let client = RpcClient::from_rpc(rpc.clone());
    let payer = Keypair::new();

    rpc.airdrop(&payer.pubkey(), 20_000_000_000)
        .expect("airdrop payer");

    // RpcClient signs with tape's own Signer; derive it from the funded payer.
    let signer = TapeKeypair::from_solana_keypair(&payer).expect("derive tape keypair");
    let admin: Address = payer.pubkey().into();
    let config = GenesisConfig::simnet();

    // Genesis singleton bringup, mirroring tape-admin `init_all`: mint, system,
    // archive, then the bootstrap/genesis/candidate epoch accounts. Node
    // staging and StartNetwork are out of scope for this smoke test.
    client
        .send_instructions(&signer, vec![build_initialize_mint_ix(admin, admin)])
        .await
        .expect("initialize mint");

    client
        .send_instructions(&signer, vec![build_create_system_ix(admin, admin, &config)])
        .await
        .expect("create system");

    client
        .send_instructions(&signer, vec![build_create_archive_ix(admin, admin, &config)])
        .await
        .expect("create archive");

    let mut created = Vec::new();
    for epoch in [EpochNumber(0), EpochNumber(1), EpochNumber(2)] {
        let txid = client
            .send_instructions(&signer, vec![build_create_epoch_ix(admin, epoch)])
            .await
            .expect("create epoch");
        created.push(txid);
    }

    client.get_system().await.expect("fetch system");
    client.get_epoch(EpochNumber(0)).await.expect("fetch epoch");
    client.get_archive().await.expect("fetch archive");

    // The program's event is its own call, one stack level under the
    // instruction that emitted it, as the devnet fixtures in rpc-solana show.
    let fetched = rpc.get_transaction(&created[2]).await.expect("create epoch transaction");
    let transaction = Transaction::try_from(fetched.transaction).expect("transaction converts");
    let keys = transaction.get_account_keys();
    let meta = transaction.meta.as_ref().expect("meta");
    let sets = meta.inner_instructions.as_deref().expect("inner instructions");
    assert_eq!(sets.len(), 1);
    assert_eq!(sets[0].index, 0);
    let mut event_calls = 0;
    for inner in &sets[0].instructions {
        let is_tapedrive = keys[usize::from(inner.program_id_index)] == Address::from(PROGRAM_ID);
        if !is_tapedrive || inner.data.first() != Some(&(TapeInstruction::Event as u8)) {
            continue;
        }
        assert_eq!(inner.stack_height, Some(2));
        assert_eq!(inner.accounts.len(), 1);
        assert_eq!(keys[usize::from(inner.accounts[0])], EVENT_ADDRESS);
        event_calls += 1;
    }
    assert_eq!(event_calls, 1);

    let events = parse_events(&transaction).expect("events parse");
    assert!(matches!(
        events.as_slice(),
        [TapedriveEvent::EpochCreated(event)] if event.epoch == EpochNumber(2)
    ));

    rpc.warp_to_slot(fetched.slot).expect("close the slot");
    let block = rpc.get_block(fetched.slot).await.expect("block exists");
    let merged = parse_and_merge(&block, TAPENET_PROFILE).expect("block parses");
    let mut epochs = Vec::new();
    for instruction in &merged {
        if let ParsedInstruction::CreateEpoch { epoch, event } = instruction {
            assert_eq!(event.epoch, *epoch);
            epochs.push(*epoch);
        }
    }
    assert!(epochs.contains(&EpochNumber(2)));
}
