//! Live end-to-end V2 (ML-DSA-44) and large-transaction smoke test
//! against Solana Edgenet (`https://edgenet.solana.com`).
//!
//! Marked `#[ignore]` so offline `cargo test` never hits the network.
//! Run manually with:
//!   cargo test --offline -p tape-rpc-solana --test edgenet_v2_live -- --ignored --nocapture

use std::time::Duration;

use serde_json::json;
use solana_instruction::{AccountMeta, Instruction};
use solana_message::v1::{Message as V1Message, TransactionConfig};
use solana_pubkey::Pubkey;
use tape_crypto::address::Address;
use tape_crypto::ml_dsa::Keypair as MlDsaKeypair;
use tape_crypto::tx::Txid;
use tape_crypto::Signer;
use tape_rpc::{CommitmentLevel, Rpc};
use tape_rpc_solana::{RpcConfig, SolanaRpc};
use tape_tx_v2::{V2Transaction, WireTransaction};

const EDGENET_RPC: &str = "https://edgenet.solana.com";
const SYSTEM_PROGRAM_ID: Pubkey = Pubkey::new_from_array([0u8; 32]);

fn system_transfer_ix(from: Pubkey, to: Pubkey, lamports: u64, extra_readonly: usize) -> Instruction {
    let mut data = Vec::with_capacity(12);
    data.extend_from_slice(&2u32.to_le_bytes()); // SystemInstruction::Transfer
    data.extend_from_slice(&lamports.to_le_bytes());

    let mut accounts = Vec::with_capacity(2 + extra_readonly);
    accounts.push(AccountMeta::new(from, true));
    accounts.push(AccountMeta::new(to, false));
    for i in 0..extra_readonly {
        let mut key = [0u8; 32];
        key[0] = 0x42;
        key[1..9].copy_from_slice(&(i as u64).to_le_bytes());
        accounts.push(AccountMeta::new_readonly(Pubkey::new_from_array(key), false));
    }

    Instruction {
        program_id: SYSTEM_PROGRAM_ID,
        accounts,
        data,
    }
}

async fn request_airdrop(http: &reqwest::Client, url: &str, address: &Address, lamports: u64) -> String {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "requestAirdrop",
        "params": [address.to_string(), lamports, { "commitment": "confirmed" }],
    });
    let resp: serde_json::Value = http
        .post(url)
        .json(&body)
        .send()
        .await
        .expect("airdrop HTTP send")
        .json()
        .await
        .expect("airdrop JSON decode");
    resp["result"]
        .as_str()
        .unwrap_or_else(|| panic!("airdrop failed: {resp}"))
        .to_string()
}

async fn get_lamports(rpc: &SolanaRpc, address: &Address) -> u64 {
    match rpc.get_account(address).await {
        Ok(account) => account.lamports,
        Err(tape_rpc::RpcError::AccountNotFound(_)) => 0,
        Err(err) => panic!("get_account({address}): {err}"),
    }
}

async fn wait_for_balance(rpc: &SolanaRpc, address: &Address, min_lamports: u64) -> u64 {
    for _ in 0..60 {
        let bal = get_lamports(rpc, address).await;
        if bal >= min_lamports {
            return bal;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("timed out waiting for {address} to reach {min_lamports} lamports");
}

#[tokio::test]
#[ignore = "live network smoke test against https://edgenet.solana.com"]
async fn edgenet_ml_dsa_44_v2_roundtrip() {
    let url = std::env::var("EDGENET_RPC_URL").unwrap_or_else(|_| EDGENET_RPC.to_string());
    let rpc = SolanaRpc::new(RpcConfig {
        endpoints: vec![url.clone()],
        commitment: CommitmentLevel::Confirmed,
        ..Default::default()
    })
    .expect("SolanaRpc::new");
    let http = reqwest::Client::new();

    // 1. Fresh ML-DSA-44 typed signer (zero Ed25519 keys involved)
    let payer = MlDsaKeypair::new().expect("ml_dsa::Keypair::new");
    let payer_addr = payer.address();
    let payer_pubkey = Pubkey::new_from_array(payer_addr.to_bytes());
    let recipient_addr = Address::from(Pubkey::new_unique().to_bytes());
    let recipient_pubkey = Pubkey::new_from_array(recipient_addr.to_bytes());
    println!(
        "ML-DSA-44 payer: {} (bump={}), recipient: {}",
        payer_addr,
        payer.bump(),
        recipient_addr
    );

    // 2. Fund the off-curve ML-DSA-44 PDA address via Edgenet faucet
    let airdrop_sig = request_airdrop(&http, &url, &payer_addr, 50_000_000).await;
    println!("Airdrop tx: {airdrop_sig}");
    let funded = wait_for_balance(&rpc, &payer_addr, 50_000_000).await;
    println!("ML-DSA-44 payer funded: {funded} lamports");

    // 3. Standard ML-DSA-44 V2 transfer (within V1 size limit)
    let latest = rpc.get_latest_blockhash().await.expect("get_latest_blockhash");
    let ix = system_transfer_ix(payer_pubkey, recipient_pubkey, 10_000_000, 0);
    let msg = V1Message::try_compile_with_config(
        &payer_pubkey,
        &[ix],
        latest.hash,
        TransactionConfig::empty()
            .with_compute_unit_limit(10_000)
            .with_loaded_accounts_data_size_limit(64 * 1024),
    )
    .expect("compile v1 message");
    let signers: [&dyn Signer; 1] = [&payer];
    let v2_tx = V2Transaction::try_new(msg, &signers).expect("sign V2 tx");
    v2_tx.verify().expect("local ML-DSA-44 verify");
    let wire_tx = WireTransaction::V2(v2_tx);
    let expected_txid = wire_tx.txid().expect("expected txid");
    println!(
        "V2 ML-DSA-44 tx #1: {} bytes, expected hex txid: {}",
        wire_tx.len().expect("len"),
        expected_txid
    );
    assert!(expected_txid.v2_hash().is_some());
    assert_eq!(expected_txid.to_string().len(), 64);

    // Simulate + send & confirm with preflight enabled (verifies ML-DSA-44 on Edgenet!)
    let sim = rpc
        .simulate_wire_transaction(&wire_tx)
        .await
        .expect("simulate_wire_transaction");
    assert_eq!(sim.err, None, "simulation failed: {sim:?}");
    println!("Simulation #1 ok: {:?} CU", sim.units_consumed);

    let landed_txid = rpc
        .send_and_confirm_wire_transaction(&wire_tx, latest.last_valid, CommitmentLevel::Confirmed, false)
        .await
        .expect("send_and_confirm_wire_transaction #1");
    assert_eq!(landed_txid, expected_txid);
    println!("Confirmed V2 ML-DSA-44 tx #1: {landed_txid}");

    let recipient_bal = get_lamports(&rpc, &recipient_addr).await;
    assert_eq!(recipient_bal, 10_000_000);

    // Fetch via get_transaction + get_block and verify tape-replay decodes the live V2 tx!
    let confirmed = rpc
        .get_transaction(&landed_txid)
        .await
        .expect("get_transaction for V2 txid");
    println!("get_transaction #1 found in slot {}", confirmed.slot);
    let block = rpc
        .get_block(confirmed.slot)
        .await
        .expect("get_block containing live V2 ML-DSA-44 tx");
    let found = block
        .transactions
        .as_deref()
        .unwrap_or_default()
        .iter()
        .any(|tx| tx.transaction.txid == Some(landed_txid));
    assert!(
        found,
        "live Edgenet get_block({}) decoded by tape-replay did not contain V2 txid {}",
        confirmed.slot, landed_txid
    );
    println!("tape-replay decoded V2 ML-DSA-44 tx #1 from live Edgenet block {}", confirmed.slot);

    // 4. Large ML-DSA-44 V2 transfer (above V1 size limit, within V2 limit)
    let latest2 = rpc.get_latest_blockhash().await.expect("get_latest_blockhash #2");
    let big_ix = system_transfer_ix(payer_pubkey, recipient_pubkey, 5_000_000, 42);
    let big_msg = V1Message::try_compile_with_config(
        &payer_pubkey,
        &[big_ix],
        latest2.hash,
        TransactionConfig::empty()
            .with_compute_unit_limit(10_000)
            .with_loaded_accounts_data_size_limit(64 * 1024),
    )
    .expect("compile large v1 message");
    let big_v2 = V2Transaction::try_new(big_msg, &signers).expect("sign large V2 tx");
    big_v2.verify().expect("local verify large V2 tx");
    let big_wire = WireTransaction::V2(big_v2);
    let big_len = big_wire.len().expect("big len");
    assert!(
        big_len > 4096 && big_len <= 8192,
        "expected V2 transaction size between V1 and V2 limits, got {big_len}"
    );
    let expected_big_txid = big_wire.txid().expect("expected big txid");
    println!("Large V2 ML-DSA-44 tx #2: {big_len} bytes, hex txid: {expected_big_txid}");

    let landed_big = rpc
        .send_and_confirm_wire_transaction(
            &big_wire,
            latest2.last_valid,
            CommitmentLevel::Confirmed,
            false,
        )
        .await
        .expect("send_and_confirm_wire_transaction #2 (large V2 tx)");
    assert_eq!(landed_big, expected_big_txid);
    assert_eq!(Txid::parse_str(&landed_big.to_string()), Some(expected_big_txid));

    let confirmed2 = rpc
        .get_transaction(&landed_big)
        .await
        .expect("get_transaction #2");
    let block2 = rpc
        .get_block(confirmed2.slot)
        .await
        .expect("get_block #2 (large V2 tx)");
    let found2 = block2
        .transactions
        .as_deref()
        .unwrap_or_default()
        .iter()
        .any(|tx| tx.transaction.txid == Some(landed_big));
    assert!(found2, "tape-replay did not find large V2 txid in slot {}", confirmed2.slot);
    let final_bal = get_lamports(&rpc, &recipient_addr).await;
    assert_eq!(final_bal, 15_000_000);
    println!(
        "SUCCESS: large ({big_len} B) ML-DSA-44 V2 tx confirmed & replayed from live Edgenet slot {} (recipient balance: {final_bal} lamports)",
        confirmed2.slot
    );
}
