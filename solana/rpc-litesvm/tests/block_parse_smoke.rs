use tape_rpc::Rpc;
use rpc_litesvm::LiteSvmRpc;
use solana_keypair::Keypair;
use solana_message::v1::{Message, TransactionConfig};
use solana_message::VersionedMessage;
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use solana_system_interface::instruction as system_instruction;
use solana_transaction::versioned::VersionedTransaction;
use tape_api::compute::{
    DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT, MAX_LOADED_ACCOUNTS_DATA_SIZE,
};
use tape_api::helpers::build_authority_with_tokens_ix;
use tape_api::prelude::TAPENET_PROFILE;
use tape_api::program::{MINT_ADDRESS, SPL_TOKEN_PROGRAM_ID};
use tape_replay::wire::Transaction;
use tape_core::types::coin::TAPE;
use tape_crypto::address::Address;

/// Bytes of an SPL token mint account
const MINT_SIZE: usize = 82;
/// Where a mint account holds its initialized flag
const MINT_INITIALIZED_OFFSET: usize = 45;

// A block fetched from LiteSVM parses cleanly through tape-replay.
#[tokio::test]
async fn fetched_block_parses() {
    let rpc = LiteSvmRpc::new();
    let payer = Keypair::new();
    let recipient = Pubkey::new_unique();

    rpc.airdrop(&payer.pubkey(), 10_000_000)
        .expect("airdrop payer");

    let blockhash = rpc
        .get_latest_blockhash()
        .await
        .expect("blockhash available");
    let slot = rpc.get_slot().await.expect("slot available");

    let ix = system_instruction::transfer(&payer.pubkey(), &recipient, 1_000_000);
    let config = TransactionConfig::empty()
        .with_compute_unit_limit(DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT)
        .with_loaded_accounts_data_size_limit(MAX_LOADED_ACCOUNTS_DATA_SIZE);
    let message = Message::try_compile_with_config(&payer.pubkey(), &[ix], blockhash.hash, config)
        .expect("compile transfer");
    let tx = VersionedTransaction::try_new(VersionedMessage::V1(message), &[&payer])
        .expect("sign transfer");

    rpc.send_and_confirm_transaction(&tx, blockhash.last_valid, rpc.commitment(), false)
        .await
        .expect("transfer should succeed");

    // The tx was recorded at pending_slot (slot + 1). Warp to make it visible.
    rpc.warp_to_slot(slot + 1).expect("warp past tx slot");
    let block = rpc.get_block(slot + 1).await.expect("block exists");

    let parsed = tape_replay::parse(&block, TAPENET_PROFILE).expect("block should parse");
    assert_eq!(parsed.tx_count, 1, "block parser should see one transaction");
}

// a call made by an instruction is reported as a cluster's `getBlock` reports
// it: one set under the calling instruction's index, a stack height on each
#[tokio::test]
async fn inner_instructions_match_a_cluster() {
    let rpc = LiteSvmRpc::new();
    let payer = Keypair::new();
    let owner = Address::new_unique();
    let mut mint = [0u8; MINT_SIZE];
    mint[MINT_INITIALIZED_OFFSET] = 1;

    rpc.airdrop(&payer.pubkey(), 1_000_000_000)
        .expect("airdrop payer");
    rpc.set_account_data(MINT_ADDRESS, SPL_TOKEN_PROGRAM_ID, &mint)
        .expect("store mint");

    let blockhash = rpc
        .get_latest_blockhash()
        .await
        .expect("blockhash available");
    let slot = rpc.get_slot().await.expect("slot available");

    // The transfer calls nothing. Creating a token account calls four times.
    let transfer = system_instruction::transfer(&payer.pubkey(), &Pubkey::new_unique(), 1_000_000);
    let create = build_authority_with_tokens_ix(payer.pubkey().into(), owner, TAPE(0))
        .expect("token instructions")
        .remove(0);
    let config = TransactionConfig::empty()
        .with_compute_unit_limit(DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT)
        .with_loaded_accounts_data_size_limit(MAX_LOADED_ACCOUNTS_DATA_SIZE);
    let message = Message::try_compile_with_config(
        &payer.pubkey(),
        &[transfer, create],
        blockhash.hash,
        config,
    )
    .expect("compile");
    let tx = VersionedTransaction::try_new(VersionedMessage::V1(message), &[&payer])
        .expect("sign");

    let txid = rpc
        .send_and_confirm_transaction(&tx, blockhash.last_valid, rpc.commitment(), false)
        .await
        .expect("create should succeed");

    rpc.warp_to_slot(slot + 1).expect("warp past tx slot");
    let block = rpc.get_block(slot + 1).await.expect("block exists");
    let fetched = rpc.get_transaction(&txid).await.expect("transaction exists");

    let in_block = &block.transactions.as_ref().expect("transactions")[0];
    let by_id = Transaction::try_from(fetched.transaction).expect("base64 transaction converts");
    for transaction in [in_block, &by_id] {
        let meta = transaction.meta.as_ref().expect("meta");
        let sets = meta.inner_instructions.as_deref().expect("inner instructions");

        assert_eq!(sets.len(), 1, "an instruction that calls nothing has no set");
        assert_eq!(sets[0].index, 1);
        assert_eq!(sets[0].instructions.len(), 4);
        for inner in &sets[0].instructions {
            assert_eq!(inner.stack_height, Some(2));
        }
    }
}
