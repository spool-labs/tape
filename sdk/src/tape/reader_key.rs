//! On-chain post-quantum `ReaderKey` PDA management (`RegisterReaderKey` / `CloseReaderKey`)
//! and batch verification helpers for hybrid ML-KEM-768 + X25519 sharing keyrings.

use std::collections::{HashMap, HashSet};

use tape_api::compute::{CLOSE_READER_KEY_CU, REGISTER_READER_KEY_CU};
use tape_api::instruction::{build_close_reader_key_ix, build_register_reader_key_ix};
use tape_api::program::tapedrive::{self, reader_key_pda};
use tape_api::state::{ReaderKey, READER_KEY_ALG_MLKEM768};
use tape_crypto::address::Address;
use tape_crypto::ed25519::{Keypair, Pubkey};
use tape_crypto::signer::Signer as TapeSigner;
use tape_privacy::share::{
    reader_mlkem_encapsulation_key, validate_mlkem_encapsulation_key, ReaderEncryptionKey,
};
use tape_protocol::Api;
use tape_rpc::{Rpc, RpcError};

use crate::error::TapedriveError;
use crate::tapedrive::Tapedrive;

/// Maximum accounts fetched per Solana `getMultipleAccounts` RPC call.
pub(super) const MAX_ACCOUNTS_PER_CALL: usize = 100;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Register or update `reader`'s on-chain ML-KEM-768 encapsulation key PDA.
    ///
    /// Deterministically derives the 1,184-byte ML-KEM-768 encapsulation key from
    /// `reader`'s Ed25519 seed and submits `RegisterReaderKey` in a single Solana v1
    /// transaction. Re-registering an existing PDA updates it in place while preserving
    /// the original `rent_payer`.
    pub async fn register_reader_key(&self, reader: &Keypair) -> Result<Address, TapedriveError> {
        let payer = self.payer()?;
        let payer_addr = payer.address();
        let reader_addr = reader.address();
        let ml_kem_ek = reader_mlkem_encapsulation_key(reader);

        let ix = build_register_reader_key_ix(
            payer_addr,
            reader_addr,
            READER_KEY_ALG_MLKEM768,
            &ml_kem_ek,
        );
        let signers: &[&dyn TapeSigner] = if payer_addr == reader_addr {
            &[]
        } else {
            &[reader]
        };

        self.rpc()
            .send_instructions_with_signers_and_compute_unit_limit(
                payer,
                REGISTER_READER_KEY_CU,
                vec![ix],
                signers,
                self.rpc().rpc().commitment(),
                true,
            )
            .await?;

        Ok(reader_key_pda(reader_addr).0)
    }

    /// Close `reader`'s on-chain `ReaderKey` PDA and refund its rent to the original
    /// `rent_payer` recorded on the account.
    pub async fn close_reader_key(&self, reader: &Keypair) -> Result<(), TapedriveError> {
        let payer = self.payer()?;
        let payer_addr = payer.address();
        let reader_addr = reader.address();

        let existing = self
            .get_reader_key(&reader_addr)
            .await?
            .ok_or(TapedriveError::ReaderKeyNotRegistered(reader_addr))?;

        let ix = build_close_reader_key_ix(reader_addr, existing.rent_payer);
        let signers: &[&dyn TapeSigner] = if payer_addr == reader_addr {
            &[]
        } else {
            &[reader]
        };

        self.rpc()
            .send_instructions_with_signers_and_compute_unit_limit(
                payer,
                CLOSE_READER_KEY_CU,
                vec![ix],
                signers,
                self.rpc().rpc().commitment(),
                true,
            )
            .await?;

        Ok(())
    }

    /// Fetch and verify `reader`'s on-chain `ReaderKey` PDA, returning `Ok(None)` if not registered.
    pub async fn get_reader_key(
        &self,
        reader: &Address,
    ) -> Result<Option<ReaderKey>, TapedriveError> {
        let (pda, _) = reader_key_pda(*reader);
        match self.rpc().rpc().get_account(&pda).await {
            Ok(account) => {
                if account.owner != tapedrive::ID || account.data.is_empty() {
                    return Ok(None);
                }
                let rk = ReaderKey::unpack_with_discriminator(&account.data)
                    .copied()
                    .map_err(|e| TapedriveError::Rpc(RpcError::Deserialization(e.to_string())))?;
                if rk.reader != *reader {
                    return Err(TapedriveError::Rpc(RpcError::Deserialization(format!(
                        "reader key PDA {pda} reader mismatch: expected {reader}, got {}",
                        rk.reader
                    ))));
                }
                Ok(Some(rk))
            }
            Err(RpcError::AccountNotFound(_)) => Ok(None),
            Err(error) => Err(TapedriveError::Rpc(error)),
        }
    }
}

/// Validate a fetched `ReaderKey` account and convert it into a `ReaderEncryptionKey`.
pub(crate) fn validate_reader_key(
    reader_pubkey: Pubkey,
    rk: &ReaderKey,
) -> Result<ReaderEncryptionKey, TapedriveError> {
    if rk.alg != READER_KEY_ALG_MLKEM768 {
        return Err(TapedriveError::InvalidArgument(format!(
            "unsupported reader key algorithm {} for reader {}",
            rk.alg, rk.reader
        )));
    }
    validate_mlkem_encapsulation_key(&rk.ml_kem_ek).map_err(|e| {
        TapedriveError::InvalidArgument(format!(
            "invalid ML-KEM-768 encapsulation key for reader {}: {e}",
            rk.reader
        ))
    })?;
    Ok(ReaderEncryptionKey {
        reader: reader_pubkey,
        ml_kem_ek: rk.ml_kem_ek,
    })
}

/// Batch-fetch and verify on-chain `ReaderKey` PDAs for `readers` in chunks of
/// `MAX_ACCOUNTS_PER_CALL` (100).
///
/// Missing, closed, wrong-owner, mismatched-reader, unsupported-algorithm, or invalid
/// ML-KEM-768 keys are omitted from the returned map so a closed reader key never blocks
/// `share()` or `unshare()` for surviving readers.
pub(crate) async fn fetch_verified_reader_keys<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    readers: &[Address],
) -> Result<HashMap<Address, ReaderEncryptionKey>, TapedriveError> {
    if readers.is_empty() {
        return Ok(HashMap::new());
    }

    let mut seen = HashSet::with_capacity(readers.len());
    let mut unique: Vec<(Address, Address)> = Vec::with_capacity(readers.len());
    for &reader in readers {
        if seen.insert(reader) {
            let (pda, _) = reader_key_pda(reader);
            unique.push((reader, pda));
        }
    }

    let mut verified = HashMap::with_capacity(unique.len());
    for chunk in unique.chunks(MAX_ACCOUNTS_PER_CALL) {
        let pdas: Vec<Address> = chunk.iter().map(|&(_, pda)| pda).collect();
        let accounts = client
            .rpc()
            .rpc()
            .get_multiple_accounts(&pdas)
            .await
            .map_err(TapedriveError::Rpc)?;
        if accounts.len() != chunk.len() {
            return Err(TapedriveError::Rpc(RpcError::Deserialization(format!(
                "reader key batch returned {} accounts, expected {}",
                accounts.len(),
                chunk.len()
            ))));
        }

        for (&(reader_addr, _), account) in chunk.iter().zip(accounts) {
            let Some(account) = account else {
                continue;
            };
            if account.owner != tapedrive::ID || account.data.is_empty() {
                continue;
            }
            let Ok(rk) = ReaderKey::unpack_with_discriminator(&account.data).copied() else {
                continue;
            };
            if rk.reader != reader_addr || rk.alg != READER_KEY_ALG_MLKEM768 {
                continue;
            }
            if validate_mlkem_encapsulation_key(&rk.ml_kem_ek).is_err() {
                continue;
            }
            let Ok(pubkey) = Pubkey::try_from(reader_addr) else {
                continue;
            };
            verified.insert(
                reader_addr,
                ReaderEncryptionKey {
                    reader: pubkey,
                    ml_kem_ek: rk.ml_kem_ek,
                },
            );
        }
    }

    Ok(verified)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use tape_api::state::MLKEM768_EK_BYTES;

    use crate::testing::Cluster;

    use super::*;

    fn tapedrive_so_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("workspace root")
            .join("target/deploy/tapedrive.so")
    }

    fn make_reader_key(reader: &Keypair, rent_payer: Address) -> ReaderKey {
        ReaderKey {
            reader: reader.address(),
            rent_payer,
            alg: READER_KEY_ALG_MLKEM768,
            updated_at: 1_900_000_000,
            ml_kem_ek: reader_mlkem_encapsulation_key(reader),
        }
    }

    fn put_reader_key(cluster: &Cluster, reader: Address, rk: &ReaderKey) -> Address {
        let (pda, _) = reader_key_pda(reader);
        cluster
            .client
            .rpc()
            .rpc()
            .set_account_data(pda, tapedrive::ID, &rk.pack())
            .expect("put reader key");
        pda
    }

    fn clone_kp(kp: &Keypair) -> Keypair {
        Keypair::from_keypair_bytes(kp.to_keypair_bytes()).expect("clone keypair")
    }

    // register_reader_key, get_reader_key, idempotent re-register, and close_reader_key work end-to-end on LiteSVM
    #[tokio::test]
    async fn register_get_and_close_reader_key_lifecycle() {
        let cluster = Cluster::new();
        let rpc = cluster.client.rpc().rpc();
        rpc.add_program_from_file(tapedrive::ID, tapedrive_so_path())
            .expect("load tapedrive.so");

        let payer = Keypair::new(&mut rand::thread_rng());
        let second_payer = Keypair::new(&mut rand::thread_rng());
        let reader = Keypair::new(&mut rand::thread_rng());
        rpc.airdrop(&payer.address().into(), 5_000_000_000)
            .expect("airdrop payer");
        rpc.airdrop(&second_payer.address().into(), 5_000_000_000)
            .expect("airdrop second_payer");

        let client = cluster.client.with_payer(clone_kp(&payer));

        // Unregistered reader returns None, and close_reader_key returns ReaderKeyNotRegistered.
        assert_eq!(
            client
                .get_reader_key(&reader.address())
                .await
                .expect("get unregistered"),
            None
        );
        assert!(matches!(
            client.close_reader_key(&reader).await,
            Err(TapedriveError::ReaderKeyNotRegistered(addr)) if addr == reader.address()
        ));

        // Register reader key with separate payer + reader signers.
        let pda = client
            .register_reader_key(&reader)
            .await
            .expect("register reader key");
        assert_eq!(pda, reader_key_pda(reader.address()).0);

        let fetched = client
            .get_reader_key(&reader.address())
            .await
            .expect("get registered")
            .expect("reader key exists");
        assert_eq!(fetched.reader, reader.address());
        assert_eq!(fetched.rent_payer, payer.address());
        assert_eq!(fetched.alg, READER_KEY_ALG_MLKEM768);
        assert_eq!(fetched.ml_kem_ek, reader_mlkem_encapsulation_key(&reader));

        // Re-registering with a different payer succeeds idempotently and preserves original rent_payer.
        let client_second = client.with_payer(clone_kp(&second_payer));
        let pda2 = client_second
            .register_reader_key(&reader)
            .await
            .expect("re-register reader key");
        assert_eq!(pda2, pda);
        let refetched = client_second
            .get_reader_key(&reader.address())
            .await
            .expect("get re-registered")
            .expect("reader key exists");
        assert_eq!(refetched.rent_payer, payer.address());

        // Closing via second_payer still refunds the original rent_payer (`payer`).
        let rent_payer_before = client_second
            .rpc()
            .rpc()
            .get_account(&payer.address())
            .await
            .expect("payer account")
            .lamports;
        client_second
            .close_reader_key(&reader)
            .await
            .expect("close reader key");
        assert_eq!(
            client_second
                .get_reader_key(&reader.address())
                .await
                .expect("get after close"),
            None
        );
        let rent_payer_after = client_second
            .rpc()
            .rpc()
            .get_account(&payer.address())
            .await
            .expect("payer account after close")
            .lamports;
        assert!(rent_payer_after > rent_payer_before);

        // Self-paid register + close (payer == reader, single deduplicated signer).
        let self_client = client_second.with_payer(clone_kp(&payer));
        let self_pda = self_client
            .register_reader_key(&payer)
            .await
            .expect("self-paid register");
        assert_eq!(self_pda, reader_key_pda(payer.address()).0);
        assert!(self_client
            .get_reader_key(&payer.address())
            .await
            .expect("get self")
            .is_some());
        self_client
            .close_reader_key(&payer)
            .await
            .expect("self-paid close");
        assert_eq!(
            self_client
                .get_reader_key(&payer.address())
                .await
                .expect("get self after close"),
            None
        );
    }

    // register_reader_key and close_reader_key fail with MissingPayer when no payer is configured
    #[tokio::test]
    async fn reader_key_ops_require_payer() {
        let cluster = Cluster::new();
        let reader = Keypair::new(&mut rand::thread_rng());
        assert!(matches!(
            cluster.client.register_reader_key(&reader).await,
            Err(TapedriveError::MissingPayer)
        ));
        assert!(matches!(
            cluster.client.close_reader_key(&reader).await,
            Err(TapedriveError::MissingPayer)
        ));
    }

    // get_reader_key rejects wrong-reader data and treats wrong-owner accounts as None
    #[tokio::test]
    async fn get_reader_key_validates_owner_and_reader() {
        let cluster = Cluster::new();
        let alice = Keypair::new(&mut rand::thread_rng());
        let bob = Keypair::new(&mut rand::thread_rng());

        // Account owned by another program is ignored (None).
        let (alice_pda, _) = reader_key_pda(alice.address());
        let valid_rk = make_reader_key(&alice, alice.address());
        cluster
            .client
            .rpc()
            .rpc()
            .set_account_data(alice_pda, Address::new_unique(), &valid_rk.pack())
            .expect("wrong owner");
        assert_eq!(
            cluster
                .client
                .get_reader_key(&alice.address())
                .await
                .expect("wrong owner returns None"),
            None
        );

        // Account owned by tapedrive::ID but with mismatched rk.reader returns Deserialization error.
        let mismatched = make_reader_key(&bob, bob.address());
        put_reader_key(&cluster, alice.address(), &mismatched);
        assert!(matches!(
            cluster.client.get_reader_key(&alice.address()).await,
            Err(TapedriveError::Rpc(RpcError::Deserialization(_)))
        ));
    }

    // fetch_verified_reader_keys chunks across >100 readers and filters out missing/corrupt/bad-alg/bad-owner keys
    #[tokio::test]
    async fn fetch_verified_reader_keys_filters_and_chunks() {
        let cluster = Cluster::new();

        // 105 valid readers (> MAX_ACCOUNTS_PER_CALL = 100)
        let mut valid_readers = Vec::with_capacity(105);
        let mut query = Vec::with_capacity(110);
        for _ in 0..105 {
            let kp = Keypair::new(&mut rand::thread_rng());
            let rk = make_reader_key(&kp, kp.address());
            put_reader_key(&cluster, kp.address(), &rk);
            query.push(kp.address());
            valid_readers.push(kp);
        }

        // Duplicate of an already valid reader
        query.push(valid_readers[0].address());

        // Missing/closed reader
        let missing = Keypair::new(&mut rand::thread_rng());
        query.push(missing.address());

        // Wrong owner
        let wrong_owner = Keypair::new(&mut rand::thread_rng());
        let (wo_pda, _) = reader_key_pda(wrong_owner.address());
        cluster
            .client
            .rpc()
            .rpc()
            .set_account_data(
                wo_pda,
                Address::new_unique(),
                &make_reader_key(&wrong_owner, wrong_owner.address()).pack(),
            )
            .expect("wrong owner");
        query.push(wrong_owner.address());

        // Unsupported alg
        let bad_alg = Keypair::new(&mut rand::thread_rng());
        let mut bad_alg_rk = make_reader_key(&bad_alg, bad_alg.address());
        bad_alg_rk.alg = 99;
        put_reader_key(&cluster, bad_alg.address(), &bad_alg_rk);
        query.push(bad_alg.address());

        // Invalid ML-KEM-768 encapsulation key bytes (0xFF exceeds q=3329 in 12-bit coefficients)
        let bad_ek = Keypair::new(&mut rand::thread_rng());
        let mut bad_ek_rk = make_reader_key(&bad_ek, bad_ek.address());
        bad_ek_rk.ml_kem_ek = [0xFF; MLKEM768_EK_BYTES];
        put_reader_key(&cluster, bad_ek.address(), &bad_ek_rk);
        query.push(bad_ek.address());

        // Mismatched rk.reader field
        let mismatched = Keypair::new(&mut rand::thread_rng());
        let mut mm_rk = make_reader_key(&mismatched, mismatched.address());
        mm_rk.reader = valid_readers[0].address();
        put_reader_key(&cluster, mismatched.address(), &mm_rk);
        query.push(mismatched.address());

        let verified = fetch_verified_reader_keys(&cluster.client, &query)
            .await
            .expect("fetch_verified_reader_keys");

        assert_eq!(verified.len(), 105);
        for kp in &valid_readers {
            let entry = verified
                .get(&kp.address())
                .expect("valid reader present");
            assert_eq!(entry.reader, kp.pubkey());
            assert_eq!(entry.ml_kem_ek, reader_mlkem_encapsulation_key(kp));
        }
        assert!(!verified.contains_key(&missing.address()));
        assert!(!verified.contains_key(&wrong_owner.address()));
        assert!(!verified.contains_key(&bad_alg.address()));
        assert!(!verified.contains_key(&bad_ek.address()));
        assert!(!verified.contains_key(&mismatched.address()));
    }
}
