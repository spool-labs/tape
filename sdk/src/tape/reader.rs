//! On-chain `Reader` PDA management (`RegisterReader` / `CloseReader`)
//! and batch verification helpers for hybrid ML-KEM-768 + X25519 sharing keyrings.

use std::collections::{HashMap, HashSet};

use tape_api::compute::{CLOSE_READER_CU, REGISTER_READER_CU};
use tape_api::dynamic::DynamicState;
use tape_api::instruction::{build_close_reader_ix, build_register_reader_ix};
use tape_api::program::tapedrive::{self, reader_pda};
use tape_api::state::{MLKEM768_X25519_EK_BYTES, Reader, READER_ALG_MLKEM768_X25519};
use tape_crypto::address::Address;
use tape_crypto::{Signer, SigningKey};
use tape_privacy::share::{reader_hybrid_public_key, ReaderEncryptionKey};
use tape_protocol::Api;
use tape_rpc::{Rpc, RpcError};

use crate::error::TapedriveError;
use crate::utils::send_or_fund_authority;
use crate::tapedrive::Tapedrive;

/// Maximum accounts fetched per Solana `getMultipleAccounts` RPC call.
pub(super) const MAX_ACCOUNTS_PER_CALL: usize = 100;

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Register or update `reader`'s on-chain hybrid ML-KEM-768 + X25519 key PDA.
    ///
    /// Deterministically derives the hybrid encapsulation key from `reader`'s
    /// seed and submits `RegisterReader`. Re-registering an existing PDA
    /// updates it in place.
    pub async fn register_reader(&self, reader: &SigningKey) -> Result<Address, TapedriveError> {
        let payer = self.payer()?;
        let reader_addr = reader.address();
        let hybrid_key = reader_hybrid_public_key(reader);
        let account_len = Reader::size_for_capacity(MLKEM768_X25519_EK_BYTES as u64);

        send_or_fund_authority(
            self.rpc(),
            payer,
            reader,
            REGISTER_READER_CU,
            Some(account_len),
            self.rpc().rpc().commitment(),
            true,
            |fee_payer| {
                Ok(vec![build_register_reader_ix(
                    fee_payer,
                    reader_addr,
                    READER_ALG_MLKEM768_X25519,
                    &hybrid_key,
                )])
            },
        )
        .await?;

        Ok(reader_pda(reader_addr, READER_ALG_MLKEM768_X25519).0)
    }

    /// Close `reader`'s on-chain `Reader` PDA and refund its rent to the configured fee payer.
    pub async fn close_reader(&self, reader: &SigningKey) -> Result<(), TapedriveError> {
        let payer = self.payer()?;
        let payer_addr = payer.address();
        let reader_addr = reader.address();

        let _existing = self
            .get_reader(&reader_addr)
            .await?
            .ok_or(TapedriveError::ReaderNotRegistered(reader_addr))?;

        let ix = build_close_reader_ix(payer_addr, reader_addr, READER_ALG_MLKEM768_X25519);
        let signers: &[&dyn Signer] = if payer_addr == reader_addr {
            &[]
        } else {
            &[reader]
        };

        self.rpc()
            .send_instructions_with_signers_and_compute_unit_limit(
                payer,
                CLOSE_READER_CU,
                vec![ix],
                signers,
                self.rpc().rpc().commitment(),
                true,
            )
            .await?;

        Ok(())
    }

    /// Fetch and verify `reader`'s on-chain `Reader` PDA, returning `Ok(None)` if not registered.
    pub async fn get_reader(
        &self,
        reader: &Address,
    ) -> Result<Option<(Reader, Vec<u8>)>, TapedriveError> {
        let (pda, _) = reader_pda(*reader, READER_ALG_MLKEM768_X25519);
        match self.rpc().rpc().get_account(&pda).await {
            Ok(account) => {
                if account.owner != tapedrive::ID || account.data.is_empty() {
                    return Ok(None);
                }
                let (rk, key) = Reader::read_bytes(&account.data)
                    .map_err(|e| TapedriveError::Rpc(RpcError::Deserialization(e.to_string())))?;
                if rk.reader != *reader {
                    return Err(TapedriveError::Rpc(RpcError::Deserialization(format!(
                        "reader PDA {pda} reader mismatch: expected {reader}, got {}",
                        rk.reader
                    ))));
                }
                Ok(Some((*rk, key.to_vec())))
            }
            Err(RpcError::AccountNotFound(_)) => Ok(None),
            Err(error) => Err(TapedriveError::Rpc(error)),
        }
    }
}

/// Validate a fetched `Reader` account and its hybrid key bytes, converting it into a `ReaderEncryptionKey`.
pub(crate) fn validate_reader(
    reader_addr: Address,
    rk: &Reader,
    key: &[u8],
) -> Result<ReaderEncryptionKey, TapedriveError> {
    if rk.alg != READER_ALG_MLKEM768_X25519 {
        return Err(TapedriveError::InvalidArgument(format!(
            "unsupported reader algorithm {} for reader {}",
            rk.alg, rk.reader
        )));
    }
    if rk.reader != reader_addr {
        return Err(TapedriveError::InvalidArgument(format!(
            "reader mismatch: expected {reader_addr}, got {}",
            rk.reader
        )));
    }
    ReaderEncryptionKey::from_hybrid_bytes(reader_addr, key).map_err(|e| {
        TapedriveError::InvalidArgument(format!(
            "invalid hybrid reader key for reader {}: {e}",
            rk.reader
        ))
    })
}

/// Batch-fetch and verify on-chain `Reader` PDAs for `readers` in chunks of
/// `MAX_ACCOUNTS_PER_CALL`.
///
/// Missing, closed, wrong-owner, mismatched-reader, unsupported-algorithm, or invalid
/// hybrid keys are omitted from the returned map so a closed reader never blocks
/// `share()` or `unshare()` for surviving readers.
pub(crate) async fn fetch_verified_readers<Blockchain: Rpc, Cluster: Api>(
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
            let (pda, _) = reader_pda(reader, READER_ALG_MLKEM768_X25519);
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
                "reader batch returned {} accounts, expected {}",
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
            let Ok((rk, key)) = Reader::read_bytes(&account.data) else {
                continue;
            };
            if rk.reader != reader_addr || rk.alg != READER_ALG_MLKEM768_X25519 {
                continue;
            }
            let Ok(entry) = ReaderEncryptionKey::from_hybrid_bytes(reader_addr, key) else {
                continue;
            };
            verified.insert(reader_addr, entry);
        }
    }

    Ok(verified)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use tape_api::state::MLKEM768_X25519_EK_BYTES;
    use tape_core::types::Tail;
    use tape_crypto::SignatureScheme;

    use crate::testing::Cluster;

    use super::*;

    fn tapedrive_so_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("workspace root")
            .join("target/deploy/tapedrive.so")
    }

    fn make_reader(reader: &SigningKey) -> (Reader, Vec<u8>) {
        let key = reader_hybrid_public_key(reader).to_vec();
        let header = Reader {
            reader: reader.address(),
            alg: READER_ALG_MLKEM768_X25519,
            updated_at: 1_900_000_000,
            key: Tail::new(key.len() as u64, key.len() as u64),
        };
        (header, key)
    }

    fn put_reader(cluster: &Cluster, reader: Address, rk: &Reader, key: &[u8]) -> Address {
        let (pda, _) = reader_pda(reader, READER_ALG_MLKEM768_X25519);
        cluster
            .client
            .rpc()
            .rpc()
            .set_account_data(pda, tapedrive::ID, &rk.pack_with(key))
            .expect("put reader");
        pda
    }

    // register_reader, get_reader, idempotent re-register, and close_reader work end-to-end on LiteSVM
    #[tokio::test]
    async fn reader_lifecycle() {
        let cluster = Cluster::new();
        let rpc = cluster.client.rpc().rpc();
        rpc.add_program_from_file(tapedrive::ID, tapedrive_so_path())
            .expect("load tapedrive.so");

        let payer = SigningKey::generate_ed25519().expect("payer");
        let second_payer = SigningKey::generate_ed25519().expect("second_payer");
        let reader = SigningKey::generate_ed25519().expect("reader");
        rpc.airdrop(&payer.address().into(), 5_000_000_000)
            .expect("airdrop payer");
        rpc.airdrop(&second_payer.address().into(), 5_000_000_000)
            .expect("airdrop second_payer");

        let client = cluster.client.with_payer(payer.clone());

        // Unregistered reader returns None, and close_reader returns ReaderNotRegistered.
        assert_eq!(
            client
                .get_reader(&reader.address())
                .await
                .expect("get unregistered"),
            None
        );
        assert!(matches!(
            client.close_reader(&reader).await,
            Err(TapedriveError::ReaderNotRegistered(addr)) if addr == reader.address()
        ));

        // Register reader with separate payer + reader signers.
        let pda = client
            .register_reader(&reader)
            .await
            .expect("register reader");
        assert_eq!(pda, reader_pda(reader.address(), READER_ALG_MLKEM768_X25519).0);

        let (fetched, fetched_key) = client
            .get_reader(&reader.address())
            .await
            .expect("get registered")
            .expect("reader exists");
        assert_eq!(fetched.reader, reader.address());
        assert_eq!(fetched.alg, READER_ALG_MLKEM768_X25519);
        assert_eq!(fetched_key.as_slice(), &reader_hybrid_public_key(&reader)[..]);

        // Re-registering with a different payer succeeds idempotently in place.
        let client_second = client.with_payer(second_payer.clone());
        let pda2 = client_second
            .register_reader(&reader)
            .await
            .expect("re-register reader");
        assert_eq!(pda2, pda);
        let (refetched, refetched_key) = client_second
            .get_reader(&reader.address())
            .await
            .expect("get re-registered")
            .expect("reader exists");
        assert_eq!(refetched.reader, reader.address());
        assert_eq!(refetched_key, fetched_key);

        // Closing via second_payer refunds rent to second_payer.
        let second_payer_before = client_second
            .rpc()
            .rpc()
            .get_account(&second_payer.address())
            .await
            .expect("second_payer account")
            .lamports;
        client_second
            .close_reader(&reader)
            .await
            .expect("close reader");
        assert_eq!(
            client_second
                .get_reader(&reader.address())
                .await
                .expect("get after close"),
            None
        );
        let second_payer_after = client_second
            .rpc()
            .rpc()
            .get_account(&second_payer.address())
            .await
            .expect("second_payer account after close")
            .lamports;
        assert!(second_payer_after > second_payer_before);

        // Self-paid register + close (payer == reader, single deduplicated signer).
        let self_client = client_second.with_payer(payer.clone());
        let self_pda = self_client
            .register_reader(&payer)
            .await
            .expect("self-paid register");
        assert_eq!(self_pda, reader_pda(payer.address(), READER_ALG_MLKEM768_X25519).0);
        assert!(self_client
            .get_reader(&payer.address())
            .await
            .expect("get self")
            .is_some());
        self_client
            .close_reader(&payer)
            .await
            .expect("self-paid close");
        assert_eq!(
            self_client
                .get_reader(&payer.address())
                .await
                .expect("get self after close"),
            None
        );
    }

    // register_reader and close_reader fail with MissingPayer when no payer is configured
    #[tokio::test]
    async fn reader_ops_require_payer() {
        let cluster = Cluster::new();
        let reader = SigningKey::generate_ed25519().expect("reader");
        assert!(matches!(
            cluster.client.register_reader(&reader).await,
            Err(TapedriveError::MissingPayer)
        ));
        assert!(matches!(
            cluster.client.close_reader(&reader).await,
            Err(TapedriveError::MissingPayer)
        ));
    }

    // get_reader rejects wrong-reader data and treats wrong-owner accounts as None
    #[tokio::test]
    async fn get_reader_validation() {
        let cluster = Cluster::new();
        let alice = SigningKey::generate_ml_dsa_44().expect("alice");
        let bob = SigningKey::generate_ed25519().expect("bob");

        // Account owned by another program is ignored (None).
        let (alice_pda, _) = reader_pda(alice.address(), READER_ALG_MLKEM768_X25519);
        let (valid_rk, valid_key) = make_reader(&alice);
        cluster
            .client
            .rpc()
            .rpc()
            .set_account_data(
                alice_pda,
                Address::new_unique(),
                &valid_rk.pack_with(&valid_key),
            )
            .expect("wrong owner");
        assert_eq!(
            cluster
                .client
                .get_reader(&alice.address())
                .await
                .expect("wrong owner returns None"),
            None
        );

        // Account owned by tapedrive::ID but with mismatched rk.reader returns Deserialization error.
        let (mismatched, mismatched_key) = make_reader(&bob);
        put_reader(&cluster, alice.address(), &mismatched, &mismatched_key);
        assert!(matches!(
            cluster.client.get_reader(&alice.address()).await,
            Err(TapedriveError::Rpc(RpcError::Deserialization(_)))
        ));
    }

    // fetch_verified_readers handles both Ed25519 and ML-DSA-44 readers across >100 accounts
    // and filters out missing/corrupt/bad-alg/bad-owner keys
    #[tokio::test]
    async fn fetch_verified_readers_batch() {
        let cluster = Cluster::new();

        // 105 valid readers (> MAX_ACCOUNTS_PER_CALL = 100), mixing Ed25519 and ML-DSA-44
        let mut valid_readers = Vec::with_capacity(105);
        let mut query = Vec::with_capacity(111);
        for idx in 0..105 {
            let scheme = if idx % 5 == 0 {
                SignatureScheme::MlDsa44
            } else {
                SignatureScheme::Ed25519
            };
            let kp = SigningKey::generate(scheme).expect("reader");
            let (rk, key) = make_reader(&kp);
            put_reader(&cluster, kp.address(), &rk, &key);
            query.push(kp.address());
            valid_readers.push(kp);
        }

        // Duplicate of an already valid reader
        query.push(valid_readers[0].address());

        // Missing/closed reader
        let missing = SigningKey::generate_ed25519().expect("missing");
        query.push(missing.address());

        // Wrong owner
        let wrong_owner = SigningKey::generate_ed25519().expect("wrong owner");
        let (wo_pda, _) = reader_pda(wrong_owner.address(), READER_ALG_MLKEM768_X25519);
        let (wo_rk, wo_key) = make_reader(&wrong_owner);
        cluster
            .client
            .rpc()
            .rpc()
            .set_account_data(
                wo_pda,
                Address::new_unique(),
                &wo_rk.pack_with(&wo_key),
            )
            .expect("wrong owner");
        query.push(wrong_owner.address());

        // Unsupported alg
        let bad_alg = SigningKey::generate_ed25519().expect("bad alg");
        let (mut bad_alg_rk, bad_alg_key) = make_reader(&bad_alg);
        bad_alg_rk.alg = 99;
        put_reader(&cluster, bad_alg.address(), &bad_alg_rk, &bad_alg_key);
        query.push(bad_alg.address());

        // Invalid hybrid key bytes (0xFF fails ML-KEM-768 validation)
        let bad_ek = SigningKey::generate_ed25519().expect("bad ek");
        let (bad_ek_rk, _) = make_reader(&bad_ek);
        put_reader(
            &cluster,
            bad_ek.address(),
            &bad_ek_rk,
            &[0xFF; MLKEM768_X25519_EK_BYTES],
        );
        query.push(bad_ek.address());

        // Mismatched rk.reader field
        let mismatched = SigningKey::generate_ed25519().expect("mismatched");
        let (mut mm_rk, mm_key) = make_reader(&mismatched);
        mm_rk.reader = valid_readers[0].address();
        put_reader(&cluster, mismatched.address(), &mm_rk, &mm_key);
        query.push(mismatched.address());

        let verified = fetch_verified_readers(&cluster.client, &query)
            .await
            .expect("fetch_verified_readers");

        assert_eq!(verified.len(), 105);
        for kp in &valid_readers {
            let expected = ReaderEncryptionKey::from_signing_key(kp);
            let entry = verified
                .get(&kp.address())
                .expect("valid reader present");
            assert_eq!(entry.reader, expected.reader);
            assert_eq!(entry.ml_kem_ek, expected.ml_kem_ek);
            assert_eq!(entry.x25519_pk, expected.x25519_pk);
        }
        assert!(!verified.contains_key(&missing.address()));
        assert!(!verified.contains_key(&wrong_owner.address()));
        assert!(!verified.contains_key(&bad_alg.address()));
        assert!(!verified.contains_key(&bad_ek.address()));
        assert!(!verified.contains_key(&mismatched.address()));
    }
}
