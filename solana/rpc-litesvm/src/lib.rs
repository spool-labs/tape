#![allow(clippy::result_large_err)]

mod block;
mod convert;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agave_feature_set::{disable_sbpf_v0_execution, FeatureSet};
use async_trait::async_trait;
use block::{RecordedTransaction, SlotData};
use convert::{tx_result_to_status_result, tx_result_to_transaction_status};
use litesvm::types::TransactionResult;
use litesvm::LiteSVM;
use tape_rpc::{LatestBlockhash, Rpc, RpcError, SentTransaction, SimulationResult};
use solana_account::{Account, ReadableAccount as SvmReadableAccount};
use solana_client::rpc_config::RpcProgramAccountsConfig;
use solana_client::rpc_filter::RpcFilterType;
use solana_clock::{Clock as SvmClock, Slot, MAX_PROCESSING_AGE};
use solana_commitment_config::CommitmentLevel;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_signature::Signature;
use solana_transaction::versioned::VersionedTransaction;
use solana_transaction_status::{
    ConfirmedTransactionWithStatusMeta, EncodedConfirmedTransactionWithStatusMeta,
    TransactionWithStatusMeta, UiTransactionEncoding,
    VersionedTransactionWithStatusMeta,
};
use tape_core::types::BlockHeight;
use tape_crypto::address::Address;
use tape_crypto::tx::Txid;
use tokio::task::JoinHandle;

const DEFAULT_FINALIZED_LAG_SLOTS: u64 = 1;

/// Fixed genesis hash for the in-memory cluster.
const LITESVM_GENESIS_HASH: Hash = Hash::new_from_array([0x51; 32]);

struct Inner {
    /// The in-memory SVM instance that processes transactions and maintains
    svm: LiteSVM,

    /// Recorded block data, indexed by slot
    slots: HashMap<Slot, SlotData>,

    /// Index to find the slot a transaction was recorded in, by Txid.
    tx_slot_index: HashMap<Txid, Slot>,

    /// The block height of the latest recorded block.
    current_block_height: u64,

    /// The slot of the most recently recorded block.
    last_recorded_slot: Option<Slot>,

    /// Highest slot visible via `get_slot()` / `get_block()`.
    confirmed_tip: u64,

    /// Current SVM slot where submitted transactions are recorded. Multiple
    /// transactions between block producer ticks share this slot.
    pending_slot: u64,

    /// Optional pin for `get_finalized_slot()`. When `None`, finalized slot
    /// lags confirmed slot by a small fixed amount so tests can exercise
    /// both commitment levels.
    finalized_tip_override: Option<u64>,
    confirmed_tip_override: Option<u64>,
}

/// LiteSVM-backed Rpc implementation with simulated block production.
///
/// Transactions execute immediately (state changes visible via
/// `get_account`), but resulting blocks only become queryable through
/// `get_slot` / `get_block` once `confirmed_tip` advances past the
/// slot they were recorded in.
///
/// Call [`LiteSvmRpc::start_block_producer`] to spawn a background
/// task that advances `confirmed_tip` at a steady cadence.
#[derive(Clone)]
pub struct LiteSvmRpc {
    inner: Arc<Mutex<Inner>>,
}

impl LiteSvmRpc {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                svm: LiteSVM::default()
                    .with_feature_set(local_feature_set())
                    .with_builtins()
                    .with_lamports(1_000_000_000_000_000)
                    .with_sysvars()
                    .with_feature_accounts()
                    .with_default_programs()
                    .with_sigverify(true)
                    .with_blockhash_check(false)
                    .with_transaction_history(10_000),
                slots: HashMap::new(),
                tx_slot_index: HashMap::new(),
                current_block_height: 0,
                last_recorded_slot: None,
                confirmed_tip: 0,
                pending_slot: 1,
                finalized_tip_override: None,
                confirmed_tip_override: None,
            })),
        }
    }

    pub fn airdrop(&self, pubkey: &Pubkey, lamports: u64) -> Result<(), RpcError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        inner
            .svm
            .airdrop(pubkey, lamports)
            .map(|_| ())
            .map_err(|e| RpcError::Request(format!("{e:?}")))
    }

    /// Pin the slot returned by `get_finalized_slot()`. Used by tests that
    /// need to gate the block ingestor's promotion logic at a specific slot
    /// while `confirmed_tip` advances independently.
    pub fn set_finalized_tip(&self, slot: u64) -> Result<(), RpcError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        inner.finalized_tip_override = Some(slot);
        Ok(())
    }

    /// Pin the slot returned by `get_confirmed_slot()`, which is what the block
    /// ingestor promotes against.
    pub fn set_confirmed_tip(&self, slot: u64) -> Result<(), RpcError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        inner.confirmed_tip_override = Some(slot);
        Ok(())
    }

    /// Advance the SVM slot **and** `confirmed_tip` to `slot`, clamped to the
    /// pending slot: the harness drives time forward only. A close behind the
    /// last recorded block would mint an entry whose parent is newer than
    /// itself, which every node reads as a broken chain.
    pub fn warp_to_slot(&self, slot: u64) -> Result<(), RpcError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        let slot = slot.max(inner.pending_slot);
        inner.svm.warp_to_slot(slot);
        Self::close_slot_locked(&mut inner, slot);
        if slot > inner.confirmed_tip {
            inner.confirmed_tip = slot;
        }
        inner.pending_slot = slot + 1;
        Ok(())
    }

    /// Closes the current block (making it visible via get_slot/get_block)
    /// and opens a new slot, every `interval`.
    ///
    /// `slot_time` is what one slot costs the chain clock, which is the cluster's
    /// slot time and not the wall interval this loop runs at. A harness produces
    /// blocks slower than a cluster does, and everything the protocol schedules
    /// counts in slots derived from a duration in seconds, so charging the clock
    /// the wall interval puts the epoch's phases on a different grid than the one
    /// its owners compute.
    pub fn start_block_producer(&self, interval: Duration, slot_time: Duration) -> JoinHandle<()> {
        let rpc = self.clone();
        tokio::spawn(async move {
            let slot_ms = slot_time.as_millis() as u64;
            // The clock holds whole seconds, so a sub-second slot is carried
            // rather than truncated: at 400 ms that is two seconds every five.
            let mut carried_ms = 0u64;

            loop {
                tokio::time::sleep(interval).await;
                let mut inner = rpc.inner.lock().expect("mutex poisoned");
                let slot = inner.pending_slot;
                inner.svm.warp_to_slot(slot);
                Self::close_slot_locked(&mut inner, slot);
                inner.confirmed_tip = slot;
                inner.pending_slot = inner.confirmed_tip + 1;

                carried_ms += slot_ms;
                let seconds = (carried_ms / 1_000) as i64;
                carried_ms %= 1_000;

                let mut clock = inner.svm.get_sysvar::<SvmClock>();
                clock.unix_timestamp = clock.unix_timestamp.saturating_add(seconds);
                inner.svm.set_sysvar(&clock);
            }
        })
    }

    pub fn unix_timestamp(&self) -> Result<i64, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        Ok(inner.svm.get_sysvar::<SvmClock>().unix_timestamp)
    }

    pub fn drop_blocks_through(&self, slot: u64) -> Result<usize, RpcError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;

        let before = inner.slots.len();
        inner.slots.retain(|recorded_slot, _| *recorded_slot > slot);
        inner
            .tx_slot_index
            .retain(|_, recorded_slot| *recorded_slot > slot);

        if inner.last_recorded_slot.is_some_and(|last| last <= slot) {
            inner.last_recorded_slot = inner.slots.keys().copied().max();
        }

        Ok(before.saturating_sub(inner.slots.len()))
    }

    pub fn add_program_from_file(
        &self,
        program_id: impl Into<Pubkey>,
        path: impl AsRef<std::path::Path>,
    ) -> Result<(), RpcError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        let svm_program_id = program_id.into();
        inner
            .svm
            .add_program_from_file(svm_program_id, path)
            .map_err(|e| RpcError::Internal(format!("add_program_from_file failed: {e:?}")))
    }

    pub fn add_program(
        &self,
        program_id: impl Into<Pubkey>,
        program_bytes: &[u8],
    ) -> Result<(), RpcError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        let svm_program_id = program_id.into();
        inner
            .svm
            .add_program(svm_program_id, program_bytes)
            .map_err(|e| RpcError::Internal(format!("add_program failed: {e:?}")))
    }

    /// Stores/overwrites a full account in the in-memory VM.
    pub fn set_account(
        &self,
        pubkey: impl Into<Pubkey>,
        account: Account,
    ) -> Result<(), RpcError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        let svm_pubkey = pubkey.into();
        inner
            .svm
            .set_account(svm_pubkey, account)
            .map_err(|e| RpcError::Request(format!("set_account failed: {e:?}")))
    }

    /// Store an account with the minimum rent-exempt lamport balance.
    pub fn set_account_data(
        &self,
        pubkey: impl Into<Pubkey>,
        owner: impl Into<Pubkey>,
        data: &[u8],
    ) -> Result<(), RpcError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;

        let lamports = inner.svm.minimum_balance_for_rent_exemption(data.len());
        let owner = owner.into();
        let mut account = Account::new(lamports, data.len(), &owner);
        account.data = data.to_vec();

        let svm_pubkey = pubkey.into();
        inner
            .svm
            .set_account(svm_pubkey, account)
            .map_err(|e| RpcError::Request(format!("set_account_data failed: {e:?}")))
    }

    fn current_slot_locked(inner: &Inner) -> Slot {
        inner.svm.get_sysvar::<SvmClock>().slot
    }

    fn current_block_time_locked(inner: &Inner) -> i64 {
        inner.svm.get_sysvar::<SvmClock>().unix_timestamp
    }

    /// Execute one transaction on the held bank, recording it in the block
    /// the pending slot will hold.
    fn execute_locked(
        inner: &mut Inner,
        transaction: &VersionedTransaction,
    ) -> Result<Txid, RpcError> {
        // Warp SVM to the pending slot so the on-chain program sees the
        // correct Clock::slot value and the block is recorded there.
        let tx_slot = inner.pending_slot;
        inner.svm.warp_to_slot(tx_slot);

        let vtx = transaction.clone();
        let pre_balances = Self::balances_for_transaction(inner, &vtx);

        let result = inner.svm.send_transaction(vtx.clone());

        let post_balances = Self::balances_for_transaction(inner, &vtx);
        Self::record_transaction_locked(inner, vtx, &result, pre_balances, post_balances);

        match result {
            Ok(meta) => Ok(Txid::from(meta.signature)),
            Err(failed) => Err(RpcError::Transaction {
                message: transaction_error(&failed.err, &failed.meta.logs),
                err: Some(failed.err),
                simulated: false,
            }),
        }
    }

    fn balances_for_transaction(inner: &Inner, tx: &VersionedTransaction) -> Vec<u64> {
        tx.message
            .static_account_keys()
            .iter()
            .map(|pk| {
                inner
                    .svm
                    .get_balance(pk)
                    .unwrap_or(0)
            })
            .collect()
    }

    fn close_slot_locked(inner: &mut Inner, slot: Slot) {
        if inner.slots.contains_key(&slot) {
            return;
        }

        let previous_blockhash = inner
            .last_recorded_slot
            .and_then(|prev_slot| inner.slots.get(&prev_slot).map(|s| s.blockhash.clone()))
            .unwrap_or_else(|| Hash::default().to_string());
        let parent_slot = inner.last_recorded_slot.unwrap_or(0);

        inner.current_block_height += 1;
        inner.slots.insert(
            slot,
            SlotData {
                blockhash: inner.svm.latest_blockhash().to_string(),
                previous_blockhash,
                parent_slot,
                transactions: Vec::new(),
                block_height: inner.current_block_height,
                block_time: Self::current_block_time_locked(inner),
            },
        );
        inner.last_recorded_slot = Some(slot);
        inner.svm.expire_blockhash();
    }

    fn record_transaction_locked(
        inner: &mut Inner,
        tx: VersionedTransaction,
        result: &TransactionResult,
        pre_balances: Vec<u64>,
        post_balances: Vec<u64>,
    ) {
        let slot = Self::current_slot_locked(inner);
        let sig = match result {
            Ok(meta) => Txid::from(meta.signature),
            Err(failed) => Txid::from(failed.meta.signature),
        };

        let previous_blockhash = inner
            .last_recorded_slot
            .and_then(|prev_slot| inner.slots.get(&prev_slot).map(|s| s.blockhash.clone()))
            .unwrap_or_else(|| Hash::default().to_string());
        let parent_slot = inner.last_recorded_slot.unwrap_or(0);
        let block_time = Self::current_block_time_locked(inner);

        let slot_data = inner.slots.entry(slot).or_insert_with(|| {
            inner.current_block_height += 1;

            SlotData {
                blockhash: inner.svm.latest_blockhash().to_string(),
                previous_blockhash,
                parent_slot,
                transactions: Vec::new(),
                block_height: inner.current_block_height,
                block_time,
            }
        });

        slot_data.transactions.push(RecordedTransaction {
            tx,
            result: result.clone(),
            pre_balances,
            post_balances,
        });

        inner.tx_slot_index.insert(sig, slot);
        inner.last_recorded_slot = Some(slot);
    }
}

#[async_trait]
impl Rpc for LiteSvmRpc {
    fn commitment(&self) -> CommitmentLevel {
        CommitmentLevel::Finalized
    }

    // litesvm stands in for tapesvm: it runs each send before the next, like the daemon
    async fn is_tapesvm(&self) -> bool {
        true
    }

    async fn get_slot(&self) -> Result<u64, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        Ok(inner.confirmed_tip)
    }

    async fn get_finalized_slot(&self) -> Result<u64, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        Ok(inner
            .finalized_tip_override
            .unwrap_or_else(|| inner.confirmed_tip.saturating_sub(DEFAULT_FINALIZED_LAG_SLOTS)))
    }

    async fn get_confirmed_slot(&self) -> Result<u64, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        // one slot behind the producer, as a cluster's confirmed commitment is
        Ok(inner
            .confirmed_tip_override
            .unwrap_or_else(|| inner.confirmed_tip.saturating_sub(1)))
    }

    async fn get_first_available_block(&self) -> Result<u64, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        // LiteSvm keeps every produced slot, so the oldest one it holds is the
        // first available; genesis (0) when nothing has been produced yet.
        Ok(inner.slots.keys().min().copied().unwrap_or(0))
    }

    async fn get_latest_blockhash(&self) -> Result<LatestBlockhash, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        let last_valid = inner.current_block_height.saturating_add(MAX_PROCESSING_AGE as u64);
        Ok(LatestBlockhash {
            hash: inner.svm.latest_blockhash(),
            last_valid: BlockHeight(last_valid),
        })
    }

    /// An in-memory chain has no genesis block, so this is a fixed synthetic
    /// value. It only has to be stable and distinct from a real cluster.
    async fn get_genesis_hash(&self) -> Result<Hash, RpcError> {
        Ok(LITESVM_GENESIS_HASH)
    }

    async fn get_block(&self, slot: u64) -> Result<tape_replay::wire::Block, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;

        // Above the tip a cluster says "not available"; a missing slot below it is a skip
        if slot > inner.confirmed_tip {
            return Err(RpcError::BlockNotAvailable);
        }

        let data = inner.slots.get(&slot).ok_or(RpcError::SlotSkipped)?;

        data.to_ui_confirmed_block()
            .and_then(tape_replay::wire::Block::try_from)
            .map_err(|e| RpcError::Internal(format!("failed to encode block: {e}")))
    }

    async fn get_transaction(
        &self,
        txid: &Txid,
    ) -> Result<EncodedConfirmedTransactionWithStatusMeta, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        let signature: Signature = (*txid).into();

        let Some(slot) = inner.tx_slot_index.get(txid).copied() else {
            return Err(RpcError::TransactionNotFound(*txid));
        };

        let Some(slot_data) = inner.slots.get(&slot) else {
            return Err(RpcError::TransactionNotFound(*txid));
        };

        let Some(recorded) = slot_data
            .transactions
            .iter()
            .find(|recorded| recorded.tx.signatures.first() == Some(&signature))
        else {
            return Err(RpcError::TransactionNotFound(*txid));
        };

        let tx_with_meta = TransactionWithStatusMeta::Complete(VersionedTransactionWithStatusMeta {
            transaction: recorded.tx.clone(),
            meta: convert::tx_result_to_status_meta(
                &recorded.result,
                recorded.pre_balances.clone(),
                recorded.post_balances.clone(),
            ),
        });

        ConfirmedTransactionWithStatusMeta {
            slot,
            tx_with_meta,
            block_time: Some(slot_data.block_time),
            index: 0,
        }
        // Base64, as the production client asks a cluster for
        .encode(UiTransactionEncoding::Base64, Some(1))
        .map_err(|e| RpcError::Internal(format!("failed to encode transaction: {e}")))
    }

    async fn get_blocks(&self, start: u64, end: u64) -> Result<Vec<u64>, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        let end = end.min(inner.confirmed_tip);
        let mut slots = Vec::new();
        for slot in inner.slots.keys() {
            if (start..=end).contains(slot) {
                slots.push(*slot);
            }
        }
        slots.sort_unstable();
        Ok(slots)
    }

    async fn get_block_height(&self) -> Result<u64, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        Ok(inner.current_block_height)
    }

    async fn get_account(&self, pubkey: &Address) -> Result<Account, RpcError> {
        self.get_account_with_commitment(pubkey, self.commitment(), None)
            .await
    }

    async fn get_account_with_commitment(
        &self,
        pubkey: &Address,
        _commitment: CommitmentLevel,
        _min_slot: Option<u64>,
    ) -> Result<Account, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        let svm_pubkey: Pubkey = (*pubkey).into();
        inner
            .svm
            .get_account(&svm_pubkey)
            .ok_or(RpcError::AccountNotFound(*pubkey))
    }

    async fn get_multiple_accounts(
        &self,
        pubkeys: &[Address],
    ) -> Result<Vec<Option<Account>>, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        Ok(pubkeys
            .iter()
            .map(|pk| {
                let svm_pubkey: Pubkey = (*pk).into();
                inner
                    .svm
                    .get_account(&svm_pubkey)
            })
            .collect())
    }

    async fn get_program_accounts(
        &self,
        program_id: &Address,
        config: RpcProgramAccountsConfig,
    ) -> Result<Vec<(Address, Account)>, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        let svm_program_id: Pubkey = (*program_id).into();
        let filters = config.filters.unwrap_or_default();

        let out = inner
            .svm
            .accounts_db()
            .inner
            .iter()
            .filter_map(|(k, acc)| {
                if acc.owner() != &svm_program_id {
                    return None;
                }

                let passes = filters.iter().all(|f| match f {
                    RpcFilterType::DataSize(size) => acc.data().len() as u64 == *size,
                    RpcFilterType::Memcmp(memcmp) => memcmp.bytes_match(acc.data()),
                    RpcFilterType::TokenAccountState => true,
                });

                if passes {
                    Some((
                        Address::from(*k),
                        Account {
                            lamports: acc.lamports(),
                            data: acc.data().to_vec(),
                            owner: *acc.owner(),
                            executable: acc.executable(),
                            rent_epoch: acc.rent_epoch(),
                        },
                    ))
                } else {
                    None
                }
            })
            .collect();

        Ok(out)
    }

    async fn send_transaction(
        &self,
        transaction: &VersionedTransaction,
    ) -> Result<Txid, RpcError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;

        let sent = Self::execute_locked(&mut inner, transaction);

        // Fresh blockhash so repeated identical messages don't hit
        // "already processed" in tight test loops.
        inner.svm.expire_blockhash();

        sent
    }

    async fn send_transactions(
        &self,
        transactions: &[VersionedTransaction],
    ) -> Result<Vec<Result<Txid, RpcError>>, RpcError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;

        // The blockhash holds until the run is over: every transaction of a
        // batch was signed against the one the caller read before it.
        let mut sent = Vec::with_capacity(transactions.len());
        for transaction in transactions {
            sent.push(Self::execute_locked(&mut inner, transaction));
        }
        inner.svm.expire_blockhash();

        Ok(sent)
    }

    async fn send_and_confirm_transaction(
        &self,
        transaction: &VersionedTransaction,
        _last_valid: BlockHeight,
        _commitment: CommitmentLevel,
        _skip_preflight: bool,
    ) -> Result<Txid, RpcError> {
        // LiteSVM executes immediately, so send == send_and_confirm, and
        // commitment/preflight are meaningless against the in-memory bank.
        self.send_transaction(transaction).await
    }

    async fn simulate_transaction(
        &self,
        transaction: &VersionedTransaction,
    ) -> Result<SimulationResult, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;

        match inner.svm.simulate_transaction(transaction.clone()) {
            Ok(info) => Ok(SimulationResult {
                err: None,
                units_consumed: Some(info.meta.compute_units_consumed),
            }),
            Err(failed) => Ok(SimulationResult {
                err: Some(failed.err),
                units_consumed: Some(failed.meta.compute_units_consumed),
            }),
        }
    }

    async fn get_signature_status(
        &self,
        txid: &Txid,
    ) -> Result<Option<Result<(), solana_transaction::TransactionError>>, RpcError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| RpcError::Internal(format!("mutex poisoned: {e}")))?;
        let svm_signature: Signature = (*txid).into();

        let Some(slot) = inner.tx_slot_index.get(txid) else {
            return Ok(None);
        };

        let status = match inner.svm.get_transaction(&svm_signature) {
            Some(result) => {
                let _ = tx_result_to_transaction_status(result, *slot);
                tx_result_to_status_result(result)
            }
            None => return Ok(None),
        };

        Ok(Some(status))
    }

    async fn wait_for_signature(
        &self,
        sent: &SentTransaction,
    ) -> Result<Result<(), solana_transaction::TransactionError>, RpcError> {
        // A sent transaction executes at once, so an unknown one was never sent.
        self.get_signature_status(&sent.txid)
            .await?
            .ok_or(RpcError::TransactionNotFound(sent.txid))
    }
}

impl Default for LiteSvmRpc {
    fn default() -> Self {
        Self::new()
    }
}

fn local_feature_set() -> FeatureSet {
    let mut feature_set = FeatureSet::all_enabled();
    feature_set.deactivate(&disable_sbpf_v0_execution::id());
    feature_set
}

fn transaction_error(
    error: &solana_transaction_error::TransactionError,
    logs: &[String],
) -> String {
    if logs.is_empty() {
        return error.to_string();
    }

    format!("{}\n{}", error, logs.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    // litesvm runs every call in the process that asked, so it stands in for tapesvm
    #[tokio::test]
    async fn litesvm_reads_as_tapesvm() {
        let rpc = LiteSvmRpc::new();
        assert!(rpc.is_tapesvm().await);
    }
}
