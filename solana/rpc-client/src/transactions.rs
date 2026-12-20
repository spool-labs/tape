use crate::client::RpcClient;
use solana_hash::Hash;
use solana_instruction::Instruction;
use solana_message::v1::{Message, TransactionConfig, MAX_TRANSACTION_SIZE};
use solana_message::VersionedMessage;
use solana_pubkey::Pubkey as SolanaPubkey;
use solana_signature::Signature as SolanaSignature;
use solana_signer::{Signer as SolanaSigner, SignerError as SolanaSignerError};
use solana_transaction::versioned::VersionedTransaction;
use tape_api::compute::{
    DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT, MAX_COMPUTE_UNIT_LIMIT,
    MAX_LOADED_ACCOUNTS_DATA_SIZE, MEASURED_CU_HEADROOM_PERCENT,
};
use tape_core::types::BlockHeight;
use tape_crypto::{SignatureScheme, TypedSignatureData, Signer};
use tape_crypto::tx::Txid;
use tape_rpc::{CommitmentLevel, Rpc, RpcError, SentTransaction, SimulationResult};
use tape_tx_v2::{V2Transaction, WireTransaction, MAX_V2_TRANSACTION_SIZE};

/// Controls whether transactions are encoded as V1 or V2.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum TxVersion {
    /// Emit V1 when all signers are Ed25519; emit V2 when any signer uses another scheme.
    #[default]
    Auto,
    /// Always emit V2, even when all signers are Ed25519.
    V2,
}

/// Adapts an Ed25519 `&dyn Signer` to `solana_signer::Signer` for V1 signing.
struct TypedEd25519SolanaSigner<'a>(&'a dyn Signer);

impl SolanaSigner for TypedEd25519SolanaSigner<'_> {
    fn try_pubkey(&self) -> Result<SolanaPubkey, SolanaSignerError> {
        Ok(self.0.address().into())
    }

    fn try_sign_message(&self, message: &[u8]) -> Result<SolanaSignature, SolanaSignerError> {
        match self.0.sign_typed(message) {
            Ok(TypedSignatureData::Ed25519(bytes)) => Ok(SolanaSignature::from(bytes)),
            Ok(other) => Err(SolanaSignerError::Custom(format!(
                "expected Ed25519 signature for V1 transaction, got {}",
                other.scheme()
            ))),
            Err(err) => Err(SolanaSignerError::Custom(err.to_string())),
        }
    }

    fn is_interactive(&self) -> bool {
        false
    }
}

/// Per-call knobs for one transaction submission.
#[derive(Clone, Copy)]
struct SubmitOptions {
    /// Wait for the transaction to reach `commitment` before returning.
    confirm: bool,
    /// Commitment the confirmation waits for.
    commitment: CommitmentLevel,
    /// Skip the RPC node's own preflight simulation.
    skip_preflight: bool,
    /// Simulate before sending, and drop the send if the simulation fails.
    simulate_first: bool,
    /// Metrics label for this operation.
    operation: &'static str,
}

impl SubmitOptions {
    /// Confirmed send, preflight skipped, no pre-send simulation. Override
    /// single fields with struct update syntax.
    fn new(commitment: CommitmentLevel, operation: &'static str) -> Self {
        Self {
            confirm: true,
            commitment,
            skip_preflight: true,
            simulate_first: false,
            operation,
        }
    }
}

impl<R: Rpc> RpcClient<R> {
    /// Build, sign, and confirm a transaction from instructions.
    pub async fn send_instructions(
        &self,
        payer: &dyn Signer,
        instructions: Vec<Instruction>,
    ) -> Result<Txid, RpcError> {
        self.submit(
            payer,
            &[],
            default_compute_unit_limit(&instructions),
            &instructions,
            SubmitOptions::new(self.rpc().commitment(), "send_instructions"),
        )
        .await
        .map(|sent| sent.txid)
    }

    /// Send instructions under a fixed compute unit limit, and if the program
    /// exceeds it, measure the real cost by simulation and resend once with
    /// the measured limit plus margin.
    pub async fn send_instructions_with_compute_unit_limit(
        &self,
        payer: &dyn Signer,
        compute_unit_limit: u32,
        instructions: Vec<Instruction>,
    ) -> Result<Txid, RpcError> {
        self.send_capped(
            payer,
            &[],
            compute_unit_limit,
            instructions,
            SubmitOptions::new(self.rpc().commitment(), "send_instructions"),
        )
        .await
        .map(|sent| sent.txid)
    }

    /// Build, sign, and confirm a transaction with additional signers.
    pub async fn send_instructions_with_signers(
        &self,
        payer: &dyn Signer,
        instructions: Vec<Instruction>,
        signers: &[&dyn Signer],
    ) -> Result<Txid, RpcError> {
        self.submit(
            payer,
            signers,
            default_compute_unit_limit(&instructions),
            &instructions,
            SubmitOptions::new(self.rpc().commitment(), "send_instructions_with_signers"),
        )
        .await
        .map(|sent| sent.txid)
    }

    /// Compute-unit-limited send with per-call `commitment` and `skip_preflight`.
    /// On compute budget exhaustion, measures the real cost by simulation and
    /// resends once.
    pub async fn send_instructions_with_signers_and_compute_unit_limit(
        &self,
        payer: &dyn Signer,
        compute_unit_limit: u32,
        instructions: Vec<Instruction>,
        signers: &[&dyn Signer],
        commitment: CommitmentLevel,
        skip_preflight: bool,
    ) -> Result<SentTransaction, RpcError> {
        self.send_capped(
            payer,
            signers,
            compute_unit_limit,
            instructions,
            SubmitOptions {
                skip_preflight,
                ..SubmitOptions::new(commitment, "send_instructions_with_signers")
            },
        )
        .await
    }

    /// Simulate the instructions first and only send when simulation succeeds.
    pub async fn simulate_then_send(
        &self,
        payer: &dyn Signer,
        instructions: Vec<Instruction>,
    ) -> Result<Txid, RpcError> {
        self.submit(
            payer,
            &[],
            default_compute_unit_limit(&instructions),
            &instructions,
            SubmitOptions {
                simulate_first: true,
                ..SubmitOptions::new(self.rpc().commitment(), "simulate_then_send")
            },
        )
        .await
        .map(|sent| sent.txid)
    }

    /// Simulate first and only send when simulation succeeds, under a fixed
    /// compute unit limit.
    pub async fn simulate_then_send_with_compute_unit_limit(
        &self,
        payer: &dyn Signer,
        compute_unit_limit: u32,
        instructions: Vec<Instruction>,
    ) -> Result<Txid, RpcError> {
        self.simulate_then_send_with_signers_and_compute_unit_limit(
            payer,
            &[],
            compute_unit_limit,
            instructions,
        )
        .await
    }

    /// Simulate first and only send when simulation succeeds, with additional
    /// signers and a fixed compute unit limit.
    pub async fn simulate_then_send_with_signers_and_compute_unit_limit(
        &self,
        payer: &dyn Signer,
        signers: &[&dyn Signer],
        compute_unit_limit: u32,
        instructions: Vec<Instruction>,
    ) -> Result<Txid, RpcError> {
        self.send_capped(
            payer,
            signers,
            compute_unit_limit,
            instructions,
            SubmitOptions {
                simulate_first: true,
                ..SubmitOptions::new(self.rpc().commitment(), "simulate_then_send")
            },
        )
        .await
        .map(|sent| sent.txid)
    }

    /// Build, sign, and simulate a transaction with additional signers and an
    /// explicit compute unit limit.
    pub async fn simulate_instructions_with_signers_and_compute_unit_limit(
        &self,
        payer: &dyn Signer,
        signers: &[&dyn Signer],
        compute_unit_limit: u32,
        instructions: Vec<Instruction>,
    ) -> Result<SimulationResult, RpcError> {
        let (transaction, _last_valid) = self
            .build_signed_transaction(payer, signers, compute_unit_limit, &instructions)
            .await?;
        let mut result = self.simulate_wire(&transaction).await;
        if let Err(err) = &mut result {
            attach_failing_program(err, &instructions);
        }
        result
    }

    /// Send a transaction without waiting for confirmation.
    pub async fn send_instructions_async(
        &self,
        payer: &dyn Signer,
        instructions: Vec<Instruction>,
    ) -> Result<Txid, RpcError> {
        self.submit(
            payer,
            &[],
            default_compute_unit_limit(&instructions),
            &instructions,
            SubmitOptions {
                confirm: false,
                ..SubmitOptions::new(self.rpc().commitment(), "send_instructions_async")
            },
        )
        .await
        .map(|sent| sent.txid)
    }

    /// Send a transaction with additional signers without waiting for confirmation.
    pub async fn send_instructions_with_signers_async(
        &self,
        payer: &dyn Signer,
        instructions: Vec<Instruction>,
        signers: &[&dyn Signer],
    ) -> Result<Txid, RpcError> {
        self.submit(
            payer,
            signers,
            default_compute_unit_limit(&instructions),
            &instructions,
            SubmitOptions {
                confirm: false,
                ..SubmitOptions::new(
                    self.rpc().commitment(),
                    "send_instructions_with_signers_async",
                )
            },
        )
        .await
        .map(|sent| sent.txid)
    }

    /// Send the batch under a compute unit limit, and on budget exhaustion
    /// measure the real cost by simulation and resend once.
    async fn send_capped(
        &self,
        payer: &dyn Signer,
        signers: &[&dyn Signer],
        compute_unit_limit: u32,
        instructions: Vec<Instruction>,
        options: SubmitOptions,
    ) -> Result<SentTransaction, RpcError> {
        let mut attempted = None;
        let result = self
            .submit_reporting(
                payer,
                signers,
                compute_unit_limit,
                &instructions,
                options,
                &mut attempted,
            )
            .await;

        let Err(err) = &result else {
            return result;
        };
        if !err.is_compute_budget_exceeded() {
            return result;
        }

        // The resend signs a second, independently valid transaction: a
        // different compute unit limit and a fresh blockhash, so both can land.
        // Ask what became of the first signature before signing another.
        if let Some(attempted) = attempted {
            match self.rpc().get_signature_status(&attempted).await {
                // Unseen, or landed as a failure, which moved nothing.
                Ok(None) | Ok(Some(Err(_))) => {}
                Ok(Some(Ok(()))) => {
                    tracing::warn!(
                        %attempted,
                        "compute budget exceeded was reported for a transaction that landed; \
                         not resending"
                    );
                    return result;
                }
                Err(error) => {
                    tracing::warn!(
                        %attempted, %error,
                        "cannot confirm the failed transaction did not land; not resending"
                    );
                    return result;
                }
            }
        }

        let Some(measured) = self
            .measured_compute_unit_limit(payer, signers, &instructions)
            .await
        else {
            return result;
        };

        tracing::warn!(
            requested = compute_unit_limit,
            measured,
            "compute budget exceeded, resending with measured limit"
        );

        self.submit(payer, signers, measured, &instructions, options)
            .await
    }

    /// Simulate a signed wire transaction and return an execution failure as a
    /// simulated transaction error. Returns `None` if simulation passed or was
    /// unavailable.
    async fn simulation_rejection(&self, transaction: &WireTransaction) -> Option<RpcError> {
        let simulation = match self.simulate_wire(transaction).await {
            Ok(simulation) => simulation,
            Err(err) => {
                tracing::debug!(%err, "simulation unavailable, sending anyway");
                return None;
            }
        };

        let err = simulation.err?;
        let message = err.to_string();
        tracing::debug!(%message, "simulation failed, transaction not sent");
        Some(RpcError::Transaction {
            err: Some(err),
            program: None,
            message,
            simulated: true,
        })
    }

    /// Simulate at the compute ceiling and return consumed units plus headroom.
    async fn measured_compute_unit_limit(
        &self,
        payer: &dyn Signer,
        signers: &[&dyn Signer],
        instructions: &[Instruction],
    ) -> Option<u32> {
        let transaction = sign_transaction_with_config(
            payer,
            signers,
            transaction_config(MAX_COMPUTE_UNIT_LIMIT, self.priority_fee()),
            instructions,
            Hash::default(),
            self.tx_version(),
        )
        .ok()?;

        let simulation = self.simulate_wire(&transaction).await.ok()?;
        if simulation.err.is_some() {
            return None;
        }

        let consumed = simulation.units_consumed?;
        let limit = consumed
            .saturating_add(consumed * MEASURED_CU_HEADROOM_PERCENT / 100)
            .min(MAX_COMPUTE_UNIT_LIMIT as u64);
        Some(limit as u32)
    }

    /// Build, sign, and send one transaction, recording metrics under `options.operation`.
    async fn submit(
        &self,
        payer: &dyn Signer,
        signers: &[&dyn Signer],
        compute_unit_limit: u32,
        instructions: &[Instruction],
        options: SubmitOptions,
    ) -> Result<SentTransaction, RpcError> {
        self.submit_reporting(
            payer,
            signers,
            compute_unit_limit,
            instructions,
            options,
            &mut None,
        )
        .await
    }

    /// Build, sign, and send one transaction, recording its wire txid in `attempted`.
    async fn submit_reporting(
        &self,
        payer: &dyn Signer,
        signers: &[&dyn Signer],
        compute_unit_limit: u32,
        instructions: &[Instruction],
        options: SubmitOptions,
        attempted: &mut Option<Txid>,
    ) -> Result<SentTransaction, RpcError> {
        #[cfg(not(feature = "metrics"))]
        let _ = options.operation;
        #[cfg(feature = "metrics")]
        let timer = self.metrics.as_ref().map(|m| m.start_operation());

        let mut result = async {
            let (transaction, last_valid) = self
                .build_signed_transaction(payer, signers, compute_unit_limit, instructions)
                .await?;
            *attempted = transaction.txid().ok();

            if options.simulate_first {
                if let Some(rejection) = self.simulation_rejection(&transaction).await {
                    return Err(rejection);
                }
            }

            let txid = self.send_wire(&transaction, last_valid, options).await?;

            Ok(SentTransaction { txid, last_valid })
        }
        .await;

        if let Err(err) = &mut result {
            attach_failing_program(err, instructions);
        }

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            match &result {
                Ok(_) => {
                    metrics.record_transaction_success();
                    if let Some(timer) = &timer {
                        if options.confirm {
                            metrics.record_transaction_confirmation("confirmed", timer);
                        }
                        metrics.record_operation(options.operation, "success", timer);
                    }
                }
                Err(_) => {
                    metrics.record_transaction_error();
                    if let Some(timer) = &timer {
                        if options.confirm {
                            metrics.record_transaction_confirmation("error", timer);
                        }
                        metrics.record_operation(options.operation, "error", timer);
                    }
                }
            }
        }

        result
    }

    /// Sign instructions against the latest blockhash using this client's `tx_version` and `priority_fee`.
    async fn build_signed_transaction(
        &self,
        payer: &dyn Signer,
        signers: &[&dyn Signer],
        compute_unit_limit: u32,
        instructions: &[Instruction],
    ) -> Result<(WireTransaction, BlockHeight), RpcError> {
        let blockhash = self.rpc().get_latest_blockhash().await?;
        let config = transaction_config(compute_unit_limit, self.priority_fee());
        let transaction = sign_transaction_with_config(
            payer,
            signers,
            config,
            instructions,
            blockhash.hash,
            self.tx_version(),
        )?;
        Ok((transaction, blockhash.last_valid))
    }

    /// Dispatch simulation onto the V1 or V2 RPC method.
    async fn simulate_wire(
        &self,
        transaction: &WireTransaction,
    ) -> Result<SimulationResult, RpcError> {
        match transaction {
            WireTransaction::LegacyOrV1(tx) => self.rpc().simulate_transaction(tx).await,
            WireTransaction::V2(_) => self.rpc().simulate_wire_transaction(transaction).await,
        }
    }

    /// Dispatch submission onto the V1 or V2 RPC method.
    async fn send_wire(
        &self,
        transaction: &WireTransaction,
        last_valid: BlockHeight,
        options: SubmitOptions,
    ) -> Result<Txid, RpcError> {
        match (transaction, options.confirm) {
            (WireTransaction::LegacyOrV1(tx), true) => {
                self.rpc()
                    .send_and_confirm_transaction(
                        tx,
                        last_valid,
                        options.commitment,
                        options.skip_preflight,
                    )
                    .await
            }
            (WireTransaction::LegacyOrV1(tx), false) => self.rpc().send_transaction(tx).await,
            (WireTransaction::V2(_), true) => {
                self.rpc()
                    .send_and_confirm_wire_transaction(
                        transaction,
                        last_valid,
                        options.commitment,
                        options.skip_preflight,
                    )
                    .await
            }
            (WireTransaction::V2(_), false) => self.rpc().send_wire_transaction(transaction).await,
        }
    }
}

/// Return whether this signer set and version mode emit a V2 transaction.
fn should_use_v2(
    payer: &dyn Signer,
    extra_signers: &[&dyn Signer],
    version: TxVersion,
) -> bool {
    match version {
        TxVersion::V2 => true,
        TxVersion::Auto => {
            payer.scheme() != SignatureScheme::Ed25519.as_u8()
                || extra_signers
                    .iter()
                    .any(|signer| signer.scheme() != SignatureScheme::Ed25519.as_u8())
        }
    }
}

/// Maximum serialized wire size for a transaction signed by `payer` and `extra_signers`.
pub fn max_wire_size_for_signers(
    payer: &dyn Signer,
    extra_signers: &[&dyn Signer],
    version: TxVersion,
) -> usize {
    if should_use_v2(payer, extra_signers, version) {
        MAX_V2_TRANSACTION_SIZE
    } else {
        MAX_TRANSACTION_SIZE
    }
}

/// Wire size of a signed [`WireTransaction`].
pub fn tx_wire_size(transaction: &WireTransaction) -> Result<usize, RpcError> {
    transaction
        .len()
        .map_err(|err| RpcError::Internal(format!("measure transaction: {err}")))
}

/// Sign instructions into a V1 or V2 [`WireTransaction`], deduplicating repeated signers.
pub fn sign_transaction(
    payer: &dyn Signer,
    signers: &[&dyn Signer],
    compute_unit_limit: u32,
    instructions: &[Instruction],
    blockhash: Hash,
    version: TxVersion,
) -> Result<WireTransaction, RpcError> {
    sign_transaction_with_config(
        payer,
        signers,
        transaction_config(compute_unit_limit, None),
        instructions,
        blockhash,
        version,
    )
}

/// Sign instructions into a V1 or V2 [`WireTransaction`] with an explicit native
/// `v1::Message` [`TransactionConfig`].
pub fn sign_transaction_with_config(
    payer: &dyn Signer,
    signers: &[&dyn Signer],
    config: TransactionConfig,
    instructions: &[Instruction],
    blockhash: Hash,
    version: TxVersion,
) -> Result<WireTransaction, RpcError> {
    let payer_pubkey: SolanaPubkey = payer.address().into();

    let mut all_signers: Vec<&dyn Signer> = Vec::with_capacity(signers.len() + 1);
    all_signers.push(payer);
    for signer in signers {
        if all_signers
            .iter()
            .any(|existing| existing.address() == signer.address())
        {
            continue;
        }
        all_signers.push(*signer);
    }

    let message = Message::try_compile_with_config(&payer_pubkey, instructions, blockhash, config)
        .map_err(|err| RpcError::Internal(format!("compile transaction: {err}")))?;

    if should_use_v2(payer, signers, version) {
        let transaction = V2Transaction::try_new(message, &all_signers)
            .map_err(|err| RpcError::Internal(format!("sign v2 transaction: {err}")))?;
        return Ok(WireTransaction::V2(transaction));
    }

    let solana_signers: Vec<TypedEd25519SolanaSigner<'_>> = all_signers
        .into_iter()
        .map(TypedEd25519SolanaSigner)
        .collect();
    let transaction =
        VersionedTransaction::try_new(VersionedMessage::V1(message), &solana_signers)
            .map_err(|err| RpcError::Internal(format!("sign transaction: {err}")))?;
    let wire = WireTransaction::LegacyOrV1(transaction);

    // The in-memory test chain accepts any size, so the V1 cap is enforced here.
    let len = tx_wire_size(&wire)?;
    if len > MAX_TRANSACTION_SIZE {
        return Err(RpcError::Internal(format!(
            "transaction is {len} bytes, over the {MAX_TRANSACTION_SIZE} byte limit"
        )));
    }

    Ok(wire)
}

/// Build the native `v1::Message` config with compute budget, loaded account cap,
/// and optional priority fee.
fn transaction_config(compute_unit_limit: u32, priority_fee: Option<u64>) -> TransactionConfig {
    let config = TransactionConfig::empty()
        .with_compute_unit_limit(compute_unit_limit)
        .with_loaded_accounts_data_size_limit(MAX_LOADED_ACCOUNTS_DATA_SIZE);
    match priority_fee {
        Some(fee) => config.with_priority_fee(fee),
        None => config,
    }
}

/// Populate `RpcError::Transaction::program` from the submitted instruction list
/// when the RPC reported an `InstructionError(idx, _)`.
fn attach_failing_program(err: &mut RpcError, instructions: &[Instruction]) {
    if let RpcError::Transaction {
        err: Some(tape_rpc::TransactionError::InstructionError(idx, _)),
        program,
        ..
    } = err
    {
        if program.is_none() {
            *program = instructions
                .get(usize::from(*idx))
                .map(|ix| ix.program_id.into());
        }
    }
}

/// Default compute unit budget for sends that do not specify one.
fn default_compute_unit_limit(instructions: &[Instruction]) -> u32 {
    let count = u32::try_from(instructions.len()).unwrap_or(u32::MAX);
    DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT
        .saturating_mul(count)
        .min(MAX_COMPUTE_UNIT_LIMIT)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::str::FromStr;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::*;
    use async_trait::async_trait;
    use rpc_litesvm::LiteSvmRpc;
    use solana_account::Account;
    use solana_client::nonblocking::rpc_client::RpcClient as SolanaRpcClient;
    use solana_keypair::Keypair as SolanaKeypair;
    use solana_pubkey::Pubkey;
    use solana_system_interface::instruction as system_instruction;
    use solana_transaction_status::EncodedConfirmedTransactionWithStatusMeta;
    use tape_crypto::address::Address;
    use tape_crypto::ed25519::Keypair;
    use tape_crypto::ml_dsa::Keypair as MlDsa44Keypair;
    use tape_replay::wire::Block;
    use tape_rpc::{InstructionError, LatestBlockhash, TransactionError};
    use tape_rpc_solana::RpcConfig;
    use tape_tx_v2::SignatureScheme as WireSignatureScheme;

    const LOCAL_VALIDATOR: &str = "http://127.0.0.1:8899";
    const MEMO_PROGRAM: &str = "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr";

    fn memo(len: usize) -> Instruction {
        Instruction {
            program_id: Pubkey::from_str(MEMO_PROGRAM).expect("memo program id"),
            accounts: Vec::new(),
            data: vec![b'a'; len],
        }
    }

    fn new_ed25519_keypair() -> Keypair {
        Keypair::from_keypair_bytes(SolanaKeypair::new().to_bytes()).expect("ed25519 keypair")
    }

    #[derive(Clone, Debug)]
    struct RecordedSend {
        commitment: CommitmentLevel,
        skip_preflight: bool,
        last_valid: BlockHeight,
        is_v2: bool,
        wire: WireTransaction,
    }

    #[derive(Default)]
    struct MockRpcState {
        last_valid: BlockHeight,
        v1_simulate_calls: usize,
        v2_simulate_calls: usize,
        v1_send_calls: usize,
        v2_send_calls: usize,
        simulate_results: VecDeque<Result<SimulationResult, RpcError>>,
        send_results: VecDeque<Result<(), RpcError>>,
        recorded_sends: Vec<RecordedSend>,
    }

    #[derive(Clone)]
    struct MockWireRpc {
        state: Arc<Mutex<MockRpcState>>,
    }

    impl MockWireRpc {
        fn new(last_valid: u64) -> Self {
            Self {
                state: Arc::new(Mutex::new(MockRpcState {
                    last_valid: BlockHeight(last_valid),
                    ..MockRpcState::default()
                })),
            }
        }

        fn push_simulate(&self, result: Result<SimulationResult, RpcError>) {
            self.state
                .lock()
                .expect("lock")
                .simulate_results
                .push_back(result);
        }

        fn push_send_result(&self, result: Result<(), RpcError>) {
            self.state
                .lock()
                .expect("lock")
                .send_results
                .push_back(result);
        }

        fn v1_simulate_calls(&self) -> usize {
            self.state.lock().expect("lock").v1_simulate_calls
        }

        fn v2_simulate_calls(&self) -> usize {
            self.state.lock().expect("lock").v2_simulate_calls
        }

        fn v1_send_calls(&self) -> usize {
            self.state.lock().expect("lock").v1_send_calls
        }

        fn v2_send_calls(&self) -> usize {
            self.state.lock().expect("lock").v2_send_calls
        }

        fn recorded_sends(&self) -> Vec<RecordedSend> {
            self.state.lock().expect("lock").recorded_sends.clone()
        }
    }

    #[async_trait]
    impl Rpc for MockWireRpc {
        fn commitment(&self) -> CommitmentLevel {
            CommitmentLevel::Confirmed
        }

        async fn get_slot(&self) -> Result<u64, RpcError> {
            Ok(1)
        }

        async fn get_finalized_slot(&self) -> Result<u64, RpcError> {
            Ok(1)
        }

        async fn get_confirmed_slot(&self) -> Result<u64, RpcError> {
            Ok(1)
        }

        async fn get_latest_blockhash(&self) -> Result<LatestBlockhash, RpcError> {
            let last_valid = self.state.lock().expect("lock").last_valid;
            Ok(LatestBlockhash {
                hash: Hash::new_unique(),
                last_valid,
            })
        }

        async fn get_genesis_hash(&self) -> Result<Hash, RpcError> {
            Ok(Hash::default())
        }

        async fn get_block(&self, _slot: u64) -> Result<Block, RpcError> {
            Err(RpcError::BlockNotAvailable)
        }

        async fn get_blocks(&self, _start: u64, _end: u64) -> Result<Vec<u64>, RpcError> {
            Ok(Vec::new())
        }

        async fn get_first_available_block(&self) -> Result<u64, RpcError> {
            Ok(0)
        }

        async fn get_transaction(
            &self,
            txid: &Txid,
        ) -> Result<EncodedConfirmedTransactionWithStatusMeta, RpcError> {
            Err(RpcError::TransactionNotFound(*txid))
        }

        async fn get_block_height(&self) -> Result<u64, RpcError> {
            Ok(1)
        }

        async fn get_account(&self, pubkey: &Address) -> Result<Account, RpcError> {
            Err(RpcError::AccountNotFound(*pubkey))
        }

        async fn get_account_with_commitment(
            &self,
            pubkey: &Address,
            _commitment: CommitmentLevel,
            _min_slot: Option<u64>,
        ) -> Result<Account, RpcError> {
            Err(RpcError::AccountNotFound(*pubkey))
        }

        async fn get_multiple_accounts(
            &self,
            pubkeys: &[Address],
        ) -> Result<Vec<Option<Account>>, RpcError> {
            Ok(vec![None; pubkeys.len()])
        }

        async fn send_transaction(
            &self,
            transaction: &VersionedTransaction,
        ) -> Result<Txid, RpcError> {
            let last_valid = self.state.lock().expect("lock").last_valid;
            self.send_and_confirm_transaction(transaction, last_valid, self.commitment(), true)
                .await
        }

        async fn simulate_transaction(
            &self,
            _transaction: &VersionedTransaction,
        ) -> Result<SimulationResult, RpcError> {
            let mut state = self.state.lock().expect("lock");
            state.v1_simulate_calls += 1;
            state
                .simulate_results
                .pop_front()
                .unwrap_or(Ok(SimulationResult {
                    err: None,
                    units_consumed: Some(10_000),
                }))
        }

        async fn send_and_confirm_transaction(
            &self,
            transaction: &VersionedTransaction,
            last_valid: BlockHeight,
            commitment: CommitmentLevel,
            skip_preflight: bool,
        ) -> Result<Txid, RpcError> {
            let mut state = self.state.lock().expect("lock");
            state.v1_send_calls += 1;
            let wire = WireTransaction::LegacyOrV1(transaction.clone());
            let txid = wire.txid().expect("v1 txid");
            state.recorded_sends.push(RecordedSend {
                commitment,
                skip_preflight,
                last_valid,
                is_v2: false,
                wire,
            });
            if let Some(res) = state.send_results.pop_front() {
                res?;
            }
            Ok(txid)
        }

        async fn send_wire_transaction(
            &self,
            transaction: &WireTransaction,
        ) -> Result<Txid, RpcError> {
            let last_valid = self.state.lock().expect("lock").last_valid;
            self.send_and_confirm_wire_transaction(transaction, last_valid, self.commitment(), true)
                .await
        }

        async fn simulate_wire_transaction(
            &self,
            transaction: &WireTransaction,
        ) -> Result<SimulationResult, RpcError> {
            assert!(transaction.is_v2(), "expected V2 wire transaction");
            let mut state = self.state.lock().expect("lock");
            state.v2_simulate_calls += 1;
            state
                .simulate_results
                .pop_front()
                .unwrap_or(Ok(SimulationResult {
                    err: None,
                    units_consumed: Some(25_000),
                }))
        }

        async fn send_and_confirm_wire_transaction(
            &self,
            transaction: &WireTransaction,
            last_valid: BlockHeight,
            commitment: CommitmentLevel,
            skip_preflight: bool,
        ) -> Result<Txid, RpcError> {
            assert!(transaction.is_v2(), "expected V2 wire transaction");
            let mut state = self.state.lock().expect("lock");
            state.v2_send_calls += 1;
            let txid = transaction.txid().expect("v2 txid");
            state.recorded_sends.push(RecordedSend {
                commitment,
                skip_preflight,
                last_valid,
                is_v2: true,
                wire: transaction.clone(),
            });
            if let Some(res) = state.send_results.pop_front() {
                res?;
            }
            Ok(txid)
        }

        async fn get_signature_status(
            &self,
            _txid: &Txid,
        ) -> Result<Option<Result<(), TransactionError>>, RpcError> {
            Ok(None)
        }

        async fn wait_for_signature(
            &self,
            _sent: &SentTransaction,
        ) -> Result<Result<(), TransactionError>, RpcError> {
            Ok(Ok(()))
        }
    }

    // A processed send returns the last valid block height it signed with.
    #[tokio::test]
    async fn sent_height() {
        let solana_payer = SolanaKeypair::new();
        let rpc = LiteSvmRpc::new();
        rpc.airdrop(&solana_payer.pubkey(), 1_000_000_000)
            .expect("airdrop");
        let client = RpcClient::from_rpc(rpc);
        let payer = Keypair::from_keypair_bytes(solana_payer.to_bytes()).expect("convert payer");
        let recipient = Pubkey::new_unique();
        let transfer = system_instruction::transfer(&payer.pubkey().into(), &recipient, 1_000_000);
        let blockhash = client.rpc().get_latest_blockhash().await.expect("blockhash");

        let sent = client
            .send_instructions_with_signers_and_compute_unit_limit(
                &payer,
                MAX_COMPUTE_UNIT_LIMIT,
                vec![transfer],
                &[],
                CommitmentLevel::Processed,
                true,
            )
            .await
            .expect("transfer lands");

        assert_eq!(sent.last_valid, blockhash.last_valid);
    }

    // Repeated signers are deduplicated and produce one signature per unique key.
    #[test]
    fn repeated_signers() {
        let payer = new_ed25519_keypair();
        let other = new_ed25519_keypair();
        for source in [&payer, &other] {
            let instruction =
                system_instruction::transfer(&source.pubkey().into(), &Pubkey::new_unique(), 1);
            let wire = sign_transaction(
                &payer,
                &[&payer, source, source],
                MAX_COMPUTE_UNIT_LIMIT,
                &[instruction],
                Hash::default(),
                TxVersion::Auto,
            )
            .expect("sign with repeated keys");

            let transaction = wire.as_versioned().expect("v1 transaction");
            let expected = if source.pubkey() == payer.pubkey() {
                1
            } else {
                2
            };
            assert_eq!(transaction.signatures.len(), expected);
            transaction
                .verify_and_hash_message()
                .expect("valid signatures");
        }
    }

    // Sign with no size check so a real validator can reject an oversized payload.
    fn sign_unchecked(
        payer: &Keypair,
        instruction: Instruction,
        blockhash: Hash,
    ) -> VersionedTransaction {
        let message = Message::try_compile_with_config(
            &payer.pubkey().into(),
            &[instruction],
            blockhash,
            transaction_config(MAX_COMPUTE_UNIT_LIMIT, None),
        )
        .expect("compile");
        VersionedTransaction::try_new(
            VersionedMessage::V1(message),
            &[TypedEd25519SolanaSigner(payer)],
        )
        .expect("sign")
    }

    // A V1 transaction at the size ceiling lands on a local validator and one byte over is refused.
    #[tokio::test]
    #[ignore] // Requires solana-test-validator on 127.0.0.1:8899
    async fn v1_size_boundary() {
        let client = RpcClient::new(RpcConfig {
            endpoints: vec![LOCAL_VALIDATOR.to_string()],
            ..RpcConfig::default()
        })
        .expect("client");

        let solana_payer = SolanaKeypair::new();
        let payer = Keypair::from_keypair_bytes(solana_payer.to_bytes()).expect("convert payer");
        let payer_pubkey: Pubkey = payer.pubkey().into();

        let faucet = SolanaRpcClient::new(LOCAL_VALIDATOR.to_string());
        faucet
            .request_airdrop(&payer_pubkey, 1_000_000_000)
            .await
            .expect("airdrop");
        while faucet.get_balance(&payer_pubkey).await.expect("balance") == 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }

        let empty = tx_wire_size(&WireTransaction::from(sign_unchecked(
            &payer,
            memo(0),
            Hash::default(),
        )))
        .expect("measure");
        let largest = MAX_TRANSACTION_SIZE - empty;

        let fits = sign_transaction(
            &payer,
            &[],
            MAX_COMPUTE_UNIT_LIMIT,
            &[memo(largest)],
            Hash::default(),
            TxVersion::Auto,
        )
        .expect("sign largest");
        assert_eq!(tx_wire_size(&fits).expect("measure"), MAX_TRANSACTION_SIZE);

        client
            .send_instructions_with_compute_unit_limit(
                &payer,
                MAX_COMPUTE_UNIT_LIMIT,
                vec![memo(largest)],
            )
            .await
            .expect("a full-size v1 transaction should land");

        let blockhash = client.rpc().get_latest_blockhash().await.expect("blockhash");
        let oversized = sign_unchecked(&payer, memo(largest + 1), blockhash.hash);
        assert_eq!(
            tx_wire_size(&WireTransaction::from(oversized.clone())).expect("measure"),
            MAX_TRANSACTION_SIZE + 1
        );
        let refused = client
            .rpc()
            .send_transaction(&oversized)
            .await
            .expect_err("validator accepted an oversized transaction");
        assert!(
            refused.to_string().contains("too large"),
            "refused for another reason: {refused}"
        );
    }

    #[tokio::test]
    #[ignore] // Requires actual RPC endpoint
    async fn test_send_instructions() {
        let config = RpcConfig::default();
        let client = RpcClient::new(config).unwrap();

        let solana_payer = SolanaKeypair::new();
        let payer = Keypair::from_keypair_bytes(solana_payer.to_bytes()).expect("convert payer");
        let to = Pubkey::new_unique();
        let payer_pubkey = payer.pubkey().into();

        let instruction = system_instruction::transfer(&payer_pubkey, &to, 1000);

        let result = client.send_instructions(&payer, vec![instruction]).await;
        assert!(result.is_err());
    }

    // All Ed25519 signers under Auto emit a V1 transaction capped at MAX_TRANSACTION_SIZE.
    #[test]
    fn dispatch_all_ed25519_auto_emits_v1() {
        let payer = new_ed25519_keypair();
        let cosigner = new_ed25519_keypair();
        let recipient = Pubkey::new_unique();

        assert_eq!(
            max_wire_size_for_signers(&payer, &[], TxVersion::Auto),
            MAX_TRANSACTION_SIZE
        );
        assert_eq!(
            max_wire_size_for_signers(&payer, &[&cosigner], TxVersion::Auto),
            MAX_TRANSACTION_SIZE
        );

        let ix = system_instruction::transfer(&cosigner.address().into(), &recipient, 1_000);
        let wire = sign_transaction(
            &payer,
            &[&cosigner, &cosigner],
            MAX_COMPUTE_UNIT_LIMIT,
            &[ix],
            Hash::new_unique(),
            TxVersion::Auto,
        )
        .expect("sign ed25519 auto tx");

        assert!(matches!(wire, WireTransaction::LegacyOrV1(_)));
        assert!(!wire.is_v2());
        let v1 = wire.as_versioned().expect("v1 transaction");
        assert_eq!(v1.signatures.len(), 2);
        v1.verify_and_hash_message().expect("valid v1 signatures");
        assert_eq!(
            tx_wire_size(&wire).expect("tx_wire_size"),
            wire.to_bytes().expect("wire bytes").len()
        );

        let err = sign_transaction(
            &payer,
            &[],
            MAX_COMPUTE_UNIT_LIMIT,
            &[memo(MAX_TRANSACTION_SIZE)],
            Hash::new_unique(),
            TxVersion::Auto,
        )
        .expect_err("v1 must reject oversized payload");
        assert!(err.to_string().contains("byte limit"));
    }

    // Any ML-DSA-44 signer (payer or extra signer) under Auto emits a V2 transaction.
    #[test]
    fn dispatch_any_ml_dsa_44_auto_emits_v2() {
        let pq_payer = MlDsa44Keypair::new().expect("ml-dsa-44 payer");
        let ed_payer = new_ed25519_keypair();
        let pq_extra = MlDsa44Keypair::new().expect("ml-dsa-44 extra signer");
        let recipient = Pubkey::new_unique();

        assert_eq!(
            max_wire_size_for_signers(&pq_payer, &[], TxVersion::Auto),
            MAX_V2_TRANSACTION_SIZE
        );
        let ix1 = system_instruction::transfer(&pq_payer.address().into(), &recipient, 1_000);
        let wire1 = sign_transaction(
            &pq_payer,
            &[&pq_payer],
            MAX_COMPUTE_UNIT_LIMIT,
            &[ix1],
            Hash::new_unique(),
            TxVersion::Auto,
        )
        .expect("sign ml-dsa-44 payer auto");
        assert!(matches!(wire1, WireTransaction::V2(_)));
        let v2_single = wire1.as_v2().expect("v2");
        assert_eq!(v2_single.signatures.len(), 1);
        assert_eq!(
            v2_single.signatures[0].scheme(),
            WireSignatureScheme::MlDsa44
        );
        v2_single.verify().expect("verify v2");
        assert!(wire1.txid().expect("txid").v2_hash().is_some());
        assert_eq!(
            tx_wire_size(&wire1).expect("wire size"),
            wire1.to_bytes().expect("wire bytes").len()
        );

        assert_eq!(
            max_wire_size_for_signers(&ed_payer, &[&pq_extra], TxVersion::Auto),
            MAX_V2_TRANSACTION_SIZE
        );
        let ix2 = system_instruction::transfer(&pq_extra.address().into(), &recipient, 1_000);
        let wire2 = sign_transaction(
            &ed_payer,
            &[&pq_extra],
            MAX_COMPUTE_UNIT_LIMIT,
            &[ix2],
            Hash::new_unique(),
            TxVersion::Auto,
        )
        .expect("sign ed payer + ml-dsa-44 extra auto");
        assert!(matches!(wire2, WireTransaction::V2(_)));
        let v2 = wire2.as_v2().expect("v2");
        assert_eq!(v2.signatures.len(), 2);
        assert_eq!(v2.signatures[0].scheme(), WireSignatureScheme::Ed25519);
        assert_eq!(v2.signatures[1].scheme(), WireSignatureScheme::MlDsa44);
        v2.verify().expect("verify ed payer + pq extra v2");

        let large_wire = sign_transaction(
            &pq_payer,
            &[],
            MAX_COMPUTE_UNIT_LIMIT,
            &[memo(2_000)],
            Hash::new_unique(),
            TxVersion::Auto,
        )
        .expect("v2 accepts transaction larger than v1 cap");
        let large_len = tx_wire_size(&large_wire).expect("measure large v2");
        assert!(large_len > MAX_TRANSACTION_SIZE);
        assert!(large_len <= MAX_V2_TRANSACTION_SIZE);
    }

    // Ed25519 signers under TxVersion::V2 emit a verifiable V2 transaction.
    #[test]
    fn dispatch_ed25519_v2_emits_v2() {
        let payer = new_ed25519_keypair();
        let recipient = Pubkey::new_unique();

        assert_eq!(
            max_wire_size_for_signers(&payer, &[], TxVersion::V2),
            MAX_V2_TRANSACTION_SIZE
        );

        let ix = system_instruction::transfer(&payer.address().into(), &recipient, 1_000);
        let wire = sign_transaction(
            &payer,
            &[],
            MAX_COMPUTE_UNIT_LIMIT,
            &[ix],
            Hash::new_unique(),
            TxVersion::V2,
        )
        .expect("sign ed25519 v2");

        assert!(matches!(wire, WireTransaction::V2(_)));
        let v2 = wire.as_v2().expect("v2");
        assert_eq!(v2.signatures.len(), 1);
        assert_eq!(v2.signatures[0].scheme(), WireSignatureScheme::Ed25519);
        v2.verify().expect("verify ed25519-in-v2");

        let large = sign_transaction(
            &payer,
            &[],
            MAX_COMPUTE_UNIT_LIMIT,
            &[memo(5_000)],
            Hash::new_unique(),
            TxVersion::V2,
        )
        .expect("v2 accepts payload larger than v1 cap");
        let large_len = tx_wire_size(&large).expect("measure");
        assert!(large_len > MAX_TRANSACTION_SIZE);
        assert!(large_len <= MAX_V2_TRANSACTION_SIZE);
        large.as_v2().expect("v2").verify().expect("verify large");
    }

    // Mixed ML-DSA-44 payer + Ed25519 signer under Auto deduplicates and self-verifies.
    #[test]
    fn dispatch_mixed_ml_dsa_44_payer_ed25519_signer_auto() {
        let pq_payer = MlDsa44Keypair::new().expect("ml-dsa-44 payer");
        let ed_signer = new_ed25519_keypair();
        let recipient = Pubkey::new_unique();

        let ix = system_instruction::transfer(&ed_signer.address().into(), &recipient, 42);
        let wire = sign_transaction(
            &pq_payer,
            &[&pq_payer, &ed_signer, &ed_signer],
            MAX_COMPUTE_UNIT_LIMIT,
            &[ix],
            Hash::new_unique(),
            TxVersion::Auto,
        )
        .expect("sign mixed auto");

        assert!(matches!(wire, WireTransaction::V2(_)));
        let v2 = wire.as_v2().expect("v2");
        assert_eq!(v2.signatures.len(), 2);
        assert_eq!(v2.signatures[0].scheme(), WireSignatureScheme::MlDsa44);
        assert_eq!(v2.signatures[1].scheme(), WireSignatureScheme::Ed25519);
        v2.verify().expect("verify mixed v2");

        let encoded = wire.to_base64().expect("base64");
        let decoded =
            WireTransaction::decode_base64(&encoded, MAX_V2_TRANSACTION_SIZE).expect("decode");
        decoded
            .as_v2()
            .expect("decoded v2")
            .verify()
            .expect("verify decoded");
    }

    // Priority fees are encoded in the native v1::Message TransactionConfig without extra instructions.
    #[test]
    fn priority_fee_uses_native_v1_transaction_config() {
        let ed_payer = new_ed25519_keypair();
        let pq_payer = MlDsa44Keypair::new().expect("ml-dsa-44 payer");
        let config = transaction_config(200_000, Some(7_500));

        let v1_wire = sign_transaction_with_config(
            &ed_payer,
            &[],
            config,
            &[memo(4)],
            Hash::new_unique(),
            TxVersion::Auto,
        )
        .expect("sign v1 with priority fee");
        let v1_tx = v1_wire.as_versioned().expect("v1 tx");
        assert_eq!(v1_tx.message.instructions().len(), 1);
        match &v1_tx.message {
            VersionedMessage::V1(msg) => {
                assert_eq!(msg.config.priority_fee, Some(7_500));
                assert_eq!(msg.config.compute_unit_limit, Some(200_000));
            }
            other => panic!("expected V1 message, got {other:?}"),
        }

        let v2_wire = sign_transaction_with_config(
            &pq_payer,
            &[],
            config,
            &[memo(4)],
            Hash::new_unique(),
            TxVersion::Auto,
        )
        .expect("sign v2 with priority fee");
        let v2_tx = v2_wire.as_v2().expect("v2 tx");
        assert_eq!(v2_tx.message.instructions.len(), 1);
        assert_eq!(v2_tx.message.config.priority_fee, Some(7_500));
        assert_eq!(v2_tx.message.config.compute_unit_limit, Some(200_000));
        v2_tx.verify().expect("verify v2 with priority fee");
    }

    // Failed pre-send simulation rejects without sending for both V1 and V2.
    #[tokio::test]
    async fn simulate_then_send_rejects_failed_simulation_v1_and_v2() {
        let ed_payer = new_ed25519_keypair();
        let pq_payer = MlDsa44Keypair::new().expect("ml-dsa-44 payer");
        let sim_err = TransactionError::InstructionError(0, InstructionError::Custom(0x52));

        // V1 path (Ed25519 + Auto)
        let rpc_v1 = MockWireRpc::new(500);
        rpc_v1.push_simulate(Ok(SimulationResult {
            err: Some(sim_err.clone()),
            units_consumed: Some(12_345),
        }));
        let client_v1 = RpcClient::from_rpc(rpc_v1.clone());

        let err = client_v1
            .simulate_then_send_with_signers_and_compute_unit_limit(
                &ed_payer,
                &[],
                200_000,
                vec![memo(8)],
            )
            .await
            .expect_err("failed v1 simulation must reject");
        assert!(matches!(
            err,
            RpcError::Transaction {
                simulated: true,
                err: Some(_),
                ..
            }
        ));
        assert_eq!(rpc_v1.v1_simulate_calls(), 1);
        assert_eq!(rpc_v1.v2_simulate_calls(), 0);
        assert_eq!(rpc_v1.v1_send_calls(), 0);
        assert_eq!(rpc_v1.v2_send_calls(), 0);

        rpc_v1.push_simulate(Ok(SimulationResult {
            err: None,
            units_consumed: Some(5_000),
        }));
        let txid = client_v1
            .simulate_then_send_with_compute_unit_limit(&ed_payer, 200_000, vec![memo(8)])
            .await
            .expect("passing v1 simulation sends");
        assert!(txid.v2_hash().is_none());
        assert_eq!(rpc_v1.v1_simulate_calls(), 2);
        assert_eq!(rpc_v1.v1_send_calls(), 1);
        assert_eq!(rpc_v1.v2_send_calls(), 0);

        // V2 path (ML-DSA-44 + Auto)
        let rpc_v2 = MockWireRpc::new(600);
        rpc_v2.push_simulate(Ok(SimulationResult {
            err: Some(sim_err.clone()),
            units_consumed: Some(20_000),
        }));
        let client_v2 = RpcClient::from_rpc(rpc_v2.clone());

        let err = client_v2
            .simulate_then_send_with_signers_and_compute_unit_limit(
                &pq_payer,
                &[],
                200_000,
                vec![memo(8)],
            )
            .await
            .expect_err("failed v2 simulation must reject");
        assert!(matches!(
            err,
            RpcError::Transaction {
                simulated: true,
                err: Some(_),
                ..
            }
        ));
        assert_eq!(rpc_v2.v1_simulate_calls(), 0);
        assert_eq!(rpc_v2.v2_simulate_calls(), 1);
        assert_eq!(rpc_v2.v1_send_calls(), 0);
        assert_eq!(rpc_v2.v2_send_calls(), 0);

        rpc_v2.push_simulate(Ok(SimulationResult {
            err: None,
            units_consumed: Some(15_000),
        }));
        let v2_txid = client_v2
            .simulate_then_send_with_compute_unit_limit(&pq_payer, 200_000, vec![memo(8)])
            .await
            .expect("passing v2 simulation sends");
        assert!(v2_txid.v2_hash().is_some());
        assert_eq!(rpc_v2.v2_simulate_calls(), 2);
        assert_eq!(rpc_v2.v2_send_calls(), 1);
        assert_eq!(rpc_v2.v1_send_calls(), 0);

        // V2 path via Ed25519 + TxVersion::V2
        let rpc_force_v2 = MockWireRpc::new(700);
        rpc_force_v2.push_simulate(Ok(SimulationResult {
            err: Some(sim_err),
            units_consumed: Some(9_000),
        }));
        let client_force_v2 =
            RpcClient::from_rpc(rpc_force_v2.clone()).with_tx_version(TxVersion::V2);
        let err = client_force_v2
            .simulate_then_send_with_compute_unit_limit(&ed_payer, 200_000, vec![memo(8)])
            .await
            .expect_err("failed forced-v2 simulation must reject");
        assert!(matches!(
            err,
            RpcError::Transaction {
                simulated: true,
                err: Some(_),
                ..
            }
        ));
        assert_eq!(rpc_force_v2.v2_simulate_calls(), 1);
        assert_eq!(rpc_force_v2.v2_send_calls(), 0);
        assert_eq!(rpc_force_v2.v1_send_calls(), 0);
    }

    // send_instructions_with_signers_and_compute_unit_limit returns SentTransaction for V1 and V2.
    #[tokio::test]
    async fn send_returns_sent_transaction_v1_and_v2() {
        let ed_payer = new_ed25519_keypair();
        let ed_extra = new_ed25519_keypair();
        let pq_payer = MlDsa44Keypair::new().expect("ml-dsa-44 payer");
        let recipient = Pubkey::new_unique();

        // V1 on LiteSvmRpc
        let solana_payer = SolanaKeypair::new();
        let litesvm = LiteSvmRpc::new();
        litesvm
            .airdrop(&solana_payer.pubkey(), 1_000_000_000)
            .expect("airdrop");
        let litesvm_client = RpcClient::from_rpc(litesvm);
        let funded_payer =
            Keypair::from_keypair_bytes(solana_payer.to_bytes()).expect("convert payer");
        let expected_bh = litesvm_client
            .rpc()
            .get_latest_blockhash()
            .await
            .expect("blockhash");
        let transfer =
            system_instruction::transfer(&funded_payer.address().into(), &recipient, 1_000_000);
        let sent_litesvm = litesvm_client
            .send_instructions_with_signers_and_compute_unit_limit(
                &funded_payer,
                MAX_COMPUTE_UNIT_LIMIT,
                vec![transfer],
                &[],
                CommitmentLevel::Processed,
                true,
            )
            .await
            .expect("v1 send lands on litesvm");
        assert_eq!(sent_litesvm.last_valid, expected_bh.last_valid);
        assert!(sent_litesvm.txid.v2_hash().is_none());

        // V1 on MockWireRpc
        let rpc_v1 = MockWireRpc::new(1234);
        let client_v1 = RpcClient::from_rpc(rpc_v1.clone()).with_priority_fee(3_000);
        let ix_v1 = system_instruction::transfer(&ed_extra.address().into(), &recipient, 500);
        let sent_v1 = client_v1
            .send_instructions_with_signers_and_compute_unit_limit(
                &ed_payer,
                250_000,
                vec![ix_v1],
                &[&ed_extra],
                CommitmentLevel::Processed,
                false,
            )
            .await
            .expect("v1 send succeeds");
        assert_eq!(sent_v1.last_valid, BlockHeight(1234));
        assert!(sent_v1.txid.v2_hash().is_none());
        let v1_sends = rpc_v1.recorded_sends();
        assert_eq!(v1_sends.len(), 1);
        assert!(!v1_sends[0].is_v2);
        assert_eq!(v1_sends[0].commitment, CommitmentLevel::Processed);
        assert!(!v1_sends[0].skip_preflight);
        assert_eq!(v1_sends[0].last_valid, BlockHeight(1234));
        assert_eq!(v1_sends[0].wire.txid().expect("txid"), sent_v1.txid);

        // V2 (ML-DSA-44 payer + Ed25519 extra signer + Auto) on MockWireRpc
        let rpc_v2 = MockWireRpc::new(5678);
        let client_v2 = RpcClient::from_rpc(rpc_v2.clone()).with_priority_fee(9_000);
        let ix_v2 = system_instruction::transfer(&ed_extra.address().into(), &recipient, 500);
        let sent_v2 = client_v2
            .send_instructions_with_signers_and_compute_unit_limit(
                &pq_payer,
                300_000,
                vec![ix_v2],
                &[&ed_extra],
                CommitmentLevel::Processed,
                true,
            )
            .await
            .expect("v2 send succeeds");
        assert_eq!(sent_v2.last_valid, BlockHeight(5678));
        assert!(sent_v2.txid.v2_hash().is_some());
        let v2_sends = rpc_v2.recorded_sends();
        assert_eq!(v2_sends.len(), 1);
        assert!(v2_sends[0].is_v2);
        assert_eq!(v2_sends[0].commitment, CommitmentLevel::Processed);
        assert!(v2_sends[0].skip_preflight);
        assert_eq!(v2_sends[0].last_valid, BlockHeight(5678));
        assert_eq!(v2_sends[0].wire.txid().expect("txid"), sent_v2.txid);
        let v2_tx = v2_sends[0].wire.as_v2().expect("v2 tx");
        assert_eq!(v2_tx.message.config.priority_fee, Some(9_000));
        assert_eq!(v2_tx.message.config.compute_unit_limit, Some(300_000));
        v2_tx.verify().expect("recorded v2 tx self-verifies");
    }

    // simulate_instructions_with_signers_and_compute_unit_limit routes V1 and V2 properly.
    #[tokio::test]
    async fn simulate_instructions_dispatches_v1_and_v2() {
        let ed_payer = new_ed25519_keypair();
        let pq_payer = MlDsa44Keypair::new().expect("ml-dsa-44 payer");

        let rpc = MockWireRpc::new(900);
        rpc.push_simulate(Ok(SimulationResult {
            err: None,
            units_consumed: Some(11_111),
        }));
        rpc.push_simulate(Ok(SimulationResult {
            err: None,
            units_consumed: Some(22_222),
        }));
        let client = RpcClient::from_rpc(rpc.clone());

        let sim_v1 = client
            .simulate_instructions_with_signers_and_compute_unit_limit(
                &ed_payer,
                &[],
                100_000,
                vec![memo(4)],
            )
            .await
            .expect("v1 simulate");
        assert_eq!(sim_v1.units_consumed, Some(11_111));
        assert_eq!(rpc.v1_simulate_calls(), 1);
        assert_eq!(rpc.v2_simulate_calls(), 0);

        let sim_v2 = client
            .simulate_instructions_with_signers_and_compute_unit_limit(
                &pq_payer,
                &[],
                100_000,
                vec![memo(4)],
            )
            .await
            .expect("v2 simulate");
        assert_eq!(sim_v2.units_consumed, Some(22_222));
        assert_eq!(rpc.v1_simulate_calls(), 1);
        assert_eq!(rpc.v2_simulate_calls(), 1);
    }

    // Compute budget exhaustion on V2 measures via simulation and resends once.
    #[tokio::test]
    async fn send_capped_resends_v2_on_compute_budget_exceeded() {
        let pq_payer = MlDsa44Keypair::new().expect("ml-dsa-44 payer");
        let rpc = MockWireRpc::new(999);
        rpc.push_send_result(Err(RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                0,
                InstructionError::ComputationalBudgetExceeded,
            )),
            program: None,
            message: "Program failed to complete: exceeded CU meter".into(),
            simulated: false,
        }));
        rpc.push_simulate(Ok(SimulationResult {
            err: None,
            units_consumed: Some(100_000),
        }));
        rpc.push_send_result(Ok(()));

        let client = RpcClient::from_rpc(rpc.clone());
        let sent = client
            .send_instructions_with_signers_and_compute_unit_limit(
                &pq_payer,
                50_000,
                vec![memo(8)],
                &[],
                CommitmentLevel::Confirmed,
                true,
            )
            .await
            .expect("v2 resend succeeds");

        assert!(sent.txid.v2_hash().is_some());
        assert_eq!(rpc.v2_send_calls(), 2);
        assert_eq!(rpc.v2_simulate_calls(), 1);
        let sends = rpc.recorded_sends();
        assert_eq!(
            sends[0]
                .wire
                .as_v2()
                .expect("v2")
                .message
                .config
                .compute_unit_limit,
            Some(50_000)
        );
        let expected_measured = 100_000 + (100_000 * MEASURED_CU_HEADROOM_PERCENT as u32 / 100);
        assert_eq!(
            sends[1]
                .wire
                .as_v2()
                .expect("v2")
                .message
                .config
                .compute_unit_limit,
            Some(expected_measured)
        );
    }

    // RpcClient attaches the failing instruction's program_id to RpcError::Transaction
    // for both send failures and pre-send simulation rejections.
    #[tokio::test]
    async fn attaches_failing_program_from_instructions() {
        let payer = new_ed25519_keypair();
        let spl_token_id =
            Pubkey::from_str("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA").expect("spl token");
        let tapedrive_id = tape_api::program::tapedrive::ID;
        let spl_ix = Instruction::new_with_bytes(spl_token_id, &[1], vec![]);
        let tape_ix = Instruction::new_with_bytes(tapedrive_id, &[2], vec![]);

        // Instruction 0 (SPL Token) fails with Custom(0x10) on send -> program is SPL Token,
        // so parse_tape_error returns None.
        let rpc = MockWireRpc::new(100);
        rpc.push_send_result(Err(RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                0,
                InstructionError::Custom(0x10),
            )),
            program: None,
            message: "Error processing Instruction 0: custom program error: 0x10".into(),
            simulated: false,
        }));
        let client = RpcClient::from_rpc(rpc.clone());
        let err = client
            .send_instructions(&payer, vec![spl_ix.clone(), tape_ix.clone()])
            .await
            .expect_err("send should fail");
        assert_eq!(err.program(), Some(spl_token_id.into()));
        assert_eq!(crate::parse_tape_error(&err), None);

        // Instruction 1 (Tapedrive) fails with Custom(0x22) in pre-send simulation ->
        // program is Tapedrive, so parse_tape_error returns Some(TapeError::TapeExpired).
        rpc.push_simulate(Ok(SimulationResult {
            err: Some(TransactionError::InstructionError(
                1,
                InstructionError::Custom(0x22),
            )),
            units_consumed: Some(10_000),
        }));
        let err = client
            .simulate_then_send(&payer, vec![spl_ix, tape_ix])
            .await
            .expect_err("simulation should reject");
        assert_eq!(err.program(), Some(tapedrive_id.into()));
        assert_eq!(
            crate::parse_tape_error(&err),
            Some(tape_api::errors::TapeError::TapeExpired)
        );
    }
}
