//! Builds, sends and resolves the on-chain register of inline and coded tracks

use std::future::Future;
use std::time::Duration;

use solana_instruction::Instruction;

use tape_api::compute::{MAX_COMPUTE_UNIT_LIMIT, TRACK_WRITE_CU};
use tape_api::event::TrackWritten;
use tape_api::instruction::{build_track_write_ix, track_write_ix_len, MAX_INLINE_WRITE};
use tape_replay::wire::Transaction;
use tape_replay::{parse_events, TapedriveEvent};
use tape_core::prelude::{BlobEncoding, CompressedTrack, StorageUnits};
use tape_core::track::data::{
    get_key_hash, BlobData, BlobDataSlice, BlobInfo, KeyInput, KeyInputSlice, TrackMeta,
    TrackObjectInfo,
};
use tape_core::track::types::KeyKind;
use tape_core::types::ContentType;
use tape_crypto::prelude::{Address, Hash};
use tape_crypto::{SignatureScheme, Signer, SigningKey};
use tape_protocol::Api;
use tape_retry::{retry_if, RetryConfig};
use tape_rpc::{
    CommitmentLevel, EncodedConfirmedTransactionWithStatusMeta, Rpc, RpcError, SentTransaction,
    TransactionError,
};

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::metrics::{Operation, Phase};
use crate::progress::Step;
use crate::utils::{
    fits_wire_size, send_or_fund_authority, send_tapesvm_or_fund_authority,
};
use crate::tapedrive::Tapedrive;
use crate::track::plan::{plan_blob, UploadPlan};

/// Most registers one transaction holds, by its compute budget
const MAX_REGISTERS_PER_TRANSACTION: usize = (MAX_COMPUTE_UNIT_LIMIT / TRACK_WRITE_CU) as usize;

/// Effective signer plan for track write and delete instructions.
pub(crate) struct TrackWriteSigner<'a> {
    pub(crate) payer: &'a SigningKey,
    pub(crate) authority: Address,
    pub(crate) extra_signer: Option<&'a SigningKey>,
}

impl<'a> TrackWriteSigner<'a> {
    /// Resolve the signer plan for mutations on `operator`'s tape.
    ///
    /// When both `payer` and `operator` are ML-DSA-44 with distinct addresses
    /// and the on-chain tape delegates to `payer`, signs with `payer` alone.
    pub(crate) async fn resolve<Blockchain: Rpc, Cluster: Api>(
        client: &'a Tapedrive<Blockchain, Cluster>,
        operator: &'a impl TapeOperator,
    ) -> Result<Self, TapedriveError> {
        let payer = client.payer()?;
        let use_payer_delegate = should_sign_with_payer_delegate(client, operator).await?;
        Ok(Self::from_parts(payer, operator, use_payer_delegate))
    }

    pub(crate) fn from_parts(
        payer: &'a SigningKey,
        operator: &'a impl TapeOperator,
        use_payer_delegate: bool,
    ) -> Self {
        if use_payer_delegate || payer.address() == operator.authority() {
            Self {
                payer,
                authority: payer.address(),
                extra_signer: None,
            }
        } else {
            Self {
                payer,
                authority: operator.authority(),
                extra_signer: Some(operator.signing_key()),
            }
        }
    }
}

/// Return whether the payer alone should sign track writes/deletes as the tape's delegate.
pub(crate) async fn should_sign_with_payer_delegate<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
) -> Result<bool, TapedriveError> {
    let payer = client.payer()?;
    if payer.address() == operator.authority() {
        return Ok(false);
    }
    if payer.scheme() != SignatureScheme::MlDsa44
        || operator.signing_key().scheme() != SignatureScheme::MlDsa44
    {
        return Ok(false);
    }
    let tape = client.get_tape(&operator.address()).await?;
    Ok(tape.delegate == payer.address())
}

/// A register transaction built against the tape and not yet sent.
pub(crate) struct PreparedRegister {
    instruction: Instruction,
    payload: RegisterPayload,
    bytes: u64,
    unit: Option<usize>,
}

impl PreparedRegister {
    /// Report this register as `unit` of its transfer when it goes out
    pub(crate) fn for_unit(mut self, unit: usize) -> Self {
        self.unit = Some(unit);
        self
    }

    /// The unit of its transfer this register reports as, where it has one
    pub(crate) fn unit(&self) -> Option<usize> {
        self.unit
    }
}

/// A sent register, whichever shape it registered.
pub(crate) enum SentRegister {
    Inline(SentInline),
    Coded(Box<SentCoded>),
}

impl SentRegister {
    /// The transaction this register went out in
    pub(crate) fn signature(&self) -> SentTransaction {
        match self {
            SentRegister::Inline(raw) => raw.signature,
            SentRegister::Coded(blob) => blob.signature,
        }
    }
}

/// A register whose event came back, whichever shape it registered.
pub(crate) enum ResolvedRegister {
    Inline(CompressedTrack),
    Coded(CompressedTrack, Box<UploadPlan>),
}

/// A submitted inline-track registration whose confirmed event has not yet
/// been resolved. Batch writers submit these at processed commitment so later
/// registrations can overlap the confirmation wait without losing track order.
pub(crate) struct SentInline {
    signature: SentTransaction,
    event: usize,
    key_kind: KeyKind,
    key_hash: Hash,
    meta: TrackMeta,
}

/// A registered blob whose transaction has been sent but whose TrackWritten
/// event has not been resolved yet.
pub(crate) struct SentCoded {
    signature: SentTransaction,
    event: usize,
    blob: BlobEncoding,
    key_kind: KeyKind,
    key_hash: Hash,
    plan: UploadPlan,
}

/// Report whether a write of this many bytes with this key input goes inline
pub(crate) fn inline_write_fits(key_input: KeyInputSlice<'_>, payload_len: usize) -> bool {
    track_write_ix_len(payload_len, key_input)
        .is_some_and(|len| len <= inline_write_data_limit())
}

/// Give the key input of a one-track write: its name, or nothing for a write with no name
pub(crate) fn to_key_input(
    name: &[u8],
    content_type: ContentType,
    logical_size: StorageUnits,
) -> KeyInput {
    if name.is_empty() {
        return KeyInput::Value(None);
    }

    KeyInput::Name(TrackObjectInfo {
        name: name.to_vec(),
        content_type,
        logical_size,
    })
}

/// Register an inline track and wait for its event
pub(crate) async fn register_inline<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    key_input: KeyInput,
    raw: &[u8],
    operation: Operation,
    flags: u64,
) -> Result<CompressedTrack, TapedriveError> {
    let signer = TrackWriteSigner::resolve(client, tape_key).await?;
    let register =
        prepare_inline_register_for_signer(client, tape_key, &signer, key_input, raw, flags)?;
    let sent = send_registers_for_signer(client, &signer, vec![register], operation).await?;
    let resolved = resolve_registers(client, sent).await?;

    match resolved.into_iter().next() {
        Some(ResolvedRegister::Inline(written)) => Ok(written),
        Some(ResolvedRegister::Coded(..)) | None => Err(TapedriveError::InvalidArgument(
            "inline register came back as another shape".into(),
        )),
    }
}

/// Register an encoded blob and wait for its event
pub(crate) async fn register_coded<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    key_input: KeyInput,
    plan: UploadPlan,
    operation: Operation,
    flags: u64,
) -> Result<(CompressedTrack, UploadPlan), TapedriveError> {
    let sent =
        register_coded_processed(client, tape_key, key_input, plan, operation, flags).await?;

    resolve_sent_coded(client, sent).await
}

/// Send an encoded blob's register and return once it is processed
pub(crate) async fn register_coded_processed<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    key_input: KeyInput,
    plan: UploadPlan,
    operation: Operation,
    flags: u64,
) -> Result<SentCoded, TapedriveError> {
    let signer = TrackWriteSigner::resolve(client, tape_key).await?;
    let register =
        prepare_coded_register_for_signer(client, tape_key, &signer, key_input, plan, flags)?;
    let sent = send_registers_for_signer(client, &signer, vec![register], operation).await?;

    match sent.into_iter().next() {
        Some(SentRegister::Coded(sent)) => Ok(*sent),
        Some(SentRegister::Inline(_)) | None => Err(TapedriveError::InvalidArgument(
            "coded register came back as another shape".into(),
        )),
    }
}

/// Build the register transaction for an inline track using an explicit signer plan.
pub(crate) fn prepare_inline_register_for_signer<Blockchain: Rpc, Cluster: Api>(
    _client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    signer: &TrackWriteSigner<'_>,
    key_input: KeyInput,
    raw: &[u8],
    flags: u64,
) -> Result<PreparedRegister, TapedriveError> {
    let meta = TrackMeta::inline(raw);
    let (key_kind, key_hash) = get_key_hash(key_input.as_slice(), meta.value_hash);
    let instruction = build_track_write_ix(
        signer.payer.address(),
        signer.authority,
        tape_key.address(),
        BlobInfo {
            key_input,
            data: BlobData::Inline(raw.to_vec()),
        },
        flags,
    )
    .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))?;

    Ok(PreparedRegister {
        instruction,
        payload: RegisterPayload::Inline {
            key_kind,
            key_hash,
            meta,
        },
        bytes: raw.len() as u64,
        unit: None,
    })
}

/// Build the register transaction for an encoded blob using an explicit signer plan.
pub(crate) fn prepare_coded_register_for_signer<Blockchain: Rpc, Cluster: Api>(
    _client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    signer: &TrackWriteSigner<'_>,
    key_input: KeyInput,
    plan: UploadPlan,
    flags: u64,
) -> Result<PreparedRegister, TapedriveError> {
    let bytes = plan.storage_units.to_bytes();
    let blob = plan_blob(&plan);
    let (key_kind, key_hash) = get_key_hash(key_input.as_slice(), blob.get_hash());
    let instruction = build_coded_write(
        signer.payer.address(),
        signer.authority,
        tape_key.address(),
        key_input,
        blob,
        flags,
    )?;

    Ok(PreparedRegister {
        instruction,
        payload: RegisterPayload::Coded {
            blob: Box::new(blob),
            key_kind,
            key_hash,
            plan: Box::new(plan),
        },
        bytes,
        unit: None,
    })
}

/// Send the registers of one transaction, in order, using an explicit signer plan.
pub(crate) async fn send_registers_for_signer<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    signer: &TrackWriteSigner<'_>,
    registers: Vec<PreparedRegister>,
    operation: Operation,
) -> Result<Vec<SentRegister>, TapedriveError> {
    let count = registers.len();
    if count == 0 {
        return Ok(Vec::new());
    }

    let mut instructions = Vec::with_capacity(count);
    let mut payloads = Vec::with_capacity(count);
    let mut bytes = 0;
    for register in registers {
        if let Some(unit) = register.unit {
            client.report(Step::Registering { unit });
        }
        instructions.push(register.instruction);
        payloads.push(register.payload);
        bytes += register.bytes;
    }

    let register = client
        .timer(operation, Phase::Register)
        .bytes(bytes)
        .chunks(count as u64);
    let sent = submit_registers(client, signer, instructions).await;
    register.finish_result(&sent);
    let signature = sent?;

    let mut out = Vec::with_capacity(count);
    for (event, payload) in payloads.into_iter().enumerate() {
        out.push(payload.into_sent(signature, event));
    }

    Ok(out)
}

/// Split a run of registers into transactions in order, each as full as its size and compute budget allow.
pub(crate) fn pack_registers<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    signer: &TrackWriteSigner<'_>,
    registers: Vec<PreparedRegister>,
) -> Result<Vec<Vec<PreparedRegister>>, TapedriveError> {
    let extra_signers: &[&dyn Signer] = match signer.extra_signer {
        Some(extra) => &[extra],
        None => &[],
    };
    let mut packed: Vec<Vec<PreparedRegister>> = Vec::new();
    let mut instructions = Vec::with_capacity(MAX_REGISTERS_PER_TRANSACTION);
    for register in registers {
        if let Some(open) = packed.last_mut() {
            instructions.push(register.instruction.clone());
            let units = register_units(instructions.len());
            let is_fit = instructions.len() <= MAX_REGISTERS_PER_TRANSACTION
                && fits_wire_size(
                    signer.payer,
                    extra_signers,
                    units,
                    &instructions,
                    client.rpc().tx_version(),
                );
            if is_fit {
                open.push(register);
                continue;
            }
            instructions.clear();
        }
        instructions.push(register.instruction.clone());
        packed.push(vec![register]);
    }
    Ok(packed)
}

/// Resolve the registers of one transaction from a single read of its events.
pub(crate) async fn resolve_registers<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    sent: Vec<SentRegister>,
) -> Result<Vec<ResolvedRegister>, TapedriveError> {
    let Some(signature) = sent.first().map(SentRegister::signature) else {
        return Ok(Vec::new());
    };
    if sent.iter().any(|register| register.signature() != signature) {
        return Err(TapedriveError::InvalidArgument(
            "registers resolved together must share a transaction".into(),
        ));
    }

    let events = fetch_track_written_events(client, &signature).await?;
    let mut resolved = Vec::with_capacity(sent.len());
    for register in sent {
        resolved.push(match register {
            SentRegister::Inline(raw) => ResolvedRegister::Inline(inline_written(raw, &events)?),
            SentRegister::Coded(blob) => {
                let (written, plan) = coded_written(*blob, &events)?;
                ResolvedRegister::Coded(written, Box::new(plan))
            }
        });
    }
    Ok(resolved)
}

/// Resolve a sent register transaction into its written track. Waits until
/// the transaction is queryable, so this carries the confirmed-level wait for
/// registers sent at processed level.
pub(crate) async fn resolve_sent_coded<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    sent: SentCoded,
) -> Result<(CompressedTrack, UploadPlan), TapedriveError> {
    let events = fetch_track_written_events(client, &sent.signature).await?;
    coded_written(sent, &events)
}

/// What a register's track row is made of once its event comes back. The
/// event carries the flags, since the tape adds its own to the write's.
enum RegisterPayload {
    Inline {
        key_kind: KeyKind,
        key_hash: Hash,
        meta: TrackMeta,
    },
    Coded {
        blob: Box<BlobEncoding>,
        key_kind: KeyKind,
        key_hash: Hash,
        plan: Box<UploadPlan>,
    },
}

impl RegisterPayload {
    fn into_sent(self, signature: SentTransaction, event: usize) -> SentRegister {
        match self {
            RegisterPayload::Inline { key_kind, key_hash, meta } => {
                SentRegister::Inline(SentInline {
                    signature,
                    event,
                    key_kind,
                    key_hash,
                    meta,
                })
            }
            RegisterPayload::Coded { blob, key_kind, key_hash, plan } => {
                SentRegister::Coded(Box::new(SentCoded {
                    signature,
                    event,
                    blob: *blob,
                    key_kind,
                    key_hash,
                    plan: *plan,
                }))
            }
        }
    }
}

fn inline_write_data_limit() -> usize {
    track_write_ix_len(MAX_INLINE_WRITE, KeyInputSlice::Value(None))
        .expect("unnamed inline track write size should fit usize")
}

fn build_coded_write(
    payer: Address,
    authority: Address,
    tape: Address,
    key_input: KeyInput,
    blob: BlobEncoding,
    flags: u64,
) -> Result<Instruction, TapedriveError> {
    build_track_write_ix(
        payer,
        authority,
        tape,
        BlobInfo {
            key_input,
            data: BlobData::Coded(blob),
        },
        flags,
    )
    .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))
}

fn with_track_write_fee_payer(instructions: &[Instruction], fee_payer: Address) -> Vec<Instruction> {
    instructions
        .iter()
        .map(|ix| {
            let mut copy = ix.clone();
            if let Some(first) = copy.accounts.first_mut() {
                first.pubkey = fee_payer.into();
            }
            copy
        })
        .collect()
}

/// Submit one register transaction and return once it is processed.
async fn submit_registers<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    signer: &TrackWriteSigner<'_>,
    instructions: Vec<Instruction>,
) -> Result<SentTransaction, TapedriveError> {
    let units = register_units(instructions.len());
    let authority_signer = signer.extra_signer.unwrap_or(signer.payer);

    if client.rpc().rpc().is_tapesvm().await {
        return send_tapesvm_or_fund_authority(
            client.rpc(),
            signer.payer,
            authority_signer,
            units,
            |fee_payer| Ok(with_track_write_fee_payer(&instructions, fee_payer)),
        )
        .await;
    }

    send_or_fund_authority(
        client.rpc(),
        signer.payer,
        authority_signer,
        units,
        None,
        CommitmentLevel::Processed,
        true,
        |fee_payer| Ok(with_track_write_fee_payer(&instructions, fee_payer)),
    )
    .await
}

/// The compute budget of a transaction that holds `count` registers
fn register_units(count: usize) -> u32 {
    TRACK_WRITE_CU.saturating_mul(u32::try_from(count).unwrap_or(u32::MAX))
}

/// Build an inline register's track from its transaction's events
fn inline_written(sent: SentInline, events: &[TrackWritten]) -> Result<CompressedTrack, TapedriveError> {
    let written = events.get(sent.event).ok_or(TapedriveError::NotFound)?;
    build_leaf(written, sent.key_kind, sent.key_hash, sent.meta)
}

/// Build a coded register's track from its transaction's events
fn coded_written(
    sent: SentCoded,
    events: &[TrackWritten],
) -> Result<(CompressedTrack, UploadPlan), TapedriveError> {
    let written = events.get(sent.event).ok_or(TapedriveError::NotFound)?;
    let meta = BlobDataSlice::Coded(sent.blob).meta(sent.plan.profile)
        .ok_or(TapedriveError::InvalidArgument("invalid blob commitment".into()))?;

    let track = build_leaf(written, sent.key_kind, sent.key_hash, meta)?;

    Ok((track, sent.plan))
}

/// Build the leaf a register wrote from its event, which carries the flags the track landed with
fn build_leaf(
    written: &TrackWritten,
    key_kind: KeyKind,
    key_hash: Hash,
    meta: TrackMeta,
) -> Result<CompressedTrack, TapedriveError> {
    // the event carries 64-bit flags, and a leaf holds one byte of them
    let Ok(flags) = u8::try_from(written.flags) else {
        return Err(TapedriveError::InvalidArgument(
            "track written event carries flags a leaf can't hold".into(),
        ));
    };
    let track = CompressedTrack {
        tape: written.tape,
        tape_number: written.tape_number,
        track_number: written.track_number,
        size: meta.size,
        group: written.group,
        key_hash,
        value_hash: meta.value_hash,
        key_kind: key_kind as u8,
        value_kind: meta.value_kind as u8,
        state: meta.state as u8,
        flags,
        reserved: [0; 4],
    };
    check_event(&track, written)?;

    Ok(track)
}

/// Refuse an event that wrote some other leaf than the register built
fn check_event(track: &CompressedTrack, written: &TrackWritten) -> Result<(), TapedriveError> {
    if track.get_hash() != written.track_hash {
        return Err(TapedriveError::InvalidArgument(
            "track written event does not match its register".into(),
        ));
    }
    Ok(())
}

/// Read a sent transaction once it has confirmed
async fn read_after_confirmation<Output, Wait, Read, ReadFuture>(
    wait: Wait,
    read: Read,
) -> Result<Output, RpcError>
where
    Wait: Future<Output = Result<Result<(), TransactionError>, RpcError>>,
    Read: Fn() -> ReadFuture,
    ReadFuture: Future<Output = Result<Output, RpcError>>,
{
    wait.await?.map_err(|error| RpcError::Transaction {
        message: error.to_string(),
        err: Some(error),
        program: None,
        simulated: false,
    })?;

    retry_if(
        read_retry_config(),
        None,
        read,
        should_retry_confirmed_read,
    )
    .await
}

fn should_retry_confirmed_read(err: &RpcError) -> bool {
    matches!(err, RpcError::TransactionNotFound(_)) || err.is_retriable()
}

fn read_retry_config() -> RetryConfig {
    RetryConfig {
        base_delay: Duration::from_secs(1),
        max_delay: Duration::from_secs(4),
        max_retries: Some(6),
    }
}

/// Every track a confirmed transaction wrote, in instruction order
async fn fetch_track_written_events<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    signature: &SentTransaction,
) -> Result<Vec<TrackWritten>, TapedriveError> {
    let transaction = read_after_confirmation(
        client.rpc().rpc().wait_for_signature(signature),
        || client.rpc().get_transaction(&signature.txid),
    )
    .await
    .map_err(TapedriveError::Rpc)?;

    extract_track_written_events(transaction)
}

/// Read the tracks a transaction wrote from the events among its inner instructions
fn extract_track_written_events(
    transaction: EncodedConfirmedTransactionWithStatusMeta,
) -> Result<Vec<TrackWritten>, TapedriveError> {
    let transaction = Transaction::try_from(transaction.transaction)
        .map_err(|error| TapedriveError::InvalidArgument(format!("read transaction: {error}")))?;
    if transaction
        .meta
        .as_ref()
        .and_then(|meta| meta.inner_instructions.as_ref())
        .is_none()
    {
        return Err(TapedriveError::Rpc(RpcError::MissingTxMetadata));
    }
    let emitted = parse_events(&transaction)
        .map_err(|error| TapedriveError::InvalidArgument(format!("parse event: {error}")))?;

    let mut events = Vec::new();
    for event in emitted {
        if let TapedriveEvent::TrackWritten(event) = event {
            events.push(event);
        }
    }

    if events.is_empty() {
        return Err(TapedriveError::NotFound);
    }
    Ok(events)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    use bytemuck::Zeroable;
    use rpc_litesvm::LiteSvmRpc;
    use solana_hash::Hash as Blockhash;
    use tape_api::instruction::parse_track_write;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::track::types::{TrackFlags, TrackState, ValueKind};
    use tape_core::types::{BlockHeight, TapeNumber, TrackNumber};
    use tape_crypto::hash::hash;
    use tape_crypto::tx::Txid;
    use tape_crypto::{Signer, SigningKey};
    use tape_peer_http::HybridApi;
    use tape_rpc_client::sign_transaction;

    use crate::keys::tape_key::TapeKey;
    use crate::testing::blob;
    use crate::track::plan::prepare_plan;

    use super::{
        build_track_write_ix, coded_written, inline_write_fits, inline_written, pack_registers,
        plan_blob, prepare_coded_register_for_signer, prepare_inline_register_for_signer,
        read_after_confirmation, register_units, to_key_input, Address, BlobData, BlobInfo,
        CompressedTrack, ContentType, Duration, Hash, KeyInput, KeyInputSlice, KeyKind,
        PreparedRegister, RegisterPayload, RpcError, SentCoded, SentInline, SentRegister,
        SentTransaction, StorageUnits, Tapedrive, TapedriveError, TrackMeta, TrackWriteSigner,
        TrackWritten, MAX_INLINE_WRITE, MAX_REGISTERS_PER_TRANSACTION,
    };

    // a register's event is read as soon as it confirms
    #[tokio::test]
    async fn confirmed_read() {
        let confirmed_at = Instant::now() + Duration::from_millis(300);
        let started = Instant::now();

        let read = read_after_confirmation(
            async move {
                tokio::time::sleep_until(confirmed_at.into()).await;
                Ok(Ok(()))
            },
            || async move {
                match Instant::now() >= confirmed_at {
                    true => Ok(7u64),
                    false => Err(RpcError::TransactionNotFound(Default::default())),
                }
            },
        )
        .await;

        assert_eq!(read.expect("read"), 7);
        assert!(started.elapsed() < Duration::from_millis(600));
    }

    // an expired register is never read
    #[tokio::test]
    async fn expired_read() {
        let reads = AtomicUsize::new(0);

        let read = read_after_confirmation(
            async { Err(RpcError::TransactionExpired(Txid::default())) },
            || async {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok(7u64)
            },
        )
        .await;

        assert!(matches!(read, Err(RpcError::TransactionExpired(_))));
        assert_eq!(reads.load(Ordering::SeqCst), 0);
    }

    // a read that keeps failing gives up once its retries run out
    #[tokio::test(start_paused = true)]
    async fn read_gives_up() {
        let reads = AtomicUsize::new(0);

        let read = read_after_confirmation(async { Ok(Ok(())) }, || async {
            reads.fetch_add(1, Ordering::SeqCst);
            Err::<u64, _>(RpcError::TransactionNotFound(Txid::default()))
        })
        .await;

        assert!(matches!(read, Err(RpcError::TransactionNotFound(_))));
        assert_eq!(reads.load(Ordering::SeqCst), 7, "one read and six retries");
    }

    // permanent RPC failures like MissingTxMetadata or unsupported tx version fail fast without retrying
    #[tokio::test(start_paused = true)]
    async fn read_fails_fast_on_permanent_rpc_errors() {
        let reads = AtomicUsize::new(0);
        let missing = read_after_confirmation(async { Ok(Ok(())) }, || async {
            reads.fetch_add(1, Ordering::SeqCst);
            Err::<u64, _>(RpcError::MissingTxMetadata)
        })
        .await;
        assert!(matches!(missing, Err(RpcError::MissingTxMetadata)));
        assert_eq!(reads.load(Ordering::SeqCst), 1);

        reads.store(0, Ordering::SeqCst);
        let unsupported = read_after_confirmation(async { Ok(Ok(())) }, || async {
            reads.fetch_add(1, Ordering::SeqCst);
            Err::<u64, _>(RpcError::Request("Transaction version not supported".into()))
        })
        .await;
        assert!(matches!(unsupported, Err(RpcError::Request(_))));
        assert_eq!(reads.load(Ordering::SeqCst), 1);
    }

    // a transaction whose RPC metadata omits inner_instructions reports MissingTxMetadata instead of NotFound
    #[test]
    fn extract_events_reports_missing_inner_instructions() {
        let tx: super::EncodedConfirmedTransactionWithStatusMeta = serde_json::from_value(
            serde_json::json!({
                "slot": 1,
                "blockTime": null,
                "transaction": {
                    "signatures": [],
                    "message": {
                        "header": {
                            "numRequiredSignatures": 0,
                            "numReadonlySignedAccounts": 0,
                            "numReadonlyUnsignedAccounts": 0
                        },
                        "accountKeys": [Address::default().to_string()],
                        "recentBlockhash": Blockhash::default().to_string(),
                        "instructions": []
                    }
                },
                "meta": {
                    "err": null,
                    "status": { "Ok": null },
                    "fee": 0,
                    "preBalances": [],
                    "postBalances": [],
                    "innerInstructions": null,
                    "logMessages": [],
                    "preTokenBalances": [],
                    "postTokenBalances": [],
                    "rewards": []
                }
            }),
        )
        .expect("deserialize confirmed tx");

        let err = super::extract_track_written_events(tx)
            .expect_err("omitted inner_instructions must fail");
        assert!(
            matches!(err, TapedriveError::Rpc(RpcError::MissingTxMetadata)),
            "unexpected error: {err:?}"
        );
    }

    // A payload over the program limit never becomes an instruction.
    #[test]
    fn oversized_payload_refused() {
        let write = |len: usize| {
            build_track_write_ix(
                Address::from([1; 32]),
                Address::from([2; 32]),
                Address::from([3; 32]),
                BlobInfo {
                    key_input: KeyInput::Value(None),
                    data: BlobData::Inline(blob(len)),
                },
                TrackFlags::NONE,
            )
        };
        assert!(write(MAX_INLINE_WRITE).is_ok());
        assert!(write(MAX_INLINE_WRITE + 1).is_err());
    }

    #[test]
    fn inline_budget() {
        let named = named_input(b"object/name");
        let name = named.as_slice();
        let max_named_payload = (0..=MAX_INLINE_WRITE)
            .rev()
            .find(|payload_len| inline_write_fits(name, *payload_len))
            .expect("named inline payload should have some capacity");

        assert!(inline_write_fits(KeyInputSlice::Value(None), MAX_INLINE_WRITE));
        assert!(!inline_write_fits(name, MAX_INLINE_WRITE));
        assert!(max_named_payload < MAX_INLINE_WRITE);
        assert!(inline_write_fits(name, max_named_payload));
        assert!(!inline_write_fits(name, max_named_payload + 1));
    }

    // a hash from the writer takes its own bytes of the inline budget, for file, chunk, and share tracks
    #[test]
    fn hash_budget() {
        let given = hash(b"file");
        let room = MAX_INLINE_WRITE - size_of::<Hash>();

        for key_input in [
            KeyInputSlice::Value(Some(given)),
            KeyInputSlice::Chunk(given),
            KeyInputSlice::Share(given),
        ] {
            assert!(inline_write_fits(key_input, room));
            assert!(!inline_write_fits(key_input, room + 1));
        }
    }

    /// The key input of a one-track write under a name, with no content type
    fn named_input(name: &[u8]) -> KeyInput {
        to_key_input(name, ContentType::Unknown, StorageUnits::zero())
    }

    fn packing_client() -> Tapedrive<LiteSvmRpc, HybridApi> {
        Tapedrive::new(
            LiteSvmRpc::new(),
            SigningKey::generate_ed25519().expect("ed25519 payer"),
        )
    }

    // Each packed run signs into one transaction, in input order.
    fn check_packed(
        client: &Tapedrive<LiteSvmRpc, HybridApi>,
        signer: &TrackWriteSigner<'_>,
        packed: &[Vec<PreparedRegister>],
        count: usize,
    ) {
        let extra: &[&dyn Signer] = match signer.extra_signer {
            Some(extra) => &[extra],
            None => &[],
        };
        let mut units = Vec::new();
        for run in packed {
            assert!(run.len() <= MAX_REGISTERS_PER_TRANSACTION, "a run stays in the compute budget");
            let instructions: Vec<_> = run.iter().map(|register| register.instruction.clone()).collect();
            sign_transaction(
                signer.payer,
                extra,
                register_units(run.len()),
                &instructions,
                Blockhash::default(),
                client.rpc().tx_version(),
            )
            .expect("a packed run fits one transaction");
            units.extend(run.iter().map(|register| register.unit().expect("unit")));
        }
        assert_eq!(units, (0..count).collect::<Vec<_>>(), "packing keeps input order");
    }

    // a full batch of small coded objects shares a few transactions (Ed25519 2-signer)
    #[test]
    fn coded_registers_pack() {
        let client = packing_client();
        let tape_key = TapeKey::generate_ed25519().expect("tape key");
        let signer = TrackWriteSigner::from_parts(client.payer().expect("payer"), &tape_key, false);
        let registers = (0..32)
            .map(|index| {
                let plan = prepare_plan(TAPENET_PROFILE, &blob(4 * 1024)).expect("plan");
                let key_input = to_key_input(
                    format!("site/assets/object-{index:02}.bin").as_bytes(),
                    ContentType::Unknown,
                    StorageUnits::from_bytes(4 * 1024),
                );
                prepare_coded_register_for_signer(
                    &client,
                    &tape_key,
                    &signer,
                    key_input,
                    plan,
                    TrackFlags::NONE,
                )
                .expect("register")
                .for_unit(index)
            })
            .collect();

        let packed = pack_registers(&client, &signer, registers).expect("pack");

        check_packed(&client, &signer, &packed, 32);
        assert!(packed.len() < 32 / 3, "{} transactions for 32 registers", packed.len());
    }

    // ML-DSA-44 delegated 1-signer packs multiple coded registers into batched transactions
    #[test]
    fn coded_registers_pack_ml_dsa_44_delegated_vs_ed25519() {
        let pq_client = Tapedrive::new(
            LiteSvmRpc::new(),
            SigningKey::generate_ml_dsa_44().expect("pq payer"),
        );
        let pq_tape = TapeKey::generate_ml_dsa_44().expect("pq tape");
        let delegated_signer =
            TrackWriteSigner::from_parts(pq_client.payer().expect("payer"), &pq_tape, true);
        assert!(delegated_signer.extra_signer.is_none());
        assert_eq!(
            delegated_signer.authority,
            pq_client.payer().expect("payer").address()
        );

        let pq_registers = (0..16)
            .map(|index| {
                let plan = prepare_plan(TAPENET_PROFILE, &blob(4 * 1024)).expect("plan");
                let key_input = to_key_input(
                    format!("pq/object-{index:02}.bin").as_bytes(),
                    ContentType::Unknown,
                    StorageUnits::from_bytes(4 * 1024),
                );
                prepare_coded_register_for_signer(
                    &pq_client,
                    &pq_tape,
                    &delegated_signer,
                    key_input,
                    plan,
                    TrackFlags::NONE,
                )
                .expect("register")
                .for_unit(index)
            })
            .collect();

        let pq_packed = pack_registers(&pq_client, &delegated_signer, pq_registers).expect("pack pq");
        check_packed(&pq_client, &delegated_signer, &pq_packed, 16);
        assert!(
            pq_packed.len() < 16,
            "1-signer ML-DSA-44 delegated writes should batch across multiple tracks (got {} txs)",
            pq_packed.len()
        );

        let ed_client = packing_client();
        let ed_tape = TapeKey::generate_ed25519().expect("ed tape");
        let ed_signer =
            TrackWriteSigner::from_parts(ed_client.payer().expect("payer"), &ed_tape, false);
        assert!(ed_signer.extra_signer.is_some());
        let ed_registers = (0..16)
            .map(|index| {
                let plan = prepare_plan(TAPENET_PROFILE, &blob(4 * 1024)).expect("plan");
                let key_input = to_key_input(
                    format!("ed/object-{index:02}.bin").as_bytes(),
                    ContentType::Unknown,
                    StorageUnits::from_bytes(4 * 1024),
                );
                prepare_coded_register_for_signer(
                    &ed_client,
                    &ed_tape,
                    &ed_signer,
                    key_input,
                    plan,
                    TrackFlags::NONE,
                )
                .expect("register")
                .for_unit(index)
            })
            .collect();

        let ed_packed = pack_registers(&ed_client, &ed_signer, ed_registers).expect("pack ed");
        check_packed(&ed_client, &ed_signer, &ed_packed, 16);
        assert!(ed_packed.len() < 16);
    }

    // the largest inline writes still pack more than one to a transaction
    #[test]
    fn inline_registers_pack() {
        let client = packing_client();
        let tape_key = TapeKey::generate_ed25519().expect("tape key");
        let signer = TrackWriteSigner::from_parts(client.payer().expect("payer"), &tape_key, false);
        let name = b"a.txt";
        let named = named_input(name);
        let size = (0..=MAX_INLINE_WRITE)
            .rev()
            .find(|size| inline_write_fits(named.as_slice(), *size))
            .expect("an inline size");
        let registers = (0..8)
            .map(|index| {
                let key_input = to_key_input(
                    name,
                    ContentType::TextPlain,
                    StorageUnits::from_bytes(size as u64),
                );
                prepare_inline_register_for_signer(
                    &client,
                    &tape_key,
                    &signer,
                    key_input,
                    &blob(size),
                    TrackFlags::NONE,
                )
                .expect("register")
                .for_unit(index)
            })
            .collect();

        let packed = pack_registers(&client, &signer, registers).expect("pack");

        check_packed(&client, &signer, &packed, 8);
        assert!(packed.len() < 8, "{} transactions for 8 registers", packed.len());
    }

    const NOTE_NAME: &[u8] = b"note.txt";
    const NOTE: &[u8] = b"a short note";

    /// One inline register of the note, as it stands once its transaction is sent
    fn sent_note(client: &Tapedrive<LiteSvmRpc, HybridApi>, tape_key: &TapeKey) -> SentInline {
        let size = StorageUnits::from_bytes(NOTE.len() as u64);
        let key_input = to_key_input(NOTE_NAME, ContentType::TextPlain, size);

        sent_inline(client, tape_key, key_input, NOTE)
    }

    /// One inline register with a key input, as it stands once its transaction is sent
    fn sent_inline(
        client: &Tapedrive<LiteSvmRpc, HybridApi>,
        tape_key: &TapeKey,
        key_input: KeyInput,
        raw: &[u8],
    ) -> SentInline {
        let flags = TrackFlags::NONE;
        let signer = TrackWriteSigner::from_parts(client.payer().expect("payer"), tape_key, false);
        let register = prepare_inline_register_for_signer(
            client,
            tape_key,
            &signer,
            key_input.clone(),
            raw,
            flags,
        )
        .expect("register");
        check_sent(&register, &key_input);

        match register.payload.into_sent(sent_signature(), 0) {
            SentRegister::Inline(raw) => raw,
            SentRegister::Coded(_) => panic!("an inline register is sent as inline"),
        }
    }

    /// One coded register with a key input, as it stands once its transaction is sent
    fn sent_coded(
        client: &Tapedrive<LiteSvmRpc, HybridApi>,
        tape_key: &TapeKey,
        key_input: KeyInput,
        data: &[u8],
    ) -> SentCoded {
        let plan = prepare_plan(TAPENET_PROFILE, data).expect("plan");
        let flags = TrackFlags::NONE;
        let signer = TrackWriteSigner::from_parts(client.payer().expect("payer"), tape_key, false);
        let register = prepare_coded_register_for_signer(
            client,
            tape_key,
            &signer,
            key_input.clone(),
            plan,
            flags,
        )
        .expect("register");
        check_sent(&register, &key_input);

        match register.payload.into_sent(sent_signature(), 0) {
            SentRegister::Coded(blob) => *blob,
            SentRegister::Inline(_) => panic!("a coded register is sent as coded"),
        }
    }

    fn sent_signature() -> SentTransaction {
        SentTransaction {
            txid: Txid::default(),
            last_valid: BlockHeight(0),
        }
    }

    /// Check that a register's instruction carries its key input and states the `key_kind` its leaf is rebuilt with
    fn check_sent(register: &PreparedRegister, key_input: &KeyInput) {
        let (header, parsed) = parse_track_write(&register.instruction.data[1..]).expect("parse");
        let key_kind = match &register.payload {
            RegisterPayload::Inline { key_kind, .. } => *key_kind,
            RegisterPayload::Coded { key_kind, .. } => *key_kind,
        };

        assert_eq!(header.key_kind, key_kind as u8);
        assert_eq!(parsed.key_input.to_owned(), *key_input);
    }

    /// The event the program gives for the write of a leaf at track 3 of the tape
    fn written_event(tape_key: &TapeKey) -> TrackWritten {
        let mut event = TrackWritten::zeroed();
        event.tape = tape_key.address();
        event.tape_number = TapeNumber(1);
        event.track_number = TrackNumber(3);

        event
    }

    // a single inline write refuses an event that wrote another leaf
    #[test]
    fn mismatched_event() {
        let client = packing_client();
        let tape_key = TapeKey::generate_ed25519().expect("tape key");
        let meta = TrackMeta::inline(NOTE);
        let mut event = written_event(&tape_key);
        let mut leaf = expected_leaf(&event, KeyKind::Name, hash(NOTE_NAME), meta);

        event.track_hash = leaf.get_hash();
        let written = inline_written(sent_note(&client, &tape_key), &[event]).expect("matching event");
        assert_eq!(written, leaf);

        leaf.value_hash = Default::default();
        event.track_hash = leaf.get_hash();
        let refused = inline_written(sent_note(&client, &tape_key), &[event]);
        assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
    }

    // an event with a flag past the leaf's flags byte is refused
    #[test]
    fn wide_flags() {
        let client = packing_client();
        let tape_key = TapeKey::generate_ed25519().expect("tape key");
        let mut event = written_event(&tape_key);
        event.flags = 1 << u8::BITS;

        let refused = inline_written(sent_note(&client, &tape_key), &[event]);

        assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
    }

    // an inline write sends each key input's `key_kind`, and its leaf holds the `key_hash` of that row
    #[test]
    fn inline_key_hashes() {
        let client = packing_client();
        let tape_key = TapeKey::generate_ed25519().expect("tape key");
        let meta = TrackMeta::inline(NOTE);
        let given = hash(b"a large file");
        let size = StorageUnits::from_bytes(NOTE.len() as u64);
        let rows = [
            (to_key_input(NOTE_NAME, ContentType::TextPlain, size), KeyKind::Name, hash(NOTE_NAME)),
            (KeyInput::Value(None), KeyKind::Value, hash(NOTE)),
            (KeyInput::Value(Some(given)), KeyKind::Value, given),
            (KeyInput::Chunk(given), KeyKind::Chunk, given),
        ];

        for (key_input, key_kind, key_hash) in rows {
            let sent = sent_inline(&client, &tape_key, key_input, NOTE);
            let mut event = written_event(&tape_key);
            event.track_hash = expected_leaf(&event, key_kind, key_hash, meta).get_hash();

            let written = inline_written(sent, &[event]).expect("matching event");

            assert_eq!(written.key_kind_enum(), Some(key_kind));
            assert_eq!(written.key_hash, key_hash);
            assert_eq!(written.value_hash, hash(NOTE));
            assert!(written.is_inline());
        }
    }

    // a coded write sends each key input's `key_kind`, and a write with no name takes the hash of its encoding
    #[test]
    fn coded_key_hashes() {
        let client = packing_client();
        let tape_key = TapeKey::generate_ed25519().expect("tape key");
        let data = blob(MAX_INLINE_WRITE * 4);
        let plan = prepare_plan(TAPENET_PROFILE, &data).expect("plan");
        let encoding_hash = plan_blob(&plan).get_hash();
        let given = hash(b"a large file");
        let size = StorageUnits::from_bytes(data.len() as u64);
        let meta = TrackMeta {
            value_kind: ValueKind::Coded,
            size,
            state: TrackState::Registered,
            value_hash: encoding_hash,
        };
        let rows = [
            (to_key_input(NOTE_NAME, ContentType::Unknown, size), KeyKind::Name, hash(NOTE_NAME)),
            (KeyInput::Value(None), KeyKind::Value, encoding_hash),
            (KeyInput::Value(Some(given)), KeyKind::Value, given),
            (KeyInput::Chunk(given), KeyKind::Chunk, given),
        ];

        for (key_input, key_kind, key_hash) in rows {
            let sent = sent_coded(&client, &tape_key, key_input, &data);
            let mut event = written_event(&tape_key);
            event.track_hash = expected_leaf(&event, key_kind, key_hash, meta).get_hash();

            let (written, _) = coded_written(sent, &[event]).expect("matching event");

            assert_eq!(written.key_kind_enum(), Some(key_kind));
            assert_eq!(written.key_hash, key_hash);
            assert_eq!(written.value_hash, encoding_hash);
            assert!(written.is_coded());
        }
        assert_ne!(encoding_hash, plan.commitment_hash);
    }

    /// The leaf the program writes for a register, built by hand from the event
    fn expected_leaf(
        event: &TrackWritten,
        key_kind: KeyKind,
        key_hash: Hash,
        meta: TrackMeta,
    ) -> CompressedTrack {
        CompressedTrack {
            tape: event.tape,
            tape_number: event.tape_number,
            track_number: event.track_number,
            size: meta.size,
            group: event.group,
            key_hash,
            value_hash: meta.value_hash,
            key_kind: key_kind as u8,
            value_kind: meta.value_kind as u8,
            state: meta.state as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
        }
    }
}
