//! Builds, sends and resolves the on-chain register of inline and coded tracks

use std::future::Future;
use std::time::Duration;

use solana_hash::Hash as Blockhash;
use solana_instruction::Instruction;
use tracing::warn;

use tape_api::compute::{MAX_COMPUTE_UNIT_LIMIT, TRACK_WRITE_CU};
use tape_api::event::TrackWritten;
use tape_api::instruction::{build_track_write_ix, track_write_ix_len, MAX_INLINE_WRITE};
use tape_blocks::{parse_event_data, TapedriveEvent};
use tape_core::prelude::{BlobEncoding, CompressedTrack, StorageUnits};
use tape_core::track::data::{
    track_key, BlobData, BlobDataSlice, BlobInfo, TrackMeta, TrackObjectInfo,
};
use tape_core::types::ContentType;
use tape_crypto::prelude::{Address, Hash};
use tape_protocol::Api;
use tape_retry::{retry, RetryConfig};
use tape_rpc::{
    CommitmentLevel, EncodedConfirmedTransactionWithStatusMeta, Rpc, RpcError, SentTransaction,
    TransactionError,
};
use tape_rpc_client::{parse_tape_error, sign_transaction};

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::metrics::{Operation, Phase};
use crate::progress::Step;
use crate::tapedrive::Tapedrive;
use crate::track::plan::{encode_blob, plan_blob, UploadPlan};
use crate::track::write::WrittenTrack;

/// Most registers one transaction holds, by its compute budget
const MAX_REGISTERS_PER_TRANSACTION: usize = (MAX_COMPUTE_UNIT_LIMIT / TRACK_WRITE_CU) as usize;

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
    Raw(SentRaw),
    Blob(Box<SentBlob>),
}

impl SentRegister {
    /// The transaction this register went out in
    pub(crate) fn signature(&self) -> SentTransaction {
        match self {
            SentRegister::Raw(raw) => raw.signature,
            SentRegister::Blob(blob) => blob.signature,
        }
    }
}

/// A register whose event came back, whichever shape it registered.
pub(crate) enum ResolvedRegister {
    Raw(WrittenTrack),
    Blob(WrittenTrack, Box<UploadPlan>),
}

/// A submitted inline-track registration whose confirmed event has not yet
/// been resolved. Batch writers submit these at processed commitment so later
/// registrations can overlap the confirmation wait without losing track order.
pub(crate) struct SentRaw {
    signature: SentTransaction,
    event: usize,
    key: Hash,
    kind: u64,
    state: u64,
    size: StorageUnits,
    value_hash: Hash,
}

/// A registered blob whose transaction has been sent but whose TrackWritten
/// event has not been resolved yet.
pub(crate) struct SentBlob {
    signature: SentTransaction,
    event: usize,
    blob: BlobEncoding,
    key: Hash,
    plan: UploadPlan,
}

pub(crate) fn inline_write_fits(name: &[u8], payload_len: usize) -> bool {
    let object_name_len = (!name.is_empty()).then_some(name.len());

    track_write_ix_len(payload_len, object_name_len)
        .is_some_and(|len| len <= inline_write_data_limit())
}

pub(crate) async fn submit_raw<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    raw: &[u8],
    operation: Operation,
    flags: u64,
) -> Result<WrittenTrack, TapedriveError> {
    submit_raw_with_logical_size(
        client,
        tape_key,
        name,
        content_type,
        StorageUnits::from_bytes(raw.len() as u64),
        raw,
        operation,
        flags,
    )
    .await
}

pub(crate) async fn submit_raw_with_logical_size<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    logical_size: StorageUnits,
    raw: &[u8],
    operation: Operation,
    flags: u64,
) -> Result<WrittenTrack, TapedriveError> {
    let timer = client
        .timer(operation, Phase::Register)
        .bytes(raw.len() as u64)
        .chunks(1);

    let result = send_raw(
        client,
        tape_key,
        name,
        content_type,
        logical_size,
        raw,
        flags,
    )
    .await;

    timer.finish_result(&result);
    result
}

pub(crate) async fn submit_blob<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: Vec<u8>,
    operation: Operation,
    flags: u64,
) -> Result<(WrittenTrack, UploadPlan), TapedriveError> {
    let logical_size = StorageUnits::from_bytes(data.len() as u64);
    submit_blob_with_logical_size(
        client,
        tape_key,
        name,
        content_type,
        logical_size,
        data,
        operation,
        flags,
    )
    .await
}

pub(crate) async fn submit_blob_with_logical_size<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    logical_size: StorageUnits,
    data: Vec<u8>,
    operation: Operation,
    flags: u64,
) -> Result<(WrittenTrack, UploadPlan), TapedriveError> {
    let plan = encode_blob(client, data, operation).await?;
    register_blob(
        client,
        tape_key,
        name,
        content_type,
        logical_size,
        plan,
        operation,
        flags,
    )
    .await
}

/// Register an already-encoded blob on-chain.
pub(crate) async fn register_blob<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    logical_size: StorageUnits,
    plan: UploadPlan,
    operation: Operation,
    flags: u64,
) -> Result<(WrittenTrack, UploadPlan), TapedriveError> {
    let register_timer = client
        .timer(operation, Phase::Register)
        .bytes(plan.storage_units.to_bytes())
        .chunks(1);
    let result = send_blob(
        client,
        tape_key,
        name,
        content_type,
        logical_size,
        plan,
        flags,
    )
    .await;
    register_timer.finish_result(&result);
    result
}

pub(crate) async fn register_blob_processed<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    logical_size: StorageUnits,
    plan: UploadPlan,
    operation: Operation,
    flags: u64,
) -> Result<SentBlob, TapedriveError> {
    let register = prepare_blob_register(
        client,
        tape_key,
        name,
        content_type,
        logical_size,
        plan,
        flags,
    )?;
    let sent = send_registers(client, tape_key, vec![register], operation).await?;

    match sent.into_iter().next() {
        Some(SentRegister::Blob(sent)) => Ok(*sent),
        Some(SentRegister::Raw(_)) | None => Err(TapedriveError::InvalidArgument(
            "coded register came back as another shape".into(),
        )),
    }
}

/// Build the register transaction for an inline track.
pub(crate) fn prepare_raw_register<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    logical_size: StorageUnits,
    raw: &[u8],
    flags: u64,
) -> Result<PreparedRegister, TapedriveError> {
    let payer = client.payer()?;
    let data = BlobDataSlice::Inline(raw);
    let meta = TrackMeta::inline(raw);
    let key = track_key(name, &data);
    let object = track_object(name, content_type, logical_size);
    let instruction = build_track_write_ix(
        payer.pubkey().into(),
        tape_key.pubkey().into(),
        tape_key.address(),
        BlobInfo {
            object,
            data: BlobData::Inline(raw.to_vec()),
        },
        flags,
    )
    .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))?;

    Ok(PreparedRegister {
        instruction,
        payload: RegisterPayload::Raw {
            key,
            kind: meta.kind as u64,
            state: meta.state as u64,
            size: meta.size,
            value_hash: meta.value_hash,
        },
        bytes: raw.len() as u64,
        unit: None,
    })
}

/// Build the register transaction for an encoded blob.
pub(crate) fn prepare_blob_register<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    logical_size: StorageUnits,
    plan: UploadPlan,
    flags: u64,
) -> Result<PreparedRegister, TapedriveError> {
    let payer = client.payer()?;
    let bytes = plan.storage_units.to_bytes();
    let (instruction, blob, key) = build_blob_write(
        payer.pubkey().into(),
        tape_key,
        name,
        content_type,
        logical_size,
        &plan,
        flags,
    )?;

    Ok(PreparedRegister {
        instruction,
        payload: RegisterPayload::Blob {
            blob: Box::new(blob),
            key,
            plan: Box::new(plan),
        },
        bytes,
        unit: None,
    })
}

/// Send a run of registers in order, in as few transactions as hold them
pub(crate) async fn send_registers<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    registers: Vec<PreparedRegister>,
    operation: Operation,
) -> Result<Vec<SentRegister>, TapedriveError> {
    let count = registers.len();
    let mut transactions = Vec::new();
    let mut payloads = Vec::with_capacity(count);
    let mut units = Vec::new();
    let mut bytes = 0;
    for packed in pack_registers(client, tape_key, registers)? {
        let mut instructions = Vec::with_capacity(packed.len());
        let mut packed_units = Vec::with_capacity(packed.len());
        let mut packed_payloads = Vec::with_capacity(packed.len());
        for register in packed {
            instructions.push(register.instruction);
            packed_payloads.push(register.payload);
            packed_units.push(register.unit);
            bytes += register.bytes;
        }
        transactions.push(instructions);
        payloads.push(packed_payloads);
        units.push(packed_units);
    }

    let register = client
        .timer(operation, Phase::Register)
        .bytes(bytes)
        .chunks(count as u64);
    let sent = submit_registers(client, tape_key, transactions, &units).await;
    register.finish_result(&sent);

    let mut out = Vec::with_capacity(count);
    for (packed, signature) in payloads.into_iter().zip(sent?) {
        for (event, payload) in packed.into_iter().enumerate() {
            out.push(payload.into_sent(signature, event));
        }
    }

    Ok(out)
}

/// Split a run of registers into transactions in order, each as full as its size and compute budget allow
pub(crate) fn pack_registers<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    registers: Vec<PreparedRegister>,
) -> Result<Vec<Vec<PreparedRegister>>, TapedriveError> {
    let payer = client.payer()?;
    let tape_signer = tape_key.keypair();
    let mut packed: Vec<Vec<PreparedRegister>> = Vec::new();
    let mut instructions = Vec::with_capacity(MAX_REGISTERS_PER_TRANSACTION);
    for register in registers {
        if let Some(open) = packed.last_mut() {
            instructions.push(register.instruction.clone());
            let units = register_units(instructions.len());
            // The size check is all a sign needs, so any blockhash measures it.
            let is_fit = instructions.len() <= MAX_REGISTERS_PER_TRANSACTION
                && sign_transaction(payer, &[tape_signer], units, &instructions, Blockhash::default())
                    .is_ok();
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
            SentRegister::Raw(raw) => ResolvedRegister::Raw(raw_written(raw, &events)?),
            SentRegister::Blob(blob) => {
                let (written, plan) = blob_written(*blob, &events)?;
                ResolvedRegister::Blob(written, Box::new(plan))
            }
        });
    }
    Ok(resolved)
}

/// Resolve a sent register transaction into its written track. Waits until
/// the transaction is queryable, so this carries the confirmed-level wait for
/// registers sent at processed level.
pub(crate) async fn resolve_sent_blob<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    sent: SentBlob,
) -> Result<(WrittenTrack, UploadPlan), TapedriveError> {
    let events = fetch_track_written_events(client, &sent.signature).await?;
    blob_written(sent, &events)
}

/// What a register's track row is made of once its event comes back. The
/// event carries the flags, since the tape adds its own to the write's.
enum RegisterPayload {
    Raw {
        key: Hash,
        kind: u64,
        state: u64,
        size: StorageUnits,
        value_hash: Hash,
    },
    Blob {
        blob: Box<BlobEncoding>,
        key: Hash,
        plan: Box<UploadPlan>,
    },
}

impl RegisterPayload {
    fn into_sent(self, signature: SentTransaction, event: usize) -> SentRegister {
        match self {
            RegisterPayload::Raw { key, kind, state, size, value_hash } => {
                SentRegister::Raw(SentRaw {
                    signature,
                    event,
                    key,
                    kind,
                    state,
                    size,
                    value_hash,
                })
            }
            RegisterPayload::Blob { blob, key, plan } => SentRegister::Blob(Box::new(
                SentBlob { signature, event, blob: *blob, key, plan: *plan },
            )),
        }
    }
}

fn inline_write_data_limit() -> usize {
    track_write_ix_len(MAX_INLINE_WRITE, None)
        .expect("unnamed inline track write size should fit usize")
}

async fn send_raw<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    logical_size: StorageUnits,
    raw: &[u8],
    flags: u64,
) -> Result<WrittenTrack, TapedriveError> {
    let payer = client.payer()?;
    let tape_signer = tape_key.keypair();
    let data = BlobDataSlice::Inline(raw);
    let key = track_key(name, &data);
    let object = track_object(name, content_type, logical_size);

    let write_ix = build_track_write_ix(
        payer.pubkey().into(),
        tape_key.pubkey().into(),
        tape_key.address(),
        BlobInfo {
            object,
            data: BlobData::Inline(raw.to_vec()),
        },
        flags,
    )
    .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))?;

    let signature = client
        .rpc()
        .send_instructions_with_signers_and_compute_unit_limit(
            payer,
            TRACK_WRITE_CU,
            vec![write_ix],
            &[tape_signer],
            client.rpc().rpc().commitment(),
            true,
        )
        .await?;

    let written = fetch_track_written_event(client, &signature).await?;
    let track_address: Address = written.track;
    let meta = TrackMeta::inline(raw);
    let track = CompressedTrack {
        tape: written.tape,
        tape_number: written.tape_number,
        track_number: written.track_number,
        key,
        kind: meta.kind as u64,
        state: meta.state as u64,
        flags: written.flags,
        size: meta.size,
        group: written.group,
        value_hash: meta.value_hash,
    };

    debug_assert_eq!(track.get_hash(), written.track_hash);

    Ok(WrittenTrack {
        address: track_address,
        track,
    })
}

async fn send_blob<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    logical_size: StorageUnits,
    plan: UploadPlan,
    flags: u64,
) -> Result<(WrittenTrack, UploadPlan), TapedriveError> {
    let payer = client.payer()?;
    let tape_signer = tape_key.keypair();
    let (write_ix, blob, key) =
        build_blob_write(
        payer.pubkey().into(),
        tape_key,
        name,
        content_type,
        logical_size,
        &plan,
        flags,
    )?;

    let signature = client
        .rpc()
        .send_instructions_with_signers_and_compute_unit_limit(
            payer,
            TRACK_WRITE_CU,
            vec![write_ix],
            &[tape_signer],
            client.rpc().rpc().commitment(),
            true,
        )
        .await?;

    resolve_sent_blob(client, SentBlob { signature, event: 0, blob, key, plan }).await
}

fn build_blob_write(
    payer: Address,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    logical_size: StorageUnits,
    plan: &UploadPlan,
    flags: u64,
) -> Result<(Instruction, BlobEncoding, Hash), TapedriveError> {
    let blob = plan_blob(plan);

    let key = track_key(name, &BlobDataSlice::Coded(blob));
    let object = track_object(name, content_type, logical_size);
    let write_ix = build_track_write_ix(
        payer,
        tape_key.pubkey().into(),
        tape_key.address(),
        BlobInfo {
            object,
            data: BlobData::Coded(blob),
        },
        flags,
    )
    .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))?;

    Ok((write_ix, blob, key))
}

fn track_object(
    name: &[u8],
    content_type: ContentType,
    logical_size: StorageUnits,
) -> Option<TrackObjectInfo> {
    if name.is_empty() {
        None
    } else {
        Some(TrackObjectInfo {
            name: name.to_vec(),
            content_type,
            logical_size,
        })
    }
}

/// Submit the run and hand back a signature per transaction, in order.
///
/// `units` holds each register's unit of its transfer, where it has one, and
/// the client's progress hears of each as its register goes out.
async fn submit_registers<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    transactions: Vec<Vec<Instruction>>,
    units: &[Vec<Option<usize>>],
) -> Result<Vec<SentTransaction>, TapedriveError> {
    if client.rpc().rpc().is_tapesvm().await {
        return tapesvm_submit_registers(client, tape_key, transactions, units).await;
    }

    let payer = client.payer()?;
    let tape_signer = tape_key.keypair();
    let mut signatures = Vec::with_capacity(transactions.len());
    for (instructions, units) in transactions.into_iter().zip(units) {
        for unit in units.iter().flatten() {
            client.report(Step::Registering { unit: *unit });
        }
        signatures.push(
            client
                .rpc()
                .send_instructions_with_signers_and_compute_unit_limit(
                    payer,
                    register_units(instructions.len()),
                    instructions,
                    &[tape_signer],
                    CommitmentLevel::Processed,
                    true,
                )
                .await?,
        );
    }

    Ok(signatures)
}

/// Submit the run to tapesvm in one round trip, signed against one blockhash
///
/// tapesvm runs each send of a JSON-RPC batch before the next, so the run lands in order.
async fn tapesvm_submit_registers<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    transactions: Vec<Vec<Instruction>>,
    units: &[Vec<Option<usize>>],
) -> Result<Vec<SentTransaction>, TapedriveError> {
    let payer = client.payer()?;
    let tape_signer = tape_key.keypair();
    let mut signatures = Vec::with_capacity(transactions.len());
    for unit in units.iter().flatten().flatten() {
        client.report(Step::Registering { unit: *unit });
    }
    let blockhash = client.rpc().rpc().get_latest_blockhash().await?;
    let mut signed = Vec::with_capacity(transactions.len());
    for instructions in transactions {
        signed.push(sign_transaction(
            payer,
            &[tape_signer],
            register_units(instructions.len()),
            &instructions,
            blockhash.hash,
        )?);
    }
    let transactions = signed;

    for (index, sent) in client
        .rpc()
        .rpc()
        .send_transactions(&transactions)
        .await?
        .into_iter()
        .enumerate()
    {
        match sent {
            Ok(txid) => signatures.push(SentTransaction {
                txid,
                last_valid: blockhash.last_valid,
            }),
            Err(err) => {
                warn!(
                    index,
                    entries = transactions.len(),
                    verdict = ?parse_tape_error(&err),
                    %err,
                    "register run refused",
                );
                return Err(TapedriveError::Rpc(err));
            }
        }
    }

    Ok(signatures)
}

/// The compute budget of a transaction that holds `count` registers
fn register_units(count: usize) -> u32 {
    TRACK_WRITE_CU.saturating_mul(u32::try_from(count).unwrap_or(u32::MAX))
}

/// Build an inline register's track from its transaction's events
fn raw_written(sent: SentRaw, events: &[TrackWritten]) -> Result<WrittenTrack, TapedriveError> {
    let written = events.get(sent.event).ok_or(TapedriveError::NotFound)?;
    let track = CompressedTrack {
        tape: written.tape,
        tape_number: written.tape_number,
        track_number: written.track_number,
        key: sent.key,
        kind: sent.kind,
        state: sent.state,
        flags: written.flags,
        size: sent.size,
        group: written.group,
        value_hash: sent.value_hash,
    };
    check_event(&track, written)?;
    Ok(WrittenTrack {
        address: written.track,
        track,
    })
}

/// Build a coded register's track from its transaction's events
fn blob_written(
    sent: SentBlob,
    events: &[TrackWritten],
) -> Result<(WrittenTrack, UploadPlan), TapedriveError> {
    let written = events.get(sent.event).ok_or(TapedriveError::NotFound)?;
    let track_address: Address = written.track;
    let meta = BlobDataSlice::Coded(sent.blob).meta(sent.plan.profile)
        .ok_or(TapedriveError::InvalidArgument("invalid blob commitment".into()))?;

    let track = CompressedTrack {
        tape: written.tape,
        tape_number: written.tape_number,
        track_number: written.track_number,
        key: sent.key,
        kind: meta.kind as u64,
        state: meta.state as u64,
        flags: written.flags,
        size: meta.size,
        group: written.group,
        value_hash: meta.value_hash,
    };

    check_event(&track, written)?;

    Ok((
        WrittenTrack {
            address: track_address,
            track,
        },
        sent.plan,
    ))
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

async fn fetch_track_written_event<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    signature: &SentTransaction,
) -> Result<TrackWritten, TapedriveError> {
    fetch_track_written_events(client, signature)
        .await?
        .into_iter()
        .next()
        .ok_or(TapedriveError::NotFound)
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

    extract_track_written_events(&transaction)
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
        simulated: false,
    })?;

    retry(read_retry_config(), None, read).await
}

fn read_retry_config() -> RetryConfig {
    RetryConfig {
        base_delay: Duration::from_secs(1),
        max_delay: Duration::from_secs(4),
        max_retries: Some(6),
    }
}

fn extract_track_written_events(
    transaction: &EncodedConfirmedTransactionWithStatusMeta,
) -> Result<Vec<TrackWritten>, TapedriveError> {
    let logs = transaction
        .transaction
        .meta
        .as_ref()
        .and_then(|meta| meta.log_messages.as_ref().map(|logs| logs))
        .ok_or_else(|| TapedriveError::InvalidArgument("transaction missing log messages".into()))?;

    let mut events = Vec::new();
    for log in logs {
        if let Some(TapedriveEvent::TrackWritten(event)) = parse_event_data(log)
            .map_err(|error| TapedriveError::InvalidArgument(format!("parse event: {error}")))?
        {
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

    use rpc_litesvm::LiteSvmRpc;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::track::types::TrackFlags;
    use tape_crypto::ed25519::Keypair;
    use tape_crypto::tx::Txid;
    use tape_peer_http::HttpApi;

    use crate::keys::tape_key::TapeKey;
    use crate::testing::blob;
    use crate::track::plan::prepare_plan;

    use super::{
        build_track_write_ix, inline_write_fits, pack_registers, prepare_blob_register,
        prepare_raw_register, read_after_confirmation, register_units, sign_transaction, Address,
        BlobData, BlobInfo, Blockhash, ContentType, Duration, PreparedRegister, RpcError,
        StorageUnits, Tapedrive, MAX_INLINE_WRITE, MAX_REGISTERS_PER_TRANSACTION,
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

    // A payload over the program limit never becomes an instruction.
    #[test]
    fn oversized_payload_refused() {
        let write = |len: usize| {
            build_track_write_ix(
                Address::from([1; 32]),
                Address::from([2; 32]),
                Address::from([3; 32]),
                BlobInfo {
                    object: None,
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
        let name = b"object/name";
        let max_named_payload = (0..=MAX_INLINE_WRITE)
            .rev()
            .find(|payload_len| inline_write_fits(name, *payload_len))
            .expect("named inline payload should have some capacity");

        assert!(inline_write_fits(b"", MAX_INLINE_WRITE));
        assert!(!inline_write_fits(name, MAX_INLINE_WRITE));
        assert!(max_named_payload < MAX_INLINE_WRITE);
        assert!(inline_write_fits(name, max_named_payload));
        assert!(!inline_write_fits(name, max_named_payload + 1));
    }

    fn packing_client() -> Tapedrive<LiteSvmRpc, HttpApi> {
        Tapedrive::new(LiteSvmRpc::new(), Keypair::new(&mut rand::thread_rng()))
    }

    // Each packed run signs into one transaction, in input order.
    fn check_packed(
        client: &Tapedrive<LiteSvmRpc, HttpApi>,
        tape_key: &TapeKey,
        packed: &[Vec<PreparedRegister>],
        count: usize,
    ) {
        let payer = client.payer().expect("payer");
        let mut units = Vec::new();
        for run in packed {
            assert!(run.len() <= MAX_REGISTERS_PER_TRANSACTION, "a run stays in the compute budget");
            let instructions: Vec<_> = run.iter().map(|register| register.instruction.clone()).collect();
            sign_transaction(
                payer,
                &[tape_key.keypair()],
                register_units(run.len()),
                &instructions,
                Blockhash::default(),
            )
            .expect("a packed run fits one transaction");
            units.extend(run.iter().map(|register| register.unit().expect("unit")));
        }
        assert_eq!(units, (0..count).collect::<Vec<_>>(), "packing keeps input order");
    }

    // a full batch of small coded objects shares a few transactions
    #[test]
    fn coded_registers_pack() {
        let client = packing_client();
        let tape_key = TapeKey::generate();
        let registers = (0..32)
            .map(|index| {
                let plan = prepare_plan(TAPENET_PROFILE, &blob(4 * 1024)).expect("plan");
                prepare_blob_register(
                    &client,
                    &tape_key,
                    format!("site/assets/object-{index:02}.bin").as_bytes(),
                    ContentType::Unknown,
                    StorageUnits::from_bytes(4 * 1024),
                    plan,
                    TrackFlags::NONE,
                )
                .expect("register")
                .for_unit(index)
            })
            .collect();

        let packed = pack_registers(&client, &tape_key, registers).expect("pack");

        check_packed(&client, &tape_key, &packed, 32);
        assert!(packed.len() < 32 / 3, "{} transactions for 32 registers", packed.len());
    }

    // the largest inline writes still pack more than one to a transaction
    #[test]
    fn inline_registers_pack() {
        let client = packing_client();
        let tape_key = TapeKey::generate();
        let name = b"a.txt";
        let size = (0..=MAX_INLINE_WRITE)
            .rev()
            .find(|size| inline_write_fits(name, *size))
            .expect("an inline size");
        let registers = (0..8)
            .map(|index| {
                prepare_raw_register(
                    &client,
                    &tape_key,
                    name,
                    ContentType::TextPlain,
                    StorageUnits::from_bytes(size as u64),
                    &blob(size),
                    TrackFlags::NONE,
                )
                .expect("register")
                .for_unit(index)
            })
            .collect();

        let packed = pack_registers(&client, &tape_key, registers).expect("pack");

        check_packed(&client, &tape_key, &packed, 8);
        assert!(packed.len() < 8, "{} transactions for 8 registers", packed.len());
    }
}
