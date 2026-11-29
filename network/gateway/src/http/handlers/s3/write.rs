//! S3 write context: delegate-signed writes through the SDK write engine.
//!
//! S3 writes (PutObject/DeleteObject/multipart) are authorized by a configured
//! Ed25519 *delegate* keypair (`gateway.s3.delegate_key`) rather than by each
//! tape's own authority key, which the gateway never holds.

use std::path::Path;
use std::sync::Arc;

use arc_swap::ArcSwap;
use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_core::share::{unix_now, ShareToken, ALL_TRACKS};
use tape_core::types::tls::NetworkTlsPubkey;
use tape_core::types::{ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_crypto::ed25519::{Keypair, Pubkey};
use tape_crypto::Hash;
use tape_digest::content_digest::ContentDigest;
use tape_node::context::NodeContext;
use tape_node::core::error::NodeError;
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::encryption_key::EncryptionKey;
use tape_privacy::keys::read_key::ReadKey;
use tape_protocol::Api;
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::helpers::load_ed25519_keypair;
use tape_sdk::keys::operator::{TapeDelegate, TapeOperator};
use tape_sdk::bootstrap::Reputation;
use tape_sdk::object::{ObjectBatchItem, ObjectReceipt};
use tape_sdk::track::plan::UploadPlan;
use tape_sdk::config::WriteOptions;
use tape_sdk::{ReadOptions, Tapedrive};
use tape_store::ops::TapeOps;
use tokio::io::AsyncRead;
use zeroize::Zeroizing;

use crate::http::handlers::share::{with_tape_privacy, SELF_SHARE_TTL};

/// Delegate signing context for the S3 write path.
pub struct S3WriteContext {
    /// Solana-compatible 64-byte encoding of the delegate keypair, wiped on drop.
    delegate_bytes: Zeroizing<[u8; 64]>,
    /// Public key of the delegate.
    delegate_pubkey: Pubkey,
    /// Peer reputation shared across requests.
    ///
    /// A client is rebuilt per S3 write, so without a shared table here every
    /// request would order peers from an empty one and learn nothing.
    reputation: Arc<Reputation>,
}

impl S3WriteContext {
    /// Load the delegate keypair from a Solana-compatible JSON keypair file.
    pub fn load(path: &Path) -> Result<Self, NodeError> {
        let keypair = load_ed25519_keypair(path)
            .map_err(|error| NodeError::Keypair(format!("s3 delegate key {path:?}: {error}")))?;
        Ok(Self {
            delegate_bytes: Zeroizing::new(keypair.to_keypair_bytes()),
            delegate_pubkey: keypair.pubkey(),
            reputation: Arc::new(Reputation::detached()),
        })
    }

    /// The delegate identity as an Address.
    pub fn delegate_address(&self) -> Address {
        Address::from(self.delegate_pubkey)
    }

    /// Reconstruct an owned delegate Keypair to sign one set of transactions.
    /// Short-lived (per write); callers should let it drop promptly.
    fn delegate_keypair(&self) -> Result<Keypair, TapedriveError> {
        Keypair::from_keypair_bytes(*self.delegate_bytes).map_err(|error| {
            TapedriveError::InvalidArgument(format!(
                "delegate keypair reconstruction failed: {error}"
            ))
        })
    }

    /// Sign a share token as the tape's delegate, for one reader on one `key_hash`
    ///
    /// Nodes accept it only for tapes that delegate to this key; the caller checks that first.
    pub fn issue_share_token(
        &self,
        tape: Address,
        key_hash: Hash,
        reader: NetworkTlsPubkey,
        nonce: Hash,
        expiry: i64,
    ) -> Result<ShareToken, TapedriveError> {
        Ok(ShareToken::issue(
            &self.delegate_keypair()?,
            tape,
            key_hash,
            reader,
            nonce,
            expiry,
        ))
    }

    /// Build an SDK `Tapedrive`` write client over the gateway's shared node
    /// resources, with the delegate as fee payer.
    fn client<Db, Cluster, Blockchain>(
        &self,
        context: &NodeContext<Db, Cluster, Blockchain>,
    ) -> Result<Tapedrive<Blockchain, Cluster>, TapedriveError>
    where
        Db: Store,
        Cluster: Api,
        Blockchain: Rpc,
    {
        Ok(Tapedrive::from_parts(
            ArcSwap::new(context.state()),
            context.peer_manager.clone(),
            context.api.clone(),
            context.rpc.clone(),
            Some(self.delegate_keypair()?),
        )
        .with_reputation(self.reputation.clone()))
    }

    /// Build the delegate operator bound to a specific target `tape`.
    fn operator(&self, tape: Address) -> Result<TapeDelegate, TapedriveError> {
        Ok(TapeDelegate::new(self.delegate_keypair()?, tape))
    }

    /// Build the delegate operator of `tape` that holds the tape's encryption key, so the SDK encrypts what it writes
    fn operator_with_encryption_key(
        &self,
        tape: Address,
        encryption_key: &EncryptionKey,
    ) -> Result<TapeDelegate, TapedriveError> {
        let mut operator = self.operator(tape)?;
        operator.set_encryption_key(EncryptionKey::new(*encryption_key.as_bytes()));

        Ok(operator)
    }

    /// Derive the read key of a whole tape from the tape's encryption key
    pub fn derive_read_key(
        &self,
        tape: Address,
        encryption_key: &EncryptionKey,
    ) -> Result<ReadKey, TapedriveError> {
        let operator = self.operator_with_encryption_key(tape, encryption_key)?;
        let read_key = operator.derive_read_key()?;

        Ok(read_key.ok_or(PrivacyError::MissingKey)?)
    }

    /// The options of one write to `tape`: its own `flags`, and the private flag when the store shows the tape as private
    fn write_options<Db, Cluster, Blockchain>(
        &self,
        context: &NodeContext<Db, Cluster, Blockchain>,
        tape: Address,
        flags: u64,
    ) -> Result<WriteOptions, TapedriveError>
    where
        Db: Store,
        Cluster: Api,
        Blockchain: Rpc,
    {
        let in_store = context
            .store
            .get_tape(tape)
            .map_err(|error| TapedriveError::InvalidArgument(format!("get tape: {error}")))?;
        let info = context.pending.apply_to_tape(tape, in_store);

        Ok(WriteOptions {
            flags: with_tape_privacy(info.as_ref(), flags),
            ..WriteOptions::default()
        })
    }

    /// Write an in-memory object to `tape` as the delegate, returning its ETag and track.
    ///
    /// `existing` is the object's current track address, if the caller resolved
    /// it (an S3 overwrite). A single-track write then resumes a matching
    /// incomplete track, skips a matching complete one, or overwrites and
    /// deletes a differing one, instead of always appending a duplicate.
    /// `plan` is the PUT's encode of these bytes, when it is still held.
    /// Every track the write registers gets `flags` added to its tape's flags.
    pub async fn write_object<Db, Cluster, Blockchain>(
        &self,
        context: &NodeContext<Db, Cluster, Blockchain>,
        tape: Address,
        name: &[u8],
        content_type: ContentType,
        data: &[u8],
        existing: Option<Address>,
        plan: Option<UploadPlan>,
        flags: u64,
    ) -> Result<(Hash, Address), TapedriveError>
    where
        Db: Store,
        Cluster: Api,
        Blockchain: Rpc,
    {
        let options = self.write_options(context, tape, flags)?;
        let client = self.client(context)?.with_write_options(options);
        let operator = self.operator(tape)?;

        // The canonical ETag, the same one the object index will record, so
        // a client is never told one value now and served another once the
        // index catches up.
        let name = std::str::from_utf8(name)
            .map_err(|error| TapedriveError::InvalidArgument(format!("object name: {error}")))?;
        let receipt = client
            .write_or_resume_track_as(&operator, name, content_type, data, existing, plan)
            .await?;

        Ok((receipt.etag, receipt.address))
    }

    /// Write a run of in-memory objects to `tape` as the delegate in one batch, one receipt per object in order
    ///
    /// Every object's track gets `flags` added to its tape's flags.
    pub async fn write_objects<Db, Cluster, Blockchain>(
        &self,
        context: &NodeContext<Db, Cluster, Blockchain>,
        tape: Address,
        objects: Vec<ObjectBatchItem>,
        flags: u64,
    ) -> Result<Vec<ObjectReceipt>, TapedriveError>
    where
        Db: Store,
        Cluster: Api,
        Blockchain: Rpc,
    {
        let options = self.write_options(context, tape, flags)?;
        let client = self.client(context)?.with_write_options(options);
        let operator = self.operator(tape)?;
        client.put_objects_batch(&operator, objects).await
    }

    /// Stream a large object onto chunk tracks as the delegate, bounded in memory.
    ///
    /// With `resume`, the write lists the tape first and finishes or reuses the
    /// tracks that already hold this content, segment by segment.
    /// The manifest track and every chunk track get `flags` added to the tape's flags.
    pub async fn write_object_stream<Db, Cluster, Blockchain, Reader>(
        &self,
        context: &NodeContext<Db, Cluster, Blockchain>,
        tape: Address,
        name: &[u8],
        content_type: ContentType,
        size: StorageUnits,
        reader: Reader,
        resume: bool,
        flags: u64,
    ) -> Result<(Hash, Address), TapedriveError>
    where
        Db: Store,
        Cluster: Api,
        Blockchain: Rpc,
        Reader: AsyncRead + Unpin,
    {
        let options = WriteOptions {
            resume,
            ..self.write_options(context, tape, flags)?
        };
        let client = self.client(context)?.with_write_options(options);
        let operator = self.operator(tape)?;
        let receipt = client
            .write_named_stream_as(&operator, name, content_type, size, reader)
            .await?;
        Ok((receipt.etag, receipt.manifest))
    }

    /// Stream a large private object as the delegate, encrypted by the SDK under the tape's encryption key
    ///
    /// `name` is the plain name and `size` the plain size. The object lands
    /// under its encrypted name at its encrypted size. The encryption draws a
    /// random number, since the reader can be read once, so a repeat stores
    /// other bytes.
    pub async fn write_encrypted_stream<Db, Cluster, Blockchain, Reader>(
        &self,
        context: &NodeContext<Db, Cluster, Blockchain>,
        tape: Address,
        encryption_key: &EncryptionKey,
        name: &[u8],
        content_type: ContentType,
        size: StorageUnits,
        reader: Reader,
        flags: u64,
    ) -> Result<(Hash, Address), TapedriveError>
    where
        Db: Store,
        Cluster: Api,
        Blockchain: Rpc,
        Reader: AsyncRead + Unpin,
    {
        let options = self.write_options(context, tape, flags)?;
        let client = self.client(context)?.with_write_options(options);
        let operator = self.operator_with_encryption_key(tape, encryption_key)?;
        let receipt = client
            .write_named_stream_as(&operator, name, content_type, size, reader)
            .await?;
        Ok((receipt.etag, receipt.manifest))
    }

    /// Stream a large private object as the delegate, encrypted from its content so a repeat stores the same bytes
    ///
    /// `digest` is the hash pass over the bytes `reader` gives, and `name` is
    /// the plain name. With `resume`, the write finishes or reuses the tracks
    /// an earlier write of the same bytes left on the tape.
    pub async fn write_repeatable_stream<Db, Cluster, Blockchain, Reader>(
        &self,
        context: &NodeContext<Db, Cluster, Blockchain>,
        tape: Address,
        encryption_key: &EncryptionKey,
        name: &[u8],
        content_type: ContentType,
        digest: ContentDigest,
        reader: Reader,
        resume: bool,
        flags: u64,
    ) -> Result<(Hash, Address), TapedriveError>
    where
        Db: Store,
        Cluster: Api,
        Blockchain: Rpc,
        Reader: AsyncRead + Unpin,
    {
        let options = WriteOptions {
            resume,
            ..self.write_options(context, tape, flags)?
        };
        let client = self.client(context)?.with_write_options(options);
        let operator = self.operator_with_encryption_key(tape, encryption_key)?;
        let receipt = client
            .write_named_stream_with_digest(&operator, name, content_type, digest, reader)
            .await?;
        Ok((receipt.etag, receipt.manifest))
    }

    /// Delete the file at `track` on `tape` as the delegate, with the chunk tracks of a large one
    ///
    /// A large private file's manifest sits behind the read gate, so the
    /// delegate signs this gateway a share token for the read.
    pub async fn delete_object<Db, Cluster, Blockchain>(
        &self,
        context: &NodeContext<Db, Cluster, Blockchain>,
        tape: Address,
        track: Address,
    ) -> Result<(), TapedriveError>
    where
        Db: Store,
        Cluster: Api,
        Blockchain: Rpc,
    {
        let client = self.client(context)?;
        let in_store = context
            .store
            .get_tape(tape)
            .map_err(|error| TapedriveError::InvalidArgument(format!("get tape: {error}")))?;
        let client = match context.pending.apply_to_tape(tape, in_store) {
            Some(info) => {
                let expiry = unix_now().saturating_add(SELF_SHARE_TTL.as_secs() as i64);
                let reader = context.tls_pubkey();
                let token = self.issue_share_token(tape, ALL_TRACKS, reader, info.nonce, expiry)?;
                let options = ReadOptions {
                    share_token: Some(token),
                    ..client.read_options
                };
                client.with_read_options(options)
            }
            None => client,
        };
        let operator = self.operator(tape)?;

        client.delete_object_as(&operator, track).await
    }
}
