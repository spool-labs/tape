use std::sync::Arc;

use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_node::context::NodeContext;
use tape_protocol::Api;
use tape_sdk::bootstrap::Reputation;

use crate::admission::{AdmitAll, Admission};
use crate::blacklist::denials::GatewayBlacklists;
use crate::encryption_keys::EncryptionKeys;
use crate::staging::StagingStore;
use crate::cache::GatewaySliceCache;
use crate::share_tokens::ConfiguredShareTokens;
use crate::http::handlers::s3::accounting::Accounting;
use crate::http::handlers::s3::write::S3WriteContext;
use crate::http::handlers::site::hosts::SiteHostBindings;
use crate::meter::GatewayMeter;
use tape_crypto::address::Address;

pub struct AppState<Db: Store, Cluster: Api, Blockchain: Rpc> {
    pub context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    pub slice_cache: Arc<GatewaySliceCache<Db>>,
    pub meter: Arc<GatewayMeter>,
    /// Delegate signing context for the S3 write path. `None` on the native read
    /// listener and whenever `gateway.s3.delegate_key` is unset (writes
    /// unavailable). Shared (Arc) so it is cheap to clone with the state.
    pub write_ctx: Option<Arc<S3WriteContext>>,
    /// Address the S3 write path signs with, which tape owners delegate to; None without a delegate key
    pub s3_delegate: Option<Address>,
    /// Holds the encryption key of each tape listed in `gateway.s3.encryption_keys`. The S3
    /// listener encrypts and decrypts with them, and the native read listener holds none
    pub encryption_keys: Arc<EncryptionKeys>,
    /// Write-authorization accounting state: the ledger RMW lock and the on-chain
    /// precondition cache (see [`Accounting`]). Shared (Arc) across listeners.
    pub accounting: Arc<Accounting>,
    /// Admission gate consulted at the write chokepoint; injected by an
    /// embedder, everything else admits all writes
    pub admission: Arc<dyn Admission>,
    /// TXT-proven host bindings for self-serve site domains. `None` when
    /// txt domains are disabled or no system resolver is available.
    pub site_hosts: Option<Arc<SiteHostBindings>>,
    /// Writes acknowledged to the client but not yet applied on chain; reads serve from here first.
    pub staging: Arc<StagingStore<Db>>,
    /// Operator-configured share tokens, presented when fetching a private track's slices
    pub share_tokens: Arc<ConfiguredShareTokens>,
    /// Blacklists this gateway follows; reads of what they deny are refused.
    pub blacklists: Arc<GatewayBlacklists>,
    /// How each storage node has answered slice fetches, best first
    pub reputation: Arc<Reputation>,
}

impl<Db: Store, Cluster: Api, Blockchain: Rpc> AppState<Db, Cluster, Blockchain> {
    /// State for reads alone: no delegate signer, no write accounting, no site hosts
    pub fn reader(
        context: Arc<NodeContext<Db, Cluster, Blockchain>>,
        slice_cache: Arc<GatewaySliceCache<Db>>,
        meter: Arc<GatewayMeter>,
        staging: Arc<StagingStore<Db>>,
        blacklists: Arc<GatewayBlacklists>,
    ) -> Self {
        let share_tokens = Arc::new(ConfiguredShareTokens::from_config(&context.config.gateway.share_tokens));
        Self {
            context,
            slice_cache,
            meter,
            write_ctx: None,
            s3_delegate: None,
            encryption_keys: Arc::new(EncryptionKeys::default()),
            accounting: Arc::new(Accounting::new()),
            admission: Arc::new(AdmitAll),
            site_hosts: None,
            staging,
            share_tokens,
            blacklists,
            reputation: Arc::new(Reputation::detached()),
        }
    }
}

impl<Db: Store, Cluster: Api, Blockchain: Rpc> Clone for AppState<Db, Cluster, Blockchain> {
    fn clone(&self) -> Self {
        Self {
            context: self.context.clone(),
            slice_cache: self.slice_cache.clone(),
            meter: self.meter.clone(),
            write_ctx: self.write_ctx.clone(),
            s3_delegate: self.s3_delegate,
            encryption_keys: self.encryption_keys.clone(),
            accounting: self.accounting.clone(),
            admission: self.admission.clone(),
            site_hosts: self.site_hosts.clone(),
            staging: self.staging.clone(),
            share_tokens: self.share_tokens.clone(),
            blacklists: self.blacklists.clone(),
            reputation: self.reputation.clone(),
        }
    }
}

