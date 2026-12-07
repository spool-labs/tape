use std::sync::Arc;

use tape_core::system::NodeKind;
use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_blacklist::blacklists::Blacklists;
use tape_node::config::node::NodeConfig;
use tape_node::context::{AppContext, NodeContext};
use tape_node::core::startup::build_context;
use tape_node::core::channels::{
    downstream_channels, drain_block_channel, store_channel, DownstreamReceivers,
};
use tape_node::core::error::NodeError;
use tape_node::core::types::{ChannelName, ServiceName};
use tape_node::features::ingest::ingest_monitor;
use tape_node::features::ingest::ingestor::BlockIngestor;
use tape_node::features::bootstrap::{self, LiveStart};
use tape_node::features::replay::manager::ReplayManager;
use tape_node::features::state::manager::StateManager;
use tape_node::runtime::{bootstrap_with_status_listener, join_http_server};
use tape_node::supervisor::Supervisor;
use tape_protocol::Api;
use tape_store::ops::AuditOps;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn, Instrument};

use crate::admission::{AdmitAll, Admission};
use crate::blacklist::denials::GatewayBlacklists;
use crate::cache::GatewaySliceCache;
use crate::drain::health::DrainStatus;
use crate::drain::run::WriteDrain;
use crate::encryption_keys::EncryptionKeys;
use crate::http::handlers::s3::accounting::Accounting;
use crate::http::handlers::s3::write::S3WriteContext;
use crate::http::server::{load_delegate, GatewayHttpServer, GatewayS3AdminServer, GatewayS3Server};
use crate::meter::GatewayMeter;
use crate::staging::StagingStore;
use crate::store::GatewayStoreManager;


#[allow(clippy::too_many_arguments)]
async fn supervise_with_context<Db, Cluster, Blockchain>(
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    config: NodeConfig,
    admission: Arc<dyn Admission>,
    slice_cache: Arc<GatewaySliceCache<Db>>,
    meter: Arc<GatewayMeter>,
    staging: Arc<StagingStore<Db>>,
    blacklists: Arc<GatewayBlacklists>,
    write_ctx: Option<Arc<S3WriteContext>>,
    encryption_keys: Arc<EncryptionKeys>,
    start: LiveStart,
    cancel: CancellationToken,
    http_server: JoinHandle<Result<(), NodeError>>,
) -> Result<(), NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    // Destructure exhaustively: every downstream channel must be consumed or
    // drained, or the ingestor's fan-out fills its buffer and deadlocks.
    let (senders, DownstreamReceivers { state, assignment, replay, snapshot }) =
        downstream_channels();
    let (store_tx, store_rx) = store_channel();
    let mut supervisor = Supervisor::new(cancel.clone());

    #[cfg(feature = "metrics")]
    if context.config.metrics.enabled {
        tape_node::observe::register_block_channels(&senders, &store_tx);

        supervisor.spawn(
            ServiceName::ObserveStream,
            tape_node::observe::StreamPublisher::new(context.clone(), cancel.clone()).run(),
        );
    }

    supervisor.spawn(ServiceName::HttpServer, join_http_server(http_server));

    if config.gateway.s3.enabled {
        // One Accounting instance is shared by the S3 data plane and the admin
        // control plane, so their ledger and audit mutations serialize against a
        // single lock and draw from one monotonic audit-sequence counter.
        let accounting = Arc::new(Accounting::new());
        let next_audit_sequence = context
            .store
            .max_audit_sequence()
            .map_err(|error| NodeError::Store(error.to_string()))?
            .saturating_add(1);
        accounting.seed_audit_sequence(next_audit_sequence);

        let s3_server = GatewayS3Server::new(
            context.clone(),
            slice_cache.clone(),
            meter.clone(),
            staging.clone(),
            blacklists.clone(),
            write_ctx.clone(),
            encryption_keys,
            accounting.clone(),
            admission,
            config.gateway.s3.clone(),
            cancel.clone(),
        );
        supervisor.spawn(ServiceName::S3Server, s3_server.run());

        // Without a delegate key nothing can be written, so nothing queues either.
        let drain_status = Arc::new(DrainStatus::new());
        if let Some(write_ctx) = write_ctx {
            supervisor.spawn(
                ServiceName::S3WriteDrain,
                WriteDrain::new(
                    context.clone(),
                    write_ctx,
                    staging.clone(),
                    drain_status.clone(),
                    cancel.clone(),
                )
                .run(),
            );
        }

        // The write-authorization admin control plane runs on its own listener,
        // authenticated by an operator token. It is started only when that token
        // is configured, so an unauthenticated control surface is never exposed.
        if config.gateway.s3.write.admin.operator_token.is_some() {
            let admin_server = GatewayS3AdminServer::new(
                context.clone(),
                accounting.clone(),
                staging.clone(),
                drain_status,
                &config.gateway.s3,
                cancel.clone(),
            );
            supervisor.spawn(ServiceName::S3AdminServer, admin_server.run());
        } else {
            tracing::warn!(
                "s3 admin control plane disabled: no operator token configured \
                 (gateway.s3.write.admin.operator_token)"
            );
        }
    }

    supervisor.spawn(
        ServiceName::BlockIngestor,
        BlockIngestor::new(context.clone(), start, senders, cancel.clone()).run(),
    );

    supervisor.spawn(
        ServiceName::IngestMonitor,
        ingest_monitor::run(context.clone(), cancel.clone()),
    );

    supervisor.spawn(
        ServiceName::StateManager,
        StateManager::new(context.clone(), state, cancel.clone()).run(),
    );

    supervisor.spawn(
        ServiceName::ReplayManager,
        ReplayManager::new(context.clone(), replay, store_tx, cancel.clone()).run(),
    );

    supervisor.spawn(
        ServiceName::StoreManager,
        GatewayStoreManager::new(
            context.clone(),
            store_rx,
            slice_cache.clone(),
            blacklists.clone(),
            staging.clone(),
            cancel.clone(),
        )
        .run(),
    );

    supervisor.spawn(
        ServiceName::AssignmentManager,
        drain_block_channel(assignment, cancel.clone(), ChannelName::AssignmentManager),
    );

    supervisor.spawn(
        ServiceName::SnapshotManager,
        drain_block_channel(snapshot, cancel.clone(), ChannelName::SnapshotManager),
    );

    let outcome = supervisor.supervise().await;
    // The gateway writes the same store a node does, and the store settles its
    // tails only when something closes it after every writer has stopped.
    info!("closing store");
    if let Err(error) = context.store.inner().inner().close() {
        warn!(error = %error, "store close failed on shutdown");
    }
    outcome
}

pub async fn run_with_context<Db, Cluster, Blockchain>(
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    config: NodeConfig,
    admission: Arc<dyn Admission>,
) -> Result<(), NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    run_with_cancel(context, config, admission, CancellationToken::new()).await
}

pub async fn run_with_cancel<Db, Cluster, Blockchain>(
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    config: NodeConfig,
    admission: Arc<dyn Admission>,
    cancel: CancellationToken,
) -> Result<(), NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    // Load the optional S3 delegate key once at startup. When encryption_keys are
    // configured, a missing or unreadable delegate key stops the gateway before a
    // listener binds; otherwise a failed delegate load degrades to read-only.
    let write_ctx = if !config.gateway.s3.encryption_keys.is_empty() {
        let delegate_key = config.gateway.s3.delegate_key.as_deref().ok_or_else(|| {
            NodeError::Config(
                "gateway.s3.encryption_keys needs gateway.s3.delegate_key".to_string(),
            )
        })?;
        let ctx = S3WriteContext::load(delegate_key)?;
        info!(delegate = %ctx.delegate_address(), "s3 delegate signer loaded");
        Some(Arc::new(ctx))
    } else {
        load_delegate(&config.gateway.s3)
    };
    let s3_delegate = write_ctx.as_ref().map(|ctx| ctx.delegate_address());

    // A key file that can't be loaded stops the gateway here, before a listener binds.
    let encryption_keys = Arc::new(EncryptionKeys::try_load_with_delegate(
        &config.gateway.s3,
        write_ctx.is_some(),
    )?);

    // The slice cache and per-IP meter are built once and shared by the native
    // read listener and the S3 listener, so the disk-cache budget and the rate
    // limit are each enforced once across both rather than twice.
    let blacklists = Blacklists::try_new(context.config.gateway.blacklists.clone())
        .map_err(|error| NodeError::Config(format!("gateway.blacklists: {error}")))?;
    let blacklists = Arc::new(GatewayBlacklists::new(blacklists));
    let slice_cache = Arc::new(
        GatewaySliceCache::new(
            context.store.clone(),
            context.config.gateway.cache.clone(),
            blacklists.clone(),
        )
        .map_err(|error| NodeError::Store(error.to_string()))?,
    );
    let meter = Arc::new(GatewayMeter::new(context.config.gateway.metering.clone()));
    // One write queue across both listeners, so an object written on the S3
    // listener is readable and listable on the native one straight away.
    let staging = Arc::new(
        StagingStore::try_new(context.store.clone())
            .map_err(|error| NodeError::Store(error.to_string()))?,
    );

    let http_server = GatewayHttpServer::new(
        context.clone(),
        slice_cache.clone(),
        meter.clone(),
        staging.clone(),
        blacklists.clone(),
        s3_delegate,
        config.http.clone(),
        cancel.clone(),
    );
    let http_server = tokio::spawn(http_server.run().in_current_span());
    let (start, http_server) = bootstrap_with_status_listener(
        bootstrap::run_with_persist(&context, &config, &cancel, crate::store::persist_batch::<Db>),
        http_server,
        &cancel,
    )
    .await?;
    supervise_with_context(
        context,
        config,
        admission,
        slice_cache,
        meter,
        staging,
        blacklists,
        write_ctx,
        encryption_keys,
        start,
        cancel,
        http_server,
    )
    .await
}

pub async fn run_application(config: NodeConfig) -> Result<(), NodeError> {
    let context: AppContext = build_context(&config, NodeKind::Gateway).await?;
    run_with_context(context, config, Arc::new(AdmitAll)).await
}
