use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::serve::ListenerExt;
use axum::error_handling::HandleErrorLayer;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderName, Method, StatusCode, header};
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_node::config::gateway::S3Config;
use tape_node::config::http::HttpConfig;
use tape_node::context::NodeContext;
use tape_node::core::error::NodeError;
use tape_protocol::Api;
use tape_protocol::api::OBJECT_NAME_HEADER;
use tape_sdk::bootstrap::Reputation;
use tokio_util::sync::CancellationToken;
use tower::ServiceBuilder;
use tower::limit::ConcurrencyLimitLayer;
use tower::load_shed::LoadShedLayer;
use tower::timeout::TimeoutLayer;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::trace::TraceLayer;
use tracing::info;

use crate::admission::Admission;
use crate::blacklist::denials::GatewayBlacklists;
use crate::drain::health::DrainStatus;
use crate::cache::GatewaySliceCache;
use crate::encryption_keys::EncryptionKeys;
use crate::http::AppState;
use crate::http::handlers::site::hosts::SiteHostBindings;
use crate::http::request_id;
use crate::http::handlers::s3::{
    accounting::{Accounting, reservation_sweep_loop},
    admin::routes::{AdminState, admin_router},
    routes::router,
    sigv4::{verifier_from_config, shape_request},
    write::S3WriteContext,
};
use crate::http::handlers::{auth, health, object, site, track};
use crate::meter::GatewayMeter;
use crate::staging::StagingStore;

pub struct GatewayHttpServer<Db: Store, Cluster: Api, Blockchain: Rpc> {
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    slice_cache: Arc<GatewaySliceCache<Db>>,
    meter: Arc<GatewayMeter>,
    staging: Arc<StagingStore<Db>>,
    blacklists: Arc<GatewayBlacklists>,
    http_config: HttpConfig,
    cancel: CancellationToken,
}

impl<Db, Cluster, Blockchain> GatewayHttpServer<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    /// Build the native read listener over a slice cache and meter shared with
    /// the S3 listener, so the disk-cache budget and read rate limits are each
    /// enforced once across both listeners rather than twice.
    pub fn new(
        context: Arc<NodeContext<Db, Cluster, Blockchain>>,
        slice_cache: Arc<GatewaySliceCache<Db>>,
        meter: Arc<GatewayMeter>,
        staging: Arc<StagingStore<Db>>,
        blacklists: Arc<GatewayBlacklists>,
        http_config: HttpConfig,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            context,
            slice_cache,
            meter,
            staging,
            blacklists,
            http_config,
            cancel,
        }
    }

    pub(crate) fn build_router(&self) -> Router {
        // No route on this listener writes. Native private reads forward the client's
        // `Authorization: Tapedrive <ReadAuth>` verbatim; the optional delegate key is
        // loaded for consistency with S3 delegated reads.
        let write_ctx = load_delegate(&self.context.config.gateway.s3);
        let state = AppState {
            s3_delegate: write_ctx.as_ref().map(|ctx| ctx.delegate_address()),
            write_ctx,
            site_hosts: SiteHostBindings::from_config(self.context.config.gateway.site.txt_domains),
            ..AppState::reader(
                self.context.clone(),
                self.slice_cache.clone(),
                self.meter.clone(),
                self.staging.clone(),
                self.blacklists.clone(),
            )
        };
        let peer_body_limit = DefaultBodyLimit::max(self.http_config.peer_max_bytes);

        // Status routes serve while the gateway bootstraps; everything else
        // 503s until catch-up completes.
        let status_router = Router::new()
            .route(
                tape_protocol::api::NODE_HEALTH_PATH,
                get(health::health::<Db, Cluster, Blockchain>),
            )
            .route(
                tape_protocol::api::NODE_STATS_PATH,
                get(health::stats::<Db, Cluster, Blockchain>),
            )
            .route(
                health::S3_INFO_PATH,
                get(health::s3_info::<Db, Cluster, Blockchain>),
            );

        #[cfg(feature = "metrics")]
        let status_router = if self.context.config.metrics.enabled {
            status_router
                .route(
                    tape_protocol::api::NODE_METRICS_PATH,
                    get(tape_node::observe::http::metrics),
                )
                .route(
                    tape_protocol::api::OBSERVE_BOARD_PATH,
                    get(observe_board::<Db, Cluster, Blockchain>),
                )
                .route(
                    tape_protocol::api::OBSERVE_STREAM_PATH,
                    get(tape_node::observe::stream::sse),
                )
        } else {
            status_router
        };

        let api_cors = gateway_api_cors();

        let api_router = Router::new()
            .route(
                object::OBJECT_PATH,
                get(object::get_object::<Db, Cluster, Blockchain>).layer(from_fn_with_state(
                    state.clone(),
                    crate::meter::object_read_metering::<Db, Cluster, Blockchain>,
                )),
            )
            .route(
                object::BUCKET_OBJECT_PATH,
                get(object::get_bucket_object::<Db, Cluster, Blockchain>).layer(from_fn_with_state(
                    state.clone(),
                    crate::meter::object_read_metering::<Db, Cluster, Blockchain>,
                )),
            )
            .route(
                object::TRACK_BYTES_PATH,
                get(object::get_track_bytes::<Db, Cluster, Blockchain>).layer(
                    from_fn_with_state(
                        state.clone(),
                        crate::meter::object_read_metering::<Db, Cluster, Blockchain>,
                    ),
                ),
            )
            .route(
                tape_protocol::api::TRACK_PATH,
                get(track::catalog::get_track::<Db, Cluster, Blockchain>),
            )
            .route(
                tape_protocol::api::TRACK_DATA_PATH,
                get(track::catalog::get_track_data::<Db, Cluster, Blockchain>),
            )
            .route(
                tape_protocol::api::TRACK_PROOF_PATH,
                get(track::catalog::get_track_proof::<Db, Cluster, Blockchain>),
            )
            .route(
                tape_protocol::api::TRACK_NAME_PATH,
                get(track::catalog::get_track_name::<Db, Cluster, Blockchain>),
            )
            .route(
                tape_protocol::api::TRACK_SLICE_PATH,
                get(track::slice::get_slice::<Db, Cluster, Blockchain>),
            )
            .route(
                tape_protocol::api::TAPE_TRACK_PATH,
                get(track::catalog::get_track_by_number::<Db, Cluster, Blockchain>),
            )
            .route(
                tape_protocol::api::TAPE_SHARES_LIST_PATH,
                get(auth::list_shares_by_tape::<Db, Cluster, Blockchain>),
            )
            .route(
                tape_protocol::api::READER_SHARES_LIST_PATH,
                get(auth::list_shares_by_reader::<Db, Cluster, Blockchain>),
            )
            .route(
                tape_protocol::api::TAPE_TRACK_FIND_PATH,
                post(track::catalog::find_track::<Db, Cluster, Blockchain>)
                    .layer(peer_body_limit),
            )
            .route(
                tape_protocol::api::TAPE_TRACK_FIND_BY_NAME_PATH,
                post(track::catalog::find_track_by_name::<Db, Cluster, Blockchain>)
                    .layer(peer_body_limit),
            )
            .route(
                tape_protocol::api::TAPE_TRACK_LIST_PATH,
                post(track::catalog::list_tracks_by_tape::<Db, Cluster, Blockchain>)
                    .layer(peer_body_limit),
            )
            .route(
                tape_protocol::api::TAPE_OBJECT_LIST_PATH,
                post(track::catalog::list_objects::<Db, Cluster, Blockchain>)
                    .layer(peer_body_limit),
            )
            .layer(api_cors);

        let service_router = api_router
            .merge(site_router(state.clone()))
            .layer(from_fn_with_state(
                state.clone(),
                require_ready::<Db, Cluster, Blockchain>,
            ));

        // Routing happens before route-attached middleware runs, so the
        // host rewrite must sit outside the routing decision: the real
        // router becomes the fallback of a thin outer router, and the
        // rewrite layer runs before that fallback routes anything.
        let routes = status_router
            .merge(service_router)
            .with_state(state.clone());

        Router::new()
            .fallback_service(routes)
            .layer(from_fn_with_state(
                state.clone(),
                site::routes::host_site_serving::<Db, Cluster, Blockchain>,
            ))
            .layer(from_fn_with_state(
                state,
                count_requests::<Db, Cluster, Blockchain>,
            ))
            .layer(
                ServiceBuilder::new()
                    .layer(HandleErrorLayer::new(handle_http_error))
                    .layer(TraceLayer::new_for_http().make_span_with(request_id::request_span))
                    .layer(LoadShedLayer::new())
                    .layer(ConcurrencyLimitLayer::new(self.http_config.concurrency))
                    .layer(TimeoutLayer::new(Duration::from_secs(
                        self.http_config.timeout_secs,
                    ))),
            )
            // Outermost, so load-shed and timeout responses carry the id too.
            .layer(from_fn(request_id::request_id))
    }

    pub async fn run(self) -> Result<(), NodeError> {
        let listen = self.http_config.listen;
        let router = self.build_router();
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .map_err(NodeError::Io)?;

        info!(listen = %listen, "gateway http listener bound");

        axum::serve(listener.tap_io(|io| { let _ = io.set_nodelay(true); }), router.into_make_service_with_connect_info::<SocketAddr>())
            .with_graceful_shutdown(async move {
                self.cancel.cancelled().await;
            })
            .await
            .map_err(NodeError::Io)
    }
}

/// Load the delegate keypair that signs S3 writes; without one the listener serves reads only.
pub fn load_delegate(s3_config: &S3Config) -> Option<Arc<S3WriteContext>> {
    let path = s3_config.delegate_key.as_deref()?;
    match S3WriteContext::load(path) {
        Ok(write_ctx) => {
            info!(delegate = %write_ctx.delegate_address(), "s3 delegate signer loaded");
            Some(Arc::new(write_ctx))
        }
        Err(error) => {
            tracing::error!(
                %error,
                "s3 delegate key failed to load; writes disabled, reads still served"
            );
            None
        }
    }
}

/// S3-compatible gateway listener
pub struct GatewayS3Server<Db: Store, Cluster: Api, Blockchain: Rpc> {
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    slice_cache: Arc<GatewaySliceCache<Db>>,
    meter: Arc<GatewayMeter>,
    staging: Arc<StagingStore<Db>>,
    blacklists: Arc<GatewayBlacklists>,
    write_ctx: Option<Arc<S3WriteContext>>,
    encryption_keys: Arc<EncryptionKeys>,
    accounting: Arc<Accounting>,
    admission: Arc<dyn Admission>,
    s3_config: S3Config,
    cancel: CancellationToken,
}

impl<Db, Cluster, Blockchain> GatewayS3Server<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    /// Build the S3 listener over a slice cache and meter shared with the native
    /// read listener and an `Accounting` shared with the admin control plane (so
    /// their ledger mutations serialize against one lock).
    pub fn new(
        context: Arc<NodeContext<Db, Cluster, Blockchain>>,
        slice_cache: Arc<GatewaySliceCache<Db>>,
        meter: Arc<GatewayMeter>,
        staging: Arc<StagingStore<Db>>,
        blacklists: Arc<GatewayBlacklists>,
        write_ctx: Option<Arc<S3WriteContext>>,
        encryption_keys: Arc<EncryptionKeys>,
        accounting: Arc<Accounting>,
        admission: Arc<dyn Admission>,
        s3_config: S3Config,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            context,
            slice_cache,
            meter,
            staging,
            blacklists,
            write_ctx,
            encryption_keys,
            accounting,
            admission,
            s3_config,
            cancel,
        }
    }

    fn build_router(&self) -> Router {
        let state = AppState {
            context: self.context.clone(),
            slice_cache: self.slice_cache.clone(),
            meter: self.meter.clone(),
            write_ctx: self.write_ctx.clone(),
            s3_delegate: self.write_ctx.as_ref().map(|ctx| ctx.delegate_address()),
            encryption_keys: self.encryption_keys.clone(),
            accounting: self.accounting.clone(),
            admission: self.admission.clone(),
            // The S3 listener never serves site hosts.
            site_hosts: None,
            staging: self.staging.clone(),
            blacklists: self.blacklists.clone(),
            reputation: Arc::new(Reputation::detached()),
        };

        let verifier = verifier_from_config(&self.s3_config);

        let body_limit = DefaultBodyLimit::max(self.s3_config.max_buffered_bytes);

        // The host-to-path rewrite has to run before routing, so the S3 router sits behind an outer one.
        Router::new()
            .fallback_service(router(state, verifier))
            .layer(from_fn(shape_request))
            .layer(body_limit)
            .layer(
                ServiceBuilder::new()
                    .layer(HandleErrorLayer::new(handle_http_error))
                    .layer(TraceLayer::new_for_http().make_span_with(request_id::request_span))
                    .layer(LoadShedLayer::new()),
            )
            .layer(from_fn(request_id::request_id))
    }

    pub async fn run(self) -> Result<(), NodeError> {
        let listen = self.s3_config.listen;
        let router = self.build_router();
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .map_err(NodeError::Io)?;

        info!(listen = %listen, "gateway s3 listener bound");

        let sweep_handle = self.write_ctx.is_some().then(|| {
            tokio::spawn(reservation_sweep_loop(
                self.accounting.clone(),
                self.context.store.clone(),
                self.context.config.gateway.s3.write.reservation_ttl_secs,
                self.cancel.clone(),
            ))
        });

        let cancel = self.cancel.clone();
        let serve_result =
            axum::serve(listener.tap_io(|io| { let _ = io.set_nodelay(true); }), router.into_make_service_with_connect_info::<SocketAddr>())
                .with_graceful_shutdown(async move {
                    cancel.cancelled().await;
                })
                .await
                .map_err(NodeError::Io);

        if let Some(handle) = sweep_handle {
            if let Err(error) = handle.await {
                tracing::warn!(%error, "s3 reservation sweep task did not exit cleanly");
            }
        }

        serve_result
    }
}

/// S3 write-authorization admin control-plane listener.
pub struct GatewayS3AdminServer<Db: Store, Cluster: Api, Blockchain: Rpc> {
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    accounting: Arc<Accounting>,
    staging: Arc<StagingStore<Db>>,
    drain_status: Arc<DrainStatus>,
    listen: SocketAddr,
    cancel: CancellationToken,
}

impl<Db, Cluster, Blockchain> GatewayS3AdminServer<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    pub fn new(
        context: Arc<NodeContext<Db, Cluster, Blockchain>>,
        accounting: Arc<Accounting>,
        staging: Arc<StagingStore<Db>>,
        drain_status: Arc<DrainStatus>,
        s3_config: &S3Config,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            context,
            accounting,
            staging,
            drain_status,
            listen: s3_config.write.admin.listen,
            cancel,
        }
    }

    fn build_router(&self) -> Router {
        let state = AdminState {
            context: self.context.clone(),
            accounting: self.accounting.clone(),
            staging: self.staging.clone(),
            drain_status: self.drain_status.clone(),
        };
        admin_router(state)
            .layer(
                ServiceBuilder::new()
                    .layer(HandleErrorLayer::new(handle_http_error))
                    .layer(TraceLayer::new_for_http().make_span_with(request_id::request_span))
                    .layer(LoadShedLayer::new()),
            )
            .layer(from_fn(request_id::request_id))
    }

    pub async fn run(self) -> Result<(), NodeError> {
        let listen = self.listen;
        let router = self.build_router();
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .map_err(NodeError::Io)?;

        info!(listen = %listen, "gateway s3 admin control-plane listener bound");

        axum::serve(listener.tap_io(|io| { let _ = io.set_nodelay(true); }), router.into_make_service())
            .with_graceful_shutdown(async move {
                self.cancel.cancelled().await;
            })
            .await
            .map_err(NodeError::Io)
    }
}

/// CORS policy for native gateway read/API routes (`/object/*`, `/bucket/*`, `/track/*`, `/v1/*`).
///
/// Allows `Authorization` (`Tapedrive <base64(ReadAuth)>`), `x-tape-object-name` (folder-shared
/// chunk hint), `Range`, and `Content-Type`. Site routes keep their own per-tenant `cors_origins`
/// allowlist in `site_response_headers`.
pub(crate) fn gateway_api_cors() -> CorsLayer {
    CorsLayer::new()
        .allow_origin(AllowOrigin::any())
        .allow_methods([Method::GET, Method::HEAD, Method::POST, Method::OPTIONS])
        .allow_headers([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            header::RANGE,
            HeaderName::from_static(OBJECT_NAME_HEADER),
        ])
}

/// The three site routes, metered at the site grade and stamped with the
/// site security headers in one place.
fn site_router<Db, Cluster, Blockchain>(
    state: AppState<Db, Cluster, Blockchain>,
) -> Router<AppState<Db, Cluster, Blockchain>>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    Router::new()
        .route(site::routes::SITE_ROOT_PATH, get(site::routes::get_site_root))
        .route(
            site::routes::SITE_INDEX_PATH,
            get(site::routes::get_site_index::<Db, Cluster, Blockchain>)
                .options(|| async { StatusCode::NO_CONTENT })
                .layer(from_fn_with_state(
                    state.clone(),
                    crate::meter::site_read_metering::<Db, Cluster, Blockchain>,
                )),
        )
        .route(
            site::routes::SITE_PATH,
            get(site::routes::get_site_object::<Db, Cluster, Blockchain>)
                .options(|| async { StatusCode::NO_CONTENT })
                .layer(from_fn_with_state(
                    state.clone(),
                    crate::meter::site_read_metering::<Db, Cluster, Blockchain>,
                )),
        )
        .route_layer(from_fn_with_state(
            state,
            site::routes::site_response_headers::<Db, Cluster, Blockchain>,
        ))
}

async fn handle_http_error(error: axum::BoxError) -> StatusCode {
    if error.is::<tower::timeout::error::Elapsed>() {
        StatusCode::REQUEST_TIMEOUT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

/// Service routes 503 until bootstrap and blacklist catch-up complete; status routes are
/// registered outside this layer and serve throughout.
async fn require_ready<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    req: Request,
    next: Next,
) -> Response {
    if !state.context.bootstrap.is_ready() || !state.blacklists.is_caught_up() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    next.run(req).await
}

#[cfg(feature = "metrics")]
async fn observe_board<Db: Store + 'static, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
) -> impl axum::response::IntoResponse {
    (
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        tape_node::observe::cached_board(&state.context),
    )
}

async fn count_requests<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    req: Request,
    next: Next,
) -> Response {
    state.context.metrics.inc_requests_total();

    #[cfg(feature = "metrics")]
    {
        tape_node::observe::http::instrument(req, next).await
    }

    #[cfg(not(feature = "metrics"))]
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode, header};
    use axum::routing::get;
    use tape_protocol::api::OBJECT_NAME_HEADER;
    use tower::ServiceExt;

    use super::gateway_api_cors;

    // CORS preflight on native gateway routes allows Authorization and x-tape-object-name,
    // and no longer advertises any of the deleted x-tape-* auth/file-name headers
    #[tokio::test]
    async fn cors_preflight_allows_authorization_and_object_name() {
        let app = Router::new()
            .route("/bucket/{tape_id}/{*key}", get(|| async { StatusCode::OK }))
            .route(
                "/v1/tracks/{track_id}/slices/{spool_id}",
                get(|| async { StatusCode::OK }),
            )
            .layer(gateway_api_cors());

        let preflight = Request::builder()
            .method(Method::OPTIONS)
            .uri("/bucket/some-tape/photos/a.jpg")
            .header(header::ORIGIN, "https://app.example")
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
            .header(
                header::ACCESS_CONTROL_REQUEST_HEADERS,
                format!("authorization, {OBJECT_NAME_HEADER}"),
            )
            .body(Body::empty())
            .expect("request");

        let response = app.oneshot(preflight).await.expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .and_then(|v| v.to_str().ok()),
            Some("*")
        );

        let allow_headers = response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
            .and_then(|v| v.to_str().ok())
            .expect("allow-headers")
            .to_ascii_lowercase();
        let mut allowed: Vec<&str> = allow_headers.split(',').map(str::trim).collect();
        allowed.sort_unstable();
        assert_eq!(
            allowed,
            vec!["authorization", "content-type", "range", OBJECT_NAME_HEADER]
        );
    }
}
