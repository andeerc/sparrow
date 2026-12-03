pub mod applier;
pub mod dashboard;
pub mod openapi;
pub mod proxy;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use axum::{
    body::Bytes,
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        ConnectInfo, DefaultBodyLimit, Extension, State,
    },
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use sparrow_core::error::SparrowError;
use sparrow_core::state::StateStore;
use tokio::sync::RwLock;

/// Snapshot state is capped at 64 MiB on disk. Leave 1 MiB for the bincode
/// envelope and membership metadata, while keeping an explicit bounded RPC.
const MAX_SNAPSHOT_RPC_BODY_BYTES: usize = 65 * 1024 * 1024;

// ── API Error Type ──

/// Thin wrapper over [`sparrow_core::error::SparrowError`] that renders as
/// `(status, {"error": code, "message": msg})`. Handlers SHOULD return
/// `ApiResult<T>` instead of ad-hoc `(StatusCode, String)` tuples so that
/// 404/400/503 stay distinguishable instead of collapsing to 500.
pub struct ApiError(pub sparrow_core::error::SparrowError);

impl From<sparrow_core::error::SparrowError> for ApiError {
    fn from(e: sparrow_core::error::SparrowError) -> Self {
        ApiError(e)
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        ApiError(sparrow_core::error::SparrowError::Internal(e.to_string()))
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status =
            StatusCode::from_u16(self.0.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let body = Json(serde_json::json!({
            "error": self.0.code(),
            "message": self.0.to_string(),
        }));
        (status, body).into_response()
    }
}

/// Handler result alias; the `Err` side renders via [`ApiError::into_response`].
pub type ApiResult<T> = Result<T, ApiError>;

/// Convenience: state store missing (daemon misconfiguration).
fn store_unavailable() -> ApiError {
    ApiError(sparrow_core::error::SparrowError::Unavailable(
        "State store not available".to_string(),
    ))
}

// ── Cluster Types ──

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterNode {
    pub id: String,
    pub name: String,
    pub addr: String,
    pub role: String,
    pub status: String,
    pub last_heartbeat: u64,
    pub containers: u32,
}

pub struct ClusterState {
    pub name: String,
    pub nodes: HashMap<String, ClusterNode>,
}

// ── Proxy Types ──

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProxyRoute {
    pub domain: String,
    pub target_port: u16,
    pub service_name: String,
    pub tls: bool,
}

// ── Autoscale Types ──

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutoscalePolicy {
    pub service_id: String,
    pub min_replicas: u32,
    pub max_replicas: u32,
    pub cpu_target_percent: f64,
    pub cooldown_seconds: u64,
    pub paused: bool,
}

// ── Alert Types ──

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertChannel {
    pub id: String,
    #[serde(rename = "type")]
    pub channel_type: String,
    pub config: serde_json::Value,
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertEvent {
    pub id: String,
    pub metric: String,
    pub value: f64,
    pub threshold: f64,
    pub operator: String,
    pub severity: String,
    pub message: String,
    pub timestamp: i64,
}

pub struct AlertState {
    pub channels: Vec<AlertChannel>,
    pub events: Vec<AlertEvent>,
}

// ── Combined AppState ──

pub struct AppState {
    pub cluster: RwLock<ClusterState>,
    pub proxy_routes: RwLock<Vec<ProxyRoute>>,
    pub container_ips: RwLock<HashMap<String, Vec<String>>>,
    pub round_robin: RwLock<HashMap<String, usize>>,
    pub autoscale_policies: RwLock<HashMap<String, AutoscalePolicy>>,
    pub alerts: RwLock<AlertState>,
    pub raft_cluster: RwLock<Option<std::sync::Arc<sparrow_raft::RaftCluster>>>,
    pub state_store: Option<Arc<StateStore>>,
    pub runtime: Option<Arc<sparrow_podman::PodmanRuntime>>,
    pub rate_limiter: RwLock<HashMap<String, (Instant, u64)>>,
    pub auth_token: Option<String>,
    pub vault_key: RwLock<Option<String>>,
    pub dashboard_tx: tokio::sync::broadcast::Sender<String>,
}

pub type SharedAppState = Arc<AppState>;

// ── API Server ──

pub async fn start_proxy(state: SharedAppState, port: u16) -> anyhow::Result<()> {
    if port == 0 {
        tracing::info!("Proxy server disabled (port 0)");
        return Ok(());
    }

    let app = Router::<SharedAppState>::new()
        .fallback(proxy::handle_proxy)
        .with_state(state);

    let addr: std::net::SocketAddr = ([0, 0, 0, 0], port).into();
    tracing::info!("Proxy server listening on {addr}");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .await?;
    Ok(())
}
async fn rate_limit_check(
    State(state): State<SharedAppState>,
    ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    request: axum::http::Request<axum::body::Body>,
    next: Next,
) -> Response {
    if let Some(ref expected) = state.auth_token {
        let provided = request
            .headers()
            .get("Authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");
        if provided != *expected {
            return (
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({
                    "error": "unauthorized", "message": "invalid or missing Bearer token"
                })),
            )
                .into_response();
        }
    }

    // Rate limiting keyed by the TCP peer address. The old code trusted
    // `x-forwarded-for` (client-controlled, and overwritten to 127.0.0.1 by
    // our own proxy) — every client behind the proxy shared one bucket.
    let client_ip = peer.ip().to_string();

    let mut limiter = state.rate_limiter.write().await;
    let now = Instant::now();
    let entry = limiter.entry(client_ip).or_insert_with(|| (now, 0));
    if now.duration_since(entry.0).as_secs() >= 60 {
        *entry = (now, 0);
    }
    entry.1 += 1;
    if entry.1 > 100 {
        drop(limiter);
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(serde_json::json!({"error": "rate_limit", "message": "Too many requests"})),
        )
            .into_response();
    }
    drop(limiter);
    next.run(request).await
}

/// GET /metrics – Prometheus endpoint exposing internal metrics
async fn metrics(State(state): State<SharedAppState>) -> String {
    let mut output = String::new();
    output.push_str("# HELP sparrow_services_total Total number of services\n");
    output.push_str("# TYPE sparrow_services_total gauge\n");
    let services = state
        .state_store
        .as_ref()
        .and_then(|s| s.list_services().ok())
        .map(|v| v.len())
        .unwrap_or(0);
    output.push_str(&format!("sparrow_services_total {services}\n"));

    output.push_str("# HELP sparrow_nodes_total Total number of cluster nodes\n");
    output.push_str("# TYPE sparrow_nodes_total gauge\n");
    let nodes = state.cluster.read().await.nodes.len();
    output.push_str(&format!("sparrow_nodes_total {nodes}\n"));

    output.push_str("# HELP sparrow_proxy_routes_total Number of proxy routes\n");
    output.push_str("# TYPE sparrow_proxy_routes_total gauge\n");
    let routes = state.proxy_routes.read().await.len();
    output.push_str(&format!("sparrow_proxy_routes_total {routes}\n"));

    output
}

fn api_routes() -> Router<SharedAppState> {
    Router::<SharedAppState>::new()
        .route("/health", get(health))
        .route("/api/v1/health", get(health))
        .route("/api/v1/nodes", get(list_nodes))
        .route("/api/v1/nodes/:id/heartbeat", post(heartbeat_handler))
        .route("/api/v1/cluster/status", get(cluster_status))
        .route("/api/v1/cluster/nodes", get(list_nodes))
        .route("/api-docs/openapi.json", get(openapi::openapi_json))
        .route("/swagger-ui", get(openapi::swagger_ui))
        .route("/swagger-ui/", get(openapi::swagger_ui))
        .route(
            "/swagger-ui/swagger-ui-bundle.js",
            get(openapi::swagger_bundle),
        )
        .route("/swagger-ui/swagger-ui.css", get(openapi::swagger_css))
        .route("/api/v1/proxy/routes", get(proxy_list))
        .route("/api/v1/proxy/routes", post(proxy_add))
        .route("/api/v1/proxy/routes/:domain", delete(proxy_remove))
        .route("/api/v1/autoscale", get(autoscale_list))
        .route("/api/v1/autoscale", post(autoscale_set))
        .route("/api/v1/autoscale/:service_id", delete(autoscale_remove))
        .route("/api/v1/services", get(service_list))
        .route("/api/v1/services/:id", get(service_get))
        .route("/api/v1/services/:id", delete(service_delete))
        .route("/api/v1/services/:id/scale", post(service_scale))
        .route("/api/v1/stacks", get(stack_list))
        .route(
            "/api/v1/stacks/:name",
            post(stack_deploy).delete(stack_delete),
        )
        .route("/api/v1/services/:id/logs", get(service_logs))
        .route("/api/v1/services/:id/logs/stream", get(service_logs_stream))
        .route("/metrics", get(metrics))
        .route("/api/v1/alerts/channels", get(alert_channels_list))
        .route("/api/v1/alerts/channels", post(alert_channels_add))
        .route("/api/v1/alerts/events", get(alert_events_list))
        .route("/api/v1/secrets", get(secret_list))
        .route("/api/v1/secrets/:name", get(secret_get))
        .route("/api/v1/secrets/:name", post(secret_set))
        .route("/api/v1/secrets/:name", delete(secret_delete))
        .route("/ws/dashboard", get(ws_dashboard_handler))
        .merge(dashboard::routes())
        .fallback(proxy::handle_proxy)
}

pub async fn start_api(
    state: SharedAppState,
    listen: &str,
    tls_cert: Option<&str>,
    tls_key: Option<&str>,
) -> anyhow::Result<()> {
    let app = api_routes()
        .layer(middleware::from_fn_with_state(
            state.clone(),
            rate_limit_check,
        ))
        .with_state(state);

    let addr: std::net::SocketAddr = listen
        .parse()
        .map_err(|e| anyhow::anyhow!("Invalid address '{listen}': {e}"))?;

    match (tls_cert, tls_key) {
        (Some(cert_path), Some(key_path)) => {
            let tls_config =
                axum_server::tls_rustls::RustlsConfig::from_pem_file(cert_path, key_path)
                    .await
                    .map_err(|e| anyhow::anyhow!("failed to load TLS cert/key: {e}"))?;
            tracing::info!("API server listening TLS on {addr}");
            axum_server::bind_rustls(addr, tls_config)
                .serve(app.into_make_service())
                .await?;
        }
        _ => {
            tracing::info!("API server listening on {addr}");
            axum::serve(
                tokio::net::TcpListener::bind(addr).await?,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await?;
        }
    }
    Ok(())
}

#[derive(Clone)]
struct ClusterCaPem(String);

/// Start a separate mTLS listener for Raft cluster communication.
/// Requires client certificates signed by the same CA.
pub async fn start_mtls_raft_listener(
    state: SharedAppState,
    listen: &str,
    ca_pem: &str,
    cert_pem: &str,
    key_pem: &str,
) -> anyhow::Result<()> {
    start_mtls_raft_listener_with_handle(
        state,
        listen,
        ca_pem,
        cert_pem,
        key_pem,
        axum_server::Handle::new(),
    )
    .await
}

async fn start_mtls_raft_listener_with_handle(
    state: SharedAppState,
    listen: &str,
    ca_pem: &str,
    cert_pem: &str,
    key_pem: &str,
    handle: axum_server::Handle,
) -> anyhow::Result<()> {
    let app = Router::<SharedAppState>::new()
        .route("/raft/append_entries", post(raft_append_entries))
        .route("/raft/vote", post(raft_vote))
        .route(
            "/raft/snapshot",
            post(raft_snapshot).layer(DefaultBodyLimit::max(MAX_SNAPSHOT_RPC_BODY_BYTES)),
        )
        .route("/raft/admit_authorize", post(raft_admit_authorize))
        .route("/raft/admit_complete", post(raft_admit_complete))
        .route("/raft/admit_recover", post(raft_admit_recover))
        .route("/raft/add_learner", post(raft_add_learner))
        .route("/raft/member/:node_id", delete(raft_remove_member))
        .route("/raft/promote", post(raft_promote))
        .route("/raft/recover_joint", post(raft_recover_joint))
        .route("/raft/overlay_peer", post(raft_overlay_peer))
        .route(
            "/raft/overlay_peer/:node_id",
            delete(raft_revoke_overlay_peer),
        )
        .route(
            "/raft/overlay_peer/:node_id/restore",
            post(raft_restore_overlay_peer),
        )
        .layer(Extension(ClusterCaPem(ca_pem.to_owned())))
        .with_state(state);

    let config = sparrow_raft::server_config_from_pem(ca_pem, cert_pem, key_pem)?;
    let addr: std::net::SocketAddr = listen
        .parse()
        .map_err(|e| anyhow::anyhow!("Invalid mTLS address '{listen}': {e}"))?;

    tracing::info!("Raft mTLS listener on {addr}");
    axum_server::bind(addr)
        .handle(handle)
        .acceptor(VerifiedPeerAcceptor::new(config))
        .serve(app.into_make_service_with_connect_info::<std::net::SocketAddr>())
        .await?;

    Ok(())
}

#[derive(Clone, Copy, Debug)]
struct AuthenticatedNodeId(u64);

#[derive(Clone, Debug)]
struct AuthenticatedNodeKey {
    node_id: u64,
    generation: u64,
    public_key_sha256: String,
}

#[derive(Clone)]
struct IdentityService<S> {
    inner: S,
    node_id: u64,
    peer_identity: AuthenticatedNodeKey,
}

impl<S> tower_service::Service<axum::http::Request<hyper::body::Incoming>> for IdentityService<S>
where
    S: tower_service::Service<axum::http::Request<hyper::body::Incoming>> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: axum::http::Request<hyper::body::Incoming>) -> Self::Future {
        request
            .extensions_mut()
            .insert(AuthenticatedNodeId(self.node_id));
        request.extensions_mut().insert(self.peer_identity.clone());
        Box::pin(self.inner.call(request))
    }
}

#[derive(Clone)]
struct VerifiedPeerAcceptor {
    config: Arc<rustls::ServerConfig>,
}

impl VerifiedPeerAcceptor {
    fn new(config: Arc<rustls::ServerConfig>) -> Self {
        Self { config }
    }
}

impl<S> axum_server::accept::Accept<tokio::net::TcpStream, S> for VerifiedPeerAcceptor
where
    S: axum_server::service::SendService<axum::http::Request<hyper::body::Incoming>>
        + Send
        + 'static,
    S::Service: Clone + Send + 'static,
    <S::Service as tower_service::Service<axum::http::Request<hyper::body::Incoming>>>::Future:
        Send + 'static,
{
    type Stream = tokio_rustls::server::TlsStream<tokio::net::TcpStream>;
    type Service = IdentityService<S::Service>;
    type Future = std::pin::Pin<
        Box<
            dyn std::future::Future<Output = std::io::Result<(Self::Stream, Self::Service)>> + Send,
        >,
    >;

    fn accept(&self, stream: tokio::net::TcpStream, service: S) -> Self::Future {
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::clone(&self.config));
        Box::pin(async move {
            let tls = acceptor.accept(stream).await?;
            let cert = tls
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "mTLS peer certificate is missing",
                    )
                })?;
            let peer =
                sparrow_raft::certs::tls_node_identity_from_der(cert.as_ref()).map_err(|e| {
                    std::io::Error::new(std::io::ErrorKind::PermissionDenied, e.to_string())
                })?;
            let node_id = peer.node_id;
            Ok((
                tls,
                IdentityService {
                    inner: service.into_service(),
                    node_id,
                    peer_identity: AuthenticatedNodeKey {
                        node_id: peer.node_id,
                        generation: peer.generation,
                        public_key_sha256: peer.public_key_sha256,
                    },
                },
            ))
        })
    }
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok", "version": "0.1.0", "name": "sparrow"}))
}

// ── Cluster Handlers ──

async fn list_nodes(State(state): State<SharedAppState>) -> Json<Vec<ClusterNode>> {
    let cluster = state.cluster.read().await;
    let mut nodes: Vec<ClusterNode> = cluster.nodes.values().cloned().collect();
    nodes.sort_by(|a, b| a.name.cmp(&b.name));
    Json(nodes)
}

#[derive(Deserialize)]
struct HeartbeatPayload {
    name: String,
    addr: String,
    containers: u32,
}

async fn heartbeat_handler(
    State(state): State<SharedAppState>,
    axum::extract::Path(id): axum::extract::Path<String>,
    Json(payload): Json<HeartbeatPayload>,
) -> Json<serde_json::Value> {
    let mut cluster = state.cluster.write().await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let entry = cluster.nodes.entry(id.clone()).or_insert(ClusterNode {
        id: id.clone(),
        name: payload.name,
        addr: payload.addr,
        role: "worker".to_string(),
        status: "ready".to_string(),
        last_heartbeat: now,
        containers: payload.containers,
    });

    entry.last_heartbeat = now;
    entry.containers = payload.containers;
    Json(serde_json::json!({"status": "ok", "node_id": id}))
}

async fn cluster_status(State(state): State<SharedAppState>) -> Json<serde_json::Value> {
    let cluster = state.cluster.read().await;
    let total = cluster.nodes.len();
    let ready = cluster
        .nodes
        .values()
        .filter(|n| n.status == "ready")
        .count();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let unreachable = cluster
        .nodes
        .values()
        .filter(|n| now - n.last_heartbeat > 30)
        .count();
    let cluster_name = cluster.name.clone();
    drop(cluster);

    let raft_guard = state.raft_cluster.read().await;
    let leader = match raft_guard.as_ref() {
        Some(rc) => rc.current_leader().await,
        None => None,
    };
    drop(raft_guard);

    Json(serde_json::json!({
        "name": cluster_name,
        "nodes_total": total,
        "nodes_ready": ready,
        "nodes_unreachable": unreachable,
        "raft_leader": leader,
    }))
}

// ── Proxy Handlers ──

async fn proxy_list(State(state): State<SharedAppState>) -> Json<Vec<ProxyRoute>> {
    Json(proxy::active_routes(&state).await)
}

async fn proxy_add(
    State(state): State<SharedAppState>,
    Json(route): Json<ProxyRoute>,
) -> ApiResult<(axum::http::StatusCode, Json<serde_json::Value>)> {
    if replicate_or_none(
        &state,
        crate::applier::request(
            &route.service_name,
            crate::applier::OP_SAVE_PROXY_ROUTE,
            serde_json::json!({
                "domain": route.domain,
                "target_port": route.target_port,
                "service_name": route.service_name,
                "tls": route.tls,
            }),
        ),
    )
    .await?
    .is_some()
    {
        // Mirror via applier; keep the in-memory cache warm for reads.
        state.proxy_routes.write().await.push(route);
        return Ok((
            axum::http::StatusCode::CREATED,
            Json(serde_json::json!({"status": "ok"})),
        ));
    }
    state.proxy_routes.write().await.push(route.clone());
    if let Some(store) = state.state_store.as_ref() {
        store
            .save_proxy_route(
                &route.domain,
                route.target_port,
                &route.service_name,
                route.tls,
            )
            .map_err(|e| SparrowError::Internal(format!("proxy route: {e}")))?;
    }
    Ok((
        axum::http::StatusCode::CREATED,
        Json(serde_json::json!({"status": "ok"})),
    ))
}

async fn proxy_remove(
    State(state): State<SharedAppState>,
    axum::extract::Path(domain): axum::extract::Path<String>,
) -> ApiResult<(axum::http::StatusCode, Json<serde_json::Value>)> {
    if replicate_or_none(
        &state,
        crate::applier::request(
            &domain,
            crate::applier::OP_DELETE_PROXY_ROUTE,
            serde_json::json!({ "domain": domain }),
        ),
    )
    .await?
    .is_some()
    {
        state
            .proxy_routes
            .write()
            .await
            .retain(|r| r.domain != domain);
        return Ok((
            axum::http::StatusCode::OK,
            Json(serde_json::json!({"status": "ok"})),
        ));
    }
    state
        .proxy_routes
        .write()
        .await
        .retain(|r| r.domain != domain);
    if let Some(store) = state.state_store.as_ref() {
        store
            .delete_proxy_route(&domain)
            .map_err(|e| SparrowError::Internal(format!("proxy route: {e}")))?;
    }
    Ok((
        axum::http::StatusCode::OK,
        Json(serde_json::json!({"status": "ok"})),
    ))
}

// ── Autoscale Handlers ──

async fn autoscale_list(State(state): State<SharedAppState>) -> Json<Vec<AutoscalePolicy>> {
    let policies = state.autoscale_policies.read().await;
    Json(policies.values().cloned().collect())
}

async fn autoscale_set(
    State(state): State<SharedAppState>,
    Json(policy): Json<AutoscalePolicy>,
) -> ApiResult<(axum::http::StatusCode, Json<serde_json::Value>)> {
    // Autoscale policy lives in SQLite keyed by service id; replicate the
    // same payload so followers converge.
    if replicate_or_none(
        &state,
        crate::applier::request(
            &policy.service_id,
            crate::applier::OP_SET_AUTOSCALE,
            serde_json::json!({
                "config": {
                    "min_replicas": policy.min_replicas,
                    "max_replicas": policy.max_replicas,
                    "cpu_target_percent": policy.cpu_target_percent,
                    "memory_target_percent": null,
                    "cooldown_seconds": policy.cooldown_seconds,
                },
                "paused": policy.paused,
            }),
        ),
    )
    .await?
    .is_some()
    {
        state
            .autoscale_policies
            .write()
            .await
            .insert(policy.service_id.clone(), policy);
        return Ok((
            axum::http::StatusCode::CREATED,
            Json(serde_json::json!({"status": "ok"})),
        ));
    }
    state
        .autoscale_policies
        .write()
        .await
        .insert(policy.service_id.clone(), policy.clone());
    if let Some(store) = state.state_store.as_ref() {
        store
            .set_autoscale(
                &policy.service_id,
                &sparrow_core::AutoscalingConfig {
                    min_replicas: policy.min_replicas,
                    max_replicas: policy.max_replicas,
                    cpu_target_percent: Some(policy.cpu_target_percent),
                    memory_target_percent: None,
                    cooldown_seconds: policy.cooldown_seconds,
                },
                policy.paused,
            )
            .map_err(|e| SparrowError::Internal(format!("autoscale: {e}")))?;
    }
    Ok((
        axum::http::StatusCode::CREATED,
        Json(serde_json::json!({"status": "ok"})),
    ))
}

async fn autoscale_remove(
    State(state): State<SharedAppState>,
    axum::extract::Path(service_id): axum::extract::Path<String>,
) -> ApiResult<(axum::http::StatusCode, Json<serde_json::Value>)> {
    if replicate_or_none(
        &state,
        crate::applier::request(
            &service_id,
            crate::applier::OP_DELETE_AUTOSCALE,
            serde_json::Value::Null,
        ),
    )
    .await?
    .is_some()
    {
        state.autoscale_policies.write().await.remove(&service_id);
        return Ok((
            axum::http::StatusCode::OK,
            Json(serde_json::json!({"status": "ok"})),
        ));
    }
    state.autoscale_policies.write().await.remove(&service_id);
    if let Some(store) = state.state_store.as_ref() {
        store
            .delete_autoscale(&service_id)
            .map_err(|e| SparrowError::Internal(format!("autoscale: {e}")))?;
    }
    Ok((
        axum::http::StatusCode::OK,
        Json(serde_json::json!({"status": "ok"})),
    ))
}

// ── Alert Handlers ──

async fn alert_channels_list(State(state): State<SharedAppState>) -> Json<Vec<AlertChannel>> {
    let alerts = state.alerts.read().await;
    Json(alerts.channels.clone())
}

async fn alert_channels_add(
    State(state): State<SharedAppState>,
    Json(channel): Json<AlertChannel>,
) -> (axum::http::StatusCode, Json<serde_json::Value>) {
    state.alerts.write().await.channels.push(channel);
    (
        axum::http::StatusCode::CREATED,
        Json(serde_json::json!({"status": "ok"})),
    )
}

async fn alert_events_list(State(state): State<SharedAppState>) -> Json<Vec<AlertEvent>> {
    let alerts = state.alerts.read().await;
    let mut events = alerts.events.clone();
    events.reverse();
    events.truncate(100);
    Json(events)
}

async fn raft_append_entries(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
    body: Bytes,
) -> Result<
    (
        axum::http::StatusCode,
        [(axum::http::HeaderName, axum::http::HeaderValue); 1],
        Vec<u8>,
    ),
    (axum::http::StatusCode, String),
> {
    let rpc: sparrow_raft::rpc_types::AppendEntriesReq =
        bincode::deserialize(&body).map_err(|e| {
            (
                axum::http::StatusCode::BAD_REQUEST,
                format!("deserialize: {e}"),
            )
        })?;
    let cluster = state.raft_cluster.read().await;
    let raft = cluster.as_ref().ok_or_else(|| {
        (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".to_string(),
        )
    })?;
    let peer = peer_key.map(|v| v.0);
    let bootstrap_founder = founder_bootstrap_pending(raft, authenticated.0, peer.as_ref()).await?;
    let bootstrap_leader = leader_bootstrap_pending(raft, authenticated.0, peer.as_ref()).await?;
    authorize_peer_key(
        raft,
        authenticated.0,
        peer,
        bootstrap_founder || bootstrap_leader,
    )
    .await?;
    let peer_is_voter = raft.is_voter(authenticated.0).await;
    if bootstrap_leader {
        authorize_rpc_identity(authenticated.0, rpc.vote.leader_id.node_id)?;
    } else {
        authorize_rpc_voter_or_founder_bootstrap(
            authenticated.0,
            rpc.vote.leader_id.node_id,
            peer_is_voter,
            bootstrap_founder,
        )?;
    }
    let resp = raft.handle_append_entries(rpc).await.map_err(|e| {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("append_entries: {e}"),
        )
    })?;
    let bytes = bincode::serialize(&resp).map_err(|e| {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("serialize: {e}"),
        )
    })?;
    Ok((
        axum::http::StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/octet-stream"),
        )],
        bytes,
    ))
}

async fn raft_vote(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
    body: Bytes,
) -> Result<
    (
        axum::http::StatusCode,
        [(axum::http::HeaderName, axum::http::HeaderValue); 1],
        Vec<u8>,
    ),
    (axum::http::StatusCode, String),
> {
    let rpc: sparrow_raft::rpc_types::VoteReq = bincode::deserialize(&body).map_err(|e| {
        (
            axum::http::StatusCode::BAD_REQUEST,
            format!("deserialize: {e}"),
        )
    })?;
    let cluster = state.raft_cluster.read().await;
    let raft = cluster.as_ref().ok_or_else(|| {
        (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".to_string(),
        )
    })?;
    let peer_is_member = raft.known_node_ids().await.contains(&authenticated.0);
    let peer = peer_key.map(|v| v.0);
    let bootstrap_founder = founder_bootstrap_pending(raft, authenticated.0, peer.as_ref()).await?;
    authorize_peer_key(raft, authenticated.0, peer, bootstrap_founder).await?;
    authorize_rpc_member_or_founder_bootstrap(
        authenticated.0,
        rpc.vote.leader_id.node_id,
        peer_is_member,
        bootstrap_founder,
    )?;
    if !raft.is_voter(authenticated.0).await {
        return Err((
            StatusCode::FORBIDDEN,
            "only a committed Raft voter may request a vote".into(),
        ));
    }
    let resp = raft.handle_vote(rpc).await.map_err(|e| {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("vote: {e}"),
        )
    })?;
    let bytes = bincode::serialize(&resp).map_err(|e| {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("serialize: {e}"),
        )
    })?;
    Ok((
        axum::http::StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/octet-stream"),
        )],
        bytes,
    ))
}

async fn raft_snapshot(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
    body: Bytes,
) -> Result<
    (
        axum::http::StatusCode,
        [(axum::http::HeaderName, axum::http::HeaderValue); 1],
        Vec<u8>,
    ),
    (axum::http::StatusCode, String),
> {
    let cluster = state.raft_cluster.read().await;
    let raft = cluster.as_ref().ok_or_else(|| {
        (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".to_string(),
        )
    })?;

    let snap: sparrow_raft::rpc_types::SnapshotWire = bincode::deserialize(&body).map_err(|e| {
        (
            axum::http::StatusCode::BAD_REQUEST,
            format!("deserialize snapshot: {e}"),
        )
    })?;
    let peer = peer_key.map(|v| v.0);
    let bootstrap_founder = founder_bootstrap_pending(raft, authenticated.0, peer.as_ref()).await?;
    let bootstrap_leader = leader_bootstrap_pending(raft, authenticated.0, peer.as_ref()).await?;
    authorize_peer_key(
        raft,
        authenticated.0,
        peer,
        bootstrap_founder || bootstrap_leader,
    )
    .await?;
    let peer_is_voter = raft.is_voter(authenticated.0).await;
    if bootstrap_leader {
        authorize_rpc_identity(authenticated.0, snap.vote.leader_id.node_id)?;
    } else {
        authorize_rpc_voter_or_founder_bootstrap(
            authenticated.0,
            snap.vote.leader_id.node_id,
            peer_is_voter,
            bootstrap_founder,
        )?;
    }
    let resp = raft.handle_snapshot(snap).await.map_err(|e| {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("snapshot: {e}"),
        )
    })?;
    let bytes = bincode::serialize(&resp).map_err(|e| {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("serialize: {e}"),
        )
    })?;
    Ok((
        axum::http::StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/octet-stream"),
        )],
        bytes,
    ))
}

// ── Raft Add Learner ──

#[derive(Deserialize)]
struct AddLearnerRequest {
    node_id: u64,
    addr: String,
}

async fn raft_overlay_peer(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
    Json(peer): Json<sparrow_core::network::OverlayPeer>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    authorize_overlay_peer_update(authenticated.0, peer.node_id as u64)?;
    sparrow_core::network::validate_overlay_peer_metadata(&peer)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let store = state.state_store.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "state store unavailable".to_string(),
        )
    })?;
    if store
        .is_overlay_peer_revoked(peer.node_id)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
    {
        return Err((
            StatusCode::CONFLICT,
            "overlay peer is revoked; only the Raft leader may explicitly restore it".into(),
        ));
    }
    let guard = state.raft_cluster.read().await;
    let raft = guard.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".into(),
        )
    })?;
    authorize_peer_key(raft, authenticated.0, peer_key.map(|v| v.0), false).await?;
    authorize_overlay_peer_publish(
        authenticated.0,
        peer.node_id as u64,
        raft.known_node_ids().await.contains(&(peer.node_id as u64)),
        raft.is_voter(authenticated.0).await,
    )?;
    let req = applier::request(
        &peer.node_id.to_string(),
        applier::OP_UPSERT_OVERLAY_PEER,
        serde_json::to_value(&peer).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?,
    );
    let response = raft
        .propose(req)
        .await
        .map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
    if !response.success {
        return Err((
            StatusCode::CONFLICT,
            response
                .error
                .unwrap_or_else(|| "Raft rejected overlay peer metadata".into()),
        ));
    }
    Ok(Json(
        serde_json::json!({"status":"ok", "node_id":peer.node_id}),
    ))
}

async fn raft_revoke_overlay_peer(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
    axum::extract::Path(node_id): axum::extract::Path<u64>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let guard = state.raft_cluster.read().await;
    let raft = guard.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".into(),
        )
    })?;
    authorize_peer_key(raft, authenticated.0, peer_key.map(|v| v.0), false).await?;
    authorize_overlay_admin(authenticated.0, raft.current_leader().await)?;
    let node_id_u8 = u8::try_from(node_id).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "overlay node_id must be in 1..=254".into(),
        )
    })?;
    if !(1..=254).contains(&node_id_u8) {
        return Err((
            StatusCode::BAD_REQUEST,
            "overlay node_id must be in 1..=254".into(),
        ));
    }
    if !raft.known_node_ids().await.contains(&node_id) {
        return Err((
            StatusCode::CONFLICT,
            "overlay peer is not a committed Raft member".into(),
        ));
    }
    if node_id == authenticated.0 {
        return Err((
            StatusCode::BAD_REQUEST,
            "the leader cannot revoke its own overlay peer".into(),
        ));
    }
    let req = applier::request(
        &node_id.to_string(),
        applier::OP_DELETE_OVERLAY_PEER,
        serde_json::Value::Null,
    );
    let response = raft
        .propose(req)
        .await
        .map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
    if !response.success {
        return Err((
            StatusCode::CONFLICT,
            response
                .error
                .unwrap_or_else(|| "Raft rejected overlay peer revocation".into()),
        ));
    }
    Ok(Json(
        serde_json::json!({"status":"revoked", "node_id":node_id}),
    ))
}
async fn raft_restore_overlay_peer(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
    axum::extract::Path(node_id): axum::extract::Path<u64>,
    Json(peer): Json<sparrow_core::network::OverlayPeer>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let guard = state.raft_cluster.read().await;
    let raft = guard.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".into(),
        )
    })?;
    authorize_peer_key(raft, authenticated.0, peer_key.map(|v| v.0), false).await?;
    authorize_overlay_admin(authenticated.0, raft.current_leader().await)?;
    if peer.node_id as u64 != node_id {
        return Err((
            StatusCode::BAD_REQUEST,
            "path node_id must match peer.node_id".into(),
        ));
    }
    sparrow_core::network::validate_overlay_peer_metadata(&peer)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    if !raft.known_node_ids().await.contains(&node_id) {
        return Err((
            StatusCode::CONFLICT,
            "overlay peer is not a committed Raft member".into(),
        ));
    }
    let req = applier::request(
        &node_id.to_string(),
        applier::OP_RESTORE_OVERLAY_PEER,
        serde_json::to_value(&peer).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?,
    );
    let response = raft
        .propose(req)
        .await
        .map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
    if !response.success {
        return Err((
            StatusCode::CONFLICT,
            response
                .error
                .unwrap_or_else(|| "Raft rejected overlay peer restore".into()),
        ));
    }
    Ok(Json(
        serde_json::json!({"status":"restored", "node_id":node_id}),
    ))
}
fn authorize_overlay_peer_update(
    authenticated_node_id: u64,
    peer_node_id: u64,
) -> Result<(), (StatusCode, String)> {
    if authenticated_node_id == peer_node_id {
        Ok(())
    } else {
        Err((
            StatusCode::FORBIDDEN,
            "mTLS certificate identity does not match overlay node_id".into(),
        ))
    }
}
fn authorize_overlay_peer_publish(
    authenticated_node_id: u64,
    peer_node_id: u64,
    peer_is_member: bool,
    publisher_is_voter: bool,
) -> Result<(), (StatusCode, String)> {
    authorize_overlay_peer_update(authenticated_node_id, peer_node_id)?;
    if !peer_is_member {
        return Err((
            StatusCode::CONFLICT,
            "overlay peer is not a committed Raft member".into(),
        ));
    }
    if !publisher_is_voter {
        return Err((
            StatusCode::FORBIDDEN,
            "only a committed voter may publish overlay peer metadata".into(),
        ));
    }
    Ok(())
}
fn authorize_overlay_admin(
    authenticated_node_id: u64,
    leader_node_id: Option<u64>,
) -> Result<(), (StatusCode, String)> {
    if leader_node_id == Some(authenticated_node_id) {
        Ok(())
    } else {
        Err((
            StatusCode::FORBIDDEN,
            "only the authenticated Raft leader may administer overlay peers".into(),
        ))
    }
}

fn authorize_add_learner(
    authenticated_node_id: u64,
    requested_node_id: u64,
    exact_committed_member: bool,
) -> Result<(), (StatusCode, String)> {
    if requested_node_id > 1 && authenticated_node_id == requested_node_id && exact_committed_member
    {
        Ok(())
    } else {
        Err((
            StatusCode::FORBIDDEN,
            "remote admission is disabled; only an already committed node may acknowledge its own identity".into(),
        ))
    }
}

fn authorize_rpc_identity(
    authenticated_node_id: u64,
    claimed_node_id: u64,
) -> Result<(), (StatusCode, String)> {
    if authenticated_node_id == claimed_node_id {
        Ok(())
    } else {
        Err((
            StatusCode::FORBIDDEN,
            "mTLS certificate identity does not match Raft RPC identity".into(),
        ))
    }
}

async fn authorize_peer_key(
    raft: &sparrow_raft::RaftCluster,
    authenticated_node_id: u64,
    peer: Option<AuthenticatedNodeKey>,
    founder_bootstrap_pending: bool,
) -> Result<(), (StatusCode, String)> {
    let Some(peer) = peer else {
        // Unit-level handler tests do not cross TLS. The production acceptor
        // always injects this extension, and a non-test build fails closed.
        if cfg!(test) {
            return Ok(());
        }
        return Err((StatusCode::FORBIDDEN, "mTLS key identity is missing".into()));
    };
    if peer.node_id != authenticated_node_id {
        return Err((
            StatusCode::FORBIDDEN,
            "mTLS node ID/key identity mismatch".into(),
        ));
    }
    if founder_bootstrap_pending {
        return Ok(());
    }
    if !raft.known_node_ids().await.contains(&authenticated_node_id) {
        return Err((
            StatusCode::FORBIDDEN,
            "mTLS identity is not a committed Raft member".into(),
        ));
    }
    let identity = raft
        .active_node_identity(authenticated_node_id)
        .await
        .map_err(|error| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("identity registry unavailable: {error}"),
            )
        })?;
    let Some(identity) = identity else {
        return Err((
            StatusCode::FORBIDDEN,
            "mTLS identity has no active replicated key".into(),
        ));
    };
    if identity.state != "active"
        || identity.generation != peer.generation
        || !identity
            .public_key_sha256
            .eq_ignore_ascii_case(&peer.public_key_sha256)
    {
        return Err((
            StatusCode::FORBIDDEN,
            "mTLS certificate key/generation is revoked or not the active identity".into(),
        ));
    }
    Ok(())
}

async fn founder_bootstrap_pending(
    raft: &sparrow_raft::RaftCluster,
    authenticated_node_id: u64,
    peer: Option<&AuthenticatedNodeKey>,
) -> Result<bool, (StatusCode, String)> {
    if authenticated_node_id != 1 || raft.node_id == 1 {
        return Ok(false);
    }
    let Some(peer) = peer else {
        // Unit-level handler tests use no TLS acceptor; the production acceptor
        // always inserts peer identity and the subsequent auth check rejects
        // an absent key outside test builds.
        if cfg!(test) {
            return Ok(raft.last_applied_log_index().await.is_none());
        }
        return Ok(false);
    };
    let identity = sparrow_raft::certs::TlsNodeIdentity {
        node_id: peer.node_id,
        generation: peer.generation,
        public_key_sha256: peer.public_key_sha256.clone(),
    };
    raft.matches_pinned_founder(&identity)
        .await
        .map_err(|error| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("founder pin unavailable: {error}"),
            )
        })
}

async fn leader_bootstrap_pending(
    raft: &sparrow_raft::RaftCluster,
    authenticated_node_id: u64,
    peer: Option<&AuthenticatedNodeKey>,
) -> Result<bool, (StatusCode, String)> {
    if authenticated_node_id <= 1 || raft.node_id == authenticated_node_id {
        return Ok(false);
    }
    let Some(peer) = peer else {
        return Ok(false);
    };
    let identity = sparrow_raft::certs::TlsNodeIdentity {
        node_id: peer.node_id,
        generation: peer.generation,
        public_key_sha256: peer.public_key_sha256.clone(),
    };
    raft.matches_pinned_leader(&identity)
        .await
        .map_err(|error| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("leader pin unavailable: {error}"),
            )
        })
}

fn authorize_rpc_member_or_founder_bootstrap(
    authenticated_node_id: u64,
    claimed_node_id: u64,
    peer_is_member: bool,
    founder_bootstrap_pending: bool,
) -> Result<(), (StatusCode, String)> {
    authorize_rpc_identity(authenticated_node_id, claimed_node_id)?;
    if peer_is_member || (founder_bootstrap_pending && authenticated_node_id == 1) {
        Ok(())
    } else {
        Err((
            StatusCode::FORBIDDEN,
            "Raft RPC sender is not a committed member or the pinned founder bootstrap peer".into(),
        ))
    }
}

fn authorize_rpc_voter_or_founder_bootstrap(
    authenticated_node_id: u64,
    claimed_node_id: u64,
    peer_is_voter: bool,
    founder_bootstrap_pending: bool,
) -> Result<(), (StatusCode, String)> {
    authorize_rpc_identity(authenticated_node_id, claimed_node_id)?;
    if peer_is_voter || (founder_bootstrap_pending && authenticated_node_id == 1) {
        Ok(())
    } else {
        Err((
            StatusCode::FORBIDDEN,
            "AppendEntries and snapshot RPCs require a committed voter or the pinned founder during initial bootstrap".into(),
        ))
    }
}

async fn raft_add_learner(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
    Json(req): Json<AddLearnerRequest>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    let cluster = state.raft_cluster.read().await;
    let raft = cluster.as_ref().ok_or_else(|| {
        (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".to_string(),
        )
    })?;
    authorize_peer_key(raft, authenticated.0, peer_key.map(|v| v.0), false).await?;
    sparrow_raft::validate_tls_peer_addr(&req.addr).map_err(|error| {
        (
            StatusCode::BAD_REQUEST,
            format!("invalid Raft learner address: {error}"),
        )
    })?;
    let existing = raft
        .known_node_addresses()
        .await
        .iter()
        .any(|(node_id, addr)| *node_id == req.node_id && addr == &req.addr);
    authorize_add_learner(authenticated.0, req.node_id, existing)?;
    if raft
        .has_consumed_join_credential(req.node_id)
        .await
        .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
    {
        return Err((
            StatusCode::CONFLICT,
            "join credential was already consumed; remote re-admission is disabled".into(),
        ));
    }
    if !raft
        .consume_join_credential(req.node_id)
        .await
        .map_err(|error| (StatusCode::SERVICE_UNAVAILABLE, error.to_string()))?
    {
        return Err((
            StatusCode::CONFLICT,
            "join credential has already been consumed; a fresh node identity is required".into(),
        ));
    }
    Ok(Json(
        serde_json::json!({"status": "ok", "node_id": req.node_id}),
    ))
}

/// Promote caught-up learner(s) to full voters (joint-consensus change).
/// Call after the learner has replicated (add_learner blocking=true);
/// without this, new nodes never vote.
async fn raft_promote(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
    Json(req): Json<PromoteRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let cluster = state.raft_cluster.read().await;
    let raft = cluster.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".to_string(),
        )
    })?;
    authorize_peer_key(raft, authenticated.0, peer_key.map(|v| v.0), false).await?;
    authorize_overlay_admin(authenticated.0, raft.current_leader().await)?;
    raft.promote_learner(&req.node_ids)
        .await
        .map_err(|e| (StatusCode::CONFLICT, format!("promote: {e}")))?;
    Ok(Json(
        serde_json::json!({"status": "ok", "voters": req.node_ids}),
    ))
}
async fn raft_recover_joint(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let cluster = state.raft_cluster.read().await;
    let raft = cluster.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".to_string(),
        )
    })?;
    authorize_peer_key(raft, authenticated.0, peer_key.map(|v| v.0), false).await?;
    authorize_overlay_admin(authenticated.0, raft.current_leader().await)?;
    let recovered = raft
        .recover_joint_membership(std::time::Duration::from_secs(5))
        .await
        .map_err(|error| (StatusCode::CONFLICT, error.to_string()))?;
    Ok(Json(
        serde_json::json!({"status": "ok", "recovered_joint": recovered}),
    ))
}
async fn raft_remove_member(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
    axum::extract::Path(node_id): axum::extract::Path<u64>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let cluster = state.raft_cluster.read().await;
    let raft = cluster.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".into(),
        )
    })?;
    authorize_peer_key(raft, authenticated.0, peer_key.map(|v| v.0), false).await?;
    authorize_overlay_admin(authenticated.0, raft.current_leader().await)?;
    if node_id == authenticated.0 || node_id == 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            "cannot revoke the local leader or node ID 0".into(),
        ));
    }
    raft.remove_node(node_id)
        .await
        .map_err(|error| (StatusCode::CONFLICT, error.to_string()))?;
    Ok(Json(
        serde_json::json!({"status":"revoked", "node_id":node_id}),
    ))
}

#[derive(Deserialize)]
struct PromoteRequest {
    node_ids: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdmitAuthorizeRequest {
    pub node_id: u64,
    pub generation: u64,
    pub address: String,
    pub csr_pem: String,
    pub approved_fingerprint: String,
    pub proof: sparrow_raft::certs::AdmissionApprovalProof,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdmitAuthorizeResponse {
    pub existing_certificate_pem: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdmitCompleteRequest {
    pub node_id: u64,
    pub generation: u64,
    pub address: String,
    pub csr_pem: String,
    pub approved_fingerprint: String,
    pub certificate_pem: String,
    pub proof: sparrow_raft::certs::AdmissionApprovalProof,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdmitCompleteResponse {
    pub certificate_pem: String,
}

#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionStage {
    AfterBegin,
    AfterActivate,
}

async fn resolve_issuer_fencing(
    raft: &sparrow_raft::RaftCluster,
    expected_issuer_node_id: u64,
    issuer_key: Option<&AuthenticatedNodeKey>,
) -> anyhow::Result<(u64, String)> {
    if expected_issuer_node_id == sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID {
        anyhow::ensure!(
            issuer_key.is_none(),
            "local administrative admission issuer cannot present peer mTLS key metadata"
        );
        return Ok((0, String::new()));
    }
    if let Some(key) = issuer_key {
        anyhow::ensure!(
            key.node_id == expected_issuer_node_id,
            "authenticated peer node_id {} does not match expected admission issuer {}",
            key.node_id,
            expected_issuer_node_id
        );
        return Ok((key.generation, key.public_key_sha256.to_ascii_lowercase()));
    }
    let active = raft
        .active_node_identity(expected_issuer_node_id)
        .await?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "admission issuer node {expected_issuer_node_id} has no active replicated identity"
            )
        })?;
    Ok((active.generation, active.public_key_sha256))
}

/// Authorize a joining node's key and create a replicated admission barrier in a
/// single atomic Raft command (`ATOMIC_ADMIT_AUTHORIZE_OPERATION`).
///
/// Expiration policy: the authoritative Raft leader evaluates proof `issued_at_unix`
/// and `expires_at_unix` against its own UNIX wall clock on request receipt and
/// again immediately before `propose`, stamping `leader_received_at_unix` into the
/// command. Replicas replay the `leader_received_at_unix <= expires_at_unix` bound
/// deterministically (no linearizable distributed commit clock is claimed). If
/// quorum latency delays commit past expiry or an admission stalls, operators cancel
/// via `revoke_admission_proof` or `abort_stalled_admission`.
pub async fn authorize_admission_on_leader(
    raft: &sparrow_raft::RaftCluster,
    ca_pem: &str,
    expected_issuer_node_id: u64,
    req: &AdmitAuthorizeRequest,
) -> anyhow::Result<AdmitAuthorizeResponse> {
    authorize_admission_on_leader_for_peer(raft, ca_pem, expected_issuer_node_id, None, req).await
}

async fn authorize_admission_on_leader_for_peer(
    raft: &sparrow_raft::RaftCluster,
    ca_pem: &str,
    expected_issuer_node_id: u64,
    issuer_key: Option<&AuthenticatedNodeKey>,
    req: &AdmitAuthorizeRequest,
) -> anyhow::Result<AdmitAuthorizeResponse> {
    let leader = raft.current_leader().await;
    anyhow::ensure!(
        leader == Some(raft.node_id),
        "admission requests must be handled by the current Raft leader (node {} is not leader; current leader: {:?})",
        raft.node_id,
        leader
    );
    anyhow::ensure!(
        req.generation > 0 && req.node_id > 1,
        "invalid node ID or generation"
    );
    sparrow_raft::validate_tls_peer_addr(&req.address)?;
    anyhow::ensure!(
        req.approved_fingerprint.len() == 64
            && req
                .approved_fingerprint
                .bytes()
                .all(|b| b.is_ascii_hexdigit()),
        "invalid approved fingerprint"
    );
    let fingerprint = sparrow_raft::certs::validate_node_csr(
        &req.csr_pem,
        req.node_id,
        &req.approved_fingerprint,
    )?;
    let received_unix = sparrow_raft::certs::current_unix_timestamp()?;
    sparrow_raft::certs::verify_admission_approval_proof(
        &req.proof,
        ca_pem,
        sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
        expected_issuer_node_id,
        req.node_id,
        req.generation,
        &fingerprint,
        &req.csr_pem,
        &req.address,
        received_unix,
    )?;
    anyhow::ensure!(
        !raft.is_node_removal_pending(req.node_id).await?,
        "node {} has a pending removal in Raft; complete removal before issuing a new admission",
        req.node_id
    );
    let (issuer_generation, issuer_public_key_sha256) =
        resolve_issuer_fencing(raft, expected_issuer_node_id, issuer_key).await?;

    // Re-check leader UNIX reception clock and leadership immediately before proposing.
    let propose_unix = sparrow_raft::certs::current_unix_timestamp()?;
    sparrow_raft::certs::verify_admission_approval_proof(
        &req.proof,
        ca_pem,
        sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
        expected_issuer_node_id,
        req.node_id,
        req.generation,
        &fingerprint,
        &req.csr_pem,
        &req.address,
        propose_unix,
    )?;
    anyhow::ensure!(
        raft.current_leader().await == Some(raft.node_id),
        "node {} lost Raft leadership before proposing atomic admission authorization",
        raft.node_id
    );

    let cmd = sparrow_raft::storage::AtomicAdmissionCommand {
        proof_nonce: req.proof.nonce.clone(),
        issuer_node_id: expected_issuer_node_id,
        issuer_generation,
        issuer_public_key_sha256,
        target_node_id: req.node_id,
        generation: req.generation,
        approved_fingerprint: fingerprint.clone(),
        csr_sha256: req.proof.csr_sha256.clone(),
        address: req.address.clone(),
        certificate_pem: None,
        expires_at_unix: req.proof.expires_at_unix,
        leader_received_at_unix: propose_unix,
    };
    let atomic_req = sparrow_raft::storage::atomic_admission_request(
        sparrow_raft::storage::ATOMIC_ADMIT_AUTHORIZE_OPERATION,
        &cmd,
    )?;
    let resp = raft.propose(atomic_req).await?;
    anyhow::ensure!(
        resp.success,
        "atomic admission authorization rejected for node {}: {}",
        req.node_id,
        resp.error.unwrap_or_default()
    );

    let persisted = raft.admission_proof_record(&req.proof.nonce).await?;
    let existing_certificate_pem = match persisted.and_then(|p| p.result_certificate_pem) {
        Some(cert) => {
            sparrow_raft::certs::validate_issued_node_certificate_for_address(
                &cert,
                req.node_id,
                req.generation,
                &fingerprint,
                &req.address,
            )?;
            Some(cert)
        }
        None => None,
    };
    Ok(AdmitAuthorizeResponse {
        existing_certificate_pem,
    })
}

pub async fn complete_admission_on_leader(
    raft: &sparrow_raft::RaftCluster,
    ca_pem: &str,
    expected_issuer_node_id: u64,
    req: &AdmitCompleteRequest,
) -> anyhow::Result<AdmitCompleteResponse> {
    complete_admission_on_leader_for_peer_with_hook(
        raft,
        ca_pem,
        expected_issuer_node_id,
        None,
        req,
        |_| async {},
    )
    .await
}

#[doc(hidden)]
pub async fn complete_admission_on_leader_with_hook<F, Fut>(
    raft: &sparrow_raft::RaftCluster,
    ca_pem: &str,
    expected_issuer_node_id: u64,
    req: &AdmitCompleteRequest,
    on_stage: F,
) -> anyhow::Result<AdmitCompleteResponse>
where
    F: FnMut(AdmissionStage) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    complete_admission_on_leader_for_peer_with_hook(
        raft,
        ca_pem,
        expected_issuer_node_id,
        None,
        req,
        on_stage,
    )
    .await
}

/// Complete a staged admission atomically via `ATOMIC_ADMIT_COMPLETE_OPERATION`
/// before adding the admitted learner and closing the barrier.
///
/// Uses the same leader reception-time expiration policy as
/// `authorize_admission_on_leader` (no linearizable distributed commit clock claim).
async fn complete_admission_on_leader_for_peer_with_hook<F, Fut>(
    raft: &sparrow_raft::RaftCluster,
    ca_pem: &str,
    expected_issuer_node_id: u64,
    issuer_key: Option<&AuthenticatedNodeKey>,
    req: &AdmitCompleteRequest,
    mut on_stage: F,
) -> anyhow::Result<AdmitCompleteResponse>
where
    F: FnMut(AdmissionStage) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let leader = raft.current_leader().await;
    anyhow::ensure!(
        leader == Some(raft.node_id),
        "admission requests must be handled by the current Raft leader (node {} is not leader; current leader: {:?})",
        raft.node_id,
        leader
    );
    anyhow::ensure!(
        req.generation > 0 && req.node_id > 1,
        "invalid node ID or generation"
    );
    sparrow_raft::validate_tls_peer_addr(&req.address)?;
    let fingerprint = sparrow_raft::certs::validate_node_csr(
        &req.csr_pem,
        req.node_id,
        &req.approved_fingerprint,
    )?;
    let received_unix = sparrow_raft::certs::current_unix_timestamp()?;
    sparrow_raft::certs::verify_admission_approval_proof(
        &req.proof,
        ca_pem,
        sparrow_raft::certs::ADMISSION_OP_COMPLETE,
        expected_issuer_node_id,
        req.node_id,
        req.generation,
        &fingerprint,
        &req.csr_pem,
        &req.address,
        received_unix,
    )?;
    sparrow_raft::certs::validate_issued_node_certificate_for_address(
        &req.certificate_pem,
        req.node_id,
        req.generation,
        &fingerprint,
        &req.address,
    )?;
    sparrow_raft::certs::verify_certificate_signed_by_ca(&req.certificate_pem, ca_pem)?;
    anyhow::ensure!(
        !raft.is_node_removal_pending(req.node_id).await?,
        "node {} has a pending removal in Raft; complete removal before issuing a new admission",
        req.node_id
    );
    let (issuer_generation, issuer_public_key_sha256) =
        resolve_issuer_fencing(raft, expected_issuer_node_id, issuer_key).await?;

    let propose_unix = sparrow_raft::certs::current_unix_timestamp()?;
    sparrow_raft::certs::verify_admission_approval_proof(
        &req.proof,
        ca_pem,
        sparrow_raft::certs::ADMISSION_OP_COMPLETE,
        expected_issuer_node_id,
        req.node_id,
        req.generation,
        &fingerprint,
        &req.csr_pem,
        &req.address,
        propose_unix,
    )?;
    anyhow::ensure!(
        raft.current_leader().await == Some(raft.node_id),
        "node {} lost Raft leadership before proposing atomic admission completion",
        raft.node_id
    );

    let cmd = sparrow_raft::storage::AtomicAdmissionCommand {
        proof_nonce: req.proof.nonce.clone(),
        issuer_node_id: expected_issuer_node_id,
        issuer_generation,
        issuer_public_key_sha256,
        target_node_id: req.node_id,
        generation: req.generation,
        approved_fingerprint: fingerprint.clone(),
        csr_sha256: req.proof.csr_sha256.clone(),
        address: req.address.clone(),
        certificate_pem: Some(req.certificate_pem.clone()),
        expires_at_unix: req.proof.expires_at_unix,
        leader_received_at_unix: propose_unix,
    };
    let atomic_req = sparrow_raft::storage::atomic_admission_request(
        sparrow_raft::storage::ATOMIC_ADMIT_COMPLETE_OPERATION,
        &cmd,
    )?;
    let resp = raft.propose(atomic_req).await?;
    anyhow::ensure!(
        resp.success,
        "atomic admission completion rejected for node {}: {}",
        req.node_id,
        resp.error.unwrap_or_default()
    );

    let stored_cert = raft
        .admission_proof_record(&req.proof.nonce)
        .await?
        .and_then(|p| p.result_certificate_pem)
        .ok_or_else(|| {
            anyhow::anyhow!("atomic admission completion committed without persisted certificate")
        })?;
    sparrow_raft::certs::validate_issued_node_certificate_for_address(
        &stored_cert,
        req.node_id,
        req.generation,
        &fingerprint,
        &req.address,
    )?;
    sparrow_raft::certs::verify_certificate_signed_by_ca(&stored_cert, ca_pem)?;
    on_stage(AdmissionStage::AfterActivate).await;

    raft.add_admitted_learner(req.node_id, req.generation, &req.address)
        .await?;
    Ok(AdmitCompleteResponse {
        certificate_pem: stored_cert,
    })
}

/// Read and validate an already-committed admission certificate for an
/// authorized emitter after lost HTTP response, leader change, or restart.
/// Never creates admission barriers or mutates identity state for completed
/// admissions; only finishes an interrupted `activated` learner barrier.
pub async fn recover_admission_on_leader(
    raft: &sparrow_raft::RaftCluster,
    ca_pem: &str,
    expected_issuer_node_id: u64,
    req: &AdmitAuthorizeRequest,
) -> anyhow::Result<AdmitCompleteResponse> {
    recover_admission_on_leader_for_peer(raft, ca_pem, expected_issuer_node_id, None, req).await
}

async fn recover_admission_on_leader_for_peer(
    raft: &sparrow_raft::RaftCluster,
    ca_pem: &str,
    expected_issuer_node_id: u64,
    issuer_key: Option<&AuthenticatedNodeKey>,
    req: &AdmitAuthorizeRequest,
) -> anyhow::Result<AdmitCompleteResponse> {
    let leader = raft.current_leader().await;
    anyhow::ensure!(
        leader == Some(raft.node_id),
        "admission recovery requests must be handled by the current Raft leader (node {} is not leader; current leader: {:?})",
        raft.node_id,
        leader
    );
    anyhow::ensure!(
        req.generation > 0 && req.node_id > 1,
        "invalid node ID or generation"
    );
    sparrow_raft::validate_tls_peer_addr(&req.address)?;
    let fingerprint = sparrow_raft::certs::validate_node_csr(
        &req.csr_pem,
        req.node_id,
        &req.approved_fingerprint,
    )?;
    let now_unix = sparrow_raft::certs::current_unix_timestamp()?;
    sparrow_raft::certs::verify_admission_approval_proof(
        &req.proof,
        ca_pem,
        sparrow_raft::certs::ADMISSION_OP_RECOVER,
        expected_issuer_node_id,
        req.node_id,
        req.generation,
        &fingerprint,
        &req.csr_pem,
        &req.address,
        now_unix,
    )?;
    anyhow::ensure!(
        !raft.is_node_removal_pending(req.node_id).await?,
        "node {} has a pending removal in Raft; refusing admission recovery",
        req.node_id
    );
    if expected_issuer_node_id > 0 {
        anyhow::ensure!(
            !raft
                .is_node_removal_pending(expected_issuer_node_id)
                .await?,
            "admission issuer node {expected_issuer_node_id} has a pending removal"
        );
        anyhow::ensure!(
            raft.is_admission_issuer(expected_issuer_node_id).await?,
            "node {expected_issuer_node_id} is no longer an authorized admission issuer"
        );
        let (expected_gen, expected_pk) =
            resolve_issuer_fencing(raft, expected_issuer_node_id, issuer_key).await?;
        let active_issuer = raft
            .active_node_identity(expected_issuer_node_id)
            .await?
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "admission issuer node {expected_issuer_node_id} has no active replicated identity"
                )
            })?;
        anyhow::ensure!(
            active_issuer.state == "active"
                && active_issuer.generation == expected_gen
                && active_issuer.public_key_sha256 == expected_pk,
            "admission issuer node {expected_issuer_node_id} presented stale or revoked key"
        );
    }

    let identity = raft
        .node_identity_state(req.node_id, req.generation)
        .await?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "no committed identity exists for node {} generation {}",
                req.node_id,
                req.generation
            )
        })?;
    anyhow::ensure!(
        identity.state == "active",
        "node {} generation {} admission is not active (state={})",
        req.node_id,
        req.generation,
        identity.state
    );
    anyhow::ensure!(
        identity.public_key_sha256 == fingerprint,
        "generation is already bound to a different public key"
    );
    let cert = identity.certificate_pem.ok_or_else(|| {
        anyhow::anyhow!(
            "active identity for node {} lacks committed certificate",
            req.node_id
        )
    })?;
    sparrow_raft::certs::validate_issued_node_certificate_for_address(
        &cert,
        req.node_id,
        req.generation,
        &fingerprint,
        &req.address,
    )?;
    sparrow_raft::certs::verify_certificate_signed_by_ca(&cert, ca_pem)?;

    let proof_rec = raft
        .completed_admission_proof_for_target(req.node_id, req.generation)
        .await?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "no committed completion proof exists for node {} generation {}",
                req.node_id,
                req.generation
            )
        })?;
    anyhow::ensure!(
        proof_rec.operation == sparrow_raft::storage::ATOMIC_ADMIT_COMPLETE_OPERATION
            && proof_rec.status == "used"
            && matches!(proof_rec.phase.as_str(), "activated" | "completed")
            && proof_rec.target_node_id == req.node_id
            && proof_rec.generation == req.generation
            && proof_rec.approved_fingerprint == fingerprint
            && proof_rec.csr_sha256 == req.proof.csr_sha256
            && proof_rec.address == req.address
            && proof_rec.result_certificate_pem.as_deref() == Some(cert.as_str()),
        "recovery request parameters do not match committed admission proof"
    );
    if proof_rec.issuer_node_id > 0 {
        anyhow::ensure!(
            proof_rec.issuer_node_id == expected_issuer_node_id,
            "admission for node {} was committed by issuer node {}, not {expected_issuer_node_id}",
            req.node_id,
            proof_rec.issuer_node_id
        );
    }

    if proof_rec.phase == "activated" {
        raft.add_admitted_learner(req.node_id, req.generation, &req.address)
            .await?;
    } else {
        anyhow::ensure!(
            !raft.is_node_admission_pending(req.node_id).await?,
            "completed admission for node {} unexpectedly retains a pending barrier",
            req.node_id
        );
        if let Some((_, known_addr)) = raft
            .known_node_addresses()
            .await
            .into_iter()
            .find(|(id, _)| *id == req.node_id)
        {
            anyhow::ensure!(
                known_addr == req.address,
                "Raft node {} is registered at {known_addr}, refusing conflicting recovery address {}",
                req.node_id,
                req.address
            );
        }
    }

    Ok(AdmitCompleteResponse {
        certificate_pem: cert,
    })
}

async fn authorize_admission_issuer_peer(
    raft: &sparrow_raft::RaftCluster,
    authenticated_node_id: u64,
    peer_key: Option<AuthenticatedNodeKey>,
) -> Result<Option<AuthenticatedNodeKey>, (StatusCode, String)> {
    authorize_peer_key(raft, authenticated_node_id, peer_key.clone(), false).await?;
    let leader = raft.current_leader().await;
    if leader != Some(raft.node_id) {
        return Err((
            StatusCode::CONFLICT,
            format!(
                "admission requests must be handled by the current Raft leader (node {} is not leader; current leader: {leader:?})",
                raft.node_id
            ),
        ));
    }
    if !raft.is_voter(authenticated_node_id).await {
        return Err((
            StatusCode::FORBIDDEN,
            "only a committed Raft voter may forward node admissions".into(),
        ));
    }
    let is_issuer = raft
        .is_admission_issuer(authenticated_node_id)
        .await
        .map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
    if !is_issuer {
        return Err((
            StatusCode::FORBIDDEN,
            format!(
                "voter node {authenticated_node_id} is not an explicitly authorized admission issuer"
            ),
        ));
    }
    Ok(peer_key)
}

async fn raft_admit_authorize(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
    Extension(ca_pem): Extension<ClusterCaPem>,
    Json(req): Json<AdmitAuthorizeRequest>,
) -> Result<Json<AdmitAuthorizeResponse>, (StatusCode, String)> {
    let cluster = state.raft_cluster.read().await;
    let raft = cluster.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".to_string(),
        )
    })?;
    let verified_key =
        authorize_admission_issuer_peer(raft, authenticated.0, peer_key.map(|v| v.0)).await?;
    let now_unix = sparrow_raft::certs::current_unix_timestamp()
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let fingerprint = sparrow_raft::certs::validate_node_csr(
        &req.csr_pem,
        req.node_id,
        &req.approved_fingerprint,
    )
    .map_err(|e| (StatusCode::BAD_REQUEST, format!("{e:#}")))?;
    sparrow_raft::certs::verify_admission_approval_proof(
        &req.proof,
        &ca_pem.0,
        sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
        authenticated.0,
        req.node_id,
        req.generation,
        &fingerprint,
        &req.csr_pem,
        &req.address,
        now_unix,
    )
    .map_err(|error| {
        (
            StatusCode::FORBIDDEN,
            format!("administrative admission proof rejected: {error}"),
        )
    })?;
    let resp = authorize_admission_on_leader_for_peer(
        raft,
        &ca_pem.0,
        authenticated.0,
        verified_key.as_ref(),
        &req,
    )
    .await
    .map_err(|error| (StatusCode::CONFLICT, format!("{error:#}")))?;
    Ok(Json(resp))
}

async fn raft_admit_complete(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
    Extension(ca_pem): Extension<ClusterCaPem>,
    Json(req): Json<AdmitCompleteRequest>,
) -> Result<Json<AdmitCompleteResponse>, (StatusCode, String)> {
    let cluster = state.raft_cluster.read().await;
    let raft = cluster.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".to_string(),
        )
    })?;
    let verified_key =
        authorize_admission_issuer_peer(raft, authenticated.0, peer_key.map(|v| v.0)).await?;
    let now_unix = sparrow_raft::certs::current_unix_timestamp()
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let fingerprint = sparrow_raft::certs::validate_node_csr(
        &req.csr_pem,
        req.node_id,
        &req.approved_fingerprint,
    )
    .map_err(|e| (StatusCode::BAD_REQUEST, format!("{e:#}")))?;
    sparrow_raft::certs::verify_admission_approval_proof(
        &req.proof,
        &ca_pem.0,
        sparrow_raft::certs::ADMISSION_OP_COMPLETE,
        authenticated.0,
        req.node_id,
        req.generation,
        &fingerprint,
        &req.csr_pem,
        &req.address,
        now_unix,
    )
    .map_err(|error| {
        (
            StatusCode::FORBIDDEN,
            format!("administrative admission proof rejected: {error}"),
        )
    })?;
    sparrow_raft::certs::verify_certificate_signed_by_ca(&req.certificate_pem, &ca_pem.0).map_err(
        |error| {
            (
                StatusCode::FORBIDDEN,
                format!("node certificate rejected by cluster CA policy: {error}"),
            )
        },
    )?;
    let resp = complete_admission_on_leader_for_peer_with_hook(
        raft,
        &ca_pem.0,
        authenticated.0,
        verified_key.as_ref(),
        &req,
        |_| async {},
    )
    .await
    .map_err(|error| (StatusCode::CONFLICT, format!("{error:#}")))?;
    Ok(Json(resp))
}

async fn raft_admit_recover(
    State(state): State<SharedAppState>,
    Extension(authenticated): Extension<AuthenticatedNodeId>,
    peer_key: Option<Extension<AuthenticatedNodeKey>>,
    Extension(ca_pem): Extension<ClusterCaPem>,
    Json(req): Json<AdmitAuthorizeRequest>,
) -> Result<Json<AdmitCompleteResponse>, (StatusCode, String)> {
    let cluster = state.raft_cluster.read().await;
    let raft = cluster.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Raft not initialized".to_string(),
        )
    })?;
    let verified_key =
        authorize_admission_issuer_peer(raft, authenticated.0, peer_key.map(|v| v.0)).await?;
    let now_unix = sparrow_raft::certs::current_unix_timestamp()
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let fingerprint = sparrow_raft::certs::validate_node_csr(
        &req.csr_pem,
        req.node_id,
        &req.approved_fingerprint,
    )
    .map_err(|e| (StatusCode::BAD_REQUEST, format!("{e:#}")))?;
    sparrow_raft::certs::verify_admission_approval_proof(
        &req.proof,
        &ca_pem.0,
        sparrow_raft::certs::ADMISSION_OP_RECOVER,
        authenticated.0,
        req.node_id,
        req.generation,
        &fingerprint,
        &req.csr_pem,
        &req.address,
        now_unix,
    )
    .map_err(|error| {
        (
            StatusCode::FORBIDDEN,
            format!("administrative admission recovery proof rejected: {error}"),
        )
    })?;
    let resp = recover_admission_on_leader_for_peer(
        raft,
        &ca_pem.0,
        authenticated.0,
        verified_key.as_ref(),
        &req,
    )
    .await
    .map_err(|error| (StatusCode::CONFLICT, format!("{error:#}")))?;
    Ok(Json(resp))
}

// ── Init ──

pub fn init_cluster(
    name: &str,
    node_name: &str,
    addr: &str,
    raft_cluster: Option<std::sync::Arc<sparrow_raft::RaftCluster>>,
) -> SharedAppState {
    init_cluster_with_auth(name, node_name, addr, raft_cluster, None)
}

pub fn init_cluster_with_auth(
    name: &str,
    node_name: &str,
    addr: &str,
    raft_cluster: Option<std::sync::Arc<sparrow_raft::RaftCluster>>,
    auth_token: Option<String>,
) -> SharedAppState {
    init_cluster_with_vault(name, node_name, addr, raft_cluster, auth_token, None, None)
}

pub fn init_cluster_with_vault(
    name: &str,
    node_name: &str,
    addr: &str,
    raft_cluster: Option<std::sync::Arc<sparrow_raft::RaftCluster>>,
    auth_token: Option<String>,
    vault_key: Option<String>,
    state_store: Option<Arc<StateStore>>,
) -> SharedAppState {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let cluster = ClusterState {
        name: name.to_string(),
        nodes: HashMap::from([(
            "self".to_string(),
            ClusterNode {
                id: "self".to_string(),
                name: node_name.to_string(),
                addr: addr.to_string(),
                role: "leader".to_string(),
                status: "ready".to_string(),
                last_heartbeat: now,
                containers: 0,
            },
        )]),
    };

    let mut routes = vec![];
    let mut ips = HashMap::new();

    if let Some(ref store) = state_store {
        if let Ok(saved_routes) = store.list_proxy_routes() {
            for (domain, target_port, service_name, tls) in saved_routes {
                routes.push(ProxyRoute {
                    domain,
                    target_port,
                    service_name,
                    tls,
                });
            }
        }
        if let Ok(active_ips) = store.get_active_container_ips() {
            ips = active_ips;
        }
    }

    Arc::new(AppState {
        cluster: RwLock::new(cluster),
        proxy_routes: RwLock::new(routes),
        container_ips: RwLock::new(ips),
        round_robin: RwLock::new(HashMap::new()),
        autoscale_policies: RwLock::new(HashMap::new()),
        alerts: RwLock::new(AlertState {
            channels: vec![],
            events: vec![],
        }),
        raft_cluster: RwLock::new(raft_cluster),
        state_store,
        runtime: None,
        rate_limiter: RwLock::new(HashMap::new()),
        auth_token,
        vault_key: RwLock::new(vault_key),
        dashboard_tx: {
            let (tx, _) = tokio::sync::broadcast::channel(64);
            tx
        },
    })
}

/// Attach a PodmanRuntime handle so log endpoints can read containers.
/// Call once at daemon startup; tests leave it None (503 quét).
pub fn set_runtime(state: &SharedAppState, runtime: std::sync::Arc<sparrow_podman::PodmanRuntime>) {
    // AppState behind Arc: interior mutability via try_write would need RwLock;
    // runtime is set once before serving, so unsafe-free option: store in a
    // one-shot via unsafe cell is overkill — instead handlers read via a
    // static-free approach: we use Arc::get_mut fallback... simplest correct:
    // keep Option but set here through a mutable borrow obtained once.
    // NOTE: implemented via pointer write guarded by single-threaded startup.
    let ptr = std::sync::Arc::as_ptr(state) as *mut AppState;
    // SAFETY: called once before any request is served; no concurrent readers yet.
    unsafe {
        (*ptr).runtime = Some(runtime);
    }
}

// ── Secret Handlers ──

/// List all secret names.
async fn secret_list(State(state): State<SharedAppState>) -> ApiResult<Json<Vec<String>>> {
    let store = state.state_store.as_ref().ok_or_else(store_unavailable)?;
    store
        .list_secrets()
        .map(Json)
        .map_err(|e| SparrowError::Internal(format!("Failed to list secrets: {e}")).into())
}

/// Get a decrypted secret value.
async fn secret_get(
    State(state): State<SharedAppState>,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> ApiResult<String> {
    let store = state.state_store.as_ref().ok_or_else(store_unavailable)?;
    let vault_key = state.vault_key.read().await;
    let key = vault_key
        .as_ref()
        .ok_or_else(|| SparrowError::Unavailable("Vault not initialized".to_string()))?;
    let encrypted = store
        .get_secret(&name)
        .map_err(|e| SparrowError::Internal(format!("Failed to read secret: {e}")))?
        .ok_or_else(|| SparrowError::SecretNotFound(name.clone()))?;
    let decrypted = sparrow_core::crypto::decrypt(&encrypted, key)
        .ok_or_else(|| SparrowError::VaultError("Failed to decrypt secret".to_string()))?;
    Ok(decrypted)
}

/// Set (create or update) a secret.
#[derive(Deserialize)]
struct SetSecretRequest {
    value: String,
}

async fn secret_set(
    State(state): State<SharedAppState>,
    axum::extract::Path(name): axum::extract::Path<String>,
    Json(body): Json<SetSecretRequest>,
) -> ApiResult<Json<serde_json::Value>> {
    let store = state.state_store.as_ref().ok_or_else(store_unavailable)?;
    let vault_key = state.vault_key.read().await;
    let key = vault_key
        .as_ref()
        .ok_or_else(|| SparrowError::Unavailable("Vault not initialized".to_string()))?;
    let encrypted = sparrow_core::crypto::encrypt(&body.value, key);
    // Clustered mode: replicate before applying locally. The local applier
    // mirrors the commit back into this same store (idempotent).
    if let Some(req) = replicate_or_none(
        &state,
        crate::applier::request(
            &name,
            crate::applier::OP_SET_SECRET,
            serde_json::json!({ "encrypted_value": encrypted }),
        ),
    )
    .await?
    {
        let _ = req;
    } else {
        store
            .set_secret(&name, &encrypted)
            .map_err(|e| SparrowError::Internal(format!("Failed to store secret: {e}")))?;
    }
    Ok(Json(serde_json::json!({"status": "stored", "name": name})))
}

/// Delete a secret.
async fn secret_delete(
    State(state): State<SharedAppState>,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    // Clustered delete must replicate first; the boolean comes from the
    // commit path, not a direct local read.
    if replicate_or_none(
        &state,
        crate::applier::request(
            &name,
            crate::applier::OP_DELETE_SECRET,
            serde_json::Value::Null,
        ),
    )
    .await?
    .is_some()
    {
        // Local mirror happens via the applier; report optimistically.
        return Ok(Json(serde_json::json!({"status": "removed", "name": name})));
    }
    let store = state.state_store.as_ref().ok_or_else(store_unavailable)?;
    let removed = store
        .delete_secret(&name)
        .map_err(|e| SparrowError::Internal(format!("Failed to delete secret: {e}")))?;
    if removed {
        Ok(Json(serde_json::json!({"status": "removed", "name": name})))
    } else {
        Err(SparrowError::SecretNotFound(name).into())
    }
}

// ── Service CRUD Handlers ──

async fn service_list(
    State(state): State<SharedAppState>,
) -> ApiResult<Json<Vec<serde_json::Value>>> {
    let store = state.state_store.as_ref().ok_or_else(store_unavailable)?;
    let services = store
        .list_services()
        .map_err(|e| SparrowError::Internal(format!("list: {e}")))?;
    Ok(Json(
        services
            .into_iter()
            .map(|s| {
                serde_json::json!({
                    "id": s.id, "name": s.name, "image": s.image,
                    "desired_replicas": s.desired_replicas,
                    "ports": s.ports, "created_at": s.created_at,
                })
            })
            .collect(),
    ))
}

async fn service_get(
    State(state): State<SharedAppState>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    let store = state.state_store.as_ref().ok_or_else(store_unavailable)?;
    let svc = store
        .get_service(&id)
        .map_err(|e| SparrowError::Internal(format!("get: {e}")))?
        .ok_or_else(|| SparrowError::ServiceNotFound(id.clone()))?;
    let containers = store.get_service_containers(&svc.id).unwrap_or_default();
    Ok(Json(serde_json::json!({
        "service": {
            "id": svc.id, "name": svc.name, "image": svc.image,
            "desired_replicas": svc.desired_replicas,
            "ports": svc.ports, "created_at": svc.created_at,
        },
        "containers": containers,
    })))
}

async fn service_delete(
    State(state): State<SharedAppState>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    if replicate_or_none(
        &state,
        crate::applier::request(
            &id,
            crate::applier::OP_DELETE_SERVICE,
            serde_json::Value::Null,
        ),
    )
    .await?
    .is_some()
    {
        return Ok(Json(serde_json::json!({"removed": true})));
    }
    let store = state.state_store.as_ref().ok_or_else(store_unavailable)?;
    let removed = store
        .delete_service(&id)
        .map_err(|e| SparrowError::Internal(format!("delete: {e}")))?;
    if !removed {
        return Err(SparrowError::ServiceNotFound(id).into());
    }
    Ok(Json(serde_json::json!({"removed": removed})))
}

async fn stack_list(
    State(state): State<SharedAppState>,
) -> ApiResult<Json<Vec<serde_json::Value>>> {
    let store = state.state_store.as_ref().ok_or_else(store_unavailable)?;
    let services = store
        .list_services()
        .map_err(|e| SparrowError::Internal(format!("list stacks: {e}")))?;
    let mut stacks: std::collections::BTreeMap<String, Vec<String>> =
        std::collections::BTreeMap::new();
    for service in services {
        if let Some(stack_name) = service.labels.get("sparrow.stack") {
            stacks
                .entry(stack_name.clone())
                .or_default()
                .push(service.name);
        }
    }
    Ok(Json(
        stacks
            .into_iter()
            .map(|(name, mut services)| {
                services.sort();
                serde_json::json!({ "name": name, "services": services })
            })
            .collect(),
    ))
}

async fn stack_deploy(
    State(state): State<SharedAppState>,
    axum::extract::Path(stack_name): axum::extract::Path<String>,
    Json(services): Json<Vec<sparrow_core::ServiceSpec>>,
) -> ApiResult<Json<serde_json::Value>> {
    if stack_name.trim().is_empty() || services.is_empty() {
        return Err(SparrowError::InvalidArgument(
            "stack name and at least one service are required".to_string(),
        )
        .into());
    }
    let service_prefix = format!("{stack_name}_");
    for service in &services {
        if !service.name.starts_with(service_prefix.as_str())
            || service.labels.get("sparrow.stack") != Some(&stack_name)
        {
            return Err(SparrowError::InvalidArgument(format!(
                "service '{}' is not namespaced under stack '{stack_name}'",
                service.name
            ))
            .into());
        }
    }
    let request = crate::applier::request(
        &stack_name,
        crate::applier::OP_UPSERT_STACK,
        serde_json::to_value(&services)
            .map_err(|e| SparrowError::Internal(format!("serialize stack: {e}")))?,
    );
    if replicate_or_none(&state, request).await?.is_none() {
        let store = state.state_store.as_ref().ok_or_else(store_unavailable)?;
        store
            .upsert_services_atomic(&services)
            .map_err(|e| SparrowError::Internal(format!("deploy stack: {e}")))?;
    }
    Ok(Json(serde_json::json!({
        "stack": stack_name,
        "services": services.len(),
        "deployed": true,
    })))
}

async fn stack_delete(
    State(state): State<SharedAppState>,
    axum::extract::Path(stack_name): axum::extract::Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    if stack_name.trim().is_empty() {
        return Err(SparrowError::InvalidArgument("stack name is required".to_string()).into());
    }
    let store = state.state_store.as_ref().ok_or_else(store_unavailable)?;
    let existing = store
        .list_services()
        .map_err(|e| SparrowError::Internal(format!("list stack services: {e}")))?
        .iter()
        .filter(|service| service.labels.get("sparrow.stack") == Some(&stack_name))
        .count();
    let request = crate::applier::request(
        &stack_name,
        crate::applier::OP_DELETE_STACK,
        serde_json::json!({ "stack_name": stack_name }),
    );
    if replicate_or_none(&state, request).await?.is_none() {
        store
            .delete_stack_services(&stack_name)
            .map_err(|e| SparrowError::Internal(format!("delete stack: {e}")))?;
    }
    Ok(Json(serde_json::json!({
        "stack": stack_name,
        "removed_services": existing,
    })))
}

#[derive(Deserialize)]
struct ScaleRequest {
    replicas: u32,
}

async fn service_scale(
    State(state): State<SharedAppState>,
    axum::extract::Path(id): axum::extract::Path<String>,
    Json(req): Json<ScaleRequest>,
) -> ApiResult<Json<serde_json::Value>> {
    if replicate_or_none(&state, crate::applier::scale_request(&id, req.replicas))
        .await?
        .is_some()
    {
        return Ok(Json(
            serde_json::json!({"updated": true, "replicas": req.replicas}),
        ));
    }
    let store = state.state_store.as_ref().ok_or_else(store_unavailable)?;
    let updated = store
        .update_replicas(&id, req.replicas)
        .map_err(|e| SparrowError::Internal(format!("scale: {e}")))?;
    if !updated {
        return Err(SparrowError::ServiceNotFound(id).into());
    }
    Ok(Json(
        serde_json::json!({"updated": updated, "replicas": req.replicas}),
    ))
}

// ── Service Logs (aggregated multi-replica) ──

#[derive(serde::Deserialize)]
struct LogsQuery {
    #[serde(default = "default_log_tail")]
    tail: u32,
}

fn default_log_tail() -> u32 {
    100
}

/// GET /api/v1/services/{id}/logs?tail=N — aggregate `podman logs` across all
/// live replicas of the service. No runtime attached (tests) → 503;
/// unknown service → 404.
async fn service_logs(
    State(state): State<SharedAppState>,
    axum::extract::Path(id): axum::extract::Path<String>,
    axum::extract::Query(q): axum::extract::Query<LogsQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let store = state.state_store.as_ref().ok_or_else(store_unavailable)?;
    let svc = store
        .get_service(&id)
        .map_err(|e| SparrowError::Internal(format!("get: {e}")))?
        .ok_or_else(|| SparrowError::ServiceNotFound(id.clone()))?;
    let runtime = state
        .runtime
        .as_ref()
        .ok_or_else(|| SparrowError::Unavailable("log runtime not attached".to_string()))?;
    let containers = runtime
        .list_containers(&svc.name)
        .await
        .map_err(|e| SparrowError::Internal(format!("list: {e}")))?;
    let mut entries: Vec<serde_json::Value> = vec![];
    for c in &containers {
        let lines = runtime
            .logs(&c.name, q.tail)
            .await
            .map_err(|e| SparrowError::Internal(format!("logs: {e}")))?;
        for line in lines {
            entries.push(serde_json::json!({ "container": c.name, "line": line }));
        }
    }
    Ok(Json(serde_json::json!({
        "service": svc.name,
        "containers": containers.len(),
        "tail": q.tail,
        "logs": entries,
    })))
}

/// GET /api/v1/services/{id}/logs/stream?tail=N — SSE fan-out of live replica logs.
/// Replays last `tail` lines per replica, then streams new lines until the
/// client disconnects. Each event data: `[container] line`. Errors are a
/// single `error` event; the stream type is boxed so both paths unify.
async fn service_logs_stream(
    State(state): State<SharedAppState>,
    axum::extract::Path(id): axum::extract::Path<String>,
    axum::extract::Query(q): axum::extract::Query<LogsQuery>,
) -> axum::response::Sse<
    std::pin::Pin<
        Box<
            dyn futures_util::Stream<
                    Item = Result<axum::response::sse::Event, std::convert::Infallible>,
                > + Send,
        >,
    >,
> {
    use futures_util::StreamExt;
    // Resolve everything fallible BEFORE building the stream.
    let resolved: Result<(String, std::sync::Arc<sparrow_podman::PodmanRuntime>, u32), String> =
        (|| {
            let store = state
                .state_store
                .as_ref()
                .ok_or_else(|| "state store not available".to_string())?;
            let svc = store
                .get_service(&id)
                .map_err(|e| format!("get: {e}"))?
                .ok_or_else(|| format!("Service '{id}' not found"))?;
            let runtime = state
                .runtime
                .as_ref()
                .ok_or_else(|| "log runtime not attached".to_string())?;
            Ok((svc.name.clone(), std::sync::Arc::clone(runtime), q.tail))
        })();
    let (svc_name, runtime, tail) = match resolved {
        Ok(v) => v,
        Err(msg) => {
            let s = futures_util::stream::once(async move {
                Ok(axum::response::sse::Event::default()
                    .event("error")
                    .data(msg))
            });
            return axum::response::Sse::new(Box::pin(s));
        }
    };
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    tokio::spawn(async move {
        // Discover replicas once (snapshot; late-joining replicas are out of scope).
        let containers = match runtime.list_containers(&svc_name).await {
            Ok(c) => c,
            Err(_) => return,
        };
        // Replay tail per replica first (ordered by container, then line).
        for c in &containers {
            if let Ok(lines) = runtime.logs(&c.name, tail).await {
                for line in lines {
                    let _ = tx.send(format!("[{}] {}", c.name, line));
                }
            }
        }
        // Then follow live lines; children die with the task on client drop.
        let mut _children = vec![];
        for c in &containers {
            let cname = c.name.clone();
            let (ltx, mut lrx) = tokio::sync::mpsc::unbounded_channel::<String>();
            if let Ok(child) = runtime.logs_follow(&cname, 0, ltx).await {
                _children.push(child);
                let tx2 = tx.clone();
                tokio::spawn(async move {
                    while let Some(line) = lrx.recv().await {
                        let _ = tx2.send(format!("[{cname}] {line}"));
                    }
                });
            }
        }
        // Park until receivers drop (client disconnect kills the task anyway).
        futures_util::future::pending::<()>().await;
    });
    let s = tokio_stream::wrappers::UnboundedReceiverStream::new(rx)
        .map(|line| Ok(axum::response::sse::Event::default().data(line)));
    axum::response::Sse::new(Box::pin(s))
}

/// Propose `req` through Raft when this node is clustered.
/// Returns `Ok(Some(response))` if replicated (callers skip the direct
/// SQLite write — the local applier mirrors the commit), or `Ok(None)` in
/// single-node mode (callers write SQLite directly as before).
async fn replicate_or_none(
    state: &SharedAppState,
    req: sparrow_raft::RaftRequest,
) -> ApiResult<Option<sparrow_raft::RaftResponse>> {
    let guard = state.raft_cluster.read().await;
    let Some(cluster) = guard.as_ref() else {
        return Ok(None);
    };
    let resp = cluster
        .propose(req)
        .await
        .map_err(|e| SparrowError::RaftError(e.to_string()))?;
    if !resp.success {
        return Err(SparrowError::RaftError(
            resp.error
                .unwrap_or_else(|| "state machine rejected write".to_string()),
        )
        .into());
    }
    Ok(Some(resp))
}

// ── WebSocket Dashboard ──

/// WebSocket handler that pushes live cluster status every 5 seconds.
async fn ws_dashboard_handler(
    ws: WebSocketUpgrade,
    State(state): State<SharedAppState>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_dashboard_ws(socket, state))
}

async fn handle_dashboard_ws(mut socket: WebSocket, state: SharedAppState) {
    let mut rx = state.dashboard_tx.subscribe();
    let ping_interval = tokio::time::interval(std::time::Duration::from_secs(5));

    // Initial status push
    let status = build_dashboard_status(&state).await;
    let _ = socket.send(Message::Text(status)).await;

    tokio::pin!(ping_interval);

    loop {
        tokio::select! {
            _ = ping_interval.tick() => {
                let status = build_dashboard_status(&state).await;
                if socket.send(Message::Text(status)).await.is_err() {
                    break;
                }
            }
            Ok(msg) = rx.recv() => {
                if socket.send(Message::Text(msg)).await.is_err() {
                    break;
                }
            }
        }
    }
}

async fn build_dashboard_status(state: &SharedAppState) -> String {
    let cluster = state.cluster.read().await;
    let nodes: Vec<_> = cluster.nodes.values().map(|n| {
        serde_json::json!({"id": n.id, "name": n.name, "addr": n.addr, "role": n.role, "status": n.status})
    }).collect();

    let proxy_routes = state.proxy_routes.read().await;
    let routes: Vec<_> = proxy_routes.iter().map(|r| {
        serde_json::json!({"domain": r.domain, "target_port": r.target_port, "service": r.service_name, "tls": r.tls})
    }).collect();

    let services = state
        .state_store
        .as_ref()
        .and_then(|s| s.list_services().ok())
        .map(|svcs| {
            svcs.into_iter()
                .map(|s| {
                    serde_json::json!({
                        "id": s.id, "name": s.name, "image": s.image,
                        "replicas": s.desired_replicas, "ports": s.ports,
                    })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    serde_json::json!({
        "node_count": cluster.nodes.len(),
        "nodes": nodes,
        "routes": routes,
        "services": services,
        "timestamp": chrono::Utc::now().to_rfc3339(),
    })
    .to_string()
}

// ── AppState helpers for main.rs ──

impl AppState {
    /// Register or update a proxy route for a service
    pub async fn register_route(
        &self,
        domain: &str,
        service_name: &str,
        target_port: u16,
        tls: bool,
    ) {
        let mut routes = self.proxy_routes.write().await;
        routes.retain(|r| r.domain != domain);
        routes.push(ProxyRoute {
            domain: domain.to_string(),
            target_port,
            service_name: service_name.to_string(),
            tls,
        });
        if let Some(ref store) = self.state_store {
            let _ = store.save_proxy_route(domain, target_port, service_name, tls);
        }
    }

    /// Remove proxy route for a domain
    pub async fn remove_route(&self, domain: &str) {
        let mut routes = self.proxy_routes.write().await;
        routes.retain(|r| r.domain != domain);
        if let Some(ref store) = self.state_store {
            let _ = store.delete_proxy_route(domain);
        }
    }

    /// Update the container IP cache for a service (add or update a container IP)
    pub async fn add_container_ip(&self, service_name: &str, ip: &str) {
        let mut ips = self.container_ips.write().await;
        ips.entry(service_name.to_string())
            .or_insert_with(Vec::new)
            .push(ip.to_string());
    }

    /// Remove a container IP from the cache
    pub async fn remove_container_ip(&self, service_name: &str, ip: &str) {
        let mut ips = self.container_ips.write().await;
        if let Some(list) = ips.get_mut(service_name) {
            list.retain(|i| i != ip);
        }
    }
}

#[cfg(test)]
mod logs_tests {
    use super::*;
    use axum::extract::{Path, Query, State};

    fn state_no_runtime() -> SharedAppState {
        init_cluster("t", "n", "127.0.0.1:7443", None)
    }

    fn state_with_store() -> SharedAppState {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("t.db");
        let store = Arc::new(StateStore::new(db.to_str().unwrap()).unwrap());
        std::mem::forget(dir);
        let mut spec = sparrow_core::ServiceSpec::new("web", "nginx");
        spec.desired_replicas = 1;
        store.create_service(&spec).unwrap();
        init_cluster_with_vault("t", "n", "127.0.0.1:7443", None, None, None, Some(store))
    }

    async fn send_test_request(
        address: std::net::SocketAddr,
        method: &str,
        path: &str,
        body: &str,
    ) -> (u16, serde_json::Value) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();

        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let response = String::from_utf8(response).unwrap();
        let (headers, response_body) = response.split_once("\r\n\r\n").unwrap();
        let status = headers
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        (status, serde_json::from_str(response_body).unwrap())
    }

    #[tokio::test]
    async fn stack_routes_match_and_extract_stack_name_over_http() {
        let dir = tempfile::tempdir().unwrap();
        let database_path = dir.path().join("api-stack-routing.db");
        let store = Arc::new(StateStore::new(database_path.to_str().unwrap()).unwrap());
        let state =
            init_cluster_with_vault("t", "n", "127.0.0.1:7443", None, None, None, Some(store));
        let router = api_routes()
            .layer(middleware::from_fn_with_state(
                state.clone(),
                rate_limit_check,
            ))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
        });

        let services = sparrow_core::deploy::DeployManifest::stack_service_specs(
            "services:\n  web:\n    image: nginx\n",
            "demo",
        )
        .unwrap();
        let body = serde_json::to_string(&services).unwrap();
        let (post_status, post_body) =
            send_test_request(address, "POST", "/api/v1/stacks/demo", &body).await;
        assert_eq!(post_status, StatusCode::OK.as_u16());
        assert_eq!(post_body["stack"], "demo");

        let (delete_status, delete_body) =
            send_test_request(address, "DELETE", "/api/v1/stacks/demo", "").await;
        assert_eq!(delete_status, StatusCode::OK.as_u16());
        assert_eq!(delete_body["stack"], "demo");
        assert_eq!(delete_body["removed_services"], 1);

        let _ = shutdown_tx.send(());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn logs_unknown_service_is_404() {
        let state = state_with_store();
        let err = service_logs(
            State(state),
            Path("nope".to_string()),
            Query(LogsQuery { tail: 10 }),
        )
        .await
        .unwrap_err();
        assert_eq!(err.0.http_status(), 404);
    }

    #[tokio::test]
    async fn logs_without_runtime_is_503() {
        let state = state_with_store();
        let err = service_logs(
            State(state),
            Path("web".to_string()),
            Query(LogsQuery { tail: 10 }),
        )
        .await
        .unwrap_err();
        assert_eq!(err.0.http_status(), 503);
    }

    #[tokio::test]
    async fn snapshot_rpc_accepts_payload_larger_than_axums_two_mib_default() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let state = state_no_runtime();
        let app = Router::new()
            .route(
                "/raft/snapshot",
                post(raft_snapshot).layer(DefaultBodyLimit::max(MAX_SNAPSHOT_RPC_BODY_BYTES)),
            )
            .layer(axum::Extension(AuthenticatedNodeId(1)))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let body = vec![b'x'; 3 * 1024 * 1024];
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let headers = format!(
            "POST /raft/snapshot HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        stream.write_all(headers.as_bytes()).await.unwrap();
        stream.write_all(&body).await.unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();

        let response = String::from_utf8_lossy(&response);
        assert!(
            response.starts_with("HTTP/1.1 503"),
            "response was: {response}"
        );
        server.abort();
    }

    #[test]
    fn logs_default_tail_is_100() {
        assert_eq!(default_log_tail(), 100);
    }
    #[test]
    fn overlay_update_rejects_certificate_impersonation() {
        let error = authorize_overlay_peer_update(2, 3).unwrap_err();
        assert_eq!(error.0, StatusCode::FORBIDDEN);
        assert!(authorize_overlay_peer_update(3, 3).is_ok());
        assert_eq!(
            authorize_overlay_peer_publish(2, 2, true, false)
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN,
            "a committed learner cannot publish overlay metadata"
        );
        assert_eq!(
            authorize_overlay_peer_publish(3, 3, false, true)
                .unwrap_err()
                .0,
            StatusCode::CONFLICT,
            "a non-member cannot publish overlay metadata"
        );
        assert!(authorize_overlay_peer_publish(1, 1, true, true).is_ok());
    }

    #[test]
    fn append_and_snapshot_rpcs_require_voter_except_pinned_founder_bootstrap() {
        assert!(authorize_rpc_voter_or_founder_bootstrap(1, 1, true, false).is_ok());
        assert_eq!(
            authorize_rpc_voter_or_founder_bootstrap(3, 3, false, false)
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        assert!(authorize_rpc_voter_or_founder_bootstrap(1, 1, false, true).is_ok());
        assert_eq!(
            authorize_rpc_voter_or_founder_bootstrap(2, 2, false, true)
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            authorize_rpc_voter_or_founder_bootstrap(1, 2, true, true)
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN,
            "certificate and Raft sender identity must still match during bootstrap"
        );
    }
    #[test]
    fn overlay_revocation_and_restore_require_current_leader_identity() {
        assert!(authorize_overlay_admin(1, Some(1)).is_ok());
        assert_eq!(
            authorize_overlay_admin(2, Some(1)).unwrap_err().0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            authorize_overlay_admin(1, None).unwrap_err().0,
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn raft_rpc_identity_must_match_the_mtls_certificate() {
        assert!(authorize_rpc_identity(2, 2).is_ok());
        assert_eq!(
            authorize_rpc_identity(2, 1).unwrap_err().0,
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn add_learner_blocks_remote_admission_and_allows_only_exact_member_ack() {
        assert!(authorize_add_learner(2, 2, true).is_ok());
        // A leader cannot create membership through this route until the
        // key-bound admission protocol exists.
        for (authenticated, requested, existing) in
            [(1, 2, false), (2, 2, false), (2, 3, true), (0, 0, false)]
        {
            assert_eq!(
                authorize_add_learner(authenticated, requested, existing)
                    .unwrap_err()
                    .0,
                StatusCode::FORBIDDEN
            );
        }
    }

    #[tokio::test]
    async fn raft_add_learner_route_rejects_impersonation_over_http() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = tempfile::tempdir().unwrap();
        let raft_dir = dir.path().join("raft");
        let raft_cluster = Arc::new(sparrow_raft::RaftCluster::new(
            1,
            "127.0.0.1:17450",
            &raft_dir.display().to_string(),
        ));
        raft_cluster.init().await.unwrap();
        let state = init_cluster_with_vault(
            "t",
            "n",
            "127.0.0.1:7443",
            Some(raft_cluster),
            None,
            None,
            None,
        );
        let app = Router::new()
            .route("/raft/add_learner", post(raft_add_learner))
            .layer(axum::Extension(AuthenticatedNodeId(2)))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let body = r#"{"node_id":3,"addr":"127.0.0.1:17451"}"#;
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let request = format!(
            "POST /raft/add_learner HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();

        let response = String::from_utf8_lossy(&response);
        assert!(
            response.starts_with("HTTP/1.1 403"),
            "response was: {response}"
        );
        assert!(response.contains("remote admission is disabled"));
        let body = r#"{"node_id":2,"addr":"127.0.0.1:17452"}"#;
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let request = format!(
            "POST /raft/add_learner HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let response = String::from_utf8_lossy(&response);
        assert!(
            response.starts_with("HTTP/1.1 403"),
            "response was: {response}"
        );
        assert!(response.contains("remote admission is disabled"));
        server.abort();
    }

    async fn attempt_adversarial_vote(
        state: SharedAppState,
        authenticated_node_id: u64,
        candidate_node_id: u64,
        term: u64,
    ) -> Result<bool, StatusCode> {
        use openraft::type_config::alias::VoteOf;
        let rpc = sparrow_raft::rpc_types::VoteReq {
            vote: VoteOf::<sparrow_raft::storage::TypeConfig>::new(term, candidate_node_id),
            last_log_id: None,
            leadership_transfer: false,
        };
        let body = Bytes::from(bincode::serialize(&rpc).unwrap());
        let response = raft_vote(
            State(state),
            Extension(AuthenticatedNodeId(authenticated_node_id)),
            None,
            body,
        )
        .await
        .map_err(|error| error.0)?;
        let vote_response: sparrow_raft::rpc_types::VoteResp =
            bincode::deserialize(&response.2).unwrap();
        Ok(vote_response.vote_granted)
    }

    async fn post_mtls_rpc_bytes(
        client: &reqwest::Client,
        address: std::net::SocketAddr,
        route: &str,
        body: Vec<u8>,
    ) -> StatusCode {
        client
            .post(format!("https://{address}{route}"))
            .header("content-type", "application/octet-stream")
            .body(body)
            .send()
            .await
            .unwrap()
            .status()
    }

    async fn post_twice_over_same_mtls_connection<F>(
        tls: &sparrow_raft::TlsConfig,
        address: std::net::SocketAddr,
        route: &str,
        body: Vec<u8>,
        between: F,
    ) -> (StatusCode, StatusCode)
    where
        F: std::future::Future<Output = ()>,
    {
        use http_body_util::BodyExt;
        use hyper::client::conn::http1;
        use hyper_util::rt::TokioIo;
        let mut ca_reader = std::io::BufReader::new(tls.ca.as_slice());
        let ca: Vec<_> = rustls_pemfile::certs(&mut ca_reader)
            .collect::<Result<_, _>>()
            .unwrap();
        let mut roots = rustls::RootCertStore::empty();
        for cert in ca {
            roots.add(cert).unwrap();
        }
        let mut cert_reader = std::io::BufReader::new(tls.cert.as_slice());
        let certs: Vec<_> = rustls_pemfile::certs(&mut cert_reader)
            .collect::<Result<_, _>>()
            .unwrap();
        let mut key_reader = std::io::BufReader::new(tls.key.as_slice());
        let key = rustls_pemfile::private_key(&mut key_reader)
            .unwrap()
            .unwrap();
        let config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(certs, key)
            .unwrap();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        let tcp = tokio::net::TcpStream::connect(address).await.unwrap();
        let server_name =
            rustls::pki_types::ServerName::try_from(address.ip().to_string()).unwrap();
        let tls_stream = connector.connect(server_name, tcp).await.unwrap();
        let (mut sender, connection) = http1::handshake(TokioIo::new(tls_stream)).await.unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });
        async fn send(
            sender: &mut hyper::client::conn::http1::SendRequest<http_body_util::Full<Bytes>>,
            address: std::net::SocketAddr,
            route: &str,
            body: &[u8],
        ) -> StatusCode {
            let request = hyper::Request::builder()
                .method("POST")
                .uri(route)
                .header("host", address.to_string())
                .header("content-type", "application/octet-stream")
                .body(http_body_util::Full::new(Bytes::copy_from_slice(body)))
                .unwrap();
            let response = sender.send_request(request).await.unwrap();
            let status = response.status();
            let _ = response.into_body().collect().await.unwrap();
            status
        }
        let before = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            send(&mut sender, address, route, &body),
        )
        .await
        .expect("first request on persistent mTLS connection timed out");
        tokio::time::timeout(std::time::Duration::from_secs(10), between)
            .await
            .expect("state transition between persistent mTLS requests timed out");
        let after = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            send(&mut sender, address, route, &body),
        )
        .await
        .expect("second request on persistent mTLS connection timed out");
        (before, after)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn mtls_precommitted_learner_rpc_authorization_and_server_identity_are_enforced() {
        use std::net::{SocketAddr, TcpListener as StdTcpListener};

        fn reserve_loopback_addr() -> SocketAddr {
            StdTcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
        }

        async fn wait_for_listener(address: SocketAddr) {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                if tokio::net::TcpStream::connect(address).await.is_ok() {
                    return;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "listener did not start"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let addr1 = reserve_loopback_addr();
        let addr2 = reserve_loopback_addr();
        let bad_addr = reserve_loopback_addr();
        let (ca_pem, _ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-mtls-test").unwrap();
        let node1_bundle = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let prepared2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let issued2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &prepared2.public_key_sha256,
            &ca_pem,
            &_ca_key_pem,
        )
        .unwrap();
        let node2_bundle = sparrow_raft::NodeCertBundle {
            ca_pem: ca_pem.clone(),
            cert_pem: issued2.cert_pem,
            key_pem: prepared2.private_key_pem.clone(),
        };
        // Attacker has a CA-valid cert with the right IP SAN but the wrong
        // Raft identity, which must fail server-ID verification.
        let prepared3 = sparrow_raft::certs::prepare_node_csr(3, &bad_addr.to_string()).unwrap();
        let issued3 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared3.csr_pem,
            3,
            1,
            &bad_addr.to_string(),
            &prepared3.public_key_sha256,
            &ca_pem,
            &_ca_key_pem,
        )
        .unwrap();
        let attacker_bundle = sparrow_raft::NodeCertBundle {
            ca_pem: ca_pem.clone(),
            cert_pem: issued3.cert_pem,
            key_pem: prepared3.private_key_pem.clone(),
        };
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: node1_bundle.cert_pem.as_bytes().to_vec(),
            key: node1_bundle.key_pem.as_bytes().to_vec(),
        };
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: node2_bundle.cert_pem.as_bytes().to_vec(),
            key: node2_bundle.key_pem.as_bytes().to_vec(),
        };
        let tls3 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: attacker_bundle.cert_pem.as_bytes().to_vec(),
            key: attacker_bundle.key_pem.as_bytes().to_vec(),
        };

        let node1_dir = dir.path().join("node1");
        let node2_dir = dir.path().join("node2");
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1.clone(),
            &node1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let state1 = init_cluster_with_vault(
            "test",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            None,
        );
        let ca_for_server = ca_pem.clone();
        let cert1 = node1_bundle.cert_pem.clone();
        let key1 = node1_bundle.key_pem.clone();
        let server1 = tokio::spawn(async move {
            start_mtls_raft_listener(state1, &addr1.to_string(), &ca_for_server, &cert1, &key1)
                .await
                .unwrap();
        });
        wait_for_listener(addr1).await;

        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            &node2_dir.display().to_string(),
        ));
        let founder_identity = node1.active_node_identity(1).await.unwrap().unwrap();
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &node2_dir.display().to_string(),
            founder_identity.generation,
            &founder_identity.public_key_sha256,
        )
        .unwrap();
        node2.start_joiner().await.unwrap();
        let state2 = init_cluster_with_vault(
            "test",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let ca2 = ca_pem.clone();
        let cert2 = node2_bundle.cert_pem.clone();
        let key2 = node2_bundle.key_pem.clone();
        let server2 = tokio::spawn(async move {
            start_mtls_raft_listener(state2, &addr2.to_string(), &ca2, &cert2, &key2)
                .await
                .unwrap();
        });
        wait_for_listener(addr2).await;

        let node3_dir = dir.path().join("node3");
        let node3 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            3,
            &bad_addr.to_string(),
            tls3.clone(),
            &node3_dir.display().to_string(),
        ));
        node3.start_joiner().await.unwrap();
        let state3 = init_cluster_with_vault(
            "test",
            "node-3",
            &bad_addr.to_string(),
            Some(Arc::clone(&node3)),
            None,
            None,
            None,
        );
        let ca3 = ca_pem.clone();
        let cert3 = attacker_bundle.cert_pem.clone();
        let key3 = attacker_bundle.key_pem.clone();
        let server3 = tokio::spawn(async move {
            start_mtls_raft_listener(state3, &bad_addr.to_string(), &ca3, &cert3, &key3)
                .await
                .unwrap();
        });
        wait_for_listener(bad_addr).await;

        // A non-member with a valid but different certificate cannot create
        // its own admission.
        let attacker_client = sparrow_raft::NetworkConnection::new_tls(
            &addr1.to_string(),
            sparrow_raft::certs::tls_node_identity_from_pem(&tls1.cert).unwrap(),
            &tls3,
        )
        .unwrap()
        .reqwest_client();
        let attacker_response = attacker_client
            .post(format!("https://{addr1}/raft/add_learner"))
            .json(&serde_json::json!({"node_id":3,"addr":"127.0.0.1:17453"}))
            .send()
            .await
            .unwrap();
        assert_eq!(attacker_response.status(), StatusCode::FORBIDDEN);

        // Even the founder cannot create a new member through the public RPC
        // endpoint: this checkout has no key-bound admission record/CSR flow.
        let founder_client = sparrow_raft::NetworkConnection::new_tls(
            &addr1.to_string(),
            sparrow_raft::certs::tls_node_identity_from_pem(&tls1.cert).unwrap(),
            &tls1,
        )
        .unwrap()
        .reqwest_client();
        let founder_admission = founder_client
            .post(format!("https://{addr1}/raft/add_learner"))
            .json(&serde_json::json!({"node_id":3,"addr":"127.0.0.1:17453"}))
            .send()
            .await
            .unwrap();
        assert_eq!(
            founder_admission.status(),
            StatusCode::FORBIDDEN,
            "the authenticated leader API must not admit an unbound key"
        );

        let attacker_append = sparrow_raft::rpc_types::AppendEntriesReq {
            vote: openraft::type_config::alias::VoteOf::<sparrow_raft::storage::TypeConfig>::new(
                u64::MAX - 1,
                3,
            ),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        };
        let attacker_snapshot = sparrow_raft::rpc_types::SnapshotWire {
            vote: attacker_append.vote.clone(),
            meta: Default::default(),
            data: b"forged snapshot".to_vec(),
        };
        let learner_vote = sparrow_raft::rpc_types::VoteReq {
            vote: openraft::type_config::alias::VoteOf::<sparrow_raft::storage::TypeConfig>::new(
                u64::MAX - 4,
                2,
            ),
            last_log_id: None,
            leadership_transfer: false,
        };
        assert_eq!(
            post_mtls_rpc_bytes(
                &attacker_client,
                addr1,
                "/raft/append_entries",
                bincode::serialize(&attacker_append).unwrap(),
            )
            .await,
            StatusCode::FORBIDDEN,
            "a CA-valid non-member must not advance a forged term"
        );
        assert_eq!(
            post_mtls_rpc_bytes(
                &attacker_client,
                addr1,
                "/raft/snapshot",
                bincode::serialize(&attacker_snapshot).unwrap(),
            )
            .await,
            StatusCode::FORBIDDEN,
            "a CA-valid non-member must not install a forged snapshot"
        );

        // Pin node 2's CSR key and certificate in the replicated identity state
        // before membership. The network RPC still cannot create a new identity.
        let fingerprint = prepared2.public_key_sha256.clone();
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &fingerprint,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_certificate_request(
                        2,
                        1,
                        &fingerprint,
                        &node2_bundle.cert_pem,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &fingerprint,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        node1.add_learner(2, &addr2.to_string()).await.unwrap();
        let learner_client = sparrow_raft::NetworkConnection::new_tls(
            &addr1.to_string(),
            sparrow_raft::certs::tls_node_identity_from_pem(&tls1.cert).unwrap(),
            &tls2,
        )
        .unwrap()
        .reqwest_client();
        let learner_append = sparrow_raft::rpc_types::AppendEntriesReq {
            vote: openraft::type_config::alias::VoteOf::<sparrow_raft::storage::TypeConfig>::new(
                u64::MAX - 2,
                2,
            ),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        };
        let learner_snapshot = sparrow_raft::rpc_types::SnapshotWire {
            vote: learner_append.vote.clone(),
            meta: Default::default(),
            data: b"learner forged snapshot".to_vec(),
        };
        assert_eq!(
            post_mtls_rpc_bytes(
                &learner_client,
                addr1,
                "/raft/append_entries",
                bincode::serialize(&learner_append).unwrap(),
            )
            .await,
            StatusCode::FORBIDDEN,
            "a learner certificate must not send AppendEntries"
        );
        assert_eq!(
            post_mtls_rpc_bytes(
                &learner_client,
                addr1,
                "/raft/snapshot",
                bincode::serialize(&learner_snapshot).unwrap(),
            )
            .await,
            StatusCode::FORBIDDEN,
            "a learner certificate must not install snapshots"
        );
        assert_eq!(
            post_mtls_rpc_bytes(
                &learner_client,
                addr1,
                "/raft/vote",
                bincode::serialize(&learner_vote).unwrap()
            )
            .await,
            StatusCode::FORBIDDEN,
            "a learner certificate must not vote"
        );
        assert_eq!(node1.current_leader().await, Some(1));
        node2
            .register_with_leader(&addr1.to_string())
            .await
            .unwrap();

        // A normal committed write still catches up on the live learner.
        assert!(
            node1
                .propose(sparrow_raft::RaftRequest {
                    service_id: "mtls-before-revoke".into(),
                    operation: "scale".into(),
                    payload: b"{}".to_vec(),
                })
                .await
                .unwrap()
                .success
        );
        let apply_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if node2
                .applied_requests_after(0, 32)
                .await
                .unwrap()
                .iter()
                .any(|(_, req)| req.service_id == "mtls-before-revoke")
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < apply_deadline,
                "mTLS learner did not replicate a valid command"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }

        // Same trusted CA and node ID do not make a different key or a stale
        // generation acceptable. Both certificates are otherwise valid mTLS.
        let divergent_key = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let divergent_cert = sparrow_raft::certs::issue_node_certificate_from_csr(
            &divergent_key.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &divergent_key.public_key_sha256,
            &ca_pem,
            &_ca_key_pem,
        )
        .unwrap();
        let divergent_tls = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: divergent_cert.cert_pem.as_bytes().to_vec(),
            key: divergent_key.private_key_pem.as_bytes().to_vec(),
        };
        let divergent_client = sparrow_raft::NetworkConnection::new_tls(
            &addr1.to_string(),
            sparrow_raft::certs::tls_node_identity_from_pem(&tls1.cert).unwrap(),
            &divergent_tls,
        )
        .unwrap()
        .reqwest_client();
        let mut forged = learner_append.clone();
        forged.vote =
            openraft::type_config::alias::VoteOf::<sparrow_raft::storage::TypeConfig>::new(
                u64::MAX - 3,
                2,
            );
        assert_eq!(
            post_mtls_rpc_bytes(
                &divergent_client,
                addr1,
                "/raft/append_entries",
                bincode::serialize(&forged).unwrap()
            )
            .await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            post_mtls_rpc_bytes(
                &divergent_client,
                addr1,
                "/raft/snapshot",
                bincode::serialize(&attacker_snapshot).unwrap()
            )
            .await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            post_mtls_rpc_bytes(
                &divergent_client,
                addr1,
                "/raft/vote",
                bincode::serialize(&learner_vote).unwrap()
            )
            .await,
            StatusCode::FORBIDDEN
        );

        let next_generation = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared2.csr_pem,
            2,
            2,
            &addr2.to_string(),
            &fingerprint,
            &ca_pem,
            &_ca_key_pem,
        )
        .unwrap();
        let generation_tls = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: next_generation.cert_pem.as_bytes().to_vec(),
            key: prepared2.private_key_pem.as_bytes().to_vec(),
        };
        let generation_client = sparrow_raft::NetworkConnection::new_tls(
            &addr1.to_string(),
            sparrow_raft::certs::tls_node_identity_from_pem(&tls1.cert).unwrap(),
            &generation_tls,
        )
        .unwrap()
        .reqwest_client();
        assert_eq!(
            post_mtls_rpc_bytes(
                &generation_client,
                addr1,
                "/raft/append_entries",
                bincode::serialize(&forged).unwrap()
            )
            .await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            post_mtls_rpc_bytes(
                &generation_client,
                addr1,
                "/raft/snapshot",
                bincode::serialize(&attacker_snapshot).unwrap()
            )
            .await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            post_mtls_rpc_bytes(
                &generation_client,
                addr1,
                "/raft/vote",
                bincode::serialize(&learner_vote).unwrap()
            )
            .await,
            StatusCode::FORBIDDEN
        );

        // Use an actual voter and a single persistent TLS/H1 connection. The
        // same socket is successful before the replicated tombstone and 403
        // after it has committed.
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            node1.promote_learner(&[2]),
        )
        .await
        .expect("promote learner timed out")
        .unwrap();
        let voter_vote = sparrow_raft::rpc_types::VoteReq {
            vote: openraft::type_config::alias::VoteOf::<sparrow_raft::storage::TypeConfig>::new(
                0, 2,
            ),
            last_log_id: None,
            leadership_transfer: false,
        };
        let (before_revoke, after_revoke) = post_twice_over_same_mtls_connection(
            &tls2,
            addr1,
            "/raft/vote",
            bincode::serialize(&voter_vote).unwrap(),
            async {
                node1.remove_node(2).await.unwrap();
            },
        )
        .await;
        assert_eq!(
            before_revoke,
            StatusCode::OK,
            "active voter must be accepted before revocation"
        );
        assert_eq!(
            after_revoke,
            StatusCode::FORBIDDEN,
            "same TLS connection must be rejected after revocation"
        );
        assert_eq!(
            node1.latest_node_identity(2).await.unwrap().unwrap().state,
            "revoked"
        );
        let copied_credential = node2.register_with_leader(&addr1.to_string()).await;
        assert!(
            copied_credential.is_err(),
            "copied credential replay must fail"
        );

        // A valid CA chain and matching hostname are insufficient when the
        // server's CN identifies another Raft node.
        let bad_server_addr = reserve_loopback_addr();
        let bad_state = state_no_runtime();
        let ca_bad = ca_pem.clone();
        let cert_bad = attacker_bundle.cert_pem.clone();
        let key_bad = attacker_bundle.key_pem.clone();
        let bad_server = tokio::spawn(async move {
            start_mtls_raft_listener(
                bad_state,
                &bad_server_addr.to_string(),
                &ca_bad,
                &cert_bad,
                &key_bad,
            )
            .await
            .unwrap();
        });
        wait_for_listener(bad_server_addr).await;
        let wrong_server = sparrow_raft::NetworkConnection::new_tls(
            &bad_server_addr.to_string(),
            sparrow_raft::certs::tls_node_identity_from_pem(&tls1.cert).unwrap(),
            &tls2,
        )
        .unwrap()
        .reqwest_client()
        .get(format!("https://{bad_server_addr}/"))
        .send()
        .await;
        assert!(
            wrong_server.is_err(),
            "server certificate ID mismatch must abort TLS"
        );
        bad_server.abort();

        // Even the expected ID, CA and SAN are insufficient if the server
        // presents a different active key under that identity.
        let alternate_addr = reserve_loopback_addr();
        let alternate_bundle = sparrow_raft::certs::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &alternate_addr.to_string(),
            &ca_pem,
        )
        .unwrap();
        let alternate_listener = tokio::net::TcpListener::bind(alternate_addr).await.unwrap();
        let alternate_config = sparrow_raft::server_config_from_pem(
            &ca_pem,
            &alternate_bundle.cert_pem,
            &alternate_bundle.key_pem,
        )
        .unwrap();
        let alternate_server = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (stream, _) = alternate_listener.accept().await.unwrap();
            if let Ok(mut stream) = tokio_rustls::TlsAcceptor::from(alternate_config)
                .accept(stream)
                .await
            {
                let mut request = [0u8; 1024];
                let _ = stream.read(&mut request).await;
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok",
                    )
                    .await;
            }
        });
        let alternate_server_result = sparrow_raft::NetworkConnection::new_tls(
            &alternate_addr.to_string(),
            sparrow_raft::certs::tls_node_identity_from_pem(&tls1.cert).unwrap(),
            &tls2,
        )
        .unwrap()
        .reqwest_client()
        .get(format!("https://{alternate_addr}/"))
        .send();
        let alternate_server_result =
            tokio::time::timeout(std::time::Duration::from_secs(5), alternate_server_result)
                .await
                .expect("same-ID alternate server TLS check timed out");
        assert!(
            alternate_server_result.is_err(),
            "same-ID, same-CA server with an alternate SPKI must fail TLS"
        );
        alternate_server.abort();

        // Simulate removal after trusted local pre-admission but before the
        // node consumes its bootstrap capability. The public self-ack endpoint
        // must still reject it, and the leader's public endpoint cannot revive
        // it. This record remains unconsumed by design.
        node1.add_learner(3, &bad_addr.to_string()).await.unwrap();
        node1.remove_node(3).await.unwrap();
        assert!(!node1.has_consumed_join_credential(3).await.unwrap());
        assert!(node3
            .register_with_leader(&addr1.to_string())
            .await
            .is_err());
        let re_admission = founder_client
            .post(format!("https://{addr1}/raft/add_learner"))
            .json(&serde_json::json!({"node_id":3,"addr":bad_addr.to_string()}))
            .send()
            .await
            .unwrap();
        assert_eq!(re_admission.status(), StatusCode::FORBIDDEN);
        node3.shutdown().await.unwrap();
        server3.abort();
        let _ = server3.await;

        node1.remove_node(2).await.unwrap();
        assert!(node1.add_learner(2, &addr2.to_string()).await.is_err());
        assert!(node2
            .register_with_leader(&addr1.to_string())
            .await
            .is_err());
        node2.shutdown().await.unwrap();
        node1.shutdown().await.unwrap();
        server2.abort();
        server1.abort();
    }

    #[tokio::test]
    async fn raft_learner_restart_rejoins_without_leader_log_reversion_panic() {
        let dir = tempfile::tempdir().unwrap();
        let node1_dir = dir.path().join("node1");
        let node2_dir = dir.path().join("node2");

        let listener1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr1 = listener1.local_addr().unwrap();
        let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr2 = listener2.local_addr().unwrap();

        let node1 = Arc::new(sparrow_raft::RaftCluster::new(
            1,
            &addr1.to_string(),
            &node1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let state1 = init_cluster_with_vault(
            "t",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            None,
        );
        let state1_rpc = state1.clone();
        let app1 = Router::new()
            .route("/raft/append_entries", post(raft_append_entries))
            .route("/raft/vote", post(raft_vote))
            .route("/raft/snapshot", post(raft_snapshot))
            .route("/raft/add_learner", post(raft_add_learner))
            .layer(axum::Extension(AuthenticatedNodeId(2)))
            .with_state(state1);
        let server1 = tokio::spawn(async move { axum::serve(listener1, app1).await.unwrap() });
        assert_eq!(
            attempt_adversarial_vote(state1_rpc.clone(), 3, 3, 100)
                .await
                .unwrap_err(),
            StatusCode::FORBIDDEN,
            "an authenticated non-member must not submit an election RPC"
        );
        assert_eq!(node1.current_leader().await, Some(1));

        let spawn_node2_server = |listener: tokio::net::TcpListener,
                                  node: Arc<sparrow_raft::RaftCluster>,
                                  addr_str: String| {
            let state =
                init_cluster_with_vault("t", "node-2", &addr_str, Some(node), None, None, None);
            let app = Router::new()
                .route("/raft/append_entries", post(raft_append_entries))
                .route("/raft/vote", post(raft_vote))
                .route("/raft/snapshot", post(raft_snapshot))
                .layer(axum::Extension(AuthenticatedNodeId(1)))
                .with_state(state);
            let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
            let handle = tokio::spawn(async move {
                axum::serve(listener, app)
                    .with_graceful_shutdown(async move {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .unwrap();
            });
            (shutdown_tx, handle)
        };

        // First boot of learner node 2.
        let node2_first = Arc::new(sparrow_raft::RaftCluster::new(
            2,
            &addr2.to_string(),
            &node2_dir.display().to_string(),
        ));
        node2_first.start_joiner().await.unwrap();
        let (shutdown2_first, server2_first) =
            spawn_node2_server(listener2, Arc::clone(&node2_first), addr2.to_string());
        // Explicit leader-side admission is durable in the Raft membership;
        // the join credential cannot create this record itself.
        node1.add_learner(2, &addr2.to_string()).await.unwrap();
        assert!(!node1.is_voter(2).await);
        assert_eq!(
            attempt_adversarial_vote(state1_rpc.clone(), 2, 2, 101)
                .await
                .unwrap_err(),
            StatusCode::FORBIDDEN,
            "an authenticated learner must not submit an election RPC"
        );
        assert_eq!(node1.current_leader().await, Some(1));
        node2_first
            .register_with_leader(&addr1.to_string())
            .await
            .unwrap();
        assert!(
            node2_first
                .register_with_leader(&addr1.to_string())
                .await
                .is_err(),
            "a copied join credential must fail after its first successful use"
        );

        let cmd1 = sparrow_raft::RaftRequest {
            service_id: "svc-before".to_string(),
            operation: "scale".to_string(),
            payload: br#"{"replicas":2}"#.to_vec(),
        };
        assert!(node1.propose(cmd1).await.unwrap().success);

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let applied = node2_first.applied_requests_after(0, 10).await.unwrap();
            if applied
                .iter()
                .any(|(_, req)| req.service_id == "svc-before")
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "node 2 did not replicate initial command before restart"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }

        // Keep the Raft learner process alive, but stop its RPC listener so it
        // falls behind while the leader creates and purges a snapshot.
        let follower_applied_before = node2_first
            .last_applied_log_index()
            .await
            .expect("learner should have applied the initial entry");
        let _ = shutdown2_first.send(());
        let _ = server2_first.await;
        for n in 0..3 {
            assert!(
                node1
                    .propose(sparrow_raft::RaftRequest {
                        service_id: format!("svc-delayed-{n}"),
                        operation: "scale".to_string(),
                        payload: br#"{"replicas":3}"#.to_vec(),
                    })
                    .await
                    .unwrap()
                    .success
            );
        }
        node1.snapshot_and_purge_through(u64::MAX).await.unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        let (snapshot_index, purged_index) = loop {
            let progress = node1.snapshot_and_purge_progress().await;
            if progress.0.is_some() && progress.1.is_some() {
                break progress;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "leader did not finish snapshot and log purge: {progress:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        assert!(purged_index.unwrap() <= snapshot_index.unwrap());
        assert!(
            purged_index.unwrap() > follower_applied_before,
            "leader did not purge beyond the delayed learner cursor: follower={follower_applied_before}, purged={purged_index:?}"
        );
        assert_eq!(node1.current_leader().await, Some(1));

        // Re-open the listener without restarting either Raft process. Because
        // the learner's next index is behind the leader's purge marker, it can
        // recover only if the just-built snapshot is already available.
        let listener2_delayed = tokio::net::TcpListener::bind(addr2).await.unwrap();
        let (shutdown2_delayed, server2_delayed) = spawn_node2_server(
            listener2_delayed,
            Arc::clone(&node2_first),
            addr2.to_string(),
        );
        let cmd_after_purge = sparrow_raft::RaftRequest {
            service_id: "svc-after-purge".to_string(),
            operation: "scale".to_string(),
            payload: br#"{"replicas":5}"#.to_vec(),
        };
        assert!(node1.propose(cmd_after_purge).await.unwrap().success);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let progress = node2_first.snapshot_and_purge_progress().await;
            // Query after the snapshot checkpoint. Asking from zero only returns
            // the synthetic snapshot-restore record and hides later journal rows.
            let applied = node2_first
                .applied_requests_after(snapshot_index.unwrap(), 64)
                .await
                .unwrap();
            if progress.0.is_some_and(|idx| idx >= snapshot_index.unwrap())
                && applied
                    .iter()
                    .any(|(_, req)| req.service_id == "svc-after-purge")
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "delayed learner failed to apply post-snapshot entry; snapshot={:?}, applied={:?}",
                progress.0,
                applied
                    .iter()
                    .map(|(_, req)| &req.service_id)
                    .collect::<Vec<_>>()
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(node1.current_leader().await, Some(1));
        let _ = shutdown2_delayed.send(());
        let _ = server2_delayed.await;

        // Stop learner node 2 completely, keeping its data_dir intact.
        node2_first.shutdown().await.unwrap();
        drop(node2_first);

        // Restart learner node 2 on the same data_dir and same Raft address.
        let listener2_restarted = tokio::net::TcpListener::bind(addr2).await.unwrap();
        let node2_restarted = Arc::new(sparrow_raft::RaftCluster::new(
            2,
            &addr2.to_string(),
            &node2_dir.display().to_string(),
        ));
        node2_restarted.start_joiner().await.unwrap();
        let (shutdown2_restarted, server2_restarted) = spawn_node2_server(
            listener2_restarted,
            Arc::clone(&node2_restarted),
            addr2.to_string(),
        );
        assert!(
            node2_restarted
                .register_with_leader(&addr1.to_string())
                .await
                .is_err(),
            "restarting a member must not consume its join credential again"
        );
        let restart_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let restarted_applied = loop {
            let applied = node2_restarted
                .applied_requests_after(snapshot_index.unwrap(), 64)
                .await
                .unwrap();
            if applied
                .iter()
                .any(|(_, req)| req.service_id == "svc-after-purge")
            {
                break applied;
            }
            assert!(
                tokio::time::Instant::now() < restart_deadline,
                "restarted admitted follower did not resume from its persisted membership; applied={applied:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        assert!(
            restarted_applied
                .iter()
                .any(|(_, req)| req.service_id == "svc-after-purge"),
            "restarted follower did not retain the command applied after snapshot: {restarted_applied:?}"
        );

        // Restart must not panic or permit log reversion. The follower was already
        // proven to install the post-purge snapshot before restart.
        assert_eq!(node1.current_leader().await, Some(1));
        node1.remove_node(2).await.unwrap();
        assert!(!node1.known_node_ids().await.contains(&2));
        assert!(
            node1.add_learner(2, &addr2.to_string()).await.is_err(),
            "a removed node ID with a consumed credential must not be readmitted"
        );
        let rejoin = node2_restarted
            .register_with_leader(&addr1.to_string())
            .await;
        assert!(
            rejoin.is_err(),
            "a credential for a revoked member must not recreate membership"
        );
        let _ = shutdown2_restarted.send(());
        let _ = server2_restarted.await;
        server1.abort();
        node2_restarted.shutdown().await.unwrap();
        node1.shutdown().await.unwrap();
        // Revocation must survive a leader process restart, not just an
        // in-memory membership update.
        let node1_restarted =
            sparrow_raft::RaftCluster::new(1, &addr1.to_string(), &node1_dir.display().to_string());
        node1_restarted.start_joiner().await.unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if node1_restarted.current_leader().await == Some(1) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "single-node leader did not recover after revocation"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(!node1_restarted.known_node_ids().await.contains(&2));
        node1_restarted.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn joint_membership_timeout_fails_explicitly_without_quorum_and_recovers_when_quorum_returns(
    ) {
        use std::net::{SocketAddr, TcpListener as StdTcpListener};

        fn reserve_loopback_addr() -> SocketAddr {
            StdTcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
        }

        async fn wait_for_listener(address: SocketAddr) {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                if tokio::net::TcpStream::connect(address).await.is_ok() {
                    return;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "listener {address} did not start"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let addr1 = reserve_loopback_addr();
        let addr2 = reserve_loopback_addr();
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-joint-timeout-test").unwrap();
        let node1_bundle = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let prepared2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let issued2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &prepared2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: node1_bundle.cert_pem.as_bytes().to_vec(),
            key: node1_bundle.key_pem.as_bytes().to_vec(),
        };
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: issued2.cert_pem.as_bytes().to_vec(),
            key: prepared2.private_key_pem.as_bytes().to_vec(),
        };

        let node1_dir = dir.path().join("node1");
        let node2_dir = dir.path().join("node2");
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1.clone(),
            &node1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let state1 = init_cluster_with_vault(
            "joint-test",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            None,
        );
        let ca1 = ca_pem.clone();
        let cert1 = node1_bundle.cert_pem.clone();
        let key1 = node1_bundle.key_pem.clone();
        let server1 = tokio::spawn(async move {
            start_mtls_raft_listener(state1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        wait_for_listener(addr1).await;

        let founder_identity = node1.active_node_identity(1).await.unwrap().unwrap();
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &node2_dir.display().to_string(),
            founder_identity.generation,
            &founder_identity.public_key_sha256,
        )
        .unwrap();
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            &node2_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        let state2 = init_cluster_with_vault(
            "joint-test",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let ca2 = ca_pem.clone();
        let cert2 = issued2.cert_pem.clone();
        let key2 = prepared2.private_key_pem.clone();
        let handle2 = axum_server::Handle::new();
        let handle2_srv = handle2.clone();
        let server2 = tokio::spawn(async move {
            start_mtls_raft_listener_with_handle(
                state2,
                &addr2.to_string(),
                &ca2,
                &cert2,
                &key2,
                handle2_srv,
            )
            .await
            .unwrap();
        });
        wait_for_listener(addr2).await;

        let fp2 = prepared2.public_key_sha256.clone();
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_certificate_request(
                        2,
                        1,
                        &fp2,
                        &issued2.cert_pem,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );

        node1.add_learner(2, &addr2.to_string()).await.unwrap();
        node1.promote_learner(&[2]).await.unwrap();
        assert_eq!(node1.joint_membership_configs().await, vec![vec![1, 2]]);

        // Commit the removal barrier with quorum healthy, then drop node 2 at
        // AfterBegin so demote voter stalls in uncommitted joint config
        // [[1, 2], [1]] before any revocation tombstone or removal completion commits.
        let server2_slot = Arc::new(tokio::sync::Mutex::new(Some(server2)));
        let node2_slot = Arc::new(tokio::sync::Mutex::new(Some(node2)));
        let timed_out = tokio::time::timeout(
            std::time::Duration::from_millis(400),
            node1.remove_node_with_hook(2, {
                let server2_slot = Arc::clone(&server2_slot);
                let node2_slot = Arc::clone(&node2_slot);
                move |stage| {
                    let server2_slot = Arc::clone(&server2_slot);
                    let node2_slot = Arc::clone(&node2_slot);
                    async move {
                        if stage == sparrow_raft::RemovalStage::AfterBegin {
                            if let Some(s) = server2_slot.lock().await.take() {
                                s.abort();
                                let _ = s.await;
                            }
                            if let Some(n) = node2_slot.lock().await.take() {
                                let _ = n.shutdown().await;
                            }
                        }
                    }
                }
            }),
        )
        .await;
        assert!(
            timed_out.is_err(),
            "remove_node must block/timeout while quorum is lost"
        );

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while node1.joint_membership_configs().await.len() <= 1 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "leader did not enter joint membership before timeout"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(
            node1.joint_membership_configs().await,
            vec![vec![1, 2], vec![1]]
        );
        assert!(node1.has_pending_uncommitted_membership().await);
        assert_eq!(
            node1.latest_node_identity(2).await.unwrap().unwrap().state,
            "active",
            "failed joint transition must not revoke node 2 prematurely"
        );

        // While quorum remains absent, recovery fails explicitly with actionable
        // operational details and leaves the active identity intact.
        let no_quorum_err = node1
            .recover_joint_membership(std::time::Duration::from_millis(300))
            .await
            .unwrap_err()
            .to_string();
        assert!(no_quorum_err.contains("uncommitted configuration"));
        assert!(no_quorum_err.contains("restore quorum"));
        assert_eq!(
            node1.latest_node_identity(2).await.unwrap().unwrap().state,
            "active"
        );

        // Restore node 2 (quorum returns); remove_node now safely finishes the
        // joint phase via OpenRaft's AddVoterIds({}), revokes node 2, and removes it.
        let node2_restarted = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2,
            &node2_dir.display().to_string(),
        ));
        node2_restarted.start_joiner().await.unwrap();
        let state2_restarted = init_cluster_with_vault(
            "joint-test",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2_restarted)),
            None,
            None,
            None,
        );
        let ca2_r = ca_pem.clone();
        let cert2_r = issued2.cert_pem.clone();
        let key2_r = prepared2.private_key_pem.clone();
        let server2_restarted = tokio::spawn(async move {
            start_mtls_raft_listener(
                state2_restarted,
                &addr2.to_string(),
                &ca2_r,
                &cert2_r,
                &key2_r,
            )
            .await
            .unwrap();
        });
        wait_for_listener(addr2).await;

        node1.remove_node(2).await.unwrap();
        assert_eq!(node1.joint_membership_configs().await, vec![vec![1]]);
        assert!(!node1.has_pending_uncommitted_membership().await);
        assert_eq!(node1.known_node_ids().await, vec![1]);
        assert_eq!(
            node1.latest_node_identity(2).await.unwrap().unwrap().state,
            "revoked"
        );

        server2_restarted.abort();
        let _ = server2_restarted.await;
        node2_restarted.shutdown().await.unwrap();
        server1.abort();
        let _ = server1.await;
        node1.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn joint_membership_recovers_after_leader_and_peer_crash_restart_when_quorum_returns() {
        use std::net::{SocketAddr, TcpListener as StdTcpListener};

        fn reserve_loopback_addr() -> SocketAddr {
            StdTcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
        }

        async fn wait_for_listener(address: SocketAddr) {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                if tokio::net::TcpStream::connect(address).await.is_ok() {
                    return;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "listener {address} did not start"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let addr1 = reserve_loopback_addr();
        let addr2 = reserve_loopback_addr();
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-joint-crash-test").unwrap();
        let node1_bundle = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let prepared2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let issued2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &prepared2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: node1_bundle.cert_pem.as_bytes().to_vec(),
            key: node1_bundle.key_pem.as_bytes().to_vec(),
        };
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: issued2.cert_pem.as_bytes().to_vec(),
            key: prepared2.private_key_pem.as_bytes().to_vec(),
        };

        let node1_dir = dir.path().join("node1");
        let node2_dir = dir.path().join("node2");
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1.clone(),
            &node1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let state1 = init_cluster_with_vault(
            "joint-crash-test",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            None,
        );
        let ca1 = ca_pem.clone();
        let cert1 = node1_bundle.cert_pem.clone();
        let key1 = node1_bundle.key_pem.clone();
        let server1 = tokio::spawn(async move {
            start_mtls_raft_listener(state1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        wait_for_listener(addr1).await;

        let founder_identity = node1.active_node_identity(1).await.unwrap().unwrap();
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &node2_dir.display().to_string(),
            founder_identity.generation,
            &founder_identity.public_key_sha256,
        )
        .unwrap();
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            &node2_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        let state2 = init_cluster_with_vault(
            "joint-crash-test",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let ca2 = ca_pem.clone();
        let cert2 = issued2.cert_pem.clone();
        let key2 = prepared2.private_key_pem.clone();
        let handle2 = axum_server::Handle::new();
        let handle2_srv = handle2.clone();
        let server2 = tokio::spawn(async move {
            start_mtls_raft_listener_with_handle(
                state2,
                &addr2.to_string(),
                &ca2,
                &cert2,
                &key2,
                handle2_srv,
            )
            .await
            .unwrap();
        });
        wait_for_listener(addr2).await;

        let fp2 = prepared2.public_key_sha256.clone();
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_certificate_request(
                        2,
                        1,
                        &fp2,
                        &issued2.cert_pem,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );

        node1.add_learner(2, &addr2.to_string()).await.unwrap();
        node1.promote_learner(&[2]).await.unwrap();

        // Commit removal barrier with quorum healthy, then drop node 2 at
        // AfterBegin so node 1 enters uncommitted joint config [[1, 2], [1]],
        // then simulate crash/restart of node 1 as well.
        let server2_slot = Arc::new(tokio::sync::Mutex::new(Some(server2)));
        let node2_slot = Arc::new(tokio::sync::Mutex::new(Some(node2)));
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(400),
            node1.remove_node_with_hook(2, {
                let server2_slot = Arc::clone(&server2_slot);
                let node2_slot = Arc::clone(&node2_slot);
                move |stage| {
                    let server2_slot = Arc::clone(&server2_slot);
                    let node2_slot = Arc::clone(&node2_slot);
                    async move {
                        if stage == sparrow_raft::RemovalStage::AfterBegin {
                            if let Some(s) = server2_slot.lock().await.take() {
                                s.abort();
                                let _ = s.await;
                            }
                            if let Some(n) = node2_slot.lock().await.take() {
                                let _ = n.shutdown().await;
                            }
                        }
                    }
                }
            }),
        )
        .await;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while node1.joint_membership_configs().await.len() <= 1 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        server1.abort();
        let _ = server1.await;
        node1.shutdown().await.unwrap();

        // Restart node 1 alone (still no quorum): joint config stays preserved
        // and recovery must refuse cleanly without writing any tombstone.
        let node1_restarted = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1,
            &node1_dir.display().to_string(),
        ));
        node1_restarted.start_joiner().await.unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while node1_restarted.joint_membership_configs().await.is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "restarted node did not publish persisted membership metrics"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            node1_restarted.joint_membership_configs().await,
            vec![vec![1, 2], vec![1]]
        );
        assert!(node1_restarted
            .recover_joint_membership(std::time::Duration::from_millis(250))
            .await
            .is_err());
        assert_eq!(
            node1_restarted
                .latest_node_identity(2)
                .await
                .unwrap()
                .unwrap()
                .state,
            "active"
        );

        let state1_restarted = init_cluster_with_vault(
            "joint-crash-test",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1_restarted)),
            None,
            None,
            None,
        );
        let ca1_r = ca_pem.clone();
        let cert1_r = node1_bundle.cert_pem.clone();
        let key1_r = node1_bundle.key_pem.clone();
        let server1_restarted = tokio::spawn(async move {
            start_mtls_raft_listener(
                state1_restarted,
                &addr1.to_string(),
                &ca1_r,
                &cert1_r,
                &key1_r,
            )
            .await
            .unwrap();
        });
        wait_for_listener(addr1).await;

        // Restart node 2 (quorum returns), elect leader, and recover joint config.
        let node2_restarted = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2,
            &node2_dir.display().to_string(),
        ));
        node2_restarted.start_joiner().await.unwrap();
        let state2_restarted = init_cluster_with_vault(
            "joint-crash-test",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2_restarted)),
            None,
            None,
            None,
        );
        let ca2_r = ca_pem;
        let cert2_r = issued2.cert_pem;
        let key2_r = prepared2.private_key_pem;
        let server2_restarted = tokio::spawn(async move {
            start_mtls_raft_listener(
                state2_restarted,
                &addr2.to_string(),
                &ca2_r,
                &cert2_r,
                &key2_r,
            )
            .await
            .unwrap();
        });
        wait_for_listener(addr2).await;

        node1_restarted
            .wait_until_leader(std::time::Duration::from_secs(10))
            .await
            .unwrap();
        let recovered = node1_restarted
            .recover_joint_membership(std::time::Duration::from_secs(5))
            .await
            .unwrap();
        assert!(
            recovered,
            "joint membership should finalize once quorum returns"
        );
        assert_eq!(
            node1_restarted.joint_membership_configs().await,
            vec![vec![1]]
        );
        assert!(!node1_restarted.has_pending_uncommitted_membership().await);
        assert!(!node1_restarted.is_voter(2).await);

        node1_restarted.remove_node(2).await.unwrap();
        assert_eq!(node1_restarted.known_node_ids().await, vec![1]);
        assert_eq!(
            node1_restarted
                .latest_node_identity(2)
                .await
                .unwrap()
                .unwrap()
                .state,
            "revoked"
        );

        server2_restarted.abort();
        let _ = server2_restarted.await;
        node2_restarted.shutdown().await.unwrap();
        server1_restarted.abort();
        let _ = server1_restarted.await;
        node1_restarted.shutdown().await.unwrap();
    }

    #[allow(dead_code)]
    fn _keep_state_no_runtime() -> SharedAppState {
        state_no_runtime()
    }

    fn mtls_reserve_loopback_addr() -> std::net::SocketAddr {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
    }

    async fn mtls_wait_for_listener(address: std::net::SocketAddr) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if tokio::net::TcpStream::connect(address).await.is_ok() {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "listener {address} did not start"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn founder_pin_fallback_blocked_after_activation_and_founder_tombstone_even_in_control_clients(
    ) {
        use openraft::network::RPCOption;
        use openraft::network::RaftNetworkV2;

        let dir = tempfile::tempdir().unwrap();
        let addr1 = mtls_reserve_loopback_addr();
        let addr2 = mtls_reserve_loopback_addr();
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-pin-cutover-test").unwrap();
        let node1_bundle = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let prepared2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let issued2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &prepared2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: node1_bundle.cert_pem.as_bytes().to_vec(),
            key: node1_bundle.key_pem.as_bytes().to_vec(),
        };
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: issued2.cert_pem.as_bytes().to_vec(),
            key: prepared2.private_key_pem.as_bytes().to_vec(),
        };

        let node1_dir = dir.path().join("node1");
        let node2_dir = dir.path().join("node2");
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1.clone(),
            &node1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let state1 = init_cluster_with_vault(
            "pin-cutover",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            None,
        );
        let ca1 = ca_pem.clone();
        let cert1 = node1_bundle.cert_pem.clone();
        let key1 = node1_bundle.key_pem.clone();
        let server1 = tokio::spawn(async move {
            start_mtls_raft_listener(state1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr1).await;

        let founder_identity = node1.active_node_identity(1).await.unwrap().unwrap();
        let founder_pin = sparrow_raft::certs::TlsNodeIdentity {
            node_id: 1,
            generation: founder_identity.generation,
            public_key_sha256: founder_identity.public_key_sha256.clone(),
        };
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &node2_dir.display().to_string(),
            founder_pin.generation,
            &founder_pin.public_key_sha256,
        )
        .unwrap();
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2,
            &node2_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        let state2 = init_cluster_with_vault(
            "pin-cutover",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let ca2 = ca_pem.clone();
        let cert2 = issued2.cert_pem.clone();
        let key2 = prepared2.private_key_pem.clone();
        let handle2 = axum_server::Handle::new();
        let handle2_srv = handle2.clone();
        let server2 = tokio::spawn(async move {
            start_mtls_raft_listener_with_handle(
                state2,
                &addr2.to_string(),
                &ca2,
                &cert2,
                &key2,
                handle2_srv,
            )
            .await
            .unwrap();
        });
        mtls_wait_for_listener(addr2).await;

        let fp2 = prepared2.public_key_sha256.clone();
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_certificate_request(
                        2,
                        1,
                        &fp2,
                        &issued2.cert_pem,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        node1.add_learner(2, &addr2.to_string()).await.unwrap();
        node1.promote_learner(&[2]).await.unwrap();

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while node2.active_node_identity(1).await.unwrap().is_none() {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(!node2.matches_pinned_founder(&founder_pin).await.unwrap());

        // Tombstone founder 1 while node 2 replicates from node 1. Once node 2
        // applies REVOKE(1), founder_pin MUST remain permanently blocked across
        // inbound RPC auth and outbound control clients.
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        1,
                        sparrow_raft::storage::REVOKE_NODE_IDENTITY_OPERATION,
                        founder_pin.generation,
                        &founder_pin.public_key_sha256,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while node2.active_node_identity(1).await.unwrap().is_some() {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        assert!(!node2.matches_pinned_founder(&founder_pin).await.unwrap());
        assert!(node2.expected_peer_identity(1).await.is_err());
        assert!(node2.expected_bootstrap_leader_identity().await.is_err());
        assert!(node2
            .register_with_leader(&addr1.to_string())
            .await
            .is_err());
        assert!(node2
            .register_overlay_peer_with_leader(&addr1.to_string(), &serde_json::json!({}))
            .await
            .is_err());

        // Direct mTLS AppendEntries using revoked founder 1 certificate must be
        // rejected by node 2 (pin fallback does not reopen).
        let node2_identity = node2.active_node_identity(2).await.unwrap().unwrap();
        let expected_n2 = sparrow_raft::certs::TlsNodeIdentity {
            node_id: 2,
            generation: node2_identity.generation,
            public_key_sha256: node2_identity.public_key_sha256,
        };
        let mut stale_conn =
            sparrow_raft::NetworkConnection::new_tls(&addr2.to_string(), expected_n2, &tls1)
                .unwrap();
        let req = openraft::raft::AppendEntriesRequest {
            vote: openraft::Vote::new(99, 1),
            prev_log_id: None,
            entries: vec![],
            leader_commit: None,
        };
        let rpc_res = stale_conn
            .append_entries(req, RPCOption::new(std::time::Duration::from_secs(2)))
            .await;
        assert!(
            rpc_res.is_err(),
            "revoked founder 1 must never pass inbound mTLS via founder-pin fallback"
        );

        server2.abort();
        let _ = server2.await;
        node2.shutdown().await.unwrap();
        server1.abort();
        let _ = server1.await;
        node1.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn control_client_revalidates_before_send_over_http1_when_identity_revoked_after_construction(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let addr1 = mtls_reserve_loopback_addr();
        let addr2 = mtls_reserve_loopback_addr();
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-ctrl-reval-test").unwrap();
        let node1_bundle = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let prepared2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let issued2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &prepared2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: node1_bundle.cert_pem.as_bytes().to_vec(),
            key: node1_bundle.key_pem.as_bytes().to_vec(),
        };
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: issued2.cert_pem.as_bytes().to_vec(),
            key: prepared2.private_key_pem.as_bytes().to_vec(),
        };

        let node1_dir = dir.path().join("node1");
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1,
            &node1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let fp1 = node1.active_node_identity(1).await.unwrap().unwrap();
        let state1 = init_cluster_with_vault(
            "ctrl-reval",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            None,
        );
        let ca_ctrl = ca_pem.clone();
        let cert1_ctrl = node1_bundle.cert_pem.clone();
        let key1_ctrl = node1_bundle.key_pem.clone();
        let server1 = tokio::spawn(async move {
            start_mtls_raft_listener(
                state1,
                &addr1.to_string(),
                &ca_ctrl,
                &cert1_ctrl,
                &key1_ctrl,
            )
            .await
            .unwrap();
        });
        mtls_wait_for_listener(addr1).await;

        let node2_dir = dir.path().join("node2");
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &node2_dir.display().to_string(),
            fp1.generation,
            &fp1.public_key_sha256,
        )
        .unwrap();
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            &node2_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        let state2 = init_cluster_with_vault(
            "ctrl-reval",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let ca2_ctrl = ca_pem.clone();
        let cert2_ctrl = issued2.cert_pem.clone();
        let key2_ctrl = prepared2.private_key_pem.clone();
        let server2 = tokio::spawn(async move {
            start_mtls_raft_listener(
                state2,
                &addr2.to_string(),
                &ca2_ctrl,
                &cert2_ctrl,
                &key2_ctrl,
            )
            .await
            .unwrap();
        });
        mtls_wait_for_listener(addr2).await;

        let fp2 = prepared2.public_key_sha256.clone();
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_certificate_request(
                        2,
                        1,
                        &fp2,
                        &issued2.cert_pem,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        node1.add_learner(2, &addr2.to_string()).await.unwrap();
        node1.promote_learner(&[2]).await.unwrap();

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while node2.active_node_identity(1).await.unwrap().is_none() {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let store = node2.identity_store_for_test().await.unwrap();

        let expected1 = sparrow_raft::certs::TlsNodeIdentity {
            node_id: 1,
            generation: fp1.generation,
            public_key_sha256: fp1.public_key_sha256.clone(),
        };
        let conn = sparrow_raft::NetworkConnection::new_tls(&addr1.to_string(), expected1, &tls2)
            .unwrap()
            .with_identity_store(store);

        // First call passes pre-send identity revalidation and reaches HTTP/1.1 handler.
        let before = conn
            .post_json_checked(
                "/raft/overlay_peer",
                &serde_json::json!({}),
                std::time::Duration::from_secs(5),
            )
            .await;
        assert!(
            before.is_ok(),
            "active peer must pass pre-send check and reach server handler"
        );

        // Revoke node 1 through Raft consensus AFTER NetworkConnection construction
        // and wait until node 2's replicated store observes the tombstone.
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        1,
                        sparrow_raft::storage::REVOKE_NODE_IDENTITY_OPERATION,
                        fp1.generation,
                        &fp1.public_key_sha256,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .success
        );

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while node2.active_node_identity(1).await.unwrap().is_some() {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        let after = conn
            .post_json_checked(
                "/raft/overlay_peer",
                &serde_json::json!({}),
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            after.contains("revoked, rotated, or is not active"),
            "control client must block pre-send using attached store, got: {after}"
        );

        drop(conn);
        server2.abort();
        let _ = server2.await;
        node2.shutdown().await.unwrap();
        server1.abort();
        let _ = server1.await;
        node1.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fragmented_founder_bootstrap_succeeds_across_separate_rpcs_and_restart_then_closes_pin(
    ) {
        use openraft::network::RPCOption;
        use openraft::network::RaftNetworkV2;
        use std::collections::BTreeSet;

        let dir = tempfile::tempdir().unwrap();
        let addr1 = mtls_reserve_loopback_addr();
        let addr2 = mtls_reserve_loopback_addr();
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-frag-boot-test").unwrap();
        let node1_bundle = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let fp1 = sparrow_raft::certs::tls_node_identity_from_pem(node1_bundle.cert_pem.as_bytes())
            .unwrap();

        let prepared2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let issued2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &prepared2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let n2_identity = sparrow_raft::certs::TlsNodeIdentity {
            node_id: 2,
            generation: 1,
            public_key_sha256: prepared2.public_key_sha256.clone(),
        };
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: node1_bundle.cert_pem.as_bytes().to_vec(),
            key: node1_bundle.key_pem.as_bytes().to_vec(),
        };
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: issued2.cert_pem.as_bytes().to_vec(),
            key: prepared2.private_key_pem.as_bytes().to_vec(),
        };

        let node2_dir = dir.path().join("node2");
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &node2_dir.display().to_string(),
            fp1.generation,
            &fp1.public_key_sha256,
        )
        .unwrap();
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            &node2_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        let state2 = init_cluster_with_vault(
            "frag-boot",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let ca2 = ca_pem.clone();
        let cert2 = issued2.cert_pem.clone();
        let key2 = prepared2.private_key_pem.clone();
        let handle2 = axum_server::Handle::new();
        let handle2_srv = handle2.clone();
        let server2 = tokio::spawn(async move {
            start_mtls_raft_listener_with_handle(
                state2,
                &addr2.to_string(),
                &ca2,
                &cert2,
                &key2,
                handle2_srv,
            )
            .await
            .unwrap();
        });
        mtls_wait_for_listener(addr2).await;

        let vote = openraft::Vote::new_committed(1, 1);
        let leader_id = *vote.leader_id();
        let mut client = sparrow_raft::NetworkConnection::new_tls(
            &addr2.to_string(),
            n2_identity.clone(),
            &tls1,
        )
        .unwrap();

        // Batch 1: Membership([1]) only (no AUTHORIZE/ACTIVATE yet).
        let e0 = openraft::Entry {
            log_id: openraft::LogId::new(leader_id, 0),
            payload: openraft::EntryPayload::Membership(openraft::Membership::new_with_defaults(
                vec![BTreeSet::from([1])],
                [],
            )),
        };
        let r0 = client
            .append_entries(
                openraft::raft::AppendEntriesRequest {
                    vote,
                    prev_log_id: None,
                    entries: vec![e0],
                    leader_commit: Some(openraft::LogId::new(leader_id, 0)),
                },
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .unwrap();
        async fn wait_for_applied(node: &sparrow_raft::RaftCluster, expected: u64) {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                if node
                    .last_applied_log_index()
                    .await
                    .is_some_and(|idx| idx >= expected)
                {
                    return;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "node {} did not apply log index {expected}",
                    node.node_id
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }

        assert!(r0.is_success());
        wait_for_applied(&node2, 0).await;
        assert!(node2.matches_pinned_founder(&fp1).await.unwrap());

        // Batch 2: AUTHORIZE(1) only (ACTIVATE(1) delayed).
        let e1 = openraft::Entry {
            log_id: openraft::LogId::new(leader_id, 1),
            payload: openraft::EntryPayload::Normal(
                sparrow_raft::storage::node_identity_request(
                    1,
                    sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                    fp1.generation,
                    &fp1.public_key_sha256,
                )
                .unwrap(),
            ),
        };
        let r1 = client
            .append_entries(
                openraft::raft::AppendEntriesRequest {
                    vote,
                    prev_log_id: Some(openraft::LogId::new(leader_id, 0)),
                    entries: vec![e1],
                    leader_commit: Some(openraft::LogId::new(leader_id, 1)),
                },
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .unwrap();
        assert!(r1.is_success());
        wait_for_applied(&node2, 1).await;
        assert!(node2.matches_pinned_founder(&fp1).await.unwrap());

        // Simulate joiner restart in the middle of fragmented bootstrap.
        server2.abort();
        let _ = server2.await;
        node2.shutdown().await.unwrap();

        let node2_restarted = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2,
            &node2_dir.display().to_string(),
        ));
        node2_restarted.start_joiner().await.unwrap();
        let state2_r = init_cluster_with_vault(
            "frag-boot",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2_restarted)),
            None,
            None,
            None,
        );
        let server2_r = tokio::spawn(async move {
            start_mtls_raft_listener(
                state2_r,
                &addr2.to_string(),
                &ca_pem,
                &issued2.cert_pem,
                &prepared2.private_key_pem,
            )
            .await
            .unwrap();
        });
        mtls_wait_for_listener(addr2).await;
        assert!(node2_restarted.matches_pinned_founder(&fp1).await.unwrap());

        // Batch 3: ACTIVATE(1) lands over mTLS via the same pinned founder.
        let mut client2 =
            sparrow_raft::NetworkConnection::new_tls(&addr2.to_string(), n2_identity, &tls1)
                .unwrap();
        let e2 = openraft::Entry {
            log_id: openraft::LogId::new(leader_id, 2),
            payload: openraft::EntryPayload::Normal(
                sparrow_raft::storage::node_identity_request(
                    1,
                    sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                    fp1.generation,
                    &fp1.public_key_sha256,
                )
                .unwrap(),
            ),
        };
        let r2 = client2
            .append_entries(
                openraft::raft::AppendEntriesRequest {
                    vote,
                    prev_log_id: Some(openraft::LogId::new(leader_id, 1)),
                    entries: vec![e2],
                    leader_commit: Some(openraft::LogId::new(leader_id, 2)),
                },
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .unwrap();
        assert!(r2.is_success());
        wait_for_applied(&node2_restarted, 2).await;
        assert!(!node2_restarted.matches_pinned_founder(&fp1).await.unwrap());
        assert_eq!(
            node2_restarted
                .active_node_identity(1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "active"
        );

        // Batch 4: REVOKE(1) closes founder 1; subsequent mTLS RPCs must fail closed.
        let e3 = openraft::Entry {
            log_id: openraft::LogId::new(leader_id, 3),
            payload: openraft::EntryPayload::Normal(
                sparrow_raft::storage::node_identity_request(
                    1,
                    sparrow_raft::storage::REVOKE_NODE_IDENTITY_OPERATION,
                    fp1.generation,
                    &fp1.public_key_sha256,
                )
                .unwrap(),
            ),
        };
        let r3 = client2
            .append_entries(
                openraft::raft::AppendEntriesRequest {
                    vote,
                    prev_log_id: Some(openraft::LogId::new(leader_id, 2)),
                    entries: vec![e3],
                    leader_commit: Some(openraft::LogId::new(leader_id, 3)),
                },
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .unwrap();
        assert!(r3.is_success());
        wait_for_applied(&node2_restarted, 3).await;

        let after_revoke = client2
            .append_entries(
                openraft::raft::AppendEntriesRequest {
                    vote,
                    prev_log_id: Some(openraft::LogId::new(leader_id, 3)),
                    entries: vec![],
                    leader_commit: Some(openraft::LogId::new(leader_id, 3)),
                },
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await;
        assert!(
            after_revoke.is_err(),
            "revoked founder must stay blocked after fragmented bootstrap completed"
        );

        server2_r.abort();
        let _ = server2_r.await;
        node2_restarted.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn mtls_concurrent_removal_and_rotation_plus_http1_client_fencing() {
        use openraft::network::RPCOption;
        use openraft::network::RaftNetworkV2;

        let dir = tempfile::tempdir().unwrap();
        let addr1 = mtls_reserve_loopback_addr();
        let addr2 = mtls_reserve_loopback_addr();
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-conc-remove-test").unwrap();
        let node1_bundle = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let prepared2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let issued2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &prepared2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: node1_bundle.cert_pem.as_bytes().to_vec(),
            key: node1_bundle.key_pem.as_bytes().to_vec(),
        };
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: issued2.cert_pem.as_bytes().to_vec(),
            key: prepared2.private_key_pem.as_bytes().to_vec(),
        };

        let node1_dir = dir.path().join("node1");
        let node2_dir = dir.path().join("node2");
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1,
            &node1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let founder_identity = node1.active_node_identity(1).await.unwrap().unwrap();
        let state1 = init_cluster_with_vault(
            "conc-remove",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            None,
        );
        let ca1 = ca_pem.clone();
        let cert1 = node1_bundle.cert_pem.clone();
        let key1 = node1_bundle.key_pem.clone();
        let server1 = tokio::spawn(async move {
            start_mtls_raft_listener(state1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr1).await;

        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &node2_dir.display().to_string(),
            founder_identity.generation,
            &founder_identity.public_key_sha256,
        )
        .unwrap();
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            &node2_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        let state2 = init_cluster_with_vault(
            "conc-remove",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let ca2 = ca_pem.clone();
        let cert2 = issued2.cert_pem.clone();
        let key2 = prepared2.private_key_pem.clone();
        let server2 = tokio::spawn(async move {
            start_mtls_raft_listener(state2, &addr2.to_string(), &ca2, &cert2, &key2)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr2).await;

        let fp2 = prepared2.public_key_sha256.clone();
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_certificate_request(
                        2,
                        1,
                        &fp2,
                        &issued2.cert_pem,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        node1.add_learner(2, &addr2.to_string()).await.unwrap();
        node1.promote_learner(&[2]).await.unwrap();

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let entered_hook = Arc::clone(&entered);
        let release_hook = Arc::clone(&release);
        let node1_for_remove = Arc::clone(&node1);
        let remove_handle = tokio::spawn(async move {
            node1_for_remove
                .remove_node_with_hook(2, move |stage| {
                    let entered_hook = Arc::clone(&entered_hook);
                    let release_hook = Arc::clone(&release_hook);
                    async move {
                        if stage == sparrow_raft::RemovalStage::AfterBegin {
                            entered_hook.notify_one();
                            release_hook.notified().await;
                        }
                    }
                })
                .await
        });

        entered.notified().await;
        assert!(node1.is_node_removal_pending(2).await.unwrap());
        let rotated_fp = "9".repeat(64);
        assert!(
            !node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        2,
                        &rotated_fp,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .success
        );

        release.notify_one();
        remove_handle.await.unwrap().unwrap();
        assert_eq!(node1.known_node_ids().await, vec![1]);
        assert!(!node1.is_node_removal_pending(2).await.unwrap());
        assert_eq!(
            node1.latest_node_identity(2).await.unwrap().unwrap().state,
            "revoked"
        );
        assert!(node1.expected_peer_identity(2).await.is_err());

        // Old node 2 identity attempting mTLS RPC against node 1 is rejected.
        let expected_n1 = sparrow_raft::certs::TlsNodeIdentity {
            node_id: 1,
            generation: founder_identity.generation,
            public_key_sha256: founder_identity.public_key_sha256,
        };
        let mut stale_n2_client =
            sparrow_raft::NetworkConnection::new_tls(&addr1.to_string(), expected_n1, &tls2)
                .unwrap();
        let rejected_vote = stale_n2_client
            .vote(
                openraft::raft::VoteRequest::new(openraft::Vote::new(10, 2), None),
                RPCOption::new(std::time::Duration::from_secs(2)),
            )
            .await;
        assert!(
            rejected_vote.is_err(),
            "revoked node 2 must be fenced on node 1 after removal completes"
        );

        server2.abort();
        let _ = server2.await;
        node2.shutdown().await.unwrap();
        server1.abort();
        let _ = server1.await;
        node1.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn raft_snapshot_install_across_mtls_excludes_rejected_commands_and_replicates_later() {
        let dir = tempfile::tempdir().unwrap();
        let addr1 = mtls_reserve_loopback_addr();
        let addr2 = mtls_reserve_loopback_addr();
        let addr3 = mtls_reserve_loopback_addr();
        let addr4 = mtls_reserve_loopback_addr();
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-snap-mtls-test").unwrap();
        let node1_bundle = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();

        let prepared2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let issued2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &prepared2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let prepared3 = sparrow_raft::certs::prepare_node_csr(3, &addr3.to_string()).unwrap();
        let issued3 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared3.csr_pem,
            3,
            1,
            &addr3.to_string(),
            &prepared3.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let prepared4 = sparrow_raft::certs::prepare_node_csr(4, &addr4.to_string()).unwrap();
        let issued4 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared4.csr_pem,
            4,
            1,
            &addr4.to_string(),
            &prepared4.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();

        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: node1_bundle.cert_pem.as_bytes().to_vec(),
            key: node1_bundle.key_pem.as_bytes().to_vec(),
        };
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: issued2.cert_pem.as_bytes().to_vec(),
            key: prepared2.private_key_pem.as_bytes().to_vec(),
        };
        let tls3 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: issued3.cert_pem.as_bytes().to_vec(),
            key: prepared3.private_key_pem.as_bytes().to_vec(),
        };
        let tls4 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: issued4.cert_pem.as_bytes().to_vec(),
            key: prepared4.private_key_pem.as_bytes().to_vec(),
        };

        let node1_dir = dir.path().join("node1");
        let node2_dir = dir.path().join("node2");
        let node3_dir = dir.path().join("node3");
        let node4_dir = dir.path().join("node4");
        let store1 =
            Arc::new(StateStore::new(dir.path().join("store1.db").to_str().unwrap()).unwrap());
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1,
            &node1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let applier1 = crate::applier::spawn_applier(
            Arc::clone(&store1),
            Arc::clone(&node1),
            node1.subscribe_applied().await.unwrap(),
        );
        let founder_identity = node1.active_node_identity(1).await.unwrap().unwrap();
        let state1 = init_cluster_with_vault(
            "snap-mtls",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            Some(Arc::clone(&store1)),
        );
        let ca1 = ca_pem.clone();
        let cert1 = node1_bundle.cert_pem.clone();
        let key1 = node1_bundle.key_pem.clone();
        let server1 = tokio::spawn(async move {
            start_mtls_raft_listener(state1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr1).await;

        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &node2_dir.display().to_string(),
            founder_identity.generation,
            &founder_identity.public_key_sha256,
        )
        .unwrap();
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2,
            &node2_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        let state2 = init_cluster_with_vault(
            "snap-mtls",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let ca2 = ca_pem.clone();
        let cert2 = issued2.cert_pem.clone();
        let key2 = prepared2.private_key_pem.clone();
        let handle2 = axum_server::Handle::new();
        let handle2_srv = handle2.clone();
        let server2 = tokio::spawn(async move {
            start_mtls_raft_listener_with_handle(
                state2,
                &addr2.to_string(),
                &ca2,
                &cert2,
                &key2,
                handle2_srv,
            )
            .await
            .unwrap();
        });
        mtls_wait_for_listener(addr2).await;

        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &node3_dir.display().to_string(),
            founder_identity.generation,
            &founder_identity.public_key_sha256,
        )
        .unwrap();
        let node3 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            3,
            &addr3.to_string(),
            tls3,
            &node3_dir.display().to_string(),
        ));
        node3.start_joiner().await.unwrap();
        let state3 = init_cluster_with_vault(
            "snap-mtls",
            "node-3",
            &addr3.to_string(),
            Some(Arc::clone(&node3)),
            None,
            None,
            None,
        );
        let ca3 = ca_pem.clone();
        let cert3 = issued3.cert_pem.clone();
        let key3 = prepared3.private_key_pem.clone();
        let server3 = tokio::spawn(async move {
            start_mtls_raft_listener(state3, &addr3.to_string(), &ca3, &cert3, &key3)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr3).await;

        let fp2 = prepared2.public_key_sha256.clone();
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp2,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_certificate_request(
                        2,
                        1,
                        &fp2,
                        &issued2.cert_pem,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp2,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .success
        );
        node1.add_learner(2, &addr2.to_string()).await.unwrap();
        node1.promote_learner(&[2]).await.unwrap();
        assert!(node1.consume_join_credential(2).await.unwrap());

        let fp3 = prepared3.public_key_sha256.clone();
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        3,
                        sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp3,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_certificate_request(
                        3,
                        1,
                        &fp3,
                        &issued3.cert_pem,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        3,
                        sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp3,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .success
        );
        node1.add_learner(3, &addr3.to_string()).await.unwrap();
        node1.promote_learner(&[3]).await.unwrap();

        let svc_before = sparrow_core::ServiceSpec::new("svc-before", "nginx");
        assert!(
            node1
                .propose(crate::applier::upsert_service_request(&svc_before))
                .await
                .unwrap()
                .success
        );

        // Deterministic identity rejection through real Raft consensus must be
        // rejected cleanly and must not block subsequent compaction.
        assert!(
            !node1
                .propose(sparrow_raft::RaftRequest {
                    service_id: "2".to_string(),
                    operation: sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION.to_string(),
                    payload: serde_json::to_vec(&serde_json::json!({
                        "generation": u64::MAX,
                        "public_key_sha256": fp2.to_ascii_lowercase(),
                    }))
                    .unwrap(),
                })
                .await
                .unwrap()
                .success
        );

        // Concurrent removal barrier on node 3: force a rejected
        // consume_join_credential(3) while BEGIN_NODE_REMOVAL is open.
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let entered_hook = Arc::clone(&entered);
        let release_hook = Arc::clone(&release);
        let node1_for_remove = Arc::clone(&node1);
        let remove_handle = tokio::spawn(async move {
            node1_for_remove
                .remove_node_with_hook(3, move |stage| {
                    let entered_hook = Arc::clone(&entered_hook);
                    let release_hook = Arc::clone(&release_hook);
                    async move {
                        if stage == sparrow_raft::RemovalStage::AfterBegin {
                            entered_hook.notify_one();
                            release_hook.notified().await;
                        }
                    }
                })
                .await
        });
        entered.notified().await;

        assert!(
            !node1.consume_join_credential(3).await.unwrap(),
            "consume_join_credential during removal must fail"
        );
        assert!(
            !node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        3,
                        sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        2,
                        &fp3,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .success,
            "identity authorization during removal must fail"
        );
        release.notify_one();
        remove_handle.await.unwrap().unwrap();
        server3.abort();
        let _ = server3.await;
        node3.shutdown().await.unwrap();

        let svc_mid = sparrow_core::ServiceSpec::new("svc-mid", "redis");
        assert!(
            node1
                .propose(crate::applier::upsert_service_request(&svc_mid))
                .await
                .unwrap()
                .success
        );

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            if store1.get_service(&svc_mid.id).unwrap().is_some() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "store1 did not materialize svc-mid before snapshot"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }

        // Compact and purge logs on leader despite prior rejected commands.
        node1.snapshot_and_purge_through(u64::MAX).await.unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        let (snap_idx, purged_idx) = loop {
            let progress = node1.snapshot_and_purge_progress().await;
            if progress.0.is_some() && progress.1.is_some() {
                break progress;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "leader did not finish snapshot and purge after rejected commands: {progress:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        };
        let snap_idx = snap_idx.unwrap();
        assert!(purged_idx.unwrap() >= 1);
        assert!(node1.has_consumed_join_credential(2).await.unwrap());
        assert!(!node1.has_consumed_join_credential(3).await.unwrap());

        // Bring up fresh node 4 after leader logs are purged so it recovers via
        // real /raft/snapshot over mTLS, then verify materialized state & restart.
        let store4_path = dir.path().join("store4.db");
        let store4 = Arc::new(StateStore::new(store4_path.to_str().unwrap()).unwrap());
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &node4_dir.display().to_string(),
            founder_identity.generation,
            &founder_identity.public_key_sha256,
        )
        .unwrap();
        let node4 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            4,
            &addr4.to_string(),
            tls4.clone(),
            &node4_dir.display().to_string(),
        ));
        node4.start_joiner().await.unwrap();
        let applier4 = crate::applier::spawn_applier(
            Arc::clone(&store4),
            Arc::clone(&node4),
            node4.subscribe_applied().await.unwrap(),
        );
        let state4 = init_cluster_with_vault(
            "snap-mtls",
            "node-4",
            &addr4.to_string(),
            Some(Arc::clone(&node4)),
            None,
            None,
            Some(Arc::clone(&store4)),
        );
        let ca4 = ca_pem.clone();
        let cert4 = issued4.cert_pem.clone();
        let key4 = prepared4.private_key_pem.clone();
        let handle4 = axum_server::Handle::new();
        let handle4_srv = handle4.clone();
        let server4 = tokio::spawn(async move {
            start_mtls_raft_listener_with_handle(
                state4,
                &addr4.to_string(),
                &ca4,
                &cert4,
                &key4,
                handle4_srv,
            )
            .await
            .unwrap();
        });
        mtls_wait_for_listener(addr4).await;

        let fp4 = prepared4.public_key_sha256.clone();
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        4,
                        sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp4,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_certificate_request(
                        4,
                        1,
                        &fp4,
                        &issued4.cert_pem,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        4,
                        sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &fp4,
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .success
        );
        node1.add_learner(4, &addr4.to_string()).await.unwrap();
        node1.promote_learner(&[4]).await.unwrap();

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            let snap_ok = node4
                .snapshot_and_purge_progress()
                .await
                .0
                .is_some_and(|idx| idx >= snap_idx);
            let before_ok = store4.get_service(&svc_before.id).unwrap().is_some();
            let mid_ok = store4.get_service(&svc_mid.id).unwrap().is_some();
            let cursor_ok = store4.raft_applier_cursor().unwrap() >= snap_idx;
            if snap_ok && before_ok && mid_ok && cursor_ok {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "node 4 failed to install mTLS snapshot and materialize StateStore (snap={:?}, cursor={}, before={before_ok}, mid={mid_ok})",
                node4.snapshot_and_purge_progress().await,
                store4.raft_applier_cursor().unwrap(),
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }

        assert!(node4.has_consumed_join_credential(2).await.unwrap());
        assert!(
            !node4.has_consumed_join_credential(3).await.unwrap(),
            "rejected credential consumption must not materialize on snapshot follower"
        );
        assert!(node4.active_node_identity(3).await.unwrap().is_none());
        assert!(node4.active_node_identity(2).await.unwrap().is_some());

        // Restart node 4 and verify durable state + subsequent Raft replication.
        applier4.abort();
        let _ = applier4.await;
        handle4.shutdown();
        let _ = server4.await;
        node4.shutdown().await.unwrap();
        let store4_weak = Arc::downgrade(&store4);
        drop(store4);
        let release_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while store4_weak.strong_count() > 0 {
            assert!(
                tokio::time::Instant::now() < release_deadline,
                "store4 remained held before node 4 restart"
            );
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }

        let store4_r = Arc::new(StateStore::new(store4_path.to_str().unwrap()).unwrap());
        let node4_r = Arc::new(sparrow_raft::RaftCluster::with_tls(
            4,
            &addr4.to_string(),
            tls4,
            &node4_dir.display().to_string(),
        ));
        node4_r.start_joiner().await.unwrap();
        let applier4_r = crate::applier::spawn_applier(
            Arc::clone(&store4_r),
            Arc::clone(&node4_r),
            node4_r.subscribe_applied().await.unwrap(),
        );
        let state4_r = init_cluster_with_vault(
            "snap-mtls",
            "node-4",
            &addr4.to_string(),
            Some(Arc::clone(&node4_r)),
            None,
            None,
            Some(Arc::clone(&store4_r)),
        );
        let ca4_r = ca_pem.clone();
        let cert4_r = issued4.cert_pem.clone();
        let key4_r = prepared4.private_key_pem.clone();
        let server4_r = tokio::spawn(async move {
            start_mtls_raft_listener(state4_r, &addr4.to_string(), &ca4_r, &cert4_r, &key4_r)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr4).await;

        assert!(node4_r.has_consumed_join_credential(2).await.unwrap());
        assert!(!node4_r.has_consumed_join_credential(3).await.unwrap());
        assert!(node4_r.active_node_identity(3).await.unwrap().is_none());
        assert!(store4_r.get_service(&svc_before.id).unwrap().is_some());
        assert!(store4_r.get_service(&svc_mid.id).unwrap().is_some());

        let svc_after = sparrow_core::ServiceSpec::new("svc-after", "postgres");
        assert!(
            node1
                .propose(crate::applier::upsert_service_request(&svc_after))
                .await
                .unwrap()
                .success
        );
        assert!(node1.consume_join_credential(4).await.unwrap());

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            let after_ok = store4_r.get_service(&svc_after.id).unwrap().is_some();
            let cred4_ok = node4_r.has_consumed_join_credential(4).await.unwrap();
            if after_ok && cred4_ok {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "node 4 failed subsequent replication after snapshot+restart (after={after_ok}, cred4={cred4_ok})"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }

        applier4_r.abort();
        let _ = applier4_r.await;
        server4_r.abort();
        let _ = server4_r.await;
        node4_r.shutdown().await.unwrap();

        server2.abort();
        let _ = server2.await;
        node2.shutdown().await.unwrap();

        applier1.abort();
        let _ = applier1.await;
        server1.abort();
        let _ = server1.await;
        node1.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fragmented_bootstrap_snapshot_with_two_members_preserves_pending_phase_until_activation(
    ) {
        use openraft::network::{RPCOption, RaftNetworkV2};
        use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
        use std::collections::BTreeSet;

        let dir = tempfile::tempdir().unwrap();
        let addr1 = mtls_reserve_loopback_addr();
        let addr2 = mtls_reserve_loopback_addr();
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-frag-snap-boot").unwrap();
        let node1_bundle = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let prepared2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let issued2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &prepared2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();

        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: node1_bundle.cert_pem.as_bytes().to_vec(),
            key: node1_bundle.key_pem.as_bytes().to_vec(),
        };
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: issued2.cert_pem.as_bytes().to_vec(),
            key: prepared2.private_key_pem.as_bytes().to_vec(),
        };
        let fp1 = sparrow_raft::certs::tls_node_identity_from_pem(&tls1.cert).unwrap();
        let n2_identity = sparrow_raft::certs::TlsNodeIdentity {
            node_id: 2,
            generation: 1,
            public_key_sha256: prepared2.public_key_sha256.clone(),
        };

        // Build a boundary snapshot where membership already lists 2 nodes
        // ([1, 2]) and founder 1 is only AUTHORIZE'd (not yet ACTIVATE'd).
        let src_db = dir.path().join("src-sm.db");
        let src_snaps = dir.path().join("src-snaps");
        let mut src_sm = sparrow_raft::storage::StoredStateMachine::new(
            src_db.to_str().unwrap(),
            src_snaps.to_str().unwrap(),
        )
        .unwrap();
        let vote: openraft::type_config::alias::VoteOf<sparrow_raft::storage::TypeConfig> =
            openraft::Vote::new_committed(1, 1);
        let leader_id = *vote.leader_id();
        let svc_boot = sparrow_core::ServiceSpec::new("svc-frag-boot", "nginx");
        let e0 = openraft::Entry {
            log_id: openraft::LogId::new(leader_id, 0),
            payload: openraft::EntryPayload::Membership(openraft::Membership::new_with_defaults(
                vec![BTreeSet::from([1, 2])],
                [],
            )),
        };
        let e1 = openraft::Entry {
            log_id: openraft::LogId::new(leader_id, 1),
            payload: openraft::EntryPayload::Normal(
                sparrow_raft::storage::node_identity_request(
                    1,
                    sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                    fp1.generation,
                    &fp1.public_key_sha256,
                )
                .unwrap(),
            ),
        };
        let e2 = openraft::Entry {
            log_id: openraft::LogId::new(leader_id, 2),
            payload: openraft::EntryPayload::Normal(crate::applier::upsert_service_request(
                &svc_boot,
            )),
        };
        src_sm
            .apply(futures_util::stream::iter([
                Ok((e0, None)),
                Ok((e1, None)),
                Ok((e2, None)),
            ]))
            .await
            .unwrap();
        let snapshot = src_sm
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();

        // Boot joiner node 2 pinned to founder 1 and install the snapshot over
        // real mTLS /raft/snapshot.
        let node2_dir = dir.path().join("node2");
        let store2_path = dir.path().join("store2.db");
        let store2 = Arc::new(StateStore::new(store2_path.to_str().unwrap()).unwrap());
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &node2_dir.display().to_string(),
            fp1.generation,
            &fp1.public_key_sha256,
        )
        .unwrap();
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            &node2_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        let applier2 = crate::applier::spawn_applier(
            Arc::clone(&store2),
            Arc::clone(&node2),
            node2.subscribe_applied().await.unwrap(),
        );
        let state2 = init_cluster_with_vault(
            "frag-snap-boot",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            Some(Arc::clone(&store2)),
        );
        let ca2 = ca_pem.clone();
        let cert2 = issued2.cert_pem.clone();
        let key2 = prepared2.private_key_pem.clone();
        let handle2 = axum_server::Handle::new();
        let handle2_srv = handle2.clone();
        let server2 = tokio::spawn(async move {
            start_mtls_raft_listener_with_handle(
                state2,
                &addr2.to_string(),
                &ca2,
                &cert2,
                &key2,
                handle2_srv,
            )
            .await
            .unwrap();
        });
        mtls_wait_for_listener(addr2).await;

        let mut client = sparrow_raft::NetworkConnection::new_tls(
            &addr2.to_string(),
            n2_identity.clone(),
            &tls1,
        )
        .unwrap();
        client
            .full_snapshot(
                vote.clone(),
                snapshot,
                std::future::pending(),
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .unwrap();

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if node2
                .last_applied_log_index()
                .await
                .is_some_and(|idx| idx >= 2)
                && store2.get_service(&svc_boot.id).unwrap().is_some()
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "node 2 did not finish installing boundary bootstrap snapshot"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(node2.known_node_ids().await, vec![1, 2]);
        assert!(
            node2.matches_pinned_founder(&fp1).await.unwrap(),
            "two-member snapshot before ACTIVATE(1) must keep bootstrap pin pending"
        );

        // Restart node 2 after snapshot install and verify the pending bootstrap
        // phase and materialized app state remain intact.
        applier2.abort();
        let _ = applier2.await;
        handle2.shutdown();
        let _ = server2.await;
        node2.shutdown().await.unwrap();
        let store2_weak = Arc::downgrade(&store2);
        drop(store2);
        let release_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while store2_weak.strong_count() > 0 {
            assert!(
                tokio::time::Instant::now() < release_deadline,
                "store2 remained held before node 2 restart"
            );
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }

        let store2_r = Arc::new(StateStore::new(store2_path.to_str().unwrap()).unwrap());
        let node2_r = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2,
            &node2_dir.display().to_string(),
        ));
        node2_r.start_joiner().await.unwrap();
        let applier2_r = crate::applier::spawn_applier(
            Arc::clone(&store2_r),
            Arc::clone(&node2_r),
            node2_r.subscribe_applied().await.unwrap(),
        );
        let state2_r = init_cluster_with_vault(
            "frag-snap-boot",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2_r)),
            None,
            None,
            Some(Arc::clone(&store2_r)),
        );
        let ca2_r = ca_pem.clone();
        let cert2_r = issued2.cert_pem.clone();
        let key2_r = prepared2.private_key_pem.clone();
        let server2_r = tokio::spawn(async move {
            start_mtls_raft_listener(state2_r, &addr2.to_string(), &ca2_r, &cert2_r, &key2_r)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr2).await;

        assert_eq!(node2_r.known_node_ids().await, vec![1, 2]);
        assert!(
            node2_r.matches_pinned_founder(&fp1).await.unwrap(),
            "restarted node 2 must keep bootstrap pin pending until ACTIVATE(1)"
        );
        assert!(store2_r.get_service(&svc_boot.id).unwrap().is_some());

        // Now deliver founder ACTIVATE(1) + a subsequent service command over
        // mTLS; only after ACTIVATE(1) does the bootstrap pin close.
        let mut client2 =
            sparrow_raft::NetworkConnection::new_tls(&addr2.to_string(), n2_identity, &tls1)
                .unwrap();
        let svc_post = sparrow_core::ServiceSpec::new("svc-post-activate", "caddy");
        let e3 = openraft::Entry {
            log_id: openraft::LogId::new(leader_id, 3),
            payload: openraft::EntryPayload::Normal(
                sparrow_raft::storage::node_identity_request(
                    1,
                    sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                    fp1.generation,
                    &fp1.public_key_sha256,
                )
                .unwrap(),
            ),
        };
        let e4 = openraft::Entry {
            log_id: openraft::LogId::new(leader_id, 4),
            payload: openraft::EntryPayload::Normal(crate::applier::upsert_service_request(
                &svc_post,
            )),
        };
        let resp = client2
            .append_entries(
                openraft::raft::AppendEntriesRequest {
                    vote,
                    prev_log_id: Some(openraft::LogId::new(leader_id, 2)),
                    entries: vec![e3, e4],
                    leader_commit: Some(openraft::LogId::new(leader_id, 4)),
                },
                RPCOption::new(std::time::Duration::from_secs(5)),
            )
            .await
            .unwrap();
        assert!(resp.is_success());

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if node2_r
                .last_applied_log_index()
                .await
                .is_some_and(|idx| idx >= 4)
                && store2_r.get_service(&svc_post.id).unwrap().is_some()
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "node 2 did not replicate post-snapshot ACTIVATE(1) and service command"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            !node2_r.matches_pinned_founder(&fp1).await.unwrap(),
            "bootstrap pin must close once replicated ACTIVATE(1) is applied"
        );

        applier2_r.abort();
        let _ = applier2_r.await;
        server2_r.abort();
        let _ = server2_r.await;
        node2_r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn mtls_admit_endpoints_enforce_voter_and_ca_signature_policy() {
        let dir = tempfile::tempdir().unwrap();
        let addr1 = mtls_reserve_loopback_addr();
        let addr2 = mtls_reserve_loopback_addr();
        let addr3 = mtls_reserve_loopback_addr();
        let addr4 = mtls_reserve_loopback_addr();
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-admit-policy-test").unwrap();
        let (other_ca_pem, other_ca_key_pem, _, _) =
            sparrow_raft::generate_ca("sparrow-wrong-ca").unwrap();
        let node1_bundle = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let prepared2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let issued2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &prepared2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let prepared3 = sparrow_raft::certs::prepare_node_csr(3, &addr3.to_string()).unwrap();
        let issued3 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared3.csr_pem,
            3,
            1,
            &addr3.to_string(),
            &prepared3.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();

        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: node1_bundle.cert_pem.as_bytes().to_vec(),
            key: node1_bundle.key_pem.as_bytes().to_vec(),
        };
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: issued2.cert_pem.as_bytes().to_vec(),
            key: prepared2.private_key_pem.as_bytes().to_vec(),
        };
        let tls3 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: issued3.cert_pem.as_bytes().to_vec(),
            key: prepared3.private_key_pem.as_bytes().to_vec(),
        };

        let n1_dir = dir.path().join("n1");
        let n2_dir = dir.path().join("n2");
        let n3_dir = dir.path().join("n3");
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1.clone(),
            &n1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let founder_id = node1.active_node_identity(1).await.unwrap().unwrap();
        let state1 = init_cluster_with_vault(
            "admit-policy",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            None,
        );
        let (ca1, cert1, key1) = (
            ca_pem.clone(),
            node1_bundle.cert_pem.clone(),
            node1_bundle.key_pem.clone(),
        );
        let server1 = tokio::spawn(async move {
            start_mtls_raft_listener(state1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr1).await;

        // Node 2 joins as learner (NOT yet voter), node 3 joins and is promoted to voter.
        for (nid, ndir) in [(2u64, &n2_dir), (3u64, &n3_dir)] {
            sparrow_raft::RaftCluster::pin_bootstrap_founder(
                &ndir.display().to_string(),
                founder_id.generation,
                &founder_id.public_key_sha256,
            )
            .unwrap();
            assert_eq!(nid, nid);
        }
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            &n2_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        let state2 = init_cluster_with_vault(
            "admit-policy",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let (ca2, cert2, key2) = (
            ca_pem.clone(),
            issued2.cert_pem.clone(),
            prepared2.private_key_pem.clone(),
        );
        let server2 = tokio::spawn(async move {
            start_mtls_raft_listener(state2, &addr2.to_string(), &ca2, &cert2, &key2)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr2).await;

        let node3 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            3,
            &addr3.to_string(),
            tls3.clone(),
            &n3_dir.display().to_string(),
        ));
        node3.start_joiner().await.unwrap();
        let state3 = init_cluster_with_vault(
            "admit-policy",
            "node-3",
            &addr3.to_string(),
            Some(Arc::clone(&node3)),
            None,
            None,
            None,
        );
        let (ca3, cert3, key3) = (
            ca_pem.clone(),
            issued3.cert_pem.clone(),
            prepared3.private_key_pem.clone(),
        );
        let server3 = tokio::spawn(async move {
            start_mtls_raft_listener(state3, &addr3.to_string(), &ca3, &cert3, &key3)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr3).await;

        for (nid, fp, cert, addr) in [
            (
                2u64,
                &prepared2.public_key_sha256,
                &issued2.cert_pem,
                &addr2,
            ),
            (
                3u64,
                &prepared3.public_key_sha256,
                &issued3.cert_pem,
                &addr3,
            ),
        ] {
            assert!(
                node1
                    .propose(
                        sparrow_raft::storage::node_identity_request(
                            nid,
                            sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                            1,
                            fp,
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap()
                    .success
            );
            assert!(
                node1
                    .propose(
                        sparrow_raft::storage::node_identity_certificate_request(nid, 1, fp, cert)
                            .unwrap(),
                    )
                    .await
                    .unwrap()
                    .success
            );
            assert!(
                node1
                    .propose(
                        sparrow_raft::storage::node_identity_request(
                            nid,
                            sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                            1,
                            fp,
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap()
                    .success
            );
            node1.add_learner(nid, &addr.to_string()).await.unwrap();
        }
        node1.promote_learner(&[3]).await.unwrap();

        let prepared4 = sparrow_raft::certs::prepare_node_csr(4, &addr4.to_string()).unwrap();
        let auth_proof_voter3 = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
            3,
            4,
            1,
            &prepared4.public_key_sha256,
            &prepared4.csr_pem,
            &addr4.to_string(),
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let auth_req = AdmitAuthorizeRequest {
            node_id: 4,
            generation: 1,
            address: addr4.to_string(),
            csr_pem: prepared4.csr_pem.clone(),
            approved_fingerprint: prepared4.public_key_sha256.clone(),
            proof: auth_proof_voter3.clone(),
        };

        // 1. Non-voter learner (node 2) is forbidden from forwarding admissions.
        let learner_conn = sparrow_raft::NetworkConnection::new_tls(
            &addr1.to_string(),
            node1.expected_peer_identity(1).await.unwrap(),
            &tls2,
        )
        .unwrap();
        let r_learner = learner_conn
            .post_json_checked(
                "/raft/admit_authorize",
                &auth_req,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(r_learner.status(), StatusCode::FORBIDDEN);

        // 2. Malicious/compromised voter (node 3) that is NOT explicitly authorized
        //    as an admission issuer MUST be rejected (403) even with a CA-signed proof!
        let voter_conn = sparrow_raft::NetworkConnection::new_tls(
            &addr1.to_string(),
            node1.expected_peer_identity(1).await.unwrap(),
            &tls3,
        )
        .unwrap();
        let r_unauth_voter = voter_conn
            .post_json_checked(
                "/raft/admit_authorize",
                &auth_req,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(r_unauth_voter.status(), StatusCode::FORBIDDEN);
        assert!(node1.node_identity_state(4, 1).await.unwrap().is_none());

        // 3. Explicitly authorize node 3 as an admission issuer in Raft.
        assert!(node1.is_admission_issuer(1).await.unwrap());
        assert!(!node1.is_admission_issuer(3).await.unwrap());
        node1.authorize_admission_issuer(3).await.unwrap();

        // 3a. Forwarding to non-leader follower (node 2) gets 409 leader conflict.
        let to_follower = sparrow_raft::NetworkConnection::new_tls(
            &addr2.to_string(),
            node1.expected_peer_identity(2).await.unwrap(),
            &tls3,
        )
        .unwrap();
        let r_follower = to_follower
            .post_json_checked(
                "/raft/admit_authorize",
                &auth_req,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(r_follower.status(), StatusCode::CONFLICT);
        assert!(r_follower
            .text()
            .await
            .unwrap()
            .contains("current Raft leader"));

        // 3b. Proof bound to wrong operation ("admit_complete"), wrong address, or wrong CA -> 403 FORBIDDEN.
        let wrong_op_proof = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_COMPLETE,
            3,
            4,
            1,
            &prepared4.public_key_sha256,
            &prepared4.csr_pem,
            &addr4.to_string(),
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let mut bad_auth_req = auth_req.clone();
        bad_auth_req.proof = wrong_op_proof;
        assert_eq!(
            voter_conn
                .post_json_checked(
                    "/raft/admit_authorize",
                    &bad_auth_req,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );

        let wrong_addr_proof = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
            3,
            4,
            1,
            &prepared4.public_key_sha256,
            &prepared4.csr_pem,
            &addr3.to_string(),
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        bad_auth_req.proof = wrong_addr_proof;
        assert_eq!(
            voter_conn
                .post_json_checked(
                    "/raft/admit_authorize",
                    &bad_auth_req,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );

        // Proof bound to different issuer ID (node 1) cannot be used by node 3 over mTLS.
        bad_auth_req.proof = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
            1,
            4,
            1,
            &prepared4.public_key_sha256,
            &prepared4.csr_pem,
            &addr4.to_string(),
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        assert_eq!(
            voter_conn
                .post_json_checked(
                    "/raft/admit_authorize",
                    &bad_auth_req,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );

        // Explicitly revoked/cancelled proof nonce cannot be redeemed.
        let cancelled_proof = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
            3,
            4,
            1,
            &prepared4.public_key_sha256,
            &prepared4.csr_pem,
            &addr4.to_string(),
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        node1
            .revoke_admission_proof(
                &cancelled_proof.nonce,
                &sparrow_raft::storage::AdmissionProofRecord {
                    operation: cancelled_proof.operation.clone(),
                    issuer_node_id: cancelled_proof.issuer_node_id,
                    target_node_id: cancelled_proof.node_id,
                    generation: cancelled_proof.generation,
                    csr_sha256: cancelled_proof.csr_sha256.clone(),
                    address: cancelled_proof.address.clone(),
                    expires_at_unix: cancelled_proof.expires_at_unix,
                    recorded_at_unix: cancelled_proof.issued_at_unix,
                },
            )
            .await
            .unwrap();
        bad_auth_req.proof = cancelled_proof;
        assert_ne!(
            voter_conn
                .post_json_checked(
                    "/raft/admit_authorize",
                    &bad_auth_req,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // 4. Explicitly authorized issuer (node 3) with valid bound proof succeeds once;
        // identical pre-completion retry is idempotent, while divergent parameters fail cleanly.
        let r_auth = voter_conn
            .post_json_checked(
                "/raft/admit_authorize",
                &auth_req,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(r_auth.status(), StatusCode::OK);
        assert!(node1
            .has_admission_proof_record(&auth_req.proof.nonce)
            .await
            .unwrap());
        let r_auth_retry = voter_conn
            .post_json_checked(
                "/raft/admit_authorize",
                &auth_req,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(
            r_auth_retry.status(),
            StatusCode::OK,
            "identical admit_authorize retry in authorized phase must be idempotent"
        );
        let mut divergent_auth_req = auth_req.clone();
        divergent_auth_req.address = mtls_reserve_loopback_addr().to_string();
        assert_ne!(
            voter_conn
                .post_json_checked(
                    "/raft/admit_authorize",
                    &divergent_auth_req,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK,
            "divergent parameters reusing proof nonce must fail"
        );

        // 5. Forged leaf signed by an unrelated CA is rejected (403 FORBIDDEN).
        let forged_cert = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared4.csr_pem,
            4,
            1,
            &addr4.to_string(),
            &prepared4.public_key_sha256,
            &other_ca_pem,
            &other_ca_key_pem,
        )
        .unwrap();
        let complete_proof_forged = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_COMPLETE,
            3,
            4,
            1,
            &prepared4.public_key_sha256,
            &prepared4.csr_pem,
            &addr4.to_string(),
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let forged_req = AdmitCompleteRequest {
            node_id: 4,
            generation: 1,
            address: addr4.to_string(),
            csr_pem: prepared4.csr_pem.clone(),
            approved_fingerprint: prepared4.public_key_sha256.clone(),
            certificate_pem: forged_cert.cert_pem,
            proof: complete_proof_forged,
        };
        let r_forged = voter_conn
            .post_json_checked(
                "/raft/admit_complete",
                &forged_req,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(r_forged.status(), StatusCode::FORBIDDEN);

        // 6. Real CA-signed leaf + valid bound "admit_complete" proof completes admission and records audit.
        let real_cert = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared4.csr_pem,
            4,
            1,
            &addr4.to_string(),
            &prepared4.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let complete_proof_real = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_COMPLETE,
            3,
            4,
            1,
            &prepared4.public_key_sha256,
            &prepared4.csr_pem,
            &addr4.to_string(),
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let real_req = AdmitCompleteRequest {
            node_id: 4,
            generation: 1,
            address: addr4.to_string(),
            csr_pem: prepared4.csr_pem.clone(),
            approved_fingerprint: prepared4.public_key_sha256.clone(),
            certificate_pem: real_cert.cert_pem.clone(),
            proof: complete_proof_real,
        };
        let r_ok = voter_conn
            .post_json_checked(
                "/raft/admit_complete",
                &real_req,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(r_ok.status(), StatusCode::OK);
        let body: AdmitCompleteResponse = r_ok.json().await.unwrap();
        assert_eq!(body.certificate_pem, real_cert.cert_pem);
        assert!(node1.active_node_identity(4).await.unwrap().is_some());
        assert!(!node1.is_node_admission_pending(4).await.unwrap());
        // Replay of BOTH authorize and complete proofs after membership completion must fail without creating any barrier.
        assert_ne!(
            voter_conn
                .post_json_checked(
                    "/raft/admit_authorize",
                    &auth_req,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK,
            "replaying admit_authorize after completion must fail"
        );
        assert_ne!(
            voter_conn
                .post_json_checked(
                    "/raft/admit_complete",
                    &real_req,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK,
            "replaying admit_complete after completion must fail"
        );
        assert!(!node1.is_node_admission_pending(4).await.unwrap());
        let audit = node1.admission_audit_events(Some(4)).await.unwrap();
        assert!(audit
            .iter()
            .any(|e| e.event_type == sparrow_raft::certs::ADMISSION_OP_AUTHORIZE));
        assert!(audit
            .iter()
            .any(|e| e.event_type == sparrow_raft::certs::ADMISSION_OP_COMPLETE));

        // 7. Revoking issuer role immediately blocks voter node 3 again.
        node1.revoke_admission_issuer(3).await.unwrap();
        let addr5 = mtls_reserve_loopback_addr();
        let prepared5 = sparrow_raft::certs::prepare_node_csr(5, &addr5.to_string()).unwrap();
        let auth_req5 = AdmitAuthorizeRequest {
            node_id: 5,
            generation: 1,
            address: addr5.to_string(),
            csr_pem: prepared5.csr_pem.clone(),
            approved_fingerprint: prepared5.public_key_sha256.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                3,
                5,
                1,
                &prepared5.public_key_sha256,
                &prepared5.csr_pem,
                &addr5.to_string(),
                60,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
        };
        assert_eq!(
            voter_conn
                .post_json_checked(
                    "/raft/admit_authorize",
                    &auth_req5,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        assert!(
            !node1.is_node_admission_pending(5).await.unwrap(),
            "rejected admission must never leave an orphaned barrier"
        );

        server3.abort();
        server2.abort();
        server1.abort();
        let _ = tokio::join!(server3, server2, server1);
        let _ = tokio::join!(node3.shutdown(), node2.shutdown(), node1.shutdown());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn admission_removal_interleaving_crash_and_leadership_loss_serialize_safely_over_mtls() {
        let dir = tempfile::tempdir().unwrap();
        let n1_dir = dir.path().join("n1");
        let n2_dir = dir.path().join("n2");
        let n3_dir = dir.path().join("n3");
        for d in [&n1_dir, &n2_dir, &n3_dir] {
            std::fs::create_dir_all(d).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
            }
        }
        let addr1 = mtls_reserve_loopback_addr();
        let addr2 = mtls_reserve_loopback_addr();
        let addr3 = mtls_reserve_loopback_addr();
        let addr4 = mtls_reserve_loopback_addr();
        let addr5 = mtls_reserve_loopback_addr();
        let addr6 = mtls_reserve_loopback_addr();

        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("interleave").unwrap();
        let n1_leaf = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: n1_leaf.cert_pem.as_bytes().to_vec(),
            key: n1_leaf.key_pem.as_bytes().to_vec(),
        };
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1.clone(),
            &n1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let founder_id = node1.active_node_identity(1).await.unwrap().unwrap();
        for d in [&n2_dir, &n3_dir] {
            sparrow_raft::RaftCluster::pin_bootstrap_founder(
                &d.display().to_string(),
                founder_id.generation,
                &founder_id.public_key_sha256,
            )
            .unwrap();
        }
        let state1 = init_cluster_with_vault(
            "interleave",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            None,
        );
        let (ca1, cert1, key1) = (
            ca_pem.clone(),
            n1_leaf.cert_pem.clone(),
            n1_leaf.key_pem.clone(),
        );
        let server1 = tokio::spawn(async move {
            start_mtls_raft_listener(state1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr1).await;

        let p2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let p3 = sparrow_raft::certs::prepare_node_csr(3, &addr3.to_string()).unwrap();
        let c2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &p2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let c3 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p3.csr_pem,
            3,
            1,
            &addr3.to_string(),
            &p3.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        for (nid, fp, cert, addr) in [
            (2u64, &p2.public_key_sha256, &c2.cert_pem, &addr2),
            (3u64, &p3.public_key_sha256, &c3.cert_pem, &addr3),
        ] {
            let auth_p = sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                1,
                nid,
                1,
                fp,
                if nid == 2 { &p2.csr_pem } else { &p3.csr_pem },
                &addr.to_string(),
                60,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap();
            let comp_p = sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_COMPLETE,
                1,
                nid,
                1,
                fp,
                if nid == 2 { &p2.csr_pem } else { &p3.csr_pem },
                &addr.to_string(),
                60,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap();
            authorize_admission_on_leader(
                &node1,
                &ca_pem,
                1,
                &AdmitAuthorizeRequest {
                    node_id: nid,
                    generation: 1,
                    address: addr.to_string(),
                    csr_pem: if nid == 2 {
                        p2.csr_pem.clone()
                    } else {
                        p3.csr_pem.clone()
                    },
                    approved_fingerprint: fp.clone(),
                    proof: auth_p,
                },
            )
            .await
            .unwrap();
            complete_admission_on_leader(
                &node1,
                &ca_pem,
                1,
                &AdmitCompleteRequest {
                    node_id: nid,
                    generation: 1,
                    address: addr.to_string(),
                    csr_pem: if nid == 2 {
                        p2.csr_pem.clone()
                    } else {
                        p3.csr_pem.clone()
                    },
                    approved_fingerprint: fp.clone(),
                    certificate_pem: cert.clone(),
                    proof: comp_p,
                },
            )
            .await
            .unwrap();
        }
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c2.cert_pem.as_bytes().to_vec(),
            key: p2.private_key_pem.as_bytes().to_vec(),
        };
        let tls3 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c3.cert_pem.as_bytes().to_vec(),
            key: p3.private_key_pem.as_bytes().to_vec(),
        };
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2,
            &n2_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        let state2 = init_cluster_with_vault(
            "interleave",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let (ca2, cert2, key2) = (
            ca_pem.clone(),
            c2.cert_pem.clone(),
            p2.private_key_pem.clone(),
        );
        let server2 = tokio::spawn(async move {
            start_mtls_raft_listener(state2, &addr2.to_string(), &ca2, &cert2, &key2)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr2).await;
        let node3 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            3,
            &addr3.to_string(),
            tls3,
            &n3_dir.display().to_string(),
        ));
        node3.start_joiner().await.unwrap();
        let state3 = init_cluster_with_vault(
            "interleave",
            "node-3",
            &addr3.to_string(),
            Some(Arc::clone(&node3)),
            None,
            None,
            None,
        );
        let (ca3, cert3, key3) = (
            ca_pem.clone(),
            c3.cert_pem.clone(),
            p3.private_key_pem.clone(),
        );
        let server3 = tokio::spawn(async move {
            start_mtls_raft_listener(state3, &addr3.to_string(), &ca3, &cert3, &key3)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr3).await;
        node1.promote_learner(&[2]).await.unwrap();
        node1.promote_learner(&[3]).await.unwrap();

        // A. Interleave removal RIGHT AFTER activation and BEFORE add_admitted_learner on node 4.
        let p4 = sparrow_raft::certs::prepare_node_csr(4, &addr4.to_string()).unwrap();
        let c4 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p4.csr_pem,
            4,
            1,
            &addr4.to_string(),
            &p4.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        authorize_admission_on_leader(
            &node1,
            &ca_pem,
            1,
            &AdmitAuthorizeRequest {
                node_id: 4,
                generation: 1,
                address: addr4.to_string(),
                csr_pem: p4.csr_pem.clone(),
                approved_fingerprint: p4.public_key_sha256.clone(),
                proof: sparrow_raft::certs::sign_admission_approval_proof(
                    sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                    1,
                    4,
                    1,
                    &p4.public_key_sha256,
                    &p4.csr_pem,
                    &addr4.to_string(),
                    60,
                    &ca_pem,
                    &ca_key_pem,
                )
                .unwrap(),
            },
        )
        .await
        .unwrap();
        let complete4 = AdmitCompleteRequest {
            node_id: 4,
            generation: 1,
            address: addr4.to_string(),
            csr_pem: p4.csr_pem.clone(),
            approved_fingerprint: p4.public_key_sha256.clone(),
            certificate_pem: c4.cert_pem.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_COMPLETE,
                1,
                4,
                1,
                &p4.public_key_sha256,
                &p4.csr_pem,
                &addr4.to_string(),
                60,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
        };
        let entered_act = Arc::new(tokio::sync::Notify::new());
        let release_act = Arc::new(tokio::sync::Notify::new());
        let entered_c = Arc::clone(&entered_act);
        let release_c = Arc::clone(&release_act);
        let n1_admit = Arc::clone(&node1);
        let ca_admit = ca_pem.clone();
        let admit_task = tokio::spawn(async move {
            complete_admission_on_leader_with_hook(
                &n1_admit,
                &ca_admit,
                1,
                &complete4,
                move |stage| {
                    let entered_c = Arc::clone(&entered_c);
                    let release_c = Arc::clone(&release_c);
                    async move {
                        if stage == AdmissionStage::AfterActivate {
                            entered_c.notify_one();
                            release_c.notified().await;
                        }
                    }
                },
            )
            .await
        });
        entered_act.notified().await;
        assert!(node1.is_node_admission_pending(4).await.unwrap());
        assert_eq!(
            node1.active_node_identity(4).await.unwrap().unwrap().state,
            "active"
        );
        // Concurrent remove_node(4) MUST fail deterministically while admission holds barrier!
        assert!(node1.remove_node(4).await.is_err());
        assert_eq!(
            node1.active_node_identity(4).await.unwrap().unwrap().state,
            "active"
        );
        assert!(!node1.known_node_ids().await.contains(&4));

        // Release admission: node 4 enters membership AND admission barrier clears cleanly.
        release_act.notify_one();
        admit_task.await.unwrap().unwrap();
        assert!(node1.known_node_ids().await.contains(&4));
        assert!(!node1.is_node_admission_pending(4).await.unwrap());
        // Now subsequent removal works cleanly.
        node1.remove_node(4).await.unwrap();
        assert!(!node1.known_node_ids().await.contains(&4));
        assert_eq!(
            node1
                .node_identity_state(4, 1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "revoked"
        );

        // B. Leadership loss / crash mid-admission on node 5 (after ACTIVATE, before add_learner).
        let p5 = sparrow_raft::certs::prepare_node_csr(5, &addr5.to_string()).unwrap();
        let c5 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p5.csr_pem,
            5,
            1,
            &addr5.to_string(),
            &p5.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        authorize_admission_on_leader(
            &node1,
            &ca_pem,
            1,
            &AdmitAuthorizeRequest {
                node_id: 5,
                generation: 1,
                address: addr5.to_string(),
                csr_pem: p5.csr_pem.clone(),
                approved_fingerprint: p5.public_key_sha256.clone(),
                proof: sparrow_raft::certs::sign_admission_approval_proof(
                    sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                    1,
                    5,
                    1,
                    &p5.public_key_sha256,
                    &p5.csr_pem,
                    &addr5.to_string(),
                    60,
                    &ca_pem,
                    &ca_key_pem,
                )
                .unwrap(),
            },
        )
        .await
        .unwrap();
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_certificate_request(
                        5,
                        1,
                        &p5.public_key_sha256,
                        &c5.cert_pem
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        5,
                        sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &p5.public_key_sha256
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );

        // Also start node 6 stalling at authorize/barrier to test abort_stalled_admission after failover.
        let p6 = sparrow_raft::certs::prepare_node_csr(6, &addr6.to_string()).unwrap();
        authorize_admission_on_leader(
            &node1,
            &ca_pem,
            1,
            &AdmitAuthorizeRequest {
                node_id: 6,
                generation: 1,
                address: addr6.to_string(),
                csr_pem: p6.csr_pem.clone(),
                approved_fingerprint: p6.public_key_sha256.clone(),
                proof: sparrow_raft::certs::sign_admission_approval_proof(
                    sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                    1,
                    6,
                    1,
                    &p6.public_key_sha256,
                    &p6.csr_pem,
                    &addr6.to_string(),
                    60,
                    &ca_pem,
                    &ca_key_pem,
                )
                .unwrap(),
            },
        )
        .await
        .unwrap();

        // Wait for node 2 to replicate all committed entries, then shut down leader node 1!
        let idx = node1.last_applied_log_index().await.unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !node2
            .last_applied_log_index()
            .await
            .is_some_and(|i| i >= idx)
        {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        server1.abort();
        let _ = server1.await;
        node1.shutdown().await.unwrap();

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let new_leader = loop {
            if let Some(l) = node2.current_leader().await.filter(|l| *l == 2 || *l == 3) {
                if node3.current_leader().await == Some(l) {
                    break l;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "new quorum did not elect leader"
            );
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        };
        let leader_cluster = if new_leader == 2 {
            Arc::clone(&node2)
        } else {
            Arc::clone(&node3)
        };

        // New leader preserves replicated admission barriers across failover!
        assert!(leader_cluster.is_node_admission_pending(5).await.unwrap());
        assert!(
            leader_cluster.remove_node(5).await.is_err(),
            "new leader must still serialize removal behind pending admission"
        );

        // Recover node 5 on the new leader using complete_admission_on_leader -> adds learner 5 & clears barrier.
        complete_admission_on_leader(
            &leader_cluster,
            &ca_pem,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            &AdmitCompleteRequest {
                node_id: 5,
                generation: 1,
                address: addr5.to_string(),
                csr_pem: p5.csr_pem.clone(),
                approved_fingerprint: p5.public_key_sha256.clone(),
                certificate_pem: c5.cert_pem,
                proof: sparrow_raft::certs::sign_admission_approval_proof(
                    sparrow_raft::certs::ADMISSION_OP_COMPLETE,
                    sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
                    5,
                    1,
                    &p5.public_key_sha256,
                    &p5.csr_pem,
                    &addr5.to_string(),
                    60,
                    &ca_pem,
                    &ca_key_pem,
                )
                .unwrap(),
            },
        )
        .await
        .unwrap();
        assert!(leader_cluster.known_node_ids().await.contains(&5));
        assert!(!leader_cluster.is_node_admission_pending(5).await.unwrap());

        // Stalled admission on node 6 can be explicitly aborted/tombstoned to unblock removal/replacement.
        assert!(leader_cluster.remove_node(6).await.is_err());
        leader_cluster
            .abort_stalled_admission(6, 1, &addr6.to_string())
            .await
            .unwrap();
        assert!(!leader_cluster.is_node_admission_pending(6).await.unwrap());
        assert_eq!(
            leader_cluster
                .node_identity_state(6, 1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "revoked"
        );
        leader_cluster.remove_node(6).await.unwrap();

        server3.abort();
        server2.abort();
        let _ = tokio::join!(server3, server2);
        let _ = tokio::join!(node3.shutdown(), node2.shutdown());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn leader_pin_survives_older_snapshot_fragmented_batches_and_restart_over_mtls() {
        use openraft::raft::AppendEntriesRequest;
        use openraft::type_config::alias::{EntryOf, LogIdOf, VoteOf};
        let dir = tempfile::tempdir().unwrap();
        let n1_dir = dir.path().join("n1");
        let n2_dir = dir.path().join("n2");
        let n4_dir = dir.path().join("n4");
        for d in [&n1_dir, &n2_dir, &n4_dir] {
            std::fs::create_dir_all(d).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
            }
        }
        let addr1 = mtls_reserve_loopback_addr();
        let addr2 = mtls_reserve_loopback_addr();
        let addr4 = mtls_reserve_loopback_addr();

        let (ca_pem, ca_key_pem, ca_cert, ca_key) = sparrow_raft::generate_ca("frag-pin").unwrap();
        let n1_leaf = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: n1_leaf.cert_pem.as_bytes().to_vec(),
            key: n1_leaf.key_pem.as_bytes().to_vec(),
        };
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1,
            &n1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();

        // Build an older Raft snapshot @ current index BEFORE node 2 is ever admitted/activated!
        let older_snapshot = node1.build_snapshot_for_test().await.unwrap();
        let old_last_idx = older_snapshot.meta.last_log_id.unwrap().index;

        // Now admit node 2 and node 4 identities, plus prepare TLS credentials.
        let p2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let c2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &p2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let p4 = sparrow_raft::certs::prepare_node_csr(4, &addr4.to_string()).unwrap();
        let c4 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p4.csr_pem,
            4,
            1,
            &addr4.to_string(),
            &p4.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();

        // Pin leader node 2 (gen 1, fp2) on joining node 4 BEFORE node 4 receives any Raft state.
        sparrow_raft::RaftCluster::pin_bootstrap_leader(
            &n4_dir.display().to_string(),
            2,
            1,
            &p2.public_key_sha256,
        )
        .unwrap();

        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c2.cert_pem.as_bytes().to_vec(),
            key: p2.private_key_pem.as_bytes().to_vec(),
        };
        let tls4 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c4.cert_pem.as_bytes().to_vec(),
            key: p4.private_key_pem.as_bytes().to_vec(),
        };
        let node4 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            4,
            &addr4.to_string(),
            tls4.clone(),
            &n4_dir.display().to_string(),
        ));
        node4.start_joiner().await.unwrap();
        let state4 = init_cluster_with_vault(
            "frag-pin",
            "node-4",
            &addr4.to_string(),
            Some(Arc::clone(&node4)),
            None,
            None,
            None,
        );
        let (ca4, cert4, key4) = (
            ca_pem.clone(),
            c4.cert_pem.clone(),
            p4.private_key_pem.clone(),
        );
        let server4 = tokio::spawn(async move {
            start_mtls_raft_listener(state4, &addr4.to_string(), &ca4, &cert4, &key4)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr4).await;

        let leader2_vote: VoteOf<sparrow_raft::storage::TypeConfig> =
            openraft::Vote::new_committed(2, 2);
        let leader2_lid = *leader2_vote.leader_id();
        let n4_id =
            sparrow_raft::certs::tls_node_identity_from_pem(c4.cert_pem.as_bytes()).unwrap();
        let client_from_2 =
            sparrow_raft::NetworkConnection::new_tls(&addr4.to_string(), n4_id.clone(), &tls2)
                .unwrap()
                .reqwest_client();

        // 1. Send OLDER snapshot (created BEFORE node 2 existed!) over real mTLS -> 200 OK.
        let snap_bytes = older_snapshot.snapshot.into_inner();
        let wire_snap = sparrow_raft::rpc_types::SnapshotWire {
            vote: leader2_vote.clone(),
            meta: older_snapshot.meta.clone(),
            data: snap_bytes.clone(),
        };
        assert_eq!(
            post_mtls_rpc_bytes(
                &client_from_2,
                addr4,
                "/raft/snapshot",
                bincode::serialize(&wire_snap).unwrap()
            )
            .await,
            StatusCode::OK,
            "older snapshot prior to pinned leader identity must install cleanly over mTLS"
        );

        // 2. Restart node 4 right after older snapshot and verify leader pin is STILL preserved!
        server4.abort();
        let _ = server4.await;
        node4.shutdown().await.unwrap();

        let node4_r = Arc::new(sparrow_raft::RaftCluster::with_tls(
            4,
            &addr4.to_string(),
            tls4.clone(),
            &n4_dir.display().to_string(),
        ));
        node4_r.start_joiner().await.unwrap();
        assert!(
            node4_r
                .identity_store_for_test()
                .await
                .unwrap()
                .is_leader_bootstrap_pin_allowed(Some(&sparrow_raft::certs::TlsNodeIdentity {
                    node_id: 2,
                    generation: 1,
                    public_key_sha256: p2.public_key_sha256.clone(),
                }))
                .unwrap(),
            "leader pin must remain preserved across older-snapshot install + restart"
        );
        let state4_r = init_cluster_with_vault(
            "frag-pin",
            "node-4",
            &addr4.to_string(),
            Some(Arc::clone(&node4_r)),
            None,
            None,
            None,
        );
        let (ca4_r, cert4_r, key4_r) = (
            ca_pem.clone(),
            c4.cert_pem.clone(),
            p4.private_key_pem.clone(),
        );
        let server4_r = tokio::spawn(async move {
            start_mtls_raft_listener(state4_r, &addr4.to_string(), &ca4_r, &cert4_r, &key4_r)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr4).await;

        // 3. Deliver fragmented AppendEntries batches over real mTLS:
        //    Batch A: non-identity write (node 2 still has no identity).
        let idx1 = old_last_idx + 1;
        let e1 = EntryOf::<sparrow_raft::storage::TypeConfig> {
            log_id: LogIdOf::<sparrow_raft::storage::TypeConfig>::new(leader2_lid, idx1),
            payload: openraft::EntryPayload::Normal(sparrow_raft::types::RaftRequest {
                service_id: "svc-pre-leader2".into(),
                operation: "delete_overlay_peer".into(),
                payload: Vec::new(),
            }),
        };
        let batch_a = AppendEntriesRequest::<sparrow_raft::storage::TypeConfig> {
            vote: leader2_vote.clone(),
            prev_log_id: older_snapshot.meta.last_log_id,
            entries: vec![e1.clone()],
            leader_commit: Some(e1.log_id),
        };
        assert_eq!(
            post_mtls_rpc_bytes(
                &client_from_2,
                addr4,
                "/raft/append_entries",
                bincode::serialize(&batch_a).unwrap()
            )
            .await,
            StatusCode::OK
        );

        //    Batch B: AUTHORIZE node 2 + promote node 2 voter membership (pin STILL open until ACTIVATED; wrong key/gen rejected).
        let idx2 = idx1 + 1;
        let e2 = EntryOf::<sparrow_raft::storage::TypeConfig> {
            log_id: LogIdOf::<sparrow_raft::storage::TypeConfig>::new(leader2_lid, idx2),
            payload: openraft::EntryPayload::Normal(
                sparrow_raft::storage::node_identity_request(
                    2,
                    sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                    1,
                    &p2.public_key_sha256,
                )
                .unwrap(),
            ),
        };
        let idx2_mem = idx2 + 1;
        let e2_mem = EntryOf::<sparrow_raft::storage::TypeConfig> {
            log_id: LogIdOf::<sparrow_raft::storage::TypeConfig>::new(leader2_lid, idx2_mem),
            payload: openraft::EntryPayload::Membership(openraft::Membership::new_with_defaults(
                vec![std::collections::BTreeSet::from([1, 2])],
                [],
            )),
        };
        let batch_b = AppendEntriesRequest::<sparrow_raft::storage::TypeConfig> {
            vote: leader2_vote.clone(),
            prev_log_id: Some(e1.log_id),
            entries: vec![e2.clone(), e2_mem.clone()],
            leader_commit: Some(e2_mem.log_id),
        };
        assert_eq!(
            post_mtls_rpc_bytes(
                &client_from_2,
                addr4,
                "/raft/append_entries",
                bincode::serialize(&batch_b).unwrap()
            )
            .await,
            StatusCode::OK
        );

        // Wrong operational key claiming node-2 MUST be rejected (403) during fragmented bootstrap!
        let fake2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let fake2_cert = sparrow_raft::certs::issue_node_certificate_from_csr(
            &fake2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &fake2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let fake2_tls = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: fake2_cert.cert_pem.as_bytes().to_vec(),
            key: fake2.private_key_pem.as_bytes().to_vec(),
        };
        let fake2_client =
            sparrow_raft::NetworkConnection::new_tls(&addr4.to_string(), n4_id, &fake2_tls)
                .unwrap()
                .reqwest_client();
        assert_eq!(
            post_mtls_rpc_bytes(
                &fake2_client,
                addr4,
                "/raft/append_entries",
                bincode::serialize(&batch_b).unwrap()
            )
            .await,
            StatusCode::FORBIDDEN
        );

        //    Batch C: ACTIVATE node 2 -> pin closes permanently and replicated identity takes over.
        let idx3 = idx2_mem + 1;
        let e3 = EntryOf::<sparrow_raft::storage::TypeConfig> {
            log_id: LogIdOf::<sparrow_raft::storage::TypeConfig>::new(leader2_lid, idx3),
            payload: openraft::EntryPayload::Normal(
                sparrow_raft::storage::node_identity_request(
                    2,
                    sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                    1,
                    &p2.public_key_sha256,
                )
                .unwrap(),
            ),
        };
        let batch_c = AppendEntriesRequest::<sparrow_raft::storage::TypeConfig> {
            vote: leader2_vote.clone(),
            prev_log_id: Some(e2_mem.log_id),
            entries: vec![e3.clone()],
            leader_commit: Some(e3.log_id),
        };
        assert_eq!(
            post_mtls_rpc_bytes(
                &client_from_2,
                addr4,
                "/raft/append_entries",
                bincode::serialize(&batch_c).unwrap()
            )
            .await,
            StatusCode::OK
        );
        let apply_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while node4_r.active_node_identity(2).await.unwrap().is_none() {
            assert!(
                tokio::time::Instant::now() < apply_deadline,
                "leader activation was not applied"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            !node4_r
                .identity_store_for_test()
                .await
                .unwrap()
                .is_leader_bootstrap_pin_allowed(Some(&sparrow_raft::certs::TlsNodeIdentity {
                    node_id: 2,
                    generation: 1,
                    public_key_sha256: p2.public_key_sha256.clone(),
                }))
                .unwrap(),
            "leader pin must close once leader 2 identity becomes active"
        );

        //    Batch D: Revoke/tombstone node 2 -> leader 2 mTLS access immediately closes with 403 FORBIDDEN!
        let idx4 = idx3 + 1;
        let e4 = EntryOf::<sparrow_raft::storage::TypeConfig> {
            log_id: LogIdOf::<sparrow_raft::storage::TypeConfig>::new(leader2_lid, idx4),
            payload: openraft::EntryPayload::Normal(
                sparrow_raft::storage::node_identity_request(
                    2,
                    sparrow_raft::storage::REVOKE_NODE_IDENTITY_OPERATION,
                    1,
                    &p2.public_key_sha256,
                )
                .unwrap(),
            ),
        };
        let batch_d = AppendEntriesRequest::<sparrow_raft::storage::TypeConfig> {
            vote: leader2_vote.clone(),
            prev_log_id: Some(e3.log_id),
            entries: vec![e4.clone()],
            leader_commit: Some(e4.log_id),
        };
        assert_eq!(
            post_mtls_rpc_bytes(
                &client_from_2,
                addr4,
                "/raft/append_entries",
                bincode::serialize(&batch_d).unwrap()
            )
            .await,
            StatusCode::OK
        );
        let heartbeat = AppendEntriesRequest::<sparrow_raft::storage::TypeConfig> {
            vote: leader2_vote,
            prev_log_id: Some(e4.log_id),
            entries: Vec::new(),
            leader_commit: Some(e4.log_id),
        };
        assert_eq!(
            post_mtls_rpc_bytes(
                &client_from_2,
                addr4,
                "/raft/append_entries",
                bincode::serialize(&heartbeat).unwrap()
            )
            .await,
            StatusCode::FORBIDDEN,
            "tombstoned leader 2 must never authenticate via bootstrap pin"
        );

        server4_r.abort();
        let _ = server4_r.await;
        let _ = tokio::join!(node4_r.shutdown(), node1.shutdown());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn atomic_admission_concurrent_emitter_revocation_rotation_and_already_member_replay() {
        let dir = tempfile::tempdir().unwrap();
        let (n1_dir, n2_dir, n3_dir) = (
            dir.path().join("n1"),
            dir.path().join("n2"),
            dir.path().join("n3"),
        );
        let (addr1, addr2, addr3, addr4) = (
            mtls_reserve_loopback_addr(),
            mtls_reserve_loopback_addr(),
            mtls_reserve_loopback_addr(),
            mtls_reserve_loopback_addr(),
        );
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-atomic-fencing").unwrap();
        let n1_leaf = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: n1_leaf.cert_pem.as_bytes().to_vec(),
            key: n1_leaf.key_pem.as_bytes().to_vec(),
        };
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1.clone(),
            &n1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let s1 = init_cluster_with_vault(
            "fence-test",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            None,
        );
        let (ca1, cert1, key1) = (
            ca_pem.clone(),
            n1_leaf.cert_pem.clone(),
            n1_leaf.key_pem.clone(),
        );
        let h1 = tokio::spawn(async move {
            start_mtls_raft_listener(s1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr1).await;
        let founder_id = node1.active_node_identity(1).await.unwrap().unwrap();

        let p2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let c2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &p2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c2.cert_pem.as_bytes().to_vec(),
            key: p2.private_key_pem.as_bytes().to_vec(),
        };
        let p3 = sparrow_raft::certs::prepare_node_csr(3, &addr3.to_string()).unwrap();
        let c3 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p3.csr_pem,
            3,
            1,
            &addr3.to_string(),
            &p3.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let tls3 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c3.cert_pem.as_bytes().to_vec(),
            key: p3.private_key_pem.as_bytes().to_vec(),
        };

        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &n2_dir.display().to_string(),
            founder_id.generation,
            &founder_id.public_key_sha256,
        )
        .unwrap();
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &n3_dir.display().to_string(),
            founder_id.generation,
            &founder_id.public_key_sha256,
        )
        .unwrap();
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            &n2_dir.display().to_string(),
        ));
        let node3 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            3,
            &addr3.to_string(),
            tls3.clone(),
            &n3_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        node3.start_joiner().await.unwrap();
        let s2 = init_cluster_with_vault(
            "fence-test",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let s3 = init_cluster_with_vault(
            "fence-test",
            "node-3",
            &addr3.to_string(),
            Some(Arc::clone(&node3)),
            None,
            None,
            None,
        );
        let (ca2, cert2, key2) = (
            ca_pem.clone(),
            c2.cert_pem.clone(),
            p2.private_key_pem.clone(),
        );
        let (ca3, cert3, key3) = (
            ca_pem.clone(),
            c3.cert_pem.clone(),
            p3.private_key_pem.clone(),
        );
        let mut h2 = Some(tokio::spawn(async move {
            start_mtls_raft_listener(s2, &addr2.to_string(), &ca2, &cert2, &key2)
                .await
                .unwrap();
        }));
        let mut h3 = Some(tokio::spawn(async move {
            start_mtls_raft_listener(s3, &addr3.to_string(), &ca3, &cert3, &key3)
                .await
                .unwrap();
        }));
        mtls_wait_for_listener(addr2).await;
        mtls_wait_for_listener(addr3).await;

        for (nid, addr, p, cert) in [
            (2u64, addr2, &p2, &c2.cert_pem),
            (3u64, addr3, &p3, &c3.cert_pem),
        ] {
            authorize_admission_on_leader(
                &node1,
                &ca_pem,
                1,
                &AdmitAuthorizeRequest {
                    node_id: nid,
                    generation: 1,
                    address: addr.to_string(),
                    csr_pem: p.csr_pem.clone(),
                    approved_fingerprint: p.public_key_sha256.clone(),
                    proof: sparrow_raft::certs::sign_admission_approval_proof(
                        sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                        1,
                        nid,
                        1,
                        &p.public_key_sha256,
                        &p.csr_pem,
                        &addr.to_string(),
                        60,
                        &ca_pem,
                        &ca_key_pem,
                    )
                    .unwrap(),
                },
            )
            .await
            .unwrap();
            complete_admission_on_leader(
                &node1,
                &ca_pem,
                1,
                &AdmitCompleteRequest {
                    node_id: nid,
                    generation: 1,
                    address: addr.to_string(),
                    csr_pem: p.csr_pem.clone(),
                    approved_fingerprint: p.public_key_sha256.clone(),
                    certificate_pem: cert.clone(),
                    proof: sparrow_raft::certs::sign_admission_approval_proof(
                        sparrow_raft::certs::ADMISSION_OP_COMPLETE,
                        1,
                        nid,
                        1,
                        &p.public_key_sha256,
                        &p.csr_pem,
                        &addr.to_string(),
                        60,
                        &ca_pem,
                        &ca_key_pem,
                    )
                    .unwrap(),
                },
            )
            .await
            .unwrap();
        }
        node1.promote_learner(&[2]).await.unwrap();
        node1.promote_learner(&[3]).await.unwrap();
        node1.authorize_admission_issuer(2).await.unwrap();
        node1.authorize_admission_issuer(3).await.unwrap();

        let p4 = sparrow_raft::certs::prepare_node_csr(4, &addr4.to_string()).unwrap();
        let c4 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p4.csr_pem,
            4,
            1,
            &addr4.to_string(),
            &p4.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();

        // 1. Concurrent issuer revocation between proof issuance and Raft apply: blocked atomically with zero barrier.
        let auth3 = AdmitAuthorizeRequest {
            node_id: 4,
            generation: 1,
            address: addr4.to_string(),
            csr_pem: p4.csr_pem.clone(),
            approved_fingerprint: p4.public_key_sha256.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                3,
                4,
                1,
                &p4.public_key_sha256,
                &p4.csr_pem,
                &addr4.to_string(),
                60,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
        };
        node1.revoke_admission_issuer(3).await.unwrap();
        let expected_n1 = sparrow_raft::certs::TlsNodeIdentity {
            node_id: 1,
            generation: founder_id.generation,
            public_key_sha256: founder_id.public_key_sha256.clone(),
        };
        let conn3 = sparrow_raft::NetworkConnection::new_tls(
            &addr1.to_string(),
            expected_n1.clone(),
            &tls3,
        )
        .unwrap();
        assert_eq!(
            conn3
                .post_json_checked(
                    "/raft/admit_authorize",
                    &auth3,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        assert!(!node1.is_node_admission_pending(4).await.unwrap());
        assert_eq!(node1.latest_node_identity(4).await.unwrap(), None);

        // 2. Concurrent emitter key rotation between HTTP verification and SM apply: stale generation 1 fenced at apply time.
        let p2_gen2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let c2_gen2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p2_gen2.csr_pem,
            2,
            2,
            &addr2.to_string(),
            &p2_gen2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        2,
                        &p2_gen2.public_key_sha256
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_certificate_request(
                        2,
                        2,
                        &p2_gen2.public_key_sha256,
                        &c2_gen2.cert_pem
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::REVOKE_NODE_IDENTITY_OPERATION,
                        1,
                        &p2.public_key_sha256
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            node1
                .propose(
                    sparrow_raft::storage::node_identity_request(
                        2,
                        sparrow_raft::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        2,
                        &p2_gen2.public_key_sha256
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        let proof_from_2 = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
            2,
            4,
            1,
            &p4.public_key_sha256,
            &p4.csr_pem,
            &addr4.to_string(),
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let now_u = sparrow_raft::certs::current_unix_timestamp().unwrap();
        let stale_gen1_atomic = sparrow_raft::storage::atomic_admission_request(
            sparrow_raft::storage::ATOMIC_ADMIT_AUTHORIZE_OPERATION,
            &sparrow_raft::storage::AtomicAdmissionCommand {
                proof_nonce: proof_from_2.nonce.clone(),
                issuer_node_id: 2,
                issuer_generation: 1,
                issuer_public_key_sha256: p2.public_key_sha256.clone(),
                target_node_id: 4,
                generation: 1,
                approved_fingerprint: p4.public_key_sha256.clone(),
                csr_sha256: proof_from_2.csr_sha256.clone(),
                address: addr4.to_string(),
                certificate_pem: None,
                expires_at_unix: proof_from_2.expires_at_unix,
                leader_received_at_unix: now_u,
            },
        )
        .unwrap();
        let fenced_resp = node1.propose(stale_gen1_atomic).await.unwrap();
        assert!(
            !fenced_resp.success,
            "stale issuer generation racing before Raft apply must be fenced"
        );
        assert!(!node1.is_node_admission_pending(4).await.unwrap());
        assert_eq!(node1.latest_node_identity(4).await.unwrap(), None);

        // 3. Re-grant issuer 3, admit node 4 into Raft membership, then test replay/cancelled/new proofs while already a member.
        node1.authorize_admission_issuer(3).await.unwrap();
        let auth4 = AdmitAuthorizeRequest {
            node_id: 4,
            generation: 1,
            address: addr4.to_string(),
            csr_pem: p4.csr_pem.clone(),
            approved_fingerprint: p4.public_key_sha256.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                3,
                4,
                1,
                &p4.public_key_sha256,
                &p4.csr_pem,
                &addr4.to_string(),
                60,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
        };
        assert_eq!(
            conn3
                .post_json_checked(
                    "/raft/admit_authorize",
                    &auth4,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let comp4 = AdmitCompleteRequest {
            node_id: 4,
            generation: 1,
            address: addr4.to_string(),
            csr_pem: p4.csr_pem.clone(),
            approved_fingerprint: p4.public_key_sha256.clone(),
            certificate_pem: c4.cert_pem.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_COMPLETE,
                3,
                4,
                1,
                &p4.public_key_sha256,
                &p4.csr_pem,
                &addr4.to_string(),
                60,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
        };
        assert_eq!(
            conn3
                .post_json_checked(
                    "/raft/admit_complete",
                    &comp4,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert!(node1.known_node_ids().await.contains(&4));
        assert!(!node1.is_node_admission_pending(4).await.unwrap());

        // 4. Replay authorize proof, replay complete proof, pre-cancelled proof, and fresh complete proof on already-member 4:
        // ALL fail deterministically AND never leave an orphaned barrier that blocks remove_node(4)!
        assert_ne!(
            conn3
                .post_json_checked(
                    "/raft/admit_authorize",
                    &auth4,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_ne!(
            conn3
                .post_json_checked(
                    "/raft/admit_complete",
                    &comp4,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let revoked_proof = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
            3,
            4,
            1,
            &p4.public_key_sha256,
            &p4.csr_pem,
            &addr4.to_string(),
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        node1
            .revoke_admission_proof(
                &revoked_proof.nonce,
                &sparrow_raft::storage::AdmissionProofRecord {
                    operation: revoked_proof.operation.clone(),
                    issuer_node_id: revoked_proof.issuer_node_id,
                    target_node_id: revoked_proof.node_id,
                    generation: revoked_proof.generation,
                    csr_sha256: revoked_proof.csr_sha256.clone(),
                    address: revoked_proof.address.clone(),
                    expires_at_unix: revoked_proof.expires_at_unix,
                    recorded_at_unix: now_u,
                },
            )
            .await
            .unwrap();
        let revoked_req = AdmitAuthorizeRequest {
            proof: revoked_proof,
            ..auth4.clone()
        };
        assert_ne!(
            conn3
                .post_json_checked(
                    "/raft/admit_authorize",
                    &revoked_req,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let fresh_comp_for_member = AdmitCompleteRequest {
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_COMPLETE,
                3,
                4,
                1,
                &p4.public_key_sha256,
                &p4.csr_pem,
                &addr4.to_string(),
                60,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
            ..comp4.clone()
        };
        assert_ne!(
            conn3
                .post_json_checked(
                    "/raft/admit_complete",
                    &fresh_comp_for_member,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert!(
            !node1.is_node_admission_pending(4).await.unwrap(),
            "already-member replays must leave zero barrier"
        );

        node1.remove_node(4).await.unwrap();
        assert!(!node1.known_node_ids().await.contains(&4));

        if let Some(h) = h3.take() {
            h.abort();
            let _ = h.await;
        }
        if let Some(h) = h2.take() {
            h.abort();
            let _ = h.await;
        }
        h1.abort();
        let _ = h1.await;
        let _ = tokio::join!(node3.shutdown(), node2.shutdown(), node1.shutdown());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn atomic_admission_failover_idempotent_retry_divergent_params_and_abort() {
        let dir = tempfile::tempdir().unwrap();
        let (n1_dir, n2_dir, n3_dir) = (
            dir.path().join("n1"),
            dir.path().join("n2"),
            dir.path().join("n3"),
        );
        let (addr1, addr2, addr3, addr4, addr5, addr6) = (
            mtls_reserve_loopback_addr(),
            mtls_reserve_loopback_addr(),
            mtls_reserve_loopback_addr(),
            mtls_reserve_loopback_addr(),
            mtls_reserve_loopback_addr(),
            mtls_reserve_loopback_addr(),
        );
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-atomic-retry").unwrap();
        let n1_leaf = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: n1_leaf.cert_pem.as_bytes().to_vec(),
            key: n1_leaf.key_pem.as_bytes().to_vec(),
        };
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1.clone(),
            &n1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let s1 = init_cluster_with_vault(
            "retry-test",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            None,
        );
        let (ca1, cert1, key1) = (
            ca_pem.clone(),
            n1_leaf.cert_pem.clone(),
            n1_leaf.key_pem.clone(),
        );
        let h1 = tokio::spawn(async move {
            start_mtls_raft_listener(s1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr1).await;
        let founder_id = node1.active_node_identity(1).await.unwrap().unwrap();

        let p2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let c2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &p2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c2.cert_pem.as_bytes().to_vec(),
            key: p2.private_key_pem.as_bytes().to_vec(),
        };
        let p3 = sparrow_raft::certs::prepare_node_csr(3, &addr3.to_string()).unwrap();
        let c3 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p3.csr_pem,
            3,
            1,
            &addr3.to_string(),
            &p3.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let tls3 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c3.cert_pem.as_bytes().to_vec(),
            key: p3.private_key_pem.as_bytes().to_vec(),
        };

        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &n2_dir.display().to_string(),
            founder_id.generation,
            &founder_id.public_key_sha256,
        )
        .unwrap();
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &n3_dir.display().to_string(),
            founder_id.generation,
            &founder_id.public_key_sha256,
        )
        .unwrap();
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            &n2_dir.display().to_string(),
        ));
        let node3 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            3,
            &addr3.to_string(),
            tls3.clone(),
            &n3_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        node3.start_joiner().await.unwrap();
        let s2 = init_cluster_with_vault(
            "retry-test",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let s3 = init_cluster_with_vault(
            "retry-test",
            "node-3",
            &addr3.to_string(),
            Some(Arc::clone(&node3)),
            None,
            None,
            None,
        );
        let (ca2, cert2, key2) = (
            ca_pem.clone(),
            c2.cert_pem.clone(),
            p2.private_key_pem.clone(),
        );
        let (ca3, cert3, key3) = (
            ca_pem.clone(),
            c3.cert_pem.clone(),
            p3.private_key_pem.clone(),
        );
        let mut h2 = Some(tokio::spawn(async move {
            start_mtls_raft_listener(s2, &addr2.to_string(), &ca2, &cert2, &key2)
                .await
                .unwrap();
        }));
        let mut h3 = Some(tokio::spawn(async move {
            start_mtls_raft_listener(s3, &addr3.to_string(), &ca3, &cert3, &key3)
                .await
                .unwrap();
        }));
        mtls_wait_for_listener(addr2).await;
        mtls_wait_for_listener(addr3).await;

        for (nid, addr, p, cert) in [
            (2u64, addr2, &p2, &c2.cert_pem),
            (3u64, addr3, &p3, &c3.cert_pem),
        ] {
            authorize_admission_on_leader(
                &node1,
                &ca_pem,
                1,
                &AdmitAuthorizeRequest {
                    node_id: nid,
                    generation: 1,
                    address: addr.to_string(),
                    csr_pem: p.csr_pem.clone(),
                    approved_fingerprint: p.public_key_sha256.clone(),
                    proof: sparrow_raft::certs::sign_admission_approval_proof(
                        sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                        1,
                        nid,
                        1,
                        &p.public_key_sha256,
                        &p.csr_pem,
                        &addr.to_string(),
                        60,
                        &ca_pem,
                        &ca_key_pem,
                    )
                    .unwrap(),
                },
            )
            .await
            .unwrap();
            complete_admission_on_leader(
                &node1,
                &ca_pem,
                1,
                &AdmitCompleteRequest {
                    node_id: nid,
                    generation: 1,
                    address: addr.to_string(),
                    csr_pem: p.csr_pem.clone(),
                    approved_fingerprint: p.public_key_sha256.clone(),
                    certificate_pem: cert.clone(),
                    proof: sparrow_raft::certs::sign_admission_approval_proof(
                        sparrow_raft::certs::ADMISSION_OP_COMPLETE,
                        1,
                        nid,
                        1,
                        &p.public_key_sha256,
                        &p.csr_pem,
                        &addr.to_string(),
                        60,
                        &ca_pem,
                        &ca_key_pem,
                    )
                    .unwrap(),
                },
            )
            .await
            .unwrap();
        }
        node1.promote_learner(&[2]).await.unwrap();
        node1.promote_learner(&[3]).await.unwrap();

        let p4 = sparrow_raft::certs::prepare_node_csr(4, &addr4.to_string()).unwrap();
        let c4 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p4.csr_pem,
            4,
            1,
            &addr4.to_string(),
            &p4.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let auth4 = AdmitAuthorizeRequest {
            node_id: 4,
            generation: 1,
            address: addr4.to_string(),
            csr_pem: p4.csr_pem.clone(),
            approved_fingerprint: p4.public_key_sha256.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
                4,
                1,
                &p4.public_key_sha256,
                &p4.csr_pem,
                &addr4.to_string(),
                120,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
        };
        authorize_admission_on_leader(
            &node1,
            &ca_pem,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            &auth4,
        )
        .await
        .unwrap();

        // Failover 1: leader 1 crashes after atomic admit_authorize; {2, 3} elect new leader.
        let idx1 = node1.last_applied_log_index().await.unwrap();
        let d = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !node2
            .last_applied_log_index()
            .await
            .is_some_and(|i| i >= idx1)
            || !node3
                .last_applied_log_index()
                .await
                .is_some_and(|i| i >= idx1)
        {
            assert!(tokio::time::Instant::now() < d);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        h1.abort();
        let _ = h1.await;
        node1.shutdown().await.unwrap();

        let d = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
        let leader_b_id = loop {
            if let Some(l) = node2.current_leader().await.filter(|l| *l == 2 || *l == 3) {
                if node3.current_leader().await == Some(l) {
                    break l;
                }
            }
            assert!(
                tokio::time::Instant::now() < d,
                "quorum {{2,3}} did not elect leader"
            );
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        };
        let leader_b = if leader_b_id == 2 {
            Arc::clone(&node2)
        } else {
            Arc::clone(&node3)
        };

        // Identical retry of authorize after failover succeeds idempotently; divergent address fails.
        let retry_auth4 = authorize_admission_on_leader(
            &leader_b,
            &ca_pem,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            &auth4,
        )
        .await
        .unwrap();
        assert_eq!(retry_auth4.existing_certificate_pem, None);
        let mut div_auth4 = auth4.clone();
        div_auth4.address = addr5.to_string();
        assert!(authorize_admission_on_leader(
            &leader_b,
            &ca_pem,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            &div_auth4
        )
        .await
        .is_err());

        // Bring node 1 back before stopping leader_b right at AfterActivate (after ATOMIC_ADMIT_COMPLETE, before add_learner).
        let node1_r = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1,
            &n1_dir.display().to_string(),
        ));
        node1_r.start_joiner().await.unwrap();
        let s1_r = init_cluster_with_vault(
            "retry-test",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1_r)),
            None,
            None,
            None,
        );
        let (ca1r, cert1r, key1r) = (
            ca_pem.clone(),
            n1_leaf.cert_pem.clone(),
            n1_leaf.key_pem.clone(),
        );
        let h1_r = tokio::spawn(async move {
            start_mtls_raft_listener(s1_r, &addr1.to_string(), &ca1r, &cert1r, &key1r)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr1).await;
        let cur_idx = leader_b.last_applied_log_index().await.unwrap();
        let d = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while !node1_r
            .last_applied_log_index()
            .await
            .is_some_and(|i| i >= cur_idx)
        {
            assert!(tokio::time::Instant::now() < d);
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }

        let comp4 = AdmitCompleteRequest {
            node_id: 4,
            generation: 1,
            address: addr4.to_string(),
            csr_pem: p4.csr_pem.clone(),
            approved_fingerprint: p4.public_key_sha256.clone(),
            certificate_pem: c4.cert_pem.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_COMPLETE,
                sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
                4,
                1,
                &p4.public_key_sha256,
                &p4.csr_pem,
                &addr4.to_string(),
                120,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
        };
        let hit_activate = Arc::new(tokio::sync::Notify::new());
        let hold_activate = Arc::new(tokio::sync::Notify::new());
        let hit_c = Arc::clone(&hit_activate);
        let hold_c = Arc::clone(&hold_activate);
        let lb_clone = Arc::clone(&leader_b);
        let ca_clone = ca_pem.clone();
        let comp4_clone = comp4.clone();
        let paused_comp = tokio::spawn(async move {
            complete_admission_on_leader_with_hook(
                &lb_clone,
                &ca_clone,
                sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
                &comp4_clone,
                move |stage| {
                    let hit_c = Arc::clone(&hit_c);
                    let hold_c = Arc::clone(&hold_c);
                    async move {
                        if stage == AdmissionStage::AfterActivate {
                            hit_c.notify_one();
                            hold_c.notified().await;
                        }
                    }
                },
            )
            .await
        });
        hit_activate.notified().await;
        assert_eq!(
            leader_b
                .admission_proof_record(&comp4.proof.nonce)
                .await
                .unwrap()
                .unwrap()
                .phase,
            "activated"
        );
        assert!(!leader_b.known_node_ids().await.contains(&4));

        // Failover 2: crash leader_b before add_learner; remaining quorum elects leader_c.
        let lb_idx = leader_b.last_applied_log_index().await.unwrap();
        let survivor = if leader_b_id == 2 {
            Arc::clone(&node3)
        } else {
            Arc::clone(&node2)
        };
        let d = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !node1_r
            .last_applied_log_index()
            .await
            .is_some_and(|i| i >= lb_idx)
            || !survivor
                .last_applied_log_index()
                .await
                .is_some_and(|i| i >= lb_idx)
        {
            assert!(tokio::time::Instant::now() < d);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        paused_comp.abort();
        let _ = paused_comp.await;
        if leader_b_id == 2 {
            if let Some(h) = h2.take() {
                h.abort();
                let _ = h.await;
            }
            node2.shutdown().await.unwrap();
        } else {
            if let Some(h) = h3.take() {
                h.abort();
                let _ = h.await;
            }
            node3.shutdown().await.unwrap();
        }

        let survivor_id = survivor.node_id;
        let d = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
        let leader_c_id = loop {
            if let Some(l) = node1_r
                .current_leader()
                .await
                .filter(|l| *l == 1 || *l == survivor_id)
            {
                if survivor.current_leader().await == Some(l) {
                    break l;
                }
            }
            assert!(
                tokio::time::Instant::now() < d,
                "quorum {{1,{survivor_id}}} did not elect leader"
            );
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        };
        let leader_c = if leader_c_id == 1 {
            Arc::clone(&node1_r)
        } else {
            Arc::clone(&survivor)
        };
        assert_eq!(
            leader_c
                .admission_proof_record(&comp4.proof.nonce)
                .await
                .unwrap()
                .unwrap()
                .phase,
            "activated"
        );

        // Retrying same nonce with a different CA-signed cert is rejected.
        let c4_alt = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p4.csr_pem,
            4,
            1,
            &addr4.to_string(),
            &p4.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let mut div_comp4 = comp4.clone();
        div_comp4.certificate_pem = c4_alt.cert_pem;
        assert!(complete_admission_on_leader(
            &leader_c,
            &ca_pem,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            &div_comp4
        )
        .await
        .is_err());

        // Crash Boundary 3 simulation: add_learner committed before COMPLETE_NODE_ADMISSION ran -> identical retry recovers & completes!
        leader_c.add_learner(4, &addr4.to_string()).await.unwrap();
        assert!(!leader_c.is_node_admission_pending(4).await.unwrap());
        assert_eq!(
            leader_c
                .admission_proof_record(&comp4.proof.nonce)
                .await
                .unwrap()
                .unwrap()
                .phase,
            "activated"
        );
        let retried = complete_admission_on_leader(
            &leader_c,
            &ca_pem,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            &comp4,
        )
        .await
        .unwrap();
        assert_eq!(retried.certificate_pem, c4.cert_pem);
        assert_eq!(
            leader_c
                .admission_proof_record(&comp4.proof.nonce)
                .await
                .unwrap()
                .unwrap()
                .phase,
            "completed"
        );

        // Final replay after completion fails.
        assert!(complete_admission_on_leader(
            &leader_c,
            &ca_pem,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            &comp4
        )
        .await
        .is_err());

        // Stalled admission abort + expired proof rejection.
        let p6 = sparrow_raft::certs::prepare_node_csr(6, &addr6.to_string()).unwrap();
        let mut expired_proof = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            6,
            1,
            &p6.public_key_sha256,
            &p6.csr_pem,
            &addr6.to_string(),
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        expired_proof.expires_at_unix = 1;
        assert!(authorize_admission_on_leader(
            &leader_c,
            &ca_pem,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            &AdmitAuthorizeRequest {
                node_id: 6,
                generation: 1,
                address: addr6.to_string(),
                csr_pem: p6.csr_pem.clone(),
                approved_fingerprint: p6.public_key_sha256.clone(),
                proof: expired_proof,
            }
        )
        .await
        .is_err());
        assert!(!leader_c.is_node_admission_pending(6).await.unwrap());

        let auth6 = AdmitAuthorizeRequest {
            node_id: 6,
            generation: 1,
            address: addr6.to_string(),
            csr_pem: p6.csr_pem.clone(),
            approved_fingerprint: p6.public_key_sha256.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
                6,
                1,
                &p6.public_key_sha256,
                &p6.csr_pem,
                &addr6.to_string(),
                120,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
        };
        authorize_admission_on_leader(
            &leader_c,
            &ca_pem,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            &auth6,
        )
        .await
        .unwrap();
        leader_c
            .abort_stalled_admission(6, 1, &addr6.to_string())
            .await
            .unwrap();
        assert!(!leader_c.is_node_admission_pending(6).await.unwrap());
        assert_eq!(
            leader_c
                .admission_proof_record(&auth6.proof.nonce)
                .await
                .unwrap()
                .unwrap()
                .status,
            "revoked"
        );
        assert!(authorize_admission_on_leader(
            &leader_c,
            &ca_pem,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            &auth6
        )
        .await
        .is_err());

        h1_r.abort();
        let _ = h1_r.await;
        if let Some(h) = h3.take() {
            h.abort();
            let _ = h.await;
            node3.shutdown().await.unwrap();
        }
        if let Some(h) = h2.take() {
            h.abort();
            let _ = h.await;
            node2.shutdown().await.unwrap();
        }
        node1_r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn follower_issuer_recovers_completed_admission_over_mtls_across_failover_restart_and_rejects_mismatch(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (n1_dir, n2_dir, n3_dir, n4_dir) = (
            dir.path().join("n1"),
            dir.path().join("n2"),
            dir.path().join("n3"),
            dir.path().join("n4"),
        );
        let (addr1, addr2, addr3, addr4, addr5) = (
            mtls_reserve_loopback_addr(),
            mtls_reserve_loopback_addr(),
            mtls_reserve_loopback_addr(),
            mtls_reserve_loopback_addr(),
            mtls_reserve_loopback_addr(),
        );
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-follower-recover").unwrap();
        let n1_leaf = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: n1_leaf.cert_pem.as_bytes().to_vec(),
            key: n1_leaf.key_pem.as_bytes().to_vec(),
        };
        let node1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1.clone(),
            &n1_dir.display().to_string(),
        ));
        node1.init().await.unwrap();
        let s1 = init_cluster_with_vault(
            "recover-test",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1)),
            None,
            None,
            None,
        );
        let (ca1, cert1, key1) = (
            ca_pem.clone(),
            n1_leaf.cert_pem.clone(),
            n1_leaf.key_pem.clone(),
        );
        let h1 = tokio::spawn(async move {
            start_mtls_raft_listener(s1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr1).await;
        let founder_id = node1.active_node_identity(1).await.unwrap().unwrap();

        let p2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let c2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &p2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c2.cert_pem.as_bytes().to_vec(),
            key: p2.private_key_pem.as_bytes().to_vec(),
        };
        let p3 = sparrow_raft::certs::prepare_node_csr(3, &addr3.to_string()).unwrap();
        let c3 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p3.csr_pem,
            3,
            1,
            &addr3.to_string(),
            &p3.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let tls3 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c3.cert_pem.as_bytes().to_vec(),
            key: p3.private_key_pem.as_bytes().to_vec(),
        };

        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &n2_dir.display().to_string(),
            founder_id.generation,
            &founder_id.public_key_sha256,
        )
        .unwrap();
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            &n3_dir.display().to_string(),
            founder_id.generation,
            &founder_id.public_key_sha256,
        )
        .unwrap();
        let node2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            &n2_dir.display().to_string(),
        ));
        let node3 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            3,
            &addr3.to_string(),
            tls3.clone(),
            &n3_dir.display().to_string(),
        ));
        node2.start_joiner().await.unwrap();
        node3.start_joiner().await.unwrap();
        let s2 = init_cluster_with_vault(
            "recover-test",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&node2)),
            None,
            None,
            None,
        );
        let s3 = init_cluster_with_vault(
            "recover-test",
            "node-3",
            &addr3.to_string(),
            Some(Arc::clone(&node3)),
            None,
            None,
            None,
        );
        let (ca2, cert2, key2) = (
            ca_pem.clone(),
            c2.cert_pem.clone(),
            p2.private_key_pem.clone(),
        );
        let (ca3, cert3, key3) = (
            ca_pem.clone(),
            c3.cert_pem.clone(),
            p3.private_key_pem.clone(),
        );
        let mut h2 = Some(tokio::spawn(async move {
            start_mtls_raft_listener(s2, &addr2.to_string(), &ca2, &cert2, &key2)
                .await
                .unwrap();
        }));
        let mut h3 = Some(tokio::spawn(async move {
            start_mtls_raft_listener(s3, &addr3.to_string(), &ca3, &cert3, &key3)
                .await
                .unwrap();
        }));
        mtls_wait_for_listener(addr2).await;
        mtls_wait_for_listener(addr3).await;

        for (nid, addr, p, cert) in [
            (2u64, addr2, &p2, &c2.cert_pem),
            (3u64, addr3, &p3, &c3.cert_pem),
        ] {
            authorize_admission_on_leader(
                &node1,
                &ca_pem,
                1,
                &AdmitAuthorizeRequest {
                    node_id: nid,
                    generation: 1,
                    address: addr.to_string(),
                    csr_pem: p.csr_pem.clone(),
                    approved_fingerprint: p.public_key_sha256.clone(),
                    proof: sparrow_raft::certs::sign_admission_approval_proof(
                        sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                        1,
                        nid,
                        1,
                        &p.public_key_sha256,
                        &p.csr_pem,
                        &addr.to_string(),
                        60,
                        &ca_pem,
                        &ca_key_pem,
                    )
                    .unwrap(),
                },
            )
            .await
            .unwrap();
            complete_admission_on_leader(
                &node1,
                &ca_pem,
                1,
                &AdmitCompleteRequest {
                    node_id: nid,
                    generation: 1,
                    address: addr.to_string(),
                    csr_pem: p.csr_pem.clone(),
                    approved_fingerprint: p.public_key_sha256.clone(),
                    certificate_pem: cert.clone(),
                    proof: sparrow_raft::certs::sign_admission_approval_proof(
                        sparrow_raft::certs::ADMISSION_OP_COMPLETE,
                        1,
                        nid,
                        1,
                        &p.public_key_sha256,
                        &p.csr_pem,
                        &addr.to_string(),
                        60,
                        &ca_pem,
                        &ca_key_pem,
                    )
                    .unwrap(),
                },
            )
            .await
            .unwrap();
        }
        node1.promote_learner(&[2]).await.unwrap();
        node1.promote_learner(&[3]).await.unwrap();
        node1.authorize_admission_issuer(3).await.unwrap();

        // Shut down node 1 so {2, 3} elect a non-1 leader, then resume node 1 as follower issuer.
        let idx1 = node1.last_applied_log_index().await.unwrap();
        let d = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !node2
            .last_applied_log_index()
            .await
            .is_some_and(|i| i >= idx1)
            || !node3
                .last_applied_log_index()
                .await
                .is_some_and(|i| i >= idx1)
        {
            assert!(tokio::time::Instant::now() < d);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        h1.abort();
        let _ = h1.await;
        node1.shutdown().await.unwrap();

        let d = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
        let leader_b_id = loop {
            if let Some(l) = node2.current_leader().await.filter(|l| *l == 2 || *l == 3) {
                if node3.current_leader().await == Some(l) {
                    break l;
                }
            }
            assert!(tokio::time::Instant::now() < d);
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        };
        let (leader_b, follower_other_id) = if leader_b_id == 2 {
            (Arc::clone(&node2), 3u64)
        } else {
            (Arc::clone(&node3), 2u64)
        };
        let follower_other_addr = if follower_other_id == 2 { addr2 } else { addr3 };
        let follower_other_id_meta = if follower_other_id == 2 {
            sparrow_raft::certs::TlsNodeIdentity {
                node_id: 2,
                generation: 1,
                public_key_sha256: p2.public_key_sha256.clone(),
            }
        } else {
            sparrow_raft::certs::TlsNodeIdentity {
                node_id: 3,
                generation: 1,
                public_key_sha256: p3.public_key_sha256.clone(),
            }
        };

        let node1_f = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1.clone(),
            &n1_dir.display().to_string(),
        ));
        node1_f.start_joiner().await.unwrap();
        let s1_f = init_cluster_with_vault(
            "recover-test",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1_f)),
            None,
            None,
            None,
        );
        let (ca1f, cert1f, key1f) = (
            ca_pem.clone(),
            n1_leaf.cert_pem.clone(),
            n1_leaf.key_pem.clone(),
        );
        let h1_f = tokio::spawn(async move {
            start_mtls_raft_listener(s1_f, &addr1.to_string(), &ca1f, &cert1f, &key1f)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr1).await;

        let leader_b_addr = if leader_b_id == 2 { addr2 } else { addr3 };
        let expected_leader_b = if leader_b_id == 2 {
            sparrow_raft::certs::TlsNodeIdentity {
                node_id: 2,
                generation: 1,
                public_key_sha256: p2.public_key_sha256.clone(),
            }
        } else {
            sparrow_raft::certs::TlsNodeIdentity {
                node_id: 3,
                generation: 1,
                public_key_sha256: p3.public_key_sha256.clone(),
            }
        };
        let conn1_to_lb = sparrow_raft::NetworkConnection::new_tls(
            &leader_b_addr.to_string(),
            expected_leader_b.clone(),
            &tls1,
        )
        .unwrap();

        // Follower 1 forwards full admission of node 4 to leader_b.
        let p4 = sparrow_raft::certs::prepare_node_csr(4, &addr4.to_string()).unwrap();
        let c4 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p4.csr_pem,
            4,
            1,
            &addr4.to_string(),
            &p4.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let auth4 = AdmitAuthorizeRequest {
            node_id: 4,
            generation: 1,
            address: addr4.to_string(),
            csr_pem: p4.csr_pem.clone(),
            approved_fingerprint: p4.public_key_sha256.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                1,
                4,
                1,
                &p4.public_key_sha256,
                &p4.csr_pem,
                &addr4.to_string(),
                120,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
        };
        assert_eq!(
            conn1_to_lb
                .post_json_checked(
                    "/raft/admit_authorize",
                    &auth4,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let comp4 = AdmitCompleteRequest {
            node_id: 4,
            generation: 1,
            address: addr4.to_string(),
            csr_pem: p4.csr_pem.clone(),
            approved_fingerprint: p4.public_key_sha256.clone(),
            certificate_pem: c4.cert_pem.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_COMPLETE,
                1,
                4,
                1,
                &p4.public_key_sha256,
                &p4.csr_pem,
                &addr4.to_string(),
                120,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
        };
        assert_eq!(
            conn1_to_lb
                .post_json_checked(
                    "/raft/admit_complete",
                    &comp4,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert!(leader_b.known_node_ids().await.contains(&4));
        assert!(!leader_b.is_node_admission_pending(4).await.unwrap());

        // Start node 4 and promote it to voter so later leader 2 crash preserves {3, 4} quorum.
        sparrow_raft::RaftCluster::pin_bootstrap_leader(
            &n4_dir.display().to_string(),
            leader_b_id,
            1,
            &expected_leader_b.public_key_sha256,
        )
        .unwrap();
        let tls4 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c4.cert_pem.as_bytes().to_vec(),
            key: p4.private_key_pem.as_bytes().to_vec(),
        };
        let node4 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            4,
            &addr4.to_string(),
            tls4.clone(),
            &n4_dir.display().to_string(),
        ));
        node4.start_joiner().await.unwrap();
        let s4 = init_cluster_with_vault(
            "recover-test",
            "node-4",
            &addr4.to_string(),
            Some(Arc::clone(&node4)),
            None,
            None,
            None,
        );
        let (ca4, cert4, key4) = (
            ca_pem.clone(),
            c4.cert_pem.clone(),
            p4.private_key_pem.clone(),
        );
        let h4 = tokio::spawn(async move {
            start_mtls_raft_listener(s4, &addr4.to_string(), &ca4, &cert4, &key4)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr4).await;
        leader_b.promote_learner(&[4]).await.unwrap();

        // Simulate lost response after completion:
        // (a) old auth4/comp4 replay still fails; (b) /raft/admit_recover returns exact c4 idempotently.
        assert_ne!(
            conn1_to_lb
                .post_json_checked(
                    "/raft/admit_authorize",
                    &auth4,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_ne!(
            conn1_to_lb
                .post_json_checked(
                    "/raft/admit_complete",
                    &comp4,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let rec4_req = AdmitAuthorizeRequest {
            node_id: 4,
            generation: 1,
            address: addr4.to_string(),
            csr_pem: p4.csr_pem.clone(),
            approved_fingerprint: p4.public_key_sha256.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_RECOVER,
                1,
                4,
                1,
                &p4.public_key_sha256,
                &p4.csr_pem,
                &addr4.to_string(),
                120,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
        };
        let r_rec = conn1_to_lb
            .post_json_checked(
                "/raft/admit_recover",
                &rec4_req,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(r_rec.status(), StatusCode::OK);
        let r_rec_body: AdmitCompleteResponse = r_rec.json().await.unwrap();
        assert_eq!(r_rec_body.certificate_pem, c4.cert_pem);
        assert!(!leader_b.is_node_admission_pending(4).await.unwrap());

        // Security checks on /raft/admit_recover:
        // 1) Follower node returns 409 Conflict.
        let conn1_to_follower = sparrow_raft::NetworkConnection::new_tls(
            &follower_other_addr.to_string(),
            follower_other_id_meta,
            &tls1,
        )
        .unwrap();
        assert_eq!(
            conn1_to_follower
                .post_json_checked(
                    "/raft/admit_recover",
                    &rec4_req,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::CONFLICT
        );
        // 2) Wrong authorized issuer (node 3 trying to recover node 1's emitted admission) fails.
        let conn3_to_lb = sparrow_raft::NetworkConnection::new_tls(
            &leader_b_addr.to_string(),
            expected_leader_b.clone(),
            &tls3,
        )
        .unwrap();
        let rec4_by_3 = AdmitAuthorizeRequest {
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_RECOVER,
                3,
                4,
                1,
                &p4.public_key_sha256,
                &p4.csr_pem,
                &addr4.to_string(),
                120,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
            ..rec4_req.clone()
        };
        assert_ne!(
            conn3_to_lb
                .post_json_checked(
                    "/raft/admit_recover",
                    &rec4_by_3,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        // 3) Divergent address and divergent key/CSR fail.
        let bad_addr_req = AdmitAuthorizeRequest {
            address: addr5.to_string(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_RECOVER,
                1,
                4,
                1,
                &p4.public_key_sha256,
                &p4.csr_pem,
                &addr5.to_string(),
                120,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
            ..rec4_req.clone()
        };
        assert_ne!(
            conn1_to_lb
                .post_json_checked(
                    "/raft/admit_recover",
                    &bad_addr_req,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let p_other_key = sparrow_raft::certs::prepare_node_csr(4, &addr4.to_string()).unwrap();
        let bad_key_req = AdmitAuthorizeRequest {
            csr_pem: p_other_key.csr_pem.clone(),
            approved_fingerprint: p_other_key.public_key_sha256.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_RECOVER,
                1,
                4,
                1,
                &p_other_key.public_key_sha256,
                &p_other_key.csr_pem,
                &addr4.to_string(),
                120,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
            ..rec4_req.clone()
        };
        assert_ne!(
            conn1_to_lb
                .post_json_checked(
                    "/raft/admit_recover",
                    &bad_key_req,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        // 4) Wrong operation (ADMISSION_OP_AUTHORIZE) rejected on /raft/admit_recover.
        assert_eq!(
            conn1_to_lb
                .post_json_checked(
                    "/raft/admit_recover",
                    &auth4,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        // 5) Uncompleted (only authorized) node 5 fails recovery.
        let p5 = sparrow_raft::certs::prepare_node_csr(5, &addr5.to_string()).unwrap();
        let auth5 = AdmitAuthorizeRequest {
            node_id: 5,
            generation: 1,
            address: addr5.to_string(),
            csr_pem: p5.csr_pem.clone(),
            approved_fingerprint: p5.public_key_sha256.clone(),
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                1,
                5,
                1,
                &p5.public_key_sha256,
                &p5.csr_pem,
                &addr5.to_string(),
                120,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
        };
        assert_eq!(
            conn1_to_lb
                .post_json_checked(
                    "/raft/admit_authorize",
                    &auth5,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let rec5_early = AdmitAuthorizeRequest {
            proof: sparrow_raft::certs::sign_admission_approval_proof(
                sparrow_raft::certs::ADMISSION_OP_RECOVER,
                1,
                5,
                1,
                &p5.public_key_sha256,
                &p5.csr_pem,
                &addr5.to_string(),
                120,
                &ca_pem,
                &ca_key_pem,
            )
            .unwrap(),
            ..auth5.clone()
        };
        assert_ne!(
            conn1_to_lb
                .post_json_checked(
                    "/raft/admit_recover",
                    &rec5_early,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        // 6) Revoking emitter 1 blocks /raft/admit_recover.
        leader_b.revoke_admission_issuer(1).await.unwrap();
        assert_eq!(
            conn1_to_lb
                .post_json_checked(
                    "/raft/admit_recover",
                    &rec4_req,
                    std::time::Duration::from_secs(5)
                )
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        leader_b.authorize_admission_issuer(1).await.unwrap();

        // Failover + restart: shut down follower 1 FIRST so {leader_b, other_voter, 4} (3/4 quorum)
        // advances log by one entry beyond follower 1; then shut down leader_b and restart follower 1
        // so Raft deterministically elects other_voter or 4 as new leader while 1 stays follower.
        let last_idx = leader_b.last_applied_log_index().await.unwrap();
        let d = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !node4
            .last_applied_log_index()
            .await
            .is_some_and(|i| i >= last_idx)
            || !node1_f
                .last_applied_log_index()
                .await
                .is_some_and(|i| i >= last_idx)
        {
            assert!(tokio::time::Instant::now() < d);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        h1_f.abort();
        let _ = h1_f.await;
        node1_f.shutdown().await.unwrap();

        assert!(
            leader_b
                .propose(sparrow_raft::RaftRequest {
                    service_id: "recover-gap".into(),
                    operation: "scale".into(),
                    payload: serde_json::to_vec(&serde_json::json!({"replicas": 1})).unwrap(),
                })
                .await
                .unwrap()
                .success
        );
        let gap_idx = leader_b.last_applied_log_index().await.unwrap();
        let remaining_pair = if leader_b_id == 2 { &node3 } else { &node2 };
        let d = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !node4
            .last_applied_log_index()
            .await
            .is_some_and(|i| i >= gap_idx)
            || !remaining_pair
                .last_applied_log_index()
                .await
                .is_some_and(|i| i >= gap_idx)
        {
            assert!(tokio::time::Instant::now() < d);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        if leader_b_id == 2 {
            if let Some(h) = h2.take() {
                h.abort();
                let _ = h.await;
            }
            node2.shutdown().await.unwrap();
        } else {
            if let Some(h) = h3.take() {
                h.abort();
                let _ = h.await;
            }
            node3.shutdown().await.unwrap();
        }

        let node1_r = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1.clone(),
            &n1_dir.display().to_string(),
        ));
        node1_r.start_joiner().await.unwrap();
        let s1_r = init_cluster_with_vault(
            "recover-test",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&node1_r)),
            None,
            None,
            None,
        );
        let (ca1r, cert1r, key1r) = (
            ca_pem.clone(),
            n1_leaf.cert_pem.clone(),
            n1_leaf.key_pem.clone(),
        );
        let h1_r = tokio::spawn(async move {
            start_mtls_raft_listener(s1_r, &addr1.to_string(), &ca1r, &cert1r, &key1r)
                .await
                .unwrap();
        });
        mtls_wait_for_listener(addr1).await;

        let d = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        let new_leader_id = loop {
            if let Some(l) = remaining_pair
                .current_leader()
                .await
                .filter(|l| *l == follower_other_id || *l == 4)
            {
                if node4.current_leader().await == Some(l)
                    && node1_r.current_leader().await == Some(l)
                {
                    break l;
                }
            }
            assert!(
                tokio::time::Instant::now() < d,
                "remaining voters did not elect new leader"
            );
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        };

        let new_leader_addr = if new_leader_id == 4 {
            addr4
        } else if new_leader_id == 2 {
            addr2
        } else {
            addr3
        };
        let expected_new_leader = if new_leader_id == 4 {
            sparrow_raft::certs::TlsNodeIdentity {
                node_id: 4,
                generation: 1,
                public_key_sha256: p4.public_key_sha256.clone(),
            }
        } else if new_leader_id == 2 {
            sparrow_raft::certs::TlsNodeIdentity {
                node_id: 2,
                generation: 1,
                public_key_sha256: p2.public_key_sha256.clone(),
            }
        } else {
            sparrow_raft::certs::TlsNodeIdentity {
                node_id: 3,
                generation: 1,
                public_key_sha256: p3.public_key_sha256.clone(),
            }
        };
        let conn1_to_new = sparrow_raft::NetworkConnection::new_tls(
            &new_leader_addr.to_string(),
            expected_new_leader,
            &tls1,
        )
        .unwrap();
        let r_after_failover = conn1_to_new
            .post_json_checked(
                "/raft/admit_recover",
                &rec4_req,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(r_after_failover.status(), StatusCode::OK);
        let body_after: AdmitCompleteResponse = r_after_failover.json().await.unwrap();
        assert_eq!(body_after.certificate_pem, c4.cert_pem);

        h1_r.abort();
        let _ = h1_r.await;
        h4.abort();
        let _ = h4.await;
        if leader_b_id == 2 {
            if let Some(h) = h3.take() {
                h.abort();
                let _ = h.await;
            }
            let _ = tokio::join!(node1_r.shutdown(), node4.shutdown(), node3.shutdown());
        } else {
            if let Some(h) = h2.take() {
                h.abort();
                let _ = h.await;
            }
            let _ = tokio::join!(node1_r.shutdown(), node4.shutdown(), node2.shutdown());
        }
    }
}
