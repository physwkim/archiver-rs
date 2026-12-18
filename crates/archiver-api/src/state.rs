use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use subtle::ConstantTimeEq;

use archiver_core::etl::executor::EtlExecutor;
use archiver_core::etl::pv_locks::{PvFileLocks, PvFilesHeld};
use archiver_core::storage::traits::StoragePlugin;
use archiver_engine::channel_manager::PvOpsHeld;

use crate::errors::ApiError;
use crate::security::RateLimiter;
use crate::services::traits::{
    ArchiverCommand, ArchiverQuery, ClusterRouter, PvCommandRepository, PvQueryRepository,
};

/// Failover retrieval configuration surfaced to handlers.
#[derive(Clone)]
pub struct FailoverState {
    pub peers: Vec<String>,
    pub timeout: std::time::Duration,
}

/// Shared application state for API handlers.
#[derive(Clone)]
pub struct AppState {
    pub storage: Arc<dyn StoragePlugin>,
    pub pv_query: Arc<dyn PvQueryRepository>,
    pub pv_cmd: Arc<dyn PvCommandRepository>,
    pub archiver_query: Arc<dyn ArchiverQuery>,
    pub archiver_cmd: Arc<dyn ArchiverCommand>,
    pub cluster: Option<Arc<dyn ClusterRouter>>,
    /// External API keys for client authentication on write endpoints.
    pub api_keys: Option<Vec<String>>,
    /// Cluster-internal shared secret, checked separately from api_keys.
    /// Accepted only on requests that also carry X-Archiver-Proxied.
    pub cluster_api_key: Option<String>,
    pub metrics_handle: Option<metrics_exporter_prometheus::PrometheusHandle>,
    pub rate_limiter: Option<Arc<RateLimiter>>,
    pub trust_proxy_headers: bool,
    /// External archivers consulted for failover-merged retrieval.
    pub failover: Option<Arc<FailoverState>>,
    /// ETL executors keyed by destination tier name (e.g. "MTS", "LTS").
    /// `consolidateDataForPV` chains them to force-move a PV's data toward
    /// the requested tier.
    pub etl_chain: Vec<Arc<EtlExecutor>>,
    /// Java parity (59f0758): operator-opt-in flag for the destructive
    /// `reassignAppliance` live-migration endpoint.
    pub reassign_appliance_enabled: bool,
}

/// What a change to PVs' stored files holds: no ETL move or other change
/// works on their files, as a move reads, copies, then deletes a
/// partition and the ETL still finishes a paused PV's begun moves; and no
/// archive, pause, resume, stop or delete of them runs but through `ops`,
/// so a PV the change found paused stays paused until it ends.
pub struct PvsHeld {
    pub ops: PvOpsHeld,
    _files: Vec<PvFilesHeld>,
}

impl AppState {
    /// Runs `op` holding `pvs`' files in every lock set of the ETL chain
    /// (main shares one), then their engine operations: always in that
    /// order, deletePV's. `op` runs as its own task: a dropped request
    /// would otherwise free the locks while `op`'s file work went on on
    /// the blocking pool, beside the next move.
    pub async fn with_pvs_held<T, F, Fut>(&self, pvs: &[&str], op: F) -> Result<T, ApiError>
    where
        F: FnOnce(Arc<PvsHeld>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<T, ApiError>> + Send + 'static,
        T: Send + 'static,
    {
        let mut sets: Vec<PvFileLocks> = Vec::new();
        for exec in &self.etl_chain {
            let locks = exec.pv_locks();
            if !sets.iter().any(|s| s.same(&locks)) {
                sets.push(locks);
            }
        }
        let pvs: Vec<String> = pvs.iter().map(|pv| pv.to_string()).collect();
        let archiver_cmd = self.archiver_cmd.clone();
        tokio::spawn(async move {
            let pvs: Vec<&str> = pvs.iter().map(String::as_str).collect();
            let mut files = Vec::new();
            for locks in &sets {
                files.extend(locks.lock_all(&pvs).await);
            }
            let ops = archiver_cmd
                .hold_pvs(&pvs)
                .await
                .map_err(ApiError::internal)?;
            let held = Arc::new(PvsHeld { ops, _files: files });
            let out = op(held.clone()).await;
            drop(held);
            out
        })
        .await
        .map_err(|e| ApiError::internal(format!("operation on PV files failed: {e}")))?
    }
}

/// Middleware that records HTTP request metrics.
/// Uses the path (without query string) as a label.
pub(crate) async fn http_metrics(request: Request<axum::body::Body>, next: Next) -> Response {
    let method = request.method().to_string();
    // Use only the path component, not the query string, to keep label cardinality bounded.
    let path = request.uri().path().to_string();
    let start = std::time::Instant::now();
    let resp = next.run(request).await;
    let duration = start.elapsed().as_secs_f64();
    let status = resp.status().as_u16().to_string();
    metrics::counter!("archiver_http_requests_total", "method" => method.clone(), "path" => path.clone(), "status" => status).increment(1);
    metrics::histogram!("archiver_http_request_duration_seconds", "method" => method, "path" => path).record(duration);
    resp
}

/// Middleware that checks API keys on mgmt write endpoints.
/// Uses constant-time comparison to prevent timing attacks.
pub(crate) async fn api_key_auth(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let path = request.uri().path();

    // Exempt: retrieval endpoints, health, metrics, and all GET on non-write paths.
    let is_exempt = path.starts_with("/retrieval/")
        || path == "/health"
        || path == "/metrics"
        || path == "/mgmt/bpl/health"
        || path.starts_with("/mgmt/ui");

    // Also exempt read-only mgmt GET endpoints (exact path match).
    const READ_ONLY_MGMT_PATHS: &[&str] = &[
        "/mgmt/bpl/getAllPVs",
        "/mgmt/bpl/getMatchingPVs",
        "/mgmt/bpl/getPVStatus",
        "/mgmt/bpl/getPVCount",
        "/mgmt/bpl/getPausedPVsReport",
        "/mgmt/bpl/getNeverConnectedPVs",
        "/mgmt/bpl/getCurrentlyDisconnectedPVs",
        "/mgmt/bpl/getRecentlyAddedPVs",
        "/mgmt/bpl/getRecentlyModifiedPVs",
        "/mgmt/bpl/getSilentPVsReport",
        "/mgmt/bpl/getVersions",
        "/mgmt/bpl/getAppliancesInCluster",
        "/mgmt/bpl/getApplianceInfo",
        "/mgmt/bpl/getPVTypeInfo",
        "/mgmt/bpl/getPVTypeInfoKeys",
        "/mgmt/bpl/getStoresForPV",
        "/mgmt/bpl/getPVDetails",
        "/mgmt/bpl/exportConfig",
        "/mgmt/bpl/getAllAliases",
        "/mgmt/bpl/getAllExpandedPVNames",
        "/mgmt/bpl/getApplianceMetrics",
        "/mgmt/bpl/getStorageUsageForPV",
        "/mgmt/bpl/getPVsForThisAppliance",
        "/mgmt/bpl/getMatchingPVsForAppliance",
        "/mgmt/bpl/getPausedPVsForThisAppliance",
        "/mgmt/bpl/getNeverConnectedPVsForThisAppliance",
        "/mgmt/bpl/getPVsByStorageConsumed",
        "/mgmt/bpl/getEventRateReport",
        "/mgmt/bpl/getLastKnownEventTimeStamp",
        "/mgmt/bpl/getMgmtMetrics",
        "/mgmt/bpl/aggregatedApplianceInfo",
        "/mgmt/bpl/metaGetsAction",
        "/mgmt/bpl/PVsMatchingParameter",
        "/mgmt/bpl/namedFlagsAll",
        "/mgmt/bpl/namedFlagsGet",
        "/mgmt/bpl/getApplianceMetricsDetails",
        "/mgmt/bpl/getDroppedEventsBufferOverflowReport",
        "/mgmt/bpl/getDroppedEventsTimestampReport",
        "/mgmt/bpl/getDroppedEventsTypeChangeReport",
        "/mgmt/bpl/getPVsByDroppedEventsBuffer",
        "/mgmt/bpl/getPVsByDroppedEventsTimestamp",
        "/mgmt/bpl/getPVsByDroppedEventsTypeChange",
        "/mgmt/bpl/getPVsByWriteErrors",
        "/mgmt/bpl/getStorageMetricsForAppliance",
        "/mgmt/bpl/getETLFailures",
        "/mgmt/bpl/getLostConnectionsReport",
        "/mgmt/bpl/getCreationTimeReportForAppliance",
        "/mgmt/bpl/cleanUpAnyImmortalChannels",
        "/mgmt/bpl/changeStore",
        "/mgmt/bpl/getLatestMetaDataAction",
        "/mgmt/bpl/pvStatusAction",
    ];
    // A peer asks getPVStatus and the engine's values for a batch by
    // POST, one request a peer, and may hold no key for this appliance;
    // a getMatchingPVs POST, whose patterns each fan out to every peer,
    // still needs one.
    const READ_ONLY_MGMT_POSTS: &[&str] = &[
        "/mgmt/bpl/getPVStatus",
        "/mgmt/bpl/getEngineDataAction",
        "/mgmt/bpl/getDataAtTimeEngine",
    ];
    let is_read_only_mgmt = match *request.method() {
        axum::http::Method::GET => READ_ONLY_MGMT_PATHS.contains(&path),
        axum::http::Method::POST => READ_ONLY_MGMT_POSTS.contains(&path),
        _ => false,
    };

    if is_exempt || is_read_only_mgmt {
        return next.run(request).await;
    }

    // Extract the provided credential.
    let provided_key = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .or_else(|| headers.get("x-api-key").and_then(|v| v.to_str().ok()));

    // Cluster-internal requests: accept the cluster api_key, but only when
    // the request carries X-Archiver-Proxied (set by ClusterClient, not forgeable
    // without knowing the key — the key itself is the proof of authenticity).
    let is_proxied = request.headers().get("X-Archiver-Proxied").is_some();
    if is_proxied
        && let Some(ref cluster_key) = state.cluster_api_key
        && let Some(key) = provided_key
        && bool::from(cluster_key.as_bytes().ct_eq(key.as_bytes()))
    {
        return next.run(request).await;
    }

    // External clients: check against api_keys.
    if let Some(ref keys) = state.api_keys {
        match provided_key {
            Some(key)
                if keys
                    .iter()
                    .any(|k| bool::from(k.as_bytes().ct_eq(key.as_bytes()))) => {}
            _ => return (StatusCode::UNAUTHORIZED, "Invalid or missing API key").into_response(),
        }
    }

    next.run(request).await
}
