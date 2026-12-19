mod common;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use archiver_api::cluster::ClusterClient;
use archiver_api::services::impls::{
    ChannelArchiverControl, ClusterClientRouter, RegistryRepository,
};
use archiver_api::{AppState, build_router};
use archiver_core::config::{ApplianceIdentity, ClusterConfig, PeerConfig, SecurityConfig};
use archiver_core::registry::{PvRegistry, SampleMode};
use archiver_core::storage::partition::PartitionGranularity;
use archiver_core::storage::plainpb::PlainPbStoragePlugin;

/// Start a mock peer appliance on a random port.
/// Returns (base_url, JoinHandle).
async fn start_mock_peer(
    registry: Arc<PvRegistry>,
    storage: Arc<PlainPbStoragePlugin>,
) -> (String, tokio::task::JoinHandle<()>) {
    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let channel_mgr = Arc::new(channel_mgr);
    channel_mgr.resume_archive_requests().unwrap();
    let repo = Arc::new(RegistryRepository::new(registry));
    let archiver = Arc::new(ChannelArchiverControl::new(channel_mgr));
    let state = AppState {
        storage,
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: archiver.clone(),
        archiver_cmd: archiver,
        cluster: None,
        api_keys: None,
        cluster_api_key: None,
        metrics_handle: None,
        rate_limiter: None,
        trust_proxy_headers: false,
        failover: None,
        etl_chain: Vec::new(),
        reassign_appliance_enabled: false,
    };
    let app = build_router(state, &SecurityConfig::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), handle)
}

/// Build a local app with cluster config pointing to mock peer(s).
async fn build_cluster_test_app(
    local_registry: Arc<PvRegistry>,
    local_storage: Arc<PlainPbStoragePlugin>,
    peer_url: &str,
) -> axum::Router {
    build_cluster_test_app_with(local_registry, local_storage, peer_url, false).await
}

async fn build_cluster_test_app_with(
    local_registry: Arc<PvRegistry>,
    local_storage: Arc<dyn archiver_core::storage::traits::StoragePlugin>,
    peer_url: &str,
    reassign_appliance_enabled: bool,
) -> axum::Router {
    build_cluster_test_app_with_etl(
        local_registry,
        local_storage,
        peer_url,
        reassign_appliance_enabled,
        Vec::new(),
    )
    .await
}

async fn build_cluster_test_app_with_etl(
    local_registry: Arc<PvRegistry>,
    local_storage: Arc<dyn archiver_core::storage::traits::StoragePlugin>,
    peer_url: &str,
    reassign_appliance_enabled: bool,
    etl_chain: Vec<Arc<archiver_core::etl::executor::EtlExecutor>>,
) -> axum::Router {
    build_cluster_test_app_with_peers(
        local_registry,
        local_storage,
        &[peer_url],
        reassign_appliance_enabled,
        etl_chain,
    )
    .await
}

/// An appliance whose peers, `peer0` on, are at `peer_urls`.
async fn build_cluster_test_app_with_peers(
    local_registry: Arc<PvRegistry>,
    local_storage: Arc<dyn archiver_core::storage::traits::StoragePlugin>,
    peer_urls: &[&str],
    reassign_appliance_enabled: bool,
    etl_chain: Vec<Arc<archiver_core::etl::executor::EtlExecutor>>,
) -> axum::Router {
    let state = cluster_test_state(
        local_registry,
        local_storage,
        peer_urls,
        reassign_appliance_enabled,
        etl_chain,
    )
    .await;
    build_router(state, &SecurityConfig::default())
}

async fn cluster_test_state(
    local_registry: Arc<PvRegistry>,
    local_storage: Arc<dyn archiver_core::storage::traits::StoragePlugin>,
    peer_urls: &[&str],
    reassign_appliance_enabled: bool,
    etl_chain: Vec<Arc<archiver_core::etl::executor::EtlExecutor>>,
) -> AppState {
    let (channel_mgr, _rx) = common::manager(local_registry.clone(), Vec::new(), None).await;
    let channel_mgr = Arc::new(channel_mgr);

    let cluster_config = ClusterConfig {
        identity: ApplianceIdentity {
            name: "local".to_string(),
            mgmt_url: "http://localhost:0/mgmt/bpl".to_string(),
            retrieval_url: "http://localhost:0/retrieval".to_string(),
            engine_url: "http://localhost:0".to_string(),
            etl_url: "http://localhost:0".to_string(),
        },
        cache_ttl_secs: 1,
        peer_timeout_secs: 5,
        peers: peer_urls
            .iter()
            .enumerate()
            .map(|(i, url)| PeerConfig {
                name: format!("peer{i}"),
                mgmt_url: format!("{url}/mgmt/bpl"),
                retrieval_url: format!("{url}/retrieval"),
                api_key: None,
            })
            .collect(),
        api_key: None,
        reassign_appliance_enabled,
    };

    let repo = Arc::new(RegistryRepository::new(local_registry));
    let archiver = Arc::new(ChannelArchiverControl::new(channel_mgr));
    AppState {
        storage: local_storage,
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: archiver.clone(),
        archiver_cmd: archiver,
        cluster: Some(Arc::new(ClusterClientRouter::new(Arc::new(
            ClusterClient::new(&cluster_config),
        )))),
        api_keys: None,
        cluster_api_key: None,
        metrics_handle: None,
        rate_limiter: None,
        trust_proxy_headers: false,
        failover: None,
        etl_chain,
        reassign_appliance_enabled,
    }
}

fn get_request(uri: &str) -> Request<Body> {
    Request::builder().uri(uri).body(Body::empty()).unwrap()
}

fn get_request_with_header(uri: &str, header: &str, value: &str) -> Request<Body> {
    Request::builder()
        .uri(uri)
        .header(header, value)
        .body(Body::empty())
        .unwrap()
}

async fn body_to_json(body: Body) -> serde_json::Value {
    let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

async fn body_to_string(body: Body) -> String {
    let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
    String::from_utf8(bytes.to_vec()).unwrap()
}

fn new_registry_and_storage() -> (
    Arc<PvRegistry>,
    Arc<PlainPbStoragePlugin>,
    tempfile::TempDir,
) {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    (registry, storage, dir)
}

// --- G1: Cluster Integration Tests ---

#[tokio::test]
async fn test_resolve_peer_finds_remote_pv() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "REMOTE:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    // getPVStatus with cluster=true should find the remote PV.
    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/getPVStatus?pv=REMOTE:PV&cluster=true",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["status"], "Being archived");
}

#[tokio::test]
async fn test_resolve_peer_returns_none_unknown() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/getPVStatus?pv=UNKNOWN:PV&cluster=true",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["status"], "Not being archived");
}

#[tokio::test]
async fn test_resolve_peer_prefers_local() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "SHARED:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    local_reg
        .register_pv(
            "SHARED:PV",
            archiver_core::types::ArchDbType::ScalarInt,
            &SampleMode::Scan { period_secs: 2.0 },
            1,
        )
        .unwrap();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    // Should return local PV info (ScalarInt / Scan), not peer's.
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getPVStatus?pv=SHARED:PV"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["status"], "Being archived");
    assert_eq!(json["dbrType"], 5); // ScalarInt
    assert_eq!(json["samplingMethod"], "Scan @ 2s");
}

#[tokio::test]
async fn test_get_all_pvs_cluster_aggregation() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "PEER:PV1",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    peer_reg
        .register_pv(
            "PEER:PV2",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    local_reg
        .register_pv(
            "LOCAL:PV1",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    let resp = app
        .oneshot(get_request("/mgmt/bpl/getAllPVs?cluster=true"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let pvs = json.as_array().unwrap();
    assert_eq!(pvs.len(), 3);
    let names: Vec<&str> = pvs.iter().map(|v| v.as_str().unwrap()).collect();
    assert!(names.contains(&"LOCAL:PV1"));
    assert!(names.contains(&"PEER:PV1"));
    assert!(names.contains(&"PEER:PV2"));
}

#[tokio::test]
async fn test_get_matching_pvs_cluster() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "SIM:Remote",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    peer_reg
        .register_pv(
            "OTHER:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    local_reg
        .register_pv(
            "SIM:Local",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/getMatchingPVs?pv=SIM:*&cluster=true",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let pvs = json.as_array().unwrap();
    assert_eq!(pvs.len(), 2);
    let names: Vec<&str> = pvs.iter().map(|v| v.as_str().unwrap()).collect();
    assert!(names.contains(&"SIM:Local"));
    assert!(names.contains(&"SIM:Remote"));
}

#[tokio::test]
async fn test_get_pv_status_cluster_remote() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "ONLY:OnPeer",
            archiver_core::types::ArchDbType::ScalarFloat,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/getPVStatus?pv=ONLY:OnPeer&cluster=true",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["status"], "Being archived");
    assert_eq!(json["pvName"], "ONLY:OnPeer");
}

#[tokio::test]
async fn test_get_pv_count_cluster() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "P:A",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    peer_reg
        .register_pv(
            "P:B",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    local_reg
        .register_pv(
            "L:A",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    let resp = app
        .oneshot(get_request("/mgmt/bpl/getPVCount?cluster=true"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["total"], 3);
    assert_eq!(json["active"], 3);
    assert_eq!(json["paused"], 0);
}

#[tokio::test]
async fn test_pause_dispatches_to_peer() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "PEER:Pause",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg.clone(), peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    // Pause a PV that only exists on the peer.
    let resp = app
        .oneshot(get_request("/mgmt/bpl/pauseArchivingPV?pv=PEER:Pause"))
        .await
        .unwrap();
    // Should return OK (proxied to peer).
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_delete_dispatches_to_peer() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "PEER:Del",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    peer_reg
        .set_status("PEER:Del", archiver_core::registry::PvStatus::Paused)
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg.clone(), peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    let resp = app
        .oneshot(get_request("/mgmt/bpl/deletePV?pv=PEER:Del"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    // Verify PV was removed from peer registry.
    assert!(peer_reg.get_pv("PEER:Del").unwrap().is_none());
}

/// A bulk deletePV with deleteData=true deletes the data of a PV a peer
/// owns too.
#[tokio::test]
async fn test_bulk_delete_with_data_deletes_a_peers_data() {
    use archiver_core::storage::traits::StoragePlugin;
    use std::time::SystemTime;

    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "PEER:Del",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    peer_reg
        .set_status("PEER:Del", archiver_core::registry::PvStatus::Paused)
        .unwrap();
    let sample = archiver_core::types::ArchiverSample::new(
        SystemTime::now(),
        archiver_core::types::ArchiverValue::ScalarDouble(1.0),
    );
    peer_storage
        .append_event("PEER:Del", sample.value.db_type(), &sample)
        .await
        .unwrap();
    peer_storage.flush_writes().await.unwrap();
    let file = peer_storage.file_path_for("PEER:Del", sample.timestamp);
    assert!(file.exists());
    let (peer_url, _handle) = start_mock_peer(peer_reg.clone(), peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/deletePV?deleteData=true")
        .header("content-type", "application/json")
        .body(Body::from(r#"["PEER:Del"]"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(peer_reg.get_pv("PEER:Del").unwrap().is_none());
    assert!(!file.exists(), "the peer kept {}", file.display());
}

#[tokio::test]
async fn test_x_archiver_proxied_prevents_loop() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    // With X-Archiver-Proxied header, should NOT attempt cluster proxy.
    // It is answered here, where nothing holds the PV the sender's lookup
    // named this appliance for.
    let resp = app
        .oneshot(get_request_with_header(
            "/mgmt/bpl/pauseArchivingPV?pv=NONEXIST:PV",
            "X-Archiver-Proxied",
            "true",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::MISDIRECTED_REQUEST);
}

#[tokio::test]
async fn test_retrieval_proxies_to_peer() {
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::{ArchiverSample, ArchiverValue};
    use std::time::{Duration, SystemTime};

    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "PEER:Data",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();

    // Write some data on the peer.
    let base_time = SystemTime::now() - Duration::from_secs(60);
    for i in 0..5 {
        let ts = base_time + Duration::from_secs(i);
        let sample = ArchiverSample::new(ts, ArchiverValue::ScalarDouble(i as f64));
        peer_storage
            .append_event(
                "PEER:Data",
                archiver_core::types::ArchDbType::ScalarDouble,
                &sample,
            )
            .await
            .unwrap();
    }

    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    let from = chrono::DateTime::<chrono::Utc>::from(base_time - Duration::from_secs(1))
        .format("%Y-%m-%dT%H:%M:%S%.fZ")
        .to_string();
    let to = chrono::DateTime::<chrono::Utc>::from(base_time + Duration::from_secs(10))
        .format("%Y-%m-%dT%H:%M:%S%.fZ")
        .to_string();
    let uri = format!("/retrieval/data/getData.json?pv=PEER:Data&from={from}&to={to}");

    // Java parity (d1d436d): default behavior is now to redirect rather
    // than proxy. Send `redirect: false` to opt back into the legacy
    // buffer-and-stream path that this test was written against.
    let req = Request::builder()
        .method("GET")
        .uri(&uri)
        .header("redirect", "false")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let data = json[0]["data"].as_array().unwrap();
    assert_eq!(data.len(), 5);

    // Default (no redirect header) should issue a 302 to the peer
    // (Java parity d1d436d — `resp.sendRedirect` emits 302 Found).
    let resp = app.oneshot(get_request(&uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FOUND);
    let location = resp.headers().get("location").unwrap().to_str().unwrap();
    assert!(location.contains("/retrieval/data/getData.json"));
    assert!(location.contains("PEER%3AData") || location.contains("PEER:Data"));
}

/// A request sent on to a cached owner the PV has since left reaches the
/// appliance that holds it now, a management request as a data one, and a
/// batch too.
#[tokio::test]
async fn test_a_request_follows_a_pv_its_cached_owner_gave_up() {
    use archiver_core::types::ArchDbType;
    const PV: &str = "MOVED:PV";
    let (reg0, storage0, _dir0) = new_registry_and_storage();
    let (reg1, storage1, _dir1) = new_registry_and_storage();
    reg0.register_pv(PV, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    let (url0, _h0) = start_mock_peer(reg0.clone(), storage0).await;
    let (url1, _h1) = start_mock_peer(reg1.clone(), storage1).await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app_with_peers(
        local_reg,
        local_storage,
        &[&url0, &url1],
        false,
        Vec::new(),
    )
    .await;
    let moved = |from: &PvRegistry, to: &PvRegistry| {
        from.remove_pv(PV).unwrap();
        to.register_pv(PV, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    };
    let data = || {
        Request::builder()
            .uri(format!("/retrieval/data/getData.json?pv={PV}"))
            .header("redirect", "false")
            .body(Body::empty())
            .unwrap()
    };

    // Looked up, and cached, on peer0.
    let resp = app.clone().oneshot(data()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let paused = |reg: &PvRegistry| {
        reg.get_pv(PV).unwrap().unwrap().status == archiver_core::registry::PvStatus::Paused
    };

    moved(&reg0, &reg1);
    let resp = app
        .clone()
        .oneshot(get_request(&format!("/mgmt/bpl/pauseArchivingPV?pv={PV}")))
        .await
        .unwrap();
    let status = resp.status();
    let text = body_to_string(resp.into_body()).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(paused(&reg1));

    moved(&reg1, &reg0);
    let batch = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/pauseArchivingPV")
        .header("content-type", "text/plain")
        .body(Body::from(PV))
        .unwrap();
    let resp = app.clone().oneshot(batch).await.unwrap();
    let text = body_to_string(resp.into_body()).await;
    assert!(paused(&reg0), "{text}");

    moved(&reg0, &reg1);
    let resp = app.clone().oneshot(data()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    moved(&reg1, &reg0);
    let body = serde_json::json!({"pvName": PV, "archiveFields": ["HIHI"]});
    let req = Request::builder()
        .method("POST")
        .uri(format!("/mgmt/bpl/putPVTypeInfo?pv={PV}&override=true"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let text = body_to_string(resp.into_body()).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(reg0.get_pv(PV).unwrap().unwrap().archive_fields, ["HIHI"]);
}

/// A field name goes to the peer whose PV archives that field, and to no
/// peer whose PV does not: it would answer the name unknown.
#[tokio::test]
async fn test_retrieval_sends_a_field_name_only_to_a_peer_archiving_the_field() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "MTR:Y",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg.clone(), peer_storage).await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;
    let uri = "/retrieval/data/getData.json?pv=MTR:Y.RBV";

    let resp = app.clone().oneshot(get_request(uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    peer_reg
        .update_archive_fields("MTR:Y", &["RBV".to_string()])
        .unwrap();
    let resp = app.oneshot(get_request(uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FOUND);
    let location = resp.headers().get("location").unwrap().to_str().unwrap();
    assert!(location.starts_with(&peer_url), "{location}");
}

/// A dotted name a peer archives as a PV of its own is sent there, though
/// a PV of the part before the dot is archived here, without that field.
#[tokio::test]
async fn test_retrieval_sends_a_dotted_pv_to_the_peer_archiving_it() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "MTR:X.RBV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    local_reg
        .register_pv(
            "MTR:X",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    let resp = app
        .oneshot(get_request("/retrieval/data/getData.json?pv=MTR:X.RBV"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FOUND);
    let location = resp.headers().get("location").unwrap().to_str().unwrap();
    assert!(location.starts_with(&peer_url), "{location}");
}

/// A PV nothing here archives is not called unknown while a peer that
/// might archive it did not answer, nor when its owner could not be
/// read.
#[tokio::test]
async fn test_retrieval_does_not_call_a_pv_unknown_that_a_peer_might_hold() {
    let silent_url = start_refusing_peer().await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &silent_url).await;
    let resp = app
        .oneshot(get_request("/retrieval/data/getData.json?pv=SILENT:PV"))
        .await
        .unwrap();
    let status = resp.status();
    let text = body_to_string(resp.into_body()).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{text}");

    // An owner whose retrieval fails mid-request.
    async fn owns(body: String) -> axum::Json<serde_json::Value> {
        let pvs: Vec<String> = serde_json::from_str(&body).unwrap_or_default();
        axum::Json(serde_json::json!(
            pvs.iter()
                .map(|pv| serde_json::json!({"pvName": pv, "status": "Being archived"}))
                .collect::<Vec<_>>()
        ))
    }
    #[derive(serde::Deserialize)]
    struct Pv {
        pv: String,
    }
    let owns_one = |axum::extract::Query(q): axum::extract::Query<Pv>| async move {
        axum::Json(serde_json::json!({"pvName": q.pv, "status": "Being archived"}))
    };
    let peer = axum::Router::new()
        .route(
            "/mgmt/bpl/getPVStatus",
            axum::routing::get(owns_one).post(owns),
        )
        .route(
            "/retrieval/data/getData.json",
            axum::routing::get(|| async {
                if true {
                    panic!("the owner fails");
                }
                StatusCode::OK
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_url = format!("http://{}", listener.local_addr().unwrap());
    let _peer = tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;
    let req = Request::builder()
        .uri("/retrieval/data/getData.json?pv=OWNED:PV")
        .header("redirect", "false")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let text = body_to_string(resp.into_body()).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{text}");
}

#[tokio::test]
async fn test_bulk_pause_splits_by_peer() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "REMOTE:A",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg.clone(), peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    local_reg
        .register_pv(
            "LOCAL:A",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let app = build_cluster_test_app(local_reg.clone(), local_storage, &peer_url).await;

    // Bulk pause: LOCAL:A (local) + REMOTE:A (peer).
    let body = "LOCAL:A\nREMOTE:A";
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/pauseArchivingPV")
        .header("content-type", "text/plain")
        .body(Body::from(body))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let arr = json.as_array().unwrap();
    assert_eq!(arr.len(), 2);

    // Verify local PV was paused.
    let local_pv = local_reg.get_pv("LOCAL:A").unwrap().unwrap();
    assert_eq!(local_pv.status, archiver_core::registry::PvStatus::Paused);
}

// --- G2: archivePV cluster tests ---

#[tokio::test]
async fn test_archive_pv_forwards_to_appliance() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg.clone(), peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    // Archive with appliance=peer0 — should forward to the peer.
    let body = serde_json::json!({"pv": "NEW:PV", "appliance": "peer0"});
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/archivePV")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    // The peer won't have EPICS CA available so it will fail with internal error,
    // but the key test is that the request was forwarded (not handled locally).
    // The proxy may return 502 if the peer couldn't process the request,
    // or 500 if the peer processed it but CA connection failed.
    let status = resp.status();
    let text = body_to_string(resp.into_body()).await;
    assert!(
        status == StatusCode::OK
            || status == StatusCode::INTERNAL_SERVER_ERROR
            || status == StatusCode::BAD_GATEWAY,
        "Expected 200, 500, or 502, got {status}: {text}"
    );
}

/// A PV a peer keeps an archive request for is claimed: archivePV here
/// refuses it, as Java's cluster-wide workflow check does.
#[tokio::test]
async fn test_archive_pv_rejects_a_pv_a_peer_keeps_a_request_for() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .put_archive_request(
            "KEPT:PV",
            &archiver_core::registry::RequestedSampling::Fallback(SampleMode::Monitor),
            archiver_core::registry::RequestedProtocol::Unnamed,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/archivePV")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::json!({"pv": "KEPT:PV"}).to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn test_archive_pv_rejects_duplicate() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "DUP:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    // Try to archive a PV that's already on the peer — should be rejected.
    let body = serde_json::json!({"pv": "DUP:PV"});
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/archivePV")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    let text = body_to_string(resp.into_body()).await;
    assert!(text.contains("already archived"));
}

/// A peer that archives nothing and records every archivePV body.
async fn start_recording_peer() -> (String, Arc<std::sync::Mutex<Vec<serde_json::Value>>>) {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = seen.clone();
    let app = axum::Router::new()
        .route(
            "/mgmt/bpl/getPVStatus",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"status": "Not being archived"}))
            }),
        )
        .route(
            "/mgmt/bpl/archivePV",
            axum::routing::post(move |body: axum::body::Bytes| async move {
                record
                    .lock()
                    .unwrap()
                    .push(serde_json::from_slice(&body).unwrap());
                axum::Json(serde_json::json!([]))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), seen)
}

/// A request sent to another appliance keeps its `pva://` prefix, so
/// the peer archives the PV over PVA.
#[tokio::test]
async fn test_archive_pv_forwards_the_protocol_prefix() {
    let (peer_url, seen) = start_recording_peer().await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    for body in [
        serde_json::json!({"pv": "pva://FWD:ONE", "appliance": "peer0"}),
        serde_json::json!([{"pv": "pva://FWD:TWO", "appliance": "peer0"}]),
    ] {
        let req = Request::builder()
            .method("POST")
            .uri("/mgmt/bpl/archivePV")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        app.clone().oneshot(req).await.unwrap();
    }
    let names: Vec<serde_json::Value> = seen
        .lock()
        .unwrap()
        .iter()
        .flat_map(|b| match b {
            serde_json::Value::Array(items) => items.clone(),
            one => vec![one.clone()],
        })
        .map(|r| r["pv"].clone())
        .collect();
    assert_eq!(names, ["pva://FWD:ONE", "pva://FWD:TWO"]);
}

/// A bulk request asks the peers about the stored name, not the
/// prefixed one, so a PV a peer archives is not archived here too.
#[tokio::test]
async fn test_bulk_archive_pv_finds_a_prefixed_name_on_a_peer() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "DUP:PVA",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg.clone(), local_storage, &peer_url).await;

    let body = serde_json::json!([{"pv": "pva://DUP:PVA"}]);
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/archivePV")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json[0]["status"], "Already archived on peer", "{json}");
    assert!(local_reg.get_pv("DUP:PVA").unwrap().is_none());
}

/// A peer that refuses every request, as a rate-limited peer does.
async fn start_refusing_peer() -> String {
    let app = axum::Router::new()
        .fallback(|| async { (StatusCode::TOO_MANY_REQUESTS, "Rate limit exceeded") });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

#[tokio::test]
async fn test_archive_pv_refuses_while_a_peer_does_not_answer() {
    let peer_url = start_refusing_peer().await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg.clone(), local_storage, &peer_url).await;

    for body in [
        serde_json::json!({"pv": "SILENT:PV"}),
        serde_json::json!([{"pv": "SILENT:PV"}, {"pv": "SILENT:PV2"}]),
    ] {
        let req = Request::builder()
            .method("POST")
            .uri("/mgmt/bpl/archivePV")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let text = body_to_string(resp.into_body()).await;
        assert!(text.contains("did not answer"), "{status}: {text}");
    }
    assert!(local_reg.get_pv("SILENT:PV").unwrap().is_none());
    assert!(local_reg.get_pv("SILENT:PV2").unwrap().is_none());
}

/// A change to a PV no peer could be asked about is refused, not made
/// here, where it would make a second owner or deny the real one.
#[tokio::test]
async fn test_mgmt_requests_refuse_while_a_peer_does_not_answer() {
    let peer_url = start_refusing_peer().await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg.clone(), local_storage, &peer_url).await;

    for uri in [
        "/mgmt/bpl/appendAndAliasPV?pv=SILENT:PV&aliasname=SILENT:Alias",
        "/mgmt/bpl/pauseArchivingPV?pv=SILENT:PV",
    ] {
        let resp = app.clone().oneshot(get_request(uri)).await.unwrap();
        let status = resp.status();
        let text = body_to_string(resp.into_body()).await;
        assert_eq!(status, StatusCode::CONFLICT, "{uri}: {text}");
        assert!(text.contains("did not answer"), "{uri}: {text}");
    }
    assert!(local_reg.get_pv("SILENT:PV").unwrap().is_none());

    // In bulk, each such PV is reported so, as Java reports it.
    for (uri, said) in [
        ("/mgmt/bpl/pauseArchivingPV", "did not answer"),
        ("/mgmt/bpl/deletePV", "did not answer"),
        ("/mgmt/bpl/getPVStatus?cluster=true", "Appliance Down"),
    ] {
        let req = Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(r#"["SILENT:PV"]"#))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let json = body_to_json(resp.into_body()).await;
        let status = json[0]["status"].as_str().unwrap_or_default();
        assert!(status.contains(said), "{uri}: {json}");
    }

    // A name this appliance answers alone is answered, in bulk as alone.
    local_reg
        .register_pv(
            "HERE:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    local_reg
        .update_archive_fields("HERE:PV", &["HIHI".to_string()])
        .unwrap();
    for pv in ["HERE:PV", "HERE:PV.HIHI"] {
        let alone = app
            .clone()
            .oneshot(get_request(&format!(
                "/mgmt/bpl/getPVStatus?pv={pv}&cluster=true"
            )))
            .await
            .unwrap();
        let alone = body_to_json(alone.into_body()).await;
        let req = Request::builder()
            .method("POST")
            .uri("/mgmt/bpl/getPVStatus?cluster=true")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::json!([pv]).to_string()))
            .unwrap();
        let bulk = body_to_json(app.clone().oneshot(req).await.unwrap().into_body()).await;
        assert_eq!(alone["status"], "Being archived", "{pv}: {alone}");
        assert_eq!(bulk[0], alone, "{pv}");
    }
}

/// A peer holding a request for every `REQ:` name and archiving every
/// `OWNED:` one.
async fn start_claiming_peer() -> String {
    #[derive(serde::Deserialize)]
    struct Pv {
        pv: String,
    }
    let app = axum::Router::new().route(
        "/mgmt/bpl/getPVStatus",
        axum::routing::get(
            |axum::extract::Query(q): axum::extract::Query<Pv>| async move {
                let status = if q.pv.starts_with("REQ:") {
                    "Initial sampling"
                } else if q.pv.starts_with("OWNED:") {
                    "Being archived"
                } else {
                    "Not being archived"
                };
                axum::Json(serde_json::json!({"pvName": q.pv, "status": status}))
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

/// A name a peer archives or holds a request for gets no row here, by
/// any of the requests that would make one.
#[tokio::test]
async fn test_a_name_a_peer_claims_gets_no_row_here() {
    let peer_url = start_claiming_peer().await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    local_reg
        .import_pv(
            "HERE:Source",
            archiver_core::registry::ImportOver::Nothing,
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
            Some(archiver_core::registry::PvStatus::Paused),
            None,
            None,
            None,
            None,
            &[],
            None,
            archiver_core::registry::Protocol::Ca,
        )
        .unwrap();
    let app = build_cluster_test_app(local_reg.clone(), local_storage, &peer_url).await;

    let type_info = serde_json::json!({"DBRType": 6, "samplingMethod": "MONITOR"});
    for (req, name) in [
        (
            get_request("/mgmt/bpl/appendAndAliasPV?pv=REQ:Append&aliasname=REQ:AppendAlias"),
            "REQ:Append",
        ),
        (
            Request::builder()
                .method("POST")
                .uri("/mgmt/bpl/putPVTypeInfo?pv=REQ:Typed&createnew=true")
                .header("content-type", "application/json")
                .body(Body::from(type_info.to_string()))
                .unwrap(),
            "REQ:Typed",
        ),
        (
            get_request("/mgmt/bpl/renamePV?pv=HERE:Source&newname=OWNED:Renamed"),
            "OWNED:Renamed",
        ),
    ] {
        let uri = req.uri().to_string();
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let text = body_to_string(resp.into_body()).await;
        assert_eq!(status, StatusCode::CONFLICT, "{uri}: {text}");
        assert!(local_reg.get_pv(name).unwrap().is_none(), "{uri}");
    }
}

/// An alias change for a PV a peer archives is made by that peer, but for
/// an alias row this appliance has, and an alias name a peer has a PV of
/// is refused, as in Java.
#[tokio::test]
async fn test_alias_changes_go_to_the_pvs_owner() {
    let taken: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
    let (seen, taken_log) = (taken.clone(), taken.clone());
    let taken_by = |log: &Arc<std::sync::Mutex<Vec<String>>>| log.lock().unwrap().clone();
    let peer = axum::Router::new()
        .route(
            "/mgmt/bpl/getPVStatus",
            axum::routing::get(|uri: axum::http::Uri| async move {
                let owned = uri.query().unwrap_or_default().contains("OWNED");
                let status = if owned {
                    "Being archived"
                } else {
                    "Not being archived"
                };
                axum::Json(serde_json::json!({ "status": status }))
            }),
        )
        .fallback(move |uri: axum::http::Uri| {
            let seen = seen.clone();
            async move {
                seen.lock().unwrap().push(uri.to_string());
                axum::Json(serde_json::json!({"status": "ok"}))
            }
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    local_reg
        .register_pv(
            "HERE:Target",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let app = build_cluster_test_app(local_reg.clone(), local_storage, &peer_url).await;

    for endpoint in ["addAlias", "removeAlias"] {
        let uri = format!("/mgmt/bpl/{endpoint}?pv=OWNED:PV&aliasname=OWNED:Alias");
        let resp = app.clone().oneshot(get_request(&uri)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{uri}");
    }
    assert!(local_reg.get_pv("OWNED:Alias").unwrap().is_none());
    let taken = taken.lock().unwrap().clone();
    assert_eq!(taken.len(), 2, "{taken:?}");
    assert!(
        taken[0].starts_with("/mgmt/bpl/addAlias?pv=OWNED%3APV"),
        "{taken:?}"
    );
    assert!(
        taken[1].starts_with("/mgmt/bpl/removeAlias?pv=OWNED%3APV"),
        "{taken:?}"
    );

    let resp = app
        .clone()
        .oneshot(get_request(
            "/mgmt/bpl/addAlias?pv=HERE:Target&aliasname=OWNED:Elsewhere",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert!(local_reg.get_pv("OWNED:Elsewhere").unwrap().is_none());

    // An alias row left here by a PV that went to the peer.
    local_reg
        .register_pv(
            "OWNED:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    local_reg.add_alias("OWNED:Left", "OWNED:PV").unwrap();
    local_reg.remove_pv("OWNED:PV").unwrap();
    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/removeAlias?pv=OWNED:PV&aliasname=OWNED:Left",
        ))
        .await
        .unwrap();
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["status"], "ok", "{json}");
    assert!(local_reg.get_pv("OWNED:Left").unwrap().is_none());
    assert_eq!(taken_by(&taken_log).len(), 2);
}

/// A peer that says it archives every PV and drops every other request.
async fn start_owner_that_drops_requests() -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut conn, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut buf = [0u8; 1024];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    match conn.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => head.extend_from_slice(&buf[..n]),
                    }
                }
                if head.starts_with(b"GET /mgmt/bpl/getPVStatus") {
                    let body = r#"{"status":"Being archived"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = conn.write_all(resp.as_bytes()).await;
                }
            });
        }
    });
    format!("http://{addr}")
}

/// A change the owner never received is reported failed, not made here.
#[tokio::test]
async fn test_mgmt_request_the_owner_did_not_take_is_not_made_here() {
    let peer_url = start_owner_that_drops_requests().await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg.clone(), local_storage, &peer_url).await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/appendAndAliasPV?pv=OWNED:PV&aliasname=OWNED:Alias",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    assert!(local_reg.get_pv("OWNED:PV").unwrap().is_none());
    assert!(local_reg.get_pv("OWNED:Alias").unwrap().is_none());
}

/// A PV this appliance archives is answered as already submitted, without
/// waiting on a peer that does not answer.
#[tokio::test]
async fn test_archive_pv_answers_a_pv_held_here_while_a_peer_does_not_answer() {
    let peer_url = start_refusing_peer().await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    local_reg
        .register_pv(
            "HERE:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let app = build_cluster_test_app(local_reg.clone(), local_storage, &peer_url).await;

    for body in [
        serde_json::json!({"pv": "HERE:PV"}),
        serde_json::json!([{"pv": "HERE:PV"}]),
    ] {
        let req = Request::builder()
            .method("POST")
            .uri("/mgmt/bpl/archivePV")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let text = body_to_string(resp.into_body()).await;
        assert!(
            status == StatusCode::OK && text.to_lowercase().contains("already submitted"),
            "{status}: {text}"
        );
    }
}

/// A peer that gives `status` for every PV it is asked about: for a list
/// in a getPVStatus POST each time, for one PV in a GET once, then
/// refusing as a peer's rate limit does.
async fn start_peer_answering_lists(status: &'static str) -> String {
    let answered_one = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let one = move || {
        let answered_one = answered_one.clone();
        async move {
            if answered_one.swap(true, std::sync::atomic::Ordering::SeqCst) {
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    axum::Json(serde_json::Value::Null),
                )
            } else {
                (
                    StatusCode::OK,
                    axum::Json(serde_json::json!({"status": status})),
                )
            }
        }
    };
    let list = move |axum::Json(pvs): axum::Json<Vec<String>>| async move {
        let statuses: Vec<_> = pvs
            .iter()
            .map(|pv| serde_json::json!({"pvName": pv, "status": status}))
            .collect();
        axum::Json(statuses)
    };
    let app =
        axum::Router::new().route("/mgmt/bpl/getPVStatus", axum::routing::get(one).post(list));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

/// A batch asks a peer once about all its PVs, so a peer that refuses
/// all but one request still has each of them found as its own.
#[tokio::test]
async fn test_archive_pv_batch_asks_a_peer_once() {
    let peer_url = start_peer_answering_lists("Being archived").await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg.clone(), local_storage, &peer_url).await;

    let body = serde_json::json!([
        {"pv": "BATCH:A"},
        {"pv": "BATCH:B"},
        {"pv": "BATCH:C"},
        {"pv": "BATCH:D", "appliance": "local"},
    ]);
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/archivePV")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let text = body_to_string(resp.into_body()).await;
    let results: Vec<serde_json::Value> = serde_json::from_str(&text).unwrap();
    assert_eq!(results.len(), 4, "{text}");
    for r in &results {
        assert_eq!(r["status"], "Already archived on peer", "{text}");
    }
}

/// importConfig does not take a PV another appliance archives, as Java's
/// ImportConfigForAppliance refuses it.
#[tokio::test]
async fn test_import_config_refuses_a_pv_a_peer_archives() {
    let peer_url = start_peer_answering_lists("Being archived").await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg.clone(), local_storage, &peer_url).await;

    let body = serde_json::json!([{
        "pvName": "PEER:OWNED",
        "DBRType": 6,
        "samplingMethod": "Monitor",
        "samplingPeriod": 0.0,
        "elementCount": 1,
        "status": "paused",
    }]);
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/importConfig")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let text = body_to_string(resp.into_body()).await;
    let json: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(json["imported"], 0, "{text}");
    assert_eq!(json["total"], 1, "{text}");
    assert!(text.contains("another appliance"), "{text}");
    assert!(local_reg.get_pv("PEER:OWNED").unwrap().is_none());
}

/// A name a peer holds is not answered here too by any request that
/// makes this appliance answer it: a field added to a PV or to an alias's
/// target, a PV renamed or aliased with its fields, an imported record.
#[tokio::test]
async fn test_a_field_a_peer_holds_is_not_archived_here() {
    use archiver_core::types::ArchDbType;
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    for pv in [
        "MTR:X.RBV",
        "MTR:Z.RBV",
        "NEW:X.HIHI",
        "AL:X.HIHI",
        "AL2:X.LOLO",
        "MTR:V",
    ] {
        peer_reg
            .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    local_reg
        .register_pv("MTR:X", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    local_reg
        .set_status("MTR:X", archiver_core::registry::PvStatus::Paused)
        .unwrap();
    let app = build_cluster_test_app(local_reg.clone(), local_storage, &peer_url).await;
    let fields = || local_reg.get_pv("MTR:X").unwrap().unwrap().archive_fields;

    let resp = app
        .clone()
        .oneshot(get_request(
            "/mgmt/bpl/modifyMetaFields?pv=MTR:X&command=add,RBV",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert!(fields().is_empty());
    let resp = app
        .clone()
        .oneshot(get_request(
            "/mgmt/bpl/modifyMetaFields?pv=MTR:X&command=add,HIHI",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(fields(), ["HIHI"]);

    let body = serde_json::json!({"pvName": "MTR:X", "archiveFields": ["HIHI", "RBV"]});
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/putPVTypeInfo?pv=MTR:X&override=true")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert_eq!(fields(), ["HIHI"]);

    local_reg.add_alias("AL2:X", "MTR:X").unwrap();
    let resp = app
        .clone()
        .oneshot(get_request(
            "/mgmt/bpl/modifyMetaFields?pv=MTR:X&command=add,LOLO",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert_eq!(fields(), ["HIHI"]);

    let resp = app
        .clone()
        .oneshot(get_request("/mgmt/bpl/renamePV?pv=MTR:X&newname=NEW:X"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert!(local_reg.get_pv("NEW:X").unwrap().is_none());
    let resp = app
        .clone()
        .oneshot(get_request("/mgmt/bpl/addAlias?pv=MTR:X&aliasname=AL:X"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert!(local_reg.get_pv("AL:X").unwrap().is_none());

    let record = |pv: &str, field: &str| {
        serde_json::json!({
            "pvName": pv,
            "DBRType": 6,
            "samplingMethod": "Monitor",
            "samplingPeriod": 0.0,
            "elementCount": 1,
            "status": "paused",
            "archiveFields": [field],
        })
    };
    // Each record is judged by the answers about its own names.
    let body = serde_json::json!([
        record("MTR:V", "HIHI"),
        record("MTR:W", "RBV"),
        record("MTR:Z", "RBV"),
    ]);
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/importConfig")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let text = body_to_string(app.oneshot(req).await.unwrap().into_body()).await;
    let json: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(json["imported"], 1, "{text}");
    assert!(text.contains("MTR:Z.RBV"), "{text}");
    assert!(local_reg.get_pv("MTR:Z").unwrap().is_none());
    assert!(local_reg.get_pv("MTR:W").unwrap().is_some());
}

/// Routing a list by owner asks a peer once about all of it.
#[tokio::test]
async fn test_pv_status_list_asks_a_peer_once() {
    let peer_url = start_peer_answering_lists("Being archived").await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/getPVStatus?cluster=true")
        .header("content-type", "application/json")
        .body(Body::from(r#"["PEER:A","PEER:B","PEER:C"]"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let text = body_to_string(resp.into_body()).await;
    let results: Vec<serde_json::Value> = serde_json::from_str(&text).unwrap();
    assert_eq!(results.len(), 3, "{text}");
    for r in &results {
        assert_eq!(r["status"], "Being archived", "{text}");
    }
}

// --- Cluster + Auth tests ---

/// Shared cluster internal key used by both local and peer in auth tests.
const CLUSTER_INTERNAL_KEY: &str = "shared-cluster-secret";

/// Build a cluster test app with API key authentication + cluster internal key.
async fn build_cluster_test_app_with_auth(
    local_registry: Arc<PvRegistry>,
    local_storage: Arc<PlainPbStoragePlugin>,
    peer_url: &str,
) -> axum::Router {
    let (channel_mgr, _rx) = common::manager(local_registry.clone(), Vec::new(), None).await;
    let channel_mgr = Arc::new(channel_mgr);

    let cluster_config = ClusterConfig {
        identity: ApplianceIdentity {
            name: "local".to_string(),
            mgmt_url: "http://localhost:0/mgmt/bpl".to_string(),
            retrieval_url: "http://localhost:0/retrieval".to_string(),
            engine_url: "http://localhost:0".to_string(),
            etl_url: "http://localhost:0".to_string(),
        },
        cache_ttl_secs: 1,
        peer_timeout_secs: 5,
        peers: vec![PeerConfig {
            name: "peer0".to_string(),
            mgmt_url: format!("{peer_url}/mgmt/bpl"),
            retrieval_url: format!("{peer_url}/retrieval"),
            api_key: None,
        }],
        api_key: Some(CLUSTER_INTERNAL_KEY.to_string()),
        reassign_appliance_enabled: false,
    };

    let repo = Arc::new(RegistryRepository::new(local_registry));
    let archiver = Arc::new(ChannelArchiverControl::new(channel_mgr));
    // External api_keys and cluster_api_key are separate privilege domains.
    let state = AppState {
        storage: local_storage,
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: archiver.clone(),
        archiver_cmd: archiver,
        cluster: Some(Arc::new(ClusterClientRouter::new(Arc::new(
            ClusterClient::new(&cluster_config),
        )))),
        api_keys: Some(vec!["test-cluster-key".to_string()]),
        cluster_api_key: Some(CLUSTER_INTERNAL_KEY.to_string()),
        metrics_handle: None,
        rate_limiter: None,
        trust_proxy_headers: false,
        failover: None,
        etl_chain: Vec::new(),
        reassign_appliance_enabled: false,
    };
    build_router(state, &SecurityConfig::default())
}

/// Start a mock peer with API key auth enabled (accepts the shared cluster internal key).
async fn start_mock_peer_with_auth(
    registry: Arc<PvRegistry>,
    storage: Arc<PlainPbStoragePlugin>,
) -> (String, tokio::task::JoinHandle<()>) {
    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let channel_mgr = Arc::new(channel_mgr);
    let repo = Arc::new(RegistryRepository::new(registry));
    let archiver = Arc::new(ChannelArchiverControl::new(channel_mgr));
    // Peer has its own external key + the shared cluster key (separate fields).
    let state = AppState {
        storage,
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: archiver.clone(),
        archiver_cmd: archiver,
        cluster: None,
        api_keys: Some(vec!["peer-secret-key".to_string()]),
        cluster_api_key: Some(CLUSTER_INTERNAL_KEY.to_string()),
        metrics_handle: None,
        rate_limiter: None,
        trust_proxy_headers: false,
        failover: None,
        etl_chain: Vec::new(),
        reassign_appliance_enabled: false,
    };
    let app = build_router(state, &SecurityConfig::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), handle)
}

/// A peer that takes API keys answers a batch probe from an appliance that
/// has none, as it answers a probe of one PV.
#[tokio::test]
async fn test_a_batch_probe_reaches_a_peer_with_keys_from_one_without() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "KEYED:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer_with_auth(peer_reg, peer_storage).await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;

    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/getPVStatus?cluster=true")
        .header("content-type", "application/json")
        .body(Body::from(r#"["KEYED:PV"]"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let text = body_to_string(resp.into_body()).await;
    let results: Vec<serde_json::Value> = serde_json::from_str(&text).unwrap();
    assert_eq!(results.len(), 1, "{text}");
    assert_ne!(results[0]["status"], "Not being archived", "{text}");
}

/// A peer that takes API keys reads its engine's values for an appliance
/// holding the cluster key, and refuses, so said, one holding none.
#[tokio::test]
async fn test_engine_values_of_a_peer_with_keys_need_the_cluster_key() {
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "KEYED:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer_with_auth(peer_reg, peer_storage).await;
    let (keyed_reg, keyed_storage, _keyed_dir) = new_registry_and_storage();
    let keyed = build_cluster_test_app_with_auth(keyed_reg, keyed_storage, &peer_url).await;
    let (bare_reg, bare_storage, _bare_dir) = new_registry_and_storage();
    let bare = build_cluster_test_app(bare_reg, bare_storage, &peer_url).await;

    for endpoint in ["getEngineDataAction", "getDataAtTimeEngine"] {
        for (app, key, refused) in [
            (&keyed, Some("test-cluster-key"), false),
            (&bare, None, true),
        ] {
            let mut req = Request::builder()
                .method("POST")
                .uri(format!("/mgmt/bpl/{endpoint}?timeout=1"))
                .header("content-type", "application/json");
            if let Some(key) = key {
                req = req.header("authorization", format!("Bearer {key}"));
            }
            let req = req.body(Body::from(r#"["KEYED:PV"]"#)).unwrap();
            let json = body_to_json(app.clone().oneshot(req).await.unwrap().into_body()).await;
            let error = json["KEYED:PV"]["error"].as_str().unwrap_or_default();
            assert_eq!(error.contains("401"), refused, "{endpoint}: {json}");
            assert!(json["KEYED:PV"].is_object(), "{endpoint}: {json}");
        }
    }
}

#[tokio::test]
async fn test_cluster_proxy_authenticates_with_internal_key() {
    // Peer has auth enabled — proxied requests authenticate via the shared cluster api_key.
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "AUTH:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer_with_auth(peer_reg.clone(), peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app_with_auth(local_reg, local_storage, &peer_url).await;

    // Pause a PV on the peer — caller authenticates with user key, proxy uses cluster key.
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/mgmt/bpl/pauseArchivingPV?pv=AUTH:PV")
                .header("authorization", "Bearer test-cluster-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Verify PV was actually paused on the peer.
    let record = peer_reg.get_pv("AUTH:PV").unwrap().unwrap();
    assert_eq!(record.status, archiver_core::registry::PvStatus::Paused);
}

#[tokio::test]
async fn test_x_archiver_proxied_header_does_not_bypass_auth() {
    // External clients must NOT be able to bypass auth by adding X-Archiver-Proxied.
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app_with_auth(local_reg, local_storage, &peer_url).await;

    // Send request with X-Archiver-Proxied but NO valid API key — should be rejected.
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/mgmt/bpl/pauseArchivingPV?pv=FAKE:PV")
                .header("X-Archiver-Proxied", "true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn test_cluster_auth_rejects_unauthenticated_caller() {
    // Even with cluster mode, the *caller* must authenticate.
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "AUTH:PV2",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app_with_auth(local_reg, local_storage, &peer_url).await;

    // Pause without API key — should be rejected.
    let resp = app
        .oneshot(get_request("/mgmt/bpl/pauseArchivingPV?pv=AUTH:PV2"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn test_bulk_pause_cluster_with_auth() {
    // Bulk pause with auth: should correctly forward to auth-enabled peer.
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "REMOTE:BulkAuth",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) = start_mock_peer_with_auth(peer_reg.clone(), peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    local_reg
        .register_pv(
            "LOCAL:BulkAuth",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let app = build_cluster_test_app_with_auth(local_reg.clone(), local_storage, &peer_url).await;

    let body = r#"["LOCAL:BulkAuth", "REMOTE:BulkAuth"]"#;
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/pauseArchivingPV")
        .header("content-type", "application/json")
        .header("authorization", "Bearer test-cluster-key")
        .body(Body::from(body))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let arr = json.as_array().unwrap();
    assert_eq!(arr.len(), 2);

    // Verify local PV was paused.
    let local_pv = local_reg.get_pv("LOCAL:BulkAuth").unwrap().unwrap();
    assert_eq!(local_pv.status, archiver_core::registry::PvStatus::Paused);

    // Verify remote PV was paused on the peer.
    let remote_pv = peer_reg.get_pv("REMOTE:BulkAuth").unwrap().unwrap();
    assert_eq!(remote_pv.status, archiver_core::registry::PvStatus::Paused);
}

// --- Per-peer credential tests ---

/// Per-peer key used by the test peer's inbound auth.
const PEER_SPECIFIC_KEY: &str = "peer0-specific-secret";

/// Start a mock peer that accepts a specific per-peer key (not the shared cluster key).
async fn start_mock_peer_with_own_key(
    registry: Arc<PvRegistry>,
    storage: Arc<PlainPbStoragePlugin>,
    inbound_key: &str,
) -> (String, tokio::task::JoinHandle<()>) {
    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let channel_mgr = Arc::new(channel_mgr);
    let repo = Arc::new(RegistryRepository::new(registry));
    let archiver = Arc::new(ChannelArchiverControl::new(channel_mgr));
    let state = AppState {
        storage,
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: archiver.clone(),
        archiver_cmd: archiver,
        cluster: None,
        api_keys: Some(vec!["unused-external".to_string()]),
        cluster_api_key: Some(inbound_key.to_string()),
        metrics_handle: None,
        rate_limiter: None,
        trust_proxy_headers: false,
        failover: None,
        etl_chain: Vec::new(),
        reassign_appliance_enabled: false,
    };
    let app = build_router(state, &SecurityConfig::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn test_cluster_proxy_authenticates_with_per_peer_key() {
    // Peer accepts only PEER_SPECIFIC_KEY as its inbound key.
    // Local appliance has no cluster.api_key fallback — only the per-peer key.
    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    peer_reg
        .register_pv(
            "PPEER:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer_url, _handle) =
        start_mock_peer_with_own_key(peer_reg.clone(), peer_storage, PEER_SPECIFIC_KEY).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let (channel_mgr, _rx) = common::manager(local_reg.clone(), Vec::new(), None).await;
    let channel_mgr = Arc::new(channel_mgr);

    let cluster_config = ClusterConfig {
        identity: ApplianceIdentity {
            name: "local".to_string(),
            mgmt_url: "http://localhost:0/mgmt/bpl".to_string(),
            retrieval_url: "http://localhost:0/retrieval".to_string(),
            engine_url: "http://localhost:0".to_string(),
            etl_url: "http://localhost:0".to_string(),
        },
        cache_ttl_secs: 1,
        peer_timeout_secs: 5,
        peers: vec![PeerConfig {
            name: "peer0".to_string(),
            mgmt_url: format!("{peer_url}/mgmt/bpl"),
            retrieval_url: format!("{peer_url}/retrieval"),
            api_key: Some(PEER_SPECIFIC_KEY.to_string()),
        }],
        api_key: None, // no fallback
        reassign_appliance_enabled: false,
    };

    let repo = Arc::new(RegistryRepository::new(local_reg));
    let archiver = Arc::new(ChannelArchiverControl::new(channel_mgr));
    let state = AppState {
        storage: local_storage,
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: archiver.clone(),
        archiver_cmd: archiver,
        cluster: Some(Arc::new(ClusterClientRouter::new(Arc::new(
            ClusterClient::new(&cluster_config),
        )))),
        api_keys: Some(vec!["caller-key".to_string()]),
        cluster_api_key: None,
        metrics_handle: None,
        rate_limiter: None,
        trust_proxy_headers: false,
        failover: None,
        etl_chain: Vec::new(),
        reassign_appliance_enabled: false,
    };
    let app = build_router(state, &SecurityConfig::default());

    // Pause a PV that only exists on the peer — proxy must use per-peer key.
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/mgmt/bpl/pauseArchivingPV?pv=PPEER:PV")
                .header("authorization", "Bearer caller-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Verify PV was actually paused on the peer.
    let record = peer_reg.get_pv("PPEER:PV").unwrap().unwrap();
    assert_eq!(record.status, archiver_core::registry::PvStatus::Paused);
}

#[tokio::test]
async fn test_different_peers_get_different_keys() {
    const PEER0_KEY: &str = "peer0-key";
    const PEER1_KEY: &str = "peer1-key";

    // Two peers, each with their own inbound key.
    let (peer0_reg, peer0_storage, _peer0_dir) = new_registry_and_storage();
    peer0_reg
        .register_pv(
            "P0:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer0_url, _h0) =
        start_mock_peer_with_own_key(peer0_reg.clone(), peer0_storage, PEER0_KEY).await;

    let (peer1_reg, peer1_storage, _peer1_dir) = new_registry_and_storage();
    peer1_reg
        .register_pv(
            "P1:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (peer1_url, _h1) =
        start_mock_peer_with_own_key(peer1_reg.clone(), peer1_storage, PEER1_KEY).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let (channel_mgr, _rx) = common::manager(local_reg.clone(), Vec::new(), None).await;
    let channel_mgr = Arc::new(channel_mgr);

    let cluster_config = ClusterConfig {
        identity: ApplianceIdentity {
            name: "local".to_string(),
            mgmt_url: "http://localhost:0/mgmt/bpl".to_string(),
            retrieval_url: "http://localhost:0/retrieval".to_string(),
            engine_url: "http://localhost:0".to_string(),
            etl_url: "http://localhost:0".to_string(),
        },
        cache_ttl_secs: 1,
        peer_timeout_secs: 5,
        peers: vec![
            PeerConfig {
                name: "peer0".to_string(),
                mgmt_url: format!("{peer0_url}/mgmt/bpl"),
                retrieval_url: format!("{peer0_url}/retrieval"),
                api_key: Some(PEER0_KEY.to_string()),
            },
            PeerConfig {
                name: "peer1".to_string(),
                mgmt_url: format!("{peer1_url}/mgmt/bpl"),
                retrieval_url: format!("{peer1_url}/retrieval"),
                api_key: Some(PEER1_KEY.to_string()),
            },
        ],
        api_key: None,
        reassign_appliance_enabled: false,
    };

    let repo = Arc::new(RegistryRepository::new(local_reg));
    let archiver = Arc::new(ChannelArchiverControl::new(channel_mgr));
    let state = AppState {
        storage: local_storage,
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: archiver.clone(),
        archiver_cmd: archiver,
        cluster: Some(Arc::new(ClusterClientRouter::new(Arc::new(
            ClusterClient::new(&cluster_config),
        )))),
        api_keys: Some(vec!["caller-key".to_string()]),
        cluster_api_key: None,
        metrics_handle: None,
        rate_limiter: None,
        trust_proxy_headers: false,
        failover: None,
        etl_chain: Vec::new(),
        reassign_appliance_enabled: false,
    };
    let app = build_router(state, &SecurityConfig::default());

    // Pause PV on peer0 — must use PEER0_KEY.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/mgmt/bpl/pauseArchivingPV?pv=P0:PV")
                .header("authorization", "Bearer caller-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let record = peer0_reg.get_pv("P0:PV").unwrap().unwrap();
    assert_eq!(record.status, archiver_core::registry::PvStatus::Paused);

    // Pause PV on peer1 — must use PEER1_KEY.
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/mgmt/bpl/pauseArchivingPV?pv=P1:PV")
                .header("authorization", "Bearer caller-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let record = peer1_reg.get_pv("P1:PV").unwrap().unwrap();
    assert_eq!(record.status, archiver_core::registry::PvStatus::Paused);
}

#[tokio::test]
async fn test_reassign_appliance_sends_samples_two_tiers_share_once() {
    use archiver_core::storage::partition::PartitionGranularity;
    use archiver_core::storage::tiered::TieredStorage;
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg.clone(), peer_storage.clone()).await;

    let local_dir = tempfile::tempdir().unwrap();
    let tier = |name: &str, granularity| {
        Arc::new(PlainPbStoragePlugin::new(
            name,
            local_dir.path().join(name),
            granularity,
        ))
    };
    let local = Arc::new(TieredStorage {
        sts: tier("STS", PartitionGranularity::Hour),
        mts: tier("MTS", PartitionGranularity::Day),
        lts: tier("LTS", PartitionGranularity::Year),
    });
    let t0 = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_710_000_000);
    let stamps: Vec<_> = (0..5)
        .map(|i| t0 + std::time::Duration::from_secs(i))
        .collect();
    for at in &stamps {
        let sample = ArchiverSample::new(*at, ArchiverValue::ScalarDouble(1.0));
        for t in [local.mts.as_ref(), local.sts.as_ref()] {
            t.append_event("MOVE:Dup", ArchDbType::ScalarDouble, &sample)
                .await
                .unwrap();
        }
    }
    local.flush_writes().await.unwrap();
    let local_reg = Arc::new(PvRegistry::in_memory().unwrap());
    local_reg
        .register_pv(
            "MOVE:Dup",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let app = build_cluster_test_app_with(local_reg, local, &peer_url, true).await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/reassignAppliance?pv=MOVE:Dup&appliance=peer0",
        ))
        .await
        .unwrap();
    let status = resp.status();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        body_to_string(resp.into_body()).await
    );
    peer_storage.flush_writes().await.unwrap();
    let mut got = Vec::new();
    for mut s in peer_storage
        .get_data(
            "MOVE:Dup",
            std::time::UNIX_EPOCH,
            std::time::SystemTime::now(),
        )
        .await
        .unwrap()
    {
        while let Some(sample) = s.next_event().unwrap() {
            got.push(sample.timestamp);
        }
    }
    assert_eq!(got, stamps);
}

/// Reassigns `pv`, kept in `local`'s tiers, and gives the times of the
/// samples the peer stored and whether any partition of it stays here.
async fn reassigned(
    local: Arc<archiver_core::storage::tiered::TieredStorage>,
    pv: &str,
) -> (Vec<std::time::SystemTime>, bool) {
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::ArchDbType;

    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage.clone()).await;
    let local_reg = Arc::new(PvRegistry::in_memory().unwrap());
    local_reg
        .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    let app = build_cluster_test_app_with(local_reg, local.clone(), &peer_url, true).await;
    let uri = format!("/mgmt/bpl/reassignAppliance?pv={pv}&appliance=peer0");
    let resp = app.oneshot(get_request(&uri)).await.unwrap();
    let status = resp.status();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        body_to_string(resp.into_body()).await
    );
    let mut got = Vec::new();
    for mut s in peer_storage.read_all_pv_data(pv).await.unwrap() {
        while let Some(sample) = s.next_event().unwrap() {
            got.push(sample.timestamp);
        }
    }
    let left = !local.read_all_pv_data(pv).await.unwrap().is_empty();
    (got, left)
}

fn tiered_in(
    dir: &std::path::Path,
    flags: Arc<archiver_core::flags::NamedFlags>,
) -> Arc<archiver_core::storage::tiered::TieredStorage> {
    use archiver_core::storage::partition::PartitionGranularity;
    let tier = |name: &str, granularity| {
        Arc::new(
            PlainPbStoragePlugin::new(name, dir.join(name), granularity)
                .with_named_flags(flags.clone()),
        )
    };
    Arc::new(archiver_core::storage::tiered::TieredStorage {
        sts: tier("STS", PartitionGranularity::Hour),
        mts: tier("MTS", PartitionGranularity::Day),
        lts: tier("LTS", PartitionGranularity::Year),
    })
}

/// A reassign hands over what a tier skipped for retrieval holds, as it
/// deletes that tier's partitions too.
#[tokio::test]
async fn test_reassign_appliance_hands_over_a_tier_skipped_for_retrieval() {
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let dir = tempfile::tempdir().unwrap();
    let flags = Arc::new(archiver_core::flags::NamedFlags::default());
    flags.set("SKIP_LTS_FOR_RETRIEVAL", true);
    let local = tiered_in(dir.path(), flags);
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_600_000_000);
    let sample = ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0));
    local
        .lts
        .append_event("MOVE:Old", ArchDbType::ScalarDouble, &sample)
        .await
        .unwrap();
    assert_eq!(reassigned(local, "MOVE:Old").await, (vec![at], false));
}

/// A reassign hands over a sample stamped days ahead, as it deletes the
/// partition holding it too.
#[tokio::test]
async fn test_reassign_appliance_hands_over_a_sample_stamped_ahead() {
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let dir = tempfile::tempdir().unwrap();
    let local = tiered_in(dir.path(), Arc::default());
    let now = std::time::SystemTime::now();
    let ahead = std::time::UNIX_EPOCH
        + std::time::Duration::from_secs(
            (now + std::time::Duration::from_secs(2 * 86_400))
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        );
    let sample = ArchiverSample::new(ahead, ArchiverValue::ScalarDouble(1.0));
    local
        .sts
        .append_event("MOVE:Ahead", ArchDbType::ScalarDouble, &sample)
        .await
        .unwrap();
    assert_eq!(reassigned(local, "MOVE:Ahead").await, (vec![ahead], false));
}

/// reassignAppliance reads the PV's samples, hands them over and deletes
/// them while no ETL move of the PV is in flight: a move between one
/// tier's copy and the other's delete hides samples from the read, which
/// the delete would then remove for good.
#[tokio::test]
async fn test_reassign_appliance_reads_and_deletes_while_no_move_of_the_pv_runs() {
    use archiver_core::etl::executor::EtlExecutor;
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg.clone(), peer_storage).await;

    let (local_reg, local_storage, local_dir) = new_registry_and_storage();
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_710_000_000);
    local_storage
        .append_event(
            "MOVE:Held",
            ArchDbType::ScalarDouble,
            &ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0)),
        )
        .await
        .unwrap();
    local_storage.flush_writes().await.unwrap();
    local_reg
        .register_pv(
            "MOVE:Held",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let mts = Arc::new(PlainPbStoragePlugin::new(
        "mts",
        local_dir.path().join("mts"),
        PartitionGranularity::Day,
    ));
    let executor = Arc::new(EtlExecutor::new(local_storage.clone(), mts, 3600, 5, 3));
    let locks = executor.pv_locks();
    let app = build_cluster_test_app_with_etl(
        local_reg.clone(),
        local_storage.clone(),
        &peer_url,
        true,
        vec![executor],
    )
    .await;

    let in_flight_move = locks.lock("MOVE:Held").await;
    let request = tokio::spawn(async move {
        app.oneshot(get_request(
            "/mgmt/bpl/reassignAppliance?pv=MOVE:Held&appliance=peer0",
        ))
        .await
        .unwrap()
    });
    // A pause takes about 1.5 s here.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert!(!request.is_finished(), "answered during the move");
    assert_ne!(
        local_reg.get_pv("MOVE:Held").unwrap().unwrap().status,
        archiver_core::registry::PvStatus::Paused,
        "paused during the move"
    );
    assert!(
        peer_reg.get_pv("MOVE:Held").unwrap().is_none(),
        "handed over during the move"
    );
    drop(in_flight_move);
    let resp = tokio::time::timeout(std::time::Duration::from_secs(5), request)
        .await
        .expect("answered once the PV's files are free")
        .unwrap();
    let status = resp.status();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        body_to_string(resp.into_body()).await
    );
    assert!(peer_reg.get_pv("MOVE:Held").unwrap().is_some());
    assert!(!local_storage.file_path_for("MOVE:Held", at).exists());
}

/// The bundle carries samples as storage writes them: a NaN, an infinity
/// and a sample's field values reach the peer, which the source then
/// deletes its copy for.
#[tokio::test]
async fn test_reassign_appliance_hands_over_every_value() {
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg.clone(), peer_storage.clone()).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let t0 = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_710_000_000);
    let mut sent = Vec::new();
    for (i, v) in [1.0, f64::NAN, f64::INFINITY].into_iter().enumerate() {
        let mut sample = ArchiverSample::new(
            t0 + std::time::Duration::from_secs(i as u64),
            ArchiverValue::ScalarDouble(v),
        );
        if i == 1 {
            sample.field_values = vec![("HIHI".to_string(), "5".to_string())];
        }
        local_storage
            .append_event("MOVE:Values", ArchDbType::ScalarDouble, &sample)
            .await
            .unwrap();
        sent.push(sample);
    }
    local_storage.flush_writes().await.unwrap();
    local_reg
        .register_pv(
            "MOVE:Values",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let app = build_cluster_test_app_with(local_reg, local_storage.clone(), &peer_url, true).await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/reassignAppliance?pv=MOVE:Values&appliance=peer0",
        ))
        .await
        .unwrap();
    let status = resp.status();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        body_to_string(resp.into_body()).await
    );
    let mut got = Vec::new();
    for mut s in peer_storage
        .get_data(
            "MOVE:Values",
            std::time::UNIX_EPOCH,
            std::time::SystemTime::now(),
        )
        .await
        .unwrap()
    {
        while let Some(sample) = s.next_event().unwrap() {
            got.push(sample);
        }
    }
    let shape = |s: &ArchiverSample| {
        let ArchiverValue::ScalarDouble(v) = s.value else {
            panic!("{:?}", s.value)
        };
        (s.timestamp, v.to_bits(), s.field_values.clone())
    };
    assert_eq!(
        got.iter().map(shape).collect::<Vec<_>>(),
        sent.iter().map(shape).collect::<Vec<_>>()
    );
    assert!(!local_storage.file_path_for("MOVE:Values", t0).exists());
}

/// A reassign hands its PV over whatever another PV's writer meets: one
/// whose file is gone fails a flush of every PV's.
#[tokio::test]
async fn test_reassign_appliance_is_not_failed_by_another_pvs_writer() {
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage.clone()).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_710_000_000);
    let sample = ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0));
    for pv in ["MOVE:Clean", "OTHER:Pv"] {
        local_storage
            .append_event(pv, ArchDbType::ScalarDouble, &sample)
            .await
            .unwrap();
    }
    std::fs::remove_file(local_storage.file_path_for("OTHER:Pv", at)).unwrap();
    local_reg
        .register_pv(
            "MOVE:Clean",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let app = build_cluster_test_app_with(local_reg, local_storage.clone(), &peer_url, true).await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/reassignAppliance?pv=MOVE:Clean&appliance=peer0",
        ))
        .await
        .unwrap();
    let status = resp.status();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        body_to_string(resp.into_body()).await
    );
    assert!(peer_storage.file_path_for("MOVE:Clean", at).exists());
    assert!(!local_storage.file_path_for("MOVE:Clean", at).exists());
}

/// A peer that stores fewer samples than it was sent, as an older one
/// skipping those it cannot decode does, leaves the source its data.
#[tokio::test]
async fn test_reassign_appliance_keeps_the_data_a_peer_did_not_store() {
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let peer = axum::Router::new().route(
        "/mgmt/bpl/receivePVMigration",
        axum::routing::post(|| async {
            axum::Json(serde_json::json!({"status": "ok", "samplesReceived": 0}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_url = format!("http://{}", listener.local_addr().unwrap());
    let _peer = tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_710_000_000);
    local_storage
        .append_event(
            "MOVE:Kept",
            ArchDbType::ScalarDouble,
            &ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0)),
        )
        .await
        .unwrap();
    local_storage.flush_writes().await.unwrap();
    local_reg
        .register_pv(
            "MOVE:Kept",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let app =
        build_cluster_test_app_with(local_reg.clone(), local_storage.clone(), &peer_url, true)
            .await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/reassignAppliance?pv=MOVE:Kept&appliance=peer0",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    assert!(local_storage.file_path_for("MOVE:Kept", at).exists());
    // The peer holds what it stored: the PV stays paused here.
    let row = local_reg.get_pv("MOVE:Kept").unwrap().unwrap();
    assert_eq!(row.status, archiver_core::registry::PvStatus::Paused);
}

/// A peer that refuses a reassign (a 4xx) took none of the PV: it
/// archives here again as it did, not left paused. A peer that failed (a
/// 5xx, its own or a proxy's) may hold a part, so it stays paused here.
#[tokio::test]
async fn test_reassign_appliance_resumes_the_pv_only_after_a_refusal() {
    use archiver_core::registry::PvStatus;
    for (answer, left) in [
        (StatusCode::CONFLICT, PvStatus::Active),
        (StatusCode::INTERNAL_SERVER_ERROR, PvStatus::Paused),
        (StatusCode::GATEWAY_TIMEOUT, PvStatus::Paused),
    ] {
        let peer = axum::Router::new().route(
            "/mgmt/bpl/receivePVMigration",
            axum::routing::post(move || async move { (answer, "not taken") }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_url = format!("http://{}", listener.local_addr().unwrap());
        let _peer = tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });

        let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
        local_reg
            .register_pv(
                "MOVE:Refused",
                archiver_core::types::ArchDbType::ScalarDouble,
                &SampleMode::Monitor,
                1,
            )
            .unwrap();
        let app =
            build_cluster_test_app_with(local_reg.clone(), local_storage.clone(), &peer_url, true)
                .await;

        let resp = app
            .oneshot(get_request(
                "/mgmt/bpl/reassignAppliance?pv=MOVE:Refused&appliance=peer0",
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_GATEWAY, "{answer}");
        let row = local_reg.get_pv("MOVE:Refused").unwrap().unwrap();
        assert_eq!(row.status, left, "{answer}");
    }
}

/// A reassigned PV's aliases go with it: the peer has them, this
/// appliance none.
#[tokio::test]
async fn test_reassign_appliance_carries_the_pvs_aliases() {
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg.clone(), peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_710_000_000);
    local_storage
        .append_event(
            "MOVE:Named",
            ArchDbType::ScalarDouble,
            &ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0)),
        )
        .await
        .unwrap();
    local_storage.flush_writes().await.unwrap();
    local_reg
        .register_pv(
            "MOVE:Named",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    local_reg.add_alias("MOVE:Nick", "MOVE:Named").unwrap();
    let app =
        build_cluster_test_app_with(local_reg.clone(), local_storage.clone(), &peer_url, true)
            .await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/reassignAppliance?pv=MOVE:Named&appliance=peer0",
        ))
        .await
        .unwrap();
    let status = resp.status();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        body_to_string(resp.into_body()).await
    );
    assert_eq!(peer_reg.aliases_for("MOVE:Named").unwrap(), ["MOVE:Nick"]);
    assert!(local_reg.get_pv("MOVE:Nick").unwrap().is_none());
    assert!(local_reg.get_pv("MOVE:Named").unwrap().is_none());
}

/// A peer that takes a reassign only once `release` is notified, after
/// telling `arrived`, and then says it archives `moved`; or that refuses
/// it. The aliases removeAlias sent it are in `removed`.
struct HeldReassignPeer {
    url: String,
    arrived: tokio::sync::mpsc::Receiver<()>,
    release: Arc<tokio::sync::Notify>,
    removed: Arc<std::sync::Mutex<Vec<String>>>,
}

async fn start_held_reassign_peer(moved: &'static str, takes: bool) -> HeldReassignPeer {
    use axum::response::IntoResponse;
    use std::sync::atomic::{AtomicBool, Ordering};
    type Params = axum::extract::Query<std::collections::HashMap<String, String>>;
    let (arrived_tx, arrived) = tokio::sync::mpsc::channel::<()>(1);
    let release = Arc::new(tokio::sync::Notify::new());
    let took = Arc::new(AtomicBool::new(false));
    let removed: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
    let status = {
        let took = took.clone();
        move |pv: &str| {
            let status = match pv == moved && took.load(Ordering::SeqCst) {
                true => "Being archived",
                false => "Not being archived",
            };
            serde_json::json!({"pvName": pv, "status": status})
        }
    };
    let peer = {
        let (status_get, status_post) = (status.clone(), status);
        let (release, removed) = (release.clone(), removed.clone());
        axum::Router::new()
            .route(
                "/mgmt/bpl/getPVStatus",
                axum::routing::get(
                    move |q: Params| async move { axum::Json(status_get(&q["pv"])) },
                )
                .post(
                    move |axum::Json(names): axum::Json<Vec<String>>| async move {
                        axum::Json(names.iter().map(|pv| status_post(pv)).collect::<Vec<_>>())
                    },
                ),
            )
            .route(
                "/mgmt/bpl/receivePVMigration",
                axum::routing::post(move |axum::Json(bundle): axum::Json<serde_json::Value>| {
                    let (arrived_tx, release, took) =
                        (arrived_tx.clone(), release.clone(), took.clone());
                    async move {
                        arrived_tx.send(()).await.unwrap();
                        release.notified().await;
                        if !takes {
                            return (StatusCode::CONFLICT, "not taken").into_response();
                        }
                        took.store(true, Ordering::SeqCst);
                        axum::Json(serde_json::json!({
                            "status": "ok",
                            "samplesReceived": 0,
                            "aliases": bundle["aliases"],
                        }))
                        .into_response()
                    }
                }),
            )
            .route(
                "/mgmt/bpl/removeAlias",
                axum::routing::get(move |q: Params| {
                    removed.lock().unwrap().push(q["aliasname"].clone());
                    async { axum::Json(serde_json::json!({"status": "ok"})) }
                }),
            )
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });
    HeldReassignPeer {
        url,
        arrived,
        release,
        removed,
    }
}

fn post_json_request(uri: &str, body: serde_json::Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

fn register_scalar(reg: &PvRegistry, pv: &str) {
    reg.register_pv(
        pv,
        archiver_core::types::ArchDbType::ScalarDouble,
        &SampleMode::Monitor,
        1,
    )
    .unwrap();
}

/// A change written while its PV is reassigned waits for the reassign,
/// and is then answered by what is here and at the peer: an alias added
/// by addAlias, putPVTypeInfo or importConfig is not left here naming a
/// PV gone to the peer, where no removeAlias sent to the PV's owner
/// reaches it; an alias of it is not pointed elsewhere for the peer to
/// hold it too; the PV's name is not written back here, by
/// putPVTypeInfo, importConfig, renamePV or addAlias; and a change of the
/// PV itself is answered 409, to be sent again where it went, not done
/// or refused as of a PV never here.
#[tokio::test]
async fn test_a_change_sent_during_a_reassign_waits_for_it() {
    let mut peer = start_held_reassign_peer("MOVE:X", true).await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    register_scalar(&local_reg, "MOVE:X");
    register_scalar(&local_reg, "MOVE:Y");
    register_scalar(&local_reg, "MOVE:P");
    local_reg
        .set_status("MOVE:P", archiver_core::registry::PvStatus::Paused)
        .unwrap();
    local_reg.add_alias("MOVE:AL0", "MOVE:X").unwrap();
    let app = build_cluster_test_app_with(local_reg.clone(), local_storage, &peer.url, true).await;

    let reassign = tokio::spawn(app.clone().oneshot(get_request(
        "/mgmt/bpl/reassignAppliance?pv=MOVE:X&appliance=peer0",
    )));
    peer.arrived.recv().await.unwrap();
    let alias = tokio::spawn(app.clone().oneshot(get_request(
        "/mgmt/bpl/addAlias?pv=MOVE:X&aliasname=MOVE:AL",
    )));
    let typed = tokio::spawn(app.clone().oneshot(post_json_request(
        "/mgmt/bpl/putPVTypeInfo?pv=MOVE:AL2&createnew=true",
        serde_json::json!({"DBRType": 6, "aliasFor": "MOVE:X"}),
    )));
    let retargeted = tokio::spawn(app.clone().oneshot(post_json_request(
        "/mgmt/bpl/putPVTypeInfo?pv=MOVE:AL0&override=true",
        serde_json::json!({"aliasFor": "MOVE:Y"}),
    )));
    let rewritten = tokio::spawn(app.clone().oneshot(post_json_request(
        "/mgmt/bpl/putPVTypeInfo?pv=MOVE:X&override=true",
        serde_json::json!({"archiveFields": ["HIHI"]}),
    )));
    let imported = tokio::spawn(app.clone().oneshot(post_json_request(
        "/mgmt/bpl/importConfig",
        serde_json::json!([{
            "pvName": "MOVE:AL3",
            "DBRType": 6,
            "samplingMethod": "Monitor",
            "samplingPeriod": 0.0,
            "elementCount": 1,
            "status": "alias",
            "aliasFor": "MOVE:X",
        }, {
            "pvName": "MOVE:X",
            "DBRType": 6,
            "samplingMethod": "Monitor",
            "samplingPeriod": 0.0,
            "elementCount": 1,
            "status": "paused",
        }]),
    )));
    let renamed = tokio::spawn(
        app.clone()
            .oneshot(get_request("/mgmt/bpl/renamePV?pv=MOVE:P&newname=MOVE:X")),
    );
    let changed: Vec<_> = [
        "/mgmt/bpl/modifyMetaFields?pv=MOVE:X&command=add,HIHI",
        "/mgmt/bpl/pauseArchivingPV?pv=MOVE:X",
        "/mgmt/bpl/resumeArchivingPV?pv=MOVE:X",
        "/mgmt/bpl/deletePV?pv=MOVE:X",
        "/mgmt/bpl/changeArchivalParameters?pv=MOVE:X&samplingperiod=2&samplingmethod=SCAN",
        "/mgmt/bpl/changeTypeForPV?pv=MOVE:X&newtype=5",
        "/mgmt/bpl/renamePV?pv=MOVE:X&newname=MOVE:New",
        "/mgmt/bpl/reassignAppliance?pv=MOVE:X&appliance=peer0",
    ]
    .into_iter()
    .map(|uri| (uri, tokio::spawn(app.clone().oneshot(get_request(uri)))))
    .collect();
    let named =
        tokio::spawn(app.oneshot(get_request("/mgmt/bpl/addAlias?pv=MOVE:Y&aliasname=MOVE:X")));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    peer.release.notify_one();

    let resp = reassign.await.unwrap().unwrap();
    let status = resp.status();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        body_to_string(resp.into_body()).await
    );
    let resp = alias.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let resp = typed.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let resp = retargeted.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    let resp = rewritten.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    let resp = imported.await.unwrap().unwrap();
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["imported"], 0, "{json}");
    assert!(
        json["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e.as_str().unwrap().contains("MOVE:X is already archived")),
        "{json}"
    );
    let resp = renamed.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    for (uri, change) in changed {
        let resp = change.await.unwrap().unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT, "{uri}");
    }
    let resp = named.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    for name in [
        "MOVE:AL", "MOVE:AL0", "MOVE:AL2", "MOVE:AL3", "MOVE:X", "MOVE:New",
    ] {
        assert!(local_reg.get_pv(name).unwrap().is_none(), "{name}");
    }
}

/// An alias of a name an import holds waits for the import, and is then
/// refused, not written over or over it.
#[tokio::test]
async fn test_an_alias_of_a_name_an_import_holds_waits_for_it() {
    let mut peer = start_held_reassign_peer("MOVE:X", false).await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    register_scalar(&local_reg, "MOVE:X");
    register_scalar(&local_reg, "MOVE:Y");
    let app = build_cluster_test_app_with(local_reg.clone(), local_storage, &peer.url, true).await;

    let reassign = tokio::spawn(app.clone().oneshot(get_request(
        "/mgmt/bpl/reassignAppliance?pv=MOVE:X&appliance=peer0",
    )));
    peer.arrived.recv().await.unwrap();
    let imported = tokio::spawn(app.clone().oneshot(post_json_request(
        "/mgmt/bpl/importConfig",
        serde_json::json!([{
            "pvName": "MOVE:AL",
            "DBRType": 6,
            "samplingMethod": "Monitor",
            "samplingPeriod": 0.0,
            "elementCount": 1,
            "status": "alias",
            "aliasFor": "MOVE:X",
        }]),
    )));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let named = tokio::spawn(app.oneshot(get_request(
        "/mgmt/bpl/addAlias?pv=MOVE:Y&aliasname=MOVE:AL",
    )));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!named.is_finished());
    peer.release.notify_one();

    let resp = reassign.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    let resp = imported.await.unwrap().unwrap();
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["imported"], 1, "{json}");
    let resp = named.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let alias = local_reg.get_pv("MOVE:AL").unwrap().unwrap();
    assert_eq!(alias.alias_for.as_deref(), Some("MOVE:X"));
}

/// An alias of a name a new type info holds waits while the type info
/// asks the peers, and is then refused, not written over or over it.
#[tokio::test]
async fn test_an_alias_of_a_name_a_type_info_holds_waits_for_it() {
    type Params = axum::extract::Query<std::collections::HashMap<String, String>>;
    let (asked_tx, mut asked) = tokio::sync::mpsc::channel::<()>(1);
    let release = Arc::new(tokio::sync::Notify::new());
    let unknown = |pv: &str| serde_json::json!({"pvName": pv, "status": "Not being archived"});
    let peer = {
        let release = release.clone();
        axum::Router::new().route(
            "/mgmt/bpl/getPVStatus",
            axum::routing::get(move |q: Params| async move { axum::Json(unknown(&q["pv"])) }).post(
                move |axum::Json(names): axum::Json<Vec<String>>| {
                    let (asked_tx, release) = (asked_tx.clone(), release.clone());
                    async move {
                        if names.iter().any(|n| n == "RACE:AL.HIHI") {
                            asked_tx.send(()).await.unwrap();
                            release.notified().await;
                        }
                        axum::Json(names.iter().map(|pv| unknown(pv)).collect::<Vec<_>>())
                    }
                },
            ),
        )
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    register_scalar(&local_reg, "RACE:X");
    register_scalar(&local_reg, "RACE:Y");
    local_reg
        .update_archive_fields("RACE:X", &["HIHI".to_string()])
        .unwrap();
    let app = build_cluster_test_app_with(local_reg.clone(), local_storage, &peer_url, true).await;

    let typed = tokio::spawn(app.clone().oneshot(post_json_request(
        "/mgmt/bpl/putPVTypeInfo?pv=RACE:AL&createnew=true",
        serde_json::json!({"DBRType": 6, "aliasFor": "RACE:X"}),
    )));
    asked.recv().await.unwrap();
    let named = tokio::spawn(app.oneshot(get_request(
        "/mgmt/bpl/addAlias?pv=RACE:Y&aliasname=RACE:AL",
    )));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!named.is_finished());
    release.notify_one();

    let resp = typed.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let resp = named.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let alias = local_reg.get_pv("RACE:AL").unwrap().unwrap();
    assert_eq!(alias.alias_for.as_deref(), Some("RACE:X"));
}

/// appendAndAliasPV asks the peers about its alias name again once it
/// holds it, its PV started: a name a peer took meanwhile is refused and
/// the PV rolled back.
#[tokio::test]
async fn test_append_and_alias_pv_asks_about_its_alias_under_its_hold() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    type Params = axum::extract::Query<std::collections::HashMap<String, String>>;
    let asks = Arc::new(AtomicUsize::new(0));
    let status = {
        let asks = asks.clone();
        move |pv: &str| {
            let taken = pv == "APP:AL" && asks.fetch_add(1, Ordering::SeqCst) > 0;
            let status = match taken {
                true => "Being archived",
                false => "Not being archived",
            };
            serde_json::json!({"pvName": pv, "status": status})
        }
    };
    let (status_get, status_post) = (status.clone(), status);
    let peer = axum::Router::new().route(
        "/mgmt/bpl/getPVStatus",
        axum::routing::get(move |q: Params| async move { axum::Json(status_get(&q["pv"])) }).post(
            move |axum::Json(names): axum::Json<Vec<String>>| async move {
                axum::Json(names.iter().map(|pv| status_post(pv)).collect::<Vec<_>>())
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    // What the engine's archive_pv leaves in the registry.
    register_scalar(&local_reg, "APP:PV");
    let engine = Arc::new(archiver_api::services::fakes::FakeArchiverControl::new());
    let mut state = cluster_test_state(
        local_reg.clone(),
        local_storage,
        &[&peer_url],
        false,
        Vec::new(),
    )
    .await;
    state.archiver_query = engine.clone();
    state.archiver_cmd = engine;
    let app = build_router(state, &SecurityConfig::default());

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/appendAndAliasPV?pv=APP:PV&aliasname=APP:AL",
        ))
        .await
        .unwrap();
    let status = resp.status();
    let text = body_to_string(resp.into_body()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
    assert!(text.contains("APP:AL is already archived"), "{text}");
    assert_eq!(asks.load(Ordering::SeqCst), 2);
    assert!(local_reg.get_pv("APP:AL").unwrap().is_none());
}

/// An import holds its records a hundred at a time: one whose later
/// records wait on a reassign does not keep the PVs it already wrote
/// from their other changes meanwhile.
#[tokio::test]
async fn test_a_long_import_does_not_hold_what_it_already_wrote() {
    let mut peer = start_held_reassign_peer("MOVE:X", true).await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    register_scalar(&local_reg, "MOVE:X");
    let app = build_cluster_test_app_with(local_reg.clone(), local_storage, &peer.url, true).await;

    let reassign = tokio::spawn(app.clone().oneshot(get_request(
        "/mgmt/bpl/reassignAppliance?pv=MOVE:X&appliance=peer0",
    )));
    peer.arrived.recv().await.unwrap();
    let record = |pv: &str| {
        serde_json::json!({
            "pvName": pv,
            "DBRType": 6,
            "samplingMethod": "Monitor",
            "samplingPeriod": 0.0,
            "elementCount": 1,
            "status": "paused",
        })
    };
    let records: Vec<_> = (0..100)
        .map(|i| record(&format!("LONG:{i:03}")))
        .chain([record("MOVE:X")])
        .collect();
    let imported = tokio::spawn(app.clone().oneshot(post_json_request(
        "/mgmt/bpl/importConfig",
        serde_json::Value::Array(records),
    )));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while local_reg.get_pv("LONG:099").unwrap().is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "the first records were not written"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let paused = app.oneshot(get_request("/mgmt/bpl/pauseArchivingPV?pv=LONG:000"));
    let resp = tokio::time::timeout(std::time::Duration::from_secs(5), paused)
        .await
        .expect("the pause waited for the rest of the import")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    peer.release.notify_one();

    let resp = reassign.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let resp = imported.await.unwrap().unwrap();
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["imported"], 100, "{json}");
    assert!(local_reg.get_pv("MOVE:X").unwrap().is_none());
}

/// A pause that waited while its PV left and an alias took the name acts
/// on no alias: it answers 409, to be sent again.
#[tokio::test]
async fn test_a_pause_of_a_pv_that_became_an_alias_meanwhile_is_refused() {
    // The peer takes MOVE:X but answers it does not archive it, which
    // leaves the name free for the alias.
    let mut peer = start_held_reassign_peer("MOVE:None", true).await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    register_scalar(&local_reg, "MOVE:X");
    register_scalar(&local_reg, "MOVE:Y");
    let app = build_cluster_test_app_with(local_reg.clone(), local_storage, &peer.url, true).await;

    let reassign = tokio::spawn(app.clone().oneshot(get_request(
        "/mgmt/bpl/reassignAppliance?pv=MOVE:X&appliance=peer0",
    )));
    peer.arrived.recv().await.unwrap();
    let named = tokio::spawn(
        app.clone()
            .oneshot(get_request("/mgmt/bpl/addAlias?pv=MOVE:Y&aliasname=MOVE:X")),
    );
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let paused = tokio::spawn(app.oneshot(get_request("/mgmt/bpl/pauseArchivingPV?pv=MOVE:X")));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    peer.release.notify_one();

    let resp = reassign.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let resp = named.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let resp = paused.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    let alias = local_reg.get_pv("MOVE:X").unwrap().unwrap();
    assert_eq!(alias.alias_for.as_deref(), Some("MOVE:Y"));
    assert_eq!(alias.status, archiver_core::registry::PvStatus::Alias);
}

/// An alias removed while its PV is reassigned is removed where the
/// reassign took it, not here only, for the peer to keep it.
#[tokio::test]
async fn test_an_alias_removed_during_a_reassign_is_removed_where_it_went() {
    let mut peer = start_held_reassign_peer("MOVE:Y", true).await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    register_scalar(&local_reg, "MOVE:Y");
    local_reg.add_alias("MOVE:OLD", "MOVE:Y").unwrap();
    let app = build_cluster_test_app_with(local_reg.clone(), local_storage, &peer.url, true).await;

    let reassign = tokio::spawn(app.clone().oneshot(get_request(
        "/mgmt/bpl/reassignAppliance?pv=MOVE:Y&appliance=peer0",
    )));
    peer.arrived.recv().await.unwrap();
    let removal = tokio::spawn(app.oneshot(get_request(
        "/mgmt/bpl/removeAlias?pv=MOVE:Y&aliasname=MOVE:OLD",
    )));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    peer.release.notify_one();

    let resp = reassign.await.unwrap().unwrap();
    let status = resp.status();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        body_to_string(resp.into_body()).await
    );
    let resp = removal.await.unwrap().unwrap();
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["status"], "ok", "{json}");
    assert_eq!(*peer.removed.lock().unwrap(), ["MOVE:OLD"]);
    assert!(local_reg.get_pv("MOVE:OLD").unwrap().is_none());
}

/// An alias removed while its PV is reassigned to this appliance is
/// removed here, where it arrived while the request went to the peer.
#[tokio::test]
async fn test_an_alias_removed_while_its_pv_comes_here_is_removed_here() {
    use std::sync::atomic::{AtomicBool, Ordering};
    type Params = axum::extract::Query<std::collections::HashMap<String, String>>;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let gave = Arc::new(AtomicBool::new(false));
    let peer = {
        let (gave_status, gave, reg) = (gave.clone(), gave.clone(), local_reg.clone());
        axum::Router::new()
            .route(
                "/mgmt/bpl/getPVStatus",
                axum::routing::get(move |q: Params| {
                    let status = match q["pv"] == "COME:T" && !gave_status.load(Ordering::SeqCst) {
                        true => "Being archived",
                        false => "Not being archived",
                    };
                    async move { axum::Json(serde_json::json!({"pvName": q["pv"], "status": status})) }
                }),
            )
            // The peer hands the PV and its alias over as the request
            // reaches it, and no longer holds them.
            .route(
                "/mgmt/bpl/removeAlias",
                axum::routing::get(move || {
                    reg.register_pv(
                        "COME:T",
                        archiver_core::types::ArchDbType::ScalarDouble,
                        &SampleMode::Monitor,
                        1,
                    )
                    .unwrap();
                    reg.add_alias("COME:AL", "COME:T").unwrap();
                    gave.store(true, Ordering::SeqCst);
                    async { (StatusCode::MISDIRECTED_REQUEST, "not here") }
                }),
            )
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });
    let app = build_cluster_test_app_with(local_reg.clone(), local_storage, &peer_url, true).await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/removeAlias?pv=COME:T&aliasname=COME:AL",
        ))
        .await
        .unwrap();
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["status"], "ok", "{json}");
    assert!(local_reg.get_pv("COME:AL").unwrap().is_none());
    assert!(local_reg.get_pv("COME:T").unwrap().is_some());
}

/// A registry this appliance cannot read is not answered as one without
/// the name: a peer asking whether it holds a name, or sending it a
/// request, gets an error, not "Not being archived" or 421, on which the
/// peer would take the name itself.
#[tokio::test]
async fn test_an_unreadable_registry_is_not_answered_as_empty() {
    let (_, local_storage, local_dir) = new_registry_and_storage();
    let db = local_dir.path().join("registry.db");
    let local_reg = Arc::new(PvRegistry::open(&db).unwrap());
    let app = build_cluster_test_app(local_reg, local_storage, "http://127.0.0.1:1").await;
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch("ALTER TABLE pv_info RENAME TO pv_info_gone;")
        .unwrap();
    let proxied = |uri: &str| get_request_with_header(uri, "X-Archiver-Proxied", "true");
    let asked_in_bulk = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/getPVStatus")
        .header("content-type", "application/json")
        .header("X-Archiver-Proxied", "true")
        .body(Body::from(r#"["GONE:PV"]"#))
        .unwrap();

    for req in [
        get_request("/mgmt/bpl/getPVStatus?pv=GONE:PV"),
        asked_in_bulk,
        proxied("/mgmt/bpl/pauseArchivingPV?pv=GONE:PV"),
        proxied("/retrieval/data/getData.json?pv=GONE:PV"),
    ] {
        let uri = req.uri().to_string();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR, "{uri}");
    }
}

/// A reassign whose PV stays registered here, its row not removed, is
/// not answered as done.
#[tokio::test]
async fn test_reassign_appliance_reports_a_row_it_could_not_remove() {
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage.clone()).await;

    let (_, local_storage, local_dir) = new_registry_and_storage();
    let db = local_dir.path().join("registry.db");
    let local_reg = Arc::new(PvRegistry::open(&db).unwrap());
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_710_000_000);
    local_storage
        .append_event(
            "MOVE:Row",
            ArchDbType::ScalarDouble,
            &ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0)),
        )
        .await
        .unwrap();
    local_storage.flush_writes().await.unwrap();
    local_reg
        .register_pv(
            "MOVE:Row",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER refuse BEFORE DELETE ON pv_info \
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .unwrap();
    let app =
        build_cluster_test_app_with(local_reg.clone(), local_storage.clone(), &peer_url, true)
            .await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/reassignAppliance?pv=MOVE:Row&appliance=peer0",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(peer_storage.file_path_for("MOVE:Row", at).exists());
    assert!(local_reg.get_pv("MOVE:Row").unwrap().is_some());
}

/// A reassign whose local delete fails keeps the PV registered here, as
/// nothing could delete its files once the row is gone.
#[cfg(unix)]
#[tokio::test]
async fn test_reassign_appliance_keeps_the_row_of_data_it_could_not_delete() {
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};
    use std::os::unix::fs::PermissionsExt;

    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg, peer_storage).await;

    let (local_reg, local_storage, local_dir) = new_registry_and_storage();
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_710_000_000);
    local_storage
        .append_event(
            "MOVE:Stuck",
            ArchDbType::ScalarDouble,
            &ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0)),
        )
        .await
        .unwrap();
    local_storage.flush_writes().await.unwrap();
    local_reg
        .register_pv(
            "MOVE:Stuck",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let pv_dir = local_dir.path().join("MOVE");
    std::fs::set_permissions(&pv_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    if std::fs::write(pv_dir.join("probe"), b"").is_ok() {
        std::fs::set_permissions(&pv_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipped: root writes a mode-555 directory");
        return;
    }
    let app =
        build_cluster_test_app_with(local_reg.clone(), local_storage.clone(), &peer_url, true)
            .await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/reassignAppliance?pv=MOVE:Stuck&appliance=peer0",
        ))
        .await
        .unwrap();
    std::fs::set_permissions(&pv_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(local_storage.file_path_for("MOVE:Stuck", at).exists());
    assert!(local_reg.get_pv("MOVE:Stuck").unwrap().is_some());
}

#[tokio::test]
async fn test_reassign_appliance_keeps_the_protocol() {
    use archiver_core::registry::Protocol;

    let (peer_reg, peer_storage, _peer_dir) = new_registry_and_storage();
    let (peer_url, _handle) = start_mock_peer(peer_reg.clone(), peer_storage).await;

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    local_reg
        .register_pv_with_protocol(
            "MOVE:Pva",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
            Protocol::Pva,
        )
        .unwrap();
    let app = build_cluster_test_app_with(local_reg.clone(), local_storage, &peer_url, true).await;

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/reassignAppliance?pv=MOVE:Pva&appliance=peer0",
        ))
        .await
        .unwrap();
    let status = resp.status();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        body_to_string(resp.into_body()).await
    );
    assert_eq!(
        peer_reg.get_pv("MOVE:Pva").unwrap().unwrap().protocol,
        Protocol::Pva
    );
}

/// abortArchivingPV asks every peer, as Java does: a request pending on
/// a peer is ended from any appliance.
#[tokio::test]
async fn test_abort_archiving_pv_reaches_a_peers_pending_request() {
    let asked = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let record = asked.clone();
    let peer = axum::Router::new().route(
        "/mgmt/bpl/abortArchivingPVForThisAppliance",
        axum::routing::get(
            move |q: axum::extract::Query<std::collections::HashMap<String, String>>| async move {
                record.lock().unwrap().push(q["pv"].clone());
                axum::Json(serde_json::json!({"status": "ok"}))
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });

    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &format!("http://{addr}")).await;
    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/abortArchivingPV?pv=pva%3A%2F%2FPEER%3APENDING",
        ))
        .await
        .unwrap();
    assert_eq!(body_to_json(resp.into_body()).await["status"], "ok");
    assert_eq!(*asked.lock().unwrap(), ["PEER:PENDING"]);
}

/// getStorageMetricsForAppliance naming a peer answers with that peer's
/// stores; naming no appliance in the cluster is refused.
#[tokio::test]
async fn test_storage_metrics_for_a_peer_come_from_the_peer() {
    let peer_dir = tempfile::tempdir().unwrap();
    let peer_storage = Arc::new(PlainPbStoragePlugin::new(
        "PEER_STS",
        peer_dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let (peer_url, _peer) =
        start_mock_peer(Arc::new(PvRegistry::in_memory().unwrap()), peer_storage).await;
    let local_dir = tempfile::tempdir().unwrap();
    let local_storage = Arc::new(PlainPbStoragePlugin::new(
        "LOCAL_STS",
        local_dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let app = build_cluster_test_app(
        Arc::new(PvRegistry::in_memory().unwrap()),
        local_storage,
        &peer_url,
    )
    .await;

    let names = |appliance: &'static str| {
        let app = app.clone();
        async move {
            let uri = format!("/mgmt/bpl/getStorageMetricsForAppliance?appliance={appliance}");
            let resp = app.oneshot(get_request(&uri)).await.unwrap();
            let status = resp.status();
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            (
                status,
                serde_json::from_slice::<serde_json::Value>(&body).unwrap_or_default(),
            )
        }
    };
    let (status, peer) = names("peer0").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(peer[0]["name"], "PEER_STS");
    let (_, local) = names("local").await;
    assert_eq!(local[0]["name"], "LOCAL_STS");
    let (status, _) = names("nowhere").await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // A forwarded request is answered where it lands.
    let req = Request::builder()
        .uri("/mgmt/bpl/getStorageMetricsForAppliance?appliance=peer0")
        .header("X-Archiver-Proxied", "true")
        .body(Body::empty())
        .unwrap();
    let json = body_to_json(app.oneshot(req).await.unwrap().into_body()).await;
    assert_eq!(json[0]["name"], "LOCAL_STS", "{json}");
}

/// A peer that does not answer the storage report gives `[]`, as Java's
/// StorageReportDetails does.
#[tokio::test]
async fn test_storage_metrics_of_a_peer_that_does_not_answer_are_empty() {
    let peer_url = start_refusing_peer().await;
    let (local_reg, local_storage, _local_dir) = new_registry_and_storage();
    let app = build_cluster_test_app(local_reg, local_storage, &peer_url).await;
    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/getStorageMetricsForAppliance?appliance=peer0",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_to_json(resp.into_body()).await, serde_json::json!([]));
}
