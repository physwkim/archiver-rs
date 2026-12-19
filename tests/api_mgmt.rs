mod common;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use archiver_api::services::impls::{ChannelArchiverControl, RegistryRepository};
use archiver_api::{AppState, build_router};
use archiver_core::config::SecurityConfig;
use archiver_core::etl::pv_locks::PvFileLocks;
use archiver_core::registry::{PvRegistry, PvStatus, RequestedSampling, SampleMode};
use archiver_core::storage::partition::PartitionGranularity;
use archiver_core::storage::plainpb::PlainPbStoragePlugin;
use archiver_core::storage::traits::StoragePlugin as _;

async fn build_test_app() -> (axum::Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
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
        api_keys: None,
        cluster_api_key: None,
        metrics_handle: None,
        rate_limiter: None,
        trust_proxy_headers: false,
        failover: None,
        etl_chain: Vec::new(),
        reassign_appliance_enabled: false,
    };
    (build_router(state, &SecurityConfig::default()), dir)
}

/// An archive request of a PV held here answers at once, as Java does,
/// and does not wait for the PV's op lock: a reassign that holds it would
/// leave the PV archived here again once it moved it away.
#[tokio::test]
async fn test_archive_pv_answers_a_held_pv_without_its_op_lock() {
    use archiver_api::services::traits::ArchiverCommand as _;

    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv(
            "HELD:PV",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let repo = Arc::new(RegistryRepository::new(registry));
    let archiver = Arc::new(ChannelArchiverControl::new(Arc::new(channel_mgr)));
    let state = AppState {
        storage,
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: archiver.clone(),
        archiver_cmd: archiver.clone(),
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
    let _held = archiver.hold_pvs(&["HELD:PV"]).await.unwrap();

    for body in [
        r#"{"pv":"HELD:PV"}"#,
        r#"[{"pv":"HELD:PV"}]"#,
        r#"[{"pv":"HELD:PV","appliance":"any"}]"#,
    ] {
        let req = Request::builder()
            .method("POST")
            .uri("/mgmt/bpl/archivePV")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let resp = tokio::time::timeout(Duration::from_secs(5), app.clone().oneshot(req))
            .await
            .expect("archivePV waited for the op lock")
            .unwrap();
        let text = String::from_utf8(body_to_bytes(resp.into_body()).await).unwrap();
        assert!(text.to_lowercase().contains("already submitted"), "{text}");
    }

    let req = get_request("/mgmt/bpl/appendAndAliasPV?pv=HELD:PV&aliasname=HELD:ALIAS");
    let resp = tokio::time::timeout(Duration::from_secs(5), app.clone().oneshot(req))
        .await
        .expect("appendAndAliasPV waited for the op lock")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

/// A PVA PV's fields change under the hold modifyMetaFields takes, not
/// waiting on that hold for its resubscription.
#[tokio::test]
async fn test_modify_meta_fields_of_a_pva_pv_does_not_wait_on_its_own_hold() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    reg.register_pv_with_protocol(
        "PVA:Fields",
        archiver_core::types::ArchDbType::ScalarDouble,
        &SampleMode::Monitor,
        1,
        archiver_core::registry::Protocol::Pva,
    )
    .unwrap();
    reg.set_status("PVA:Fields", PvStatus::Paused).unwrap();
    let req = get_request("/mgmt/bpl/modifyMetaFields?pv=PVA:Fields&command=add,HIHI");
    let resp = tokio::time::timeout(Duration::from_secs(5), app.oneshot(req))
        .await
        .expect("modifyMetaFields waited on its own hold")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let row = reg.get_pv("PVA:Fields").unwrap().unwrap();
    assert_eq!(row.archive_fields, ["HIHI"]);
}

async fn build_test_app_with_pvs() -> (axum::Router, Arc<PvRegistry>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());

    // Register test PVs.
    registry
        .register_pv(
            "SIM:Sine",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    registry
        .register_pv(
            "SIM:Cosine",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    registry
        .register_pv(
            "TEST:Counter",
            archiver_core::types::ArchDbType::ScalarInt,
            &SampleMode::Scan { period_secs: 1.0 },
            1,
        )
        .unwrap();

    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let channel_mgr = Arc::new(channel_mgr);
    let repo = Arc::new(RegistryRepository::new(registry.clone()));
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
    (
        build_router(state, &SecurityConfig::default()),
        registry,
        dir,
    )
}

fn get_request(uri: &str) -> Request<Body> {
    Request::builder().uri(uri).body(Body::empty()).unwrap()
}

async fn body_to_bytes(body: Body) -> Vec<u8> {
    use axum::body::to_bytes;
    to_bytes(body, usize::MAX).await.unwrap().to_vec()
}

async fn body_to_json(body: Body) -> serde_json::Value {
    let bytes = body_to_bytes(body).await;
    serde_json::from_slice(&bytes).unwrap()
}

fn post_json(uri: &str, body: serde_json::Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

async fn build_test_app_with_fake_engine() -> (
    axum::Router,
    Arc<archiver_api::services::fakes::FakeArchiverControl>,
    Arc<PvRegistry>,
    tempfile::TempDir,
) {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    let repo = Arc::new(RegistryRepository::new(registry.clone()));
    let engine = Arc::new(archiver_api::services::fakes::FakeArchiverControl::new());
    let state = AppState {
        storage,
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: engine.clone(),
        archiver_cmd: engine.clone(),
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
    (
        build_router(state, &SecurityConfig::default()),
        engine,
        registry,
        dir,
    )
}

// --- Tests ---

#[tokio::test]
async fn test_get_all_pvs_empty() {
    let (app, _dir) = build_test_app().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getAllPVs"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json, serde_json::json!([]));
}

#[tokio::test]
async fn test_get_all_pvs_with_data() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getAllPVs"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let pvs = json.as_array().unwrap();
    assert_eq!(pvs.len(), 3);
    // Should contain all three PVs.
    let names: Vec<&str> = pvs.iter().map(|v| v.as_str().unwrap()).collect();
    assert!(names.contains(&"SIM:Sine"));
    assert!(names.contains(&"SIM:Cosine"));
    assert!(names.contains(&"TEST:Counter"));
}

#[tokio::test]
async fn test_get_matching_pvs() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getMatchingPVs?pv=SIM:*"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let pvs = json.as_array().unwrap();
    assert_eq!(pvs.len(), 2);
    let names: Vec<&str> = pvs.iter().map(|v| v.as_str().unwrap()).collect();
    assert!(names.contains(&"SIM:Sine"));
    assert!(names.contains(&"SIM:Cosine"));
}

#[tokio::test]
async fn test_get_matching_pvs_no_match() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getMatchingPVs?pv=NONEXIST:*"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json, serde_json::json!([]));
}

#[tokio::test]
async fn test_get_pv_status_found() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getPVStatus?pv=SIM:Sine"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["pvName"], "SIM:Sine");
    assert_eq!(json["status"], "Being archived");
    assert!(json["dbrType"].is_number());
    assert!(json["samplingMethod"].is_string());
}

/// A field name is answered as Java's determineAppropriatePVTypeInfo
/// finds it: by its PV when that PV archives the field, or by a PV of
/// the whole name; a field its PV does not archive is not archived.
#[tokio::test]
async fn test_get_pv_status_of_a_field_name() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    reg.update_archive_fields("SIM:Sine", &["HIHI".to_string()])
        .unwrap();
    reg.register_pv(
        "OWN:PV.LOLO",
        archiver_core::types::ArchDbType::ScalarDouble,
        &SampleMode::Monitor,
        1,
    )
    .unwrap();
    for (pv, status) in [
        ("SIM:Sine.HIHI", "Being archived"),
        ("SIM:Sine.LOLO", "Not being archived"),
        ("OWN:PV.LOLO", "Being archived"),
    ] {
        let one = app
            .clone()
            .oneshot(get_request(&format!("/mgmt/bpl/getPVStatus?pv={pv}")))
            .await
            .unwrap();
        let one = body_to_json(one.into_body()).await;
        assert_eq!(one["pvName"], pv, "{one}");
        assert_eq!(one["status"], status, "{pv}: {one}");
        let req = Request::builder()
            .method("POST")
            .uri("/mgmt/bpl/getPVStatus")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::json!([pv]).to_string()))
            .unwrap();
        let bulk = body_to_json(app.clone().oneshot(req).await.unwrap().into_body()).await;
        assert_eq!(bulk[0], one, "{pv}");
    }
}

#[tokio::test]
async fn test_get_pv_status_not_found() {
    let (app, _dir) = build_test_app().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getPVStatus?pv=NONEXIST:PV"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["status"], "Not being archived");
}

#[tokio::test]
async fn test_get_pv_count() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    // Pause one PV.
    reg.set_status("TEST:Counter", PvStatus::Paused).unwrap();

    let resp = app
        .oneshot(get_request("/mgmt/bpl/getPVCount"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["total"], 3);
    assert_eq!(json["active"], 2);
    assert_eq!(json["paused"], 1);
}

#[tokio::test]
async fn test_get_paused_pvs_report() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    reg.set_status("SIM:Cosine", PvStatus::Paused).unwrap();

    let resp = app
        .oneshot(get_request("/mgmt/bpl/getPausedPVsReport"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let arr = json.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["pvName"], "SIM:Cosine");
    assert_eq!(arr[0]["status"], "Paused");
}

#[tokio::test]
async fn test_get_recently_added_pvs() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getRecentlyAddedPVs"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let arr = json.as_array().unwrap();
    // All 3 PVs were just created, so all should be recently added.
    assert_eq!(arr.len(), 3);
}

/// Java's SilentPVReport: every archived PV, the one heard from longest
/// ago first, one never heard from as `Never`, `limit` of them.
#[tokio::test]
async fn test_get_silent_pvs_report() {
    use archiver_api::services::traits::PvCountersDto;
    let (app, engine, _registry, _dir) = build_test_app_with_fake_engine().await;
    let heard = |secs| PvCountersDto {
        last_event_unix_secs: secs,
        ..Default::default()
    };
    engine.set_counters("PV:Recent", heard(Some(1_700_000_100)));
    engine.set_counters("PV:Old", heard(Some(1_700_000_000)));
    engine.set_counters("PV:Quiet", heard(None));
    let report = |uri: &'static str| {
        let app = app.clone();
        async move { body_to_json(app.oneshot(get_request(uri)).await.unwrap().into_body()).await }
    };
    assert_eq!(
        report("/mgmt/bpl/getSilentPVsReport").await,
        serde_json::json!([
            {"pvName": "PV:Quiet", "lastKnownEvent": "Never", "instance": "standalone"},
            {"pvName": "PV:Old", "lastKnownEvent": "Nov/14/2023 22:13:20 UTC", "instance": "standalone"},
            {"pvName": "PV:Recent", "lastKnownEvent": "Nov/14/2023 22:15:00 UTC", "instance": "standalone"},
        ])
    );
    assert_eq!(
        report("/mgmt/bpl/getSilentPVsReport?limit=1").await,
        serde_json::json!([{"pvName": "PV:Quiet", "lastKnownEvent": "Never", "instance": "standalone"}])
    );
}

#[tokio::test]
async fn test_delete_pv() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    assert!(reg.get_pv("TEST:Counter").unwrap().is_some());

    // As Java's DeletePV, a PV is deleted only once paused.
    let call = |uri| app.clone().oneshot(get_request(uri));
    let refused = call("/mgmt/bpl/deletePV?pv=TEST:Counter").await.unwrap();
    assert_eq!(refused.status(), StatusCode::CONFLICT);
    assert!(reg.get_pv("TEST:Counter").unwrap().is_some());
    let paused = call("/mgmt/bpl/pauseArchivingPV?pv=TEST:Counter")
        .await
        .unwrap();
    assert_eq!(paused.status(), StatusCode::OK);

    let resp = call("/mgmt/bpl/deletePV?pv=TEST:Counter").await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    // PV should be gone from registry.
    assert!(reg.get_pv("TEST:Counter").unwrap().is_none());
}

#[tokio::test]
async fn test_change_archival_parameters() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/changeArchivalParameters?pv=SIM:Sine&samplingperiod=5.0&samplingmethod=scan",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let record = reg.get_pv("SIM:Sine").unwrap().unwrap();
    match record.sample_mode {
        SampleMode::Scan { period_secs } => {
            assert!((period_secs - 5.0).abs() < f64::EPSILON);
        }
        _ => panic!("Expected Scan mode"),
    }
}

#[tokio::test]
async fn test_get_appliances_no_cluster() {
    let (app, _dir) = build_test_app().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getAppliancesInCluster"))
        .await
        .unwrap();
    // Route is not registered when cluster is None.
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

// --- G4: Operations tests ---

#[tokio::test]
async fn test_health_endpoint() {
    let (app, _dir) = build_test_app().await;
    let resp = app.oneshot(get_request("/health")).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_health_mgmt_endpoint() {
    let (app, _dir) = build_test_app().await;
    let resp = app.oneshot(get_request("/mgmt/bpl/health")).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_get_versions() {
    let (app, _dir) = build_test_app().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getVersions"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert!(json["version"].is_string());
    assert_eq!(json["status"], "running");
}

// --- G5: BPL extension tests ---

#[tokio::test]
async fn test_get_pv_type_info() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getPVTypeInfo?pv=SIM:Sine"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["pvName"], "SIM:Sine");
    assert_eq!(json["DBRType"], 6); // ScalarDouble
    assert_eq!(json["samplingMethod"], "Monitor");
    assert_eq!(json["elementCount"], 1);
}

#[tokio::test]
async fn test_get_pv_type_info_not_found() {
    let (app, _dir) = build_test_app().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getPVTypeInfo?pv=NONEXIST"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_get_pv_details() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getPVDetails?pv=SIM:Sine"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["pvName"], "SIM:Sine");
    // Should include connection info fields.
    assert!(json.get("isConnected").is_some());
}

#[tokio::test]
async fn test_abort_archiving_pv() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    reg.set_status("TEST:Counter", archiver_core::registry::PvStatus::Paused)
        .unwrap();

    let resp = app
        .oneshot(get_request("/mgmt/bpl/abortArchivingPV?pv=TEST:Counter"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["status"], "no");
    assert_eq!(
        json["desc"],
        "Aborted request for archiving PV TEST:Counter"
    );
    let record = reg
        .get_pv("TEST:Counter")
        .unwrap()
        .expect("PV should still exist");
    assert_eq!(record.status, archiver_core::registry::PvStatus::Paused);
}

/// An archive request still connecting is ended by abortArchivingPV,
/// and registers nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_abort_archiving_ends_a_pending_request() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    let started = std::time::Instant::now();
    let archive = tokio::spawn(app.clone().oneshot(post_json(
        "/mgmt/bpl/archivePV",
        serde_json::json!({"pv": "ABORT:Pending"}),
    )));

    let abort = || async {
        let resp = app
            .clone()
            .oneshot(get_request("/mgmt/bpl/abortArchivingPV?pv=ABORT:Pending"))
            .await
            .unwrap();
        body_to_json(resp.into_body()).await["status"].clone()
    };
    while abort().await != "ok" {
        assert!(started.elapsed() < Duration::from_secs(5), "never pending");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let resp = archive.await.unwrap().unwrap();
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(reg.get_pv("ABORT:Pending").unwrap().is_none());
    assert_eq!(abort().await, "no");
}

#[tokio::test]
async fn test_abort_archiving_leaves_an_archived_pv_running() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/abortArchivingPV?pv=SIM:Sine"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_to_json(resp.into_body()).await["status"], "no");
    let record = reg.get_pv("SIM:Sine").unwrap().unwrap();
    assert_eq!(record.status, archiver_core::registry::PvStatus::Active);
}

#[tokio::test]
async fn test_export_import_roundtrip() {
    use axum::body::Body;
    use axum::http::Request;

    let (app, reg, _dir) = build_test_app_with_pvs().await;

    // Update metadata for one PV.
    reg.update_metadata("SIM:Sine", Some("3"), Some("mm"))
        .unwrap();
    // Pause one PV to test status preservation.
    reg.set_status("SIM:Cosine", PvStatus::Paused).unwrap();

    // Export.
    let resp = app
        .clone()
        .oneshot(get_request("/mgmt/bpl/exportConfig"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let export_json = body_to_json(resp.into_body()).await;
    let export_arr = export_json.as_array().unwrap();
    assert_eq!(export_arr.len(), 3);

    // Find the SIM:Sine record to verify metadata was exported.
    let sine = export_arr
        .iter()
        .find(|r| r["pvName"] == "SIM:Sine")
        .unwrap();
    assert_eq!(sine["PREC"], "3");
    assert_eq!(sine["EGU"], "mm");

    // Verify status and created_at are exported.
    let cosine = export_arr
        .iter()
        .find(|r| r["pvName"] == "SIM:Cosine")
        .unwrap();
    assert_eq!(cosine["status"], "paused");
    assert!(cosine["createdAt"].is_string());

    // Import into a fresh app.
    let (app2, _dir2) = build_test_app().await;
    let import_body = serde_json::to_string(&export_arr).unwrap();
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/importConfig")
        .header("content-type", "application/json")
        .body(Body::from(import_body))
        .unwrap();
    let resp = app2.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["imported"], 3);
}

#[tokio::test]
async fn test_export_import_preserves_status() {
    use axum::body::Body;
    use axum::http::Request;

    let (app, reg, _dir) = build_test_app_with_pvs().await;
    reg.set_status("SIM:Cosine", PvStatus::Paused).unwrap();

    // Export.
    let resp = app
        .clone()
        .oneshot(get_request("/mgmt/bpl/exportConfig"))
        .await
        .unwrap();
    let export_json = body_to_json(resp.into_body()).await;
    let export_arr = export_json.as_array().unwrap();

    // Import into a fresh app and verify status is preserved.
    let dir2 = tempfile::tempdir().unwrap();
    let storage2 = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir2.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let registry2 = Arc::new(PvRegistry::in_memory().unwrap());
    let (channel_mgr2, _rx2) = common::manager(registry2.clone(), Vec::new(), None).await;
    let channel_mgr2 = Arc::new(channel_mgr2);
    let repo2 = Arc::new(RegistryRepository::new(registry2.clone()));
    let archiver2 = Arc::new(ChannelArchiverControl::new(channel_mgr2));
    let state2 = AppState {
        storage: storage2,
        pv_query: repo2.clone(),
        pv_cmd: repo2,
        archiver_query: archiver2.clone(),
        archiver_cmd: archiver2,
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
    let app2 = build_router(state2, &SecurityConfig::default());

    let import_body = serde_json::to_string(&export_arr).unwrap();
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/importConfig")
        .header("content-type", "application/json")
        .body(Body::from(import_body))
        .unwrap();
    let resp = app2.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Verify SIM:Cosine is paused in the new registry.
    let record = registry2.get_pv("SIM:Cosine").unwrap().unwrap();
    assert_eq!(record.status, PvStatus::Paused);

    // Verify SIM:Sine is still active.
    let record = registry2.get_pv("SIM:Sine").unwrap().unwrap();
    assert_eq!(record.status, PvStatus::Active);

    // Verify created_at is preserved (should match original, not import time).
    let orig_sine = export_arr
        .iter()
        .find(|r| r["pvName"] == "SIM:Sine")
        .unwrap();
    let orig_created = orig_sine["createdAt"].as_str().unwrap();
    let imported_created = record.created_at.to_rfc3339();
    assert_eq!(
        orig_created, imported_created,
        "created_at should be preserved across export/import"
    );
}

#[tokio::test]
async fn test_export_empty() {
    let (app, _dir) = build_test_app().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/exportConfig"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json, serde_json::json!([]));
}

// --- R5: Auth middleware tests ---

async fn build_test_app_with_auth() -> (axum::Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv(
            "SIM:Sine",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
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
        api_keys: Some(vec!["test-secret-key".to_string()]),
        cluster_api_key: None,
        metrics_handle: None,
        rate_limiter: None,
        trust_proxy_headers: false,
        failover: None,
        etl_chain: Vec::new(),
        reassign_appliance_enabled: false,
    };
    (build_router(state, &SecurityConfig::default()), dir)
}

#[tokio::test]
async fn test_auth_blocks_write_without_key() {
    let (app, _dir) = build_test_app_with_auth().await;
    // POST archivePV without API key should be rejected.
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/archivePV")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"pv":"NEW:PV"}"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn test_auth_allows_write_with_valid_key() {
    let (app, _dir) = build_test_app_with_auth().await;
    // POST archivePV with valid Bearer token should succeed (or at least not 401).
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/archivePV")
        .header("content-type", "application/json")
        .header("authorization", "Bearer test-secret-key")
        .body(Body::from(r#"{"pv":"NEW:PV"}"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    // Should not be 401 — the request is authenticated.
    assert_ne!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn test_auth_allows_read_without_key() {
    let (app, _dir) = build_test_app_with_auth().await;
    // GET getAllPVs should work without API key (read-only exempt).
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getAllPVs"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

/// A getPVStatus list by POST needs no key, as one PV by GET does; a
/// getMatchingPVs list, whose patterns each fan out to every peer, does,
/// as does an engine-value list, each name a live read.
#[tokio::test]
async fn test_auth_allows_a_pv_status_list_post_without_key() {
    let (app, _dir) = build_test_app_with_auth().await;
    for (path, status) in [
        ("getPVStatus", StatusCode::OK),
        ("getEngineDataAction", StatusCode::UNAUTHORIZED),
        ("getDataAtTimeEngine", StatusCode::UNAUTHORIZED),
        ("getMatchingPVs", StatusCode::UNAUTHORIZED),
    ] {
        let req = Request::builder()
            .method("POST")
            .uri(format!("/mgmt/bpl/{path}"))
            .header("content-type", "application/json")
            .body(Body::from(r#"["SOME:PV"]"#))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), status, "{path}");
    }
}

#[tokio::test]
async fn test_auth_allows_the_dropped_events_reports_without_key() {
    let (app, _dir) = build_test_app_with_auth().await;
    for path in [
        "getPVsByDroppedEventsBuffer",
        "getPVsByDroppedEventsTimestamp",
        "getPVsByDroppedEventsTypeChange",
    ] {
        let resp = app
            .clone()
            .oneshot(get_request(&format!("/mgmt/bpl/{path}")))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
    }
}

#[tokio::test]
async fn test_auth_rejects_invalid_key() {
    let (app, _dir) = build_test_app_with_auth().await;
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/archivePV")
        .header("content-type", "application/json")
        .header("authorization", "Bearer wrong-key")
        .body(Body::from(r#"{"pv":"NEW:PV"}"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

// --- G3: Metadata tests ---

#[tokio::test]
async fn test_metadata_prec_egu_in_registry() {
    let reg = PvRegistry::in_memory().unwrap();
    reg.register_pv(
        "TEST:Meta",
        archiver_core::types::ArchDbType::ScalarDouble,
        &SampleMode::Monitor,
        1,
    )
    .unwrap();

    // Initially null.
    let r = reg.get_pv("TEST:Meta").unwrap().unwrap();
    assert!(r.prec.is_none());
    assert!(r.egu.is_none());

    // Update metadata.
    reg.update_metadata("TEST:Meta", Some("5"), Some("keV"))
        .unwrap();

    let r = reg.get_pv("TEST:Meta").unwrap().unwrap();
    assert_eq!(r.prec.as_deref(), Some("5"));
    assert_eq!(r.egu.as_deref(), Some("keV"));
}

#[tokio::test]
async fn test_metadata_partial_update() {
    let reg = PvRegistry::in_memory().unwrap();
    reg.register_pv(
        "TEST:Partial",
        archiver_core::types::ArchDbType::ScalarDouble,
        &SampleMode::Monitor,
        1,
    )
    .unwrap();

    // Update only EGU.
    reg.update_metadata("TEST:Partial", None, Some("mm"))
        .unwrap();
    let r = reg.get_pv("TEST:Partial").unwrap().unwrap();
    assert!(r.prec.is_none());
    assert_eq!(r.egu.as_deref(), Some("mm"));

    // Update only PREC — EGU should be preserved.
    reg.update_metadata("TEST:Partial", Some("2"), None)
        .unwrap();
    let r = reg.get_pv("TEST:Partial").unwrap().unwrap();
    assert_eq!(r.prec.as_deref(), Some("2"));
    assert_eq!(r.egu.as_deref(), Some("mm"));
}

// --- Rate limiting tests ---

#[tokio::test]
async fn test_rate_limiter_blocks_excess_requests() {
    use archiver_api::security::RateLimiter;

    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let channel_mgr = Arc::new(channel_mgr);
    let repo = Arc::new(RegistryRepository::new(registry));
    let archiver = Arc::new(ChannelArchiverControl::new(channel_mgr));

    // Very restrictive: 1 rps, burst of 2.
    let limiter = Arc::new(RateLimiter::new(1, 2));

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
        rate_limiter: Some(limiter),
        trust_proxy_headers: true,
        failover: None,
        etl_chain: Vec::new(),
        reassign_appliance_enabled: false,
    };
    let app = build_router(state, &SecurityConfig::default());

    // The rate limiter reads X-Forwarded-For (trust_proxy_headers=true); simulate requests.
    let mut ok_count = 0;
    let mut throttled_count = 0;

    for _ in 0..5 {
        let req = Request::builder()
            .uri("/health")
            .header("x-forwarded-for", "10.0.0.1")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        if resp.status() == StatusCode::TOO_MANY_REQUESTS {
            throttled_count += 1;
        } else {
            ok_count += 1;
        }
    }

    // With burst=2, at most 2 requests should succeed.
    assert!(
        ok_count <= 2,
        "Expected at most 2 OK responses, got {ok_count}"
    );
    assert!(
        throttled_count >= 3,
        "Expected at least 3 throttled responses, got {throttled_count}"
    );
}

#[tokio::test]
async fn test_rate_limiter_isolates_by_ip() {
    use archiver_api::security::RateLimiter;

    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let channel_mgr = Arc::new(channel_mgr);
    let repo = Arc::new(RegistryRepository::new(registry));
    let archiver = Arc::new(ChannelArchiverControl::new(channel_mgr));

    // 1 rps, burst 1 — very tight.
    let limiter = Arc::new(RateLimiter::new(1, 1));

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
        rate_limiter: Some(limiter),
        trust_proxy_headers: true,
        failover: None,
        etl_chain: Vec::new(),
        reassign_appliance_enabled: false,
    };
    let app = build_router(state, &SecurityConfig::default());

    // First request from IP A — should succeed.
    let req_a = Request::builder()
        .uri("/health")
        .header("x-forwarded-for", "10.0.0.1")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req_a).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Second request from IP A — should be throttled.
    let req_a2 = Request::builder()
        .uri("/health")
        .header("x-forwarded-for", "10.0.0.1")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req_a2).await.unwrap();
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);

    // First request from IP B — should succeed (different bucket).
    let req_b = Request::builder()
        .uri("/health")
        .header("x-forwarded-for", "10.0.0.2")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req_b).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_add_alias_and_get_all_aliases() {
    let (app, registry, _dir) = build_test_app_with_pvs().await;

    // Add alias DEV:Sine -> SIM:Sine.
    let req = get_request("/mgmt/bpl/addAlias?pv=SIM:Sine&aliasname=DEV:Sine");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Verify in registry directly.
    assert_eq!(
        registry.resolve_alias("DEV:Sine").unwrap().as_deref(),
        Some("SIM:Sine"),
    );

    // getAllAliases returns the pair.
    let req = get_request("/mgmt/bpl/getAllAliases");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    let arr = body.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["aliasName"], "DEV:Sine");
    assert_eq!(arr[0]["srcPVName"], "SIM:Sine");

    // getAllExpandedPVNames includes both alias and target.
    let req = get_request("/mgmt/bpl/getAllExpandedPVNames");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let names: Vec<String> = serde_json::from_value(body_to_json(resp.into_body()).await).unwrap();
    assert!(names.contains(&"DEV:Sine".to_string()));
    assert!(names.contains(&"SIM:Sine".to_string()));
}

#[tokio::test]
async fn test_remove_alias() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;

    let req = get_request("/mgmt/bpl/addAlias?pv=SIM:Cosine&aliasname=DEV:Cos");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );

    let req = get_request("/mgmt/bpl/removeAlias?pv=SIM:Cosine&aliasname=DEV:Cos");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["status"], "ok");

    // Removing again returns not_found.
    let req = get_request("/mgmt/bpl/removeAlias?pv=SIM:Cosine&aliasname=DEV:Cos");
    let resp = app.clone().oneshot(req).await.unwrap();
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["status"], "not_found");
}

#[tokio::test]
async fn test_get_pv_status_resolves_alias() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;

    let req = get_request("/mgmt/bpl/addAlias?pv=SIM:Sine&aliasname=DEV:Foo");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );

    // Querying the alias returns the target's status, but the response
    // echoes the user-supplied alias name (Java parity, F-12) so clients
    // can match request → response by name.
    let req = get_request("/mgmt/bpl/getPVStatus?pv=DEV:Foo");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["pvName"], "DEV:Foo");
    assert_eq!(body["status"], "Being archived");
}

#[tokio::test]
async fn test_archive_pv_rejects_alias_name() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;

    let req = get_request("/mgmt/bpl/addAlias?pv=SIM:Sine&aliasname=DEV:Bar");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );

    // POST archivePV with the alias name should be rejected.
    let body = serde_json::json!({"pv": "DEV:Bar"}).to_string();
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/archivePV")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn test_get_pv_type_info_keys_includes_aliases() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/addAlias?pv=SIM:Sine&aliasname=DEV:Foo");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );

    let req = get_request("/mgmt/bpl/getPVTypeInfoKeys");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let names: Vec<String> = serde_json::from_value(body_to_json(resp.into_body()).await).unwrap();
    assert!(names.contains(&"SIM:Sine".to_string()));
    assert!(names.contains(&"DEV:Foo".to_string()));
}

#[tokio::test]
async fn test_put_pv_type_info_creates_and_overrides() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;

    // Create new PV via PUT.
    let body = serde_json::json!({
        "pvName": "NEW:PV",
        "DBRType": 6,
        "samplingMethod": "Scan",
        "samplingPeriod": 2.0,
        "elementCount": 1,
        "PREC": "4",
        "EGU": "V",
        "archiveFields": ["HIHI", "LOLO"],
        "policyName": "ring",
    });
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/putPVTypeInfo?pv=NEW:PV&createnew=true")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let typeinfo = body_to_json(resp.into_body()).await;
    assert_eq!(typeinfo["pvName"], "NEW:PV");
    assert_eq!(typeinfo["samplingMethod"], "Scan");
    assert_eq!(typeinfo["samplingPeriod"], 2.0);
    assert_eq!(typeinfo["archiveFields"][0], "HIHI");
    assert_eq!(typeinfo["policyName"], "ring");

    // Without override: re-PUT should 409.
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/putPVTypeInfo?pv=NEW:PV&createnew=true")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::json!({"PREC":"5"}).to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);

    // With override: PREC updates.
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/putPVTypeInfo?pv=NEW:PV&override=true")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::json!({"PREC":"5"}).to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let typeinfo = body_to_json(resp.into_body()).await;
    assert_eq!(typeinfo["PREC"], "5");
    // archiveFields preserved across override.
    assert_eq!(typeinfo["archiveFields"][0], "HIHI");
}

#[tokio::test]
async fn test_put_pv_type_info_requires_flag() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let body = serde_json::json!({"DBRType": 6, "samplingMethod": "Monitor"});
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/putPVTypeInfo?pv=SIM:Sine")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_get_stores_for_pv() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/getStoresForPV?pv=SIM:Sine");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    // The test app uses a single tier (sts).
    assert!(body["sts"].as_str().unwrap().starts_with("pb://localhost"));
    assert_eq!(body["sts_files"].as_u64().unwrap(), 0);
}

#[tokio::test]
async fn test_get_stores_for_pv_resolves_alias() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/addAlias?pv=SIM:Sine&aliasname=DEV:Foo");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );

    let req = get_request("/mgmt/bpl/getStoresForPV?pv=DEV:Foo");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert!(body.is_object());
}

#[tokio::test]
async fn test_rename_pv_requires_paused_source() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    // Active PV -> rename should be Conflict
    let req = get_request("/mgmt/bpl/renamePV?pv=SIM:Sine&newname=SIM:Sine2");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn test_rename_pv_after_pause_creates_destination() {
    let (app, registry, _dir) = build_test_app_with_pvs().await;

    // Pause source.
    let req = get_request("/mgmt/bpl/pauseArchivingPV?pv=SIM:Cosine");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );

    // The source's committed high-water moves with its data.
    let ts = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    registry.update_last_timestamp("SIM:Cosine", ts).unwrap();

    let req = get_request("/mgmt/bpl/renamePV?pv=SIM:Cosine&newname=SIM:CosineRenamed");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["from"], "SIM:Cosine");
    assert_eq!(body["to"], "SIM:CosineRenamed");
    assert!(body["partitions_copied"].is_u64(), "{body}");
    assert!(body.get("files_moved").is_none(), "{body}");

    // Both should exist and be paused.
    let src = registry.get_pv("SIM:Cosine").unwrap().unwrap();
    assert_eq!(src.status, archiver_core::registry::PvStatus::Paused);
    let dst = registry.get_pv("SIM:CosineRenamed").unwrap().unwrap();
    assert_eq!(dst.status, archiver_core::registry::PvStatus::Paused);
    assert_eq!(dst.dbr_type, src.dbr_type);
    assert_eq!(dst.last_timestamp, Some(ts));
}

#[tokio::test]
async fn test_modify_meta_fields_requires_pause() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    // Active PV → 409
    let req = get_request("/mgmt/bpl/modifyMetaFields?pv=SIM:Sine&command=add,HIHI");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn test_modify_meta_fields_add_remove_clear() {
    let (app, registry, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/pauseArchivingPV?pv=SIM:Sine");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );

    // Add HIHI, LOLO.
    let req = get_request("/mgmt/bpl/modifyMetaFields?pv=SIM:Sine&command=add,HIHI,LOLO");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    let fields: Vec<String> = serde_json::from_value(body["archiveFields"].clone()).unwrap();
    assert!(fields.contains(&"HIHI".to_string()));
    assert!(fields.contains(&"LOLO".to_string()));
    assert_eq!(
        registry.get_pv("SIM:Sine").unwrap().unwrap().archive_fields,
        fields,
    );

    // Remove LOLO, add EGU in one call (multiple `command=`).
    let req =
        get_request("/mgmt/bpl/modifyMetaFields?pv=SIM:Sine&command=remove,LOLO&command=add,EGU");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    let fields: Vec<String> = serde_json::from_value(body["archiveFields"].clone()).unwrap();
    assert!(fields.contains(&"HIHI".to_string()));
    assert!(!fields.contains(&"LOLO".to_string()));
    assert!(fields.contains(&"EGU".to_string()));

    // Clear.
    let req = get_request("/mgmt/bpl/modifyMetaFields?pv=SIM:Sine&command=clear");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    let fields: Vec<String> = serde_json::from_value(body["archiveFields"].clone()).unwrap();
    assert!(fields.is_empty());
}

#[tokio::test]
async fn test_modify_meta_fields_invalid_verb() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/pauseArchivingPV?pv=SIM:Sine");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );

    let req = get_request("/mgmt/bpl/modifyMetaFields?pv=SIM:Sine&command=xyz,HIHI");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_get_appliance_metrics_shape() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/getApplianceMetrics");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["pvCount"]["total"], 3);
    assert_eq!(body["pvCount"]["active"], 3);
    assert_eq!(body["pvCount"]["paused"], 0);
    assert!(!body["stores"].as_array().unwrap().is_empty());
    let store = &body["stores"][0];
    assert!(store["name"].is_string());
    assert!(store["totalFiles"].is_number());
    assert!(store["totalSizeBytes"].is_number());
}

#[tokio::test]
async fn test_consolidate_data_for_pv() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    // Consolidation requires the PV paused (no live writer to race).
    reg.set_status("SIM:Sine", PvStatus::Paused).unwrap();
    let req = get_request("/mgmt/bpl/consolidateDataForPV?pv=SIM:Sine&storage=sts");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["status"], "ok");
    assert_eq!(body["pv"], "SIM:Sine");
    assert!(body["tiers"].is_array());
}

/// A target tier the chain does not reach is refused before any file
/// moves.
#[tokio::test]
async fn test_consolidate_data_for_pv_refuses_an_unknown_tier_moving_nothing() {
    let (app, _locks, dir) = app_with_etl_pv_locks().await;
    let req = get_request("/mgmt/bpl/consolidateDataForPV?pv=SIM:Sine&storage=xts");
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let sts = PlainPbStoragePlugin::new("sts", dir.path().join("sts"), PartitionGranularity::Hour);
    let ts = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    assert!(sts.file_path_for("SIM:Sine", ts).exists());
}

#[tokio::test]
async fn test_consolidate_data_for_pv_rejects_unpaused() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    // SIM:Sine is registered active (not paused). Force-consolidation
    // must refuse rather than silently leave the live partition behind.
    let req = get_request("/mgmt/bpl/consolidateDataForPV?pv=SIM:Sine&storage=sts");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn test_get_storage_usage_for_pv() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/getStorageUsageForPV?pv=SIM:Sine");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    // Test app uses single-tier storage named "sts", and we haven't written any
    // events, so file count is 0.
    assert_eq!(body["sts"], 0);
}

#[tokio::test]
async fn test_reset_failover_caches_stub() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/resetFailoverCaches");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["status"], "ok");
}

#[tokio::test]
async fn test_pause_resume_via_alias_targets_real_pv() {
    use archiver_core::registry::PvStatus;
    let (app, registry, _dir) = build_test_app_with_pvs().await;

    // Create alias DEV:Foo -> SIM:Sine.
    let req = get_request("/mgmt/bpl/addAlias?pv=SIM:Sine&aliasname=DEV:Foo");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );

    // Pause via alias name.
    let req = get_request("/mgmt/bpl/pauseArchivingPV?pv=DEV:Foo");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // The TARGET should be paused.
    let target = registry.get_pv("SIM:Sine").unwrap().unwrap();
    assert_eq!(target.status, PvStatus::Paused);
    // Alias row stays as 'alias' (sentinel), not paused.
    let alias_row = registry.get_pv("DEV:Foo").unwrap().unwrap();
    assert_eq!(alias_row.status, PvStatus::Alias);

    // Resume via alias name.
    let req = get_request("/mgmt/bpl/resumeArchivingPV?pv=DEV:Foo");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let target = registry.get_pv("SIM:Sine").unwrap().unwrap();
    assert_eq!(target.status, PvStatus::Active);
}

#[tokio::test]
async fn test_alias_excluded_from_count_and_status_queries() {
    let (app, registry, _dir) = build_test_app_with_pvs().await;
    // Build state has 3 real PVs.
    let req = get_request("/mgmt/bpl/getPVCount");
    let resp = app.clone().oneshot(req).await.unwrap();
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["total"], 3);

    // Add an alias — count must stay 3 (not 4).
    let req = get_request("/mgmt/bpl/addAlias?pv=SIM:Sine&aliasname=DEV:Foo");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );
    let req = get_request("/mgmt/bpl/getPVCount");
    let resp = app.clone().oneshot(req).await.unwrap();
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["total"], 3, "alias must not bump real-PV count");

    // pvs_by_status(Active) should return 3 reals, not 4.
    use archiver_core::registry::PvStatus;
    let actives = registry.pvs_by_status(PvStatus::Active).unwrap();
    assert_eq!(actives.len(), 3);
    assert!(actives.iter().all(|r| r.alias_for.is_none()));

    // matching_pvs("*") returns 3 reals only.
    let all = registry.matching_pvs("*").unwrap();
    assert_eq!(all.len(), 3);
    assert!(!all.contains(&"DEV:Foo".to_string()));
}

#[tokio::test]
async fn test_restore_from_registry_skips_aliases() {
    use archiver_core::registry::{PvRegistry, PvStatus, SampleMode};
    use archiver_core::types::ArchDbType;
    use std::sync::Arc;

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("REAL:PV", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    registry.add_alias("ALIAS:PV", "REAL:PV").unwrap();

    // Sanity: alias has 'alias' status.
    let alias_row = registry.get_pv("ALIAS:PV").unwrap().unwrap();
    assert_eq!(alias_row.status, PvStatus::Alias);

    let (mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    // restore_from_registry must NOT try to archive the alias. We can't
    // verify CA channel creation in a unit test (no IOC), but we can
    // verify pvs_by_status(Active) returns only REAL:PV.
    let actives = registry.pvs_by_status(PvStatus::Active).unwrap();
    assert_eq!(actives.len(), 1);
    assert_eq!(actives[0].pv_name, "REAL:PV");

    // restore is async and tries to connect — short timeout. It's OK if it
    // fails to connect; what matters is it didn't try the alias name. This
    // test exercises the filter path.
    let _ = mgr.restore_from_registry().await;
}

#[tokio::test]
async fn test_consolidate_forwards_to_peer_for_remote_pv() {
    use archiver_api::services::fakes::FakeClusterRouter;
    use archiver_api::services::traits::{ApplianceIdentityDto, PeerDto, ResolvedPeerDto};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(archiver_core::storage::plainpb::PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        archiver_core::storage::partition::PartitionGranularity::Hour,
    ));
    let registry = Arc::new(archiver_core::registry::PvRegistry::in_memory().unwrap());
    // Local has nothing — REMOTE:PV is owned by a peer.
    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let channel_mgr = Arc::new(channel_mgr);
    let repo = Arc::new(RegistryRepository::new(registry.clone()));
    let archiver = Arc::new(ChannelArchiverControl::new(channel_mgr));

    let identity = ApplianceIdentityDto {
        name: "appliance0".to_string(),
        mgmt_url: "http://app0/mgmt/bpl".to_string(),
        retrieval_url: "http://app0/retrieval".to_string(),
        engine_url: "http://app0".to_string(),
        etl_url: "http://app0".to_string(),
    };
    let peers = vec![PeerDto {
        name: "appliance1".to_string(),
        mgmt_url: "http://app1/mgmt/bpl".to_string(),
        retrieval_url: "http://app1/retrieval".to_string(),
    }];
    let cluster = Arc::new(FakeClusterRouter::new(identity, peers).with_pv_routing(
        "REMOTE:PV",
        ResolvedPeerDto {
            mgmt_url: "http://app1/mgmt/bpl".to_string(),
            retrieval_url: "http://app1/retrieval".to_string(),
        },
    ));

    let state = archiver_api::AppState {
        storage,
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: archiver.clone(),
        archiver_cmd: archiver,
        cluster: Some(cluster),
        api_keys: None,
        cluster_api_key: None,
        metrics_handle: None,
        rate_limiter: None,
        trust_proxy_headers: false,
        failover: None,
        etl_chain: Vec::new(),
        reassign_appliance_enabled: false,
    };
    let app = archiver_api::build_router(state, &archiver_core::config::SecurityConfig::default());

    let req = get_request("/mgmt/bpl/consolidateDataForPV?pv=REMOTE:PV&storage=LTS");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    // FakeClusterRouter::proxy_mgmt_get returns {"status": "proxied"}.
    assert_eq!(body["status"], "proxied");

    // Same forward for getStoresForPV / getStorageUsageForPV / renamePV / modifyMetaFields.
    for endpoint in [
        "/mgmt/bpl/getStoresForPV?pv=REMOTE:PV",
        "/mgmt/bpl/getStorageUsageForPV?pv=REMOTE:PV",
        "/mgmt/bpl/modifyMetaFields?pv=REMOTE:PV&command=add,HIHI",
        "/mgmt/bpl/renamePV?pv=REMOTE:PV&newname=REMOTE:PV2",
    ] {
        let req = get_request(endpoint);
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "endpoint: {endpoint}");
        let body = body_to_json(resp.into_body()).await;
        assert_eq!(body["status"], "proxied", "endpoint: {endpoint}");
    }
}

#[tokio::test]
async fn test_p1_cluster_scoped_aliases() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;

    for endpoint in [
        "/mgmt/bpl/getPVsForThisAppliance",
        "/mgmt/bpl/getMatchingPVsForAppliance?pv=SIM:*",
        "/mgmt/bpl/getPausedPVsForThisAppliance",
        "/mgmt/bpl/getNeverConnectedPVsForThisAppliance",
    ] {
        let req = get_request(endpoint);
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "endpoint: {endpoint}");
    }
}

#[tokio::test]
async fn test_p1_archived_pvs_action_classifies_input() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let body = serde_json::json!(["SIM:Sine", "NOT:Real"]).to_string();

    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/archivedPVsAction")
        .header("content-type", "application/json")
        .body(Body::from(body.clone()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let arr = body_to_json(resp.into_body()).await;
    let arr = arr.as_array().unwrap();
    let sine = arr.iter().find(|e| e["pvName"] == "SIM:Sine").unwrap();
    assert_eq!(sine["archived"], true);
    let nope = arr.iter().find(|e| e["pvName"] == "NOT:Real").unwrap();
    assert_eq!(nope["archived"], false);

    // unarchivedPVsAction → only NOT:Real.
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/unarchivedPVsAction")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let arr = body_to_json(resp.into_body()).await;
    assert_eq!(arr, serde_json::json!(["NOT:Real"]));

    // archivedPVsNotInListAction with input=[SIM:Sine] → returns SIM:Cosine, TEST:Counter.
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/archivedPVsNotInListAction")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::json!(["SIM:Sine"]).to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let arr: Vec<String> = serde_json::from_value(body_to_json(resp.into_body()).await).unwrap();
    assert!(arr.contains(&"SIM:Cosine".to_string()));
    assert!(arr.contains(&"TEST:Counter".to_string()));
    assert!(!arr.contains(&"SIM:Sine".to_string()));
}

#[tokio::test]
async fn test_p1_get_last_known_event_timestamp() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/getLastKnownEventTimeStamp?pv=SIM:Sine");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["pvName"], "SIM:Sine");
    // No samples written yet → null.
    assert!(body["lastEvent"].is_null());

    // Unknown PV → 404.
    let req = get_request("/mgmt/bpl/getLastKnownEventTimeStamp?pv=NOPE");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_p1_mgmt_metrics_exposes_counts() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/getMgmtMetrics");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["pvCount"]["total"], 3);
    assert_eq!(body["pvCount"]["active"], 3);
    assert!(body["version"].as_str().is_some());
}

#[tokio::test]
async fn test_p2_named_flags_roundtrip() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;

    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/namedFlagsSet?name=alpha&value=true")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let req = get_request("/mgmt/bpl/namedFlagsGet?name=alpha");
    let resp = app.clone().oneshot(req).await.unwrap();
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["value"], true);

    let req = get_request("/mgmt/bpl/namedFlagsAll");
    let resp = app.clone().oneshot(req).await.unwrap();
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["alpha"], true);
}

#[tokio::test]
async fn test_p2_meta_gets_action() {
    let (app, registry, _dir) = build_test_app_with_pvs().await;
    registry
        .update_archive_fields("SIM:Sine", &["HIHI".to_string(), "LOLO".to_string()])
        .unwrap();
    let req = get_request("/mgmt/bpl/metaGetsAction?pv=SIM:Sine");
    let resp = app.clone().oneshot(req).await.unwrap();
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["metaFieldCount"], 2);
    let fields: Vec<String> = serde_json::from_value(body["metaFields"].clone()).unwrap();
    assert!(fields.contains(&"HIHI".to_string()));
}

#[tokio::test]
async fn test_p3_legacy_endpoints_return_410() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    for endpoint in [
        "/mgmt/bpl/addExternalArchiverServer",
        "/mgmt/bpl/channelArchiverListView",
        "/mgmt/bpl/importChannelArchiverConfigAction",
        "/mgmt/bpl/refreshPVDataFromChannelArchivers",
        "/mgmt/bpl/restartArchiveWorkflowThreadForAppliance",
        "/mgmt/bpl/skipAliasCheckAction",
        "/mgmt/bpl/syncStaticContentHeadersFooters",
    ] {
        let req = get_request(endpoint);
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::GONE, "endpoint: {endpoint}");
        let body = body_to_json(resp.into_body()).await;
        assert_eq!(body["status"], "gone");
        assert!(body["reason"].as_str().is_some());
    }
}

#[tokio::test]
async fn test_p2_change_type_for_pv_requires_pause() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    // Active PV → 409.
    let req = get_request("/mgmt/bpl/changeTypeForPV?pv=SIM:Sine&newtype=2");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);

    // Pause then change → ok.
    let req = get_request("/mgmt/bpl/pauseArchivingPV?pv=SIM:Sine");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );
    let req = get_request("/mgmt/bpl/changeTypeForPV?pv=SIM:Sine&newtype=2");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["newType"], 2);
}

/// changeTypeForPV converts the stored partitions (Java parity), not
/// only the registry row.
#[tokio::test]
async fn test_p2_change_type_for_pv_converts_stored_data() {
    use archiver_core::storage::plainpb::reader::PbFileReader;
    use archiver_core::storage::traits::EventStream as _;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let (app, reg, dir) = build_test_app_with_pvs().await;
    // Seed a Double partition through a second plugin over the same root.
    let seed =
        PlainPbStoragePlugin::new("sts", dir.path().to_path_buf(), PartitionGranularity::Hour);
    let ts = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    seed.append_event(
        "SIM:Sine",
        ArchDbType::ScalarDouble,
        &ArchiverSample::new(ts, ArchiverValue::ScalarDouble(3.7)),
    )
    .await
    .unwrap();
    seed.flush_writes().await.unwrap();

    let req = get_request("/mgmt/bpl/pauseArchivingPV?pv=SIM:Sine");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );
    let newtype = ArchDbType::ScalarInt as i32;
    let req = get_request(&format!(
        "/mgmt/bpl/changeTypeForPV?pv=SIM:Sine&newtype={newtype}"
    ));
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["partitionsConverted"], 1);

    let mut rdr = PbFileReader::open(&seed.file_path_for("SIM:Sine", ts)).unwrap();
    assert_eq!(rdr.description().db_type, ArchDbType::ScalarInt);
    assert_eq!(
        rdr.next_event().unwrap().unwrap().value,
        ArchiverValue::ScalarInt(3)
    );
    assert_eq!(
        reg.get_pv("SIM:Sine").unwrap().unwrap().dbr_type,
        ArchDbType::ScalarInt
    );
}

/// changeTypeForPV refuses a scalar target for an array PV: the
/// registry would promote the imported type back to the waveform form
/// after the partitions had been converted to the scalar type.
#[tokio::test]
async fn test_p2_change_type_for_pv_refuses_a_scalar_type_for_an_array_pv() {
    use archiver_core::types::ArchDbType;

    let (app, reg, _dir) = build_test_app_with_pvs().await;
    reg.register_pv(
        "SIM:Wave",
        ArchDbType::WaveformDouble,
        &SampleMode::Monitor,
        4,
    )
    .unwrap();
    let req = get_request("/mgmt/bpl/pauseArchivingPV?pv=SIM:Wave");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );

    let newtype = ArchDbType::ScalarInt as i32;
    let req = get_request(&format!(
        "/mgmt/bpl/changeTypeForPV?pv=SIM:Wave&newtype={newtype}"
    ));
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        reg.get_pv("SIM:Wave").unwrap().unwrap().dbr_type,
        ArchDbType::WaveformDouble
    );

    // The waveform form of the target family is accepted.
    let newtype = ArchDbType::WaveformInt as i32;
    let req = get_request(&format!(
        "/mgmt/bpl/changeTypeForPV?pv=SIM:Wave&newtype={newtype}"
    ));
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        reg.get_pv("SIM:Wave").unwrap().unwrap().dbr_type,
        ArchDbType::WaveformInt
    );
}

/// An app whose ETL chain has one executor, and the locks on PVs' files
/// that executor takes; `SIM:Sine` is paused with one sample in the STS.
async fn app_with_etl_pv_locks() -> (axum::Router, PvFileLocks, tempfile::TempDir) {
    use archiver_core::etl::executor::EtlExecutor;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let dir = tempfile::tempdir().unwrap();
    let sts = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().join("sts"),
        PartitionGranularity::Hour,
    ));
    let mts = Arc::new(PlainPbStoragePlugin::new(
        "mts",
        dir.path().join("mts"),
        PartitionGranularity::Day,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv(
            "SIM:Sine",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    registry.set_status("SIM:Sine", PvStatus::Paused).unwrap();
    let ts = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    sts.append_event(
        "SIM:Sine",
        ArchDbType::ScalarDouble,
        &ArchiverSample::new(ts, ArchiverValue::ScalarDouble(3.7)),
    )
    .await
    .unwrap();
    sts.flush_writes().await.unwrap();

    let executor = Arc::new(EtlExecutor::new(sts.clone(), mts.clone(), 3600, 5, 3));
    let locks = executor.pv_locks();
    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let repo = Arc::new(RegistryRepository::new(registry.clone()));
    let archiver = Arc::new(ChannelArchiverControl::new(Arc::new(channel_mgr)));
    let state = AppState {
        storage: sts.clone(),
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
        etl_chain: vec![executor],
        reassign_appliance_enabled: false,
    };
    let app = build_router(state, &SecurityConfig::default());
    (app, locks, dir)
}

/// Waits until `request` is answered, after checking it was not while
/// the test holds `pv`'s files, as an ETL move of it in flight does.
async fn answered_after_the_move(
    app: &axum::Router,
    locks: &PvFileLocks,
    pv: &str,
    uri: String,
) -> axum::response::Response {
    let in_flight_move = locks.lock(pv).await;
    let app = app.clone();
    let request = tokio::spawn(async move { app.oneshot(get_request(&uri)).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!request.is_finished(), "answered during the move");
    drop(in_flight_move);
    tokio::time::timeout(Duration::from_secs(5), request)
        .await
        .expect("answered once the PV's files are free")
        .unwrap()
}

/// changeTypeForPV must serialize with an ETL move of the PV. The
/// ETL skips paused PVs only when a run starts, so a move that began
/// before the pause could delete the source partition after the
/// conversion opened it; the converted rewrite would then resurrect
/// the partition next to the coarser tier's old-type copy.
#[tokio::test]
async fn test_p2_change_type_for_pv_waits_for_the_pvs_etl_move() {
    let (app, locks, _dir) = app_with_etl_pv_locks().await;
    let newtype = archiver_core::types::ArchDbType::ScalarInt as i32;
    let resp = answered_after_the_move(
        &app,
        &locks,
        "SIM:Sine",
        format!("/mgmt/bpl/changeTypeForPV?pv=SIM:Sine&newtype={newtype}"),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["partitionsConverted"], 1);
}

/// renamePV and deletePV with its data change a PV's files as
/// changeTypeForPV does, so they too wait for a move in flight; a rename
/// for a move of either name.
#[tokio::test]
async fn test_rename_and_delete_with_data_wait_for_the_pvs_etl_move() {
    let (app, locks, _dir) = app_with_etl_pv_locks().await;
    for (pv, uri) in [
        (
            "SIM:Renamed",
            "/mgmt/bpl/renamePV?pv=SIM:Sine&newname=SIM:Renamed",
        ),
        (
            "SIM:Renamed",
            "/mgmt/bpl/deletePV?pv=SIM:Renamed&deleteData=true",
        ),
    ] {
        let resp = answered_after_the_move(&app, &locks, pv, uri.to_string()).await;
        assert_eq!(resp.status(), StatusCode::OK, "{uri}");
    }
}

/// A change to one PV's files waits on no move of another PV.
#[tokio::test]
async fn test_a_delete_with_data_waits_on_no_other_pvs_move() {
    let (app, locks, _dir) = app_with_etl_pv_locks().await;
    let _other = locks.lock("OTHER:Pv").await;
    let resp = tokio::time::timeout(
        Duration::from_secs(5),
        app.oneshot(get_request(
            "/mgmt/bpl/deletePV?pv=SIM:Sine&deleteData=true",
        )),
    )
    .await
    .expect("answered while another PV's files are held")
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

/// Sends `uri` while the test holds `pv`'s files, as an ETL move of it in
/// flight does, drops the request before it is answered, and waits until
/// the files are free again.
async fn dropped_during_the_move(app: &axum::Router, locks: &PvFileLocks, pv: &str, uri: &str) {
    let in_flight_move = locks.lock(pv).await;
    let (app, uri) = (app.clone(), uri.to_string());
    let request = tokio::spawn(async move { app.oneshot(get_request(&uri)).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(300)).await;
    request.abort();
    drop(in_flight_move);
    // The lock is fair: this waits for whatever queued on it first.
    let _after = tokio::time::timeout(Duration::from_secs(5), locks.lock(pv))
        .await
        .expect("PV's files freed");
}

/// A PV resumed while changeTypeForPV or renamePV waits on its files is
/// left as it is: the change checks the PV is paused once it holds it.
#[tokio::test]
async fn test_a_pv_resumed_while_a_change_waits_on_its_files_is_left_unchanged() {
    let (app, locks, dir) = app_with_etl_pv_locks().await;
    let newtype = archiver_core::types::ArchDbType::ScalarInt as i32;
    let call = |uri: String| {
        let app = app.clone();
        async move { app.oneshot(get_request(&uri)).await.unwrap() }
    };
    for uri in [
        format!("/mgmt/bpl/changeTypeForPV?pv=SIM:Sine&newtype={newtype}"),
        "/mgmt/bpl/renamePV?pv=SIM:Sine&newname=SIM:Renamed".to_string(),
    ] {
        let paused = call("/mgmt/bpl/pauseArchivingPV?pv=SIM:Sine".to_string()).await;
        assert_eq!(paused.status(), StatusCode::OK, "{uri}");
        let in_flight_move = locks.lock("SIM:Sine").await;
        let request = tokio::spawn(call(uri.clone()));
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!request.is_finished(), "{uri}: answered during the move");
        let resumed = call("/mgmt/bpl/resumeArchivingPV?pv=SIM:Sine".to_string()).await;
        assert_eq!(resumed.status(), StatusCode::OK, "{uri}");
        drop(in_flight_move);
        let resp = tokio::time::timeout(Duration::from_secs(5), request)
            .await
            .expect("answered once the files are free")
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT, "{uri}");
    }

    let info = call("/mgmt/bpl/getPVTypeInfo?pv=SIM:Sine".to_string()).await;
    assert_eq!(
        body_to_json(info.into_body()).await["DBRType"],
        archiver_core::types::ArchDbType::ScalarDouble as i32
    );
    // A pause moves the PV's partitions down a tier; each stays as it was.
    let partitions = pb_files(dir.path());
    assert!(!partitions.is_empty());
    for path in partitions {
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        assert!(name.starts_with("Sine:"), "{path:?}");
        let reader = archiver_core::storage::plainpb::reader::PbFileReader::open(&path).unwrap();
        assert_eq!(
            archiver_core::storage::traits::EventStream::description(&reader).db_type,
            archiver_core::types::ArchDbType::ScalarDouble,
            "{path:?}"
        );
    }
    let renamed = call("/mgmt/bpl/getPVTypeInfo?pv=SIM:Renamed".to_string()).await;
    assert_eq!(renamed.status(), StatusCode::NOT_FOUND);
}

/// A PV paused while changeArchivalParameters waits on its operation
/// stays paused: the change reads the status once it holds the PV.
#[tokio::test]
async fn test_a_pv_paused_while_a_parameter_change_waits_stays_paused() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv(
            "SIM:Sine",
            archiver_core::types::ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    assert_eq!(
        registry.get_pv("SIM:Sine").unwrap().unwrap().status,
        PvStatus::Active
    );
    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let channel_mgr = Arc::new(channel_mgr);
    let repo = Arc::new(RegistryRepository::new(registry.clone()));
    let archiver = Arc::new(ChannelArchiverControl::new(channel_mgr.clone()));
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

    let held = channel_mgr.hold_ops(&["SIM:Sine"]).await.unwrap();
    let request = tokio::spawn(app.oneshot(get_request(
        "/mgmt/bpl/changeArchivalParameters?pv=SIM:Sine&samplingperiod=2&samplingmethod=SCAN",
    )));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!request.is_finished(), "answered while the PV was held");
    channel_mgr.pause_pv_held(&held, "SIM:Sine").await.unwrap();
    drop(held);
    let resp = tokio::time::timeout(Duration::from_secs(5), request)
        .await
        .expect("answered once the PV is free")
        .unwrap()
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let record = registry.get_pv("SIM:Sine").unwrap().unwrap();
    assert_eq!(record.status, PvStatus::Paused);
    assert_eq!(record.sample_mode, SampleMode::Scan { period_secs: 2.0 });
}

/// A PV resumed while deletePV waits on it is not deleted: the delete
/// reads that the PV is paused once it holds it.
#[tokio::test]
async fn test_a_pv_resumed_while_a_delete_waits_is_kept() {
    let (app, locks, _dir) = app_with_etl_pv_locks().await;
    let call = |uri: &'static str| {
        let app = app.clone();
        async move { app.oneshot(get_request(uri)).await.unwrap() }
    };
    let paused = call("/mgmt/bpl/pauseArchivingPV?pv=SIM:Sine").await;
    assert_eq!(paused.status(), StatusCode::OK);
    let in_flight_move = locks.lock("SIM:Sine").await;
    let request = tokio::spawn(call("/mgmt/bpl/deletePV?pv=SIM:Sine"));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!request.is_finished(), "answered during the move");
    let resumed = call("/mgmt/bpl/resumeArchivingPV?pv=SIM:Sine").await;
    assert_eq!(resumed.status(), StatusCode::OK);
    drop(in_flight_move);
    let resp = tokio::time::timeout(Duration::from_secs(5), request)
        .await
        .expect("answered once the files are free")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    let info = call("/mgmt/bpl/getPVTypeInfo?pv=SIM:Sine").await;
    assert_eq!(info.status(), StatusCode::OK);
}

/// changeTypeForPV and renamePV refuse a PV whose ETL move is unfinished:
/// a dest checkpoint whose owner is still in the source, or a v0.4.0
/// marker whose source is still there. A torn checkpoint, one whose owner
/// is gone and a marker whose source is gone leave no move and refuse
/// nothing.
#[tokio::test]
async fn test_a_change_waits_for_an_unfinished_move_of_the_pv() {
    let (app, _locks, dir) = app_with_etl_pv_locks().await;
    let tier =
        |name, granularity| PlainPbStoragePlugin::new(name, dir.path().join(name), granularity);
    let ts = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let source = tier("sts", PartitionGranularity::Hour).file_path_for("SIM:Sine", ts);
    assert!(source.exists());
    let dest = tier("mts", PartitionGranularity::Day).file_path_for("SIM:Sine", ts);
    std::fs::create_dir_all(dest.parent().unwrap()).unwrap();
    let ckpt = dest.with_extension("pb.etl_ckpt");
    let marker = |source: &std::path::Path| source.with_extension("pb.etl_done");
    let gone = source.with_file_name("Sine:2023_11_14_21.pb");
    let checkpoint = |owner: &std::path::Path| {
        let owner = owner.file_name().unwrap().to_str().unwrap();
        format!("copying\n0\n{owner}\n0\n")
    };

    let newtype = archiver_core::types::ArchDbType::ScalarInt as i32;
    let call = |uri: String| app.clone().oneshot(get_request(&uri));
    let uris = [
        format!("/mgmt/bpl/changeTypeForPV?pv=SIM:Sine&newtype={newtype}"),
        "/mgmt/bpl/renamePV?pv=SIM:Sine&newname=SIM:Renamed".to_string(),
    ];
    for (sidecar, contents) in [
        (ckpt.clone(), checkpoint(&source)),
        (marker(&source), String::new()),
    ] {
        std::fs::write(&sidecar, contents).unwrap();
        for uri in &uris {
            let resp = call(uri.clone()).await.unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::CONFLICT,
                "{uri} over {sidecar:?}"
            );
        }
        std::fs::remove_file(&sidecar).unwrap();
    }
    let info = call("/mgmt/bpl/getPVTypeInfo?pv=SIM:Sine".to_string())
        .await
        .unwrap();
    assert_eq!(
        body_to_json(info.into_body()).await["DBRType"],
        archiver_core::types::ArchDbType::ScalarDouble as i32
    );

    std::fs::write(&ckpt, checkpoint(&gone)).unwrap();
    std::fs::write(marker(&gone), "").unwrap();
    for uri in &uris {
        let resp = call(uri.clone()).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{uri}");
    }
    std::fs::write(&ckpt, "torn").unwrap();
    let resp = call(format!(
        "/mgmt/bpl/changeTypeForPV?pv=SIM:Sine&newtype={}",
        archiver_core::types::ArchDbType::ScalarDouble as i32
    ))
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

/// Every partition file under `dir`.
fn pb_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(pb_files(&path));
        } else if path.extension().is_some_and(|e| e == "pb") {
            out.push(path);
        }
    }
    out
}

/// deletePV whose data cannot be deleted keeps the PV registered, paused,
/// so a later deletePV still reaches its files.
#[cfg(unix)]
#[tokio::test]
async fn test_delete_pv_keeps_a_pv_whose_data_it_could_not_delete() {
    use std::os::unix::fs::PermissionsExt;

    let (app, _locks, dir) = app_with_etl_pv_locks().await;
    let sts = PlainPbStoragePlugin::new("sts", dir.path().join("sts"), PartitionGranularity::Hour);
    let ts = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let file = sts.file_path_for("SIM:Sine", ts);
    let pv_dir = file.parent().unwrap().to_path_buf();
    std::fs::set_permissions(&pv_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    if std::fs::write(pv_dir.join("probe"), b"").is_ok() {
        std::fs::set_permissions(&pv_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipped: root writes a mode-555 directory");
        return;
    }
    let delete = || {
        app.clone().oneshot(get_request(
            "/mgmt/bpl/deletePV?pv=SIM:Sine&deleteData=true",
        ))
    };

    let refused = delete().await.unwrap();
    std::fs::set_permissions(&pv_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(refused.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(file.exists());
    let status = app
        .clone()
        .oneshot(get_request("/mgmt/bpl/getPVStatus?pv=SIM:Sine"))
        .await
        .unwrap();
    let status = String::from_utf8(body_to_bytes(status.into_body()).await).unwrap();
    assert!(status.contains("Paused"), "{status}");

    let deleted = delete().await.unwrap();
    assert_eq!(deleted.status(), StatusCode::OK);
    assert!(!file.exists());
}

/// receivePVMigration imports a PV while no move or change of that name
/// works on its files.
#[tokio::test]
async fn test_receive_pv_migration_waits_on_the_files_of_the_name() {
    let (app, locks, _dir) = app_with_etl_pv_locks().await;
    let body = serde_json::json!({
        "pvName": "MIGRATED:Held",
        "dbrType": 6,
        "samplingMethod": "Monitor",
        "samplingPeriod": 0.0,
        "elementCount": 1,
        "samples": [bundled(1_700_000_000, 1.5)],
    })
    .to_string();
    let request = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/receivePVMigration")
        .header("content-type", "application/json")
        .header("X-Archiver-Proxied", "1")
        .body(Body::from(body))
        .unwrap();

    let in_flight_move = locks.lock("MIGRATED:Held").await;
    let app2 = app.clone();
    let request = tokio::spawn(async move { app2.oneshot(request).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!request.is_finished(), "imported during the move");
    drop(in_flight_move);
    let resp = tokio::time::timeout(Duration::from_secs(5), request)
        .await
        .expect("answered once the files are free")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

/// A change whose client goes away runs whole: changeTypeForPV, dropped
/// while it waits on the PV's files, still flips the registry's type
/// after converting them.
#[tokio::test]
async fn test_a_dropped_change_type_still_retypes_the_pv() {
    let (app, locks, _dir) = app_with_etl_pv_locks().await;
    let newtype = archiver_core::types::ArchDbType::ScalarInt as i32;
    dropped_during_the_move(
        &app,
        &locks,
        "SIM:Sine",
        &format!("/mgmt/bpl/changeTypeForPV?pv=SIM:Sine&newtype={newtype}"),
    )
    .await;
    // The registry flips before the PV is let go.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let resp = app
                .clone()
                .oneshot(get_request("/mgmt/bpl/getPVTypeInfo?pv=SIM:Sine"))
                .await
                .unwrap();
            if body_to_json(resp.into_body()).await["DBRType"] == newtype {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the registry's type flipped");
}

/// A rename or a delete with data whose client goes away still runs its
/// file work whole: it never frees the PV's files while that work goes on.
#[tokio::test]
async fn test_a_dropped_rename_or_delete_with_data_still_runs_whole() {
    let (app, locks, dir) = app_with_etl_pv_locks().await;
    let sts = PlainPbStoragePlugin::new("sts", dir.path().join("sts"), PartitionGranularity::Hour);
    let ts = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let (from, to) = (
        sts.file_path_for("SIM:Sine", ts),
        sts.file_path_for("SIM:Renamed", ts),
    );

    dropped_during_the_move(
        &app,
        &locks,
        "SIM:Sine",
        "/mgmt/bpl/renamePV?pv=SIM:Sine&newname=SIM:Renamed",
    )
    .await;
    assert!(to.exists(), "renamed data");
    dropped_during_the_move(
        &app,
        &locks,
        "SIM:Sine",
        "/mgmt/bpl/deletePV?pv=SIM:Sine&deleteData=true",
    )
    .await;
    assert!(!from.exists(), "deleted data");
}

#[tokio::test]
async fn test_p2_aggregated_appliance_info_standalone() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/aggregatedApplianceInfo");
    let resp = app.clone().oneshot(req).await.unwrap();
    let body = body_to_json(resp.into_body()).await;
    let arr = body.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["name"], "standalone");
}

#[tokio::test]
async fn test_d_consolidate_pv_actually_moves_files() {
    use archiver_core::storage::traits::AppendMeta;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};
    use std::sync::Arc;

    // Two-tier storage so consolidate has somewhere to move data to.
    let dir = tempfile::tempdir().unwrap();
    let sts_dir = dir.path().join("sts");
    let mts_dir = dir.path().join("mts");
    let sts = Arc::new(PlainPbStoragePlugin::new(
        "STS",
        sts_dir.clone(),
        archiver_core::storage::partition::PartitionGranularity::Hour,
    ));
    let mts = Arc::new(PlainPbStoragePlugin::new(
        "MTS",
        mts_dir.clone(),
        archiver_core::storage::partition::PartitionGranularity::Day,
    ));

    // Write a sample to STS so consolidate has something to move.
    let now = std::time::SystemTime::now();
    let sample = ArchiverSample::new(now, ArchiverValue::ScalarDouble(1.0));
    sts.append_event_with_meta(
        "PV:Move",
        ArchDbType::ScalarDouble,
        &sample,
        &AppendMeta::default(),
    )
    .await
    .unwrap();
    sts.flush_writes().await.unwrap();

    let executor =
        archiver_core::etl::executor::EtlExecutor::new(sts.clone(), mts.clone(), 3600, 5, 3);
    let moved = executor.consolidate_pv("PV:Move").await.unwrap();
    assert_eq!(moved, 1);

    // STS empty, MTS has the sample.
    let sts_streams = sts
        .get_data(
            "PV:Move",
            now - std::time::Duration::from_secs(60),
            now + std::time::Duration::from_secs(60),
        )
        .await
        .unwrap();
    assert!(sts_streams.is_empty());
    let mts_streams = mts
        .get_data(
            "PV:Move",
            now - std::time::Duration::from_secs(60),
            now + std::time::Duration::from_secs(60),
        )
        .await
        .unwrap();
    assert_eq!(mts_streams.len(), 1);
}

#[tokio::test]
async fn test_d_get_data_at_time_stage_2_walkback() {
    use archiver_core::storage::traits::AppendMeta;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        archiver_core::storage::partition::PartitionGranularity::Hour,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("PV:Walk", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();

    // Two samples: t=10 and t=100.
    let base = std::time::SystemTime::now() - std::time::Duration::from_secs(200);
    for (offset, val) in [(10u64, 1.0), (100u64, 2.0)] {
        let s = ArchiverSample::new(
            base + std::time::Duration::from_secs(offset),
            ArchiverValue::ScalarDouble(val),
        );
        storage
            .append_event_with_meta(
                "PV:Walk",
                ArchDbType::ScalarDouble,
                &s,
                &AppendMeta::default(),
            )
            .await
            .unwrap();
    }
    storage.flush_writes().await.unwrap();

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

    // Query for time between samples — should pick t=10 (last <= target).
    let target = base + std::time::Duration::from_secs(50);
    let target_iso = chrono::DateTime::<chrono::Utc>::from(target).to_rfc3339();
    let body = serde_json::json!(["PV:Walk"]).to_string();
    let req = Request::builder()
        .method("POST")
        .uri(format!(
            "/retrieval/data/getDataAtTime?at={}",
            urlencoding::encode(&target_iso)
        ))
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["PV:Walk"]["val"], 1.0);
}

#[tokio::test]
async fn test_d_update_archive_fields_concurrent_no_duplicate_tasks() {
    use std::sync::Arc;
    let (_app, registry, _dir) = build_test_app_with_pvs().await;
    // Pause SIM:Sine so we can manipulate fields freely (engine accepts
    // updates regardless of status; this is just for clarity).
    registry.set_status("SIM:Sine", PvStatus::Paused).unwrap();

    // Hit update_archive_fields concurrently 16 times with overlapping sets.
    // The per-PV update_lock should serialise them; final state must reflect
    // the last writer, and field_tokens count should equal the final field
    // set (no orphans).
    //
    // We can't observe field_tokens directly through the public API, but we
    // can at least verify the registry persists the last update correctly.
    let (cm, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let cm = Arc::new(cm);

    let mut handles = Vec::new();
    for i in 0..16 {
        let cm = cm.clone();
        let fields: Vec<String> = if i % 2 == 0 {
            vec!["HIHI".into(), "LOLO".into()]
        } else {
            vec!["EGU".into(), "PREC".into()]
        };
        handles.push(tokio::spawn(async move {
            cm.update_archive_fields("SIM:Sine", &fields).await.unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    // Final registry state matches one of the two sets (whichever ran last).
    let r = registry.get_pv("SIM:Sine").unwrap().unwrap();
    assert!(
        r.archive_fields == vec!["HIHI".to_string(), "LOLO".to_string()]
            || r.archive_fields == vec!["EGU".to_string(), "PREC".to_string()],
    );
}

#[tokio::test]
async fn test_engine_pv_status_action_shape() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/pvStatusAction?pv=SIM:Sine");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["pvName"], "SIM:Sine");
    assert!(body["dbrType"].is_number());
    // No CA traffic in tests, so connection / counters may be null/empty.
    assert!(body["extras"].is_object());
}

#[tokio::test]
async fn test_engine_get_latest_meta_data_empty_when_no_extras() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/getLatestMetaDataAction?pv=SIM:Sine");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    // No archive_fields configured → empty object.
    assert_eq!(body, serde_json::json!({}));
}

/// The engine's answers are keyed by the name requested, as Java's
/// GetDataAtTimeEngine keys them (`nameFromUser`).
#[tokio::test]
async fn test_engine_answers_are_keyed_by_the_name_requested() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    for endpoint in ["getEngineDataAction", "getDataAtTimeEngine"] {
        let req = Request::builder()
            .method("POST")
            .uri(format!("/mgmt/bpl/{endpoint}?timeout=1"))
            .header("content-type", "application/json")
            .body(Body::from(r#"["SIM:Sine.VAL"]"#))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_to_json(resp.into_body()).await;
        let keys: Vec<&String> = body.as_object().unwrap().keys().collect();
        assert_eq!(keys, ["SIM:Sine.VAL"], "{endpoint}");
    }
}

#[tokio::test]
async fn test_engine_data_action_returns_per_pv_entries() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let body = serde_json::json!(["SIM:Sine", "NOT:Real"]).to_string();
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/getEngineDataAction")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    // Both PVs present in response. SIM:Sine has no live CA (no IOC),
    // so we get an error string. NOT:Real reports "not archived".
    assert!(body["SIM:Sine"].is_object());
    assert!(body["NOT:Real"].is_object());
    assert_eq!(
        body["NOT:Real"]["error"].as_str().unwrap(),
        "not archived on this appliance"
    );
}

#[tokio::test]
async fn test_reassign_appliance_validates_target() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    // No cluster configured → 400.
    let req = get_request("/mgmt/bpl/reassignAppliance?pv=SIM:Sine&appliance=other");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_change_store_returns_501() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/changeStore?pv=SIM:Sine");
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["status"], "not_implemented");
    assert!(body["reason"].as_str().unwrap().contains("archiver.toml"));
}

#[tokio::test]
async fn test_receive_pv_migration_requires_proxied_header() {
    let (app, _reg, _dir) = build_test_app_with_pvs().await;
    let body = serde_json::json!({
        "pvName": "MIGRATED:PV",
        "dbrType": 6,
        "samplingMethod": "Monitor",
        "samplingPeriod": 0.0,
        "elementCount": 1,
        "samples": [],
    })
    .to_string();
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/receivePVMigration")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

/// The mgmt app over `storage`, with no PVs registered.
async fn app_over(storage: Arc<PlainPbStoragePlugin>) -> axum::Router {
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let repo = Arc::new(RegistryRepository::new(registry));
    let archiver = Arc::new(ChannelArchiverControl::new(Arc::new(channel_mgr)));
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
    build_router(state, &SecurityConfig::default())
}

/// receivePVMigration answers for the samples it stored, whatever another
/// PV's writer meets: one whose file is gone fails a flush of every PV's.
#[tokio::test]
async fn test_receive_pv_migration_is_not_failed_by_another_pvs_writer() {
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let other = ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0));
    storage
        .append_event("OTHER:Pv", ArchDbType::ScalarDouble, &other)
        .await
        .unwrap();
    std::fs::remove_file(storage.file_path_for("OTHER:Pv", at)).unwrap();
    let app = app_over(storage.clone()).await;

    let body = serde_json::json!({
        "pvName": "MIGRATED:Clean",
        "dbrType": 6,
        "samplingMethod": "Monitor",
        "samplingPeriod": 0.0,
        "elementCount": 1,
        "samples": [bundled(1_700_000_000, 1.5), bundled(1_700_000_001, 2.5)],
    })
    .to_string();
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/receivePVMigration")
        .header("content-type", "application/json")
        .header("X-Archiver-Proxied", "1")
        .body(Body::from(body))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_to_json(resp.into_body()).await["samplesReceived"], 2);
    assert!(
        std::fs::metadata(storage.file_path_for("MIGRATED:Clean", at))
            .unwrap()
            .len()
            > 0
    );
}

/// A receivePVMigration that fails keeps nothing of the PV, so the sender,
/// which keeps its copy, can send it again.
#[cfg(unix)]
#[tokio::test]
async fn test_a_failed_receive_pv_migration_can_be_sent_again() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let app = app_over(storage.clone()).await;
    let pv_dir = dir.path().join("MIGRATED");
    std::fs::create_dir(&pv_dir).unwrap();
    std::fs::set_permissions(&pv_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    if std::fs::write(pv_dir.join("probe"), b"").is_ok() {
        eprintln!("skipped: root writes a mode-555 directory");
        return;
    }
    let send = || {
        let body = serde_json::json!({
            "pvName": "MIGRATED:Again",
            "dbrType": 6,
            "samplingMethod": "Monitor",
            "samplingPeriod": 0.0,
            "elementCount": 1,
            "samples": [bundled(1_700_000_000, 1.5)],
        })
        .to_string();
        let req = Request::builder()
            .method("POST")
            .uri("/mgmt/bpl/receivePVMigration")
            .header("content-type", "application/json")
            .header("X-Archiver-Proxied", "1")
            .body(Body::from(body))
            .unwrap();
        app.clone().oneshot(req)
    };

    let failed = send().await.unwrap();
    std::fs::set_permissions(&pv_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(failed.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let info = app
        .clone()
        .oneshot(get_request("/mgmt/bpl/getPVTypeInfo?pv=MIGRATED:Again"))
        .await
        .unwrap();
    assert_eq!(info.status(), StatusCode::NOT_FOUND);

    let again = send().await.unwrap();
    assert_eq!(again.status(), StatusCode::OK);
}

/// receivePVMigration refuses a name with data stored here and no PV, as
/// a failure would delete that data with its own.
#[tokio::test]
async fn test_receive_pv_migration_refuses_a_name_with_data_stored_here() {
    use archiver_core::storage::traits::StoragePlugin;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_600_000_000);
    storage
        .append_event(
            "MIGRATED:Orphan",
            ArchDbType::ScalarDouble,
            &ArchiverSample::new(at, ArchiverValue::ScalarDouble(9.0)),
        )
        .await
        .unwrap();
    storage.flush_writes().await.unwrap();
    let app = app_over(storage.clone()).await;
    let body = serde_json::json!({
        "pvName": "MIGRATED:Orphan",
        "dbrType": 6,
        "samplingMethod": "Monitor",
        "samplingPeriod": 0.0,
        "elementCount": 1,
        "samples": [bundled(1_700_000_000, 1.5)],
    })
    .to_string();
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/receivePVMigration")
        .header("content-type", "application/json")
        .header("X-Archiver-Proxied", "1")
        .body(Body::from(body))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert!(storage.file_path_for("MIGRATED:Orphan", at).exists());
    let info = app
        .oneshot(get_request("/mgmt/bpl/getPVTypeInfo?pv=MIGRATED:Orphan"))
        .await
        .unwrap();
    assert_eq!(info.status(), StatusCode::NOT_FOUND);
}

/// A migration sent again, its first answer lost, is answered ok when
/// this appliance already holds exactly what it sends; anything else
/// under the name is refused.
#[tokio::test]
async fn test_receive_pv_migration_answers_a_retry_of_what_it_holds() {
    let (app, registry, _dir) = build_test_app_with_pvs().await;
    let send = |samples: Vec<serde_json::Value>| {
        let body = serde_json::json!({
            "pvName": "MIGRATED:Retry",
            "dbrType": 6,
            "samplingMethod": "Monitor",
            "samplingPeriod": 0.0,
            "elementCount": 1,
            "samples": samples,
        })
        .to_string();
        let req = Request::builder()
            .method("POST")
            .uri("/mgmt/bpl/receivePVMigration")
            .header("content-type", "application/json")
            .header("X-Archiver-Proxied", "1")
            .body(Body::from(body))
            .unwrap();
        app.clone().oneshot(req)
    };
    let sent = || vec![bundled(1_700_000_000, 1.5), bundled(1_700_000_010, 2.5)];

    for _ in 0..2 {
        let resp = send(sent()).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(body_to_json(resp.into_body()).await["samplesReceived"], 2);
    }
    let mut more = sent();
    more.push(bundled(1_700_000_020, 3.5));
    for samples in [more, vec![bundled(1_700_000_000, 1.5)]] {
        assert_eq!(send(samples).await.unwrap().status(), StatusCode::CONFLICT);
    }
    registry
        .set_status("MIGRATED:Retry", archiver_core::registry::PvStatus::Active)
        .unwrap();
    assert_eq!(send(sent()).await.unwrap().status(), StatusCode::CONFLICT);
}

/// receivePVMigration refuses a PV whose alias names another PV here,
/// storing nothing.
#[tokio::test]
async fn test_receive_pv_migration_refuses_an_alias_taken_here() {
    let (app, registry, _dir) = build_test_app_with_pvs().await;
    let body = serde_json::json!({
        "pvName": "MIGRATED:Aliased",
        "dbrType": 6,
        "samplingMethod": "Monitor",
        "samplingPeriod": 0.0,
        "elementCount": 1,
        "aliases": ["SIM:Cosine"],
        "samples": [bundled(1_700_000_000, 1.5)],
    })
    .to_string();
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/receivePVMigration")
        .header("content-type", "application/json")
        .header("X-Archiver-Proxied", "1")
        .body(Body::from(body))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert!(registry.get_pv("MIGRATED:Aliased").unwrap().is_none());
    assert!(
        registry
            .get_pv("SIM:Cosine")
            .unwrap()
            .unwrap()
            .alias_for
            .is_none()
    );
}

/// A migration bundle's sample: its year and its stored bytes, in hex.
fn bundled(secs: u64, value: f64) -> serde_json::Value {
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};
    let sample = ArchiverSample::new(
        SystemTime::UNIX_EPOCH + Duration::from_secs(secs),
        ArchiverValue::ScalarDouble(value),
    );
    let (year, _, _) = sample.decompose_timestamp().unwrap();
    let pb =
        archiver_core::storage::plainpb::writer::encode_sample(ArchDbType::ScalarDouble, &sample)
            .unwrap();
    let hex: String = pb.iter().map(|b| format!("{b:02x}")).collect();
    serde_json::json!({ "year": year, "pb": hex })
}

#[tokio::test]
async fn test_receive_pv_migration_imports_with_proxied_header() {
    let (app, registry, _dir) = build_test_app_with_pvs().await;
    let body = serde_json::json!({
        "pvName": "MIGRATED:PV",
        "dbrType": 6,
        "samplingMethod": "Monitor",
        "samplingPeriod": 0.0,
        "elementCount": 1,
        "archiveFields": ["HIHI"],
        "samples": [bundled(1_700_000_000, 1.5), bundled(1_700_000_010, 2.5)],
    })
    .to_string();
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/receivePVMigration")
        .header("content-type", "application/json")
        .header("X-Archiver-Proxied", "1")
        .body(Body::from(body))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["samplesReceived"], 2);
    let r = registry.get_pv("MIGRATED:PV").unwrap().unwrap();
    assert_eq!(r.archive_fields, vec!["HIHI".to_string()]);
    assert_eq!(r.status, archiver_core::registry::PvStatus::Paused);
    // The migrated tail is committed, so a resume here does not store
    // the connect-time redelivery of the newest sample again.
    assert_eq!(
        r.last_timestamp,
        Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_010))
    );
}

/// The sender deletes its copy on the answer, so a bundle with one
/// sample that does not decode is refused whole: nothing is registered
/// or stored.
#[tokio::test]
async fn test_receive_pv_migration_refuses_a_bundle_with_a_sample_it_cannot_decode() {
    let (app, registry, _dir) = build_test_app_with_pvs().await;
    let body = serde_json::json!({
        "pvName": "MIGRATED:Bad",
        "dbrType": 6,
        "samplingMethod": "Monitor",
        "samplingPeriod": 0.0,
        "elementCount": 1,
        "samples": [bundled(1_700_000_000, 1.5), {"year": 2023, "pb": "zz"}],
    })
    .to_string();
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/receivePVMigration")
        .header("content-type", "application/json")
        .header("X-Archiver-Proxied", "1")
        .body(Body::from(body))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert!(registry.get_pv("MIGRATED:Bad").unwrap().is_none());
}

/// Java clients name the sampling parameters `samplingmethod` and
/// `samplingperiod`, send the period as a string, and may use GET.
#[tokio::test]
async fn test_archive_pv_honours_java_sampling_parameters() {
    let (app, engine, _reg, _dir) = build_test_app_with_fake_engine().await;
    let mode = |pv: &str| engine.archive_request(pv).map(|(r, _)| r);
    let scan = |period_secs| {
        Some(RequestedSampling::Explicit(SampleMode::Scan {
            period_secs,
        }))
    };

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/archivePV",
            serde_json::json!({"pv": "JAVA:One", "samplingmethod": "SCAN", "samplingperiod": "2.5"}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(mode("JAVA:One"), scan(2.5));

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/archivePV",
            serde_json::json!([{"pv": "JAVA:Two", "samplingmethod": "SCAN", "samplingperiod": "0.5"}]),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(mode("JAVA:Two"), scan(0.5));

    let resp = app
        .clone()
        .oneshot(get_request(
            "/mgmt/bpl/archivePV?pv=JAVA:Three,JAVA:Four&samplingmethod=SCAN&samplingperiod=3",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body.as_array().unwrap().len(), 2);
    assert_eq!(mode("JAVA:Three"), scan(3.0));
    assert_eq!(mode("JAVA:Four"), scan(3.0));

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/archivePV",
            serde_json::json!({"pv": "RS:One", "sampling_method": "scan", "sampling_period": 2.0}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(mode("RS:One"), scan(2.0));

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/archivePV",
            serde_json::json!({"pv": "JAVA:NoPeriod", "samplingmethod": "SCAN"}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        mode("JAVA:NoPeriod"),
        Some(RequestedSampling::Fallback(SampleMode::Scan {
            period_secs: 1.0
        }))
    );

    let resp = app
        .clone()
        .oneshot(get_request(
            "/mgmt/bpl/archivePV?pv=JAVA:EmptyPeriod&samplingmethod=SCAN&samplingperiod=",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        mode("JAVA:EmptyPeriod"),
        Some(RequestedSampling::Fallback(SampleMode::Scan {
            period_secs: 1.0
        })),
        "an empty period is not given"
    );
}

#[tokio::test]
async fn test_archive_pv_refuses_sampling_parameters_it_cannot_honour() {
    let (app, engine, _reg, _dir) = build_test_app_with_fake_engine().await;

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/archivePV",
            serde_json::json!({"pv": "BAD:One", "samplingmethod": "SCANN"}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert!(engine.archive_request("BAD:One").is_none());

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/archivePV",
            serde_json::json!({"pv": "BAD:Inf", "samplingmethod": "SCAN", "samplingperiod": "inf"}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert!(engine.archive_request("BAD:Inf").is_none());

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/archivePV",
            serde_json::json!({"pv": "BAD:Two", "samplingmethod": "SCAN", "samplingperiod": "fast"}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert!(engine.archive_request("BAD:Two").is_none());

    let resp = app
        .clone()
        .oneshot(get_request(
            "/mgmt/bpl/archivePV?pv=BAD:Three&samplingmethod=sacn",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert!(
        body[0]["status"]
            .as_str()
            .unwrap()
            .starts_with("Failed to archive"),
        "{body}"
    );
    assert!(engine.archive_request("BAD:Three").is_none());

    // In a batch an unreadable period fails its own entry alone, as an
    // unknown method does; Java skips the entry and archives the rest.
    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/archivePV",
            serde_json::json!([
                {"pv": "BAD:Four", "samplingmethod": "SCAN", "samplingperiod": "fast"},
                {"pv": "GOOD:Five"},
            ]),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert!(
        body[0]["status"]
            .as_str()
            .unwrap()
            .starts_with("Failed to archive"),
        "{body}"
    );
    assert!(engine.archive_request("BAD:Four").is_none());
    assert!(engine.archive_request("GOOD:Five").is_some());
}

#[tokio::test]
async fn test_change_archival_parameters_period_only_keeps_method() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;

    let resp = app
        .clone()
        .oneshot(get_request(
            "/mgmt/bpl/changeArchivalParameters?pv=TEST:Counter&samplingperiod=5",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        reg.get_pv("TEST:Counter").unwrap().unwrap().sample_mode,
        SampleMode::Scan { period_secs: 5.0 }
    );

    let resp = app
        .clone()
        .oneshot(get_request(
            "/mgmt/bpl/changeArchivalParameters?pv=SIM:Sine&samplingperiod=5",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        reg.get_pv("SIM:Sine").unwrap().unwrap().sample_mode,
        SampleMode::Monitor
    );
}

#[tokio::test]
async fn test_registry_rewrites_keep_the_pva_protocol() {
    use archiver_core::registry::Protocol;
    use archiver_core::types::ArchDbType;

    let (app, reg, _dir) = build_test_app_with_pvs().await;
    reg.register_pv_with_protocol(
        "PVA:Sig",
        ArchDbType::ScalarDouble,
        &SampleMode::Monitor,
        1,
        Protocol::Pva,
    )
    .unwrap();
    reg.set_status("PVA:Sig", PvStatus::Paused).unwrap();
    let protocol = |pv: &str| reg.get_pv(pv).unwrap().unwrap().protocol;

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/putPVTypeInfo?pv=PVA:Sig&override=true",
            serde_json::json!({"PREC": "2"}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_to_json(resp.into_body()).await["protocol"], "pva");
    assert_eq!(protocol("PVA:Sig"), Protocol::Pva);

    let resp = app
        .clone()
        .oneshot(get_request(&format!(
            "/mgmt/bpl/changeTypeForPV?pv=PVA:Sig&newtype={}",
            ArchDbType::ScalarInt as i32
        )))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(protocol("PVA:Sig"), Protocol::Pva);

    let resp = app
        .clone()
        .oneshot(get_request(
            "/mgmt/bpl/renamePV?pv=PVA:Sig&newname=PVA:Renamed",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(protocol("PVA:Renamed"), Protocol::Pva);

    let resp = app
        .clone()
        .oneshot(get_request("/mgmt/bpl/exportConfig"))
        .await
        .unwrap();
    let exported: Vec<serde_json::Value> = body_to_json(resp.into_body())
        .await
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["pvName"] == "PVA:Sig")
        .cloned()
        .collect();
    assert_eq!(exported[0]["protocol"], "pva");
    let (app2, _engine2, reg2, _dir2) = build_test_app_with_fake_engine().await;
    let resp = app2
        .oneshot(post_json(
            "/mgmt/bpl/importConfig",
            serde_json::Value::Array(exported),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        reg2.get_pv("PVA:Sig").unwrap().unwrap().protocol,
        Protocol::Pva
    );
}

/// importConfig refuses a record whose DBR type it does not know instead
/// of archiving the PV as a double.
#[tokio::test]
async fn test_import_config_refuses_an_unknown_dbr_type() {
    let (app, _engine, registry, _dir) = build_test_app_with_fake_engine().await;
    let resp = app
        .oneshot(post_json(
            "/mgmt/bpl/importConfig",
            serde_json::json!([{
                "pvName": "IMPORT:Odd",
                "DBRType": 99,
                "samplingMethod": "Monitor",
                "samplingPeriod": 0.0,
                "elementCount": 1,
            }]),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_to_json(resp.into_body()).await;
    assert_eq!(body["imported"], 0);
    assert_eq!(
        body["errors"],
        serde_json::json!(["IMPORT:Odd: unknown DBRType 99"])
    );
    assert!(registry.get_pv("IMPORT:Odd").unwrap().is_none());
}

#[tokio::test]
async fn test_receive_pv_migration_keeps_the_protocol() {
    let (app, registry, _dir) = build_test_app_with_pvs().await;
    let body = serde_json::json!({
        "pvName": "MIGRATED:Pva",
        "dbrType": 6,
        "samplingMethod": "Monitor",
        "samplingPeriod": 0.0,
        "elementCount": 1,
        "protocol": "pva",
        "samples": [],
    })
    .to_string();
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/receivePVMigration")
        .header("content-type", "application/json")
        .header("X-Archiver-Proxied", "1")
        .body(Body::from(body))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        registry.get_pv("MIGRATED:Pva").unwrap().unwrap().protocol,
        archiver_core::registry::Protocol::Pva
    );
}

#[tokio::test]
async fn test_rename_pv_refuses_an_invalid_new_name_before_touching_data() {
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    let (app, reg, dir) = build_test_app_with_pvs().await;
    let seed =
        PlainPbStoragePlugin::new("sts", dir.path().to_path_buf(), PartitionGranularity::Hour);
    let ts = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    seed.append_event(
        "SIM:Cosine",
        ArchDbType::ScalarDouble,
        &ArchiverSample::new(ts, ArchiverValue::ScalarDouble(1.0)),
    )
    .await
    .unwrap();
    seed.flush_writes().await.unwrap();
    reg.set_status("SIM:Cosine", PvStatus::Paused).unwrap();

    for newname in ["SIM:Cosine2%20", "SIM%2FCosine2"] {
        let resp = app
            .clone()
            .oneshot(get_request(&format!(
                "/mgmt/bpl/renamePV?pv=SIM:Cosine&newname={newname}"
            )))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{newname}");
    }

    assert!(seed.file_path_for("SIM:Cosine", ts).exists());
    assert!(!dir.path().join("__invalid__").exists());
    assert_eq!(reg.all_pv_names().unwrap().len(), 3);
    let src = reg.get_pv("SIM:Cosine").unwrap().unwrap();
    assert_eq!(src.status, PvStatus::Paused);
}

/// putPVTypeInfo does not convert stored data, so it refuses to change an
/// archived PV's type; changeTypeForPV does that.
#[tokio::test]
async fn test_put_pv_type_info_refuses_a_type_change() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    for body in [
        serde_json::json!({"DBRType": archiver_core::types::ArchDbType::ScalarInt as i32}),
        serde_json::json!({"elementCount": 8}),
    ] {
        let resp = app
            .clone()
            .oneshot(post_json(
                "/mgmt/bpl/putPVTypeInfo?pv=SIM:Sine&override=true",
                body.clone(),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{body}");
        let r = reg.get_pv("SIM:Sine").unwrap().unwrap();
        assert_eq!(
            r.dbr_type,
            archiver_core::types::ArchDbType::ScalarDouble,
            "{body}"
        );
        assert_eq!(r.element_count, 1, "{body}");
    }
}

/// An alias is made only of a PV archived here, where removeAlias is sent:
/// putPVTypeInfo and importConfig refuse one of a PV elsewhere, and an
/// import takes an alias after the PV it names.
#[tokio::test]
async fn test_an_imported_alias_names_a_pv_here() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/putPVTypeInfo?pv=NEW:AL&createnew=true",
            serde_json::json!({"DBRType": 6, "aliasFor": "PEER:T"}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert!(reg.get_pv("NEW:AL").unwrap().is_none());

    let record = |name: &str, alias_for: Option<&str>| {
        serde_json::json!({
            "pvName": name,
            "DBRType": 6,
            "samplingMethod": "Monitor",
            "samplingPeriod": 0.0,
            "elementCount": 1,
            "status": if alias_for.is_some() { "alias" } else { "inactive" },
            "aliasFor": alias_for,
        })
    };
    let resp = app
        .oneshot(post_json(
            "/mgmt/bpl/importConfig",
            serde_json::json!([
                record("NEW:AL2", Some("PEER:T")),
                record("NEW:AL3", Some("NEW:T")),
                record("NEW:T", None),
            ]),
        ))
        .await
        .unwrap();
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["imported"], 2, "{json}");
    assert!(reg.get_pv("NEW:AL2").unwrap().is_none());
    assert_eq!(
        reg.get_pv("NEW:AL3").unwrap().unwrap().alias_for.as_deref(),
        Some("NEW:T")
    );
}

/// putPVTypeInfo does not make an archived PV an alias: its channel would
/// keep running under a name pause and delete then route elsewhere.
#[tokio::test]
async fn test_put_pv_type_info_refuses_to_make_a_pv_an_alias() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    let resp = app
        .oneshot(post_json(
            "/mgmt/bpl/putPVTypeInfo?pv=SIM:Sine&override=true",
            serde_json::json!({"aliasFor": "SIM:Cosine"}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let r = reg.get_pv("SIM:Sine").unwrap().unwrap();
    assert!(r.alias_for.is_none());
    assert_eq!(r.status, PvStatus::Active);
}

#[tokio::test]
async fn test_put_pv_type_info_pauses_only_a_new_type_info() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/putPVTypeInfo?pv=SIM:Sine&override=true",
            serde_json::json!({"PREC": "4"}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        body_to_json(resp.into_body()).await["status"],
        "Being archived"
    );
    assert_eq!(
        reg.get_pv("SIM:Sine").unwrap().unwrap().status,
        PvStatus::Active
    );

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/putPVTypeInfo?pv=NEW:Typeinfo&createnew=true",
            serde_json::json!({"DBRType": 6}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_to_json(resp.into_body()).await["status"], "Paused");
}

#[tokio::test]
async fn test_bulk_pause_resume_delete_act_on_the_alias_target() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    let req = get_request("/mgmt/bpl/addAlias?pv=SIM:Sine&aliasname=DEV:Foo");
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::OK
    );
    let status = |pv: &str| reg.get_pv(pv).unwrap().map(|r| r.status);

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/pauseArchivingPV",
            serde_json::json!(["DEV:Foo"]),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(status("SIM:Sine"), Some(PvStatus::Paused));
    assert_eq!(status("DEV:Foo"), Some(PvStatus::Alias));

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/resumeArchivingPV",
            serde_json::json!(["DEV:Foo"]),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(status("SIM:Sine"), Some(PvStatus::Active));
    assert_eq!(status("DEV:Foo"), Some(PvStatus::Alias));

    let resp = app
        .clone()
        .oneshot(get_request("/mgmt/bpl/pauseArchivingPV?pv=DEV:F*"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(status("SIM:Sine"), Some(PvStatus::Paused));
    assert_eq!(status("DEV:Foo"), Some(PvStatus::Alias));

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/deletePV",
            serde_json::json!(["DEV:Foo"]),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(status("SIM:Sine"), None);
    assert_eq!(status("DEV:Foo"), None);
}

#[tokio::test]
async fn test_pause_resume_delete_refuse_a_pv_that_is_not_archived() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;

    for uri in [
        "/mgmt/bpl/pauseArchivingPV?pv=NOPE:PV",
        "/mgmt/bpl/resumeArchivingPV?pv=NOPE:PV",
        "/mgmt/bpl/deletePV?pv=NOPE:PV",
    ] {
        let resp = app.clone().oneshot(get_request(uri)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{uri}");
    }

    for uri in [
        "/mgmt/bpl/pauseArchivingPV",
        "/mgmt/bpl/resumeArchivingPV",
        "/mgmt/bpl/deletePV",
    ] {
        let resp = app
            .clone()
            .oneshot(post_json(uri, serde_json::json!(["NOPE:PV"])))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{uri}");
        let body = body_to_json(resp.into_body()).await;
        assert_eq!(
            body[0]["status"], "PV NOPE:PV is not currently being archived",
            "{uri}"
        );
    }

    assert!(reg.get_pv("NOPE:PV").unwrap().is_none());
}

#[tokio::test]
async fn test_import_config_refuses_existing_pvs_and_starts_new_ones() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    let record = |pv: &str, dbr: i32, status: &str| {
        serde_json::json!({
            "pvName": pv,
            "DBRType": dbr,
            "samplingMethod": "Monitor",
            "samplingPeriod": 0.0,
            "elementCount": 1,
            "status": status,
        })
    };

    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/importConfig",
            serde_json::json!([
                record("SIM:Sine", 5, "paused"),
                record("NEW:Imported", 6, "active"),
                record("NEW:Kept", 6, "paused"),
            ]),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["imported"], 2);
    assert_eq!(
        json["errors"],
        serde_json::json!(["SIM:Sine: already being archived"])
    );

    let sine = reg.get_pv("SIM:Sine").unwrap().unwrap();
    assert_eq!(sine.status, PvStatus::Active);
    assert_eq!(
        sine.dbr_type,
        archiver_core::types::ArchDbType::ScalarDouble
    );
    assert_eq!(
        reg.get_pv("NEW:Imported").unwrap().unwrap().status,
        PvStatus::Active
    );
    assert_eq!(
        reg.get_pv("NEW:Kept").unwrap().unwrap().status,
        PvStatus::Paused
    );

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/getNeverConnectedPVsForThisAppliance",
        ))
        .await
        .unwrap();
    let never_connected = body_to_json(resp.into_body()).await;
    let never_connected = never_connected.as_array().unwrap();
    assert!(never_connected.contains(&serde_json::json!("NEW:Imported")));
    assert!(!never_connected.contains(&serde_json::json!("NEW:Kept")));
}

/// An imported alias is written as an alias and never started, and a
/// status the archiver does not write is refused, not read as active.
#[tokio::test]
async fn test_import_config_starts_no_alias_and_refuses_an_unknown_status() {
    let (app, reg, _dir) = build_test_app_with_pvs().await;
    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/importConfig",
            serde_json::json!([
                {
                    "pvName": "NEW:Alias",
                    "DBRType": 6,
                    "samplingMethod": "Monitor",
                    "samplingPeriod": 0.0,
                    "elementCount": 1,
                    "aliasFor": "SIM:Sine",
                },
                {
                    "pvName": "NEW:Caps",
                    "DBRType": 6,
                    "samplingMethod": "Monitor",
                    "samplingPeriod": 0.0,
                    "elementCount": 1,
                    "status": "Paused",
                },
            ]),
        ))
        .await
        .unwrap();
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["imported"], 1);
    assert_eq!(
        json["errors"],
        serde_json::json!(["NEW:Caps: unknown status \"Paused\""])
    );
    assert_eq!(
        reg.get_pv("NEW:Alias").unwrap().unwrap().status,
        PvStatus::Alias
    );
    assert!(reg.get_pv("NEW:Caps").unwrap().is_none());

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/getNeverConnectedPVsForThisAppliance",
        ))
        .await
        .unwrap();
    let never_connected = body_to_json(resp.into_body()).await;
    assert!(
        !never_connected
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("NEW:Alias"))
    );
}

/// appendAndAliasPV aliases the stored name, not the `pva://` form the
/// request gave, and archives over the protocol the prefix named.
#[tokio::test]
async fn test_append_and_alias_pv_aliases_a_prefixed_name() {
    let (app, engine, reg, _dir) = build_test_app_with_fake_engine().await;
    // What the engine's archive_pv leaves in the registry.
    reg.register_pv(
        "AA:PVA",
        archiver_core::types::ArchDbType::ScalarDouble,
        &SampleMode::Monitor,
        1,
    )
    .unwrap();

    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/appendAndAliasPV?pv=pva%3A%2F%2FAA%3APVA&aliasname=AA%3AALIAS",
        ))
        .await
        .unwrap();
    let status = resp.status();
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(status, StatusCode::OK, "{json}");
    assert_eq!(json["pv"], "AA:PVA");
    assert_eq!(
        reg.get_pv("AA:ALIAS")
            .unwrap()
            .unwrap()
            .alias_for
            .as_deref(),
        Some("AA:PVA")
    );
    assert_eq!(
        engine.archive_request("AA:PVA").map(|(_, p)| p),
        Some(archiver_core::registry::Protocol::Pva.into())
    );
}

/// archivePV tells the client a request whose PV has not connected is
/// kept, not started.
#[tokio::test]
async fn test_archive_pv_reports_a_kept_request() {
    let (app, engine, _reg, _dir) = build_test_app_with_fake_engine().await;
    engine.set_unconnected("LATE:PV");
    let resp = app
        .oneshot(post_json(
            "/mgmt/bpl/archivePV",
            serde_json::json!({"pv": "LATE:PV"}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = String::from_utf8_lossy(&body);
    assert!(
        body.contains("Archive request submitted for PV LATE:PV"),
        "{body}"
    );
    assert!(engine.is_kept("LATE:PV"));
}

/// A second archivePV for a PV with a request in flight is answered
/// already submitted, single or bulk, as Java's ArchivePVAction does.
#[tokio::test]
async fn test_archive_pv_answers_a_second_request_already_submitted() {
    let (app, engine, _reg, _dir) = build_test_app_with_fake_engine().await;
    engine.set_unconnected("LATE:PV");
    for (i, body) in [
        serde_json::json!({"pv": "LATE:PV"}),
        serde_json::json!({"pv": "LATE:PV"}),
        serde_json::json!([{"pv": "LATE:PV"}]),
    ]
    .into_iter()
    .enumerate()
    {
        let resp = app
            .clone()
            .oneshot(post_json("/mgmt/bpl/archivePV", body))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "request {i}");
        let text = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&text).to_lowercase();
        assert_eq!(text.contains("already submitted"), i > 0, "{i}: {text}");
    }
}

/// getPVStatus answers "Initial sampling" for a PV whose archive request
/// waits on its connect, as Java does; a peer probing it takes it as
/// claimed.
#[tokio::test]
async fn test_get_pv_status_of_a_kept_request() {
    let (app, engine, _reg, _dir) = build_test_app_with_fake_engine().await;
    engine.set_unconnected("LATE:PV");
    let resp = app
        .clone()
        .oneshot(post_json(
            "/mgmt/bpl/archivePV",
            serde_json::json!({"pv": "LATE:PV"}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getPVStatus?pv=LATE:PV"))
        .await
        .unwrap();
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["status"], "Initial sampling", "{json}");
}

/// appendAndAliasPV withdraws a request whose PV has not connected: the
/// alias needs the PV registered.
#[tokio::test]
async fn test_append_and_alias_pv_withdraws_a_kept_request() {
    let (app, engine, reg, _dir) = build_test_app_with_fake_engine().await;
    engine.set_unconnected("AA:LATE");
    let resp = app
        .oneshot(get_request(
            "/mgmt/bpl/appendAndAliasPV?pv=AA%3ALATE&aliasname=AA%3ALATEALIAS",
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(!engine.is_kept("AA:LATE"));
    assert!(reg.get_pv("AA:LATEALIAS").unwrap().is_none());
}

/// A plain-list archivePV body archives a `pva://` name over PVA.
#[tokio::test]
async fn test_archive_pv_plain_list_keeps_the_protocol_prefix() {
    let (app, engine, _reg, _dir) = build_test_app_with_fake_engine().await;
    let req = Request::builder()
        .method("POST")
        .uri("/mgmt/bpl/archivePV")
        .header("content-type", "text/plain")
        .body(Body::from("pva://LIST:PVA\nLIST:BARE"))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        engine.archive_request("LIST:PVA").map(|(_, p)| p),
        Some(archiver_core::registry::Protocol::Pva.into())
    );
    assert_eq!(
        engine.archive_request("LIST:BARE").map(|(_, p)| p),
        Some(archiver_core::registry::RequestedProtocol::Unnamed)
    );
}

/// Java's getPVsByDroppedEvents* reports: `eventsDropped` as a string,
/// most first and by name on a tie, `limit` of them; a paused PV is in
/// none, as Java's pause takes it off the engine's channel list.
#[tokio::test]
async fn test_pvs_by_dropped_events_reports() {
    use archiver_api::services::traits::PvCountersDto;
    let (app, engine, registry, _dir) = build_test_app_with_fake_engine().await;
    for (pv, drops) in [("PV:A", 3), ("PV:B", 7), ("PV:C", 3), ("PV:None", 0)] {
        engine.set_counters(
            pv,
            PvCountersDto {
                buffer_overflow_drops: drops,
                timestamp_drops: drops,
                type_change_drops: drops,
                ..Default::default()
            },
        );
        registry
            .register_pv(
                pv,
                archiver_core::types::ArchDbType::ScalarDouble,
                &SampleMode::Monitor,
                1,
            )
            .unwrap();
    }
    registry.set_status("PV:C", PvStatus::Paused).unwrap();
    archiver_api::services::traits::ArchiverCommand::pause_pv(engine.as_ref(), "PV:C")
        .await
        .unwrap();
    let report = |path: &str| {
        let app = app.clone();
        let uri = format!("/mgmt/bpl/{path}");
        async move { body_to_json(app.oneshot(get_request(&uri)).await.unwrap().into_body()).await }
    };
    let all = serde_json::json!([
        {"pvName": "PV:B", "eventsDropped": "7"},
        {"pvName": "PV:A", "eventsDropped": "3"},
    ]);
    assert_eq!(report("getPVsByDroppedEventsBuffer").await, all);
    assert_eq!(report("getPVsByDroppedEventsTimestamp").await, all);
    assert_eq!(
        report("getPVsByDroppedEventsBuffer?limit=2").await,
        serde_json::json!([
            {"pvName": "PV:B", "eventsDropped": "7"},
            {"pvName": "PV:A", "eventsDropped": "3"},
        ])
    );
    assert_eq!(report("getPVsByDroppedEventsTypeChange").await, all);
}

/// getPVsByWriteErrors lists the PVs whose samples the write path lost or
/// delayed, most first, `limit` of them, readable without a key.
#[tokio::test]
async fn test_pvs_by_write_errors_report() {
    use archiver_api::services::traits::PvCountersDto;
    let (app, engine, _registry, _dir) = build_test_app_with_fake_engine().await;
    engine.set_counters(
        "PV:Disk",
        PvCountersDto {
            storage_write_errors: 4,
            flush_losses: 1,
            ..Default::default()
        },
    );
    engine.set_counters(
        "PV:Slow",
        PvCountersDto {
            storage_append_timeouts: 2,
            ..Default::default()
        },
    );
    engine.set_counters("PV:Fine", PvCountersDto::default());
    let report = |uri: &'static str| {
        let app = app.clone();
        async move { body_to_json(app.oneshot(get_request(uri)).await.unwrap().into_body()).await }
    };
    let disk = serde_json::json!({
        "pvName": "PV:Disk",
        "storageWriteErrors": 4,
        "storageAppendTimeouts": 0,
        "flushLosses": 1,
        "shardClosedDrops": 0,
        "shutdownAbandonedDrops": 0,
    });
    let slow = serde_json::json!({
        "pvName": "PV:Slow",
        "storageWriteErrors": 0,
        "storageAppendTimeouts": 2,
        "flushLosses": 0,
        "shardClosedDrops": 0,
        "shutdownAbandonedDrops": 0,
    });
    assert_eq!(
        report("/mgmt/bpl/getPVsByWriteErrors").await,
        serde_json::json!([disk.clone(), slow])
    );
    assert_eq!(
        report("/mgmt/bpl/getPVsByWriteErrors?limit=1").await,
        serde_json::json!([disk])
    );

    let (app, _dir) = build_test_app_with_auth().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getPVsByWriteErrors"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

/// getStorageMetricsForAppliance gives each store's filesystem space in GB,
/// as Java's numbers are written, without a key.
#[tokio::test]
async fn test_storage_metrics_for_appliance() {
    let (app, _dir) = build_test_app_with_auth().await;
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getStorageMetricsForAppliance"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let stores = body_to_json(resp.into_body()).await;
    let stores = stores.as_array().unwrap();
    assert!(!stores.is_empty());
    let number =
        |v: &serde_json::Value| -> f64 { v.as_str().unwrap().replace(',', "").parse().unwrap() };
    for store in stores {
        assert!(store["name"].is_string(), "{store}");
        let (total, available) = (
            number(&store["total_space"]),
            number(&store["available_space"]),
        );
        assert!(total > 0.0 && available <= total, "{store}");
        let percent = number(&store["available_space_percent"]);
        assert!((0.0..=100.0).contains(&percent), "{store}");
    }
}

/// A store whose full walk must not run: the storage report reads only
/// each store's root.
struct NoWalkStorage(PlainPbStoragePlugin);

#[async_trait::async_trait]
impl archiver_core::storage::traits::StoragePlugin for NoWalkStorage {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn partition_granularity(&self) -> PartitionGranularity {
        self.0.partition_granularity()
    }

    async fn append_event(
        &self,
        pv: &str,
        dbr_type: archiver_core::types::ArchDbType,
        sample: &archiver_core::types::ArchiverSample,
    ) -> anyhow::Result<()> {
        self.0.append_event(pv, dbr_type, sample).await
    }

    async fn get_data(
        &self,
        pv: &str,
        start: SystemTime,
        end: SystemTime,
    ) -> anyhow::Result<Vec<Box<dyn archiver_core::storage::traits::EventStream>>> {
        self.0.get_data(pv, start, end).await
    }

    async fn read_all_pv_data(
        &self,
        pv: &str,
    ) -> anyhow::Result<Vec<Box<dyn archiver_core::storage::traits::EventStream>>> {
        self.0.read_all_pv_data(pv).await
    }

    async fn get_last_known_event(
        &self,
        pv: &str,
    ) -> anyhow::Result<Option<archiver_core::types::ArchiverSample>> {
        self.0.get_last_known_event(pv).await
    }

    fn stores_for_pv(
        &self,
        pv: &str,
    ) -> anyhow::Result<Vec<archiver_core::storage::traits::StoreSummary>> {
        self.0.stores_for_pv(pv)
    }

    async fn appliance_metrics(
        &self,
    ) -> anyhow::Result<Vec<archiver_core::storage::traits::StoreSummary>> {
        panic!("the storage report walked every data file")
    }

    fn store_roots(&self) -> Vec<(String, std::path::PathBuf)> {
        self.0.store_roots()
    }
}

/// getStorageMetricsForAppliance reads each store's filesystem without
/// walking the store's data files, as Java asks only the filesystem.
#[tokio::test]
async fn test_storage_metrics_for_appliance_walks_no_store() {
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    let repo = Arc::new(RegistryRepository::new(registry));
    let engine = Arc::new(archiver_api::services::fakes::FakeArchiverControl::new());
    let state = AppState {
        storage: Arc::new(NoWalkStorage(PlainPbStoragePlugin::new(
            "sts",
            dir.path().to_path_buf(),
            PartitionGranularity::Hour,
        ))),
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: engine.clone(),
        archiver_cmd: engine,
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
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getStorageMetricsForAppliance"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let stores = body_to_json(resp.into_body()).await;
    assert_eq!(stores[0]["name"], "sts", "{stores}");
    assert!(stores[0]["total_space"].is_string(), "{stores}");
}

/// getETLFailures lists, for each ETL step, the PVs whose latest run
/// failed, readable without a key.
#[cfg(unix)]
#[tokio::test]
async fn test_etl_failures_report() {
    use archiver_core::etl::executor::EtlExecutor;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let sts = Arc::new(PlainPbStoragePlugin::new(
        "STS",
        dir.path().join("sts"),
        PartitionGranularity::Hour,
    ));
    let mts = Arc::new(PlainPbStoragePlugin::new(
        "MTS",
        dir.path().join("mts"),
        PartitionGranularity::Day,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv(
            "LOCKED:Pv",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let ts = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    sts.append_event(
        "LOCKED:Pv",
        ArchDbType::ScalarDouble,
        &ArchiverSample::new(ts, ArchiverValue::ScalarDouble(1.0)),
    )
    .await
    .unwrap();
    sts.flush_writes().await.unwrap();
    let locked = dir.path().join("sts/LOCKED");
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::read_dir(&locked).is_ok() {
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipped: root reads a mode-000 directory");
        return;
    }

    let executor =
        Arc::new(EtlExecutor::new(sts.clone(), mts, 3600, 5, 3).with_pv_registry(registry.clone()));
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let etl = tokio::spawn({
        let executor = executor.clone();
        async move { executor.run(stopped).await }
    });
    let started = std::time::Instant::now();
    while executor.failures().is_empty() {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "no ETL run failed"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop.send(true).unwrap();
    etl.await.unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();

    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let repo = Arc::new(RegistryRepository::new(registry));
    let archiver = Arc::new(ChannelArchiverControl::new(Arc::new(channel_mgr)));
    let state = AppState {
        storage: sts,
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: archiver.clone(),
        archiver_cmd: archiver,
        cluster: None,
        api_keys: Some(vec!["test-secret-key".to_string()]),
        cluster_api_key: None,
        metrics_handle: None,
        rate_limiter: None,
        trust_proxy_headers: false,
        failover: None,
        etl_chain: vec![executor],
        reassign_appliance_enabled: false,
    };
    let app = build_router(state, &SecurityConfig::default());
    let resp = app
        .oneshot(get_request("/mgmt/bpl/getETLFailures"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let report = body_to_json(resp.into_body()).await;
    let report = report.as_array().unwrap();
    assert_eq!(report.len(), 1, "{report:?}");
    assert_eq!(report[0]["pvName"], "LOCKED:Pv");
    assert_eq!(report[0]["source"], "STS");
    assert_eq!(report[0]["dest"], "MTS");
    assert_eq!(report[0]["failedRuns"], 1);
    assert!(report[0]["error"].as_str().is_some_and(|e| !e.is_empty()));
}
