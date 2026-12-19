mod common;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use archiver_api::services::impls::{ChannelArchiverControl, RegistryRepository};
use archiver_api::{AppState, build_router};
use archiver_core::config::SecurityConfig;
use archiver_core::registry::{PvRegistry, SampleMode};
use archiver_core::storage::partition::PartitionGranularity;
use archiver_core::storage::plainpb::PlainPbStoragePlugin;
use archiver_core::storage::plainpb::reader::PbFileReader;
use archiver_core::storage::tiered::TieredStorage;
use archiver_core::storage::traits::{EventStream, StoragePlugin};
use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

/// Build a test app with sample data pre-populated in storage.
async fn build_retrieval_app() -> (axum::Router, SystemTime, SystemTime, tempfile::TempDir) {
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
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();

    // Write 20 samples, 1 second apart.
    let base_time = SystemTime::now() - Duration::from_secs(600);
    for i in 0..20 {
        let ts = base_time + Duration::from_secs(i);
        let val = (i as f64 * 0.1).sin();
        let sample = ArchiverSample::new(ts, ArchiverValue::ScalarDouble(val));
        storage
            .append_event("SIM:Sine", ArchDbType::ScalarDouble, &sample)
            .await
            .unwrap();
    }
    let data_start = base_time;
    let data_end = base_time + Duration::from_secs(19);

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
    (
        build_router(state, &SecurityConfig::default()),
        data_start,
        data_end,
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

fn to_rfc3339(t: SystemTime) -> String {
    chrono::DateTime::<chrono::Utc>::from(t)
        .format("%Y-%m-%dT%H:%M:%S.%fZ")
        .to_string()
}

// --- Tests ---

#[tokio::test]
async fn test_get_data_json_basic() {
    let (app, start, end, _dir) = build_retrieval_app().await;
    let from = to_rfc3339(start - Duration::from_secs(1));
    let to = to_rfc3339(end + Duration::from_secs(1));
    let uri = format!("/retrieval/data/getData.json?pv=SIM:Sine&from={from}&to={to}");

    let resp = app.oneshot(get_request(&uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let arr = json.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["meta"]["name"], "SIM:Sine");
    let data = arr[0]["data"].as_array().unwrap();
    assert_eq!(data.len(), 20);
    // Each sample should have secs, nanos, val, severity, status.
    let first = &data[0];
    assert!(first["secs"].is_number());
    assert!(first["nanos"].is_number());
    assert!(first["val"].is_number());
    assert!(first["severity"].is_number());
    assert!(first["status"].is_number());
}

#[tokio::test]
async fn test_get_data_json_time_filter() {
    let (app, start, _end, _dir) = build_retrieval_app().await;
    // Request only first 5 seconds of data.
    let from = to_rfc3339(start);
    let to = to_rfc3339(start + Duration::from_secs(5));
    let uri = format!("/retrieval/data/getData.json?pv=SIM:Sine&from={from}&to={to}");

    let resp = app.oneshot(get_request(&uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let data = json[0]["data"].as_array().unwrap();
    // Should have at most 6 samples (seconds 0..5 inclusive).
    assert!(data.len() <= 6, "Expected <= 6 samples, got {}", data.len());
    assert!(data.len() >= 4, "Expected >= 4 samples, got {}", data.len());
}

#[tokio::test]
async fn test_get_data_json_limit() {
    let (app, start, end, _dir) = build_retrieval_app().await;
    let from = to_rfc3339(start - Duration::from_secs(1));
    let to = to_rfc3339(end + Duration::from_secs(1));
    let uri = format!("/retrieval/data/getData.json?pv=SIM:Sine&from={from}&to={to}&limit=10");

    let resp = app.oneshot(get_request(&uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let data = json[0]["data"].as_array().unwrap();
    assert_eq!(data.len(), 10);
}

/// A PV neither registered nor stored is 404 in every format, as Java
/// answers a PV it has no type info for; one whose data is still stored
/// is read, as Java's SearchStoreForRetiredPvs reads a retired PV.
#[tokio::test]
async fn test_get_data_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    put(storage.as_ref(), "RETIRED:PV", on_day(10, 0, 1), 1.0).await;
    let app = app_over(storage, "KNOWN:PV").await;
    let range = format!(
        "from={}&to={}",
        to_rfc3339(on_day(10, 0, 0)),
        to_rfc3339(on_day(11, 0, 0))
    );
    for format in ["json", "csv", "raw"] {
        let uri = format!("/retrieval/data/getData.{format}?pv=NONEXIST:PV&{range}");
        let resp = app.clone().oneshot(get_request(&uri)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{format}");
    }
    let data = get_json(
        &app,
        &format!("/retrieval/data/getData.json?pv=RETIRED:PV&{range}"),
    )
    .await;
    assert_eq!(data.len(), 1);
}

#[tokio::test]
async fn test_get_data_csv_basic() {
    let (app, start, end, _dir) = build_retrieval_app().await;
    let from = to_rfc3339(start - Duration::from_secs(1));
    let to = to_rfc3339(end + Duration::from_secs(1));
    let uri = format!("/retrieval/data/getData.csv?pv=SIM:Sine&from={from}&to={to}");

    let resp = app.oneshot(get_request(&uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let ct = resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(ct, "text/csv");
    let body = body_to_bytes(resp.into_body()).await;
    let text = String::from_utf8(body).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    // 20 rows, then the empty line Java's close() prints.
    assert_eq!(lines.len(), 21);
    assert_eq!(lines[20], "");
}

#[tokio::test]
async fn test_get_data_raw_basic() {
    let (app, start, end, _dir) = build_retrieval_app().await;
    let from = to_rfc3339(start - Duration::from_secs(1));
    let to = to_rfc3339(end + Duration::from_secs(1));
    let uri = format!("/retrieval/data/getData.raw?pv=SIM:Sine&from={from}&to={to}");

    let resp = app.oneshot(get_request(&uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let ct = resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(ct, "application/x-protobuf");
    let body = body_to_bytes(resp.into_body()).await;
    assert!(!body.is_empty());
}

#[tokio::test]
async fn test_get_data_json_iso_formats() {
    let (app, start, end, _dir) = build_retrieval_app().await;
    // An offset instead of `Z`, no fraction.
    let dt_start = chrono::DateTime::<chrono::Utc>::from(start - Duration::from_secs(1));
    let dt_end = chrono::DateTime::<chrono::Utc>::from(end + Duration::from_secs(1));
    let from = dt_start.format("%Y-%m-%dT%H:%M:%S%%2B00:00").to_string();
    let to = dt_end.format("%Y-%m-%dT%H:%M:%S%%2B00:00").to_string();
    let uri = format!("/retrieval/data/getData.json?pv=SIM:Sine&from={from}&to={to}");

    let resp = app.oneshot(get_request(&uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let data = json[0]["data"].as_array().unwrap();
    assert_eq!(data.len(), 20);
}

#[tokio::test]
async fn test_get_data_json_post_processor() {
    let (app, start, end, _dir) = build_retrieval_app().await;
    let from = to_rfc3339(start - Duration::from_secs(1));
    let to = to_rfc3339(end + Duration::from_secs(1));
    // Use mean_60 post-processor syntax.
    let uri = format!("/retrieval/data/getData.json?pv=mean_60(SIM:Sine)&from={from}&to={to}");

    let resp = app.oneshot(get_request(&uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let arr = json.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    // mean_60 over 20 seconds of data should produce fewer samples than raw.
    let data = arr[0]["data"].as_array().unwrap();
    assert!(data.len() < 20);
}

/// ncount counts the samples in [from, to] only: the sample before `from`
/// that getData leads with is not one of them (Java `NCount`).
#[tokio::test]
async fn test_get_data_ncount_counts_only_the_window() {
    let (app, start, end, _dir) = build_retrieval_app().await;
    let from = start + Duration::from_millis(4500);
    let uri = format!(
        "/retrieval/data/getData.json?pv=ncount_60(SIM:Sine)&from={}&to={}",
        to_rfc3339(from),
        to_rfc3339(end + Duration::from_secs(1)),
    );
    let resp = app.oneshot(get_request(&uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let counts: Vec<f64> = json[0]["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["val"].as_f64().unwrap())
        .collect();
    assert_eq!(counts, [15.0]);
}

/// The 20 samples end at `end` with sin(1.9); a window after them sees the
/// PV constant at that value.
fn last_value() -> f64 {
    (19.0f64 * 0.1).sin()
}

/// A window the PV holds constant through answers its value then: the
/// last sample before `from`, as Java's MergeDedupConsumer sends it
/// (consumeEventStreamAndOutputToMimeResponse, pushRemainingEvents).
#[tokio::test]
async fn test_get_data_json_constant_window_gives_the_prior_value() {
    let (app, _start, end, _dir) = build_retrieval_app().await;
    let from = to_rfc3339(end + Duration::from_secs(60));
    let to = to_rfc3339(end + Duration::from_secs(120));
    let uri = format!("/retrieval/data/getData.json?pv=SIM:Sine&from={from}&to={to}");
    let json = body_to_json(app.oneshot(get_request(&uri)).await.unwrap().into_body()).await;
    let data = json[0]["data"].as_array().unwrap();
    assert_eq!(data.len(), 1);
    assert_eq!(data[0]["val"].as_f64().unwrap(), last_value());
    let secs = chrono::DateTime::<chrono::Utc>::from(end).timestamp();
    assert_eq!(data[0]["secs"].as_i64().unwrap(), secs);
}

/// A window that starts between samples opens with the one before it, then
/// every sample in it.
#[tokio::test]
async fn test_get_data_json_window_opens_with_the_prior_sample() {
    let (app, start, end, _dir) = build_retrieval_app().await;
    let from = to_rfc3339(start + Duration::from_millis(5500));
    let to = to_rfc3339(end);
    let uri = format!("/retrieval/data/getData.json?pv=SIM:Sine&from={from}&to={to}");
    let json = body_to_json(app.oneshot(get_request(&uri)).await.unwrap().into_body()).await;
    let data = json[0]["data"].as_array().unwrap();
    let vals: Vec<f64> = data.iter().map(|d| d["val"].as_f64().unwrap()).collect();
    let want: Vec<f64> = (5..20).map(|i| (i as f64 * 0.1).sin()).collect();
    assert_eq!(vals, want);
}

#[tokio::test]
async fn test_get_data_csv_constant_window_gives_the_prior_value() {
    let (app, _start, end, _dir) = build_retrieval_app().await;
    let from = to_rfc3339(end + Duration::from_secs(60));
    let to = to_rfc3339(end + Duration::from_secs(120));
    let uri = format!("/retrieval/data/getData.csv?pv=SIM:Sine&from={from}&to={to}");
    let body = body_to_bytes(app.oneshot(get_request(&uri)).await.unwrap().into_body()).await;
    let text = String::from_utf8(body).unwrap();
    let rows: Vec<&str> = text.lines().filter(|l| !l.is_empty()).collect();
    assert_eq!(rows.len(), 1);
    let val: f64 = rows[0].split(',').nth(1).unwrap().parse().unwrap();
    assert_eq!(val, last_value());
}

#[tokio::test]
async fn test_get_data_raw_constant_window_gives_the_prior_value() {
    use archiver_core::storage::plainpb::reader::PbBytesReader;
    let (app, _start, end, _dir) = build_retrieval_app().await;
    let from = to_rfc3339(end + Duration::from_secs(60));
    let to = to_rfc3339(end + Duration::from_secs(120));
    let uri = format!("/retrieval/data/getData.raw?pv=SIM:Sine&from={from}&to={to}");
    let body = body_to_bytes(app.oneshot(get_request(&uri)).await.unwrap().into_body()).await;
    let mut reader = PbBytesReader::from_bytes(body).unwrap();
    let sample = reader.next_event().unwrap().expect("the prior sample");
    assert_eq!(sample.value, ArchiverValue::ScalarDouble(last_value()));
    let truncated = |t: SystemTime| {
        t.duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_micros()
    };
    assert_eq!(truncated(sample.timestamp), truncated(end));
    assert!(reader.next_event().unwrap().is_none());
}

/// An app serving `storage`, with `pv` archived as a double.
async fn app_over(storage: Arc<dyn StoragePlugin>, pv: &str) -> axum::Router {
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    app_with(storage, registry).await
}

async fn app_with(storage: Arc<dyn StoragePlugin>, registry: Arc<PvRegistry>) -> axum::Router {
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

/// STS hourly, MTS daily and LTS yearly under `dir`.
fn tiers(dir: &std::path::Path) -> Arc<TieredStorage> {
    let tier = |name: &str, granularity| {
        Arc::new(PlainPbStoragePlugin::new(name, dir.join(name), granularity))
    };
    Arc::new(TieredStorage {
        sts: tier("STS", PartitionGranularity::Hour),
        mts: tier("MTS", PartitionGranularity::Day),
        lts: tier("LTS", PartitionGranularity::Year),
    })
}

/// 2024-03-15 at `h:m:s` UTC.
fn on_day(h: u32, m: u32, s: u32) -> SystemTime {
    chrono::NaiveDate::from_ymd_opt(2024, 3, 15)
        .unwrap()
        .and_hms_opt(h, m, s)
        .unwrap()
        .and_utc()
        .into()
}

async fn put(storage: &dyn StoragePlugin, pv: &str, at: SystemTime, val: f64) {
    let sample = ArchiverSample::new(at, ArchiverValue::ScalarDouble(val));
    storage
        .append_event(pv, ArchDbType::ScalarDouble, &sample)
        .await
        .unwrap();
    storage.flush_writes().await.unwrap();
}

async fn get_json(app: &axum::Router, uri: &str) -> Vec<serde_json::Value> {
    let resp = app.clone().oneshot(get_request(uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    json[0]["data"].as_array().unwrap().clone()
}

/// `PV.FIELD` of a PV archiving FIELD answers the field's values, each
/// as a sample of the PV's type, by the PV's name or an alias of it, as
/// Java's ExtraFieldsPostProcessor answers it.
#[tokio::test]
async fn test_get_data_of_a_field_answers_its_archived_values() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    for (s, hihi) in [(1, Some("5")), (2, None), (3, Some("7.5"))] {
        let mut sample =
            ArchiverSample::new(on_day(10, 0, s), ArchiverValue::ScalarDouble(s as f64));
        sample.severity = s as i32;
        if let Some(hihi) = hihi {
            sample.field_values = vec![("HIHI".to_string(), hihi.to_string())];
        }
        storage
            .append_event("F:PV", ArchDbType::ScalarDouble, &sample)
            .await
            .unwrap();
    }
    storage.flush_writes().await.unwrap();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("F:PV", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    registry
        .update_archive_fields("F:PV", &["HIHI".to_string()])
        .unwrap();
    registry.add_alias("F:Alias", "F:PV").unwrap();
    let app = app_with(storage, registry).await;

    let range = format!(
        "from={}&to={}",
        to_rfc3339(on_day(10, 0, 0)),
        to_rfc3339(on_day(10, 1, 0))
    );
    for pv in ["F:PV.HIHI", "F:Alias.HIHI"] {
        let data = get_json(
            &app,
            &format!("/retrieval/data/getData.json?pv={pv}&{range}"),
        )
        .await;
        let got: Vec<(f64, i64)> = data
            .iter()
            .map(|s| (s["val"].as_f64().unwrap(), s["severity"].as_i64().unwrap()))
            .collect();
        assert_eq!(got, [(5.0, 1), (7.5, 3)], "{pv}");
    }
}

/// `timeranges` answers its spans and, between them, only the value in
/// effect when the next span starts, none when a sample comes at that
/// start, as Java reads each span; an odd count of times is refused, as
/// Java refuses it.
#[tokio::test]
async fn test_get_data_answers_the_timeranges_spans() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    for s in (1..=10).filter(|&s| s != 7) {
        put(storage.as_ref(), "T:PV", on_day(10, 0, s), s as f64).await;
    }
    let app = app_over(storage, "T:PV").await;
    let spans = [(2, 4), (7, 8), (10, 10)]
        .iter()
        .flat_map(|&(a, b)| [on_day(10, 0, a), on_day(10, 0, b)])
        .map(to_rfc3339)
        .collect::<Vec<_>>()
        .join(",");
    let uri = format!("/retrieval/data/getData.json?pv=T:PV&timeranges={spans}");
    let vals: Vec<f64> = get_json(&app, &uri)
        .await
        .iter()
        .map(|s| s["val"].as_f64().unwrap())
        .collect();
    assert_eq!(vals, [2.0, 3.0, 4.0, 6.0, 8.0, 10.0]);
    // A post-processor summarises the spans' samples alone.
    let mean = get_json(&app, &format!("{uri}&pp=mean_60")).await;
    assert_eq!(mean.len(), 1);
    assert_eq!(mean[0]["val"].as_f64(), Some(33.0 / 6.0));

    let odd = format!(
        "/retrieval/data/getData.json?pv=T:PV&timeranges={}",
        to_rfc3339(on_day(10, 0, 2))
    );
    let resp = app.clone().oneshot(get_request(&odd)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

/// A sample's field values come in its `fields`, as Java's JSONResponse
/// writes them; a sample with none has no `fields`.
#[tokio::test]
async fn test_get_data_json_writes_a_samples_fields() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let mut with = ArchiverSample::new(on_day(10, 0, 1), ArchiverValue::ScalarDouble(1.0));
    with.field_values = vec![("cnxlostepsecs".to_string(), "5".to_string())];
    let without = ArchiverSample::new(on_day(10, 0, 2), ArchiverValue::ScalarDouble(2.0));
    for sample in [&with, &without] {
        storage
            .append_event("T:Fields", ArchDbType::ScalarDouble, sample)
            .await
            .unwrap();
    }
    storage.flush_writes().await.unwrap();
    let app = app_over(storage, "T:Fields").await;
    let data = get_json(
        &app,
        &format!(
            "/retrieval/data/getData.json?pv=T:Fields&from={}&to={}",
            to_rfc3339(on_day(10, 0, 1)),
            to_rfc3339(on_day(10, 0, 3)),
        ),
    )
    .await;
    assert_eq!(data[0]["fields"], serde_json::json!({"cnxlostepsecs": "5"}));
    assert!(data[1].get("fields").is_none(), "{}", data[1]);
}

/// ETL copies a partition before it deletes it, so between the two the
/// same samples sit in two tiers; a client sees each once, and a count
/// counts it once.
#[tokio::test]
async fn test_get_data_tiers_holding_the_same_samples_send_each_once() {
    let dir = tempfile::tempdir().unwrap();
    let storage = tiers(dir.path());
    for i in 0..10 {
        let at = on_day(10, 0, i);
        put(storage.mts.as_ref(), "T:Dup", at, i as f64).await;
        put(storage.sts.as_ref(), "T:Dup", at, i as f64).await;
    }
    let app = app_over(storage, "T:Dup").await;
    let from = to_rfc3339(on_day(10, 0, 0));
    let to = to_rfc3339(on_day(10, 0, 30));

    let data = get_json(
        &app,
        &format!("/retrieval/data/getData.json?pv=T:Dup&from={from}&to={to}"),
    )
    .await;
    let vals: Vec<f64> = data.iter().map(|d| d["val"].as_f64().unwrap()).collect();
    assert_eq!(vals, (0..10).map(f64::from).collect::<Vec<_>>());

    let counts = get_json(
        &app,
        &format!("/retrieval/data/getData.json?pv=count_60(T:Dup)&from={from}&to={to}"),
    )
    .await;
    let total: f64 = counts.iter().map(|d| d["val"].as_f64().unwrap()).sum();
    assert_eq!(total, 10.0);

    let uri = format!("/retrieval/data/getData.raw?pv=T:Dup&from={from}&to={to}");
    let body = body_to_bytes(app.oneshot(get_request(&uri)).await.unwrap().into_body()).await;
    let (samples, _) = java_reads_raw(&body);
    let stamps: Vec<_> = samples.iter().map(|s| s.timestamp).collect();
    assert_eq!(
        stamps,
        (0..10).map(|i| on_day(10, 0, i)).collect::<Vec<_>>()
    );
}

/// MTS's daily file ends at 06:59:59 and STS's last sample is 07:20:00, in
/// an hour before the window's; the window opens with the later, in raw as
/// in JSON.
#[tokio::test]
async fn test_get_data_raw_opens_with_the_latest_sample_of_any_tier() {
    let dir = tempfile::tempdir().unwrap();
    let storage = tiers(dir.path());
    put(storage.mts.as_ref(), "T:Lead", on_day(6, 59, 59), 1.0).await;
    put(storage.sts.as_ref(), "T:Lead", on_day(7, 20, 0), 2.0).await;
    let app = app_over(storage, "T:Lead").await;
    let uri = format!(
        "/retrieval/data/getData.raw?pv=T:Lead&from={}&to={}",
        to_rfc3339(on_day(8, 30, 0)),
        to_rfc3339(on_day(8, 40, 0)),
    );
    let body = body_to_bytes(app.oneshot(get_request(&uri)).await.unwrap().into_body()).await;
    let (samples, _) = java_reads_raw(&body);
    let got: Vec<_> = samples
        .into_iter()
        .map(|s| (s.timestamp, s.value))
        .collect();
    assert_eq!(
        got,
        vec![(on_day(7, 20, 0), ArchiverValue::ScalarDouble(2.0))]
    );
}

/// What a Java client reads from a raw answer, and how many headers
/// (InputStreamBackedEventStream.iterator, l.75-92;
/// InputStreamBackedEventStreamIterator.hasNext, l.52-79): the first line
/// is a header; after it an empty line says the next is a header, any
/// other line is a sample of the last header.
fn java_reads_raw(body: &[u8]) -> (Vec<ArchiverSample>, usize) {
    use archiver_core::storage::plainpb::codec;
    use archiver_core::storage::plainpb::reader::decode_sample;
    use archiver_core::types::EventStreamDesc;
    use archiver_proto::epics_event::PayloadInfo;
    use prost::Message;

    let header = |line: &[u8]| {
        let info = PayloadInfo::decode(codec::unescape(line).as_slice()).unwrap();
        EventStreamDesc::from_payload_info(&info)
    };
    let body = body.strip_suffix(&[codec::NEWLINE]).unwrap_or(body);
    let mut lines = body.split(|b| *b == codec::NEWLINE);
    let Some(first) = lines.next().filter(|l| !l.is_empty()) else {
        return (Vec::new(), 0);
    };
    let mut desc = header(first);
    let mut headers = 1;
    let mut samples = Vec::new();
    while let Some(line) = lines.next() {
        if line.len() <= 1 {
            desc = header(lines.next().unwrap());
            headers += 1;
            continue;
        }
        let bytes = codec::unescape(line);
        samples.push(decode_sample(desc.db_type, desc.year, &bytes).unwrap());
    }
    (samples, headers)
}

/// A range over three partition files: the year changes between the first
/// two, so a header goes out there, after an empty line; the third's says
/// what the second's does, so none goes out for it.
#[tokio::test]
async fn test_get_data_raw_over_partitions_reads_as_java_reads_it() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let at = |y, mo, d, h, mi, s| -> SystemTime {
        chrono::NaiveDate::from_ymd_opt(y, mo, d)
            .unwrap()
            .and_hms_opt(h, mi, s)
            .unwrap()
            .and_utc()
            .into()
    };
    let stamps = [
        at(2023, 12, 31, 23, 59, 58),
        at(2023, 12, 31, 23, 59, 59),
        at(2024, 1, 1, 0, 0, 0),
        at(2024, 1, 1, 0, 0, 1),
        at(2024, 1, 1, 1, 0, 0),
    ];
    for (i, t) in stamps.iter().enumerate() {
        put(storage.as_ref(), "T:Raw", *t, i as f64).await;
    }
    let app = app_over(storage, "T:Raw").await;
    let uri = format!(
        "/retrieval/data/getData.raw?pv=T:Raw&from={}&to={}",
        to_rfc3339(stamps[0]),
        to_rfc3339(stamps[4]),
    );
    let body = body_to_bytes(app.oneshot(get_request(&uri)).await.unwrap().into_body()).await;
    let (samples, headers) = java_reads_raw(&body);
    let got: Vec<_> = samples
        .into_iter()
        .map(|s| (s.timestamp, s.value))
        .collect();
    let want: Vec<_> = stamps
        .iter()
        .enumerate()
        .map(|(i, t)| (*t, ArchiverValue::ScalarDouble(i as f64)))
        .collect();
    assert_eq!(got, want);
    assert_eq!(headers, 2);
}

/// getData.raw applies what the other formats do: the post-processor,
/// `usereduced` and `limit`.
#[tokio::test]
async fn test_get_data_raw_applies_the_post_processor_reduction_and_limit() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    for i in 0..20 {
        put(storage.as_ref(), "T:Pp", on_day(10, 0, i), i as f64).await;
    }
    let app = app_over(storage, "T:Pp").await;
    let range = format!(
        "from={}&to={}",
        to_rfc3339(on_day(10, 0, 0)),
        to_rfc3339(on_day(10, 0, 30)),
    );
    let raw = |query: String| {
        let app = app.clone();
        async move {
            let uri = format!("/retrieval/data/getData.raw?{query}");
            let body =
                body_to_bytes(app.oneshot(get_request(&uri)).await.unwrap().into_body()).await;
            let (samples, _) = java_reads_raw(&body);
            samples
                .iter()
                .map(|s| s.value.as_f64().unwrap())
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(raw(format!("pv=mean_600(T:Pp)&{range}")).await, [9.5]);
    // Java's default 900 s bin, named without an interval.
    assert_eq!(raw(format!("pv=mean(T:Pp)&{range}")).await, [9.5]);
    // The post-processor as Java also reads it: its arguments after the
    // PV, or the `pp` parameter.
    assert_eq!(raw(format!("pv=mean(T:Pp,600)&{range}")).await, [9.5]);
    assert_eq!(raw(format!("pv=T:Pp&pp=mean_600&{range}")).await, [9.5]);
    assert_eq!(
        raw(format!("pv=T:Pp&{range}&limit=5")).await,
        [0.0, 1.0, 2.0, 3.0, 4.0]
    );
    assert_eq!(raw(format!("pv=T:Pp&{range}&usereduced=true")).await, [0.0]);
    // As with none named, usereduced stands in for a post-processor Java
    // does not know.
    assert_eq!(
        raw(format!("pv=nosuch_5(T:Pp)&{range}&usereduced=true")).await,
        [0.0]
    );

    // optimized past an answer's most samples is refused, in any format
    // and however it is named.
    for pv in ["optimized_1000001(T:Pp)", "optimized(T:Pp,1000001)"] {
        for format in ["json", "csv", "raw"] {
            let uri = format!("/retrieval/data/getData.{format}?pv={pv}&{range}");
            let resp = app.clone().oneshot(get_request(&uri)).await.unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{uri}");
        }
    }
    let uri = format!("/retrieval/data/getData.raw?pv=T:Pp&pp=optimized_1000001&{range}");
    let resp = app.clone().oneshot(get_request(&uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

/// A sample exactly at `at` is the one at or before it
/// (PBPlainFileHandler.foundEvent, l.155-159), here behind a newer one.
#[tokio::test]
async fn test_get_data_at_time_takes_the_sample_at_at() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    for (i, s) in [0, 10, 20].into_iter().enumerate() {
        put(storage.as_ref(), "T:At", on_day(10, 0, s), i as f64).await;
    }
    let app = app_over(storage, "T:At").await;
    let req = Request::builder()
        .method("POST")
        .uri(format!(
            "/retrieval/data/getDataAtTime?at={}",
            to_rfc3339(on_day(10, 0, 10))
        ))
        .header("content-type", "application/json")
        .body(Body::from(r#"["T:At"]"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    let secs = chrono::DateTime::<chrono::Utc>::from(on_day(10, 0, 10)).timestamp();
    assert_eq!(json["T:At"]["secs"].as_i64(), Some(secs));
    assert_eq!(json["T:At"]["val"].as_f64(), Some(1.0));
}

/// Each answer is keyed by the name requested, `.VAL` and all
/// (GetDataAtTime.java:194-208 maps it back to `nameFromRequest`).
#[tokio::test]
async fn test_get_data_at_time_keys_each_answer_by_the_name_requested() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    put(storage.as_ref(), "T:At", on_day(10, 0, 0), 1.0).await;
    let app = app_over(storage, "T:At").await;
    let req = Request::builder()
        .method("POST")
        .uri(format!(
            "/retrieval/data/getDataAtTime?at={}",
            to_rfc3339(on_day(10, 0, 10))
        ))
        .header("content-type", "application/json")
        .body(Body::from(r#"["T:At.VAL", "T:At"]"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["T:At.VAL"]["val"].as_f64(), Some(1.0), "{json}");
    assert_eq!(json["T:At"]["val"].as_f64(), Some(1.0), "{json}");
}

/// A sample before 1970 is answered with its epoch seconds, rounded
/// down, not 0.
#[tokio::test]
async fn test_get_data_at_time_writes_a_time_before_1970_as_its_epoch_seconds() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let before = SystemTime::UNIX_EPOCH - std::time::Duration::new(1, 250_000_000);
    put(storage.as_ref(), "T:Old", before, 1.0).await;
    let app = app_over(storage, "T:Old").await;
    let req = Request::builder()
        .method("POST")
        .uri("/retrieval/data/getDataAtTime?at=1970-01-01T00:00:00Z")
        .header("content-type", "application/json")
        .body(Body::from(r#"["T:Old"]"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json = body_to_json(resp.into_body()).await;
    assert_eq!(json["T:Old"]["secs"].as_i64(), Some(-2));
    assert_eq!(json["T:Old"]["nanos"].as_i64(), Some(750_000_000));
}

/// A time that does not parse, or a `to` before `from`, is a bad request
/// (DataRetrievalServlet.getRequestTimes, l.690-713), never a default
/// window in its place.
#[tokio::test]
async fn test_get_data_refuses_a_window_it_cannot_read() {
    let (app, start, end, _dir) = build_retrieval_app().await;
    let from = to_rfc3339(start);
    let to = to_rfc3339(end);
    let naive = chrono::DateTime::<chrono::Utc>::from(start)
        .format("%Y-%m-%dT%H:%M:%S")
        .to_string();
    for query in [
        format!("from=yesterday&to={to}"),
        format!("from={from}&to=now"),
        format!("from={naive}&to={to}"),
        format!("from={to}&to={from}"),
    ] {
        for format in ["json", "csv", "raw"] {
            let uri = format!("/retrieval/data/getData.{format}?pv=SIM:Sine&{query}");
            let resp = app.clone().oneshot(get_request(&uri)).await.unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{uri}");
        }
    }
    let req = Request::builder()
        .method("POST")
        .uri("/retrieval/data/getDataAtTime?at=noon")
        .header("content-type", "application/json")
        .body(Body::from(r#"["SIM:Sine"]"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

/// CSV rows as Java's SinglePVCSVResponse writes them (l.32-38, 46-49):
/// `secs,value,severity,status,nanos`, the value as Java's toString writes
/// it, no header, an empty line at the end.
#[tokio::test]
async fn test_get_data_csv_writes_rows_as_java_does() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let values = [
        ArchiverValue::ScalarDouble(1.0),
        ArchiverValue::ScalarDouble(0.001),
        ArchiverValue::ScalarDouble(1.0e7),
        ArchiverValue::ScalarDouble(1.5e-4),
        ArchiverValue::ScalarDouble(-123.456),
        ArchiverValue::ScalarDouble(f64::NAN),
    ];
    for (i, value) in values.into_iter().enumerate() {
        let mut sample = ArchiverSample::new(on_day(10, 0, i as u32), value);
        if i == 4 {
            sample.severity = 2;
            sample.status = 3;
        }
        storage
            .append_event("T:Csv", ArchDbType::ScalarDouble, &sample)
            .await
            .unwrap();
    }
    let others = [
        ("T:Wave", ArchiverValue::VectorDouble(vec![1.0, 2.5])),
        ("T:Bytes", ArchiverValue::VectorChar(vec![1, 200])),
        ("T:Float", ArchiverValue::ScalarFloat(0.1)),
        ("T:Text", ArchiverValue::ScalarString("a,b".into())),
    ];
    for (pv, value) in &others {
        let sample = ArchiverSample::new(on_day(10, 0, 0), value.clone());
        storage
            .append_event(pv, value.db_type(), &sample)
            .await
            .unwrap();
    }
    storage.flush_writes().await.unwrap();
    let app = app_over(storage, "T:Csv").await;
    let csv = |pv: &str, to: SystemTime| {
        let uri = format!(
            "/retrieval/data/getData.csv?pv={pv}&from={}&to={}",
            to_rfc3339(on_day(10, 0, 0)),
            to_rfc3339(to),
        );
        let app = app.clone();
        async move {
            let body =
                body_to_bytes(app.oneshot(get_request(&uri)).await.unwrap().into_body()).await;
            String::from_utf8(body).unwrap()
        }
    };
    let s = chrono::DateTime::<chrono::Utc>::from(on_day(10, 0, 0)).timestamp();
    assert_eq!(
        csv("T:Csv", on_day(10, 0, 5)).await,
        format!(
            "{s},1.0,0,0,0\n{},0.001,0,0,0\n{},1.0E7,0,0,0\n{},1.5E-4,0,0,0\n\
             {},-123.456,2,3,0\n{},NaN,0,0,0\n\n",
            s + 1,
            s + 2,
            s + 3,
            s + 4,
            s + 5,
        )
    );
    for ((pv, _), value) in others.iter().zip(["[1.0,2.5]", "[1,-56]", "0.1", "a,b"]) {
        assert_eq!(
            csv(pv, on_day(10, 0, 0)).await,
            format!("{s},{value},0,0,0\n\n"),
            "{pv}"
        );
    }
}

/// (epoch seconds, nanoseconds, value, severity) of each sample a getData.json
/// answer gives.
fn bins_of(data: &[serde_json::Value]) -> Vec<(i64, i64, f64, i64)> {
    data.iter()
        .map(|d| {
            (
                d["secs"].as_i64().unwrap(),
                d["nanos"].as_i64().unwrap(),
                d["val"].as_f64().unwrap(),
                d["severity"].as_i64().unwrap(),
            )
        })
        .collect()
}

fn secs(t: SystemTime) -> i64 {
    chrono::DateTime::<chrono::Utc>::from(t).timestamp()
}

/// Summary bins as Java's SummaryStatsPostProcessor and
/// SummaryStatsCollectorEventStream send them (l.97-131, l.160-214): stamped
/// at the bin's middle, an empty bin repeating the one before (count: 0),
/// the bin's greatest severity, NaN skipped; the prior sample's bin first.
#[tokio::test]
async fn test_get_data_summary_bins_as_java_does() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    for (at, val, severity) in [
        (on_day(9, 58, 10), 4.0, 0),
        (on_day(10, 0, 10), 1.0, 0),
        (on_day(10, 0, 20), 3.0, 2),
        (on_day(10, 0, 30), f64::NAN, 0),
        (on_day(10, 2, 5), 5.0, 1),
    ] {
        let mut sample = ArchiverSample::new(at, ArchiverValue::ScalarDouble(val));
        sample.severity = severity;
        storage
            .append_event("T:Sum", ArchDbType::ScalarDouble, &sample)
            .await
            .unwrap();
    }
    storage.flush_writes().await.unwrap();
    let app = app_over(storage, "T:Sum").await;
    let get = |pp: &str, from: SystemTime, to: SystemTime| {
        let uri = format!(
            "/retrieval/data/getData.json?pv={pp}(T:Sum)&from={}&to={}",
            to_rfc3339(from),
            to_rfc3339(to)
        );
        let app = app.clone();
        async move { bins_of(&get_json(&app, &uri).await) }
    };
    let mid = |m: u32| secs(on_day(10, m, 30));
    let prior = secs(on_day(9, 59, 30));

    assert_eq!(
        get("mean_60", on_day(10, 0, 0), on_day(10, 5, 0)).await,
        [
            (prior, 0, 4.0, 0),
            (mid(0), 0, 2.0, 2),
            (mid(1), 0, 2.0, 2),
            (mid(2), 0, 5.0, 1),
            (mid(3), 0, 5.0, 1),
            (mid(4), 0, 5.0, 1),
            (mid(5), 0, 5.0, 1),
        ]
    );
    assert_eq!(
        get("count_60", on_day(10, 0, 0), on_day(10, 5, 0)).await,
        [
            (prior, 0, 1.0, 0),
            (mid(0), 0, 2.0, 2),
            (mid(1), 0, 0.0, 0),
            (mid(2), 0, 1.0, 1),
            (mid(3), 0, 0.0, 0),
            (mid(4), 0, 0.0, 0),
            (mid(5), 0, 0.0, 0),
        ]
    );
    // An odd interval puts the middle half a second past a whole one.
    let from = on_day(10, 0, 10);
    let middle = secs(from) / 7 * 7 + 3;
    assert_eq!(
        get("mean_7", from, on_day(10, 0, 12)).await,
        [(middle, 500_000_000, 1.0, 0)]
    );
    // A window the PV holds constant through: the prior sample's bin, then
    // its value in every bin through `to`'s; when the first bin's middle
    // is not after `from`, that bin opens the answer instead.
    assert_eq!(
        get("mean_60", on_day(9, 59, 20), on_day(10, 0, 5)).await,
        [
            (secs(on_day(9, 58, 30)), 0, 4.0, 0),
            (prior, 0, 4.0, 0),
            (mid(0), 0, 4.0, 0)
        ]
    );
    assert_eq!(
        get("mean_60", on_day(9, 59, 50), on_day(10, 0, 5)).await,
        [(prior, 0, 4.0, 0), (mid(0), 0, 4.0, 0)]
    );
}

// --- Binary search / open_seeked tests ---

/// Half past an hour, so 100 samples from here share one hourly partition
/// file whenever the test runs.
const SEEK_BASE_SECS: u64 = 1_750_001_400;

/// Write a PB file with many samples and return the file path and timestamps.
async fn write_large_pb_file() -> (
    tempfile::TempDir,
    std::path::PathBuf,
    SystemTime,
    SystemTime,
) {
    let dir = tempfile::tempdir().unwrap();
    let storage =
        PlainPbStoragePlugin::new("sts", dir.path().to_path_buf(), PartitionGranularity::Hour);

    // Write 100 samples, 1 second apart.
    let base_time = SystemTime::UNIX_EPOCH + Duration::from_secs(SEEK_BASE_SECS);
    for i in 0..100 {
        let ts = base_time + Duration::from_secs(i);
        let val = i as f64;
        let sample = ArchiverSample::new(ts, ArchiverValue::ScalarDouble(val));
        storage
            .append_event("SIM:Test", ArchDbType::ScalarDouble, &sample)
            .await
            .unwrap();
    }

    let file_path = storage.file_path_for("SIM:Test", base_time);
    let data_end = base_time + Duration::from_secs(99);
    (dir, file_path, base_time, data_end)
}

#[tokio::test]
async fn test_open_seeked_skips_early_samples() {
    let (_dir, path, base_time, _end) = write_large_pb_file().await;
    // Seek to sample 50 (50 seconds after base).
    let seek_time = base_time + Duration::from_secs(50);
    let mut reader = PbFileReader::open_seeked(&path, seek_time).unwrap();

    // First sample should be >= seek_time.
    let first = reader.next_event().unwrap().unwrap();
    assert!(
        first.timestamp >= seek_time,
        "First sample after seek should be >= seek_time"
    );
    // Value should be around 50.0 (since val = i as f64).
    if let ArchiverValue::ScalarDouble(v) = &first.value {
        assert!(*v >= 49.0, "Expected value >= 49.0, got {v}");
    } else {
        panic!("Expected ScalarDouble");
    }
}

#[tokio::test]
async fn test_open_seeked_all_before() {
    let (_dir, path, _base_time, end) = write_large_pb_file().await;
    // Seek past all data.
    let seek_time = end + Duration::from_secs(100);
    let mut reader = PbFileReader::open_seeked(&path, seek_time).unwrap();

    // All samples are before seek_time, so next_event should eventually return None
    // or only samples before seek_time (since binary search returns None, reads from start).
    // The reader will return all samples — caller is responsible for filtering.
    // With binary search returning None, we fall back to start, so we get all samples.
    // This is correct behavior — the caller (collect_samples / drain_stream) filters.
    let first = reader.next_event().unwrap();
    assert!(first.is_some(), "Fallback should read from start");
}

#[tokio::test]
async fn test_open_seeked_fallback() {
    let (_dir, path, base_time, _end) = write_large_pb_file().await;
    // Seek to the very beginning — should get all samples.
    let mut reader = PbFileReader::open_seeked(&path, base_time).unwrap();

    let mut count = 0;
    while reader.next_event().unwrap().is_some() {
        count += 1;
    }
    assert_eq!(count, 100, "Should get all 100 samples");
}

#[tokio::test]
async fn test_get_data_seeked_correctness() {
    // End-to-end: narrow query on large file returns correct samples via storage.get_data.
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));

    let base_time = SystemTime::UNIX_EPOCH + Duration::from_secs(SEEK_BASE_SECS);
    for i in 0..100 {
        let ts = base_time + Duration::from_secs(i);
        let val = i as f64;
        let sample = ArchiverSample::new(ts, ArchiverValue::ScalarDouble(val));
        storage
            .append_event("SIM:Query", ArchDbType::ScalarDouble, &sample)
            .await
            .unwrap();
    }

    // Query a narrow window: samples 60-70.
    let query_start = base_time + Duration::from_secs(60);
    let query_end = base_time + Duration::from_secs(70);
    let streams = storage
        .get_data("SIM:Query", query_start, query_end)
        .await
        .unwrap();

    let mut samples = Vec::new();
    for mut stream in streams {
        while let Ok(Some(sample)) = stream.next_event() {
            if sample.timestamp > query_end {
                break;
            }
            if sample.timestamp >= query_start {
                samples.push(sample);
            }
        }
    }

    // Should have ~11 samples (seconds 60 through 70 inclusive).
    assert!(
        samples.len() >= 10 && samples.len() <= 12,
        "Expected 10-12 samples, got {}",
        samples.len()
    );

    // All samples should be in range.
    for s in &samples {
        assert!(s.timestamp >= query_start);
        assert!(s.timestamp <= query_end);
    }
}

/// A store whose streams take `delay` to give their first sample.
struct SlowStorage {
    inner: Arc<PlainPbStoragePlugin>,
    delay: Duration,
}

struct SlowStream {
    inner: Box<dyn EventStream>,
    delay: Option<Duration>,
}

impl EventStream for SlowStream {
    fn description(&self) -> &archiver_core::types::EventStreamDesc {
        self.inner.description()
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        if let Some(delay) = self.delay.take() {
            std::thread::sleep(delay);
        }
        self.inner.next_event()
    }
}

#[async_trait::async_trait]
impl StoragePlugin for SlowStorage {
    fn name(&self) -> &str {
        "slow"
    }

    fn partition_granularity(&self) -> PartitionGranularity {
        self.inner.partition_granularity()
    }

    async fn append_event(
        &self,
        pv: &str,
        dbr_type: ArchDbType,
        sample: &ArchiverSample,
    ) -> anyhow::Result<()> {
        self.inner.append_event(pv, dbr_type, sample).await
    }

    async fn get_data(
        &self,
        pv: &str,
        start: SystemTime,
        end: SystemTime,
    ) -> anyhow::Result<Vec<Box<dyn EventStream>>> {
        Ok(self
            .inner
            .get_data(pv, start, end)
            .await?
            .into_iter()
            .map(|inner| {
                Box::new(SlowStream {
                    inner,
                    delay: Some(self.delay),
                }) as Box<dyn EventStream>
            })
            .collect())
    }

    async fn read_all_pv_data(&self, pv: &str) -> anyhow::Result<Vec<Box<dyn EventStream>>> {
        self.inner.read_all_pv_data(pv).await
    }

    async fn get_last_known_event(&self, pv: &str) -> anyhow::Result<Option<ArchiverSample>> {
        self.inner.get_last_known_event(pv).await
    }

    fn stores_for_pv(
        &self,
        pv: &str,
    ) -> anyhow::Result<Vec<archiver_core::storage::traits::StoreSummary>> {
        self.inner.stores_for_pv(pv)
    }

    async fn appliance_metrics(
        &self,
    ) -> anyhow::Result<Vec<archiver_core::storage::traits::StoreSummary>> {
        self.inner.appliance_metrics().await
    }

    fn store_roots(&self) -> Vec<(String, std::path::PathBuf)> {
        self.inner.store_roots()
    }
}

/// While a getData answer waits on a slow store, the runtime runs other
/// work: on a one-thread runtime, a 100 ms sleep wakes on time.
#[tokio::test(flavor = "current_thread")]
async fn get_data_waits_for_a_slow_store_without_holding_the_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let inner = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    let t0 = SystemTime::now() - Duration::from_secs(600);
    inner
        .append_event(
            "SLOW:PV",
            ArchDbType::ScalarDouble,
            &ArchiverSample::new(t0, ArchiverValue::ScalarDouble(1.0)),
        )
        .await
        .unwrap();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let repo = Arc::new(RegistryRepository::new(registry));
    let archiver = Arc::new(ChannelArchiverControl::new(Arc::new(channel_mgr)));
    let state = AppState {
        storage: Arc::new(SlowStorage {
            inner,
            delay: Duration::from_secs(2),
        }),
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

    for format in ["json", "csv", "raw"] {
        let uri = format!(
            "/retrieval/data/getData.{format}?pv=SLOW:PV&from={}&to={}",
            to_rfc3339(t0 - Duration::from_secs(10)),
            to_rfc3339(t0 + Duration::from_secs(10)),
        );
        let resp = app.clone().oneshot(get_request(&uri)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{format}");
        let body = tokio::spawn(axum::body::to_bytes(resp.into_body(), usize::MAX));
        let started = std::time::Instant::now();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let woke = started.elapsed();
        assert!(
            woke < Duration::from_secs(1),
            "{format}: woke after {woke:?}"
        );
        assert!(!body.await.unwrap().unwrap().is_empty(), "{format}");
    }
}

/// A store of `left` samples a millisecond apart from `next`, counting
/// how many a request read.
struct Plenty {
    desc: archiver_core::types::EventStreamDesc,
    next: SystemTime,
    left: usize,
    read: Arc<std::sync::atomic::AtomicUsize>,
}

impl EventStream for Plenty {
    fn description(&self) -> &archiver_core::types::EventStreamDesc {
        &self.desc
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        self.read.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let ts = self.next;
        self.next += Duration::from_millis(1);
        Ok(Some(ArchiverSample::new(
            ts,
            ArchiverValue::ScalarDouble(1.0),
        )))
    }
}

struct PlentyStorage {
    from: SystemTime,
    len: usize,
    read: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl StoragePlugin for PlentyStorage {
    fn name(&self) -> &str {
        "plenty"
    }

    fn partition_granularity(&self) -> PartitionGranularity {
        PartitionGranularity::Hour
    }

    async fn append_event(&self, _: &str, _: ArchDbType, _: &ArchiverSample) -> anyhow::Result<()> {
        anyhow::bail!("read only")
    }

    async fn get_data(
        &self,
        pv: &str,
        _: SystemTime,
        _: SystemTime,
    ) -> anyhow::Result<Vec<Box<dyn EventStream>>> {
        Ok(vec![Box::new(Plenty {
            desc: archiver_core::types::EventStreamDesc {
                pv_name: pv.to_string(),
                db_type: ArchDbType::ScalarDouble,
                year: 2024,
                element_count: Some(1),
                headers: Vec::new(),
            },
            next: self.from,
            left: self.len,
            read: self.read.clone(),
        })])
    }

    async fn read_all_pv_data(&self, pv: &str) -> anyhow::Result<Vec<Box<dyn EventStream>>> {
        let all = SystemTime::UNIX_EPOCH;
        self.get_data(pv, all, all).await
    }

    async fn get_last_known_event(&self, _: &str) -> anyhow::Result<Option<ArchiverSample>> {
        Ok(None)
    }

    fn stores_for_pv(
        &self,
        _: &str,
    ) -> anyhow::Result<Vec<archiver_core::storage::traits::StoreSummary>> {
        Ok(Vec::new())
    }

    async fn appliance_metrics(
        &self,
    ) -> anyhow::Result<Vec<archiver_core::storage::traits::StoreSummary>> {
        Ok(Vec::new())
    }

    fn store_roots(&self) -> Vec<(String, std::path::PathBuf)> {
        Vec::new()
    }
}

/// An answer to a client that reads nothing reads only a bounded run of
/// the store ahead of it, in every format.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn get_data_reads_the_store_only_as_far_ahead_as_the_client() {
    const LEN: usize = 900_000;
    let from = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    for format in ["json", "csv", "raw"] {
        let read = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let registry = Arc::new(PvRegistry::in_memory().unwrap());
        registry
            .register_pv(
                "PLENTY:PV",
                ArchDbType::ScalarDouble,
                &SampleMode::Monitor,
                1,
            )
            .unwrap();
        let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
        let repo = Arc::new(RegistryRepository::new(registry));
        let archiver = Arc::new(ChannelArchiverControl::new(Arc::new(channel_mgr)));
        let state = AppState {
            storage: Arc::new(PlentyStorage {
                from,
                len: LEN,
                read: read.clone(),
            }),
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
        let uri = format!(
            "/retrieval/data/getData.{format}?pv=PLENTY:PV&from={}&to={}",
            to_rfc3339(from),
            to_rfc3339(from + Duration::from_secs(3600)),
        );
        let resp = app.oneshot(get_request(&uri)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{format}");
        let mut settled = 0;
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let now = read.load(std::sync::atomic::Ordering::Relaxed);
            if now == settled {
                break;
            }
            settled = now;
        }
        assert!(settled < LEN / 2, "{format}: read {settled} of {LEN}");
        drop(resp);
    }
}

/// An answer with no limit named is not cut at a million samples, the
/// most a named limit can ask for, in any format: Java caps no answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn get_data_json_sends_past_a_million_samples() {
    get_data_sends_past_a_million_samples("json").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn get_data_csv_sends_past_a_million_samples() {
    get_data_sends_past_a_million_samples("csv").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn get_data_raw_sends_past_a_million_samples() {
    get_data_sends_past_a_million_samples("raw").await;
}

async fn get_data_sends_past_a_million_samples(format: &str) {
    const LEN: usize = 1_000_010;
    let from = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv(
            "PLENTY:PV",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    let (channel_mgr, _rx) = common::manager(registry.clone(), Vec::new(), None).await;
    let repo = Arc::new(RegistryRepository::new(registry));
    let archiver = Arc::new(ChannelArchiverControl::new(Arc::new(channel_mgr)));
    let state = AppState {
        storage: Arc::new(PlentyStorage {
            from,
            len: LEN,
            read: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }),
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
    let uri = format!(
        "/retrieval/data/getData.{format}?pv=PLENTY:PV&from={}&to={}",
        to_rfc3339(from),
        to_rfc3339(from + Duration::from_secs(3600)),
    );
    let resp = app.oneshot(get_request(&uri)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let lines = body.iter().filter(|&&b| b == b'\n').count();
    let sent = match format {
        "json" => body.windows(7).filter(|w| w == b"\"secs\":").count(),
        // The raw answer opens with a header line, CSV ends with an empty one.
        _ => lines - 1,
    };
    assert_eq!(sent, LEN, "{format}");
}

/// A summary of a text PV sends no bins: Java's `getValue` throws for text,
/// so a summary of it has no value, not a NaN.
#[tokio::test]
async fn test_get_data_summary_of_text_sends_no_bins() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Hour,
    ));
    for i in 0..5 {
        let sample = ArchiverSample::new(
            on_day(10, 0, i),
            ArchiverValue::ScalarString(format!("s{i}")),
        );
        storage
            .append_event("T:Text", ArchDbType::ScalarString, &sample)
            .await
            .unwrap();
    }
    storage.flush_writes().await.unwrap();
    let app = app_over(storage, "T:Text").await;
    for pp in ["mean_60", "count_60"] {
        let uri = format!(
            "/retrieval/data/getData.json?pv={pp}(T:Text)&from={}&to={}",
            to_rfc3339(on_day(10, 0, 0)),
            to_rfc3339(on_day(10, 5, 0)),
        );
        let resp = app.clone().oneshot(get_request(&uri)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let json = body_to_json(resp.into_body()).await;
        assert_eq!(json[0]["data"], serde_json::json!([]), "{pp}");
    }
}
