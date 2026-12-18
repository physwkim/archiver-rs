//! Live save-path smoke against the epics-rs PVA stack: an in-process
//! `SharedPV` NTScalar served by an isolated PVA server →
//! `ChannelManager` PVA monitor → sharded write pool → PlainPB on disk
//! + on-disk SQLite registry → read-back through `query_data`.
//!
//! Each test hands the manager a `PvaClient` pinned to its own isolated
//! server.

mod common;

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use archiver_core::registry::{
    Archived, Protocol, PvRegistry, PvStatus, RequestedSampling, SampleMode,
};
use archiver_core::retrieval::query::query_data;
use archiver_core::storage::partition::PartitionGranularity;
use archiver_core::storage::plainpb::PlainPbStoragePlugin;
use archiver_core::storage::traits::StoragePlugin;
use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};
use archiver_engine::channel_manager::{
    ChannelManager, PvCountersSnapshot, ShardedWritePoolConfig, WriteLoopConfig,
    run_sharded_write_pool,
};
use epics_rs::pva::nt::NTScalar;
use epics_rs::pva::pvdata::{FieldDesc, PvField, ScalarType, ScalarValue};
use epics_rs::pva::server_native::{PvaServer, SharedPV, SharedSource};

fn set_scalar(field: &mut PvField, path: &[&str], val: ScalarValue) {
    match path {
        [] => *field = PvField::Scalar(val),
        [head, rest @ ..] => {
            let PvField::Structure(s) = field else {
                panic!("{head}: parent is not a structure");
            };
            let child = s
                .get_field_mut(head)
                .unwrap_or_else(|| panic!("no field {head}"));
            set_scalar(child, rest, val);
        }
    }
}

fn nt_desc() -> FieldDesc {
    NTScalar::new(ScalarType::Double).with_display().build()
}

fn nt_double(value: f64, ts: SystemTime) -> PvField {
    let mut v = NTScalar::new(ScalarType::Double).with_display().create();
    set_scalar(&mut v, &["value"], ScalarValue::Double(value));
    let d = ts.duration_since(UNIX_EPOCH).unwrap();
    set_scalar(
        &mut v,
        &["timeStamp", "secondsPastEpoch"],
        ScalarValue::Long(d.as_secs() as i64),
    );
    set_scalar(
        &mut v,
        &["timeStamp", "nanoseconds"],
        ScalarValue::Int(d.subsec_nanos() as i32),
    );
    v
}

fn with_alarm(mut v: PvField, severity: i32, status: i32) -> PvField {
    set_scalar(&mut v, &["alarm", "severity"], ScalarValue::Int(severity));
    set_scalar(&mut v, &["alarm", "status"], ScalarValue::Int(status));
    v
}

fn secs(ts: SystemTime) -> u64 {
    ts.duration_since(UNIX_EPOCH).unwrap().as_secs()
}

struct Live {
    name: &'static str,
    _dir: tempfile::TempDir,
    storage: Arc<dyn StoragePlugin>,
    registry: Arc<PvRegistry>,
    mgr: Arc<ChannelManager>,
    pv: SharedPV,
    server: PvaServer,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    pool: tokio::task::JoinHandle<()>,
}

impl Live {
    async fn start(name: &'static str, initial: PvField) -> Self {
        // Quiet unless RUST_LOG is set (e.g. archiver_engine=debug).
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_test_writer()
            .try_init();
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StoragePlugin> = Arc::new(PlainPbStoragePlugin::new(
            "sts",
            dir.path().join("sts"),
            PartitionGranularity::Year,
        ));
        let registry = Arc::new(PvRegistry::open(&dir.path().join("registry.db")).unwrap());

        let pv = SharedPV::build_readonly();
        pv.open(nt_desc(), initial).unwrap();
        let source = SharedSource::new();
        source.add(name, pv.clone());
        let server = PvaServer::isolated(Arc::new(source)).expect("isolated PVA server");

        let (mgr, rx) =
            common::manager(registry.clone(), Vec::new(), Some(server.client_config())).await;
        let mgr = Arc::new(mgr);
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let pool = tokio::spawn(run_sharded_write_pool(
            storage.clone(),
            registry.clone(),
            rx,
            shutdown_rx,
            ShardedWritePoolConfig {
                shards: 2,
                per_shard_buffer: 1024,
                write_loop: WriteLoopConfig {
                    flush_period: Duration::from_millis(300),
                    ..Default::default()
                },
            },
        ));
        Self {
            name,
            _dir: dir,
            storage,
            registry,
            mgr,
            pv,
            server,
            shutdown_tx,
            pool,
        }
    }

    /// Samples stored on disk for this PV in `[start, end)`, in stream order.
    async fn samples(&self, start: SystemTime, end: SystemTime) -> Vec<ArchiverSample> {
        let mut stream = query_data(&*self.storage, self.name, start, end, None)
            .await
            .expect("query_data");
        let mut out = Vec::new();
        while let Some(s) = stream.next_event().expect("next_event") {
            out.push(s);
        }
        out
    }

    /// Doubles stored on disk for this PV in `[start, end)`, in stream order.
    async fn stored(&self, start: SystemTime, end: SystemTime) -> Vec<(u64, f64)> {
        self.samples(start, end)
            .await
            .into_iter()
            .map(|s| match s.value {
                ArchiverValue::ScalarDouble(d) => (secs(s.timestamp), d),
                other => panic!("unexpected stored value {other:?}"),
            })
            .collect()
    }

    async fn wait_stored(
        &self,
        start: SystemTime,
        end: SystemTime,
        want: &[f64],
        budget: Duration,
    ) -> Vec<(u64, f64)> {
        let deadline = tokio::time::Instant::now() + budget;
        loop {
            let got = self.stored(start, end).await;
            if want.iter().all(|w| got.iter().any(|(_, v)| v == w)) {
                return got;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {want:?} on disk; have {got:?}; counters {:?}",
                self.counters()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Archive the PV by `mode`, with `fields` in its pvRequest.
    async fn archive(&self, mode: &SampleMode, fields: &[&str]) {
        if fields.is_empty() {
            self.mgr
                .archive_pv(
                    self.name,
                    &RequestedSampling::Explicit(mode.clone()),
                    Protocol::Pva,
                )
                .await
                .expect("archive_pv over PVA");
            return;
        }
        self.registry
            .register_pv_with_protocol(self.name, ArchDbType::ScalarDouble, mode, 1, Protocol::Pva)
            .unwrap();
        let fields: Vec<String> = fields.iter().map(|f| f.to_string()).collect();
        self.registry
            .update_archive_fields(self.name, &fields)
            .unwrap();
        assert_eq!(self.mgr.restore_from_registry().await.unwrap(), 1);
    }

    fn counters(&self) -> PvCountersSnapshot {
        PvCountersSnapshot::from(&*self.mgr.pv_counters(self.name).expect("counters for PV"))
    }

    async fn wait_connected(&self, want: bool, budget: Duration) {
        let deadline = tokio::time::Instant::now() + budget;
        loop {
            let ci = self.mgr.get_connection_info(self.name).expect("conn info");
            if ci.is_connected == want {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for is_connected == {want}; state {:?}",
                ci.state
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn shutdown(self) {
        self.mgr.stop_pv(self.name).await.unwrap();
        self.shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(10), self.pool)
            .await
            .expect("write pool exits on shutdown")
            .unwrap();
        self.server.stop();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pva_monitor_samples_land_in_plainpb_and_registry() {
    const PV: &str = "SMOKE:PVA:MONITOR";
    let t0 = SystemTime::now();
    let live = Live::start(PV, nt_double(0.0, t0)).await;

    live.mgr
        .archive_pv(
            PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Pva,
        )
        .await
        .expect("archive_pv over PVA");

    let values = [1.0, 2.0, 3.0, 4.0, 5.0];
    let mut last_ts = t0;
    for (i, v) in values.iter().enumerate() {
        last_ts = t0 + Duration::from_secs(i as u64 + 1);
        let delivered = live.pv.try_post(nt_double(*v, last_ts));
        assert!(delivered > 0 || i == 0, "post {v} reached no subscriber");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let got = live
        .wait_stored(
            t0 - Duration::from_secs(60),
            t0 + Duration::from_secs(60),
            &values,
            Duration::from_secs(20),
        )
        .await;
    // Stream order is timestamp order; the connect-time value 0.0 at t0
    // may or may not precede them depending on when the monitor attached.
    let doubles: Vec<f64> = got.iter().map(|(_, v)| *v).filter(|v| *v > 0.0).collect();
    assert_eq!(doubles, values, "on-disk sample order/content");
    for (ts, v) in &got {
        if *v > 0.0 {
            assert_eq!(*ts, secs(t0) + *v as u64, "IOC timestamp preserved for {v}");
        }
    }

    // Registry (on-disk SQLite) reflects the PV and its newest committed sample.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let rec = loop {
        let rec = live.registry.get_pv(PV).unwrap().expect("registry row");
        if rec.last_timestamp.map(secs) == Some(secs(last_ts)) {
            break rec;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "registry last_timestamp never reached {}: {:?}",
            secs(last_ts),
            rec.last_timestamp.map(secs)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(rec.status, PvStatus::Active);
    assert_eq!(rec.protocol, Protocol::Pva);
    assert_eq!(rec.dbr_type, ArchDbType::ScalarDouble);

    let c = live.counters();
    assert_eq!(c.transient_error_count, 0, "{c:?}");
    assert_eq!(c.type_change_drops, 0, "{c:?}");
    assert_eq!(c.timestamp_drops, 0, "{c:?}");
    assert_eq!(c.buffer_overflow_drops, 0, "{c:?}");
    assert_eq!(c.storage_append_timeouts, 0, "{c:?}");
    assert_eq!(c.disconnect_count, 0, "{c:?}");
    assert!(c.events_stored >= values.len() as u64, "{c:?}");

    live.shutdown().await;
}

fn field_value(sample: &ArchiverSample, name: &str) -> Option<String> {
    sample
        .field_values
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.clone())
}

/// Server-side close/reopen against an IOC whose clock runs two hours
/// behind, archived by `mode` with `fields`. The PV must show
/// disconnected as soon as the server closes it, archiving must resume
/// on its own, and the first sample after the reconnect — outside the
/// 30-minute drift window like every sample from this IOC — must be
/// stored through the first-after-connect waiver instead of dropped.
/// The first sample after each connect carries `cnxlostepsecs` and
/// `cnxregainedepsecs` (Java `EPICS_V4_PV` → `ArchiveChannel`).
async fn reconnect_case(name: &'static str, mode: SampleMode, fields: &[&str]) {
    let t0 = SystemTime::now();
    let ioc_t0 = t0 - Duration::from_secs(2 * 3600);
    let live = Live::start(name, nt_double(0.0, ioc_t0)).await;
    live.archive(&mode, fields).await;

    let from = t0 - Duration::from_secs(3 * 3600);
    let to = t0 + Duration::from_secs(60);
    live.wait_stored(from, to, &[0.0], Duration::from_secs(20))
        .await;
    live.wait_connected(true, Duration::from_secs(5)).await;
    let first = live.samples(from, to).await.remove(0);
    assert_eq!(field_value(&first, "cnxlostepsecs").as_deref(), Some("0"));
    assert!(
        field_value(&first, "cnxregainedepsecs").is_some(),
        "{:?}",
        first.field_values
    );
    assert_eq!(field_value(&first, "startup").as_deref(), Some("true"));

    live.pv.close();
    live.wait_connected(false, Duration::from_secs(15)).await;
    let c = live.counters();
    assert_eq!(c.disconnect_count, 1, "{c:?}");
    let lost = c.last_disconnect_unix_secs.expect("time of the loss");
    // A loss regained within its second is not reported, as in Java.
    tokio::time::sleep(Duration::from_millis(1100)).await;

    let ioc_t1 = ioc_t0 + Duration::from_secs(10);
    live.pv.open(nt_desc(), nt_double(100.0, ioc_t1)).unwrap();
    live.wait_connected(true, Duration::from_secs(30)).await;

    live.wait_stored(from, to, &[0.0, 100.0], Duration::from_secs(20))
        .await;
    let back = live
        .samples(from, to)
        .await
        .into_iter()
        .find(|e| e.value == ArchiverValue::ScalarDouble(100.0))
        .unwrap();
    assert_eq!(
        back.timestamp, ioc_t1,
        "reconnect sample stored with its own IOC timestamp"
    );
    assert_eq!(
        field_value(&back, "cnxlostepsecs"),
        Some(lost.to_string()),
        "{:?}",
        back.field_values
    );
    assert!(field_value(&back, "cnxregainedepsecs").is_some());
    assert_eq!(
        field_value(&back, "startup"),
        None,
        "{:?}",
        back.field_values
    );
    let c = live.counters();
    assert_eq!(c.timestamp_drops, 0, "{c:?}");
    assert_eq!(c.disconnect_count, 1, "{c:?}");

    live.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pva_reconnect_first_sample_bypasses_drift_filter() {
    reconnect_case("SMOKE:PVA:RECONNECT", SampleMode::Monitor, &[]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pva_reconnect_with_archived_fields_is_seen_at_once() {
    reconnect_case("SMOKE:PVA:RECONNECTFIELDS", SampleMode::Monitor, &["EGU"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pva_scan_reconnect_is_marked_on_its_first_sample() {
    reconnect_case(
        "SMOKE:PVA:RECONNECTSCAN",
        SampleMode::Scan { period_secs: 0.2 },
        &[],
    )
    .await;
}

/// An IOC that connects with a far-future clock (booted before NTP
/// sync) and is corrected afterwards. The first-after-connect waiver
/// covers only the past side of the drift window; a future stamp is
/// dropped even on the first sample, because the write pool's per-PV
/// monotonic guard would otherwise reject every later, correctly
/// stamped sample until restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn future_first_sample_must_not_block_corrected_clock() {
    const PV: &str = "SMOKE:PVA:FUTURE";
    let t0 = SystemTime::now();
    let future = t0 + Duration::from_secs(2 * 3600);
    let live = Live::start(PV, nt_double(0.0, future)).await;
    live.mgr
        .archive_pv(
            PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Pva,
        )
        .await
        .expect("archive_pv over PVA");
    live.wait_connected(true, Duration::from_secs(5)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;

    live.pv
        .try_post(nt_double(1.0, t0 + Duration::from_secs(1)));
    let from = t0 - Duration::from_secs(60);
    let to = t0 + Duration::from_secs(3 * 3600);
    let got = live
        .wait_stored(from, to, &[1.0], Duration::from_secs(15))
        .await;
    assert!(
        !got.iter().any(|(_, v)| *v == 0.0),
        "future-stamped sample must not be archived: {got:?}"
    );
    let c = live.counters();
    assert_eq!(c.timestamp_drops, 1, "{c:?}");

    live.shutdown().await;
}

/// Library contract the fast path's re-subscribe relies on: a
/// server-side `SharedPV::close()` ends the `pvmonitor_handle` stream
/// with `MonitorConnEvent::Finished` (pvxs parity: `SharedPV::close()`
/// destroys its `MonitorControlOp`s, whose destructor sends FINISH
/// before DESTROY_CHANNEL). The handle does not re-subscribe on its
/// own after `open()`; `monitor_loop_pva` does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn library_pvmonitor_handle_finishes_on_server_close() {
    const PV: &str = "SMOKE:PVA:CLOSE";
    use epics_rs::pva::client_native::ops_v2::MonitorConnEvent;
    use std::sync::Mutex;

    common::loopback_env();
    let t0 = SystemTime::now();
    let pv = SharedPV::build_readonly();
    pv.open(nt_desc(), nt_double(0.0, t0)).unwrap();
    let source = SharedSource::new();
    source.add(PV, pv.clone());
    let server = PvaServer::isolated(Arc::new(source)).expect("isolated PVA server");
    let client = server.client_config();

    let events: Arc<Mutex<Vec<MonitorConnEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let ev = events.clone();
    let handle = client
        .pvmonitor_handle(PV, |_desc, _field| {}, move |e| ev.lock().unwrap().push(e))
        .await
        .expect("pvmonitor_handle");

    let wait_for = |pred: fn(&[MonitorConnEvent]) -> bool, budget: Duration, what: &'static str| {
        let events = events.clone();
        async move {
            let deadline = tokio::time::Instant::now() + budget;
            while !pred(&events.lock().unwrap()) {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for {what}; events {:?}",
                    events.lock().unwrap()
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    };
    wait_for(
        |e| {
            e.iter()
                .any(|x| matches!(x, MonitorConnEvent::Connected { .. }))
        },
        Duration::from_secs(10),
        "Connected",
    )
    .await;
    pv.close();
    wait_for(
        |e| e.iter().any(|x| matches!(x, MonitorConnEvent::Finished)),
        Duration::from_secs(15),
        "Finished after close",
    )
    .await;
    drop(handle);
    server.stop();
}

/// Each sample keeps the `alarm` the server sent with it, as Java's
/// `DBRAlarm.convertPVAlarm` gives it, for `mode`.
async fn each_pva_sample_keeps_the_alarm(name: &'static str, mode: SampleMode) {
    const MAJOR: i32 = 2;
    const MINOR: i32 = 1;
    const HIHI_ALARM: i32 = 3;
    const HIGH_ALARM: i32 = 4;
    let t0 = SystemTime::now();
    let live = Live::start(name, with_alarm(nt_double(1.0, t0), MAJOR, HIHI_ALARM)).await;
    live.mgr
        .archive_pv(name, &RequestedSampling::Explicit(mode), Protocol::Pva)
        .await
        .expect("archive_pv over PVA");
    let from = t0 - Duration::from_secs(60);
    let to = t0 + Duration::from_secs(60);
    let alarm_of = |got: &[ArchiverSample], value: f64| {
        got.iter()
            .find(|e| e.value == ArchiverValue::ScalarDouble(value))
            .map(|e| (e.severity, e.status))
            .unwrap()
    };
    live.wait_stored(from, to, &[1.0], Duration::from_secs(20))
        .await;
    assert_eq!(
        alarm_of(&live.samples(from, to).await, 1.0),
        (MAJOR, HIHI_ALARM)
    );

    let t1 = t0 + Duration::from_secs(1);
    live.pv
        .try_post(with_alarm(nt_double(2.0, t1), MINOR, HIGH_ALARM));
    live.wait_stored(from, to, &[2.0], Duration::from_secs(20))
        .await;
    assert_eq!(
        alarm_of(&live.samples(from, to).await, 2.0),
        (MINOR, HIGH_ALARM)
    );

    live.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_monitored_pva_sample_keeps_the_alarm() {
    each_pva_sample_keeps_the_alarm("SMOKE:PVA:ALARM:MONITORED", SampleMode::Monitor).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scanned_pva_sample_keeps_the_alarm() {
    each_pva_sample_keeps_the_alarm(
        "SMOKE:PVA:ALARM:SCANNED",
        SampleMode::Scan { period_secs: 0.2 },
    )
    .await;
}

/// A PVA scan stores what the server last sent, with its own time, once:
/// periods that bring no new update store nothing (Java
/// `ScannedArchiveChannel.isMatchingTimeStamp`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pva_scan_stores_each_update_once_at_its_time() {
    const PV: &str = "SMOKE:PVA:SCANTIME";
    const PERIOD: Duration = Duration::from_millis(200);
    let t0 = SystemTime::now() - Duration::from_secs(60);
    let live = Live::start(PV, nt_double(1.0, t0)).await;
    live.mgr
        .archive_pv(
            PV,
            &RequestedSampling::Explicit(SampleMode::Scan {
                period_secs: PERIOD.as_secs_f64(),
            }),
            Protocol::Pva,
        )
        .await
        .expect("archive_pv over PVA");
    let from = t0 - Duration::from_secs(60);
    let to = SystemTime::now() + Duration::from_secs(60);
    live.wait_stored(from, to, &[1.0], Duration::from_secs(20))
        .await;
    tokio::time::sleep(PERIOD * 6).await;

    let t1 = t0 + Duration::from_secs(1);
    live.pv.try_post(nt_double(2.0, t1));
    live.wait_stored(from, to, &[2.0], Duration::from_secs(20))
        .await;
    tokio::time::sleep(PERIOD * 6).await;

    let got: Vec<(SystemTime, ArchiverValue)> = live
        .samples(from, to)
        .await
        .into_iter()
        .map(|e| (e.timestamp, e.value))
        .collect();
    assert_eq!(
        got,
        [
            (t0, ArchiverValue::ScalarDouble(1.0)),
            (t1, ArchiverValue::ScalarDouble(2.0))
        ]
    );
    let c = live.counters();
    assert_eq!(c.timestamp_drops, 0, "{c:?}");

    live.shutdown().await;
}

/// A field added to a running PVA PV is read from the PV's own
/// structure on the next update, as at a fresh archive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_field_added_to_a_running_pva_pv_is_read_from_its_structure() {
    const PV: &str = "SMOKE:PVA:ADDFIELD";
    let t0 = SystemTime::now();
    let with_units = |v: f64, ts: SystemTime| {
        let mut f = nt_double(v, ts);
        set_scalar(
            &mut f,
            &["display", "units"],
            ScalarValue::String("mm".into()),
        );
        f
    };
    let live = Live::start(PV, with_units(1.0, t0)).await;
    live.archive(&SampleMode::Monitor, &[]).await;
    let from = t0 - Duration::from_secs(60);
    let to = SystemTime::now() + Duration::from_secs(60);
    live.wait_stored(from, to, &[1.0], Duration::from_secs(20))
        .await;

    live.mgr
        .update_archive_fields(PV, &["EGU".to_string()])
        .await
        .unwrap();
    live.wait_connected(true, Duration::from_secs(10)).await;
    let t1 = t0 + Duration::from_secs(1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while live.stored(from, to).await.iter().all(|(_, v)| *v != 2.0) {
        assert!(tokio::time::Instant::now() < deadline, "2.0 never stored");
        live.pv.try_post(with_units(2.0, t1));
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let back = live
        .samples(from, to)
        .await
        .into_iter()
        .find(|e| e.value == ArchiverValue::ScalarDouble(2.0))
        .unwrap();
    assert_eq!(
        field_value(&back, "EGU").as_deref(),
        Some("mm"),
        "{:?}",
        back.field_values
    );
    // The resubscribe is a new start, not a loss (Java restarts the
    // channel with fresh metrics).
    assert_eq!(field_value(&back, "startup").as_deref(), Some("true"));
    assert_eq!(field_value(&back, "cnxlostepsecs").as_deref(), Some("0"));
    let c = live.counters();
    assert_eq!(c.disconnect_count, 0, "{c:?}");

    live.shutdown().await;
}

/// Re-archiving a paused PVA PV by its bare name is already submitted,
/// as Java answers it (ArchivePVAction.java:277-300): it stays paused,
/// on PVA.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bare_rearchive_of_a_paused_pva_pv_is_already_submitted() {
    const PV: &str = "SMOKE:PVA:REARCHIVE";
    let t0 = SystemTime::now();
    let live = Live::start(PV, nt_double(1.0, t0)).await;
    live.archive(&SampleMode::Monitor, &[]).await;
    let from = t0 - Duration::from_secs(60);
    let to = SystemTime::now() + Duration::from_secs(60);
    live.wait_stored(from, to, &[1.0], Duration::from_secs(20))
        .await;
    live.mgr.pause_pv(PV).await.unwrap();

    let (protocol, name) = archiver_core::registry::parse_pv_with_protocol(PV);
    let again = live
        .mgr
        .archive_pv(
            name,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            protocol,
        )
        .await
        .unwrap();
    assert_eq!(again, Archived::AlreadySubmitted);
    let rec = live.registry.get_pv(PV).unwrap().unwrap();
    assert_eq!(rec.protocol, Protocol::Pva);
    assert_eq!(rec.status, PvStatus::Paused);
    assert!(live.mgr.get_connection_info(PV).is_none());

    live.shutdown().await;
}

/// Of two updates inside one scan period, a scanned PVA PV stores only
/// the later, a period after it came (Java `ScannedArchiveChannel`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pva_scan_stores_the_last_of_the_updates_inside_a_period() {
    const PV: &str = "SMOKE:PVA:SCANRATE";
    let t0 = SystemTime::now() - Duration::from_secs(60);
    let live = Live::start(PV, nt_double(1.0, t0)).await;
    live.archive(&SampleMode::Scan { period_secs: 0.2 }, &[])
        .await;
    let from = t0 - Duration::from_secs(60);
    let to = SystemTime::now() + Duration::from_secs(60);
    live.wait_stored(from, to, &[1.0], Duration::from_secs(20))
        .await;

    let t1 = t0 + Duration::from_secs(2);
    live.pv.try_post(nt_double(2.0, t1));
    live.wait_stored(from, to, &[2.0], Duration::from_secs(20))
        .await;
    live.pv
        .try_post(nt_double(3.0, t1 + Duration::from_millis(50)));
    live.pv
        .try_post(nt_double(4.0, t1 + Duration::from_millis(100)));
    live.wait_stored(from, to, &[4.0], Duration::from_secs(20))
        .await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    let got: Vec<f64> = live
        .stored(from, to)
        .await
        .into_iter()
        .map(|(_, v)| v)
        .collect();
    assert_eq!(got, [1.0, 2.0, 4.0]);

    live.shutdown().await;
}
