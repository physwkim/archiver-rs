//! Live save-path smoke over Channel Access: an in-process CA server
//! serving a DOUBLE waveform record → `ChannelManager` CA monitor →
//! sharded write pool → PlainPB on disk + on-disk SQLite registry →
//! read-back through `query_data`.
//!
//! Each test hands the manager a `CaClient` whose search list is its own
//! server.

mod common;

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use archiver_core::registry::{
    Archived, Protocol, PvRegistry, PvStatus, RequestedSampling, SampleMode,
};
use archiver_core::retrieval::query::query_data;
use archiver_core::storage::partition::PartitionGranularity;
use archiver_core::storage::plainpb::PlainPbStoragePlugin;
use archiver_core::storage::traits::StoragePlugin;
use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};
use archiver_engine::channel_manager::{
    ChannelManager, PvCountersSnapshot, PvSample, ShardedWritePoolConfig, WriteLoopConfig,
    run_sharded_write_pool,
};
use epics_rs::base::server::database::PvDatabase;
use epics_rs::base::server::pv::ProcessVariable;
use epics_rs::base::server::recgbl::EventMask;
use epics_rs::base::server::records::waveform::WaveformRecord;
use epics_rs::base::server::snapshot::{DbrClass, Snapshot};
use epics_rs::base::types::{DbFieldType, EpicsValue};
use epics_rs::ca::client::{CaChannel, CaClient};
use epics_rs::ca::server::CaServer;

// Each test declares its own waveform `PV`; the two other names are used by
// one test each.
const OTHER_PV: &str = "SMOKE:CA:OTHER";
/// Not served by the in-process server: its channels never connect.
const MISSING_PV: &str = "SMOKE:CA:MISSING";
const NELM: i32 = 3;
const CA_TIMEOUT: Duration = Duration::from_secs(30);

fn loopback(port: u16) -> Vec<SocketAddr> {
    vec![SocketAddr::from((Ipv4Addr::LOCALHOST, port))]
}

fn counters(mgr: &ChannelManager, pv: &str) -> PvCountersSnapshot {
    PvCountersSnapshot::from(&*mgr.pv_counters(pv).expect("counters for PV"))
}

/// In-process CA server, archiver manager, write pool, and a writer
/// client connected to `pv` (seeded once so the record carries a real
/// timestamp: a never-processed record reports TIME = 0, which the
/// drift filter rejects).
struct Stack {
    pv: &'static str,
    _dir: tempfile::TempDir,
    storage: Arc<dyn StoragePlugin>,
    registry: Arc<PvRegistry>,
    mgr: Arc<ChannelManager>,
    /// The write pool's input, until `start_pool` spawns the pool.
    pool_input: Option<tokio::sync::mpsc::Receiver<PvSample>>,
    pool: Option<tokio::task::JoinHandle<()>>,
    pool_shutdown: tokio::sync::watch::Sender<bool>,
    server_task: tokio::task::JoinHandle<()>,
    port: u16,
    _writer: CaClient,
    ch: CaChannel,
}

impl Stack {
    async fn start(pv: &'static str) -> Self {
        let mut s = Self::start_without_pool(pv).await;
        s.start_pool();
        s
    }

    /// Everything but the write pool: the samples the producers queue
    /// stay in the channel until `start_pool`.
    async fn start_without_pool(pv: &'static str) -> Self {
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

        common::loopback_env();
        let server = CaServer::builder()
            .port(0)
            .record(pv, WaveformRecord::new(NELM, DbFieldType::Double))
            .record(OTHER_PV, WaveformRecord::new(1, DbFieldType::Double))
            .build()
            .await
            .expect("in-process CA server");
        let port = server.udp_port();
        let server_task = tokio::spawn(async move {
            let _ = server.run().await;
        });

        let (mgr, rx) = common::manager(registry.clone(), loopback(port), None).await;
        let mgr = Arc::new(mgr);
        let (pool_shutdown, _) = tokio::sync::watch::channel(false);

        let writer = common::ca_client(loopback(port)).await;
        let ch = writer.create_channel(pv);
        ch.wait_connected(Duration::from_secs(10))
            .await
            .expect("writer connects");
        ch.put_with_timeout(
            &EpicsValue::DoubleArray(vec![0.0; NELM as usize].into()),
            CA_TIMEOUT,
        )
        .await
        .expect("seed caput");

        Self {
            pv,
            _dir: dir,
            storage,
            registry,
            mgr,
            pool_input: Some(rx),
            pool: None,
            pool_shutdown,
            server_task,
            port,
            _writer: writer,
            ch,
        }
    }

    fn start_pool(&mut self) {
        let rx = self.pool_input.take().expect("write pool already started");
        self.pool = Some(tokio::spawn(run_sharded_write_pool(
            self.storage.clone(),
            self.registry.clone(),
            rx,
            self.pool_shutdown.subscribe(),
            ShardedWritePoolConfig {
                shards: 1,
                per_shard_buffer: 1024,
                write_loop: WriteLoopConfig {
                    flush_period: Duration::from_millis(300),
                    ..Default::default()
                },
            },
        )));
    }

    /// Start archiving the PV and wait for the connect-time event, so the
    /// seed value is the first sample stored and the puts that follow
    /// are ordered after it. A put that lands before the subscription's
    /// initial snapshot would be the connect-time event instead.
    async fn archive(&self) {
        self.mgr
            .archive_pv(
                self.pv,
                &RequestedSampling::Explicit(SampleMode::Monitor),
                Protocol::Ca,
            )
            .await
            .expect("archive_pv over CA");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while counters(&self.mgr, self.pv).events_received == 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "connect-time event never delivered"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn finish(self) {
        if let Some(pool) = self.pool {
            self.pool_shutdown.send(true).unwrap();
            tokio::time::timeout(Duration::from_secs(10), pool)
                .await
                .expect("write pool exits on shutdown")
                .unwrap();
        }
        self.server_task.abort();
    }
}

/// An archive request whose PV cannot start leaves no row: the registry
/// does not say Active for a PV nothing archives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pv_that_cannot_start_leaves_no_row() {
    const PV: &str = "SMOKE:CA:NOSTART";
    let s = Stack::start(PV).await;
    s.mgr.shutdown().await;
    let archived = s
        .mgr
        .archive_pv(
            PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Ca,
        )
        .await;
    assert!(archived.is_err(), "{archived:?}");
    assert!(s.registry.get_pv(PV).unwrap().is_none());
    s.finish().await;
}

/// A CA array channel registers as the waveform type and its array
/// samples reach the disk as `VectorDouble`, with no type-change drops.
/// The one-element put sets NORD to 1, which CA delivers as a scalar
/// event; it must still be stored as a one-element waveform.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ca_waveform_samples_land_as_waveform_double() {
    const PV: &str = "SMOKE:CA:LAND";
    let s = Stack::start(PV).await;

    let t0 = SystemTime::now();
    s.archive().await;
    let rec = s.registry.get_pv(PV).unwrap().expect("registry row");
    assert_eq!(rec.dbr_type, ArchDbType::WaveformDouble, "{rec:?}");
    assert_eq!(rec.element_count, NELM, "{rec:?}");
    assert_eq!(rec.protocol, Protocol::Ca);

    // Each put processes the record and stamps the value; the
    // archiver's monitor sees it as a DoubleArray event.
    let arrays: Vec<Vec<f64>> = vec![vec![1.0, 2.0, 3.0], vec![5.0], vec![7.0, 8.0, 9.0]];
    for a in &arrays {
        s.ch.put_with_timeout(&EpicsValue::DoubleArray(a.clone().into()), CA_TIMEOUT)
            .await
            .expect("caput");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let from = t0 - Duration::from_secs(3600);
    let to = t0 + Duration::from_secs(3600);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let stored = loop {
        let mut stream = query_data(&*s.storage, s.pv, from, to, None)
            .await
            .expect("query_data");
        let mut got: Vec<Vec<f64>> = Vec::new();
        while let Some(e) = stream.next_event().expect("next_event") {
            match e.value {
                ArchiverValue::VectorDouble(v) => got.push(v),
                other => panic!("stored value is not a waveform: {other:?}"),
            }
        }
        if arrays.iter().all(|a| got.iter().any(|g| g == a)) {
            break got;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {arrays:?} on disk; have {got:?}; counters {:?}",
            counters(&s.mgr, PV)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    // Stream order is timestamp order; the connect-time value may
    // precede the posted arrays.
    let posted: Vec<Vec<f64>> = stored.into_iter().filter(|g| arrays.contains(g)).collect();
    assert_eq!(posted, arrays, "on-disk sample order/content");

    let c = counters(&s.mgr, PV);
    assert_eq!(c.type_change_drops, 0, "{c:?}");
    assert_eq!(c.storage_write_errors, 0, "{c:?}");
    assert_eq!(c.timestamp_drops, 0, "{c:?}");
    assert!(c.events_stored >= arrays.len() as u64, "{c:?}");

    s.mgr.stop_pv(PV).await.unwrap();
    s.finish().await;
}

/// Every `VectorDouble` sample on disk for the PV, in stream order.
async fn stored_arrays(s: &Stack, t0: SystemTime) -> Vec<Vec<f64>> {
    let from = t0 - Duration::from_secs(3600);
    let to = t0 + Duration::from_secs(3600);
    let mut stream = query_data(&*s.storage, s.pv, from, to, None)
        .await
        .expect("query_data");
    let mut got = Vec::new();
    while let Some(e) = stream.next_event().expect("next_event") {
        match e.value {
            ArchiverValue::VectorDouble(v) => got.push(v),
            other => panic!("stored value is not a waveform: {other:?}"),
        }
    }
    got
}

/// The stored sample of the waveform `want`.
async fn stored_sample(s: &Stack, t0: SystemTime, want: &[f64]) -> ArchiverSample {
    let from = t0 - Duration::from_secs(3600);
    let to = t0 + Duration::from_secs(3600);
    let mut stream = query_data(&*s.storage, s.pv, from, to, None)
        .await
        .expect("query_data");
    while let Some(e) = stream.next_event().expect("next_event") {
        if e.value == ArchiverValue::VectorDouble(want.to_vec()) {
            return e;
        }
    }
    panic!("{want:?} is not stored");
}

/// Poll the disk until `want` is present; panic with the counters
/// after the deadline.
async fn wait_on_disk(s: &Stack, t0: SystemTime, want: &[f64]) -> Vec<Vec<f64>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let got = stored_arrays(s, t0).await;
        if got.iter().any(|g| g == want) {
            return got;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {want:?} on disk; have {got:?}; counters {:?}",
            counters(&s.mgr, s.pv)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Pause and resume start a new archiving task, and the connect-time
/// event redelivers the current value with the timestamp already on
/// disk. The PV's counters, and with them the ordering gate, outlive
/// the task, so the redelivery is dropped instead of stored a second
/// time, and the next value stored is the task's startup one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_does_not_re_store_the_current_value() {
    const PV: &str = "SMOKE:CA:RESUME";
    let s = Stack::start(PV).await;
    let t0 = SystemTime::now();
    s.archive().await;
    let first = vec![1.0, 2.0, 3.0];
    s.ch.put_with_timeout(&EpicsValue::DoubleArray(first.clone().into()), CA_TIMEOUT)
        .await
        .expect("caput");
    wait_on_disk(&s, t0, &first).await;

    let before = counters(&s.mgr, PV).events_received;
    s.mgr.pause_pv(PV).await.unwrap();
    s.mgr.resume_pv(PV).await.unwrap();
    // The resumed task receives the connect-time redelivery of `first`.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while counters(&s.mgr, PV).events_received == before {
        assert!(
            tokio::time::Instant::now() < deadline,
            "resumed monitor never delivered"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let second = vec![4.0, 5.0, 6.0];
    s.ch.put_with_timeout(&EpicsValue::DoubleArray(second.clone().into()), CA_TIMEOUT)
        .await
        .expect("caput");
    let got = wait_on_disk(&s, t0, &second).await;
    let copies = got.iter().filter(|g| **g == first).count();
    assert_eq!(
        copies, 1,
        "the redelivered current value was stored again: {got:?}"
    );
    let c = counters(&s.mgr, PV);
    assert_eq!(c.timestamp_drops, 0, "{c:?}");
    assert_eq!(c.storage_write_errors, 0, "{c:?}");
    let next = stored_sample(&s, t0, &second).await;
    assert_eq!(
        field_value(&next, "startup").as_deref(),
        Some("true"),
        "{:?}",
        next.field_values
    );

    s.mgr.stop_pv(PV).await.unwrap();
    s.finish().await;
}

/// A resume the registry refuses to record leaves the PV paused, with no
/// task archiving it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resume_the_registry_refuses_leaves_nothing_running() {
    const PV: &str = "SMOKE:CA:REFUSED";
    let s = Stack::start(PV).await;
    s.archive().await;
    s.mgr.pause_pv(PV).await.unwrap();
    let db = rusqlite::Connection::open(s._dir.path().join("registry.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER refuse BEFORE UPDATE OF status ON pv_info \
         WHEN NEW.status = 'active' BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    )
    .unwrap();

    s.mgr.resume_pv(PV).await.expect_err("the registry refused");
    assert!(s.mgr.get_connection_info(PV).is_none());
    let rec = s.registry.get_pv(PV).unwrap().expect("registry row");
    assert_eq!(rec.status, PvStatus::Paused);
    s.finish().await;
}

/// A restart runs the PV's first task of a new process, whose ordering
/// gate is seeded from the registry's committed `last_timestamp`. The
/// connect-time redelivery of the value already on disk is dropped,
/// not stored again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_does_not_re_store_the_committed_value() {
    const PV: &str = "SMOKE:CA:RESTART";
    let s = Stack::start(PV).await;
    let t0 = SystemTime::now();
    s.archive().await;
    let first = vec![1.0, 2.0, 3.0];
    s.ch.put_with_timeout(&EpicsValue::DoubleArray(first.clone().into()), CA_TIMEOUT)
        .await
        .expect("caput");
    wait_on_disk(&s, t0, &first).await;
    // The flush owner commits `last_timestamp` on its next flush.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let rec = s.registry.get_pv(PV).unwrap().expect("registry row");
        if rec.last_timestamp.is_some_and(|t| t >= t0) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "last_timestamp never committed: {rec:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Restart: the first manager's producers stop, and a second
    // manager with its own write pool restores from the same registry
    // and store.
    tokio::time::timeout(Duration::from_secs(10), s.mgr.shutdown())
        .await
        .expect("producers stop");
    let (mgr2, rx2) = common::manager(s.registry.clone(), loopback(s.port), None).await;
    let (pool2_shutdown, shutdown_rx2) = tokio::sync::watch::channel(false);
    let pool2 = tokio::spawn(run_sharded_write_pool(
        s.storage.clone(),
        s.registry.clone(),
        rx2,
        shutdown_rx2,
        ShardedWritePoolConfig {
            shards: 1,
            per_shard_buffer: 1024,
            write_loop: WriteLoopConfig {
                flush_period: Duration::from_millis(300),
                ..Default::default()
            },
        },
    ));
    assert_eq!(mgr2.restore_from_registry().await.unwrap(), 1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while counters(&mgr2, PV).events_received == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "restored monitor never delivered"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let second = vec![4.0, 5.0, 6.0];
    s.ch.put_with_timeout(&EpicsValue::DoubleArray(second.clone().into()), CA_TIMEOUT)
        .await
        .expect("caput");
    let got = wait_on_disk(&s, t0, &second).await;
    let copies = got.iter().filter(|g| **g == first).count();
    assert_eq!(
        copies, 1,
        "the redelivered committed value was stored again: {got:?}"
    );
    let c = counters(&mgr2, PV);
    assert_eq!(c.timestamp_drops, 0, "{c:?}");
    assert_eq!(c.events_stored, 1, "{c:?}");
    assert_eq!(c.storage_write_errors, 0, "{c:?}");

    mgr2.stop_pv(PV).await.unwrap();
    pool2_shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(10), pool2)
        .await
        .expect("second write pool exits on shutdown")
        .unwrap();
    s.finish().await;
}

/// `ChannelManager::shutdown` stops every producer and refuses new
/// starts, so the write pool's drain that follows sees a fixed queue
/// tail. The channel keeps posting; nothing may be received after
/// shutdown returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_stops_producers_and_refuses_new_starts() {
    const PV: &str = "SMOKE:CA:SHUTDOWN";
    let s = Stack::start(PV).await;
    s.archive().await;
    s.ch.put_with_timeout(
        &EpicsValue::DoubleArray(vec![1.0, 2.0, 3.0].into()),
        CA_TIMEOUT,
    )
    .await
    .expect("caput");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while counters(&s.mgr, PV).events_received < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "monitor never delivered the put"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    tokio::time::timeout(Duration::from_secs(10), s.mgr.shutdown())
        .await
        .expect("producers stop");

    let before = counters(&s.mgr, PV).events_received;
    s.ch.put_with_timeout(
        &EpicsValue::DoubleArray(vec![4.0, 5.0, 6.0].into()),
        CA_TIMEOUT,
    )
    .await
    .expect("caput after shutdown");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        counters(&s.mgr, PV).events_received,
        before,
        "a producer received a sample after shutdown"
    );

    let err = s
        .mgr
        .archive_pv(
            OTHER_PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Ca,
        )
        .await
        .expect_err("start after shutdown must be refused");
    assert!(err.to_string().contains("shut down"), "{err}");

    s.finish().await;
}

/// `pause_pv` returns only once every sample the PV produced has
/// reached the store: with no write pool running, the connect-time
/// sample sits in the queue and the pause must wait for it. A
/// `Paused` PV therefore has nothing in flight, and the mgmt
/// operations that require `Paused` (rename, type change, reassign,
/// delete) act on the whole data set.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_waits_for_the_queued_sample_to_land() {
    const PV: &str = "SMOKE:CA:PAUSEWAIT";
    let mut s = Stack::start_without_pool(PV).await;
    let t0 = SystemTime::now();
    s.archive().await;

    let mgr = s.mgr.clone();
    let pause = tokio::spawn(async move { mgr.pause_pv(PV).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !pause.is_finished(),
        "pause returned while the connect-time sample was still queued"
    );
    assert!(stored_arrays(&s, t0).await.is_empty());

    s.start_pool();
    tokio::time::timeout(Duration::from_secs(10), pause)
        .await
        .expect("pause completes once the queued sample lands")
        .unwrap()
        .expect("pause_pv");
    let rec = s.registry.get_pv(PV).unwrap().expect("registry row");
    assert_eq!(rec.status, PvStatus::Paused);

    // The paused PV's counters are no longer reported, so the
    // evidence is the disk: the ticker flush lands the seed value.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let got = stored_arrays(&s, t0).await;
        if got == vec![vec![0.0; NELM as usize]] {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for the seed value on disk; have {got:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    s.finish().await;
}

/// A PV that never connects keeps its monitor loop and its extra-field
/// monitor inside connect waits. Those waits observe cancellation, so
/// `pause_pv` returns at once instead of after the wait's bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_returns_promptly_while_producers_wait_to_connect() {
    const PV: &str = "SMOKE:CA:PAUSECONNECT";
    let s = Stack::start(PV).await;
    s.registry
        .register_pv(
            MISSING_PV,
            ArchDbType::ScalarDouble,
            &SampleMode::Scan { period_secs: 1.0 },
            1,
        )
        .unwrap();
    s.registry
        .update_archive_fields(MISSING_PV, &["HIHI".to_string()])
        .unwrap();
    assert_eq!(s.mgr.restore_from_registry().await.unwrap(), 1);
    // Let both tasks reach their connect waits.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = tokio::time::Instant::now();
    s.mgr.pause_pv(MISSING_PV).await.expect("pause_pv");
    let took = started.elapsed();
    // A wait that ignores the cancel holds the pause for its bound, 10 s
    // or more; the rest of the pause is a synced registry commit, which
    // disk load stretches.
    assert!(took < Duration::from_secs(5), "pause took {took:?}");
    let rec = s
        .registry
        .get_pv(MISSING_PV)
        .unwrap()
        .expect("registry row");
    assert_eq!(rec.status, PvStatus::Paused);

    s.finish().await;
}

/// A second archive request for a PV still connecting is answered
/// already submitted, not queued behind the first, so one abort ends
/// every request for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abort_ends_every_request_for_the_pv() {
    const PV: &str = "SMOKE:CA:ABORTQUEUED";
    let s = Arc::new(Stack::start(PV).await);
    let request = |s: Arc<Stack>| async move {
        s.mgr
            .archive_pv(
                MISSING_PV,
                &RequestedSampling::Explicit(SampleMode::Monitor),
                Protocol::Ca,
            )
            .await
    };
    let mut first = tokio::spawn(request(s.clone()));
    let mut second = tokio::spawn(request(s.clone()));
    let (refused, mut pending) = tokio::select! {
        r = &mut first => (r, second),
        r = &mut second => (r, first),
        _ = tokio::time::sleep(Duration::from_secs(2)) => panic!("both requests queued"),
    };
    assert_eq!(refused.unwrap().unwrap(), Archived::AlreadySubmitted);

    assert!(s.mgr.abort_pending_archive(MISSING_PV));
    let ended = tokio::time::timeout(Duration::from_secs(2), &mut pending)
        .await
        .expect("the pending request ends on the abort")
        .unwrap()
        .unwrap_err()
        .to_string();
    assert!(ended.contains("aborted"), "{ended}");
    assert!(s.registry.get_pv(MISSING_PV).unwrap().is_none());

    Arc::into_inner(s).expect("no other owner").finish().await;
}

/// A request for a PV already archived is answered already submitted, as
/// Java's ArchivePVAction does, and leaves its channel running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_for_an_archived_pv_is_already_submitted() {
    const PV: &str = "SMOKE:CA:TWICE";
    let s = Stack::start(PV).await;
    s.archive().await;
    let again = s
        .mgr
        .archive_pv(
            PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Ca,
        )
        .await;
    assert_eq!(again.unwrap(), Archived::AlreadySubmitted);
    assert!(s.mgr.get_connection_info(PV).is_some());

    s.mgr.stop_pv(PV).await.unwrap();
    s.finish().await;
}

/// A paused PV leaves the counters reports, as Java's pause takes it off
/// the engine's channel list, but keeps its process-lifetime counters
/// for its resume; `destroy_pv` is what removes those.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_pv_leaves_the_counters_reports() {
    const PV: &str = "SMOKE:CA:COUNTERS";
    let s = Stack::start(PV).await;
    let t0 = SystemTime::now();
    s.archive().await;
    let first = vec![1.0, 2.0, 3.0];
    s.ch.put_with_timeout(&EpicsValue::DoubleArray(first.clone().into()), CA_TIMEOUT)
        .await
        .expect("caput");
    wait_on_disk(&s, t0, &first).await;
    let before = counters(&s.mgr, PV);

    assert!(s.mgr.all_pv_counters().iter().any(|(n, _)| n == PV));

    s.mgr.pause_pv(PV).await.unwrap();
    assert!(s.mgr.all_pv_counters().iter().all(|(n, _)| n != PV));
    let after = counters(&s.mgr, PV);
    assert_eq!(after.events_received, before.events_received, "{after:?}");
    assert!(before.last_event_unix_secs.is_some(), "{before:?}");
    assert_eq!(after.last_event_unix_secs, before.last_event_unix_secs);

    s.mgr.destroy_pv(PV).await.unwrap();
    assert!(s.mgr.pv_counters(PV).is_none());
    assert!(s.mgr.all_pv_counters().iter().all(|(n, _)| n != PV));

    s.finish().await;
}

/// A pause whose caller gives up (the HTTP client went away, or the
/// 60 s bound passed) still completes: the transition runs in a task
/// that owns the op lock, so the registry cannot stay Active for a PV
/// whose producers are stopped. The pool starts only after the caller
/// is gone; the queued sample lands and the status follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abandoned_pause_still_completes() {
    const PV: &str = "SMOKE:CA:ABANDONED";
    let mut s = Stack::start_without_pool(PV).await;
    let t0 = SystemTime::now();
    s.archive().await;

    // The caller gives up while the connect-time sample is queued.
    let gave_up = tokio::time::timeout(Duration::from_millis(500), s.mgr.pause_pv(PV)).await;
    assert!(
        gave_up.is_err(),
        "pause returned without a pool: {gave_up:?}"
    );
    let rec = s.registry.get_pv(PV).unwrap().expect("registry row");
    assert_eq!(rec.status, PvStatus::Active);

    s.start_pool();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let rec = s.registry.get_pv(PV).unwrap().expect("registry row");
        if rec.status == PvStatus::Paused {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "abandoned pause never completed: {rec:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(stored_arrays(&s, t0).await, vec![vec![0.0; NELM as usize]]);

    // The transition released the lock: a resume goes through.
    tokio::time::timeout(Duration::from_secs(10), s.mgr.resume_pv(PV))
        .await
        .expect("resume is not blocked by the finished transition")
        .expect("resume_pv");
    s.finish().await;
}

/// A second manager and write pool over `s`'s store, restored from
/// `registry`: the restart half of the restart tests.
async fn restart(
    s: &Stack,
    registry: Arc<PvRegistry>,
) -> (
    ChannelManager,
    tokio::task::JoinHandle<()>,
    tokio::sync::watch::Sender<bool>,
) {
    let (mgr2, rx2) = common::manager(registry.clone(), loopback(s.port), None).await;
    let (pool2_shutdown, shutdown_rx2) = tokio::sync::watch::channel(false);
    let pool2 = tokio::spawn(run_sharded_write_pool(
        s.storage.clone(),
        registry,
        rx2,
        shutdown_rx2,
        ShardedWritePoolConfig {
            shards: 1,
            per_shard_buffer: 1024,
            write_loop: WriteLoopConfig {
                flush_period: Duration::from_millis(300),
                ..Default::default()
            },
        },
    ));
    assert_eq!(mgr2.restore_from_registry().await.unwrap(), 1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while counters(&mgr2, s.pv).events_received == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "restored monitor never delivered"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    (mgr2, pool2, pool2_shutdown)
}

async fn stop_restarted(
    pv: &str,
    mgr2: ChannelManager,
    pool2: tokio::task::JoinHandle<()>,
    pool2_shutdown: tokio::sync::watch::Sender<bool>,
) {
    mgr2.stop_pv(pv).await.unwrap();
    pool2_shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(10), pool2)
        .await
        .expect("second write pool exits on shutdown")
        .unwrap();
}

/// The record's TIME once `value` is its processed current value: two
/// consecutive DBR_TIME gets agree on it.
async fn record_time_of(ch: &CaChannel, value: &[f64]) -> SystemTime {
    let want = EpicsValue::DoubleArray(value.into());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut seen: Option<SystemTime> = None;
    loop {
        let snap = ch
            .get_with_metadata(DbrClass::Time, CA_TIMEOUT)
            .await
            .expect("caget with TIME");
        let ts = SystemTime::from(snap.timestamp);
        if snap.value == want && seen == Some(ts) {
            return ts;
        }
        seen = (snap.value == want).then_some(ts);
        assert!(
            tokio::time::Instant::now() < deadline,
            "put of {value:?} never processed"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The registry's committed `last_timestamp` can be behind the store
/// (the process died between a flush and the owner's commit). The
/// restarted task's gate is seeded from the store's tail, so the
/// connect-time redelivery of the value on disk is dropped although
/// the registry never heard of it; a registry without the high-water
/// at all is the extreme of that lag.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_with_a_registry_behind_the_store_does_not_re_store_the_value() {
    const PV: &str = "SMOKE:CA:BEHIND";
    let s = Stack::start(PV).await;
    let t0 = SystemTime::now();
    s.archive().await;
    let first = vec![1.0, 2.0, 3.0];
    s.ch.put_with_timeout(&EpicsValue::DoubleArray(first.clone().into()), CA_TIMEOUT)
        .await
        .expect("caput");
    wait_on_disk(&s, t0, &first).await;
    tokio::time::timeout(Duration::from_secs(10), s.mgr.shutdown())
        .await
        .expect("producers stop");

    let rec = s.registry.get_pv(PV).unwrap().expect("registry row");
    let behind = Arc::new(PvRegistry::open(&s._dir.path().join("registry2.db")).unwrap());
    behind
        .register_pv(PV, rec.dbr_type, &rec.sample_mode, rec.element_count)
        .unwrap();
    assert_eq!(behind.get_pv(PV).unwrap().unwrap().last_timestamp, None);

    let (mgr2, pool2, pool2_shutdown) = restart(&s, behind).await;
    let second = vec![4.0, 5.0, 6.0];
    s.ch.put_with_timeout(&EpicsValue::DoubleArray(second.clone().into()), CA_TIMEOUT)
        .await
        .expect("caput");
    let got = wait_on_disk(&s, t0, &second).await;
    let copies = got.iter().filter(|g| **g == first).count();
    assert_eq!(
        copies, 1,
        "the redelivered value on disk was stored again: {got:?}"
    );
    let c = counters(&mgr2, PV);
    assert_eq!(c.timestamp_drops, 0, "{c:?}");
    assert_eq!(c.events_stored, 1, "{c:?}");

    stop_restarted(PV, mgr2, pool2, pool2_shutdown).await;
    s.finish().await;
}

/// The registry can also be ahead of the store: with `fsync_on_flush`
/// off, a power loss discards page-cache bytes the flush owner had
/// already committed. The IOC redelivers its current value on connect,
/// the one sample of the lost window still recoverable; seeded from
/// the store's tail, the gate stores it instead of trusting the
/// registry's claim that it is already on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_with_a_registry_ahead_of_the_store_stores_the_current_value() {
    const PV: &str = "SMOKE:CA:AHEAD";
    let s = Stack::start(PV).await;
    let t0 = SystemTime::now();
    s.archive().await;
    let first = vec![1.0, 2.0, 3.0];
    s.ch.put_with_timeout(&EpicsValue::DoubleArray(first.clone().into()), CA_TIMEOUT)
        .await
        .expect("caput");
    wait_on_disk(&s, t0, &first).await;
    tokio::time::timeout(Duration::from_secs(10), s.mgr.shutdown())
        .await
        .expect("producers stop");

    // The IOC moves on while nothing archives, and the registry
    // claims the new value is on disk, as it does after losing the
    // bytes.
    let lost = vec![4.0, 5.0, 6.0];
    s.ch.put_with_timeout(&EpicsValue::DoubleArray(lost.clone().into()), CA_TIMEOUT)
        .await
        .expect("caput");
    let lost_ts = record_time_of(&s.ch, &lost).await;
    s.registry.update_last_timestamp(PV, lost_ts).unwrap();

    let (mgr2, pool2, pool2_shutdown) = restart(&s, s.registry.clone()).await;
    let got = wait_on_disk(&s, t0, &lost).await;
    let copies = got.iter().filter(|g| **g == lost).count();
    assert_eq!(copies, 1, "{got:?}");
    let c = counters(&mgr2, PV);
    assert_eq!(c.timestamp_drops, 0, "{c:?}");
    assert_eq!(c.events_stored, 1, "{c:?}");

    stop_restarted(PV, mgr2, pool2, pool2_shutdown).await;
    s.finish().await;
}

/// A double the IOC reports with its own time and alarm.
fn reading(value: f64, ts: SystemTime, severity: u16, status: u16) -> Snapshot {
    Snapshot::new(EpicsValue::Double(value), status, severity, ts)
}

/// An in-process CA server of simple PVs whose value, alarm and time the
/// test posts, with a manager and write pool archiving them to PlainPB.
struct Ioc {
    _dir: tempfile::TempDir,
    storage: Arc<dyn StoragePlugin>,
    mgr: Arc<ChannelManager>,
    db: Arc<PvDatabase>,
    pool: tokio::task::JoinHandle<()>,
    pool_shutdown: tokio::sync::watch::Sender<bool>,
    server_task: tokio::task::JoinHandle<()>,
}

impl Ioc {
    async fn start(pvs: &[(&str, Snapshot)]) -> Self {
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

        common::loopback_env();
        let server = CaServer::builder()
            .port(0)
            .build()
            .await
            .expect("in-process CA server");
        let port = server.udp_port();
        let db = server.database().clone();
        let server_task = tokio::spawn(async move {
            let _ = server.run().await;
        });
        let s = {
            let (mgr, rx) = common::manager(registry.clone(), loopback(port), None).await;
            let (pool_shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
            let pool = tokio::spawn(run_sharded_write_pool(
                storage.clone(),
                registry,
                rx,
                shutdown_rx,
                ShardedWritePoolConfig {
                    shards: 1,
                    per_shard_buffer: 1024,
                    write_loop: WriteLoopConfig {
                        flush_period: Duration::from_millis(300),
                        ..Default::default()
                    },
                },
            ));
            Self {
                _dir: dir,
                storage,
                mgr: Arc::new(mgr),
                db,
                pool,
                pool_shutdown,
                server_task,
            }
        };
        for (pv, first) in pvs {
            s.serve(pv, first.clone());
        }
        s
    }

    /// Serve `pv` with `first` as its current value, alarm and time.
    fn serve(&self, pv: &str, first: Snapshot) {
        let served = ProcessVariable::new(pv, first.value.clone());
        served.set_snapshot(first);
        self.db.add_simple_pv(served).expect("serve PV");
    }

    /// Stop serving `pv`: its clients see the channel disconnect.
    async fn unserve(&self, pv: &str) {
        self.db.remove_simple_pv(pv).await.expect("PV was served");
    }

    /// Process `pv` with `snapshot`, posting it for the events in `mask`.
    fn post(&self, pv: &str, snapshot: Snapshot, mask: EventMask) {
        self.db
            .find_pv(pv)
            .expect("PV is served")
            .set_snapshot_as(snapshot, mask);
    }

    async fn archive(&self, pv: &str, mode: SampleMode) {
        self.mgr
            .archive_pv(pv, &RequestedSampling::Explicit(mode), Protocol::Ca)
            .await
            .expect("archive_pv over CA");
    }

    /// Every sample on disk for `pv`, in stream order.
    async fn stored(&self, pv: &str) -> Vec<ArchiverSample> {
        let now = SystemTime::now();
        let mut stream = query_data(
            &*self.storage,
            pv,
            now - Duration::from_secs(4 * 3600),
            now + Duration::from_secs(3600),
            None,
        )
        .await
        .expect("query_data");
        let mut got = Vec::new();
        while let Some(e) = stream.next_event().expect("next_event") {
            got.push(e);
        }
        got
    }

    /// Poll the disk until a sample of `pv` holds `value`.
    async fn wait_stored(&self, pv: &str, value: f64) -> Vec<ArchiverSample> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let got = self.stored(pv).await;
            if got
                .iter()
                .any(|s| s.value == ArchiverValue::ScalarDouble(value))
            {
                return got;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {value} on disk; have {:?}; counters {:?}",
                values(&got),
                counters(&self.mgr, pv)
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Poll the manager until `pv` reports `is_connected == want`.
    async fn wait_connected(&self, pv: &str, want: bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let ci = self.mgr.get_connection_info(pv).expect("PV is archived");
            if ci.is_connected == want {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{pv} never reported is_connected == {want}: {ci:?}; counters {:?}",
                counters(&self.mgr, pv)
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn finish(self) {
        self.pool_shutdown.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(10), self.pool)
            .await
            .expect("write pool exits on shutdown")
            .unwrap();
        self.server_task.abort();
    }
}

fn values(samples: &[ArchiverSample]) -> Vec<f64> {
    samples
        .iter()
        .map(|s| match s.value {
            ArchiverValue::ScalarDouble(v) => v,
            ref other => panic!("stored value is not a double: {other:?}"),
        })
        .collect()
}

/// The monitor selects DBE_LOG | DBE_ALARM, as Java's does
/// (`EPICS_V3_PV.java:477-478`): an event the IOC posts for DBE_VALUE
/// alone, a change inside ADEL, is not archived.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_posted_for_dbe_value_alone_is_not_archived() {
    const PV: &str = "SMOKE:CA:ADEL";
    let t0 = SystemTime::now();
    let s = Ioc::start(&[(PV, reading(1.0, t0, 0, 0))]).await;
    s.archive(PV, SampleMode::Monitor).await;
    s.wait_stored(PV, 1.0).await;

    let at = |secs| t0 + Duration::from_secs(secs);
    s.post(PV, reading(2.0, at(1), 0, 0), EventMask::VALUE);
    s.post(PV, reading(3.0, at(2), 0, 0), EventMask::LOG);
    s.post(PV, reading(4.0, at(3), 0, 0), EventMask::ALARM);
    let got = s.wait_stored(PV, 4.0).await;
    assert_eq!(values(&got), [1.0, 3.0, 4.0]);

    s.finish().await;
}

/// An archived field's monitor selects the same events: its DBE_VALUE
/// post leaves the value attached to the PV's samples unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archived_field_ignores_its_dbe_value_events() {
    const PV: &str = "SMOKE:CA:FIELDADEL";
    const HIHI: &str = "SMOKE:CA:FIELDADEL.HIHI";
    let t0 = SystemTime::now();
    let s = Ioc::start(&[(PV, reading(1.0, t0, 0, 0)), (HIHI, reading(5.0, t0, 0, 0))]).await;
    s.archive(PV, SampleMode::Monitor).await;
    s.mgr
        .update_archive_fields(PV, &["HIHI".to_string()])
        .await
        .unwrap();
    let hihi = || s.mgr.extras_snapshot(PV).get("HIHI").cloned();
    let wait_hihi = |want: &'static str| async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while hihi().as_deref() != Some(want) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "HIHI never became {want}: {:?}",
                hihi()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    wait_hihi("5").await;

    s.post(
        HIHI,
        reading(6.0, t0 + Duration::from_secs(1), 0, 0),
        EventMask::VALUE,
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(hihi().as_deref(), Some("5"));
    s.post(
        HIHI,
        reading(7.0, t0 + Duration::from_secs(2), 0, 0),
        EventMask::LOG,
    );
    wait_hihi("7").await;

    s.post(
        PV,
        reading(2.0, t0 + Duration::from_secs(3), 0, 0),
        EventMask::LOG,
    );
    let got = s.wait_stored(PV, 2.0).await;
    let last = got.last().unwrap();
    assert!(
        last.field_values
            .contains(&("HIHI".to_string(), "7".to_string())),
        "{:?}",
        last.field_values
    );

    s.finish().await;
}

/// A scanned PV stores what its monitor delivers, at most one update a
/// period (Java `ScannedArchiveChannel`): an IOC that processes without
/// posting an archive event stores nothing, and of two updates inside
/// one period only the later is stored, a period after it came.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_stores_only_the_updates_the_ioc_posts() {
    const PV: &str = "SMOKE:CA:SCANPOSTED";
    let t0 = SystemTime::now();
    let s = Ioc::start(&[(PV, reading(1.0, t0, 0, 0))]).await;
    s.archive(PV, SampleMode::Scan { period_secs: 0.2 }).await;
    s.wait_stored(PV, 1.0).await;

    for i in 1..=5 {
        s.post(
            PV,
            reading(1.0, t0 + Duration::from_millis(100 * i), 0, 0),
            EventMask::VALUE,
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(values(&s.stored(PV).await), [1.0]);

    let archive_event = EventMask::VALUE | EventMask::LOG | EventMask::ALARM;
    let t1 = t0 + Duration::from_secs(2);
    s.post(PV, reading(2.0, t1, 0, 0), archive_event);
    s.wait_stored(PV, 2.0).await;
    s.post(
        PV,
        reading(3.0, t1 + Duration::from_millis(50), 0, 0),
        archive_event,
    );
    s.post(
        PV,
        reading(4.0, t1 + Duration::from_millis(100), 0, 0),
        archive_event,
    );
    s.wait_stored(PV, 4.0).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(values(&s.stored(PV).await), [1.0, 2.0, 4.0]);

    s.finish().await;
}

/// Each sample keeps the alarm the IOC reported with it, as Java's
/// `PBScalarDouble` does, whether the PV is monitored or scanned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_sample_keeps_the_ioc_alarm() {
    const MONITORED: &str = "SMOKE:CA:ALARM:MONITORED";
    const SCANNED: &str = "SMOKE:CA:ALARM:SCANNED";
    const MAJOR: u16 = 2;
    const MINOR: u16 = 1;
    const HIHI_ALARM: u16 = 3;
    const HIGH_ALARM: u16 = 4;
    let t0 = SystemTime::now();
    let s = Ioc::start(&[
        (MONITORED, reading(1.0, t0, MAJOR, HIHI_ALARM)),
        (SCANNED, reading(1.0, t0, MAJOR, HIHI_ALARM)),
    ])
    .await;
    s.archive(MONITORED, SampleMode::Monitor).await;
    s.archive(SCANNED, SampleMode::Scan { period_secs: 0.2 })
        .await;
    let alarm_of = |got: &[ArchiverSample], value: f64| {
        got.iter()
            .find(|e| e.value == ArchiverValue::ScalarDouble(value))
            .map(|e| (e.severity, e.status))
            .unwrap()
    };
    for pv in [MONITORED, SCANNED] {
        let got = s.wait_stored(pv, 1.0).await;
        assert_eq!(
            alarm_of(&got, 1.0),
            (MAJOR.into(), HIHI_ALARM.into()),
            "{pv}"
        );
    }

    let t1 = t0 + Duration::from_secs(1);
    for pv in [MONITORED, SCANNED] {
        s.post(
            pv,
            reading(2.0, t1, MINOR, HIGH_ALARM),
            EventMask::VALUE | EventMask::LOG | EventMask::ALARM,
        );
    }
    for pv in [MONITORED, SCANNED] {
        let got = s.wait_stored(pv, 2.0).await;
        assert_eq!(
            alarm_of(&got, 2.0),
            (MINOR.into(), HIGH_ALARM.into()),
            "{pv}"
        );
    }

    s.finish().await;
}

fn field_value(sample: &ArchiverSample, name: &str) -> Option<String> {
    sample
        .field_values
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.clone())
}

/// A circuit the IOC drops is a disconnect, not a monitor error: the PV
/// reports disconnected and counts the loss once, and the IOC's first
/// update after it returns is stored even when older than the drift
/// window, tagged with when the connection was lost and regained (Java
/// `ArchiveChannel.pvDisconnected` and `handleDisconnected`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_circuit_is_a_disconnect() {
    const PV: &str = "SMOKE:CA:CIRCUIT";
    let ioc_t0 = SystemTime::now() - Duration::from_secs(2 * 3600);
    let s = Ioc::start(&[(PV, reading(1.0, ioc_t0, 0, 0))]).await;
    s.archive(PV, SampleMode::Monitor).await;
    s.wait_stored(PV, 1.0).await;
    s.wait_connected(PV, true).await;

    s.unserve(PV).await;
    s.wait_connected(PV, false).await;
    let c = counters(&s.mgr, PV);
    assert_eq!(c.disconnect_count, 1, "{c:?}");
    let lost = c.last_disconnect_unix_secs.expect("time of the loss");
    // A loss regained within its second is not reported, as in Java.
    tokio::time::sleep(Duration::from_millis(1100)).await;

    let ioc_t1 = ioc_t0 + Duration::from_secs(10);
    s.serve(PV, reading(2.0, ioc_t1, 0, 0));
    let got = s.wait_stored(PV, 2.0).await;
    let back = got
        .iter()
        .find(|e| e.value == ArchiverValue::ScalarDouble(2.0))
        .unwrap();
    assert_eq!(back.timestamp, ioc_t1);
    assert_eq!(field_value(back, "cnxlostepsecs"), Some(lost.to_string()));
    assert!(
        field_value(back, "cnxregainedepsecs").is_some(),
        "{:?}",
        back.field_values
    );
    assert_eq!(
        field_value(back, "startup"),
        None,
        "{:?}",
        back.field_values
    );
    s.wait_connected(PV, true).await;
    let c = counters(&s.mgr, PV);
    assert_eq!(c.disconnect_count, 1, "{c:?}");
    assert_eq!(c.timestamp_drops, 0, "{c:?}");
    assert_eq!(c.transient_error_count, 0, "{c:?}");

    s.finish().await;
}

/// An update dropped for its timestamp was still heard from the IOC:
/// Java stamps the last event before its timestamp check
/// (ArchiveChannel.addValueToBuffer), so the PV is not silent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_dropped_for_its_timestamp_is_heard() {
    const PV: &str = "SMOKE:CA:STALE";
    let ioc_t0 = SystemTime::now() - Duration::from_secs(2 * 3600);
    let s = Ioc::start(&[(PV, reading(1.0, ioc_t0, 0, 0))]).await;
    s.archive(PV, SampleMode::Monitor).await;
    s.wait_stored(PV, 1.0).await;
    assert_eq!(counters(&s.mgr, PV).events_received, 1);

    s.post(
        PV,
        reading(2.0, ioc_t0 + Duration::from_secs(10), 0, 0),
        EventMask::LOG,
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while counters(&s.mgr, PV).timestamp_drops == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the stale update was never dropped: {:?}",
            counters(&s.mgr, PV)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let c = counters(&s.mgr, PV);
    assert_eq!(c.events_received, 2, "{c:?}");

    s.finish().await;
}

/// An archived field whose circuit drops is not a monitor error either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archived_field_losing_its_circuit_is_not_an_error() {
    const PV: &str = "SMOKE:CA:FIELDCIRCUIT";
    const HIHI: &str = "SMOKE:CA:FIELDCIRCUIT.HIHI";
    let t0 = SystemTime::now();
    let s = Ioc::start(&[(PV, reading(1.0, t0, 0, 0)), (HIHI, reading(5.0, t0, 0, 0))]).await;
    s.archive(PV, SampleMode::Monitor).await;
    s.mgr
        .update_archive_fields(PV, &["HIHI".to_string()])
        .await
        .unwrap();
    let wait_hihi = |want: &'static str| {
        let mgr = s.mgr.clone();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while mgr.extras_snapshot(PV).get("HIHI").map(String::as_str) != Some(want) {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "HIHI never became {want}: {:?}",
                    mgr.extras_snapshot(PV)
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    };
    wait_hihi("5").await;

    s.unserve(HIHI).await;
    s.serve(HIHI, reading(6.0, t0 + Duration::from_secs(1), 0, 0));
    wait_hihi("6").await;
    let c = counters(&s.mgr, PV);
    assert_eq!(c.transient_error_count, 0, "{c:?}");

    s.finish().await;
}

/// A scan stores what the IOC last reported, with the IOC's own time,
/// once: periods that bring no new update store nothing (Java
/// `ScannedArchiveChannel.isMatchingTimeStamp`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_stores_each_ioc_update_once_at_its_time() {
    const PV: &str = "SMOKE:CA:SCANTIME";
    const PERIOD: Duration = Duration::from_millis(200);
    let t0 = SystemTime::now() - Duration::from_secs(60);
    let s = Ioc::start(&[(PV, reading(1.0, t0, 0, 0))]).await;
    s.archive(
        PV,
        SampleMode::Scan {
            period_secs: PERIOD.as_secs_f64(),
        },
    )
    .await;
    s.wait_stored(PV, 1.0).await;
    tokio::time::sleep(PERIOD * 6).await;

    let t1 = t0 + Duration::from_secs(1);
    s.post(
        PV,
        reading(2.0, t1, 0, 0),
        EventMask::VALUE | EventMask::LOG | EventMask::ALARM,
    );
    s.wait_stored(PV, 2.0).await;
    tokio::time::sleep(PERIOD * 6).await;

    let got: Vec<(SystemTime, f64)> = s
        .stored(PV)
        .await
        .iter()
        .map(|e| (e.timestamp, values(std::slice::from_ref(e))[0]))
        .collect();
    assert_eq!(got, [(t0, 1.0), (t1, 2.0)]);
    let c = counters(&s.mgr, PV);
    assert_eq!(c.timestamp_drops, 0, "{c:?}");

    s.finish().await;
}

/// A matching policy decides the sampling of a request that names no
/// period; a request that names one keeps its own (Java's
/// UserSpecifiedSamplingParams override).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_policy_yields_to_an_explicit_sampling() {
    common::loopback_env();
    let server = CaServer::builder()
        .port(0)
        .build()
        .await
        .expect("CA server");
    let port = server.udp_port();
    for pv in ["POL:Fallback", "POL:Explicit", "FREE:Fallback"] {
        server
            .database()
            .add_simple_pv(ProcessVariable::new(pv, EpicsValue::Double(1.0)))
            .expect("serve PV");
    }
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    let policy = archiver_engine::policy::PolicyConfig {
        policies: vec![archiver_engine::policy::PvPolicy {
            pv: "POL:*".to_string(),
            name: Some("slow".to_string()),
            sample_mode: archiver_engine::policy::PolicySampleMode::Scan,
            dbr_type: None,
            sampling_period: Some(5.0),
        }],
    };
    let pva = epics_rs::pva::client_native::PvaClient::builder()
        .auto_addr_list(false)
        .addr_list(Vec::new())
        .name_servers(Vec::new())
        .build();
    let (mgr, _rx) = ChannelManager::new_with_clients(
        registry.clone(),
        Some(policy),
        30 * 60,
        common::ca_client(loopback(port)).await,
        pva,
    );
    let mgr = Arc::new(mgr);

    let monitor = || RequestedSampling::Fallback(SampleMode::Monitor);
    let explicit = RequestedSampling::Explicit(SampleMode::Scan { period_secs: 2.0 });
    for (pv, requested) in [
        ("POL:Fallback", monitor()),
        ("POL:Explicit", explicit),
        ("FREE:Fallback", monitor()),
    ] {
        mgr.archive_pv(pv, &requested, Protocol::Ca)
            .await
            .expect("archive_pv");
    }
    let stored = |pv: &str| {
        let r = registry.get_pv(pv).unwrap().expect("registry row");
        (r.sample_mode, r.policy_name)
    };
    assert_eq!(
        stored("POL:Fallback"),
        (
            SampleMode::Scan { period_secs: 5.0 },
            Some("slow".to_string())
        )
    );
    assert_eq!(
        stored("POL:Explicit"),
        (
            SampleMode::Scan { period_secs: 2.0 },
            Some("slow".to_string())
        )
    );
    assert_eq!(stored("FREE:Fallback"), (SampleMode::Monitor, None));
    server_task.abort();
}

/// A request for a PV that does not connect is kept, stored and
/// reported, refuses a second request, and an abort ends and forgets it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_whose_pv_is_not_up_is_kept_until_aborted() {
    const PV: &str = "SMOKE:CA:KEPT";
    let s = Stack::start(PV).await;
    let monitor = RequestedSampling::Explicit(SampleMode::Monitor);
    let archived = s
        .mgr
        .archive_pv(MISSING_PV, &monitor, Protocol::Ca)
        .await
        .expect("the request is kept");
    assert_eq!(archived, Archived::Kept);
    let kept: Vec<String> = s
        .registry
        .archive_requests()
        .unwrap()
        .into_iter()
        .map(|r| r.pv_name)
        .collect();
    assert_eq!(kept, [MISSING_PV]);
    assert!(
        s.mgr
            .get_never_connected_pvs()
            .contains(&MISSING_PV.to_string())
    );
    let again = s.mgr.archive_pv(MISSING_PV, &monitor, Protocol::Ca).await;
    assert_eq!(again.unwrap(), Archived::AlreadySubmitted);

    assert!(s.mgr.abort_pending_archive(MISSING_PV));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !s.registry.archive_requests().unwrap().is_empty()
        || s.mgr
            .get_never_connected_pvs()
            .contains(&MISSING_PV.to_string())
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the aborted request is still kept"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(s.registry.get_pv(MISSING_PV).unwrap().is_none());
    s.finish().await;
}

/// A kept request aborted while the manager shuts down is not kept for
/// the next start: the abort was answered done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_request_aborted_during_a_shutdown_is_forgotten() {
    const PV: &str = "SMOKE:CA:ABORTEDSHUTDOWN";
    common::loopback_env();
    let server = CaServer::builder()
        .port(0)
        .build()
        .await
        .expect("CA server");
    let port = server.udp_port();
    server
        .database()
        .add_pv(PV, EpicsValue::Double(1.0))
        .await
        .expect("serve PV");
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .put_archive_request(
            PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Ca.into(),
        )
        .unwrap();
    let (mgr, _rx) = common::manager(registry.clone(), loopback(port), None).await;
    let mgr = Arc::new(mgr);

    // The attempt waits on the PV's op lock until the shutdown began.
    let held = mgr.hold_ops(&[PV]).await.unwrap();
    assert_eq!(mgr.resume_archive_requests().unwrap(), 1);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let shutdown = tokio::spawn({
        let mgr = mgr.clone();
        async move { mgr.shutdown().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(mgr.abort_pending_archive(PV));
    tokio::time::timeout(Duration::from_secs(30), shutdown)
        .await
        .expect("shutdown ends")
        .unwrap();
    drop(held);

    assert!(registry.get_pv(PV).unwrap().is_none(), "row left");
    assert!(
        registry.archive_requests().unwrap().is_empty(),
        "the aborted request is kept for the next start"
    );
    server_task.abort();
}

/// Kept requests aborted as the manager shuts down, while they wait for
/// their PVs, are not kept for the next start, whichever the waiting
/// request sees first.
#[tokio::test(flavor = "current_thread")]
async fn kept_requests_aborted_as_a_shutdown_begins_are_forgotten() {
    common::loopback_env();
    let server = CaServer::builder()
        .port(0)
        .build()
        .await
        .expect("CA server");
    let port = server.udp_port();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    let pvs: Vec<String> = (0..8).map(|i| format!("SMOKE:CA:UNSERVED{i}")).collect();
    for pv in &pvs {
        registry
            .put_archive_request(
                pv,
                &RequestedSampling::Explicit(SampleMode::Monitor),
                Protocol::Ca.into(),
            )
            .unwrap();
    }
    let (mgr, _rx) = common::manager(registry.clone(), loopback(port), None).await;
    let mgr = Arc::new(mgr);
    assert_eq!(mgr.resume_archive_requests().unwrap(), pvs.len());
    tokio::time::sleep(Duration::from_millis(200)).await;

    // On this one thread no request runs between the aborts and the
    // shutdown's start: each sees both at once.
    for pv in &pvs {
        assert!(mgr.abort_pending_archive(pv));
    }
    tokio::time::timeout(Duration::from_secs(30), mgr.shutdown())
        .await
        .expect("shutdown ends");

    let kept: Vec<String> = registry
        .archive_requests()
        .unwrap()
        .into_iter()
        .map(|r| r.pv_name)
        .collect();
    assert!(kept.is_empty(), "aborted requests kept: {kept:?}");
    server_task.abort();
}

/// An abort answered done while the manager shuts down is never undone by
/// the shutdown keeping its request for the next start, whenever the
/// two meet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_abort_answered_done_during_a_shutdown_is_kept() {
    use std::collections::HashSet;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    common::loopback_env();
    // Nothing serves this port: no PV answers.
    let search = vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 1))];
    for round in 0..6u64 {
        let registry = Arc::new(PvRegistry::in_memory().unwrap());
        let n = 3000;
        let pvs: Vec<String> = (0..n).map(|i| format!("RACE:R{round}:PV{i}")).collect();
        for pv in &pvs {
            registry
                .put_archive_request(
                    pv,
                    &RequestedSampling::Explicit(SampleMode::Monitor),
                    Protocol::Ca.into(),
                )
                .unwrap();
        }
        let (mgr, _rx) = common::manager(registry.clone(), search.clone(), None).await;
        let mgr = Arc::new(mgr);
        assert_eq!(mgr.resume_archive_requests().unwrap(), n);
        tokio::time::sleep(Duration::from_millis(500)).await;

        let (go, stop) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        let aborted = Arc::new(Mutex::new(HashSet::new()));
        let threads: Vec<_> = (0..3)
            .map(|t| {
                let (mgr, pvs, go, stop, aborted) = (
                    mgr.clone(),
                    pvs.clone(),
                    go.clone(),
                    stop.clone(),
                    aborted.clone(),
                );
                std::thread::spawn(move || {
                    while !go.load(Ordering::Acquire) {
                        std::hint::spin_loop();
                    }
                    let mut order: Vec<&String> = pvs.iter().collect();
                    order.rotate_left(t * n / 3);
                    while !stop.load(Ordering::Acquire) {
                        for pv in &order {
                            if mgr.abort_pending_archive(pv) {
                                aborted.lock().unwrap().insert((*pv).clone());
                            }
                        }
                    }
                })
            })
            .collect();
        let shutdown = tokio::spawn({
            let mgr = mgr.clone();
            async move { mgr.shutdown().await }
        });
        let t0 = std::time::Instant::now();
        while t0.elapsed() < Duration::from_micros(500 * round) {
            std::hint::spin_loop();
        }
        go.store(true, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(60), shutdown)
            .await
            .expect("shutdown ends")
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        stop.store(true, Ordering::Release);
        for t in threads {
            t.join().unwrap();
        }

        let aborted = aborted.lock().unwrap().clone();
        let kept: Vec<String> = registry
            .archive_requests()
            .unwrap()
            .into_iter()
            .map(|r| r.pv_name)
            .filter(|pv| aborted.contains(pv))
            .collect();
        assert!(kept.is_empty(), "round {round}: aborted but kept: {kept:?}");
    }
}

/// A kept request whose attempt registered its PV as the manager shut
/// down is still kept for the next start, and leaves no row: the start
/// it could not make gives the request back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_request_shut_down_mid_attempt_stays_for_the_next_start() {
    const PV: &str = "SMOKE:CA:KEPTSHUTDOWN";
    common::loopback_env();
    let server = CaServer::builder()
        .port(0)
        .build()
        .await
        .expect("CA server");
    let port = server.udp_port();
    server
        .database()
        .add_pv(PV, EpicsValue::Double(1.0))
        .await
        .expect("serve PV");
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(PvRegistry::open(&dir.path().join("registry.db")).unwrap());
    registry
        .put_archive_request(
            PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Ca.into(),
        )
        .unwrap();
    let (mgr, _rx) = common::manager(registry.clone(), loopback(port), None).await;
    let mgr = Arc::new(mgr);

    // The attempt waits on the PV's op lock until the shutdown began.
    let held = mgr.hold_ops(&[PV]).await.unwrap();
    assert_eq!(mgr.resume_archive_requests().unwrap(), 1);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let shutdown = tokio::spawn({
        let mgr = mgr.clone();
        async move { mgr.shutdown().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(held);
    tokio::time::timeout(Duration::from_secs(30), shutdown)
        .await
        .expect("shutdown ends")
        .unwrap();

    assert!(registry.get_pv(PV).unwrap().is_none(), "row left");
    let kept: Vec<String> = registry
        .archive_requests()
        .unwrap()
        .into_iter()
        .map(|r| r.pv_name)
        .collect();
    assert_eq!(kept, [PV]);
    server_task.abort();
}

/// A stored request survives an archivePV that registered its PV as the
/// manager shut down: the start it could not make gives back the request
/// its row ended, whoever made the attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stored_request_outlives_an_archive_pv_shut_down_mid_attempt() {
    const PV: &str = "SMOKE:CA:FIRSTSHUTDOWN";
    common::loopback_env();
    let server = CaServer::builder()
        .port(0)
        .build()
        .await
        .expect("CA server");
    let port = server.udp_port();
    server
        .database()
        .add_pv(PV, EpicsValue::Double(1.0))
        .await
        .expect("serve PV");
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(PvRegistry::open(&dir.path().join("registry.db")).unwrap());
    let sampling = RequestedSampling::Explicit(SampleMode::Monitor);
    registry
        .put_archive_request(PV, &sampling, Protocol::Ca.into())
        .unwrap();
    let (mgr, _rx) = common::manager(registry.clone(), loopback(port), None).await;
    let mgr = Arc::new(mgr);

    // The archivePV waits on the PV's op lock until the shutdown began.
    let held = mgr.hold_ops(&[PV]).await.unwrap();
    let archived = tokio::spawn({
        let mgr = mgr.clone();
        let sampling = sampling.clone();
        async move { mgr.archive_pv(PV, &sampling, Protocol::Ca).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let shutdown = tokio::spawn({
        let mgr = mgr.clone();
        async move { mgr.shutdown().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(held);
    let archived = tokio::time::timeout(Duration::from_secs(30), archived)
        .await
        .expect("archivePV ends")
        .unwrap();
    assert!(archived.is_err(), "{archived:?}");
    tokio::time::timeout(Duration::from_secs(30), shutdown)
        .await
        .expect("shutdown ends")
        .unwrap();

    assert!(registry.get_pv(PV).unwrap().is_none(), "row left");
    let kept: Vec<String> = registry
        .archive_requests()
        .unwrap()
        .into_iter()
        .map(|r| r.pv_name)
        .collect();
    assert_eq!(kept, [PV]);
    server_task.abort();
}

/// A PV registered and deleted while a request for it is kept is not
/// archived again when it answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_pv_is_not_archived_again_by_a_kept_request() {
    const PV: &str = "SMOKE:CA:KEPTDELETED";
    common::loopback_env();
    let server = CaServer::builder()
        .port(0)
        .build()
        .await
        .expect("CA server");
    let port = server.udp_port();
    let db = server.database().clone();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(PvRegistry::open(&dir.path().join("registry.db")).unwrap());
    registry
        .put_archive_request(
            PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Ca.into(),
        )
        .unwrap();
    let (mgr, _rx) = common::manager(registry.clone(), loopback(port), None).await;
    let mgr = Arc::new(mgr);
    assert_eq!(mgr.resume_archive_requests().unwrap(), 1);

    // As a migration received here registers it.
    registry
        .register_pv(PV, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    mgr.destroy_pv(PV).await.unwrap();
    db.add_pv(PV, EpicsValue::Double(1.0))
        .await
        .expect("serve PV");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while mgr.archive_requested(PV) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the request never tried the PV"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(registry.get_pv(PV).unwrap().is_none(), "archived again");
    assert!(registry.archive_requests().unwrap().is_empty());
    mgr.shutdown().await;
    server_task.abort();
}

/// A stored request made more than a day before this start is still
/// tried: as in Java, a restart starts the request's day again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_request_gets_a_new_day() {
    const PV: &str = "SMOKE:CA:OLDREQUEST";
    common::loopback_env();
    let server = CaServer::builder()
        .port(0)
        .build()
        .await
        .expect("CA server");
    let port = server.udp_port();
    let db = server.database().clone();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("registry.db");
    let registry = Arc::new(PvRegistry::open(&path).unwrap());
    registry
        .put_archive_request(
            PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Ca.into(),
        )
        .unwrap();
    let two_days_ago = chrono::Utc::now() - chrono::Duration::days(2);
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE archive_requests SET requested_at = ?1",
            [two_days_ago.to_rfc3339()],
        )
        .unwrap();
    let (mgr, _rx) = common::manager(registry.clone(), loopback(port), None).await;
    let mgr = Arc::new(mgr);
    assert_eq!(mgr.resume_archive_requests().unwrap(), 1);

    tokio::time::sleep(Duration::from_millis(500)).await;
    db.add_pv(PV, EpicsValue::Double(1.0))
        .await
        .expect("serve PV");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while registry.get_pv(PV).unwrap().is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the resumed request was given up"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    mgr.shutdown().await;
    server_task.abort();
}

/// A re-archive of a PV the registry holds is already submitted, before
/// any connect, and not kept: Java's archive workflow is only for a PV it
/// does not know (ArchivePVAction.java:277-300).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rearchive_of_a_known_pv_that_does_not_connect_is_not_kept() {
    const PV: &str = "SMOKE:CA:KNOWN";
    let s = Stack::start(PV).await;
    s.registry
        .register_pv(
            MISSING_PV,
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
    s.registry.set_status(MISSING_PV, PvStatus::Paused).unwrap();
    let again = s
        .mgr
        .archive_pv(
            MISSING_PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Ca,
        )
        .await
        .unwrap();
    assert_eq!(again, Archived::AlreadySubmitted);
    assert!(s.registry.archive_requests().unwrap().is_empty());
    assert!(
        !s.mgr
            .get_never_connected_pvs()
            .contains(&MISSING_PV.to_string())
    );
    s.finish().await;
}

/// A kept request whose PV is registered meanwhile ends when its PV
/// connects, leaving the registered PV as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_request_ends_when_its_pv_was_registered_meanwhile() {
    const PV: &str = "SMOKE:CA:REGISTERED";
    common::loopback_env();
    let server = CaServer::builder()
        .port(0)
        .build()
        .await
        .expect("CA server");
    let port = server.udp_port();
    let db = server.database().clone();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .put_archive_request(
            PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Ca.into(),
        )
        .unwrap();
    let (mgr, _rx) = common::manager(registry.clone(), loopback(port), None).await;
    let mgr = Arc::new(mgr);
    assert_eq!(mgr.resume_archive_requests().unwrap(), 1);
    registry
        .register_pv(PV, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    registry.set_status(PV, PvStatus::Paused).unwrap();

    db.add_pv(PV, EpicsValue::Double(1.0))
        .await
        .expect("serve PV");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !registry.archive_requests().unwrap().is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the request was never ended"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        registry.get_pv(PV).unwrap().unwrap().status,
        PvStatus::Paused
    );
    assert!(mgr.get_connection_info(PV).is_none());
    mgr.shutdown().await;
    server_task.abort();
}

/// A kept request whose name got a row elsewhere ends then, not when its
/// PV next answers: a new request after that row is deleted is taken, and
/// archives the PV once it is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_after_a_row_came_and_went_is_taken() {
    const PV: &str = "SMOKE:CA:CAMEANDWENT";
    common::loopback_env();
    let server = CaServer::builder()
        .port(0)
        .build()
        .await
        .expect("CA server");
    let port = server.udp_port();
    let db = server.database().clone();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    let monitor = RequestedSampling::Explicit(SampleMode::Monitor);
    registry
        .put_archive_request(PV, &monitor, Protocol::Ca.into())
        .unwrap();
    let (mgr, _rx) = common::manager(registry.clone(), loopback(port), None).await;
    let mgr = Arc::new(mgr);
    assert_eq!(mgr.resume_archive_requests().unwrap(), 1);

    registry
        .register_pv(PV, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    registry.set_status(PV, PvStatus::Paused).unwrap();
    mgr.destroy_pv(PV).await.unwrap();
    assert!(registry.get_pv(PV).unwrap().is_none());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while mgr.archive_requested(PV) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the ended request still holds the name"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let again = mgr.archive_pv(PV, &monitor, Protocol::Ca).await.unwrap();
    assert_eq!(again, Archived::Kept);

    db.add_pv(PV, EpicsValue::Double(1.0))
        .await
        .expect("serve PV");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while registry.get_pv(PV).unwrap().is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the new request did not archive its PV"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        registry.get_pv(PV).unwrap().unwrap().status,
        PvStatus::Active
    );
    mgr.shutdown().await;
    server_task.abort();
}

/// A kept request whose try fails on the registry is tried again, not
/// ended: it archives its PV once the registry reads again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_request_outlives_a_registry_error() {
    const PV: &str = "SMOKE:CA:UNREADABLE";
    common::loopback_env();
    let server = CaServer::builder()
        .port(0)
        .build()
        .await
        .expect("CA server");
    let port = server.udp_port();
    let db = server.database().clone();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("registry.db");
    let registry = Arc::new(PvRegistry::open(&path).unwrap());
    registry
        .put_archive_request(
            PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Ca.into(),
        )
        .unwrap();
    let (mgr, _rx) = common::manager(registry.clone(), loopback(port), None).await;
    let mgr = Arc::new(mgr);
    assert_eq!(mgr.resume_archive_requests().unwrap(), 1);

    let rename = |from: &str, to: &str| {
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(&format!("ALTER TABLE {from} RENAME TO {to}"))
            .unwrap();
    };
    rename("pv_info", "pv_info_away");
    db.add_pv(PV, EpicsValue::Double(1.0))
        .await
        .expect("serve PV");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        let kept = registry.archive_requests().unwrap();
        assert_eq!(kept.len(), 1, "the request ended on a registry error");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    rename("pv_info_away", "pv_info");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while registry.get_pv(PV).unwrap().is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the kept request was not tried again"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        registry.get_pv(PV).unwrap().unwrap().status,
        PvStatus::Active
    );
    assert!(registry.archive_requests().unwrap().is_empty());
    mgr.shutdown().await;
    server_task.abort();
}

/// A kept request whose try connected and then could not register its
/// PV is tried again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_request_whose_registration_failed_is_tried_again() {
    const PV: &str = "SMOKE:CA:UNWRITABLE";
    common::loopback_env();
    let server = CaServer::builder()
        .port(0)
        .build()
        .await
        .expect("CA server");
    let port = server.udp_port();
    let db = server.database().clone();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("registry.db");
    let registry = Arc::new(PvRegistry::open(&path).unwrap());
    registry
        .put_archive_request(
            PV,
            &RequestedSampling::Explicit(SampleMode::Monitor),
            Protocol::Ca.into(),
        )
        .unwrap();
    let (mgr, _rx) = common::manager(registry.clone(), loopback(port), None).await;
    let mgr = Arc::new(mgr);
    assert_eq!(mgr.resume_archive_requests().unwrap(), 1);

    let sql = |batch: &str| {
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(batch)
            .unwrap();
    };
    sql("CREATE TRIGGER refused BEFORE INSERT ON pv_info
         BEGIN SELECT RAISE(ABORT, 'refused'); END");
    db.add_pv(PV, EpicsValue::Double(1.0))
        .await
        .expect("serve PV");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        let kept = registry.archive_requests().unwrap();
        assert_eq!(kept.len(), 1, "the request ended on a failed registration");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    sql("DROP TRIGGER refused");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while registry.get_pv(PV).unwrap().is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the kept request was not tried again"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        registry.get_pv(PV).unwrap().unwrap().status,
        PvStatus::Active
    );
    mgr.shutdown().await;
    server_task.abort();
}

/// A request kept by an earlier run resumes, and archives its PV soon
/// after an IOC serves it, not at a later retry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_request_archives_its_pv_once_it_is_served() {
    const PV: &str = "SMOKE:CA:LATE";
    common::loopback_env();
    let server = CaServer::builder()
        .port(0)
        .build()
        .await
        .expect("CA server");
    let port = server.udp_port();
    let db = server.database().clone();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    let scan = RequestedSampling::Explicit(SampleMode::scan(2.0).unwrap());
    registry
        .put_archive_request(PV, &scan, Protocol::Ca.into())
        .unwrap();
    let (mgr, _rx) = common::manager(registry.clone(), loopback(port), None).await;
    let mgr = Arc::new(mgr);
    assert_eq!(mgr.resume_archive_requests().unwrap(), 1);
    assert!(mgr.get_never_connected_pvs().contains(&PV.to_string()));

    tokio::time::sleep(Duration::from_secs(1)).await;
    db.add_pv(PV, EpicsValue::Double(1.0))
        .await
        .expect("serve PV");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while registry.get_pv(PV).unwrap().is_none() || !registry.archive_requests().unwrap().is_empty()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the kept request did not archive its PV soon after it was served"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let rec = registry.get_pv(PV).unwrap().unwrap();
    assert_eq!(rec.status, PvStatus::Active);
    assert_eq!(rec.sample_mode, SampleMode::Scan { period_secs: 2.0 });
    assert!(mgr.get_connection_info(PV).is_some());
    mgr.shutdown().await;
    server_task.abort();
}
