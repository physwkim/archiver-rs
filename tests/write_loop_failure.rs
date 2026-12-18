//! Failure-injection tests for the engine `write_loop`.
//!
//! These exercise the storage-side failure modes the production
//! PlainPB plugin can produce — flush returning per-PV failures,
//! flush hanging, append hanging — and assert that `write_loop`'s
//! response (filtering ts_updates, deferring registry commits,
//! continuing past timeouts) matches the contract documented in
//! `WriteLoopConfig`. Uses an in-process `InjectingStorage` so we
//! can inject hangs and failures without touching any real
//! filesystem.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use archiver_core::registry::{PvRegistry, SampleMode};
use archiver_core::storage::partition::PartitionGranularity;
use archiver_core::storage::traits::{
    AppendMeta, EventStream, IngestFlushResult, StoragePlugin, StoreSummary,
};
use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};
use archiver_engine::channel_manager::{
    PvCounters, PvSample, ShardedWritePoolConfig, WriteLoopConfig, run_sharded_write_pool,
    write_loop_with_config,
};
use tokio::sync::{mpsc, watch};

#[derive(Debug, Clone)]
struct AppendRecord {
    pv: String,
    timestamp: SystemTime,
}

/// In-memory `StoragePlugin` with knobs for flush failure, flush
/// hang, and per-PV append hang. Records every successful append
/// (with completion time) so tests can assert ordering even across
/// timed-out-but-late-success cases.
struct InjectingStorage {
    /// PV-name → tokio::sync::Mutex serialising appends for that PV
    /// (the same role PlainPB's `PvWriterSlot` plays in production).
    /// `tokio::sync::Mutex` so the lock can be held across the
    /// `tokio::time::sleep` we use to simulate slow I/O.
    pv_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// PVs whose `flush_ingest_writes` should report as failed.
    flush_failed_pvs: Mutex<Vec<String>>,
    /// PVs whose `flush_ingest_writes` should report as deferred.
    flush_deferred_pvs: Mutex<Vec<String>>,
    /// When set, `flush_ingest_writes` blocks for `flush_hang_for`
    /// before returning Ok([]).
    flush_hang: AtomicBool,
    flush_hang_for: Mutex<Duration>,
    /// PVs whose `append_event_with_meta` should sleep for
    /// `append_hang_for` before recording / returning. A test that
    /// wants a "hang past write_loop's append_timeout" effect sets
    /// `append_hang_for` larger than the configured `append_timeout`.
    append_hang_pvs: Mutex<HashMap<String, Duration>>,
    /// PVs whose `append_event_with_meta` should return Err
    /// instead of recording the sample. Used to exercise the
    /// shard's error-branch behaviour (principle 5 conservative
    /// last_ts bump).
    append_error_pvs: Mutex<HashMap<String, String>>,
    /// Successful append log (in completion order).
    appends: Mutex<Vec<AppendRecord>>,
    flush_calls: AtomicUsize,
    flush_ingest_calls: AtomicUsize,
    /// Accumulated dirty-write loss markers, mirroring PlainPB's
    /// `evicted_with_loss`. `flush_ingest_writes` does NOT touch this;
    /// only `take_loss_markers` drains it — exactly the production
    /// contract the W1 over-commit fix relies on.
    loss_queue: Mutex<Vec<String>>,
    /// Number of times `take_loss_markers` was invoked. Lets the
    /// regression test assert the owner drains markers ONLY on the
    /// observed-success path (never on a flush timeout/panic).
    take_loss_calls: AtomicUsize,
    /// What the tail reads report per PV: the store's tail the shard
    /// seeds its ordering gate from.
    tail: Mutex<HashMap<String, ArchiverSample>>,
    /// When set, a tail read blocks its thread for this long first,
    /// the way a stalled file read would.
    tail_hang_for: Mutex<Option<Duration>>,
    /// When set, `get_last_known_event` reports nothing, the way a
    /// tier under `SKIP_<TIER>_FOR_RETRIEVAL` is hidden from readers;
    /// `get_last_stored_event` still reports the tail.
    tail_hidden_from_retrieval: AtomicBool,
}

impl InjectingStorage {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            pv_locks: Mutex::new(HashMap::new()),
            flush_failed_pvs: Mutex::new(Vec::new()),
            flush_deferred_pvs: Mutex::new(Vec::new()),
            flush_hang: AtomicBool::new(false),
            flush_hang_for: Mutex::new(Duration::from_secs(0)),
            append_hang_pvs: Mutex::new(HashMap::new()),
            append_error_pvs: Mutex::new(HashMap::new()),
            appends: Mutex::new(Vec::new()),
            flush_calls: AtomicUsize::new(0),
            flush_ingest_calls: AtomicUsize::new(0),
            loss_queue: Mutex::new(Vec::new()),
            take_loss_calls: AtomicUsize::new(0),
            tail: Mutex::new(HashMap::new()),
            tail_hang_for: Mutex::new(None),
            tail_hidden_from_retrieval: AtomicBool::new(false),
        })
    }

    fn set_tail_hang(&self, hang: Duration) {
        *self.tail_hang_for.lock().unwrap() = Some(hang);
    }

    fn set_tail(&self, pv: &str, sample: ArchiverSample) {
        self.tail.lock().unwrap().insert(pv.to_string(), sample);
    }

    fn hide_tail_from_retrieval(&self) {
        self.tail_hidden_from_retrieval
            .store(true, Ordering::SeqCst);
    }

    /// Push a dirty-write loss marker, simulating a loss recorded
    /// outside a flush pass (LRU eviction, ghost-file, etc.).
    fn push_loss(&self, pv: &str) {
        self.loss_queue.lock().unwrap().push(pv.to_string());
    }

    fn take_loss_call_count(&self) -> usize {
        self.take_loss_calls.load(Ordering::SeqCst)
    }

    fn set_flush_failed(&self, pvs: Vec<String>) {
        *self.flush_failed_pvs.lock().unwrap() = pvs;
    }

    fn set_flush_deferred(&self, pvs: Vec<String>) {
        *self.flush_deferred_pvs.lock().unwrap() = pvs;
    }

    fn set_flush_hang(&self, hang_for: Duration) {
        *self.flush_hang_for.lock().unwrap() = hang_for;
        self.flush_hang.store(true, Ordering::SeqCst);
    }

    fn clear_flush_hang(&self) {
        self.flush_hang.store(false, Ordering::SeqCst);
    }

    fn set_append_hang(&self, pv: &str, hang_for: Duration) {
        self.append_hang_pvs
            .lock()
            .unwrap()
            .insert(pv.to_string(), hang_for);
    }

    fn clear_append_hang(&self, pv: &str) {
        self.append_hang_pvs.lock().unwrap().remove(pv);
    }

    fn set_append_error(&self, pv: &str, msg: &str) {
        self.append_error_pvs
            .lock()
            .unwrap()
            .insert(pv.to_string(), msg.to_string());
    }

    fn clear_append_error(&self, pv: &str) {
        self.append_error_pvs.lock().unwrap().remove(pv);
    }

    fn appends_snapshot(&self) -> Vec<AppendRecord> {
        self.appends.lock().unwrap().clone()
    }

    fn flush_ingest_call_count(&self) -> usize {
        self.flush_ingest_calls.load(Ordering::SeqCst)
    }

    fn pv_lock(&self, pv: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.pv_locks.lock().unwrap();
        locks
            .entry(pv.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }
}

#[async_trait::async_trait]
impl StoragePlugin for InjectingStorage {
    fn name(&self) -> &str {
        "inject"
    }

    fn partition_granularity(&self) -> PartitionGranularity {
        PartitionGranularity::Hour
    }

    async fn append_event(
        &self,
        pv: &str,
        dbr_type: ArchDbType,
        sample: &ArchiverSample,
    ) -> anyhow::Result<()> {
        self.append_event_with_meta(pv, dbr_type, sample, &AppendMeta::default())
            .await
    }

    async fn append_event_with_meta(
        &self,
        pv: &str,
        _dbr_type: ArchDbType,
        sample: &ArchiverSample,
        _meta: &AppendMeta,
    ) -> anyhow::Result<()> {
        // Per-PV serialization mimicking PlainPB's `PvWriterSlot`
        // mutex. Without this, a timed-out-then-late append could
        // race with the next sample's append for the same PV and
        // give the test a false negative on ordering.
        let pv_lock = self.pv_lock(pv);
        let _g = pv_lock.lock().await;

        let hang = self
            .append_hang_pvs
            .lock()
            .unwrap()
            .get(pv)
            .copied()
            .unwrap_or_default();
        if !hang.is_zero() {
            tokio::time::sleep(hang).await;
        }

        // Injected error path — return Err WITHOUT recording.
        // Used by tests covering the shard's conservative
        // last_ts bump on storage errors.
        if let Some(msg) = self.append_error_pvs.lock().unwrap().get(pv).cloned() {
            anyhow::bail!("injected append error for {pv}: {msg}");
        }

        self.appends.lock().unwrap().push(AppendRecord {
            pv: pv.to_string(),
            timestamp: sample.timestamp,
        });
        Ok(())
    }

    async fn get_data(
        &self,
        _pv: &str,
        _start: SystemTime,
        _end: SystemTime,
    ) -> anyhow::Result<Vec<Box<dyn EventStream>>> {
        Ok(Vec::new())
    }

    async fn get_last_known_event(&self, pv: &str) -> anyhow::Result<Option<ArchiverSample>> {
        if self.tail_hidden_from_retrieval.load(Ordering::SeqCst) {
            return Ok(None);
        }
        self.get_last_stored_event(pv).await
    }

    async fn get_last_stored_event(&self, pv: &str) -> anyhow::Result<Option<ArchiverSample>> {
        let hang = *self.tail_hang_for.lock().unwrap();
        if let Some(hang) = hang {
            std::thread::sleep(hang);
        }
        Ok(self.tail.lock().unwrap().get(pv).cloned())
    }

    async fn flush_writes(&self) -> anyhow::Result<()> {
        self.flush_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn flush_ingest_writes(&self) -> anyhow::Result<IngestFlushResult> {
        self.flush_ingest_calls.fetch_add(1, Ordering::SeqCst);
        if self.flush_hang.load(Ordering::SeqCst) {
            let hang_for = *self.flush_hang_for.lock().unwrap();
            tokio::time::sleep(hang_for).await;
        }
        Ok(IngestFlushResult {
            failed: self.flush_failed_pvs.lock().unwrap().clone(),
            deferred: self.flush_deferred_pvs.lock().unwrap().clone(),
        })
    }

    fn take_loss_markers(&self) -> Vec<String> {
        self.take_loss_calls.fetch_add(1, Ordering::SeqCst);
        std::mem::take(&mut *self.loss_queue.lock().unwrap())
    }

    fn stores_for_pv(&self, _pv: &str) -> anyhow::Result<Vec<StoreSummary>> {
        Ok(Vec::new())
    }

    async fn appliance_metrics(&self) -> anyhow::Result<Vec<StoreSummary>> {
        Ok(Vec::new())
    }

    fn store_roots(&self) -> Vec<(String, std::path::PathBuf)> {
        Vec::new()
    }
}

fn sample_at(ts: SystemTime, value: f64) -> ArchiverSample {
    ArchiverSample::new(ts, ArchiverValue::ScalarDouble(value))
}

fn pv_sample(pv: &str, ts: SystemTime, value: f64, counters: &Arc<PvCounters>) -> PvSample {
    PvSample::new(
        pv.to_string(),
        ArchDbType::ScalarDouble,
        sample_at(ts, value),
        Some(1),
        Some(counters.clone()),
    )
}

fn ts(secs_since_2020: u64) -> SystemTime {
    // Comfortably past the 1991 archiver cutoff and within any
    // reasonable IOC drift window — using a fixed base keeps test
    // assertions stable regardless of when they run.
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_577_836_800 + secs_since_2020)
}

fn fast_cfg() -> WriteLoopConfig {
    WriteLoopConfig {
        flush_period: Duration::from_millis(100),
        append_timeout: Duration::from_millis(300),
        flush_timeout: Duration::from_millis(300),
        drain_per_sample_timeout: Duration::from_millis(300),
        drain_total_budget: Duration::from_secs(2),
        shutdown_flush_timeout: Duration::from_millis(500),
    }
}

/// Spin up a write_loop on the current tokio runtime and return
/// (sample_tx, shutdown_tx, JoinHandle) so tests drive it directly.
fn spawn_loop(
    storage: Arc<dyn StoragePlugin>,
    registry: Arc<PvRegistry>,
    cfg: WriteLoopConfig,
) -> (
    mpsc::Sender<PvSample>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let (tx, rx) = mpsc::channel::<PvSample>(64);
    let (sd_tx, sd_rx) = watch::channel(false);
    let join = tokio::spawn(write_loop_with_config(storage, registry, rx, sd_rx, cfg));
    (tx, sd_tx, join)
}

async fn shutdown(sd_tx: watch::Sender<bool>, join: tokio::task::JoinHandle<()>) {
    let _ = sd_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), join).await;
}

/// PV "B" reports a flush failure → write_loop must commit registry
/// timestamps for A and C but NOT for B (its bytes never reached
/// disk, so the registry's `last_event` would lie if it advanced).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_failed_pv_drops_only_that_pv_from_ts_updates() {
    let storage = InjectingStorage::new();
    storage.set_flush_failed(vec!["B".to_string()]);

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    for pv in ["A", "B", "C"] {
        registry
            .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }

    // Register a trigger PV ("T") that's guaranteed not to be in
    // the failed list — used purely to wake the sample-recv branch
    // so it sees `flush_period` elapsed and runs the flush.
    registry
        .register_pv("T", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();

    let counters = Arc::new(PvCounters::default());
    let cfg = fast_cfg();
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    let t_a = ts(10);
    let t_b = ts(20);
    let t_c = ts(30);
    tx.send(pv_sample("A", t_a, 1.0, &counters)).await.unwrap();
    tx.send(pv_sample("B", t_b, 2.0, &counters)).await.unwrap();
    tx.send(pv_sample("C", t_c, 3.0, &counters)).await.unwrap();

    // Wait past flush_period, then send a trigger sample on a
    // separate PV so the sample-recv branch fires the flush check
    // without disturbing A/B/C's expected timestamps.
    tokio::time::sleep(cfg.flush_period + Duration::from_millis(50)).await;
    tx.send(pv_sample("T", ts(40), 9.0, &counters))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let a_rec = registry.get_pv("A").unwrap().unwrap();
    let b_rec = registry.get_pv("B").unwrap().unwrap();
    let c_rec = registry.get_pv("C").unwrap().unwrap();

    assert_eq!(
        a_rec.last_timestamp,
        Some(t_a),
        "PV A should have its timestamp committed"
    );
    assert_eq!(
        c_rec.last_timestamp,
        Some(t_c),
        "PV C should have its timestamp committed"
    );
    assert_eq!(
        b_rec.last_timestamp, None,
        "PV B was reported as flush-failed; its timestamp must NOT be committed"
    );

    shutdown(sd_tx, join).await;
}

/// Flush hangs past `flush_timeout` → write_loop must NOT block on
/// it; subsequent appends still flow, and once the hang is released
/// the registry catches up on the next flush cycle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_hang_does_not_stall_write_loop() {
    let cfg = fast_cfg();
    let storage = InjectingStorage::new();
    // Hang long enough to outlast flush_timeout but not so long
    // that an abandoned tokio::sleep is still parked when the
    // test runtime tears down (would panic with "context was
    // found, but it is being shutdown").
    storage.set_flush_hang(cfg.flush_timeout + Duration::from_millis(200));

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();

    let counters = Arc::new(PvCounters::default());
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    let t_first = ts(100);
    tx.send(pv_sample("A", t_first, 1.0, &counters))
        .await
        .unwrap();

    // Trigger the flush by sending a second sample after
    // flush_period elapses. write_loop will attempt the flush
    // (call_count++ inside the fake's async body), see it hang
    // past flush_timeout, log, and continue.
    tokio::time::sleep(cfg.flush_period + Duration::from_millis(50)).await;
    let t_second = ts(200);
    tx.send(pv_sample("A", t_second, 2.0, &counters))
        .await
        .unwrap();

    // Poll until the flush attempt is registered (call_count++
    // happens at the start of the fake's async body, before the
    // sleep). Bounded so a regression fails fast.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while storage.flush_ingest_call_count() == 0 {
        if std::time::Instant::now() > deadline {
            panic!("write_loop never attempted a flush");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Subsequent appends still land — the hung flush task is parked
    // but write_loop's main path is alive. Wait for the timeout to
    // fire so write_loop is back on the recv branch.
    tokio::time::sleep(cfg.flush_timeout + Duration::from_millis(100)).await;
    let t_third = ts(300);
    tx.send(pv_sample("A", t_third, 3.0, &counters))
        .await
        .unwrap();
    // Poll for t_third's append rather than fixed-sleep so the
    // assertion isn't a race against scheduler jitter.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        let snap = storage.appends_snapshot();
        if snap.iter().any(|r| r.timestamp == t_third) {
            break;
        }
        if std::time::Instant::now() > deadline {
            panic!(
                "third sample never appended; only got: {:?}",
                snap.iter().map(|r| r.timestamp).collect::<Vec<_>>()
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let appends = storage.appends_snapshot();
    assert!(
        appends.iter().any(|r| r.timestamp == t_first),
        "first sample should have been appended"
    );
    assert!(
        appends.iter().any(|r| r.timestamp == t_second),
        "second sample should have been appended even while flush is hung"
    );

    // Release the hang. Repeatedly trigger flush attempts (one
    // sample per flush_period) until the registry's `last_event`
    // for PV A advances out of None — proves write_loop both
    // recovered from the hang AND committed pending ts_updates.
    storage.clear_flush_hang();
    let mut latest = 400u64;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(rec) = registry.get_pv("A").unwrap()
            && rec.last_timestamp.is_some()
        {
            break;
        }
        if std::time::Instant::now() > deadline {
            panic!(
                "registry never received a commit after flush hang cleared \
                 (sent {} kicker samples)",
                latest - 400
            );
        }
        latest += 1;
        tx.send(pv_sample("A", ts(latest), latest as f64, &counters))
            .await
            .unwrap();
        tokio::time::sleep(cfg.flush_period + Duration::from_millis(50)).await;
    }

    shutdown(sd_tx, join).await;
}

/// An append that exceeds `append_timeout` is logged as abandoned,
/// but the spawn_blocking task still completes later. With per-PV
/// serialization (mirrored in this test fake by `pv_locks`), the
/// late-success bytes land BEFORE any subsequent same-PV sample's
/// bytes — so on-disk order stays monotonic and the
/// `events_stored` counter still ticks for the late completion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn append_timeout_late_success_preserves_order_and_counter() {
    let storage = InjectingStorage::new();
    // First append for A hangs longer than append_timeout. The
    // second sample for A will block in the fake's per-PV lock
    // until the first eventually completes — same shape as
    // PlainPB's PvWriterSlot serialization.
    let cfg = fast_cfg();
    let hang_for = cfg.append_timeout + Duration::from_millis(500);
    storage.set_append_hang("A", hang_for);

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();

    let counters = Arc::new(PvCounters::default());
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    let t1 = ts(1000);
    let t2 = ts(2000);
    tx.send(pv_sample("A", t1, 1.0, &counters)).await.unwrap();
    // Send the second sample while the first one is still hung —
    // write_loop will spawn_blocking it, the task waits on the
    // per-PV lock, and the timeout fires for that one too if it
    // can't lock in time. Once the first hang clears, both land
    // in order.
    tokio::time::sleep(Duration::from_millis(50)).await;
    tx.send(pv_sample("A", t2, 2.0, &counters)).await.unwrap();

    // Wait for both appends to reach completion. Bound the wait so
    // a regression doesn't hang the test forever.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if storage
            .appends_snapshot()
            .iter()
            .filter(|r| r.pv == "A")
            .count()
            == 2
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Drop the hang so the second append can proceed if it was
    // also caught in the lock-wait timeout chain.
    storage.clear_append_hang("A");
    tokio::time::sleep(Duration::from_millis(800)).await;

    let appends: Vec<_> = storage
        .appends_snapshot()
        .into_iter()
        .filter(|r| r.pv == "A")
        .collect();
    assert!(
        appends.len() >= 2,
        "both samples for PV A should eventually complete (got {} append(s))",
        appends.len()
    );
    // Ordering check: t1's append must complete BEFORE t2's, since
    // they go through the same per-PV lock.
    let pos_t1 = appends.iter().position(|r| r.timestamp == t1).unwrap();
    let pos_t2 = appends.iter().position(|r| r.timestamp == t2).unwrap();
    assert!(
        pos_t1 < pos_t2,
        "late-completing first sample must still land before second \
         sample (got positions t1={pos_t1} t2={pos_t2})"
    );

    // Counter consistency: events_stored should be bumped for BOTH
    // appends (the first by the late-success path inside the
    // spawn_blocking task, the second by either path depending on
    // whether write_loop saw it via timeout or fast success).
    // storage_append_timeouts must be at least 1 (the first hung
    // past write_loop's view).
    assert!(
        counters.events_stored.load(Ordering::Relaxed) >= 2,
        "events_stored should count both samples (got {})",
        counters.events_stored.load(Ordering::Relaxed)
    );
    assert!(
        counters.storage_append_timeouts.load(Ordering::Relaxed) >= 1,
        "at least one append should have been observed as timed-out (got {})",
        counters.storage_append_timeouts.load(Ordering::Relaxed)
    );

    shutdown(sd_tx, join).await;
}

/// Mirror of the engine's private `shard_for_pv` so tests can
/// pre-compute which shard a PV name will hash to. Must stay in
/// sync with `crates/archiver-engine/src/channel_manager.rs`.
fn shard_for_pv_test(pv: &str, n: usize) -> usize {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    pv.hash(&mut h);
    (h.finish() % n as u64) as usize
}

/// Per-shard isolation: when one shard is wedged on a stuck append
/// and its channel fills, the dispatcher must KEEP routing for the
/// other shards. The previous `send().await` design back-pressured
/// the upstream main mpsc, starving every shard's PVs behind the
/// one stuck PV. With `try_send` the offending shard's overflow is
/// dropped (counted) and other shards keep flowing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dispatcher_isolates_slow_shard() {
    const SHARDS: usize = 2;
    let storage = InjectingStorage::new();

    // Find a "slow" PV (shard 0) and a "fast" PV (shard 1).
    let mut slow_pv = None;
    let mut fast_pv = None;
    for i in 0..256u32 {
        let name = format!("pv{i}");
        match shard_for_pv_test(&name, SHARDS) {
            0 if slow_pv.is_none() => slow_pv = Some(name),
            1 if fast_pv.is_none() => fast_pv = Some(name),
            _ => {}
        }
        if slow_pv.is_some() && fast_pv.is_some() {
            break;
        }
    }
    let slow_pv = slow_pv.expect("must find a PV hashing to shard 0");
    let fast_pv = fast_pv.expect("must find a PV hashing to shard 1");

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    for pv in [&slow_pv, &fast_pv] {
        registry
            .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }

    // Make the slow PV's append hang long enough that its shard's
    // worker can't drain its channel for the duration of the test.
    storage.set_append_hang(&slow_pv, Duration::from_secs(3));

    // Buffer must absorb the dispatcher's burst rate so the FAST
    // shard's worker has time to drain — otherwise we'd be testing
    // "buffer-too-small drops" rather than the per-shard isolation
    // invariant. Slow-shard samples will saturate this buffer too,
    // but that's fine: the slow worker is wedged anyway.
    let cfg = ShardedWritePoolConfig {
        shards: SHARDS,
        per_shard_buffer: 32,
        write_loop: fast_cfg(),
    };

    let (tx, rx) = mpsc::channel::<PvSample>(512);
    let (sd_tx, sd_rx) = watch::channel(false);
    let storage_for_pool = storage.clone();
    let registry_for_pool = registry.clone();
    let pool_join = tokio::spawn(async move {
        run_sharded_write_pool(storage_for_pool, registry_for_pool, rx, sd_rx, cfg).await
    });

    let counters = Arc::new(PvCounters::default());

    // Pump enough slow samples to wedge the slow shard far past
    // its per_shard_buffer — drops are the expected outcome here.
    for s in 0..200 {
        let _ = tx
            .send(pv_sample(&slow_pv, ts(10_000 + s), s as f64, &counters))
            .await;
    }

    // Pump the fast shard. Per-shard isolation invariant: ALL of
    // these must reach storage despite the other shard being stuck.
    for s in 0..10 {
        let _ = tx
            .send(pv_sample(&fast_pv, ts(20_000 + s), s as f64, &counters))
            .await;
    }

    // Poll until every fast sample lands.
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let count = storage
            .appends_snapshot()
            .iter()
            .filter(|r| r.pv == fast_pv)
            .count();
        if count >= 10 {
            break;
        }
        if std::time::Instant::now() > deadline {
            panic!(
                "fast shard starved by slow shard ({count}/10 samples landed) — \
                 dispatcher isolation broken"
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let _ = sd_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), pool_join).await;
}

/// Failed-PV must drop the CURRENT pending entry, not just
/// snapshot-matching ones. Bug timeline the test reproduces:
///
///   t0: ticker fires, snapshot S = {Y: t_y} taken (X not yet
///       in pending). spawn_blocking flush_ingest_writes starts;
///       fake hangs.
///   t1: a sample for X arrives → pending.report(X, t_x) →
///       pending = {Y: t_y, X: t_x}.
///   t2: hang ends; fake returns failed=[X] (simulating that
///       X had a loss-queue entry recorded between snapshot
///       and flush-return).
///   t3: owner gets failed=[X]. With the OLD policy
///       (`failed_committed` = entries that were in snapshot),
///       X is not in S, so failed_committed is empty for X →
///       pending[X] survives. The next clean flush would commit
///       X's stale ts despite the loss report.
///
/// With the conservative `pending.remove_failed(&failed)` policy,
/// X is dropped unconditionally and the registry never gets the
/// stale commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_pv_drops_post_snapshot_pending_entry() {
    let cfg = WriteLoopConfig {
        flush_period: Duration::from_millis(80),
        append_timeout: Duration::from_millis(300),
        flush_timeout: Duration::from_millis(500),
        drain_per_sample_timeout: Duration::from_millis(300),
        drain_total_budget: Duration::from_secs(2),
        shutdown_flush_timeout: Duration::from_millis(500),
    };

    let storage = InjectingStorage::new();
    // Hang the flush enough that we can inject a post-snapshot
    // append for X before flush returns.
    storage.set_flush_hang(Duration::from_millis(250));
    // Every flush returns failed=["X"] — simulates a loss event
    // for X that was queued at some point.
    storage.set_flush_failed(vec!["X".to_string()]);

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    for pv in ["X", "Y"] {
        registry
            .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }

    let counters = Arc::new(PvCounters::default());
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    // Step 1: pre-populate pending with Y so the ticker has
    // something to snapshot. Wait for the ticker to fire and
    // for the spawn_blocking to enter its hang.
    let t_y = ts(100);
    tx.send(pv_sample("Y", t_y, 1.0, &counters)).await.unwrap();
    tokio::time::sleep(cfg.flush_period + Duration::from_millis(40)).await;
    assert!(
        storage.flush_ingest_call_count() >= 1,
        "ticker flush should have started before we inject X"
    );

    // Step 2: inject the post-snapshot append for X. By this
    // point the snapshot was already taken (without X) and the
    // flush is mid-hang.
    let t_x = ts(200);
    tx.send(pv_sample("X", t_x, 9.0, &counters)).await.unwrap();
    // Give the shard worker time to spawn_blocking + report.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Step 3: wait for the hang to end and the owner to apply
    // the failed=[X] result.
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Step 4: clear flush_failed so subsequent flushes don't
    // keep flagging X. If the conservative drop is wrong, the
    // next clean flush will commit X = t_x (from the leftover
    // pending entry).
    storage.set_flush_failed(Vec::new());

    // Trigger more ticker cycles so any leftover pending entry
    // would have a chance to commit.
    for _ in 0..6 {
        tokio::time::sleep(cfg.flush_period + Duration::from_millis(20)).await;
    }

    // Verify the final state.
    let x_rec = registry.get_pv("X").unwrap().unwrap();
    let y_rec = registry.get_pv("Y").unwrap().unwrap();
    assert_eq!(
        x_rec.last_timestamp, None,
        "X's post-snapshot pending entry must be conservatively \
         dropped — bytes were classified as lost via the loss \
         queue, so the registry must NOT commit a stale t_x"
    );
    assert_eq!(
        y_rec.last_timestamp,
        Some(t_y),
        "Y was in the snapshot and not in failed; it must commit"
    );

    shutdown(sd_tx, join).await;
}

/// W1 regression: a flush **timeout** must NOT consume the storage
/// loss queue, and the queued loss must still drop the PV from the
/// registry commit on the next clean flush — never over-commit.
///
/// Bug this closes: the loss-queue drain used to live inside
/// `flush_ingest_writes`, which the owner runs in a `spawn_blocking`
/// task it abandons on timeout. The abandoned task kept running,
/// drained the queue late, and its lost-PV result was discarded — so
/// the owner never learned the PV lost bytes, and the next clean
/// flush committed a stale `last_event`. The fix moves the drain to
/// `take_loss_markers`, which the owner calls ONLY on observed
/// success, atomically with applying the drop.
///
/// Timeline:
///   t0: Y reported; ticker snapshots {Y}; flush starts, hangs past
///       flush_timeout.
///   t1: P injected (after snapshot → survives the timeout's
///       conservative `remove_committed(&snapshot)`) and a loss
///       marker for P is queued (its bytes were lost).
///   t2: owner times out. It must NOT drain the loss queue
///       (`take_loss_calls == 0`), so the P marker survives.
///   t3: hang cleared; next clean flush drains the marker via
///       `take_loss_markers`, reports P failed, drops pending[P].
/// Result: P never commits; Y commits normally.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flush_timeout_does_not_consume_loss_markers_then_no_overcommit() {
    let cfg = WriteLoopConfig {
        flush_period: Duration::from_millis(80),
        append_timeout: Duration::from_millis(300),
        flush_timeout: Duration::from_millis(200),
        drain_per_sample_timeout: Duration::from_millis(300),
        drain_total_budget: Duration::from_secs(2),
        shutdown_flush_timeout: Duration::from_millis(500),
    };

    let storage = InjectingStorage::new();
    // Hang the first flush past flush_timeout so the owner abandons
    // it. Long enough to outlive flush_timeout, short enough that the
    // abandoned tokio::sleep isn't still parked at runtime teardown.
    storage.set_flush_hang(cfg.flush_timeout + Duration::from_millis(200));

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    for pv in ["P", "Y"] {
        registry
            .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }

    let counters = Arc::new(PvCounters::default());
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    // Step 1: report Y, then wait for the ticker to snapshot {Y} and
    // enter its hang.
    let t_y = ts(100);
    tx.send(pv_sample("Y", t_y, 1.0, &counters)).await.unwrap();
    tokio::time::sleep(cfg.flush_period + Duration::from_millis(40)).await;
    assert!(
        storage.flush_ingest_call_count() >= 1,
        "ticker flush should have started before we inject P"
    );

    // Step 2: inject P AFTER the snapshot (so the timeout branch's
    // remove_committed(&snapshot) can't drop it), and queue a loss
    // marker for P's bytes.
    let t_p = ts(200);
    tx.send(pv_sample("P", t_p, 9.0, &counters)).await.unwrap();
    storage.push_loss("P");
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Step 3: let the flush time out, then assert the owner did NOT
    // touch the loss queue on the timeout path. (take_loss_markers
    // is only ever called on observed success — there has been none
    // yet, so the count must still be zero.)
    tokio::time::sleep(cfg.flush_timeout + Duration::from_millis(60)).await;
    assert_eq!(
        storage.take_loss_call_count(),
        0,
        "a flush timeout must NOT drain the loss queue; markers must \
         re-surface on the next clean flush instead of being silently \
         consumed by the abandoned flush task"
    );

    // Step 4: clear the hang so subsequent flushes succeed and the
    // owner drains the still-queued P marker. Re-report Y at a newer
    // ts: Y was in the timed-out snapshot, so the owner's conservative
    // timeout policy (`remove_committed(&snapshot)`) already dropped
    // it — re-reporting gives the contrast PV a clean entry to commit.
    storage.clear_flush_hang();
    let t_y2 = ts(250);
    tx.send(pv_sample("Y", t_y2, 1.0, &counters)).await.unwrap();
    for _ in 0..6 {
        tokio::time::sleep(cfg.flush_period + Duration::from_millis(20)).await;
    }

    assert!(
        storage.take_loss_call_count() >= 1,
        "owner must drain the loss queue on a clean flush"
    );

    let p_rec = registry.get_pv("P").unwrap().unwrap();
    let y_rec = registry.get_pv("Y").unwrap().unwrap();
    assert_eq!(
        p_rec.last_timestamp, None,
        "P's bytes were lost (loss marker); its post-snapshot pending \
         entry must be dropped on the clean flush — the registry must \
         NOT commit a stale t_p"
    );
    assert_eq!(
        y_rec.last_timestamp,
        Some(t_y2),
        "Y has no loss marker; its re-reported ts must commit normally"
    );

    shutdown(sd_tx, join).await;
}

/// Round 8 regression: shutdown's final flush must not be
/// short-circuited by a still-running ticker flush. A previous
/// design held `flush_in_flight` set across the shutdown
/// boundary; final `run_flush_and_commit` checked the flag and
/// returned without flushing — the snapshot's pending entries
/// never reached the registry.
///
/// Test: trigger a ticker flush that hangs slightly past the
/// flush_timeout but well short of `drain_total_budget`. While
/// it's still in flight, send a sample and trigger shutdown.
/// The final flush should wait for the in-flight flush to
/// complete (within budget), then commit the new sample's
/// timestamp to the registry.
/// Shutdown ordering: the final flush + commit must cover every
/// sample the shard drain appends, however long the drain takes
/// within `drain_total_budget`. Before, the owner's final flush ran
/// ~200 ms after the shutdown signal while the shard was still
/// draining, so the tail of the drain was appended but its
/// timestamps were never committed to the registry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_final_flush_runs_after_shard_drain() {
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    let counters = Arc::new(PvCounters::default());
    let n = 30u64;
    let pvs: Vec<String> = (0..n).map(|i| format!("PV:Drain{i}")).collect();
    for pv in &pvs {
        registry
            .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        // 30 × 30 ms ≈ 900 ms of sequential drain — far past the
        // owner's 200 ms grace, well inside fast_cfg's 2 s budget.
        storage.set_append_hang(pv, Duration::from_millis(30));
    }
    let cfg = fast_cfg();
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg);

    for (i, pv) in pvs.iter().enumerate() {
        tx.send(pv_sample(pv, ts(i as u64), 1.0, &counters))
            .await
            .unwrap();
    }
    sd_tx.send(true).unwrap();
    join.await.unwrap();

    let uncommitted: Vec<&String> = pvs
        .iter()
        .filter(|pv| {
            registry
                .get_pv(pv)
                .unwrap()
                .unwrap()
                .last_timestamp
                .is_none()
        })
        .collect();
    assert!(
        uncommitted.is_empty(),
        "every drained sample must be committed by the final flush; \
         uncommitted: {uncommitted:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_final_flush_waits_for_in_flight_to_clear() {
    // Tighter timing for a fast test, but still within fast_cfg
    // shape: long-enough hang to outlive flush_timeout, short-
    // enough that grace budget can absorb it.
    let cfg = WriteLoopConfig {
        flush_period: Duration::from_millis(80),
        append_timeout: Duration::from_millis(300),
        flush_timeout: Duration::from_millis(150),
        drain_per_sample_timeout: Duration::from_millis(300),
        drain_total_budget: Duration::from_secs(2),
        shutdown_flush_timeout: Duration::from_millis(500),
    };

    let storage = InjectingStorage::new();
    // Hang past flush_timeout so the first ticker flush enters
    // "wedged" state from write_loop's perspective. Hang clears
    // well before drain_total_budget so final flush can proceed.
    storage.set_flush_hang(cfg.flush_timeout + Duration::from_millis(300));

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();

    let counters = Arc::new(PvCounters::default());
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    // Send the first sample and wait long enough for the ticker
    // to fire AND the flush to be mid-hang.
    let t1 = ts(100);
    tx.send(pv_sample("A", t1, 1.0, &counters)).await.unwrap();
    tokio::time::sleep(cfg.flush_period + Duration::from_millis(50)).await;
    assert!(
        storage.flush_ingest_call_count() >= 1,
        "first flush should have started before we trigger shutdown"
    );

    // Send a second sample — its report should land in pending
    // (coalesced) regardless of the in-flight flush.
    let t2 = ts(200);
    tx.send(pv_sample("A", t2, 2.0, &counters)).await.unwrap();
    // Give the shard worker a moment to spawn_blocking + report.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Trigger shutdown. The flush owner's phase 2 should:
    //  1. Sleep min_grace (200ms) for late-success reports.
    //  2. Poll flush_in_flight until cleared (the hang ends ~450ms
    //     in; we're around 350ms now so it clears soon).
    //  3. Run the final run_flush_and_commit, which now sees a
    //     fresh snapshot containing t2 and commits it.
    storage.clear_flush_hang(); // ensure subsequent flushes are fast
    let _ = sd_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), join).await;

    // Registry should have t2 (or a later sample) committed.
    let rec = registry.get_pv("A").unwrap().unwrap();
    assert!(
        rec.last_timestamp.is_some(),
        "final flush must commit pending despite an in-flight flush \
         at shutdown; registry got None"
    );
    let committed = rec.last_timestamp.unwrap();
    assert!(
        committed >= t1,
        "registry timestamp regressed: {committed:?} < t1={t1:?}"
    );
}

/// Conservative high-water on storage error: even when storage's
/// `append_event_with_meta` returns Err for ts=100, a subsequent
/// older sample (ts=90) for the same PV must be rejected by the
/// shard's ordering check. The previous code only bumped last_ts
/// on Ok and timeout — leaving error/panic windows where an older
/// sample could slip past and (under future partial-success-with-
/// error storage) end up out of order on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_error_bumps_last_ts_for_ordering() {
    let cfg = fast_cfg();
    let storage = InjectingStorage::new();
    storage.set_append_error("A", "simulated I/O failure");

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();

    let counters = Arc::new(PvCounters::default());
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    // ts=100 — storage returns Err. Shard's hot path must STILL
    // bump last_ts to 100 so subsequent older samples drop.
    let t_high = ts(1000);
    tx.send(pv_sample("A", t_high, 1.0, &counters))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // ts=90 — older. Must be dropped.
    let t_low = ts(900);
    tx.send(pv_sample("A", t_low, 9.0, &counters))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // The errored append is a lost sample; it must be visible on the
    // PV's own counters, not only in the error log.
    assert_eq!(
        counters.storage_write_errors.load(Ordering::Relaxed),
        1,
        "storage append error must increment storage_write_errors"
    );
    // The older sample must have been dropped at the shard's
    // ordering check, not reached storage.
    assert!(
        counters.timestamp_drops.load(Ordering::Relaxed) >= 1,
        "older sample after errored newer must increment timestamp_drops; \
         got {}",
        counters.timestamp_drops.load(Ordering::Relaxed)
    );
    let appends_for_a: Vec<_> = storage
        .appends_snapshot()
        .into_iter()
        .filter(|r| r.pv == "A")
        .collect();
    assert!(
        appends_for_a.iter().all(|r| r.timestamp != t_low),
        "older sample must not reach storage; got: {appends_for_a:?}"
    );

    // Clear the error and send a NEWER sample — it should land.
    storage.clear_append_error("A");
    let t_newer = ts(1100);
    tx.send(pv_sample("A", t_newer, 11.0, &counters))
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        let snap = storage.appends_snapshot();
        if snap.iter().any(|r| r.pv == "A" && r.timestamp == t_newer) {
            break;
        }
        if std::time::Instant::now() > deadline {
            panic!("post-error newer sample never landed: {snap:?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    shutdown(sd_tx, join).await;
}

/// Silent-PV under burst: a successful append for PV X must reach
/// the registry's `last_event` even when the flush owner is busy
/// in a long-running flush at exactly the moment X's report
/// arrives — and X then goes silent. The previous mpsc-channel
/// design dropped reports under saturation; the coalescing
/// PendingReports map must not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_pv_after_long_flush_still_commits() {
    let cfg = fast_cfg();
    let storage = InjectingStorage::new();
    // First flush attempt hangs through most of the test (longer
    // than flush_timeout, but bounded by test duration). During
    // the hang, all incoming reports MUST still coalesce into the
    // pending map.
    storage.set_flush_hang(cfg.flush_timeout + Duration::from_millis(400));

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    for i in 0..50 {
        let name = format!("burst{i}");
        registry
            .register_pv(&name, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }
    registry
        .register_pv(
            "late_silent",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();

    let counters = Arc::new(PvCounters::default());
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    // Trigger the first flush by getting some PV's report into
    // the pending map before the ticker fires.
    tx.send(pv_sample("burst0", ts(50), 0.0, &counters))
        .await
        .unwrap();
    tokio::time::sleep(cfg.flush_period + Duration::from_millis(50)).await;
    // The flush ticker fires here; flush hangs. Now pump 50 more
    // distinct-PV reports during the hang. With the old mpsc
    // design these would queue up and try_send drops would start;
    // with the coalescing pending map, every report lands.
    for i in 1..50 {
        let name = format!("burst{i}");
        tx.send(pv_sample(&name, ts(100 + i as u64), i as f64, &counters))
            .await
            .unwrap();
    }
    // The crucial sample: a PV that reports ONCE during the hang
    // and then goes silent. The old design could drop this and
    // the registry would never advance for `late_silent`.
    let t_late = ts(999);
    tx.send(pv_sample("late_silent", t_late, 99.0, &counters))
        .await
        .unwrap();

    // Release the hang and wait for the next flush cycle to commit.
    storage.clear_flush_hang();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let rec = registry.get_pv("late_silent").unwrap().unwrap();
        if rec.last_timestamp == Some(t_late) {
            break;
        }
        if std::time::Instant::now() > deadline {
            panic!(
                "late_silent never committed despite a single successful \
                 append during a flush hang — coalescing PendingReports \
                 should have preserved it (got {:?})",
                rec.last_timestamp
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    shutdown(sd_tx, join).await;
}

/// Append-timeout ordering invariant: after write_loop times out
/// on a sample whose spawn_blocking task is still parked, an
/// OLDER-timestamp sample for the same PV must NOT be accepted —
/// the late-running task will eventually write the timed-out ts
/// to disk, and a subsequent older sample would land AFTER it on
/// disk via the per-PV slot mutex, breaking the monotonic-on-disk
/// invariant. The fix bumps the shard-local `last_ts` even on
/// timeout so the ordering check rejects the older sample.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn append_timeout_rejects_older_subsequent_sample() {
    let cfg = fast_cfg();
    let storage = InjectingStorage::new();
    // Hang the first append past the shard's append_timeout but
    // not so long it survives test teardown.
    storage.set_append_hang("A", cfg.append_timeout + Duration::from_millis(400));

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();

    let counters = Arc::new(PvCounters::default());
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    // Ts choreography:
    //   t1 = ts(1000)  — starts the hang, write_loop times out.
    //   t_old = ts(900) — older than t1; arrives AFTER timeout.
    let t1 = ts(1000);
    let t_old = ts(900);
    tx.send(pv_sample("A", t1, 1.0, &counters)).await.unwrap();
    // Wait long enough for the shard's append_timeout to fire.
    tokio::time::sleep(cfg.append_timeout + Duration::from_millis(50)).await;
    // Now send the older sample. The shard's last_ts should have
    // been bumped to t1 by the timeout branch, so this must drop.
    tx.send(pv_sample("A", t_old, 9.0, &counters))
        .await
        .unwrap();
    // Let the older sample reach the shard.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Wait for the hang to release so any late-success commits
    // can land before we assert.
    storage.clear_append_hang("A");
    tokio::time::sleep(Duration::from_millis(500)).await;

    // The older sample must have been dropped by the shard's
    // ordering check — counted on `timestamp_drops`.
    assert!(
        counters.timestamp_drops.load(Ordering::Relaxed) >= 1,
        "older sample after timeout must increment timestamp_drops, \
         got {}",
        counters.timestamp_drops.load(Ordering::Relaxed)
    );

    // The fake's per-PV mutex serializes appends; whichever order
    // the appends LANDED, the older one must NOT be present (it
    // was dropped before reaching storage).
    let appends_for_a: Vec<_> = storage
        .appends_snapshot()
        .into_iter()
        .filter(|r| r.pv == "A")
        .collect();
    assert!(
        appends_for_a.iter().all(|r| r.timestamp != t_old),
        "older sample must NEVER reach storage; got: {appends_for_a:?}"
    );

    shutdown(sd_tx, join).await;
}

/// Cross-shard flush attribution: with the global flush owner
/// design, a flush that fails on PV B (owned by shard 1 in the
/// dispatcher's hash) must NOT cause shard 0 to commit the
/// stale `last_event` for B and must NOT silently lose B's
/// commit ability when the writer is evicted by the shared
/// flush. This regression test stages exactly that: PV B is
/// preconfigured as `flush_failed`, and the test asserts that
/// after a flush cycle, B's registry timestamp is None (failed
/// → drop ts_updates) while A's is committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sharded_flush_failure_attributed_correctly() {
    const SHARDS: usize = 4;
    let storage = InjectingStorage::new();
    storage.set_flush_failed(vec!["pv_B".to_string()]);

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    for pv in ["pv_A", "pv_B", "pv_C", "pv_T"] {
        registry
            .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }

    let cfg = ShardedWritePoolConfig {
        shards: SHARDS,
        per_shard_buffer: 32,
        write_loop: fast_cfg(),
    };

    let (tx, rx) = mpsc::channel::<PvSample>(256);
    let (sd_tx, sd_rx) = watch::channel(false);
    let storage_for_pool = storage.clone();
    let registry_for_pool = registry.clone();
    let pool_join = tokio::spawn(async move {
        run_sharded_write_pool(storage_for_pool, registry_for_pool, rx, sd_rx, cfg).await
    });

    let counters = Arc::new(PvCounters::default());
    let t_a = ts(10);
    let t_b = ts(20);
    let t_c = ts(30);
    tx.send(pv_sample("pv_A", t_a, 1.0, &counters))
        .await
        .unwrap();
    tx.send(pv_sample("pv_B", t_b, 2.0, &counters))
        .await
        .unwrap();
    tx.send(pv_sample("pv_C", t_c, 3.0, &counters))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    // Trigger the ticker by sleeping past flush_period.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let a = registry.get_pv("pv_A").unwrap().unwrap();
    let b = registry.get_pv("pv_B").unwrap().unwrap();
    let c = registry.get_pv("pv_C").unwrap().unwrap();

    assert_eq!(
        a.last_timestamp,
        Some(t_a),
        "pv_A flushed cleanly; the global flush owner should commit"
    );
    assert_eq!(
        c.last_timestamp,
        Some(t_c),
        "pv_C flushed cleanly; the global flush owner should commit"
    );
    assert_eq!(
        b.last_timestamp, None,
        "pv_B was reported as flush-failed by the storage; the global \
         flush owner must drop its ts_updates entry regardless of which \
         shard owns B in the dispatcher's hash"
    );

    let _ = sd_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), pool_join).await;
}

/// Sharded pool: many PVs across shards = 4 should ALL get their
/// samples appended and timestamps committed. Verifies that the
/// dispatcher routes correctly (no PV's samples get lost) and that
/// per-PV ordering survives the hash routing (samples for a given
/// PV always land in the same shard).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sharded_pool_routes_all_pvs_correctly() {
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());

    const N_PVS: usize = 32;
    const SAMPLES_PER_PV: usize = 5;
    let pv_names: Vec<String> = (0..N_PVS).map(|i| format!("pv{i}")).collect();
    for name in &pv_names {
        registry
            .register_pv(name, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }

    let cfg = ShardedWritePoolConfig {
        shards: 4,
        per_shard_buffer: 64,
        write_loop: fast_cfg(),
    };

    let (tx, rx) = mpsc::channel::<PvSample>(256);
    let (sd_tx, sd_rx) = watch::channel(false);
    let storage_for_pool = storage.clone();
    let registry_for_pool = registry.clone();
    let join = tokio::spawn(async move {
        run_sharded_write_pool(storage_for_pool, registry_for_pool, rx, sd_rx, cfg).await
    });

    // One PvCounters per PV: counters belong to one archiving task,
    // and the shard's ordering high-water lives in them.
    let counters: Vec<Arc<PvCounters>> = (0..N_PVS)
        .map(|_| Arc::new(PvCounters::default()))
        .collect();
    // Send 5 samples per PV with strictly increasing timestamps.
    for s in 0..SAMPLES_PER_PV {
        for (i, name) in pv_names.iter().enumerate() {
            let t = ts(10_000 + (i as u64) * 100 + s as u64);
            tx.send(pv_sample(name, t, s as f64, &counters[i]))
                .await
                .unwrap();
        }
    }

    // Poll until every PV's last sample reaches the registry.
    let expected_last: HashMap<&String, SystemTime> = pv_names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            (
                name,
                ts(10_000 + (i as u64) * 100 + (SAMPLES_PER_PV - 1) as u64),
            )
        })
        .collect();
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    loop {
        let mut all_committed = true;
        for (name, expected) in &expected_last {
            let rec = registry.get_pv(name).unwrap().unwrap();
            if rec.last_timestamp != Some(*expected) {
                all_committed = false;
                break;
            }
        }
        if all_committed {
            break;
        }
        if std::time::Instant::now() > deadline {
            // Diagnostic: which PVs lag?
            let lagging: Vec<String> = expected_last
                .iter()
                .filter_map(|(name, expected)| {
                    let rec = registry.get_pv(name).unwrap().unwrap();
                    if rec.last_timestamp != Some(*expected) {
                        Some(format!(
                            "{}: have={:?} want={:?}",
                            name, rec.last_timestamp, expected
                        ))
                    } else {
                        None
                    }
                })
                .collect();
            panic!(
                "sharded pool didn't commit all PVs in time. Lagging:\n{}",
                lagging.join("\n")
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Append-side check: total appends == N_PVS * SAMPLES_PER_PV
    // (every sample reached storage; nothing was dropped en route
    // through the dispatcher or shard channels).
    let appends = storage.appends_snapshot();
    assert_eq!(
        appends.len(),
        N_PVS * SAMPLES_PER_PV,
        "expected {} total appends, got {}",
        N_PVS * SAMPLES_PER_PV,
        appends.len()
    );

    // Per-PV ordering: samples for any single PV must appear in
    // strictly increasing-timestamp order in the storage append
    // log (consistent-hash routing keeps a PV pinned to one shard,
    // and the per-PV mutex inside the fake matches PlainPB's
    // ordering guarantee).
    for name in &pv_names {
        let pv_appends: Vec<_> = appends
            .iter()
            .filter(|r| &r.pv == name)
            .map(|r| r.timestamp)
            .collect();
        assert_eq!(
            pv_appends.len(),
            SAMPLES_PER_PV,
            "PV {name} should have {SAMPLES_PER_PV} appends"
        );
        for w in pv_appends.windows(2) {
            assert!(
                w[0] < w[1],
                "PV {name} appends out of order: {:?} >= {:?}",
                w[0],
                w[1]
            );
        }
    }

    let _ = sd_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), join).await;
}

/// Deferred PVs (writer slot busy) must STAY in `ts_updates` for
/// the next cycle — their bytes are still buffered, not lost. The
/// older "lump deferred with failed" behavior permanently lost the
/// registry timestamp for any PV that went briefly busy and then
/// silent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_pv_keeps_pending_for_next_cycle() {
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    for pv in ["A", "B", "T"] {
        registry
            .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }

    // Cycle 1: B is "deferred" (busy slot). A flushes cleanly.
    storage.set_flush_deferred(vec!["B".to_string()]);

    let counters = Arc::new(PvCounters::default());
    let cfg = fast_cfg();
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    let t_a = ts(10);
    let t_b = ts(20);
    tx.send(pv_sample("A", t_a, 1.0, &counters)).await.unwrap();
    tx.send(pv_sample("B", t_b, 2.0, &counters)).await.unwrap();

    // Wait for the first ticker-driven flush.
    tokio::time::sleep(cfg.flush_period * 2 + Duration::from_millis(100)).await;

    // A should be committed; B should NOT be (it was deferred).
    let a1 = registry.get_pv("A").unwrap().unwrap();
    let b1 = registry.get_pv("B").unwrap().unwrap();
    assert_eq!(a1.last_timestamp, Some(t_a), "A flushed cleanly");
    assert_eq!(
        b1.last_timestamp, None,
        "B was deferred this cycle; must not be committed yet"
    );

    // Cycle 2: B is no longer deferred. Send a trigger so flush
    // re-runs and B's pending entry should now commit.
    storage.set_flush_deferred(Vec::new());
    tokio::time::sleep(cfg.flush_period + Duration::from_millis(50)).await;

    // Poll for B to be committed (with the value from cycle 1, not
    // a new cycle-2 sample — that's the whole point).
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let b = registry.get_pv("B").unwrap().unwrap();
        if b.last_timestamp == Some(t_b) {
            break;
        }
        if std::time::Instant::now() > deadline {
            panic!(
                "B's deferred timestamp never committed on the next cycle (got {:?})",
                b.last_timestamp
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    shutdown(sd_tx, join).await;
}

/// On flush timeout, write_loop must conservatively DROP all
/// pending ts_updates (we don't know which PVs reached disk; the
/// abandoned task may still fail late and remove a writer from the
/// cache, making the next "clean" flush wrongly commit a stale
/// timestamp). Future samples rebuild ts_updates and the next clean
/// flush catches the registry up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_timeout_conservatively_drops_ts_updates() {
    let cfg = fast_cfg();
    let storage = InjectingStorage::new();
    storage.set_flush_hang(cfg.flush_timeout + Duration::from_millis(300));

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();

    let counters = Arc::new(PvCounters::default());
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    // Send a sample. A's ts_updates entry will be in flight when
    // the ticker fires.
    let t1 = ts(100);
    tx.send(pv_sample("A", t1, 1.0, &counters)).await.unwrap();

    // Wait for the timeout to fire AND the in-flight task to
    // finish naturally (so subsequent flushes can run).
    tokio::time::sleep(cfg.flush_timeout * 3 + Duration::from_millis(400)).await;

    // Release any further hangs and clear the flag so the next
    // ticker can flush cleanly.
    storage.clear_flush_hang();

    // The OLD t1 must NOT be in the registry — it was conservatively
    // dropped on timeout (the bytes may or may not be on disk; we
    // refuse to claim).
    let a_after_timeout = registry.get_pv("A").unwrap().unwrap();
    assert_eq!(
        a_after_timeout.last_timestamp, None,
        "PV A's pre-timeout sample should NOT be committed (conservative drop on timeout)"
    );

    // A new sample is appended and commits cleanly.
    let t2 = ts(200);
    tx.send(pv_sample("A", t2, 2.0, &counters)).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let a = registry.get_pv("A").unwrap().unwrap();
        if a.last_timestamp == Some(t2) {
            break;
        }
        if std::time::Instant::now() > deadline {
            panic!(
                "post-timeout sample never committed (got {:?})",
                a.last_timestamp
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    shutdown(sd_tx, join).await;
}

/// Periodic flush must fire from the ticker even when no further
/// samples arrive — without this, a PV that goes silent (IOC down,
/// scan period missed) keeps its buffered bytes hostage in the
/// BufWriter until shutdown. Send one sample, then go quiet, and
/// expect the registry to advance on its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ticker_flush_fires_without_sample_arrival() {
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();

    let counters = Arc::new(PvCounters::default());
    let cfg = fast_cfg();
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    let t = ts(700);
    tx.send(pv_sample("A", t, 1.0, &counters)).await.unwrap();
    // No more samples. The old write_loop would never flush.

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(rec) = registry.get_pv("A").unwrap()
            && rec.last_timestamp == Some(t)
        {
            break;
        }
        if std::time::Instant::now() > deadline {
            panic!(
                "ticker never committed PV A's timestamp despite no further samples \
                 (flush_period={:?})",
                cfg.flush_period
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        storage.flush_ingest_call_count() >= 1,
        "ticker branch must have invoked flush_ingest_writes at least once"
    );

    shutdown(sd_tx, join).await;
}

/// `flush_ingest_writes` returning Ok([]) (every PV flushed cleanly)
/// must clear `ts_updates` and persist every pending timestamp —
/// guards the success path so the failure tests above can isolate
/// the failure-only deltas.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clean_flush_persists_all_timestamps() {
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    for pv in ["A", "B", "T"] {
        registry
            .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }
    let counters = Arc::new(PvCounters::default());
    let cfg = fast_cfg();
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());

    let ta = ts(500);
    let tb = ts(600);
    tx.send(pv_sample("A", ta, 1.0, &counters)).await.unwrap();
    tx.send(pv_sample("B", tb, 2.0, &counters)).await.unwrap();

    // Trigger flush via a separate-PV trigger sample after
    // flush_period elapses.
    tokio::time::sleep(cfg.flush_period + Duration::from_millis(50)).await;
    tx.send(pv_sample("T", ts(700), 9.0, &counters))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let a = registry.get_pv("A").unwrap().unwrap();
    let b = registry.get_pv("B").unwrap().unwrap();
    assert_eq!(a.last_timestamp, Some(ta));
    assert_eq!(b.last_timestamp, Some(tb));

    shutdown(sd_tx, join).await;
}

/// `PvSample.dbr_type` is the registry type captured once per
/// archiving task, so a differing type can only arrive from a NEW
/// task: changeTypeForPV + resume, or deletePV + re-archive with a
/// new native type. The shard's first-seen map treated exactly that
/// as a type change and dropped every later sample for the rest of
/// the process while the PV stayed Active.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn type_gate_accepts_new_registry_type_from_a_new_task() {
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), fast_cfg());

    let gen1 = Arc::new(PvCounters::default());
    tx.send(pv_sample("A", ts(100), 1.0, &gen1)).await.unwrap();

    // changeTypeForPV flipped the registry to Int; the resumed task
    // carries the new type and matching values.
    let gen2 = Arc::new(PvCounters::default());
    tx.send(PvSample::new(
        "A".to_string(),
        ArchDbType::ScalarInt,
        ArchiverSample::new(ts(200), ArchiverValue::ScalarInt(2)),
        Some(1),
        Some(gen2.clone()),
    ))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let a: Vec<_> = storage
        .appends_snapshot()
        .into_iter()
        .filter(|r| r.pv == "A")
        .collect();
    assert_eq!(a.len(), 2, "both generations must reach storage: {a:?}");
    assert_eq!(
        gen2.type_change_drops.load(Ordering::Relaxed),
        0,
        "a new task's registry type is not a type change"
    );
    shutdown(sd_tx, join).await;
}

/// The real type-change signal is the value the IOC now sends
/// disagreeing with the archived type — the exact pair the PB codec
/// refuses. That must be dropped at the shard with the observed type
/// recorded, not surface as a storage write error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn type_gate_drops_value_that_disagrees_with_registry_type() {
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), fast_cfg());

    let counters = Arc::new(PvCounters::default());
    tx.send(pv_sample("A", ts(100), 1.0, &counters))
        .await
        .unwrap();
    tx.send(PvSample::new(
        "A".to_string(),
        ArchDbType::ScalarDouble,
        ArchiverSample::new(ts(200), ArchiverValue::ScalarInt(7)),
        Some(1),
        Some(counters.clone()),
    ))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let a: Vec<_> = storage
        .appends_snapshot()
        .into_iter()
        .filter(|r| r.pv == "A")
        .collect();
    assert_eq!(a.len(), 1, "mismatched value must not reach storage: {a:?}");
    assert_eq!(counters.type_change_drops.load(Ordering::Relaxed), 1);
    assert_eq!(
        counters.latest_observed_dbr.load(Ordering::Relaxed),
        ArchDbType::ScalarInt as i32,
        "latest_observed_dbr must name the type the IOC now sends"
    );
    assert_eq!(counters.storage_write_errors.load(Ordering::Relaxed), 0);
    shutdown(sd_tx, join).await;
}

/// Ordering state belongs to the archiving task. After deletePV +
/// re-archive the new task must not inherit the dead task's last
/// timestamp and drop its (legitimately older) first samples.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordering_state_dies_with_the_archiving_task() {
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), fast_cfg());

    let gen1 = Arc::new(PvCounters::default());
    tx.send(pv_sample("A", ts(1000), 1.0, &gen1)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Same task: an older sample is still an ordering drop.
    tx.send(pv_sample("A", ts(900), 9.0, &gen1)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(gen1.timestamp_drops.load(Ordering::Relaxed), 1);

    // New task (deletePV + re-archive): older than gen1's last, must be stored.
    let gen2 = Arc::new(PvCounters::default());
    tx.send(pv_sample("A", ts(900), 2.0, &gen2)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let a: Vec<_> = storage
        .appends_snapshot()
        .into_iter()
        .filter(|r| r.pv == "A")
        .map(|r| r.timestamp)
        .collect();
    assert_eq!(a, vec![ts(1000), ts(900)], "appends: {a:?}");
    assert_eq!(gen2.timestamp_drops.load(Ordering::Relaxed), 0);
    shutdown(sd_tx, join).await;
}

/// A ticker flush still in flight when shutdown arrives gets its own
/// wait window (`shutdown_flush_timeout`), not whatever the shard
/// drain left of `drain_total_budget`. With the drain budget spent
/// the final flush was skipped and the tail never committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_waits_for_in_flight_flush_beyond_drain_budget() {
    let cfg = WriteLoopConfig {
        flush_period: Duration::from_millis(100),
        append_timeout: Duration::from_millis(300),
        flush_timeout: Duration::from_millis(200),
        drain_per_sample_timeout: Duration::from_millis(300),
        drain_total_budget: Duration::from_millis(250),
        shutdown_flush_timeout: Duration::from_secs(3),
    };
    let storage = InjectingStorage::new();
    // Every flush outlives flush_timeout, so the ticker flush started
    // by the first sample is still in flight when shutdown arrives.
    storage.set_flush_hang(Duration::from_millis(900));

    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    let counters = Arc::new(PvCounters::default());
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg);

    tx.send(pv_sample("A", ts(100), 1.0, &counters))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    tx.send(pv_sample("A", ts(200), 2.0, &counters))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    shutdown(sd_tx, join).await;

    let rec = registry.get_pv("A").unwrap().unwrap();
    assert_eq!(
        rec.last_timestamp,
        Some(ts(200)),
        "final flush must run once the in-flight flush finishes"
    );
}

/// A flush-time loss is charged to the PV that lost bytes and to no
/// other, once per loss: the storage reports B failed on every
/// flush, but B has pending bytes only in the first cycle.
#[tokio::test]
async fn flush_failed_pv_charges_only_its_flush_losses_counter() {
    let storage = InjectingStorage::new();
    storage.set_flush_failed(vec!["B".to_string()]);
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    for pv in ["A", "B", "C", "T"] {
        registry
            .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }
    let a = Arc::new(PvCounters::default());
    let b = Arc::new(PvCounters::default());
    let c = Arc::new(PvCounters::default());
    let t = Arc::new(PvCounters::default());
    let cfg = fast_cfg();
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());
    tx.send(pv_sample("A", ts(10), 1.0, &a)).await.unwrap();
    tx.send(pv_sample("B", ts(20), 2.0, &b)).await.unwrap();
    tx.send(pv_sample("C", ts(30), 3.0, &c)).await.unwrap();
    for i in 0..2u64 {
        tokio::time::sleep(cfg.flush_period + Duration::from_millis(50)).await;
        tx.send(pv_sample("T", ts(40 + i), 9.0, &t)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(
        b.flush_losses.load(Ordering::Relaxed),
        1,
        "B lost bytes in one flush"
    );
    assert_eq!(a.flush_losses.load(Ordering::Relaxed), 0);
    assert_eq!(c.flush_losses.load(Ordering::Relaxed), 0);
    assert_eq!(
        b.events_stored.load(Ordering::Relaxed),
        1,
        "the append succeeded; flush_losses is the only trace of the loss"
    );
    shutdown(sd_tx, join).await;
}

/// A dirty-writer eviction reaches the flush owner through
/// `take_loss_markers`; it charges the same counter as a failed flush.
#[tokio::test]
async fn dirty_eviction_loss_marker_charges_flush_losses() {
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    for pv in ["A", "T"] {
        registry
            .register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }
    let a = Arc::new(PvCounters::default());
    let t = Arc::new(PvCounters::default());
    let cfg = fast_cfg();
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg.clone());
    // Marker queued before the append so the first flush finds A
    // pending and lost at the same time.
    storage.push_loss("A");
    tx.send(pv_sample("A", ts(10), 1.0, &a)).await.unwrap();
    tokio::time::sleep(cfg.flush_period + Duration::from_millis(50)).await;
    tx.send(pv_sample("T", ts(40), 9.0, &t)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(a.flush_losses.load(Ordering::Relaxed), 1);
    assert_eq!(
        registry.get_pv("A").unwrap().unwrap().last_timestamp,
        None,
        "a PV whose bytes were lost must not have its timestamp committed"
    );
    shutdown(sd_tx, join).await;
}

/// Samples still in the main queue when shutdown flips are moved into
/// the shard channels by the dispatcher, and every shard must drain
/// them. Shards used to drain on the global shutdown flag, racing that
/// move: a shard that emptied its channel first exited, and the rest
/// of the tail landed in a closed (or dropped) channel.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_drain_delivers_the_main_queue_tail_to_every_shard() {
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());

    const N_PVS: usize = 64;
    const SAMPLES_PER_PV: usize = 50;
    const TOTAL: usize = N_PVS * SAMPLES_PER_PV;
    let pv_names: Vec<String> = (0..N_PVS).map(|i| format!("pv{i}")).collect();
    for name in &pv_names {
        registry
            .register_pv(name, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
    }
    let counters: Vec<Arc<PvCounters>> = (0..N_PVS)
        .map(|_| Arc::new(PvCounters::default()))
        .collect();

    // The whole load sits in the main queue, and shutdown is already
    // requested, before the pool starts: its first poll is the drain.
    let (tx, rx) = mpsc::channel::<PvSample>(TOTAL);
    for s in 0..SAMPLES_PER_PV {
        for (i, name) in pv_names.iter().enumerate() {
            let t = ts(10_000 + (i as u64) * 100 + s as u64);
            tx.try_send(pv_sample(name, t, s as f64, &counters[i]))
                .unwrap();
        }
    }
    let (sd_tx, sd_rx) = watch::channel(false);
    sd_tx.send(true).unwrap();

    let cfg = ShardedWritePoolConfig {
        shards: 4,
        per_shard_buffer: TOTAL,
        write_loop: fast_cfg(),
    };
    let pool = tokio::spawn(run_sharded_write_pool(
        storage.clone(),
        registry.clone(),
        rx,
        sd_rx,
        cfg,
    ));
    tokio::time::timeout(Duration::from_secs(20), pool)
        .await
        .expect("pool exits on shutdown")
        .unwrap();

    let sum = |f: &dyn Fn(&PvCounters) -> u64| counters.iter().map(|c| f(c)).sum::<u64>();
    let stored = sum(&|c| c.events_stored.load(Ordering::Relaxed));
    let closed = sum(&|c| c.shard_closed_drops.load(Ordering::Relaxed));
    let overflow = sum(&|c| c.buffer_overflow_drops.load(Ordering::Relaxed));
    let abandoned = sum(&|c| c.shutdown_abandoned_drops.load(Ordering::Relaxed));
    assert_eq!(
        (stored, closed, overflow, abandoned),
        (TOTAL as u64, 0, 0, 0),
        "every queued sample must reach a shard drain"
    );
    assert_eq!(storage.appends_snapshot().len(), TOTAL);
}

/// The ordering gate requires a strictly newer timestamp: a sample
/// carrying the last accepted timestamp is the same event redelivered
/// (CA and PVA resend the current value on every connect).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn equal_timestamp_sample_is_dropped_as_a_redelivery() {
    let cfg = fast_cfg();
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    let counters = Arc::new(PvCounters::default());
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry.clone(), cfg);

    let t1 = ts(1000);
    let t2 = ts(1001);
    for (t, v) in [(t1, 1.0), (t1, 2.0), (t2, 3.0)] {
        tx.send(pv_sample("A", t, v, &counters)).await.unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while counters.events_stored.load(Ordering::Relaxed) < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "samples never stored"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(counters.timestamp_drops.load(Ordering::Relaxed), 1);
    let stored: Vec<SystemTime> = storage
        .appends_snapshot()
        .into_iter()
        .map(|r| r.timestamp)
        .collect();
    assert_eq!(stored, vec![t1, t2]);

    shutdown(sd_tx, join).await;
}

fn nanos(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64
}

/// Registry seed, store tail, samples to send: returns the stored
/// timestamps and the drop count once `expect_stored` samples landed.
async fn seed_case(
    registry_seed: Option<SystemTime>,
    tail: Option<ArchiverSample>,
    send: &[(SystemTime, f64)],
    expect_stored: u64,
) -> (Vec<SystemTime>, u64) {
    seed_case_with(
        InjectingStorage::new(),
        registry_seed,
        tail,
        send,
        expect_stored,
    )
    .await
}

async fn seed_case_with(
    storage: Arc<InjectingStorage>,
    registry_seed: Option<SystemTime>,
    tail: Option<ArchiverSample>,
    send: &[(SystemTime, f64)],
    expect_stored: u64,
) -> (Vec<SystemTime>, u64) {
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    let counters = Arc::new(PvCounters::default());
    if let Some(seed) = registry_seed {
        counters
            .ordering_last_ts_nanos
            .store(nanos(seed), Ordering::Relaxed);
    }
    if let Some(tail) = tail {
        storage.set_tail("A", tail);
    }
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry, fast_cfg());
    for (t, v) in send {
        tx.send(pv_sample("A", *t, *v, &counters)).await.unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while counters.events_stored.load(Ordering::Relaxed) < expect_stored {
        assert!(
            tokio::time::Instant::now() < deadline,
            "samples never stored: {counters:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let stored = storage
        .appends_snapshot()
        .into_iter()
        .map(|r| r.timestamp)
        .collect();
    let drops = counters.timestamp_drops.load(Ordering::Relaxed);
    shutdown(sd_tx, join).await;
    (stored, drops)
}

/// The shard seeds the ordering gate from the store's tail at the
/// PV's first sample in the process. A registry seed behind the store
/// (the process died between a flush and the owner's commit) must not
/// let the connect-time redelivery of the tail be stored again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gate_seeds_from_a_store_tail_ahead_of_the_registry() {
    let (stored, drops) = seed_case(
        Some(ts(999)),
        Some(sample_at(ts(1000), 1.0)),
        &[(ts(1000), 1.0), (ts(1001), 2.0)],
        1,
    )
    .await;
    assert_eq!(stored, vec![ts(1001)]);
    assert_eq!(drops, 1);
}

/// A tier under `SKIP_<TIER>_FOR_RETRIEVAL` is hidden from readers,
/// not from the gate: the seed reads the stored view, so the
/// connect-time redelivery of the hidden tail is still dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gate_seeds_from_a_tail_hidden_from_retrieval() {
    let storage = InjectingStorage::new();
    storage.hide_tail_from_retrieval();
    let (stored, drops) = seed_case_with(
        storage,
        None,
        Some(sample_at(ts(1000), 1.0)),
        &[(ts(1000), 1.0), (ts(1001), 2.0)],
        1,
    )
    .await;
    assert_eq!(stored, vec![ts(1001)]);
    assert_eq!(drops, 1);
}

/// A registry seed ahead of the store (power loss with
/// `fsync_on_flush` off): the redelivered current value is newer than
/// anything on disk and must be stored, although the registry claims
/// it already is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gate_seeds_from_a_store_tail_behind_the_registry() {
    let (stored, drops) = seed_case(
        Some(ts(1001)),
        Some(sample_at(ts(1000), 1.0)),
        &[(ts(1001), 2.0)],
        1,
    )
    .await;
    assert_eq!(stored, vec![ts(1001)]);
    assert_eq!(drops, 0);
}

/// A store with nothing for the PV outranks a registry seed: the
/// first sample is stored whatever the registry claims.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gate_seeds_to_zero_from_an_empty_store() {
    let (stored, drops) = seed_case(Some(ts(1001)), None, &[(ts(1000), 1.0)], 1).await;
    assert_eq!(stored, vec![ts(1000)]);
    assert_eq!(drops, 0);
}

/// The store is read once per life of the counters: after the seed
/// the gate follows the samples the shard stored, not the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gate_is_seeded_once() {
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    let counters = Arc::new(PvCounters::default());
    storage.set_tail("A", sample_at(ts(1000), 1.0));
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry, fast_cfg());

    tx.send(pv_sample("A", ts(1001), 2.0, &counters))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while counters.events_stored.load(Ordering::Relaxed) < 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "sample never stored"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // A tail newer than the next sample would drop it if re-read.
    storage.set_tail("A", sample_at(ts(1005), 5.0));
    tx.send(pv_sample("A", ts(1002), 3.0, &counters))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while counters.events_stored.load(Ordering::Relaxed) < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "second sample never stored: {counters:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let stored: Vec<SystemTime> = storage
        .appends_snapshot()
        .into_iter()
        .map(|r| r.timestamp)
        .collect();
    assert_eq!(stored, vec![ts(1001), ts(1002)]);
    assert_eq!(counters.timestamp_drops.load(Ordering::Relaxed), 0);
    shutdown(sd_tx, join).await;
}

/// The seed read is isolated like the append: a store that stalls on
/// the tail read holds the shard for `append_timeout`, not for the
/// stall, and the registry seed stands. Counted as seeded, the PV's
/// later samples do not wait on the store again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gate_seed_read_is_bounded_by_append_timeout() {
    let storage = InjectingStorage::new();
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();
    let counters = Arc::new(PvCounters::default());
    counters
        .ordering_last_ts_nanos
        .store(nanos(ts(999)), Ordering::Relaxed);
    storage.set_tail("A", sample_at(ts(1000), 1.0));
    storage.set_tail_hang(Duration::from_secs(3));
    let (tx, sd_tx, join) = spawn_loop(storage.clone(), registry, fast_cfg());

    for (t, v, expect) in [(ts(1000), 1.0, 1), (ts(1001), 2.0, 2)] {
        let started = tokio::time::Instant::now();
        tx.send(pv_sample("A", t, v, &counters)).await.unwrap();
        let deadline = started + Duration::from_secs(8);
        while counters.events_stored.load(Ordering::Relaxed) < expect {
            assert!(
                tokio::time::Instant::now() < deadline,
                "sample {expect} never stored: {counters:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let took = started.elapsed();
        assert!(
            took < Duration::from_millis(1500),
            "sample {expect} waited {took:?} on the stalled tail read"
        );
    }
    let stored: Vec<SystemTime> = storage
        .appends_snapshot()
        .into_iter()
        .map(|r| r.timestamp)
        .collect();
    assert_eq!(stored, vec![ts(1000), ts(1001)]);
    assert_eq!(counters.timestamp_drops.load(Ordering::Relaxed), 0);
    shutdown(sd_tx, join).await;
}
