use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use dashmap::DashMap;
use epics_rs::base::server::snapshot::{DbrClass, Snapshot};
use epics_rs::base::types::{DbFieldType, EpicsValue};
use epics_rs::ca::CaError;
use epics_rs::ca::client::{CaChannel, CaClient, ConnectionEvent};
use epics_rs::ca::protocol::{DBE_ALARM, DBE_LOG};
use epics_rs::pva::client_native::PvaClient;
use epics_rs::pva::client_native::ops_v2::{MonitorConnEvent, MonitorEvent, MonitorEventMask};
use epics_rs::pva::proto::ByteOrder;
use epics_rs::pva::pvdata::encode::{encode_pv_field, encode_type_desc};
use epics_rs::pva::pvdata::{FieldDesc, PvField, ScalarType, ScalarValue, TypedScalarArray};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, error, info, warn};

use archiver_core::registry::{
    ArchiveRequest, Archived, Protocol, PvRecord, PvRegistry, PvStatus, RequestedProtocol,
    RequestedSampling, SampleMode,
};
use archiver_core::storage::traits::{AppendMeta, IngestFlushResult, StoragePlugin};
use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

use crate::policy::PolicyConfig;

/// Timeout for initial CA channel connection.
const CA_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Timeout for CA reconnection attempts in the monitor loop.
const CA_RECONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Delay before retrying a failed CA subscription.
const CA_RETRY_DELAY: Duration = Duration::from_secs(5);
/// Every CA monitor asks for these events. Not `DBE_VALUE`: the IOC's
/// ADEL, not MDEL, decides what is archived.
const ARCHIVE_EVENTS: u16 = DBE_LOG | DBE_ALARM;
/// Longest a caller of `ChannelManager::stop_and_finalize` waits for a
/// PV's stop transition before it gets an error. The transition itself
/// is not bounded: it sets the registry status when the PV's tasks
/// have exited and its queued samples reached the store, however long
/// a stalled store takes. Every producer wait is shorter (a CA `get`
/// is bounded at 30 s, the PVA client at 5 s) and so is
/// `WriteLoopConfig::append_timeout`, so only a storage append that
/// hangs past that can exhaust it.
const QUIESCE_TIMEOUT: Duration = Duration::from_secs(60);

/// Hard floor on accepted timestamps. Mirrors Java's `PAST_CUTOFF_TIMESTAMP`
/// of 1991-01-01 — earlier than that, the timestamp is almost certainly a
/// stale uninitialised IOC clock or a sentinel.
const PAST_CUTOFF_UNIX_SECS: i64 = 662_688_000; // 1991-01-01 00:00:00 UTC

/// The one timestamp gate for every ingest path that carries an IOC
/// timestamp. Returns `true` if the sample is accepted, `false` if the
/// caller must drop it (and bump `timestamp_drops`).
///
/// Three bounds: the 1991 floor, and `now ± drift_secs`
/// (`server_ioc_drift_secs`, Java parity 6538631). `first_after_connect`
/// waives only the past side — a reconnect backfill legitimately
/// carries older stamps. The floor and the future bound hold for every
/// sample: the write pool's per-PV monotonic guard rejects anything
/// older than the last accepted stamp, so a single accepted future
/// stamp (an IOC booted before NTP sync) would reject every correctly
/// stamped sample that follows until restart.
///
/// `now` is passed in so tests can pin time deterministically.
fn accept_ioc_timestamp(
    ts: SystemTime,
    now: SystemTime,
    drift_secs: u64,
    first_after_connect: bool,
) -> bool {
    let unix = ts
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(i64::MIN);
    if unix < PAST_CUTOFF_UNIX_SECS {
        return false;
    }
    let now_unix = now
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let drift = i64::try_from(drift_secs).unwrap_or(i64::MAX);
    if unix > now_unix.saturating_add(drift) {
        return false;
    }
    first_after_connect || unix >= now_unix.saturating_sub(drift)
}

#[cfg(test)]
mod timestamp_drop_count_tests {
    use super::*;

    /// A drop is counted as Java counts one: the first at any timestamp,
    /// the epoch included, then not again for the same timestamp until
    /// a sample is stored, and never for the stored high-water.
    #[test]
    fn a_drop_counts_once_for_its_timestamp() {
        let c = PvCounters::default();
        let drops = || c.timestamp_drops.load(Ordering::Relaxed);
        let at = |s: u64| SystemTime::UNIX_EPOCH + Duration::from_secs(s);
        c.timestamp_dropped(at(0));
        c.timestamp_dropped(at(0));
        assert_eq!(drops(), 1);
        c.timestamp_dropped(at(5));
        assert_eq!(drops(), 2);
        c.sample_stored(unix_nanos(at(10)));
        c.timestamp_dropped(at(10));
        assert_eq!(drops(), 2);
        c.timestamp_dropped(at(5));
        assert_eq!(drops(), 3);
    }
}

#[cfg(test)]
mod ioc_timestamp_gate_tests {
    use super::*;

    const DRIFT: i64 = 1800;
    const NOW: i64 = 1_700_000_000;

    fn at(unix: i64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(unix as u64)
    }

    fn accept(unix: i64, first_after_connect: bool) -> bool {
        accept_ioc_timestamp(at(unix), at(NOW), DRIFT as u64, first_after_connect)
    }

    #[test]
    fn window_edges_inclusive_either_way() {
        for first in [false, true] {
            assert!(accept(NOW - DRIFT, first));
            assert!(accept(NOW, first));
            assert!(accept(NOW + DRIFT, first));
        }
    }

    #[test]
    fn past_beyond_window_only_first_after_connect() {
        assert!(!accept(NOW - DRIFT - 1, false));
        assert!(accept(NOW - DRIFT - 1, true));
    }

    #[test]
    fn future_beyond_window_rejected_even_first_after_connect() {
        assert!(!accept(NOW + DRIFT + 1, false));
        assert!(!accept(NOW + DRIFT + 1, true));
    }

    #[test]
    fn below_1991_floor_rejected_even_first_after_connect() {
        assert!(!accept(PAST_CUTOFF_UNIX_SECS - 1, true));
        assert!(accept(PAST_CUTOFF_UNIX_SECS, true));
    }
}

/// Discrete connection state for `getPVDetails` (Java parity dea7acb).
/// Distinguishes never-connected from connecting from confirmed-down.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PvConnectionState {
    /// No connection attempt has been made (or none has progressed
    /// past `wait_connected` yet).
    #[default]
    Idle,
    /// Currently waiting on `wait_connected` for the first time on
    /// this channel handle.
    Connecting,
    /// Channel has reported a successful connect; samples are flowing
    /// or the channel is otherwise live.
    Connected,
    /// Channel reported connect at least once but the monitor loop has
    /// since dropped — distinct from `Idle` so operators can spot a
    /// regression vs a never-resolved name.
    Disconnected,
}

impl PvConnectionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "Idle",
            Self::Connecting => "Connecting",
            Self::Connected => "Connected",
            Self::Disconnected => "Disconnected",
        }
    }
}

/// Connection state tracked per PV.
#[derive(Debug, Clone, Default)]
pub struct ConnectionInfo {
    pub connected_since: Option<SystemTime>,
    pub last_event_time: Option<SystemTime>,
    pub is_connected: bool,
    /// Java parity (dea7acb): discrete connection state for the
    /// PVDetails report. Operators can distinguish never-connected,
    /// currently-connecting, and previously-connected-now-down.
    pub state: PvConnectionState,
}

/// The connection of one PV as its producer observes it: the only writer
/// of the PV's [`ConnectionInfo`] and of its disconnect counters. Every
/// path that sees the channel go away calls [`Link::down`], so a loss is
/// counted once and the next sample is again the first after a connect
/// (Java `ArchiveChannel.handleDisconnected`).
struct Link {
    state: Mutex<LinkState>,
    counters: Arc<PvCounters>,
    /// This link's own, as Java's `PVMetrics` is its `ArchiveChannel`'s:
    /// a link stopped for a new one cannot touch the new one's.
    connect: Arc<ConnectMark>,
}

struct LinkState {
    info: ConnectionInfo,
    /// No update has come since the channel (re)connected (Java
    /// `need_first_sample`): the next is spared the past drift bound and
    /// passes the scan gate at once.
    first: bool,
    scan: Option<ScanGate>,
    /// Its PV's tasks were stopped: the disconnect their teardown reports
    /// is no loss (Java counts one only while `is_running`).
    retired: bool,
}

/// An update to store: the sample, and the element count the IOC sent.
struct Update {
    sample: ArchiverSample,
    element_count: i32,
}

/// An update the link let through, stamped as it left.
struct Admitted {
    update: Update,
    stamp: Stamp,
}

impl Admitted {
    fn into_pv_sample(
        self,
        pv_name: &str,
        dbr_type: ArchDbType,
        counters: &Arc<PvCounters>,
    ) -> PvSample {
        PvSample::from_link(
            pv_name.to_string(),
            dbr_type,
            self.update.sample,
            Some(self.update.element_count),
            Some(counters.clone()),
            self.stamp,
        )
    }
}

/// Java `ScannedArchiveChannel`: a scanned PV stores the updates its
/// monitor delivers, at most one a period, so an IOC that sends nothing
/// stores nothing. An update that comes sooner is held and stored once a
/// period has passed since it arrived, unless a later one replaces it.
struct ScanGate {
    scan_period: Duration,
    /// The scan period, as Java narrows it by `scanJitterFactor`.
    period: Duration,
    last_stored: Option<SystemTime>,
    held: Option<(Update, std::time::Instant)>,
}

impl ScanGate {
    fn new(scan_period: Duration) -> Self {
        Self {
            scan_period,
            period: scan_period.mul_f64(0.95),
            last_stored: None,
            held: None,
        }
    }

    /// `ScannedArchiveChannel.handleNewValue`.
    fn offer(&mut self, update: Update, first: bool, now: std::time::Instant) -> Option<Update> {
        self.held = None;
        let ts = update.sample.timestamp;
        match self.last_stored {
            _ if first => {}
            Some(last) if last == ts => return None,
            Some(last) if ts.duration_since(last).map_or(true, |d| d < self.period) => {
                self.held = Some((update, now));
                return None;
            }
            _ => {}
        }
        self.last_stored = Some(ts);
        Some(update)
    }

    /// `ScannedArchiveChannel.run`, on each scan tick.
    fn due(&mut self, now: std::time::Instant) -> Option<Update> {
        let (_, arrived) = self.held.as_ref()?;
        if now.duration_since(*arrived) < self.period {
            return None;
        }
        let (update, _) = self.held.take()?;
        self.last_stored = Some(update.sample.timestamp);
        Some(update)
    }
}

/// The connection fields of one link (Java `PVMetrics`, of one
/// `ArchiveChannel`): Java decides them for each update as it arrives,
/// the write pool only once the update passed its ordering gate. So the
/// link records its losses and stamps each update it lets through with
/// how many came before it; the write pool applies those, and only
/// those, before it decides for the update.
#[derive(Debug)]
struct ConnectMark(Mutex<Ledger>);

#[derive(Debug)]
struct Ledger {
    /// Java `firstDataAfterStartUp`.
    startup: bool,
    /// Java `isFirstDataAfterConnection`.
    first_after_connect: bool,
    /// Java `connectionLastLostEpochSeconds`.
    lost_secs: i64,
    /// Losses recorded and not applied yet, oldest first.
    losses: VecDeque<i64>,
    /// How many losses were applied.
    applied: u64,
    /// An update left after the last loss in `losses`. A loss with none
    /// between joins the one before it, as Java's later loss overwrites
    /// the earlier; each update the write pool settles applies those
    /// before it, so `losses` holds one more than the updates stamped
    /// since the last one settled at most.
    followed: bool,
}

/// Where an update stands among its link's losses, and when it left the
/// link (Java stamps `cnxregainedepsecs` as the update is added).
#[derive(Debug, Clone)]
struct Stamp {
    mark: Arc<ConnectMark>,
    after_losses: u64,
    secs: i64,
}

impl ConnectMark {
    fn new() -> Self {
        Self(Mutex::new(Ledger {
            startup: true,
            first_after_connect: false,
            lost_secs: 0,
            losses: VecDeque::new(),
            applied: 0,
            followed: false,
        }))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Ledger> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The channel was lost at `lost_secs`; the next update is the first
    /// after it reconnects (Java `setConnectionLastLostEpochSeconds`, then
    /// `setConnectionEstablishedEpochSeconds`).
    fn lost(&self, lost_secs: i64) {
        let mut l = self.lock();
        let followed = std::mem::replace(&mut l.followed, false);
        match l.losses.back_mut() {
            Some(last) if !followed => *last = lost_secs,
            _ => l.losses.push_back(lost_secs),
        }
    }

    /// An update leaves the link at `secs`.
    fn stamp(self: &Arc<Self>, secs: i64) -> Stamp {
        let mut l = self.lock();
        l.followed = true;
        Stamp {
            mark: self.clone(),
            after_losses: l.applied + l.losses.len() as u64,
            secs,
        }
    }
}

/// Where an update stands against the last one stored (the write pool's
/// ordering gate, Java `isfutureorpastOrSame`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Order {
    Older,
    Same,
    Newer,
}

impl Ledger {
    /// Apply the losses recorded before `stamp`'s update left.
    fn catch_up(&mut self, stamp: &Stamp) {
        while self.applied < stamp.after_losses {
            let Some(lost_secs) = self.losses.pop_front() else {
                break;
            };
            self.applied += 1;
            self.lost_secs = lost_secs;
            self.first_after_connect = true;
        }
    }
}

impl Stamp {
    /// Settle the update, `order` to the last stored, as Java does as it
    /// comes: an older one changes nothing; the value already stored
    /// came again, so the PV has not processed since and a loss in
    /// between is not reported (Java `resetConnectionLastLostEpochSeconds`);
    /// a newer one is stored with the fields returned (Java
    /// `addConnectionLostRegainedFields`).
    fn settle(self, order: Order) -> Option<FirstAfterConnect> {
        let mut l = self.mark.lock();
        l.catch_up(&self);
        match order {
            Order::Older => None,
            Order::Same => {
                l.lost_secs = 0;
                None
            }
            Order::Newer => l.stored(self.secs),
        }
    }
}

impl Ledger {
    fn stored(&mut self, now_secs: i64) -> Option<FirstAfterConnect> {
        let lost_secs = self.lost_secs;
        if std::mem::replace(&mut self.startup, false) {
            self.first_after_connect = false;
            self.lost_secs = 0;
            return Some(FirstAfterConnect::Startup { lost_secs });
        }
        if !std::mem::replace(&mut self.first_after_connect, false)
            || lost_secs == 0
            || lost_secs == now_secs
        {
            return None;
        }
        self.lost_secs = 0;
        Some(FirstAfterConnect::Regained { lost_secs })
    }
}

/// The first update of this generation (Java `firstDataAfterStartUp`) or
/// the first after a loss; `lost_secs` is when the connection before it
/// was lost, 0 if none was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FirstAfterConnect {
    Startup { lost_secs: i64 },
    Regained { lost_secs: i64 },
}

impl Link {
    /// `scan` is the period of a scanned PV, `None` for a monitored one.
    fn new(counters: Arc<PvCounters>, scan: Option<Duration>) -> Self {
        Self {
            state: Mutex::new(LinkState {
                info: ConnectionInfo::default(),
                first: true,
                scan: scan.map(ScanGate::new),
                retired: false,
            }),
            counters,
            connect: Arc::new(ConnectMark::new()),
        }
    }

    /// The ticks a scanned PV's held update waits on.
    fn scan_ticks(&self) -> Option<tokio::time::Interval> {
        // A missed tick's next one is set by an unchecked add of the period,
        // so a period past tokio's far future (30 years) is cut to it.
        let far = Duration::from_secs(86_400 * 365 * 30);
        let period = self.lock().scan.as_ref()?.scan_period.min(far);
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Some(interval)
    }

    /// `emit` the update to store now, if any, of one that passed the
    /// drift check; `first` as [`Self::sample`] answered for it. `emit`
    /// runs under the lock, so two producers' updates leave in the order
    /// the gate passed them (Java's `synchronized` scan channel), and in
    /// that order among the losses [`Self::down`] records. A retired
    /// link emits nothing: its stop waits only for what was emitted
    /// before.
    fn admit<R>(&self, update: Update, first: bool, emit: impl FnOnce(Admitted) -> R) -> Option<R> {
        let mut state = self.lock();
        if state.retired {
            return None;
        }
        let update = match state.scan.as_mut() {
            Some(gate) => gate.offer(update, first, std::time::Instant::now())?,
            None => update,
        };
        Some(emit(self.stamped(update)))
    }

    /// `emit` a held update whose period has passed, as [`Self::admit`].
    fn due<R>(&self, emit: impl FnOnce(Admitted) -> R) -> Option<R> {
        let mut state = self.lock();
        if state.retired {
            return None;
        }
        let update = state.scan.as_mut()?.due(std::time::Instant::now())?;
        Some(emit(self.stamped(update)))
    }

    fn stamped(&self, update: Update) -> Admitted {
        Admitted {
            update,
            stamp: self.connect.stamp(unix_secs(SystemTime::now())),
        }
    }

    /// Its PV's tasks are being stopped.
    fn retire(&self) {
        self.lock().retired = true;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, LinkState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn info(&self) -> ConnectionInfo {
        self.lock().info.clone()
    }

    fn up(&self, now: SystemTime) {
        Self::mark_up(&mut self.lock().info, now);
    }

    fn mark_up(info: &mut ConnectionInfo, now: SystemTime) {
        info.connected_since.get_or_insert(now);
        info.is_connected = true;
        info.state = PvConnectionState::Connected;
    }

    /// An update of the archived type arrived at `now`; `true` for the
    /// first one since the channel (re)connected.
    fn sample(&self, now: SystemTime) -> bool {
        let mut s = self.lock();
        Self::mark_up(&mut s.info, now);
        s.info.last_event_time = Some(now);
        self.counters.received(now);
        std::mem::replace(&mut s.first, false)
    }

    /// The channel is not connected at `now`: lost, or not found yet.
    fn down(&self, now: SystemTime) {
        let mut s = self.lock();
        if s.retired {
            return;
        }
        if let Some(gate) = s.scan.as_mut() {
            gate.held = None;
        }
        if s.info.is_connected {
            let lost_secs = unix_secs(now);
            s.first = true;
            self.connect.lost(lost_secs);
            s.info.is_connected = false;
            s.info.state = PvConnectionState::Disconnected;
            self.counters
                .disconnect_count
                .fetch_add(1, Ordering::Relaxed);
            self.counters
                .last_disconnect_unix_secs
                .store(lost_secs, Ordering::Relaxed);
        } else if s.info.state == PvConnectionState::Idle {
            s.info.state = PvConnectionState::Connecting;
        }
    }
}

#[cfg(test)]
mod link_tests {
    use super::*;

    fn at(secs: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000 + secs)
    }

    fn link() -> Link {
        Link::new(Arc::new(PvCounters::default()), None)
    }

    #[test]
    fn a_loss_is_counted_once_at_its_time() {
        let l = link();
        l.up(at(0));
        l.down(at(5));
        l.down(at(9));
        let c = PvCountersSnapshot::from(&*l.counters);
        assert_eq!(c.disconnect_count, 1);
        assert_eq!(c.last_disconnect_unix_secs, Some(unix_secs(at(5))));
        let ci = l.info();
        assert!(!ci.is_connected);
        assert_eq!(ci.state, PvConnectionState::Disconnected);
    }

    #[test]
    fn a_channel_never_connected_is_connecting_not_lost() {
        let l = link();
        l.down(at(5));
        assert_eq!(l.info().state, PvConnectionState::Connecting);
        assert_eq!(l.counters.disconnect_count.load(Ordering::Relaxed), 0);
    }

    /// The mark the first sample the write pool stores takes.
    fn stored(l: &Link) -> Option<FirstAfterConnect> {
        let stamp = l.connect.stamp(unix_secs(SystemTime::now()));
        stamp.settle(Order::Newer)
    }

    /// Java counts a loss only while the channel runs: a link stopped for
    /// a new one neither counts its teardown nor marks the new one's.
    #[test]
    fn a_stopped_links_teardown_is_no_loss() {
        let counters = Arc::new(PvCounters::default());
        let old = Link::new(counters.clone(), None);
        old.sample(at(1));
        old.retire();
        let new = Link::new(counters.clone(), None);
        old.down(at(2));
        assert_eq!(counters.disconnect_count.load(Ordering::Relaxed), 0);
        assert_eq!(
            stored(&new),
            Some(FirstAfterConnect::Startup { lost_secs: 0 })
        );
    }

    #[test]
    fn the_first_sample_is_startup_and_the_first_after_a_loss_is_regained() {
        let l = link();
        assert!(l.sample(at(1)));
        assert!(!l.sample(at(2)));
        assert_eq!(
            stored(&l),
            Some(FirstAfterConnect::Startup { lost_secs: 0 })
        );
        l.down(at(3));
        l.up(at(4));
        assert!(l.sample(at(5)));
        assert!(!l.sample(at(6)));
        assert_eq!(
            stored(&l),
            Some(FirstAfterConnect::Regained {
                lost_secs: unix_secs(at(3))
            })
        );
        assert_eq!(stored(&l), None);
    }

    #[test]
    fn a_loss_before_the_first_sample_stored_is_still_startup() {
        let l = link();
        l.up(at(1));
        assert!(l.sample(at(2)));
        l.down(at(3));
        l.down(at(4));
        assert!(l.sample(at(5)));
        assert_eq!(
            stored(&l),
            Some(FirstAfterConnect::Startup {
                lost_secs: unix_secs(at(3))
            })
        );
    }

    #[test]
    fn a_retry_while_down_keeps_the_time_of_the_loss() {
        let l = link();
        l.sample(at(1));
        stored(&l);
        l.down(at(4));
        l.down(at(5));
        assert!(l.sample(at(6)));
        assert_eq!(
            stored(&l),
            Some(FirstAfterConnect::Regained {
                lost_secs: unix_secs(at(4))
            })
        );
    }

    #[test]
    fn a_loss_keeps_the_time_of_the_last_event_and_first_connect() {
        let l = link();
        l.sample(at(1));
        l.sample(at(2));
        l.down(at(3));
        l.sample(at(4));
        let ci = l.info();
        assert_eq!(ci.connected_since, Some(at(1)));
        assert_eq!(ci.last_event_time, Some(at(4)));
        l.down(at(5));
        assert_eq!(l.info().last_event_time, Some(at(4)));
    }
}

#[cfg(test)]
mod scan_gate_tests {
    use super::*;
    use std::time::Instant;

    const PERIOD: Duration = Duration::from_secs(10);

    fn ioc(secs: f64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs_f64(1_700_000_000.0 + secs)
    }

    fn update(secs: f64) -> Update {
        Update {
            sample: ArchiverSample::new(ioc(secs), ArchiverValue::ScalarDouble(secs)),
            element_count: 1,
        }
    }

    fn ts(u: Option<Update>) -> Option<SystemTime> {
        u.map(|u| u.sample.timestamp)
    }

    #[test]
    fn the_first_update_after_a_connect_is_stored_at_once() {
        let mut g = ScanGate::new(PERIOD);
        let t = Instant::now();
        assert_eq!(ts(g.offer(update(0.0), true, t)), Some(ioc(0.0)));
        assert_eq!(ts(g.offer(update(1.0), true, t)), Some(ioc(1.0)));
    }

    #[test]
    fn an_update_a_period_after_the_last_stored_is_stored() {
        let mut g = ScanGate::new(PERIOD);
        let t = Instant::now();
        g.offer(update(0.0), true, t);
        assert_eq!(ts(g.offer(update(9.5), false, t)), Some(ioc(9.5)));
    }

    #[test]
    fn a_repeat_of_the_last_stored_is_not_stored() {
        let mut g = ScanGate::new(PERIOD);
        let t = Instant::now();
        g.offer(update(0.0), true, t);
        assert!(g.offer(update(0.0), false, t).is_none());
        assert!(g.due(t + PERIOD).is_none());
    }

    #[test]
    fn an_update_inside_the_period_is_held_until_a_period_after_it_came() {
        let mut g = ScanGate::new(PERIOD);
        let t = Instant::now();
        g.offer(update(0.0), true, t);
        assert!(g.offer(update(1.0), false, t).is_none());
        assert!(g.due(t + Duration::from_secs(9)).is_none());
        assert_eq!(ts(g.due(t + Duration::from_secs(10))), Some(ioc(1.0)));
        assert!(g.due(t + Duration::from_secs(20)).is_none());
        // Measured from the held one now stored.
        assert!(g.offer(update(5.0), false, t).is_none());
    }

    #[test]
    fn a_later_update_replaces_the_held_one() {
        let mut g = ScanGate::new(PERIOD);
        let t = Instant::now();
        g.offer(update(0.0), true, t);
        g.offer(update(1.0), false, t);
        let later = t + Duration::from_secs(5);
        assert!(g.offer(update(2.0), false, later).is_none());
        assert!(g.due(t + Duration::from_secs(10)).is_none());
        assert_eq!(ts(g.due(later + PERIOD)), Some(ioc(2.0)));
        g.offer(update(3.0), false, t);
        assert_eq!(ts(g.offer(update(12.0), false, t)), Some(ioc(12.0)));
        assert!(g.due(t + PERIOD * 10).is_none());
    }

    /// An update a producer reads after its PV's stop began is not
    /// queued, nor one held for a scan before.
    #[test]
    fn a_retired_link_emits_nothing() {
        let monitored = Link::new(Arc::new(PvCounters::default()), None);
        monitored.retire();
        assert!(monitored.admit(update(0.0), true, drop).is_none());

        let scanned = Link::new(
            Arc::new(PvCounters::default()),
            Some(Duration::from_millis(1)),
        );
        assert!(scanned.admit(update(0.0), true, drop).is_some());
        assert!(scanned.admit(update(0.0005), false, drop).is_none());
        scanned.retire();
        assert!(scanned.admit(update(1.0), true, drop).is_none());
        std::thread::sleep(Duration::from_millis(5));
        assert!(scanned.due(drop).is_none());
    }

    #[test]
    fn a_loss_drops_the_held_update() {
        let link = Link::new(
            Arc::new(PvCounters::default()),
            Some(Duration::from_millis(1)),
        );
        link.sample(SystemTime::now());
        assert!(link.admit(update(0.0), true, drop).is_some());
        assert!(link.admit(update(0.0005), false, drop).is_none());
        link.down(SystemTime::now());
        std::thread::sleep(Duration::from_millis(5));
        assert!(link.due(drop).is_none());
    }

    /// A held update released on a tick leaves before an update the gate
    /// passes after it, whichever producer reaches the queue first.
    #[test]
    fn a_released_update_leaves_before_a_later_one() {
        let link = Arc::new(Link::new(
            Arc::new(PvCounters::default()),
            Some(Duration::from_millis(20)),
        ));
        link.admit(update(0.0), true, drop);
        assert!(link.admit(update(0.001), false, drop).is_none());
        std::thread::sleep(Duration::from_millis(25));

        let queue = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (released, wait_released) = std::sync::mpsc::channel();
        let tick = {
            let (link, queue) = (link.clone(), queue.clone());
            std::thread::spawn(move || {
                link.due(|u| {
                    released.send(()).unwrap();
                    std::thread::sleep(Duration::from_millis(50));
                    queue.lock().unwrap().push(u.update.sample.timestamp);
                })
            })
        };
        wait_released.recv().unwrap();
        link.admit(update(1.0), false, |u| {
            queue.lock().unwrap().push(u.update.sample.timestamp)
        })
        .expect("a period after the released one");
        assert!(tick.join().unwrap().is_some());
        assert_eq!(*queue.lock().unwrap(), vec![ioc(0.001), ioc(1.0)]);
    }

    /// A scan period a `Duration` holds runs, however long: Java takes
    /// any.
    #[tokio::test(start_paused = true)]
    async fn the_longest_scan_period_ticks() {
        let scan = archiver_core::registry::SampleMode::scan(1e19).unwrap();
        let link = Link::new(Arc::new(PvCounters::default()), scan.scan_period());
        let mut ticks = link.scan_ticks().unwrap();
        // Asked late: the next tick is set from a missed one.
        tokio::time::sleep(Duration::from_secs(1)).await;
        ticks.tick().await;
        let next = tokio::time::timeout(Duration::from_secs(3600), ticks.tick()).await;
        assert!(next.is_err());
    }

    #[test]
    fn a_monitored_pv_stores_every_update() {
        let link = Link::new(Arc::new(PvCounters::default()), None);
        assert!(link.admit(update(0.0), true, drop).is_some());
        assert!(link.admit(update(0.0), false, drop).is_some());
        assert!(link.scan_ticks().is_none());
    }
}

/// Per-PV diagnostic counters for the BPL drop / rate / connection
/// reports. All counts are monotonic across the PV's lifetime; the
/// rate handlers compute deltas against `first_event_unix_secs`.
///
/// Tracked here (not in ConnectionInfo) so they survive transient
/// disconnects and are read lock-free from the report endpoints.
#[derive(Debug)]
pub struct PvCounters {
    /// Total events of the archived type, including those that later
    /// got dropped before write.
    pub events_received: AtomicU64,
    /// Total events successfully written to storage.
    pub events_stored: AtomicU64,
    /// Unix-epoch seconds of the first event we ever saw for this PV.
    /// 0 = "no event yet" (i64 because Atomic<Option<...>> doesn't exist).
    pub first_event_unix_secs: AtomicI64,
    /// Unix-epoch seconds, on this host's clock, of the latest event
    /// received (Java `PVMetrics.secondsOfLastEvent`); 0 = none yet.
    pub last_event_unix_secs: AtomicI64,
    /// Number of events the bounded sample channel rejected (write
    /// loop falling behind producer). Surfaces as
    /// `getDroppedEventsBufferOverflowReport`.
    pub buffer_overflow_drops: AtomicU64,
    /// Samples dropped for their timestamp, as
    /// [`Self::timestamp_dropped`] counts them. Java archiver's
    /// `DroppedEventsTimestampReport`.
    pub timestamp_drops: AtomicU64,
    /// Number of events whose runtime DBR type didn't match the
    /// PvRecord's stored type — the engine drops these because mixing
    /// types in one PB partition would corrupt downstream readers.
    pub type_change_drops: AtomicU64,
    /// Number of disconnect transitions seen on this PV's CA channel.
    /// `LostConnectionsReport`.
    pub disconnect_count: AtomicU64,
    /// Last unix-epoch seconds of disconnect transition.
    pub last_disconnect_unix_secs: AtomicI64,
    /// Number of transient subscribe / monitor-recv / scan-read errors
    /// (Java parity 8fe73eb). Distinct from `disconnect_count` —
    /// these are recoverable per-attempt failures rather than confirmed
    /// link drops.
    pub transient_error_count: AtomicU64,
    /// Latest DBR type observed from CA that did not match the
    /// archive-time recorded type (Java parity 9f2234f). `-1` = no
    /// mismatch ever seen.
    pub latest_observed_dbr: AtomicI32,
    /// Number of DBR_CTRL metadata refresh attempts that failed (timeout,
    /// transport error, missing display info). Operators looking at PVs
    /// with empty PREC/EGU should check this.
    pub metadata_fetch_failures: AtomicU64,
    /// Number of `storage.append_event_with_meta` calls that exceeded
    /// the per-sample storage timeout. Distinct from
    /// `buffer_overflow_drops` (mpsc channel saturation) so an
    /// operator can tell "the storage tier is wedged" apart from
    /// "the writer can't keep up with the producer".
    pub storage_append_timeouts: AtomicU64,
    /// Number of `storage.append_event_with_meta` calls that returned an
    /// error or panicked — the sample is gone (disk full, EIO, codec
    /// mismatch). Distinct from `storage_append_timeouts` (the write may
    /// still land late) and `buffer_overflow_drops` (never reached
    /// storage). Aggregated as `archiver_storage_write_errors_total`.
    pub storage_write_errors: AtomicU64,
    /// Number of events dropped because the shard's channel was closed —
    /// the worker task died (loop panic) or its respawn budget was spent.
    /// Distinct from `buffer_overflow_drops` (channel full but the worker
    /// is alive and catching up): a non-zero value here means this PV's
    /// samples were lost to shard death, not backpressure. Aggregated
    /// across shards as `archiver_dispatcher_shard_closed_drops_total`.
    pub shard_closed_drops: AtomicU64,
    /// Number of this PV's buffered events abandoned during graceful
    /// shutdown because the drain budget expired before they could be
    /// appended. Distinct from `shard_closed_drops` (channel closed): the
    /// channel was open and draining, but time ran out.
    pub shutdown_abandoned_drops: AtomicU64,
    /// Flush cycles in which this PV's buffered bytes were lost:
    /// `flush_ingest_writes` reported the PV failed, or its writer was
    /// evicted dirty (`take_loss_markers`). Those samples were counted
    /// in `events_stored` when their append succeeded, so this is the
    /// only per-PV trace that they never reached disk.
    pub flush_losses: AtomicU64,
    /// Ordering high-water for the shard's out-of-order drop: the
    /// newest timestamp the write pool has handed to storage for this
    /// PV, as unix nanoseconds (0 = none). A sample must be strictly
    /// newer to be stored. The counters outlive the archiving task
    /// (`ChannelManager::task_counters`), so a resume continues the
    /// high-water and drops the current value the connect redelivers;
    /// the first task in a process starts from the registry's
    /// committed `last_timestamp` until the shard replaces it with the
    /// store's tail (`seed_ordering_gate`), and a deletePV +
    /// re-archive starts over. Written only by the shard that owns the
    /// PV (the dispatcher's consistent hash pins each PV to one
    /// shard); not part of the reported snapshot.
    pub ordering_last_ts_nanos: AtomicU64,
    /// The timestamp of the last sample counted in `timestamp_drops`
    /// since one was stored.
    last_dropped: Mutex<Option<SystemTime>>,
    /// `true` once the owning shard seeded `ordering_last_ts_nanos`
    /// from the store (`seed_ordering_gate`): once per life of the
    /// counters, so a resume does not read the store again.
    gate_seeded: AtomicBool,
    /// Samples of this PV that exist anywhere between the producer and
    /// the end of their storage append: queued, parked, or being
    /// written. Maintained only by [`InFlight`], which every
    /// [`PvSample`] carries, so the count is exact on every exit path.
    /// Zero after the PV's tasks have exited means nothing of the PV
    /// can still land in the store.
    in_flight: AtomicU64,
    /// Woken when `in_flight` reaches zero; see [`Self::wait_in_flight`].
    settled: tokio::sync::Notify,
}

impl Default for PvCounters {
    fn default() -> Self {
        Self {
            events_received: AtomicU64::new(0),
            events_stored: AtomicU64::new(0),
            first_event_unix_secs: AtomicI64::new(0),
            last_event_unix_secs: AtomicI64::new(0),
            buffer_overflow_drops: AtomicU64::new(0),
            timestamp_drops: AtomicU64::new(0),
            type_change_drops: AtomicU64::new(0),
            disconnect_count: AtomicU64::new(0),
            last_disconnect_unix_secs: AtomicI64::new(0),
            transient_error_count: AtomicU64::new(0),
            // -1 sentinel = no type mismatch ever observed.
            latest_observed_dbr: AtomicI32::new(-1),
            metadata_fetch_failures: AtomicU64::new(0),
            storage_append_timeouts: AtomicU64::new(0),
            storage_write_errors: AtomicU64::new(0),
            shard_closed_drops: AtomicU64::new(0),
            shutdown_abandoned_drops: AtomicU64::new(0),
            flush_losses: AtomicU64::new(0),
            ordering_last_ts_nanos: AtomicU64::new(0),
            last_dropped: Mutex::new(None),
            gate_seeded: AtomicBool::new(false),
            in_flight: AtomicU64::new(0),
            settled: tokio::sync::Notify::new(),
        }
    }
}

impl PvCounters {
    /// A sample at `ts` was dropped for its timestamp. Counted as Java's
    /// `ArchiveChannel.addValueToBuffer` counts it: not when `ts` is the
    /// stored high-water (the same event again), nor again for the
    /// timestamp of the last drop counted.
    fn timestamp_dropped(&self, ts: SystemTime) {
        let stored = self.ordering_last_ts_nanos.load(Ordering::Relaxed);
        if stored != 0 && unix_nanos(ts) == stored {
            return;
        }
        let mut last = self.last_dropped.lock().unwrap_or_else(|e| e.into_inner());
        if last.replace(ts) != Some(ts) {
            self.timestamp_drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A sample of this PV went to the store.
    fn sample_stored(&self, ts_nanos: u64) {
        self.ordering_last_ts_nanos
            .fetch_max(ts_nanos, Ordering::Relaxed);
        *self.last_dropped.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// An event of this PV arrived at `now`; only [`Link::sample`] says so.
    fn received(&self, now: SystemTime) {
        let secs = unix_secs(now);
        self.events_received.fetch_add(1, Ordering::Relaxed);
        let _ = self.first_event_unix_secs.compare_exchange(
            0,
            secs,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
        self.last_event_unix_secs.store(secs, Ordering::Relaxed);
    }

    /// Resolves once no sample of this PV is in flight. The `Notified`
    /// is registered before the count is read, and the count is
    /// `SeqCst` on both sides, so a release between the read and the
    /// await still wakes this future.
    async fn wait_in_flight(&self) {
        loop {
            let settled = self.settled.notified();
            if self.in_flight.load(Ordering::SeqCst) == 0 {
                return;
            }
            settled.await;
        }
    }
}

/// Read-only snapshot of `PvCounters` — owned values so callers can
/// move them across threads / serialise without reaching into Atomics.
#[derive(Debug, Clone)]
pub struct PvCountersSnapshot {
    pub events_received: u64,
    pub events_stored: u64,
    pub first_event_unix_secs: Option<i64>,
    pub last_event_unix_secs: Option<i64>,
    pub buffer_overflow_drops: u64,
    pub timestamp_drops: u64,
    pub type_change_drops: u64,
    pub disconnect_count: u64,
    pub last_disconnect_unix_secs: Option<i64>,
    pub transient_error_count: u64,
    /// `Some(dbr_type as i32)` if a type-change mismatch has been
    /// observed; `None` otherwise (Java parity 9f2234f).
    pub latest_observed_dbr: Option<i32>,
    pub metadata_fetch_failures: u64,
    pub storage_append_timeouts: u64,
    pub storage_write_errors: u64,
    pub shard_closed_drops: u64,
    pub shutdown_abandoned_drops: u64,
    pub flush_losses: u64,
}

impl From<&PvCounters> for PvCountersSnapshot {
    fn from(c: &PvCounters) -> Self {
        let first = c.first_event_unix_secs.load(Ordering::Relaxed);
        let last = c.last_event_unix_secs.load(Ordering::Relaxed);
        let last_disc = c.last_disconnect_unix_secs.load(Ordering::Relaxed);
        Self {
            events_received: c.events_received.load(Ordering::Relaxed),
            events_stored: c.events_stored.load(Ordering::Relaxed),
            first_event_unix_secs: if first == 0 { None } else { Some(first) },
            last_event_unix_secs: if last == 0 { None } else { Some(last) },
            buffer_overflow_drops: c.buffer_overflow_drops.load(Ordering::Relaxed),
            timestamp_drops: c.timestamp_drops.load(Ordering::Relaxed),
            type_change_drops: c.type_change_drops.load(Ordering::Relaxed),
            disconnect_count: c.disconnect_count.load(Ordering::Relaxed),
            last_disconnect_unix_secs: if last_disc == 0 {
                None
            } else {
                Some(last_disc)
            },
            transient_error_count: c.transient_error_count.load(Ordering::Relaxed),
            latest_observed_dbr: match c.latest_observed_dbr.load(Ordering::Relaxed) {
                -1 => None,
                v => Some(v),
            },
            metadata_fetch_failures: c.metadata_fetch_failures.load(Ordering::Relaxed),
            storage_append_timeouts: c.storage_append_timeouts.load(Ordering::Relaxed),
            storage_write_errors: c.storage_write_errors.load(Ordering::Relaxed),
            shard_closed_drops: c.shard_closed_drops.load(Ordering::Relaxed),
            shutdown_abandoned_drops: c.shutdown_abandoned_drops.load(Ordering::Relaxed),
            flush_losses: c.flush_losses.load(Ordering::Relaxed),
        }
    }
}

/// Handle for a running PV archiving task.
struct PvHandle {
    /// `Some` for CA-acquired PVs (used by `try_get_value` for the
    /// live-value RPC); `None` for PVA-acquired PVs since PVA exposes
    /// no Clone-able channel handle — live_value for those routes
    /// through `pva_client` directly.
    channel: Option<CaChannel>,
    cancel_token: CancellationToken,
    #[allow(dead_code)]
    dbr_type: ArchDbType,
    link: Arc<Link>,
    /// Latest values of metadata fields (.HIHI, .LOLO, .EGU, ...) attached to
    /// every sample emitted for this PV. Populated by per-field monitor tasks
    /// owned by `cancel_token` (and per-field child tokens in `field_tokens`),
    /// so stopping the PV stops all of them.
    extras: Arc<ExtraFieldsCache>,
    /// Per-field cancellation tokens — child tokens of `cancel_token`. Keyed
    /// by field name (e.g. "HIHI"). Lets `update_archive_fields` cancel one
    /// field's task without disturbing the others or the main PV.
    field_tokens: Arc<DashMap<String, CancellationToken>>,
    /// Serialises concurrent `update_archive_fields` calls for this PV so
    /// add/remove/respawn never race with itself.
    update_lock: Arc<tokio::sync::Mutex<()>>,
    /// Diagnostic counters surfaced through the BPL drop / rate /
    /// connection reports. Lock-free reads; updates from the producer
    /// (monitor/scan) and the writer happen on different threads.
    counters: Arc<PvCounters>,
    /// Every task of this PV generation: the producer loop, the PVA
    /// overflow drainer and refreshers, and the extra-field monitors.
    /// `stop_and_finalize` waits on it so a stopped PV has no task left that
    /// could still queue a sample.
    tasks: TaskTracker,
}

impl PvHandle {
    /// Stop the PV's tasks; its link first, so their teardown is no loss.
    fn stop(&self) {
        self.link.retire();
        self.cancel_token.cancel();
    }
}

/// Thread-safe cache of latest extra-field values for one PV.
/// Each map entry is `(field_name, stringified_value)`.
type ExtraFieldsCache = DashMap<String, String>;

/// Default capacity for the bounded sample channel.
/// This limits memory usage when producers outpace the storage writer.
/// At ~200 bytes per sample, 500K entries ≈ 100 MB worst-case.
const SAMPLE_CHANNEL_CAPACITY: usize = 500_000;

/// The row an archive request registered under the PV's op lock, where
/// none was, and the kept request the row ended. Until its task started
/// the row goes again on every exit, an error or the request dropped,
/// and the request it ended comes back, so no row says Active for a PV
/// nothing archives and no kept request is lost with it.
struct Registered<'a> {
    registry: &'a PvRegistry,
    pv: &'a str,
    ended: Option<ArchiveRequest>,
    started: bool,
}

impl<'a> Registered<'a> {
    fn new(registry: &'a PvRegistry, pv: &'a str, ended: Option<ArchiveRequest>) -> Self {
        Self {
            registry,
            pv,
            ended,
            started: false,
        }
    }
}

impl Drop for Registered<'_> {
    fn drop(&mut self) {
        if !self.started
            && let Err(e) = self.registry.unregister_pv(self.pv, self.ended.as_ref())
        {
            warn!(
                pv = self.pv,
                "row of a PV that did not start not removed: {e:#}"
            );
        }
    }
}

/// An archive request from its start until it registers the PV: the
/// window `abortArchivingPV` can end (Java `MgmtRuntimeState.abortPVWorkflow`).
struct PendingArchive {
    phase: AtomicU8,
    aborted: CancellationToken,
}

const PENDING_CONNECTING: u8 = 0;
const PENDING_COMMITTED: u8 = 1;
const PENDING_ABORTED: u8 = 2;
const PENDING_SHELVED: u8 = 3;

impl PendingArchive {
    fn new() -> Self {
        Self {
            phase: AtomicU8::new(PENDING_CONNECTING),
            aborted: CancellationToken::new(),
        }
    }

    /// Run the request's connect step, ending it early on an abort. A
    /// step that fails is a [`NotConnected`].
    async fn connecting<T>(
        &self,
        pv_name: &str,
        step: impl std::future::Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        let step = async {
            step.await
                .map_err(|e| anyhow::Error::new(NotConnected(format!("{e:#}"))))
        };
        self.until_aborted(pv_name, step).await
    }

    /// `fut`, ended early on an abort.
    async fn until_aborted<T>(
        &self,
        pv_name: &str,
        fut: impl std::future::Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        tokio::select! {
            _ = self.aborted.cancelled() => anyhow::bail!("archive request for {pv_name} aborted"),
            r = fut => r,
        }
    }

    /// Pass the point an abort can stop; fails if one came first.
    fn commit(&self, pv_name: &str) -> anyhow::Result<()> {
        self.phase
            .compare_exchange(
                PENDING_CONNECTING,
                PENDING_COMMITTED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(drop)
            .map_err(|_| anyhow::anyhow!("archive request for {pv_name} aborted"))
    }

    /// Back before [`Self::commit`], for an attempt that passed it and
    /// failed: the request is tried again, and an abort can stop it.
    fn reopen(&self) {
        let _ = self.phase.compare_exchange(
            PENDING_COMMITTED,
            PENDING_CONNECTING,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// Leave the request stored for the next start; fails if an abort
    /// came first, so that an abort answered done is never kept.
    fn shelve(&self) -> bool {
        self.phase
            .compare_exchange(
                PENDING_CONNECTING,
                PENDING_SHELVED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// Whether this call ended the request.
    fn abort(&self) -> bool {
        let ended = self
            .phase
            .compare_exchange(
                PENDING_CONNECTING,
                PENDING_ABORTED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok();
        if ended {
            self.aborted.cancel();
        }
        ended
    }
}

/// An archive request's PV did not connect: Java keeps the request and
/// tries again.
#[derive(Debug)]
struct NotConnected(String);

impl std::fmt::Display for NotConnected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NotConnected {}

/// The PV already runs a channel here.
#[derive(Debug)]
struct AlreadyArchiving(String);

impl AlreadyArchiving {
    fn error(pv: &str) -> anyhow::Error {
        Self(format!("PV {pv} is already being archived")).into()
    }
}

impl std::fmt::Display for AlreadyArchiving {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for AlreadyArchiving {}

/// How often a kept archive request tries its PV again (Java's
/// `archivePVWorkflowTickSeconds`).
const ARCHIVE_RETRY: Duration = Duration::from_secs(10);

/// How long a kept archive request is tried before it is given up (Java's
/// `abortArchiveWorkflowInMins` default).
const ARCHIVE_GIVE_UP: Duration = Duration::from_secs(24 * 3600);

/// RAII guard that removes a key from `pending_archives` on drop,
/// ensuring cleanup even if the owning future is cancelled.
struct PendingGuard {
    map: Arc<DashMap<String, Arc<PendingArchive>>>,
    key: String,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.map.remove(&self.key);
    }
}

/// Manages EPICS Channel Access + pvAccess connections and dispatches
/// archived samples to storage.
pub struct ChannelManager {
    /// The CA client context.
    ca_client: CaClient,
    /// The PVA client context (lazily used only when a PV's registry
    /// row carries `Protocol::Pva`).
    pva_client: PvaClient,
    /// Active channels: PV name → handle with cancellation.
    channels: DashMap<String, PvHandle>,
    /// PVs whose archive request has not registered them: connecting, or
    /// kept and retried. Prevents TOCTOU races where two concurrent
    /// `archive_pv` calls could double-subscribe the same PV.
    pending_archives: Arc<DashMap<String, Arc<PendingArchive>>>,
    /// Per-PV mutex serialising archive/pause/resume/stop/destroy on a single
    /// PV. Without this, e.g. `pause_pv` racing with `resume_pv` can leave
    /// the registry status and the channel map disagreeing.
    op_locks: DashMap<String, Arc<tokio::sync::Mutex<()>>>,
    /// PV metadata registry.
    registry: Arc<PvRegistry>,
    /// Sample sender for the write thread.
    sample_tx: mpsc::Sender<PvSample>,
    /// Optional policy configuration.
    policy: Option<PolicyConfig>,
    /// Per-site IOC drift bound (Java parity 6538631).
    server_ioc_drift_secs: u64,
    /// Every sample producer (monitor loops, PVA refresh tasks) and
    /// kept archive request is spawned through this tracker so
    /// [`Self::shutdown`] can wait for all of them to exit.
    tasks: TaskTracker,
    /// `true` once [`Self::shutdown`] ran. A start holds the read side
    /// while it spawns; shutdown takes the write side to flip it, so no
    /// producer can be spawned after the sweep that cancels them.
    lifecycle: tokio::sync::RwLock<bool>,
    /// Per-PV counters for the life of the process, so a pause and
    /// resume continue the PV's statistics and ordering high-water
    /// (see [`Self::task_counters`]). `destroy_pv` removes the entry.
    /// Shared with the stop transitions, which run in their own tasks.
    counters: Arc<DashMap<String, Arc<PvCounters>>>,
    /// Cancelled by [`Self::shutdown`]: ends the tasks that retry kept
    /// archive requests, leaving the requests stored.
    closing: CancellationToken,
}

/// Some PVs' operation locks, held: no archive, pause, resume, stop or
/// destroy of those PVs runs until the hold drops, but
/// [`ChannelManager::pause_pv_held`] and [`ChannelManager::destroy_pv_held`]
/// under it.
#[derive(Default)]
pub struct PvOpsHeld {
    guards: std::collections::HashMap<String, Arc<tokio::sync::OwnedMutexGuard<()>>>,
}

impl PvOpsHeld {
    fn guard(&self, pv_name: &str) -> anyhow::Result<Arc<tokio::sync::OwnedMutexGuard<()>>> {
        match self.guards.get(pv_name) {
            Some(guard) => Ok(guard.clone()),
            None => anyhow::bail!("{pv_name}: its operations are not held"),
        }
    }
}

/// A sample ready to be written to storage. Built only through
/// [`PvSample::new`], which registers it in its PV's in-flight count.
pub struct PvSample {
    pub pv_name: String,
    pub dbr_type: ArchDbType,
    pub sample: ArchiverSample,
    pub element_count: Option<i32>,
    /// Counter handle used by the write loop to record timestamp
    /// drops. None on samples produced before counter support was
    /// wired up — write_loop tolerates the absence.
    pub counters: Option<Arc<PvCounters>>,
    /// `None` for a sample no link let through: it carries no
    /// connection fields.
    stamp: Option<Stamp>,
    /// Released when the sample is dropped, on whichever path.
    _in_flight: InFlight,
}

impl PvSample {
    pub fn new(
        pv_name: String,
        dbr_type: ArchDbType,
        sample: ArchiverSample,
        element_count: Option<i32>,
        counters: Option<Arc<PvCounters>>,
    ) -> Self {
        Self::build(pv_name, dbr_type, sample, element_count, counters, None)
    }

    fn from_link(
        pv_name: String,
        dbr_type: ArchDbType,
        sample: ArchiverSample,
        element_count: Option<i32>,
        counters: Option<Arc<PvCounters>>,
        stamp: Stamp,
    ) -> Self {
        let stamp = Some(stamp);
        Self::build(pv_name, dbr_type, sample, element_count, counters, stamp)
    }

    fn build(
        pv_name: String,
        dbr_type: ArchDbType,
        sample: ArchiverSample,
        element_count: Option<i32>,
        counters: Option<Arc<PvCounters>>,
        stamp: Option<Stamp>,
    ) -> Self {
        let _in_flight = InFlight::new(counters.clone());
        Self {
            pv_name,
            dbr_type,
            sample,
            element_count,
            counters,
            stamp,
            _in_flight,
        }
    }
}

/// One unit of `PvCounters::in_flight`, held by a [`PvSample`] from
/// construction until the sample is dropped: after its append
/// returned, when a shard gate refuses it, when the dispatcher or a
/// dead shard drops it, when a newer sample replaces it in an
/// [`OverflowSlot`], or when the queue is abandoned at shutdown.
/// Accounting by ownership instead of at each of those sites is what
/// keeps the count exact.
struct InFlight(Option<Arc<PvCounters>>);

impl InFlight {
    fn new(counters: Option<Arc<PvCounters>>) -> Self {
        if let Some(c) = &counters {
            c.in_flight.fetch_add(1, Ordering::SeqCst);
        }
        Self(counters)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(c) = &self.0
            && c.in_flight.fetch_sub(1, Ordering::SeqCst) == 1
        {
            c.settled.notify_waiters();
        }
    }
}

impl ChannelManager {
    pub async fn new(
        registry: Arc<PvRegistry>,
        policy: Option<PolicyConfig>,
    ) -> anyhow::Result<(Self, mpsc::Receiver<PvSample>)> {
        Self::new_with_drift(registry, policy, 30 * 60).await
    }

    /// Construct with an explicit IOC drift bound. Java parity (6538631):
    /// keeps tests + sites that don't surface `EngineConfig` on the
    /// existing default while letting the daemon plumb a configured value.
    pub async fn new_with_drift(
        registry: Arc<PvRegistry>,
        policy: Option<PolicyConfig>,
        server_ioc_drift_secs: u64,
    ) -> anyhow::Result<(Self, mpsc::Receiver<PvSample>)> {
        let ca_client = CaClient::new().await.map_err(|e| anyhow::anyhow!("{e}"))?;
        let pva_client = PvaClient::new().map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(Self::new_with_clients(
            registry,
            policy,
            server_ioc_drift_secs,
            ca_client,
            pva_client,
        ))
    }

    /// Construct over caller-built clients, so where they search is not
    /// taken from the `EPICS_CA_*` / `EPICS_PVA_*` environment alone.
    pub fn new_with_clients(
        registry: Arc<PvRegistry>,
        policy: Option<PolicyConfig>,
        server_ioc_drift_secs: u64,
        ca_client: CaClient,
        pva_client: PvaClient,
    ) -> (Self, mpsc::Receiver<PvSample>) {
        let (tx, rx) = mpsc::channel(SAMPLE_CHANNEL_CAPACITY);

        // A row written for a name ends its kept archive request, by
        // whatever path the row came; the request held here ends with it.
        let pending_archives: Arc<DashMap<String, Arc<PendingArchive>>> = Arc::new(DashMap::new());
        let pending = Arc::downgrade(&pending_archives);
        registry.on_archive_request_ended(move |pv| {
            let request = pending
                .upgrade()
                .and_then(|p| p.get(pv).map(|r| r.value().clone()));
            if let Some(request) = request {
                request.abort();
            }
        });

        let mgr = Self {
            ca_client,
            pva_client,
            channels: DashMap::new(),
            pending_archives,
            op_locks: DashMap::new(),
            registry,
            sample_tx: tx,
            policy,
            server_ioc_drift_secs,
            tasks: TaskTracker::new(),
            lifecycle: tokio::sync::RwLock::new(false),
            closing: CancellationToken::new(),
            counters: Arc::new(DashMap::new()),
        };

        (mgr, rx)
    }

    /// Get-or-insert the per-PV operation mutex, taken through
    /// [`Self::lock_op`]; holding the entry guard (via
    /// `entry().or_insert_with`) across the await would deadlock the
    /// DashMap shard.
    fn op_lock(&self, pv_name: &str) -> Arc<tokio::sync::Mutex<()>> {
        if let Some(existing) = self.op_locks.get(pv_name) {
            return existing.clone();
        }
        self.op_locks
            .entry(pv_name.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Take the PV's op lock, waiting at most [`QUIESCE_TIMEOUT`]. A stop
    /// transition draining a stalled store holds the lock for the whole
    /// stall (see [`Self::stop_and_finalize`]); a start, resume or
    /// further transition queued behind it gets an error after the
    /// bound instead of waiting the stall out.
    async fn lock_op(&self, pv_name: &str) -> anyhow::Result<tokio::sync::OwnedMutexGuard<()>> {
        match tokio::time::timeout(QUIESCE_TIMEOUT, self.op_lock(pv_name).lock_owned()).await {
            Ok(guard) => Ok(guard),
            Err(_) => anyhow::bail!(
                "{pv_name}: another operation on this PV is still in progress \
                 after {QUIESCE_TIMEOUT:?}"
            ),
        }
    }

    /// Hold `pvs`' operation locks, taken in name order, each waiting at
    /// most [`QUIESCE_TIMEOUT`].
    pub async fn hold_ops(&self, pvs: &[&str]) -> anyhow::Result<PvOpsHeld> {
        let mut names: Vec<&str> = pvs.to_vec();
        names.sort_unstable();
        names.dedup();
        let mut held = PvOpsHeld::default();
        for pv in names {
            let guard = self.lock_op(pv).await?;
            held.guards.insert(pv.to_string(), Arc::new(guard));
        }
        Ok(held)
    }

    /// Stop every sample producer and wait for them to exit. The binary
    /// calls this before the write pool is told to drain, so the queue
    /// tail the pool moves to disk is the whole tail: a producer still
    /// sending during the drain lost those samples, uncounted, once the
    /// pool's receiver went away. Starts requested after this point are
    /// refused; the PV handles (and their counters) stay visible.
    pub async fn shutdown(&self) {
        self.closing.cancel();
        {
            let mut closed = self.lifecycle.write().await;
            *closed = true;
            for entry in self.channels.iter() {
                entry.value().stop();
            }
        }
        self.tasks.close();
        self.tasks.wait().await;
    }

    /// Counters for an archiving task. A PV's counters are kept for
    /// the life of the process: a resumed task continues the ordering
    /// high-water, so the current value CA and PVA redeliver on
    /// connect, whose timestamp the previous task already stored, is
    /// dropped rather than stored a second time. The first task for a
    /// PV in this process starts from the registry's committed
    /// `last_timestamp`; the shard that owns the PV replaces it with
    /// the store's tail at the PV's first sample (`seed_ordering_gate`),
    /// off the restore path and one PV at a time.
    fn task_counters(&self, record: &PvRecord) -> Arc<PvCounters> {
        self.counters
            .entry(record.pv_name.clone())
            .or_insert_with(|| {
                let counters = PvCounters::default();
                if let Some(ts) = record.last_timestamp {
                    counters
                        .ordering_last_ts_nanos
                        .store(unix_nanos(ts), Ordering::Relaxed);
                }
                Arc::new(counters)
            })
            .clone()
    }

    /// Spawn a task of one PV generation: tracked by `pv_tasks` so
    /// [`Self::stop_and_finalize`] can wait for it, and by `self.tasks` for
    /// [`Self::shutdown`].
    fn spawn_pv_task(
        &self,
        pv_tasks: &TaskTracker,
        fut: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        self.tasks.spawn(pv_tasks.track_future(fut));
    }

    /// Restore all active PVs from the registry (called on startup).
    ///
    /// `pvs_by_status(Active)` already filters out alias rows (they carry
    /// `status='alias'`), but we re-check `alias_for.is_some()` here so a
    /// future schema change can't silently re-introduce double-archiving
    /// of the underlying IOC PV.
    pub async fn restore_from_registry(&self) -> anyhow::Result<u64> {
        let active_pvs = self.registry.pvs_by_status(PvStatus::Active)?;
        let total = active_pvs.len() as u64;
        info!(total, "Restoring PVs from registry");

        let mut restored = 0u64;
        for record in active_pvs {
            if record.alias_for.is_some() {
                warn!(
                    pv = record.pv_name,
                    target = record.alias_for.as_deref(),
                    "Skipping alias row in restore; aliases are routed, not archived"
                );
                continue;
            }
            if let Err(e) = self.start_archiving_internal(&record).await {
                warn!(pv = record.pv_name, "Failed to restore PV: {e}");
                self.registry.set_status(&record.pv_name, PvStatus::Error)?;
            } else {
                restored += 1;
            }
        }
        metrics::gauge!("archiver_pvs_active").set(restored as f64);
        if restored < total {
            warn!(
                restored,
                failed = total - restored,
                "Some PVs failed to restore"
            );
        }

        Ok(restored)
    }

    /// Start archiving a new PV. A PV that does not connect keeps its
    /// request, tried again until it connects, is aborted, or
    /// [`ARCHIVE_GIVE_UP`] passes (Java's archive PV workflow).
    pub async fn archive_pv(
        self: &Arc<Self>,
        pv_name: &str,
        requested: &RequestedSampling,
        protocol: impl Into<RequestedProtocol>,
    ) -> anyhow::Result<Archived> {
        let protocol = protocol.into();
        let Some((pending, claim)) = self.claim_archive(pv_name) else {
            return Ok(Archived::AlreadySubmitted);
        };
        // Java answers a PV it holds "Already submitted" as the request
        // comes (ArchivePVAction.java:277-300): not after the op lock,
        // which a reassign or delete may hold until the PV is gone.
        if self.channels.contains_key(pv_name) || self.registry.get_pv(pv_name)?.is_some() {
            return Ok(Archived::AlreadySubmitted);
        }
        match self
            .attempt_archive(pv_name, requested, protocol, &pending, false)
            .await
        {
            Ok(()) => Ok(Archived::Started),
            Err(e) if e.is::<AlreadyArchiving>() => Ok(Archived::AlreadySubmitted),
            // Java's archive workflow is for a PV it holds no record of;
            // one registered while this request connected is not kept.
            Err(e) if e.is::<NotConnected>() && self.registry.get_pv(pv_name)?.is_none() => {
                let requested_at = self
                    .registry
                    .put_archive_request(pv_name, requested, protocol)?;
                info!(pv = pv_name, "{e:#}; keeping the archive request");
                self.keep_archive_request(
                    ArchiveRequest {
                        pv_name: pv_name.to_string(),
                        sampling: requested.clone(),
                        protocol,
                        requested_at,
                    },
                    pending,
                    claim,
                );
                Ok(Archived::Kept)
            }
            Err(e) => Err(e),
        }
    }

    /// Resume the archive requests a previous run kept, as Java restarts
    /// its archive PV workflows. How many.
    pub fn resume_archive_requests(self: &Arc<Self>) -> anyhow::Result<usize> {
        let mut count = 0;
        for request in self.registry.archive_requests()? {
            let Some((pending, claim)) = self.claim_archive(&request.pv_name) else {
                continue;
            };
            self.keep_archive_request(request, pending, claim);
            count += 1;
        }
        Ok(count)
    }

    /// Claim `pv_name` for an archive request, `None` if another holds
    /// it: before the op lock, so a second request for the PV is
    /// answered rather than queued where an abort cannot reach it (Java
    /// ArchivePVAction answers it "Already submitted"). The guard frees
    /// the claim even if its owner is cancelled.
    fn claim_archive(&self, pv_name: &str) -> Option<(Arc<PendingArchive>, PendingGuard)> {
        let pending = Arc::new(PendingArchive::new());
        match self.pending_archives.entry(pv_name.to_string()) {
            dashmap::mapref::entry::Entry::Occupied(_) => return None,
            dashmap::mapref::entry::Entry::Vacant(v) => {
                v.insert(pending.clone());
            }
        }
        let claim = PendingGuard {
            map: self.pending_archives.clone(),
            key: pv_name.to_string(),
        };
        Some((pending, claim))
    }

    /// One try at an archive request, `kept` or a first: connect,
    /// register, start.
    async fn attempt_archive(
        &self,
        pv_name: &str,
        requested: &RequestedSampling,
        protocol: RequestedProtocol,
        pending: &PendingArchive,
        kept: bool,
    ) -> anyhow::Result<()> {
        // Serialise with pause/resume/stop/destroy on the same PV.
        let _g = pending
            .until_aborted(pv_name, self.lock_op(pv_name))
            .await?;
        // Java answers a PV it holds a record of "Already submitted",
        // paused or not (ArchivePVAction.java:277-300). A row for the
        // name ends its stored request, so a kept request without one
        // saw its PV registered here, if since deleted too.
        if self.channels.contains_key(pv_name)
            || self.registry.get_pv(pv_name)?.is_some()
            || (kept && !self.registry.has_archive_request(pv_name)?)
        {
            return Err(AlreadyArchiving::error(pv_name));
        }
        let protocol = protocol.protocol();

        let attempt = match protocol {
            Protocol::Ca => self.archive_pv_inner(pv_name, requested, pending).await,
            Protocol::Pva => self.archive_pv_inner_pva(pv_name, requested, pending).await,
        };
        if attempt.is_err() {
            pending.reopen();
        }
        attempt
    }

    /// Try a kept archive request each time its PV answers until it is
    /// archived, registered otherwise, the request is aborted, or
    /// [`ARCHIVE_GIVE_UP`] passes; then the stored request is forgotten.
    /// At shutdown the request stays stored, for the next start.
    fn keep_archive_request(
        self: &Arc<Self>,
        request: ArchiveRequest,
        pending: Arc<PendingArchive>,
        claim: PendingGuard,
    ) {
        let mgr = Arc::clone(self);
        self.tasks.spawn(async move {
            let _claim = claim;
            let pv = request.pv_name.as_str();
            let protocol = request.protocol.protocol();
            // From this start, not the stored request's: Java's workflow
            // restarts its clock (`metaInfoRequestedSubmitted`) on a restart.
            let give_up = tokio::time::sleep(ARCHIVE_GIVE_UP);
            tokio::pin!(give_up);
            let mut tried = false;
            loop {
                let answered = async {
                    if tried {
                        tokio::time::sleep(ARCHIVE_RETRY).await;
                    }
                    mgr.wait_answering(pv, protocol).await;
                };
                // An abort answered done ends the request, a shutdown
                // under way or not.
                tokio::select! {
                    biased;
                    _ = pending.aborted.cancelled() => {
                        info!(pv, "Archive request aborted");
                        break;
                    }
                    _ = mgr.closing.cancelled() => {
                        if pending.shelve() {
                            return;
                        }
                        info!(pv, "Archive request aborted");
                        break;
                    }
                    _ = &mut give_up => {
                        warn!(
                            pv,
                            "Archive request given up: not connected in {ARCHIVE_GIVE_UP:?}"
                        );
                        break;
                    }
                    () = answered => {}
                }
                tried = true;
                match mgr
                    .attempt_archive(pv, &request.sampling, request.protocol, &pending, true)
                    .await
                {
                    Ok(()) => break,
                    Err(_) if pending.aborted.is_cancelled() => {
                        info!(pv, "Archive request aborted");
                        break;
                    }
                    Err(e) if mgr.closing.is_cancelled() => {
                        if pending.shelve() {
                            info!(pv, "Archive request kept for the next start: {e:#}");
                            return;
                        }
                        info!(pv, "Archive request aborted");
                        break;
                    }
                    Err(e) if e.is::<AlreadyArchiving>() => {
                        info!(pv, "Archive request ended: the PV was registered meanwhile");
                        break;
                    }
                    Err(e) if e.is::<NotConnected>() => debug!(pv, "{e:#}; retrying"),
                    // Java's workflow logs a step that failed and tries it
                    // again at its next tick, until it is given up.
                    Err(e) => warn!(pv, "{e:#}; retrying"),
                }
            }
            if let Err(e) = mgr.registry.remove_archive_request(pv) {
                warn!(pv, "Failed to forget the archive request: {e:#}");
            }
        });
    }

    /// Wait until `pv_name` answers over `protocol`. One channel serves
    /// the whole wait, so the client's search backs off as for any
    /// long-lived channel (Java's `MetaGet` holds its channel too); a new
    /// channel per try restarts the fast search steps.
    async fn wait_answering(&self, pv_name: &str, protocol: Protocol) {
        match protocol {
            Protocol::Ca => {
                let channel = self.ca_client.create_channel(pv_name);
                while channel.wait_connected(ARCHIVE_GIVE_UP).await.is_err() {
                    tokio::time::sleep(ARCHIVE_RETRY).await;
                }
            }
            // The client keeps a PV's channel by name between tries.
            Protocol::Pva => loop {
                let connect =
                    tokio::time::timeout(CA_CONNECT_TIMEOUT, self.pva_client.pvconnect(pv_name));
                if let Ok(Ok(_)) = connect.await {
                    return;
                }
                tokio::time::sleep(ARCHIVE_RETRY).await;
            },
        }
    }

    /// Whether an archive request for `pv_name` has not registered it yet.
    pub fn archive_requested(&self, pv_name: &str) -> bool {
        self.pending_archives.contains_key(pv_name)
    }

    /// End `pv_name`'s archive request if it has not registered the PV
    /// yet; whether it did.
    pub fn abort_pending_archive(&self, pv_name: &str) -> bool {
        self.pending_archives
            .get(pv_name)
            .is_some_and(|p| p.abort())
    }

    /// The mode to archive `pv_name` with, and the name of the policy
    /// that matched it.
    fn sampling_for(
        &self,
        pv_name: &str,
        requested: &RequestedSampling,
    ) -> anyhow::Result<(SampleMode, Option<String>)> {
        let policy = self.policy.as_ref().and_then(|p| p.find_policy(pv_name));
        let mode = match (requested, policy) {
            (RequestedSampling::Explicit(mode), _) | (RequestedSampling::Fallback(mode), None) => {
                mode.clone()
            }
            (RequestedSampling::Fallback(_), Some(p)) => p.to_sample_mode()?,
        };
        Ok((mode, policy.map(|p| p.policy_name().to_string())))
    }

    /// Inner implementation of archive_pv, separated for cleanup safety.
    async fn archive_pv_inner(
        &self,
        pv_name: &str,
        requested: &RequestedSampling,
        pending: &PendingArchive,
    ) -> anyhow::Result<()> {
        // Re-check after acquiring the pending slot (another task may have completed).
        if self.channels.contains_key(pv_name) {
            return Err(AlreadyArchiving::error(pv_name));
        }

        let (effective_mode, matched_policy_name) = self.sampling_for(pv_name, requested)?;

        // Connect to discover the native type.
        let info = pending
            .connecting(pv_name, async {
                let channel = self.ca_client.create_channel(pv_name);
                channel
                    .wait_connected(CA_CONNECT_TIMEOUT)
                    .await
                    .map_err(|e| anyhow::anyhow!("Failed to connect to {pv_name}: {e}"))?;
                self.ca_client
                    .cainfo(pv_name)
                    .await
                    .map_err(|e| anyhow::anyhow!("Failed to get info for {pv_name}: {e}"))
            })
            .await?;
        pending.commit(pv_name)?;

        let dbr_type = dbr_field_to_arch_type(info.native_type);
        let element_count = info.element_count as i32;

        // Register in SQLite. (CA path — PVA acquisition uses a separate
        // entry point, so this branch is always Protocol::Ca.)
        let ended = self
            .registry
            .register_pv(pv_name, dbr_type, &effective_mode, element_count)?;
        let registered = Registered::new(&self.registry, pv_name, ended);
        // Java parity (b30f1a6): persist the matched policy's stable name so
        // audit / metrics paths know which policy governed this archive.
        if let Some(ref name) = matched_policy_name {
            self.registry.update_policy_name(pv_name, Some(name))?;
        }

        let record = self.start_registered(registered).await?;

        metrics::gauge!("archiver_pvs_active").increment(1.0);
        info!(
            pv = pv_name,
            dbr_type = ?record.dbr_type,
            element_count,
            "Started archiving"
        );
        Ok(())
    }

    /// PVA equivalent of [`Self::archive_pv_inner`]. Connects via the
    /// pvAccess client, infers archive type from a one-shot pvget, then
    /// hands off to a `monitor_loop_pva` that mirrors the CA monitor
    /// loop's lifecycle (samples → write_loop, cancel_token shutdown).
    async fn archive_pv_inner_pva(
        &self,
        pv_name: &str,
        requested: &RequestedSampling,
        pending: &PendingArchive,
    ) -> anyhow::Result<()> {
        if self.channels.contains_key(pv_name) {
            return Err(AlreadyArchiving::error(pv_name));
        }

        let (effective_mode, matched_policy_name) = self.sampling_for(pv_name, requested)?;

        // Connect + introspect: a one-shot pvget tells us the value
        // shape. We rely on it instead of a `cainfo` analogue because
        // PVA channels carry their type only via fetched data.
        let initial = pending
            .connecting(pv_name, async {
                let connect =
                    tokio::time::timeout(CA_CONNECT_TIMEOUT, self.pva_client.pvconnect(pv_name))
                        .await
                        .map_err(|_| anyhow::anyhow!("PVA connect to {pv_name} timed out"))?
                        .map_err(|e| {
                            anyhow::anyhow!("Failed to connect to {pv_name} via PVA: {e}")
                        })?;
                debug!(pv = pv_name, server = %connect, "PVA channel connected");

                // pvget_full (not pvget) so the introspection round-trips
                // alongside the value: every PVA read in this crate goes
                // through a desc-aware API, matching the no-fallback invariant
                // enforced by `pv_field_scalar_to_archiver`. The same op_get
                // wire op underlies both, so this is a free strengthening.
                tokio::time::timeout(CA_CONNECT_TIMEOUT, self.pva_client.pvget_full(pv_name))
                    .await
                    .map_err(|_| anyhow::anyhow!("PVA pvget for {pv_name} timed out"))?
                    .map_err(|e| anyhow::anyhow!("Failed to pvget {pv_name}: {e}"))
            })
            .await?;
        pending.commit(pv_name)?;
        let (dbr_type, element_count) =
            pv_field_to_arch_db_type(&initial.value, &initial.introspection).ok_or_else(|| {
                anyhow::anyhow!("PV {pv_name}: empty PVA scalar-array; cannot infer element type")
            })?;

        // Register with Pva flag.
        let ended = self.registry.register_pv_with_protocol(
            pv_name,
            dbr_type,
            &effective_mode,
            element_count,
            Protocol::Pva,
        )?;
        let registered = Registered::new(&self.registry, pv_name, ended);
        if let Some(ref name) = matched_policy_name {
            self.registry.update_policy_name(pv_name, Some(name))?;
        }
        // Persist PREC/EGU extracted from the same pvget — equivalent
        // to the CA path's DBR_CTRL refresh. Non-fatal on error.
        let (prec, egu) = pv_field_extract_display(&initial.value);
        if (prec.is_some() || egu.is_some())
            && let Err(e) = self
                .registry
                .update_metadata(pv_name, prec.as_deref(), egu.as_deref())
        {
            debug!(pv = pv_name, "Failed to persist PVA PREC/EGU: {e}");
        }

        self.start_registered(registered).await?;

        metrics::gauge!("archiver_pvs_active").increment(1.0);
        info!(
            pv = pv_name,
            ?dbr_type,
            element_count,
            protocol = "pva",
            "Started archiving"
        );
        Ok(())
    }

    /// Start the PV an archive request just registered.
    async fn start_registered(&self, mut registered: Registered<'_>) -> anyhow::Result<PvRecord> {
        let pv_name = registered.pv;
        let record = self
            .registry
            .get_pv(pv_name)?
            .ok_or_else(|| anyhow::anyhow!("PV {pv_name} not found in registry"))?;
        self.start_archiving_internal(&record).await?;
        registered.started = true;
        Ok(record)
    }

    /// Internal: start a subscription for a PV record. Routes by
    /// `record.protocol`; the CA branch keeps the historical behaviour,
    /// the PVA branch goes through `start_archiving_internal_pva`.
    async fn start_archiving_internal(&self, record: &PvRecord) -> anyhow::Result<()> {
        // Held until the producer is spawned: `shutdown` cannot sweep
        // between the check and the spawn.
        let lifecycle = self.lifecycle.read().await;
        if *lifecycle {
            anyhow::bail!(
                "channel manager is shut down; refusing to start {}",
                record.pv_name
            );
        }
        if let Some(target) = &record.alias_for {
            anyhow::bail!(
                "{} is an alias of {target}; only {target} is archived",
                record.pv_name
            );
        }
        if record.protocol == Protocol::Pva {
            return self.start_archiving_internal_pva(record).await;
        }
        let pv_name = record.pv_name.clone();
        let dbr_type = record.dbr_type;
        let element_count = record.element_count;
        let channel = self.ca_client.create_channel(&pv_name);
        let cancel_token = CancellationToken::new();
        let extras: Arc<ExtraFieldsCache> = Arc::new(DashMap::new());
        let field_tokens: Arc<DashMap<String, CancellationToken>> = Arc::new(DashMap::new());
        let update_lock = Arc::new(tokio::sync::Mutex::new(()));
        let counters = self.task_counters(record);
        let link = Arc::new(Link::new(
            counters.clone(),
            record.sample_mode.scan_period(),
        ));
        let pv_tasks = TaskTracker::new();

        // Hold update_lock around the whole insert+spawn block so a
        // concurrent update_archive_fields can't observe the empty
        // field_tokens map and spawn its own copies of the same fields
        // before we get to the spawn loop. update_archive_fields acquires
        // the same update_lock before mutating tokens.
        let _guard = update_lock.lock().await;

        self.channels.insert(
            pv_name.clone(),
            PvHandle {
                channel: Some(channel.clone()),
                cancel_token: cancel_token.clone(),
                dbr_type,
                link: link.clone(),
                extras: extras.clone(),
                field_tokens: field_tokens.clone(),
                update_lock: update_lock.clone(),
                counters: counters.clone(),
                tasks: pv_tasks.clone(),
            },
        );

        // Start one monitor task per archive_field with a child cancel token,
        // tracked so update_archive_fields can stop individual fields.
        for field in &record.archive_fields {
            let child = cancel_token.child_token();
            field_tokens.insert(field.clone(), child.clone());
            self.spawn_extra_field_monitor(
                &pv_tasks,
                &pv_name,
                field,
                extras.clone(),
                child,
                counters.clone(),
            );
        }
        metrics::gauge!("archiver_extra_field_tasks").increment(record.archive_fields.len() as f64);
        drop(_guard);

        let tx = self.sample_tx.clone();
        let token = cancel_token.clone();
        let link_for_loop = link.clone();
        let extras_for_loop = extras.clone();
        let counters_for_loop = counters.clone();
        let registry_for_loop = self.registry.clone();
        let slot =
            self.spawn_overflow_drain(&pv_tasks, &pv_name, dbr_type, &link, &counters, &token);

        let drift = self.server_ioc_drift_secs;
        self.spawn_pv_task(&pv_tasks, async move {
            monitor_loop(
                pv_name,
                dbr_type,
                element_count,
                channel,
                tx,
                slot,
                token,
                link_for_loop,
                registry_for_loop,
                extras_for_loop,
                counters_for_loop,
                drift,
            )
            .await;
        });

        Ok(())
    }

    /// PVA equivalent of `start_archiving_internal`. Spawns a single
    /// callback-driven monitor task. `pvmonitor_handle` reconnects on
    /// its own only across circuit loss; a server-side stream end
    /// (`Finished`, fatal/remote error) ends its reactor task, and
    /// `monitor_loop_pva` re-subscribes from there. PVA records use
    /// `channel: None` on the [`PvHandle`]
    /// and skip per-field "extras" subscriptions (`.HIHI`/`.LOLO`/…)
    /// since pvAccess wraps those in the NTScalar value structure
    /// rather than separate channels.
    async fn start_archiving_internal_pva(&self, record: &PvRecord) -> anyhow::Result<()> {
        let pv_name = record.pv_name.clone();
        let dbr_type = record.dbr_type;
        let element_count = record.element_count;
        let cancel_token = CancellationToken::new();
        let extras: Arc<ExtraFieldsCache> = Arc::new(DashMap::new());
        let field_tokens: Arc<DashMap<String, CancellationToken>> = Arc::new(DashMap::new());
        let update_lock = Arc::new(tokio::sync::Mutex::new(()));
        let counters = self.task_counters(record);
        let link = Arc::new(Link::new(
            counters.clone(),
            record.sample_mode.scan_period(),
        ));
        let pv_tasks = TaskTracker::new();

        self.channels.insert(
            pv_name.clone(),
            PvHandle {
                channel: None,
                cancel_token: cancel_token.clone(),
                dbr_type,
                link: link.clone(),
                extras: extras.clone(),
                field_tokens: field_tokens.clone(),
                update_lock,
                counters: counters.clone(),
                tasks: pv_tasks.clone(),
            },
        );

        let tx = self.sample_tx.clone();
        let pva_client = self.pva_client.clone();
        let token = cancel_token.clone();
        let link_for_loop = link.clone();
        let counters_for_loop = counters.clone();
        let drift = self.server_ioc_drift_secs;

        let slot =
            self.spawn_overflow_drain(&pv_tasks, &pv_name, dbr_type, &link, &counters, &token);
        let pv_name_loop = pv_name.clone();
        let archive_fields_loop = record.archive_fields.clone();
        let extras_for_loop = extras.clone();
        self.spawn_pv_task(&pv_tasks, async move {
            monitor_loop_pva(
                pv_name_loop,
                dbr_type,
                element_count,
                pva_client,
                tx,
                slot,
                token,
                link_for_loop,
                counters_for_loop,
                drift,
                archive_fields_loop,
                extras_for_loop,
            )
            .await;
        });

        // Keep PREC/EGU current after IOC restarts. Bound to the same
        // cancel_token so a stop / delete reaps every PVA-side task in
        // one go.
        {
            let pv_name = pv_name.clone();
            let pva_client = self.pva_client.clone();
            let registry = self.registry.clone();
            let cancel = cancel_token.clone();
            let counters_for_refresh = counters.clone();
            self.spawn_pv_task(&pv_tasks, async move {
                pva_metadata_refresh_loop(
                    pv_name,
                    pva_client,
                    registry,
                    cancel,
                    counters_for_refresh,
                )
                .await;
            });
        }

        Ok(())
    }

    /// Replace the archive_fields list for a running PV. Cancels per-field
    /// monitor tasks for fields that left the set, spawns fresh ones for
    /// fields that joined, and leaves unchanged fields running. Serialised
    /// per-PV by an async mutex so concurrent callers can't double-spawn.
    /// The main PV keeps running. A PVA PV reads its fields from its own
    /// structure through the subscription's pvRequest, so it is
    /// resubscribed with the new set instead.
    pub async fn update_archive_fields(
        &self,
        pv_name: &str,
        fields: &[String],
    ) -> anyhow::Result<()> {
        let _g = self.lock_op(pv_name).await?;
        self.update_archive_fields_locked(pv_name, fields).await
    }

    /// [`Self::update_archive_fields`] for a PV whose op lock `held` holds.
    pub async fn update_archive_fields_held(
        &self,
        held: &PvOpsHeld,
        pv_name: &str,
        fields: &[String],
    ) -> anyhow::Result<()> {
        let _g = held.guard(pv_name)?;
        self.update_archive_fields_locked(pv_name, fields).await
    }

    async fn update_archive_fields_locked(
        &self,
        pv_name: &str,
        fields: &[String],
    ) -> anyhow::Result<()> {
        // Persist first so a restart sees the new set even if the engine
        // half of the update fails partway through.
        self.registry.update_archive_fields(pv_name, fields)?;

        if self
            .registry
            .get_pv(pv_name)?
            .is_some_and(|r| r.protocol == Protocol::Pva)
        {
            return self.resubscribe_pva_locked(pv_name).await;
        }

        // If the PV isn't currently active there's nothing more to do —
        // start_archiving_internal will pick up the new fields on resume.
        let (parent_token, extras, field_tokens, update_lock, counters, pv_tasks) = {
            let Some(handle) = self.channels.get(pv_name) else {
                return Ok(());
            };
            (
                handle.cancel_token.clone(),
                handle.extras.clone(),
                handle.field_tokens.clone(),
                handle.update_lock.clone(),
                handle.counters.clone(),
                handle.tasks.clone(),
            )
        };

        // Serialise so two concurrent updates can't both decide the same
        // field is missing and spawn it twice.
        let _guard = update_lock.lock().await;

        let wanted: std::collections::HashSet<&str> = fields.iter().map(|s| s.as_str()).collect();

        // Cancel + drop tasks for fields that left the set. Removing the
        // entry from `field_tokens` also drops our handle on the child
        // token; the spawned task observes `cancelled()` and exits.
        let to_remove: Vec<String> = field_tokens
            .iter()
            .filter(|e| !wanted.contains(e.key().as_str()))
            .map(|e| e.key().clone())
            .collect();
        let removed_count = to_remove.len();
        for key in to_remove {
            if let Some((_, token)) = field_tokens.remove(&key) {
                token.cancel();
            }
            extras.remove(&key);
        }

        // Spawn tasks for fields newly added. Existing fields keep their
        // task and their last cached value.
        let mut added_count = 0usize;
        for f in fields {
            if !field_tokens.contains_key(f) {
                let child = parent_token.child_token();
                field_tokens.insert(f.clone(), child.clone());
                self.spawn_extra_field_monitor(
                    &pv_tasks,
                    pv_name,
                    f,
                    extras.clone(),
                    child,
                    counters.clone(),
                );
                added_count += 1;
            }
        }
        let net = added_count as i64 - removed_count as i64;
        if net != 0 {
            metrics::gauge!("archiver_extra_field_tasks").increment(net as f64);
        }
        Ok(())
    }

    /// Replace a running PVA PV's generation with one built from its
    /// registry record.
    /// The slot `pv_name`'s producer offers its samples to, with the task
    /// that queues what it parks and releases a scanned PV's held update.
    fn spawn_overflow_drain(
        &self,
        pv_tasks: &TaskTracker,
        pv_name: &str,
        dbr_type: ArchDbType,
        link: &Arc<Link>,
        counters: &Arc<PvCounters>,
        cancel: &CancellationToken,
    ) -> Arc<OverflowSlot> {
        let slot = OverflowSlot::new();
        let tx = self.sample_tx.clone();
        let release_due = {
            let (link, pv_name, tx, slot, counters) = (
                link.clone(),
                pv_name.to_string(),
                tx.clone(),
                slot.clone(),
                counters.clone(),
            );
            move || {
                link.due(|update| offer_update(update, &pv_name, dbr_type, &tx, &slot, &counters));
            }
        };
        self.spawn_pv_task(
            pv_tasks,
            drain_overflow_slot(
                slot.clone(),
                tx,
                cancel.clone(),
                link.scan_ticks(),
                release_due,
            ),
        );
        slot
    }

    async fn resubscribe_pva_locked(&self, pv_name: &str) -> anyhow::Result<()> {
        // Read before the old generation stops: past that point only a
        // shutdown, which stops every PV, can keep the new one out.
        let record = self
            .registry
            .get_pv(pv_name)?
            .ok_or_else(|| anyhow::anyhow!("PV {pv_name} not found in registry"))?;
        let Some((_key, old)) = self.channels.remove(pv_name) else {
            return Ok(());
        };
        old.stop();
        old.tasks.close();
        self.start_archiving_internal(&record).await
    }

    /// Stop the PV's tasks and, once nothing of it is in flight, run
    /// `finalize`: the tasks have exited and every sample they queued
    /// has been appended or dropped, so the store holds all the
    /// samples this task generation will ever produce and the registry
    /// status `finalize` commits describes the whole data set for a
    /// later rename, type change, reassign or delete.
    ///
    /// The transition is owned by a tracked task that holds the PV's
    /// op lock until `finalize` ran, so a caller that gives up after
    /// [`QUIESCE_TIMEOUT`] or is dropped mid-wait (the HTTP client went
    /// away) cannot leave the registry saying Active for a PV whose
    /// producers are stopped. The lock keeps resume and the other
    /// transitions out until then; the caller gets an error after the
    /// bound, and the status lands when the PV's queue drains.
    async fn stop_and_finalize(
        &self,
        pv_name: &str,
        finalize: impl Future<Output = anyhow::Result<()>> + Send + 'static,
    ) -> anyhow::Result<()> {
        let guard = Arc::new(self.lock_op(pv_name).await?);
        self.stop_and_finalize_under(pv_name, guard, finalize).await
    }

    /// [`Self::stop_and_finalize`] under the PV's op lock `guard`.
    async fn stop_and_finalize_under(
        &self,
        pv_name: &str,
        guard: Arc<tokio::sync::OwnedMutexGuard<()>>,
        finalize: impl Future<Output = anyhow::Result<()>> + Send + 'static,
    ) -> anyhow::Result<()> {
        // Nothing below awaits before the task owns the transition.
        let handle = self.channels.remove(pv_name).map(|(_key, handle)| handle);
        if let Some(handle) = &handle {
            let extra_count = handle.field_tokens.len() as f64;
            handle.stop();
            metrics::gauge!("archiver_pvs_active").decrement(1.0);
            if extra_count > 0.0 {
                metrics::gauge!("archiver_extra_field_tasks").decrement(extra_count);
            }
            handle.tasks.close();
        }
        let counters = self.counters.get(pv_name).map(|c| c.value().clone());
        let transition = self.tasks.spawn(async move {
            let _guard = guard;
            if let Some(handle) = handle {
                handle.tasks.wait().await;
            }
            if let Some(counters) = counters {
                counters.wait_in_flight().await;
            }
            finalize.await
        });
        match tokio::time::timeout(QUIESCE_TIMEOUT, transition).await {
            Ok(finished) => {
                finished.map_err(|e| anyhow::anyhow!("{pv_name}: stop transition failed: {e}"))?
            }
            Err(_) => anyhow::bail!(
                "{pv_name}: still quiescing after {QUIESCE_TIMEOUT:?}; \
                 the transition completes when the queue drains"
            ),
        }
    }

    /// Pause archiving for a PV. Returns once the PV has nothing in
    /// flight and is Paused (see [`Self::stop_and_finalize`]), so a
    /// `Paused` registry status means the store holds every sample the
    /// PV produced.
    pub async fn pause_pv(&self, pv_name: &str) -> anyhow::Result<()> {
        self.stop_and_finalize(pv_name, self.paused(pv_name)).await
    }

    /// [`Self::pause_pv`] for a PV whose op lock `held` holds.
    pub async fn pause_pv_held(&self, held: &PvOpsHeld, pv_name: &str) -> anyhow::Result<()> {
        self.stop_and_finalize_under(pv_name, held.guard(pv_name)?, self.paused(pv_name))
            .await
    }

    fn paused(&self, pv_name: &str) -> impl Future<Output = anyhow::Result<()>> + Send + 'static {
        let registry = self.registry.clone();
        let pv = pv_name.to_string();
        async move {
            registry.set_status(&pv, PvStatus::Paused)?;
            info!(pv = %pv, "Paused archiving");
            Ok(())
        }
    }

    /// Stop `pv_name`'s tasks and start them again from its registry row
    /// once nothing of the old ones is in flight. The transition owns the
    /// start, so a caller that gives up after [`QUIESCE_TIMEOUT`] still
    /// has the PV archiving when its queue drains, not left stopped.
    pub async fn restart_pv_held(
        self: &Arc<Self>,
        held: &PvOpsHeld,
        pv_name: &str,
    ) -> anyhow::Result<()> {
        let mgr = Arc::clone(self);
        let pv = pv_name.to_string();
        let restarted = async move {
            let record = mgr
                .registry
                .get_pv(&pv)?
                .ok_or_else(|| anyhow::anyhow!("PV {pv} not found in registry"))?;
            mgr.start_archiving_internal(&record).await?;
            metrics::gauge!("archiver_pvs_active").increment(1.0);
            info!(pv = %pv, "Restarted archiving");
            Ok(())
        };
        self.stop_and_finalize_under(pv_name, held.guard(pv_name)?, restarted)
            .await
    }

    /// Resume a paused PV. Only paused or error PVs can be resumed;
    /// calling resume on an already-active PV is a no-op (returns Ok).
    pub async fn resume_pv(&self, pv_name: &str) -> anyhow::Result<()> {
        let guard = Arc::new(self.lock_op(pv_name).await?);
        self.resume_pv_under(pv_name, guard).await
    }

    /// [`Self::resume_pv`] for a PV whose op lock `held` holds.
    pub async fn resume_pv_held(&self, held: &PvOpsHeld, pv_name: &str) -> anyhow::Result<()> {
        self.resume_pv_under(pv_name, held.guard(pv_name)?).await
    }

    async fn resume_pv_under(
        &self,
        pv_name: &str,
        guard: Arc<tokio::sync::OwnedMutexGuard<()>>,
    ) -> anyhow::Result<()> {
        let record = self
            .registry
            .get_pv(pv_name)?
            .ok_or_else(|| anyhow::anyhow!("PV {pv_name} not found in registry"))?;

        // Guard: if already active with a live task, nothing to do.
        if record.status == PvStatus::Active && self.channels.contains_key(pv_name) {
            info!(
                pv = pv_name,
                "PV is already actively archived, skipping resume"
            );
            return Ok(());
        }

        // Cancel any orphaned task to prevent duplicate subscriptions.
        if let Some((_key, handle)) = self.channels.remove(pv_name) {
            let extra_count = handle.field_tokens.len() as f64;
            handle.stop();
            if extra_count > 0.0 {
                metrics::gauge!("archiver_extra_field_tasks").decrement(extra_count);
            }
        }

        // Start the task first; only mark Active if it succeeds.
        self.start_archiving_internal(&record).await?;
        metrics::gauge!("archiver_pvs_active").increment(1.0);
        if let Err(e) = self.registry.set_status(pv_name, PvStatus::Active) {
            // Else the PV archives while the registry calls it paused.
            if let Err(stop) = self
                .stop_and_finalize_under(pv_name, guard, async { Ok(()) })
                .await
            {
                warn!(
                    pv = pv_name,
                    "Could not stop a resume the registry refused: {stop}"
                );
            }
            return Err(e);
        }
        info!(pv = pv_name, "Resumed archiving");
        Ok(())
    }

    /// Stop archiving a PV without removing it from the registry.
    /// Sets the PV status to Inactive (data retained, monitoring stopped).
    pub async fn stop_pv(&self, pv_name: &str) -> anyhow::Result<()> {
        let registry = self.registry.clone();
        let pv = pv_name.to_string();
        self.stop_and_finalize(pv_name, async move {
            registry.set_status(&pv, PvStatus::Inactive)?;
            info!(pv = %pv, "Stopped archiving (inactive)");
            Ok(())
        })
        .await
    }

    /// Remove a PV from archiving entirely.
    pub async fn destroy_pv(&self, pv_name: &str) -> anyhow::Result<()> {
        // Don't remove the op_locks entry here: a concurrent caller may have
        // already taken a clone of this Arc and be queued on it; removing
        // would let a fresh caller obtain a new mutex and the queued one
        // would race them. The map is bounded by the lifetime universe of
        // PV names, which is acceptable.
        self.stop_and_finalize(pv_name, self.destroyed(pv_name))
            .await
    }

    /// [`Self::destroy_pv`] for a PV whose op lock `held` holds.
    pub async fn destroy_pv_held(&self, held: &PvOpsHeld, pv_name: &str) -> anyhow::Result<()> {
        self.stop_and_finalize_under(pv_name, held.guard(pv_name)?, self.destroyed(pv_name))
            .await
    }

    fn destroyed(
        &self,
        pv_name: &str,
    ) -> impl Future<Output = anyhow::Result<()>> + Send + 'static {
        let registry = self.registry.clone();
        let counters = self.counters.clone();
        let pv = pv_name.to_string();
        async move {
            // The next task under this name is a new PV: its high-water
            // and statistics must not carry over.
            counters.remove(&pv);
            registry.remove_pv(&pv)?;
            info!(pv = %pv, "Destroyed archiving channel");
            Ok(())
        }
    }

    /// List all currently archived PV names (from registry).
    pub fn list_pvs(&self) -> Vec<String> {
        self.registry.all_pv_names().unwrap_or_else(|e| {
            warn!("Failed to list PVs: {e}");
            Vec::new()
        })
    }

    /// Match PVs by glob pattern (from registry).
    pub fn matching_pvs(&self, pattern: &str) -> Vec<String> {
        self.registry.matching_pvs(pattern).unwrap_or_else(|e| {
            warn!("Failed to match PVs: {e}");
            Vec::new()
        })
    }

    /// Get the registry reference.
    pub fn registry(&self) -> &Arc<PvRegistry> {
        &self.registry
    }

    /// Get connection info for a PV.
    pub fn get_connection_info(&self, pv: &str) -> Option<ConnectionInfo> {
        self.channels.get(pv).map(|h| h.link.info())
    }

    /// The PVs that have never connected: those archived with no event
    /// yet, and those whose archive request has not connected (Java's
    /// never-connected report lists its archive workflow requests).
    pub fn get_never_connected_pvs(&self) -> Vec<String> {
        let mut pvs: Vec<String> = self
            .channels
            .iter()
            .filter(|entry| entry.value().link.info().connected_since.is_none())
            .map(|entry| entry.key().clone())
            .chain(self.pending_archives.iter().map(|e| e.key().clone()))
            .collect();
        pvs.sort();
        pvs.dedup();
        pvs
    }

    /// The live counters of one PV: any PV this process has started
    /// since boot, paused included, until `destroy_pv` removes it. The
    /// returned Arc is the live counter — callers read with
    /// `Ordering::Relaxed`.
    pub fn pv_counters(&self, pv_name: &str) -> Option<Arc<PvCounters>> {
        self.counters.get(pv_name).map(|c| c.value().clone())
    }

    /// Snapshot the counters of every PV with a running channel: Java's
    /// engine reports walk its channel list, which a pause leaves
    /// (`ArchiveEngine.pauseArchivingPV`). Returns
    /// `(pv_name, PvCountersSnapshot)` so callers don't have to handle Arc.
    pub fn all_pv_counters(&self) -> Vec<(String, PvCountersSnapshot)> {
        self.channels
            .iter()
            .map(|e| {
                (
                    e.key().clone(),
                    PvCountersSnapshot::from(&*e.value().counters),
                )
            })
            .collect()
    }

    /// One-shot CA `get` against the running channel for `pv`. Returns
    /// `None` if the PV isn't actively archived. The timeout caps how
    /// long the caller will wait for a value when the IOC is slow.
    /// Powers `getEngineDataAction` / `getDataAtTimeEngine`.
    pub async fn live_value(
        &self,
        pv_name: &str,
        timeout: Duration,
    ) -> Option<anyhow::Result<ArchiverValue>> {
        let (channel_opt, dbr_type) = {
            let handle = self.channels.get(pv_name)?;
            (handle.channel.clone(), handle.dbr_type)
        };
        let Some(channel) = channel_opt else {
            // PVA-acquired PV — live_value via pvget_full so we get
            // the canonical channel descriptor alongside the value;
            // V4GenericBytes encoding then preserves Union / Variant
            // schemas instead of using lossy value-recovery.
            let pva = self.pva_client.clone();
            let name = pv_name.to_string();
            let res = tokio::time::timeout(timeout, pva.pvget_full(&name)).await;
            return Some(match res {
                Ok(Ok(result)) => pv_field_scalar_to_archiver(&result.value, &result.introspection)
                    .ok_or_else(|| anyhow::anyhow!("PVA value has no archiver mapping")),
                Ok(Err(e)) => Err(anyhow::anyhow!("PVA get failed: {e}")),
                Err(_) => Err(anyhow::anyhow!("PVA get timed out after {timeout:?}")),
            });
        };
        // Wait briefly for connection — channel.get on a disconnected
        // channel would otherwise return an error from deep in the CA
        // stack. Capped by the same timeout the caller chose.
        if channel.wait_connected(timeout).await.is_err() {
            return Some(Err(anyhow::anyhow!(
                "channel not connected within {timeout:?}"
            )));
        }
        match channel.get_with_timeout(timeout).await {
            Ok((_dbr_type, val)) => Some(Ok(epics_value_to_archiver(dbr_type, &val))),
            Err(CaError::Timeout) => {
                Some(Err(anyhow::anyhow!("CA get timed out after {timeout:?}")))
            }
            Err(e) => Some(Err(anyhow::anyhow!("CA get failed: {e}"))),
        }
    }

    /// Snapshot the latest cached extra-field values for `pv` —
    /// `(field_name, stringified_value)` pairs. Empty map when the PV
    /// isn't archived or has no archive_fields configured.
    pub fn extras_snapshot(&self, pv_name: &str) -> std::collections::HashMap<String, String> {
        match self.channels.get(pv_name) {
            Some(handle) => handle
                .extras
                .iter()
                .map(|e| (e.key().clone(), e.value().clone()))
                .collect(),
            None => std::collections::HashMap::new(),
        }
    }

    /// Get PV names that are currently disconnected (is_connected == false).
    pub fn get_currently_disconnected_pvs(&self) -> Vec<String> {
        self.channels
            .iter()
            .filter(|entry| !entry.value().link.info().is_connected)
            .map(|entry| entry.key().clone())
            .collect()
    }
}

/// Read DBR_CTRL metadata from the channel and persist `precision`/`units`
/// to the registry when they differ from stored values. Best-effort: any
/// failure (timeout, transport error, missing display info, non-numeric
/// type) is logged at debug and silently ignored. Skips the SQL write
/// entirely when the in-memory record already matches, so reconnect
/// storms don't churn the database.
async fn refresh_ctrl_metadata(
    channel: &CaChannel,
    registry: &PvRegistry,
    pv_name: &str,
    counters: &PvCounters,
) {
    // 15s — long enough for slow-network IOCs (Java's default `epicsTimeout`
    // is 30s; 15s splits the difference). Failures count toward
    // `metadata_fetch_failures` so operators can spot PVs that never get
    // PREC/EGU populated.
    const FETCH_TIMEOUT: Duration = Duration::from_secs(15);
    let snapshot = match channel
        .get_with_metadata(DbrClass::Ctrl, FETCH_TIMEOUT)
        .await
    {
        Ok(s) => s,
        Err(CaError::Timeout) => {
            counters
                .metadata_fetch_failures
                .fetch_add(1, Ordering::Relaxed);
            debug!(pv = pv_name, "Ctrl metadata fetch timed out");
            return;
        }
        Err(e) => {
            counters
                .metadata_fetch_failures
                .fetch_add(1, Ordering::Relaxed);
            debug!(pv = pv_name, "Ctrl metadata fetch failed: {e}");
            return;
        }
    };
    let Some(display) = snapshot.display else {
        // Non-numeric type (string, enum, …) — DBR_CTRL has no
        // DisplayInfo. Not a failure; just nothing to persist.
        return;
    };

    // Negative precision is the Java EAA "no precision info" sentinel —
    // persisting "-1" as the PREC string would surface as a literal -1
    // in the UI / API. Treat it the same as missing.
    let new_prec_opt: Option<String> = if display.precision < 0 {
        None
    } else {
        Some(display.precision.to_string())
    };
    // `units` is a byte-preserving `PvString`; render it lossily for the
    // text EGU slot (the registry column is UTF-8 text). Bind the `Cow`
    // first so the trimmed `&str` borrow outlives this scope.
    let new_egu_units = display.units.as_str_lossy();
    let new_egu_trimmed = new_egu_units.trim();
    let new_egu_opt: Option<&str> = if new_egu_trimmed.is_empty() {
        None
    } else {
        Some(new_egu_trimmed)
    };

    let stored = match registry.get_pv(pv_name) {
        Ok(Some(r)) => r,
        Ok(None) => return,
        Err(e) => {
            debug!(
                pv = pv_name,
                "Registry read for metadata compare failed: {e}"
            );
            return;
        }
    };

    let prec_changed = match (stored.prec.as_deref(), new_prec_opt.as_deref()) {
        (Some(s), Some(n)) => s != n,
        (None, Some(_)) => true,
        // Don't overwrite a populated PREC with the "no info" sentinel.
        _ => false,
    };
    let egu_changed = match (stored.egu.as_deref(), new_egu_opt) {
        (Some(s), Some(n)) => s != n,
        (None, Some(_)) => true,
        // Don't overwrite a populated EGU with empty, and don't
        // bother writing None over None.
        _ => false,
    };
    if !prec_changed && !egu_changed {
        return;
    }

    let prec_arg = if prec_changed {
        new_prec_opt.as_deref()
    } else {
        None
    };
    let egu_arg = if egu_changed { new_egu_opt } else { None };
    if let Err(e) = registry.update_metadata(pv_name, prec_arg, egu_arg) {
        warn!(pv = pv_name, "Failed to persist PREC/EGU: {e}");
    } else {
        debug!(
            pv = pv_name,
            prec = ?prec_arg, egu = ?egu_arg,
            "Refreshed PREC/EGU from DBR_CTRL"
        );
    }
}

/// Body shared by the two PVA monitor callback variants
/// (`pvmonitor_handle` takes `(FieldDesc, PvField)`,
/// `pvmonitor_events` takes a `MonitorEvent`). Lifted out so we
/// can write the once-per-event logic in one place.
///
/// `canonical_desc` is the channel-INIT introspection descriptor —
/// required at every callsite. The fast-path callback receives one
/// per event from the pvxs reactor; the custom-request path
/// pre-fetches it once via `pvinfo` and reuses the same `Arc`
/// across every event in a subscribe generation (a failed `pvinfo`
/// aborts subscribe + retries rather than degrading to lossy
/// value-recovery, so the on-disk invariant always holds).
#[allow(clippy::too_many_arguments)]
fn pva_handle_event(
    field: &PvField,
    canonical_desc: &epics_rs::pva::pvdata::FieldDesc,
    pv_name: &str,
    dbr_type: ArchDbType,
    tx: &mpsc::Sender<PvSample>,
    slot: &OverflowSlot,
    link: &Link,
    counters: &Arc<PvCounters>,
    extras: &ExtraFieldsCache,
    extras_paths: &[(String, &'static str)],
    drift_secs: u64,
) {
    let now = SystemTime::now();
    let Some(value) = pv_field_scalar_to_archiver(field, canonical_desc) else {
        counters.type_change_drops.fetch_add(1, Ordering::Relaxed);
        debug!(pv = pv_name, "PVA event has no archiver mapping; dropping");
        return;
    };
    if !of_archived_type(&value, dbr_type, pv_name, counters) {
        return;
    }
    let first = link.sample(now);

    let reading = Reading::from_pva(value, field);
    if !accept_ioc_timestamp(reading.timestamp, now, drift_secs, first) {
        counters.timestamp_dropped(reading.timestamp);
        debug!(
            pv = pv_name,
            ts = ?reading.timestamp,
            "Dropping PVA sample with out-of-window timestamp"
        );
        return;
    }
    let elem_count = match pv_field_element_count(field) {
        0 => 1,
        n => n,
    };
    refresh_nt_enum_extras(field, extras);
    for (field_name, path) in extras_paths {
        if let Some(PvField::Scalar(s)) = pv_field_walk_path(field, path) {
            extras.insert(field_name.clone(), scalar_value_to_string(s));
        }
    }
    let update = Update {
        sample: reading.into_sample(extras),
        element_count: elem_count,
    };
    link.admit(update, first, |update| {
        let _ = offer_update(update, pv_name, dbr_type, tx, slot, counters);
    });
}

/// Whether `value` is of the type `pv` is archived as. Java drops a
/// value of another type before the event counts as heard
/// (EPICS_V3_PV.fireDroppedSampleTypeChange), and `encode_sample`
/// refuses one; the operator must changeTypeForPV to accept it.
fn of_archived_type(
    value: &ArchiverValue,
    dbr_type: ArchDbType,
    pv: &str,
    counters: &PvCounters,
) -> bool {
    let observed = value.db_type();
    if observed == dbr_type {
        return true;
    }
    counters.type_change_drops.fetch_add(1, Ordering::Relaxed);
    counters
        .latest_observed_dbr
        .store(observed as i32, Ordering::Relaxed);
    debug!(pv, archived = ?dbr_type, ?observed, "Dropping type-changed sample");
    false
}

/// Offer an update to the write queue through the PV's [`OverflowSlot`],
/// without waiting; only the parked sample it replaces is lost. A closed
/// channel means the write pool is gone (shutdown).
fn offer_update(
    update: Admitted,
    pv_name: &str,
    dbr_type: ArchDbType,
    tx: &mpsc::Sender<PvSample>,
    slot: &OverflowSlot,
    counters: &Arc<PvCounters>,
) -> Result<(), WriteQueueClosed> {
    match slot.offer(tx, update.into_pv_sample(pv_name, dbr_type, counters)) {
        Offered::Kept => Ok(()),
        Offered::Replaced => {
            counters
                .buffer_overflow_drops
                .fetch_add(1, Ordering::Relaxed);
            debug!(
                pv = pv_name,
                "write channel full; older parked sample dropped"
            );
            Ok(())
        }
        Offered::Closed => {
            debug!(pv = pv_name, "write channel closed; sample dropped");
            Err(WriteQueueClosed)
        }
    }
}

/// PVA monitor loop: subscribes once and parks until cancellation.
/// Each fan-in event is decoded inline, packaged as a [`PvSample`],
/// and pushed into the storage write_loop's channel without waiting
/// (waiting would stall the pvAccess reactor task); what the channel
/// will not take is parked in `slot` for [`drain_overflow_slot`].
///
/// When `archive_fields` is non-empty, the subscription requests an
/// explicit pvRequest with the mapped sub-field paths so the IOC
/// includes them in every monitor event; the callback then mirrors
/// the CA path's "extras" cache by stringifying each requested field.
#[allow(clippy::too_many_arguments)]
async fn monitor_loop_pva(
    pv_name: String,
    dbr_type: ArchDbType,
    element_count: i32,
    pva_client: PvaClient,
    tx: mpsc::Sender<PvSample>,
    slot: Arc<OverflowSlot>,
    cancel_token: CancellationToken,
    link: Arc<Link>,
    counters: Arc<PvCounters>,
    server_ioc_drift_secs: u64,
    archive_fields: Vec<String>,
    extras: Arc<ExtraFieldsCache>,
) {
    let drift_secs = server_ioc_drift_secs;
    // Static element_count is unused — each callback derives the
    // current array length from the live PvField, so an NTScalarArray
    // whose size changes between events still gets tagged correctly.
    let _ = element_count;

    // Build the (CA name, PVA path) pairs once. Skip CA fields with
    // no PVA equivalent so a misconfigured archive_fields list
    // doesn't poison the pvRequest.
    let extras_paths: Vec<(String, &'static str)> = archive_fields
        .iter()
        .filter_map(|f| ca_archive_field_to_pva_path(f).map(|p| (f.clone(), p)))
        .collect();
    let request_expr = if extras_paths.is_empty() {
        None
    } else {
        let mut builder = epics_rs::pva::pv_request::PvRequestBuilder::new()
            .field("value")
            .field("alarm")
            .field("timeStamp");
        for (_, path) in &extras_paths {
            builder = builder.field(*path);
        }
        Some(builder.build())
    };

    // Subscribe loop with retry. The custom-request path uses
    // `pvmonitor_events` (no SubscriptionHandle) inside a
    // tokio::select! so cancellation drops the future cleanly; the
    // empty-request path keeps the SubscriptionHandle form and
    // watches its reactor task through `SubscriptionEnd`. Both paths
    // follow one rule: a subscription that ends for any reason other
    // than our own cancel waits `CA_RETRY_DELAY` and re-subscribes.
    loop {
        if let Some(ref req) = request_expr {
            // Custom-request path. The FieldDesc a `MonitorEvent::Data`
            // carries is the request's projection, not the channel's, so
            // we pre-fetch the channel's once via `pvinfo` and reuse the
            // Arc across every event in this subscription generation. A failed
            // pvinfo aborts this subscribe attempt and retries — the
            // archiver invariant is that every V4 sample on disk
            // carries the channel-INIT descriptor, so degrading to
            // value-recovery is not allowed.
            let info = tokio::select! {
                _ = cancel_token.cancelled() => return,
                r = pva_client.pvinfo(&pv_name) => r,
            };
            let canonical = match info {
                Ok(d) => Arc::new(d),
                Err(e) => {
                    counters
                        .transient_error_count
                        .fetch_add(1, Ordering::Relaxed);
                    warn!(
                        pv = pv_name,
                        "PVA pvinfo failed: {e}; cannot capture canonical descriptor — retrying subscribe"
                    );
                    tokio::select! {
                        _ = cancel_token.cancelled() => return,
                        _ = tokio::time::sleep(CA_RETRY_DELAY) => continue,
                    }
                }
            };
            let pv_name_cb = pv_name.clone();
            let tx_cb = tx.clone();
            let slot_cb = slot.clone();
            let link_cb = link.clone();
            let counters_cb = counters.clone();
            let extras_cb = extras.clone();
            let extras_paths_cb = extras_paths.clone();
            let canonical_cb = canonical.clone();
            let mask = MonitorEventMask {
                mask_connected: false,
                mask_disconnected: false,
            };
            let cb = move |event: MonitorEvent| match event {
                MonitorEvent::Data { value, .. } => pva_handle_event(
                    &value,
                    &canonical_cb,
                    &pv_name_cb,
                    dbr_type,
                    &tx_cb,
                    &slot_cb,
                    &link_cb,
                    &counters_cb,
                    &extras_cb,
                    &extras_paths_cb,
                    drift_secs,
                ),
                MonitorEvent::Connected { .. } => link_cb.up(SystemTime::now()),
                MonitorEvent::Disconnected | MonitorEvent::Finished => {
                    link_cb.down(SystemTime::now())
                }
            };
            tokio::select! {
                _ = cancel_token.cancelled() => {
                    debug!(pv = pv_name, "PVA monitor (custom request) cancelled");
                    return;
                }
                res = pva_client.pvmonitor_events(&pv_name, Some(req), mask, cb) => {
                    link.down(SystemTime::now());
                    match res {
                        Ok(()) => {
                            debug!(pv = pv_name, "PVA pvmonitor_events returned Ok; resubscribing");
                        }
                        Err(e) => {
                            counters
                                .transient_error_count
                                .fetch_add(1, Ordering::Relaxed);
                            warn!(pv = pv_name, "PVA pvmonitor_events failed: {e}; retrying");
                        }
                    }
                    tokio::select! {
                        _ = cancel_token.cancelled() => return,
                        _ = tokio::time::sleep(CA_RETRY_DELAY) => continue,
                    }
                }
            }
        } else {
            // Empty-request fast path: 2-arg callback. Keep the
            // SubscriptionHandle so the inner reactor task lives
            // until our explicit drop. The per-event FieldDesc the
            // reactor hands us IS the channel-INIT descriptor (pvxs
            // refreshes only on type-change, which forces reconnect
            // upstream), so it's wire-faithful for Union / Variant
            // shapes that `PvField::descriptor()` would degrade.
            let pv_name_cb = pv_name.clone();
            let tx_cb = tx.clone();
            let slot_cb = slot.clone();
            let link_cb = link.clone();
            let counters_cb = counters.clone();
            let extras_cb = extras.clone();
            let extras_paths_cb = extras_paths.clone();
            let cb = move |desc: &epics_rs::pva::pvdata::FieldDesc, field: &PvField| {
                pva_handle_event(
                    field,
                    desc,
                    &pv_name_cb,
                    dbr_type,
                    &tx_cb,
                    &slot_cb,
                    &link_cb,
                    &counters_cb,
                    &extras_cb,
                    &extras_paths_cb,
                    drift_secs,
                );
            };
            // One `Notify` per subscription generation, so a permit
            // left by a generation that failed to subscribe cannot
            // fire into the next one.
            let ended = Arc::new(tokio::sync::Notify::new());
            let end_guard = SubscriptionEnd(ended.clone());
            let link_ev = link.clone();
            let pv_name_ev = pv_name.clone();
            let on_conn = move |ev: MonitorConnEvent| {
                // Captured so the guard lives in the reactor task and
                // drops when the task ends.
                let _ = &end_guard;
                match ev {
                    MonitorConnEvent::Connected { .. } => link_ev.up(SystemTime::now()),
                    MonitorConnEvent::Disconnected | MonitorConnEvent::Finished => {
                        link_ev.down(SystemTime::now());
                        debug!(pv = pv_name_ev, "PVA monitor connection lost");
                    }
                    _ => {}
                }
            };
            // Safe to drop mid-call: its only await is the channel
            // lookup. The subscription task, and with it the server-side
            // monitor, is spawned synchronously right before the handle
            // is returned, so a cancelled call has no monitor to leak.
            let subscribed = tokio::select! {
                _ = cancel_token.cancelled() => return,
                r = pva_client.pvmonitor_handle(&pv_name, cb, on_conn) => r,
            };
            let handle = match subscribed {
                Ok(h) => h,
                Err(e) => {
                    counters
                        .transient_error_count
                        .fetch_add(1, Ordering::Relaxed);
                    warn!(pv = pv_name, "PVA pvmonitor failed: {e}; retrying");
                    tokio::select! {
                        _ = cancel_token.cancelled() => return,
                        _ = tokio::time::sleep(CA_RETRY_DELAY) => continue,
                    }
                }
            };
            debug!(pv = pv_name, "PVA monitor active");
            tokio::select! {
                _ = cancel_token.cancelled() => {
                    debug!(pv = pv_name, "PVA monitor cancelled; dropping subscription");
                    drop(handle);
                    return;
                }
                _ = ended.notified() => {
                    debug!(pv = pv_name, "PVA monitor subscription ended; resubscribing");
                    drop(handle);
                }
            }
            tokio::select! {
                _ = cancel_token.cancelled() => return,
                _ = tokio::time::sleep(CA_RETRY_DELAY) => continue,
            }
        }
    }
}

/// Fires when the reactor task behind a `pvmonitor_handle`
/// subscription stops running. `SubscriptionHandle` exposes no
/// completion future, but the task owns the `on_conn` closure, so
/// the closure's captures drop exactly when the task ends — on
/// `Finished` (server closed the stream), on a fatal/remote error
/// (surfaced only as `Disconnected`, indistinguishable from a
/// circuit loss the task retries itself), or on channel close.
/// `monitor_loop_pva` selects on this next to `cancel_token`, so
/// every task end re-subscribes through the same retry rule as the
/// custom-request path.
struct SubscriptionEnd(Arc<tokio::sync::Notify>);

impl Drop for SubscriptionEnd {
    fn drop(&mut self) {
        // Stores a permit when nobody is waiting yet, so an end that
        // races ahead of `notified()` is not lost.
        self.0.notify_one();
    }
}

/// Periodic refresh task for PVA-acquired PVs: re-fetches DBR_CTRL-
/// equivalent metadata (`display.units`, `display.precision`) every
/// few minutes and persists when changed. PVA's monitor callback API
/// doesn't surface explicit reconnect events the way CA's
/// `ConnectionEvent` does, so a dedicated periodic poll is the
/// simplest way to keep PREC/EGU fresh after IOC restarts.
async fn pva_metadata_refresh_loop(
    pv_name: String,
    pva_client: PvaClient,
    registry: Arc<PvRegistry>,
    cancel_token: CancellationToken,
    counters: Arc<PvCounters>,
) {
    // 5 minutes — operators almost never change PREC/EGU at runtime;
    // shorter cadence wastes registry/network and longer leaves UI
    // stale across IOC restarts. Same magic number Java EAA uses
    // for its `metaFieldsRefresh` cron.
    const REFRESH_INTERVAL: Duration = Duration::from_secs(5 * 60);
    const FETCH_TIMEOUT: Duration = Duration::from_secs(15);
    let mut tick = Ticker::new(REFRESH_INTERVAL);
    // Skip the immediate first tick — initial pvget already populated
    // PREC/EGU at archive_pv time.
    tick.tick().await;
    loop {
        tokio::select! {
            _ = cancel_token.cancelled() => return,
            _ = tick.tick() => {}
        }

        let res = tokio::select! {
            _ = cancel_token.cancelled() => return,
            r = tokio::time::timeout(FETCH_TIMEOUT, pva_client.pvget(&pv_name)) => r,
        };
        let field = match res {
            Ok(Ok(f)) => f,
            _ => {
                counters
                    .metadata_fetch_failures
                    .fetch_add(1, Ordering::Relaxed);
                continue;
            }
        };
        let (new_prec, new_egu) = pv_field_extract_display(&field);
        let stored = match registry.get_pv(&pv_name) {
            Ok(Some(r)) => r,
            _ => continue,
        };
        let prec_changed = match (stored.prec.as_deref(), new_prec.as_deref()) {
            (Some(s), Some(n)) => s != n,
            (None, Some(_)) => true,
            _ => false,
        };
        let egu_changed = match (stored.egu.as_deref(), new_egu.as_deref()) {
            (Some(s), Some(n)) => s != n,
            (None, Some(_)) => true,
            _ => false,
        };
        if !prec_changed && !egu_changed {
            continue;
        }
        let prec_arg = if prec_changed {
            new_prec.as_deref()
        } else {
            None
        };
        let egu_arg = if egu_changed {
            new_egu.as_deref()
        } else {
            None
        };
        if let Err(e) = registry.update_metadata(&pv_name, prec_arg, egu_arg) {
            warn!(pv = pv_name, "Failed to persist PVA PREC/EGU: {e}");
        } else {
            debug!(pv = pv_name, prec = ?prec_arg, egu = ?egu_arg, "Refreshed PVA display");
        }
    }
}

/// Monitor loop: subscribe to a channel and forward values.
#[allow(clippy::too_many_arguments)]
async fn monitor_loop(
    pv_name: String,
    dbr_type: ArchDbType,
    element_count: i32,
    channel: CaChannel,
    tx: mpsc::Sender<PvSample>,
    slot: Arc<OverflowSlot>,
    cancel_token: CancellationToken,
    link: Arc<Link>,
    registry: Arc<PvRegistry>,
    extras: Arc<ExtraFieldsCache>,
    counters: Arc<PvCounters>,
    server_ioc_drift_secs: u64,
) {
    loop {
        // Wait for connection, respecting cancellation.
        tokio::select! {
            _ = cancel_token.cancelled() => return,
            result = channel.wait_connected(CA_RECONNECT_TIMEOUT) => {
                if result.is_err() {
                    link.down(SystemTime::now());
                    // Subscribe BEFORE re-checking the current state. If we
                    // subscribed after a state check, a Connected event
                    // firing in between would be lost forever, leaving this
                    // loop hung until the next disconnect/reconnect cycle.
                    let mut conn_rx = channel.connection_events();

                    // Close the remaining race: the channel may have become
                    // connected between the outer `wait_connected` timeout
                    // and our `subscribe()` above, in which case no new event
                    // will arrive. A short re-probe catches that case.
                    if channel
                        .wait_connected(Duration::from_millis(100))
                        .await
                        .is_err()
                    {
                        loop {
                            tokio::select! {
                                _ = cancel_token.cancelled() => return,
                                event = conn_rx.recv() => {
                                    use tokio::sync::broadcast::error::RecvError;
                                    match event {
                                        Ok(ConnectionEvent::Connected) => break,
                                        Ok(_) => continue,
                                        // Lagged: we missed some events but
                                        // the channel is still live. Re-probe
                                        // state and otherwise keep waiting.
                                        Err(RecvError::Lagged(_)) => {
                                            if channel
                                                .wait_connected(Duration::from_millis(100))
                                                .await
                                                .is_ok()
                                            {
                                                break;
                                            }
                                            continue;
                                        }
                                        Err(RecvError::Closed) => return,
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        link.up(SystemTime::now());

        // Refresh DBR_CTRL metadata once per (re)connect so the registry's
        // PREC/EGU stay in sync with the IOC. Fire-and-forget so a slow
        // CA stack can't gate `subscribe()` (and therefore the first
        // sample) on a metadata round-trip. The spawned task is bound to
        // `cancel_token` so it terminates promptly when the PV is
        // stopped/deleted (otherwise a late metadata write could land on
        // a deleted-or-re-registered PV row).
        {
            let channel = channel.clone();
            let registry = registry.clone();
            let counters = counters.clone();
            let pv_name = pv_name.clone();
            let cancel = cancel_token.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = cancel.cancelled() => {}
                    _ = refresh_ctrl_metadata(&channel, &registry, &pv_name, &counters) => {}
                }
            });
        }

        // Subscribe.
        let mut monitor = match channel.subscribe_with_mask(0.0, ARCHIVE_EVENTS).await {
            Ok(m) => m,
            Err(e) => {
                counters
                    .transient_error_count
                    .fetch_add(1, Ordering::Relaxed);
                warn!(pv = pv_name, "Subscribe failed: {e}, retrying...");
                tokio::select! {
                    _ = cancel_token.cancelled() => return,
                    _ = tokio::time::sleep(CA_RETRY_DELAY) => continue,
                }
            }
        };

        debug!(pv = pv_name, "Monitor subscription active");

        // Receive values with cancellation.
        loop {
            tokio::select! {
                _ = cancel_token.cancelled() => return,
                result = monitor.recv() => {
                    match result {
                        Some(Ok(snapshot)) => {
                            let now = SystemTime::now();
                            let reading = Reading::from_ca(dbr_type, &snapshot);
                            if !of_archived_type(&reading.value, dbr_type, &pv_name, &counters) {
                                continue;
                            }
                            // Java parity (11e554d0): use the IOC-reported
                            // timestamp, not receive-time, so latency
                            // doesn't smear sample times. The first
                            // sample after connect may be older than the
                            // drift window (reconnect backfill); the 1991
                            // floor and the future bound apply to every
                            // sample — see `accept_ioc_timestamp`.
                            let first = link.sample(now);
                            if !accept_ioc_timestamp(
                                reading.timestamp,
                                now,
                                server_ioc_drift_secs,
                                first,
                            ) {
                                counters.timestamp_dropped(reading.timestamp);
                                debug!(
                                    pv = pv_name,
                                    ts = ?reading.timestamp,
                                    "Dropping sample with out-of-window IOC timestamp"
                                );
                                continue;
                            }
                            let update = Update {
                                sample: reading.into_sample(&extras),
                                element_count,
                            };
                            let offered = link.admit(update, first, |update| {
                                offer_update(update, &pv_name, dbr_type, &tx, &slot, &counters)
                            });
                            if let Some(Err(WriteQueueClosed)) = offered {
                                return;
                            }
                        }
                        Some(Err(CaError::Disconnected)) | None => break,
                        Some(Err(e)) => {
                            counters.transient_error_count.fetch_add(1, Ordering::Relaxed);
                            warn!(pv = pv_name, "Monitor error: {e}");
                        }
                    }
                }
            }
        }

        // The circuit is gone. epics-ca-rs would restore this
        // subscription by itself; it is dropped instead so the next
        // connection is waited for, refreshes the metadata and subscribes
        // again like the first one.
        drop(monitor);
        link.down(SystemTime::now());
        debug!(pv = pv_name, "Monitor ended, waiting for reconnection");
    }
}

/// The next scan tick, or never for a monitored PV.
async fn scan_tick(ticks: &mut Option<tokio::time::Interval>) {
    match ticks {
        Some(t) => {
            t.tick().await;
        }
        None => std::future::pending().await,
    }
}

/// Unix nanoseconds for the shard ordering high-water; 0 for any
/// pre-epoch time (the "none yet" sentinel — such timestamps never
/// pass `accept_ioc_timestamp`), saturating past the u64 range.
fn unix_nanos(t: SystemTime) -> u64 {
    t.duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn unix_secs(t: SystemTime) -> i64 {
    t.duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// The period of a producer loop: the first tick at once, then each
/// period start that comes after the loop asks for it. A period that
/// began while the loop was busy (a slow read, a wait for the IOC to come
/// back) is skipped, not caught up.
struct Ticker {
    interval: tokio::time::Interval,
    started: bool,
}

impl Ticker {
    fn new(period: Duration) -> Self {
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Self {
            interval,
            started: false,
        }
    }

    async fn tick(&mut self) {
        let asked = tokio::time::Instant::now();
        let due = self.interval.tick().await;
        let first = !std::mem::replace(&mut self.started, true);
        if due < asked && !first {
            self.interval.tick().await;
        }
    }
}

#[cfg(test)]
mod pending_archive_tests {
    use super::*;

    /// Of an abort and a shelving at a shutdown, the first wins and the
    /// other fails, so the abort is answered done only if it ends the
    /// request.
    #[test]
    fn an_abort_and_a_shelving_exclude_each_other() {
        let aborted_first = PendingArchive::new();
        assert!(aborted_first.abort());
        assert!(!aborted_first.shelve());

        let shelved_first = PendingArchive::new();
        assert!(shelved_first.shelve());
        assert!(!shelved_first.abort());
        assert!(!shelved_first.aborted.is_cancelled());
    }
}

#[cfg(test)]
mod ticker_tests {
    use super::*;
    use tokio::time::Instant;

    const PERIOD: Duration = Duration::from_millis(100);

    /// When each of the ticks asked for after the sleeps in `busy`
    /// resolves, in periods since the start.
    async fn ticks_after(busy: &[u64]) -> Vec<u64> {
        let start = Instant::now();
        let mut ticker = Ticker::new(PERIOD);
        let mut at = Vec::new();
        for ms in busy {
            tokio::time::sleep(Duration::from_millis(*ms)).await;
            ticker.tick().await;
            at.push((start.elapsed().as_millis() / PERIOD.as_millis()) as u64);
        }
        at
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_tick_is_at_once_and_the_rest_on_the_period() {
        assert_eq!(ticks_after(&[0, 10, 10, 10]).await, [0, 1, 2, 3]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_period_that_began_while_busy_is_skipped() {
        assert_eq!(ticks_after(&[0, 150]).await, [0, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn periods_missed_while_busy_are_not_caught_up() {
        assert_eq!(ticks_after(&[0, 1050, 0, 0]).await, [0, 11, 12, 13]);
    }
}

/// The write pool is gone; the sample it refused is dropped with the
/// producer, which has nothing left to deliver to.
struct WriteQueueClosed;

/// The newest sample of a PV the write queue would not take. A producer
/// never waits for queue space: the PVA callback runs on the pvAccess
/// reactor task, and a CA producer that waited would read its channel's
/// disconnect only once the queue drained, too late to time the loss and
/// after the updates it then drops to subscribe again (Java's channel
/// does not wait on its buffer either). So it parks the sample here and
/// [`drain_overflow_slot`] delivers it once the queue drains; a newer
/// sample replaces the parked one, and the replaced sample is the one
/// lost to overflow. This is the CA client's own
/// overflow rule (`CoalesceSlot`, after `dbEvent.c`'s replace-last):
/// a PV that changes once during a write stall still has its new
/// value archived, instead of the change being lost until the next
/// one.
struct OverflowSlot {
    state: std::sync::Mutex<Slot>,
    ready: tokio::sync::Notify,
}

enum Slot {
    Empty,
    Parked(PvSample),
    /// The drain holds a sample it took and has not queued yet: later
    /// samples park behind it, and the newest of them is here.
    Delivering(Option<PvSample>),
}

/// What [`OverflowSlot::offer`] did with a sample.
enum Offered {
    /// Queued, or parked with nothing lost.
    Kept,
    /// Parked in place of an older parked sample, which is lost.
    Replaced,
    /// The write pool is gone; the sample is dropped.
    Closed,
}

impl OverflowSlot {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new(Slot::Empty),
            ready: tokio::sync::Notify::new(),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Slot> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Queue `sample`, or park it when the queue is full. While a
    /// sample is parked or being delivered, later samples go through
    /// the slot too, so delivery stays in timestamp order.
    fn offer(&self, tx: &mpsc::Sender<PvSample>, sample: PvSample) -> Offered {
        let mut state = self.lock();
        match &mut *state {
            Slot::Parked(parked) => {
                *parked = sample;
                return Offered::Replaced;
            }
            Slot::Delivering(parked) => {
                return match parked.replace(sample) {
                    Some(_) => Offered::Replaced,
                    None => Offered::Kept,
                };
            }
            Slot::Empty => {}
        }
        match tx.try_send(sample) {
            Ok(()) => Offered::Kept,
            Err(tokio::sync::mpsc::error::TrySendError::Full(sample)) => {
                *state = Slot::Parked(sample);
                self.ready.notify_one();
                Offered::Kept
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => Offered::Closed,
        }
    }

    /// The next parked sample for the drain to queue, the slot
    /// delivering until the drain asks again; `None`, the slot empty
    /// again, when nothing is parked.
    fn take(&self) -> Option<PvSample> {
        let mut state = self.lock();
        match std::mem::replace(&mut *state, Slot::Empty) {
            Slot::Parked(sample) | Slot::Delivering(Some(sample)) => {
                *state = Slot::Delivering(None);
                Some(sample)
            }
            Slot::Empty | Slot::Delivering(None) => None,
        }
    }
}

/// Queue every parked sample, waiting for space, until the slot is
/// empty; when the write pool is gone, empty the slot so later offers
/// see it closed.
async fn deliver_parked(
    slot: &OverflowSlot,
    tx: &mpsc::Sender<PvSample>,
) -> Result<(), WriteQueueClosed> {
    while let Some(sample) = slot.take() {
        if tx.send(sample).await.is_err() {
            while slot.take().is_some() {}
            return Err(WriteQueueClosed);
        }
    }
    Ok(())
}

/// Deliver parked samples, waiting for queue space, and on each of `scan_ticks` call `release_due` to offer a
/// scanned PV's held update; both in this task, so no offer comes after
/// the final pass. Ends when the write pool is gone or, after a final
/// pass over the slot, on cancel.
async fn drain_overflow_slot(
    slot: Arc<OverflowSlot>,
    tx: mpsc::Sender<PvSample>,
    cancel: CancellationToken,
    mut scan_ticks: Option<tokio::time::Interval>,
    release_due: impl Fn(),
) {
    loop {
        if deliver_parked(&slot, &tx).await.is_err() {
            return;
        }
        tokio::select! {
            _ = cancel.cancelled() => {
                let _ = deliver_parked(&slot, &tx).await;
                return;
            }
            _ = slot.ready.notified() => {}
            _ = scan_tick(&mut scan_ticks) => release_due(),
        }
    }
}

#[cfg(test)]
mod ca_producer_tests {
    use super::*;
    use epics_rs::base::server::pv::ProcessVariable;
    use epics_rs::ca::server::CaServer;
    use std::net::{Ipv4Addr, SocketAddr};

    fn loopback_env() {
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| {
            for (name, value) in [
                ("EPICS_CA_ADDR_LIST", "127.0.0.1"),
                ("EPICS_CA_AUTO_ADDR_LIST", "NO"),
                ("EPICS_CA_NAME_SERVERS", ""),
                ("EPICS_CAS_INTF_ADDR_LIST", "127.0.0.1"),
                ("EPICS_CAS_BEACON_ADDR_LIST", "127.0.0.1"),
                ("EPICS_CAS_AUTO_BEACON_ADDR_LIST", "NO"),
            ] {
                // SAFETY: set once, before anything here reads the
                // environment.
                unsafe { std::env::set_var(name, value) };
            }
        });
    }

    /// A CA producer whose write queue is full still sees its channel's
    /// loss when it happens: it parks its updates instead of waiting.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_full_write_queue_does_not_hold_back_a_loss() {
        const PV: &str = "CA:PRODUCER:FULL";
        loopback_env();
        let server = CaServer::builder().port(0).build().await.unwrap();
        let port = server.udp_port();
        let db = server.database().clone();
        let server_task = tokio::spawn(async move {
            let _ = server.run().await;
        });
        db.add_simple_pv(ProcessVariable::new(PV, EpicsValue::Double(1.0)))
            .unwrap();
        let client = CaClient::new().await.unwrap();
        client.set_address_list(vec![SocketAddr::from((Ipv4Addr::LOCALHOST, port))]);

        let (tx, _queue) = mpsc::channel(1);
        let filler = ArchiverSample::new(SystemTime::now(), ArchiverValue::ScalarDouble(0.0));
        let filler = PvSample::new(
            "FILLER".into(),
            ArchDbType::ScalarDouble,
            filler,
            None,
            None,
        );
        tx.try_send(filler).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let registry = Arc::new(PvRegistry::open(&dir.path().join("registry.db")).unwrap());
        let counters = Arc::new(PvCounters::default());
        let link = Arc::new(Link::new(counters.clone(), None));
        let cancel = CancellationToken::new();
        let producer = tokio::spawn(monitor_loop(
            PV.to_string(),
            ArchDbType::ScalarDouble,
            1,
            client.create_channel(PV),
            tx,
            OverflowSlot::new(),
            cancel.clone(),
            link,
            registry,
            Arc::new(DashMap::new()),
            counters.clone(),
            30 * 60,
        ));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while counters.events_received.load(Ordering::Relaxed) == 0 {
            assert!(tokio::time::Instant::now() < deadline, "no update came");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        db.remove_simple_pv(PV).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while counters.disconnect_count.load(Ordering::Relaxed) == 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the loss waited for the queue"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        cancel.cancel();
        producer.await.unwrap();
        server_task.abort();
    }
}

#[cfg(test)]
mod overflow_slot_tests {
    use super::*;
    use epics_rs::pva::pvdata::{PvStructure, ScalarValue};

    fn nt_double(v: f64, secs: i64) -> PvField {
        let mut ts = PvStructure::new("time_t");
        ts.fields.push((
            "secondsPastEpoch".into(),
            PvField::Scalar(ScalarValue::Long(secs)),
        ));
        let mut nt = PvStructure::new("epics:nt/NTScalar:1.0");
        nt.fields
            .push(("value".into(), PvField::Scalar(ScalarValue::Double(v))));
        nt.fields.push(("timeStamp".into(), PvField::Structure(ts)));
        PvField::Structure(nt)
    }

    struct Producer {
        tx: mpsc::Sender<PvSample>,
        slot: Arc<OverflowSlot>,
        counters: Arc<PvCounters>,
        link: Link,
        extras: ExtraFieldsCache,
        now: i64,
    }

    impl Producer {
        fn new(tx: mpsc::Sender<PvSample>) -> Self {
            let counters = Arc::new(PvCounters::default());
            Self {
                tx,
                slot: OverflowSlot::new(),
                link: Link::new(counters.clone(), None),
                counters,
                extras: ExtraFieldsCache::new(),
                now: unix_secs(SystemTime::now()),
            }
        }

        /// One monitor event carrying `v`, `age` seconds old.
        fn event(&self, v: f64, age: i64) {
            self.send(nt_double(v, self.now - age));
        }

        fn send(&self, field: PvField) {
            pva_handle_event(
                &field,
                &field.descriptor(),
                "PV",
                ArchDbType::ScalarDouble,
                &self.tx,
                &self.slot,
                &self.link,
                &self.counters,
                &self.extras,
                &[],
                1800,
            );
        }

        fn overflow_drops(&self) -> u64 {
            self.counters.buffer_overflow_drops.load(Ordering::Relaxed)
        }
    }

    fn value(s: PvSample) -> ArchiverValue {
        s.sample.value
    }

    #[tokio::test]
    async fn full_queue_parks_the_newest_sample_and_the_drainer_delivers_it() {
        let (tx, mut rx) = mpsc::channel(1);
        let p = Producer::new(tx.clone());
        p.event(1.0, 3);
        p.event(2.0, 2);
        p.event(3.0, 1);
        assert_eq!(p.overflow_drops(), 1, "only the replaced sample is lost");
        assert_eq!(p.counters.events_received.load(Ordering::Relaxed), 3);

        let cancel = CancellationToken::new();
        let drainer = tokio::spawn(drain_overflow_slot(
            p.slot.clone(),
            tx,
            cancel.clone(),
            None,
            || {},
        ));
        assert_eq!(
            value(rx.recv().await.unwrap()),
            ArchiverValue::ScalarDouble(1.0)
        );
        assert_eq!(
            value(rx.recv().await.unwrap()),
            ArchiverValue::ScalarDouble(3.0)
        );
        cancel.cancel();
        drainer.await.unwrap();
        assert_eq!(p.overflow_drops(), 1);
    }

    /// An event of another type than the archived one is dropped before
    /// it counts as heard, and the next event is still the first since
    /// the connect (Java drops it in EPICS_V3_PV, ahead of
    /// ArchiveChannel.addValueToBuffer).
    #[tokio::test]
    async fn an_event_of_another_type_is_dropped_before_it_is_heard() {
        let (tx, mut rx) = mpsc::channel(4);
        let p = Producer::new(tx);
        let mut ts = PvStructure::new("time_t");
        ts.fields.push((
            "secondsPastEpoch".into(),
            PvField::Scalar(ScalarValue::Long(p.now)),
        ));
        let mut nt = PvStructure::new("epics:nt/NTScalar:1.0");
        nt.fields
            .push(("value".into(), PvField::Scalar(ScalarValue::Int(7))));
        nt.fields.push(("timeStamp".into(), PvField::Structure(ts)));
        p.send(PvField::Structure(nt));

        assert!(rx.try_recv().is_err());
        let c = PvCountersSnapshot::from(&*p.counters);
        assert_eq!(
            (c.type_change_drops, c.latest_observed_dbr),
            (1, Some(ArchDbType::ScalarInt as i32))
        );
        assert_eq!((c.events_received, c.last_event_unix_secs), (0, None));
        assert_eq!(p.link.info().last_event_time, None);

        // Older than the drift window: kept only as the first event.
        p.event(1.0, 3600);
        assert!(rx.recv().await.is_some());
        assert_eq!(p.counters.timestamp_drops.load(Ordering::Relaxed), 0);
        assert_eq!(p.counters.events_received.load(Ordering::Relaxed), 1);
    }

    /// A sample that arrives while an older one is parked must not
    /// overtake it through the queue, even when the queue has room.
    #[tokio::test]
    async fn a_parked_sample_keeps_later_samples_behind_it() {
        let (tx, mut rx) = mpsc::channel(1);
        let p = Producer::new(tx.clone());
        p.event(1.0, 3);
        p.event(2.0, 2);
        assert_eq!(
            value(rx.recv().await.unwrap()),
            ArchiverValue::ScalarDouble(1.0)
        );
        p.event(3.0, 1);
        assert!(rx.try_recv().is_err(), "3.0 went past the parked 2.0");
        assert_eq!(p.overflow_drops(), 1);

        let cancel = CancellationToken::new();
        let drainer = tokio::spawn(drain_overflow_slot(
            p.slot.clone(),
            tx,
            cancel.clone(),
            None,
            || {},
        ));
        assert_eq!(
            value(rx.recv().await.unwrap()),
            ArchiverValue::ScalarDouble(3.0)
        );
        cancel.cancel();
        drainer.await.unwrap();
    }

    /// A sample the drain took and has not queued yet keeps later samples
    /// behind it, even when the queue has room for them.
    #[tokio::test]
    async fn a_sample_being_delivered_keeps_later_samples_behind_it() {
        let (tx, mut rx) = mpsc::channel(1);
        let p = Producer::new(tx.clone());
        p.event(1.0, 3);
        p.event(2.0, 2);
        let taken = p.slot.take().expect("2.0 parked");
        assert_eq!(
            value(rx.recv().await.unwrap()),
            ArchiverValue::ScalarDouble(1.0)
        );
        p.event(3.0, 1);
        assert!(rx.try_recv().is_err(), "3.0 went past 2.0");
        tx.send(taken).await.unwrap();
        assert_eq!(
            value(rx.recv().await.unwrap()),
            ArchiverValue::ScalarDouble(2.0)
        );
        assert_eq!(
            p.slot.take().map(value),
            Some(ArchiverValue::ScalarDouble(3.0))
        );
        assert!(p.slot.take().is_none());
        assert_eq!(p.overflow_drops(), 0);
    }

    /// Cancel with a sample parked after the drainer's last pass: the
    /// final pass still delivers it.
    #[tokio::test]
    async fn cancel_delivers_the_sample_parked_last() {
        let (tx, mut rx) = mpsc::channel(1);
        let p = Producer::new(tx.clone());
        let cancel = CancellationToken::new();
        let drainer = tokio::spawn(drain_overflow_slot(
            p.slot.clone(),
            tx,
            cancel.clone(),
            None,
            || {},
        ));
        tokio::task::yield_now().await;
        p.event(1.0, 2);
        p.event(2.0, 1);
        cancel.cancel();
        // The final pass waits for queue space like any delivery, so
        // the consumer must drain before the drainer can end.
        assert_eq!(
            value(rx.recv().await.unwrap()),
            ArchiverValue::ScalarDouble(1.0)
        );
        assert_eq!(
            value(rx.recv().await.unwrap()),
            ArchiverValue::ScalarDouble(2.0)
        );
        drainer.await.unwrap();
    }

    #[tokio::test]
    async fn closed_queue_drops_without_an_overflow_count() {
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        let p = Producer::new(tx);
        p.event(1.0, 1);
        assert_eq!(p.overflow_drops(), 0);
        assert!(p.slot.take().is_none());
    }
}

/// Java `PVMetrics.addConnectionLostRegainedFields`: only the first
/// sample of a generation carries `startup`, and a loss regained within
/// its second is not reported.
fn attach_cnx_lost_headers(sample: &mut ArchiverSample, first: FirstAfterConnect, now_secs: i64) {
    let (FirstAfterConnect::Startup { lost_secs } | FirstAfterConnect::Regained { lost_secs }) =
        first;
    sample
        .field_values
        .push(("cnxlostepsecs".to_string(), lost_secs.to_string()));
    sample
        .field_values
        .push(("cnxregainedepsecs".to_string(), now_secs.to_string()));
    if let FirstAfterConnect::Startup { .. } = first {
        sample
            .field_values
            .push(("startup".to_string(), "true".to_string()));
    }
}

/// Snapshot the extras cache into `sample.field_values`. We sort for stable
/// PB output across runs (the protobuf field is repeated; consumers that
/// diff/compare files appreciate determinism).
fn attach_extras(extras: &ExtraFieldsCache, sample: &mut ArchiverSample) {
    if extras.is_empty() {
        return;
    }
    let mut entries: Vec<(String, String)> = extras
        .iter()
        .map(|e| (e.key().clone(), e.value().clone()))
        .collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    sample.field_values = entries;
}

/// Render an EpicsValue as the string we'll persist in the metadata field
/// slot. Numeric scalars get `Display`-format; strings pass through; arrays
/// fall back to JSON-ish bracket notation. Stays in sync with what Java
/// archiver writes into PVTypeInfo's `archiveFields` blob (a string map).
fn epics_value_to_field_string(val: &EpicsValue) -> String {
    match val {
        EpicsValue::String(s) => s.to_string(),
        EpicsValue::Short(v) => v.to_string(),
        EpicsValue::Float(v) => v.to_string(),
        EpicsValue::Enum(v) => v.to_string(),
        // Transient NTEnum carrier: render the index, same as `Enum`.
        EpicsValue::EnumWithChoices { index, .. } => index.to_string(),
        EpicsValue::Char(v) => v.to_string(),
        EpicsValue::UChar(v) => v.to_string(),
        EpicsValue::Long(v) => v.to_string(),
        EpicsValue::Int64(v) => v.to_string(),
        EpicsValue::UInt64(v) => v.to_string(),
        EpicsValue::UShort(v) => v.to_string(),
        EpicsValue::ULong(v) => v.to_string(),
        EpicsValue::Double(v) => v.to_string(),
        EpicsValue::ShortArray(v) => format!("{v:?}"),
        EpicsValue::FloatArray(v) => format!("{v:?}"),
        EpicsValue::EnumArray(v) => format!("{v:?}"),
        EpicsValue::DoubleArray(v) => format!("{v:?}"),
        EpicsValue::LongArray(v) => format!("{v:?}"),
        EpicsValue::Int64Array(v) => format!("{v:?}"),
        EpicsValue::UInt64Array(v) => format!("{v:?}"),
        EpicsValue::UShortArray(v) => format!("{v:?}"),
        EpicsValue::ULongArray(v) => format!("{v:?}"),
        EpicsValue::CharArray(v) => String::from_utf8_lossy(v).into_owned(),
        EpicsValue::UCharArray(v) => String::from_utf8_lossy(v).into_owned(),
        EpicsValue::StringArray(v) => format!("{v:?}"),
    }
}

impl ChannelManager {
    /// Spawn a long-running task that subscribes to `<pv>.<field>` and updates
    /// `extras` with each event. Owned by `parent_token` so pause/destroy cleans
    /// it up alongside the main PV, and tracked by `pv_tasks` so `stop_and_finalize`
    /// waits for it.
    fn spawn_extra_field_monitor(
        &self,
        pv_tasks: &TaskTracker,
        pv_name: &str,
        field: &str,
        extras: Arc<ExtraFieldsCache>,
        parent_token: CancellationToken,
        counters: Arc<PvCounters>,
    ) {
        let full_name = format!("{pv_name}.{field}");
        let channel = self.ca_client.create_channel(&full_name);
        let field_owned = field.to_string();
        let pv_owned = pv_name.to_string();

        // Catch-unwind boundary: a panic from the CA client (e.g. malformed
        // wire frame, allocation failure inside epics_rs) would propagate to
        // the runtime and abort sibling tasks of this worker thread. Trap it
        // here, log with PV+field context, and return normally so the runtime
        // remains healthy.
        let panic_pv = pv_owned.clone();
        let panic_field = field_owned.clone();
        self.tasks.spawn(pv_tasks.track_future(async move {
            let body = std::panic::AssertUnwindSafe(extra_field_monitor_body(
                channel,
                pv_owned,
                field_owned,
                extras,
                parent_token,
                counters,
            ));
            if let Err(payload) = futures::FutureExt::catch_unwind(body).await {
                let msg = panic_payload_msg(&payload);
                error!(
                    pv = panic_pv,
                    field = panic_field,
                    "Extra-field monitor panicked: {msg}"
                );
            }
        }));
    }
}

/// Body of the spawned extra-field monitor. Split out so the spawn site
/// can wrap it in `catch_unwind`.
async fn extra_field_monitor_body(
    channel: CaChannel,
    pv_owned: String,
    field_owned: String,
    extras: Arc<ExtraFieldsCache>,
    parent_token: CancellationToken,
    counters: Arc<PvCounters>,
) {
    // Initial connect attempt — failure here is non-fatal (the field may
    // not exist on every IOC; we just leave the cache empty).
    let connected = tokio::select! {
        _ = parent_token.cancelled() => return,
        r = channel.wait_connected(CA_CONNECT_TIMEOUT) => r,
    };
    if connected.is_err() {
        debug!(
            pv = pv_owned,
            field = field_owned,
            "Extra-field channel did not connect within timeout (will keep retrying via subscribe)"
        );
    }

    // Exponential backoff for misconfigured fields (e.g. operator
    // listed `.HIHI` on a PV that doesn't expose it). Without this
    // we'd retry every 5s forever, churning CA search packets and
    // file descriptors. The cap is 60s; one warn at the cap so
    // ops know to fix archive_fields.
    let mut backoff = CA_RETRY_DELAY;
    let max_backoff = Duration::from_secs(60);
    let mut warned_at_cap = false;

    loop {
        // Cancel-aware subscribe attempt.
        tokio::select! {
            _ = parent_token.cancelled() => return,
            sub = channel.subscribe_with_mask(0.0, ARCHIVE_EVENTS) => {
                let mut monitor = match sub {
                    Ok(m) => m,
                    Err(e) => {
                        // Java parity (8fe73eb): bump the transient
                        // counter so a misconfigured `.HIHI` field
                        // shows up in the rate / drop reports.
                        counters.transient_error_count.fetch_add(1, Ordering::Relaxed);
                        debug!(
                            pv = pv_owned,
                            field = field_owned,
                            ?backoff,
                            "Extra-field subscribe failed: {e}; retrying"
                        );
                        if backoff >= max_backoff && !warned_at_cap {
                            warn!(
                                pv = pv_owned,
                                field = field_owned,
                                "Extra-field repeatedly fails to subscribe; \
                                 check archive_fields config (now retrying every 60s)"
                            );
                            warned_at_cap = true;
                        }
                        let sleep_for = backoff;
                        backoff = (backoff * 2).min(max_backoff);
                        tokio::select! {
                            _ = parent_token.cancelled() => return,
                            _ = tokio::time::sleep(sleep_for) => continue,
                        }
                    }
                };
                // Subscribe succeeded — reset backoff so the next
                // failure starts at the short delay again.
                backoff = CA_RETRY_DELAY;
                warned_at_cap = false;
                loop {
                    tokio::select! {
                        _ = parent_token.cancelled() => return,
                        ev = monitor.recv() => match ev {
                            Some(Ok(snapshot)) => {
                                extras.insert(
                                    field_owned.clone(),
                                    epics_value_to_field_string(&snapshot.value),
                                );
                            }
                            Some(Err(CaError::Disconnected)) => {}
                            Some(Err(e)) => {
                                counters.transient_error_count.fetch_add(1, Ordering::Relaxed);
                                debug!(
                                    pv = pv_owned,
                                    field = field_owned,
                                    "Extra-field monitor error: {e}"
                                );
                            }
                            None => break, // resubscribe
                        }
                    }
                }
            }
        }
    }
}

/// Format a panic payload (Box<dyn Any>) as a printable string. Mirrors
/// what `std::panicking::default_hook` extracts for the message.
fn panic_payload_msg(payload: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "<non-string panic payload>".to_string()
    }
}

/// Resolve the data-bearing sub-field of a PVA value. NTScalar /
/// NTScalarArray / NTEnum wrap the raw value in a `value` field; bare
/// scalars are passed through.
fn pv_value_field(field: &PvField) -> &PvField {
    match field {
        PvField::Structure(s) => s.get_field("value").unwrap_or(field),
        _ => field,
    }
}

/// Descriptor-side twin of [`pv_value_field`]: the `value` member of a
/// structure descriptor, or the descriptor itself.
fn pv_value_desc(desc: &FieldDesc) -> &FieldDesc {
    match desc {
        FieldDesc::Structure { fields, .. } => fields
            .iter()
            .find(|(name, _)| name == "value")
            .map_or(desc, |(_, d)| d),
        _ => desc,
    }
}

/// Element type of an untyped scalar array: the channel introspection
/// names it even when the array is empty; the first element is only
/// the fallback when the descriptor does not describe a scalar array.
fn untyped_array_element_type(items: &[ScalarValue], desc: &FieldDesc) -> Option<ScalarType> {
    match pv_value_desc(desc) {
        FieldDesc::ScalarArray(st) => Some(*st),
        _ => items.first().map(ScalarValue::scalar_type),
    }
}

/// Map a PVA `ScalarValue` to an archiver `ArchiverValue`.
fn scalar_value_to_archiver(s: &ScalarValue) -> ArchiverValue {
    match s {
        ScalarValue::Boolean(v) => ArchiverValue::ScalarEnum(*v as i32),
        ScalarValue::Byte(v) => ArchiverValue::ScalarByte(vec![*v as u8]),
        ScalarValue::UByte(v) => ArchiverValue::ScalarByte(vec![*v]),
        ScalarValue::Short(v) => ArchiverValue::ScalarShort(*v as i32),
        ScalarValue::UShort(v) => ArchiverValue::ScalarShort(*v as i32),
        ScalarValue::Int(v) => ArchiverValue::ScalarInt(*v),
        ScalarValue::UInt(v) => ArchiverValue::ScalarInt(*v as i32),
        ScalarValue::Long(v) => ArchiverValue::ScalarInt(*v as i32),
        ScalarValue::ULong(v) => ArchiverValue::ScalarInt(*v as i32),
        ScalarValue::Float(v) => ArchiverValue::ScalarFloat(*v),
        ScalarValue::Double(v) => ArchiverValue::ScalarDouble(*v),
        ScalarValue::String(s) => ArchiverValue::ScalarString(s.to_string()),
    }
}

/// Extract an `ArchiverValue` from a top-level PVA value. NTScalar /
/// NTScalarArray are unwrapped via `value`; NTEnum collapses to
/// `ScalarEnum(index)` (Java archiver parity — choices land in the
/// monitor callback's extras cache); bare Structure roots (NTTable,
/// NTNDArray, user-defined NTs) wire-encode the whole root as opaque
/// [`ArchiverValue::V4GenericBytes`] so retrieval can reconstruct the
/// full structure.
///
/// `canonical_desc` is the channel-INIT descriptor that producers
/// (monitor/scan/live_value callsites) plumb through so
/// [`encode_pv_field_self_describing`] preserves Union / UnionArray
/// / Variant shapes that [`PvField::descriptor()`] would degrade.
/// Required at every callsite — there is no value-recovery fallback.
fn pv_field_scalar_to_archiver(
    field: &PvField,
    canonical_desc: &epics_rs::pva::pvdata::FieldDesc,
) -> Option<ArchiverValue> {
    // NTEnum special-case: take the `value.index` int as the scalar
    // sample. Must run before `pv_value_field` peeling, because
    // peeling on an NTEnum returns the inner `enum_t` Structure,
    // which would fall through to the V4GenericBytes path.
    if let Some((index, _)) = nt_enum_parts(field) {
        return Some(ArchiverValue::ScalarEnum(index));
    }
    match pv_value_field(field) {
        PvField::Scalar(s) => Some(scalar_value_to_archiver(s)),
        PvField::ScalarArrayTyped(arr) => Some(typed_scalar_array_to_archiver(arr)),
        PvField::ScalarArray(items) => {
            // Untyped scalar-array path: the decoder leaves string
            // arrays untyped. Promote to the typed form so a single
            // converter covers both; an empty array is a valid sample.
            let st = untyped_array_element_type(items, canonical_desc)?;
            let typed = TypedScalarArray::from_scalar_values(items, st)?;
            Some(typed_scalar_array_to_archiver(&typed))
        }
        // Any other shape — NTTable (`value` is itself a Structure of
        // column arrays), NTNDArray, user-defined NTs — archive the
        // root PvField (NOT the unwrapped value, which would lose
        // labels / alarm / timeStamp) as opaque V4GenericBytes.
        _ => Some(ArchiverValue::V4GenericBytes(
            encode_pv_field_self_describing(field, canonical_desc),
        )),
    }
}

/// Pick the `(ArchDbType, element_count)` to record at archive_pv time
/// from a PVA introspection-pvget result.
///
/// - NTScalar / NTScalarArray: typed by the unwrapped `value` field.
/// - Bare scalar / scalar-array root: typed directly.
/// - Anything else (NTTable, NTNDArray, user-defined NT structures):
///   archived as [`ArchDbType::V4GenericBytes`] with element_count = 1
///   (the structure as a whole is one sample; inner cardinality is
///   carried inside the wire-encoded bytes).
fn pv_field_to_arch_db_type(field: &PvField, desc: &FieldDesc) -> Option<(ArchDbType, i32)> {
    // NTEnum: register as ScalarEnum (the index is the archived
    // value); choices live in extras_cache rather than the dbr_type.
    if nt_enum_parts(field).is_some() {
        return Some((ArchDbType::ScalarEnum, 1));
    }
    let value = pv_value_field(field);
    Some(match value {
        PvField::Scalar(s) => (scalar_value_to_arch_db_type(s), 1),
        PvField::ScalarArray(arr) => {
            let st = untyped_array_element_type(arr, desc)?;
            (scalar_type_to_waveform(st), arr.len() as i32)
        }
        PvField::ScalarArrayTyped(arr) => {
            (scalar_type_to_waveform(arr.scalar_type()), arr.len() as i32)
        }
        _ => (ArchDbType::V4GenericBytes, 1),
    })
}

/// Scalar-form ArchDbType for a [`ScalarValue`].
fn scalar_value_to_arch_db_type(s: &ScalarValue) -> ArchDbType {
    match s {
        ScalarValue::Boolean(_) => ArchDbType::ScalarEnum,
        ScalarValue::Byte(_) | ScalarValue::UByte(_) => ArchDbType::ScalarByte,
        ScalarValue::Short(_) | ScalarValue::UShort(_) => ArchDbType::ScalarShort,
        ScalarValue::Int(_)
        | ScalarValue::UInt(_)
        | ScalarValue::Long(_)
        | ScalarValue::ULong(_) => ArchDbType::ScalarInt,
        ScalarValue::Float(_) => ArchDbType::ScalarFloat,
        ScalarValue::Double(_) => ArchDbType::ScalarDouble,
        ScalarValue::String(_) => ArchDbType::ScalarString,
    }
}

/// Waveform-form ArchDbType for a [`ScalarType`].
fn scalar_type_to_waveform(st: ScalarType) -> ArchDbType {
    match st {
        ScalarType::Boolean => ArchDbType::WaveformEnum,
        ScalarType::Byte | ScalarType::UByte => ArchDbType::WaveformByte,
        ScalarType::Short | ScalarType::UShort => ArchDbType::WaveformShort,
        ScalarType::Int | ScalarType::UInt | ScalarType::Long | ScalarType::ULong => {
            ArchDbType::WaveformInt
        }
        ScalarType::Float => ArchDbType::WaveformFloat,
        ScalarType::Double => ArchDbType::WaveformDouble,
        ScalarType::String => ArchDbType::WaveformString,
    }
}

/// Convert a [`TypedScalarArray`] into the matching [`ArchiverValue`]
/// vector variant. Widening (i8/i16/i64 → i32) mirrors the scalar path
/// in [`scalar_value_to_archiver`], so a waveform of `Long` stores as
/// `VectorInt` (out-of-range values truncate, same caveat as the CA
/// `DbFieldType::Int64` mapping).
fn typed_scalar_array_to_archiver(arr: &TypedScalarArray) -> ArchiverValue {
    match arr {
        TypedScalarArray::Boolean(a) => {
            ArchiverValue::VectorEnum(a.iter().map(|&b| b as i32).collect())
        }
        TypedScalarArray::Byte(a) => {
            ArchiverValue::VectorChar(a.iter().map(|&v| v as u8).collect())
        }
        TypedScalarArray::UByte(a) => ArchiverValue::VectorChar(a.to_vec()),
        TypedScalarArray::Short(a) => {
            ArchiverValue::VectorShort(a.iter().map(|&v| v as i32).collect())
        }
        TypedScalarArray::UShort(a) => {
            ArchiverValue::VectorShort(a.iter().map(|&v| v as i32).collect())
        }
        TypedScalarArray::Int(a) => ArchiverValue::VectorInt(a.to_vec()),
        TypedScalarArray::UInt(a) => {
            ArchiverValue::VectorInt(a.iter().map(|&v| v as i32).collect())
        }
        TypedScalarArray::Long(a) => {
            ArchiverValue::VectorInt(a.iter().map(|&v| v as i32).collect())
        }
        TypedScalarArray::ULong(a) => {
            ArchiverValue::VectorInt(a.iter().map(|&v| v as i32).collect())
        }
        TypedScalarArray::Float(a) => ArchiverValue::VectorFloat(a.to_vec()),
        TypedScalarArray::Double(a) => ArchiverValue::VectorDouble(a.to_vec()),
        TypedScalarArray::String(a) => {
            ArchiverValue::VectorString(a.iter().map(|s| s.to_string()).collect())
        }
    }
}

/// NTEnum shape detection. Returns `Some((index, choices))` when
/// `field` is a Structure whose `struct_id` starts with
/// `"epics:nt/NTEnum"` AND carries a `value` substructure of the
/// `enum_t` shape (`index: integer`, `choices: string[]`). Java
/// archiver follows the same dual gate — explicit normative ID +
/// shape match — to avoid mis-classifying user structs that happen
/// to expose an `index` field.
///
/// `choices` is `None` when the substructure omits the field; the
/// monitor callback then leaves the prior cached value in place.
fn nt_enum_parts(field: &PvField) -> Option<(i32, Option<Vec<String>>)> {
    let PvField::Structure(root) = field else {
        return None;
    };
    if !root.struct_id.starts_with("epics:nt/NTEnum") {
        return None;
    }
    let PvField::Structure(inner) = root.get_field("value")? else {
        return None;
    };
    let index = match inner.get_field("index")? {
        PvField::Scalar(ScalarValue::Int(v)) => *v,
        PvField::Scalar(ScalarValue::Long(v)) => *v as i32,
        PvField::Scalar(ScalarValue::Short(v)) => *v as i32,
        PvField::Scalar(ScalarValue::UInt(v)) => *v as i32,
        PvField::Scalar(ScalarValue::ULong(v)) => *v as i32,
        PvField::Scalar(ScalarValue::UShort(v)) => *v as i32,
        _ => return None,
    };
    let choices = match inner.get_field("choices") {
        Some(PvField::ScalarArrayTyped(TypedScalarArray::String(arr))) => {
            Some(arr.iter().map(|s| s.to_string()).collect())
        }
        Some(PvField::ScalarArray(items)) => {
            let mut out = Vec::with_capacity(items.len());
            for s in items {
                if let ScalarValue::String(c) = s {
                    out.push(c.to_string());
                } else {
                    return None; // mixed-type choices array — reject
                }
            }
            Some(out)
        }
        Some(_) => return None,
        None => None,
    };
    Some((index, choices))
}

/// Encode NTEnum `choices` (UTF-8 strings) into the extras-cache
/// payload that lands in `field_values` per sample. JSON-array form
/// so retrieval clients can `JSON.parse(meta.enum_strs)` directly —
/// pipe/comma delimiters would break on choice names that contain
/// those characters. Hand-rolled to avoid pulling `serde_json` into
/// archiver-engine for a single string.
fn nt_enum_choices_to_extras(choices: &[String]) -> String {
    let mut out = String::with_capacity(2 + choices.iter().map(|s| s.len() + 3).sum::<usize>());
    out.push('[');
    for (i, c) in choices.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push('"');
        for ch in c.chars() {
            match ch {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                c if (c as u32) < 0x20 => {
                    use std::fmt::Write;
                    let _ = write!(out, "\\u{:04x}", c as u32);
                }
                c => out.push(c),
            }
        }
        out.push('"');
    }
    out.push(']');
    out
}

/// Refresh the extras cache for an NTEnum-shaped monitor event so
/// downstream retrieval can surface `enum_strs` alongside the
/// archived index. No-op when `field` is not an NTEnum or its
/// `choices` substructure is absent (cached value from the last
/// successful event stays put).
fn refresh_nt_enum_extras(field: &PvField, extras: &ExtraFieldsCache) {
    if let Some((_, Some(choices))) = nt_enum_parts(field) {
        extras.insert("enum_strs".to_string(), nt_enum_choices_to_extras(&choices));
    }
}

/// Serialize a top-level [`PvField`] (NTTable, NTNDArray, user-defined
/// structures) as the self-describing payload stored under
/// [`ArchDbType::V4GenericBytes`]. Layout is `type_desc || value` in
/// PVA wire format (BigEndian), so each sample on disk is decodable
/// in isolation — no shared introspection cache needed across the
/// archive day-roll boundary.
///
/// `canonical_desc` is the channel's introspection descriptor captured
/// at INIT (via `pvinfo` / `pvget_full` / per-event `pvmonitor_handle`
/// callback). It is **required**: `PvField::descriptor()` recovery
/// is lossy for `Union` (drops sibling variants), `UnionArray`
/// (empties variants list), and `Variant` (degrades to bare
/// `Variant`) — see epics-pva-rs `structure.rs:descriptor` doc. The
/// archiver invariant is that every V4 sample on disk preserves the
/// channel-level descriptor, so callers must plumb it through rather
/// than relying on value-recovery.
fn encode_pv_field_self_describing(
    field: &PvField,
    canonical_desc: &epics_rs::pva::pvdata::FieldDesc,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    encode_type_desc(canonical_desc, ByteOrder::Big, &mut out);
    encode_pv_field(field, canonical_desc, ByteOrder::Big, &mut out);
    out
}

/// Map a CA field name (`HIHI`, `LOLO`, `EGU`, …) to the dotted
/// pvAccess path under an NTScalar / NTScalarArray. Returns `None`
/// for fields that have no PVA equivalent — caller should drop them
/// silently rather than building an unsatisfiable pvRequest.
fn ca_archive_field_to_pva_path(field: &str) -> Option<&'static str> {
    Some(match field {
        // display sub-structure
        "EGU" => "display.units",
        "PREC" => "display.precision",
        "DESC" => "display.description",
        "HOPR" => "display.limitHigh",
        "LOPR" => "display.limitLow",
        // valueAlarm sub-structure (alarm thresholds)
        "HIHI" => "valueAlarm.highAlarmLimit",
        "LOLO" => "valueAlarm.lowAlarmLimit",
        "HIGH" => "valueAlarm.highWarningLimit",
        "LOW" => "valueAlarm.lowWarningLimit",
        "HHSV" => "valueAlarm.highAlarmSeverity",
        "LLSV" => "valueAlarm.lowAlarmSeverity",
        "HSV" => "valueAlarm.highWarningSeverity",
        "LSV" => "valueAlarm.lowWarningSeverity",
        "HYST" => "valueAlarm.hysteresis",
        // control sub-structure (drive limits)
        "DRVH" => "control.limitHigh",
        "DRVL" => "control.limitLow",
        _ => return None,
    })
}

/// Walk a dotted PVA field path (`valueAlarm.highAlarmLimit`) from
/// the root [`PvField`]. Returns `None` if any segment is missing or
/// the path lands on a non-structure intermediate.
fn pv_field_walk_path<'a>(root: &'a PvField, path: &str) -> Option<&'a PvField> {
    let mut current = root;
    for segment in path.split('.') {
        let PvField::Structure(s) = current else {
            return None;
        };
        current = s.get_field(segment)?;
    }
    Some(current)
}

/// Stringify a [`ScalarValue`] for storage in the per-sample extras
/// map. Java archiver's `archiveFields` blob is a string-string map,
/// so we mirror that wire shape.
fn scalar_value_to_string(s: &ScalarValue) -> String {
    match s {
        ScalarValue::Boolean(v) => v.to_string(),
        ScalarValue::Byte(v) => v.to_string(),
        ScalarValue::Short(v) => v.to_string(),
        ScalarValue::Int(v) => v.to_string(),
        ScalarValue::Long(v) => v.to_string(),
        ScalarValue::UByte(v) => v.to_string(),
        ScalarValue::UShort(v) => v.to_string(),
        ScalarValue::UInt(v) => v.to_string(),
        ScalarValue::ULong(v) => v.to_string(),
        ScalarValue::Float(v) => v.to_string(),
        ScalarValue::Double(v) => v.to_string(),
        ScalarValue::String(s) => s.to_string(),
    }
}

/// Element count for a PVA value: 1 for scalar, length for arrays,
/// 0 for unsupported shapes (treated as "unknown" by callers).
fn pv_field_element_count(field: &PvField) -> i32 {
    match pv_value_field(field) {
        PvField::Scalar(_) => 1,
        PvField::ScalarArray(arr) => arr.len() as i32,
        PvField::ScalarArrayTyped(t) => t.len() as i32,
        _ => 0,
    }
}

/// Pull `(precision, units)` out of an NTScalar / NTScalarArray's
/// `display` sub-structure. Returns `(None, None)` for bare scalars
/// or structures missing `display` (some servers omit it).
/// Negative precision is the Java EAA "no precision info" sentinel —
/// treat it the same as missing so we don't surface "-1" to the UI.
fn pv_field_extract_display(field: &PvField) -> (Option<String>, Option<String>) {
    let PvField::Structure(s) = field else {
        return (None, None);
    };
    let Some(PvField::Structure(disp)) = s.get_field("display") else {
        return (None, None);
    };
    let prec = match disp.get_field("precision") {
        Some(PvField::Scalar(ScalarValue::Int(p))) if *p >= 0 => Some(p.to_string()),
        Some(PvField::Scalar(ScalarValue::Short(p))) if *p >= 0 => Some(p.to_string()),
        Some(PvField::Scalar(ScalarValue::Long(p))) if *p >= 0 => Some(p.to_string()),
        _ => None,
    };
    let egu = match disp.get_field("units") {
        Some(PvField::Scalar(ScalarValue::String(u))) => {
            // Byte-preserving `PvString` → lossy text for the EGU slot.
            let lossy = u.as_str_lossy();
            let t = lossy.trim();
            if t.is_empty() {
                None
            } else {
                Some(t.to_string())
            }
        }
        _ => None,
    };
    (prec, egu)
}

/// Pull the IOC-reported timestamp out of an NTScalar / NTScalarArray.
/// Falls back to `SystemTime::now()` when the structure lacks a usable
/// `timeStamp` sub-field, so a malformed server doesn't drop samples.
fn pv_field_extract_timestamp(field: &PvField) -> SystemTime {
    let PvField::Structure(s) = field else {
        return SystemTime::now();
    };
    let Some(PvField::Structure(ts)) = s.get_field("timeStamp") else {
        return SystemTime::now();
    };
    // Checked conversions throughout: a negative or absurd
    // `secondsPastEpoch` (an IOC with an unset clock, a corrupt
    // structure) is "not a usable timeStamp" per the contract above,
    // not a reason to panic the reactor task — `Duration::new` and
    // `UNIX_EPOCH + d` both panic on overflow, and a panic here kills
    // the subscription for every PV sharing the reactor.
    let secs = match ts.get_field("secondsPastEpoch") {
        Some(PvField::Scalar(ScalarValue::Long(v))) => u64::try_from(*v).ok(),
        Some(PvField::Scalar(ScalarValue::ULong(v))) => Some(*v),
        Some(PvField::Scalar(ScalarValue::Int(v))) => u64::try_from(*v).ok(),
        Some(PvField::Scalar(ScalarValue::UInt(v))) => Some(u64::from(*v)),
        _ => None,
    };
    let nanos = match ts.get_field("nanoseconds") {
        Some(PvField::Scalar(ScalarValue::Int(v))) => u32::try_from(*v).ok(),
        Some(PvField::Scalar(ScalarValue::UInt(v))) => Some(*v),
        _ => Some(0),
    };
    let (Some(secs), Some(nanos)) = (secs, nanos) else {
        return SystemTime::now();
    };
    Duration::from_secs(secs)
        .checked_add(Duration::from_nanos(u64::from(nanos)))
        .and_then(|d| SystemTime::UNIX_EPOCH.checked_add(d))
        .unwrap_or_else(SystemTime::now)
}

/// `alarm.severity` and `alarm.status` of an NT structure; 0 and 0 when
/// it has no alarm, as `DBRAlarm.convertPVAlarm` gives.
fn pv_field_extract_alarm(field: &PvField) -> (i32, i32) {
    let PvField::Structure(s) = field else {
        return (0, 0);
    };
    let Some(PvField::Structure(alarm)) = s.get_field("alarm") else {
        return (0, 0);
    };
    let int = |name| match alarm.get_field(name) {
        Some(PvField::Scalar(ScalarValue::Int(v))) => *v,
        _ => 0,
    };
    (int("severity"), int("status"))
}

/// What the IOC reported in one update: the value with its own time and
/// alarm. Every producer builds its sample from one, so no stored sample
/// loses the IOC's alarm.
struct Reading {
    value: ArchiverValue,
    timestamp: SystemTime,
    severity: i32,
    status: i32,
}

impl Reading {
    fn from_ca(dbr_type: ArchDbType, snapshot: &Snapshot) -> Self {
        Self {
            value: epics_value_to_archiver(dbr_type, &snapshot.value),
            timestamp: snapshot.timestamp.into(),
            severity: i32::from(snapshot.alarm.severity),
            status: i32::from(snapshot.alarm.status),
        }
    }

    fn from_pva(value: ArchiverValue, field: &PvField) -> Self {
        let (severity, status) = pv_field_extract_alarm(field);
        Self {
            value,
            timestamp: pv_field_extract_timestamp(field),
            severity,
            status,
        }
    }

    /// The sample to store, received at `now`: with the PV's archived
    /// fields, and the connection markers when it is the first since a
    /// connect.
    fn into_sample(self, extras: &ExtraFieldsCache) -> ArchiverSample {
        let mut sample = ArchiverSample {
            severity: self.severity,
            status: self.status,
            ..ArchiverSample::new(self.timestamp, self.value)
        };
        attach_extras(extras, &mut sample);
        sample
    }
}

/// Convert epics-base-rs DbFieldType to archiver ArchDbType.
/// Scalar form only. Arrays (`element_count > 1`) are promoted to the
/// waveform form by the registry (`ArchDbType::with_element_count`)
/// when the PV is registered.
fn dbr_field_to_arch_type(field_type: DbFieldType) -> ArchDbType {
    match field_type {
        DbFieldType::String => ArchDbType::ScalarString,
        DbFieldType::Short => ArchDbType::ScalarShort,
        DbFieldType::Float => ArchDbType::ScalarFloat,
        DbFieldType::Enum => ArchDbType::ScalarEnum,
        // DBF_UCHAR promotes to DBR_CHAR over CA (identical 1-byte
        // payload), so both land in the ScalarByte slot.
        DbFieldType::Char | DbFieldType::UChar => ArchDbType::ScalarByte,
        DbFieldType::Long => ArchDbType::ScalarInt,
        // PB PayloadType has no SCALAR_LONG (i64) — values outside i32 range
        // are truncated by the i32 cast in epics_value_to_archiver. The
        // unsigned 64/32-bit EPICS-internal types fold into the same i32
        // slot the way their `EpicsValue` samples do (UInt64/ULong → ScalarInt),
        // keeping the registered ArchDbType in lockstep with the per-sample
        // ArchiverValue produced by `epics_value_to_archiver`.
        DbFieldType::Int64 | DbFieldType::UInt64 | DbFieldType::ULong => ArchDbType::ScalarInt,
        // DBF_USHORT mirrors the PVA `ScalarValue::UShort` → ScalarShort path.
        DbFieldType::UShort => ArchDbType::ScalarShort,
        DbFieldType::Double => ArchDbType::ScalarDouble,
    }
}

/// Convert an epics-base-rs `EpicsValue` into the `ArchiverValue` of a
/// PV registered as `dbr_type`.
///
/// CA delivers a waveform whose current element count (NORD) is 1 as
/// the scalar variant — autosize subscriptions and gets carry count 1,
/// which decodes as a scalar — so a scalar arriving for a waveform PV
/// is promoted to its one-element vector here. The type gate
/// ([`of_archived_type`]) then compares the registered type against
/// itself. An array arriving
/// for a scalar PV is left alone: that is a real type change.
fn epics_value_to_archiver(dbr_type: ArchDbType, val: &EpicsValue) -> ArchiverValue {
    let value = match val {
        EpicsValue::String(s) => ArchiverValue::ScalarString(s.to_string()),
        EpicsValue::Short(v) => ArchiverValue::ScalarShort(*v as i32),
        EpicsValue::Float(v) => ArchiverValue::ScalarFloat(*v),
        EpicsValue::Enum(v) => ArchiverValue::ScalarEnum(*v as i32),
        // Transient NTEnum carrier: archive the index, same as `Enum`.
        EpicsValue::EnumWithChoices { index, .. } => ArchiverValue::ScalarEnum(*index as i32),
        EpicsValue::Char(v) => ArchiverValue::ScalarByte(vec![*v]),
        EpicsValue::UChar(v) => ArchiverValue::ScalarByte(vec![*v]),
        EpicsValue::Long(v) => ArchiverValue::ScalarInt(*v),
        // i64/u64/u32 fold into the i32 ScalarInt slot (out-of-range values
        // truncate) — matches the `DbFieldType` registration mapping above.
        EpicsValue::Int64(v) => ArchiverValue::ScalarInt(*v as i32),
        EpicsValue::UInt64(v) => ArchiverValue::ScalarInt(*v as i32),
        EpicsValue::ULong(v) => ArchiverValue::ScalarInt(*v as i32),
        EpicsValue::UShort(v) => ArchiverValue::ScalarShort(*v as i32),
        EpicsValue::Double(v) => ArchiverValue::ScalarDouble(*v),
        EpicsValue::ShortArray(v) => {
            ArchiverValue::VectorShort(v.iter().map(|x| *x as i32).collect())
        }
        EpicsValue::FloatArray(v) => ArchiverValue::VectorFloat(v.to_vec()),
        EpicsValue::EnumArray(v) => {
            ArchiverValue::VectorEnum(v.iter().map(|x| *x as i32).collect())
        }
        EpicsValue::DoubleArray(v) => ArchiverValue::VectorDouble(v.to_vec()),
        EpicsValue::LongArray(v) => ArchiverValue::VectorInt(v.to_vec()),
        EpicsValue::Int64Array(v) => {
            ArchiverValue::VectorInt(v.iter().map(|x| *x as i32).collect())
        }
        EpicsValue::UInt64Array(v) => {
            ArchiverValue::VectorInt(v.iter().map(|x| *x as i32).collect())
        }
        EpicsValue::ULongArray(v) => {
            ArchiverValue::VectorInt(v.iter().map(|x| *x as i32).collect())
        }
        EpicsValue::UShortArray(v) => {
            ArchiverValue::VectorShort(v.iter().map(|x| *x as i32).collect())
        }
        EpicsValue::CharArray(v) => ArchiverValue::VectorChar(v.to_vec()),
        EpicsValue::UCharArray(v) => ArchiverValue::VectorChar(v.to_vec()),
        EpicsValue::StringArray(v) => {
            ArchiverValue::VectorString(v.iter().map(|s| s.to_string()).collect())
        }
    };
    if dbr_type.is_waveform() {
        value.into_vector()
    } else {
        value
    }
}

#[cfg(test)]
mod ca_value_tests {
    use super::*;

    /// A count-1 CA event on a waveform PV decodes as a scalar; the
    /// converter stores it as the PV's one-element waveform.
    #[test]
    fn scalar_event_on_a_waveform_pv_is_a_one_element_vector() {
        assert_eq!(
            epics_value_to_archiver(ArchDbType::WaveformDouble, &EpicsValue::Double(5.0)),
            ArchiverValue::VectorDouble(vec![5.0])
        );
        assert_eq!(
            epics_value_to_archiver(ArchDbType::WaveformInt, &EpicsValue::Long(7)),
            ArchiverValue::VectorInt(vec![7])
        );
    }

    #[test]
    fn scalar_pvs_and_array_events_are_unchanged() {
        assert_eq!(
            epics_value_to_archiver(ArchDbType::ScalarDouble, &EpicsValue::Double(5.0)),
            ArchiverValue::ScalarDouble(5.0)
        );
        assert_eq!(
            epics_value_to_archiver(
                ArchDbType::WaveformDouble,
                &EpicsValue::DoubleArray(vec![1.0, 2.0].into())
            ),
            ArchiverValue::VectorDouble(vec![1.0, 2.0])
        );
        // An array on a scalar PV stays a type change for the gate.
        assert_eq!(
            epics_value_to_archiver(
                ArchDbType::ScalarDouble,
                &EpicsValue::DoubleArray(vec![1.0].into())
            )
            .db_type(),
            ArchDbType::WaveformDouble
        );
    }
}

/// Tunables for [`write_loop_with_config`]. Production uses the
/// defaults via [`write_loop`]; tests dial the timeouts down to
/// sub-second values so failure-injection cases finish in a few
/// hundred milliseconds instead of minutes.
#[derive(Debug, Clone)]
pub struct WriteLoopConfig {
    /// How often to call `flush_ingest_writes` and commit the
    /// pending `last_event` timestamps to the registry.
    pub flush_period: Duration,
    /// Bound on how long write_loop waits for a single
    /// `append_event_with_meta` JoinHandle. On timeout the sample
    /// is logged as abandoned-but-may-succeed-late and the loop
    /// moves on (the spawn_blocking task remains parked on the
    /// blocking pool — per-PV serialization in PlainPB keeps any
    /// late completion ordered behind subsequent same-PV samples).
    pub append_timeout: Duration,
    /// Bound on how long write_loop waits for one
    /// `flush_ingest_writes` JoinHandle during the periodic flush.
    /// On timeout, every pending `ts_updates` entry is deferred to
    /// the next cycle (we don't know which PVs reached disk).
    pub flush_timeout: Duration,
    /// Bound on each individual append issued during the shutdown
    /// drain.
    pub drain_per_sample_timeout: Duration,
    /// Total wall-clock budget for the shutdown drain. Once
    /// exceeded, remaining buffered samples are abandoned without
    /// even attempting an append, so a wedged STS can't stretch an
    /// orderly stop into "kill -9".
    pub drain_total_budget: Duration,
    /// Bound on the final `flush_writes` issued at shutdown.
    pub shutdown_flush_timeout: Duration,
}

impl Default for WriteLoopConfig {
    fn default() -> Self {
        Self {
            flush_period: Duration::from_secs(10),
            append_timeout: Duration::from_secs(30),
            flush_timeout: Duration::from_secs(30),
            drain_per_sample_timeout: Duration::from_secs(5),
            drain_total_budget: Duration::from_secs(30),
            shutdown_flush_timeout: Duration::from_secs(15),
        }
    }
}

/// Tunables for [`run_sharded_write_pool`].
///
/// `shards = 1` is the legacy single-worker layout and incurs no
/// dispatcher overhead. `shards > 1` spawns a dispatcher that hashes
/// each sample's `pv_name` to a fixed shard (so any one PV's samples
/// always land in the same per-shard write_loop, preserving
/// timestamp ordering) and N parallel shard workers — different PVs
/// can append concurrently instead of queueing behind a single task.
/// Sites with many active PVs and a fast STS should set this to
/// `min(num_cpus, expected concurrent slow appends)`.
#[derive(Debug, Clone)]
pub struct ShardedWritePoolConfig {
    /// Number of parallel shard workers. Must be ≥ 1; `1` is the
    /// degenerate case (no dispatcher, behaves identically to a
    /// bare `write_loop_with_config`).
    pub shards: usize,
    /// mpsc capacity of each shard's input channel. The dispatcher
    /// `try_send`s into this; when full, the OFFENDING SHARD's drop
    /// is recorded under
    /// `archiver_dispatcher_shard_overflow_drops_total{shard=N,phase}`
    /// and the sample's per-PV `buffer_overflow_drops` counter is
    /// bumped. Other shards keep flowing — that's the per-shard
    /// isolation guarantee. A shard whose worker dies is respawned by
    /// the dispatcher; samples lost to a closed channel are recorded
    /// separately under `archiver_dispatcher_shard_closed_drops_total`
    /// (a distinct cause, kept out of `buffer_overflow_drops`).
    /// Production sizes this with [`auto_per_shard_buffer`] unless
    /// `engine.per_shard_buffer` is set.
    pub per_shard_buffer: usize,
    /// Per-worker config (timeouts, flush period). Cloned into
    /// each shard.
    pub write_loop: WriteLoopConfig,
}

impl Default for ShardedWritePoolConfig {
    fn default() -> Self {
        Self {
            shards: 1,
            per_shard_buffer: auto_per_shard_buffer(1),
            write_loop: WriteLoopConfig::default(),
        }
    }
}

/// Default per-shard channel capacity for `shards` workers: the main
/// sample channel's capacity split evenly. The dispatcher drains the
/// main channel as fast as it can route, so the shard channels are
/// the only buffer in the multi-shard layout; sizing them to the same
/// total keeps the burst the engine absorbs before dropping
/// independent of `shards`.
pub fn auto_per_shard_buffer(shards: usize) -> usize {
    (SAMPLE_CHANNEL_CAPACITY / shards.max(1)).max(1)
}

#[cfg(test)]
mod shard_sizing_tests {
    use super::*;

    #[test]
    fn auto_per_shard_buffer_keeps_the_aggregate_at_the_main_capacity() {
        assert_eq!(auto_per_shard_buffer(1), SAMPLE_CHANNEL_CAPACITY);
        assert_eq!(auto_per_shard_buffer(4) * 4, SAMPLE_CHANNEL_CAPACITY);
        assert_eq!(auto_per_shard_buffer(0), SAMPLE_CHANNEL_CAPACITY);
    }
}

/// Hash a PV name to a shard index in `0..n` — the dispatcher's
/// consistent-hash router. Pinning each PV to one shard keeps its
/// samples ordered and its per-PV writer slot touched by a single
/// shard worker. The flush owner is global and keyed by PV name
/// (not by shard), so this hash has no storage-side counterpart to
/// stay in lock-step with; it lives next to its only caller, the
/// dispatcher.
///
/// `DefaultHasher` is fine for in-process partitioning; hash quality
/// across restarts is irrelevant because the on-disk layout is keyed
/// by PV name, not shard.
fn shard_for_pv(pv: &str, n: usize) -> usize {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    debug_assert!(n > 0);
    if n <= 1 {
        return 0;
    }
    let mut h = DefaultHasher::new();
    pv.hash(&mut h);
    (h.finish() % n as u64) as usize
}

/// Run an N-shard write pool: 1 dispatcher (hashes pv_name → shard)
/// plus N parallel `write_loop_with_config` workers. Each shard has
/// independent `ts_updates`, an independent flush ticker, and its
/// own per-PV writer slots inside the shared storage plugin (so
/// per-PV ordering is naturally preserved by the consistent-hash
/// routing — samples for one PV always go to the same shard).
///
/// `shards == 1` short-circuits the dispatcher and runs a single
/// `write_loop_with_config` directly so single-worker deployments
/// pay zero overhead.
pub async fn run_sharded_write_pool(
    storage: Arc<dyn StoragePlugin>,
    registry: Arc<PvRegistry>,
    rx: mpsc::Receiver<PvSample>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    cfg: ShardedWritePoolConfig,
) {
    let n = cfg.shards.max(1);

    // Coalescing per-PV pending-timestamp map shared between the
    // flush owner, every shard worker, and every shard worker's
    // spawn_blocking late-success closure. Replaces the previous
    // mpsc report channel — see [`PendingReports`] for why.
    let pending = Arc::new(PendingReports::new());

    // Spawn the global flush owner first so it's ready to flush
    // as soon as shards start appending.
    // Fired once every shard worker has returned, so the flush
    // owner's final flush + commit runs AFTER the drain, not
    // concurrently with it.
    let (shards_done_tx, shards_done_rx) = tokio::sync::oneshot::channel::<()>();
    let flush_owner_handle = tokio::spawn(flush_owner_loop(
        storage.clone(),
        registry.clone(),
        pending.clone(),
        shutdown.clone(),
        shards_done_rx,
        cfg.write_loop.clone(),
    ));

    if n == 1 {
        // Fast path: single shard, no dispatcher hop. We become
        // the shard worker ourselves and read from `rx` directly.
        shard_append_loop(
            0,
            storage.clone(),
            rx,
            pending.clone(),
            shutdown.clone(),
            cfg.write_loop.clone(),
        )
        .await;
    } else {
        // Multi-shard path: the dispatcher owns the shard workers'
        // entire lifecycle — spawn, route, respawn-on-death, and
        // join. Centralizing lifecycle in the single dispatcher lets
        // it restart a shard whose task ended unexpectedly instead of
        // silently dropping that shard's ~1/N of all PVs forever.
        dispatch_loop(
            rx,
            n,
            ShardSpawnCtx {
                storage: storage.clone(),
                pending: pending.clone(),
                per_shard_buffer: cfg.per_shard_buffer,
                write_loop: cfg.write_loop.clone(),
            },
            shutdown.clone(),
        )
        .await;
    }

    // Every shard has returned: nothing will append or post to
    // `pending` again. Release the flush owner's final flush.
    let _ = shards_done_tx.send(());
    let _ = flush_owner_handle.await;
}

/// Everything `dispatch_loop` needs to (re)spawn a shard worker,
/// bundled so the dispatcher — the single owner of shard lifecycle —
/// can restart a shard with identical wiring after its task ends.
struct ShardSpawnCtx {
    storage: Arc<dyn StoragePlugin>,
    pending: Arc<PendingReports>,
    per_shard_buffer: usize,
    write_loop: WriteLoopConfig,
}

/// One shard worker as the dispatcher sees it: its input channel, its
/// task, and the drain signal the dispatcher flips once it has moved
/// the main queue's tail into `tx`. The shard drains on that signal,
/// not on the global shutdown flag: sharing the flag let a shard empty
/// its channel and exit while the dispatcher was still filling it, so
/// the tail landed in a closed (or dropped) channel.
struct ShardSlot {
    tx: mpsc::Sender<PvSample>,
    handle: tokio::task::JoinHandle<()>,
    drain_tx: tokio::sync::watch::Sender<bool>,
}

/// Spawn one shard worker; the dispatcher owns the returned slot.
fn spawn_shard(shard_idx: usize, ctx: &ShardSpawnCtx) -> ShardSlot {
    let (tx, rx) = mpsc::channel::<PvSample>(ctx.per_shard_buffer);
    let (drain_tx, drain_rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn(shard_append_loop(
        shard_idx,
        ctx.storage.clone(),
        rx,
        ctx.pending.clone(),
        drain_rx,
        ctx.write_loop.clone(),
    ));
    ShardSlot {
        tx,
        handle,
        drain_tx,
    }
}

/// Account a sample dropped because its shard channel was full (the
/// writer is falling behind). Pins the loss to the PV via
/// `buffer_overflow_drops` and to the shard+phase via the metric.
fn record_overflow_drop(shard: usize, s: &PvSample, phase: &'static str) {
    if let Some(c) = s.counters.as_ref() {
        c.buffer_overflow_drops.fetch_add(1, Ordering::Relaxed);
    }
    metrics::counter!(
        "archiver_dispatcher_shard_overflow_drops_total",
        "shard" => shard.to_string(),
        "phase" => phase,
    )
    .increment(1);
    debug!(
        shard,
        pv = s.pv_name,
        phase,
        "Shard channel full; sample dropped"
    );
}

/// Account a sample dropped because its shard channel was closed (the
/// worker task ended). Distinct cause from an overflow — shard death,
/// not the writer falling behind — so it gets its OWN metric instead
/// of inflating `buffer_overflow_drops` (folding it in would
/// re-introduce the dual meaning that counter exists to avoid).
fn record_closed_drop(shard: usize, s: &PvSample, phase: &'static str) {
    // Per-PV attribution so an operator can see WHICH PVs lost samples to
    // shard death, not just the shard-level aggregate. Single owner of the
    // closed-drop count: every phase (respawn_giveup / respawn_retry /
    // shutdown_drain) routes through here.
    if let Some(c) = s.counters.as_ref() {
        c.shard_closed_drops.fetch_add(1, Ordering::Relaxed);
    }
    metrics::counter!(
        "archiver_dispatcher_shard_closed_drops_total",
        "shard" => shard.to_string(),
        "phase" => phase,
    )
    .increment(1);
    warn!(
        shard,
        pv = s.pv_name,
        phase,
        "Shard channel closed; sample dropped"
    );
}

/// Route one sample to its shard, respawning the shard first if its
/// worker task has died. `shard_append_loop` only returns on
/// shutdown, so a closed channel during steady-state routing means
/// the worker panicked; restart it and retry once rather than
/// dropping this shard's ~1/N of all PVs forever.
///
/// The respawned shard carries no per-PV state of its own: the
/// ordering high-water lives in each task's `PvCounters`, and the
/// per-PV writer-slot Mutex inside the storage layer — not the shard
/// — is the real append-ordering owner (the PB reader tolerates
/// non-monotonic timestamps: clock backsteps, late backfills).
/// How long a spent respawn budget takes to refill.
const RESPAWN_WINDOW: Duration = Duration::from_secs(60);
/// Max respawns allowed per shard within [`RESPAWN_WINDOW`].
const RESPAWN_MAX_IN_WINDOW: usize = 5;

/// Sliding-window budget bounding how often a dead shard is respawned,
/// so a shard whose loop panics deterministically (a bug that re-fires
/// on the same input) can't respawn-storm. Storage panics are already
/// isolated by the shard's `spawn_blocking` + `catch_unwind`, so a
/// shard task only dies on a bug in its OWN loop — which would re-panic
/// on respawn. At most [`RESPAWN_MAX_IN_WINDOW`] respawns per
/// [`RESPAWN_WINDOW`] per shard; once the budget is spent the shard
/// stays dead — its samples are dropped and counted under a distinct
/// `respawn_giveup` phase — until the window clears and the next Closed
/// re-arms a respawn attempt.
struct RespawnGovernor {
    /// Respawn instants per shard, pruned to the window on each check.
    history: Vec<VecDeque<Instant>>,
}

impl RespawnGovernor {
    fn new(n: usize) -> Self {
        Self {
            history: (0..n).map(|_| VecDeque::new()).collect(),
        }
    }

    /// Prune expired entries for `shard`, then record and allow a
    /// respawn if under budget. Returns `false` when the budget is
    /// exhausted (caller must NOT respawn).
    fn allow(&mut self, shard: usize, now: Instant) -> bool {
        let h = &mut self.history[shard];
        while let Some(&front) = h.front() {
            if now.duration_since(front) >= RESPAWN_WINDOW {
                h.pop_front();
            } else {
                break;
            }
        }
        if h.len() >= RESPAWN_MAX_IN_WINDOW {
            return false;
        }
        h.push_back(now);
        true
    }
}

fn route_sample(
    sample: PvSample,
    shards: &mut [ShardSlot],
    governor: &mut RespawnGovernor,
    ctx: &ShardSpawnCtx,
) {
    let idx = shard_for_pv(&sample.pv_name, shards.len());
    match shards[idx].tx.try_send(sample) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(s)) => record_overflow_drop(idx, &s, "steady"),
        Err(mpsc::error::TrySendError::Closed(s)) => {
            // Shard worker died. Respawn — but only within the budget,
            // so a shard that dies on every sample can't respawn-storm.
            if !governor.allow(idx, Instant::now()) {
                warn!(
                    shard = idx,
                    pv = s.pv_name,
                    "Shard respawn budget exhausted; dropping sample without respawn"
                );
                metrics::counter!(
                    "archiver_dispatcher_shard_respawn_giveup_total",
                    "shard" => idx.to_string(),
                )
                .increment(1);
                record_closed_drop(idx, &s, "respawn_giveup");
                return;
            }
            warn!(shard = idx, pv = s.pv_name, "Shard worker died; respawning");
            metrics::counter!(
                "archiver_dispatcher_shard_respawn_total",
                "shard" => idx.to_string(),
            )
            .increment(1);
            // The old task is finished (its receiver was dropped,
            // which is why we saw Closed); overwriting the slot
            // detaches its handle.
            shards[idx] = spawn_shard(idx, ctx);
            match shards[idx].tx.try_send(s) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(s2)) => {
                    record_overflow_drop(idx, &s2, "respawn_retry")
                }
                Err(mpsc::error::TrySendError::Closed(s2)) => {
                    record_closed_drop(idx, &s2, "respawn_retry")
                }
            }
        }
    }
}

/// Reads the upstream main mpsc, hashes each sample's `pv_name`, and
/// forwards to the appropriate shard channel via `Sender::try_send`
/// for **per-shard isolation**. Owns the N shard workers' lifecycle:
/// spawns them, respawns any that die ([`route_sample`]), and joins
/// them on exit.
///
/// `try_send` (not `send().await`) is the load-balancing invariant:
/// if one slow shard's channel is full, the dispatcher drops THAT
/// shard's overflow and keeps routing for the other shards. Using
/// `send().await` would block the dispatcher on the slow shard,
/// back-pressuring the upstream main channel and starving every other
/// shard's PVs — the exact failure mode the sharded layout prevents.
async fn dispatch_loop(
    mut rx: mpsc::Receiver<PvSample>,
    n: usize,
    ctx: ShardSpawnCtx,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    // The dispatcher owns its shard workers so it can respawn a dead
    // one. A shard task only exits normally on its drain signal, so a
    // closed channel before then is a panic — see [`route_sample`].
    let mut shards: Vec<ShardSlot> = (0..n).map(|idx| spawn_shard(idx, &ctx)).collect();
    // Bounds respawns per shard so a deterministically-dying shard
    // can't storm (see [`RespawnGovernor`]).
    let mut governor = RespawnGovernor::new(n);

    info!(shards = n, "Sharded write dispatcher started");
    loop {
        tokio::select! {
            biased;
            // `biased` so we always check shutdown before draining
            // another sample — keeps the shutdown latency bounded
            // even under a sustained sample storm.
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    // Move the main queue's tail into the shard
                    // channels (try_send for the same reason as the
                    // steady-state branch). No respawn during
                    // shutdown. Count BOTH Full and Closed drops so
                    // shutdown-time loss is visible to operators
                    // rather than silent.
                    while let Ok(sample) = rx.try_recv() {
                        let idx = shard_for_pv(&sample.pv_name, n);
                        match shards[idx].tx.try_send(sample) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(s)) => {
                                record_overflow_drop(idx, &s, "shutdown_drain")
                            }
                            Err(mpsc::error::TrySendError::Closed(s)) => {
                                record_closed_drop(idx, &s, "shutdown_drain")
                            }
                        }
                    }
                    break;
                }
            }
            maybe = rx.recv() => {
                match maybe {
                    Some(sample) => {
                        route_sample(sample, &mut shards, &mut governor, &ctx);
                    }
                    None => break, // Upstream closed.
                }
            }
        }
    }
    info!("Sharded write dispatcher exiting");

    // Both exits (shutdown flag, upstream closed) release the shards
    // here, after the last try_send into their channels, so the drain
    // a shard runs on its signal sees its complete input. Single owner
    // joins the workers on the way out.
    for slot in &shards {
        let _ = slot.drain_tx.send(true);
    }
    for slot in shards {
        let _ = slot.handle.await;
    }
}

/// Background writer task — drains samples and writes to storage.
///
/// Thin wrapper that fills [`WriteLoopConfig`] from [`Default`] and
/// the caller-supplied `flush_period`. Production callers use this
/// form; the test suite uses [`write_loop_with_config`] directly to
/// dial timeouts down.
pub async fn write_loop(
    storage: Arc<dyn StoragePlugin>,
    registry: Arc<PvRegistry>,
    rx: mpsc::Receiver<PvSample>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    flush_period: Duration,
) {
    let cfg = WriteLoopConfig {
        flush_period,
        ..Default::default()
    };
    write_loop_with_config(storage, registry, rx, shutdown, cfg).await
}

/// RAII guard that clears the `flush_in_flight` flag when dropped,
/// even if the surrounding spawn_blocking closure panics. Without
/// this, an unwind inside `block_on(flush_ingest_writes)` would
/// skip the manual `store(false)` and leave the flag stuck `true`
/// forever — every subsequent ticker would see "still in flight"
/// and silently skip flushing, freezing the registry's `last_event`.
struct FlushInFlightGuard {
    flag: Arc<std::sync::atomic::AtomicBool>,
}

impl Drop for FlushInFlightGuard {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::Release);
    }
}

/// Run one flush + commit cycle.
///
/// Spawns `flush_ingest_writes` on the blocking pool with a bounded
/// timeout, then commits the pending registry timestamps for every
/// PV the flush returned cleanly. Maintains an `in_flight` flag set
/// by the spawn_blocking task so a caller (the ticker branch) can
/// avoid stacking concurrent flushes when the previous one is still
/// running on a wedged FS.
///
/// Returns `true` if a flush was actually launched, `false` if the
/// helper was a no-op (in_flight already set, ts_updates empty).
///
/// Mutates `ts_updates`:
///   * Clean flush: drops `failed` PVs (bytes lost), commits all
///     other entries, drops committed entries on success.
///   * Deferred PVs: STAY in `ts_updates` for the next cycle.
///     Their bytes are still buffered, not lost.
///   * Flush error / panic: leaves every entry intact for retry.
///   * Flush timeout: CLEARS every entry. We don't know which PVs
///     reached disk; the in-flight task may still be running and
///     may even fail late, removing a writer from the cache. The
///     next flush would then see a "clean" state for that PV and
///     wrongly commit. Conservative drop is the only safe move
///     (Java archiver has the same trade-off — under-commit on
///     timeout, never over-commit). Future samples will repopulate
///     `ts_updates` and the next clean flush catches the registry up.
async fn run_flush_and_commit(
    storage: &Arc<dyn StoragePlugin>,
    registry: &Arc<PvRegistry>,
    pending: &Arc<PendingReports>,
    flush_timeout: Duration,
    in_flight: &Arc<std::sync::atomic::AtomicBool>,
) -> bool {
    if in_flight.load(Ordering::Acquire) {
        // Previous flush hasn't finished. Don't queue another —
        // we'd just stack spawn_blocking tasks on the wedged FS
        // and saturate the blocking pool. Wait for the existing
        // one to drain.
        return false;
    }
    // Snapshot the current pending map BEFORE setting in_flight
    // so concurrent shards reporting after this point survive
    // into the next cycle (their entries will be in
    // `pending` but not in `snapshot`, so we won't remove them
    // when we clean up). The snapshot is the authoritative view
    // of "what we're trying to commit this cycle".
    let snapshot = pending.snapshot();
    if snapshot.is_empty() {
        return false;
    }
    in_flight.store(true, Ordering::Release);

    let storage_for_flush = storage.clone();
    let in_flight_for_task = in_flight.clone();
    let flush_join = tokio::task::spawn_blocking(move || {
        // RAII guard: clears `in_flight` on every exit path
        // (return, panic, future-cancellation). The guard's
        // existence is the contract — manually storing false
        // BEFORE returning would skip cleanup on a panic inside
        // block_on / inside flush_ingest_writes, leaving the flag
        // stuck `true` and silently freezing all future flushes.
        let _guard = FlushInFlightGuard {
            flag: in_flight_for_task,
        };
        let rt = tokio::runtime::Handle::current();
        rt.block_on(storage_for_flush.flush_ingest_writes())
    });
    match tokio::time::timeout(flush_timeout, flush_join).await {
        Ok(Ok(Ok(IngestFlushResult { failed, deferred }))) => {
            // Observed success: NOW — and only now — drain the
            // storage loss queue, in the owner's own context,
            // atomically with acting on it below. A timed-out or
            // panicked flush never reaches this branch, so it can
            // never consume a loss marker the owner won't apply.
            // This closes the over-commit hole where an abandoned
            // spawn_blocking flush task drained the queue late and
            // its result (the lost-PV list) was discarded — the
            // next clean flush would then commit a stale
            // `last_event` for bytes that never reached disk.
            //
            // The drained markers carry losses recorded outside this
            // pass (LRU dirty-eviction, partition rollover,
            // ghost-file, ETL evict-by-path, read-side flush
            // failures). Merge them with this pass's own `failed`
            // and dedupe.
            let mut failed = failed;
            failed.extend(storage.take_loss_markers());
            failed.sort();
            failed.dedup();
            // Failed PVs: bytes lost. Drop every failed PV's
            // pending entry UNCONDITIONALLY — regardless of
            // whether the snapshot's value still matches.
            //
            // The previous "remove only if matches snapshot"
            // policy assumed a concurrent shard's post-snapshot
            // report meant "newer bytes ARE on disk". That
            // assumption fails for the eviction/loss-queue path:
            // the loss queue records only PV names, so a loss
            // event recorded between snapshot and flush-return
            // has no way to communicate which writer generation
            // (or timestamp horizon) it applies to. A
            // post-snapshot pending entry could refer to bytes
            // that ARE on disk (fresh writer after eviction) OR
            // bytes that were also lost — we can't tell.
            //
            // Conservative drop is the safe choice: never
            // commit a `last_event` for a PV the storage just
            // told us had lost bytes, even at the cost of an
            // occasional under-commit that the next sample
            // resolves.
            if !failed.is_empty() {
                metrics::counter!("archiver_storage_flush_losses_total")
                    .increment(failed.len() as u64);
                pending.remove_failed(&failed);
                error!(
                    "STS flush dropped {} PV(s) from timestamp commit \
                     (bytes never reached disk): {:?}",
                    failed.len(),
                    failed
                );
            }
            // Deferred PVs: writer slot busy, bytes still buffered.
            // We do NOT remove them from `pending` (next cycle
            // will catch them) and we EXCLUDE them from this
            // cycle's commit batch.
            if !deferred.is_empty() {
                debug!(
                    "STS flush deferred {} PV(s); keeping in pending \
                     for next cycle: {:?}",
                    deferred.len(),
                    deferred
                );
            }
            // Build commit batch from the snapshot, excluding
            // failed (bytes lost) and deferred (bytes not on disk
            // yet).
            let failed_set: std::collections::HashSet<&str> =
                failed.iter().map(|s| s.as_str()).collect();
            let deferred_set: std::collections::HashSet<&str> =
                deferred.iter().map(|s| s.as_str()).collect();
            let to_commit: Vec<(&str, SystemTime)> = snapshot
                .iter()
                .filter(|(pv, _)| {
                    !failed_set.contains(pv.as_str()) && !deferred_set.contains(pv.as_str())
                })
                .map(|(pv, ts)| (pv.as_str(), *ts))
                .collect();
            if to_commit.is_empty() {
                return true;
            }
            match registry.batch_update_timestamps(&to_commit) {
                Ok(()) => {
                    // Remove committed entries from the shared
                    // map — but only if their current value still
                    // matches the snapshot's. This preserves
                    // concurrent updates that arrived between
                    // snapshot and remove.
                    let committed_map: std::collections::HashMap<String, SystemTime> = to_commit
                        .iter()
                        .map(|(pv, ts)| ((*pv).to_string(), *ts))
                        .collect();
                    pending.remove_committed(&committed_map);
                }
                Err(e) => {
                    // Don't remove — retry on next cycle.
                    // Otherwise a transient SQLite error orphans
                    // timestamps the disk has but the registry
                    // doesn't know about, with no retry path.
                    error!(
                        "Registry timestamp commit failed; \
                         keeping {} pending for retry: {e}",
                        snapshot.len()
                    );
                }
            }
        }
        Ok(Ok(Err(e))) => {
            error!(
                "STS ingest flush errored; deferring all {} \
                 pending timestamp commits: {e}",
                snapshot.len()
            );
        }
        Ok(Err(join_err)) => {
            error!(
                "STS ingest flush task panicked; deferring all {} \
                 pending timestamp commits: {join_err}",
                snapshot.len()
            );
        }
        Err(_) => {
            // Flush wedged. Conservative drop: the spawn_blocking
            // task may still be running and may even fail late
            // (which would remove a PV's writer from the cache,
            // making the NEXT flush return "clean" and tricking
            // the owner into committing a stale value for a PV
            // whose old bytes are gone). Drop the snapshot's
            // entries from `pending` (only if unchanged), so the
            // owner doesn't trust them; future samples rebuild
            // pending and the next clean flush catches the
            // registry up.
            //
            // The `in_flight` flag stays TRUE until the
            // spawn_blocking task naturally finishes — this
            // throttles us from queueing yet another flush onto
            // the wedged FS until it clears.
            metrics::counter!("archiver_storage_flush_timeouts_total").increment(1);
            let dropped = snapshot.len();
            pending.remove_committed(&snapshot);
            error!(
                "STS ingest flush timed out after {flush_timeout:?}; \
                 conservatively dropped {dropped} pending timestamp \
                 commit(s) (task remains on blocking pool; \
                 timestamps will be rebuilt from subsequent samples)"
            );
        }
    }
    true
}

/// Coalescing per-PV pending-timestamp map shared between every
/// shard worker (incl. their spawn_blocking late-success closures)
/// and the single global flush owner.
///
/// **Why a shared map instead of an mpsc channel?** With a channel,
/// a slow flush owner causes the buffer to fill and `try_send`
/// drops happen — for a PV that goes silent right after a dropped
/// report, the registry's `last_event` is permanently
/// under-committed. With a coalescing map keyed by PV, every
/// shard call is an `entry().and_modify().or_insert()` that
/// always succeeds; concurrent updates from different shards
/// never lose data because the map is bounded by **PV count**
/// (typical: thousands), not by sample rate (typical: 100k/s).
///
/// **Coalescing semantics.** A successful append for `(pv, ts)`
/// upserts the entry to `max(current, ts)`. A stale late-success
/// report (e.g. from a spawn_blocking task that finished after
/// shard already wrote a newer sample) does NOT clobber a newer
/// committed value.
#[derive(Default)]
pub struct PendingReports {
    inner: dashmap::DashMap<String, PendingEntry>,
}

struct PendingEntry {
    ts: SystemTime,
    /// Counters of the archiving task that appended the pending
    /// bytes, so a flush-time loss is attributed to the PV.
    counters: Option<Arc<PvCounters>>,
}

impl PendingReports {
    pub fn new() -> Self {
        Self::default()
    }

    /// Coalescing report. If `pv` already has a newer timestamp,
    /// no-op. Always succeeds — this is the channel-replacement
    /// invariant that makes silent-PV under-commit impossible.
    pub fn report(&self, pv: &str, ts: SystemTime, counters: Option<Arc<PvCounters>>) {
        // DashMap's entry() locks one shard internally. No external
        // lock contention across shards.
        let mut entry = self
            .inner
            .entry(pv.to_string())
            .or_insert_with(|| PendingEntry { ts, counters: None });
        if entry.ts < ts {
            entry.ts = ts;
        }
        // The latest reporter owns the attribution: a respawned task
        // for the same PV must not credit its losses to a dead one.
        if counters.is_some() {
            entry.counters = counters;
        }
    }

    /// Snapshot the entire map for a flush cycle. Returns a
    /// owned HashMap; the shared map stays intact so concurrent
    /// shards can keep reporting during the flush.
    pub fn snapshot(&self) -> std::collections::HashMap<String, SystemTime> {
        self.inner
            .iter()
            .map(|kv| (kv.key().clone(), kv.value().ts))
            .collect()
    }

    /// Remove entries whose CURRENT value still equals what we
    /// committed. If a concurrent shard advanced an entry to a
    /// newer ts after the snapshot, leave it alone — the next
    /// flush will pick it up.
    pub fn remove_committed(&self, committed: &std::collections::HashMap<String, SystemTime>) {
        for (pv, &committed_ts) in committed {
            // remove_if applies the predicate atomically inside
            // the DashMap shard lock.
            let _ = self.inner.remove_if(pv, |_, v| v.ts == committed_ts);
        }
    }

    /// Unconditionally remove every failed PV's entry from the
    /// pending map, regardless of its current timestamp.
    ///
    /// **Why unconditional.** The storage's loss queue carries
    /// only PV names — it cannot tell us whether a concurrent
    /// shard's post-snapshot report was for bytes that ARE on
    /// disk (e.g., a fresh writer opened after eviction) versus
    /// bytes that are also gone. The matching `remove_committed`
    /// path can leave a post-snapshot entry behind, and the next
    /// clean flush would commit it — turning a "PV's bytes were
    /// lost" report into a `last_event` lie.
    ///
    /// The trade-off: a brand-new sample whose bytes truly DID
    /// reach disk after the loss event gets dropped from this
    /// commit cycle. Future samples re-populate `pending` and the
    /// registry catches up. Under-commit is the safe direction;
    /// over-commit is never acceptable.
    pub fn remove_failed(&self, failed: &[String]) {
        for pv in failed {
            if let Some((_, entry)) = self.inner.remove(pv)
                && let Some(c) = entry.counters
            {
                c.flush_losses.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }
}

/// Same as [`write_loop`] but accepts the full [`WriteLoopConfig`].
///
/// Thin wrapper that runs a 1-shard sharded pool — kept on the
/// public surface for tests and any direct callers. The actual
/// work happens in [`run_sharded_write_pool`].
pub async fn write_loop_with_config(
    storage: Arc<dyn StoragePlugin>,
    registry: Arc<PvRegistry>,
    rx: mpsc::Receiver<PvSample>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    cfg: WriteLoopConfig,
) {
    let pool_cfg = ShardedWritePoolConfig {
        shards: 1,
        // unused on the 1-shard fast path (rx is forwarded directly)
        per_shard_buffer: auto_per_shard_buffer(1),
        write_loop: cfg,
    };
    run_sharded_write_pool(storage, registry, rx, shutdown, pool_cfg).await;
}

/// Per-shard append worker. Drains samples from `sample_rx`,
/// drops out-of-order or type-changed samples, then runs each
/// `append_event_with_meta` on the blocking pool with a bounded
/// timeout. On every success — including the late-success path
/// where write_loop's outer timeout already abandoned the
/// JoinHandle — coalesces `(pv, ts)` into the shared
/// [`PendingReports`] map so the global flush owner sees it on
/// the next flush cycle.
///
/// The shard worker holds NO per-PV state of its own: the ordering
/// drop reads and bumps `PvCounters::ordering_last_ts_nanos` carried
/// by each sample, and the type-change check is stateless (see
/// `shard_handle_sample`).
async fn shard_append_loop(
    shard_idx: usize,
    storage: Arc<dyn StoragePlugin>,
    mut sample_rx: mpsc::Receiver<PvSample>,
    pending: Arc<PendingReports>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    cfg: WriteLoopConfig,
) {
    let append_timeout = cfg.append_timeout;
    info!(shard = shard_idx, "Shard append loop started");

    loop {
        tokio::select! {
            Some(pv_sample) = sample_rx.recv() => {
                shard_handle_sample(
                    shard_idx,
                    &storage,
                    &pending,
                    pv_sample,
                    append_timeout,
                )
                .await;
            }
            _ = shutdown.changed() => {
                shard_drain_on_shutdown(
                    shard_idx,
                    &storage,
                    &pending,
                    &mut sample_rx,
                    &cfg,
                )
                .await;
                break;
            }
        }
    }
    info!(shard = shard_idx, "Shard append loop exited");
}

/// Seed a PV's ordering gate from the store before the shard's first
/// decision for it in this process. `task_counters` starts the gate
/// at the registry's committed `last_timestamp`, and the registry can
/// sit on either side of the store: behind it when the process died
/// between a flush and the owner's commit, so the current value the
/// IOC redelivers on connect would be stored a second time; ahead of
/// it when power was lost with `fsync_on_flush` off, so that
/// redelivery, the one sample of the lost window still recoverable,
/// would be dropped. A duplicate or a gap is measured against the
/// store, so the store has the final word. The read is the stored
/// view, not the retrieval view a `SKIP_<TIER>_FOR_RETRIEVAL` flag
/// routes around: a tier hidden from readers still holds the samples
/// the gate must not store again.
///
/// The read is isolated like the append: it runs on the blocking pool
/// and the shard waits at most `read_timeout` for it, so a store that
/// stalls parks a blocking thread, not a runtime worker. A read that
/// fails or times out keeps the registry seed; it is logged once, and
/// the PV counts as seeded so its later samples do not wait on the
/// store again.
async fn seed_ordering_gate(
    shard_idx: usize,
    storage: &Arc<dyn StoragePlugin>,
    pv: &str,
    c: &PvCounters,
    read_timeout: Duration,
) {
    if c.gate_seeded.load(Ordering::Relaxed) {
        return;
    }
    let storage_for_task = storage.clone();
    let pv_for_task = pv.to_string();
    let read = tokio::task::spawn_blocking(move || {
        tokio::runtime::Handle::current()
            .block_on(storage_for_task.get_last_stored_event(&pv_for_task))
    });
    match tokio::time::timeout(read_timeout, read).await {
        Ok(Ok(Ok(last))) => {
            let nanos = last.map_or(0, |s| unix_nanos(s.timestamp));
            c.ordering_last_ts_nanos.store(nanos, Ordering::Relaxed);
            debug!(
                shard = shard_idx,
                pv,
                last_nanos = nanos,
                "Seeded the ordering gate from the store"
            );
        }
        Ok(Ok(Err(e))) => warn!(
            shard = shard_idx,
            pv,
            "Could not read the last stored event; the ordering gate keeps the registry seed: {e}"
        ),
        Ok(Err(e)) => warn!(
            shard = shard_idx,
            pv, "The last stored event read failed; the ordering gate keeps the registry seed: {e}"
        ),
        Err(_) => warn!(
            shard = shard_idx,
            pv,
            ?read_timeout,
            "The last stored event read did not return in time; the ordering gate keeps the registry seed"
        ),
    }
    c.gate_seeded.store(true, Ordering::Relaxed);
}

/// Process one sample on the shard's hot path. Extracted so the
/// steady-state and shutdown-drain branches can share the same
/// "drop checks → spawn_blocking append → report on success"
/// recipe.
async fn shard_handle_sample(
    shard_idx: usize,
    storage: &Arc<dyn StoragePlugin>,
    pending: &Arc<PendingReports>,
    mut pv_sample: PvSample,
    append_timeout: Duration,
) {
    let ts = pv_sample.sample.timestamp;
    let ts_nanos = unix_nanos(ts);

    // Out-of-order timestamp drop; an equal timestamp is the same
    // event redelivered (CA and PVA resend the current value on every
    // connect). The high-water lives in the PV's `PvCounters` (see
    // `ordering_last_ts_nanos`), seeded from the store at the PV's
    // first sample in this process; a sample without counters has no
    // task and no ordering state.
    if let Some(ref c) = pv_sample.counters {
        seed_ordering_gate(shard_idx, storage, &pv_sample.pv_name, c, append_timeout).await;
        let prev = c.ordering_last_ts_nanos.load(Ordering::Relaxed);
        let order = match ts_nanos.cmp(&prev) {
            _ if prev == 0 => Order::Newer,
            std::cmp::Ordering::Less => Order::Older,
            std::cmp::Ordering::Equal => Order::Same,
            std::cmp::Ordering::Greater => Order::Newer,
        };
        if let Some(stamp) = pv_sample.stamp.take() {
            let regained_secs = stamp.secs;
            if let Some(first) = stamp.settle(order) {
                attach_cnx_lost_headers(&mut pv_sample.sample, first, regained_secs);
            }
        }
        if order != Order::Newer {
            c.timestamp_dropped(ts);
            debug!(
                shard = shard_idx,
                pv = pv_sample.pv_name,
                ?ts,
                prev_nanos = prev,
                "Dropping out-of-order sample"
            );
            return;
        }
    }

    let meta = AppendMeta {
        element_count: pv_sample.element_count,
        ..Default::default()
    };
    let pv_name_for_post = pv_sample.pv_name.clone();
    let counters_for_post = pv_sample.counters.clone();
    let counters_in_task = pv_sample.counters.clone();
    let storage_for_task = storage.clone();
    let pending_for_task = pending.clone();

    // Bound each append + isolate sync syscall hangs.
    // `spawn_blocking` moves the actual I/O to the blocking
    // thread pool, so a stuck NFS write parks a blocking-pool
    // thread instead of a runtime worker. The
    // `tokio::time::timeout` then bounds how long the shard waits
    // for that join — a stuck task is abandoned and the shard
    // continues.
    //
    // Late-success path: a timed-out task may still complete its
    // write later. The closure ALWAYS reports into the shared
    // `PendingReports` map on Ok (whether or not the shard
    // already moved on), so the global flush owner picks up late
    // successes too. Per-PV serialization inside PlainPB keeps
    // any late completion ordered behind subsequent same-PV
    // samples. The map's coalescing semantics ensure a stale late
    // success does NOT clobber a newer hot-path commit.
    let join = tokio::task::spawn_blocking(move || {
        let rt = tokio::runtime::Handle::current();
        let res = rt.block_on(storage_for_task.append_event_with_meta(
            &pv_sample.pv_name,
            pv_sample.dbr_type,
            &pv_sample.sample,
            &meta,
        ));
        if res.is_ok() {
            metrics::counter!("archiver_events_stored_total").increment(1);
            if let Some(c) = counters_in_task.as_ref() {
                c.events_stored.fetch_add(1, Ordering::Relaxed);
            }
            // Coalesce into the shared map. Always succeeds —
            // unlike the previous mpsc try_send, a saturated
            // flush owner cannot cause this report to drop, so
            // a PV that goes silent right after a successful
            // append still gets its `last_event` committed once
            // the owner gets to its next flush cycle.
            pending_for_task.report(&pv_sample.pv_name, ts, counters_in_task);
        }
        res
    });
    let res = tokio::time::timeout(append_timeout, join).await;
    // Conservative ordering high-water (principle 5). Bump
    // `ordering_last_ts_nanos` on EVERY storage-layer return path —
    // success, error, panic, timeout — not just on Ok and timeout.
    //
    // Why all four:
    //   * Ok       — sample on disk; obvious bump.
    //   * Timeout  — sample MAY land on disk via late success;
    //                bump to keep on-disk order monotonic.
    //   * Error    — current storage contract is binary, but a
    //                future partial-success-with-error variant
    //                could leave bytes on disk. Bumping now
    //                hedges against that.
    //   * Panic    — closure aborted mid-write; storage state
    //                is undefined. Bumping is the safe choice.
    //
    // The pre-check earlier in this function already drops
    // out-of-order and type-changed samples BEFORE we get here,
    // so this bump only ever sets the high-water to a ts the
    // shard explicitly accepted into the storage layer.
    if let Some(ref c) = counters_for_post {
        c.sample_stored(ts_nanos);
    }
    match res {
        Ok(Ok(Ok(()))) => {
            // Report already went out from inside the closure.
        }
        Ok(Ok(Err(e))) => {
            record_write_error(&counters_for_post);
            error!(shard = shard_idx, pv = pv_name_for_post, "Write error: {e}");
        }
        Ok(Err(join_err)) => {
            record_write_error(&counters_for_post);
            error!(
                shard = shard_idx,
                pv = pv_name_for_post,
                "Storage write task panicked: {join_err}"
            );
        }
        Err(_) => {
            // Sample MAY still land on disk later (per-PV
            // serialization keeps order). The closure will report
            // into the shared pending map whenever it eventually
            // completes, so registry's `last_event` catches up
            // via the late path even though we move on now.
            error!(
                shard = shard_idx,
                pv = pv_name_for_post,
                "Storage append timed out after {append_timeout:?}; \
                 shard abandoning (task remains on blocking pool, \
                 may still succeed late)"
            );
            if let Some(ref c) = counters_for_post {
                c.storage_append_timeouts.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// Account a sample lost to a storage append error or panic. Single
/// owner of `storage_write_errors`: both terminal failure branches of
/// `shard_handle_sample` route through here, so the loss is visible
/// on the PV's counters and in Prometheus, not only in the log.
fn record_write_error(counters: &Option<Arc<PvCounters>>) {
    if let Some(c) = counters.as_ref() {
        c.storage_write_errors.fetch_add(1, Ordering::Relaxed);
    }
    metrics::counter!("archiver_storage_write_errors_total").increment(1);
}

/// Drain the shard's remaining buffered samples on shutdown,
/// applying the same bounded-timeout discipline as the hot path.
async fn shard_drain_on_shutdown(
    shard_idx: usize,
    storage: &Arc<dyn StoragePlugin>,
    pending: &Arc<PendingReports>,
    sample_rx: &mut mpsc::Receiver<PvSample>,
    cfg: &WriteLoopConfig,
) {
    let drain_per_sample_timeout = cfg.drain_per_sample_timeout;
    let drain_total_budget = cfg.drain_total_budget;
    let drain_start = std::time::Instant::now();
    let mut drained_skipped = 0usize;
    while let Ok(pv_sample) = sample_rx.try_recv() {
        if drain_start.elapsed() > drain_total_budget {
            // Per-PV attribution for the abandoned sample so the loss is
            // visible on the PV's own counters, not just the shard-level
            // warn log below.
            if let Some(c) = pv_sample.counters.as_ref() {
                c.shutdown_abandoned_drops.fetch_add(1, Ordering::Relaxed);
            }
            drained_skipped += 1;
            continue;
        }
        // Reuse the hot-path handler with a tighter timeout.
        // Late-success reports still flow into `pending` because
        // the closure clones the Arc independently of this
        // shard's lifecycle.
        shard_handle_sample(
            shard_idx,
            storage,
            pending,
            pv_sample,
            drain_per_sample_timeout,
        )
        .await;
    }
    if drained_skipped > 0 {
        warn!(
            shard = shard_idx,
            "Shutdown drain budget ({drain_total_budget:?}) exhausted; \
             {drained_skipped} buffered sample(s) abandoned without \
             attempting append"
        );
    }
}

/// Single global flush owner. Reads from the shared
/// [`PendingReports`] map (which all shards coalesce into),
/// drives the periodic `flush_ingest_writes`, and commits to the
/// registry. Because ALL shards report into this one map and the
/// owner is the only consumer, the flush result and the
/// pending-commit data live in the same task — no shard 0 vs
/// shard 1 attribution skew.
async fn flush_owner_loop(
    storage: Arc<dyn StoragePlugin>,
    registry: Arc<PvRegistry>,
    pending: Arc<PendingReports>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    shards_done: tokio::sync::oneshot::Receiver<()>,
    cfg: WriteLoopConfig,
) {
    let flush_period = cfg.flush_period;
    let flush_timeout = cfg.flush_timeout;
    let shutdown_flush_timeout = cfg.shutdown_flush_timeout;
    let drain_total_budget = cfg.drain_total_budget;
    // tokio::time::interval(Duration::ZERO) panics. Config-side
    // validation rejects 0 at load time, but defending in depth
    // here keeps tests and direct callers (which build configs by
    // hand) from crashing the engine on a misconfigured value.
    let flush_period = if flush_period.is_zero() {
        warn!(
            "flush_owner: flush_period was Duration::ZERO; \
             clamping to 1s to avoid tokio::time::interval panic"
        );
        Duration::from_secs(1)
    } else {
        flush_period
    };
    info!("Flush owner started");

    let mut flush_ticker = tokio::time::interval(flush_period);
    flush_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let _ = flush_ticker.tick().await;

    let flush_in_flight = Arc::new(std::sync::atomic::AtomicBool::new(false));

    // Phase 1: steady state. Ticker-driven flush only. Reports
    // accumulate in the shared `PendingReports` map continuously
    // (no recv loop — shards write directly), so we don't need
    // to multiplex report consumption against the flush.
    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            _ = flush_ticker.tick() => {
                if !pending.is_empty() {
                    run_flush_and_commit(
                        &storage,
                        &registry,
                        &pending,
                        flush_timeout,
                        &flush_in_flight,
                    )
                    .await;
                }
            }
        }
    }

    // Phase 2: shutdown grace. Three windows in one budget:
    //
    //   0. Wait for the shard workers to finish draining. A shard
    //      keeps appending — and posting ts_updates into `pending`
    //      — for as long as its drain runs, so a final flush taken
    //      while the drain was still going left the tail of the
    //      drain sitting in BufWriters with its ts_updates never
    //      committed. `run_sharded_write_pool` fires `shards_done`
    //      once every shard has returned; a dropped sender (the
    //      pool unwound) counts as done.
    //
    //   1. A brief minimum sleep so any in-flight spawn_blocking
    //      late-success closures can coalesce their reports into
    //      `pending` before the final flush snapshots it.
    //
    //   2. Wait for any still-running ticker flush to drain
    //      (`flush_in_flight` cleared by the spawn_blocking task's
    //      RAII guard). Without this, the final
    //      `run_flush_and_commit` would see `in_flight == true`,
    //      short-circuit, and skip every entry in `pending` —
    //      data on disk but no registry commit.
    //
    // Windows 0 and 1 fit inside the operator-configured
    // `drain_total_budget`; window 2 gets its own
    // `shutdown_flush_timeout`, because a drain that spends the whole
    // budget must not also spend the in-flight wait — the final flush
    // would then be skipped for a flush that was about to finish. If
    // a drain or flush is genuinely wedged past its window we proceed
    // to the final flush; that call sees `in_flight` still set and
    // short-circuits, but at least the process isn't pinned forever.
    // Future samples on restart re-populate `pending` and the
    // registry catches up. `main` sizes the supervisor budget as
    // drain_total_budget + 2 × shutdown_flush_timeout (+ margin).
    if tokio::time::timeout(drain_total_budget, shards_done)
        .await
        .is_err()
    {
        warn!(
            "Shutdown drain budget ({drain_total_budget:?}) exhausted before the \
             shard workers finished; final flush will not cover the rest of \
             the drain"
        );
    }
    let min_grace = std::cmp::min(drain_total_budget, Duration::from_millis(200));
    if !min_grace.is_zero() {
        tokio::time::sleep(min_grace).await;
    }
    let inflight_deadline = std::time::Instant::now() + shutdown_flush_timeout;
    while flush_in_flight.load(Ordering::Acquire) && std::time::Instant::now() < inflight_deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if flush_in_flight.load(Ordering::Acquire) {
        warn!(
            "Shutdown grace exhausted while a flush is still in flight; \
             final flush will be skipped (pending entries left for next \
             process restart to rebuild from re-archived samples)"
        );
    }

    // Final flush + commit. Use shutdown_flush_timeout (typically
    // shorter than the steady-state flush_timeout) so a wedged FS
    // doesn't block shutdown indefinitely.
    info!(
        pending_at_shutdown = pending.len(),
        "Flush owner running final flush + commit"
    );
    if !pending.is_empty() {
        run_flush_and_commit(
            &storage,
            &registry,
            &pending,
            shutdown_flush_timeout,
            &flush_in_flight,
        )
        .await;
    }
    info!("Flush owner exiting");
}

#[cfg(test)]
mod pva_mapping_tests {
    use super::*;
    use epics_rs::pva::pvdata::PvStructure;
    use epics_rs::pva::pvdata::encode::{decode_pv_field, decode_type_desc};
    use std::io::Cursor;

    /// String arrays arrive untyped from the decoder; an empty one has
    /// no first element to infer from, so the element type must come
    /// from the channel introspection, at registration and per sample.
    #[test]
    fn empty_untyped_string_array_is_typed_by_the_introspection() {
        let canonical = FieldDesc::Structure {
            struct_id: "epics:nt/NTScalarArray:1.0".into(),
            fields: vec![("value".into(), FieldDesc::ScalarArray(ScalarType::String))].into(),
        };
        let wrap = |items: Vec<ScalarValue>| {
            let mut root = PvStructure::new("epics:nt/NTScalarArray:1.0");
            root.fields
                .push(("value".into(), PvField::ScalarArray(items)));
            PvField::Structure(root)
        };

        let empty = wrap(vec![]);
        let (db, ec) = pv_field_to_arch_db_type(&empty, &canonical).expect("classified");
        assert_eq!(db, ArchDbType::WaveformString);
        assert_eq!(ec, 0);
        assert_eq!(
            pv_field_scalar_to_archiver(&empty, &canonical).expect("converted"),
            ArchiverValue::VectorString(vec![])
        );

        let one = wrap(vec![ScalarValue::String("a".into())]);
        assert_eq!(
            pv_field_scalar_to_archiver(&one, &canonical).expect("converted"),
            ArchiverValue::VectorString(vec!["a".into()])
        );
    }

    /// Build a synthetic NTTable with two double columns. Mirrors what
    /// a live IOC publishes for a typical waveform-table channel.
    fn make_nttable() -> PvField {
        let mut table = PvStructure::new("epics:nt/NTTable:1.0");
        let labels = TypedScalarArray::String(["x", "y"].iter().map(|s| (*s).into()).collect());
        table
            .fields
            .push(("labels".into(), PvField::ScalarArrayTyped(labels)));
        let mut value_inner = PvStructure::new("");
        value_inner.fields.push((
            "x".into(),
            PvField::ScalarArrayTyped(TypedScalarArray::Double(vec![1.0, 2.0, 3.0].into())),
        ));
        value_inner.fields.push((
            "y".into(),
            PvField::ScalarArrayTyped(TypedScalarArray::Double(vec![4.0, 5.0, 6.0].into())),
        ));
        table
            .fields
            .push(("value".into(), PvField::Structure(value_inner)));
        PvField::Structure(table)
    }

    /// NTScalar with an explicit `timeStamp` sub-structure; `nanos`
    /// `None` omits the `nanoseconds` field entirely.
    fn nt_with_timestamp(secs: ScalarValue, nanos: Option<ScalarValue>) -> PvField {
        let mut ts = PvStructure::new("time_t");
        ts.fields
            .push(("secondsPastEpoch".into(), PvField::Scalar(secs)));
        if let Some(n) = nanos {
            ts.fields.push(("nanoseconds".into(), PvField::Scalar(n)));
        }
        let mut nt = PvStructure::new("epics:nt/NTScalar:1.0");
        nt.fields
            .push(("value".into(), PvField::Scalar(ScalarValue::Double(1.0))));
        nt.fields.push(("timeStamp".into(), PvField::Structure(ts)));
        PvField::Structure(nt)
    }

    fn assert_about_now(t: SystemTime, what: &str) {
        let skew = t
            .duration_since(SystemTime::now())
            .or_else(|e| Ok::<_, ()>(e.duration()))
            .unwrap();
        assert!(
            skew < Duration::from_secs(5),
            "{what}: expected ~now, got {t:?}"
        );
    }

    #[test]
    fn timestamp_well_formed_is_exact() {
        let t = pv_field_extract_timestamp(&nt_with_timestamp(
            ScalarValue::Long(1_700_000_000),
            Some(ScalarValue::Int(250_000_000)),
        ));
        assert_eq!(
            t,
            SystemTime::UNIX_EPOCH + Duration::new(1_700_000_000, 250_000_000)
        );
        // Sub-second overflow carries into seconds rather than panicking.
        let t = pv_field_extract_timestamp(&nt_with_timestamp(
            ScalarValue::ULong(1_700_000_000),
            Some(ScalarValue::UInt(1_500_000_000)),
        ));
        assert_eq!(
            t,
            SystemTime::UNIX_EPOCH + Duration::new(1_700_000_001, 500_000_000)
        );
    }

    #[test]
    fn timestamp_negative_seconds_falls_back_to_now() {
        let t = pv_field_extract_timestamp(&nt_with_timestamp(ScalarValue::Long(-1), None));
        assert_about_now(t, "Long(-1)");
        let t = pv_field_extract_timestamp(&nt_with_timestamp(ScalarValue::Int(-7), None));
        assert_about_now(t, "Int(-7)");
    }

    #[test]
    fn timestamp_negative_nanos_falls_back_to_now() {
        let t = pv_field_extract_timestamp(&nt_with_timestamp(
            ScalarValue::Long(1_700_000_000),
            Some(ScalarValue::Int(-5)),
        ));
        assert_about_now(t, "nanoseconds Int(-5)");
    }

    #[test]
    fn timestamp_overflowing_seconds_does_not_panic() {
        // Would overflow `SystemTime` (i64 seconds on Linux) — the old
        // `UNIX_EPOCH + Duration::new(..)` panicked in the reactor task.
        let t = pv_field_extract_timestamp(&nt_with_timestamp(ScalarValue::ULong(u64::MAX), None));
        assert_about_now(t, "ULong(u64::MAX)");
        let t = pv_field_extract_timestamp(&nt_with_timestamp(
            ScalarValue::Long(i64::MAX),
            Some(ScalarValue::UInt(u32::MAX)),
        ));
        assert_about_now(t, "Long(i64::MAX)");
    }

    #[test]
    fn nttable_classifies_as_v4_generic_bytes() {
        let pv = make_nttable();
        let (db, ec) = pv_field_to_arch_db_type(&pv, &pv.descriptor()).expect("classified");
        assert_eq!(db, ArchDbType::V4GenericBytes);
        assert_eq!(ec, 1);
    }

    #[test]
    fn nttable_round_trips_through_self_describing_bytes() {
        let pv = make_nttable();
        let av = pv_field_scalar_to_archiver(&pv, &pv.descriptor()).expect("converted");
        let bytes = match av {
            ArchiverValue::V4GenericBytes(b) => b,
            other => panic!("expected V4GenericBytes, got {:?}", other.db_type()),
        };
        let mut cur = Cursor::new(bytes.as_slice());
        let desc = decode_type_desc(&mut cur, ByteOrder::Big).expect("desc decode");
        let decoded = decode_pv_field(&desc, &mut cur, ByteOrder::Big).expect("value decode");
        let PvField::Structure(s) = decoded else {
            panic!("expected Structure after decode");
        };
        assert_eq!(s.struct_id, "epics:nt/NTTable:1.0");
        // labels column survives + value substructure has 2 columns.
        let labels = s
            .fields
            .iter()
            .find_map(|(n, f)| if n == "labels" { Some(f) } else { None })
            .expect("labels");
        let Some(PvField::ScalarArrayTyped(TypedScalarArray::String(arr))) = Some(labels) else {
            panic!("labels not a string array");
        };
        assert_eq!(arr.len(), 2);
        let value = s
            .fields
            .iter()
            .find_map(|(n, f)| {
                if n == "value" {
                    if let PvField::Structure(v) = f {
                        Some(v)
                    } else {
                        None
                    }
                } else {
                    None
                }
            })
            .expect("value substruct");
        assert_eq!(value.fields.len(), 2);
    }

    /// NTScalarArray of doubles should classify as WaveformDouble and
    /// convert to VectorDouble — this is the pre-existing PVA waveform
    /// path that was silently broken by the missing ScalarArrayTyped
    /// branch.
    #[test]
    fn nt_scalar_array_double_classifies_as_waveform() {
        let mut wrapper = PvStructure::new("epics:nt/NTScalarArray:1.0");
        wrapper.fields.push((
            "value".into(),
            PvField::ScalarArrayTyped(TypedScalarArray::Double(vec![1.5, 2.5, 3.5].into())),
        ));
        let pv = PvField::Structure(wrapper);

        let (db, ec) = pv_field_to_arch_db_type(&pv, &pv.descriptor()).expect("classified");
        assert_eq!(db, ArchDbType::WaveformDouble);
        assert_eq!(ec, 3);
        let av = pv_field_scalar_to_archiver(&pv, &pv.descriptor()).expect("converted");
        match av {
            ArchiverValue::VectorDouble(v) => assert_eq!(v, vec![1.5, 2.5, 3.5]),
            other => panic!("expected VectorDouble, got {:?}", other.db_type()),
        }
    }

    /// NTEnum: classification short-circuits to ScalarEnum (Java
    /// archiver parity — store the index, not the whole enum_t
    /// structure as opaque V4 bytes).
    #[test]
    fn nt_enum_classifies_as_scalar_enum() {
        let pv = make_nt_enum(2, &["Zero", "One", "Two"]);
        let (db, ec) = pv_field_to_arch_db_type(&pv, &pv.descriptor()).expect("classified");
        assert_eq!(db, ArchDbType::ScalarEnum);
        assert_eq!(ec, 1);
    }

    /// NTEnum: value extraction yields ScalarEnum(index).
    #[test]
    fn nt_enum_value_is_index() {
        let pv = make_nt_enum(2, &["Off", "On"]);
        let av = pv_field_scalar_to_archiver(&pv, &pv.descriptor()).expect("converted");
        match av {
            ArchiverValue::ScalarEnum(i) => assert_eq!(i, 2),
            other => panic!("expected ScalarEnum, got {:?}", other.db_type()),
        }
    }

    /// NTEnum: monitor callback feeds choices into the extras cache
    /// under the `enum_strs` key as a JSON-encoded string array.
    /// Downstream `attach_extras` then mirrors it into the sample's
    /// `field_values`, which the retrieval JSON surfaces under `meta`.
    #[test]
    fn nt_enum_extras_carries_json_choices() {
        let pv = make_nt_enum(1, &["Off", "On", "Trip"]);
        let extras: ExtraFieldsCache = DashMap::new();
        refresh_nt_enum_extras(&pv, &extras);
        let stored = extras
            .get("enum_strs")
            .map(|s| s.value().clone())
            .expect("enum_strs cached");
        assert_eq!(stored, r#"["Off","On","Trip"]"#);
    }

    /// Top-level `UnionArray` PV: with the canonical channel
    /// descriptor plumbed through (per epics-rs `descriptor()` doc
    /// guidance), wire encoding preserves the variants list and the
    /// values round-trip. The archiver invariant requires the
    /// canonical descriptor at every callsite — there is no
    /// value-recovery fallback path to contrast against any more.
    #[test]
    fn union_array_roundtrips_with_canonical_descriptor() {
        use epics_rs::pva::pvdata::encode::{decode_pv_field, decode_type_desc};
        use epics_rs::pva::pvdata::{FieldDesc, UnionItem};
        use std::io::Cursor;

        let variants_desc = vec![
            ("intVal".to_string(), FieldDesc::Scalar(ScalarType::Int)),
            ("dblVal".to_string(), FieldDesc::Scalar(ScalarType::Double)),
        ];
        let canonical = FieldDesc::UnionArray {
            struct_id: String::new(),
            variants: variants_desc.clone(),
        };
        let items = vec![
            Some(UnionItem {
                selector: 0,
                variant_name: "intVal".into(),
                value: PvField::Scalar(ScalarValue::Int(42)),
            }),
            Some(UnionItem {
                selector: 1,
                variant_name: "dblVal".into(),
                value: PvField::Scalar(ScalarValue::Double(1.5)),
            }),
        ];
        let field = PvField::UnionArray(items);

        let wire = encode_pv_field_self_describing(&field, &canonical);
        let mut cur = Cursor::new(wire.as_slice());
        let desc_back = decode_type_desc(&mut cur, ByteOrder::Big).expect("desc");
        let val_back = decode_pv_field(&desc_back, &mut cur, ByteOrder::Big).expect("value");
        let PvField::UnionArray(items_back) = val_back else {
            panic!("expected UnionArray, got {val_back:?}");
        };
        assert_eq!(items_back.len(), 2);
        let item0 = items_back[0].as_ref().expect("union element 0 present");
        assert_eq!(item0.selector, 0);
        assert!(matches!(item0.value, PvField::Scalar(ScalarValue::Int(42))));
        let item1 = items_back[1].as_ref().expect("union element 1 present");
        assert_eq!(item1.selector, 1);
        match &item1.value {
            PvField::Scalar(ScalarValue::Double(d)) => assert!((*d - 1.5).abs() < 1e-9),
            other => panic!("variant 1 not Double, got {other:?}"),
        }

        // Descriptor's variants list survives the wire round-trip
        // (this is what was lost in the pre-plumb-through behaviour).
        match desc_back {
            FieldDesc::UnionArray { variants, .. } => {
                assert_eq!(variants.len(), 2);
                assert_eq!(variants[0].0, "intVal");
                assert!(matches!(variants[0].1, FieldDesc::Scalar(ScalarType::Int)));
                assert_eq!(variants[1].0, "dblVal");
                assert!(matches!(
                    variants[1].1,
                    FieldDesc::Scalar(ScalarType::Double)
                ));
            }
            other => panic!("expected UnionArray descriptor, got {other:?}"),
        }
    }

    /// NTNDArray-style root: `value` is a `Union` over ten POD scalar
    /// array variants (one for each NT-spec POD type). Live PVA only
    /// ever ships ONE variant per sample, but the channel-INIT
    /// descriptor advertises all ten — and the archiver invariant
    /// requires every V4GenericBytes sample to carry the channel-INIT
    /// descriptor verbatim. This test pushes a `PvField` shaped like
    /// a live monitor event through `pv_field_scalar_to_archiver`
    /// using a multi-variant canonical descriptor, then decodes the
    /// resulting wire bytes and confirms ALL ten variant slots
    /// survive on disk. Previously (descriptor-recovery fallback)
    /// only the active variant would round-trip — regression guard
    /// for that bug.
    #[test]
    fn nt_nd_array_union_preserves_all_variants_via_canonical_desc() {
        use epics_rs::pva::pvdata::FieldDesc;
        use epics_rs::pva::pvdata::encode::{decode_pv_field, decode_type_desc};
        use std::io::Cursor;

        // The ten NT-spec POD variants for NTNDArray::value.
        let variant_specs: &[(&str, ScalarType)] = &[
            ("booleanValue", ScalarType::Boolean),
            ("byteValue", ScalarType::Byte),
            ("shortValue", ScalarType::Short),
            ("intValue", ScalarType::Int),
            ("longValue", ScalarType::Long),
            ("ubyteValue", ScalarType::UByte),
            ("ushortValue", ScalarType::UShort),
            ("uintValue", ScalarType::UInt),
            ("ulongValue", ScalarType::ULong),
            ("floatValue", ScalarType::Float),
            ("doubleValue", ScalarType::Double),
        ];
        // Build the inner union descriptor with all eleven variants.
        let union_variants: Vec<(String, FieldDesc)> = variant_specs
            .iter()
            .map(|(n, st)| (n.to_string(), FieldDesc::ScalarArray(*st)))
            .collect();
        let canonical = FieldDesc::Structure {
            struct_id: "epics:nt/NTNDArray:1.0".into(),
            fields: vec![(
                "value".into(),
                FieldDesc::Union {
                    struct_id: String::new(),
                    variants: union_variants.clone(),
                },
            )]
            .into(),
        };

        // Build the runtime value: union currently holds the
        // `doubleValue` variant (selector index 10) — a typical live
        // sample shape.
        let mut root = PvStructure::new("epics:nt/NTNDArray:1.0");
        root.fields.push((
            "value".into(),
            PvField::Union {
                selector: 10,
                variant_name: "doubleValue".into(),
                value: Box::new(PvField::ScalarArrayTyped(TypedScalarArray::Double(
                    vec![1.0, 2.0, 3.0].into(),
                ))),
            },
        ));
        let pv = PvField::Structure(root);

        // Push through the V4 archiver pipeline.
        let av = pv_field_scalar_to_archiver(&pv, &canonical).expect("converted");
        let bytes = match av {
            ArchiverValue::V4GenericBytes(b) => b,
            other => panic!("expected V4GenericBytes, got {:?}", other.db_type()),
        };

        // Decode and confirm:
        //   (a) the active variant carries the live value;
        //   (b) the descriptor advertises all eleven variants (the
        //       sibling variants that descriptor-recovery would lose).
        let mut cur = Cursor::new(bytes.as_slice());
        let desc_back = decode_type_desc(&mut cur, ByteOrder::Big).expect("desc");
        let decoded = decode_pv_field(&desc_back, &mut cur, ByteOrder::Big).expect("value");
        let PvField::Structure(s) = decoded else {
            panic!("expected Structure root");
        };
        let value = s
            .fields
            .iter()
            .find_map(|(n, f)| if n == "value" { Some(f) } else { None })
            .expect("value");
        let PvField::Union {
            selector,
            variant_name,
            value: inner,
        } = value
        else {
            panic!("expected Union, got {value:?}");
        };
        assert_eq!(*selector, 10);
        assert_eq!(variant_name, "doubleValue");
        let PvField::ScalarArrayTyped(TypedScalarArray::Double(arr)) = inner.as_ref() else {
            panic!("expected Double[]");
        };
        assert_eq!(arr.as_ref(), &[1.0, 2.0, 3.0]);

        // The decoded descriptor's union variants list survived.
        let value_field_desc = match &desc_back {
            FieldDesc::Structure { fields, .. } => fields
                .iter()
                .find_map(|(n, f)| if n == "value" { Some(f) } else { None })
                .expect("value field in desc"),
            other => panic!("expected Structure descriptor, got {other:?}"),
        };
        let FieldDesc::Union {
            variants: v_back, ..
        } = value_field_desc
        else {
            panic!("expected Union descriptor for value");
        };
        assert_eq!(
            v_back.len(),
            variant_specs.len(),
            "all sibling Union variants must survive the wire round-trip — \
             this is what value-recovery descriptor would have dropped"
        );
        for (i, (expected_name, expected_st)) in variant_specs.iter().enumerate() {
            assert_eq!(&v_back[i].0, expected_name);
            assert!(matches!(v_back[i].1, FieldDesc::ScalarArray(st) if st == *expected_st));
        }
    }

    /// User-defined Structure that LOOKS like NTEnum but lacks the
    /// `epics:nt/NTEnum` struct_id is NOT treated as one — falls
    /// through to V4GenericBytes. Guards against false positives on
    /// custom structs that happen to use `index`/`choices` field
    /// names.
    #[test]
    fn structure_without_nt_enum_id_is_v4_bytes() {
        let mut inner = PvStructure::new("");
        inner
            .fields
            .push(("index".into(), PvField::Scalar(ScalarValue::Int(1))));
        inner.fields.push((
            "choices".into(),
            PvField::ScalarArrayTyped(TypedScalarArray::String(
                ["a", "b"].iter().map(|s| (*s).into()).collect(),
            )),
        ));
        let mut root = PvStructure::new("my:custom/Thing:1.0");
        root.fields
            .push(("value".into(), PvField::Structure(inner)));
        let pv = PvField::Structure(root);
        let (db, _) = pv_field_to_arch_db_type(&pv, &pv.descriptor()).expect("classified");
        assert_eq!(db, ArchDbType::V4GenericBytes);
    }

    fn make_nt_enum(index: i32, choices: &[&str]) -> PvField {
        let mut inner = PvStructure::new("enum_t");
        inner
            .fields
            .push(("index".into(), PvField::Scalar(ScalarValue::Int(index))));
        let arr = TypedScalarArray::String(choices.iter().map(|s| (*s).into()).collect());
        inner
            .fields
            .push(("choices".into(), PvField::ScalarArrayTyped(arr)));
        let mut root = PvStructure::new("epics:nt/NTEnum:1.0");
        root.fields
            .push(("value".into(), PvField::Structure(inner)));
        PvField::Structure(root)
    }

    /// Bare NTScalar of doubles still classifies as ScalarDouble and
    /// converts to ScalarDouble — regression guard for the pre-existing
    /// path that earlier callers depended on.
    #[test]
    fn nt_scalar_double_still_scalar() {
        let mut wrapper = PvStructure::new("epics:nt/NTScalar:1.0");
        wrapper
            .fields
            .push(("value".into(), PvField::Scalar(ScalarValue::Double(42.5))));
        let pv = PvField::Structure(wrapper);
        let (db, ec) = pv_field_to_arch_db_type(&pv, &pv.descriptor()).expect("classified");
        assert_eq!(db, ArchDbType::ScalarDouble);
        assert_eq!(ec, 1);
        match pv_field_scalar_to_archiver(&pv, &pv.descriptor()).expect("converted") {
            ArchiverValue::ScalarDouble(v) => assert!((v - 42.5).abs() < 1e-9),
            other => panic!("expected ScalarDouble, got {:?}", other.db_type()),
        }
    }
}

#[cfg(test)]
mod connect_mark_tests {
    use super::*;
    use archiver_core::storage::partition::PartitionGranularity;
    use archiver_core::storage::plainpb::PlainPbStoragePlugin;

    fn at(secs: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000 + secs)
    }

    fn plain_pb(dir: &tempfile::TempDir) -> Arc<dyn StoragePlugin> {
        Arc::new(PlainPbStoragePlugin::new(
            "STS",
            dir.path().to_path_buf(),
            PartitionGranularity::Hour,
        ))
    }

    async fn write(storage: &Arc<dyn StoragePlugin>, sample: PvSample) {
        let pending = Arc::new(PendingReports::new());
        shard_handle_sample(0, storage, &pending, sample, Duration::from_secs(5)).await;
    }

    /// The update stamped `ts` that `link` lets through now.
    fn through(link: &Link, ts: SystemTime) -> PvSample {
        let first = link.sample(SystemTime::now());
        let update = Update {
            sample: ArchiverSample::new(ts, ArchiverValue::ScalarDouble(1.0)),
            element_count: 1,
        };
        link.admit(update, first, |a| {
            a.into_pv_sample("PV:Mark", ArchDbType::ScalarDouble, &link.counters)
        })
        .expect("a monitored link lets every update through")
    }

    async fn fields_at(storage: &Arc<dyn StoragePlugin>, ts: SystemTime) -> Vec<(String, String)> {
        storage.flush_writes().await.unwrap();
        let last = storage.get_last_stored_event("PV:Mark").await.unwrap();
        let last = last.expect("stored");
        assert_eq!(last.timestamp, ts);
        last.field_values
    }

    /// The connection fields of the sample stored at 3, a restart after
    /// the store's tail at 2, once `arm` acted on the link and an update
    /// stamped `came` went through it first.
    async fn fields_after(arm: impl FnOnce(&Link), came: SystemTime) -> Vec<String> {
        let dir = tempfile::tempdir().unwrap();
        let storage = plain_pb(&dir);
        let tail = PvSample::new(
            "PV:Mark".to_string(),
            ArchDbType::ScalarDouble,
            ArchiverSample::new(at(2), ArchiverValue::ScalarDouble(1.0)),
            Some(1),
            Some(Arc::new(PvCounters::default())),
        );
        write(&storage, tail).await;
        let link = Link::new(Arc::new(PvCounters::default()), None);
        arm(&link);
        write(&storage, through(&link, came)).await;
        write(&storage, through(&link, at(3))).await;
        fields_at(&storage, at(3))
            .await
            .into_iter()
            .filter(|(k, _)| k != "cnxregainedepsecs")
            .map(|(k, v)| format!("{k}={v}"))
            .collect()
    }

    /// A value already stored that comes again leaves the connect to the
    /// next sample stored, forgetting the loss as Java does; an older one
    /// leaves it whole.
    #[tokio::test]
    async fn the_first_sample_stored_carries_the_connect() {
        let lost = unix_secs(at(1));
        let startup = |l: &Link| {
            l.sample(at(0));
            l.down(at(1));
        };
        let regained = |l: &Link| {
            l.sample(at(0));
            l.connect.stamp(0).settle(Order::Newer);
            l.down(at(1));
        };
        assert_eq!(
            fields_after(startup, at(2)).await,
            ["cnxlostepsecs=0", "startup=true"]
        );
        assert_eq!(fields_after(regained, at(2)).await, Vec::<String>::new());
        assert_eq!(
            fields_after(regained, at(1)).await,
            [format!("cnxlostepsecs={lost}")]
        );
        assert_eq!(
            fields_after(startup, at(1)).await,
            [format!("cnxlostepsecs={lost}"), "startup=true".to_string()]
        );
    }

    /// The first update after a start carries the startup though a loss
    /// comes while it is queued; the first after the reconnect carries
    /// the loss, stamped with when it went through.
    #[tokio::test]
    async fn a_loss_while_the_first_update_is_queued_goes_to_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let storage = plain_pb(&dir);
        let link = Link::new(Arc::new(PvCounters::default()), None);
        let queued = through(&link, at(1));
        link.down(at(2));
        let after = through(&link, at(3));
        let regained = after.stamp.as_ref().unwrap().secs;

        write(&storage, queued).await;
        let startup = fields_at(&storage, at(1)).await;
        assert!(startup.contains(&("startup".into(), "true".into())));
        assert!(startup.contains(&("cnxlostepsecs".into(), "0".into())));
        write(&storage, after).await;
        let lost = unix_secs(at(2)).to_string();
        assert_eq!(
            fields_at(&storage, at(3)).await,
            [
                ("cnxlostepsecs".to_string(), lost),
                ("cnxregainedepsecs".to_string(), regained.to_string()),
            ]
        );
    }

    /// An update older than the last stored still applies the losses
    /// before it: a PV whose every update is older, connecting again and
    /// again, keeps no backlog of them.
    #[tokio::test]
    async fn an_older_update_applies_the_losses_before_it() {
        let dir = tempfile::tempdir().unwrap();
        let storage = plain_pb(&dir);
        let tail = PvSample::new(
            "PV:Mark".to_string(),
            ArchDbType::ScalarDouble,
            ArchiverSample::new(at(100), ArchiverValue::ScalarDouble(1.0)),
            Some(1),
            Some(Arc::new(PvCounters::default())),
        );
        write(&storage, tail).await;
        let link = Link::new(Arc::new(PvCounters::default()), None);
        for t in 0..50 {
            write(&storage, through(&link, at(1))).await;
            link.down(at(2 + t));
        }
        write(&storage, through(&link, at(1))).await;
        assert!(link.connect.lock().losses.is_empty());
    }

    /// Losses with no update between them are one, the last (Java
    /// overwrites `connectionLastLostEpochSeconds`).
    #[test]
    fn losses_with_no_update_between_are_one() {
        let mark = Arc::new(ConnectMark::new());
        mark.stamp(0).settle(Order::Newer);
        for t in 1..=1000 {
            mark.lost(t);
        }
        assert_eq!(mark.lock().losses.len(), 1);
        let next = mark.stamp(2000);
        assert_eq!(
            next.settle(Order::Newer),
            Some(FirstAfterConnect::Regained { lost_secs: 1000 })
        );
    }

    /// A loss regained within its second is not reported, as in Java; a
    /// startup always is.
    #[test]
    fn a_loss_regained_within_its_second_is_not_reported() {
        let regained_at = |secs| {
            let mark = Arc::new(ConnectMark::new());
            mark.stamp(0).settle(Order::Newer);
            mark.lost(5);
            mark.stamp(secs).settle(Order::Newer)
        };
        assert_eq!(regained_at(5), None);
        assert_eq!(
            regained_at(6),
            Some(FirstAfterConnect::Regained { lost_secs: 5 })
        );
        let mark = Arc::new(ConnectMark::new());
        mark.lost(5);
        assert_eq!(
            mark.stamp(5).settle(Order::Newer),
            Some(FirstAfterConnect::Startup { lost_secs: 5 })
        );
    }

    /// Java `PVMetrics`, deciding as each update comes.
    struct Java {
        startup: bool,
        first_after_connect: bool,
        lost_secs: i64,
    }

    impl Java {
        fn lost(&mut self, secs: i64) {
            self.lost_secs = secs;
            self.first_after_connect = true;
        }

        fn stored(&mut self, now: i64) -> Option<FirstAfterConnect> {
            if self.startup {
                let first = FirstAfterConnect::Startup {
                    lost_secs: self.lost_secs,
                };
                self.lost_secs = 0;
                self.startup = false;
                self.first_after_connect = false;
                return Some(first);
            }
            if !self.first_after_connect {
                return None;
            }
            self.first_after_connect = false;
            if self.lost_secs == 0 || self.lost_secs == now {
                return None;
            }
            let first = FirstAfterConnect::Regained {
                lost_secs: self.lost_secs,
            };
            self.lost_secs = 0;
            Some(first)
        }
    }

    /// What the write pool does with an update; `Dropped` never reaches
    /// it (a parked sample a newer one replaced).
    #[derive(Clone, Copy)]
    enum Fate {
        Stored,
        Resent,
        Older,
        Dropped,
    }

    /// Whatever the write pool's lag, each stored update carries what
    /// Java would have given it as it came, and the losses waiting are no
    /// more than one past the updates stamped since the last settled.
    #[test]
    fn the_fields_match_java_deciding_as_each_update_comes() {
        let mut rng = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };
        for _ in 0..2000 {
            let mut java = Java {
                startup: true,
                first_after_connect: false,
                lost_secs: 0,
            };
            let mark = Arc::new(ConnectMark::new());
            let mut queue: VecDeque<(Stamp, Fate, i64)> = VecDeque::new();
            let (mut expected, mut got) = (Vec::new(), Vec::new());
            let (mut clock, mut issued, mut settled) = (0_i64, 0_i64, -1_i64);
            let apply =
                |queue: &mut VecDeque<(Stamp, Fate, i64)>, got: &mut Vec<_>, settled: &mut i64| {
                    if let Some((stamp, fate, idx)) = queue.pop_front() {
                        *settled = idx;
                        match fate {
                            Fate::Stored => got.push(stamp.settle(Order::Newer)),
                            Fate::Resent => {
                                stamp.settle(Order::Same);
                            }
                            Fate::Older => {
                                stamp.settle(Order::Older);
                            }
                            Fate::Dropped => unreachable!("never queued"),
                        }
                    }
                };
            for _ in 0..next(40) {
                clock += next(3) as i64;
                if next(3) == 0 {
                    java.lost(clock);
                    mark.lost(clock);
                } else {
                    let fate =
                        [Fate::Stored, Fate::Resent, Fate::Older, Fate::Dropped][next(4) as usize];
                    match fate {
                        Fate::Stored => expected.push(java.stored(clock)),
                        Fate::Resent => java.lost_secs = 0,
                        Fate::Older | Fate::Dropped => {}
                    }
                    let stamp = mark.stamp(clock);
                    if !matches!(fate, Fate::Dropped) {
                        queue.push_back((stamp, fate, issued));
                    }
                    issued += 1;
                }
                while next(2) == 0 {
                    apply(&mut queue, &mut got, &mut settled);
                }
                assert!(mark.lock().losses.len() as i64 <= issued - settled);
            }
            while !queue.is_empty() {
                apply(&mut queue, &mut got, &mut settled);
            }
            assert_eq!(got, expected);
        }
    }
}

#[cfg(test)]
mod shard_lifecycle_tests {
    use super::*;
    use archiver_core::storage::partition::PartitionGranularity;
    use archiver_core::storage::traits::{EventStream, StoreSummary};

    /// Minimal StoragePlugin whose appends always succeed — enough to
    /// drive the dispatcher respawn path. Read/admin methods are
    /// no-ops; `append_event_with_meta` falls back to `append_event`
    /// via the trait default, so a successful append bumps the
    /// sample's `events_stored` counter inside the shard worker.
    struct OkStorage;

    #[async_trait::async_trait]
    impl StoragePlugin for OkStorage {
        fn name(&self) -> &str {
            "ok-mock"
        }
        fn partition_granularity(&self) -> PartitionGranularity {
            PartitionGranularity::Hour
        }
        async fn append_event(
            &self,
            _pv: &str,
            _dbr_type: ArchDbType,
            _sample: &ArchiverSample,
        ) -> anyhow::Result<()> {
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
        async fn read_all_pv_data(&self, _pv: &str) -> anyhow::Result<Vec<Box<dyn EventStream>>> {
            Ok(Vec::new())
        }
        async fn get_last_known_event(&self, _pv: &str) -> anyhow::Result<Option<ArchiverSample>> {
            Ok(None)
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

    /// A shard whose worker has died (its channel is closed) must be
    /// respawned on the next routed sample, and that sample delivered
    /// — not silently dropped forever. Regression for the dispatcher's
    /// old `Closed => warn-and-drop` behavior, which lost ~1/N of all
    /// PVs permanently after a single shard panic.
    #[tokio::test]
    async fn route_sample_respawns_dead_shard_and_delivers() {
        let ctx = ShardSpawnCtx {
            storage: Arc::new(OkStorage),
            pending: Arc::new(PendingReports::new()),
            per_shard_buffer: 16,
            write_loop: WriteLoopConfig {
                append_timeout: Duration::from_secs(2),
                ..WriteLoopConfig::default()
            },
        };

        // Single shard whose worker has already died: a sender whose
        // receiver was dropped reports Closed on try_send.
        let (dead_tx, dead_rx) = mpsc::channel::<PvSample>(1);
        drop(dead_rx);
        let (drain_tx, _drain_rx) = tokio::sync::watch::channel(false);
        let mut shards = vec![ShardSlot {
            tx: dead_tx,
            handle: tokio::spawn(async {}),
            drain_tx,
        }];
        assert!(
            shards[0].tx.is_closed(),
            "precondition: shard 0's worker is dead (channel closed)"
        );

        let counters = Arc::new(PvCounters::default());
        let sample = sample_for("pv:respawn", &counters);

        let mut governor = RespawnGovernor::new(1);
        route_sample(sample, &mut shards, &mut governor, &ctx);

        // Respawn must have replaced the dead sender with a live one.
        assert!(
            !shards[0].tx.is_closed(),
            "shard 0 must be respawned with a live channel"
        );

        // The fresh shard receives + appends the retried sample.
        let mut stored = 0;
        for _ in 0..200 {
            stored = counters.events_stored.load(Ordering::Relaxed);
            if stored == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            stored, 1,
            "respawned shard must store the retried sample, not drop it"
        );

        // Tear the respawned shard down cleanly.
        let _ = shards[0].drain_tx.send(true);
    }

    #[test]
    fn respawn_governor_bounds_respawns_per_window() {
        let mut gov = RespawnGovernor::new(2);
        let t0 = Instant::now();

        // The first RESPAWN_MAX_IN_WINDOW attempts in the window are
        // allowed.
        for i in 0..RESPAWN_MAX_IN_WINDOW {
            assert!(
                gov.allow(0, t0 + Duration::from_millis(i as u64)),
                "attempt {i} within budget must be allowed"
            );
        }
        // The next attempt in the same window is denied — this is what
        // stops the respawn storm.
        assert!(
            !gov.allow(0, t0 + Duration::from_millis(RESPAWN_MAX_IN_WINDOW as u64)),
            "over-budget attempt must be denied"
        );
        // A different shard has its own independent budget.
        assert!(
            gov.allow(1, t0 + Duration::from_millis(RESPAWN_MAX_IN_WINDOW as u64)),
            "a distinct shard's budget must be independent"
        );
        // Once the window clears, shard 0's budget refills.
        assert!(
            gov.allow(0, t0 + RESPAWN_WINDOW + Duration::from_millis(1)),
            "budget must refill after the window elapses"
        );
    }

    #[test]
    fn record_closed_drop_increments_per_pv_closed_counter_only() {
        let counters = Arc::new(PvCounters::default());
        let sample = sample_for("pv:closed", &counters);

        // Every closed-drop phase routes through record_closed_drop and
        // bumps the same per-PV counter.
        record_closed_drop(0, &sample, "respawn_giveup");
        record_closed_drop(0, &sample, "shutdown_drain");
        assert_eq!(counters.shard_closed_drops.load(Ordering::Relaxed), 2);

        // No dual meaning: distinct drop causes stay at zero.
        assert_eq!(counters.buffer_overflow_drops.load(Ordering::Relaxed), 0);
        assert_eq!(counters.shutdown_abandoned_drops.load(Ordering::Relaxed), 0);
    }

    fn sample_for(pv: &str, counters: &Arc<PvCounters>) -> PvSample {
        PvSample::new(
            pv.to_string(),
            ArchDbType::ScalarDouble,
            ArchiverSample::new(
                SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
                ArchiverValue::ScalarDouble(1.0),
            ),
            Some(1),
            Some(counters.clone()),
        )
    }

    /// Boundary: a sample the dispatcher drops on a full shard leaves
    /// the in-flight count, and a sample sitting in the shard queue
    /// leaves it only when the queue lets go of it.
    #[tokio::test]
    async fn in_flight_settles_when_the_dispatcher_drops_on_a_full_shard() {
        let ctx = ShardSpawnCtx {
            storage: Arc::new(OkStorage),
            pending: Arc::new(PendingReports::new()),
            per_shard_buffer: 1,
            write_loop: WriteLoopConfig::default(),
        };
        // A live shard channel nobody reads: one queued sample fills it.
        let (full_tx, full_rx) = mpsc::channel::<PvSample>(1);
        let (drain_tx, _drain_rx) = tokio::sync::watch::channel(false);
        let mut shards = vec![ShardSlot {
            tx: full_tx,
            handle: tokio::spawn(async {}),
            drain_tx,
        }];
        let counters = Arc::new(PvCounters::default());
        shards[0]
            .tx
            .try_send(sample_for("pv:full", &counters))
            .expect("first sample fills the shard queue");
        assert_eq!(counters.in_flight.load(Ordering::SeqCst), 1);

        let mut governor = RespawnGovernor::new(1);
        route_sample(
            sample_for("pv:full", &counters),
            &mut shards,
            &mut governor,
            &ctx,
        );
        assert_eq!(counters.buffer_overflow_drops.load(Ordering::Relaxed), 1);
        assert_eq!(
            counters.in_flight.load(Ordering::SeqCst),
            1,
            "the dropped sample settled; the queued one is still in flight"
        );

        drop(shards);
        drop(full_rx);
        assert_eq!(
            counters.in_flight.load(Ordering::SeqCst),
            0,
            "a sample the queue lets go of settles"
        );
    }

    /// Boundary: zero in flight resolves at once; one in flight holds
    /// the waiter until that sample is dropped.
    #[tokio::test]
    async fn wait_in_flight_wakes_when_the_last_sample_is_dropped() {
        let counters = Arc::new(PvCounters::default());
        tokio::time::timeout(Duration::from_secs(1), counters.wait_in_flight())
            .await
            .expect("nothing in flight resolves immediately");

        let sample = sample_for("pv:wait", &counters);
        let waiter = {
            let counters = counters.clone();
            tokio::spawn(async move { counters.wait_in_flight().await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !waiter.is_finished(),
            "one sample in flight keeps the waiter pending"
        );

        drop(sample);
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("dropping the last sample wakes the waiter")
            .unwrap();
    }
}

#[cfg(test)]
mod quiesce_bound_tests {
    use super::*;
    use archiver_core::registry::{PvRegistry, PvStatus, SampleMode};

    const PV: &str = "BOUND:PV";

    /// A manager over an in-memory registry with `PV` registered. Under
    /// the paused clock [`QUIESCE_TIMEOUT`] elapses as soon as the
    /// runtime is idle, so the bounds are checked at their real value.
    async fn manager() -> Arc<ChannelManager> {
        let registry = Arc::new(PvRegistry::in_memory().unwrap());
        registry
            .register_pv(PV, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        // Clients that search nowhere. The name servers have no setter:
        // this is the only test of the crate that builds a client.
        static ENV: std::sync::Once = std::sync::Once::new();
        // SAFETY: every test that builds a client passes this `Once` first.
        ENV.call_once(|| unsafe { std::env::set_var("EPICS_CA_NAME_SERVERS", "") });
        let ca_client = CaClient::new().await.unwrap();
        ca_client.set_address_list(Vec::new());
        let pva_client = PvaClient::builder()
            .auto_addr_list(false)
            .addr_list(Vec::new())
            .name_servers(Vec::new())
            .build();
        let (mgr, _rx) =
            ChannelManager::new_with_clients(registry, None, 30 * 60, ca_client, pva_client);
        Arc::new(mgr)
    }

    fn status(mgr: &ChannelManager) -> PvStatus {
        mgr.registry.get_pv(PV).unwrap().unwrap().status
    }

    /// An operation queued behind a held op lock fails after the bound
    /// instead of waiting the holder out, and leaves the PV untouched.
    #[tokio::test(start_paused = true)]
    async fn an_operation_behind_a_held_op_lock_fails_after_the_bound() {
        let mgr = manager().await;
        let before = status(&mgr);
        let _held = mgr.op_lock(PV).lock_owned().await;

        let started = tokio::time::Instant::now();
        let err = mgr.pause_pv(PV).await.expect_err("bounded lock wait");
        assert!(err.to_string().contains("still in progress after"), "{err}");
        assert!(started.elapsed() >= QUIESCE_TIMEOUT);
        assert_eq!(status(&mgr), before);
    }

    /// A restart still quiescing after the bound starts the PV when its
    /// queue drains: the caller's error does not leave it stopped.
    #[tokio::test(start_paused = true)]
    async fn a_restart_still_quiescing_after_the_bound_starts_later() {
        let mgr = manager().await;
        let counters = Arc::new(PvCounters::default());
        mgr.counters.insert(PV.to_string(), counters.clone());
        let in_flight = InFlight::new(Some(counters));
        let held = mgr.hold_ops(&[PV]).await.unwrap();

        let err = mgr
            .restart_pv_held(&held, PV)
            .await
            .expect_err("bounded quiesce");
        assert!(err.to_string().contains("still quiescing after"), "{err}");
        drop(held);
        assert!(!mgr.channels.contains_key(PV));

        drop(in_flight);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !mgr.channels.contains_key(PV) {
            assert!(tokio::time::Instant::now() < deadline, "never restarted");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(status(&mgr), PvStatus::Active);
        mgr.shutdown().await;
    }

    /// A stop transition still quiescing after the bound reports it,
    /// keeps the op lock, and still finalizes when the queue drains.
    #[tokio::test(start_paused = true)]
    async fn a_stop_transition_still_quiescing_after_the_bound_completes_later() {
        let mgr = manager().await;
        let counters = Arc::new(PvCounters::default());
        mgr.counters.insert(PV.to_string(), counters.clone());
        let in_flight = InFlight::new(Some(counters));

        let started = tokio::time::Instant::now();
        let err = mgr.pause_pv(PV).await.expect_err("bounded quiesce");
        assert!(err.to_string().contains("still quiescing after"), "{err}");
        assert!(started.elapsed() >= QUIESCE_TIMEOUT);
        assert_ne!(status(&mgr), PvStatus::Paused);
        // The parked transition still owns the lock.
        let err = mgr
            .resume_pv(PV)
            .await
            .expect_err("lock held by the transition");
        assert!(err.to_string().contains("still in progress after"), "{err}");

        drop(in_flight);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while status(&mgr) != PvStatus::Paused {
            assert!(
                tokio::time::Instant::now() < deadline,
                "transition never finalized"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(mgr.lock_op(PV).await.is_ok(), "lock not released");
    }
}
