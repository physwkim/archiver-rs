pub mod codec;
pub mod reader;
pub mod search;
pub mod writer;

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

/// Default cap on simultaneously-open `BufWriter` file handles across
/// all PVs in one PlainPB tier. Sized to stay well clear of the
/// typical Linux process fd ulimit (1024) so the storage plugin can
/// run on an out-of-the-box host without `ulimit -n` tuning. Sites
/// with raised ulimits and tens of thousands of active PVs should
/// override via [`PlainPbStoragePlugin::with_max_open_writers`].
pub const DEFAULT_MAX_OPEN_WRITERS: usize = 512;

/// Shared fd permit pool used by [`PlainPbStoragePlugin`]. Cloning
/// the budget hands the SAME counter to multiple plugins, so a
/// process-wide cap can be enforced across STS/MTS/LTS instead of
/// each tier privately keeping its own 512-fd ceiling and silently
/// summing past the process ulimit.
///
/// Internally a `Arc<AtomicUsize>` plus a `max`. CAS-based
/// reservation in `try_reserve` makes the cap a hard ceiling under
/// concurrency (no check-then-fetch_add race).
#[derive(Clone)]
pub struct FdBudget {
    counter: Arc<AtomicUsize>,
    max: usize,
}

impl FdBudget {
    /// New budget with the given cap. `0` is sentinel for
    /// "unbounded" (lifts the cap to `usize::MAX`); any other value
    /// is the hard ceiling.
    pub fn new(max: usize) -> Self {
        Self {
            counter: Arc::new(AtomicUsize::new(0)),
            max: if max == 0 { usize::MAX } else { max },
        }
    }

    /// Convenience constructor for sites that want to disable the
    /// internal cap entirely (e.g. when the OS ulimit alone is the
    /// only ceiling that matters).
    pub fn unbounded() -> Self {
        Self::new(usize::MAX)
    }

    /// Snapshot of the current open-writer count (across every
    /// plugin sharing this budget). Lock-free; can drift between
    /// the read and any subsequent action.
    pub fn count(&self) -> usize {
        self.counter.load(Ordering::Relaxed)
    }

    /// Configured cap.
    pub fn max(&self) -> usize {
        self.max
    }

    /// Atomically reserve one permit. Returns `Some(WriterFdGuard)`
    /// on success; the guard's Drop releases the permit. CAS loop
    /// closes the check-then-act race on contended paths.
    fn try_reserve(&self) -> Option<WriterFdGuard> {
        loop {
            let cur = self.counter.load(Ordering::Acquire);
            if cur >= self.max {
                return None;
            }
            match self.counter.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(WriterFdGuard {
                        counter: self.counter.clone(),
                    });
                }
                Err(_) => continue,
            }
        }
    }
}

use anyhow::Context;
use async_trait::async_trait;
use prost::Message;
use tracing::debug;

use crate::storage::partition::PartitionGranularity;
use crate::storage::traits::{
    AppendMeta, EventStream, IngestFlushResult, StoragePlugin, StoreSummary,
};
use crate::types::{ArchDbType, ArchiverSample};

use self::reader::PbFileReader;

/// RAII handle that decrements the plugin's `open_writers` counter
/// when the owning [`CachedWriter`] is dropped. Tying the decrement
/// to Drop guarantees the count stays in sync with reality even if
/// a future code path takes the writer without going through
/// `flush_dirty_writers` / `evict_lru_writer` — every drop site
/// already exercises this guard.
struct WriterFdGuard {
    counter: Arc<AtomicUsize>,
}

impl Drop for WriterFdGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Cached file handle for writing the current partition of a PV.
struct CachedWriter {
    path: PathBuf,
    writer: BufWriter<std::fs::File>,
    /// The type the partition's header declares (or the type we wrote
    /// the header with). Every append is checked against it, so the
    /// "one type per partition" rule holds on the cached-writer path
    /// too, not only when the file is (re)opened.
    dbr_type: ArchDbType,
    /// `true` between writes and the next successful flush. Lets
    /// `flush_writes` skip writers that have nothing pending so a
    /// reader-side `get_data` doesn't pay an O(N) syscall storm
    /// across every cached writer (Java parity is similar — the
    /// `dirty` bit short-circuits the iteration).
    dirty: bool,
    /// Last access timestamp — the LRU key used by the always-on
    /// fd-cap eviction path: when [`PlainPbStoragePlugin::open_writers`]
    /// reaches `max_open_writers`, the writer with the smallest
    /// `last_used` is evicted to make room for the next open.
    last_used: SystemTime,
    /// Decrements `open_writers` on drop. Field name starts with
    /// `_` because it's never read directly — it exists purely for
    /// its Drop side-effect.
    _fd_guard: WriterFdGuard,
}

/// Per-PV serialization slot. Holds the cached writer (if any) and
/// the slot's state, whose tombstone keeps a concurrent `append` from
/// resurrecting a PV whose `delete_pv_data`/`rename_pv` is in flight.
///
/// Each slot is wrapped in its own `Mutex` so I/O for one PV cannot
/// stall I/O for any other. The outer `write_cache` map is locked
/// only while inserting/looking up/removing slots — never while
/// holding a filesystem syscall.
struct PvWriterSlot {
    writer: Option<CachedWriter>,
    state: SlotState,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SlotState {
    /// The map's slot for its PV: an append may open a writer in it.
    Open,
    /// Out of the map, set under the slot lock as it leaves: whoever
    /// locks it after takes the PV's slot anew, so no writer opens where
    /// no flush finds it, and no file is cut under a writer it misses.
    Retired,
    /// Set under the slot lock by `delete_pv_data`, `convert_pv_type`
    /// and `rename_pv`: every `append` for the PV bails, so it does not
    /// reappear from a racing late writer, until that caller retires it.
    Dead,
}

/// RAII cleanup for the tombstoned-slot pattern used by
/// `delete_pv_data` and `rename_pv`. Retires the tombstone on every
/// return path — including `?` short-circuits and panics — so a PV
/// cannot be left permanently undead because an intermediate
/// `tokio::fs::remove_file` errored. Without this guard the slot
/// stays in `write_cache` dead and every future append for this PV
/// name bails forever.
struct TombstoneCleanupGuard<'a> {
    plugin: &'a PlainPbStoragePlugin,
    pv: String,
}

impl<'a> Drop for TombstoneCleanupGuard<'a> {
    fn drop(&mut self) {
        self.plugin.lock_slot(&self.pv, |slot| {
            if slot.state == SlotState::Dead {
                self.plugin.retire(&self.pv, slot);
            }
        });
    }
}

/// Aggregated outcome of one `flush_dirty_writers` pass — used to
/// give the read-side and the write-side flush surfaces different
/// semantics over the same underlying iteration.
struct FlushOutcome {
    /// PVs whose buffered bytes were discarded: fsync errored, or
    /// the flush landed in a file that is gone. Their cached writers
    /// have been evicted (`into_parts`) and their entries removed
    /// from the map. Surfaced to the write_loop so it drops their
    /// `last_event` from the registry commit batch.
    failed: Vec<String>,
    /// PVs whose dirty bytes are still buffered: the slot was locked
    /// (an `append` or another flush is in flight), or the `write`
    /// behind the flush errored and the BufWriter kept what it did
    /// not take. Picked up on the next flush cycle. Surfaced to the
    /// write_loop alongside `failed` so the registry doesn't claim
    /// `last_event` for samples whose bytes are still in BufWriter
    /// memory — under-commit, never over-commit.
    deferred: Vec<String>,
}

/// Which step of [`PlainPbStoragePlugin::flush_and_maybe_sync`]
/// failed; see there for why the two are not the same loss.
enum FlushFailure {
    Write(std::io::Error),
    Sync(std::io::Error),
}

/// Wraps a `PbFileReader` and clamps emitted samples to `[start, end]`.
///
/// Java parity (e3b4471 + 88c7601): `binary_search_pb_file` returns
/// `None` when every sample in the file is older than `start`, leaving
/// the reader at the data section start. Without a lower-bound filter
/// the wrapper would leak the entire file's stale contents into the
/// retrieval merge. The upper bound covers files included by partition
/// name whose actual sample timestamps spill past `end`.
struct BoundedReader {
    inner: PbFileReader,
    start: SystemTime,
    end: SystemTime,
    done: bool,
}

impl BoundedReader {
    fn new(inner: PbFileReader, start: SystemTime, end: SystemTime) -> Self {
        Self {
            inner,
            start,
            end,
            done: false,
        }
    }
}

impl crate::storage::traits::EventStream for BoundedReader {
    fn description(&self) -> &crate::types::EventStreamDesc {
        self.inner.description()
    }

    fn next_event(&mut self) -> anyhow::Result<Option<crate::types::ArchiverSample>> {
        if self.done {
            return Ok(None);
        }
        loop {
            match self.inner.next_event()? {
                None => {
                    self.done = true;
                    return Ok(None);
                }
                // Below `start` or above `end`: drop and continue. PB
                // partition files are append-ordered but timestamps
                // within one file aren't strictly monotonic — clock
                // backsteps and late backfills exist — so a single
                // out-of-window sample must NOT terminate the stream
                // (Java's reader keeps consuming until EOF).
                Some(s) if s.timestamp < self.start => continue,
                Some(s) if s.timestamp > self.end => continue,
                Some(s) => return Ok(Some(s)),
            }
        }
    }
}

use crate::flags::NamedFlags;
use crate::retrieval::query::SingleSampleStream;

/// PlainPB storage plugin — binary-compatible with Java EPICS Archiver Appliance.
pub struct PlainPbStoragePlugin {
    plugin_name: String,
    root_folder: PathBuf,
    granularity: PartitionGranularity,
    /// One per-PV slot, each holding (at most) one `BufWriter` pointed
    /// at that PV's current partition file. The outer `Mutex<HashMap>`
    /// is held only briefly to look up / insert / remove a slot; all
    /// I/O happens under the per-slot mutex so a stuck syscall on one
    /// PV does NOT block any other PV's appends or flushes.
    write_cache: Mutex<HashMap<String, Arc<Mutex<PvWriterSlot>>>>,
    /// Directories known to exist. Avoids redundant create_dir_all syscalls.
    known_dirs: Mutex<HashSet<PathBuf>>,
    /// Shared fd permit pool. Cloning the [`FdBudget`] across
    /// multiple plugins ties them to the SAME counter and ceiling,
    /// so STS+MTS+LTS can enforce a single process-wide cap rather
    /// than each tier silently keeping its own 512-fd ceiling.
    fd_budget: FdBudget,
    /// PVs whose dirty bytes were evicted by the LRU path AND
    /// whose flush failed, so the bytes are LOST. Drained by the
    /// next `flush_dirty_writers` and merged into `failed` so
    /// write_loop drops these PVs from `ts_updates` instead of
    /// silently committing a stale timestamp.
    evicted_with_loss: Mutex<Vec<String>>,
    /// How many times each PV's writer lost bytes, never drained: a copy
    /// that compares it across its writes learns of a loss whoever's flush
    /// met it, without taking `evicted_with_loss` from its owner.
    loss_epochs: Mutex<HashMap<String, u64>>,
    /// When `true`, every dirty-writer flush also `sync_all`s the
    /// file to disk before reporting success, so a committed
    /// `last_event` can never outlive its bytes across a power loss.
    /// `false` (default) = page-cache durability only (Java parity).
    /// See [`crate::config::StorageConfig::fsync_on_flush`].
    fsync_on_flush: bool,
    /// Flags that gate reads from and ETL into this store.
    flags: Arc<NamedFlags>,
}

impl PlainPbStoragePlugin {
    pub fn new(name: &str, root_folder: PathBuf, granularity: PartitionGranularity) -> Self {
        Self::with_max_open_writers(name, root_folder, granularity, DEFAULT_MAX_OPEN_WRITERS)
    }

    /// Construct with an explicit cap on simultaneously-open writers.
    /// Equivalent to `with_fd_budget(name, root, granularity,
    /// FdBudget::new(max_open_writers))` — sites that want to
    /// SHARE the budget across multiple tiers should call
    /// `with_fd_budget` directly with a clone of the same `FdBudget`.
    pub fn with_max_open_writers(
        name: &str,
        root_folder: PathBuf,
        granularity: PartitionGranularity,
        max_open_writers: usize,
    ) -> Self {
        Self::with_fd_budget(
            name,
            root_folder,
            granularity,
            FdBudget::new(max_open_writers),
        )
    }

    /// Construct using a (possibly-shared) fd permit pool.
    ///
    /// Pass the SAME [`FdBudget`] (via `.clone()`) to multiple
    /// plugins to enforce a process-wide cap; pass a fresh
    /// `FdBudget::new(N)` per plugin for the legacy per-tier cap.
    pub fn with_fd_budget(
        name: &str,
        root_folder: PathBuf,
        granularity: PartitionGranularity,
        fd_budget: FdBudget,
    ) -> Self {
        Self {
            plugin_name: name.to_string(),
            root_folder,
            granularity,
            write_cache: Mutex::new(HashMap::new()),
            known_dirs: Mutex::new(HashSet::new()),
            fd_budget,
            evicted_with_loss: Mutex::new(Vec::new()),
            loss_epochs: Mutex::new(HashMap::new()),
            fsync_on_flush: false,
            flags: NamedFlags::process(),
        }
    }

    /// Enable/disable `sync_all` after every dirty-writer flush. Off by
    /// default (page-cache durability, Java parity); on trades write
    /// throughput for power-loss durability. Builder-style so it
    /// composes with any constructor:
    /// `PlainPbStoragePlugin::with_fd_budget(..).with_fsync_on_flush(true)`.
    pub fn with_fsync_on_flush(mut self, on: bool) -> Self {
        self.fsync_on_flush = on;
        self
    }

    /// Read `flags` instead of [`NamedFlags::process`].
    pub fn with_named_flags(mut self, flags: Arc<NamedFlags>) -> Self {
        self.flags = flags;
        self
    }

    /// The flags that gate reads from and ETL into this store.
    pub fn named_flags(&self) -> &NamedFlags {
        &self.flags
    }

    /// Flush a dirty cached writer, then `sync_all` it to disk when
    /// `fsync_on_flush` is set. The two steps fail differently, which
    /// is why the error says which one did: after a failed `write`
    /// the `BufWriter` still holds every byte the kernel did not
    /// take, so the writer can retry; after a failed `sync_all` the
    /// bytes sit in the page cache with their error already reported,
    /// which the kernel then drops, so they are lost. No-op fsync
    /// (and zero syscall) when the flag is off.
    fn flush_and_maybe_sync(&self, cached: &mut CachedWriter) -> Result<(), FlushFailure> {
        cached.writer.flush().map_err(FlushFailure::Write)?;
        if self.fsync_on_flush {
            cached
                .writer
                .get_ref()
                .sync_all()
                .map_err(FlushFailure::Sync)?;
        }
        Ok(())
    }

    /// Snapshot of the current open-writer count for the budget
    /// this plugin draws from. When the budget is shared across
    /// tiers, this reflects the GLOBAL count, not just this tier's
    /// share. Lock-free; instantaneous, can drift.
    pub fn open_writer_count(&self) -> usize {
        self.fd_budget.count()
    }

    /// Build the file path for a PV at a given timestamp.
    /// Format: {root}/{pv_key}:{partition_name}.pb, pv_key as in
    /// [`pv_name_to_key`].
    pub fn file_path_for(&self, pv: &str, ts: SystemTime) -> PathBuf {
        let pv_key = pv_name_to_key(pv);
        let partition_name = crate::storage::partition::partition_name(ts, self.granularity);
        let filename = format!("{pv_key}:{partition_name}.pb");
        self.root_folder.join(filename)
    }

    /// List all PB files for a PV in a time range.
    fn list_files_for_range(&self, pv: &str, start: SystemTime, end: SystemTime) -> Vec<PathBuf> {
        let partitions =
            crate::storage::partition::partitions_in_range(start, end, self.granularity);
        let pv_key = pv_name_to_key(pv);
        partitions
            .into_iter()
            .map(|pname| {
                let filename = format!("{pv_key}:{pname}.pb");
                self.root_folder.join(filename)
            })
            .filter(|p| p.exists())
            .collect()
    }

    pub fn root_folder(&self) -> &Path {
        &self.root_folder
    }

    /// Flush every dirty cached writer (across all PVs) that we
    /// can lock without blocking. Per-slot `try_lock` keeps a
    /// stuck PV from blocking the flush of every other PV — those
    /// are reported in `deferred` and retried next cycle.
    ///
    /// A failed `write` keeps the writer: the `BufWriter` retains
    /// the bytes, so the PV is reported in `deferred` like a busy
    /// slot and retried next cycle. A failed fsync, or a flush that
    /// landed in a deleted file, evicts the writer (buffered bytes
    /// dropped via `into_parts`) and is recorded BOTH in the returned
    /// `failed` list (for the immediate caller) AND in
    /// `evicted_with_loss` (so the next ingest-side flush_owner
    /// pass can pick them up even if the immediate caller was the
    /// read-side `flush_writes`). Without the second record, a
    /// retrieval-triggered flush could swallow a failure before
    /// the global flush owner ever sees it.
    ///
    /// **Does not drain `evicted_with_loss`.** That drain belongs
    /// exclusively to `take_loss_markers`, which the global flush
    /// owner calls on its success path — so the owner is the single
    /// consumer of loss markers. Read-side callers (retrieval, ETL)
    /// must NOT consume the queue or owner-side ts_updates would
    /// silently advance past PVs whose bytes never reached disk.
    fn flush_dirty_writers(&self) -> FlushOutcome {
        // Snapshot slot Arcs under a brief outer lock so we never
        // hold the outer cache mutex while attempting an inner-slot
        // lock — that would deadlock with an `append` that holds
        // its slot lock and is waiting on the outer lock to record
        // a partition rollover.
        let snapshot: Vec<(String, Arc<Mutex<PvWriterSlot>>)> = {
            let cache = self.write_cache.lock().unwrap_or_else(|e| e.into_inner());
            cache.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
        };
        self.flush_slots(snapshot)
    }

    /// Flush one PV's cached writer, if it has one. The read paths use
    /// it so a reader of one PV sees that PV's buffered bytes without
    /// paying for every other writer's flush: the write pool's
    /// ordering-gate seed reads each PV's tail once as the PVs
    /// connect after a restart.
    fn flush_pv_writer(&self, pv: &str) -> FlushOutcome {
        let slot = {
            let cache = self.write_cache.lock().unwrap_or_else(|e| e.into_inner());
            cache.get(pv).map(|slot| (pv.to_string(), slot.clone()))
        };
        self.flush_slots(slot.into_iter().collect())
    }

    /// Read-side flush of one PV (`get_data` and the last-event reads):
    /// only real I/O errors surface. A deferred writer (an `append`
    /// holds the slot) is not a failure — its bytes reach disk on the
    /// next cycle and the reader sees everything already flushed. Loss
    /// markers are not drained here; see `flush_writes`.
    pub fn flush_pv_for_read(&self, pv: &str) -> anyhow::Result<()> {
        let outcome = self.flush_pv_writer(pv);
        if !outcome.failed.is_empty() {
            anyhow::bail!("writer flush failed for pv={pv}");
        }
        Ok(())
    }

    /// The flush step behind `flush_dirty_writers` and
    /// `flush_pv_writer`; see the former for the contract.
    fn flush_slots(&self, snapshot: Vec<(String, Arc<Mutex<PvWriterSlot>>)>) -> FlushOutcome {
        let mut failed = Vec::new();
        let mut deferred = Vec::new();

        for (pv, slot_arc) in snapshot {
            let mut slot_guard = match slot_arc.try_lock() {
                Ok(g) => g,
                Err(std::sync::TryLockError::WouldBlock) => {
                    deferred.push(pv);
                    continue;
                }
                Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
            };
            let Some(cached) = slot_guard.writer.as_mut() else {
                continue;
            };
            if !cached.dirty {
                continue;
            }
            match self.flush_and_maybe_sync(cached) {
                Ok(()) => {
                    // Principle 4 (flush truth): flush succeeded
                    // at the syscall level, but if the underlying
                    // file is gone (ETL deleted it; an `rm -f` ran;
                    // an NFS race), the bytes went into the page
                    // cache for an unlinked inode — not reader-
                    // visible. Treat as loss to keep the registry's
                    // `last_event` honest.
                    if !cached.path.exists() {
                        tracing::warn!(
                            pv,
                            path = ?cached.path,
                            "Flush succeeded but file is gone; bytes are not \
                             reader-visible — surfacing PV to loss queue"
                        );
                        metrics::counter!(
                            "archiver_pb_flush_failures_total",
                            "tier" => self.plugin_name.clone(),
                        )
                        .increment(1);
                        if let Some(removed) = slot_guard.writer.take() {
                            let (_file, _buffered) = removed.writer.into_parts();
                        }
                        self.record_dirty_loss(&pv);
                        self.retire(&pv, &mut slot_guard);
                        failed.push(pv);
                    } else {
                        cached.dirty = false;
                    }
                }
                Err(FlushFailure::Write(e)) => {
                    // Nothing is lost yet: the BufWriter holds every
                    // byte the failed `write` did not take. Keep the
                    // writer and its dirty bit; the pending registry
                    // timestamps stay uncommitted until a later cycle
                    // gets the bytes out.
                    tracing::warn!(
                        pv,
                        path = ?cached.path,
                        "Failed to write out cached writer; bytes stay buffered for retry: {e}"
                    );
                    metrics::counter!(
                        "archiver_pb_flush_failures_total",
                        "tier" => self.plugin_name.clone(),
                    )
                    .increment(1);
                    deferred.push(pv);
                }
                Err(FlushFailure::Sync(e)) => {
                    tracing::warn!(pv, path = ?cached.path, "Failed to fsync cached writer: {e}");
                    metrics::counter!(
                        "archiver_pb_flush_failures_total",
                        "tier" => self.plugin_name.clone(),
                    )
                    .increment(1);
                    if let Some(removed) = slot_guard.writer.take() {
                        let (_file, _buffered) = removed.writer.into_parts();
                    }
                    // Persist the loss so the next flush_ingest_writes
                    // surfaces it to the global owner — even if THIS
                    // call was triggered by retrieval/ETL, the owner
                    // must still learn that PV's bytes were lost so
                    // it doesn't commit a stale `last_event`.
                    self.record_dirty_loss(&pv);
                    self.retire(&pv, &mut slot_guard);
                    failed.push(pv);
                }
            }
        }

        FlushOutcome { failed, deferred }
    }

    /// Push `pv` onto the persistent loss queue so the next
    /// `flush_ingest_writes` call surfaces it to the global flush
    /// owner. Idempotent at the caller site — duplicate entries
    /// are harmless because the owner's `ts_updates.remove` is
    /// idempotent.
    fn record_dirty_loss(&self, pv: &str) {
        let mut ev = self
            .evicted_with_loss
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        ev.push(pv.to_string());
        let mut epochs = self.loss_epochs.lock().unwrap_or_else(|e| e.into_inner());
        *epochs.entry(pv.to_string()).or_default() += 1;
    }

    /// How many times `pv`'s writer has lost bytes; see `loss_epochs`.
    pub fn loss_epoch(&self, pv: &str) -> u64 {
        let epochs = self.loss_epochs.lock().unwrap_or_else(|e| e.into_inner());
        epochs.get(pv).copied().unwrap_or(0)
    }

    /// Test-only: write a ScalarDouble partition file of `samples` at
    /// `path`, wherever the key mapping would put it.
    #[cfg(test)]
    pub(crate) fn write_partition_for_test(path: &Path, pv: &str, samples: &[ArchiverSample]) {
        let dbr = ArchDbType::ScalarDouble;
        let (year, _, _) = samples[0].decompose_timestamp().unwrap();
        let header = writer::build_payload_info(pv, dbr, year, None, &[]);
        let mut bytes = codec::escape(&header.encode_to_vec());
        bytes.push(codec::NEWLINE);
        for sample in samples {
            bytes.extend(codec::escape(&writer::encode_sample(dbr, sample).unwrap()));
            bytes.push(codec::NEWLINE);
        }
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }

    /// Test-only accessor to seed a loss marker without staging a real
    /// flush failure. Used by the `TieredStorage` drain test to verify
    /// every tier's queue is drained. Compiled out of release builds.
    #[cfg(test)]
    pub(crate) fn push_loss_marker_for_test(&self, pv: &str) {
        self.record_dirty_loss(pv);
    }

    /// Helper used by every code path that drops a dirty writer
    /// outside the regular flush iteration (partition rollover,
    /// ghost-file reopen, evict_writer_for_path, write_cached
    /// write-error path, LRU eviction). Tries to flush; on flush
    /// failure pushes the PV to `evicted_with_loss`. Returns
    /// `Ok(())` when the bytes are reader-visible on disk,
    /// `Err(io::Error)` when the bytes were lost.
    ///
    /// **Always uses `into_parts` to drop the BufWriter**, on
    /// every path. Without this, the loss branch's `Err` return
    /// would leave `cached.writer` to be dropped normally —
    /// `BufWriter::drop` would re-issue the failing flush syscall
    /// behind our back, possibly writing a partial frame to disk
    /// after we've already classified the bytes as lost. The
    /// remaining fields (path, last_used, _fd_guard) drop at
    /// scope exit; `_fd_guard` releases the fd permit.
    ///
    /// Also checks `path.exists()` after a successful flush —
    /// flushing to a deleted inode returns Ok at the syscall
    /// level but the bytes are not reader-visible (principle 4:
    /// flush success must mean reader-visible).
    fn drop_dirty_writer(&self, pv: &str, cached: CachedWriter) -> std::io::Result<()> {
        let CachedWriter {
            path,
            mut writer,
            dbr_type: _,
            dirty,
            last_used: _,
            _fd_guard,
        } = cached;
        let flush_res = if dirty {
            // Flush to page cache, then sync_all to disk when enabled.
            // A rolled-over / evicted partition's tail must be as
            // durable as the flush cycle's: its sample timestamps can
            // already be committed to the registry, so leaving the
            // bytes page-cache-only would let `last_event` outlive
            // them across a power loss.
            match writer.flush() {
                Ok(()) if self.fsync_on_flush => writer.get_ref().sync_all(),
                other => other,
            }
        } else {
            Ok(())
        };
        // Discard the BufWriter without invoking its Drop — keeps
        // a failed flush from re-firing as a drop-time auto-flush.
        let (_file, _buffered) = writer.into_parts();
        // _fd_guard drops at end of this function, releasing the
        // fd permit.

        match flush_res {
            Ok(()) => {
                if dirty && !path.exists() {
                    // Flushed to a deleted inode. Bytes went into
                    // the OS page cache for an unlinked file —
                    // not reader-visible. Treat as loss.
                    tracing::warn!(
                        pv,
                        ?path,
                        "Dirty-writer flush succeeded but file is gone; \
                         bytes are not reader-visible — surfacing PV to loss queue"
                    );
                    metrics::counter!(
                        "archiver_pb_dirty_drop_loss_total",
                        "tier" => self.plugin_name.clone(),
                    )
                    .increment(1);
                    self.record_dirty_loss(pv);
                    Err(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        "flushed to deleted inode",
                    ))
                } else {
                    Ok(())
                }
            }
            Err(e) => {
                tracing::warn!(
                    pv,
                    ?path,
                    "Dirty-writer drop flush failed; dirty bytes lost — \
                     surfacing PV to loss queue: {e}"
                );
                metrics::counter!(
                    "archiver_pb_dirty_drop_loss_total",
                    "tier" => self.plugin_name.clone(),
                )
                .increment(1);
                self.record_dirty_loss(pv);
                Err(e)
            }
        }
    }

    /// Variant of [`drop_dirty_writer`] for paths where the
    /// underlying file is GONE (ghost-file disappearance,
    /// `evict_writer_for_path` after `remove_file`). Skips the
    /// flush attempt — flushing to a deleted inode either fails
    /// or vanishes silently — and unconditionally records loss
    /// for any dirty bytes.
    fn drop_writer_file_gone(&self, pv: &str, cached: CachedWriter) {
        if cached.dirty {
            tracing::warn!(
                pv,
                path = ?cached.path,
                "Dirty bytes lost — file disappeared while writer was \
                 still buffering; surfacing PV to loss queue"
            );
            metrics::counter!(
                "archiver_pb_dirty_drop_loss_total",
                "tier" => self.plugin_name.clone(),
            )
            .increment(1);
            self.record_dirty_loss(pv);
        }
        // Drop the CachedWriter explicitly: into_parts avoids
        // BufWriter's drop-time auto-flush so we don't try to
        // write to a deleted file.
        let (_file, _buffered) = cached.writer.into_parts();
    }

    /// Drop `pv`'s cached BufWriter if it targets `path`. Call this after
    /// `remove_file` on a `.pb` file the engine may have open — without
    /// it, subsequent `append_event` writes go to the deleted-but-still-
    /// open inode (a "ghost" file invisible to readers because
    /// `list_files_for_range` walks the directory). Safe no-op when
    /// nothing matches. Returns true if a writer was evicted.
    ///
    /// The caller names the PV: a path does not determine its PV (the
    /// key mapping folds `:` and `-` alike), and the writer slots are
    /// keyed by PV name.
    ///
    /// Sync method, blocking on the target slot's mutex — the
    /// ETL caller wraps it in `tokio::task::spawn_blocking` so
    /// the runtime worker isn't held during the wait.
    pub fn evict_writer_for_path(&self, pv: &str, path: &Path) -> bool {
        self.lock_slot(pv, |slot| {
            if !slot.writer.as_ref().is_some_and(|cw| cw.path == path) {
                return false;
            }
            let Some(cached) = slot.writer.take() else {
                return false;
            };
            self.drop_writer_file_gone(pv, cached);
            self.retire(pv, slot);
            true
        })
    }

    /// Unlink a `.pb` file, treating an already-absent file as success
    /// (another mover/recovery pass, or a manual `rm`, got there first).
    ///
    /// A real removal ALWAYS fsyncs the parent directory BEFORE returning, so
    /// the unlink is durable. This is EXCLUSIVELY the ETL-commit source-delete
    /// primitive (production callers all reach it via `remove_moved_partition`
    /// / `remove_moved_partition_if_len`; operator whole-PV erase does not use
    /// it), so its durability is part of the ETL IDEMPOTENCY chain, not the
    /// loss-tolerant DATA policy `fsync_on_flush` governs — hence the fsync is
    /// unconditional, matching the checkpoint sidecar primitives.
    ///
    /// The ETL commit removes the source partition BEFORE the guarding dest
    /// checkpoint, and the checkpoint removal
    /// ([`remove_etl_sidecar`](Self::remove_etl_sidecar)) is ALSO unconditionally
    /// dir-fsync'd. Were this unlink left best-effort while the checkpoint
    /// removal is durable, a power loss on INDEPENDENT source/dest filesystems
    /// (the tiered-storage norm) could make the checkpoint's durable removal
    /// outlive the source's best-effort unlink, resurrecting the source with no
    /// guarding checkpoint; the next cycle then reads no checkpoint and blind
    /// re-copies it into the dest — a silent duplicate. Making BOTH unlinks
    /// unconditionally durable orders "source durably gone" BEFORE "checkpoint
    /// durably gone" on EVERY config, so a crash can only ever leave the safe
    /// pair (checkpoint present, source gone → a reaped/committed orphan), never
    /// the duplicating pair (source present, checkpoint gone).
    fn unlink_idempotent(&self, path: &Path) -> std::io::Result<bool> {
        match std::fs::remove_file(path) {
            Ok(()) => {
                if let Some(parent) = path.parent() {
                    Self::sync_dir(parent)?;
                }
                Ok(true)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
            Err(e) => Err(e),
        }
    }

    /// Delete a partition file that ETL has finished copying to another
    /// tier, **under the per-PV slot lock**. This is the only sanctioned
    /// way for ETL to unlink a source-tier `.pb` file; it replaces the
    /// old "remove_file then evict_writer_for_path" ordering whose gap
    /// let an append land in the just-deleted inode.
    ///
    /// Returns:
    /// - `Ok(true)`  — the file is gone (deleted now, or already
    ///   absent). If a CLEAN writer was still cached on this exact path
    ///   its bytes are already on disk, so it is dropped first (via
    ///   `into_parts`, no drop-time auto-flush) and the next append for
    ///   the PV opens a fresh file instead of writing into the unlinked
    ///   inode.
    /// - `Ok(false)` — a DIRTY writer is open on this path: it holds
    ///   buffered bytes that were NOT part of the copy. The file is left
    ///   intact so those bytes can never be lost. This means a still-live
    ///   partition reached the mover — periodic ETL selection must exclude
    ///   the live partition, and `consolidate_pv` must pause the PV first.
    /// - `Err(e)` — the unlink syscall itself failed.
    ///
    /// Holding the slot lock across the liveness check and the unlink is
    /// what closes the orphaned-inode race: a concurrent `append` for
    /// this PV serializes on the same mutex, so it cannot open a writer
    /// on `path` between the check and the delete. Once the file is gone
    /// and the lock released, the next append computes a newer partition
    /// path (timestamps move forward) and never targets the removed file.
    ///
    /// Sync (blocking slot lock + unlink). ETL wraps it in
    /// `spawn_blocking` so a runtime worker isn't held during the wait.
    pub fn remove_moved_partition(&self, pv: &str, path: &Path) -> std::io::Result<bool> {
        self.lock_slot(pv, |slot| {
            if let Some(cached) = slot.writer.as_ref()
                && cached.path == path
            {
                if cached.dirty {
                    // Live partition with un-copied buffered bytes — never
                    // delete it; the caller's selection should have excluded
                    // it (or consolidate should have paused the PV).
                    return Ok(false);
                }
                // Clean writer on this exact path: its bytes are already
                // durable on disk. Drop it before the unlink so the fd is
                // closed and BufWriter's drop-time auto-flush can't re-fire
                // into the soon-to-be-unlinked inode.
                if let Some(taken) = slot.writer.take() {
                    let (_file, _buffered) = taken.writer.into_parts();
                }
            }

            // Unlink while STILL holding the slot lock: a concurrent append
            // for this PV is blocked on this mutex and cannot open a writer
            // on `path` between the liveness check above and this unlink.
            // Leaving an empty slot (writer == None) in the cache is
            // harmless — flush_dirty_writers skips it and the next append
            // reuses it.
            self.unlink_idempotent(path)
        })
    }

    /// Slot-locked delete of a moved source partition that additionally
    /// refuses to unlink when the on-disk file has changed length since the
    /// copy read it. This closes the copy→delete TOCTOU: a concurrent
    /// backfill can append (and flush) a late sample into an *old* partition
    /// while ETL is moving it — growing the source with bytes the mover never
    /// copied to the coarser tier. Deleting then would silently lose them.
    ///
    /// `expected_len` is the source length the caller consumed into the dest.
    /// Returns:
    /// - `Ok(true)`  — removed (durably copied, and byte-for-byte unchanged),
    ///   or already absent (idempotent).
    /// - `Ok(false)` — KEPT: a live/dirty cached writer holds un-copied bytes,
    ///   OR the on-disk length differs from `expected_len` (a concurrent
    ///   append grew it, or an unexpected shrink). The caller leaves its dest
    ///   checkpoint in place and re-copies the current source next cycle.
    ///
    /// The length check runs UNDER the per-PV slot lock, so no append can grow
    /// `path` between the check and the unlink — the delete is atomic with the
    /// "unchanged" proof. Mirrors [`remove_moved_partition`]'s slot discipline.
    pub fn remove_moved_partition_if_len(
        &self,
        pv: &str,
        path: &Path,
        expected_len: u64,
    ) -> std::io::Result<bool> {
        self.lock_slot(pv, |slot| {
            if let Some(cached) = slot.writer.as_ref()
                && cached.path == path
                && cached.dirty
            {
                // Live partition with un-copied buffered bytes — never delete it;
                // it will grow past `expected_len` once flushed. Keep + retry.
                return Ok(false);
            }

            // Length gate under the slot lock. NotFound → already gone (success).
            // A mismatch means a prior flush grew (or something shrank) the file
            // beyond what the caller copied — keep it and re-copy next cycle.
            match std::fs::metadata(path) {
                Ok(m) if m.len() != expected_len => return Ok(false),
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(true),
                Err(e) => return Err(e),
            }

            // Length matches and no dirty writer: drop any clean writer on this
            // exact path (close its fd via `into_parts` so BufWriter's drop-time
            // flush can't re-fire into the soon-to-be-unlinked inode), then unlink
            // while still holding the slot lock.
            if slot.writer.as_ref().is_some_and(|cw| cw.path == path)
                && let Some(taken) = slot.writer.take()
            {
                let (_file, _buffered) = taken.writer.into_parts();
            }
            self.unlink_idempotent(path)
        })
    }

    /// Roll a destination partition file back to a known-good byte
    /// length, discarding any cached writer on it WITHOUT recording loss,
    /// then truncate and (under `fsync_on_flush`) make the new length
    /// durable.
    ///
    /// This is the ETL idempotency primitive: when a failed mid-copy
    /// append left a partial tail on `path`, the mover truncates back to
    /// the length recorded in its checkpoint before re-appending, so a
    /// retry yields exactly one copy of each sample. The discarded buffer
    /// is that failed append (or clean bytes already on disk), never
    /// archive loss — so, unlike [`evict_writer_for_path`], this must NOT
    /// record a dirty-loss marker or bump `archiver_pb_dirty_drop_loss_total`.
    ///
    /// The per-PV slot lock is held across the discard AND the `set_len`,
    /// so a concurrent `append_event` for this PV cannot open a writer on
    /// `path` in between. No parent-dir fsync: changing a file's length
    /// adds or removes no directory entry.
    ///
    /// Idempotent: an absent file with `len == 0` is already at the target.
    ///
    /// Sync (blocking slot lock + truncate/fsync); ETL wraps it in
    /// `spawn_blocking` so a runtime worker isn't held during the wait.
    pub fn truncate_partition(&self, pv: &str, path: &Path, len: u64) -> std::io::Result<()> {
        // Hold the per-PV slot lock across the discard + truncate so no
        // concurrent append can open a writer on `path` between the two.
        self.lock_slot(pv, |slot| {
            if slot.writer.as_ref().is_some_and(|cw| cw.path == path)
                && let Some(cached) = slot.writer.take()
            {
                // Discard the buffer WITHOUT recording loss: these bytes are a
                // failed ETL append being truncated away, not archive loss.
                // `into_parts` so `BufWriter::drop` can't re-issue a flush into
                // the file we're about to truncate.
                let (_file, _buffered) = cached.writer.into_parts();
            }

            match std::fs::OpenOptions::new().write(true).open(path) {
                Ok(file) => {
                    file.set_len(len)?;
                    if self.fsync_on_flush {
                        file.sync_all()?;
                    }
                }
                // Absent file already at length 0 — nothing to truncate.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound && len == 0 => {}
                Err(e) => return Err(e),
            }
            Ok(())
        })
    }

    /// Durably persist an ETL dest partition's copied bytes AND its directory
    /// entry, UNCONDITIONALLY (independent of `fsync_on_flush`).
    ///
    /// The ETL copy calls this after appending a source partition into the
    /// aggregating dest `path`, and BEFORE it transitions the checkpoint to
    /// `Committed` and deletes the (already-durable) source. The copied samples
    /// are already-archived history being RELOCATED, not loss-tolerant fresh
    /// ingest: once the durable source original is deleted there is no copy to
    /// recover from, so the aggregated copy MUST be durable in `path` first.
    /// Gating this on `fsync_on_flush` (as the ordinary flush path is) would, on
    /// the default config, leave a window where a power loss after the
    /// now-unconditionally-durable source delete permanently loses the copy —
    /// silent corruption of archived history (finding #9). Same decoupling
    /// rationale as the checkpoint sidecar and source-unlink primitives: this is
    /// the ETL no-loss/idempotency chain, not the loss-tolerant data policy.
    ///
    /// Flushes any cached writer on `path` under the per-PV slot lock (so its
    /// buffered tail reaches the file before the `sync_all`, and no concurrent
    /// append interleaves), then fsyncs the file and its parent directory. The
    /// parent-dir fsync makes a brand-new `path`'s own entry durable too.
    ///
    /// Fails when `pv`'s writer lost bytes since [`Self::loss_epoch`] read
    /// `since`, before the caller's first write: another flush of that
    /// writer may have met the write-back error, which a later fsync on a
    /// new descriptor no longer reports.
    pub fn sync_partition_durable(&self, pv: &str, path: &Path, since: u64) -> std::io::Result<()> {
        self.sync_partition(pv, path)?;
        let now = self.loss_epoch(pv);
        if now != since {
            return Err(std::io::Error::other(format!(
                "{pv}'s writer lost bytes while they were written to {path:?}"
            )));
        }
        Ok(())
    }

    fn sync_partition(&self, pv: &str, path: &Path) -> std::io::Result<()> {
        // If a writer is cached on this exact path, flush its buffer to the
        // file and fsync it under the slot lock.
        let synced = self.lock_slot(pv, |slot| -> std::io::Result<bool> {
            let Some(cached) = slot.writer.as_mut().filter(|cw| cw.path == path) else {
                return Ok(false);
            };
            cached.writer.flush()?;
            cached.writer.get_ref().sync_all()?;
            cached.dirty = false;
            if let Some(parent) = path.parent() {
                Self::sync_dir(parent)?;
            }
            Ok(true)
        })?;
        if synced {
            return Ok(());
        }
        // No cached writer on `path` (already evicted/flushed): the bytes
        // are on disk — fsync the file and its dir.
        match std::fs::File::open(path) {
            Ok(f) => {
                f.sync_all()?;
                if let Some(parent) = path.parent() {
                    Self::sync_dir(parent)?;
                }
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Durably create an ETL sidecar file (the `.etl_ckpt` checkpoint) with
    /// `contents`. Uses `create_new` (O_EXCL)
    /// so an existing sidecar is never silently overwritten — the caller
    /// decides whether an `AlreadyExists` is a real error. ALWAYS fsyncs the
    /// file then its parent directory so both the bytes AND the directory
    /// entry are durable before returning; the ETL commit ordering relies on a
    /// created sidecar being crash-visible before the first append byte.
    ///
    /// The fsync is DELIBERATELY unconditional — NOT gated on `fsync_on_flush`.
    /// `fsync_on_flush` governs DATA durability, where losing recent samples on
    /// power loss is the accepted default tradeoff. The checkpoint governs
    /// IDEMPOTENCY: if it is only page-cache-resident, a power loss that keeps
    /// D's appended bytes but drops the checkpoint lets the next cycle re-copy
    /// the source over samples already in D — a DURABLE DUPLICATE in the
    /// aggregated dest (finding #9). Duplication corrupts already-archived
    /// history and must not be coupled to the loss-tolerant data policy.
    pub fn create_etl_sidecar(&self, path: &Path, contents: &[u8]) -> std::io::Result<()> {
        // The sidecar shares its directory with the partition file it guards.
        // For a brand-new dest partition that directory may not exist yet (it is
        // normally created by the first append), but the checkpoint must be
        // created BEFORE any append — so create the directory chain here, and
        // DURABLY (fsync each level), UNCONDITIONALLY: this is the first op to
        // create the dest-partition directory, and the checkpoint + D that share
        // it must be crash-reachable before the source is deleted. A plain
        // (page-cache-only) `create_dir_all` under the default config could let
        // the directory's own entry vanish on a power loss after the durable
        // source delete, taking D and the checkpoint with it — a loss no source
        // remains to re-copy from. Same no-loss-chain rationale as the
        // unconditional sidecar/data fsyncs; not gated on `fsync_on_flush`.
        if let Some(parent) = path.parent() {
            // `create_dir_all_synced` builds only the levels UNDER `root_folder`
            // (it assumes root itself already exists — production creates it at
            // startup). Create the full chain first so a fresh tree still works,
            // then re-walk it durably: `create_dir_all_synced` fsyncs each
            // level's entry (the redundant per-level create is tolerated as
            // `AlreadyExists`), making the directory chain crash-reachable.
            std::fs::create_dir_all(parent)?;
            self.create_dir_all_synced(parent)?;
        }
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)?;
        f.write_all(contents)?;
        f.sync_all()?;
        if let Some(parent) = path.parent() {
            Self::sync_dir(parent)?;
        }
        Ok(())
    }

    /// Durably remove an ETL sidecar file. An already-absent file is
    /// success (idempotent recovery). ALWAYS fsyncs the parent directory so
    /// the removal is durable before returning — the checkpoint removal is the
    /// ETL commit's final step, and it MUST be ordered AFTER the durable source
    /// unlink (see [`unlink_idempotent`](Self::unlink_idempotent)). Unconditional
    /// for the same reason as [`create_etl_sidecar`](Self::create_etl_sidecar):
    /// checkpoint durability enforces IDEMPOTENCY, not the loss-tolerant DATA
    /// policy `fsync_on_flush` governs.
    pub fn remove_etl_sidecar(&self, path: &Path) -> std::io::Result<()> {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        if let Some(parent) = path.parent() {
            Self::sync_dir(parent)?;
        }
        Ok(())
    }

    /// Durably OVERWRITE an existing ETL sidecar in place, ATOMICALLY. Unlike
    /// [`create_etl_sidecar`](Self::create_etl_sidecar) (O_EXCL, refuses an
    /// existing file), this replaces the current contents via write-temp +
    /// rename, so a crash mid-write leaves EITHER the old contents or the new
    /// — never a torn or vanished file. Used for the checkpoint's
    /// `copying → committed` state transition, which MUST be crash-atomic: a
    /// partially-written or missing checkpoint at that instant would let a
    /// retry re-copy an already-committed tail (a duplicate). ALWAYS fsyncs the
    /// temp file before the rename and the parent directory after, so the
    /// replacement is durable before returning — unconditional for the same
    /// reason as [`create_etl_sidecar`](Self::create_etl_sidecar): the
    /// `copying → committed` transition is an IDEMPOTENCY guard, not
    /// loss-tolerant data, so its durability must not depend on `fsync_on_flush`.
    pub fn overwrite_etl_sidecar(&self, path: &Path, contents: &[u8]) -> std::io::Result<()> {
        self.ensure_parent_dir(path)
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let mut tmp = path.as_os_str().to_os_string();
        tmp.push(".tmp");
        let tmp = PathBuf::from(tmp);
        {
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp)?;
            f.write_all(contents)?;
            f.sync_all()?;
        }
        // Atomic on POSIX: the rename replaces `path` in a single step, so a
        // reader/recovery sees exactly one of the two versions.
        std::fs::rename(&tmp, path)?;
        if let Some(parent) = path.parent() {
            Self::sync_dir(parent)?;
        }
        Ok(())
    }

    /// Ensure a parent directory exists, using a cached set to skip repeated syscalls.
    /// Drop `path`'s parent from the `known_dirs` cache. The cache is
    /// positive-only (a directory once created is assumed to persist);
    /// this is its single invalidation point, used when an open reports
    /// NotFound for a path whose parent the cache still claims.
    fn forget_parent_dir(&self, path: &Path) {
        if let Some(parent) = path.parent() {
            let mut dirs = self.known_dirs.lock().unwrap_or_else(|e| e.into_inner());
            dirs.remove(parent);
        }
    }

    fn ensure_parent_dir(&self, path: &Path) -> anyhow::Result<()> {
        if let Some(parent) = path.parent() {
            let needs_create = {
                // Recover from poison: known_dirs mutations are
                // single-statement HashSet inserts, so a panicking
                // thread can't leave half-modified state. Better to
                // proceed than fail every future write_cached call.
                let dirs = self.known_dirs.lock().unwrap_or_else(|e| e.into_inner());
                !dirs.contains(parent)
            };
            if needs_create {
                if self.fsync_on_flush {
                    // Durability: fsync every level of the new directory
                    // chain so the entries survive a power loss. Without
                    // this, a first-ever sample for a new PV prefix
                    // could be committed to the registry while the
                    // directory chain that makes its file reachable is
                    // still only in the page cache.
                    self.create_dir_all_synced(parent)?;
                } else {
                    std::fs::create_dir_all(parent)?;
                }
                let mut dirs = self.known_dirs.lock().unwrap_or_else(|e| e.into_inner());
                dirs.insert(parent.to_path_buf());
            }
        }
        Ok(())
    }

    /// fsync a directory so entries added to / removed from it become
    /// durable. Opening a directory read-only and calling `sync_all`
    /// is the POSIX way to flush directory metadata (Linux and macOS
    /// both allow fsync on a directory fd). The transient fd is opened
    /// and dropped immediately, outside the writer [`FdBudget`].
    fn sync_dir(dir: &Path) -> std::io::Result<()> {
        std::fs::File::open(dir)?.sync_all()
    }

    /// Like `create_dir_all`, but fsyncs each level of the chain so the
    /// new directory entries survive a power loss. Used only when
    /// `fsync_on_flush` is set.
    ///
    /// Durability is NOT inferred from `exists()`. This runs UNLOCKED on
    /// a plugin `Arc` shared across all shard write tasks, so a
    /// concurrent creator can make a directory visible (`exists()` ==
    /// true) *before* it has fsync'd that directory's entry into its
    /// parent. If a rider short-circuited on `exists()` it could return,
    /// append, and let the flush owner commit `last_event` while an
    /// ancestor entry is still page-cache-only — a power loss then makes
    /// the committed bytes unreachable (over-commit). A failed sync that
    /// is retried has the same trap: the level now `exists()`, so the
    /// re-sync would be skipped.
    ///
    /// So every level's parent is fsync'd UNCONDITIONALLY, whether or
    /// not the level pre-existed: each caller makes the whole chain
    /// durable itself, with no dependency on another thread's progress.
    /// `known_dirs` is populated by the caller only after this returns
    /// `Ok`, so membership there truly means "chain is durable" and the
    /// fast-path skip is safe. Bounded at `root_folder` (created at
    /// startup, assumed durable); levels above it are never touched.
    /// Concurrency-safe: an `AlreadyExists` from a racing creator is
    /// tolerated and that level's parent is still synced.
    fn create_dir_all_synced(&self, dir: &Path) -> std::io::Result<()> {
        let root = self.root_folder.as_path();
        // Collect the levels strictly under `root`, deepest first,
        // stopping AT `root` (never descend below/above it).
        let mut levels: Vec<&Path> = Vec::new();
        let mut cur = dir;
        while cur != root {
            levels.push(cur);
            match cur.parent() {
                Some(p) => cur = p,
                // `dir` isn't under `root` (never happens for paths from
                // `file_path_for`); stop rather than walk to fs root.
                None => break,
            }
        }
        // Shallowest-first: create each level if missing, then fsync its
        // parent unconditionally so the level's entry is durable.
        for level in levels.iter().rev() {
            match std::fs::create_dir(level) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e),
            }
            if let Some(parent) = level.parent() {
                Self::sync_dir(parent)?;
            }
        }
        Ok(())
    }

    /// Look up the slot Arc for `pv`, creating an empty one under a
    /// brief outer-cache lock if absent. The returned Arc lets the
    /// caller serialise on the per-PV mutex without holding the
    /// outer cache lock during file I/O.
    fn slot_for(&self, pv: &str) -> Arc<Mutex<PvWriterSlot>> {
        let mut cache = self.write_cache.lock().unwrap_or_else(|e| e.into_inner());
        cache
            .entry(pv.to_string())
            .or_insert_with(|| {
                Arc::new(Mutex::new(PvWriterSlot {
                    writer: None,
                    state: SlotState::Open,
                }))
            })
            .clone()
    }

    /// Write a sample using the cached BufWriter, creating the file + header if needed.
    fn write_cached(
        &self,
        path: &Path,
        pv: &str,
        dbr_type: ArchDbType,
        sample: &ArchiverSample,
        meta: &AppendMeta,
    ) -> anyhow::Result<()> {
        self.lock_slot(pv, |slot| {
            self.write_in(slot, path, pv, dbr_type, sample, meta)
        })
    }

    /// [`Self::write_cached`] in `pv`'s slot, which the caller holds.
    fn write_in(
        &self,
        slot: &mut PvWriterSlot,
        path: &Path,
        pv: &str,
        dbr_type: ArchDbType,
        sample: &ArchiverSample,
        meta: &AppendMeta,
    ) -> anyhow::Result<()> {
        let sample_bytes = writer::encode_sample(dbr_type, sample)?;
        let escaped_sample = codec::escape(&sample_bytes);
        let path_buf = path.to_path_buf();

        // Tombstone check: a concurrent `delete_pv_data` /
        // `rename_pv` holds this PV's slot dead.
        // Bail rather than recreate the file we just deleted.
        if slot.state == SlotState::Dead {
            anyhow::bail!("PV `{pv}` was deleted/renamed concurrently; refusing to recreate file");
        }

        // If the cached writer points at a different path, the partition has
        // rolled over — flush and drop the old writer before opening the new
        // one. Use `drop_dirty_writer` so a flush failure here records loss
        // (without it, partition rollover at the wrong moment silently lost
        // the old partition's last buffered samples).
        if let Some(existing) = slot.writer.as_ref()
            && existing.path != path_buf
            && let Some(cached) = slot.writer.take()
        {
            let _ = self.drop_dirty_writer(pv, cached);
        }

        // Defense-in-depth for ghost-file writes: if the cached writer's
        // target path no longer exists on disk (deleted by ETL while we
        // missed the eviction, by manual `rm`, by a flaky NFS mount, …)
        // its bytes are going into an orphaned inode invisible to readers.
        // Drop via `drop_writer_file_gone` so dirty bytes get a loss marker
        // (flushing to a deleted inode is meaningless; bytes are lost
        // regardless).
        //
        // Only a definite `Ok(false)` counts as gone. A stat ERROR
        // (EACCES, EIO, ENOTDIR from a mount flap) says nothing about
        // the inode, and `Path::exists` folds it into `false` — which
        // discarded the dirty buffer of a file that was still there.
        if let Some(existing) = slot.writer.as_ref()
            && matches!(existing.path.try_exists(), Ok(false))
        {
            tracing::warn!(
                pv,
                path = ?existing.path,
                "Cached writer's file disappeared from filesystem; reopening"
            );
            if let Some(cached) = slot.writer.take() {
                self.drop_writer_file_gone(pv, cached);
            }
        }

        if slot.writer.is_none() {
            // Atomic fd-cap reservation: loop trying to reserve a
            // permit; each failed reservation triggers one LRU
            // eviction (which drops a CachedWriter, decrementing
            // `open_writers` via WriterFdGuard's Drop). Bail with a
            // clear error if no evictable candidate exists — better
            // than silently letting open() blow past the cap.
            //
            // CAS reservation closes the old check-then-fetch_add
            // race where N concurrent appends would all see "below
            // cap", all increment, and all open files past the cap.
            let fd_guard = loop {
                if let Some(guard) = self.fd_budget.try_reserve() {
                    break guard;
                }
                if !self.evict_lru_writer(pv) {
                    return Err(anyhow::anyhow!(
                        "PlainPB tier `{}` at fd cap ({}) and no evictable \
                         writer (all slots busy); refusing to open another \
                         to protect the process fd budget",
                        self.plugin_name,
                        self.fd_budget.max()
                    ));
                }
            };

            // A partition's header fixes the type readers decode every
            // frame with. Appending a sample of another type (the PV
            // was retyped at the IOC, or changeTypeForPV ran without a
            // partition roll) would write frames the reader cannot
            // decode — and, worse, ones it stops at, hiding every
            // later sample in the file. Refuse here, at the one place
            // partitions are opened for append, so the file stays
            // decodable and the loss is a counted write error.
            // Probe the header only with a slot reserved, and with the
            // same EMFILE recovery as the writer open below. The probe
            // opens the partition before the writer does, so under fd
            // exhaustion it is the first call to fail; without eviction
            // here every retry hit the same wall until fds freed
            // elsewhere.
            let header_type = loop {
                match partition_header(path) {
                    Ok(t) => break t,
                    Err(e)
                        if e.downcast_ref::<std::io::Error>()
                            .is_some_and(is_too_many_open_files)
                            && self.evict_lru_writer(pv) =>
                    {
                        tracing::warn!(
                            ?path,
                            "Hit OS file-handle limit probing the partition \
                             header; evicted LRU writer and retrying"
                        );
                    }
                    Err(e) => return Err(e),
                }
            };
            if let Some(existing) = header_type
                && existing != dbr_type
            {
                return Err(anyhow::anyhow!(
                    "PB partition {path:?} holds {existing:?} samples; refusing to \
                     append a {dbr_type:?} sample (type changed — the partition \
                     keeps its header type until it rolls)"
                ));
            }
            let needs_header = header_type.is_none();
            // Whether the open below will CREATE the file (add a new
            // directory entry). Reliable under the per-PV slot lock: no
            // other writer targets this path. Gates the parent-dir
            // fsync so a plain reopen (post-eviction) of an
            // already-durable file skips the syscall.
            let is_new_file = self.fsync_on_flush && !path.exists();

            // Open with EMFILE/ENFILE recovery: even with our
            // internal reservation honoured, the OS-wide fd table
            // can still be exhausted (other processes, other tiers
            // sharing the same ulimit). Evict and retry once.
            let file = match std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
            {
                Ok(f) => f,
                Err(e) if is_too_many_open_files(&e) && self.evict_lru_writer(pv) => {
                    tracing::warn!(
                        ?path,
                        "Hit OS file-handle limit; evicted LRU writer and \
                         retrying open"
                    );
                    std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(path)?
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    // `create(true)` can only report NotFound when the
                    // parent directory is gone — removed after
                    // `known_dirs` recorded it (operator cleanup, a
                    // remount). The cache is positive-only, so without
                    // this every append under that prefix failed until
                    // restart. Forget the entry, recreate, retry once.
                    tracing::warn!(
                        ?path,
                        "partition directory vanished; recreating and \
                         retrying open"
                    );
                    self.forget_parent_dir(path);
                    self.ensure_parent_dir(path)?;
                    std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(path)?
                }
                Err(e) => return Err(e.into()),
            };

            // Durability: persist the file's directory entry so a
            // committed sample can't outlive its bytes across a power
            // loss. `sync_all` on the file (the flush path) makes the
            // DATA durable, but the name→inode link lives in the parent
            // directory and needs its own fsync. Only when we just
            // CREATED the file — a reopen of an existing (already
            // durable-entry) file needs no re-sync. If the sync fails,
            // remove the just-created empty file so the entry-sync is
            // retried on the next append: leaving the file behind would
            // flip `is_new_file` false next time and skip the sync,
            // yielding an un-synced entry a later commit could rely on.
            if is_new_file
                && let Some(parent) = path.parent()
                && let Err(e) = Self::sync_dir(parent)
            {
                drop(file);
                let _ = std::fs::remove_file(path);
                return Err(e.into());
            }

            let mut bw = BufWriter::with_capacity(64 * 1024, file);

            if needs_header {
                let (year, _, _) = sample.decompose_timestamp()?;
                let header = writer::build_payload_info(
                    pv,
                    dbr_type,
                    year,
                    meta.element_count,
                    &meta.headers,
                );
                let header_bytes = header.encode_to_vec();
                let escaped_header = codec::escape(&header_bytes);
                // Single write_all so the header+newline never split
                // across BufWriter flushes — same atomicity rationale
                // as the sample frame below.
                let mut header_frame = Vec::with_capacity(escaped_header.len() + 1);
                header_frame.extend_from_slice(&escaped_header);
                header_frame.push(codec::NEWLINE);
                if let Err(e) = bw.write_all(&header_frame) {
                    // Header write failed. Discard the BufWriter
                    // via `into_parts` so its `Drop` can't re-issue
                    // the failing syscall — without this, the
                    // drop-time auto-flush could write a partial
                    // header to disk after we've already classified
                    // the bytes as lost. (Principle: failure-
                    // classified resource never goes through the
                    // normal destructor path.) The created file
                    // exists on disk; `partition_header` on the
                    // next attempt sees the unreadable header and
                    // truncates.
                    let (_file, _buffered) = bw.into_parts();
                    // fd_guard's Drop releases the fd permit at
                    // function exit.
                    return Err(e.into());
                }
            }

            slot.writer = Some(CachedWriter {
                path: path_buf,
                writer: bw,
                dbr_type,
                // Header bytes (if any) are buffered but not yet
                // flushed. Mark dirty so the periodic flush picks
                // them up — without this, a PV that gets created
                // and then receives no further samples within a
                // flush_period would never persist its header.
                dirty: true,
                last_used: SystemTime::now(),
                // Move the reservation we obtained at the top of
                // this branch into the writer; its Drop will
                // release the fd permit when the writer is taken /
                // partition-rolled / evicted / dropped.
                _fd_guard: fd_guard,
            });
        }

        let cached = slot.writer.as_mut().expect("just inserted");
        if cached.dbr_type != dbr_type {
            return Err(anyhow::anyhow!(
                "PB partition {path:?} holds {:?} samples; refusing to append a \
                 {dbr_type:?} sample (type changed — the partition keeps its \
                 header type until it rolls)",
                cached.dbr_type
            ));
        }
        cached.last_used = SystemTime::now();
        // Atomic-at-buffer-layer sample frame: a single `write_all`
        // means the BufWriter never splits the sample/newline pair
        // across two internal flushes. OS-level write atomicity is
        // still bounded by the kernel page boundary, but this removes
        // our contribution to the partial-record risk.
        let mut frame = Vec::with_capacity(escaped_sample.len() + 1);
        frame.extend_from_slice(&escaped_sample);
        frame.push(codec::NEWLINE);
        if let Err(e) = cached.writer.write_all(&frame) {
            // After a partial write (ENOSPC, NFS hiccup, …) the
            // BufWriter's internal state is suspect — reusing it
            // would compound the corruption (tail garbage, repeated
            // failures). Evict so the next call goes through the
            // create+append+header path which validates the file
            // and reopens fresh. Tail-trim runs in `partition_header`
            // on that next open and removes any partial record.
            //
            // Use `into_parts` to discard buffered bytes WITHOUT
            // letting BufWriter::drop attempt a final flush; that
            // flush would re-issue the same failing syscall (worst
            // case: another partial write) and the buffered bytes
            // are already suspect.
            tracing::warn!(
                pv,
                path = ?cached.path,
                "Write failed; evicting cached writer to force \
                 reopen on next sample: {e}"
            );
            // Record loss IF the writer had previously-buffered
            // dirty bytes (other samples queued in BufWriter that
            // never reached disk). This sample's own ts won't be
            // reported because we return Err below — but past
            // samples whose ts WERE reported would otherwise be
            // false-committed by the global owner.
            let was_dirty = cached.dirty;
            if let Some(removed) = slot.writer.take() {
                let (_file, _buffered) = removed.writer.into_parts();
                // _file dropped → fd closed without flush.
                if was_dirty {
                    self.record_dirty_loss(pv);
                    metrics::counter!(
                        "archiver_pb_dirty_drop_loss_total",
                        "tier" => self.plugin_name.clone(),
                    )
                    .increment(1);
                }
            }
            self.retire(pv, slot);
            return Err(e.into());
        }
        cached.dirty = true;
        Ok(())
    }

    /// Tombstones `pv`'s slot in the map, handing `take` the writer it
    /// held, under its lock.
    fn tombstone(&self, pv: &str, take: impl FnOnce(CachedWriter)) {
        self.lock_slot(pv, |slot| {
            slot.state = SlotState::Dead;
            if let Some(cached) = slot.writer.take() {
                take(cached);
            }
        });
    }

    /// Runs `f` under the lock of `pv`'s slot in the map, made if it has
    /// none: no writer for `pv` opens, writes or flushes until `f` returns.
    fn lock_slot<R>(&self, pv: &str, f: impl FnOnce(&mut PvWriterSlot) -> R) -> R {
        loop {
            let slot_arc = self.slot_for(pv);
            // Recover from poison: every slot mutation leaves it
            // consistent on early return; better to proceed than fail
            // every future append for a PV whose writer once panicked.
            let mut slot = slot_arc.lock().unwrap_or_else(|e| e.into_inner());
            if slot.state != SlotState::Retired {
                return f(&mut slot);
            }
        }
    }

    /// Takes `pv`'s slot, which the caller holds locked, out of the map:
    /// whoever locks it after takes `pv`'s slot anew. Only under this
    /// lock does a slot leave the map, so one locked and not retired is
    /// the map's.
    fn retire(&self, pv: &str, slot: &mut PvWriterSlot) {
        slot.state = SlotState::Retired;
        // The map's lock under a slot's: nothing waits on a slot lock
        // while it holds the map's.
        let mut cache = self.write_cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.remove(pv);
    }

    /// Evict one cached writer to free a file-descriptor permit.
    ///
    /// Two-pass policy:
    ///   1. **Clean writer LRU.** Pick the oldest slot whose
    ///      writer has `dirty == false`. Drop it; no flush needed,
    ///      no risk of data loss.
    ///   2. **Dirty writer LRU (last resort).** If no clean
    ///      candidate, pick the oldest dirty slot. Flush it. On
    ///      flush *failure*, push the PV onto `evicted_with_loss`
    ///      so the next `flush_dirty_writers` reports it in
    ///      `failed` — without this, write_loop would silently
    ///      commit a stale `last_event` for bytes that never
    ///      reached disk.
    ///
    /// Slots whose mutex is held by another thread are skipped —
    /// `try_lock` returning `WouldBlock` means an in-flight append
    /// is already using that fd, so taking it wouldn't free
    /// anything anyway.
    ///
    /// Returns `true` when something was evicted (caller can
    /// retry), `false` when no candidate could be freed.
    fn evict_lru_writer(&self, current_pv: &str) -> bool {
        let candidates: Vec<(String, Arc<Mutex<PvWriterSlot>>)> = {
            let cache = self.write_cache.lock().unwrap_or_else(|e| e.into_inner());
            cache
                .iter()
                .filter(|(pv, _)| pv.as_str() != current_pv)
                .map(|(pv, slot)| (pv.clone(), slot.clone()))
                .collect()
        };

        // Pass 1: prefer CLEAN writers. No flush, no risk of loss.
        if self.try_evict_with_filter(&candidates, /* want_dirty = */ false) {
            return true;
        }
        // Pass 2: forced fallback — dirty writers. Flush attempted;
        // failures surfaced via `evicted_with_loss`.
        self.try_evict_with_filter(&candidates, /* want_dirty = */ true)
    }

    /// Inner half of [`evict_lru_writer`] — find the oldest
    /// candidate matching `want_dirty` and evict it. Split out so
    /// the two passes share the snapshot + lock-retry logic.
    fn try_evict_with_filter(
        &self,
        candidates: &[(String, Arc<Mutex<PvWriterSlot>>)],
        want_dirty: bool,
    ) -> bool {
        let mut oldest: Option<(String, Arc<Mutex<PvWriterSlot>>, SystemTime)> = None;
        for (pv, slot_arc) in candidates {
            let Ok(guard) = slot_arc.try_lock() else {
                continue;
            };
            let Some(cw) = guard.writer.as_ref() else {
                drop(guard);
                continue;
            };
            if cw.dirty != want_dirty {
                drop(guard);
                continue;
            }
            let last_used = cw.last_used;
            drop(guard);
            match &oldest {
                Some((_, _, ts)) if *ts <= last_used => {}
                _ => oldest = Some((pv.clone(), slot_arc.clone(), last_used)),
            }
        }

        let Some((pv, slot_arc, _)) = oldest else {
            return false;
        };
        let Ok(mut guard) = slot_arc.try_lock() else {
            // Lost the race — another thread grabbed the slot
            // between our scan and the eviction.
            return false;
        };
        let Some(cached) = guard.writer.take() else {
            return false;
        };
        // Single dirty-drop helper does the flush, the
        // loss-marker bookkeeping, and the metric — kept
        // consistent with partition-rollover and write-error
        // paths so a future code path can't accidentally bypass
        // the loss surface.
        let _ = self.drop_dirty_writer(&pv, cached);
        // CachedWriter's WriterFdGuard already released the fd
        // permit when `drop_dirty_writer` consumed it.
        self.retire(&pv, &mut guard);
        true
    }
}

/// True iff `e` corresponds to a POSIX EMFILE (per-process fd limit)
/// or ENFILE (system-wide fd limit). Used by write_cached's open
/// retry to distinguish recoverable resource exhaustion from real
/// filesystem errors. Codes are POSIX-standard (Linux + macOS:
/// EMFILE=24, ENFILE=23).
fn is_too_many_open_files(e: &std::io::Error) -> bool {
    matches!(e.raw_os_error(), Some(23) | Some(24))
}

/// Inspect the partition at `path` before an append. Returns
/// `Ok(Some(type))` when a valid PayloadInfo header is present —
/// `type` is what the header declares, and every frame in the file
/// is decoded by readers as that type — or `Ok(None)` when a fresh
/// header must be written first, i.e. when:
/// 1. the file doesn't exist,
/// 2. the file exists but is 0 bytes (Java parity 651c3a6b: a crash
///    mid-create would otherwise leave a header-less file), OR
/// 3. the file is readable but its header line does not decode — in
///    that case we **truncate** the file so the caller's
///    `create+append` opens cleanly. Without this third branch, a
///    partial-header crash makes the file forever unreadable AND
///    every subsequent append silently piles garbage onto a corrupt
///    prefix.
///
/// Only branch 3 — a header that was READ and failed to DECODE — may
/// truncate. An I/O error while stat-ing or reading the file (EACCES,
/// EIO, EMFILE, a hung NFS mount) is propagated instead: the file's
/// contents are unknown, and treating "cannot read" as "corrupt" wiped
/// a whole partition of good samples every time the fd table or the
/// mount hiccupped. The caller fails this one append; the next sample
/// re-probes. A failed truncate is likewise an error, not `true`:
/// returning `None` would append a second header mid-file.
fn partition_header(path: &Path) -> anyhow::Result<Option<ArchDbType>> {
    let size = match std::fs::metadata(path) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(anyhow::Error::from(e).context(format!("stat {path:?}"))),
    };
    if size == 0 {
        return Ok(None);
    }
    let header_type = match PbFileReader::open(path) {
        Ok(r) => r.description().db_type,
        Err(e) if e.downcast_ref::<std::io::Error>().is_some() => {
            return Err(e.context(format!("cannot read PB header of {path:?}")));
        }
        Err(e) => {
            tracing::warn!(
                ?path,
                "PB file has undecodable header ({e}); truncating so a \
                 fresh header gets written"
            );
            std::fs::OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(path)
                .map_err(|e| anyhow::anyhow!("failed to truncate corrupt PB file {path:?}: {e}"))?;
            return Ok(None);
        }
    };
    // Header is valid; defend against a tail with a partial sample
    // (writer killed mid-flush). Truncating to the last NEWLINE
    // boundary loses at most one record but keeps the file readable
    // — without this, a reader hits the partial record and stops
    // returning every sample after that point. A failed trim leaves
    // the partial record in place, so the append must not proceed
    // (it would fuse the new frame onto the partial one).
    trim_to_last_newline(path)
        .map_err(|e| anyhow::anyhow!("failed to trim partial trailing record in {path:?}: {e}"))?;
    Ok(Some(header_type))
}

/// Truncate `path` to end at its last NEWLINE byte (inclusive). Used
/// to drop a partial sample frame at file tail after a crash.
fn trim_to_last_newline(path: &Path) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)?;
    let len = file.metadata()?.len();
    if len == 0 {
        return Ok(());
    }
    // If the very last byte is already a NEWLINE, nothing to trim.
    file.seek(SeekFrom::End(-1))?;
    let mut tail = [0u8; 1];
    file.read_exact(&mut tail)?;
    if tail[0] == codec::NEWLINE {
        return Ok(());
    }
    // Scan backwards in chunks for the last NEWLINE.
    const CHUNK: usize = 4096;
    let mut buf = vec![0u8; CHUNK];
    let mut window_end = len;
    while window_end > 0 {
        let read_len = (window_end as usize).min(CHUNK);
        let read_start = window_end - read_len as u64;
        file.seek(SeekFrom::Start(read_start))?;
        file.read_exact(&mut buf[..read_len])?;
        if let Some(idx) = buf[..read_len].iter().rposition(|&b| b == codec::NEWLINE) {
            let new_len = read_start + idx as u64 + 1;
            tracing::warn!(
                ?path,
                old_len = len,
                new_len,
                "Trimming partial trailing PB record"
            );
            file.set_len(new_len)?;
            return Ok(());
        }
        window_end = read_start;
    }
    // No NEWLINE anywhere — file is just one giant un-terminated
    // record (or single header line that didn't get its newline).
    // Leave as-is; truncation here would be more destructive than
    // the corruption we're trying to fix.
    Ok(())
}

/// The storage key of `pv`, Java `ConvertPVNameToKey` with the default
/// `siteNameSpaceSeparators = [\\:\\-]` (archappl.properties): every
/// `:` and `-` becomes `/`, and a run of them one `/`, which is the path
/// the filesystem resolves Java's key to. A partition is
/// `{key}:{partition}.pb`, so two PVs share files exactly when their keys
/// are equal; the mapping is not invertible.
///
/// Defensive: a name the registry validator rejects, or whose key would
/// be absolute or have a `.`/`..` component (`A-..-B`), would let
/// `Path::join` leave the storage root or alias another PV. Such a name
/// gets a sanitized key under `__invalid__/` instead; normal operation
/// never writes there.
pub fn pv_name_to_key(pv: &str) -> String {
    let mut key = String::with_capacity(pv.len());
    for c in pv.chars() {
        if c == ':' || c == '-' {
            if !key.ends_with('/') {
                key.push('/');
            }
        } else {
            key.push(c);
        }
    }
    let escapes = key.starts_with('/') || key.split('/').any(|c| c == "." || c == "..");
    if crate::registry::is_valid_pv_name(pv) && !escapes {
        return key;
    }
    let mut sanitized = String::with_capacity(pv.len() + 16);
    sanitized.push_str("__invalid__/");
    for c in pv.chars() {
        if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
            sanitized.push(c);
        } else {
            sanitized.push('_');
        }
    }
    tracing::warn!(
        pv,
        "PV name has no safe storage key; sanitized to {sanitized}"
    );
    sanitized
}

/// Read the last sample from a PB file by seeking near the end.
/// Falls back to full sequential read for edge cases (e.g., very large single sample).
fn read_last_sample_from_file(path: &Path) -> anyhow::Result<Option<ArchiverSample>> {
    let file = std::fs::File::open(path)?;
    let file_len = file.metadata()?.len();
    if file_len == 0 {
        return Ok(None);
    }

    let mut rdr = std::io::BufReader::new(file);

    // Read header to get year and dbr_type.
    let mut header_line = Vec::new();
    rdr.read_until(codec::NEWLINE, &mut header_line)?;
    if header_line.last() == Some(&codec::NEWLINE) {
        header_line.pop();
    }
    let header_bytes = codec::unescape(&header_line);
    let payload_info = archiver_proto::epics_event::PayloadInfo::decode(header_bytes.as_slice())?;
    let year = payload_info.year;
    let dbr_type = ArchDbType::from_i32(payload_info.r#type).unwrap_or(ArchDbType::ScalarDouble);

    let header_end = rdr.stream_position()?;
    if header_end >= file_len {
        return Ok(None);
    }

    // Read the last 64KB (or less) to find the final sample line.
    let data_len = file_len - header_end;
    let chunk_size = (64 * 1024u64).min(data_len);
    let seek_pos = file_len - chunk_size;
    rdr.seek(SeekFrom::Start(seek_pos))?;

    let mut tail = Vec::with_capacity(chunk_size as usize);
    rdr.read_to_end(&mut tail)?;

    // Trim trailing newline.
    if tail.last() == Some(&codec::NEWLINE) {
        tail.pop();
    }

    if tail.is_empty() {
        return Ok(None);
    }

    // Find the last complete line (after the last newline byte in the chunk).
    let last_line_data = if let Some(pos) = tail.iter().rposition(|&b| b == codec::NEWLINE) {
        &tail[pos + 1..]
    } else if seek_pos <= header_end {
        // Entire data section is in the chunk — this IS the (only) line.
        &tail
    } else {
        // Very large single line that exceeds 64KB — fall back to sequential read.
        let mut reader = PbFileReader::open(path)?;
        let mut last = None;
        while let Some(sample) = reader.next_event()? {
            last = Some(sample);
        }
        return Ok(last);
    };

    if last_line_data.is_empty() {
        return Ok(None);
    }

    let raw = codec::unescape(last_line_data);
    if let Ok(sample) = reader::decode_sample(dbr_type, year, &raw) {
        return Ok(Some(sample));
    }

    // Java parity (20ec1a02): a crash mid-write leaves a torn last line.
    // Walk forward from the start tracking the last good sample so the
    // tail-corruption case still surfaces a usable answer instead of an
    // I/O-style error to the caller. Bounded by the file size (we'll
    // stop at end-of-stream); the cost only matters for the rare
    // corrupt-tail case.
    tracing::warn!(
        ?path,
        "PB tail decode failed; falling back to forward scan for last good sample"
    );
    let mut reader = PbFileReader::open(path)?;
    let mut last = None;
    while let Ok(Some(sample)) = reader.next_event() {
        last = Some(sample);
    }
    Ok(last)
}

/// The directory (relative to the tier root) and file-name leaf of a
/// storage key: files are `{dir}/{leaf}:{partition}{ext}`.
fn key_file_parts(key: &str) -> (PathBuf, &str) {
    match key.rsplit_once('/') {
        Some((dir, leaf)) => (PathBuf::from(dir), leaf),
        None => (PathBuf::new(), key),
    }
}

fn pv_file_parts(pv: &str) -> (PathBuf, String) {
    let key = pv_name_to_key(pv);
    let (dir, leaf) = key_file_parts(&key);
    (dir, leaf.to_string())
}

/// List one PV's partition files in a tier, oldest first. Crate-public
/// re-export of [`list_pv_pb_files`] for the ETL executor.
pub fn list_pv_pb_files_pub(root: &Path, pv: &str) -> anyhow::Result<Vec<PathBuf>> {
    list_pv_pb_files(root, pv)
}

/// One PV's ETL checkpoints (`.pb.etl_ckpt`) in a tier.
pub fn list_pv_ckpt_files(root: &Path, pv: &str) -> anyhow::Result<Vec<PathBuf>> {
    list_key_files(root, &pv_name_to_key(pv), ".pb.etl_ckpt")
}

/// One PV's v0.4.0 ETL markers (`.pb.etl_done`) in a tier.
pub fn list_pv_done_markers(root: &Path, pv: &str) -> anyhow::Result<Vec<PathBuf>> {
    list_key_files(root, &pv_name_to_key(pv), ".pb.etl_done")
}

fn list_pv_pb_files(root: &Path, pv: &str) -> anyhow::Result<Vec<PathBuf>> {
    let mut files = list_key_files(root, &pv_name_to_key(pv), ".pb")?;
    files.sort();
    Ok(files)
}

/// Every file of storage key `key` in the tier at `root` whose name ends
/// in `ext` (`.pb`, `.pb.etl_ckpt`, ...): `{leaf}:{partition}{ext}` in
/// the key's directory, with no further `:` in `{partition}`.
fn list_key_files(root: &Path, key: &str, ext: &str) -> anyhow::Result<Vec<PathBuf>> {
    Ok(key_files_in(root, [key], &[ext])?
        .remove(key)
        .unwrap_or_default())
}

/// Whether `name` is a file of the key whose leaf is `leaf`, ending in
/// `ext`.
fn is_key_file(name: &str, leaf: &str, ext: &str) -> bool {
    name.strip_prefix(leaf)
        .and_then(|rest| rest.strip_prefix(':'))
        .and_then(|rest| rest.strip_suffix(ext))
        .is_some_and(|partition| !partition.is_empty() && !partition.contains(':'))
}

/// [`list_key_files`] for each of `keys` and any of `exts`, listing each
/// directory once however many of the keys share it. A key's leaf has
/// no `:`, so a file's leaf is its name up to the first.
fn key_files_in<'k>(
    root: &Path,
    keys: impl IntoIterator<Item = &'k str>,
    exts: &[&str],
) -> anyhow::Result<HashMap<&'k str, Vec<PathBuf>>> {
    let mut by_dir: HashMap<PathBuf, HashMap<&'k str, &'k str>> = HashMap::new();
    for key in keys {
        let (dir, leaf) = key_file_parts(key);
        by_dir.entry(root.join(dir)).or_default().insert(leaf, key);
    }
    let mut files: HashMap<&'k str, Vec<PathBuf>> = HashMap::new();
    for (dir, keys) in by_dir {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(anyhow::Error::from(e).context(format!("listing {dir:?}"))),
        };
        for entry in entries {
            let entry =
                entry.map_err(|e| anyhow::Error::from(e).context(format!("listing {dir:?}")))?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let Some((leaf, key)) = name
                .split_once(':')
                .and_then(|(leaf, _)| keys.get_key_value(leaf))
            else {
                continue;
            };
            if exts.iter().any(|ext| is_key_file(name, leaf, ext)) {
                files.entry(*key).or_default().push(entry.path());
            }
        }
    }
    Ok(files)
}

/// The key a PV's files were written under before keys followed Java:
/// only `:` became `/`.
fn legacy_pv_key(pv: &str) -> String {
    if crate::registry::is_valid_pv_name(pv) {
        pv.replace(':', "/")
    } else {
        pv_name_to_key(pv)
    }
}

/// What [`PlainPbStoragePlugin::migrate_legacy_keys`] did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct KeyMigration {
    /// Files moved from a PV's legacy key to its current key.
    pub moved: u64,
    /// Legacy files left in place because a file already sits at their
    /// destination.
    pub refused: Vec<PathBuf>,
    /// Registered PVs whose current key another registered PV shares;
    /// while there is one, no file moves.
    pub colliding: Vec<String>,
}

impl PlainPbStoragePlugin {
    /// Move the files of every PV in `pvs` from its legacy key (only `:`
    /// mapped to `/`) to its current Java key ([`pv_name_to_key`]): the
    /// partitions, v0.4.0 `.etl_done` markers and ETL checkpoints, whose
    /// owner (a partition file name) is renamed to the new leaf too.
    ///
    /// Run before the engine and ETL start. Each file moves by one
    /// rename, so a crash leaves every file at its old or its new name
    /// and a rerun finishes the job; a second run moves nothing. A file
    /// whose destination exists is never overwritten: it stays, and is
    /// logged and reported in `refused`. While a PV in `pvs` shares its
    /// current key with another, no file moves and those PVs are reported
    /// in `colliding`: startup refuses them, and the previous release the
    /// operator returns to reads only the legacy keys.
    pub fn migrate_legacy_keys(&self, pvs: &[String]) -> anyhow::Result<KeyMigration> {
        let mut report = KeyMigration::default();
        let mut by_key: HashMap<String, usize> = HashMap::new();
        for pv in pvs {
            *by_key.entry(pv_name_to_key(pv)).or_default() += 1;
        }
        report.colliding = pvs
            .iter()
            .filter(|pv| {
                let key = pv_name_to_key(pv);
                legacy_pv_key(pv) != key && by_key[&key] > 1
            })
            .cloned()
            .collect();
        if !report.colliding.is_empty() {
            tracing::error!(
                tier = self.plugin_name,
                colliding = ?report.colliding,
                "registered PVs share a storage key with another; moving no file"
            );
            return Ok(report);
        }
        let moving: Vec<(&String, String, String)> = pvs
            .iter()
            .map(|pv| (pv, legacy_pv_key(pv), pv_name_to_key(pv)))
            .filter(|(_, legacy, key)| legacy != key)
            .collect();
        const EXTS: [&str; 3] = [".pb", ".pb.etl_done", ".pb.etl_ckpt"];
        let legacy_files = key_files_in(
            &self.root_folder,
            moving.iter().map(|(_, legacy, _)| legacy.as_str()),
            &EXTS,
        )?;
        for (pv, legacy, key) in &moving {
            let files = legacy_files
                .get(legacy.as_str())
                .map_or(&[][..], Vec::as_slice);
            self.migrate_key(legacy, key, files, &EXTS, &mut report)
                .with_context(|| format!("migrating {pv} from {legacy:?} to {key:?}"))?;
        }
        // Rewritten only after the checkpoints have moved, so a crash in
        // between leaves an old owner under the new key, which a rerun
        // finds here.
        let renamed: Vec<&(&String, String, String)> = moving
            .iter()
            .filter(|(_, legacy, key)| key_file_parts(legacy).1 != key_file_parts(key).1)
            .collect();
        let ckpts = key_files_in(
            &self.root_folder,
            renamed.iter().map(|(_, _, key)| key.as_str()),
            &[".pb.etl_ckpt"],
        )?;
        for (pv, legacy, key) in renamed {
            let files = ckpts.get(key.as_str()).map_or(&[][..], Vec::as_slice);
            self.rewrite_ckpt_owners(legacy, key, files)
                .with_context(|| format!("migrating {pv} from {legacy:?} to {key:?}"))?;
        }
        Ok(report)
    }

    fn migrate_key(
        &self,
        legacy: &str,
        key: &str,
        legacy_files: &[PathBuf],
        exts: &[&str],
        report: &mut KeyMigration,
    ) -> anyhow::Result<()> {
        let root = &self.root_folder;
        let (legacy_dir, legacy_leaf) = key_file_parts(legacy);
        let (dir, leaf) = key_file_parts(key);
        let (legacy_dir, dir) = (root.join(legacy_dir), root.join(dir));
        let mut moved_any = false;
        // A sidecar describes the partition beside it: it stays with a
        // partition that stays.
        let mut kept_partitions = HashSet::new();
        for ext in exts {
            for old in legacy_files {
                let Some(name) = old.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if !is_key_file(name, legacy_leaf, ext) {
                    continue;
                }
                let partition = &name[legacy_leaf.len()..name.len() - ext.len()];
                let new = dir.join(format!("{leaf}{}", &name[legacy_leaf.len()..]));
                if kept_partitions.contains(partition) || new.try_exists()? {
                    tracing::error!(
                        tier = self.plugin_name,
                        ?old,
                        ?new,
                        "legacy-key file not migrated: its or its partition's destination exists"
                    );
                    kept_partitions.insert(partition.to_string());
                    report.refused.push(old.clone());
                    continue;
                }
                if !moved_any {
                    self.create_dir_all_synced(&dir)?;
                }
                std::fs::rename(old, &new)?;
                moved_any = true;
                report.moved += 1;
            }
        }
        if moved_any {
            Self::sync_dir(&dir)?;
            Self::sync_dir(&legacy_dir)?;
        }
        Ok(())
    }

    /// Name `key`'s leaf as the owner in each of its checkpoints `ckpts`
    /// that still names `legacy`'s.
    fn rewrite_ckpt_owners(
        &self,
        legacy: &str,
        key: &str,
        ckpts: &[PathBuf],
    ) -> anyhow::Result<()> {
        let (_, legacy_leaf) = key_file_parts(legacy);
        let (_, leaf) = key_file_parts(key);
        let legacy_owner = format!("{legacy_leaf}:");
        for ckpt in ckpts {
            let contents = std::fs::read_to_string(ckpt)?;
            let mut lines: Vec<&str> = contents.lines().collect();
            let Some(rest) = lines.get(2).and_then(|o| o.strip_prefix(&legacy_owner)) else {
                continue;
            };
            let owner = format!("{leaf}:{rest}");
            lines[2] = &owner;
            let mut rewritten = lines.join("\n");
            rewritten.push('\n');
            self.overwrite_etl_sidecar(ckpt, rewritten.as_bytes())?;
        }
        Ok(())
    }
}

/// Rewrite one partition to `new_type` (see `convert_pv_type`). The
/// converted stream goes to a `.pb.convert_tmp` sibling that replaces
/// the original with one rename, so a crash mid-rewrite leaves the
/// original intact and at most a stray temp file (not a `.pb`, so no
/// listing sees it; the next attempt truncates it). Returns `false`
/// when the partition already holds `new_type`.
///
/// Synced whatever `fsync_on_flush` says: the rename replaces history
/// already stored, not recent samples, and the registry takes the new
/// type once this returns.
fn convert_partition_file(path: &Path, pv: &str, new_type: ArchDbType) -> anyhow::Result<bool> {
    let mut reader = PbFileReader::open(path)?;
    let desc = reader.description().clone();
    if desc.db_type == new_type {
        return Ok(false);
    }
    // The header's element count describes the shape; it only changes
    // when the conversion crosses scalar ↔ waveform.
    let element_count = if new_type.is_waveform() == desc.db_type.is_waveform() {
        desc.element_count
    } else {
        Some(1)
    };
    let tmp = path.with_extension("pb.convert_tmp");
    let mut write = || -> anyhow::Result<()> {
        let mut out = BufWriter::with_capacity(64 * 1024, std::fs::File::create(&tmp)?);
        let header =
            writer::build_payload_info(pv, new_type, desc.year, element_count, &desc.headers);
        let mut frame = codec::escape(&header.encode_to_vec());
        frame.push(codec::NEWLINE);
        out.write_all(&frame)?;
        while let Some(sample) = reader.next_event()? {
            let converted = ArchiverSample {
                value: sample.value.convert_to(new_type)?,
                ..sample
            };
            let mut frame = codec::escape(&writer::encode_sample(new_type, &converted)?);
            frame.push(codec::NEWLINE);
            out.write_all(&frame)?;
        }
        out.into_inner().map_err(|e| e.into_error())?.sync_all()?;
        Ok(())
    };
    if let Err(e) = write() {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.context(format!("converting {path:?} to {new_type:?}")));
    }
    std::fs::rename(&tmp, path)?;
    if let Some(parent) = path.parent() {
        PlainPbStoragePlugin::sync_dir(parent)?;
    }
    Ok(true)
}

/// Copy each `(src, dst)` partition with its header renamed to `pv`
/// (Java renamePV appends the old PV's events under the new name, so
/// the copies' headers name the new PV). Every copy is staged in a
/// `.pb.rename_tmp` sibling before any is published, and a failure
/// removes what this call wrote, so a retry never meets a half copy.
fn copy_partitions_as(
    planned: &[(PathBuf, PathBuf)],
    pv: &str,
    fsync: bool,
) -> anyhow::Result<u64> {
    let staged: Vec<PathBuf> = planned
        .iter()
        .map(|(_, dst)| dst.with_extension("pb.rename_tmp"))
        .collect();
    for (i, ((src, _), tmp)) in planned.iter().zip(&staged).enumerate() {
        if let Err(e) = copy_partition_as(src, tmp, pv, fsync) {
            for t in &staged[..=i] {
                let _ = std::fs::remove_file(t);
            }
            return Err(e.context(format!("copying {src:?} for {pv}")));
        }
    }
    for (i, ((_, dst), tmp)) in planned.iter().zip(&staged).enumerate() {
        if let Err(e) = std::fs::rename(tmp, dst) {
            for (_, published) in &planned[..i] {
                let _ = std::fs::remove_file(published);
            }
            for t in &staged[i..] {
                let _ = std::fs::remove_file(t);
            }
            return Err(anyhow::Error::from(e).context(format!("publishing {dst:?}")));
        }
    }
    Ok(planned.len() as u64)
}

fn copy_partition_as(src: &Path, tmp: &Path, pv: &str, fsync: bool) -> anyhow::Result<()> {
    let mut reader = std::io::BufReader::new(std::fs::File::open(src)?);
    let mut header_line = Vec::new();
    reader.read_until(codec::NEWLINE, &mut header_line)?;
    if header_line.last() == Some(&codec::NEWLINE) {
        header_line.pop();
    }
    let mut info =
        archiver_proto::epics_event::PayloadInfo::decode(codec::unescape(&header_line).as_slice())?;
    info.pvname = pv.to_string();
    let mut out = BufWriter::with_capacity(64 * 1024, std::fs::File::create(tmp)?);
    let mut frame = codec::escape(&info.encode_to_vec());
    frame.push(codec::NEWLINE);
    out.write_all(&frame)?;
    std::io::copy(&mut reader, &mut out)?;
    let file = out.into_inner().map_err(|e| e.into_error())?;
    if fsync {
        file.sync_all()?;
    }
    Ok(())
}

#[async_trait]
impl StoragePlugin for PlainPbStoragePlugin {
    fn name(&self) -> &str {
        &self.plugin_name
    }

    fn partition_granularity(&self) -> PartitionGranularity {
        self.granularity
    }

    async fn append_event(
        &self,
        pv: &str,
        dbr_type: ArchDbType,
        sample: &ArchiverSample,
    ) -> anyhow::Result<()> {
        let meta = AppendMeta::default();
        self.append_event_with_meta(pv, dbr_type, sample, &meta)
            .await
    }

    async fn append_event_with_meta(
        &self,
        pv: &str,
        dbr_type: ArchDbType,
        sample: &ArchiverSample,
        meta: &AppendMeta,
    ) -> anyhow::Result<()> {
        let path = self.file_path_for(pv, sample.timestamp);
        debug!(?path, pv, "appending event");

        self.ensure_parent_dir(&path)?;
        self.write_cached(&path, pv, dbr_type, sample, meta)
    }

    async fn get_data(
        &self,
        pv: &str,
        start: SystemTime,
        end: SystemTime,
    ) -> anyhow::Result<Vec<Box<dyn EventStream>>> {
        // Flush this PV's cached writes so the reader sees its latest data.
        self.flush_pv_for_read(pv)?;

        let files = self.list_files_for_range(pv, start, end);

        // Java parity (88c7601): single-file short-circuit. When the only
        // matching file's last sample is older than `start`, return that
        // single event in a tiny stream rather than opening a full reader
        // that the lower-bound filter would just discard. Equivalent to
        // Java's `CallableEventStream.makeOneEventCallable(...)` branch.
        // Java parity (88c7601): Java compares `lastEventEpochSeconds <= startTime`,
        // so a file whose final sample lands exactly on `start` still
        // short-circuits. `<` would force a full reader open at the
        // boundary and emit the same single sample after a wasted seek.
        if files.len() == 1
            && let Some(last) = read_last_sample_from_file(&files[0])?
            && last.timestamp <= start
        {
            let reader = PbFileReader::open(&files[0])?;
            let desc = reader.description().clone();
            return Ok(vec![Box::new(SingleSampleStream {
                desc,
                sample: Some(last),
            })]);
        }

        let mut streams: Vec<Box<dyn EventStream>> = Vec::new();
        for file in files {
            let reader = PbFileReader::open_seeked(&file, start)?;
            // Java parity (e3b4471 + 88c7601): clamp output at both
            // ends. Without the upper bound, files whose partition name
            // overlaps the query but whose late-arriving samples spill
            // past `end` leak stale tail data. Without the lower bound,
            // a binary-search miss leaves the reader at data-start and
            // emits every pre-`start` sample in the file.
            streams.push(Box::new(BoundedReader::new(reader, start, end)));
        }
        Ok(streams)
    }

    async fn read_all_pv_data(&self, pv: &str) -> anyhow::Result<Vec<Box<dyn EventStream>>> {
        self.flush_pv_for_read(pv)?;
        let mut streams: Vec<Box<dyn EventStream>> = Vec::new();
        for path in list_pv_pb_files(&self.root_folder, pv)? {
            streams.push(Box::new(PbFileReader::open(&path)?));
        }
        Ok(streams)
    }

    async fn get_last_known_event(&self, pv: &str) -> anyhow::Result<Option<ArchiverSample>> {
        // Flush this PV's cached writes so the reader sees its latest data.
        self.flush_pv_for_read(pv)?;

        let pb_files = list_pv_pb_files(&self.root_folder, pv)?;

        // Read from the last (most recent) file, using optimized tail read.
        for path in pb_files.into_iter().rev() {
            if let Some(sample) = read_last_sample_from_file(&path)? {
                return Ok(Some(sample));
            }
        }
        Ok(None)
    }

    async fn get_last_event_before(
        &self,
        pv: &str,
        target: SystemTime,
    ) -> anyhow::Result<Option<ArchiverSample>> {
        self.flush_pv_for_read(pv)?;

        let pb_files = list_pv_pb_files(&self.root_folder, pv)?;

        // Walk newest-to-oldest; first file whose final sample is before
        // `target` provides the answer (its last sample IS the answer).
        // For files whose final sample is at-or-after target, scan from
        // the start to find the last sample with ts < target.
        for path in pb_files.into_iter().rev() {
            let Some(last) = read_last_sample_from_file(&path)? else {
                continue;
            };
            if last.timestamp < target {
                return Ok(Some(last));
            }
            // Final sample is past target — scan the file forward and
            // track the latest sample with ts < target.
            let mut reader = PbFileReader::open(&path)?;
            let mut last_before: Option<ArchiverSample> = None;
            while let Some(sample) = reader.next_event()? {
                if sample.timestamp >= target {
                    break;
                }
                last_before = Some(sample);
            }
            if last_before.is_some() {
                return Ok(last_before);
            }
            // Every sample in this file is at-or-after target; the answer,
            // if any, lives in an older file.
        }
        Ok(None)
    }

    async fn delete_pv_data(&self, pv: &str) -> anyhow::Result<u64> {
        // Three-phase delete to close the concurrent-append race:
        //
        //   Phase 1: KEEP the slot in the cache, mark it dead,
        //            drop the writer (file-gone helper). Any
        //            concurrent `append` that performs `slot_for`
        //            during this window — whether before or after
        //            we acquire the slot lock — gets the SAME
        //            tombstoned slot back. write_cached's
        //            dead-check then bails before opening any new
        //            file under this PV's name.
        //
        //   Phase 2: List + remove on-disk files (async).
        //
        //   Phase 3 (RAII): `_cleanup` drops at function exit and
        //            retires the slot. Runs on
        //            EVERY return path — Ok, ?, panic. Without
        //            this guard, an early-? from list_pv_pb_files
        //            or remove_file would leave the slot
        //            tombstoned forever with no operator-visible
        //            way to recover the PV name.
        let _cleanup = TombstoneCleanupGuard {
            plugin: self,
            pv: pv.to_string(),
        };
        self.tombstone(pv, |cached| {
            // Files are about to be deleted unconditionally —
            // flushing buffered bytes is wasted I/O. Use the
            // file-gone helper so dirty bytes get a loss
            // marker, satisfying principle 1 (every dirty
            // drop classified). The next ingest flush will
            // surface the PV to the global owner; the owner's
            // commit is a no-op (registry row also torn down
            // by the management API), but the classification
            // stays uniform.
            self.drop_writer_file_gone(pv, cached);
        });

        // ETL sidecars first: one left behind with no partition holds up
        // the moves of whatever is archived under the name next.
        let key = pv_name_to_key(pv);
        for ext in [".pb.etl_ckpt", ".pb.etl_done"] {
            for path in list_key_files(&self.root_folder, &key, ext)? {
                tokio::fs::remove_file(&path).await?;
            }
        }
        let entries = list_pv_pb_files(&self.root_folder, pv)?;
        let mut deleted = 0u64;
        for path in entries {
            tokio::fs::remove_file(&path).await?;
            deleted += 1;
        }

        // The directory stays, as Java leaves it: other PVs' keys share
        // it, and a sibling's move or rename can be between creating it
        // and opening a file in it.

        debug!(pv, deleted, "Deleted PV data files");
        Ok(deleted)
    }

    async fn flush_writes(&self) -> anyhow::Result<()> {
        // Read-side callers (`get_data` etc.) only care about real
        // I/O errors. Deferred writers (an `append` is in flight)
        // are not failures — those bytes will reach disk on the
        // next cycle, and the reader can still see everything
        // already flushed. Surfacing deferred as Err would make
        // every concurrent read+write race look like storage death.
        //
        // **Does NOT drain `evicted_with_loss`.** Loss markers are
        // reserved for the global flush owner (which drains them via
        // `take_loss_markers`) — read-side consumption would silently
        // swallow a failure before the owner can drop its `ts_updates`
        // for the lost PV. (Write failures during this read-side pass
        // are still recorded in `evicted_with_loss` by
        // `flush_dirty_writers` — they just aren't drained here.)
        let outcome = self.flush_dirty_writers();
        if !outcome.failed.is_empty() {
            anyhow::bail!(
                "{} writer flush(es) failed (first pv={})",
                outcome.failed.len(),
                outcome.failed[0],
            );
        }
        Ok(())
    }

    fn loss_epoch(&self, pv: &str) -> u64 {
        PlainPbStoragePlugin::loss_epoch(self, pv)
    }

    async fn sync_pv_durable(&self, pv: &str, since: u64) -> anyhow::Result<()> {
        let files = list_pv_pb_files(&self.root_folder, pv)?;
        for path in &files {
            self.sync_partition(pv, path)
                .with_context(|| format!("syncing {path:?}"))?;
        }
        // Appends make a PV's directories without syncing them: each
        // level's entry is made durable in the one above, up to the root.
        let mut level = files.first().and_then(|path| path.parent());
        while let Some(dir) = level.filter(|dir| *dir != self.root_folder) {
            let parent = dir.parent();
            if let Some(parent) = parent {
                Self::sync_dir(parent).with_context(|| format!("syncing {parent:?}"))?;
            }
            level = parent;
        }
        if PlainPbStoragePlugin::loss_epoch(self, pv) != since {
            anyhow::bail!("{pv}'s writer lost bytes since its appends began");
        }
        Ok(())
    }

    async fn flush_ingest_writes(&self) -> anyhow::Result<IngestFlushResult> {
        // Report ONLY the failures THIS pass produced. The accumulated
        // loss queue (`evicted_with_loss`) is deliberately NOT drained
        // here — draining is owned exclusively by the flush owner via
        // `take_loss_markers`, which it calls from its own context only
        // after observing this call's success.
        //
        // Why the split (over-commit closure): the engine runs this
        // method inside a `spawn_blocking` task it abandons on timeout.
        // A `spawn_blocking` body keeps running to completion even after
        // its JoinHandle is dropped, so if the drain lived here an
        // abandoned-but-late flush would empty the queue and its result
        // would be discarded — the owner would never learn those PVs
        // lost bytes, and the next clean flush would commit a stale
        // `last_event` for them. Keeping the drain in the owner's
        // success path makes marker consumption atomic with acting on
        // it; a timed-out/panicked flush consumes nothing.
        //
        // `failed` still includes this-cycle flush failures, which
        // `flush_dirty_writers` ALSO recorded into the queue — so the
        // owner's `take_loss_markers` re-surfaces them and the engine
        // dedupes. (Keeping them in `failed` preserves the direct
        // contract that this pass's own flush errors are visible to the
        // immediate caller, e.g. read-side `flush_writes`.)
        let outcome = self.flush_dirty_writers();
        Ok(IngestFlushResult {
            failed: outcome.failed,
            deferred: outcome.deferred,
        })
    }

    /// Drain the dirty-write loss queue. See the trait method's
    /// single-owner invariant: only the engine's flush owner calls
    /// this, only on the observed-success path. `mem::take` hands the
    /// owner exactly the set present at drain time; any loss recorded
    /// after this returns stays queued for the next cycle.
    fn take_loss_markers(&self) -> Vec<String> {
        let mut ev = self
            .evicted_with_loss
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *ev)
    }

    fn stores_for_pv(&self, pv: &str) -> anyhow::Result<Vec<StoreSummary>> {
        let files = list_pv_pb_files(&self.root_folder, pv).unwrap_or_default();
        let count = files.len() as u64;
        let bytes: u64 = files
            .iter()
            .filter_map(|p| std::fs::metadata(p).ok())
            .map(|m| m.len())
            .sum();
        Ok(vec![StoreSummary {
            name: self.plugin_name.clone(),
            root_folder: self.root_folder.clone(),
            granularity: self.granularity,
            pv_file_count: Some(count),
            pv_size_bytes: Some(bytes),
            total_size_bytes: None,
            total_files: None,
        }])
    }

    async fn appliance_metrics(&self) -> anyhow::Result<Vec<StoreSummary>> {
        let root = self.root_folder.clone();
        let (total_files, total_size) =
            tokio::task::spawn_blocking(move || total_pb_stats(&root)).await?;
        Ok(vec![StoreSummary {
            name: self.plugin_name.clone(),
            root_folder: self.root_folder.clone(),
            granularity: self.granularity,
            pv_file_count: None,
            pv_size_bytes: None,
            total_size_bytes: Some(total_size),
            total_files: Some(total_files),
        }])
    }

    fn store_roots(&self) -> Vec<(String, PathBuf)> {
        vec![(self.plugin_name.clone(), self.root_folder.clone())]
    }

    async fn convert_pv_type(&self, pv: &str, new_type: ArchDbType) -> anyhow::Result<u64> {
        // Same three-phase slot handling as delete_pv_data / rename_pv:
        // tombstone so a concurrent append bails while partitions are
        // being replaced, and drop the cached writer — its fd would
        // otherwise keep pointing at the replaced inode. The RAII guard
        // un-tombstones on every return path.
        let _cleanup = TombstoneCleanupGuard {
            plugin: self,
            pv: pv.to_string(),
        };
        self.tombstone(pv, |cached| {
            let _ = self.drop_dirty_writer(pv, cached);
        });

        let files = list_pv_pb_files(&self.root_folder, pv)?;
        let mut converted = 0u64;
        for path in files {
            let pv = pv.to_string();
            let rewritten =
                tokio::task::spawn_blocking(move || convert_partition_file(&path, &pv, new_type))
                    .await??;
            if rewritten {
                converted += 1;
            }
        }
        Ok(converted)
    }

    async fn rename_pv(&self, from: &str, to: &str) -> anyhow::Result<u64> {
        // Tombstone `from` while its partitions are copied (see
        // delete_pv_data for the race); the guard un-tombstones it on
        // every return path, and `from` keeps its data afterwards.
        let _cleanup = TombstoneCleanupGuard {
            plugin: self,
            pv: from.to_string(),
        };
        self.tombstone(from, |cached| {
            // Flush so the copies carry the source's buffered
            // samples; a failed flush records loss for `from`.
            let _ = self.drop_dirty_writer(from, cached);
        });
        // Defensive: clear any stale destination writer before
        // the copies land in the dest's path namespace. Dest is NOT
        // tombstoned — `to` is a live PV after this returns, and
        // future appends to it are legal.
        self.lock_slot(to, |slot| {
            if let Some(cached) = slot.writer.take() {
                let _ = self.drop_dirty_writer(to, cached);
            }
        });

        let from_files = list_pv_pb_files(&self.root_folder, from)?;
        if from_files.is_empty() {
            return Ok(0);
        }
        let from_key = pv_name_to_key(from);
        let from_leaf = from_key.rsplit('/').next().unwrap_or(&from_key).to_string();
        let to_key = pv_name_to_key(to);
        let to_leaf = to_key.rsplit('/').next().unwrap_or(&to_key).to_string();

        let (to_dir_part, _) = pv_file_parts(to);
        let to_dir = self.root_folder.join(&to_dir_part);
        if !to_dir.as_os_str().is_empty() {
            if self.fsync_on_flush {
                // Sync the whole chain (create_dir_all_synced is
                // idempotent and never infers durability from exists()):
                // a live append to `to` can be creating this dir
                // concurrently, so an exists()-gated skip could leave an
                // ancestor entry non-durable under a committed `to`.
                self.create_dir_all_synced(&to_dir)?;
            } else if !to_dir.exists() {
                std::fs::create_dir_all(&to_dir)?;
            }
        }

        // Plan every copy first and refuse if any destination already
        // exists (a stale earlier rename, a manual copy, a registry/disk
        // skew the API's registry-only guard cannot see), so a refusal
        // writes nothing under `to`.
        let mut planned: Vec<(PathBuf, PathBuf)> = Vec::with_capacity(from_files.len());
        for src in from_files {
            let file_name = src
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or_else(|| anyhow::anyhow!("non-utf8 filename: {src:?}"))?;
            // file is "{from_leaf}:{partition}.pb" — replace the leaf prefix.
            let suffix = file_name
                .strip_prefix(&from_leaf)
                .and_then(|s| s.strip_prefix(':'))
                .ok_or_else(|| {
                    anyhow::anyhow!("filename {file_name} did not match expected PV leaf")
                })?;
            let dst = to_dir.join(format!("{to_leaf}:{suffix}"));
            if dst.try_exists()? {
                anyhow::bail!(
                    "rename {from} -> {to}: destination partition {dst:?} already \
                     exists; refusing to overwrite it"
                );
            }
            planned.push((src, dst));
        }
        let to_name = to.to_string();
        let fsync = self.fsync_on_flush;
        let copied =
            tokio::task::spawn_blocking(move || copy_partitions_as(&planned, &to_name, fsync))
                .await??;

        // Durability (destination): the copies added new directory
        // entries in to_dir. Persist them before returning success — the
        // caller commits `to`'s registry row on success, so a non-durable
        // dest entry under a committed `to` would over-commit across a
        // power loss (the FATAL class). No-op when fsync_on_flush is off.
        if self.fsync_on_flush && !to_dir.as_os_str().is_empty() {
            Self::sync_dir(&to_dir)?;
        }
        Ok(copied)
    }
}

/// Sum sizes and counts of `.pb` files under `root` recursively. Errors are
/// logged and ignored so a single unreadable file doesn't poison the metric.
fn total_pb_stats(root: &Path) -> (u64, u64) {
    fn walk(p: &Path, files: &mut u64, bytes: &mut u64) {
        let entries = match std::fs::read_dir(p) {
            Ok(e) => e,
            Err(_) => return,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, files, bytes);
            } else if path.extension().and_then(|e| e.to_str()) == Some("pb") {
                *files += 1;
                if let Ok(meta) = entry.metadata() {
                    *bytes += meta.len();
                }
            }
        }
    }
    let mut files = 0u64;
    let mut bytes = 0u64;
    if root.exists() {
        walk(root, &mut files, &mut bytes);
    }
    (files, bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A header that cannot be READ is not a corrupt header: the stat
    /// and the open/read error paths must propagate and leave the
    /// file untouched, not truncate it.
    #[cfg(unix)]
    #[test]
    fn partition_header_io_error_propagates_without_truncating() {
        let dir = tempfile::tempdir().unwrap();

        // stat error (ELOOP): a self-referential symlink.
        let looped = dir.path().join("loop:2024.pb");
        std::os::unix::fs::symlink(&looped, &looped).unwrap();
        let err = partition_header(&looped).expect_err("ELOOP must propagate");
        assert!(
            err.to_string().contains("stat"),
            "unexpected error: {err:#}"
        );
        assert!(
            std::fs::symlink_metadata(&looped).is_ok(),
            "symlink must survive an unreadable-header probe"
        );

        // read error (EISDIR): a directory in the partition's place.
        // `File::open` succeeds on a directory; the header read fails.
        let dirp = dir.path().join("dir:2024.pb");
        std::fs::create_dir(&dirp).unwrap();
        std::fs::write(dirp.join("marker"), b"x").unwrap();
        assert!(
            std::fs::metadata(&dirp).unwrap().len() > 0,
            "test premise: a non-empty directory reports a non-zero size"
        );
        let err = partition_header(&dirp).expect_err("EISDIR must propagate");
        assert!(
            err.to_string().contains("cannot read PB header"),
            "unexpected error: {err:#}"
        );
        assert!(
            dirp.join("marker").exists(),
            "directory must survive an unreadable-header probe"
        );
    }

    /// The one case that MAY truncate: bytes were read and the header
    /// does not decode.
    #[test]
    fn partition_header_truncates_only_undecodable_header() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad:2024.pb");
        std::fs::write(&path, b"\xff\xff\xffnot a payload info\n").unwrap();
        assert!(partition_header(&path).unwrap().is_none());
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
    }

    /// Java ConvertPVNameToKey with the default separators `[\:\-]`:
    /// both become a directory level, and the partition follows the
    /// `:` terminator.
    #[test]
    fn pv_name_to_key_follows_java_separators() {
        for (pv, key) in [
            ("SIM:Sine", "SIM/Sine"),
            ("BL01-ID:CAM-1:Gain", "BL01/ID/CAM/1/Gain"),
            ("A--B", "A/B"),
            ("A-", "A/"),
            ("PLAIN", "PLAIN"),
        ] {
            assert_eq!(pv_name_to_key(pv), key, "key of {pv:?}");
        }
        let plugin =
            PlainPbStoragePlugin::new("t", PathBuf::from("/root"), PartitionGranularity::Hour);
        let ts = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_718_445_600);
        assert_eq!(
            plugin.file_path_for("BL01-ID:CAM-1", ts),
            PathBuf::from("/root/BL01/ID/CAM/1:2024_06_15_10.pb")
        );
    }

    /// A name whose Java key would climb out of its directory, or out of
    /// the root, never reaches the filesystem as such.
    #[test]
    fn pv_name_to_key_never_escapes_the_root() {
        for pv in ["A-..-B", "A:-.:B", "X-..-..-..-etc"] {
            let key = pv_name_to_key(pv);
            assert!(key.starts_with("__invalid__/"), "{pv:?} → {key:?}");
            assert!(
                !key.split('/').any(|c| c == ".." || c == "."),
                "{pv:?} → {key:?}"
            );
        }
    }

    /// A legacy file whose destination is taken stays put and is
    /// reported.
    #[test]
    fn migrate_legacy_keys_never_overwrites() {
        use crate::types::ArchiverValue;

        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("STS", dir.path().to_path_buf(), PartitionGranularity::Hour);
        let ts = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_718_445_600);
        let sample = |v| ArchiverSample::new(ts, ArchiverValue::ScalarDouble(v));

        let legacy = dir.path().join("BL/CAM-2:2024_06_15_10.pb");
        let current = plugin.file_path_for("BL:CAM-2", ts);
        PlainPbStoragePlugin::write_partition_for_test(&legacy, "BL:CAM-2", &[sample(1.0)]);
        PlainPbStoragePlugin::write_partition_for_test(&current, "BL:CAM-2", &[sample(2.0)]);
        let legacy_ckpt = dir.path().join("BL/CAM-2:2024_06_15_10.pb.etl_ckpt");
        std::fs::write(&legacy_ckpt, "0\n0\nCAM-2:2024_06_15_09.pb\n").unwrap();
        let before: Vec<Vec<u8>> = [&legacy, &current]
            .iter()
            .map(|p| std::fs::read(p).unwrap())
            .collect();

        assert_eq!(
            plugin
                .migrate_legacy_keys(&["BL:CAM-2".to_string()])
                .unwrap(),
            KeyMigration {
                moved: 0,
                refused: vec![legacy.clone(), legacy_ckpt.clone()],
                colliding: Vec::new(),
            }
        );
        assert!(legacy_ckpt.exists());
        assert!(
            !dir.path()
                .join("BL/CAM/2:2024_06_15_10.pb.etl_ckpt")
                .exists()
        );
        let after: Vec<Vec<u8>> = [&legacy, &current]
            .iter()
            .map(|p| std::fs::read(p).unwrap())
            .collect();
        assert_eq!(after, before, "no file was moved or overwritten");
    }

    /// PVs whose legacy keys share a directory each take their own files
    /// from it, a leaf that begins another's included.
    #[test]
    fn migrate_legacy_keys_moves_each_pv_of_a_shared_directory_its_own_files() {
        use crate::types::ArchiverValue;

        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("STS", dir.path().to_path_buf(), PartitionGranularity::Hour);
        let ts = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_718_445_600);
        let pvs = ["BL:CAM-2", "BL:CAM-20", "BL:CAM-3"].map(String::from);
        for (i, pv) in pvs.iter().enumerate() {
            let leaf = pv.strip_prefix("BL:").unwrap();
            PlainPbStoragePlugin::write_partition_for_test(
                &dir.path().join(format!("BL/{leaf}:2024_06_15_10.pb")),
                pv,
                &[ArchiverSample::new(
                    ts,
                    ArchiverValue::ScalarDouble(i as f64),
                )],
            );
        }
        let other = dir.path().join("BL/OTHER:2024_06_15_10.pb");
        std::fs::write(&other, b"").unwrap();

        let report = plugin.migrate_legacy_keys(&pvs).unwrap();

        assert_eq!(report.moved, 3);
        for (i, pv) in pvs.iter().enumerate() {
            let path = plugin.file_path_for(pv, ts);
            let mut reader = crate::storage::plainpb::reader::PbFileReader::open(&path).unwrap();
            assert_eq!(reader.description().pv_name, *pv);
            let sample = reader.next_event().unwrap().unwrap();
            assert_eq!(sample.value, ArchiverValue::ScalarDouble(i as f64), "{pv}");
        }
        assert!(other.exists());
    }

    /// While two registered PVs share a key, no PV's files move, so the
    /// previous release still finds them all.
    #[test]
    fn migrate_legacy_keys_moves_nothing_while_two_pvs_share_a_key() {
        use crate::types::ArchiverValue;

        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("STS", dir.path().to_path_buf(), PartitionGranularity::Hour);
        let ts = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_718_445_600);
        let sample = ArchiverSample::new(ts, ArchiverValue::ScalarDouble(1.0));
        let unshared = dir.path().join("BL/CAM-2:2024_06_15_10.pb");
        PlainPbStoragePlugin::write_partition_for_test(
            &unshared,
            "BL:CAM-2",
            std::slice::from_ref(&sample),
        );
        let shared = dir.path().join("X/Y-Z:2024_06_15_10.pb");
        PlainPbStoragePlugin::write_partition_for_test(&shared, "X:Y-Z", &[sample]);

        let pvs = ["BL:CAM-2", "X:Y-Z", "X:Y:Z"].map(String::from);
        assert_eq!(
            plugin.migrate_legacy_keys(&pvs).unwrap(),
            KeyMigration {
                moved: 0,
                refused: Vec::new(),
                colliding: vec!["X:Y-Z".to_string()],
            }
        );
        assert!(unshared.exists() && shared.exists());
    }

    #[tokio::test]
    async fn truncate_partition_discards_dirty_writer_without_loss() {
        use crate::types::ArchiverValue;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("STS", dir.path().to_path_buf(), PartitionGranularity::Hour);
        let ts = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let sample = ArchiverSample::new(ts, ArchiverValue::ScalarDouble(1.0));
        let dbr = sample.value.db_type();

        // Two appends leave a DIRTY (unflushed) cached writer on D.
        plugin.append_event("PV:X", dbr, &sample).await.unwrap();
        plugin.append_event("PV:X", dbr, &sample).await.unwrap();
        let d = plugin.file_path_for("PV:X", ts);
        assert!(d.exists());

        // Truncate to 0 while the writer is still dirty.
        plugin.truncate_partition("PV:X", &d, 0).unwrap();

        // The dirty buffer was DISCARDED, not surfaced as loss — an
        // intentional truncate is not archive loss.
        assert!(
            plugin.take_loss_markers().is_empty(),
            "intentional truncate must not record a dirty-loss marker"
        );
        assert_eq!(std::fs::metadata(&d).unwrap().len(), 0);

        // The slot no longer holds a writer on the truncated path: a fresh
        // append reopens the file rather than writing at a stale offset.
        plugin.append_event("PV:X", dbr, &sample).await.unwrap();
        plugin.flush_writes().await.unwrap();
        assert!(std::fs::metadata(&d).unwrap().len() > 0);
    }

    #[tokio::test]
    async fn truncate_partition_absent_file_len_zero_is_ok() {
        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("MTS", dir.path().to_path_buf(), PartitionGranularity::Day);
        let missing = dir.path().join("PV:X:2024_01_01.pb");
        // No file yet, target length 0 — idempotent no-op.
        plugin.truncate_partition("PV:X", &missing, 0).unwrap();
        assert!(!missing.exists());
    }

    #[tokio::test]
    async fn remove_moved_partition_if_len_gates_on_length_and_dirtiness() {
        use crate::types::ArchiverValue;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("STS", dir.path().to_path_buf(), PartitionGranularity::Hour);
        let base = 1_700_000_000;
        let mk = |i: u64| {
            ArchiverSample::new(
                SystemTime::UNIX_EPOCH + Duration::from_secs(base + i),
                ArchiverValue::ScalarDouble(i as f64),
            )
        };
        let dbr = mk(0).value.db_type();
        let pv = "PV:X";

        // A clean partition of length N (the "copied" length).
        for i in 0..5 {
            plugin.append_event(pv, dbr, &mk(i)).await.unwrap();
        }
        plugin.flush_writes().await.unwrap();
        let path = plugin.file_path_for(pv, mk(0).timestamp);
        let n = std::fs::metadata(&path).unwrap().len();

        // GROWN: a concurrent backfill appended + flushed a late sample, so
        // on-disk length now exceeds the copied length → refuse to delete.
        plugin.append_event(pv, dbr, &mk(5)).await.unwrap();
        plugin.flush_writes().await.unwrap();
        assert!(std::fs::metadata(&path).unwrap().len() > n);
        assert!(
            !plugin.remove_moved_partition_if_len(pv, &path, n).unwrap(),
            "grown source (uncopied tail) must NOT be deleted"
        );
        assert!(path.exists(), "kept on length mismatch");

        // DIRTY: an unflushed buffered append leaves on-disk length at the
        // grown value but a dirty writer → still refuse.
        let grown = std::fs::metadata(&path).unwrap().len();
        plugin.append_event(pv, dbr, &mk(6)).await.unwrap(); // dirty, unflushed
        assert!(
            !plugin
                .remove_moved_partition_if_len(pv, &path, grown)
                .unwrap(),
            "live/dirty source must NOT be deleted even if on-disk length matches"
        );
        assert!(path.exists());

        // UNCHANGED: flush so the writer is clean, then gate on the exact
        // current length → deletes.
        plugin.flush_writes().await.unwrap();
        let cur = std::fs::metadata(&path).unwrap().len();
        assert!(
            plugin
                .remove_moved_partition_if_len(pv, &path, cur)
                .unwrap(),
            "unchanged, durably-copied source is deleted"
        );
        assert!(!path.exists(), "removed on exact-length match");

        // ABSENT: idempotent success regardless of expected length.
        assert!(
            plugin
                .remove_moved_partition_if_len(pv, &path, 999)
                .unwrap(),
            "already-absent path is idempotent success"
        );
    }

    #[tokio::test]
    async fn remove_moved_partition_if_len_unlink_durable_regardless_of_config() {
        // Round-8 Finding 1 + finding #9 R9-B2 (durability ordering, decoupled).
        // The ETL commit removes the source BEFORE the guarding dest checkpoint,
        // and the checkpoint removal is dir-fsync'd UNCONDITIONALLY; so the
        // source unlink must ALSO fsync its parent dir unconditionally, else a
        // crash on independent source/dest filesystems could persist the
        // checkpoint removal while the source unlink reverts → the source
        // reappears with no guard and is blind re-copied (a duplicate). Because
        // both are now decoupled from `fsync_on_flush`, this runs under the
        // DEFAULT config (fsync_on_flush = false) — the config where the
        // fsync-on-unlink previously did NOT happen and the ordering could
        // invert. The crash-ordering itself is not observable in a unit test;
        // this exercises the now-unconditional fsync-on-unlink path end-to-end
        // (real parent dir, no error, file actually gone).
        use crate::types::ArchiverValue;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        // DEFAULT config: no `.with_fsync_on_flush(true)`. The unlink still
        // fsyncs because ETL idempotency durability is decoupled from the data
        // policy.
        let plugin =
            PlainPbStoragePlugin::new("STS", dir.path().to_path_buf(), PartitionGranularity::Hour);
        let base = 1_700_000_000;
        let mk = |i: u64| {
            ArchiverSample::new(
                SystemTime::UNIX_EPOCH + Duration::from_secs(base + i),
                ArchiverValue::ScalarDouble(i as f64),
            )
        };
        let dbr = mk(0).value.db_type();
        let pv = "PV:X";

        for i in 0..5 {
            plugin.append_event(pv, dbr, &mk(i)).await.unwrap();
        }
        plugin.flush_writes().await.unwrap();
        let path = plugin.file_path_for(pv, mk(0).timestamp);
        let cur = std::fs::metadata(&path).unwrap().len();

        // Exact-length, clean → durable unlink (fsyncs the STS partition dir
        // even under the default config).
        assert!(
            plugin
                .remove_moved_partition_if_len(pv, &path, cur)
                .unwrap(),
            "unchanged source deleted (durable unlink, default config)"
        );
        assert!(!path.exists(), "removed, and the removal was dir-fsync'd");

        // Idempotent success once already gone (no double-fsync error).
        assert!(
            plugin
                .remove_moved_partition_if_len(pv, &path, cur)
                .unwrap(),
            "already-absent is idempotent success"
        );
    }

    #[tokio::test]
    async fn sync_partition_durable_persists_copy_under_default_config() {
        // finding #9 R10: the ETL copy's dest DATA must be durable before the
        // (now unconditionally durable) source delete, independent of
        // fsync_on_flush — else a power loss after the delete loses the
        // relocated copy (already-archived history), which no source remains to
        // re-copy. The fsync itself is not observable in a unit test; this runs
        // under the DEFAULT config (fsync_on_flush = false) and exercises the
        // flush + sync_all + parent-dir-fsync path end-to-end: no error, data
        // intact, and an absent path is idempotent success.
        use crate::types::ArchiverValue;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        // DEFAULT config: no `.with_fsync_on_flush(true)`. The partition is
        // still durably synced because ETL copy durability is decoupled from
        // the data policy.
        let plugin =
            PlainPbStoragePlugin::new("MTS", dir.path().to_path_buf(), PartitionGranularity::Day);
        let base = 1_700_000_000;
        let mk = |i: u64| {
            ArchiverSample::new(
                SystemTime::UNIX_EPOCH + Duration::from_secs(base + i),
                ArchiverValue::ScalarDouble(i as f64),
            )
        };
        let dbr = mk(0).value.db_type();
        let pv = "PV:X";
        for i in 0..5 {
            plugin.append_event(pv, dbr, &mk(i)).await.unwrap();
        }
        let path = plugin.file_path_for(pv, mk(0).timestamp);

        // Cached-writer path: a dirty writer is still open on `path`; the sync
        // flushes its buffer to the file, then fsyncs file + dir.
        plugin.sync_partition_durable(pv, &path, 0).unwrap();
        assert!(path.exists(), "partition present after durable sync");
        let len_after = std::fs::metadata(&path).unwrap().len();
        assert!(len_after > 0, "copied bytes are on disk after durable sync");

        // Re-sync is a no-op-safe repeat (buffer already flushed): still Ok,
        // length unchanged.
        plugin.sync_partition_durable(pv, &path, 0).unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            len_after,
            "re-sync does not change the file"
        );

        // Absent path (no cached writer, File::open NotFound) → idempotent Ok.
        let missing = plugin.file_path_for(pv, mk(10_000_000).timestamp);
        assert!(!missing.exists());
        plugin.sync_partition_durable(pv, &missing, 0).unwrap();
    }

    /// A loss of a PV's buffered bytes met by any flush, here one landing
    /// in a deleted file, fails a durable sync of bytes written since.
    /// A PV's slot taken out of the map while an append and a moved
    /// partition's delete wait on it, the delete meanwhile met by a dirty
    /// writer in the map's new slot.
    async fn retire_under(
        wait: impl FnOnce(&PlainPbStoragePlugin, &Path) -> std::io::Result<bool> + Send,
        write_meanwhile: bool,
    ) -> (std::io::Result<bool>, Vec<SystemTime>) {
        use crate::types::ArchiverValue;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("STS", dir.path().to_path_buf(), PartitionGranularity::Hour);
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let first = ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0));
        let second = ArchiverSample::new(at + Duration::from_secs(1), first.value.clone());
        let (pv, dbr) = ("PV:Slot", first.value.db_type());
        let path = plugin.file_path_for(pv, at);
        plugin.append_event(pv, dbr, &first).await.unwrap();
        plugin.flush_writes().await.unwrap();

        let left = plugin.slot_for(pv);
        let waited = std::thread::scope(|scope| {
            let mut held = left.lock().unwrap();
            let waiting = scope.spawn(|| wait(&plugin, &path));
            std::thread::sleep(Duration::from_millis(100));
            if let Some(cached) = held.writer.take() {
                let (_file, _buffered) = cached.writer.into_parts();
            }
            plugin.retire(pv, &mut held);
            if write_meanwhile {
                plugin
                    .write_cached(&path, pv, dbr, &second, &AppendMeta::default())
                    .unwrap();
            }
            drop(held);
            waiting.join().unwrap()
        });
        plugin.flush_writes().await.unwrap();
        let mut stamps = Vec::new();
        if let Ok(mut reader) = PbFileReader::open(&path) {
            while let Some(sample) = reader.next_event().unwrap() {
                stamps.push(sample.timestamp);
            }
        }
        drop(left);
        (waited, stamps)
    }

    /// An append waiting on a slot that leaves the map writes in the
    /// map's slot, where a flush finds it.
    #[tokio::test]
    async fn an_append_writes_where_a_flush_finds_it() {
        use crate::types::ArchiverValue;
        use std::time::Duration;

        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_001);
        let (wrote, stamps) = retire_under(
            |plugin, path| {
                let sample = ArchiverSample::new(at, ArchiverValue::ScalarDouble(2.0));
                let dbr = sample.value.db_type();
                plugin
                    .write_cached(path, "PV:Slot", dbr, &sample, &AppendMeta::default())
                    .map(|()| true)
                    .map_err(std::io::Error::other)
            },
            false,
        )
        .await;
        assert!(wrote.unwrap());
        assert_eq!(stamps.last(), Some(&at), "{stamps:?}");
    }

    /// A moved partition's delete waiting on a slot that leaves the map
    /// keeps the partition a writer of the map's slot is dirty on.
    #[tokio::test]
    async fn a_moved_partition_is_kept_under_the_maps_dirty_writer() {
        let (removed, stamps) = retire_under(
            |plugin, path| plugin.remove_moved_partition("PV:Slot", path),
            true,
        )
        .await;
        assert!(!removed.unwrap());
        assert_eq!(stamps.len(), 2, "{stamps:?}");
    }

    /// Deleting a PV's data takes its ETL sidecars with it.
    #[tokio::test]
    async fn delete_pv_data_leaves_nothing_under_the_key() {
        use crate::types::ArchiverValue;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("MTS", dir.path().to_path_buf(), PartitionGranularity::Day);
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let sample = ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0));
        let pv = "PV:Deleted";
        plugin
            .append_event(pv, sample.value.db_type(), &sample)
            .await
            .unwrap();
        plugin.flush_writes().await.unwrap();
        let path = plugin.file_path_for(pv, at);
        std::fs::write(path.with_extension("pb.etl_ckpt"), "copying").unwrap();
        std::fs::write(path.with_extension("pb.etl_done"), "").unwrap();

        assert_eq!(plugin.delete_pv_data(pv).await.unwrap(), 1);
        let key = pv_name_to_key(pv);
        for ext in [".pb", ".pb.etl_ckpt", ".pb.etl_done"] {
            let left = list_key_files(dir.path(), &key, ext).unwrap();
            assert!(left.is_empty(), "{left:?}");
        }
    }

    /// `sync_pv_durable` syncs every directory level of a PV up to the
    /// root, as appends made them unsynced: a level it cannot open fails
    /// it.
    #[cfg(unix)]
    #[tokio::test]
    async fn sync_pv_durable_syncs_every_level_up_to_the_root() {
        use crate::types::ArchiverValue;
        use std::os::unix::fs::PermissionsExt;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("STS", dir.path().to_path_buf(), PartitionGranularity::Hour);
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let sample = ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0));
        let pv = "BL01:ID:Gain";
        plugin
            .append_event(pv, sample.value.db_type(), &sample)
            .await
            .unwrap();
        let since = StoragePlugin::loss_epoch(&plugin, pv);
        StoragePlugin::sync_pv_durable(&plugin, pv, since)
            .await
            .unwrap();

        // Searchable, so the PV's files are reached, but not readable.
        let top = dir.path().join("BL01");
        assert!(plugin.file_path_for(pv, at).starts_with(top.join("ID")));
        std::fs::set_permissions(&top, std::fs::Permissions::from_mode(0o311)).unwrap();
        if std::fs::File::open(&top).is_ok() {
            eprintln!("skipped: root opens a mode-311 directory");
            return;
        }
        let synced = StoragePlugin::sync_pv_durable(&plugin, pv, since).await;
        std::fs::set_permissions(&top, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(synced.is_err());
    }

    /// `sync_pv_durable` puts a PV's buffered bytes in its files and fails
    /// for a loss on its own writer since `since`, not on another PV's.
    #[tokio::test]
    async fn sync_pv_durable_answers_for_its_pv_alone() {
        use crate::types::ArchiverValue;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("STS", dir.path().to_path_buf(), PartitionGranularity::Hour);
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let sample = ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0));
        let dbr = sample.value.db_type();
        let sync = |pv, since| StoragePlugin::sync_pv_durable(&plugin, pv, since);

        // Another PV's writer loses its bytes.
        plugin.append_event("PV:Other", dbr, &sample).await.unwrap();
        std::fs::remove_file(plugin.file_path_for("PV:Other", at)).unwrap();
        assert!(plugin.flush_writes().await.is_err());

        let since = StoragePlugin::loss_epoch(&plugin, "PV:Mine");
        let later = ArchiverSample::new(at + Duration::from_secs(7200), sample.value.clone());
        plugin.append_event("PV:Mine", dbr, &sample).await.unwrap();
        plugin.append_event("PV:Mine", dbr, &later).await.unwrap();
        sync("PV:Mine", since).await.unwrap();
        for at in [at, later.timestamp] {
            let len = std::fs::metadata(plugin.file_path_for("PV:Mine", at))
                .unwrap()
                .len();
            assert!(len > 0, "{at:?}'s partition holds its sample");
        }

        plugin.push_loss_marker_for_test("PV:Mine");
        assert!(sync("PV:Mine", since).await.is_err());
    }

    #[tokio::test]
    async fn sync_partition_durable_fails_after_a_loss_since_the_writes_began() {
        use crate::types::ArchiverValue;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("MTS", dir.path().to_path_buf(), PartitionGranularity::Day);
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let sample = ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0));
        let (pv, dbr) = ("PV:X", sample.value.db_type());
        let path = plugin.file_path_for(pv, at);

        let since = plugin.loss_epoch(pv);
        plugin.append_event(pv, dbr, &sample).await.unwrap();
        plugin.flush_pv_for_read(pv).unwrap();
        plugin.append_event(pv, dbr, &sample).await.unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(
            plugin.flush_writes().await.is_err(),
            "the flush met the loss"
        );
        assert!(plugin.sync_partition_durable(pv, &path, since).is_err());
        let now = plugin.loss_epoch(pv);
        assert_eq!(now, since + 1);
        plugin.sync_partition_durable(pv, &path, now).unwrap();
    }

    #[test]
    fn etl_sidecar_create_makes_missing_dir_and_remove_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("MTS", dir.path().to_path_buf(), PartitionGranularity::Day);
        // A brand-new dest partition's directory does not exist yet; the
        // sidecar must be creatable BEFORE any append, so create_etl_sidecar
        // creates the directory itself.
        let ckpt = dir.path().join("sub/PV:X:2024_01_01.pb.etl_ckpt");
        assert!(!ckpt.parent().unwrap().exists());
        plugin
            .create_etl_sidecar(&ckpt, b"42\nPV:X:2024_01_01_00.pb\n")
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(&ckpt).unwrap(),
            "42\nPV:X:2024_01_01_00.pb\n"
        );

        // O_EXCL: a second create over an existing sidecar is an error.
        assert!(plugin.create_etl_sidecar(&ckpt, b"x").is_err());

        // Remove is durable and idempotent — a second remove of an
        // already-absent sidecar is success.
        plugin.remove_etl_sidecar(&ckpt).unwrap();
        assert!(!ckpt.exists());
        plugin.remove_etl_sidecar(&ckpt).unwrap();
    }

    #[test]
    fn overwrite_etl_sidecar_replaces_in_place_and_leaves_no_temp() {
        let dir = tempfile::tempdir().unwrap();
        let plugin =
            PlainPbStoragePlugin::new("MTS", dir.path().to_path_buf(), PartitionGranularity::Day);
        let ckpt = dir.path().join("sub/PV:X:2024_01_01.pb.etl_ckpt");

        // Establish a `copying` checkpoint, then transition it to `committed`
        // via the atomic overwrite (create_etl_sidecar's O_EXCL would refuse
        // the existing file — overwrite is the only in-place replace).
        plugin
            .create_etl_sidecar(&ckpt, b"copying\n0\nPV:X:2024_01_01_00.pb\n\n")
            .unwrap();
        plugin
            .overwrite_etl_sidecar(&ckpt, b"committed\n0\nPV:X:2024_01_01_00.pb\n\n")
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(&ckpt).unwrap(),
            "committed\n0\nPV:X:2024_01_01_00.pb\n\n",
            "overwrite replaced the contents in place"
        );

        // The write-temp must not be left behind (it would confuse a directory
        // scan and waste inodes).
        let tmp = dir.path().join("sub/PV:X:2024_01_01.pb.etl_ckpt.tmp");
        assert!(!tmp.exists(), "temp file renamed away, not leaked");

        // Overwrite also works when the target does not exist yet (create).
        let fresh = dir.path().join("sub/PV:Y:2024_01_01.pb.etl_ckpt");
        plugin
            .overwrite_etl_sidecar(&fresh, b"committed\n7\nPV:Y\n\n")
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(&fresh).unwrap(),
            "committed\n7\nPV:Y\n\n"
        );
    }
}
