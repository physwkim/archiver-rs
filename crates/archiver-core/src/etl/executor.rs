use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tokio::time::interval;
use tracing::{debug, error, info, warn};

// Java parity (3daedae): f.get() without a timeout hung indefinitely on
// slow NFS. Use 24 h as the default, matching Java's chosen bound.
const DEFAULT_MOVE_TIMEOUT: Duration = Duration::from_secs(24 * 3600);

use crate::etl::pv_locks::{PvFileLocks, PvFilesHeld};
use crate::registry::{PvRegistry, PvStatus};
use crate::storage::partition::{PartitionGranularity, partition_start};
use crate::storage::plainpb::reader::PbFileReader;
use crate::storage::plainpb::{
    PlainPbStoragePlugin, list_pv_ckpt_files, list_pv_done_markers, list_pv_pb_files_pub,
};
use crate::storage::traits::{AppendMeta, EventStream, StoragePlugin};

/// A PV whose ETL failed in the latest run: its error, and how many runs
/// in a row failed, since when.
#[derive(Debug, Clone, PartialEq)]
pub struct EtlFailure {
    pub error: String,
    pub runs: u64,
    pub since: SystemTime,
    pub last: SystemTime,
}

/// ETL executor — periodically moves data from source tier to destination tier.
pub struct EtlExecutor {
    source: Arc<PlainPbStoragePlugin>,
    dest: Arc<PlainPbStoragePlugin>,
    /// How often to run ETL (seconds).
    period_secs: u64,
    /// Number of partitions to hold in source before moving.
    hold: u32,
    /// Number of partitions to gather (move out) at once.
    gather: u32,
    /// Per-file move timeout (Java parity 3daedae).
    move_timeout: Duration,
    /// Optional PV registry — when present, paused PVs are skipped
    /// (Java parity 92db337).
    pv_registry: Option<Arc<PvRegistry>>,
    /// The locks on PVs' files, one set shared by the whole ETL chain and
    /// mgmt (`main.rs`). A move holds its PV's lock throughout: two moves
    /// into one aggregating dest partition, or `STS→MTS` appending to an
    /// MTS partition that `MTS→LTS` is reading and then deleting, would
    /// otherwise lose or duplicate samples. Each such pair works on one
    /// PV's files, so a lock per PV is enough, and a PV stuck on a dead
    /// mount holds up no other. `new` gives a private set, which
    /// serializes a standalone executor (tests) alone.
    pv_locks: PvFileLocks,
    /// One slot for a PV's work that a run stopped waiting on and left
    /// running (see `run_pv`).
    left_running: Arc<tokio::sync::Semaphore>,
    /// The PVs whose ETL failed in the latest run that looked at them,
    /// written by `run_once` alone.
    failures: std::sync::Mutex<HashMap<String, EtlFailure>>,
}

/// What the executor's work on a PV's files needs, owned: that work runs
/// as its own task holding the PV's lock, as a dropped caller would
/// otherwise free the lock while the work's file I/O went on on the
/// blocking pool, beside the next move.
struct Mover {
    source: Arc<PlainPbStoragePlugin>,
    dest: Arc<PlainPbStoragePlugin>,
    hold: u32,
    gather: u32,
    move_timeout: Duration,
}

/// Asks the copy to stop once the move waiting on it goes away: at its
/// timeout, or when the runtime shuts down.
struct StopOnDrop(Arc<std::sync::atomic::AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

/// What one run over the registry found: the PVs whose ETL failed, and
/// those it left for a later run as their files were busy.
#[derive(Default)]
struct PvRuns {
    failed: HashMap<String, String>,
    busy: Vec<String>,
}

impl EtlExecutor {
    pub fn new(
        source: Arc<PlainPbStoragePlugin>,
        dest: Arc<PlainPbStoragePlugin>,
        period_secs: u64,
        hold: u32,
        gather: u32,
    ) -> Self {
        // The idempotent copy relies on each source partition nesting in
        // exactly ONE dest partition — true only when the dest tier is
        // coarser-or-equal to the source (finer→coarser ETL). Guard it at
        // construction so a misconfiguration fails loudly instead of
        // silently splitting a copy across two dest partitions.
        // `PartitionGranularity` isn't `Ord`; compare via `approx_seconds`.
        assert!(
            dest.partition_granularity().approx_seconds()
                >= source.partition_granularity().approx_seconds(),
            "ETL dest tier granularity ({:?}) must be coarser-or-equal to source ({:?})",
            dest.partition_granularity(),
            source.partition_granularity(),
        );
        Self {
            source,
            dest,
            period_secs,
            hold,
            gather,
            move_timeout: DEFAULT_MOVE_TIMEOUT,
            pv_registry: None,
            pv_locks: PvFileLocks::default(),
            left_running: Arc::new(tokio::sync::Semaphore::new(1)),
            failures: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// The PVs whose ETL failed in the latest run, by name.
    pub fn failures(&self) -> Vec<(String, EtlFailure)> {
        let failures = self.failures.lock().unwrap_or_else(|e| e.into_inner());
        let mut failures: Vec<_> = failures
            .iter()
            .map(|(pv, f)| (pv.clone(), f.clone()))
            .collect();
        failures.sort_by(|(a, _), (b, _)| a.cmp(b));
        failures
    }

    /// Take PVs' locks from `locks`, the set every executor of the chain
    /// and mgmt share (see the `pv_locks` field).
    pub fn with_shared_pv_locks(mut self, locks: PvFileLocks) -> Self {
        self.pv_locks = locks;
        self
    }

    /// The locks this executor takes on PVs' files, which a change to a
    /// PV's stored files outside the ETL takes too.
    pub fn pv_locks(&self) -> PvFileLocks {
        self.pv_locks.clone()
    }

    /// Wire the PV registry the periodic ETL enumerates: every registered
    /// PV that is neither an alias nor paused (Java parity 92db337: a
    /// paused PV's partitions stay in the source tier until it resumes).
    /// Without a registry the periodic ETL has no PVs to move;
    /// `consolidate_pv` names its PV and needs none.
    pub fn with_pv_registry(mut self, registry: Arc<PvRegistry>) -> Self {
        self.pv_registry = Some(registry);
        self
    }

    /// Run the ETL loop. Call this as a spawned task.
    pub async fn run(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let mut tick = interval(Duration::from_secs(self.period_secs));
        info!(
            source = self.source.name(),
            dest = self.dest.name(),
            "ETL executor started"
        );

        loop {
            tokio::select! {
                _ = tick.tick() => {
                    if let Err(e) = self.run_once(SystemTime::now()).await {
                        error!("ETL error: {e}");
                    }
                }
                _ = shutdown.changed() => {
                    info!("ETL executor shutting down");
                    break;
                }
            }
        }
    }

    /// Execute one round of ETL as of `now`, one registered PV at a time:
    /// Java runs one ETL job per PV and looks its partitions up by the PV's
    /// key (PlainStoragePlugin.java:757, ETLJob.java:56-64), so a PV's
    /// files are never inferred from the tier's tree and one PV's failure
    /// does not stop the others.
    async fn run_once(&self, now: SystemTime) -> anyhow::Result<()> {
        let run = self.run_pvs(now).await?;
        let mut failures = self.failures.lock().unwrap_or_else(|e| e.into_inner());
        let mut before = std::mem::take(&mut *failures);
        let mut after: HashMap<String, EtlFailure> = run
            .failed
            .into_iter()
            .map(|(pv, error)| {
                let (runs, since) = before.get(&pv).map_or((1, now), |f| (f.runs + 1, f.since));
                let failure = EtlFailure {
                    error,
                    runs,
                    since,
                    last: now,
                };
                (pv, failure)
            })
            .collect();
        // A PV this run could not look at keeps what the last run found.
        for pv in run.busy {
            if let Some(failure) = before.remove(&pv) {
                after.insert(pv, failure);
            }
        }
        *failures = after;
        Ok(())
    }

    /// Run each PV's ETL; none when the step does not run at all.
    async fn run_pvs(&self, now: SystemTime) -> anyhow::Result<PvRuns> {
        let mut runs = PvRuns::default();
        // Operator-controlled bypass (Java's SKIP_<NAME>_FOR_ETL named flag,
        // adc5889a). Set during e.g. an OS migration to pause writes into a
        // particular tier without restarting the appliance.
        if self.dest.named_flags().skip_tier_for_etl(self.dest.name()) {
            debug!(
                dest = self.dest.name(),
                "ETL skipped: SKIP_<DEST>_FOR_ETL flag set"
            );
            return Ok(runs);
        }

        let Some(registry) = self.pv_registry.as_ref() else {
            debug!("ETL: no PV registry wired; no PVs to move");
            return Ok(runs);
        };
        for record in registry.all_records()? {
            // Aliases hold no data of their own.
            if record.alias_for.is_some() {
                continue;
            }
            // A paused PV keeps its partitions in this tier until it
            // resumes (Java parity 92db337); a move of it begun before, or
            // by a pause's consolidation, is finished.
            let begun_only = record.status == PvStatus::Paused;
            match self.run_pv(&record.pv_name, now, begun_only).await {
                None => {
                    debug!(pv = record.pv_name, "ETL deferring: its files are busy");
                    runs.busy.push(record.pv_name);
                }
                Some(Ok(())) => {}
                Some(Err(e)) => {
                    warn!(pv = record.pv_name, "ETL failed for PV: {e:#}");
                    runs.failed.insert(record.pv_name, format!("{e:#}"));
                }
            }
        }
        Ok(runs)
    }

    /// One PV's ETL as of `now`, as its own task holding the PV's files.
    /// A run waits up to one ETL period for another move or a mgmt change
    /// to free the files, and `None`, for a later run, past that or when
    /// that work was left running: a PV the other stage holds at each of
    /// its runs would otherwise never move. Work still going after one
    /// period, as on a file whose I/O hangs, is left running, failed, so
    /// the run goes on to the next PV; later runs skip the PV until that
    /// work ends. Only one PV is left at a time: on a dead mount every PV
    /// hangs, and leaving each would pile up blocking threads.
    async fn run_pv(
        &self,
        pv: &str,
        now: SystemTime,
        begun_only: bool,
    ) -> Option<anyhow::Result<()>> {
        let wait = Duration::from_secs(self.period_secs);
        let held = self.pv_locks.lock_within(pv, wait).await?;
        let hold = held.mark();
        let (this, owned) = (self.mover(), pv.to_string());
        let mut work =
            tokio::spawn(
                async move { Self::run_pv_owned(&this, &held, &owned, now, begun_only).await },
            );
        let done = match tokio::time::timeout(wait, &mut work).await {
            Ok(done) => done,
            Err(_) => match self.left_running.clone().try_acquire_owned() {
                Ok(slot) => {
                    hold.left_running();
                    let pv = pv.to_string();
                    tokio::spawn(async move {
                        match work.await {
                            Ok(Ok(())) => info!(pv, "ETL work left running ended"),
                            Ok(Err(e)) => warn!(pv, "ETL work left running failed: {e:#}"),
                            Err(e) => warn!(pv, "ETL work left running failed: {e}"),
                        }
                        drop(slot);
                    });
                    return Some(Err(anyhow::anyhow!(
                        "still running after {wait:?}; left running, holding its files"
                    )));
                }
                Err(_) => work.await,
            },
        };
        Some(done.unwrap_or_else(|e| Err(anyhow::anyhow!("ETL task failed: {e}"))))
    }

    /// Reap the PV's orphan checkpoints, then select its movable
    /// partitions in the source tier and move each; with `begun_only`,
    /// those whose move a run resumes.
    async fn run_pv_owned(
        this: &Mover,
        held: &PvFilesHeld,
        pv: &str,
        now: SystemTime,
        begun_only: bool,
    ) -> anyhow::Result<()> {
        // Reap terminal orphan checkpoints before moving. A checkpoint whose
        // owning source has been deleted (a crash in the commit's
        // delete-source → remove-checkpoint window) is otherwise never cleared
        // once its dest partition is terminal (no further source aggregates
        // into it), and the NEXT tier's `move_file` defers on that checkpoint
        // forever — a permanent migration wedge. This executor is the correct
        // owner of the sweep: it holds BOTH the tier that carries the
        // checkpoint (its dest) and the tier that holds the owner (its source),
        // so it alone can verify owner-gone. The next tier cannot (it does not
        // know where the finer tier lives).
        let mut failed = Vec::new();
        if let Err(e) = Self::reap_orphan_checkpoints(this, held, pv).await {
            failed.push(format!("reaping checkpoints: {e:#}"));
        }
        // Off the worker: this opens every held partition, and a hung
        // mount would otherwise stall the runtime.
        let (root, owned_pv) = (this.source.root_folder().to_path_buf(), pv.to_string());
        let (granularity, hold, gather) =
            (this.source.partition_granularity(), this.hold, this.gather);
        let dest_root = this.dest.root_folder().to_path_buf();
        let selection = tokio::task::spawn_blocking(move || {
            if begun_only {
                return begun_moves(&root, &dest_root, &owned_pv);
            }
            let files = list_pv_pb_files_pub(&root, &owned_pv)?;
            anyhow::Ok(select_movable(
                &files,
                first_event_time,
                now,
                granularity,
                hold,
                gather,
            ))
        })
        .await
        .map_err(|e| anyhow::anyhow!("ETL partition selection panicked: {e}"))??;
        failed.extend(selection.unreadable);
        for file in &selection.movable {
            info!(pv, ?file, dest = this.dest.name(), "ETL moving file");
            if let Err(e) = Self::move_owned(this, held, pv, file).await {
                failed.push(format!("moving {}: {e:#}", file.display()));
            }
        }
        match failed.is_empty() {
            true => Ok(()),
            false => Err(anyhow::anyhow!("{}", failed.join("; "))),
        }
    }

    /// Remove orphan checkpoints in the DEST tier whose owning source (in the
    /// SOURCE tier) no longer exists — the terminal-partition wedge fix.
    ///
    /// Run holding the PV's lock so it never races a move mid-establishing
    /// or mid-removing a checkpoint: while a move holds the lock its owner
    /// source is present, so the reap only ever sees genuinely orphaned
    /// (owner-gone) or torn checkpoints. A parseable checkpoint whose owner is
    /// still on disk is an in-flight aggregation and is left untouched.
    ///
    /// The owner's path is reconstructed by mirroring the checkpoint's
    /// dest-relative sub-directory into the source tier — both tiers lay a PV's
    /// partitions out under the same relative path.
    async fn reap_orphan_checkpoints(
        this: &Mover,
        _held: &PvFilesHeld,
        pv: &str,
    ) -> anyhow::Result<()> {
        let source_root = this.source.root_folder();
        let dest_root = this.dest.root_folder();
        let mut unreadable = Vec::new();
        let (root, owned_pv) = (dest_root.to_path_buf(), pv.to_string());
        let ckpts = Self::off_worker(move || list_pv_ckpt_files(&root, &owned_pv)).await?;
        for ckpt_path in ckpts {
            let path = ckpt_path.clone();
            let ck = match Self::off_worker(move || Ok(read_ckpt(&path))).await? {
                Ok(CkptRead::Valid(ck)) => ck,
                Ok(CkptRead::Absent) => continue,
                Ok(CkptRead::Torn) => {
                    // Torn (crashed mid-create, so it predates any append —
                    // D is at its committed length). Remove it: a torn
                    // checkpoint on a terminal partition wedges the next tier
                    // just as an orphan does.
                    warn!(?ckpt_path, "ETL reaping torn dest checkpoint");
                    Self::remove_ckpt_off_worker(&this.dest, &ckpt_path).await?;
                    continue;
                }
                Err(e) => {
                    unreadable.push(format!("reading {}: {e}", ckpt_path.display()));
                    continue;
                }
            };

            let owner_path = owner_path(&ckpt_path, &ck.owner, source_root, dest_root);
            // Only reap when the owner is DEFINITIVELY absent. `exists()`
            // coerces a transient stat error (ESTALE / EIO on a flaky mount) to
            // `false`; reaping on that would drop a LIVE owner's checkpoint and
            // make the next move re-copy after the committed tail — a duplicate.
            // Ok(true) (present, in-flight) and Err(_) (uncertain) both mean
            // "not provably gone": leave the checkpoint for a healthy-mount
            // cycle — or move_file's owner-retry resume — to handle.
            if !matches!(
                Self::off_worker(move || Ok(owner_path.try_exists())).await?,
                Ok(false)
            ) {
                continue;
            }

            // Orphan: the owner is gone. Remove the checkpoint but NEVER touch
            // D's bytes. The reap cannot prove what the tail past `anchor` is,
            // and truncating it risks permanent loss: with `fsync_on_flush=false`
            // (the default) and source/dest on independent filesystems, the
            // commit's `copying→committed` rename and the source unlink can
            // persist OUT OF ORDER under power loss, leaving a stale `Copying`
            // checkpoint standing over an ALREADY-COMMITTED, durable tail whose
            // source is gone — rolling that tail back to `anchor` would erase
            // data that exists nowhere else. A genuine partial (an out-of-model
            // external source delete mid-copy) is likewise best preserved: there
            // is no source left to re-copy, so its copied prefix is the only
            // remaining data. A still-`Copying` orphan is thus indistinguishable
            // from a reordered-`committed` one; the reap treats both uniformly —
            // preserve D, drop only the checkpoint. The next tier then carries
            // D's tail forward like any other committed data.
            warn!(
                ?ckpt_path,
                owner = ck.owner,
                state = ck.state.as_str(),
                "ETL reaping orphaned dest checkpoint (owner source gone)"
            );
            Self::remove_ckpt_off_worker(&this.dest, &ckpt_path).await?;
        }
        match unreadable.is_empty() {
            true => Ok(()),
            false => Err(anyhow::anyhow!("{}", unreadable.join("; "))),
        }
    }

    /// The sidecars of `pv`'s moves out of this stage's source that a
    /// later run resumes: a dest checkpoint whose owner is still in the
    /// source, or cannot be told gone, and a v0.4.0 `.etl_done` marker
    /// whose source is still there. A torn checkpoint, one whose owner is
    /// gone and a marker whose source is gone leave no move: a run drops
    /// them without touching D. The answer holds while `pv`'s files are
    /// held.
    pub async fn unfinished_moves(&self, pv: &str) -> anyhow::Result<Vec<PathBuf>> {
        let (source, dest, pv) = (self.source.clone(), self.dest.clone(), pv.to_string());
        tokio::task::spawn_blocking(move || {
            let moves = unfinished_moves(source.root_folder(), dest.root_folder(), &pv)?;
            Ok(moves.into_iter().map(|(sidecar, _)| sidecar).collect())
        })
        .await?
    }

    pub fn source_name(&self) -> &str {
        self.source.name()
    }

    pub fn dest_name(&self) -> &str {
        self.dest.name()
    }

    /// Force-move every PB file the source tier currently holds for `pv`
    /// to the destination tier, ignoring `hold` / `gather` constraints.
    /// Drives the `consolidateDataForPV` BPL endpoint.
    ///
    /// The same crash-safe move_file is reused, so partial failures leave
    /// the source either fully migrated or untouched. Returns the number of
    /// files ACTUALLY moved out — not the number attempted: a file `move_file`
    /// defers (pending inbound checkpoint, another source owning the dest
    /// checkpoint, or grown/live since the copy) stays in the source tier and
    /// is not counted, so the operator is never told a deferred file migrated.
    pub async fn consolidate_pv(&self, pv: &str) -> anyhow::Result<u64> {
        let (this, locks, pv) = (self.mover(), self.pv_locks.clone(), pv.to_string());
        Self::own_task(async move {
            let held = locks.lock(&pv).await;
            Self::consolidate_owned(&this, &held, &pv).await
        })
        .await
    }

    async fn consolidate_owned(this: &Mover, held: &PvFilesHeld, pv: &str) -> anyhow::Result<u64> {
        // Flush any buffered writes for the source tier so we move
        // everything that's been written so far.
        let source = this.source.clone();
        let owned_pv = pv.to_string();
        let pv_files = Self::off_worker(move || {
            source.flush_pv_for_read(&owned_pv)?;
            list_pv_pb_files_pub(source.root_folder(), &owned_pv)
        })
        .await?;
        let attempted = pv_files.len();
        info!(
            pv,
            attempted,
            source = this.source.name(),
            dest = this.dest.name(),
            "Consolidating PV files",
        );
        let mut moved = 0u64;
        for file in &pv_files {
            match Self::move_owned(this, held, pv, file).await {
                Ok(true) => moved += 1,
                Ok(false) => {
                    debug!(?file, "consolidate_pv: deferred, left in source tier");
                }
                Err(e) => {
                    warn!(?file, "consolidate_pv: failed to move file: {e}");
                    return Err(e);
                }
            }
        }
        Ok(moved)
    }

    /// Slot-locked, length-gated delete of a moved source partition, awaited
    /// to completion (never under the copy timeout) so the unlink can't
    /// detach past the gate. `Ok(true)` = removed (durably copied and
    /// byte-for-byte unchanged since the copy read it); `Ok(false)` = KEPT
    /// because it is still live/dirty or a concurrent backfill grew it past
    /// `copied_len` — the caller leaves its checkpoint and re-copies next
    /// cycle.
    async fn delete_moved_source(
        source: &Arc<PlainPbStoragePlugin>,
        pv: &str,
        path: &Path,
        copied_len: u64,
    ) -> anyhow::Result<bool> {
        let source = source.clone();
        let pv = pv.to_string();
        let owned = path.to_path_buf();
        let removed = tokio::task::spawn_blocking(move || {
            source.remove_moved_partition_if_len(&pv, &owned, copied_len)
        })
        .await;
        match removed {
            Ok(Ok(outcome)) => Ok(outcome),
            Ok(Err(e)) => Err(anyhow::anyhow!(
                "ETL source delete failed for {path:?}: {e}"
            )),
            Err(e) => Err(anyhow::anyhow!(
                "ETL source-delete task panicked for {path:?}: {e}"
            )),
        }
    }

    /// Run a blocking, unconditionally-fsyncing dest checkpoint op OFF the
    /// runtime worker. The ETL no-loss chain fsyncs its sidecar
    /// create/overwrite/remove and `sync_partition_durable` UNCONDITIONALLY
    /// (decoupled from `fsync_on_flush`); run inline on a tokio worker, a
    /// blocking `fsync` on a hung mount would wedge that worker — and the copy
    /// timeout cannot elapse-cancel a thread stuck in a blocking syscall.
    /// `spawn_blocking` keeps the fsync on the blocking pool, matching the
    /// discipline already used for `truncate_partition`/`delete_moved_source`.
    ///
    /// Every caller `.await`s to completion, and none runs under the copy
    /// timeout, so a timeout-elapse can never detach a mutation past the
    /// PV's lock (see the detach note in `move_owned`).
    async fn ckpt_blocking<F>(what: &'static str, op: F) -> anyhow::Result<()>
    where
        F: FnOnce() -> std::io::Result<()> + Send + 'static,
    {
        match tokio::task::spawn_blocking(op).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(anyhow::anyhow!("ETL {what} failed: {e}")),
            Err(e) => Err(anyhow::anyhow!("ETL {what} task panicked: {e}")),
        }
    }

    /// `op`, a file read or stat, on the blocking pool: on a hung mount
    /// it would otherwise hold a runtime worker.
    async fn off_worker<T, F>(op: F) -> anyhow::Result<T>
    where
        T: Send + 'static,
        F: FnOnce() -> anyhow::Result<T> + Send + 'static,
    {
        tokio::task::spawn_blocking(op)
            .await
            .map_err(|e| anyhow::anyhow!("ETL file task panicked: {e}"))?
    }

    async fn create_ckpt_off_worker(
        dest: &Arc<PlainPbStoragePlugin>,
        ckpt: &Path,
        contents: Vec<u8>,
    ) -> anyhow::Result<()> {
        let (dest, ckpt) = (dest.clone(), ckpt.to_path_buf());
        Self::ckpt_blocking("create checkpoint", move || {
            dest.create_etl_sidecar(&ckpt, &contents)
        })
        .await
    }

    async fn overwrite_ckpt_off_worker(
        dest: &Arc<PlainPbStoragePlugin>,
        ckpt: &Path,
        contents: Vec<u8>,
    ) -> anyhow::Result<()> {
        let (dest, ckpt) = (dest.clone(), ckpt.to_path_buf());
        Self::ckpt_blocking("checkpoint overwrite", move || {
            dest.overwrite_etl_sidecar(&ckpt, &contents)
        })
        .await
    }

    async fn remove_ckpt_off_worker(
        dest: &Arc<PlainPbStoragePlugin>,
        ckpt: &Path,
    ) -> anyhow::Result<()> {
        let (dest, ckpt) = (dest.clone(), ckpt.to_path_buf());
        Self::ckpt_blocking("checkpoint removal", move || dest.remove_etl_sidecar(&ckpt)).await
    }

    /// Move one of `pv_name`'s partition files from source to destination
    /// tier. The dest partition and its header follow `pv_name`, never the
    /// source file's header, which may name another PV.
    ///
    /// Idempotent by construction: the copy anchors on an owner-stamped
    /// `<D>.pb.etl_ckpt` checkpoint that survives until the source is
    /// deleted, so any retry truncates D back to the anchor and REPLACES
    /// this source's contribution rather than appending a second copy. The
    /// source is deleted LAST and only if it is byte-for-byte the partition
    /// that was copied (a concurrent backfill that grew it is refused), then
    /// the checkpoint is removed.
    ///
    /// Returns `Ok(true)` when the source was actually moved out (copied +
    /// deleted) and `Ok(false)` when the move was DEFERRED — a pending inbound
    /// checkpoint, another source owning the dest checkpoint, or a source that
    /// grew / stayed live since the copy. A deferred file is left in the source
    /// tier for a later cycle; callers that report progress must not count it
    /// as moved.
    async fn move_owned(
        this: &Mover,
        _held: &PvFilesHeld,
        pv_name: &str,
        source_path: &Path,
    ) -> anyhow::Result<bool> {
        // A partition with a pending INBOUND checkpoint is mid-aggregation by
        // a FINER tier (an in-flight append, or a crash-left partial). It is
        // not eligible for ANY outbound move: reading it would promote the
        // uncommitted partial tail to the coarser tier, and deleting it would
        // strand the finer tier's owner-retry on
        // `truncate_partition(<absent D>, anchor>0)` → `NotFound` every cycle
        // (permanent wedge). Defer — the finer tier commits (deleting this
        // partition itself) or its checkpoint is reaped, then a later cycle
        // moves the partition out cleanly. No-op for the finest tier (nothing
        // feeds it via ETL, so it never carries an inbound checkpoint).
        let inbound_ckpt = source_path.with_extension("pb.etl_ckpt");
        let inbound = inbound_ckpt.clone();
        if Self::off_worker(move || Ok(inbound.try_exists()?)).await? {
            debug!(
                ?source_path,
                ?inbound_ckpt,
                "ETL deferring: partition has a pending inbound checkpoint"
            );
            return Ok(false);
        }

        // Java parity (3daedae): the bulk COPY has a timeout. Every
        // DESTRUCTIVE file mutation — the owner-retry `truncate_partition`
        // and the source unlink — is awaited to completion OUTSIDE it:
        // dropping a future that is `.await`ing a `spawn_blocking`
        // JoinHandle DETACHES the blocking task (blocking tasks are never
        // cancelled — they run to completion). A detached `truncate_partition`
        // could then `set_len` D to a stale anchor AFTER the PV's lock is released,
        // rolling a LATER move's just-committed bytes off D — silent,
        // permanent loss. The copy itself is stopped and waited for at its
        // timeout, never detached; abandoning it mid-append leaves a partial
        // tail past the checkpoint anchor that the next retry's owner
        // truncate rolls back.
        let timeout = this.move_timeout;
        let source_path = source_path.to_path_buf();
        let dest = this.dest.clone();
        let source = this.source.clone();
        let source_name = this.source.name().to_string();
        let dest_name = this.dest.name().to_string();

        // The source length as the copy reads it. The commit deletes the
        // source only if it is STILL exactly this long — proof that D holds
        // every byte we copied and no uncopied tail (a concurrent backfill
        // append into this old partition) grew it since. A grown source is
        // refused at the delete and the checkpoint drives a truncate + full
        // re-copy next cycle, so a late-arriving sample can't be deleted
        // uncopied. With it, the first sample, which locates D.
        let path = source_path.clone();
        let opened = Self::off_worker(move || {
            let mut reader = match PbFileReader::open(&path) {
                Ok(r) => r,
                Err(e)
                    if e.downcast_ref::<std::io::Error>()
                        .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound) =>
                {
                    return Ok(None);
                }
                Err(e) => return Err(e),
            };
            let copied_len = std::fs::metadata(&path)?.len();
            let first = reader.next_event()?;
            Ok(Some((reader, copied_len, first)))
        })
        .await?;
        let (mut reader, copied_len, first) = match opened {
            Some(opened) => opened,
            None => {
                // The source is already gone, removed since it was listed.
                // Nothing to move — report DEFERRED, not an error, so
                // consolidate_pv doesn't hard-fail the whole PV over it.
                debug!(
                    ?source_path,
                    "ETL move_file: source already gone (migrated by a concurrent cycle); skipping"
                );
                return Ok(false);
            }
        };
        let desc = reader.description().clone();
        let dbr_type = desc.db_type;

        // Peek the first sample to locate the single destination partition D.
        // ETL only moves finer→coarser and each sample routes by its own
        // timestamp, so every sample in this source partition nests in the D
        // derived from the first (the construction-time granularity guard
        // makes that hold; the per-sample check below catches a stray
        // out-of-range ts).
        let Some(first_sample) = first else {
            // Empty source partition (header only) — nothing reached D. Delete
            // it, but still length-gated on `copied_len` so a backfill that
            // raced real samples in since the open is not deleted uncopied (it
            // fails the gate and is re-processed, now non-empty, next cycle).
            // The delete's own outcome IS the move outcome: removed ⇒ moved
            // out, refused (raced backfill) ⇒ deferred.
            let removed =
                Self::delete_moved_source(&source, pv_name, &source_path, copied_len).await?;
            return Ok(removed);
        };

        let d_path = dest.file_path_for(pv_name, first_sample.timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let s_filename = source_path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| anyhow::anyhow!("ETL: source path has no filename: {source_path:?}"))?
            .to_string();

        // Flush the PV's dest writer so D's on-disk length reflects every
        // previously-committed byte before we anchor to it. A failed flush
        // means an unknown dirty tail — abort (keep source) and never measure
        // a length we can't trust.
        let (dest_f, pv_f) = (dest.clone(), pv_name.to_string());
        Self::off_worker(move || dest_f.flush_pv_for_read(&pv_f)).await?;
        // Only a genuinely ABSENT D anchors at 0. A non-NotFound stat error
        // (EIO/EACCES on a flaky mount) must NOT be coerced to 0: that false
        // anchor would be stamped into the checkpoint and a later owner-retry
        // would `truncate_partition(D, 0)`, destroying every prior source's
        // committed samples. Abort the move (keep source) instead.
        let d = d_path.clone();
        let len_before = match Self::off_worker(move || Ok(std::fs::metadata(&d))).await? {
            Ok(m) => m.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "ETL: cannot stat dest partition {d_path:?} to anchor the copy \
                     (keeping source): {e}"
                ));
            }
        };

        // v0.4.0 upgrade compat. The released binary (v0.4.0, the only tagged
        // release) used a `<S>.pb.etl_done` marker — written AFTER the copy +
        // flush into D, BEFORE the source delete — as its idempotency guard;
        // this redesign retired the marker for the dest checkpoint. A source
        // left in v0.4.0's marker→delete window at upgrade has its full copy
        // already durable in D but NO HEAD `.etl_ckpt`, so establishing a FRESH
        // blind copy below (the `None`/orphan paths) would DUPLICATE it. The
        // marker is exactly a "D already holds S, re-copy idempotently" signal —
        // the same family as a `Committed` owner-retry we can't prove
        // same-instance — so a fresh copy that sees it dedups instead of
        // blind-appending: an unchanged S is fully skipped (no dup), and a
        // backfill that grew S after the marker copies only its new samples (no
        // loss, unlike v0.4.0's unconditional marker-found delete). HEAD never
        // writes this marker, so it is absent in steady state.
        let done_marker = source_path.with_extension("pb.etl_done");
        let marker = done_marker.clone();
        let holds_v040_copy = Self::off_worker(move || Ok(marker.try_exists()?)).await?;

        // Establish or resume this source's checkpoint on D and settle on the
        // `anchor` this copy appends from. A retry rolls D back to `anchor` and
        // re-appends, so the copy is idempotent by construction. Invariant:
        // `<D>.pb.etl_ckpt` present ⟺ a copy of `owner` into D is in progress
        // (`Copying`) or finished-but-pending-delete (`Committed`).
        //
        // Set when the copy below must dedup against D's existing timestamps
        // rather than blind-append: a `Committed` owner-retry (preserve the
        // committed tail, re-copy the source after it), a resumed dedup `Copying`
        // (a `Committed`→dedup transition that crashed mid-copy, persisted as
        // `Copying`/dedup=1), or a v0.4.0-marker'd source whose copy is already
        // in D. D may already hold this source's prior copy, so the copy below
        // dedups against D's timestamps.
        let mut dedup_against_dest = false;
        // Set to `Some(anchor_len)` by an owner-retry that must roll D back to
        // its checkpoint anchor before re-appending. Hoisted OUT of the match so
        // the truncate runs once, awaited to completion OUTSIDE the copy timeout
        // (a detached `truncate_partition` could `set_len` D after the gate is
        // released and roll a later move's bytes off D — silent loss).
        let mut rollback_to: Option<u64> = None;
        let path = ckpt.clone();
        let found = Self::off_worker(move || Ok(read_ckpt(&path)))
            .await?
            .map_err(|e| anyhow::anyhow!("reading ETL dest checkpoint {}: {e}", ckpt.display()))?;
        let anchor = match found {
            CkptRead::Valid(ck) if ck.owner == s_filename => {
                if ck.state == CkptState::Copying {
                    // `Copying`: `[anchor..]` is a PARTIAL copy of THIS instance.
                    // A source is deleted only AFTER its `Committed` transition, so
                    // a `Copying` checkpoint proves its source was never deleted —
                    // this is necessarily the same instance and `[anchor..]` holds
                    // all (and only) its contribution. Roll D back to `anchor` and
                    // re-copy; exact on ANY filesystem, no btime needed. `state`,
                    // and ONLY `state`, gates the truncate — NEVER `dedup`: the
                    // persisted `dedup` mode says only HOW this cycle re-copies
                    // (dedup=1 when a `Committed`→dedup transition crashed mid-copy
                    // and left `Copying`/dedup=1; dedup=0 for a plain partial), not
                    // WHETHER to truncate. Both re-derive `[anchor..]` from the
                    // proven same-instance source, so the truncate is loss-free
                    // either way. KEEP the checkpoint's anchor (the pre-append
                    // length — must NOT be re-measured).
                    rollback_to = Some(ck.anchor);
                    dedup_against_dest = ck.dedup;
                    ck.anchor
                } else {
                    // `Committed`: the copy finished, so `[anchor..]` is a
                    // COMMITTED tail. It may belong to a deleted/older instance (a
                    // re-created owner after a crash in the delete→uncheckpoint
                    // window), and nothing on disk can reliably prove it is or
                    // isn't the same instance (a filesystem's birth time may be
                    // coarse, constant/synthetic, or absent), so it must NEVER be
                    // truncated — a wrong truncate here is silent loss. This holds
                    // for a `dedup` (=1) `Committed` tail too: a re-created SUBSET
                    // or gap-fill source does NOT re-derive the committed
                    // `[anchor..]`, so rolling back to `anchor` (as gating the
                    // truncate on `dedup` rather than `state` would) drops
                    // committed samples the current source no longer holds.
                    // `state`, and only `state`, gates the truncate: a `Committed`
                    // tail is ALWAYS preserved — regardless of the persisted dedup
                    // mode — and the current source is dedup-re-copied AFTER it,
                    // uniformly on every filesystem. Persist the dedup mode and
                    // transition ATOMICALLY (overwrite = tmp+rename): a crash in
                    // this window leaves either the old `Committed` (re-enters
                    // here) or the new dedup `Copying` (resumes as a dedup re-copy)
                    // — never NO checkpoint, which a resume would read as a
                    // dedup-off fresh copy and duplicate the preserved tail. The
                    // dedup copy is idempotent: a true same-instance retry (crash
                    // before the source delete, or a deferred delete of a grown
                    // source) skips every already-present sample — copying nothing,
                    // or only a grown tail; a genuine re-created/backfill source
                    // (disjoint, gap-fill, or superset) copies exactly its
                    // not-yet-present samples (no loss). (No append has happened
                    // yet.)
                    debug!(
                        ?ckpt,
                        owner = ck.owner,
                        "ETL committed-checkpoint owner retry; preserving its \
                         committed tail and re-anchoring (dedup re-copy)"
                    );
                    Self::overwrite_ckpt_off_worker(
                        &dest,
                        &ckpt,
                        ckpt_contents(CkptState::Copying, len_before, &s_filename, true),
                    )
                    .await?;
                    dedup_against_dest = true;
                    len_before
                }
            }
            CkptRead::Valid(ck) => {
                // A DIFFERENT source owns an in-flight append to D.
                let owner_src = source_path
                    .parent()
                    .map(|p| p.join(&ck.owner))
                    .unwrap_or_else(|| PathBuf::from(&ck.owner));
                // Defer unless the owner is DEFINITIVELY gone. `exists()` reads
                // a transient stat error as `false`, which would drop this
                // OTHER source's live checkpoint below and strand its resume (or
                // duplicate). Ok(true) (present) and Err(_) (uncertain) both
                // mean "do not treat as orphan" — defer.
                if !matches!(
                    Self::off_worker(move || Ok(owner_src.try_exists())).await?,
                    Ok(false)
                ) {
                    // The owner will finish or retry its own copy; appending
                    // now would interleave two sources into D. Defer — a later
                    // cycle retries this source once the owner clears its
                    // checkpoint.
                    debug!(
                        ?source_path,
                        ?ckpt,
                        owner = ck.owner,
                        "ETL deferring: another source owns the dest checkpoint"
                    );
                    return Ok(false);
                }
                // Orphaned checkpoint: the owner committed and was deleted but
                // crashed before clearing it. Its committed tail in D is final;
                // discard the checkpoint and start a fresh copy of THIS source
                // AFTER it (anchor at D's current length).
                warn!(
                    ?ckpt,
                    owner = ck.owner,
                    "ETL removing orphaned dest checkpoint"
                );
                // If a v0.4.0 marker says D already holds THIS source's copy,
                // dedup the fresh copy against D (skip its prior copy) rather
                // than blind-append it after the orphan's tail — else it
                // duplicates. The orphan owner's tail is in a disjoint range, so
                // the bounded dedup read never touches it.
                if holds_v040_copy {
                    dedup_against_dest = true;
                }
                Self::remove_ckpt_off_worker(&dest, &ckpt).await?;
                Self::create_ckpt_off_worker(
                    &dest,
                    &ckpt,
                    ckpt_contents(
                        CkptState::Copying,
                        len_before,
                        &s_filename,
                        dedup_against_dest,
                    ),
                )
                .await?;
                len_before
            }
            found @ (CkptRead::Torn | CkptRead::Absent) => {
                // Torn (present-but-unparseable) or absent HEAD checkpoint. A
                // torn checkpoint is fsync'd before any append byte, so it always
                // predates an append → D is at its true committed length; discard
                // it and re-anchor from len_before.
                if let CkptRead::Torn = found {
                    warn!(?ckpt, "ETL discarding torn dest checkpoint");
                    Self::remove_ckpt_off_worker(&dest, &ckpt).await?;
                }
                // v0.4.0 upgrade compat (primary path): no HEAD checkpoint, but a
                // `.etl_done` marker means D already holds this source's copy —
                // dedup the re-copy instead of blind-appending (see the
                // `done_marker` note above).
                if holds_v040_copy {
                    dedup_against_dest = true;
                }
                Self::create_ckpt_off_worker(
                    &dest,
                    &ckpt,
                    ckpt_contents(
                        CkptState::Copying,
                        len_before,
                        &s_filename,
                        dedup_against_dest,
                    ),
                )
                .await?;
                len_before
            }
        };

        // Roll D back to the checkpoint anchor for an owner-retry (dedup or
        // non-dedup). Awaited to completion, never under the copy timeout — a
        // detached `truncate_partition` could `set_len` D after the gate is
        // released and roll a later move's committed bytes off D.
        if let Some(anchor_len) = rollback_to {
            let dest_for_trunc = dest.clone();
            let pv_for_trunc = pv_name.to_string();
            let d_for_trunc = d_path.clone();
            tokio::task::spawn_blocking(move || {
                dest_for_trunc.truncate_partition(&pv_for_trunc, &d_for_trunc, anchor_len)
            })
            .await??;
        }

        // When appending over a preserved committed tail, read D's existing
        // timestamps (now rolled back to `anchor`, so this reads exactly the
        // preserved region `[0..anchor]`) so the copy can skip any this source
        // already contributed. Each finer source covers a DISJOINT time
        // sub-range of D, so the only collisions are this source's own prior
        // copy — a same-instance retry then copies nothing (no duplicate), while
        // a re-created/backfill source copies exactly its new samples (no loss).
        // Guarded on `anchor > 0`: nothing sits below a zero anchor to dedup
        // against.
        let dest_ts: Option<HashSet<SystemTime>> = if dedup_against_dest && anchor > 0 {
            // Only D's timestamps within THIS source partition's own time range
            // can collide with a source sample (disjoint sub-ranges), so bound
            // the read to `[S_start, S_end)` — the slice that holds exactly this
            // source's prior copy. first_sample is in this source's range, so
            // its partition boundaries at the SOURCE granularity delimit it.
            let src_g = this.source.partition_granularity();
            let s_start = crate::storage::partition::partition_start(first_sample.timestamp, src_g);
            let s_end =
                crate::storage::partition::next_partition_start(first_sample.timestamp, src_g);
            let d = d_path.clone();
            Some(
                Self::off_worker(move || read_partition_timestamps_in_range(&d, s_start, s_end))
                    .await?,
            )
        } else {
            None
        };

        // Carry the SOURCE partition's PayloadInfo metadata (element_count
        // for waveforms, custom field headers) into the copy. Plain
        // `append_event` uses `AppendMeta::default()`, which would stamp a
        // fresh D's header with `element_count: None` and no headers —
        // corrupting the type descriptor for waveform / field-carrying PVs.
        // (Ignored when D already has a header; only the first source into a
        // fresh D writes it.)
        let append_meta = AppendMeta {
            element_count: desc.element_count,
            headers: desc.headers.clone(),
        };

        // Bulk copy — the only genuinely NFS-hang-prone bulk work. It reads
        // and writes files, so it runs on the blocking pool, and the timeout
        // only asks it to stop: it is waited for either way, as an append
        // that outlived the PV's lock could interleave with the next move into D.
        // Abandoning it mid-append is safe: the peeked first sample defines
        // D; every subsequent sample must map to the SAME D (a stray
        // out-of-range ts would append to a second, unguarded partition —
        // refuse the move), and a partial tail past the anchor is rolled back
        // by the next retry's owner truncate.
        let stop = StopOnDrop(Arc::new(std::sync::atomic::AtomicBool::new(false)));
        let copy = {
            let stop = stop.0.clone();
            let rt = tokio::runtime::Handle::current();
            let (dest, pv, d_path, source_path) = (
                dest.clone(),
                pv_name.to_string(),
                d_path.clone(),
                source_path.clone(),
            );
            tokio::task::spawn_blocking(move || {
                let lost_before = dest.loss_epoch(&pv);
                // `None` ⇒ copy everything (the common path). `Some(set)` ⇒
                // skip any sample D already holds (the preserved-committed-tail
                // re-copy).
                let already_in_dest =
                    |ts: SystemTime| dest_ts.as_ref().is_some_and(|set| set.contains(&ts));
                if !already_in_dest(first_sample.timestamp) {
                    rt.block_on(dest.append_event_with_meta(
                        &pv,
                        dbr_type,
                        &first_sample,
                        &append_meta,
                    ))?;
                }
                while let Some(sample) = reader.next_event()? {
                    if stop.load(std::sync::atomic::Ordering::Relaxed) {
                        anyhow::bail!("ETL copy of {source_path:?} stopped");
                    }
                    if dest.file_path_for(&pv, sample.timestamp) != d_path {
                        return Err(anyhow::anyhow!(
                            "ETL: a sample timestamp in {source_path:?} maps to a different dest \
                             partition than {d_path:?}; refusing to split the copy"
                        ));
                    }
                    if already_in_dest(sample.timestamp) {
                        continue;
                    }
                    rt.block_on(dest.append_event_with_meta(&pv, dbr_type, &sample, &append_meta))?;
                }
                // Durability BEFORE the commit. Flush the PV's dest writer, then
                // fsync D's data AND its directory entry UNCONDITIONALLY so the
                // copy survives a crash before we delete the source. The copied
                // samples are already-archived history being RELOCATED, not
                // loss-tolerant fresh ingest — and the source delete is now
                // unconditionally durable, so once it runs there is no original
                // left to re-copy from. Gating D's durability on
                // `fsync_on_flush` (as the ordinary flush path is) would, on the
                // default config, leave a window where a power loss after the
                // durable source delete permanently loses the copy (finding #9
                // R10). So decouple it, exactly as the checkpoint sidecar and
                // source unlink were decoupled.
                // A flush by anyone else that lost this writer's bytes fails it.
                dest.sync_partition_durable(&pv, &d_path, lost_before)?;
                anyhow::Ok(())
            })
        };
        tokio::pin!(copy);
        let copied = match tokio::time::timeout(timeout, &mut copy).await {
            Ok(copied) => copied,
            Err(_) => {
                drop(stop);
                let _ = copy.await;
                anyhow::bail!("ETL move_file copy timed out after {timeout:?} for {source_path:?}");
            }
        };
        copied.map_err(|e| anyhow::anyhow!("ETL copy task panicked: {e}"))??;

        // The copy is durable in D. Transition the checkpoint
        // `copying → committed` ATOMICALLY (write-temp + rename): the tail
        // `[anchor..]` is now final, so from here NO retry will ever truncate
        // it. This step MUST be crash-atomic — a torn or vanished checkpoint at
        // this instant would let a retry read `None`/`Copying` and re-copy the
        // already-committed tail (a duplicate).
        // Record the dedup mode. A `Committed` resume is gated on `state` alone
        // — it ALWAYS preserves D and dedup-re-copies the source (see the
        // owner-match arm above), so it does NOT consult this stored flag; on a
        // `Committed` checkpoint the field is informational. It is
        // decision-load-bearing only on a `Copying` checkpoint, where it selects
        // blind vs dedup re-copy of the partial tail. Written faithfully here so
        // the checkpoint records what this copy actually did.
        Self::overwrite_ckpt_off_worker(
            &dest,
            &ckpt,
            ckpt_contents(
                CkptState::Committed,
                anchor,
                &s_filename,
                dedup_against_dest,
            ),
        )
        .await?;

        // Commit. The copy is durable and the checkpoint is `committed`. Two
        // steps, in this order:
        //
        //   1. Delete the source — LAST, and only if it is byte-for-byte the
        //      partition we copied (length-gated on `copied_len`, under the
        //      per-PV slot lock). A concurrent backfill that grew it is
        //      refused here, so a late sample is never deleted uncopied; the
        //      checkpoint then drives a truncate + full re-copy next cycle.
        //   2. Remove the checkpoint — only AFTER the source is gone. While
        //      the source is on disk the checkpoint is the SOLE idempotency
        //      guard, so a crash between the delete and this removal just
        //      leaves a `committed` orphan: reaped by the next move into D
        //      (owner file gone), by the forward tier's orphan sweep, or — if
        //      the source is re-created first — preserved (its committed tail
        //      is never truncated) and its re-copy deduped against D. No loss
        //      and no duplicate on any filesystem.
        //
        // Awaited to completion (never under the copy timeout) so the unlink
        // can't detach and race a later move.
        if !Self::delete_moved_source(&source, pv_name, &source_path, copied_len).await? {
            // Still live/dirty, or grew an uncopied tail since the copy. Keep
            // BOTH source and checkpoint: the durable copy stays anchored, and
            // the next cycle rolls D back to the anchor and re-copies the
            // (possibly grown) source. Not an error — an expected transient,
            // like the other defer paths above.
            debug!(
                ?source_path,
                "ETL deferring source delete: live/dirty or grew since the copy"
            );
            return Ok(false);
        }
        Self::remove_ckpt_off_worker(&dest, &ckpt).await?;
        // The source is gone and its copy is committed in D, so any v0.4.0
        // `.etl_done` marker for it is now superseded — clear it so it does not
        // linger (the source it named no longer exists to re-trigger cleanup).
        // Gated on the dedup mode: a marker only ever drives a dedup copy, so a
        // plain blind move never pays this unlink. Best-effort; a leftover is
        // harmless (HEAD ignores it once the source is gone).
        if dedup_against_dest {
            let _ = Self::off_worker(move || Ok(std::fs::remove_file(&done_marker))).await;
        }
        metrics::counter!(
            "archiver_etl_files_moved_total",
            "source" => source_name,
            "dest" => dest_name,
        )
        .increment(1);
        Ok(true)
    }

    /// `move_owned` as its own task, once the PV's files are free.
    #[cfg(test)]
    async fn move_file(&self, pv_name: &str, source_path: &Path) -> anyhow::Result<bool> {
        let (this, locks) = (self.mover(), self.pv_locks.clone());
        let (pv, path) = (pv_name.to_string(), source_path.to_path_buf());
        Self::own_task(async move {
            let held = locks.lock(&pv).await;
            Self::move_owned(&this, &held, &pv, &path).await
        })
        .await
    }

    fn mover(&self) -> Mover {
        Mover {
            source: self.source.clone(),
            dest: self.dest.clone(),
            hold: self.hold,
            gather: self.gather,
            move_timeout: self.move_timeout,
        }
    }

    async fn own_task<T: Send + 'static>(
        work: impl std::future::Future<Output = anyhow::Result<T>> + Send + 'static,
    ) -> anyhow::Result<T> {
        tokio::spawn(work)
            .await
            .map_err(|e| anyhow::anyhow!("ETL task failed: {e}"))?
    }
}

/// The lifecycle phase of an ETL dest checkpoint. The explicit phase is what
/// lets a retry decide whether the tail `[anchor..]` in D may be truncated —
/// with no dependence on any filesystem-provided birth time.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum CkptState {
    /// A copy of `owner` into D is in progress; the tail `[anchor..]` is a
    /// PARTIAL copy. A `Copying` checkpoint can only exist while its source is
    /// still on disk (the source is deleted only after the `Committed`
    /// transition), so its tail is provably a partial copy of the SAME source
    /// instance — truncating back to `anchor` is always safe, on any
    /// filesystem. Whether the re-copy after that truncate blind-appends or
    /// dedups is the ORTHOGONAL [`Ckpt::dedup`] mode, not the state: a dedup
    /// `Copying` preserves this source's own committed tail BELOW `anchor`, so
    /// its re-copy must dedup against D.
    Copying,
    /// The copy of `owner` FINISHED and is durable in D; the tail `[anchor..]`
    /// is FINAL and must NEVER be truncated. A retry cannot prove whether a
    /// still-present same-named source is this same instance or a re-created
    /// backfill, so it never tries: the tail is preserved and the source is
    /// dedup-re-copied after it, correct either way.
    Committed,
}

impl CkptState {
    fn as_str(self) -> &'static str {
        match self {
            CkptState::Copying => "copying",
            CkptState::Committed => "committed",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s {
            "copying" => Some(CkptState::Copying),
            "committed" => Some(CkptState::Committed),
            _ => None,
        }
    }
}

/// `pv`'s moves from the tier at `source_root` into the one at
/// `dest_root` that a run resumes, each as the sidecar naming it and its
/// source partition: a dest checkpoint whose owner is present, or cannot
/// be told gone, and a v0.4.0 `.etl_done` marker whose source is present.
/// A checkpoint that cannot be read names no source.
fn unfinished_moves(
    source_root: &Path,
    dest_root: &Path,
    pv: &str,
) -> anyhow::Result<Vec<(PathBuf, Option<PathBuf>)>> {
    let present = |path: &Path| !matches!(path.try_exists(), Ok(false));
    let mut unfinished = Vec::new();
    for ckpt in list_pv_ckpt_files(dest_root, pv)? {
        let owner = match read_ckpt(&ckpt) {
            Ok(CkptRead::Valid(ck)) => owner_path(&ckpt, &ck.owner, source_root, dest_root),
            Ok(CkptRead::Absent | CkptRead::Torn) => continue,
            Err(_) => {
                unfinished.push((ckpt, None));
                continue;
            }
        };
        if present(&owner) {
            unfinished.push((ckpt, Some(owner)));
        }
    }
    for marker in list_pv_done_markers(source_root, pv)? {
        let source = marker.with_extension("");
        if present(&source) {
            unfinished.push((marker, Some(source)));
        }
    }
    Ok(unfinished)
}

/// The partitions of `pv` whose move a run resumes, oldest first.
fn begun_moves(source_root: &Path, dest_root: &Path, pv: &str) -> anyhow::Result<Selection> {
    let mut selection = Selection::default();
    for (sidecar, source) in unfinished_moves(source_root, dest_root, pv)? {
        match source {
            Some(source) => selection.movable.push(source),
            None => selection
                .unreadable
                .push(format!("reading {}", sidecar.display())),
        }
    }
    selection.movable.sort();
    selection.movable.dedup();
    Ok(selection)
}

/// Where a dest checkpoint's owner lives: the checkpoint's directory under
/// the dest root, mirrored under the source root, as both tiers lay a PV's
/// partitions out under one relative path.
fn owner_path(ckpt: &Path, owner: &str, source_root: &Path, dest_root: &Path) -> PathBuf {
    match ckpt.parent().and_then(|p| p.strip_prefix(dest_root).ok()) {
        Some(rel) => source_root.join(rel).join(owner),
        None => source_root.join(owner),
    }
}

/// A parsed ETL dest checkpoint.
struct Ckpt {
    state: CkptState,
    /// D's byte length BEFORE `owner`'s contribution — the rollback point.
    anchor: u64,
    /// The owning source partition's filename.
    owner: String,
    /// The persisted copy MODE. `true` ⟺ the tail `[anchor..]` was appended
    /// over a PRESERVED committed tail that already holds (some of) this
    /// source's data — so a resume must re-copy WITH dedup, never blind-append
    /// (that would duplicate the below-anchor tail). `false` ⟺ `[anchor..]`
    /// holds ALL of this source's contribution (disjoint below), so a resume
    /// truncates + blind re-appends. This is orthogonal to `state` and, unlike
    /// the old in-memory flag, survives a crash/timeout so the mode is never
    /// re-guessed on resume.
    dedup: bool,
}

/// Serialize an ETL checkpoint sidecar, one field per line:
///   1. `state` — `copying` or `committed` (see [`CkptState`]),
///   2. `anchor` — the dest partition's byte length BEFORE this source's
///      contribution (the rollback point),
///   3. `owner` — the owning source partition's filename,
///   4. `dedup` — `1` when the tail was appended over a preserved committed
///      tail that overlaps this source (resume must re-copy WITH dedup), else
///      `0`.
///
/// `dedup` is the persisted copy MODE (see [`Ckpt::dedup`]): it — not `state` —
/// is what tells a resume whether `[anchor..]` may be blind re-appended (mode
/// `0`, tail disjoint below) or must be re-copied with dedup (mode `1`, this
/// source's data also sits below `anchor`). Persisting it means an interrupted
/// dedup re-copy resumes AS a dedup re-copy instead of a blind-append that
/// would duplicate the preserved tail.
///
/// There is deliberately NO birth-time (btime) field: the truncate-safety of a
/// retry is gated solely by `state` (a `Committed` tail is never truncated), so
/// no filesystem-provided creation time is load-bearing and none is recorded.
fn ckpt_contents(state: CkptState, anchor: u64, owner: &str, dedup: bool) -> Vec<u8> {
    let dedup = if dedup { "1" } else { "0" };
    format!("{}\n{anchor}\n{owner}\n{dedup}\n", state.as_str()).into_bytes()
}

/// What an ETL checkpoint sidecar's path holds.
enum CkptRead {
    Absent,
    /// A file that does not parse (an unrecognized state token included).
    /// Its establishment is fsync'd before any append byte, so a torn file
    /// predates an append: discarding it and re-anchoring from D's current
    /// length is safe.
    Torn,
    Valid(Ckpt),
}

/// Read an ETL checkpoint sidecar. A file that cannot be read (EACCES,
/// EIO) is an error, not [`CkptRead::Torn`]: it may hold a live checkpoint.
fn read_ckpt(path: &Path) -> std::io::Result<CkptRead> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(parse_ckpt(&bytes).map_or(CkptRead::Torn, CkptRead::Valid)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(CkptRead::Absent),
        Err(e) => Err(e),
    }
}

fn parse_ckpt(bytes: &[u8]) -> Option<Ckpt> {
    let content = std::str::from_utf8(bytes).ok()?;
    let mut lines = content.lines();
    let state = CkptState::parse(lines.next()?.trim())?;
    let anchor: u64 = lines.next()?.trim().parse().ok()?;
    let owner = lines.next()?.trim().to_string();
    if owner.is_empty() {
        return None;
    }
    // `dedup` is the LAST line. New checkpoints are 4 lines
    // (state/anchor/owner/dedup); a checkpoint written by an earlier build of
    // this unreleased series carried a btime as line 4 with dedup last (5
    // lines) — reading the last line parses both identically. A checkpoint with
    // no dedup line at all has a non-`1` last line → `false`, matching the old
    // blind-append semantics.
    let dedup = content
        .lines()
        .last()
        .map(|l| l.trim() == "1")
        .unwrap_or(false);
    Some(Ckpt {
        state,
        anchor,
        owner,
        dedup,
    })
}

/// How often an ETL stage runs: every source partition, at most every
/// 8 h (Java ETLStages.addStage).
pub fn etl_period_secs(source: PartitionGranularity) -> u64 {
    source.approx_seconds().min(8 * 3600)
}

/// Per-PV ETL selection over one PV's chronologically-sorted partition
/// files, as Java PlainStoragePlugin.getETLStreams: hold is met once the
/// oldest partition's first event is at or before the last second of the
/// partition `hold` partitions back; then every partition whose first
/// event is at or before the last second of the partition
/// `hold - gather + 1` back moves. `hold == gather == 0` moves all. A
/// partition without samples moves (the move deletes it); one whose
/// first event cannot be read stays, and is named in `unreadable`.
///
/// The newest partition never moves: the writer may still be appending
/// to it.
fn select_movable(
    sorted: &[PathBuf],
    first_event: impl Fn(&Path) -> anyhow::Result<Option<SystemTime>>,
    now: SystemTime,
    granularity: PartitionGranularity,
    hold: u32,
    gather: u32,
) -> Selection {
    let mut selection = Selection::default();
    let Some((_live, older)) = sorted.split_last() else {
        return selection;
    };
    if hold == 0 && gather == 0 {
        selection.movable = older.to_vec();
        return selection;
    }
    let last_second_before = |partitions_back: i64| {
        let back_secs = partitions_back * granularity.approx_seconds() as i64;
        let back = if back_secs >= 0 {
            now - Duration::from_secs(back_secs as u64)
        } else {
            now + Duration::from_secs(back_secs.unsigned_abs())
        };
        partition_start(back, granularity) - Duration::from_secs(1)
    };
    let hold_time = last_second_before(i64::from(hold));
    let gather_time = last_second_before(i64::from(hold) - i64::from(gather) + 1);

    let mut hold_ok = false;
    for path in older {
        let first = match first_event(path) {
            Ok(Some(first)) => first,
            Ok(None) => {
                selection.movable.push(path.clone());
                continue;
            }
            Err(e) => {
                selection
                    .unreadable
                    .push(format!("reading {}: {e:#}", path.display()));
                continue;
            }
        };
        if !hold_ok {
            if first > hold_time {
                break;
            }
            hold_ok = true;
        }
        if first <= gather_time {
            selection.movable.push(path.clone());
        }
    }
    selection
}

/// What [`select_movable`] chose: the partitions to move, and those it
/// could not read, which stay and fail the PV's run.
#[derive(Debug, Default)]
struct Selection {
    movable: Vec<PathBuf>,
    unreadable: Vec<String>,
}

fn first_event_time(path: &Path) -> anyhow::Result<Option<SystemTime>> {
    Ok(PbFileReader::open(path)?.next_event()?.map(|s| s.timestamp))
}

/// Collect every sample timestamp already stored in a dest partition so a
/// re-copy over a preserved committed tail can SKIP samples D already holds —
/// making the re-copy idempotent by construction, with no dependence on any
/// filesystem-provided birth time.
/// Only called when D is known non-empty (`len_before > 0`), so a missing file
/// or read error propagates (aborting the move, keeping the source for a retry)
/// rather than silently producing a duplicate.
/// Collect the timestamps in dest partition `path` that fall in the half-open
/// range `[lo, hi)`. Bounding to one source partition's range keeps the dedup
/// set O(source partition) rather than O(dest partition): a coarse LTS-year D
/// holds millions of samples, but — since each finer source covers a DISJOINT
/// sub-range of D — only the one-finer-partition slice `[lo, hi)` that overlaps
/// this source can collide with a source sample. Reading all of D would build a
/// multi-hundred-MB set for nothing (and OOM a constrained node), and this dedup
/// path runs on every committed-owner retry.
fn read_partition_timestamps_in_range(
    path: &Path,
    lo: SystemTime,
    hi: SystemTime,
) -> anyhow::Result<HashSet<SystemTime>> {
    let mut reader = PbFileReader::open(path)?;
    let mut set = HashSet::new();
    while let Some(sample) = reader.next_event()? {
        if sample.timestamp >= lo && sample.timestamp < hi {
            set.insert(sample.timestamp);
        }
    }
    Ok(set)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;

    fn p(part: &str) -> PathBuf {
        PathBuf::from(format!("/data/SIM/Sine:{part}.pb"))
    }

    fn utc(y: i32, mo: u32, d: u32, h: u32, mi: u32, sec: u32) -> SystemTime {
        use chrono::TimeZone;
        chrono::Utc
            .with_ymd_and_hms(y, mo, d, h, mi, sec)
            .unwrap()
            .into()
    }

    /// Hour partitions of 2024-03-10 keyed by hour, each with the given
    /// first event; selection as of 12:30 with hold 5, gather 3, so hold
    /// is met at 06:59:59 and gather reaches 08:59:59.
    fn select_hours(first_events: &[(u32, SystemTime)]) -> Vec<PathBuf> {
        let files: Vec<PathBuf> = first_events
            .iter()
            .map(|(h, _)| p(&format!("2024_03_10_{h:02}")))
            .collect();
        let by_path: HashMap<PathBuf, SystemTime> = files
            .iter()
            .cloned()
            .zip(first_events.iter().map(|(_, t)| *t))
            .collect();
        select_movable(
            &files,
            |path| Ok(by_path.get(path).copied()),
            utc(2024, 3, 10, 12, 30, 0),
            PartitionGranularity::Hour,
            5,
            3,
        )
        .movable
    }

    #[test]
    fn select_movable_hold_met_at_last_second_of_hold_partition() {
        let at = |h, m, sec| utc(2024, 3, 10, h, m, sec);
        let mut events = vec![(6, at(6, 59, 59))];
        events.extend((7..=12).map(|h| (h, at(h, 0, 0))));
        assert_eq!(
            select_hours(&events),
            vec![p("2024_03_10_06"), p("2024_03_10_07"), p("2024_03_10_08")]
        );

        let events: Vec<_> = (7..=12).map(|h| (h, at(h, 0, 0))).collect();
        assert!(
            select_hours(&events).is_empty(),
            "oldest first event 07:00:00 is past hold (06:59:59)"
        );
    }

    #[test]
    fn select_movable_gathers_up_to_last_second_of_gather_partition() {
        let at = |h, m, sec| utc(2024, 3, 10, h, m, sec);
        let events = vec![
            (5, at(5, 0, 0)),
            (8, at(8, 59, 59)),
            (9, at(9, 0, 0)),
            (12, at(12, 0, 0)),
        ];
        assert_eq!(
            select_hours(&events),
            vec![p("2024_03_10_05"), p("2024_03_10_08")]
        );
    }

    #[test]
    fn select_movable_never_moves_newest_partition() {
        let files = vec![p("2024_03_01"), p("2024_03_02")];
        let movable = select_movable(
            &files,
            |path| {
                Ok(Some(if path == p("2024_03_01") {
                    utc(2024, 3, 1, 0, 0, 0)
                } else {
                    utc(2024, 3, 2, 0, 0, 0)
                }))
            },
            utc(2024, 6, 1, 0, 0, 0),
            PartitionGranularity::Day,
            5,
            3,
        )
        .movable;
        assert_eq!(movable, vec![p("2024_03_01")]);
    }

    #[test]
    fn select_movable_hold_and_gather_zero_moves_all_but_newest() {
        let files = vec![p("2024_03_01"), p("2024_03_02"), p("2024_03_03")];
        let movable = select_movable(
            &files,
            |_| Ok(None),
            utc(2024, 3, 3, 0, 0, 0),
            PartitionGranularity::Day,
            0,
            0,
        )
        .movable;
        assert_eq!(movable, files[..2].to_vec());
        assert!(
            select_movable(
                &[],
                |_| Ok(None),
                SystemTime::now(),
                PartitionGranularity::Day,
                0,
                0
            )
            .movable
            .is_empty()
        );
    }

    /// A partition with no sample has no first event to hold it back;
    /// a partition whose first event cannot be read stays put, named.
    #[test]
    fn select_movable_moves_empty_and_skips_unreadable_partitions() {
        let files = vec![p("2024_03_01"), p("2024_03_02"), p("2024_03_03")];
        let selection = select_movable(
            &files,
            |path| {
                if path == p("2024_03_01") {
                    Ok(None)
                } else {
                    anyhow::bail!("unreadable")
                }
            },
            utc(2024, 3, 3, 0, 0, 0),
            PartitionGranularity::Day,
            5,
            3,
        );
        assert_eq!(selection.movable, vec![p("2024_03_01")]);
        assert_eq!(selection.unreadable.len(), 1, "{selection:?}");
        assert!(
            selection.unreadable[0].contains("2024_03_02"),
            "{selection:?}"
        );
    }

    #[test]
    fn etl_period_is_source_partition_capped_at_eight_hours() {
        assert_eq!(etl_period_secs(PartitionGranularity::Hour), 3600);
        assert_eq!(etl_period_secs(PartitionGranularity::Day), 8 * 3600);
    }

    /// STS hour / hold 5 / gather 3 (the README tiers), ETL on its period
    /// while one partition fills per hour: the tier stays bounded instead
    /// of gaining partitions every cycle.
    #[tokio::test]
    async fn run_once_drains_source_as_fast_as_it_fills() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let period = etl_period_secs(PartitionGranularity::Hour);
        let pv = "DRAIN:PV";
        let exec = EtlExecutor::new(src.clone(), dest.clone(), period, 5, 3)
            .with_pv_registry(registry_with(&[pv]));
        let t0 = partition_start(
            SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS),
            PartitionGranularity::Hour,
        );
        let mut most = 0;
        for h in 0..48u64 {
            let hour = t0 + Duration::from_secs(h * 3600);
            let sample = ArchiverSample::new(
                hour + Duration::from_secs(60),
                ArchiverValue::ScalarDouble(h as f64),
            );
            src.append_event(pv, sample.value.db_type(), &sample)
                .await
                .unwrap();
            src.flush_writes().await.unwrap();
            if (h * 3600) % period == 0 {
                exec.run_once(hour + Duration::from_secs(1800))
                    .await
                    .unwrap();
            }
            let held = crate::storage::plainpb::list_pv_pb_files_pub(src.root_folder(), pv)
                .unwrap()
                .len();
            most = most.max(held);
        }
        assert!(most <= 7, "STS held up to {most} partitions of one PV");
    }

    /// The failures are the PVs whose ETL failed in the latest run, with
    /// the runs in a row that failed; a run that succeeds clears its PV.
    #[cfg(unix)]
    #[tokio::test]
    async fn failures_hold_the_pvs_the_latest_run_failed() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest, 3600, 5, 3)
            .with_pv_registry(registry_with(&["ETL:Fine", "LOCKED:Pv"]));
        for pv in ["ETL:Fine", "LOCKED:Pv"] {
            write_source_partition(&src, pv, &[sample_at(BASE_SECS, 1.0)]).await;
        }
        let locked = tmp.path().join("sts/LOCKED");
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::read_dir(&locked).is_ok() {
            std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
            eprintln!("skipped: root reads a mode-000 directory");
            return;
        }
        let at = |h: u64| SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + h * 3600);

        exec.run_once(at(1)).await.unwrap();
        exec.run_once(at(2)).await.unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
        let failures = exec.failures();
        assert_eq!(failures.len(), 1, "{failures:?}");
        let (pv, failure) = &failures[0];
        assert_eq!(pv, "LOCKED:Pv");
        assert_eq!(
            (failure.runs, failure.since, failure.last),
            (2, at(1), at(2))
        );
        assert!(!failure.error.is_empty());

        exec.run_once(at(3)).await.unwrap();
        assert!(exec.failures().is_empty());
    }

    /// A run leaves a PV whose files another move or a mgmt change works
    /// on past one ETL period for a later run, and moves the other PVs.
    #[tokio::test]
    async fn a_busy_pv_holds_up_no_other_pv_of_the_run() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest, 1, 0, 0)
            .with_pv_registry(registry_with(&["ETL:Busy", "ETL:Free"]));
        let mut older = Vec::new();
        for pv in ["ETL:Busy", "ETL:Free"] {
            older.push(write_source_partition(&src, pv, &[sample_at(BASE_SECS, 1.0)]).await);
            write_source_partition(&src, pv, &[sample_at(BASE_SECS + 3600, 2.0)]).await;
        }

        let _busy = exec.pv_locks().lock("ETL:Busy").await;
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + 7200);
        tokio::time::timeout(Duration::from_secs(5), exec.run_once(at))
            .await
            .expect("the run waits on no PV")
            .unwrap();
        assert!(older[0].exists(), "the busy PV is left for a later run");
        assert!(!older[1].exists(), "the free PV moved");
        assert!(exec.failures().is_empty());
    }

    /// A dest checkpoint made a named pipe, whose read hangs, as on a dead
    /// mount, until this is dropped.
    #[cfg(unix)]
    struct HungCheckpoint(PathBuf);

    #[cfg(unix)]
    impl HungCheckpoint {
        fn new(dest: &PlainPbStoragePlugin, pv: &str) -> Option<Self> {
            let d_path = dest.file_path_for(pv, sample_at(BASE_SECS, 1.0).timestamp);
            std::fs::create_dir_all(d_path.parent().unwrap()).unwrap();
            let ckpt = d_path.with_extension("pb.etl_ckpt");
            let made = std::process::Command::new("mkfifo").arg(&ckpt).status();
            if !made.is_ok_and(|s| s.success()) {
                eprintln!("skipped: no mkfifo");
                return None;
            }
            Some(Self(ckpt))
        }
    }

    #[cfg(unix)]
    impl Drop for HungCheckpoint {
        fn drop(&mut self) {
            // Opened for both, it opens with no reader. Not a checkpoint: it
            // reads as torn and is reaped.
            let pipe = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&self.0);
            if let Ok(mut w) = pipe {
                let _ = std::io::Write::write_all(&mut w, b"torn");
            }
        }
    }

    /// A PV whose work hangs past one ETL period is left running, failed:
    /// the run moves the PVs after it, and later runs skip the PV until
    /// that work ends.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_hung_pv_is_left_running_and_the_run_goes_on() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 2, 0, 0)
            .with_pv_registry(registry_with(&["ETL:A-Hung", "ETL:B-Free"]));
        let mut older = Vec::new();
        for pv in ["ETL:A-Hung", "ETL:B-Free"] {
            older.push(write_source_partition(&src, pv, &[sample_at(BASE_SECS, 1.0)]).await);
            write_source_partition(&src, pv, &[sample_at(BASE_SECS + 3600, 2.0)]).await;
        }
        let Some(hung) = HungCheckpoint::new(&dest, "ETL:A-Hung") else {
            return;
        };

        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + 7200);
        for (run, takes) in [(0, Duration::from_secs(5)), (1, Duration::from_secs(1))] {
            // The second run skips the PV left running at once.
            tokio::time::timeout(takes, exec.run_once(at))
                .await
                .expect("the run goes on past the hung PV")
                .unwrap();
            let failed = exec.failures();
            assert_eq!(failed.len(), 1, "run {run}");
            assert_eq!(failed[0].0, "ETL:A-Hung");
            assert!(failed[0].1.error.contains("left running"), "{failed:?}");
        }
        assert!(!older[1].exists(), "the PV after the hung one moved");

        drop(hung);
        let free = tokio::time::timeout(Duration::from_secs(5), exec.pv_locks().lock("ETL:A-Hung"))
            .await
            .expect("the hung work ends and frees the PV");
        drop(free);
        exec.run_once(at).await.unwrap();
        assert!(exec.failures().is_empty());
        assert!(!older[0].exists());
    }

    /// One PV is left running at a time: with a second PV hung, as every
    /// PV on a dead mount is, the run waits on it rather than leave a
    /// blocked thread per PV.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_run_leaves_one_hung_pv_running_at_a_time() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = Arc::new(
            EtlExecutor::new(src.clone(), dest.clone(), 1, 0, 0)
                .with_pv_registry(registry_with(&["ETL:A-Hung", "ETL:B-Hung"])),
        );
        for pv in ["ETL:A-Hung", "ETL:B-Hung"] {
            write_source_partition(&src, pv, &[sample_at(BASE_SECS, 1.0)]).await;
            write_source_partition(&src, pv, &[sample_at(BASE_SECS + 3600, 2.0)]).await;
        }
        let (Some(_hung_a), Some(hung_b)) = (
            HungCheckpoint::new(&dest, "ETL:A-Hung"),
            HungCheckpoint::new(&dest, "ETL:B-Hung"),
        ) else {
            return;
        };

        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + 7200);
        let run = tokio::spawn({
            let exec = exec.clone();
            async move { exec.run_once(at).await }
        });
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(!run.is_finished(), "a second hung PV was left running");
        drop(hung_b);
        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("the run ends once the second PV's work does")
            .unwrap()
            .unwrap();
        let failed: Vec<String> = exec.failures().into_iter().map(|(pv, _)| pv).collect();
        assert_eq!(failed, ["ETL:A-Hung"]);
    }

    /// A run waits for a PV's files that another move or a mgmt change
    /// holds for a moment: both ETL stages walk the PVs in one order, and
    /// one skipping each PV the other held would leave it unmoved.
    #[tokio::test]
    async fn a_pv_busy_for_a_moment_moves_in_the_same_run() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest, 3600, 0, 0)
            .with_pv_registry(registry_with(&["ETL:Busy"]));
        let older = write_source_partition(&src, "ETL:Busy", &[sample_at(BASE_SECS, 1.0)]).await;
        write_source_partition(&src, "ETL:Busy", &[sample_at(BASE_SECS + 3600, 2.0)]).await;

        let busy = exec.pv_locks().lock("ETL:Busy").await;
        let freed = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            drop(busy);
        });
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + 7200);
        tokio::time::timeout(Duration::from_secs(5), exec.run_once(at))
            .await
            .expect("the run ends once the files are freed")
            .unwrap();
        freed.await.unwrap();
        assert!(!older.exists(), "moved in the same run");
        assert!(exec.failures().is_empty());
    }

    /// A move flushes its own PV's writers only: another PV's writer that
    /// fails to flush, here into a file deleted under it, fails no move.
    #[tokio::test]
    async fn another_pvs_failed_flush_fails_no_move() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 0)
            .with_pv_registry(registry_with(&["ETL:X"]));
        let older = write_source_partition(&src, "ETL:X", &[sample_at(BASE_SECS, 1.0)]).await;
        write_source_partition(&src, "ETL:X", &[sample_at(BASE_SECS + 3600, 2.0)]).await;
        let other = sample_at(BASE_SECS, 3.0);
        dest.append_event("ETL:Y", other.value.db_type(), &other)
            .await
            .unwrap();
        std::fs::remove_file(dest.file_path_for("ETL:Y", other.timestamp)).unwrap();

        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + 7200);
        exec.run_once(at).await.unwrap();
        assert!(!older.exists(), "moved");
        assert!(exec.failures().is_empty(), "{:?}", exec.failures());
    }

    /// A PV a run leaves for later, its files busy, keeps the failure the
    /// last run that looked at it found.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_busy_pv_keeps_its_last_failure() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest, 1, 5, 3)
            .with_pv_registry(registry_with(&["LOCKED:Pv"]));
        write_source_partition(&src, "LOCKED:Pv", &[sample_at(BASE_SECS, 1.0)]).await;
        let locked = tmp.path().join("sts/LOCKED");
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::read_dir(&locked).is_ok() {
            std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
            eprintln!("skipped: root reads a mode-000 directory");
            return;
        }
        let at = |h: u64| SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + h * 3600);
        exec.run_once(at(1)).await.unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();

        let busy = exec.pv_locks().lock("LOCKED:Pv").await;
        exec.run_once(at(2)).await.unwrap();
        let failures = exec.failures();
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert_eq!((failures[0].1.runs, failures[0].1.last), (1, at(1)));

        drop(busy);
        exec.run_once(at(3)).await.unwrap();
        assert!(exec.failures().is_empty());
    }

    /// A run that moves nothing, its source tier gone, leaves no failure
    /// of an earlier run standing.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_run_with_no_source_clears_the_failures() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest, 3600, 5, 3)
            .with_pv_registry(registry_with(&["LOCKED:Pv"]));
        write_source_partition(&src, "LOCKED:Pv", &[sample_at(BASE_SECS, 1.0)]).await;
        let locked = tmp.path().join("sts/LOCKED");
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::read_dir(&locked).is_ok() {
            std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
            eprintln!("skipped: root reads a mode-000 directory");
            return;
        }
        let at = |h: u64| SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + h * 3600);
        exec.run_once(at(1)).await.unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(exec.failures().len(), 1);

        std::fs::remove_dir_all(tmp.path().join("sts")).unwrap();
        exec.run_once(at(2)).await.unwrap();
        assert!(exec.failures().is_empty(), "{:?}", exec.failures());
    }

    /// A source tier the ETL cannot look into, as a mount gone stale,
    /// fails each PV of the run rather than reading as an empty tier.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_unreadable_source_tier_fails_its_pvs() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let mount = tmp.path().join("mount");
        let src = plugin(mount.join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest, 3600, 5, 3)
            .with_pv_registry(registry_with(&["LOCKED:Pv"]));
        write_source_partition(&src, "LOCKED:Pv", &[sample_at(BASE_SECS, 1.0)]).await;
        std::fs::set_permissions(&mount, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::read_dir(&mount).is_ok() {
            std::fs::set_permissions(&mount, std::fs::Permissions::from_mode(0o755)).unwrap();
            eprintln!("skipped: root reads a mode-000 directory");
            return;
        }
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + 3600);
        exec.run_once(at).await.unwrap();
        std::fs::set_permissions(&mount, std::fs::Permissions::from_mode(0o755)).unwrap();
        let failed: Vec<_> = exec.failures().into_iter().map(|(pv, _)| pv).collect();
        assert_eq!(failed, ["LOCKED:Pv"]);
    }

    /// A PV whose ETL cannot progress is reported though no move failed:
    /// a held partition it cannot read, or a dest checkpoint it cannot
    /// read.
    #[cfg(unix)]
    #[tokio::test]
    async fn failures_hold_a_pv_whose_etl_cannot_progress() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 5, 3)
            .with_pv_registry(registry_with(&["ETL:Corrupt", "ETL:Ckpt"]));
        let corrupt =
            write_source_partition(&src, "ETL:Corrupt", &[sample_at(BASE_SECS, 1.0)]).await;
        write_source_partition(&src, "ETL:Corrupt", &[sample_at(BASE_SECS + 3600, 2.0)]).await;
        std::fs::write(&corrupt, b"\xff\xff\xff\xff\n").unwrap();
        let d_path = dest.file_path_for("ETL:Ckpt", sample_at(BASE_SECS, 1.0).timestamp);
        std::fs::create_dir_all(d_path.parent().unwrap()).unwrap();
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        std::fs::write(&ckpt, b"copying").unwrap();
        std::fs::set_permissions(&ckpt, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::read(&ckpt).is_ok() {
            eprintln!("skipped: root reads a mode-000 file");
            return;
        }

        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + 30 * 24 * 3600);
        exec.run_once(now).await.unwrap();
        std::fs::set_permissions(&ckpt, std::fs::Permissions::from_mode(0o644)).unwrap();
        let failed: Vec<String> = exec.failures().into_iter().map(|(pv, _)| pv).collect();
        assert_eq!(failed, ["ETL:Ckpt", "ETL:Corrupt"]);
    }

    /// Choosing what to move opens held partitions; one whose open hangs,
    /// as on a dead mount, does not stall the runtime. A named pipe opens
    /// only once something writes it.
    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn a_partition_whose_open_hangs_does_not_stall_the_runtime() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest, 3600, 5, 3)
            .with_pv_registry(registry_with(&["ETL:Hung"]));
        let old = write_source_partition(&src, "ETL:Hung", &[sample_at(BASE_SECS, 1.0)]).await;
        write_source_partition(&src, "ETL:Hung", &[sample_at(BASE_SECS + 3600, 2.0)]).await;
        std::fs::remove_file(&old).unwrap();
        let made = std::process::Command::new("mkfifo").arg(&old).status();
        if !made.is_ok_and(|s| s.success()) {
            eprintln!("skipped: no mkfifo");
            return;
        }
        let pipe = old.clone();
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(2));
            // A header that does not decode: the partition is skipped.
            let mut w = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&pipe)
                .unwrap();
            std::io::Write::write_all(&mut w, b"\xff\n").unwrap();
        });

        let run = tokio::spawn(async move {
            exec.run_once(SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + 30 * 86400))
                .await
        });
        let started = std::time::Instant::now();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let woke = started.elapsed();
        release.join().unwrap();
        run.await.unwrap().unwrap();
        assert!(woke < Duration::from_secs(1), "woke after {woke:?}");
    }

    /// Reading a dest checkpoint that hangs, as on a dead mount, does not
    /// stall the runtime either. A named pipe reads only once something
    /// writes it.
    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn a_checkpoint_whose_read_hangs_does_not_stall_the_runtime() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 5, 3)
            .with_pv_registry(registry_with(&["ETL:Hung"]));
        write_source_partition(&src, "ETL:Hung", &[sample_at(BASE_SECS, 1.0)]).await;
        let d_path = dest.file_path_for("ETL:Hung", sample_at(BASE_SECS, 1.0).timestamp);
        std::fs::create_dir_all(d_path.parent().unwrap()).unwrap();
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let made = std::process::Command::new("mkfifo").arg(&ckpt).status();
        if !made.is_ok_and(|s| s.success()) {
            eprintln!("skipped: no mkfifo");
            return;
        }
        let pipe = ckpt.clone();
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(2));
            // Not a checkpoint: it reads as torn and is reaped.
            let mut w = std::fs::OpenOptions::new().write(true).open(&pipe).unwrap();
            std::io::Write::write_all(&mut w, b"torn").unwrap();
        });

        let run = tokio::spawn(async move {
            exec.run_once(SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + 30 * 86400))
                .await
        });
        let started = std::time::Instant::now();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let woke = started.elapsed();
        release.join().unwrap();
        run.await.unwrap().unwrap();
        assert!(woke < Duration::from_secs(1), "woke after {woke:?}");
        assert!(!ckpt.exists());
    }

    /// ETL walks the registry, not the tier: each registered PV's files
    /// are found by its key (`-` folds like `:`), a paused PV and files of
    /// an unregistered name stay, and one PV whose directory cannot be
    /// read does not stop the others.
    #[cfg(unix)]
    #[tokio::test]
    async fn run_once_moves_each_registered_pv_by_its_key() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let registry = registry_with(&["ETL:A-B", "ETL:Held", "A:Locked"]);
        registry.set_status("ETL:Held", PvStatus::Paused).unwrap();
        let exec =
            EtlExecutor::new(src.clone(), dest.clone(), 3600, 5, 3).with_pv_registry(registry);

        let old = sample_at(BASE_SECS, 1.0);
        let live = sample_at(BASE_SECS + 3600, 2.0);
        for pv in ["ETL:A-B", "ETL:Held", "ETL:Gone", "A:Locked"] {
            write_source_partition(&src, pv, std::slice::from_ref(&old)).await;
            write_source_partition(&src, pv, std::slice::from_ref(&live)).await;
        }
        let locked = tmp.path().join("sts/A");
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();

        let result = exec
            .run_once(SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + 30 * 86400))
            .await;
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
        result.unwrap();

        let moved = dest.file_path_for("ETL:A-B", old.timestamp);
        assert!(
            moved.starts_with(tmp.path().join("mts/ETL/A")),
            "dest partition under the Java key: {moved:?}"
        );
        assert_eq!(count_samples(&moved), 1, "ETL:A-B's old partition moved");
        assert!(!src.file_path_for("ETL:A-B", old.timestamp).exists());
        assert!(src.file_path_for("ETL:A-B", live.timestamp).exists());
        for pv in ["ETL:Held", "ETL:Gone", "A:Locked"] {
            assert!(
                src.file_path_for(pv, old.timestamp).exists(),
                "{pv}'s old partition stays in the source tier"
            );
            assert!(!dest.file_path_for(pv, old.timestamp).exists());
        }
    }

    // ---- crash-safety tests for the idempotent copy (finding #9) ----

    use crate::storage::partition::PartitionGranularity;
    use crate::types::{ArchiverSample, ArchiverValue};
    use std::time::SystemTime;

    // 2023-11-14 22:13:20 UTC — 800s into hour 22 of day 2023_11_14, so a
    // block of a few dozen seconds stays inside hour 22, while hour 22 and
    // hour 23 share the same day partition.
    const BASE_SECS: u64 = 1_700_000_000;

    fn sample_at(secs: u64, v: f64) -> ArchiverSample {
        ArchiverSample::new(
            SystemTime::UNIX_EPOCH + Duration::from_secs(secs),
            ArchiverValue::ScalarDouble(v),
        )
    }

    fn plugin(root: PathBuf, name: &str, g: PartitionGranularity) -> Arc<PlainPbStoragePlugin> {
        Arc::new(PlainPbStoragePlugin::new(name, root, g))
    }

    fn registry_with(pvs: &[&str]) -> Arc<PvRegistry> {
        let registry = PvRegistry::in_memory().unwrap();
        for pv in pvs {
            registry
                .register_pv(
                    pv,
                    crate::types::ArchDbType::ScalarDouble,
                    &crate::registry::SampleMode::Monitor,
                    1,
                )
                .unwrap();
        }
        Arc::new(registry)
    }

    /// Append `samples` (all in one source partition) via the source tier
    /// and flush, returning the on-disk source partition path.
    async fn write_source_partition(
        src: &PlainPbStoragePlugin,
        pv: &str,
        samples: &[ArchiverSample],
    ) -> PathBuf {
        let dbr = samples[0].value.db_type();
        for s in samples {
            src.append_event(pv, dbr, s).await.unwrap();
        }
        src.flush_writes().await.unwrap();
        src.file_path_for(pv, samples[0].timestamp)
    }

    fn count_samples(path: &Path) -> usize {
        let mut r = PbFileReader::open(path).unwrap();
        let mut n = 0;
        while r.next_event().unwrap().is_some() {
            n += 1;
        }
        n
    }

    /// A run finishes a paused PV's move begun before it paused, and moves
    /// none of its other partitions, which stay until it resumes.
    #[tokio::test]
    async fn a_run_finishes_a_paused_pvs_begun_move_alone() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let pv = "PAUSED:Pv";
        let registry = registry_with(&[pv]);
        registry.set_status(pv, PvStatus::Paused).unwrap();
        let exec =
            EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 0).with_pv_registry(registry);

        let begun: Vec<_> = (0..5).map(|i| sample_at(BASE_SECS + i, i as f64)).collect();
        let s_path = write_source_partition(&src, pv, &begun).await;
        let later: Vec<_> = (0..5)
            .map(|i| sample_at(BASE_SECS + 3600 + i, i as f64))
            .collect();
        let later_path = write_source_partition(&src, pv, &later).await;
        let newest = [sample_at(BASE_SECS + 7200, 0.0)];
        write_source_partition(&src, pv, &newest).await;
        let d_path = dest.file_path_for(pv, begun[0].timestamp);
        std::fs::create_dir_all(d_path.parent().unwrap()).unwrap();
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let owner = s_path.file_name().unwrap().to_str().unwrap();
        std::fs::write(&ckpt, ckpt_contents(CkptState::Copying, 0, owner, false)).unwrap();

        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + 30 * 86400);
        exec.run_once(now).await.unwrap();

        assert!(!s_path.exists(), "the begun move is finished");
        assert!(!ckpt.exists());
        assert_eq!(count_samples(&d_path), begun.len());
        assert!(later_path.exists(), "a paused PV's partition stays");
    }

    #[tokio::test]
    async fn move_file_fresh_copy_commits_and_cleans() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..50)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");

        exec.move_file(pv, &s_path).await.unwrap();

        assert_eq!(count_samples(&d_path), 50, "dest holds every sample once");
        assert!(!s_path.exists(), "source deleted after durable copy");
        assert!(!ckpt.exists(), "checkpoint cleared on commit");
    }

    /// A move whose caller goes away, as a consolidateDataForPV request
    /// whose client hangs up, still runs whole: it never frees the move
    /// gate while its copy goes on, for a retry to copy over it.
    #[tokio::test]
    async fn a_move_whose_caller_is_dropped_still_runs_whole() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = Arc::new(EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100));

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..50)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);

        let locks = exec.pv_locks();
        let in_flight_move = locks.lock(pv).await;
        let caller = tokio::spawn({
            let (exec, s_path) = (exec.clone(), s_path.clone());
            async move { exec.move_file(pv, &s_path).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        caller.abort();
        drop(in_flight_move);
        // The lock is fair: this waits for the move queued on it first.
        let _moved = locks.lock(pv).await;

        assert_eq!(count_samples(&d_path), 50);
        assert!(!s_path.exists());
    }

    /// A partition's header may name another PV (a file placed under a
    /// PV's key by hand, or by a rename that kept headers). The move
    /// routes by the PV it was asked to move, never by the header.
    #[tokio::test]
    async fn move_file_routes_by_given_pv_not_header_pvname() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let samples: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let old_path = write_source_partition(&src, "Old:PV", &samples).await;
        let new_path = src.file_path_for("New:PV", samples[0].timestamp);
        std::fs::create_dir_all(new_path.parent().unwrap()).unwrap();
        std::fs::rename(&old_path, &new_path).unwrap();
        assert_eq!(
            PbFileReader::open(&new_path).unwrap().description().pv_name,
            "Old:PV",
            "test premise: header still carries the old name"
        );

        assert!(exec.move_file("New:PV", &new_path).await.unwrap());

        let d_new = dest.file_path_for("New:PV", samples[0].timestamp);
        let d_old = dest.file_path_for("Old:PV", samples[0].timestamp);
        assert_eq!(count_samples(&d_new), 20, "data lands under the NEW name");
        assert!(!d_old.exists(), "nothing may land under the old name");
        assert_eq!(
            PbFileReader::open(&d_new).unwrap().description().pv_name,
            "New:PV",
            "dest header is written with the routed name"
        );
        assert!(!new_path.exists(), "source deleted after durable copy");
    }

    #[tokio::test]
    async fn move_file_owner_retry_truncates_partial_not_duplicated() {
        // Simulates a crash after a prior attempt appended a PREFIX of S to
        // D and left an owner checkpoint (anchor = D's length before S = 0).
        // The retry must truncate the partial away and re-append exactly
        // once — never 10 + 50.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..50)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");

        // Stage the failed-attempt state: a 10-sample partial in D and a
        // `copying` owner checkpoint whose anchor is D's pre-append length (0).
        let dbr = samples[0].value.db_type();
        for s in &samples[..10] {
            dest.append_event(pv, dbr, s).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Copying, 0, s_filename, false),
        )
        .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        assert_eq!(
            count_samples(&d_path),
            50,
            "partial prefix truncated, not duplicated"
        );
        assert!(!s_path.exists());
        assert!(!ckpt.exists());
    }

    #[tokio::test]
    async fn move_file_owner_retry_preserves_prior_source_truncates_only_partial() {
        // The delicate case: truncate rolls D back to a NON-ZERO anchor
        // (a prior source already committed into D). The retry must drop
        // only S's failed partial past the anchor and re-append S once,
        // leaving the prior source's samples byte-for-byte intact — never
        // truncate to 0, never duplicate.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        // A prior source (hour 22) already aggregated into the same day D;
        // S covers hour 23 and appends after it, so the anchor is > 0.
        let prior: Vec<_> = (0..25)
            .map(|i| sample_at(BASE_SECS + i, 100.0 + i as f64))
            .collect();
        let s: Vec<_> = (0..40)
            .map(|i| sample_at(BASE_SECS + 3600 + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &s).await;
        let d_path = dest.file_path_for(pv, s[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let dbr = s[0].value.db_type();

        // Commit the prior source into D, then record D's length: this is
        // the byte boundary S's checkpoint anchors to.
        for e in &prior {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let anchor = std::fs::metadata(&d_path).unwrap().len();
        assert!(anchor > 0, "prior source yields a non-zero anchor");

        // Stage S's failed mid-copy: a 15-sample partial appended PAST the
        // anchor, plus S's `copying` owner checkpoint recorded at the anchor.
        for e in &s[..15] {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Copying, anchor, s_filename, false),
        )
        .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        // 25 prior + 40 for S, each exactly once. A truncate-to-0 would
        // give 40; a non-truncated partial would give 25 + 15 + 40 = 80.
        assert_eq!(
            count_samples(&d_path),
            25 + 40,
            "partial truncated at anchor>0; prior source preserved, S once"
        );
        assert!(!s_path.exists());
        assert!(!ckpt.exists());
    }

    #[tokio::test]
    async fn move_file_defers_to_other_source_owning_checkpoint() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..30)
            .map(|i| sample_at(BASE_SECS + 3600 + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");

        // A DIFFERENT source (still present on disk) owns an in-flight
        // (`copying`) checkpoint on D.
        let owner_name = "SimpleSine:2023_11_14_22.pb";
        let owner_path = s_path.parent().unwrap().join(owner_name);
        std::fs::write(&owner_path, b"partial").unwrap();
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Copying, 0, owner_name, false),
        )
        .unwrap();

        // Must defer: return Ok without touching D, source, or checkpoint.
        exec.move_file(pv, &s_path).await.unwrap();

        assert!(s_path.exists(), "source kept when deferring");
        assert!(!d_path.exists(), "dest partition untouched when deferring");
        let Ok(CkptRead::Valid(ck)) = read_ckpt(&ckpt) else {
            panic!("owner checkpoint intact");
        };
        assert_eq!(ck.owner, owner_name);
    }

    /// Make `path` unreadable; `false` where that does not stop a read (root).
    #[cfg(unix)]
    fn make_unreadable(path: &Path) -> bool {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o000)).unwrap();
        std::fs::read(path).is_err()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn move_file_keeps_a_checkpoint_it_cannot_read() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..40)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let owner = s_path.file_name().unwrap().to_str().unwrap();
        dest.create_etl_sidecar(&ckpt, &ckpt_contents(CkptState::Copying, 0, owner, false))
            .unwrap();
        if !make_unreadable(&ckpt) {
            return;
        }

        assert!(exec.move_file(pv, &s_path).await.is_err());

        assert!(ckpt.exists(), "checkpoint kept");
        assert!(s_path.exists(), "source kept");
        assert!(!d_path.exists(), "nothing copied");
    }

    /// A sidecar of the source the mover cannot stat (a symlink to itself:
    /// ELOOP) is not read as absent: the move stops with the source kept.
    #[cfg(unix)]
    #[tokio::test]
    async fn move_file_stops_on_a_source_sidecar_it_cannot_stat() {
        for ext in ["pb.etl_ckpt", "pb.etl_done"] {
            let tmp = tempfile::tempdir().unwrap();
            let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
            let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
            let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

            let pv = "SimpleSine";
            let samples: Vec<_> = (0..40)
                .map(|i| sample_at(BASE_SECS + i, i as f64))
                .collect();
            let s_path = write_source_partition(&src, pv, &samples).await;
            let sidecar = s_path.with_extension(ext);
            std::os::unix::fs::symlink(&sidecar, &sidecar).unwrap();

            assert!(exec.move_file(pv, &s_path).await.is_err(), "{ext}");

            assert!(s_path.exists(), "{ext}: source kept");
            let d_path = dest.file_path_for(pv, samples[0].timestamp);
            assert!(!d_path.exists(), "{ext}: nothing copied");
        }
    }

    #[tokio::test]
    async fn move_file_discards_torn_checkpoint_and_copies_once() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..40)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");

        // Torn checkpoint: unparseable content, D not yet created. A torn
        // ckpt is fsync'd before any append, so no partial exists — the
        // mover discards it and copies fresh.
        dest.create_etl_sidecar(&ckpt, b"garbage-not-a-length")
            .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        assert_eq!(count_samples(&d_path), 40, "copied exactly once");
        assert!(!s_path.exists());
        assert!(!ckpt.exists());
    }

    #[tokio::test]
    async fn move_file_concurrent_same_dest_partition_no_corruption() {
        // Two sources (hour 22 + hour 23, same day → same dest partition D)
        // moved concurrently. The PV's lock serializes them so D ends with
        // both sources' samples, each exactly once, and no torn frames.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let s1: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s2: Vec<_> = (0..30)
            .map(|i| sample_at(BASE_SECS + 3600 + i, i as f64))
            .collect();
        let s1_path = write_source_partition(&src, pv, &s1).await;
        let s2_path = write_source_partition(&src, pv, &s2).await;
        let d_path = dest.file_path_for(pv, s1[0].timestamp);
        assert_eq!(
            d_path,
            dest.file_path_for(pv, s2[0].timestamp),
            "both hours land in the same day partition"
        );

        let (r1, r2) = tokio::join!(exec.move_file(pv, &s1_path), exec.move_file(pv, &s2_path));
        r1.unwrap();
        r2.unwrap();

        assert_eq!(
            count_samples(&d_path),
            50,
            "both sources present, each once"
        );
        assert!(!s1_path.exists());
        assert!(!s2_path.exists());
        assert!(!d_path.with_extension("pb.etl_ckpt").exists());
    }

    #[tokio::test]
    async fn shared_locks_serialize_cross_executor_moves_without_loss() {
        // MTS is `STS→MTS`'s DEST and `MTS→LTS`'s SOURCE (shared plugin).
        // Without shared locks, STS→MTS appending to an MTS day
        // partition D can interleave with MTS→LTS reading-then-deleting D,
        // losing the appended samples. With the PV's lock shared across the
        // chain the two moves serialize, so every sample ends in exactly one
        // of MTS-D or the LTS partition — none lost, none duplicated —
        // whichever move takes the lock first.
        let tmp = tempfile::tempdir().unwrap();
        let sts = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let mts = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let lts = plugin(tmp.path().join("lts"), "LTS", PartitionGranularity::Year);

        let locks = PvFileLocks::default();
        let sts_mts = EtlExecutor::new(sts.clone(), mts.clone(), 3600, 0, 100)
            .with_shared_pv_locks(locks.clone());
        let mts_lts = EtlExecutor::new(mts.clone(), lts.clone(), 3600, 0, 100)
            .with_shared_pv_locks(locks.clone());

        let pv = "SimpleSine";
        // A prior day already sits in MTS as partition D (25 samples),
        // ready for MTS→LTS to move out.
        let prior: Vec<_> = (0..25)
            .map(|i| sample_at(BASE_SECS + i, 100.0 + i as f64))
            .collect();
        let dbr = prior[0].value.db_type();
        for e in &prior {
            mts.append_event(pv, dbr, e).await.unwrap();
        }
        mts.flush_writes().await.unwrap();
        let d_path = mts.file_path_for(pv, prior[0].timestamp);

        // A new STS partition (same day, hour 23) that STS→MTS appends into
        // that same MTS day partition D.
        let s_new: Vec<_> = (0..40)
            .map(|i| sample_at(BASE_SECS + 3600 + i, i as f64))
            .collect();
        let s_path = write_source_partition(&sts, pv, &s_new).await;
        assert_eq!(
            d_path,
            mts.file_path_for(pv, s_new[0].timestamp),
            "STS partition aggregates into the same MTS day D"
        );

        let (r1, r2) = tokio::join!(
            sts_mts.move_file(pv, &s_path),
            mts_lts.move_file(pv, &d_path)
        );
        r1.unwrap();
        r2.unwrap();

        // Conservation: 25 prior + 40 new survive, each once, spread across
        // whatever MTS-D remains plus the LTS partition. Interleaved loss
        // would read < 65; a double-copy would read > 65.
        let l_path = lts.file_path_for(pv, prior[0].timestamp);
        let count = |p: &Path| if p.exists() { count_samples(p) } else { 0 };
        assert_eq!(
            count(&d_path) + count(&l_path),
            25 + 40,
            "no sample lost or duplicated across the cross-executor race"
        );
        assert!(!s_path.exists(), "STS source consumed");
    }

    #[tokio::test]
    async fn move_file_resumes_via_owned_checkpoint_after_crash_before_delete() {
        // Crash after the copy is durable AND the checkpoint transitioned to
        // `committed`, but before the source delete: the `committed` owned
        // `<D>.pb.etl_ckpt` survives with the still-present source. The resume
        // NEVER truncates a committed tail (it cannot prove same-vs-re-created,
        // and does not try): it preserves the tail and dedup-re-copies the
        // source against D — every sample is already present, so nothing is
        // appended (no duplicate) — then deletes the source and clears the
        // checkpoint. The redesign has no `.etl_done` marker; the checkpoint
        // alone drives recovery.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..30)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");

        // Stage the crash state: D already fully holds S, and S's owned
        // `committed` checkpoint (anchor 0 = D's pre-append length) is still
        // present because the delete hadn't run yet.
        let dbr = samples[0].value.db_type();
        for s in &samples {
            dest.append_event(pv, dbr, s).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Committed, 0, s_filename, false),
        )
        .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        assert!(!s_path.exists(), "resume deletes the source");
        assert!(!ckpt.exists(), "resume clears its own dest checkpoint");
        assert_eq!(
            count_samples(&d_path),
            30,
            "resume truncated to the anchor + re-copied once, no duplicate"
        );
    }

    #[test]
    #[should_panic(expected = "coarser-or-equal")]
    fn new_rejects_dest_finer_than_source() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("s"), "STS", PartitionGranularity::Day);
        let dest = plugin(tmp.path().join("d"), "MTS", PartitionGranularity::Hour);
        let _ = EtlExecutor::new(src, dest, 3600, 0, 100);
    }

    #[tokio::test]
    async fn move_file_defers_partition_with_pending_inbound_checkpoint() {
        // finding B: an MTS→LTS move must NOT read+delete an MTS partition
        // that a finer STS→MTS copy is still aggregating into. Doing so
        // promotes the uncommitted partial tail and strands the STS→MTS
        // owner-retry on `truncate_partition(<absent D>, anchor>0)` forever.
        // The partition's own inbound `.etl_ckpt` makes it ineligible until
        // the finer tier clears it.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let dest = plugin(tmp.path().join("lts"), "LTS", PartitionGranularity::Year);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..30)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);

        // Stage a pending inbound checkpoint on the MTS partition, owned by an
        // in-flight STS (hour) source aggregating into it.
        let inbound_ckpt = s_path.with_extension("pb.etl_ckpt");
        src.create_etl_sidecar(
            &inbound_ckpt,
            &ckpt_contents(CkptState::Copying, 0, "SimpleSine:2023_11_14_22.pb", false),
        )
        .unwrap();

        // Move must DEFER: partition untouched, nothing promoted to LTS.
        exec.move_file(pv, &s_path).await.unwrap();
        assert!(s_path.exists(), "deferred: MTS partition not deleted");
        assert_eq!(count_samples(&s_path), 30, "deferred: partition unchanged");
        assert!(!d_path.exists(), "deferred: nothing written to LTS");
        assert!(
            inbound_ckpt.exists(),
            "deferred: inbound checkpoint left for the finer tier"
        );

        // Finer tier completes and clears its checkpoint → the partition is
        // now eligible and the move proceeds.
        src.remove_etl_sidecar(&inbound_ckpt).unwrap();
        exec.move_file(pv, &s_path).await.unwrap();
        assert!(!s_path.exists(), "moved: MTS partition deleted");
        assert_eq!(
            count_samples(&d_path),
            30,
            "moved: every sample in LTS once"
        );
    }

    #[tokio::test]
    async fn move_file_aborts_on_unreadable_dest_metadata_not_anchoring_zero() {
        // finding C: a non-NotFound stat error on D must NOT be coerced to a
        // 0 anchor. Only a genuinely absent D anchors at 0; an I/O error
        // aborts the move and keeps the source, so no false-0 checkpoint can
        // drive a later `truncate_partition(D, 0)` that wipes prior data.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..10)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);

        // Force `metadata(d_path)` to fail with a NON-NotFound error: put a
        // regular FILE where D's parent directory should be → ENOTDIR on stat.
        let d_parent = d_path.parent().unwrap();
        std::fs::create_dir_all(d_parent.parent().unwrap()).unwrap();
        std::fs::write(d_parent, b"not a directory").unwrap();

        let err = exec.move_file(pv, &s_path).await.unwrap_err();
        assert!(
            err.to_string().contains("cannot stat dest partition"),
            "aborted at the anchor stat, not coerced to 0: {err}"
        );
        assert!(
            s_path.exists(),
            "source kept when D length can't be trusted"
        );
    }

    #[tokio::test]
    async fn move_file_backfill_after_clean_move_copies_without_loss_or_dup() {
        // finding A under the redesign: after a source was cleanly moved out
        // (D holds it, source deleted, checkpoint removed), a backfill
        // re-creates the same-named partition with NEW samples. With no marker
        // and no leftover checkpoint, the re-created source is simply copied
        // fresh — its new samples appended to D, the already-present ones NOT
        // duplicated (they are not in the re-created source), and nothing lost.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let original: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &original).await;
        let d_path = dest.file_path_for(pv, original[0].timestamp);

        // D holds the 20 originals (a prior clean move); no ckpt, no marker.
        let dbr = original[0].value.db_type();
        for e in &original {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();

        // A backfill re-creates the same-named partition with NEW samples not
        // yet in D. Evict the cached writer + unlink first so a fresh file is
        // created at the same path.
        assert!(src.remove_moved_partition(pv, &s_path).unwrap());
        let backfill: Vec<_> = (0..5)
            .map(|i| sample_at(BASE_SECS + 100 + i, 900.0 + i as f64))
            .collect();
        let s_path2 = write_source_partition(&src, pv, &backfill).await;
        assert_eq!(
            s_path2, s_path,
            "backfill re-creates the same partition path"
        );

        exec.move_file(pv, &s_path).await.unwrap();

        assert!(!s_path.exists(), "backfill partition moved out");
        assert_eq!(
            count_samples(&d_path),
            20 + 5,
            "backfill copied into D — no loss, no duplicate"
        );
    }

    #[tokio::test]
    async fn move_file_recreated_owner_checkpoint_preserves_committed_tail() {
        // Redesign / re-create window: an ORPHAN `committed` checkpoint whose
        // owner was deleted then RE-CREATED (crash after the delete, before the
        // checkpoint removal, then a backfill). The stored anchor points BELOW
        // D's committed data. A `committed` tail is FINAL and is NEVER
        // truncated — the state, not any filesystem birth time, gates the
        // truncate, so the committed samples survive on EVERY filesystem. The
        // move preserves the tail, dedup-re-copies the source after it, and
        // appends the new samples.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        // D already durably holds 20 committed samples from the OLD instance.
        let committed: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let dbr = committed[0].value.db_type();
        for e in &committed {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let d_path = dest.file_path_for(pv, committed[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");

        // The re-created source: 5 NEW samples (same day, disjoint times).
        let backfill: Vec<_> = (0..5)
            .map(|i| sample_at(BASE_SECS + 100 + i, 900.0 + i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &backfill).await;
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();

        // Orphan `committed` checkpoint: owner == this source's name, anchor =
        // 0 (BELOW the committed data). The state is `committed`, so the tail is
        // never truncated; if truncation to 0 were (wrongly) taken it would
        // destroy the 20 committed samples and this test would read 5.
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Committed, 0, s_filename, false),
        )
        .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        assert!(!s_path.exists(), "re-created source moved out");
        assert!(!ckpt.exists(), "checkpoint cleared on commit");
        assert_eq!(
            count_samples(&d_path),
            20 + 5,
            "committed tail preserved (not truncated) + backfill appended"
        );
    }

    #[tokio::test]
    async fn move_file_grown_source_recopied_without_duplication() {
        // DUP-1 closure: a source whose delete was deferred (owned checkpoint
        // kept) then GREW in place via a backfill append. The retry must NOT
        // truncate the committed tail and blind re-append (that would duplicate
        // the 20 originals already in D): it preserves the tail and dedup-
        // re-copies the grown source, appending only the 5 new samples — D holds
        // each sample exactly once.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let original: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &original).await;
        let d_path = dest.file_path_for(pv, original[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();

        // Prior attempt copied the 20 originals into D, transitioned the
        // checkpoint to `committed`, then had its delete deferred (the source
        // grew before the gated delete). The retry sees `committed` and
        // dedup-re-copies the (now grown) source against D.
        let dbr = original[0].value.db_type();
        for e in &original {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Committed, 0, s_filename, false),
        )
        .unwrap();

        // Backfill appends 5 more to the SAME source file, flushed so the
        // on-disk source is now 25 samples.
        let grow: Vec<_> = (0..5)
            .map(|i| sample_at(BASE_SECS + 30 + i, 500.0 + i as f64))
            .collect();
        for e in &grow {
            src.append_event(pv, dbr, e).await.unwrap();
        }
        src.flush_writes().await.unwrap();
        assert_eq!(count_samples(&s_path), 25, "source grew to 25");

        exec.move_file(pv, &s_path).await.unwrap();

        assert!(!s_path.exists(), "grown source moved out");
        assert!(!ckpt.exists(), "checkpoint cleared on commit");
        assert_eq!(
            count_samples(&d_path),
            25,
            "D holds each of the 25 once — original 20 truncated, not duplicated"
        );
    }

    #[tokio::test]
    async fn move_file_copying_checkpoint_truncates_partial() {
        // A `copying` checkpoint always safely rolls back a partial tail. The
        // `copying` state PROVES the source was never deleted (deletion happens
        // only after the `committed` transition), so the still-present source is
        // this same instance and truncate + re-copy is correct — no loss, no
        // duplicate. This is the common retry path, and the state alone decides
        // it, with no dependence on any filesystem birth time.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..50)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");

        // A 10-sample partial in D and a `copying` checkpoint.
        let dbr = samples[0].value.db_type();
        for s in &samples[..10] {
            dest.append_event(pv, dbr, s).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Copying, 0, s_filename, false),
        )
        .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        assert_eq!(
            count_samples(&d_path),
            50,
            "copying state truncated the partial — no duplicate"
        );
        assert!(!s_path.exists());
        assert!(!ckpt.exists());
    }

    #[tokio::test]
    async fn move_file_committed_checkpoint_never_loses_committed_tail() {
        // The set-merge (Round-5 Finding 3): a `committed` checkpoint whose
        // same-named source is still present (in reality this same instance — a
        // crash between the `committed` transition and the source delete).
        // Nothing on disk can PROVE same-vs-re-created, so we never truncate the
        // committed tail (no loss on any filesystem) AND we dedup the re-copy
        // against D. Since D already holds this exact source's 20 committed
        // samples, every source sample is skipped: the retry is idempotent — no
        // loss AND no duplicate.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        // D durably holds the committed 20; the source still holds the SAME 20.
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let dbr = samples[0].value.db_type();
        for e in &samples {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Committed, 0, s_filename, false),
        )
        .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        // The committed 20 are preserved (never truncated) AND the re-copy is
        // deduped against D — every source sample is already present, so nothing
        // is appended: D reads 20. A truncate-to-0 would have destroyed the
        // committed 20 (loss → 20 different bytes); a blind re-copy would have
        // yielded 40 (the duplicate the set-merge forecloses).
        assert_eq!(
            count_samples(&d_path),
            20,
            "same-instance retry: tail preserved, re-copy deduped — no loss, no dup"
        );
        assert!(!s_path.exists(), "source moved out");
        assert!(!ckpt.exists(), "checkpoint cleared on commit");
    }

    #[tokio::test]
    async fn move_file_committed_retry_superset_source_dedups_overlap() {
        // Set-merge boundary (Round-5 Finding 3): a committed-owner retry we
        // cannot prove same-instance, where the source OVERLAPS D's committed
        // tail (a replay re-containing already-migrated samples PLUS new ones).
        // The dedup re-copy skips the overlap and appends only the new samples —
        // no duplicate, no loss. A naive "content-equal → skip" would wrongly
        // re-copy the whole superset (duplicating the overlap).
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        // D holds committed [t0..t19].
        let committed: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let dbr = committed[0].value.db_type();
        for e in &committed {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let d_path = dest.file_path_for(pv, committed[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");

        // The source is a SUPERSET: [t0..t24] (the 20 already in D + 5 new).
        let superset: Vec<_> = (0..25)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &superset).await;
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();
        // Committed + owner match → cannot prove same-instance → preserve tail
        // + dedup re-copy.
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Committed, 0, s_filename, false),
        )
        .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        assert_eq!(
            count_samples(&d_path),
            25,
            "overlap [t0..t19] deduped, [t20..t24] appended — no dup, no loss"
        );
        assert!(!s_path.exists());
        assert!(!ckpt.exists());
    }

    #[tokio::test]
    async fn move_file_committed_retry_gapfill_source_not_lost() {
        // Set-merge boundary (Round-5 Finding 3): a committed-owner retry where
        // the re-created source fills GAPS older than D's newest committed
        // sample. A high-water-mark rule ("copy only ts > max in D") would DROP
        // them (loss); the set-merge keeps them (they are absent from D) — no
        // loss, no dup.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        // D holds SPARSE committed [t0, t10, t20, t30].
        let committed: Vec<_> = [0u64, 10, 20, 30]
            .into_iter()
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let dbr = committed[0].value.db_type();
        for e in &committed {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let d_path = dest.file_path_for(pv, committed[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");

        // Re-created source: gap-fillers [t5, t15] — older than t30, absent
        // from D.
        let gaps: Vec<_> = [5u64, 15]
            .into_iter()
            .map(|i| sample_at(BASE_SECS + i, 900.0 + i as f64))
            .collect();
        let s_path = write_source_partition(&src, pv, &gaps).await;
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Committed, 0, s_filename, false),
        )
        .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        assert_eq!(
            count_samples(&d_path),
            4 + 2,
            "gap-fillers [t5,t15] kept (absent from D) — no loss"
        );
        assert!(!s_path.exists());
        assert!(!ckpt.exists());
    }

    #[tokio::test]
    async fn move_file_dedup_copying_resume_same_instance_no_duplicate() {
        // Round-6 Finding 1 (regression). An interrupted dedup re-copy: a
        // `Committed` owner-retry entered the dedup branch (preserve tail +
        // re-anchor), skipped every already-present sample, then
        // crashed/timed-out BEFORE the `committed` transition — leaving a
        // `Copying` checkpoint whose `dedup` mode is now PERSISTED and whose
        // tail `[anchor..]` is empty (all skipped). The resume must re-copy WITH
        // dedup (skip all → append nothing), not blind re-append the source
        // after the anchor. Before `dedup` was persisted the resume read plain
        // `Copying` and blind re-copied, duplicating the preserved tail (D→40).
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        // D durably holds this source's committed 20; the source still holds the
        // SAME 20 (this same instance).
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let dbr = samples[0].value.db_type();
        for e in &samples {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        // Anchor at D's full length: the preserved committed tail sits BELOW it,
        // `[anchor..]` is empty (the interrupted dedup copy appended nothing).
        let anchor = std::fs::metadata(&d_path).unwrap().len();
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Copying, anchor, s_filename, true),
        )
        .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        assert_eq!(
            count_samples(&d_path),
            20,
            "dedup Copying resume re-deduped (skipped all) — no dup (blind re-append would give 40)"
        );
        assert!(!s_path.exists(), "source moved out");
        assert!(!ckpt.exists(), "checkpoint cleared on commit");
    }

    #[tokio::test]
    async fn move_file_dedup_copying_resume_truncates_partial_and_rededuplicates() {
        // Round-6 Finding 1, superset boundary. An interrupted dedup re-copy
        // that HAD appended a partial tail past the anchor before dying. The
        // resume must truncate that partial (this cycle's re-derivable work) and
        // re-copy WITH dedup — skipping D's preserved [t0..t19] and re-appending
        // exactly [t20..t24]. No duplicate of the preserved tail, no torn
        // partial left behind.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let full: Vec<_> = (0..25)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let d_path = dest.file_path_for(pv, full[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let dbr = full[0].value.db_type();
        // D holds the preserved committed [t0..t19].
        for e in &full[..20] {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let anchor = std::fs::metadata(&d_path).unwrap().len();
        // An interrupted dedup copy had appended a partial [t20,t21] past anchor.
        for e in &full[20..22] {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        // Source is the full superset [t0..t24].
        let s_path = write_source_partition(&src, pv, &full).await;
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Copying, anchor, s_filename, true),
        )
        .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        assert_eq!(
            count_samples(&d_path),
            25,
            "partial [t20,t21] truncated, dedup re-copy skipped [t0..t19] + re-appended [t20..t24] — no dup, no loss"
        );
        assert!(!s_path.exists());
        assert!(!ckpt.exists());
    }

    #[tokio::test]
    async fn move_file_dedup_committed_resume_deferred_delete_no_duplicate() {
        // Round-6 Finding 1, second reachability (no crash needed). A SUCCESSFUL
        // dedup copy whose source delete DEFERRED (source live/grown). Cycle 1
        // committed a `Committed` checkpoint (anchor = the [t0..t19] boundary);
        // the source is still on disk (same instance). On resume the `Committed`
        // state preserves the tail and dedup-re-copies the source — appending
        // nothing (all present) — NOT a blind re-append that would duplicate the
        // preserved [t0..t19] below the anchor (D→45).
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let full: Vec<_> = (0..25)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let d_path = dest.file_path_for(pv, full[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let dbr = full[0].value.db_type();
        // The completed dedup copy: D holds [t0..t19] preserved + [t20..t24]
        // appended = [t0..t24]; `anchor` is the [t0..t19] boundary.
        for e in &full[..20] {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let anchor = std::fs::metadata(&d_path).unwrap().len();
        for e in &full[20..] {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        // Source still present (delete deferred), SAME instance.
        let s_path = write_source_partition(&src, pv, &full).await;
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Committed, anchor, s_filename, true),
        )
        .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        assert_eq!(
            count_samples(&d_path),
            25,
            "Committed+dedup deferred-delete resume re-deduped — no dup (a blind re-append would give 45)"
        );
        assert!(!s_path.exists());
        assert!(!ckpt.exists());
    }

    #[tokio::test]
    async fn move_file_committed_dedup_recreated_subset_source_never_truncates_tail() {
        // Round-10 protocol Finding 1 (silent loss of committed archive data). A
        // `Committed`/dedup=1 checkpoint whose `anchor` sits BELOW a committed
        // tail, whose owner source was deleted (a crash in the
        // delete→uncheckpoint window) then RE-CREATED as a gap-fill SUBSET that
        // no longer holds the tail's samples. The truncate is gated on `state`,
        // and ONLY `state`: a `Committed` tail is NEVER rolled back. Gating it on
        // `dedup` (the pre-fix bug) would roll D back to `anchor`, dropping the
        // committed tail [t20..t24] the re-created source cannot re-derive —
        // silent loss. Correct behavior: preserve ALL of D and dedup-re-copy the
        // subset AFTER it.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let full: Vec<_> = (0..25)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let d_path = dest.file_path_for(pv, full[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let dbr = full[0].value.db_type();
        // D holds [t0..t19] below `anchor` + a committed tail [t20..t24].
        for e in &full[..20] {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let anchor = std::fs::metadata(&d_path).unwrap().len();
        for e in &full[20..] {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();

        // The owner source was deleted then re-created as a gap-fill SUBSET — a
        // single fresh backfilled sample in the same hour (so the same source
        // filename / checkpoint owner), NOT the [t20..t24] committed tail.
        let subset = vec![sample_at(BASE_SECS + 30, 30.0)];
        let s_path = write_source_partition(&src, pv, &subset).await;
        let s_filename = s_path.file_name().unwrap().to_str().unwrap();
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Committed, anchor, s_filename, true),
        )
        .unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        // Committed tail [t20..t24] survives (never truncated); the subset's
        // fresh sample is dedup-appended after it. D = 25 (t0..t24) + 1 = 26.
        // The pre-fix `dedup`-gated truncate rolled D back to `anchor` =
        // |t0..t19|, dropping the 5 tail samples → 21.
        assert_eq!(
            count_samples(&d_path),
            26,
            "committed tail preserved + subset appended (26); a dedup-gated \
             truncate would drop the 5 tail samples (21)"
        );
        assert!(!s_path.exists());
        assert!(!ckpt.exists());
    }

    #[tokio::test]
    async fn move_file_v040_done_marker_dedups_not_reduplicates() {
        // Round-7 Finding 1 (v0.4.0 upgrade regression). The released v0.4.0
        // used a `<S>.pb.etl_done` marker (written after copy+flush into D,
        // before the source delete) as its idempotency guard; this redesign
        // retired it. A source left in that window at upgrade has its full copy
        // in D but NO HEAD checkpoint — a fresh blind re-copy would DUPLICATE it
        // (D→40; retrieval does not collapse it). HEAD must recognize the marker
        // and dedup.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        // D holds S's full v0.4.0 copy; S is still on disk; the v0.4.0 marker is
        // present; there is NO HEAD `.etl_ckpt`.
        let s_path = write_source_partition(&src, pv, &samples).await;
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let dbr = samples[0].value.db_type();
        for e in &samples {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let marker = s_path.with_extension("pb.etl_done");
        std::fs::write(&marker, b"").unwrap();
        assert!(!ckpt.exists(), "v0.4.0 wrote no HEAD checkpoint");

        exec.move_file(pv, &s_path).await.unwrap();

        assert_eq!(
            count_samples(&d_path),
            20,
            "v0.4.0 marker recognized: dedup skipped all — no dup (blind copy would give 40)"
        );
        assert!(!s_path.exists(), "source moved out");
        assert!(!marker.exists(), "v0.4.0 marker cleared");
        assert!(!ckpt.exists(), "HEAD checkpoint cleared on commit");
    }

    #[tokio::test]
    async fn move_file_v040_done_marker_grown_source_no_loss() {
        // Round-7 Finding 1, grown-source boundary. A backfill grew S after
        // v0.4.0 wrote the marker (D holds only the original copy). Routing the
        // marker through the dedup re-copy (not v0.4.0's unconditional delete)
        // migrates the new samples too — no loss AND no dup.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        let full: Vec<_> = (0..25)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let d_path = dest.file_path_for(pv, full[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        let dbr = full[0].value.db_type();
        // D holds only v0.4.0's original copy [t0..t19].
        for e in &full[..20] {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        // The source grew to [t0..t24] after the marker (a backfill); marker set.
        let s_path = write_source_partition(&src, pv, &full).await;
        let marker = s_path.with_extension("pb.etl_done");
        std::fs::write(&marker, b"").unwrap();

        exec.move_file(pv, &s_path).await.unwrap();

        assert_eq!(
            count_samples(&d_path),
            25,
            "marker dedup: [t0..t19] skipped, [t20..t24] migrated — no loss, no dup"
        );
        assert!(!s_path.exists());
        assert!(!marker.exists());
        assert!(!ckpt.exists());
    }

    #[tokio::test]
    async fn move_file_absent_source_is_deferred_not_error() {
        // A listed file removed before its move: move_file on the absent
        // source must report Ok(false) (nothing to move), not Err —
        // otherwise consolidate_pv hard-fails the whole PV over it.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let absent = tmp.path().join("sts").join("SimpleSine:2023_11_14_22.pb");
        assert!(!absent.exists());
        let moved = exec.move_file("SimpleSine", &absent).await.unwrap();
        assert!(
            !moved,
            "absent source reported deferred (Ok(false)), not error"
        );
    }

    #[tokio::test]
    async fn reap_removes_terminal_orphan_checkpoint_and_keeps_live_one() {
        // Finding A: a `committed` checkpoint whose owner source was deleted
        // (crash in the delete → remove-checkpoint window) is stranded once its
        // dest partition is terminal — no later move into D reaps it, and the
        // next tier's move defers on it forever. run_once's reap, owned by the
        // forward executor (it holds both tiers), removes it. A checkpoint whose
        // owner source is still present is an in-flight aggregation and is KEPT.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100)
            .with_pv_registry(registry_with(&["SimpleSine"]));

        let pv = "SimpleSine";

        // D_orphan: a committed day-partition whose owner hour-source is GONE.
        let orphan_samples: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let dbr = orphan_samples[0].value.db_type();
        for e in &orphan_samples {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let d_orphan = dest.file_path_for(pv, orphan_samples[0].timestamp);
        let orphan_ckpt = d_orphan.with_extension("pb.etl_ckpt");
        dest.create_etl_sidecar(
            &orphan_ckpt,
            &ckpt_contents(
                CkptState::Committed,
                0,
                "SimpleSine:1999_01_01_00.pb",
                false,
            ),
        )
        .unwrap();

        // A live source partition (a distant day) exists in STS, so the source
        // root exists (the reap is gated on that) and its own checkpoint below
        // has a present owner. One partition → not movable, so run_once won't
        // migrate it.
        let live_samples: Vec<_> = (0..10)
            .map(|i| sample_at(BASE_SECS + 5 * 86_400 + i, i as f64))
            .collect();
        let live_owner_path = write_source_partition(&src, pv, &live_samples).await;
        let live_owner = live_owner_path.file_name().unwrap().to_str().unwrap();
        let d_live = dest.file_path_for(pv, live_samples[0].timestamp);
        let live_ckpt = d_live.with_extension("pb.etl_ckpt");
        dest.create_etl_sidecar(
            &live_ckpt,
            &ckpt_contents(CkptState::Copying, 0, live_owner, false),
        )
        .unwrap();

        exec.run_once(SystemTime::now()).await.unwrap();

        assert!(!orphan_ckpt.exists(), "terminal orphan checkpoint reaped");
        assert_eq!(
            count_samples(&d_orphan),
            20,
            "committed tail untouched by reap"
        );
        assert!(live_ckpt.exists(), "live (owner present) checkpoint kept");
    }

    #[tokio::test]
    async fn terminal_orphan_wedge_resolved_by_forward_tier_reap() {
        // The full wedge: STS→MTS crashed after deleting the last STS source of
        // a day but before removing D's checkpoint. D (an MTS day-partition) is
        // terminal — no STS source maps to it again — so MTS→LTS's move_file(D)
        // defers on the orphan inbound checkpoint every cycle. The STS→MTS
        // executor's reap removes the orphan, unwedging the MTS→LTS move.
        let tmp = tempfile::tempdir().unwrap();
        let sts = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let mts = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let lts = plugin(tmp.path().join("lts"), "LTS", PartitionGranularity::Year);
        let sts_mts = EtlExecutor::new(sts.clone(), mts.clone(), 3600, 0, 100)
            .with_pv_registry(registry_with(&["SimpleSine"]));
        let mts_lts = EtlExecutor::new(mts.clone(), lts.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        // D: an MTS day-partition durably holding 20 samples, with a committed
        // orphan checkpoint owned by a now-deleted STS hour-source.
        let samples: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let dbr = samples[0].value.db_type();
        for e in &samples {
            mts.append_event(pv, dbr, e).await.unwrap();
        }
        mts.flush_writes().await.unwrap();
        let d_path = mts.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        mts.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(
                CkptState::Committed,
                0,
                "SimpleSine:1999_01_01_00.pb",
                false,
            ),
        )
        .unwrap();

        // A live STS partition (distant day) keeps the STS root present so the
        // reap runs; one partition → not movable.
        let keep: Vec<_> = (0..3)
            .map(|i| sample_at(BASE_SECS + 5 * 86_400 + i, i as f64))
            .collect();
        write_source_partition(&sts, pv, &keep).await;

        // Before the reap: MTS→LTS defers on the inbound orphan checkpoint.
        mts_lts.move_file(pv, &d_path).await.unwrap();
        assert!(d_path.exists(), "wedged: D not moved while orphan present");
        let lts_path = lts.file_path_for(pv, samples[0].timestamp);
        assert!(!lts_path.exists(), "wedged: nothing reached LTS");

        // STS→MTS's reap removes the orphan (its owner STS source is gone).
        sts_mts.run_once(SystemTime::now()).await.unwrap();
        assert!(!ckpt.exists(), "orphan reaped by the forward tier");

        // Now MTS→LTS proceeds: D migrates to LTS.
        mts_lts.move_file(pv, &d_path).await.unwrap();
        assert!(!d_path.exists(), "unwedged: D moved out to LTS");
        assert_eq!(count_samples(&lts_path), 20, "D's samples reached LTS once");
    }

    /// An unreadable directory in either tier (a `lost+found` at the
    /// mount root) is no PV's; a registered PV still has its orphan
    /// checkpoint reaped and its partitions moved.
    #[cfg(unix)]
    #[tokio::test]
    async fn run_once_unaffected_by_unreadable_dirs_in_either_tier() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let pv = "ETL:Ok";
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 5, 3)
            .with_pv_registry(registry_with(&[pv]));

        let old = sample_at(BASE_SECS, 1.0);
        let live = sample_at(BASE_SECS + 3600, 2.0);
        write_source_partition(&src, pv, std::slice::from_ref(&old)).await;
        write_source_partition(&src, pv, std::slice::from_ref(&live)).await;
        let orphan_ckpt = dest
            .file_path_for(pv, old.timestamp + Duration::from_secs(10 * 86_400))
            .with_extension("pb.etl_ckpt");
        dest.create_etl_sidecar(
            &orphan_ckpt,
            &ckpt_contents(CkptState::Committed, 0, "Ok:1999_01_01_00.pb", false),
        )
        .unwrap();
        let locked = [
            tmp.path().join("sts/lost+found"),
            tmp.path().join("mts/lost+found"),
        ];
        for dir in &locked {
            std::fs::create_dir(dir).unwrap();
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o000)).unwrap();
        }

        let result = exec
            .run_once(SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS + 30 * 86_400))
            .await;
        for dir in &locked {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        result.unwrap();

        assert_eq!(count_samples(&dest.file_path_for(pv, old.timestamp)), 1);
        assert!(!src.file_path_for(pv, old.timestamp).exists());
        assert!(
            !orphan_ckpt.exists(),
            "the PV's orphan checkpoint is reaped"
        );
    }

    #[tokio::test]
    async fn reap_copying_orphan_preserves_tail_never_truncates() {
        // Round-5 Finding 1: with fsync_on_flush=false (the default) and
        // source/dest on independent filesystems, the commit's copying→committed
        // rename and the source unlink can persist OUT OF ORDER under power
        // loss, leaving a stale Copying checkpoint standing over an
        // already-committed, durable tail whose source is gone. The reap must
        // NEVER truncate an owner-gone orphan — rolling that tail back to the
        // anchor would erase committed data that exists nowhere else. It removes
        // the checkpoint (to unwedge the next tier) and leaves D byte-for-byte.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100)
            .with_pv_registry(registry_with(&["SimpleSine"]));

        let pv = "SimpleSine";
        // D holds 20 durably-committed samples.
        let samples: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let dbr = samples[0].value.db_type();
        for e in &samples {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        // A stale COPYING checkpoint (owner gone), anchored at 0 — the OLD reap
        // would truncate D to 0, wiping all 20 committed samples.
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Copying, 0, "SimpleSine:1999_01_01_00.pb", false),
        )
        .unwrap();
        // Source root must exist for the reap to run.
        write_source_partition(&src, pv, &[sample_at(BASE_SECS + 5 * 86_400, 0.0)]).await;

        exec.run_once(SystemTime::now()).await.unwrap();

        assert!(
            !ckpt.exists(),
            "stale copying orphan checkpoint removed (unwedged)"
        );
        assert_eq!(
            count_samples(&d_path),
            20,
            "committed tail preserved — NOT truncated"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reap_keeps_a_checkpoint_it_cannot_read() {
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100)
            .with_pv_registry(registry_with(&["SimpleSine"]));

        let pv = "SimpleSine";
        let samples: Vec<_> = (0..10)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let owner_path = write_source_partition(&src, pv, &samples).await;
        let owner = owner_path.file_name().unwrap().to_str().unwrap();
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        dest.create_etl_sidecar(&ckpt, &ckpt_contents(CkptState::Copying, 0, owner, false))
            .unwrap();
        if !make_unreadable(&ckpt) {
            return;
        }

        exec.run_once(SystemTime::now()).await.unwrap();

        assert!(ckpt.exists(), "a checkpoint the reap cannot read is kept");
    }

    #[tokio::test]
    async fn reap_uncertain_owner_stat_does_not_reap() {
        // Round-5 Finding 2: the reap must not treat a transient stat error
        // (ESTALE / EIO on a flaky mount) as "owner gone" — `exists()` coerces
        // every stat error to `false`, which would reap a live owner's
        // checkpoint and make the next move re-copy after the committed tail (a
        // duplicate). Only a DEFINITIVE Ok(false) reaps. Here the owner's parent
        // is a regular file, so `try_exists` on the owner path returns
        // Err(ENOTDIR) — the "uncertain" case — and the checkpoint must survive.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100)
            .with_pv_registry(registry_with(&["Sim:Orphan"]));

        // A colon in the PV name → pv_key "Sim/Orphan" → the partition lives in
        // a subdir (`<root>/Sim/Orphan:<part>.pb`), so the reap reconstructs the
        // owner under `source_root/Sim/…`. Making `source_root/Sim` a regular
        // FILE forces `try_exists(owner)` to fail with ENOTDIR.
        let pv = "Sim:Orphan";
        let samples: Vec<_> = (0..20)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let dbr = samples[0].value.db_type();
        for e in &samples {
            dest.append_event(pv, dbr, e).await.unwrap();
        }
        dest.flush_writes().await.unwrap();
        let d_path = dest.file_path_for(pv, samples[0].timestamp);
        let ckpt = d_path.with_extension("pb.etl_ckpt");
        dest.create_etl_sidecar(
            &ckpt,
            &ckpt_contents(CkptState::Committed, 0, "Orphan:1999_01_01_00.pb", false),
        )
        .unwrap();

        // source_root must exist for the reap to run; `source_root/Sim` is a
        // regular file so the reap's owner stat errors (ENOTDIR) rather than
        // returning Ok(false).
        std::fs::create_dir_all(src.root_folder()).unwrap();
        std::fs::write(src.root_folder().join("Sim"), b"not a dir").unwrap();

        exec.run_once(SystemTime::now()).await.unwrap();

        assert!(
            ckpt.exists(),
            "uncertain owner stat (ENOTDIR) must NOT reap the checkpoint"
        );
        assert_eq!(count_samples(&d_path), 20, "D untouched");
    }

    #[tokio::test]
    async fn consolidate_pv_counts_only_actually_moved_not_deferred() {
        // Finding C: consolidate_pv is the count surfaced to the operator via
        // the consolidateDataForPV endpoint. A file `move_file` DEFERS
        // (Ok(false)) is left in the source tier — counting it as moved falsely
        // claims a still-present file migrated. The count must be the number
        // actually moved out, not the number attempted.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "SimpleSine";
        // S_move: a normal source partition that migrates cleanly.
        let a: Vec<_> = (0..10)
            .map(|i| sample_at(BASE_SECS + i, i as f64))
            .collect();
        let s_move = write_source_partition(&src, pv, &a).await;
        // S_defer: a source partition carrying a pending INBOUND checkpoint (a
        // finer tier is mid-aggregation into it), so move_file defers it.
        let b: Vec<_> = (0..10)
            .map(|i| sample_at(BASE_SECS + 86_400 + i, i as f64))
            .collect();
        let s_defer = write_source_partition(&src, pv, &b).await;
        src.create_etl_sidecar(
            &s_defer.with_extension("pb.etl_ckpt"),
            &ckpt_contents(CkptState::Copying, 0, "finer-owner.pb", false),
        )
        .unwrap();

        let moved = exec.consolidate_pv(pv).await.unwrap();

        assert_eq!(moved, 1, "only the clean file counts, not the deferred one");
        assert!(!s_move.exists(), "clean source migrated out");
        assert!(s_defer.exists(), "deferred source stays in the source tier");
    }

    #[tokio::test]
    async fn move_file_preserves_source_payload_metadata_into_fresh_dest() {
        // finding D: the copy must carry the source PayloadInfo's
        // element_count (waveforms) and custom field headers into a fresh
        // dest partition header. Plain `append_event` defaults them,
        // corrupting the type descriptor for waveform / field-carrying PVs.
        let tmp = tempfile::tempdir().unwrap();
        let src = plugin(tmp.path().join("sts"), "STS", PartitionGranularity::Hour);
        let dest = plugin(tmp.path().join("mts"), "MTS", PartitionGranularity::Day);
        let exec = EtlExecutor::new(src.clone(), dest.clone(), 3600, 0, 100);

        let pv = "WaveformPV";
        let meta = AppendMeta {
            element_count: Some(3),
            headers: vec![("EGU".to_string(), "mm".to_string())],
        };
        let samples: Vec<_> = (0..8).map(|i| sample_at(BASE_SECS + i, i as f64)).collect();
        let dbr = samples[0].value.db_type();
        for s in &samples {
            src.append_event_with_meta(pv, dbr, s, &meta).await.unwrap();
        }
        src.flush_writes().await.unwrap();
        let s_path = src.file_path_for(pv, samples[0].timestamp);
        let d_path = dest.file_path_for(pv, samples[0].timestamp);

        // Sanity: the source header round-trips the metadata.
        let src_desc = PbFileReader::open(&s_path).unwrap().description().clone();
        assert_eq!(src_desc.element_count, Some(3));
        assert_eq!(
            src_desc.headers,
            vec![("EGU".to_string(), "mm".to_string())]
        );

        exec.move_file(pv, &s_path).await.unwrap();

        // The fresh dest header must carry the SAME metadata, not defaults.
        let dst_desc = PbFileReader::open(&d_path).unwrap().description().clone();
        assert_eq!(
            dst_desc.element_count,
            Some(3),
            "element_count preserved into fresh dest header"
        );
        assert_eq!(
            dst_desc.headers,
            vec![("EGU".to_string(), "mm".to_string())],
            "field headers preserved into fresh dest header"
        );
    }
}
