# Changelog

## v0.6.0 — 2026-12-19

Correctness release from a by-area review of the engine, storage,
retrieval and management code, each finding fixed at its cause in its
own commit; where the two differed, behaviour now follows the Java
Archiver Appliance. `archiver-core`'s and `archiver-api`'s public APIs
change (`PvRegistry::import_pv`, the `services::traits` command traits),
hence the minor bump.

### Upgrade notes

- A config file with an unknown or misplaced key no longer loads; such
  keys were ignored without a word (the README's example put `api_keys`
  under `[engine]`, which left key checks off).
- Storage keys follow Java's `ConvertPVNameToKey` (`:` and `-` become
  `/`). Startup moves partitions written under the old key by rename
  before the engine starts, and refuses to start while two PVs share a
  key.
- `StorageConfig::registry_path` places the PV registry; the default is
  where it was.

### Changed

- getData answers 404 for a PV no appliance archives or stores (a
  retired PV's stored data stays readable, as Java's
  `SearchStoreForRetiredPvs`), 502 while the PV's peer is silent and 500
  on a registry read error; `timeranges` replaces the window.
- A management change answers 409 when a peer did not answer, when a
  peer holds the name, or when its PV moved, was deleted or became an
  alias while the change waited for it. A request proxied to an
  appliance that no longer holds the PV gets 421, and the sender asks
  the new owner once.
- archivePV reads Java's `samplingmethod` and `samplingperiod`, refuses
  an unknown method, and keeps a request whose PV does not connect,
  retrying it every 10 s until it connects, is aborted or 24 h pass,
  across restarts.
- deletePV deletes only a paused PV, as Java's DeletePV.
- CA monitors subscribe with `DBE_LOG | DBE_ALARM`, so the IOC's ADEL
  applies.
- importConfig holds and writes 100 records at a time.

### Added

- `getPVsByDroppedEvents*`, `getPVsByWriteErrors`,
  `getStorageMetricsForAppliance` and `getETLFailures`.

### Fixed

- Engine: missed scan periods are skipped, not burst; scanned samples
  carry the IOC's time, severity and status; a lost CA circuit is a
  disconnect; pause, resume, delete, rename, retype, reassign and field
  changes each run whole under the PV's lock. A kept archive request
  ends only archived, registered elsewhere, aborted or given up, and an
  abort answered ok is never undone by a shutdown.
- Shutdown: SIGTERM, and Ctrl-C from startup on, drain the write pool
  and commit before exit, also when serving fails.
- Retrieval: raw, JSON and CSV answers send every sample, with the one
  before `from`; post-processors (`optimized_N`, the summaries,
  `nCount`) parse and bin as Java does; getDataAtTime answers the value
  at or before the time; PVA reads a PV another appliance archives
  from its owner.
- Storage and ETL: converted and migrated partitions are synced around
  their renames; ETL moves by partition time, locks one PV's files
  rather than the chain, fails a PV whose files it cannot read and
  finishes a paused PV's begun move; a PV's ETL sidecars are deleted
  with its data.
- Cluster: reassignAppliance hands a PV over with every sample in time
  order, all or none, and its aliases, and resumes it here only after
  the peer refused it; alias, type-info and import writes ask the peers
  under the PV's hold, so no name is archived on two appliances.

## v0.5.2 — 2026-12-17

Builds against `epics-rs` 0.38.2 (from 0.38.1), a patch release with no API
change. Archiving, stored data, the REST API and `archiver-api`'s public API
are unchanged.

## v0.5.1 — 2026-12-15

Builds against `epics-rs` 0.38.1 (from 0.38.0). Archiving, stored data and
the REST API are unchanged, and so is `archiver-api`'s public API: none of
0.38.1's breaking changes touch the `epics-rs` types it exposes.

## v0.5.0 — 2026-12-12

Builds against `epics-rs` 0.38.0 (from 0.37.0). Archiving, stored data and
the REST API are unchanged.

### Changed

- `archiver-api`'s `pva` functions take and return `epics-rs` types
  (`SharedSource`, `PvaServer`), which are now 0.38's: a breaking change
  for code that calls them, hence the minor bump.

## v0.4.3 — 2026-12-07

Builds against `epics-rs` 0.37.0 (from 0.28.1). Archiving, stored data and
the REST API are unchanged.

### Changed

- The pinned toolchain moves to 1.99.1 and `rust-version` to 1.98, the
  oldest toolchain that builds `epics-rs` 0.37.0; `async-trait` moves to
  0.1.92, whose generated code passes that toolchain's clippy.
- The custom-request PVA path (PVs archived with extra fields) monitors
  through `pvmonitor_events`, which replaces the deprecated call; it takes
  data events only, as before.

## v0.4.2 — 2026-09-03

Write-path integrity release. Nine review rounds over the data-saving
path (ingest producers → sharded write pool → PlainPB → registry), each
finding fixed at its cause in its own commit. The result: a sample the
archiver is handed is stored once and only once across restarts,
resumes, retypes and shutdown, and every loss the engine cannot avoid
is counted per PV instead of logged or silent. Also bumps `epics-rs`
0.20.4 → 0.28.1.

### Added

- **Per-PV `storageWriteErrors` and `flushLosses` counters.** A failed
  or panicked append and a flush-time loss (failed
  `flush_ingest_writes`, dirty-writer eviction) are attributed to the
  PV on `getPVStatus` and in Prometheus
  (`archiver_storage_flush_losses_total`); before, a PV losing every
  sample to ENOSPC looked healthy.
- **Per-PV quiesce for pause / stop / delete.** `PvSample` carries an
  in-flight guard, so `pausePV`, `stopArchivingPV`, `deletePV`,
  `renamePV`, `changeTypeForPV` and `reassignAppliance` act only once
  the PV's tail is out of the write pool. The stop transition runs in
  a task that owns the PV's op lock and commits the registry status
  when the queue drains; the caller's wait and the op-lock wait are
  both bounded by 60 s with an error, never a hang, and a caller
  dropped mid-wait no longer leaves the registry `Active` for a PV
  that stopped archiving.
- **PVA overflow slot.** A PVA sample the full write queue refuses is
  parked and delivered with backpressure instead of dropped; only a
  parked sample replaced by a newer one counts as an overflow drop.
- **`changeTypeForPV` converts the stored partitions**
  (`StoragePlugin::convert_pv_type`, Java's ThruNumberConversion
  rules) before the registry flips, so appends are not refused until
  the partition rolls; the ETL move gates are held across the
  conversion. A scalar target for an array PV is refused.
- **Write pool is a critical task.** Its exit or panic requests
  shutdown and fails `main`, instead of every producer stopping
  silently while the API reports the PVs `Active`.

### Fixed

- **Connect-time redelivery stored twice, or dropped.** The shard's
  ordering gate is seeded from the store's tail (read once per PV, on
  the blocking pool, bounded by `append_timeout`, ignoring
  `SKIP_<TIER>_FOR_RETRIEVAL`) and an equal timestamp is dropped as
  the same event; the registry's `last_timestamp` survives
  `archivePV` re-imports, `putPVTypeInfo`, `changeTypeForPV`,
  `renamePV` and `receivePVMigration`, and can only move forward.
- **Shard state outliving the archiving task.** The type-change gate
  is stateless (compares the value's own type), and the ordering
  high-water lives in the PV's counters, so `deletePV` + re-archive
  and `changeTypeForPV` + resume no longer drop every sample until
  restart.
- **Shutdown loss.** The flush owner's final flush runs after the
  shard drain (with its own in-flight window), the dispatcher flips
  each shard's drain only after moving the main queue's tail into it,
  and the producers are cancelled and awaited before the pool's
  shutdown flag flips.
- **CA arrays.** Array PVs register as the waveform type
  (`ArchDbType::with_element_count`, legacy rows promoted once), and a
  count-1 CA event on a waveform PV is stored as a one-element
  waveform; before, every CA array sample was refused by the type
  gate.
- **PVA.** The monitor re-subscribes when the subscription task ends
  (server-side close, fatal error); an unrepresentable `timeStamp`
  falls back to now instead of panicking the reactor task; untyped
  (empty) string arrays are typed from the introspection; dropped
  samples are logged; every producer wait is raced with the cancel
  token so a pause is not delayed by a disconnected PV.
- **Drift window.** Only the past side is waived for the first sample
  after connect; a far-future first stamp no longer poisons the
  ordering gate until restart.
- **PlainPB.** A partition is truncated only on an undecodable header
  (a transient EMFILE/EIO on the probe no longer wipes it); a cached
  writer's buffer is discarded only when its file is positively
  absent; a removed partition directory is recreated on the next
  append; a failed write keeps the writer (deferred, retried next
  cycle) instead of counting up to 64 KiB per PV as lost; the header
  probe runs after the fd reservation with the same evict-and-retry;
  appends whose type differs from the partition header are refused on
  both the open and cached-writer paths; `rename_pv` refuses an
  existing destination partition; timestamps outside chrono's range
  fail instead of panicking.
- **Registry.** `register_pv_with_protocol` upserts (no more
  `INSERT OR REPLACE` nulling `last_timestamp`, `prec`, `egu`,
  aliases and policy), refuses alias rows and native-type changes;
  `/` is rejected in PV names so the path encoding is injective;
  paused PVs stay in the counters reports.
- **ETL.** `move_file` routes by the path-derived PV name, so a
  renamed PV's partitions migrate under the new name.

### Changed

- **Bumped `epics-rs` 0.20.4 → 0.28.1.** PVA array-of-composite
  elements carry per-element nullability; `pvmonitor_handle` reports
  connection state through `on_conn`; the 0.28.1 CA server no longer
  emits a subscription's initial event with a racing put's value
  under the pre-put timestamp.
- **`per_shard_buffer` default** is the main channel capacity split
  across `write_shards`; unset no longer means 4096 per shard.
- **Library API.** `ChannelManager::new` / `new_with_drift` drop the
  storage parameter; `StoragePlugin` gains `convert_pv_type` and
  `get_last_stored_event`; `epics_value_to_archiver` takes the
  registered `ArchDbType`.

## v0.4.1 — 2026-07-02

Data-integrity release. The headline is a from-scratch redesign of the
ETL tier-to-tier copy to be **idempotent per source partition**
(finding #9): a retry after any crash or dest-flush failure now yields
exactly one copy of each sample in the coarser tier, by construction.
Alongside it, a set of storage-durability and engine shard-lifecycle
fixes that close silent-data-loss and drop-accounting gaps.

### Added

- **Idempotent ETL copy via an owner-stamped dest checkpoint
  (finding #9).** Each finer→coarser move writes a `<dest>.pb.etl_ckpt`
  sidecar (state, anchor length, owner source, dedup mode) before
  appending, and commits in a crash-safe order: dest data durable →
  checkpoint `Committed` → source unlinked → checkpoint removed. A
  `Copying` checkpoint proves the same in-flight instance and its
  partial tail is truncated on retry; a `Committed` tail is never
  truncated. This replaces the previous `.etl_done` marker scheme,
  which could duplicate the auto-flushed prefix of a large partition
  when a dest flush failed mid-copy.
- **`fsync_on_flush` config option (default off).** Opt-in power-loss
  durability for fresh ingest — fsyncs data files and their parent
  directory entries on flush. The ETL no-loss/idempotency chain fsyncs
  unconditionally, decoupled from this flag.
- **Loss-free `truncate_partition` + durable ETL sidecar primitives.**
  Truncate-to-anchor evicts and discards a cached writer without
  emitting a spurious dirty-loss marker; a length-gated
  `remove_moved_partition_if_len` deletes the source only if it is still
  exactly its copy-time length.
- **Per-PV drop counters for shard-closed and shutdown-abandoned
  samples**, separated from buffer-overflow drops.

### Fixed

- **Silent ETL data loss on the default config.** The copied dest data
  was fsync'd only under `fsync_on_flush`, while the source delete was
  always durable — a power loss between the two lost samples. Dest data
  is now fsync'd (data + parent dir) before the source is deleted,
  unconditionally.
- **`Committed` tail truncation (finding #9).** An owner retry gated the
  rollback-truncate on the persisted `dedup` flag rather than the
  checkpoint `state`; a re-created subset source could truncate and lose
  a durably-committed tail. Rollback is now gated on `state` alone — a
  `Committed` tail is never truncated.
- **Cross-tier ETL races.** All moves and orphan-checkpoint reaping
  serialize on one chain-wide gate; a partition with a pending inbound
  checkpoint is deferred; destructive move ops are awaited outside the
  copy timeout so a timeout-elapse cannot detach a mutation; and the
  unconditional fsyncs run on the blocking pool so a hung mount cannot
  wedge a runtime worker.
- **Committed-retry duplication.** A re-copy after a committed checkpoint
  dedups against the dest's overlapping range (bounded to the source
  partition), closing a duplicate the retired btime scheme could
  produce; the dedup mode is persisted so a resumed re-copy re-dedups.
- **Engine shard lifecycle.** The dispatcher owns shard spawn/respawn,
  respawns dead shards under a sliding-window budget (no respawn storm),
  and counts `Closed`-channel drops; backpressure stalls are no longer
  miscounted as buffer-overflow drops.
- **Loss markers drained only on observed flush success**, including the
  MTS/LTS tiers in `TieredStorage::take_loss_markers`.
- **`consolidateDataForPV` requires the PV paused**, and reports the
  files actually moved rather than attempted.
- **Monotonic `last_timestamp` enforced at the write boundary** in the
  registry; ETL matches the paused set on canonicalized PV names.
- **`rename_pv` directory changes fsync'd under `fsync_on_flush`.**

### Changed

- **Bumped `epics-rs` 0.16.2 → 0.20.4.**
- **Added CI.** A strict lint+test gate on Linux x86_64 (fmt, clippy
  `-D warnings`, nextest, doctests) plus a cross-platform build/test
  matrix on Linux and macOS (x86_64 + arm64). Windows is not a target —
  EPICS PV names contain `:`, which is illegal in Windows filenames.

## v0.4.0 — 2026-05-12

### Added

- **PVA structured-type archival (NTTable, NTNDArray, user-defined
  NT structures).** Top-level `PvField::Structure` PVs now register
  as `ArchDbType::V4GenericBytes` instead of being rejected with
  "structured types not yet supported" at `archive_pv`. The monitor
  callback wire-encodes the channel's canonical `FieldDesc` plus the
  value (BigEndian) into a self-describing PB payload — each sample
  on disk is decodable in isolation, no shared introspection cache
  needed across day-roll boundaries. Retrieval JSON decodes the V4
  bytes back into structure JSON via the new
  `archiver_value_to_json_v4` (archiver-api).
- **NTEnum special-case mirroring Java archiver.** NTEnum-shaped PVs
  (`struct_id` starts with `"epics:nt/NTEnum"` AND `value.{index,
  choices}` shape) collapse to `ArchDbType::ScalarEnum(index)` with
  `value.choices` cached per-PV under the new `enum_strs` extras
  key (JSON-encoded string array). The retrieval JSON surfaces
  `enum_strs` under `meta` so clients can
  `JSON.parse(meta.enum_strs)` to recover the original array.
- **Canonical FieldDesc plumb-through (no value-recovery fallback).**
  Every V4GenericBytes encoding site consumes the channel-INIT
  descriptor via `pvget_full` / `pvinfo` / `pvmonitor_handle`'s
  desc-bearing callback. `PvField::descriptor()` value-recovery —
  which is lossy for `Union` (drops sibling variants), `UnionArray`
  (empties variants list), and `Variant` (degrades to bare
  `Variant`) — is no longer reachable from archiver-rs's V4 path.
  Top-level `UnionArray` PVs and NTNDArray-style multi-variant
  Unions (the 10 POD variants in the value union) now round-trip
  wire-faithfully on disk. The invariant is enforced by the type
  system: helpers take `&FieldDesc` (not `Option`), so omission is
  a compile error.

### Fixed

- **NTScalarArray waveform PVA archival.** `PvField::ScalarArrayTyped`
  (pvxs 0.14+ decoder's default output for POD arrays) was rejected
  by both `pv_field_to_arch_db_type` and
  `pv_field_scalar_to_archiver`, silently dropping every waveform
  PVA event since the upstream typed-array migration. Both helpers
  now handle the typed variant alongside the legacy `ScalarArray`,
  with widening (i8/i16/i64 → i32) matching the existing CA scalar
  path.

### Changed

- **Bumped `epics-rs` 0.16.0 → 0.16.2.** Picks up the
  `PvField::descriptor()` lossy-paths documentation
  (epics-pva-rs commit 834985a) that names archiver-rs as the
  canonical client pattern, plus minor doctest / clippy fixes
  across the upstream workspace.

### Internal

- All PVA reads (`start_archiving_internal_pva` connect-time,
  `scan_loop_pva`, `live_value` for PVA channels, both
  `monitor_loop_pva` paths) use descriptor-aware APIs. The
  `pvmonitor_with_request` path — which doesn't surface a
  per-event descriptor — pre-fetches one via `pvinfo` before
  subscribing; a failed `pvinfo` retries instead of degrading to
  value-recovery.
- New unit-test module (`channel_manager::pva_mapping_tests`)
  covers NTTable / NTEnum / NTNDArray Union / UnionArray
  classification, value extraction, and self-describing
  round-trip. New integration tests in `tests/plainpb_compat.rs`
  cover PB storage round-trip for V4GenericBytes payloads
  end-to-end.
- New module `crates/archiver-api/src/value_json.rs` decodes
  V4GenericBytes into structure JSON for the retrieval path,
  centralised so the three call sites (`pv_data::getDataAtTime`,
  `pv_data::sample_to_json`, `mgmt/p2.rs` mirroring) stay in
  lockstep.

## v0.3.2 — 2026-05-11

### Changed

- **Bumped `epics-rs` 0.15.0 → 0.16.0.** Updates the four
  upstream crates pinned across the workspace (`epics-base-rs`,
  `epics-ca-rs`, `epics-macros-rs`, `epics-pva-rs`). Public APIs
  consumed by the archiver (`CaClient::new`, `CaChannel::subscribe`,
  `PvaClient::pvmonitor_with_request`, `PvField` /
  `ScalarValue` / `PvStructure`, `PvRequestBuilder`,
  `nt::meta::*`, `run_repeater`) remain compatible — no
  source-level changes were required.
- **Re-aligned binary and library versions on a single number.**
  v0.3.1 split `epics-archiver` (0.3.1) from the four library
  crates (0.3.0). v0.3.2 brings them back together so a single
  `v0.3.2` tag describes every published crate in the workspace.

### Fixed

- **`EngineConfig::Default` mirrors the per-field
  `#[serde(default = "...")]` defaults.** Previously, a TOML config
  with no `[engine]` block fell through to `EngineConfig::default()`
  (derived), which zeroed `write_period_secs` and tripped
  `validate()`'s "must be > 0" check at config load. Now the
  no-`[engine]` and empty-`[engine]` cases behave identically.

### Internal

- Refactored the sharded-write-pool helpers (`shard_append_loop`,
  `shard_drain_on_shutdown`, `flush_owner_loop`) to take a
  `WriteLoopConfig` (by value or by reference) instead of plumbing
  3–4 individual `Duration` fields through each call site. No
  behavior change — only argument shape.
- Resolved `clippy::doc_lazy_continuation`, `clippy::collapsible_if`,
  and `clippy::doc_list_item` regressions surfaced by Rust 1.94.

## v0.3.1 — 2026-05-08 (binary-only)

### Added

- **`--help` and `--version` flags on the `epics-archiver` binary.**
  Hand-rolled (no `clap` dependency) — handles `-h`/`--help` and
  `-V`/`--version` before reaching the config-load path. Without
  these, `epics-archiver --help` was treated as a config path and
  failed with a misleading "No such file or directory" error.
  README's Installing section claimed `--help` worked; it does now.

### Notes

- This is a binary-only release. The four library crates
  (`archiver-{proto,core,engine,api}`) are unchanged at v0.3.0.

## v0.3.0 — 2026-05-08

### Added

- **pvAccess (PVA) acquisition.** PVs marked `protocol = "pva"` in
  the registry are now acquired via `epics-rs`'s pvAccess client
  alongside Channel Access PVs. NTScalar / NTScalarArray values
  decode through the same `ArchiverSample` pipeline used by CA, so
  storage, retrieval, and the management API are protocol-agnostic.
  PVA monitor subscriptions surface `display.precision`,
  `display.units`, and the IOC-side `timeStamp` like CA's
  DBR_CTRL_* + DBR_TIME_* metadata. The management API shows the
  per-PV protocol in `getPVDetails` (CA / pva) and the PV detail
  modal renders it.
- **PVA archive-fields (NTScalar sub-fields).** `archiveFields`
  values for PVA PVs walk the NTScalar / NTScalarArray substructure
  (`valueAlarm.highAlarmLimit`, `control.limitHigh`, etc.) and
  surface them as per-sample extras using the same string-string
  shape Java archiver uses for `archiveFields` blobs.
- **Sharded write pool.** New `engine.write_shards` /
  `engine.per_shard_buffer` config keys. Sites with many active PVs
  and a fast STS can raise `write_shards` to e.g. 4-16; the engine
  spawns a dispatcher that hashes `pv_name` to a fixed shard
  (per-PV ordering preserved) plus N parallel shard append workers
  feeding a single global flush owner. The dispatcher uses
  `try_send` so a saturated shard's overflow drops on THAT shard
  only (per-PV `buffer_overflow_drops` + a per-shard metric); other
  shards keep flowing. `write_shards = 1` (the default) is the
  legacy single-worker layout with zero overhead.
- **Bounded fd cache.** `storage.max_open_writers_total`
  (process-wide cap shared across STS/MTS/LTS) and per-tier
  `storage.{sts,mts,lts}.max_open_writers`. `PlainPbStoragePlugin`
  draws from a CAS-based atomic permit pool; when at the cap
  `write_cached` proactively LRU-evicts before opening another fd
  (preferred-clean two-pass eviction). Defaults: STS=512,
  MTS/LTS=64. Surfaces `archiver_pb_lru_eviction_loss_total`,
  `archiver_pb_dirty_drop_loss_total`, and
  `archiver_storage_flush_timeouts_total` for observability.
- **Ticker-driven periodic flush.** A `tokio::time::interval`
  fires at `engine.write_period_secs` regardless of sample
  arrival, so a PV that goes silent still gets its buffered bytes
  persisted within one flush_period. The previous "only flush when
  a sample arrived AND elapsed > period" check kept the last
  buffered bytes hostage until shutdown when traffic stopped.
- **Coalescing per-PV pending map** (`PendingReports`). Replaces
  the prior mpsc report channel. Shard workers and their
  spawn_blocking late-success closures coalesce `(pv, ts)` into a
  shared `DashMap` via max-by-arrival; reports never drop, the
  map is bounded by PV count rather than sample rate, and a stale
  late-success cannot clobber a newer hot-path commit. The owner's
  ticker-driven flush snapshots the map, calls
  `flush_ingest_writes`, then commits.

### Changed

- **Write loop architecture (single-owner state transitions).**
  Shard append workers do append-only and report into the shared
  pending map. A single global flush owner is the SOLE consumer of
  pending, the SOLE caller of `flush_ingest_writes`, and the SOLE
  caller of `registry.batch_update_timestamps`. The prior
  per-shard `ts_updates` allowed flush failures to be attributed
  to the wrong shard's commit map; the global owner makes
  attribution structurally unambiguous.
- **Per-PV writer slots in PlainPB.** Replaced the global
  `Mutex<HashMap<String, CachedWriter>>` with
  `Mutex<HashMap<String, Arc<Mutex<PvWriterSlot>>>>`. The outer
  cache mutex is held only briefly for slot insert/lookup/remove;
  all I/O happens under the per-slot mutex. A stuck NFS syscall on
  one PV no longer blocks any other PV's append or flush.
- **`flush_ingest_writes` returns `IngestFlushResult { failed,
  deferred }`** instead of a single `Vec<String>`. `failed` PVs
  lost their bytes (drop the pending entry); `deferred` PVs are
  still buffered (keep the pending entry, retry next cycle). The
  prior single-list lump permanently lost the registry timestamp
  for any PV that went briefly busy and then silent.
- **Single source of truth for dirty-writer drops.** Every
  code path that drops a dirty BufWriter (partition rollover,
  ghost-file reopen, `evict_writer_for_path`, write_cached
  write-error path, LRU eviction, `delete_pv_data`, `rename_pv`)
  now routes through one of two helpers: `drop_dirty_writer`
  (try-flush, on failure record loss + `into_parts` to suppress
  the auto-flush) or `drop_writer_file_gone` (skip flush, record
  loss for any dirty bytes, `into_parts`). Closes the previous
  pattern where ad-hoc `flush().ignore()` could re-issue a failing
  syscall via `BufWriter::Drop`.
- **Tombstone lifecycle for `delete_pv_data` / `rename_pv`.**
  The slot stays in the cache with `dead = true` during the file
  ops so any concurrent `slot_for()` returns the same tombstoned
  slot and the append's dead-check bails before opening a file
  under the soon-to-be-deleted name. RAII `TombstoneCleanupGuard`
  removes the slot from cache on every return path including `?`
  and panic — a partway-failed delete/rename can no longer leave
  the PV permanently undead.
- **Conservative `last_ts` high-water on every storage return.**
  The shard's per-PV ordering check now bumps `last_ts` on Ok,
  Err, panic, AND timeout — not just success. Without it, a
  timed-out append whose spawn_blocking task eventually completed
  late could allow a subsequent older-timestamp sample to slip
  past the ordering check and end up out of order on disk via the
  per-PV slot mutex.
- **Flush truth.** `flush_dirty_writers` and `drop_dirty_writer`
  check `path.exists()` AFTER a successful `flush()`. A flush on
  a deleted inode returns Ok at the syscall level but the bytes
  are not reader-visible; this is now classified as loss and
  recorded for the next ingest flush.
- **Definitive `evict_writer_for_path`.** Fast path uses the
  deterministic `pv_name_to_key` encoding to derive the PV name
  from the file path and look up exactly one slot (single
  blocking lock). Falls back to a full scan only for paths that
  can't be parsed. The previous behaviour silently skipped slots
  held by an in-flight append, leaving a ghost writer that the
  next flush would mistakenly count as healthy.
- **Strict atomic fd reservation.** Replaced the check +
  `fetch_add` race with a CAS-based `try_reserve` (loop with
  `compare_exchange_weak`). The cap is now a hard ceiling under
  concurrency.
- **Ingest-only loss-queue drain.** Read-side `flush_writes`
  (retrieval, ETL) records writer-flush failures into
  `evicted_with_loss` but never drains it; only
  `flush_ingest_writes` (called by the global flush owner) drains.
  Without the separation, a retrieval-triggered flush failure
  could swallow a loss before the global owner ever saw it.
- **Conservative drop of failed PVs.** When `flush_ingest_writes`
  returns `failed = [X]`, the owner removes X from the pending
  map UNCONDITIONALLY — regardless of whether the snapshot's
  value still matches. The loss queue carries only PV names; it
  cannot disambiguate post-snapshot reports for "fresh-writer
  bytes ARE on disk" from "post-loss bytes ALSO gone". Conservative
  drop is the only safe move (under-commit, never over-commit).
- **Decoupled ingest from STS storage failures.** The engine's
  write_loop bounds each `append_event_with_meta` and
  `flush_ingest_writes` with `spawn_blocking` + bounded timeout
  so a stuck NFS syscall parks a blocking-pool thread instead of
  the runtime worker, and the loop continues making progress on
  other PVs. `flush_in_flight` (cleared by an RAII guard so a
  panic inside `block_on` can't leave it stuck `true`) prevents
  stacked spawn_blocking flushes onto a wedged FS.
- **Shutdown phase 2 polls `flush_in_flight`** before the final
  flush so a still-running ticker flush no longer short-circuits
  the shutdown commit.
- **Renamed root binary crate to `epics-archiver`** (was
  `archiver`). Both `archiver` and `archiver-rs` are taken on
  crates.io by unrelated crates. `cargo install epics-archiver`
  now installs the `epics-archiver` binary; the four library
  crates keep the `archiver-{proto,core,engine,api}` names.
- **Bumped `epics-rs` to 0.15.0** and added handling for the new
  `Int64` DBR variants.

### Fixed

- **Partial-header crash recovery.** A crash mid-creation could
  leave a `.pb` file with a 0-byte or partially-written header.
  `file_needs_header` now treats both as "needs fresh header" and
  truncates a partial-header file before re-writing.
- **Partial-sample trim on next open.** `trim_to_last_newline`
  truncates a `.pb` file to its last NEWLINE byte on next open
  after a crash, dropping at most one record but keeping the file
  readable for everything before it.
- **Atomic-at-buffer-layer sample frame.** `write_cached` writes
  the (escaped sample, NEWLINE) pair via a single `write_all` so
  BufWriter never splits a sample's frame across two internal
  flushes. Removes our contribution to the partial-record risk;
  OS-level page-boundary atomicity is still its own concern.
- **`write_cached` poison recovery.** Per-PV slot mutexes recover
  from poisoned state via `unwrap_or_else(|e| e.into_inner())`
  rather than failing every future append for a PV whose writer
  once panicked.
- **EMFILE / ENFILE recovery.** When the OS file-handle table is
  exhausted, `write_cached` evicts an LRU writer and retries the
  open instead of failing every subsequent write until partition
  rollover.
- **ETL ghost-write fix.** After ETL deletes a `.pb` source file,
  the engine's cached BufWriter for that path is evicted so
  subsequent appends don't write into the orphaned inode.
- **DBR_CTRL metadata refresh on reconnect.** Display precision /
  units / alarm limits are re-fetched on CA reconnect rather than
  inheriting stale values from before the disconnect.
- **`getDroppedEventsBufferOverflowReport` bookkeeping.** Per-PV
  `buffer_overflow_drops` counter increments when the dispatcher
  or a shard's mpsc rejects a sample, surfacing in the management
  report.
- **Cancel-bound CA metadata fetch.** Metadata fetch tasks now
  hold a child `CancellationToken` of the PV's main token so
  stopping a PV stops its metadata refresh promptly.
- **Data viewer rework + smaller leak fixes.** UI-side cleanups
  in the management console + fixes to subtle leaks in the
  retrieval path uncovered during the v0.3.0 rework.

## v0.1.5 — 2026-04-14

### Fixed

- **Write-cache file-handle leak in `PlainPbStoragePlugin`.** The cache
  was keyed by partition path and `flush_writes()` only evicted entries
  whose flush failed, so every hourly partition rollover added a new
  `BufWriter` + file descriptor per PV without ever releasing the old
  one. With 500 PVs and hourly STS partitions the cache grew by ~500
  fds/hour, eventually hitting the process fd limit after about a day —
  matching the observed "archiver stops ingesting after ~24 h" symptom.
  Cache is now keyed by PV name (one writer per PV); on partition
  rollover the old writer is flushed and dropped before the new one is
  opened.
- **Monitor-loop reconnection race.** After `wait_connected` timed out,
  the code subscribed to `connection_events()` and waited for a
  `Connected` event, but `tokio::sync::broadcast` only delivers
  messages sent after `subscribe()`. Any `Connected` firing between the
  timeout and the subscribe call was lost and the PV stayed
  disconnected until the next full disconnect/reconnect cycle (a PV
  could go zombie for the remaining lifetime of the process). Subscribe
  before probing, re-probe with a short `wait_connected` to cover the
  subscribe-time window, and handle `broadcast::RecvError::Lagged` by
  re-probing instead of killing the monitor task.
- **Unbounded `/data/getData.raw` blocking task.** The raw-format
  handler spawned a `spawn_blocking` task without the
  `RETRIEVAL_DEADLINE_SECS` (300 s) wall-clock cap that the JSON and
  CSV handlers already enforce. A slow or stalled client could pin a
  blocking worker, the `EventStream`s it owns, and the underlying file
  handles indefinitely. Same 300 s cap now applies to raw.

## v0.1.4 — 2026-04-14

### Added

- **Bundle `ca-repeater-rs` binary alongside `archiver`.** On startup,
  `epics-ca-rs`'s `CaClient::new()` calls `ensure_repeater()`, which
  registers with an existing repeater or spawns one from the sibling
  `ca-repeater-rs` binary next to the running executable (falling back
  to an in-process thread if the binary is absent). Shipping the binary
  lets the repeater run as an independent process — matching the C
  EPICS `caRepeater` model — so a repeater crash or restart doesn't
  share a failure domain with the archiver, and the single
  host-wide repeater is cleanly shared with other CA clients on the
  host (no port-5065 contention within our own process tree).

### Changed

- Upgrade epics-rs pin (`5c27fff` → `7f9a6c0`). No client-facing
  functional changes in this range; the audit commit touches CA
  server-side code (`WRITE_NOTIFY` `write_count` echo, `CLEAR_CHANNEL`
  cleanup) and non-CA records/records-engine paths, none of which
  affect archiver-rs as a CA client.

## v0.1.3 — 2026-04-13

### Changed

- **Upgrade epics-rs** (`d593a27` → `5c27fff`):
  - `5c27fff` ca: Pre-connection subscription, get_with_timeout, tool
    refinements
  - `0b9be88` CA tools: Parallel PV handling, timeout plumbing, error
    distinction
  - `b1ca96a` epics-macros-rs: Resolve epics_base_rs path for umbrella
    crate users
  - `934095b` epics-rs: Add ioc feature to umbrella crate

## v0.1.2 — 2026-04-13

### Changed

- **Upgrade epics-rs** (`64f5977` → `d593a27`):
  - `d593a27` ca: Rewrite monitor flow control to track application backlog
    (C parity) — replaces TCP read count heuristic with actual
    application-level backlog tracking; the old implementation counted TCP
    reads and sent CA_PROTO_EVENTS_OFF after 10 reads, which overshoots on
    fragmented links and stalls remote C IOCs. Server side now properly
    implements EVENTS_OFF/ON with coalesce-while-paused semantics matching
    C EPICS dbEvent.c behavior.
  - `4c589f1` ca-rs: Send NORD elements for waveform instead of
    NELM-padded array — fixes CA clients that compute dimensions from
    element count.

## v0.1.1 — 2026-04-13

### Fixed

- **CA reconnection after IOC restart**: Upgraded epics-rs from v0.8.2
  (`c959530`) to v0.9.0 (`64f5977`), which includes critical fixes for
  beacon anomaly detection and reconnection:
  - `88dd556` ca: Fix reconnection, CPU usage, C interop, and harden robustness
  - `b59bb94` asyn-rs: Remove unbounded sync channel from InterruptManager
  - `4bcd9ea` ca-rs: Use real server IP in search replies and beacons instead of INADDR_ANY

  The previous version's beacon monitor was skipping beacons with
  `available=INADDR_ANY`, which modern IOCs always send. This effectively
  disabled beacon anomaly detection, so when an IOC restarted, the archiver
  could not detect the restart and trigger a re-search. Subscriptions
  became zombies — no data arrived until the archiver process was manually
  restarted. Symptom: PVs like `G:BEAMCURRENT` stopped updating after
  4/10 while `camonitor` (fresh process) worked fine.

## v0.1.0

Initial release.
