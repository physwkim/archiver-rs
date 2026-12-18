use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;

use crate::config::{StorageConfig, TierConfig};
use crate::storage::partition::PartitionGranularity;
use crate::storage::plainpb::{FdBudget, KeyMigration, PlainPbStoragePlugin};
use crate::storage::traits::{AppendMeta, EventStream, StoragePlugin, StoreSummary};
use crate::types::{ArchDbType, ArchiverSample};

/// Per-tier defaults for the open-writer cap when neither
/// [`StorageConfig::max_open_writers_total`] nor
/// [`TierConfig::max_open_writers`] is set. STS gets the bulk
/// because it's the live ingest path (every active PV gets a
/// writer); MTS/LTS are ETL-side and only need a small concurrent
/// working set.
const STS_DEFAULT_FD_CAP: usize = 512;
const MTS_DEFAULT_FD_CAP: usize = 64;
const LTS_DEFAULT_FD_CAP: usize = 64;

fn tier_fd_cap(tier: &TierConfig, default_cap: usize) -> usize {
    match tier.max_open_writers {
        Some(0) => usize::MAX,
        Some(n) => n,
        None => default_cap,
    }
}

/// 3-tier storage manager: STS (short-term) → MTS (medium-term) → LTS (long-term).
///
/// Writes always go to STS. Reads merge across all tiers.
/// ETL moves data from STS → MTS → LTS over time.
pub struct TieredStorage {
    pub sts: Arc<PlainPbStoragePlugin>,
    pub mts: Arc<PlainPbStoragePlugin>,
    pub lts: Arc<PlainPbStoragePlugin>,
}

impl TieredStorage {
    pub fn from_config(config: &StorageConfig) -> Self {
        // If the operator opted into a process-wide cap, build ONE
        // shared FdBudget and clone it into every tier — STS, MTS,
        // and LTS then draw permits from the same pool, so the
        // total open-writer count across the whole process stays
        // at-or-below the cap. Otherwise each tier gets its own
        // budget at the per-tier configured (or default) cap.
        let (sts_budget, mts_budget, lts_budget) = match config.max_open_writers_total {
            Some(0) => (
                FdBudget::unbounded(),
                FdBudget::unbounded(),
                FdBudget::unbounded(),
            ),
            Some(total) => {
                let shared = FdBudget::new(total);
                (shared.clone(), shared.clone(), shared)
            }
            None => (
                FdBudget::new(tier_fd_cap(&config.sts, STS_DEFAULT_FD_CAP)),
                FdBudget::new(tier_fd_cap(&config.mts, MTS_DEFAULT_FD_CAP)),
                FdBudget::new(tier_fd_cap(&config.lts, LTS_DEFAULT_FD_CAP)),
            ),
        };
        // One durability mode for the whole appliance: when
        // fsync_on_flush is set, every tier's flush syncs to disk.
        // STS is the live ingest path the operator opts in for; MTS/
        // LTS get the same treatment for free (their ETL flushes are
        // infrequent) so the guarantee is uniform across tiers.
        let fsync = config.fsync_on_flush;
        Self {
            sts: Arc::new(
                PlainPbStoragePlugin::with_fd_budget(
                    "STS",
                    config.sts.root_folder.clone(),
                    config.sts.partition_granularity,
                    sts_budget,
                )
                .with_fsync_on_flush(fsync),
            ),
            mts: Arc::new(
                PlainPbStoragePlugin::with_fd_budget(
                    "MTS",
                    config.mts.root_folder.clone(),
                    config.mts.partition_granularity,
                    mts_budget,
                )
                .with_fsync_on_flush(fsync),
            ),
            lts: Arc::new(
                PlainPbStoragePlugin::with_fd_budget(
                    "LTS",
                    config.lts.root_folder.clone(),
                    config.lts.partition_granularity,
                    lts_budget,
                )
                .with_fsync_on_flush(fsync),
            ),
        }
    }

    /// Get all tiers in order (LTS first for reading — oldest data first).
    pub fn read_order(&self) -> Vec<Arc<PlainPbStoragePlugin>> {
        vec![self.lts.clone(), self.mts.clone(), self.sts.clone()]
    }

    /// [`PlainPbStoragePlugin::migrate_legacy_keys`] over every tier, for
    /// the registered PVs `pvs`. Call at startup, before the engine and
    /// ETL start.
    pub fn migrate_legacy_keys(&self, pvs: &[String]) -> anyhow::Result<KeyMigration> {
        let mut all = KeyMigration::default();
        for tier in [&self.sts, &self.mts, &self.lts] {
            let report = tier.migrate_legacy_keys(pvs)?;
            all.moved += report.moved;
            all.refused.extend(report.refused);
            // Every tier sees the same PV list, so the same collisions.
            all.colliding = report.colliding;
        }
        Ok(all)
    }
}

#[async_trait]
impl StoragePlugin for TieredStorage {
    fn name(&self) -> &str {
        "TieredStorage"
    }

    fn partition_granularity(&self) -> PartitionGranularity {
        // STS granularity is the finest.
        self.sts.partition_granularity()
    }

    async fn append_event(
        &self,
        pv: &str,
        dbr_type: ArchDbType,
        sample: &ArchiverSample,
    ) -> anyhow::Result<()> {
        // Always write to STS.
        self.sts.append_event(pv, dbr_type, sample).await
    }

    async fn append_event_with_meta(
        &self,
        pv: &str,
        dbr_type: ArchDbType,
        sample: &ArchiverSample,
        meta: &AppendMeta,
    ) -> anyhow::Result<()> {
        self.sts
            .append_event_with_meta(pv, dbr_type, sample, meta)
            .await
    }

    async fn get_data(
        &self,
        pv: &str,
        start: SystemTime,
        end: SystemTime,
    ) -> anyhow::Result<Vec<Box<dyn EventStream>>> {
        let mut all_streams = Vec::new();
        // Read from LTS (oldest) → MTS → STS (newest). Skip any tier whose
        // SKIP_<NAME>_FOR_RETRIEVAL flag is set so an operator can route
        // around a wedged NFS-backed LTS without restarting the appliance
        // (Java's namedFlags retrieval gate, 9f636c14).
        for tier in self.read_order() {
            if tier.named_flags().skip_tier_for_retrieval(tier.name()) {
                tracing::debug!(tier = tier.name(), pv, "skipping tier for retrieval");
                continue;
            }
            let mut streams = tier.get_data(pv, start, end).await?;
            all_streams.append(&mut streams);
        }
        Ok(all_streams)
    }

    async fn get_last_known_event(&self, pv: &str) -> anyhow::Result<Option<ArchiverSample>> {
        // Try STS first (most recent), then MTS, then LTS. Honor the
        // SKIP_<NAME>_FOR_RETRIEVAL flags here too so a flag flipped for
        // outage routing affects every read path, not just `get_data`.
        if !self
            .sts
            .named_flags()
            .skip_tier_for_retrieval(self.sts.name())
            && let Some(sample) = self.sts.get_last_known_event(pv).await?
        {
            return Ok(Some(sample));
        }
        if !self
            .mts
            .named_flags()
            .skip_tier_for_retrieval(self.mts.name())
            && let Some(sample) = self.mts.get_last_known_event(pv).await?
        {
            return Ok(Some(sample));
        }
        if self
            .lts
            .named_flags()
            .skip_tier_for_retrieval(self.lts.name())
        {
            return Ok(None);
        }
        self.lts.get_last_known_event(pv).await
    }

    async fn get_last_stored_event(&self, pv: &str) -> anyhow::Result<Option<ArchiverSample>> {
        // The write path's view: newest tier first, no retrieval flags.
        for tier in [&self.sts, &self.mts, &self.lts] {
            if let Some(sample) = tier.get_last_known_event(pv).await? {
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
        // Try STS → MTS → LTS, returning the first hit. Each tier already
        // walks its own partition list newest-first, so this preserves the
        // overall newest-first contract. Skipped tiers are silently
        // bypassed.
        if !self
            .sts
            .named_flags()
            .skip_tier_for_retrieval(self.sts.name())
            && let Some(sample) = self.sts.get_last_event_before(pv, target).await?
        {
            return Ok(Some(sample));
        }
        if !self
            .mts
            .named_flags()
            .skip_tier_for_retrieval(self.mts.name())
            && let Some(sample) = self.mts.get_last_event_before(pv, target).await?
        {
            return Ok(Some(sample));
        }
        if self
            .lts
            .named_flags()
            .skip_tier_for_retrieval(self.lts.name())
        {
            return Ok(None);
        }
        self.lts.get_last_event_before(pv, target).await
    }

    async fn read_all_pv_data(&self, pv: &str) -> anyhow::Result<Vec<Box<dyn EventStream>>> {
        let mut streams = Vec::new();
        for tier in [&self.lts, &self.mts, &self.sts] {
            streams.extend(tier.read_all_pv_data(pv).await?);
        }
        Ok(streams)
    }

    async fn delete_pv_data(&self, pv: &str) -> anyhow::Result<u64> {
        let sts_count = self.sts.delete_pv_data(pv).await?;
        let mts_count = self.mts.delete_pv_data(pv).await?;
        let lts_count = self.lts.delete_pv_data(pv).await?;
        Ok(sts_count + mts_count + lts_count)
    }

    async fn flush_writes(&self) -> anyhow::Result<()> {
        self.sts.flush_writes().await?;
        self.mts.flush_writes().await?;
        self.lts.flush_writes().await?;
        Ok(())
    }

    // Appends go to STS alone; see `append_event_with_meta`.
    fn loss_epoch(&self, pv: &str) -> u64 {
        self.sts.loss_epoch(pv)
    }

    async fn sync_pv_durable(&self, pv: &str, since: u64) -> anyhow::Result<()> {
        StoragePlugin::sync_pv_durable(self.sts.as_ref(), pv, since).await
    }

    async fn flush_ingest_writes(
        &self,
    ) -> anyhow::Result<crate::storage::traits::IngestFlushResult> {
        // The engine's write_loop only writes to STS (see
        // `append_event_with_meta`); MTS/LTS writers exist only for
        // ETL. Limiting the ingest-path flush to STS prevents an
        // NFS-stalled long-term store from blocking live archiving.
        // Per-PV failure/deferred lists bubble up so write_loop can
        // drop failures from the pending-timestamp commit and keep
        // deferreds for the next cycle.
        self.sts.flush_ingest_writes().await
    }

    fn take_loss_markers(&self) -> Vec<String> {
        // Ingest writes only ever touch STS (see
        // `append_event_with_meta`), so only STS's loss markers drive the
        // ingest flush owner's pending-timestamp drop; those are returned
        // upward. Returning MTS/LTS markers here would be WRONG — those
        // PVs are never in the ingest pending set, so surfacing them would
        // drop a healthy ingest commit.
        //
        // MTS/LTS still accumulate loss markers when an ETL-side flush
        // genuinely fails, but the move reads the dest's `loss_epoch`
        // across its writes and aborts on a change, keeping the source for
        // a later retry, so those markers are redundant for correctness. Drain
        // them here anyway (discarding the result) so a sustained
        // dest-tier I/O fault can't grow the queues without bound.
        // TieredStorage owns the drain of every tier's queue; only STS's
        // is surfaced.
        let sts = self.sts.take_loss_markers();
        let _ = self.mts.take_loss_markers();
        let _ = self.lts.take_loss_markers();
        sts
    }

    fn stores_for_pv(&self, pv: &str) -> anyhow::Result<Vec<StoreSummary>> {
        let mut all = Vec::with_capacity(3);
        all.extend(self.sts.stores_for_pv(pv)?);
        all.extend(self.mts.stores_for_pv(pv)?);
        all.extend(self.lts.stores_for_pv(pv)?);
        Ok(all)
    }

    async fn appliance_metrics(&self) -> anyhow::Result<Vec<StoreSummary>> {
        let mut all = Vec::with_capacity(3);
        all.extend(self.sts.appliance_metrics().await?);
        all.extend(self.mts.appliance_metrics().await?);
        all.extend(self.lts.appliance_metrics().await?);
        Ok(all)
    }

    fn store_roots(&self) -> Vec<(String, std::path::PathBuf)> {
        let mut all = self.sts.store_roots();
        all.extend(self.mts.store_roots());
        all.extend(self.lts.store_roots());
        all
    }

    fn unfinished_moves(&self, pv: &str) -> anyhow::Result<Vec<std::path::PathBuf>> {
        let mut sidecars = self.sts.unfinished_moves(pv)?;
        sidecars.extend(self.mts.unfinished_moves(pv)?);
        sidecars.extend(self.lts.unfinished_moves(pv)?);
        Ok(sidecars)
    }

    async fn rename_pv(&self, from: &str, to: &str) -> anyhow::Result<u64> {
        let s = self.sts.rename_pv(from, to).await?;
        let m = self.mts.rename_pv(from, to).await?;
        let l = self.lts.rename_pv(from, to).await?;
        Ok(s + m + l)
    }

    async fn convert_pv_type(&self, pv: &str, new_type: ArchDbType) -> anyhow::Result<u64> {
        let s = self.sts.convert_pv_type(pv, new_type).await?;
        let m = self.mts.convert_pv_type(pv, new_type).await?;
        let l = self.lts.convert_pv_type(pv, new_type).await?;
        Ok(s + m + l)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn plugin(name: &str) -> Arc<PlainPbStoragePlugin> {
        // No disk access: constructor stores fields, and the loss-queue
        // operations under test touch only an in-memory Vec.
        Arc::new(PlainPbStoragePlugin::new(
            name,
            PathBuf::from(format!("/nonexistent-{name}")),
            PartitionGranularity::Hour,
        ))
    }

    #[test]
    fn take_loss_markers_drains_all_tiers_but_returns_only_sts() {
        let tiered = TieredStorage {
            sts: plugin("STS"),
            mts: plugin("MTS"),
            lts: plugin("LTS"),
        };
        tiered.sts.push_loss_marker_for_test("PV:STS");
        tiered.mts.push_loss_marker_for_test("PV:MTS");
        tiered.lts.push_loss_marker_for_test("PV:LTS");

        // Only STS markers reach the ingest flush owner; MTS/LTS markers
        // would spuriously drop healthy ingest commits.
        assert_eq!(tiered.take_loss_markers(), vec!["PV:STS".to_string()]);

        // All three queues were drained — a second drain of any tier
        // yields nothing, proving MTS/LTS can't grow unbounded.
        assert!(tiered.take_loss_markers().is_empty());
        assert!(tiered.mts.take_loss_markers().is_empty());
        assert!(tiered.lts.take_loss_markers().is_empty());
    }

    /// `SKIP_<TIER>_FOR_RETRIEVAL` hides a tier from readers only: the
    /// stored view the write path seeds its ordering gate from still
    /// reports the hidden tier's tail.
    #[tokio::test]
    async fn last_stored_event_ignores_the_retrieval_skip_flag() {
        use std::time::{Duration, UNIX_EPOCH};

        use crate::types::ArchiverValue;

        let dir = tempfile::tempdir().unwrap();
        let flags = Arc::new(crate::flags::NamedFlags::default());
        let tier = |name: &str| {
            Arc::new(
                PlainPbStoragePlugin::new(name, dir.path().join(name), PartitionGranularity::Year)
                    .with_named_flags(flags.clone()),
            )
        };
        let tiered = TieredStorage {
            sts: tier("STS"),
            mts: tier("MTS"),
            lts: tier("LTS"),
        };
        let at = |secs: u64| UNIX_EPOCH + Duration::from_secs(1_700_000_000 + secs);
        let older = ArchiverSample::new(at(0), ArchiverValue::ScalarDouble(1.0));
        let newer = ArchiverSample::new(at(100), ArchiverValue::ScalarDouble(2.0));
        tiered
            .mts
            .append_event("TIER:PV", ArchDbType::ScalarDouble, &older)
            .await
            .unwrap();
        tiered
            .sts
            .append_event("TIER:PV", ArchDbType::ScalarDouble, &newer)
            .await
            .unwrap();

        flags.set("SKIP_STS_FOR_RETRIEVAL", true);
        let read = tiered.get_last_known_event("TIER:PV").await;
        let stored = tiered.get_last_stored_event("TIER:PV").await;

        assert_eq!(read.unwrap().unwrap().timestamp, older.timestamp);
        assert_eq!(stored.unwrap().unwrap().timestamp, newer.timestamp);
    }

    /// Startup migration of legacy (`:`-only) keys in every tier: the
    /// partitions read back under the PV, the v0.4.0 marker and the ETL
    /// checkpoint move, a checkpoint already moved by a run that crashed
    /// before rewriting its owner gets its owner rewritten, and a second
    /// run moves nothing.
    #[tokio::test]
    async fn migrate_legacy_keys_moves_every_tier_once() {
        use chrono::TimeZone;

        use crate::types::ArchiverValue;

        let dir = tempfile::tempdir().unwrap();
        let tiered = TieredStorage {
            sts: Arc::new(PlainPbStoragePlugin::new(
                "STS",
                dir.path().join("sts"),
                PartitionGranularity::Hour,
            )),
            mts: Arc::new(PlainPbStoragePlugin::new(
                "MTS",
                dir.path().join("mts"),
                PartitionGranularity::Day,
            )),
            lts: Arc::new(PlainPbStoragePlugin::new(
                "LTS",
                dir.path().join("lts"),
                PartitionGranularity::Year,
            )),
        };
        let utc = |d, h| -> SystemTime {
            chrono::Utc
                .with_ymd_and_hms(2024, 6, d, h, 0, 0)
                .unwrap()
                .into()
        };
        let sample = |t, v| ArchiverSample::new(t, ArchiverValue::ScalarDouble(v));
        let pv = "BL-1:CAM-2";
        PlainPbStoragePlugin::write_partition_for_test(
            &dir.path().join("sts/BL-1/CAM-2:2024_06_15_10.pb"),
            pv,
            &[sample(utc(15, 10), 1.0)],
        );
        PlainPbStoragePlugin::write_partition_for_test(
            &dir.path().join("mts/BL-1/CAM-2:2024_06_14.pb"),
            pv,
            &[sample(utc(14, 12), 0.0)],
        );
        std::fs::write(
            dir.path().join("sts/BL-1/CAM-2:2024_06_15_09.pb.etl_done"),
            b"",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("mts/BL-1/CAM-2:2024_06_15.pb.etl_ckpt"),
            "copying\n0\nCAM-2:2024_06_15_10.pb\n0\n",
        )
        .unwrap();
        std::fs::create_dir_all(dir.path().join("lts/BL/1/CAM")).unwrap();
        std::fs::write(
            dir.path().join("lts/BL/1/CAM/2:2024.pb.etl_ckpt"),
            "committed\n7\nCAM-2:2024_06_14.pb\n1\n",
        )
        .unwrap();
        let pvs = [pv.to_string(), "SIM:Sine".to_string()];

        let report = tiered.migrate_legacy_keys(&pvs).unwrap();
        assert_eq!(report.moved, 4);
        assert!(report.refused.is_empty() && report.colliding.is_empty());

        let mut read = Vec::new();
        for mut stream in tiered.get_data(pv, utc(14, 0), utc(15, 11)).await.unwrap() {
            while let Some(s) = stream.next_event().unwrap() {
                read.push(s.timestamp);
            }
        }
        assert_eq!(read, vec![utc(14, 12), utc(15, 10)]);
        assert!(
            dir.path()
                .join("sts/BL/1/CAM/2:2024_06_15_09.pb.etl_done")
                .exists()
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join("mts/BL/1/CAM/2:2024_06_15.pb.etl_ckpt"))
                .unwrap(),
            "copying\n0\n2:2024_06_15_10.pb\n0\n"
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join("lts/BL/1/CAM/2:2024.pb.etl_ckpt")).unwrap(),
            "committed\n7\n2:2024_06_14.pb\n1\n"
        );

        assert_eq!(
            tiered.migrate_legacy_keys(&pvs).unwrap(),
            KeyMigration::default(),
            "a second run moves nothing"
        );
    }
}
