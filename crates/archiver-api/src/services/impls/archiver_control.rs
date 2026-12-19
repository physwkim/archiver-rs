use std::sync::Arc;

use async_trait::async_trait;

use archiver_core::registry::{Archived, RequestedSampling};
use archiver_engine::channel_manager::{ChannelManager, PvOpsHeld};

use crate::services::traits::{ArchiverCommand, ArchiverQuery, ConnectionInfoDto, PvCountersDto};

pub struct ChannelArchiverControl {
    inner: Arc<ChannelManager>,
}

impl ChannelArchiverControl {
    pub fn new(mgr: Arc<ChannelManager>) -> Self {
        Self { inner: mgr }
    }
}

#[async_trait]
impl ArchiverQuery for ChannelArchiverControl {
    fn get_connection_info(&self, pv: &str) -> Option<ConnectionInfoDto> {
        self.inner
            .get_connection_info(pv)
            .map(|c| ConnectionInfoDto {
                connected_since: c.connected_since,
                last_event_time: c.last_event_time,
                is_connected: c.is_connected,
                connection_state: Some(c.state.as_str()),
            })
    }

    fn get_never_connected_pvs(&self) -> Vec<String> {
        self.inner.get_never_connected_pvs()
    }

    fn archive_requested(&self, pv: &str) -> bool {
        self.inner.archive_requested(pv)
    }

    fn get_currently_disconnected_pvs(&self) -> Vec<String> {
        self.inner.get_currently_disconnected_pvs()
    }

    fn all_pv_counters(&self) -> Vec<(String, PvCountersDto)> {
        self.inner
            .all_pv_counters()
            .into_iter()
            .map(|(pv, c)| {
                (
                    pv,
                    PvCountersDto {
                        events_received: c.events_received,
                        events_stored: c.events_stored,
                        first_event_unix_secs: c.first_event_unix_secs,
                        last_event_unix_secs: c.last_event_unix_secs,
                        buffer_overflow_drops: c.buffer_overflow_drops,
                        timestamp_drops: c.timestamp_drops,
                        type_change_drops: c.type_change_drops,
                        disconnect_count: c.disconnect_count,
                        last_disconnect_unix_secs: c.last_disconnect_unix_secs,
                        transient_error_count: c.transient_error_count,
                        latest_observed_dbr: c.latest_observed_dbr,
                        metadata_fetch_failures: c.metadata_fetch_failures,
                        storage_append_timeouts: c.storage_append_timeouts,
                        storage_write_errors: c.storage_write_errors,
                        shard_closed_drops: c.shard_closed_drops,
                        shutdown_abandoned_drops: c.shutdown_abandoned_drops,
                        flush_losses: c.flush_losses,
                    },
                )
            })
            .collect()
    }

    async fn live_value(
        &self,
        pv: &str,
        timeout_secs: u64,
    ) -> Option<Result<serde_json::Value, String>> {
        let timeout = std::time::Duration::from_secs(timeout_secs.clamp(1, 60));
        match self.inner.live_value(pv, timeout).await {
            Some(Ok(v)) => Some(Ok(archiver_value_to_json_v4(&v))),
            Some(Err(e)) => Some(Err(format!("{e}"))),
            None => None,
        }
    }

    fn extras_snapshot(&self, pv: &str) -> std::collections::HashMap<String, String> {
        self.inner.extras_snapshot(pv)
    }
}

use crate::value_json::archiver_value_to_json_v4;

#[async_trait]
impl ArchiverCommand for ChannelArchiverControl {
    async fn archive_pv(
        &self,
        pv: &str,
        requested: &RequestedSampling,
        protocol: archiver_core::registry::RequestedProtocol,
    ) -> anyhow::Result<Archived> {
        self.inner.archive_pv(pv, requested, protocol).await
    }

    fn abort_archive_request(&self, pv: &str) -> bool {
        self.inner.abort_pending_archive(pv)
    }

    async fn pause_pv(&self, pv: &str) -> anyhow::Result<()> {
        self.inner.pause_pv(pv).await
    }

    async fn resume_pv(&self, pv: &str) -> anyhow::Result<()> {
        self.inner.resume_pv(pv).await
    }

    async fn stop_pv(&self, pv: &str) -> anyhow::Result<()> {
        self.inner.stop_pv(pv).await
    }

    async fn destroy_pv(&self, pv: &str) -> anyhow::Result<()> {
        self.inner.destroy_pv(pv).await
    }

    async fn hold_pvs(&self, pvs: &[&str]) -> anyhow::Result<PvOpsHeld> {
        self.inner.hold_ops(pvs).await
    }

    async fn pause_held_pv(&self, held: &PvOpsHeld, pv: &str) -> anyhow::Result<()> {
        self.inner.pause_pv_held(held, pv).await
    }

    async fn resume_held_pv(&self, held: &PvOpsHeld, pv: &str) -> anyhow::Result<()> {
        self.inner.resume_pv_held(held, pv).await
    }

    async fn restart_held_pv(&self, held: &PvOpsHeld, pv: &str) -> anyhow::Result<()> {
        self.inner.restart_pv_held(held, pv).await
    }

    async fn destroy_held_pv(&self, held: &PvOpsHeld, pv: &str) -> anyhow::Result<()> {
        self.inner.destroy_pv_held(held, pv).await
    }

    async fn update_held_archive_fields(
        &self,
        held: &PvOpsHeld,
        pv: &str,
        fields: &[String],
    ) -> anyhow::Result<()> {
        self.inner
            .update_archive_fields_held(held, pv, fields)
            .await
    }
}
