use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use async_trait::async_trait;

use archiver_core::registry::{Archived, RequestedProtocol, RequestedSampling};
use archiver_engine::channel_manager::PvOpsHeld;

use crate::services::traits::{ArchiverCommand, ArchiverQuery, ConnectionInfoDto, PvCountersDto};

struct FakeState {
    archived: HashSet<String>,
    requests: HashMap<String, (RequestedSampling, RequestedProtocol)>,
    paused: HashSet<String>,
    stopped: HashSet<String>,
    counters: HashMap<String, PvCountersDto>,
    /// PVs that do not connect: a request for one is kept.
    unconnected: HashSet<String>,
    kept: HashSet<String>,
}

pub struct FakeArchiverControl {
    state: Mutex<FakeState>,
}

impl FakeArchiverControl {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(FakeState {
                archived: HashSet::new(),
                requests: HashMap::new(),
                paused: HashSet::new(),
                stopped: HashSet::new(),
                counters: HashMap::new(),
                unconnected: HashSet::new(),
                kept: HashSet::new(),
            }),
        }
    }

    /// Report `counters` for `pv` as an archived PV's.
    pub fn set_counters(&self, pv: &str, counters: PvCountersDto) {
        let mut state = self.state.lock().unwrap();
        state.archived.insert(pv.to_string());
        state.counters.insert(pv.to_string(), counters);
    }

    /// Make `pv` one that does not connect.
    pub fn set_unconnected(&self, pv: &str) {
        self.state
            .lock()
            .unwrap()
            .unconnected
            .insert(pv.to_string());
    }

    /// Whether a request for `pv` is kept.
    pub fn is_kept(&self, pv: &str) -> bool {
        self.state.lock().unwrap().kept.contains(pv)
    }

    /// The sampling and protocol of the last `archive_pv` call for `pv`.
    pub fn archive_request(&self, pv: &str) -> Option<(RequestedSampling, RequestedProtocol)> {
        self.state.lock().unwrap().requests.get(pv).cloned()
    }
}

impl Default for FakeArchiverControl {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl ArchiverQuery for FakeArchiverControl {
    fn get_connection_info(&self, pv: &str) -> Option<ConnectionInfoDto> {
        let state = self.state.lock().unwrap();
        if state.archived.contains(pv) {
            Some(ConnectionInfoDto {
                connected_since: Some(std::time::SystemTime::now()),
                last_event_time: None,
                is_connected: !state.paused.contains(pv),
                connection_state: Some(if state.paused.contains(pv) {
                    "Disconnected"
                } else {
                    "Connected"
                }),
            })
        } else {
            None
        }
    }

    fn get_never_connected_pvs(&self) -> Vec<String> {
        Vec::new()
    }

    fn archive_requested(&self, pv: &str) -> bool {
        self.state.lock().unwrap().kept.contains(pv)
    }

    fn get_currently_disconnected_pvs(&self) -> Vec<String> {
        let state = self.state.lock().unwrap();
        state.paused.iter().cloned().collect()
    }

    async fn live_value(
        &self,
        pv: &str,
        _timeout_secs: u64,
    ) -> Option<Result<serde_json::Value, String>> {
        let state = self.state.lock().unwrap();
        if state.archived.contains(pv) {
            Some(Ok(serde_json::Value::Null))
        } else {
            None
        }
    }

    fn extras_snapshot(&self, _pv: &str) -> std::collections::HashMap<String, String> {
        std::collections::HashMap::new()
    }

    fn all_pv_counters(&self) -> Vec<(String, PvCountersDto)> {
        let state = self.state.lock().unwrap();
        state
            .archived
            .iter()
            .filter(|pv| !state.paused.contains(*pv))
            .map(|pv| {
                let counters = state.counters.get(pv).cloned().unwrap_or_default();
                (pv.clone(), counters)
            })
            .collect()
    }
}

#[async_trait]
impl ArchiverCommand for FakeArchiverControl {
    async fn archive_pv(
        &self,
        pv: &str,
        requested: &RequestedSampling,
        protocol: RequestedProtocol,
    ) -> anyhow::Result<Archived> {
        let mut state = self.state.lock().unwrap();
        if state.kept.contains(pv) || state.archived.contains(pv) {
            return Ok(Archived::AlreadySubmitted);
        }
        state
            .requests
            .insert(pv.to_string(), (requested.clone(), protocol));
        if state.unconnected.contains(pv) {
            state.kept.insert(pv.to_string());
            return Ok(Archived::Kept);
        }
        state.archived.insert(pv.to_string());
        Ok(Archived::Started)
    }

    fn abort_archive_request(&self, pv: &str) -> bool {
        self.state.lock().unwrap().kept.remove(pv)
    }

    async fn pause_pv(&self, pv: &str) -> anyhow::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.paused.insert(pv.to_string());
        Ok(())
    }

    async fn resume_pv(&self, pv: &str) -> anyhow::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.paused.remove(pv);
        Ok(())
    }

    async fn stop_pv(&self, pv: &str) -> anyhow::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.stopped.insert(pv.to_string());
        state.archived.remove(pv);
        Ok(())
    }

    async fn destroy_pv(&self, pv: &str) -> anyhow::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.archived.remove(pv);
        state.paused.remove(pv);
        state.stopped.remove(pv);
        Ok(())
    }

    async fn hold_pvs(&self, _pvs: &[&str]) -> anyhow::Result<PvOpsHeld> {
        Ok(PvOpsHeld::default())
    }

    async fn pause_held_pv(&self, _held: &PvOpsHeld, pv: &str) -> anyhow::Result<()> {
        self.pause_pv(pv).await
    }

    async fn resume_held_pv(&self, _held: &PvOpsHeld, pv: &str) -> anyhow::Result<()> {
        self.resume_pv(pv).await
    }

    async fn restart_held_pv(&self, _held: &PvOpsHeld, pv: &str) -> anyhow::Result<()> {
        self.resume_pv(pv).await
    }

    async fn destroy_held_pv(&self, _held: &PvOpsHeld, pv: &str) -> anyhow::Result<()> {
        self.destroy_pv(pv).await
    }

    async fn update_held_archive_fields(
        &self,
        _held: &PvOpsHeld,
        _pv: &str,
        _fields: &[String],
    ) -> anyhow::Result<()> {
        // No-op for fakes — the command just persists to the registry which
        // is exercised separately. The real engine respawns CA tasks here.
        Ok(())
    }
}
