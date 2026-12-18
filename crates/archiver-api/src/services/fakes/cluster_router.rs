use std::collections::HashMap;

use async_trait::async_trait;
use axum::body::Bytes;
use axum::response::Response;

use crate::services::traits::{
    ApplianceIdentityDto, ClusterRouter, PeerDto, PeerLookupDto, RemoteStatusOutcomeDto,
    ResolvedPeerDto,
};

pub struct FakeClusterRouter {
    identity: ApplianceIdentityDto,
    peers: Vec<PeerDto>,
    peer_pvs: HashMap<String, ResolvedPeerDto>,
    /// The body every retrieval proxied to a peer answers with; an empty
    /// JSON list when unset.
    retrieval_answer: Option<Bytes>,
    /// Each retrieval proxied, as `<peer url>/<path>?<query>`.
    retrievals: std::sync::Mutex<Vec<String>>,
    /// Whether a peer did not answer for a PV routed to none.
    silent: bool,
}

impl FakeClusterRouter {
    pub fn new(identity: ApplianceIdentityDto, peers: Vec<PeerDto>) -> Self {
        Self {
            identity,
            peers,
            peer_pvs: HashMap::new(),
            retrieval_answer: None,
            retrievals: std::sync::Mutex::new(Vec::new()),
            silent: false,
        }
    }

    pub fn with_silent_peer(mut self) -> Self {
        self.silent = true;
        self
    }

    pub fn with_pv_routing(mut self, pv: &str, resolved: ResolvedPeerDto) -> Self {
        self.peer_pvs.insert(pv.to_string(), resolved);
        self
    }

    pub fn with_retrieval_answer(mut self, body: impl Into<Bytes>) -> Self {
        self.retrieval_answer = Some(body.into());
        self
    }

    pub fn retrievals(&self) -> Vec<String> {
        self.retrievals.lock().unwrap().clone()
    }

    /// The peer that answers for `pv`, as a peer's getPVStatus finds it:
    /// a PV of the whole name, or the PV a field name is of.
    fn owner_of(&self, pv: &str) -> Option<ResolvedPeerDto> {
        self.peer_pvs
            .get(pv)
            .or_else(|| {
                archiver_core::registry::strip_field_suffix(pv).and_then(|b| self.peer_pvs.get(b))
            })
            .cloned()
    }
}

#[async_trait]
impl ClusterRouter for FakeClusterRouter {
    async fn resolve_peers(&self, pvs: &[String]) -> Vec<Option<ResolvedPeerDto>> {
        pvs.iter().map(|pv| self.owner_of(pv)).collect()
    }

    async fn locate_peer(&self, pv: &str) -> PeerLookupDto {
        match self.owner_of(pv) {
            Some(peer) => PeerLookupDto::Owner(peer),
            None if self.silent => PeerLookupDto::Unknown,
            None => PeerLookupDto::NotArchived,
        }
    }

    async fn locate_peers(&self, pvs: &[String]) -> Vec<PeerLookupDto> {
        let mut found = Vec::with_capacity(pvs.len());
        for pv in pvs {
            found.push(self.locate_peer(pv).await);
        }
        found
    }

    fn identity_name(&self) -> &str {
        &self.identity.name
    }

    fn identity(&self) -> ApplianceIdentityDto {
        self.identity.clone()
    }

    fn peers(&self) -> Vec<PeerDto> {
        self.peers.clone()
    }

    fn find_peer_by_name(&self, name: &str) -> Option<PeerDto> {
        self.peers.iter().find(|p| p.name == name).cloned()
    }

    async fn proxy_mgmt_get(
        &self,
        _mgmt_url: &str,
        _endpoint: &str,
        _qs: &str,
    ) -> anyhow::Result<Response> {
        Ok(axum::Json(serde_json::json!({"status": "proxied"})).into_response())
    }

    async fn proxy_mgmt_post(
        &self,
        _mgmt_url: &str,
        _endpoint: &str,
        _body: Bytes,
    ) -> anyhow::Result<Response> {
        Ok(axum::Json(serde_json::json!({"status": "proxied"})).into_response())
    }

    async fn proxy_mgmt_post_within(
        &self,
        mgmt_url: &str,
        endpoint: &str,
        body: Bytes,
        _timeout: std::time::Duration,
    ) -> anyhow::Result<Response> {
        self.proxy_mgmt_post(mgmt_url, endpoint, body).await
    }

    async fn aggregate_all_pvs(&self) -> Vec<String> {
        Vec::new()
    }

    async fn aggregate_all_pvs_limited(&self, _limit: Option<i64>) -> Vec<String> {
        Vec::new()
    }

    async fn aggregate_matching_pvs(&self, _pattern: &str) -> Vec<String> {
        Vec::new()
    }

    async fn aggregate_matching_pvs_limited(
        &self,
        _pattern: &str,
        _limit: Option<i64>,
    ) -> Vec<String> {
        Vec::new()
    }

    async fn aggregate_pv_count(&self) -> (u64, u64, u64, usize) {
        (0, 0, 0, 0)
    }

    async fn remote_pv_status(&self, _pv: &str) -> Option<serde_json::Value> {
        None
    }

    async fn remote_pv_status_detailed(&self, _pv: &str) -> RemoteStatusOutcomeDto {
        RemoteStatusOutcomeDto::NotArchived
    }

    async fn remote_pv_statuses_detailed(&self, pvs: &[String]) -> Vec<RemoteStatusOutcomeDto> {
        pvs.iter()
            .map(|_| RemoteStatusOutcomeDto::NotArchived)
            .collect()
    }

    async fn proxy_retrieval(
        &self,
        peer_retrieval_url: &str,
        path: &str,
        query_string: &str,
    ) -> anyhow::Result<Response> {
        self.retrievals
            .lock()
            .unwrap()
            .push(format!("{peer_retrieval_url}/{path}?{query_string}"));
        Ok(match &self.retrieval_answer {
            Some(body) => body.clone().into_response(),
            None => axum::Json(serde_json::json!([])).into_response(),
        })
    }

    async fn proxy_data_at_time(
        &self,
        _peer_retrieval_url: &str,
        _at: Option<&str>,
        _pvs: &[String],
    ) -> anyhow::Result<serde_json::Value> {
        Ok(serde_json::json!({}))
    }
}

use axum::response::IntoResponse;
