use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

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
    peer_pvs: Mutex<HashMap<String, ResolvedPeerDto>>,
    /// Where a PV is located once its owner is forgotten.
    moved: Mutex<HashMap<String, ResolvedPeerDto>>,
    /// Retrieval URLs of peers that disown every PV sent them.
    disowning: HashSet<String>,
    /// The body every retrieval proxied to a peer answers with; an empty
    /// JSON list when unset.
    retrieval_answer: Option<Bytes>,
    /// Each retrieval proxied, as `<peer url>/<path>?<query>`.
    retrievals: Mutex<Vec<String>>,
    /// Whether a peer did not answer for a PV routed to none.
    silent: bool,
}

impl FakeClusterRouter {
    pub fn new(identity: ApplianceIdentityDto, peers: Vec<PeerDto>) -> Self {
        Self {
            identity,
            peers,
            peer_pvs: Mutex::new(HashMap::new()),
            moved: Mutex::new(HashMap::new()),
            disowning: HashSet::new(),
            retrieval_answer: None,
            retrievals: Mutex::new(Vec::new()),
            silent: false,
        }
    }

    pub fn with_silent_peer(mut self) -> Self {
        self.silent = true;
        self
    }

    pub fn with_pv_routing(mut self, pv: &str, resolved: ResolvedPeerDto) -> Self {
        self.peer_pvs
            .get_mut()
            .unwrap()
            .insert(pv.to_string(), resolved);
        self
    }

    /// `pv` located on `from`, which disowns it, until its owner is
    /// forgotten, then on `to`.
    pub fn with_moved_pv(mut self, pv: &str, from: ResolvedPeerDto, to: ResolvedPeerDto) -> Self {
        self.disowning.insert(from.retrieval_url.clone());
        self.moved.get_mut().unwrap().insert(pv.to_string(), to);
        self.with_pv_routing(pv, from)
    }

    pub fn with_retrieval_answer(mut self, body: impl Into<Bytes>) -> Self {
        self.retrieval_answer = Some(body.into());
        self
    }

    pub fn retrievals(&self) -> Vec<String> {
        self.retrievals.lock().unwrap().clone()
    }

    /// The peer that answers for `pv`: a name is routed as given, a field
    /// name too.
    fn owner_of(&self, pv: &str) -> Option<ResolvedPeerDto> {
        self.peer_pvs.lock().unwrap().get(pv).cloned()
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

    fn forget_owner(&self, pv: &str) {
        if let Some(to) = self.moved.lock().unwrap().remove(pv) {
            self.peer_pvs.lock().unwrap().insert(pv.to_string(), to);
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
        if self.disowning.contains(peer_retrieval_url) {
            return Ok(crate::cluster::not_held(format!("{path} is not here")));
        }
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
