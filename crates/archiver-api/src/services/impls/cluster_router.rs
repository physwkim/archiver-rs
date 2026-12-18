use std::sync::Arc;

use async_trait::async_trait;

use crate::cluster::{ClusterClient, PeerLookup, RemoteStatusOutcome, ResolvedPeer};
use crate::services::traits::{
    ApplianceIdentityDto, ClusterRouter, PeerDto, PeerLookupDto, RemoteStatusOutcomeDto,
    ResolvedPeerDto,
};

pub struct ClusterClientRouter {
    inner: Arc<ClusterClient>,
}

impl ClusterClientRouter {
    pub fn new(client: Arc<ClusterClient>) -> Self {
        Self { inner: client }
    }
}

#[async_trait]
impl ClusterRouter for ClusterClientRouter {
    async fn resolve_peer(&self, pv: &str) -> Option<ResolvedPeerDto> {
        self.inner.resolve_peer(pv).await.map(resolved_dto)
    }

    async fn resolve_peers(&self, pvs: &[String]) -> Vec<Option<ResolvedPeerDto>> {
        let owners = self.inner.resolve_peers(pvs).await;
        owners.into_iter().map(|r| r.map(resolved_dto)).collect()
    }

    async fn locate_peer(&self, pv: &str) -> PeerLookupDto {
        lookup_dto(self.inner.locate_pv(pv).await)
    }

    async fn locate_peers(&self, pvs: &[String]) -> Vec<PeerLookupDto> {
        let found = self.inner.locate_pvs(pvs).await;
        found.into_iter().map(lookup_dto).collect()
    }

    fn identity_name(&self) -> &str {
        &self.inner.identity().name
    }

    fn identity(&self) -> ApplianceIdentityDto {
        let id = self.inner.identity();
        ApplianceIdentityDto {
            name: id.name.clone(),
            mgmt_url: id.mgmt_url.clone(),
            retrieval_url: id.retrieval_url.clone(),
            engine_url: id.engine_url.clone(),
            etl_url: id.etl_url.clone(),
        }
    }

    fn peers(&self) -> Vec<PeerDto> {
        self.inner
            .peers()
            .iter()
            .map(|p| PeerDto {
                name: p.name.clone(),
                mgmt_url: p.mgmt_url.clone(),
                retrieval_url: p.retrieval_url.clone(),
            })
            .collect()
    }

    fn find_peer_by_name(&self, name: &str) -> Option<PeerDto> {
        self.inner.find_peer_by_name(name).map(|p| PeerDto {
            name: p.name.clone(),
            mgmt_url: p.mgmt_url.clone(),
            retrieval_url: p.retrieval_url.clone(),
        })
    }

    async fn proxy_mgmt_get(
        &self,
        mgmt_url: &str,
        endpoint: &str,
        qs: &str,
    ) -> anyhow::Result<axum::response::Response> {
        self.inner.proxy_mgmt_get(mgmt_url, endpoint, qs).await
    }

    async fn proxy_mgmt_post(
        &self,
        mgmt_url: &str,
        endpoint: &str,
        body: axum::body::Bytes,
    ) -> anyhow::Result<axum::response::Response> {
        self.inner.proxy_mgmt_post(mgmt_url, endpoint, body).await
    }

    async fn proxy_mgmt_post_within(
        &self,
        mgmt_url: &str,
        endpoint: &str,
        body: axum::body::Bytes,
        timeout: std::time::Duration,
    ) -> anyhow::Result<axum::response::Response> {
        self.inner
            .proxy_mgmt_post_within(mgmt_url, endpoint, body, timeout)
            .await
    }

    async fn aggregate_all_pvs(&self) -> Vec<String> {
        self.inner.aggregate_all_pvs().await
    }

    async fn aggregate_all_pvs_limited(&self, limit: Option<i64>) -> Vec<String> {
        self.inner.aggregate_all_pvs_limited(limit).await
    }

    async fn aggregate_matching_pvs(&self, pattern: &str) -> Vec<String> {
        self.inner.aggregate_matching_pvs(pattern).await
    }

    async fn aggregate_matching_pvs_limited(
        &self,
        pattern: &str,
        limit: Option<i64>,
    ) -> Vec<String> {
        self.inner
            .aggregate_matching_pvs_limited(pattern, limit)
            .await
    }

    async fn aggregate_pv_count(&self) -> (u64, u64, u64, usize) {
        self.inner.aggregate_pv_count().await
    }

    async fn remote_pv_status(&self, pv: &str) -> Option<serde_json::Value> {
        self.inner.remote_pv_status(pv).await
    }

    async fn remote_pv_status_detailed(&self, pv: &str) -> RemoteStatusOutcomeDto {
        outcome_dto(self.inner.remote_pv_status_detailed(pv).await)
    }

    async fn remote_pv_statuses_detailed(&self, pvs: &[String]) -> Vec<RemoteStatusOutcomeDto> {
        let outcomes = self.inner.remote_pv_statuses_detailed(pvs).await;
        outcomes.into_iter().map(outcome_dto).collect()
    }

    async fn proxy_retrieval(
        &self,
        peer_retrieval_url: &str,
        path: &str,
        query_string: &str,
    ) -> anyhow::Result<axum::response::Response> {
        self.inner
            .proxy_retrieval(peer_retrieval_url, path, query_string)
            .await
    }

    async fn proxy_data_at_time(
        &self,
        peer_retrieval_url: &str,
        at: Option<&str>,
        pvs: &[String],
    ) -> anyhow::Result<serde_json::Value> {
        self.inner
            .proxy_data_at_time(peer_retrieval_url, at, pvs)
            .await
    }
}

fn resolved_dto(r: ResolvedPeer) -> ResolvedPeerDto {
    ResolvedPeerDto {
        mgmt_url: r.mgmt_url,
        retrieval_url: r.retrieval_url,
    }
}

fn lookup_dto(lookup: PeerLookup) -> PeerLookupDto {
    match lookup {
        PeerLookup::Owner(peer) => PeerLookupDto::Owner(resolved_dto(peer)),
        PeerLookup::NotArchived => PeerLookupDto::NotArchived,
        PeerLookup::Unknown => PeerLookupDto::Unknown,
    }
}

fn outcome_dto(outcome: RemoteStatusOutcome) -> RemoteStatusOutcomeDto {
    match outcome {
        RemoteStatusOutcome::Found(v) => RemoteStatusOutcomeDto::Found(v),
        RemoteStatusOutcome::NotArchived => RemoteStatusOutcomeDto::NotArchived,
        RemoteStatusOutcome::ApplianceDown => RemoteStatusOutcomeDto::ApplianceDown,
    }
}
