use std::collections::HashMap;
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tracing::warn;

use archiver_core::config::{ApplianceIdentity, ClusterConfig, PeerConfig};

use crate::AppState;

/// Cached peer routing entry for a PV.
struct CachedPeer {
    retrieval_url: String,
    mgmt_url: String,
    expires_at: Instant,
}

/// Resolved peer info returned by resolve_peer.
pub struct ResolvedPeer {
    pub retrieval_url: String,
    pub mgmt_url: String,
}

/// Where a PV is archived in the cluster, as [`ClusterClient::locate_pv`]
/// finds it.
pub enum PeerLookup {
    Owner(ResolvedPeer),
    NotArchived,
    /// A peer did not answer and no other peer claimed the PV.
    Unknown,
}

impl PeerLookup {
    fn owner(self) -> Option<ResolvedPeer> {
        match self {
            Self::Owner(peer) => Some(peer),
            Self::NotArchived | Self::Unknown => None,
        }
    }
}

/// Outcome of a cluster-wide getPVStatus probe. Java parity (c2d9f9e):
/// callers must distinguish "no peer has this PV" from "a peer that might
/// have it is unreachable" so the second case can surface as
/// `Appliance Down` rather than the misleading `Not being archived`.
pub enum RemoteStatusOutcome {
    /// A peer archives the PV or holds a request to: it claims it.
    Found(serde_json::Value),
    /// All peers responded and none of them archive the PV.
    NotArchived,
    /// At least one peer was unreachable and no other peer claimed
    /// the PV — the answer is unknowable from where we sit.
    ApplianceDown,
}

/// Client for cluster-mode operations: PV routing, proxying, and aggregation.
pub struct ClusterClient {
    http_client: reqwest::Client,
    identity: ApplianceIdentity,
    peers: Vec<PeerConfig>,
    pv_cache: DashMap<String, CachedPeer>,
    cache_ttl: Duration,
    /// Fallback cluster API key for inter-peer authentication.
    api_key: Option<String>,
    /// Per-peer outbound credentials: URL → key.
    peer_keys: HashMap<String, String>,
}

impl ClusterClient {
    pub fn new(config: &ClusterConfig) -> Self {
        let http_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.peer_timeout_secs))
            .build()
            .expect("reqwest Client::builder with timeout should never fail");
        let mut peer_keys = HashMap::new();
        for p in &config.peers {
            if let Some(ref key) = p.api_key {
                peer_keys.insert(p.mgmt_url.clone(), key.clone());
                peer_keys.insert(p.retrieval_url.clone(), key.clone());
            }
        }
        Self {
            http_client,
            identity: config.identity.clone(),
            peers: config.peers.clone(),
            pv_cache: DashMap::new(),
            cache_ttl: Duration::from_secs(config.cache_ttl_secs),
            api_key: config.api_key.clone(),
            peer_keys,
        }
    }

    pub fn identity(&self) -> &ApplianceIdentity {
        &self.identity
    }

    /// Apply the appropriate outbound credential. Uses the per-peer key if one
    /// is configured for `peer_url`, otherwise falls back to the cluster-level key.
    fn apply_auth(
        &self,
        builder: reqwest::RequestBuilder,
        peer_url: &str,
    ) -> reqwest::RequestBuilder {
        let key = self.peer_keys.get(peer_url).or(self.api_key.as_ref());
        if let Some(key) = key {
            builder.header(reqwest::header::AUTHORIZATION, format!("Bearer {key}"))
        } else {
            builder
        }
    }

    /// Build an authenticated peer GET request — adds `X-Archiver-Proxied`
    /// to break loops and the cluster bearer credential. Every peer-side
    /// aggregation should go through this helper; raw `client.get(url)`
    /// silently 401s in any cluster that sets `cluster.api_key`.
    fn peer_get(&self, peer_url: &str, url: &str) -> reqwest::RequestBuilder {
        let req = self
            .http_client
            .get(url)
            .header("X-Archiver-Proxied", "true");
        self.apply_auth(req, peer_url)
    }

    /// Remove all expired entries from the PV routing cache.
    pub fn cleanup_cache(&self) {
        let now = Instant::now();
        self.pv_cache.retain(|_, entry| entry.expires_at > now);
    }

    pub fn peers(&self) -> &[PeerConfig] {
        &self.peers
    }

    /// Find a peer by appliance name.
    pub fn find_peer_by_name(&self, name: &str) -> Option<&PeerConfig> {
        self.peers.iter().find(|p| p.name == name)
    }

    /// Resolve which peer archives the given PV.
    /// Returns the peer's retrieval and mgmt URLs, or None if no peer archives it.
    pub async fn resolve_peer(&self, pv: &str) -> Option<ResolvedPeer> {
        self.locate_pv(pv).await.owner()
    }

    /// [`Self::resolve_peer`] for each of `pvs`, in their order.
    pub async fn resolve_peers(&self, pvs: &[String]) -> Vec<Option<ResolvedPeer>> {
        let found = self.locate_pvs(pvs).await;
        found.into_iter().map(PeerLookup::owner).collect()
    }

    /// [`Self::locate_pv`] for each of `pvs`, in their order, asked
    /// afresh: an owner a batch was sent to cannot disown one of its PVs
    /// for it to be located again.
    pub async fn locate_pvs(&self, pvs: &[String]) -> Vec<PeerLookup> {
        let mut probes = self.probe_peers_many(pvs).await.into_iter();
        pvs.iter()
            .map(|pv| self.lookup_of(pv, probes.next().unwrap_or_default()))
            .collect()
    }

    /// Forget the owner cached for `pv`, which answered that it does not
    /// hold it.
    pub fn forget_owner(&self, pv: &str) {
        self.pv_cache.remove(pv);
    }

    /// Which peer archives `pv`, with "no peer does" kept apart from "a
    /// peer that might did not answer".
    pub async fn locate_pv(&self, pv: &str) -> PeerLookup {
        if let Some(peer) = self.cached_owner(pv) {
            return PeerLookup::Owner(peer);
        }
        let probe = self.probe_peers(pv).await;
        self.lookup_of(pv, probe)
    }

    fn cached_owner(&self, pv: &str) -> Option<ResolvedPeer> {
        if let Some(entry) = self.pv_cache.get(pv) {
            if entry.expires_at > Instant::now() {
                return Some(ResolvedPeer {
                    retrieval_url: entry.retrieval_url.clone(),
                    mgmt_url: entry.mgmt_url.clone(),
                });
            }
            drop(entry);
            self.pv_cache.remove(pv);
        }
        None
    }

    /// The owner of `pv` that `probe` names, cached.
    fn lookup_of(&self, pv: &str, probe: PeerProbe) -> PeerLookup {
        match probe.archived {
            Some((peer, _)) => {
                let peer = &self.peers[peer];
                self.pv_cache.insert(
                    pv.to_string(),
                    CachedPeer {
                        retrieval_url: peer.retrieval_url.clone(),
                        mgmt_url: peer.mgmt_url.clone(),
                        expires_at: Instant::now() + self.cache_ttl,
                    },
                );
                PeerLookup::Owner(ResolvedPeer {
                    retrieval_url: peer.retrieval_url.clone(),
                    mgmt_url: peer.mgmt_url.clone(),
                })
            }
            None if probe.unreachable => PeerLookup::Unknown,
            None => PeerLookup::NotArchived,
        }
    }

    /// Proxy a retrieval request to a remote peer, streaming the response back.
    pub async fn proxy_retrieval(
        &self,
        peer_retrieval_url: &str,
        path: &str,
        query_string: &str,
    ) -> anyhow::Result<Response> {
        let url = if query_string.is_empty() {
            format!("{peer_retrieval_url}/{path}")
        } else {
            format!("{peer_retrieval_url}/{path}?{query_string}")
        };

        let req = self
            .http_client
            .get(&url)
            .header("X-Archiver-Proxied", "true");
        let resp = self.apply_auth(req, peer_retrieval_url).send().await?;

        let status = axum::http::StatusCode::from_u16(resp.status().as_u16())
            .unwrap_or(StatusCode::BAD_GATEWAY);

        let mut builder = axum::http::Response::builder().status(status);

        // Forward content-type header.
        if let Some(ct) = resp.headers().get(reqwest::header::CONTENT_TYPE)
            && let Ok(ct_str) = ct.to_str()
        {
            builder = builder.header(axum::http::header::CONTENT_TYPE, ct_str);
        }

        // Stream the body.
        let stream = resp.bytes_stream();
        let body = axum::body::Body::from_stream(stream);
        Ok(builder
            .body(body)
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
            .into_response())
    }

    /// Proxy a management GET request to a remote peer.
    pub async fn proxy_mgmt_get(
        &self,
        peer_mgmt_url: &str,
        endpoint: &str,
        query_string: &str,
    ) -> anyhow::Result<Response> {
        let url = if query_string.is_empty() {
            format!("{peer_mgmt_url}/{endpoint}")
        } else {
            format!("{peer_mgmt_url}/{endpoint}?{query_string}")
        };

        let req = self
            .http_client
            .get(&url)
            .header("X-Archiver-Proxied", "true");
        let resp = self.apply_auth(req, peer_mgmt_url).send().await?;

        let status = axum::http::StatusCode::from_u16(resp.status().as_u16())
            .unwrap_or(StatusCode::BAD_GATEWAY);

        let mut builder = axum::http::Response::builder().status(status);
        if let Some(ct) = resp.headers().get(reqwest::header::CONTENT_TYPE)
            && let Ok(ct_str) = ct.to_str()
        {
            builder = builder.header(axum::http::header::CONTENT_TYPE, ct_str);
        }

        let stream = resp.bytes_stream();
        let body = axum::body::Body::from_stream(stream);
        Ok(builder
            .body(body)
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
            .into_response())
    }

    /// Proxy a management POST request to a remote peer.
    pub async fn proxy_mgmt_post(
        &self,
        peer_mgmt_url: &str,
        endpoint: &str,
        body: axum::body::Bytes,
    ) -> anyhow::Result<Response> {
        self.post_mgmt(peer_mgmt_url, endpoint, body, None).await
    }

    /// [`Self::proxy_mgmt_post`] waiting at most `timeout`, in place of
    /// the peer timeout, for the whole answer.
    pub async fn proxy_mgmt_post_within(
        &self,
        peer_mgmt_url: &str,
        endpoint: &str,
        body: axum::body::Bytes,
        timeout: Duration,
    ) -> anyhow::Result<Response> {
        self.post_mgmt(peer_mgmt_url, endpoint, body, Some(timeout))
            .await
    }

    async fn post_mgmt(
        &self,
        peer_mgmt_url: &str,
        endpoint: &str,
        body: axum::body::Bytes,
        timeout: Option<Duration>,
    ) -> anyhow::Result<Response> {
        let url = format!("{peer_mgmt_url}/{endpoint}");

        let mut req = self
            .http_client
            .post(&url)
            .header("X-Archiver-Proxied", "true")
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
        if let Some(timeout) = timeout {
            req = req.timeout(timeout);
        }
        let resp = self.apply_auth(req, peer_mgmt_url).send().await?;

        let status = axum::http::StatusCode::from_u16(resp.status().as_u16())
            .unwrap_or(StatusCode::BAD_GATEWAY);

        let mut builder = axum::http::Response::builder().status(status);
        if let Some(ct) = resp.headers().get(reqwest::header::CONTENT_TYPE)
            && let Ok(ct_str) = ct.to_str()
        {
            builder = builder.header(axum::http::header::CONTENT_TYPE, ct_str);
        }

        let stream = resp.bytes_stream();
        let body = axum::body::Body::from_stream(stream);
        Ok(builder
            .body(body)
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
            .into_response())
    }

    /// Aggregate PV count from all peers.
    /// Returns (total, active, paused, failed_peer_count).
    pub async fn aggregate_pv_count(&self) -> (u64, u64, u64, usize) {
        let futures: Vec<_> = self
            .peers
            .iter()
            .map(|peer| {
                let url = format!("{}/getPVCount", peer.mgmt_url);
                let req = self.peer_get(&peer.mgmt_url, &url);
                async move {
                    match req.send().await {
                        Ok(resp) => {
                            let body: serde_json::Value = resp.json().await.unwrap_or_default();
                            let total = body.get("total").and_then(|v| v.as_u64()).unwrap_or(0);
                            let active = body.get("active").and_then(|v| v.as_u64()).unwrap_or(0);
                            let paused = body.get("paused").and_then(|v| v.as_u64()).unwrap_or(0);
                            Ok((total, active, paused))
                        }
                        Err(e) => {
                            warn!(peer = url, "Failed to get PV count from peer: {e}");
                            Err(())
                        }
                    }
                }
            })
            .collect();

        let results = futures::future::join_all(futures).await;
        let mut total = 0u64;
        let mut active = 0u64;
        let mut paused = 0u64;
        let mut failed = 0usize;
        for result in results {
            match result {
                Ok((t, a, p)) => {
                    total += t;
                    active += a;
                    paused += p;
                }
                Err(()) => failed += 1,
            }
        }
        (total, active, paused, failed)
    }

    /// Aggregate all PV names from all peers + dedup + sort.
    pub async fn aggregate_all_pvs(&self) -> Vec<String> {
        let futures: Vec<_> = self
            .peers
            .iter()
            .map(|peer| {
                let url = format!("{}/getAllPVs", peer.mgmt_url);
                let req = self.peer_get(&peer.mgmt_url, &url);
                async move {
                    match req.send().await {
                        Ok(resp) => resp.json::<Vec<String>>().await.unwrap_or_default(),
                        Err(e) => {
                            warn!(peer = url, "Failed to get all PVs from peer: {e}");
                            Vec::new()
                        }
                    }
                }
            })
            .collect();

        let results = futures::future::join_all(futures).await;
        let mut all: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for pvs in results {
            all.extend(pvs);
        }
        all.into_iter().collect()
    }

    /// Aggregate matching PVs from all peers.
    /// Java parity (26124b6): forward a multi-PV `getDataAtTime` request
    /// to a single peer's retrieval URL and return its JSON response.
    /// `at` is the ISO8601 timestamp the caller already parsed; passing
    /// it back as a string keeps this helper independent of the time
    /// representation used by handlers.
    pub async fn proxy_data_at_time(
        &self,
        peer_retrieval_url: &str,
        at: Option<&str>,
        pvs: &[String],
    ) -> Result<serde_json::Value, anyhow::Error> {
        // `peer_retrieval_url` is the configured base (e.g.
        // `http://host:17665/retrieval`); the relative path here is
        // just `data/getDataAtTime` to match the convention used by
        // `proxy_retrieval`. Prepending another `/retrieval` would
        // produce `/retrieval/retrieval/...` and silently 404.
        let mut url = format!(
            "{}/data/getDataAtTime",
            peer_retrieval_url.trim_end_matches('/')
        );
        if let Some(t) = at {
            url.push_str("?at=");
            url.push_str(&urlencoding::encode(t));
        }
        let req = self
            .http_client
            .post(&url)
            .header("X-Archiver-Proxied", "1")
            .json(pvs);
        let req = self.apply_auth(req, peer_retrieval_url);
        let resp = req.send().await?;
        if !resp.status().is_success() {
            anyhow::bail!("peer returned {}", resp.status());
        }
        // 64 MB cap on the peer body — accumulate via the byte stream
        // rather than `resp.bytes()` so a buggy / malicious peer
        // streaming gigabytes is rejected DURING transfer instead of
        // first being fully buffered into memory and then size-checked
        // post-hoc. Typical 1000-PV reply is ~1 MB; 64× headroom
        // covers worst-case waveform-heavy payloads.
        const PEER_BODY_MAX: usize = 64 * 1024 * 1024;
        let bytes = read_capped_body(resp, PEER_BODY_MAX).await?;
        let body: serde_json::Value = serde_json::from_slice(&bytes)?;
        Ok(body)
    }

    pub async fn aggregate_matching_pvs(&self, pattern: &str) -> Vec<String> {
        self.aggregate_matching_pvs_limited(pattern, None).await
    }

    /// `aggregate_all_pvs` with optional `&limit=` forwarding to peers
    /// (Java parity 9b78b21). `None` keeps peer defaults; positive caps;
    /// `Some(-1)` is explicit unlimited.
    pub async fn aggregate_all_pvs_limited(&self, limit: Option<i64>) -> Vec<String> {
        let futures: Vec<_> = self
            .peers
            .iter()
            .map(|peer| {
                let mut url = format!("{}/getAllPVs", peer.mgmt_url);
                if let Some(n) = limit {
                    url.push_str(&format!("?limit={n}"));
                }
                let req = self.peer_get(&peer.mgmt_url, &url);
                async move {
                    match req.send().await {
                        Ok(resp) => resp.json::<Vec<String>>().await.unwrap_or_default(),
                        Err(e) => {
                            warn!(peer = url, "Failed to get all PVs from peer: {e}");
                            Vec::new()
                        }
                    }
                }
            })
            .collect();
        let results = futures::future::join_all(futures).await;
        let mut all = std::collections::BTreeSet::new();
        for pvs in results {
            all.extend(pvs);
        }
        all.into_iter().collect()
    }

    /// Java parity (9b78b21): forward `&limit=` to peers so a clustered
    /// `?limit=N` query doesn't pull `peer_default × num_peers` names off
    /// the wire only to truncate locally. `None` = preserve peer default;
    /// `Some(n)` (positive) = cap; `Some(-1)` = explicit unlimited.
    pub async fn aggregate_matching_pvs_limited(
        &self,
        pattern: &str,
        limit: Option<i64>,
    ) -> Vec<String> {
        let futures: Vec<_> = self
            .peers
            .iter()
            .map(|peer| {
                let mut url = format!(
                    "{}/getMatchingPVs?pv={}",
                    peer.mgmt_url,
                    urlencoding::encode(pattern)
                );
                if let Some(n) = limit {
                    url.push_str(&format!("&limit={n}"));
                }
                let req = self.peer_get(&peer.mgmt_url, &url);
                async move {
                    match req.send().await {
                        Ok(resp) => resp.json::<Vec<String>>().await.unwrap_or_default(),
                        Err(e) => {
                            warn!(peer = url, "Failed to get matching PVs from peer: {e}");
                            Vec::new()
                        }
                    }
                }
            })
            .collect();

        let results = futures::future::join_all(futures).await;
        let mut all: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for pvs in results {
            all.extend(pvs);
        }
        all.into_iter().collect()
    }

    /// Query PV status from a remote peer.
    pub async fn remote_pv_status(&self, pv: &str) -> Option<serde_json::Value> {
        match self.remote_pv_status_detailed(pv).await {
            RemoteStatusOutcome::Found(v) => Some(v),
            RemoteStatusOutcome::NotArchived | RemoteStatusOutcome::ApplianceDown => None,
        }
    }

    /// Like [`remote_pv_status`] but distinguishes a definitive cluster-wide
    /// negative ("no peer is archiving this PV") from the case where at
    /// least one peer was unreachable. Java parity (c2d9f9e).
    pub async fn remote_pv_status_detailed(&self, pv: &str) -> RemoteStatusOutcome {
        self.probe_peers(pv).await.outcome()
    }

    /// [`Self::remote_pv_status_detailed`] for each of `pvs`, in their
    /// order.
    pub async fn remote_pv_statuses_detailed(&self, pvs: &[String]) -> Vec<RemoteStatusOutcome> {
        let probes = self.probe_peers_many(pvs).await;
        probes.into_iter().map(PeerProbe::outcome).collect()
    }

    /// Ask every peer's getPVStatus about `pv`; a peer that fails leaves
    /// the answer unknown.
    async fn probe_peers(&self, pv: &str) -> PeerProbe {
        use futures::stream::{FuturesUnordered, StreamExt};

        let mut probes: FuturesUnordered<_> = self
            .peers
            .iter()
            .enumerate()
            .map(|(i, peer)| {
                let url = format!(
                    "{}/getPVStatus?pv={}",
                    peer.mgmt_url,
                    urlencoding::encode(pv)
                );
                let req = self.peer_get(&peer.mgmt_url, &url);
                async move {
                    let Ok(resp) = req.send().await else {
                        return PeerAnswer::Unreachable;
                    };
                    if !resp.status().is_success() {
                        return PeerAnswer::Unreachable;
                    }
                    let Ok(body) = resp.json::<serde_json::Value>().await else {
                        return PeerAnswer::Unreachable;
                    };
                    PeerAnswer::of(i, body)
                }
            })
            .collect();

        // The first peer that archives the PV answers; a dead peer must
        // not hold up a carrier that already replied.
        let mut probe = PeerProbe::default();
        while let Some(answer) = probes.next().await {
            probe.add(answer);
            if probe.archived.is_some() {
                break;
            }
        }
        probe
    }

    /// [`Self::probe_peers`] for each of `pvs`, in their order, asking
    /// each peer once for all of them: a batch must not make a request of
    /// a peer per PV, for the peer's rate limit to refuse the rest.
    async fn probe_peers_many(&self, pvs: &[String]) -> Vec<PeerProbe> {
        use futures::stream::{FuturesUnordered, StreamExt};

        let mut probes: Vec<PeerProbe> = pvs.iter().map(|_| PeerProbe::default()).collect();
        if pvs.is_empty() {
            return probes;
        }
        let body = serde_json::to_vec(pvs).unwrap_or_default();
        let mut answers: FuturesUnordered<_> = self
            .peers
            .iter()
            .enumerate()
            .map(|(i, peer)| {
                let req = self
                    .http_client
                    .post(format!("{}/getPVStatus", peer.mgmt_url))
                    .header("X-Archiver-Proxied", "true")
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(body.clone());
                let req = self.apply_auth(req, &peer.mgmt_url);
                async move { (i, peer_statuses(req).await) }
            })
            .collect();

        while let Some((i, statuses)) = answers.next().await {
            for (pv, probe) in pvs.iter().zip(&mut probes) {
                let name = archiver_core::registry::normalize_pv_name(pv);
                probe.add(match statuses.as_ref().and_then(|s| s.get(name)) {
                    Some(body) => PeerAnswer::of(i, body.clone()),
                    None => PeerAnswer::Unreachable,
                });
            }
            if probes.iter().all(|p| p.archived.is_some()) {
                break;
            }
        }
        probes
    }
}

/// A peer's getPVStatus answer for a list of PVs, keyed by the name it
/// gives each; None when it gives no such answer.
async fn peer_statuses(req: reqwest::RequestBuilder) -> Option<HashMap<String, serde_json::Value>> {
    let resp = req.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let entries: Vec<serde_json::Value> = resp.json().await.ok()?;
    Some(
        entries
            .into_iter()
            .filter_map(|e| Some((e.get("pvName")?.as_str()?.to_string(), e)))
            .collect(),
    )
}

enum PeerAnswer {
    Archived(usize, serde_json::Value),
    Requested(serde_json::Value),
    NotArchived,
    Unreachable,
}

impl PeerAnswer {
    /// What peer `peer`'s getPVStatus entry `body` says. "Initial sampling"
    /// is a request the peer holds: it claims the PV but holds no data
    /// yet. Any other status but "Not being archived" names the owner,
    /// paused or not; an entry without a status leaves the answer unknown.
    fn of(peer: usize, body: serde_json::Value) -> Self {
        match body.get("status").and_then(|s| s.as_str()) {
            Some("Not being archived") => Self::NotArchived,
            Some("Initial sampling") => Self::Requested(body),
            Some(_) => Self::Archived(peer, body),
            None => Self::Unreachable,
        }
    }
}

#[derive(Default)]
struct PeerProbe {
    archived: Option<(usize, serde_json::Value)>,
    requested: Option<serde_json::Value>,
    unreachable: bool,
}

impl PeerProbe {
    /// Take in one peer's answer; the first peer that archives the PV
    /// names its owner.
    fn add(&mut self, answer: PeerAnswer) {
        match answer {
            PeerAnswer::Archived(i, body) => {
                self.archived.get_or_insert((i, body));
            }
            PeerAnswer::Requested(body) => self.requested = Some(body),
            PeerAnswer::NotArchived => {}
            PeerAnswer::Unreachable => self.unreachable = true,
        }
    }

    fn outcome(self) -> RemoteStatusOutcome {
        match (self.archived, self.requested) {
            (Some((_, status)), _) | (None, Some(status)) => RemoteStatusOutcome::Found(status),
            (None, None) if self.unreachable => RemoteStatusOutcome::ApplianceDown,
            (None, None) => RemoteStatusOutcome::NotArchived,
        }
    }
}

/// Stream `resp`'s body and bail when accumulated bytes exceed `cap`.
/// Unlike `resp.bytes()`, this never fully buffers a body that would
/// blow past the cap — the chunk loop drops accumulated bytes and
/// returns an error on the chunk that crosses the threshold.
async fn read_capped_body(resp: reqwest::Response, cap: usize) -> anyhow::Result<Vec<u8>> {
    use futures::StreamExt;
    let mut acc = Vec::with_capacity(8 * 1024);
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if acc.len() + chunk.len() > cap {
            anyhow::bail!("peer response exceeded {cap} byte cap");
        }
        acc.extend_from_slice(&chunk);
    }
    Ok(acc)
}

// --- BPL Cluster Endpoints ---

pub fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/mgmt/bpl/getAppliancesInCluster",
            get(get_appliances_in_cluster),
        )
        .route("/mgmt/bpl/getApplianceInfo", get(get_appliance_info))
}

#[derive(Serialize)]
struct ApplianceInfoResponse {
    identity: String,
    #[serde(rename = "mgmtURL")]
    mgmt_url: String,
    #[serde(rename = "retrievalURL")]
    retrieval_url: String,
    #[serde(rename = "engineURL")]
    engine_url: String,
    #[serde(rename = "etlURL")]
    etl_url: String,
}

async fn get_appliances_in_cluster(State(state): State<AppState>) -> Response {
    let Some(ref cluster) = state.cluster else {
        return axum::Json(Vec::<ApplianceInfoResponse>::new()).into_response();
    };

    let id = cluster.identity();
    let mut appliances = vec![ApplianceInfoResponse {
        identity: id.name,
        mgmt_url: id.mgmt_url,
        retrieval_url: id.retrieval_url,
        engine_url: id.engine_url,
        etl_url: id.etl_url,
    }];

    for peer in cluster.peers() {
        appliances.push(ApplianceInfoResponse {
            identity: peer.name,
            mgmt_url: peer.mgmt_url,
            retrieval_url: peer.retrieval_url,
            engine_url: String::new(),
            etl_url: String::new(),
        });
    }

    axum::Json(appliances).into_response()
}

#[derive(Deserialize)]
struct ApplianceInfoParams {
    #[serde(default)]
    id: Option<String>,
}

async fn get_appliance_info(
    State(state): State<AppState>,
    Query(params): Query<ApplianceInfoParams>,
) -> Response {
    let Some(ref cluster) = state.cluster else {
        return (StatusCode::NOT_FOUND, "Cluster not configured").into_response();
    };

    let id = cluster.identity();
    let target_name = params.id.unwrap_or_else(|| id.name.clone());

    if target_name == id.name {
        let resp = ApplianceInfoResponse {
            identity: id.name,
            mgmt_url: id.mgmt_url,
            retrieval_url: id.retrieval_url,
            engine_url: id.engine_url,
            etl_url: id.etl_url,
        };
        return axum::Json(resp).into_response();
    }

    for peer in cluster.peers() {
        if peer.name == target_name {
            let resp = ApplianceInfoResponse {
                identity: peer.name,
                mgmt_url: peer.mgmt_url,
                retrieval_url: peer.retrieval_url,
                engine_url: String::new(),
                etl_url: String::new(),
            };
            return axum::Json(resp).into_response();
        }
    }

    (StatusCode::NOT_FOUND, "Appliance not found").into_response()
}

/// The answer to a request a peer sent on for a name this appliance does
/// not hold. A peer sends one on only to the appliance its lookup names,
/// so this one's lookup is stale.
pub(crate) fn not_held(message: String) -> Response {
    (StatusCode::MISDIRECTED_REQUEST, message).into_response()
}

/// An owner's answer to a request sent on: `Disowns` when it says it does
/// not hold the PV.
pub(crate) enum OwnerAnswer<T> {
    Holds(T),
    Disowns(T),
}

impl<T> OwnerAnswer<T> {
    /// `answer`, from an owner that answered `status`.
    pub(crate) fn by(status: StatusCode, answer: T) -> Self {
        match status {
            StatusCode::MISDIRECTED_REQUEST => Self::Disowns(answer),
            _ => Self::Holds(answer),
        }
    }
}

impl OwnerAnswer<Response> {
    pub(crate) fn of(resp: Response) -> Self {
        Self::by(resp.status(), resp)
    }
}

/// How the cluster answers a name this appliance does not.
pub(crate) enum Elsewhere<T> {
    Answered(T),
    NotArchived,
    /// A peer that might archive it did not answer.
    Silent,
}

/// `pv` asked of the appliance archiving it with `ask`. An owner that
/// disowns it was a cached one the PV has since left: it is forgotten and
/// the PV located once more, and the next owner's answer stands.
pub(crate) async fn ask_owner<T, F>(
    cluster: &dyn crate::services::traits::ClusterRouter,
    pv: &str,
    mut ask: impl FnMut(crate::services::traits::ResolvedPeerDto) -> F,
) -> Elsewhere<T>
where
    F: std::future::Future<Output = OwnerAnswer<T>>,
{
    use crate::services::traits::PeerLookupDto;
    let mut relocated = false;
    loop {
        let owner = match cluster.locate_peer(pv).await {
            PeerLookupDto::Owner(owner) => owner,
            PeerLookupDto::NotArchived => return Elsewhere::NotArchived,
            PeerLookupDto::Unknown => return Elsewhere::Silent,
        };
        match ask(owner).await {
            OwnerAnswer::Holds(answer) => return Elsewhere::Answered(answer),
            OwnerAnswer::Disowns(answer) if relocated => return Elsewhere::Answered(answer),
            OwnerAnswer::Disowns(_) => {
                cluster.forget_owner(pv);
                relocated = true;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use archiver_core::config::{ApplianceIdentity, ClusterConfig, PeerConfig};

    fn test_config() -> ClusterConfig {
        ClusterConfig {
            identity: ApplianceIdentity {
                name: "app0".to_string(),
                mgmt_url: "http://app0:17665/mgmt/bpl".to_string(),
                retrieval_url: "http://app0:17665/retrieval".to_string(),
                engine_url: "http://app0:17665".to_string(),
                etl_url: "http://app0:17665".to_string(),
            },
            cache_ttl_secs: 10,
            peer_timeout_secs: 5,
            peers: vec![PeerConfig {
                name: "app1".to_string(),
                mgmt_url: "http://app1:17665/mgmt/bpl".to_string(),
                retrieval_url: "http://app1:17665/retrieval".to_string(),
                api_key: None,
            }],
            api_key: None,
            reassign_appliance_enabled: false,
        }
    }

    #[test]
    fn cache_insert_and_lookup() {
        let client = ClusterClient::new(&test_config());

        // Insert a cached peer.
        client.pv_cache.insert(
            "TEST:PV".to_string(),
            CachedPeer {
                retrieval_url: "http://app1:17665/retrieval".to_string(),
                mgmt_url: "http://app1:17665/mgmt/bpl".to_string(),
                expires_at: Instant::now() + Duration::from_secs(60),
            },
        );

        // Should find it.
        let entry = client.pv_cache.get("TEST:PV").unwrap();
        assert_eq!(entry.retrieval_url, "http://app1:17665/retrieval");
        assert_eq!(entry.mgmt_url, "http://app1:17665/mgmt/bpl");
    }

    #[test]
    fn cache_expiry() {
        let client = ClusterClient::new(&test_config());

        // Insert an already-expired entry.
        client.pv_cache.insert(
            "TEST:EXPIRED".to_string(),
            CachedPeer {
                retrieval_url: "http://app1:17665/retrieval".to_string(),
                mgmt_url: "http://app1:17665/mgmt/bpl".to_string(),
                expires_at: Instant::now() - Duration::from_secs(1),
            },
        );

        // Direct cache check — it's there but expired.
        let entry = client.pv_cache.get("TEST:EXPIRED").unwrap();
        assert!(entry.expires_at < Instant::now());
    }

    #[test]
    fn get_appliances_returns_self_and_peers() {
        let config = test_config();
        let client = ClusterClient::new(&config);

        assert_eq!(client.identity().name, "app0");
        assert_eq!(client.peers().len(), 1);
        assert_eq!(client.peers()[0].name, "app1");
    }
}
