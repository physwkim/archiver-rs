use std::time::SystemTime;

use axum::Router;
use axum::extract::{OriginalUri, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde::{Deserialize, Serialize};
use tokio_stream::wrappers::ReceiverStream;

use archiver_core::retrieval::query::{Leading, requested_post_processor};
use archiver_core::retrieval::time::{instant_or, request_window, time_spans};
use archiver_core::storage::traits::{EventStream, PostProcessor};
use archiver_core::types::{ArchiverSample, ArchiverValue, EventStreamDesc, epoch_parts};

use crate::AppState;
use crate::cluster::{Elsewhere, OwnerAnswer, ask_owner};
use crate::errors::ApiError;
use crate::services::traits::{ClusterRouter, PvQueryRepository, ResolvedPeerDto};

/// Maximum number of samples a single retrieval request can return.
const MAX_RETRIEVAL_LIMIT: usize = 1_000_000;

/// The answer of `owner`, the peer archiving `pv`: a 302 to it, as Java
/// sends one, or, for a client that asked for no redirect, its answer.
async fn send_to_owner(
    cluster: &dyn ClusterRouter,
    owner: &ResolvedPeerDto,
    pv: &str,
    path: &str,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
) -> OwnerAnswer<Response> {
    let qs = uri.query().unwrap_or("");

    // Java parity (d1d436d): default to a 302 Found redirect to the
    // owning peer rather than buffer-and-stream proxying. Java's
    // `resp.sendRedirect(url)` emits exactly 302 — we match that wire
    // shape so cross-version cluster behaviour is identical. Clients
    // that explicitly opt out via `redirect: false` (or query
    // `redirect=false`) keep the legacy proxy path.
    let prefer_redirect = !redirect_disabled(headers, uri);
    if prefer_redirect {
        let mut location = format!(
            "{}/{}",
            owner.retrieval_url.trim_end_matches('/'),
            path.trim_start_matches('/')
        );
        if !qs.is_empty() {
            location.push('?');
            location.push_str(qs);
        }
        let redirect = (
            StatusCode::FOUND,
            [(axum::http::header::LOCATION, location)],
        );
        return OwnerAnswer::Holds(redirect.into_response());
    }

    match cluster
        .proxy_retrieval(&owner.retrieval_url, path, qs)
        .await
    {
        Ok(resp) => OwnerAnswer::of(resp),
        Err(e) => OwnerAnswer::Holds(
            ApiError::bad_gateway(format!(
                "the appliance archiving {pv} did not answer: {e:#}"
            ))
            .into_response(),
        ),
    }
}

/// True iff the caller opted out of the 302 redirect path. Accepted
/// signals: header `redirect: false` (case-insensitive) or query
/// parameter `redirect=false`. Anything else preserves the redirect.
fn redirect_disabled(headers: &HeaderMap, uri: &axum::http::Uri) -> bool {
    if let Some(v) = headers.get("redirect")
        && let Ok(s) = v.to_str()
        && s.eq_ignore_ascii_case("false")
    {
        return true;
    }
    if let Some(qs) = uri.query() {
        for pair in qs.split('&') {
            if let Some((k, v)) = pair.split_once('=')
                && k.eq_ignore_ascii_case("redirect")
                && v.eq_ignore_ascii_case("false")
            {
                return true;
            }
        }
    }
    false
}

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/retrieval/data/getData.json", get(get_data_json))
        .route("/retrieval/data/getData.csv", get(get_data_csv))
        .route("/retrieval/data/getData.raw", get(get_data_raw))
        .route(
            "/retrieval/data/getDataAtTime",
            axum::routing::post(get_data_at_time),
        )
}

/// `POST /retrieval/data/getDataAtTime?at=<iso8601>`
/// Body: JSON list of PV names. Returns the most-recent sample at-or-
/// before `at` for each PV, keyed by the requested name. Mirrors the Java
/// archiver's `/retrieval/data/getDataAtTime` REST entry that Phoebus uses
/// to seed gauge values.
#[derive(Deserialize)]
struct GetDataAtTimeParams {
    at: Option<String>,
}

async fn get_data_at_time(
    State(state): State<AppState>,
    headers: HeaderMap,
    axum::extract::Query(p): axum::extract::Query<GetDataAtTimeParams>,
    crate::pv_input::RequestedPvList(pvs): crate::pv_input::RequestedPvList,
) -> Response {
    let target = match instant_or(p.at.as_deref(), SystemTime::now()) {
        Ok(t) => t,
        Err(e) => return ApiError::BadRequest(e).into_response(),
    };

    let mut out = serde_json::Map::new();

    // Java parity (26124b6): group PVs by owning peer so a multi-PV
    // request whose names span appliances fans out one POST per peer
    // instead of silently returning null for non-local names. Local
    // PVs continue through the storage path below. The proxy guard
    // (`X-Archiver-Proxied`) prevents loops between cluster peers.
    let is_proxied = headers.get("X-Archiver-Proxied").is_some();
    let mut local_pvs: Vec<String> = Vec::new();
    if is_proxied || state.cluster.is_none() {
        local_pvs = pvs;
    } else if let Some(ref cluster) = state.cluster {
        // Pre-fetch local registry state in two queries instead of 2N
        // per-PV sqlite hits — same pattern as `route_pvs`.
        let local_set: std::collections::HashSet<String> = state
            .pv_query
            .all_pv_names()
            .unwrap_or_default()
            .into_iter()
            .collect();
        let alias_map: std::collections::HashMap<String, String> = state
            .pv_query
            .all_aliases()
            .unwrap_or_default()
            .into_iter()
            .collect();
        let mut by_peer: std::collections::HashMap<String, Vec<String>> =
            std::collections::HashMap::new();
        let canonicals: Vec<String> = pvs
            .iter()
            .map(|pv| {
                let name = archiver_core::registry::normalize_pv_name(pv);
                alias_map.get(name).map_or(name, String::as_str).to_string()
            })
            .collect();
        let asked: Vec<String> = canonicals
            .iter()
            .filter(|c| !local_set.contains(*c))
            .cloned()
            .collect();
        let mut owners = cluster.resolve_peers(&asked).await.into_iter();
        for (pv, canonical) in pvs.into_iter().zip(canonicals) {
            let owner = if local_set.contains(&canonical) {
                None
            } else {
                owners.next().flatten()
            };
            match owner {
                Some(resolved) => by_peer.entry(resolved.retrieval_url).or_default().push(pv),
                None => local_pvs.push(pv),
            }
        }
        for (peer_url, batch) in by_peer {
            match cluster
                .proxy_data_at_time(&peer_url, p.at.as_deref(), &batch)
                .await
            {
                Ok(serde_json::Value::Object(map)) => {
                    for (k, v) in map {
                        out.insert(k, v);
                    }
                }
                Ok(_) => {
                    // Peer responded with a non-object (shouldn't
                    // happen). Fall back to nulls so the response shape
                    // is preserved.
                    for pv in &batch {
                        out.insert(pv.clone(), serde_json::Value::Null);
                    }
                }
                Err(e) => {
                    tracing::warn!(peer = peer_url, "getDataAtTime peer dispatch failed: {e}");
                    for pv in &batch {
                        out.insert(pv.clone(), serde_json::Value::Null);
                    }
                }
            }
        }
    }

    for pv in local_pvs {
        let name = archiver_core::registry::normalize_pv_name(&pv);
        let canonical = state
            .pv_query
            .canonical_name(name)
            .unwrap_or_else(|_| name.to_string());

        let pick = match archiver_core::retrieval::query::sample_at(
            state.storage.as_ref(),
            &canonical,
            target,
        )
        .await
        {
            Ok(opt) => opt,
            Err(e) => {
                tracing::warn!(pv, "getDataAtTime lookup failed: {e}");
                None
            }
        };

        let entry = match pick.map(|s| (s.decompose_timestamp(), s)) {
            Some((Err(e), _)) => {
                tracing::warn!(pv, "getDataAtTime: sample timestamp unrepresentable: {e}");
                serde_json::Value::Null
            }
            Some((Ok((year, secs, nanos)), s)) => {
                let val = archiver_value_to_json_v4(&s.value);
                // Java parity (9b55268): include a "meta" object carrying the
                // PB field values (EGU, PREC, cnxlost markers, etc.) so
                // Phoebus and save-restore clients can interpret the value.
                let meta: serde_json::Map<String, serde_json::Value> = s
                    .field_values
                    .iter()
                    .map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone())))
                    .collect();
                serde_json::json!({
                    "secs": epoch_parts(s.timestamp).unwrap_or_default().0,
                    "nanos": nanos,
                    "year": year,
                    "secondsIntoYear": secs,
                    "val": val,
                    "severity": s.severity,
                    "status": s.status,
                    "meta": meta,
                })
            }
            None => serde_json::Value::Null,
        };
        // Java parity (6ac139d0): response key is the user-supplied name,
        // not the alias-resolved canonical, so SVG-viewer / Phoebus /
        // save-restore clients can match request → response by name.
        out.insert(pv, entry);
    }

    axum::Json(serde_json::Value::Object(out)).into_response()
}

use crate::value_json::archiver_value_to_json_v4;

#[derive(Debug, Deserialize)]
pub(crate) struct GetDataParams {
    pub(crate) pv: String,
    pub(crate) from: Option<String>,
    pub(crate) to: Option<String>,
    pub(crate) limit: Option<usize>,
    /// When "true", applies TwoWeekRaw policy (raw for last 2 weeks,
    /// sparsified for older data). Compatible with Java Archiver Appliance.
    pub(crate) usereduced: Option<String>,
    pub(crate) pp: Option<String>,
    /// Start and end pairs to answer instead of `from`..`to`, as Java's
    /// `timeranges`.
    pub(crate) timeranges: Option<String>,
}

#[derive(Serialize)]
struct JsonMeta {
    name: String,
    #[serde(rename = "PREC")]
    prec: Option<String>,
    #[serde(rename = "EGU")]
    egu: Option<String>,
}

#[derive(Serialize)]
struct JsonSample {
    secs: i64,
    nanos: i32,
    val: serde_json::Value,
    severity: i32,
    status: i32,
    /// A sample's field values, as Java's `JSONResponse.consumeMetadata`
    /// writes them; none when it has none.
    #[serde(skip_serializing_if = "serde_json::Map::is_empty")]
    fields: serde_json::Map<String, serde_json::Value>,
}

/// The PV and post-processor a retrieval request names, read as Java's
/// DataRetrievalServlet and PvaGetPVData read them: `fn(PV,arg...)`
/// names `fn_arg...` in place of `pp`.
fn requested_pv(pv: &str, pp: Option<&str>) -> Result<(String, Option<String>), String> {
    if !pv.contains('(') {
        let pp = pp.filter(|pp| !pp.trim().is_empty());
        return Ok((pv.to_string(), pp.map(str::to_string)));
    }
    if !pv.contains(')') {
        return Err(format!("Unbalanced paran {pv}"));
    }
    let mut parts: Vec<&str> = pv.split(['(', ',', ')']).collect();
    while parts.last() == Some(&"") {
        parts.pop();
    }
    let [function, name, args @ ..] = parts.as_slice() else {
        return Err(format!("no PV named in {pv}"));
    };
    let pp = std::iter::once(*function).chain(args.iter().copied());
    Ok((name.to_string(), Some(pp.collect::<Vec<_>>().join("_"))))
}

/// Parsed retrieval parameters shared across all getData endpoints.
pub(crate) struct RetrievalParams {
    /// Canonical (alias-resolved) name used for storage / cluster lookup.
    pub(crate) pv_name: String,
    /// Original name as the client sent it. Echoed in `meta.name` so
    /// callers that match request → response by name still succeed
    /// when querying via an alias (Java parity, d54fbdc6 / 6ac139d0).
    requested_name: String,
    pub(crate) start: SystemTime,
    end: SystemTime,
    limit: Option<usize>,
    /// The archived field of `pv_name` to answer with, for a request of
    /// `PV.FIELD`.
    field: Option<String>,
    /// The spans between the `timeranges` a request names, whose samples
    /// it does not answer; none for a `from`..`to` request.
    gaps: Vec<(SystemTime, SystemTime)>,
}

/// `inner` with, of the samples in each of `gaps` (open at both ends),
/// only the last: the value in effect when the next span starts, which
/// Java reads with each span, unless a sample comes at that start.
struct OutsideGaps {
    inner: Box<dyn EventStream>,
    gaps: Vec<(SystemTime, SystemTime)>,
    /// The last sample so far of the gap it is in.
    held: Option<(usize, ArchiverSample)>,
    /// A span's sample read while sending the one held before it.
    next: Option<ArchiverSample>,
}

impl EventStream for OutsideGaps {
    fn description(&self) -> &EventStreamDesc {
        self.inner.description()
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        if let Some(sample) = self.next.take() {
            return Ok(Some(sample));
        }
        while let Some(sample) = self.inner.next_event()? {
            let at = sample.timestamp;
            let gap = self.gaps.iter().position(|&(a, b)| a < at && at < b);
            match (gap, self.held.take()) {
                (Some(gap), Some((held_in, held))) if held_in != gap => {
                    self.held = Some((gap, sample));
                    return Ok(Some(held));
                }
                (Some(gap), _) => self.held = Some((gap, sample)),
                (None, Some((held_in, _))) if at == self.gaps[held_in].1 => {
                    return Ok(Some(sample));
                }
                (None, Some((_, held))) => {
                    self.next = Some(sample);
                    return Ok(Some(held));
                }
                (None, None) => return Ok(Some(sample)),
            }
        }
        Ok(self.held.take().map(|(_, held)| held))
    }
}

/// `name` split into its PV and a field other than VAL, by Java's
/// `PVNames.channelNamePattern`.
pub(crate) fn field_of(name: &str) -> Option<(&str, &str)> {
    let (pv, field) = name.split_once('.')?;
    let mut chars = field.chars();
    let starts = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    let rest = chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    (starts && rest && field != "VAL").then_some((pv, field))
}

/// Point `rp` at the PV here it names, and the archived field of it to
/// answer with, in the order Java's `PVNames.determineAppropriatePVTypeInfo`
/// tries them; false when no PV here has the name.
pub(crate) fn resolve_requested(
    pv_query: &dyn PvQueryRepository,
    rp: &mut RetrievalParams,
) -> anyhow::Result<bool> {
    let Some((pv, field)) = requested_here(pv_query, &rp.pv_name)? else {
        return Ok(false);
    };
    rp.pv_name = pv;
    rp.field = field;
    Ok(true)
}

/// The PV here whose data answers `name`, and the archived field of it
/// that does, found as Java's `PVNames.determineAppropriatePVTypeInfo`
/// finds them.
pub(crate) fn requested_here(
    pv_query: &dyn PvQueryRepository,
    name: &str,
) -> anyhow::Result<Option<(String, Option<String>)>> {
    use archiver_core::registry::PvRecord;
    let real = |pv: &str| -> anyhow::Result<Option<PvRecord>> {
        Ok(pv_query.get_pv(pv)?.filter(|r| r.alias_for.is_none()))
    };
    let aliased = |pv: &str| -> anyhow::Result<Option<PvRecord>> {
        match pv_query.get_pv(pv)?.and_then(|r| r.alias_for) {
            Some(target) => real(&target),
            None => Ok(None),
        }
    };
    let Some((pv, field)) = field_of(name) else {
        let found = match real(name)? {
            Some(r) => Some(r),
            None => aliased(name)?,
        };
        return Ok(found.map(|r| (r.pv_name, None)));
    };
    let archives = |r: &PvRecord| r.archive_fields.iter().any(|f| f == field);
    let with_field = |r: PvRecord| (r.pv_name, Some(field.to_string()));
    if let Some(r) = real(pv)?.filter(archives) {
        return Ok(Some(with_field(r)));
    }
    if let Some(r) = real(name)? {
        return Ok(Some((r.pv_name, None)));
    }
    if let Some(r) = aliased(pv)?.filter(archives) {
        return Ok(Some(with_field(r)));
    }
    Ok(aliased(name)?.map(|r| (r.pv_name, None)))
}

/// Point `rp` at the PV here it names, or answer it: from the peer that
/// archives it, or 404 when nothing does, as Java answers a PV it has no
/// type info for, but not while a peer that might did not answer. A name
/// whose data is still stored is read, as Java's
/// `SearchStoreForRetiredPvs` reads a retired PV's.
async fn locate(
    state: &AppState,
    rp: &mut RetrievalParams,
    path: &str,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
) -> Option<Response> {
    match resolve_requested(state.pv_query.as_ref(), rp) {
        Ok(true) => return None,
        Ok(false) => {}
        Err(e) => return Some(ApiError::internal(e).into_response()),
    }
    // A request a peer sent is not sent on, so none goes round; the peer
    // sent it here by a lookup the PV has since left.
    if headers.get("X-Archiver-Proxied").is_some() {
        return Some(crate::cluster::not_held(unknown_pv(&rp.pv_name)));
    }
    let mut silent = false;
    if let Some(cluster) = state.cluster.as_deref() {
        // A peer finds the name as this appliance would: a PV of it
        // whole, or its PV, with its field.
        let pv = rp.pv_name.as_str();
        let send =
            |owner| async move { send_to_owner(cluster, &owner, pv, path, headers, uri).await };
        match ask_owner(cluster, pv, send).await {
            Elsewhere::Answered(resp) => return Some(resp),
            Elsewhere::NotArchived => {}
            Elsewhere::Silent => silent = true,
        }
    }
    match stored_here(state.storage.as_ref(), &rp.pv_name) {
        Ok(true) => None,
        Ok(false) if silent => {
            Some(ApiError::bad_gateway(peer_silent(&rp.pv_name)).into_response())
        }
        Ok(false) => Some(ApiError::NotFound(unknown_pv(&rp.pv_name)).into_response()),
        Err(e) => Some(ApiError::internal(e).into_response()),
    }
}

/// Whether a store here holds data of `pv`, which is then read though no
/// PV here has the name.
pub(crate) fn stored_here(
    storage: &dyn archiver_core::storage::traits::StoragePlugin,
    pv: &str,
) -> anyhow::Result<bool> {
    let stores = storage.stores_for_pv(pv)?;
    Ok(stores.iter().any(|s| s.pv_file_count.unwrap_or(0) > 0))
}

/// The refusal of a PV nothing here archives or stores, Java's words.
pub(crate) fn unknown_pv(pv: &str) -> String {
    format!("Unable to find typeinfo for pv {pv}")
}

/// The refusal of a PV nothing here archives or stores while a peer that
/// might did not answer.
pub(crate) fn peer_silent(pv: &str) -> String {
    format!("a cluster peer that might archive {pv} did not answer")
}

/// The values of `field` that `inner`'s samples carry, as samples of the
/// PV's type: Java's `ExtraFieldsPostProcessor`.
struct FieldValues {
    inner: Box<dyn EventStream>,
    field: String,
}

impl EventStream for FieldValues {
    fn description(&self) -> &EventStreamDesc {
        self.inner.description()
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        while let Some(sample) = self.inner.next_event()? {
            let Some((_, text)) = sample.field_values.iter().find(|(f, _)| *f == self.field) else {
                continue;
            };
            let db_type = self.inner.description().db_type;
            let value = ArchiverValue::ScalarString(text.clone()).convert_to(db_type)?;
            return Ok(Some(ArchiverSample {
                severity: sample.severity,
                status: sample.status,
                ..ArchiverSample::new(sample.timestamp, value)
            }));
        }
        Ok(None)
    }
}

/// Build the EventStream for a retrieval request, applying failover merge if
/// configured.
async fn build_retrieval_stream(
    state: &AppState,
    rp: &RetrievalParams,
    post: Option<Box<dyn PostProcessor>>,
    headers: &HeaderMap,
) -> anyhow::Result<Box<dyn archiver_core::storage::traits::EventStream>> {
    // A peer's own failover fetch is answered from local storage alone;
    // two archivers naming each other as peers would fetch without end.
    let failover = state
        .failover
        .as_deref()
        .filter(|_| !headers.contains_key("X-Archiver-Failover"));
    read_request(state.storage.as_ref(), failover, rp, post).await
}

/// The samples that answer `rp`, merged with each `failover` peer's.
pub(crate) async fn read_request(
    storage: &dyn archiver_core::storage::traits::StoragePlugin,
    failover: Option<&crate::FailoverState>,
    rp: &RetrievalParams,
    post: Option<Box<dyn PostProcessor>>,
) -> anyhow::Result<Box<dyn EventStream>> {
    // A field's values replace any post-processor named, as in Java; the
    // gaps leave before one runs.
    let post = if rp.field.is_some() { None } else { post };
    let (read_post, post) = match rp.gaps.is_empty() {
        true => (post, None),
        false => (None, post),
    };
    let mut stream = read_pv(storage, failover, &rp.pv_name, rp.start, rp.end, read_post).await?;
    if !rp.gaps.is_empty() {
        stream = Box::new(OutsideGaps {
            inner: stream,
            gaps: rp.gaps.clone(),
            held: None,
            next: None,
        });
    }
    Ok(match (&rp.field, post) {
        (Some(field), _) => Box::new(FieldValues {
            inner: stream,
            field: field.clone(),
        }),
        (None, Some(pp)) => pp.process(stream),
        (None, None) => stream,
    })
}

/// `pv`'s samples over `[start, end]`, merged with each `failover` peer's.
/// The post-processor (if any) runs on the merged stream, so peer samples
/// are summarised together with local ones rather than each side being
/// summarised independently and then mixed.
async fn read_pv(
    storage: &dyn archiver_core::storage::traits::StoragePlugin,
    failover: Option<&crate::FailoverState>,
    pv: &str,
    start: SystemTime,
    end: SystemTime,
    post: Option<Box<dyn PostProcessor>>,
) -> anyhow::Result<Box<dyn archiver_core::storage::traits::EventStream>> {
    use archiver_core::retrieval::merge::MergedEventStream;
    use archiver_core::retrieval::query::{query_data, up_to};

    let Some(failover) = failover else {
        return query_data(storage, pv, start, end, post).await;
    };

    // Fetch local + each peer as raw streams (no post-processing yet).
    let local = query_data(storage, pv, start, end, None).await?;
    let mut streams: Vec<Box<dyn archiver_core::storage::traits::EventStream>> = vec![local];

    for peer in &failover.peers {
        match fetch_peer_raw_stream(peer, pv, start, end, failover.timeout).await {
            Ok(s) => {
                streams.push(s);
                metrics::counter!(
                    "archiver_failover_peer_fetch_total",
                    "result" => "ok",
                )
                .increment(1);
            }
            Err(e) => {
                tracing::warn!(peer, pv, "Failover peer fetch failed: {e}");
                metrics::counter!(
                    "archiver_failover_peer_fetch_total",
                    "result" => "error",
                )
                .increment(1);
            }
        }
    }

    let desc = streams[0].description().clone();
    let merged = up_to(Box::new(MergedEventStream::new(desc, streams)), end);

    Ok(match post {
        Some(pp) => pp.process(merged),
        None => merged,
    })
}

/// HTTP GET `<peer>/data/getData.raw?pv=...&from=...&to=...` and parse the
/// PlainPB response into an in-memory EventStream. The peer URL is expected
/// to be the retrieval base (e.g. `https://archiver-b/retrieval`).
async fn fetch_peer_raw_stream(
    peer_base: &str,
    pv: &str,
    start: SystemTime,
    end: SystemTime,
    timeout: std::time::Duration,
) -> anyhow::Result<Box<dyn archiver_core::storage::traits::EventStream>> {
    use archiver_core::storage::plainpb::reader::PbBytesReader;

    let from_iso = chrono::DateTime::<chrono::Utc>::from(start).to_rfc3339();
    let to_iso = chrono::DateTime::<chrono::Utc>::from(end).to_rfc3339();
    let url = format!(
        "{}/data/getData.raw?pv={}&from={}&to={}",
        peer_base.trim_end_matches('/'),
        urlencoding::encode(pv),
        urlencoding::encode(&from_iso),
        urlencoding::encode(&to_iso),
    );

    let client = reqwest::Client::builder().timeout(timeout).build()?;
    let resp = client
        .get(&url)
        .header("X-Archiver-Failover", "1")
        .send()
        .await?;
    if !resp.status().is_success() {
        anyhow::bail!("peer {peer_base} returned {}", resp.status());
    }
    let bytes = resp.bytes().await?.to_vec();
    if bytes.is_empty() {
        // Empty body — caller's loop logs the warning and skips this peer
        // rather than pushing a no-op stream into the merge.
        anyhow::bail!("peer {peer_base} returned empty body for {pv}");
    }
    let reader = PbBytesReader::from_bytes(bytes)?;
    Ok(Box::new(reader))
}

/// Parse and validate common retrieval parameters, and the post-processor
/// they name; the reason when they are refused.
pub(crate) fn parse_retrieval_params(
    params: &GetDataParams,
) -> Result<(RetrievalParams, Option<Box<dyn PostProcessor>>), String> {
    let (pv_name, pp_spec) = requested_pv(&params.pv, params.pp.as_deref())?;
    let (mut start, mut end) = request_window(params.from.as_deref(), params.to.as_deref())?;
    let mut gaps = Vec::new();
    if let Some(text) = &params.timeranges {
        let spans = time_spans(text)?;
        if let (Some(first), Some(last)) = (spans.first(), spans.last()) {
            (start, end) = (first.0, last.1);
        }
        gaps = spans.windows(2).map(|w| (w[0].1, w[1].0)).collect();
    }
    let limit = params.limit.map(|limit| limit.min(MAX_RETRIEVAL_LIMIT));
    let post =
        requested_post_processor(pp_spec.as_deref(), params.usereduced.as_deref(), start, end)?;
    // Java parity (3f2ea60): strip protocol prefix (`ca://`, `pva://`) and
    // trailing `.VAL` from the lookup name so a Phoebus / CSS request with
    // a protocol-qualified name resolves to the bare-name registry entry.
    // The original requested name is preserved for response echo.
    let lookup_name = archiver_core::registry::normalize_pv_name(&pv_name).to_string();
    Ok((
        RetrievalParams {
            requested_name: pv_name,
            pv_name: lookup_name,
            start,
            end,
            limit,
            field: None,
            gaps,
        },
        post,
    ))
}

fn sample_to_json(s: &ArchiverSample) -> JsonSample {
    let (secs, nanos) = epoch_parts(s.timestamp).unwrap_or_default();
    JsonSample {
        secs,
        nanos: nanos as i32,
        val: archiver_value_to_json_v4(&s.value),
        severity: s.severity,
        status: s.status,
        fields: s
            .field_values
            .iter()
            .map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone())))
            .collect(),
    }
}

/// A CSV row as Java's `SinglePVCSVResponse.consumeEvent` writes it
/// (l.32-38): epoch seconds, value, severity, status, nanoseconds.
fn sample_to_csv_row(s: &ArchiverSample) -> String {
    let (secs, nanos) = epoch_parts(s.timestamp).unwrap_or_default();
    format!(
        "{secs},{},{},{},{nanos}\n",
        java_text(&s.value),
        s.severity,
        s.status,
    )
}

/// `value` as Java's `SampleValue.toString` writes it: the number as its
/// boxed type prints it, a string as is, a vector `[a,b]` of those. Java
/// prints no value for V4 bytes (an object identity); they go as JSON.
fn java_text(value: &ArchiverValue) -> String {
    fn list<T>(items: &[T], text: impl Fn(&T) -> String) -> String {
        let items: Vec<String> = items.iter().map(text).collect();
        format!("[{}]", items.join(","))
    }
    match value {
        ArchiverValue::ScalarDouble(v) => java_double(*v),
        ArchiverValue::ScalarFloat(v) => java_float(*v),
        ArchiverValue::ScalarInt(v) => v.to_string(),
        ArchiverValue::ScalarShort(v) | ArchiverValue::ScalarEnum(v) => (*v as i16).to_string(),
        ArchiverValue::ScalarByte(v) => v
            .first()
            .map(|b| (*b as i8).to_string())
            .unwrap_or_default(),
        ArchiverValue::ScalarString(v) => v.clone(),
        ArchiverValue::VectorString(v) => format!("[{}]", v.join(",")),
        ArchiverValue::VectorChar(v) => list(v, |b| (*b as i8).to_string()),
        ArchiverValue::VectorShort(v) | ArchiverValue::VectorEnum(v) => {
            list(v, |n| (*n as i16).to_string())
        }
        ArchiverValue::VectorInt(v) => list(v, |n| n.to_string()),
        ArchiverValue::VectorFloat(v) => list(v, |f| java_float(*f)),
        ArchiverValue::VectorDouble(v) => list(v, |d| java_double(*d)),
        ArchiverValue::V4GenericBytes(_) => archiver_value_to_json_v4(value).to_string(),
    }
}

/// Java's `Double.toString`.
fn java_double(v: f64) -> String {
    java_decimal(v, format!("{v:e}"))
}

/// Java's `Float.toString`.
fn java_float(v: f32) -> String {
    java_decimal(v.into(), format!("{v:e}"))
}

/// Java's floating-point text from Rust's shortest round-trip digits
/// (`{:e}`, the digits Java 19+ picks too): plain with at least one
/// fraction digit for 10^-3 <= |v| < 10^7, else `d.dddE±n`.
fn java_decimal(v: f64, sci: String) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    let sign = if v.is_sign_negative() { "-" } else { "" };
    if v.is_infinite() {
        return format!("{sign}Infinity");
    }
    let (mantissa, exp) = sci.split_once('e').expect("{:e} has an exponent");
    let exp: i32 = exp.parse().expect("{:e} exponent is an integer");
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    if digits.bytes().all(|d| d == b'0') {
        return format!("{sign}0.0");
    }
    let fraction = |s: &str| {
        if s.is_empty() {
            "0".to_string()
        } else {
            s.to_string()
        }
    };
    if (-3..7).contains(&exp) {
        if exp < 0 {
            let zeros = "0".repeat((-exp - 1) as usize);
            return format!("{sign}0.{zeros}{digits}");
        }
        let int_len = exp as usize + 1;
        let padded = format!("{digits:0<int_len$}");
        let (int, frac) = padded.split_at(int_len);
        return format!("{sign}{int}.{}", fraction(frac));
    }
    format!("{sign}{}.{}E{exp}", &digits[..1], fraction(&digits[1..]))
}

/// Store-read time a retrieval answer may take before it is cut off.
const RETRIEVAL_DEADLINE_SECS: u64 = 300;

/// Samples read and encoded in one step of an answer.
const DRAIN_BATCH_SIZE: usize = 256;

/// Encoded batches the store may read ahead of the client; past them it
/// waits.
const DRAIN_QUEUE_BATCHES: usize = 64;

/// A retrieval answer's samples: those [`Leading`] lets out, up to
/// `limit`, read from the store for at most `reading_left` in all.
struct Drain {
    stream: Box<dyn EventStream>,
    leading: Leading,
    limit: Option<usize>,
    count: usize,
    reading_left: std::time::Duration,
    ended: bool,
}

impl Drain {
    fn new(stream: Box<dyn EventStream>, start: SystemTime, limit: Option<usize>) -> Self {
        Self::reading_for(
            stream,
            start,
            limit,
            std::time::Duration::from_secs(RETRIEVAL_DEADLINE_SECS),
        )
    }

    fn reading_for(
        stream: Box<dyn EventStream>,
        start: SystemTime,
        limit: Option<usize>,
        reading_left: std::time::Duration,
    ) -> Self {
        Self {
            stream,
            leading: Leading::new(start),
            limit,
            count: 0,
            reading_left,
            ended: false,
        }
    }

    /// Up to a batch of the next samples, blocking on the store; none
    /// once the answer has ended.
    fn next_batch(&mut self) -> Vec<ArchiverSample> {
        let began = std::time::Instant::now();
        let mut batch = Vec::with_capacity(DRAIN_BATCH_SIZE);
        while !self.ended && batch.len() < DRAIN_BATCH_SIZE {
            if began.elapsed() > self.reading_left {
                tracing::warn!(
                    count = self.count,
                    "Retrieval deadline exceeded, truncating response"
                );
                self.finish(&mut batch);
                break;
            }
            match self.stream.next_event() {
                Ok(Some(sample)) => {
                    for sample in self.leading.admit(sample).into_iter().flatten() {
                        batch.push(sample);
                        self.count += 1;
                        if self.limit.is_some_and(|max| self.count >= max) {
                            self.finish(&mut batch);
                            break;
                        }
                    }
                }
                Ok(None) => self.finish(&mut batch),
                Err(e) => {
                    tracing::warn!(
                        pv = self.stream.description().pv_name,
                        "Retrieval stopped: {e:#}"
                    );
                    self.finish(&mut batch);
                }
            }
        }
        self.reading_left = self.reading_left.saturating_sub(began.elapsed());
        batch
    }

    fn finish(&mut self, batch: &mut Vec<ArchiverSample>) {
        self.ended = true;
        if let Some(sample) = self.leading.finish() {
            batch.push(sample);
            self.count += 1;
        }
    }
}

/// Send `drain`'s answer through `tx` as `encode` writes it. Each batch
/// is read and encoded on a blocking thread, and the wait on the client
/// holds none, so a client that reads slowly or not at all costs no
/// thread. Whether the client took it all.
async fn send_answer<E>(
    mut drain: Drain,
    mut encode: E,
    tx: &tokio::sync::mpsc::Sender<Result<Vec<u8>, std::io::Error>>,
) -> bool
where
    E: FnMut(&[ArchiverSample]) -> Vec<u8> + Send + 'static,
{
    loop {
        let step = tokio::task::spawn_blocking(move || {
            let batch = drain.next_batch();
            let chunk = (!batch.is_empty()).then(|| encode(&batch));
            (drain, encode, chunk)
        })
        .await;
        let chunk;
        (drain, encode, chunk) = match step {
            Ok(step) => step,
            Err(e) => {
                tracing::error!("Retrieval read failed: {e}");
                return false;
            }
        };
        match chunk {
            None => return true,
            Some(chunk) if chunk.is_empty() => {}
            Some(chunk) => {
                if tx.send(Ok(chunk)).await.is_err() {
                    return false;
                }
            }
        }
    }
}

async fn get_data_json(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Query(params): Query<GetDataParams>,
) -> Response {
    let (mut rp, post) = match parse_retrieval_params(&params) {
        Ok(parsed) => parsed,
        Err(e) => return ApiError::BadRequest(e).into_response(),
    };
    if let Some(resp) = locate(&state, &mut rp, "data/getData.json", &headers, &uri).await {
        return resp;
    }

    let stream = match build_retrieval_stream(&state, &rp, post, &headers).await {
        Ok(s) => s,
        Err(e) => {
            return ApiError::internal(e).into_response();
        }
    };

    let drain = Drain::new(stream, rp.start, rp.limit);

    // Stream JSON: [{"meta":...,"data":[sample,sample,...]}]
    let (chunk_tx, chunk_rx) = tokio::sync::mpsc::channel(DRAIN_QUEUE_BATCHES);

    // Look up metadata from registry.
    let (prec, egu) = state
        .pv_query
        .get_pv(&rp.pv_name)
        .ok()
        .flatten()
        .map(|r| (r.prec, r.egu))
        .unwrap_or((None, None));

    // Echo the user's name (preserves alias) so SVG-viewer / Phoebus
    // can match request → response.
    let pv_name = rp.requested_name;

    tokio::spawn(async move {
        let meta = JsonMeta {
            name: pv_name,
            prec,
            egu,
        };
        let meta_json = match serde_json::to_string(&meta) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!("Failed to serialize PV metadata: {e}");
                "{}".to_string()
            }
        };
        let header = format!("[{{\"meta\":{meta_json},\"data\":[");
        if chunk_tx.send(Ok(header.into_bytes())).await.is_err() {
            return;
        }

        let mut first = true;
        let encode = move |batch: &[ArchiverSample]| {
            let mut buf = String::with_capacity(32 * 1024);
            for sample in batch {
                let js = sample_to_json(sample);
                if first {
                    first = false;
                } else {
                    buf.push(',');
                }
                match serde_json::to_string(&js) {
                    Ok(s) => buf.push_str(&s),
                    Err(e) => {
                        tracing::warn!("Failed to serialize sample: {e}");
                    }
                }
            }
            buf.into_bytes()
        };
        if send_answer(drain, encode, &chunk_tx).await {
            let _ = chunk_tx.send(Ok(b"]}]".to_vec())).await;
        }
    });

    let stream = ReceiverStream::new(chunk_rx);
    let body = axum::body::Body::from_stream(stream);
    Response::builder()
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        .into_response()
}

async fn get_data_csv(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Query(params): Query<GetDataParams>,
) -> Response {
    let (mut rp, post) = match parse_retrieval_params(&params) {
        Ok(parsed) => parsed,
        Err(e) => return ApiError::BadRequest(e).into_response(),
    };
    if let Some(resp) = locate(&state, &mut rp, "data/getData.csv", &headers, &uri).await {
        return resp;
    }

    let stream = match build_retrieval_stream(&state, &rp, post, &headers).await {
        Ok(s) => s,
        Err(e) => {
            return ApiError::internal(e).into_response();
        }
    };

    let drain = Drain::new(stream, rp.start, rp.limit);

    let (chunk_tx, chunk_rx) = tokio::sync::mpsc::channel(DRAIN_QUEUE_BATCHES);

    tokio::spawn(async move {
        let encode = |batch: &[ArchiverSample]| {
            let mut buf = String::with_capacity(32 * 1024);
            for sample in batch {
                buf.push_str(&sample_to_csv_row(sample));
            }
            buf.into_bytes()
        };
        // SinglePVCSVResponse.close (l.46-49) ends the answer with an
        // empty line.
        if send_answer(drain, encode, &chunk_tx).await {
            let _ = chunk_tx.send(Ok(b"\n".to_vec())).await;
        }
    });

    let stream = ReceiverStream::new(chunk_rx);
    let body = axum::body::Body::from_stream(stream);
    Response::builder()
        .header(axum::http::header::CONTENT_TYPE, "text/csv")
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        .into_response()
}

/// The header line a raw answer gives `sample`: its type and year are the
/// sample's own, as [`encode_sample`] encodes it.
///
/// [`encode_sample`]: archiver_core::storage::plainpb::writer::encode_sample
fn raw_header(
    desc: &EventStreamDesc,
    pv_name: &str,
    sample: &ArchiverSample,
) -> anyhow::Result<Vec<u8>> {
    use prost::Message;
    let (year, _, _) = sample.decompose_timestamp()?;
    let header = archiver_proto::epics_event::PayloadInfo {
        r#type: sample.value.db_type() as i32,
        pvname: pv_name.to_owned(),
        year,
        element_count: desc.element_count,
        unused00: None,
        unused01: None,
        unused02: None,
        unused03: None,
        unused04: None,
        unused05: None,
        unused06: None,
        unused07: None,
        unused08: None,
        unused09: None,
        headers: desc
            .headers
            .iter()
            .map(|(n, v)| archiver_proto::epics_event::FieldValue {
                name: n.clone(),
                val: v.clone(),
            })
            .collect(),
    };
    let mut line = archiver_core::storage::plainpb::codec::escape(&header.encode_to_vec());
    line.push(archiver_core::storage::plainpb::codec::NEWLINE);
    Ok(line)
}

/// The raw lines for `sample`, `None` if it would not encode: its header
/// first unless the last one sent says the same; a header after the first
/// follows an empty line, the only way a reader knows a header from a
/// sample.
fn raw_lines(
    desc: &EventStreamDesc,
    pv_name: &str,
    sample: &ArchiverSample,
    last_header: &mut Option<Vec<u8>>,
) -> Option<Vec<u8>> {
    use archiver_core::storage::plainpb::{codec, writer};
    let header = raw_header(desc, pv_name, sample).ok()?;
    let bytes = writer::encode_sample(sample.value.db_type(), sample).ok()?;
    let mut out = Vec::with_capacity(header.len() + bytes.len() + 2);
    if last_header.as_ref() != Some(&header) {
        if last_header.is_some() {
            out.push(codec::NEWLINE);
        }
        out.extend_from_slice(&header);
        *last_header = Some(header);
    }
    out.extend(codec::escape(&bytes));
    out.push(codec::NEWLINE);
    Some(out)
}

async fn get_data_raw(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Query(params): Query<GetDataParams>,
) -> Response {
    let (mut rp, post) = match parse_retrieval_params(&params) {
        Ok(parsed) => parsed,
        Err(e) => return ApiError::BadRequest(e).into_response(),
    };
    if let Some(resp) = locate(&state, &mut rp, "data/getData.raw", &headers, &uri).await {
        return resp;
    }

    let stream = match build_retrieval_stream(&state, &rp, post, &headers).await {
        Ok(s) => s,
        Err(e) => {
            return ApiError::internal(e).into_response();
        }
    };
    let desc = stream.description().clone();

    // This is what a peer fetches to fill a failover gap.
    let drain = Drain::new(stream, rp.start, rp.limit);

    let (chunk_tx, chunk_rx) = tokio::sync::mpsc::channel(DRAIN_QUEUE_BATCHES);

    // Echo the user-supplied name in every PayloadInfo header (Java
    // parity, F-12 d54fbdc6 / 6ac139d0): a client that asked by an alias
    // matches request → response by it.
    let pv_name = rp.requested_name;
    tokio::spawn(async move {
        let mut last_header = None;
        let encode = move |batch: &[ArchiverSample]| {
            let mut buf = Vec::with_capacity(32 * 1024);
            for sample in batch {
                if let Some(lines) = raw_lines(&desc, &pv_name, sample, &mut last_header) {
                    buf.extend(lines);
                }
            }
            buf
        };
        send_answer(drain, encode, &chunk_tx).await;
    });

    let stream = ReceiverStream::new(chunk_rx);
    let body = axum::body::Body::from_stream(stream);
    Response::builder()
        .header(axum::http::header::CONTENT_TYPE, "application/x-protobuf")
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        .into_response()
}

#[cfg(test)]
mod sample_text_tests {
    use super::*;

    /// A time past chrono's calendar is written as its epoch seconds,
    /// not a panic in the encoder; one before the epoch rounds down.
    #[test]
    fn a_sample_time_is_written_as_epoch_seconds_and_nanos() {
        let far = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1 << 62);
        let before = SystemTime::UNIX_EPOCH - std::time::Duration::new(1, 250_000_000);
        for (at, secs, nanos) in [(far, 1i64 << 62, 0), (before, -2, 750_000_000)] {
            let sample = ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0));
            let json = sample_to_json(&sample);
            assert_eq!((json.secs, json.nanos), (secs, nanos));
            assert_eq!(
                sample_to_csv_row(&sample),
                format!("{secs},1.0,0,0,{nanos}\n")
            );
        }
    }
}

#[cfg(test)]
mod drain_tests {
    use super::*;
    use archiver_core::types::{ArchDbType, ArchiverValue, EventStreamDesc};

    /// `left` samples, or without end when `None`.
    struct Samples {
        desc: EventStreamDesc,
        left: Option<usize>,
    }

    impl Samples {
        fn boxed(left: Option<usize>) -> Box<dyn EventStream> {
            Box::new(Self {
                desc: EventStreamDesc {
                    pv_name: "DRAIN:PV".to_string(),
                    db_type: ArchDbType::ScalarDouble,
                    year: 2024,
                    element_count: Some(1),
                    headers: Vec::new(),
                },
                left,
            })
        }
    }

    impl EventStream for Samples {
        fn description(&self) -> &EventStreamDesc {
            &self.desc
        }

        fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
            if let Some(left) = &mut self.left {
                if *left == 0 {
                    return Ok(None);
                }
                *left -= 1;
            }
            Ok(Some(ArchiverSample::new(
                SystemTime::now(),
                ArchiverValue::ScalarDouble(1.0),
            )))
        }
    }

    fn one_byte_each(batch: &[ArchiverSample]) -> Vec<u8> {
        vec![0; batch.len()]
    }

    /// A client that stops reading holds no blocking thread while its
    /// answer waits on it.
    #[test]
    fn a_client_that_stops_reading_holds_no_blocking_thread() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (tx, _unread) = tokio::sync::mpsc::channel(1);
            let drain = Drain::new(Samples::boxed(None), SystemTime::UNIX_EPOCH, None);
            let answer = tokio::spawn(async move { send_answer(drain, one_byte_each, &tx).await });
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                tokio::task::spawn_blocking(|| ()),
            )
            .await
            .expect("the waiting answer holds the blocking thread")
            .unwrap();
            answer.abort();
        });
    }

    /// A client that reads slowly gets the whole answer: the reading
    /// time bound counts the store's reads, not the client's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_client_that_reads_slowly_gets_the_whole_answer() {
        const LEN: usize = 40 * DRAIN_BATCH_SIZE;
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let drain = Drain::reading_for(
            Samples::boxed(Some(LEN)),
            SystemTime::UNIX_EPOCH,
            None,
            std::time::Duration::from_millis(200),
        );
        let answer = tokio::spawn(async move { send_answer(drain, one_byte_each, &tx).await });
        let mut got = 0;
        while let Some(chunk) = rx.recv().await {
            got += chunk.unwrap().len();
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(answer.await.unwrap());
        assert_eq!(got, LEN);
    }
}

#[cfg(test)]
mod tests {
    use super::requested_pv;

    /// A request names its PV and post-processor as Java reads them.
    #[test]
    fn a_request_names_its_pv_and_post_processor_as_java_reads_them() {
        let named = |pv, pp| requested_pv(pv, pp).unwrap();
        let pv = |name: &str, pp: Option<&str>| (name.to_string(), pp.map(str::to_string));
        assert_eq!(named("PV:A", None), pv("PV:A", None));
        assert_eq!(named("PV:A", Some(" ")), pv("PV:A", None));
        assert_eq!(named("PV:A", Some("max_60")), pv("PV:A", Some("max_60")));
        assert_eq!(named("mean_600(PV:A)", None), pv("PV:A", Some("mean_600")));
        assert_eq!(
            named("mean(PV:A,600)", Some("max_60")),
            pv("PV:A", Some("mean_600"))
        );
        assert!(requested_pv("mean(PV:A", None).is_err());
        assert!(requested_pv("mean()", None).is_err());
    }
}
