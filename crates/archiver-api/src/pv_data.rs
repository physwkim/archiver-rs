use std::time::SystemTime;

use axum::Router;
use axum::extract::{OriginalUri, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio_stream::wrappers::ReceiverStream;

use archiver_core::retrieval::postprocessors::statistics::{Stat, Summary};
use archiver_core::retrieval::query::{Leading, TwoWeekRawProcessor, parse_post_processor};
use archiver_core::retrieval::time::{instant_or, request_window};
use archiver_core::storage::traits::EventStream;
use archiver_core::types::{ArchiverSample, ArchiverValue, EventStreamDesc};

use crate::AppState;
use crate::errors::ApiError;

/// Maximum number of samples a single retrieval request can return.
const MAX_RETRIEVAL_LIMIT: usize = 1_000_000;

/// Try to proxy a data request to the correct cluster peer.
/// Returns Some(Response) if proxied, None if should handle locally.
async fn try_cluster_proxy(
    state: &AppState,
    pv_name: &str,
    path: &str,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
) -> Option<Response> {
    // Don't proxy if already proxied (circular prevention).
    if headers.get("X-Archiver-Proxied").is_some() {
        return None;
    }

    // Don't proxy if no cluster configured.
    let cluster = state.cluster.as_ref()?;

    // Don't proxy if PV is local.
    if state.pv_query.get_pv(pv_name).ok().flatten().is_some() {
        return None;
    }

    // Resolve the peer that archives this PV.
    let resolved = cluster.resolve_peer(pv_name).await?;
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
            resolved.retrieval_url.trim_end_matches('/'),
            path.trim_start_matches('/')
        );
        if !qs.is_empty() {
            location.push('?');
            location.push_str(qs);
        }
        return axum::http::Response::builder()
            .status(axum::http::StatusCode::FOUND)
            .header(axum::http::header::LOCATION, location)
            .body(axum::body::Body::empty())
            .ok();
    }

    match cluster
        .proxy_retrieval(&resolved.retrieval_url, path, qs)
        .await
    {
        Ok(resp) => Some(resp),
        Err(e) => {
            tracing::warn!(pv = pv_name, "Cluster proxy failed: {e}");
            None
        }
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
    crate::pv_input::PvListInput(pvs): crate::pv_input::PvListInput,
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
        for pv in pvs {
            let canonical = alias_map.get(&pv).cloned().unwrap_or_else(|| pv.clone());
            if local_set.contains(&canonical) {
                local_pvs.push(pv);
                continue;
            }
            match cluster.resolve_peer(&canonical).await {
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
        let canonical = state
            .pv_query
            .canonical_name(&pv)
            .unwrap_or_else(|_| pv.clone());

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
                    "secs": s
                        .timestamp
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs(),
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
struct GetDataParams {
    pv: String,
    from: Option<String>,
    to: Option<String>,
    limit: Option<usize>,
    /// When "true", applies TwoWeekRaw policy (raw for last 2 weeks,
    /// sparsified for older data). Compatible with Java Archiver Appliance.
    usereduced: Option<String>,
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
}

/// Parse PV specification: optionally "postprocessor(pvname)" or just "pvname".
fn parse_pv_spec(spec: &str) -> (String, Option<String>) {
    if let Some(paren_pos) = spec.find('(')
        && spec.ends_with(')')
    {
        let pp = &spec[..paren_pos];
        let pv = &spec[paren_pos + 1..spec.len() - 1];
        return (pv.to_string(), Some(pp.to_string()));
    }
    (spec.to_string(), None)
}

/// Parsed retrieval parameters shared across all getData endpoints.
struct RetrievalParams {
    /// Canonical (alias-resolved) name used for storage / cluster lookup.
    pv_name: String,
    /// Original name as the client sent it. Echoed in `meta.name` so
    /// callers that match request → response by name still succeed
    /// when querying via an alias (Java parity, d54fbdc6 / 6ac139d0).
    requested_name: String,
    pp_spec: Option<String>,
    use_reduced: bool,
    start: SystemTime,
    end: SystemTime,
    limit: Option<usize>,
}

/// If the requested PV is an alias, return its target. Falls back to the input
/// on errors so proxying can still route to a peer that may know the name.
fn resolve_alias(state: &AppState, name: &str) -> String {
    state
        .pv_query
        .canonical_name(name)
        .unwrap_or_else(|_| name.to_string())
}

/// Build the EventStream for a retrieval request, applying failover merge if
/// configured. The post-processor (if any) runs on the merged stream, so
/// peer samples are summarised together with local ones rather than each
/// side being summarised independently and then mixed.
async fn build_retrieval_stream(
    state: &AppState,
    rp: &RetrievalParams,
    headers: &HeaderMap,
) -> anyhow::Result<Box<dyn archiver_core::storage::traits::EventStream>> {
    use archiver_core::retrieval::merge::MergedEventStream;
    use archiver_core::retrieval::query::{query_data, up_to};

    let post = resolve_post_processor(rp);

    // A peer's own failover fetch is answered from local storage alone;
    // two archivers naming each other as peers would fetch without end.
    let failover = state
        .failover
        .as_ref()
        .filter(|_| !headers.contains_key("X-Archiver-Failover"));
    let Some(failover) = failover else {
        return query_data(state.storage.as_ref(), &rp.pv_name, rp.start, rp.end, post).await;
    };

    // Fetch local + each peer as raw streams (no post-processing yet).
    let local = query_data(state.storage.as_ref(), &rp.pv_name, rp.start, rp.end, None).await?;
    let mut streams: Vec<Box<dyn archiver_core::storage::traits::EventStream>> = vec![local];

    for peer in &failover.peers {
        match fetch_peer_raw_stream(peer, &rp.pv_name, rp.start, rp.end, failover.timeout).await {
            Ok(s) => {
                streams.push(s);
                metrics::counter!(
                    "archiver_failover_peer_fetch_total",
                    "result" => "ok",
                )
                .increment(1);
            }
            Err(e) => {
                tracing::warn!(peer, pv = rp.pv_name, "Failover peer fetch failed: {e}");
                metrics::counter!(
                    "archiver_failover_peer_fetch_total",
                    "result" => "error",
                )
                .increment(1);
            }
        }
    }

    let desc = streams[0].description().clone();
    let merged = up_to(Box::new(MergedEventStream::new(desc, streams)), rp.end);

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

/// Parse and validate common retrieval parameters; the reason when the
/// window is not one.
fn parse_retrieval_params(params: &GetDataParams) -> Result<RetrievalParams, ApiError> {
    let (pv_name, pp_spec) = parse_pv_spec(&params.pv);
    let (start, end) = request_window(params.from.as_deref(), params.to.as_deref())
        .map_err(ApiError::BadRequest)?;
    let limit = Some(
        params
            .limit
            .unwrap_or(MAX_RETRIEVAL_LIMIT)
            .min(MAX_RETRIEVAL_LIMIT),
    );
    let use_reduced = params
        .usereduced
        .as_deref()
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    // Java parity (3f2ea60): strip protocol prefix (`ca://`, `pva://`) and
    // trailing `.VAL` from the lookup name so a Phoebus / CSS request with
    // a protocol-qualified name resolves to the bare-name registry entry.
    // The original requested name is preserved for response echo.
    let lookup_name = archiver_core::registry::normalize_pv_name(&pv_name).to_string();
    Ok(RetrievalParams {
        requested_name: pv_name,
        pv_name: lookup_name,
        pp_spec,
        use_reduced,
        start,
        end,
        limit,
    })
}

/// Resolve the post-processor for a retrieval request.
/// Priority: explicit PV spec (e.g. `mean_600(PV)`) > usereduced toggle > none.
///
/// `optimized_N` is handled specially here because it needs the time range
/// to calculate the bin interval: interval = (end - start) / N.
fn resolve_post_processor(
    rp: &RetrievalParams,
) -> Option<Box<dyn archiver_core::storage::traits::PostProcessor>> {
    if let Some(ref spec) = rp.pp_spec {
        if let Some(num_bins) = spec
            .strip_prefix("optimized_")
            .and_then(|s| s.parse::<u64>().ok())
        {
            let range_secs = rp
                .end
                .duration_since(rp.start)
                .unwrap_or_default()
                .as_secs();
            let interval = range_secs.checked_div(num_bins).unwrap_or(1).max(1);
            return Some(Box::new(Summary::new(
                Stat::Mean,
                interval,
                rp.start,
                rp.end,
            )));
        }
        return parse_post_processor(spec, rp.start, rp.end);
    }
    if rp.use_reduced {
        return Some(Box::new(TwoWeekRawProcessor));
    }
    None
}

fn sample_to_json(s: &ArchiverSample) -> JsonSample {
    let dt = DateTime::<Utc>::from(s.timestamp);
    JsonSample {
        secs: dt.timestamp(),
        nanos: dt.timestamp_subsec_nanos() as i32,
        val: archiver_value_to_json_v4(&s.value),
        severity: s.severity,
        status: s.status,
    }
}

/// A CSV row as Java's `SinglePVCSVResponse.consumeEvent` writes it
/// (l.32-38): epoch seconds, value, severity, status, nanoseconds.
fn sample_to_csv_row(s: &ArchiverSample) -> String {
    let dt = DateTime::<Utc>::from(s.timestamp);
    format!(
        "{},{},{},{},{}\n",
        dt.timestamp(),
        java_text(&s.value),
        s.severity,
        s.status,
        dt.timestamp_subsec_nanos(),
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

/// Maximum time a single retrieval query may run before being terminated.
const RETRIEVAL_DEADLINE_SECS: u64 = 300;

/// Batch size for draining samples through the channel.
/// Sending batches instead of individual samples reduces channel overhead.
const DRAIN_BATCH_SIZE: usize = 256;

/// Batches the store may read ahead of the client; past them it waits.
const DRAIN_QUEUE_BATCHES: usize = 64;

fn retrieval_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + std::time::Duration::from_secs(RETRIEVAL_DEADLINE_SECS)
}

/// Iterate an EventStream, sending batches of samples through the channel:
/// those [`Leading`] lets out. Runs synchronously (EventStream::next_event
/// is sync) inside spawn_blocking. Ends at the deadline, reading or
/// waiting on the client, so it cannot hold a blocking thread longer.
fn drain_stream(
    mut stream: Box<dyn EventStream>,
    start: SystemTime,
    limit: Option<usize>,
    tx: tokio::sync::mpsc::Sender<Vec<ArchiverSample>>,
    deadline: tokio::time::Instant,
) {
    let runtime = tokio::runtime::Handle::current();
    // A client that stops reading holds this thread only until the
    // deadline; `Err` once the answer ends.
    let send = |batch| match runtime.block_on(tokio::time::timeout_at(deadline, tx.send(batch))) {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(()),
        Err(_) => {
            tracing::warn!("Retrieval deadline exceeded waiting on the client, ending response");
            Err(())
        }
    };
    let mut count = 0usize;
    let mut batch = Vec::with_capacity(DRAIN_BATCH_SIZE);
    let mut leading = Leading::new(start);
    // Whether the answer goes on: not once it ended (`Err`) or `limit`
    // samples went out.
    let push = |sample, batch: &mut Vec<ArchiverSample>, count: &mut usize| {
        batch.push(sample);
        *count += 1;
        if batch.len() >= DRAIN_BATCH_SIZE {
            send(std::mem::replace(
                batch,
                Vec::with_capacity(DRAIN_BATCH_SIZE),
            ))?;
        }
        Ok(limit.is_none_or(|max| *count < max))
    };

    'stream: loop {
        let sample = match stream.next_event() {
            Ok(Some(sample)) => sample,
            Ok(None) => break,
            Err(e) => {
                tracing::warn!(
                    pv = stream.description().pv_name,
                    "Retrieval stopped: {e:#}"
                );
                break;
            }
        };
        for sample in leading.admit(sample).into_iter().flatten() {
            match push(sample, &mut batch, &mut count) {
                Ok(true) => {}
                Ok(false) => break 'stream,
                Err(()) => return,
            }
        }
        // Check deadline every 10k samples to avoid excessive clock reads.
        if count.is_multiple_of(10_000) && tokio::time::Instant::now() > deadline {
            tracing::warn!(count, "Retrieval deadline exceeded, truncating response");
            break;
        }
    }
    if let Some(sample) = leading.finish()
        && push(sample, &mut batch, &mut count).is_err()
    {
        return;
    }

    // Send remaining samples.
    if !batch.is_empty() {
        let _ = send(batch);
    }
}

async fn get_data_json(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Query(params): Query<GetDataParams>,
) -> Response {
    let mut rp = match parse_retrieval_params(&params) {
        Ok(rp) => rp,
        Err(e) => return e.into_response(),
    };
    rp.pv_name = resolve_alias(&state, &rp.pv_name);

    if let Some(resp) =
        try_cluster_proxy(&state, &rp.pv_name, "data/getData.json", &headers, &uri).await
    {
        return resp;
    }

    let stream = match build_retrieval_stream(&state, &rp, &headers).await {
        Ok(s) => s,
        Err(e) => {
            return ApiError::internal(e).into_response();
        }
    };

    let start = rp.start;
    let limit = rp.limit;

    // Stream JSON: [{"meta":...,"data":[sample,sample,...]}]
    // Use larger channel buffer (512) to reduce backpressure stalls.
    let (chunk_tx, chunk_rx) = tokio::sync::mpsc::channel::<Result<String, std::io::Error>>(512);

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
        if chunk_tx.send(Ok(header)).await.is_err() {
            return;
        }

        // Drain the EventStream in batches via a blocking task.
        let (sample_tx, mut sample_rx) = tokio::sync::mpsc::channel(DRAIN_QUEUE_BATCHES);
        tokio::task::spawn_blocking(move || {
            drain_stream(stream, start, limit, sample_tx, retrieval_deadline());
        });

        // Serialize batches of samples into a single String chunk to reduce
        // per-sample allocation and channel overhead.
        let mut first = true;
        let mut buf = String::with_capacity(32 * 1024);
        while let Some(batch) = sample_rx.recv().await {
            buf.clear();
            for sample in &batch {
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
            if !buf.is_empty() && chunk_tx.send(Ok(buf.clone())).await.is_err() {
                break;
            }
        }

        let _ = chunk_tx.send(Ok("]}]".to_string())).await;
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
    let mut rp = match parse_retrieval_params(&params) {
        Ok(rp) => rp,
        Err(e) => return e.into_response(),
    };
    rp.pv_name = resolve_alias(&state, &rp.pv_name);

    if let Some(resp) =
        try_cluster_proxy(&state, &rp.pv_name, "data/getData.csv", &headers, &uri).await
    {
        return resp;
    }

    let stream = match build_retrieval_stream(&state, &rp, &headers).await {
        Ok(s) => s,
        Err(e) => {
            return ApiError::internal(e).into_response();
        }
    };

    let start = rp.start;
    let limit = rp.limit;

    let (chunk_tx, chunk_rx) = tokio::sync::mpsc::channel::<Result<String, std::io::Error>>(512);

    tokio::spawn(async move {
        let (sample_tx, mut sample_rx) = tokio::sync::mpsc::channel(DRAIN_QUEUE_BATCHES);
        tokio::task::spawn_blocking(move || {
            drain_stream(stream, start, limit, sample_tx, retrieval_deadline());
        });

        let mut buf = String::with_capacity(32 * 1024);
        while let Some(batch) = sample_rx.recv().await {
            buf.clear();
            for sample in &batch {
                buf.push_str(&sample_to_csv_row(sample));
            }
            if !buf.is_empty() && chunk_tx.send(Ok(buf.clone())).await.is_err() {
                return;
            }
        }
        // SinglePVCSVResponse.close (l.46-49) ends the answer with an
        // empty line.
        let _ = chunk_tx.send(Ok("\n".to_string())).await;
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
    let mut rp = match parse_retrieval_params(&params) {
        Ok(rp) => rp,
        Err(e) => return e.into_response(),
    };
    rp.pv_name = resolve_alias(&state, &rp.pv_name);

    if let Some(resp) =
        try_cluster_proxy(&state, &rp.pv_name, "data/getData.raw", &headers, &uri).await
    {
        return resp;
    }

    let stream = match build_retrieval_stream(&state, &rp, &headers).await {
        Ok(s) => s,
        Err(e) => {
            return ApiError::internal(e).into_response();
        }
    };
    let desc = stream.description().clone();

    let start = rp.start;
    let limit = rp.limit;

    let (chunk_tx, chunk_rx) = tokio::sync::mpsc::channel::<Result<Vec<u8>, std::io::Error>>(64);

    // Echo the user-supplied name in every PayloadInfo header (Java
    // parity, F-12 d54fbdc6 / 6ac139d0): a client that asked by an alias
    // matches request → response by it.
    let pv_name = rp.requested_name;
    tokio::spawn(async move {
        let (sample_tx, mut sample_rx) = tokio::sync::mpsc::channel(DRAIN_QUEUE_BATCHES);
        tokio::task::spawn_blocking(move || {
            drain_stream(stream, start, limit, sample_tx, retrieval_deadline());
        });

        let mut last_header = None;
        while let Some(batch) = sample_rx.recv().await {
            let mut buf = Vec::with_capacity(32 * 1024);
            for sample in &batch {
                if let Some(lines) = raw_lines(&desc, &pv_name, sample, &mut last_header) {
                    buf.extend(lines);
                }
            }
            if !buf.is_empty() && chunk_tx.send(Ok(buf)).await.is_err() {
                break;
            }
        }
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
mod drain_tests {
    use super::*;
    use archiver_core::types::{ArchDbType, ArchiverValue, EventStreamDesc};

    struct Endless(EventStreamDesc);

    impl EventStream for Endless {
        fn description(&self) -> &EventStreamDesc {
            &self.0
        }

        fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
            Ok(Some(ArchiverSample::new(
                SystemTime::now(),
                ArchiverValue::ScalarDouble(1.0),
            )))
        }
    }

    /// A client that stops reading holds the drain only until the
    /// deadline.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_client_that_stops_reading_ends_the_drain_at_the_deadline() {
        let (tx, _unread) = tokio::sync::mpsc::channel(1);
        let stream = Box::new(Endless(EventStreamDesc {
            pv_name: "DRAIN:PV".to_string(),
            db_type: ArchDbType::ScalarDouble,
            year: 2024,
            element_count: Some(1),
            headers: Vec::new(),
        }));
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(200);
        let drain = tokio::task::spawn_blocking(move || {
            drain_stream(stream, SystemTime::UNIX_EPOCH, None, tx, deadline)
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), drain)
            .await
            .expect("the drain ended at its deadline")
            .unwrap();
    }
}
