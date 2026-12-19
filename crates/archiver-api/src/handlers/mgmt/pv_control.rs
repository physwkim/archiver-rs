use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use archiver_core::registry::{Archived, RequestedSampling};

use crate::AppState;
use crate::dto::mgmt::*;
use crate::errors::ApiError;
use crate::pv_input::{PvListInput, parse_archive_pv_list};
use crate::services::traits::RemoteStatusOutcomeDto;

use super::{forward_all_peer_batches, route_pvs, try_mgmt_dispatch};

/// The request goes as the client sent it: the peer reads the protocol
/// from the name's prefix, and tells an explicit sampling request from
/// a fallback by whether a period is present.
fn peer_archive_request(req: &ArchivePvRequest) -> serde_json::Value {
    serde_json::json!({
        "pv": req.pv,
        "samplingmethod": req.sampling_method,
        "samplingperiod": req.sampling_period,
    })
}

pub(super) const PEER_SILENT: &str =
    "a cluster peer did not answer whether it archives this PV; not archived here";

/// Refuse to give `pv` a row here while a peer archives it or holds a
/// request for it, or one that might did not answer: the name would
/// have two owners.
pub(super) async fn refuse_claimed_elsewhere(state: &AppState, pv: &str) -> Result<(), ApiError> {
    let Some(cluster) = state.cluster.as_ref() else {
        return Ok(());
    };
    claim_refused(pv, cluster.remote_pv_status_detailed(pv).await).map_err(ApiError::Conflict)
}

/// Refuse a new alias `alias` of `pv` while a peer holds a name it would
/// have this appliance answer for, or one that might did not answer.
/// Asked holding both, so that neither moves to a peer meanwhile.
pub(super) async fn refuse_alias_claimed_elsewhere(
    state: &AppState,
    alias: &str,
    pv: &str,
) -> Result<(), ApiError> {
    // A row here is add_alias's to refuse, unless it is this alias
    // already; the peers answer for the rest, as Java refuses an alias
    // name any appliance has a PV of.
    if state.pv_query.get_pv(alias).ok().flatten().is_some() {
        return Ok(());
    }
    let names = claims(state, alias, Some(pv), &[])?;
    refuse_any_claimed_elsewhere(state, names).await
}

/// The names a row `pv` has this appliance answer for, as getPVStatus
/// finds them (`requested_here`): its own and `NAME.FIELD` for each field
/// archived under it, with, for a PV, each of its aliases, and for an
/// alias, its target's fields.
pub(super) fn claims(
    state: &AppState,
    pv: &str,
    alias_for: Option<&str>,
    archive_fields: &[String],
) -> Result<std::collections::BTreeSet<String>, ApiError> {
    let q = state.pv_query.as_ref();
    let (names, fields) = match alias_for {
        Some(target) => {
            let target = q.get_pv(target).map_err(ApiError::internal)?;
            (
                vec![pv.to_string()],
                target.map(|r| r.archive_fields).unwrap_or_default(),
            )
        }
        None => {
            let mut names = vec![pv.to_string()];
            names.extend(q.aliases_for(pv).map_err(ApiError::internal)?);
            (names, archive_fields.to_vec())
        }
    };
    Ok(names
        .iter()
        .flat_map(|n| {
            std::iter::once(n.clone()).chain(fields.iter().map(move |f| format!("{n}.{f}")))
        })
        .collect())
}

/// Refuse while a peer claims any of `names`, or one that might did not
/// answer: this appliance answering them too would make a second owner.
pub(super) async fn refuse_any_claimed_elsewhere(
    state: &AppState,
    names: impl IntoIterator<Item = String>,
) -> Result<(), ApiError> {
    let Some(cluster) = state.cluster.as_ref() else {
        return Ok(());
    };
    let names: Vec<String> = names.into_iter().collect();
    if names.is_empty() {
        return Ok(());
    }
    let outcomes = cluster.remote_pv_statuses_detailed(&names).await;
    names
        .iter()
        .zip(outcomes)
        .try_for_each(|(name, outcome)| claim_refused(name, outcome))
        .map_err(ApiError::Conflict)
}

/// The refusal of a name the peers' `outcome` says another appliance
/// holds, or might.
pub(super) fn claim_refused(pv: &str, outcome: RemoteStatusOutcomeDto) -> Result<(), String> {
    match outcome {
        RemoteStatusOutcomeDto::NotArchived => Ok(()),
        RemoteStatusOutcomeDto::Found(_) => {
            Err(format!("PV {pv} is already archived on another appliance"))
        }
        RemoteStatusOutcomeDto::ApplianceDown => Err(format!("PV {pv}: {PEER_SILENT}")),
    }
}

/// Whether this appliance archives `pv` or holds a request for it: Java's
/// ArchivePVAction answers "Already submitted" then, before it looks
/// elsewhere. The answer must not wait for the PV's op lock, for a
/// reassign that holds it would leave the PV to be archived here again.
fn held_here(state: &AppState, pv: &str) -> bool {
    matches!(state.pv_query.get_pv(pv), Ok(Some(_))) || state.archiver_query.archive_requested(pv)
}

/// POST /mgmt/bpl/archivePV
///
/// Accepts either a JSON object `{"pv":"..."}` for single PV, or a JSON
/// array / newline-delimited body for bulk archiving.
pub async fn archive_pv(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let body_str = match String::from_utf8(body.to_vec()) {
        Ok(s) => s,
        Err(_) => return ApiError::BadRequest("Invalid UTF-8 body".to_string()).into_response(),
    };

    match serde_json::from_str::<serde_json::Value>(&body_str) {
        Ok(serde_json::Value::Object(_)) => {
            let req = match serde_json::from_str::<ArchivePvRequest>(&body_str) {
                Ok(r) => r,
                Err(e) => {
                    return ApiError::BadRequest(format!("Invalid archive request: {e}"))
                        .into_response();
                }
            };
            let Some(pv) = req.pv.as_deref() else {
                return ApiError::BadRequest("pv is required".to_string()).into_response();
            };
            let requested = match req.requested_sampling() {
                Ok(r) => r,
                Err(e) => return ApiError::BadRequest(e).into_response(),
            };
            let (protocol, pv) = archiver_core::registry::parse_pv_with_protocol(pv);
            return archive_single_pv(&state, pv, &req, &requested, protocol, &headers).await;
        }
        Ok(serde_json::Value::Array(items)) if items.iter().any(|v| v.is_object()) => {
            let reqs: Vec<ArchivePvRequest> =
                match serde_json::from_value(serde_json::Value::Array(items)) {
                    Ok(r) => r,
                    Err(e) => {
                        return ApiError::BadRequest(format!("Invalid archive request: {e}"))
                            .into_response();
                    }
                };
            // Don't normalize away the `pva://` / `ca://` prefix here — the
            // bulk handler re-parses the raw name with `parse_pv_with_protocol`
            // so protocol info survives as far as the engine.
            let reqs: Vec<_> = reqs.into_iter().filter(|r| r.pv.is_some()).collect();
            if reqs.is_empty() {
                return ApiError::BadRequest("No PVs specified".to_string()).into_response();
            }
            return bulk_archive_requests(&state, &reqs, &headers).await;
        }
        _ => {}
    }

    // Fallback: plain PV list (string array or newline-delimited).
    let pvs = parse_archive_pv_list(&body_str);
    if pvs.is_empty() {
        return ApiError::BadRequest("No PVs specified".to_string()).into_response();
    }
    let reqs: Vec<_> = pvs
        .into_iter()
        .map(|pv| ArchivePvRequest {
            pv: Some(pv),
            sampling_period: None,
            sampling_method: None,
            appliance: None,
        })
        .collect();
    bulk_archive_requests(&state, &reqs, &headers).await
}

/// GET /mgmt/bpl/archivePV?pv=A,B&samplingperiod=..&samplingmethod=..
pub async fn archive_pv_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ArchivePvRequest>,
) -> Response {
    let Some(spec) = q.pv.as_deref() else {
        return ApiError::BadRequest("pv is required".to_string()).into_response();
    };
    let reqs: Vec<ArchivePvRequest> = spec
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|pv| ArchivePvRequest {
            pv: Some(pv.to_string()),
            ..q.clone()
        })
        .collect();
    if reqs.is_empty() {
        return ApiError::BadRequest("No PVs specified".to_string()).into_response();
    }
    bulk_archive_requests(&state, &reqs, &headers).await
}

/// Process a batch of archive requests, distributing to peers by appliance.
async fn bulk_archive_requests(
    state: &AppState,
    reqs: &[ArchivePvRequest],
    headers: &HeaderMap,
) -> Response {
    let is_proxied = headers.get("X-Archiver-Proxied").is_some();
    let mut results = Vec::with_capacity(reqs.len());

    // The other appliance an entry is aimed at; an entry aimed at none is
    // answered here, as archive_single_pv answers it.
    let aimed_at = |req: &ArchivePvRequest| -> Option<String> {
        let cluster = state.cluster.as_ref().filter(|_| !is_proxied)?;
        req.appliance
            .clone()
            .filter(|name| name != cluster.identity_name())
    };
    let names: Vec<&str> = reqs
        .iter()
        .filter(|req| aimed_at(req).is_none())
        .filter_map(|req| req.pv.as_deref())
        .map(|raw| archiver_core::registry::parse_pv_with_protocol(raw).1)
        .collect();
    let held: std::collections::HashSet<&str> = names
        .iter()
        .copied()
        .filter(|pv| held_here(state, pv))
        .collect();
    let mut elsewhere = std::collections::HashMap::new();
    if !is_proxied && let Some(ref cluster) = state.cluster {
        let asked: Vec<String> = names
            .iter()
            .filter(|pv| !held.contains(*pv))
            .map(|pv| pv.to_string())
            .collect();
        let outcomes = cluster.remote_pv_statuses_detailed(&asked).await;
        elsewhere.extend(asked.into_iter().zip(outcomes));
    }

    // Group requests by target: None = local, Some(name) = peer appliance.
    let mut local_reqs = Vec::new();
    let mut peer_batches: std::collections::HashMap<String, Vec<&ArchivePvRequest>> =
        std::collections::HashMap::new();

    for req in reqs {
        let Some(pv_raw) = req.pv.as_deref() else {
            continue;
        };
        let (protocol, pv) = archiver_core::registry::parse_pv_with_protocol(pv_raw);
        let target = aimed_at(req);
        if target.is_none() && held.contains(pv) {
            results.push(BulkResult {
                pv_name: pv.to_string(),
                status: "Already submitted".to_string(),
            });
            continue;
        }
        let requested = match req.requested_sampling() {
            Ok(r) => r,
            Err(e) => {
                results.push(BulkResult {
                    pv_name: pv.to_string(),
                    status: format!("Failed to archive: {e}"),
                });
                continue;
            }
        };

        if target.is_none()
            && let Some(outcome) = elsewhere.get(pv)
        {
            let refusal = match outcome {
                RemoteStatusOutcomeDto::NotArchived => None,
                RemoteStatusOutcomeDto::Found(_) => Some("Already archived on peer".to_string()),
                RemoteStatusOutcomeDto::ApplianceDown => Some(PEER_SILENT.to_string()),
            };
            if let Some(status) = refusal {
                results.push(BulkResult {
                    pv_name: pv.to_string(),
                    status,
                });
                continue;
            }
        }

        match target {
            Some(peer_name) => {
                peer_batches.entry(peer_name).or_default().push(req);
            }
            None => local_reqs.push((pv, requested, protocol)),
        }
    }

    // Archive local PVs.
    for (pv, requested, protocol) in local_reqs {
        let status = match state
            .archiver_cmd
            .archive_pv(pv, &requested, protocol)
            .await
        {
            Ok(Archived::Started | Archived::Kept) => "Archive request submitted".to_string(),
            Ok(Archived::AlreadySubmitted) => "Already submitted".to_string(),
            Err(e) => {
                tracing::warn!(pv, "Failed to archive: {e}");
                format!("Failed to archive: {e}")
            }
        };
        results.push(BulkResult {
            pv_name: pv.to_string(),
            status,
        });
    }

    // Forward batches to peers.
    if let Some(ref cluster) = state.cluster {
        for (peer_name, batch) in &peer_batches {
            let peer = match cluster.find_peer_by_name(peer_name) {
                Some(p) => p,
                None => {
                    for req in batch {
                        results.push(BulkResult {
                            pv_name: req.pv.clone().unwrap_or_default(),
                            status: format!("Appliance '{peer_name}' not found in cluster"),
                        });
                    }
                    continue;
                }
            };

            let peer_body: Vec<serde_json::Value> =
                batch.iter().map(|req| peer_archive_request(req)).collect();

            let json = match serde_json::to_string(&peer_body) {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!("Failed to serialize peer batch: {e}");
                    for req in batch {
                        results.push(BulkResult {
                            pv_name: req.pv.clone().unwrap_or_default(),
                            status: "Failed to serialize request".to_string(),
                        });
                    }
                    continue;
                }
            };
            let bytes = axum::body::Bytes::from(json);
            match cluster
                .proxy_mgmt_post(&peer.mgmt_url, "archivePV", bytes)
                .await
            {
                Ok(resp) => {
                    let status_code = resp.status();
                    let body_bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                        .await
                        .unwrap_or_default();
                    if let Ok(peer_results) = serde_json::from_slice::<Vec<BulkResult>>(&body_bytes)
                    {
                        results.extend(peer_results);
                    } else {
                        let raw = String::from_utf8_lossy(&body_bytes);
                        let msg = super::truncate_for_display(&raw, 200);
                        for req in batch {
                            results.push(BulkResult {
                                pv_name: req.pv.clone().unwrap_or_default(),
                                status: format!("Peer {peer_name} error ({status_code}): {msg}"),
                            });
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(peer_name, "Failed to forward archive batch: {e}");
                    for req in batch {
                        results.push(BulkResult {
                            pv_name: req.pv.clone().unwrap_or_default(),
                            status: format!("Failed to forward to {peer_name}"),
                        });
                    }
                }
            }
        }
    }

    axum::Json(results).into_response()
}

async fn archive_single_pv(
    state: &AppState,
    pv: &str,
    req: &ArchivePvRequest,
    requested: &RequestedSampling,
    protocol: archiver_core::registry::RequestedProtocol,
    headers: &HeaderMap,
) -> Response {
    let appliance = req.appliance.as_deref();
    let is_proxied = headers.get("X-Archiver-Proxied").is_some();

    // Refuse to archive PVs whose name already exists as an alias — the user
    // should archive the target PV directly. (Aliases are added with addAlias
    // after archiving the real PV.)
    if let Ok(Some(target)) = state
        .pv_query
        .canonical_name(pv)
        .map(|c| if c != pv { Some(c) } else { None })
    {
        return ApiError::Conflict(format!(
            "'{pv}' is an alias for '{target}'; archive the target PV instead",
        ))
        .into_response();
    }

    if !is_proxied
        && let Some(target) = appliance
        && let Some(ref cluster) = state.cluster
        && target != cluster.identity_name()
    {
        if let Some(peer) = cluster.find_peer_by_name(target) {
            let bytes = axum::body::Bytes::from(peer_archive_request(req).to_string());
            return match cluster
                .proxy_mgmt_post(&peer.mgmt_url, "archivePV", bytes)
                .await
            {
                Ok(resp) => resp,
                Err(e) => ApiError::bad_gateway(e).into_response(),
            };
        }
        return ApiError::NotFound(format!("Appliance '{target}' not found in cluster"))
            .into_response();
    }

    if held_here(state, pv) {
        return crate::usecases::archive_pv::already_submitted(pv).into_response();
    }

    if !is_proxied && let Err(e) = refuse_claimed_elsewhere(state, pv).await {
        return e.into_response();
    }

    match crate::usecases::archive_pv::archive_pv(
        state.archiver_cmd.as_ref(),
        pv,
        requested,
        protocol,
    )
    .await
    {
        Ok(msg) => msg.into_response(),
        Err(e) => e.into_response(),
    }
}

// --- Single pause/resume (GET with ?pv=) ---

pub async fn pause_archiving_pv(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<PausePvParams>,
) -> Result<impl IntoResponse, ApiError> {
    // Java parity (289c603): a `?pv=` value containing `,`, `*`, or `?`
    // is multi-PV — expand against the registry and dispatch through the
    // cluster-aware bulk path so peer-owned PVs in the result are
    // forwarded rather than silently no-op'd.
    if has_multi_pv_chars(&params.pv) {
        let pvs = expand_pv_spec(&state, &params.pv).await;
        let pvs = RealPvNames::resolve(&state, &pvs)?;
        return Ok(pause_pvs_bulk(&state, &headers, pvs).await);
    }
    let canonical = super::resolve_canonical(&state, &params.pv);
    let qs = format!("pv={}", urlencoding::encode(&canonical));
    if let Some(resp) =
        try_mgmt_dispatch(&state, &canonical, "pauseArchivingPV", &qs, &headers).await
    {
        return Ok(resp);
    }
    crate::usecases::pause_resume::pause_pv(
        state.pv_query.as_ref(),
        state.archiver_cmd.as_ref(),
        &canonical,
    )
    .await?;
    // Java parity (92db337): consolidate STS/MTS into LTS so the paused
    // PV's data isn't stranded mid-tier with no further migrations.
    consolidate_on_pause(&state, &canonical).await;
    Ok(format!("Successfully paused PV {canonical}").into_response())
}

/// Java parity (289c603): the GET pause/resume entry treats `?pv=` as
/// a list when it carries comma or glob metacharacters.
fn has_multi_pv_chars(s: &str) -> bool {
    s.contains([',', '*', '?'])
}

/// Expand a comma-separated, optionally-globbed `pv=` value into a
/// concrete list of PV names. When cluster mode is on, glob tokens
/// also probe peers via `aggregate_matching_pvs` so an operator
/// typing `?pv=PREFIX:*` against the cluster sees every matching PV
/// — `pause_pvs_bulk` then routes each name to its owning appliance.
async fn expand_pv_spec(state: &AppState, spec: &str) -> Vec<String> {
    let mut out: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for tok in spec.split(',') {
        let tok = tok.trim();
        if tok.is_empty() {
            continue;
        }
        if tok.contains(['*', '?']) {
            if let Ok(matches) = state.pv_query.matching_pvs_expanded(tok) {
                out.extend(matches);
            }
            if let Some(ref cluster) = state.cluster {
                out.extend(cluster.aggregate_matching_pvs(tok).await);
            }
        } else {
            out.insert(tok.to_string());
        }
    }
    out.into_iter().collect()
}

/// The names a bulk pause, resume or delete acts on: each requested name
/// mapped to the real PV it denotes, as Java does before dispatching
/// (BulkPauseResumeUtils.java:103-113, DeletePV.java:84-88).
struct RealPvNames(Vec<String>);

impl RealPvNames {
    fn resolve(state: &AppState, requested: &[String]) -> Result<Self, ApiError> {
        let aliases: std::collections::HashMap<String, String> = state
            .pv_query
            .all_aliases()
            .map_err(ApiError::internal)?
            .into_iter()
            .collect();
        let mut seen = std::collections::HashSet::new();
        Ok(Self(
            requested
                .iter()
                .map(|pv| {
                    let pv = archiver_core::registry::normalize_pv_name(pv.trim());
                    aliases.get(pv).cloned().unwrap_or_else(|| pv.to_string())
                })
                .filter(|pv| seen.insert(pv.clone()))
                .collect(),
        ))
    }
}

/// Cluster-aware bulk pause used by both the GET-with-glob entry and
/// the POST bulk handler. Routes through `route_pvs` so peer-owned PVs
/// in the input are forwarded to their owning appliance instead of
/// being silently no-op'd locally.
async fn pause_pvs_bulk(
    state: &AppState,
    headers: &HeaderMap,
    RealPvNames(pvs): RealPvNames,
) -> Response {
    let is_proxied = headers.get("X-Archiver-Proxied").is_some();
    let super::Routed {
        local: local_pvs,
        remote: remote_batches,
        silent,
    } = super::route_pvs(state, &pvs, is_proxied).await;
    let mut results = Vec::with_capacity(pvs.len());
    if let Some(ref cluster) = state.cluster {
        results.extend(
            super::forward_all_peer_batches(cluster.as_ref(), remote_batches, "pauseArchivingPV")
                .await,
        );
    }
    results.extend(super::silent_results(silent));
    for pv in &local_pvs {
        let status = match crate::usecases::pause_resume::pause_pv(
            state.pv_query.as_ref(),
            state.archiver_cmd.as_ref(),
            pv,
        )
        .await
        {
            Ok(()) => {
                consolidate_on_pause(state, pv).await;
                "Successfully paused".to_string()
            }
            Err(e) => {
                tracing::warn!(pv, "Failed to pause: {e}");
                bulk_failure(e)
            }
        };
        results.push(BulkResult {
            pv_name: pv.clone(),
            status,
        });
    }
    axum::Json(results).into_response()
}

async fn resume_pvs_bulk(
    state: &AppState,
    headers: &HeaderMap,
    RealPvNames(pvs): RealPvNames,
) -> Response {
    let is_proxied = headers.get("X-Archiver-Proxied").is_some();
    let super::Routed {
        local: local_pvs,
        remote: remote_batches,
        silent,
    } = super::route_pvs(state, &pvs, is_proxied).await;
    let mut results = Vec::with_capacity(pvs.len());
    if let Some(ref cluster) = state.cluster {
        results.extend(
            super::forward_all_peer_batches(cluster.as_ref(), remote_batches, "resumeArchivingPV")
                .await,
        );
    }
    results.extend(super::silent_results(silent));
    for pv in &local_pvs {
        let status = match crate::usecases::pause_resume::resume_pv(
            state.pv_query.as_ref(),
            state.archiver_cmd.as_ref(),
            pv,
        )
        .await
        {
            Ok(()) => "Successfully resumed".to_string(),
            Err(e) => {
                tracing::warn!(pv, "Failed to resume: {e}");
                bulk_failure(e)
            }
        };
        results.push(BulkResult {
            pv_name: pv.clone(),
            status,
        });
    }
    axum::Json(results).into_response()
}

fn bulk_failure(e: ApiError) -> String {
    match e {
        ApiError::BadRequest(msg) | ApiError::Internal(msg) => msg,
        other => other.to_string(),
    }
}

/// Drain every ETL tier for `pv` so its current data lands at the bottom
/// tier before the engine task is gone (matches Java's
/// `consolidateOnShutdown`, 92db337). Failures are logged, not surfaced —
/// the pause itself already succeeded by the time we get here.
async fn consolidate_on_pause(state: &AppState, pv: &str) {
    for tier in &state.etl_chain {
        if let Err(e) = tier.consolidate_pv(pv).await {
            tracing::warn!(pv, "consolidate_on_pause failed for tier: {e}");
        }
    }
}

pub async fn resume_archiving_pv(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<PausePvParams>,
) -> Result<impl IntoResponse, ApiError> {
    // Java parity (289c603): glob/comma → cluster-aware bulk dispatch.
    if has_multi_pv_chars(&params.pv) {
        let pvs = expand_pv_spec(&state, &params.pv).await;
        let pvs = RealPvNames::resolve(&state, &pvs)?;
        return Ok(resume_pvs_bulk(&state, &headers, pvs).await);
    }
    let canonical = super::resolve_canonical(&state, &params.pv);
    let qs = format!("pv={}", urlencoding::encode(&canonical));
    if let Some(resp) =
        try_mgmt_dispatch(&state, &canonical, "resumeArchivingPV", &qs, &headers).await
    {
        return Ok(resp);
    }
    crate::usecases::pause_resume::resume_pv(
        state.pv_query.as_ref(),
        state.archiver_cmd.as_ref(),
        &canonical,
    )
    .await?;
    Ok(format!("Successfully resumed PV {canonical}").into_response())
}

// --- Bulk pause/resume (POST with body) ---

pub async fn bulk_pause_archiving_pv(
    State(state): State<AppState>,
    headers: HeaderMap,
    PvListInput(pvs): PvListInput,
) -> Response {
    match RealPvNames::resolve(&state, &pvs) {
        Ok(pvs) => pause_pvs_bulk(&state, &headers, pvs).await,
        Err(e) => e.into_response(),
    }
}

pub async fn bulk_resume_archiving_pv(
    State(state): State<AppState>,
    headers: HeaderMap,
    PvListInput(pvs): PvListInput,
) -> Response {
    match RealPvNames::resolve(&state, &pvs) {
        Ok(pvs) => resume_pvs_bulk(&state, &headers, pvs).await,
        Err(e) => e.into_response(),
    }
}

// --- Delete PV ---

pub async fn delete_pv(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<DeletePvParams>,
) -> Result<impl IntoResponse, ApiError> {
    let canonical = super::resolve_canonical(&state, &params.pv);
    let mut qs = format!("pv={}", urlencoding::encode(&canonical));
    if params.delete_data.unwrap_or(false) {
        qs.push_str("&deleteData=true");
    }
    if let Some(resp) = try_mgmt_dispatch(&state, &canonical, "deletePV", &qs, &headers).await {
        return Ok(resp);
    }
    let result = delete_local_pv(&state, &canonical, params.delete_data.unwrap_or(false)).await?;

    let msg = format!(
        "Successfully deleted PV {} (data files removed: {})",
        result.pv, result.files_deleted
    );
    Ok(msg.into_response())
}

/// `POST /mgmt/bpl/deletePV` with a JSON list of PV names. Java archiver
/// fix 9bf93675 added the bulk POST variant alongside the single-PV GET.
/// Optional `?deleteData=true` query string applies to every PV in the list.
pub async fn bulk_delete_pv(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<DeletePvOptions>,
    PvListInput(pvs): PvListInput,
) -> Response {
    let RealPvNames(pvs) = match RealPvNames::resolve(&state, &pvs) {
        Ok(pvs) => pvs,
        Err(e) => return e.into_response(),
    };
    let is_proxied = headers.get("X-Archiver-Proxied").is_some();
    let super::Routed {
        local: local_pvs,
        remote: remote_batches,
        silent,
    } = route_pvs(&state, &pvs, is_proxied).await;

    let mut results = Vec::with_capacity(pvs.len());

    if let Some(ref cluster) = state.cluster {
        let endpoint = match params.delete_data.unwrap_or(false) {
            true => "deletePV?deleteData=true",
            false => "deletePV",
        };
        results.extend(forward_all_peer_batches(cluster.as_ref(), remote_batches, endpoint).await);
    }
    results.extend(super::silent_results(silent));

    for pv in &local_pvs {
        let status = match delete_local_pv(&state, pv, params.delete_data.unwrap_or(false)).await {
            Ok(r) => format!("Deleted (files: {})", r.files_deleted),
            Err(e) => {
                tracing::warn!(pv, "Bulk delete failed: {e}");
                bulk_failure(e)
            }
        };
        results.push(BulkResult {
            pv_name: pv.clone(),
            status,
        });
    }

    axum::Json(results).into_response()
}

async fn delete_local_pv(
    state: &AppState,
    pv: &str,
    delete_data: bool,
) -> Result<crate::usecases::delete_pv::DeletePvResult, ApiError> {
    crate::usecases::pause_resume::archived_pv(state.pv_query.as_ref(), pv)?;
    let (st, owned) = (state.clone(), pv.to_string());
    state
        .with_pvs_held(&[pv], move |held| async move {
            crate::usecases::delete_pv::delete_pv(
                st.archiver_cmd.as_ref(),
                st.pv_query.as_ref(),
                st.pv_cmd.as_ref(),
                st.storage.as_ref(),
                &owned,
                &held,
                delete_data,
            )
            .await
        })
        .await
}

#[derive(Deserialize)]
pub struct DeletePvOptions {
    #[serde(default, rename = "deleteData")]
    pub delete_data: Option<bool>,
}

// --- Change archival parameters ---

pub async fn change_archival_parameters(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<ChangeParamsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let canonical = super::resolve_canonical(&state, &params.pv);
    let mut qs = format!("pv={}", urlencoding::encode(&canonical));
    if let Some(period) = params.samplingperiod {
        qs.push_str(&format!("&samplingperiod={period}"));
    }
    if let Some(ref method) = params.samplingmethod {
        qs.push_str(&format!("&samplingmethod={method}"));
    }
    if let Some(resp) = try_mgmt_dispatch(
        &state,
        &canonical,
        "changeArchivalParameters",
        &qs,
        &headers,
    )
    .await
    {
        return Ok(resp);
    }
    let msg = crate::usecases::change_parameters::change_parameters(
        state.pv_query.as_ref(),
        state.pv_cmd.as_ref(),
        state.archiver_cmd.as_ref(),
        &canonical,
        params.samplingmethod.as_deref(),
        params.samplingperiod,
    )
    .await?;

    Ok(msg.into_response())
}

// --- Abort archiving ---

pub async fn abort_archiving_pv(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<PvNameParam>,
) -> Response {
    let canonical = super::resolve_canonical(&state, &params.pv);
    let qs = format!("pv={}", urlencoding::encode(&canonical));
    // Java asks every appliance, as a request may be pending on any of
    // them (AbortArchiveRequest.java).
    let mut aborted = state.archiver_cmd.abort_archive_request(&canonical);
    if let Some(cluster) = state.cluster.as_ref()
        && headers.get("X-Archiver-Proxied").is_none()
    {
        let asks = cluster.peers().into_iter().map(|peer| {
            let qs = &qs;
            async move {
                let Ok(resp) = cluster
                    .proxy_mgmt_get(&peer.mgmt_url, "abortArchivingPVForThisAppliance", qs)
                    .await
                else {
                    return false;
                };
                let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
                    .await
                    .unwrap_or_default();
                serde_json::from_slice::<serde_json::Value>(&body)
                    .is_ok_and(|v| v["status"] == "ok")
            }
        });
        aborted |= futures::future::join_all(asks).await.into_iter().any(|a| a);
    }
    abort_answer(&canonical, aborted)
}

/// `GET /mgmt/bpl/abortArchivingPVForThisAppliance?pv=` — Java
/// `AbortArchiveRequestForAppliance`: this appliance's request only.
pub async fn abort_archiving_pv_for_this_appliance(
    State(state): State<AppState>,
    Query(params): Query<PvNameParam>,
) -> Response {
    let canonical = super::resolve_canonical(&state, &params.pv);
    let aborted = state.archiver_cmd.abort_archive_request(&canonical);
    abort_answer(&canonical, aborted)
}

fn abort_answer(pv: &str, aborted: bool) -> Response {
    axum::Json(serde_json::json!({
        "status": if aborted { "ok" } else { "no" },
        "desc": format!("Aborted request for archiving PV {pv}"),
    }))
    .into_response()
}
