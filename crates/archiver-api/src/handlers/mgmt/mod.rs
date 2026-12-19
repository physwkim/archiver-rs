mod aliases;
mod config_io;
mod engine;
mod legacy;
mod operations;
mod p2;
mod pv_control;
mod pv_query;
mod reports;
mod system;
mod type_info;

use std::sync::Arc;

use axum::Router;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};

use crate::AppState;
use crate::cluster::{Elsewhere, OwnerAnswer, ask_owner};
use crate::dto::mgmt::BulkResult;
use crate::errors::ApiError;
use crate::services::traits::{ClusterRouter, PeerLookupDto, ResolvedPeerDto};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/mgmt/bpl/getAllPVs", get(pv_query::get_all_pvs))
        .route(
            "/mgmt/bpl/getMatchingPVs",
            get(pv_query::get_matching_pvs).post(pv_query::get_matching_pvs_post),
        )
        .route(
            "/mgmt/bpl/getPVStatus",
            get(pv_query::get_pv_status).post(pv_query::get_pv_status_post),
        )
        .route(
            "/mgmt/bpl/archivePV",
            get(pv_control::archive_pv_get).post(pv_control::archive_pv),
        )
        .route(
            "/mgmt/bpl/pauseArchivingPV",
            get(pv_control::pause_archiving_pv).post(pv_control::bulk_pause_archiving_pv),
        )
        .route(
            "/mgmt/bpl/resumeArchivingPV",
            get(pv_control::resume_archiving_pv).post(pv_control::bulk_resume_archiving_pv),
        )
        .route("/mgmt/bpl/getPVCount", get(pv_query::get_pv_count))
        .route(
            "/mgmt/bpl/deletePV",
            get(pv_control::delete_pv).post(pv_control::bulk_delete_pv),
        )
        .route(
            "/mgmt/bpl/changeArchivalParameters",
            get(pv_control::change_archival_parameters),
        )
        .route(
            "/mgmt/bpl/getPausedPVsReport",
            get(reports::get_paused_pvs_report),
        )
        .route(
            "/mgmt/bpl/getNeverConnectedPVs",
            get(reports::get_never_connected_pvs),
        )
        .route(
            "/mgmt/bpl/getCurrentlyDisconnectedPVs",
            get(reports::get_currently_disconnected_pvs),
        )
        .route(
            "/mgmt/bpl/getRecentlyAddedPVs",
            get(reports::get_recently_added_pvs),
        )
        .route(
            "/mgmt/bpl/getRecentlyModifiedPVs",
            get(reports::get_recently_modified_pvs),
        )
        .route(
            "/mgmt/bpl/getSilentPVsReport",
            get(reports::get_silent_pvs_report),
        )
        .route("/mgmt/bpl/getVersions", get(system::get_versions))
        .route("/mgmt/bpl/getPVTypeInfo", get(pv_query::get_pv_type_info))
        .route("/mgmt/bpl/getPVDetails", get(pv_query::get_pv_details))
        .route(
            "/mgmt/bpl/abortArchivingPV",
            get(pv_control::abort_archiving_pv),
        )
        .route(
            "/mgmt/bpl/abortArchivingPVForThisAppliance",
            get(pv_control::abort_archiving_pv_for_this_appliance),
        )
        .route("/mgmt/bpl/exportConfig", get(config_io::export_config))
        .route("/mgmt/bpl/importConfig", post(config_io::import_config))
        .route("/mgmt/bpl/addAlias", get(aliases::add_alias))
        .route("/mgmt/bpl/removeAlias", get(aliases::remove_alias))
        .route("/mgmt/bpl/getAllAliases", get(aliases::get_all_aliases))
        .route(
            "/mgmt/bpl/getAllExpandedPVNames",
            get(aliases::get_all_expanded_pv_names),
        )
        .route("/mgmt/bpl/putPVTypeInfo", post(type_info::put_pv_type_info))
        .route(
            "/mgmt/bpl/getPVTypeInfoKeys",
            get(type_info::get_pv_type_info_keys),
        )
        .route(
            "/mgmt/bpl/getStoresForPV",
            get(type_info::get_stores_for_pv),
        )
        .route("/mgmt/bpl/renamePV", get(type_info::rename_pv))
        .route(
            "/mgmt/bpl/modifyMetaFields",
            get(type_info::modify_meta_fields),
        )
        .route(
            "/mgmt/bpl/getApplianceMetrics",
            get(operations::get_appliance_metrics),
        )
        .route(
            "/mgmt/bpl/getStorageMetricsForAppliance",
            get(operations::storage_metrics_for_appliance),
        )
        .route("/mgmt/bpl/getETLFailures", get(operations::etl_failures))
        .route(
            "/mgmt/bpl/consolidateDataForPV",
            get(operations::consolidate_data_for_pv),
        )
        .route(
            "/mgmt/bpl/getStorageUsageForPV",
            get(operations::get_storage_usage_for_pv),
        )
        .route(
            "/mgmt/bpl/resetFailoverCaches",
            get(operations::reset_failover_caches),
        )
        // P1 cluster-scoped query aliases ----------------------------------
        .route(
            "/mgmt/bpl/getPVsForThisAppliance",
            get(reports::get_pvs_for_this_appliance),
        )
        .route(
            "/mgmt/bpl/getMatchingPVsForAppliance",
            get(reports::get_matching_pvs_for_appliance),
        )
        .route(
            "/mgmt/bpl/getPausedPVsForThisAppliance",
            get(reports::get_paused_pvs_for_this_appliance),
        )
        .route(
            "/mgmt/bpl/getNeverConnectedPVsForThisAppliance",
            get(reports::get_never_connected_pvs_for_this_appliance),
        )
        // P1 reports --------------------------------------------------------
        .route(
            "/mgmt/bpl/getPVsByStorageConsumed",
            get(reports::get_pvs_by_storage_consumed),
        )
        .route(
            "/mgmt/bpl/getEventRateReport",
            get(reports::get_event_rate_report),
        )
        .route(
            "/mgmt/bpl/getLastKnownEventTimeStamp",
            get(reports::get_last_known_event_timestamp),
        )
        .route("/mgmt/bpl/getMgmtMetrics", get(reports::get_mgmt_metrics))
        // P1 bulk-archived check (POST list) -------------------------------
        .route(
            "/mgmt/bpl/archivedPVsAction",
            post(reports::archived_pvs_action),
        )
        .route(
            "/mgmt/bpl/unarchivedPVsAction",
            post(reports::unarchived_pvs_action),
        )
        .route(
            "/mgmt/bpl/archivedPVsNotInListAction",
            post(reports::archived_pvs_not_in_list_action),
        )
        // P2 endpoints -----------------------------------------------------
        .route("/mgmt/bpl/appendAndAliasPV", get(p2::append_and_alias_pv))
        .route("/mgmt/bpl/changeStore", get(p2::change_store))
        .route("/mgmt/bpl/changeTypeForPV", get(p2::change_type_for_pv))
        .route("/mgmt/bpl/reassignAppliance", get(p2::reassign_appliance))
        .route(
            "/mgmt/bpl/cleanUpAnyImmortalChannels",
            get(p2::clean_up_any_immortal_channels),
        )
        .route(
            "/mgmt/bpl/aggregatedApplianceInfo",
            get(p2::aggregated_appliance_info),
        )
        .route("/mgmt/bpl/metaGetsAction", get(p2::meta_gets_action))
        .route(
            "/mgmt/bpl/PVsMatchingParameter",
            get(p2::pvs_matching_parameter),
        )
        .route("/mgmt/bpl/namedFlagsAll", get(p2::named_flags_all))
        .route("/mgmt/bpl/namedFlagsGet", get(p2::named_flags_get))
        // POST: this endpoint mutates the global flag store. A GET would be
        // a REST contract violation and would be triggerable cross-origin
        // via prefetch / link previews even with auth.
        .route("/mgmt/bpl/namedFlagsSet", post(p2::named_flags_set))
        .route(
            "/mgmt/bpl/getApplianceMetricsDetails",
            get(p2::appliance_metrics_details),
        )
        // Drop-event reports (stubs returning [] until engine
        // instrumentation lands).
        .route(
            "/mgmt/bpl/getDroppedEventsBufferOverflowReport",
            get(p2::dropped_events_buffer_overflow_report),
        )
        .route(
            "/mgmt/bpl/getDroppedEventsTimestampReport",
            get(p2::dropped_events_timestamp_report),
        )
        .route(
            "/mgmt/bpl/getDroppedEventsTypeChangeReport",
            get(p2::dropped_events_type_change_report),
        )
        .route(
            "/mgmt/bpl/getPVsByDroppedEventsBuffer",
            get(p2::pvs_by_dropped_events_buffer),
        )
        .route(
            "/mgmt/bpl/getPVsByDroppedEventsTimestamp",
            get(p2::pvs_by_dropped_events_timestamp),
        )
        .route(
            "/mgmt/bpl/getPVsByDroppedEventsTypeChange",
            get(p2::pvs_by_dropped_events_type_change),
        )
        .route(
            "/mgmt/bpl/getPVsByWriteErrors",
            get(p2::pvs_by_write_errors),
        )
        .route(
            "/mgmt/bpl/getLostConnectionsReport",
            get(p2::lost_connections_report),
        )
        .route(
            "/mgmt/bpl/getCreationTimeReportForAppliance",
            get(p2::creation_time_report_for_appliance),
        )
        // Legacy / not-applicable — return 410 Gone with a reason ---------
        .route(
            "/mgmt/bpl/addExternalArchiverServer",
            get(legacy::add_external_archiver_server),
        )
        .route(
            "/mgmt/bpl/addExternalArchiverServerArchives",
            get(legacy::add_external_archiver_server_archives),
        )
        .route(
            "/mgmt/bpl/removeExternalArchiverServer",
            get(legacy::remove_external_archiver_server),
        )
        .route(
            "/mgmt/bpl/channelArchiverListView",
            get(legacy::channel_archiver_list_view),
        )
        .route(
            "/mgmt/bpl/importChannelArchiverConfigAction",
            get(legacy::import_channel_archiver_config),
        )
        .route(
            "/mgmt/bpl/uploadChannelArchiverConfigAction",
            get(legacy::upload_channel_archiver_config),
        )
        .route(
            "/mgmt/bpl/refreshPVDataFromChannelArchivers",
            get(legacy::refresh_pv_data_from_channel_archivers),
        )
        .route(
            "/mgmt/bpl/restartArchiveWorkflowThreadForAppliance",
            get(legacy::restart_archive_workflow_thread),
        )
        .route(
            "/mgmt/bpl/skipAliasCheckAction",
            get(legacy::skip_alias_check_action),
        )
        .route(
            "/mgmt/bpl/syncStaticContentHeadersFooters",
            get(legacy::sync_static_content_headers_footers),
        )
        // Engine BPL — live CA fetch + engine-detailed status -------------
        .route(
            "/mgmt/bpl/getEngineDataAction",
            post(engine::get_engine_data),
        )
        .route(
            "/mgmt/bpl/getDataAtTimeEngine",
            post(engine::get_data_at_time_engine),
        )
        .route(
            "/mgmt/bpl/getLatestMetaDataAction",
            get(engine::get_latest_meta_data),
        )
        .route("/mgmt/bpl/pvStatusAction", get(engine::pv_status_action))
        // Migration bundle is large (up to 500_000 samples × ~70 bytes
        // ≈ 35MB). Override the default body limit specifically here so
        // operators don't have to bump the global cap (which guards
        // every other endpoint from oversized bodies).
        .route(
            "/mgmt/bpl/receivePVMigration",
            post(p2::receive_pv_migration)
                .layer(axum::extract::DefaultBodyLimit::max(MIGRATION_BODY_LIMIT)),
        )
        .layer(axum::middleware::from_fn(run_whole))
}

/// Runs a mgmt request as its own task: a client that goes away, or a
/// forward that times out, would otherwise stop a change between its
/// steps (its files, then its registry row). A Java servlet likewise
/// runs on after a disconnect.
async fn run_whole(request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    tokio::spawn(next.run(request)).await.unwrap_or_else(|e| {
        axum::response::IntoResponse::into_response(crate::errors::ApiError::internal(format!(
            "mgmt request failed: {e}"
        )))
    })
}

/// Cap for the migration bundle body — generous enough to hold
/// MAX_MIGRATION_SAMPLES (500k samples × ~150 bytes worst-case for
/// vector-valued PVs ≈ 75MB; round up for headroom).
const MIGRATION_BODY_LIMIT: usize = 128 * 1024 * 1024;

/// Resolve a possibly-alias PV name to its canonical form. Falls back to
/// the input on lookup error.
///
/// First strips `ca://`/`pva://` protocol prefixes and the `.VAL` suffix
/// (Java archiver parity — the registry only stores bare channel names).
/// Then resolves alias mapping. Without the normalize step, `pv://X` and
/// `X` would be treated as different PVs.
/// Refuse a change to `pv`'s files while an ETL move of it is unfinished:
/// the move resumes from byte offsets and file names the change would
/// make wrong.
pub(super) async fn refuse_unfinished_moves(
    state: &AppState,
    _held: &crate::state::PvsHeld,
    pv: &str,
) -> Result<(), crate::errors::ApiError> {
    let mut unfinished = Vec::new();
    for stage in &state.etl_chain {
        let moves = stage.unfinished_moves(pv).await;
        unfinished.extend(moves.map_err(crate::errors::ApiError::internal)?);
    }
    if unfinished.is_empty() {
        return Ok(());
    }
    Err(crate::errors::ApiError::Conflict(format!(
        "an ETL move of '{pv}' is unfinished ({unfinished:?}); retry once the \
         next ETL cycle has finished it"
    )))
}

pub(super) fn resolve_canonical(state: &AppState, pv: &str) -> String {
    let normalized = archiver_core::registry::normalize_pv_name(pv);
    state
        .pv_query
        .canonical_name(normalized)
        .unwrap_or_else(|_| normalized.to_string())
}

/// Try to forward a management GET request to the peer that owns the PV.
/// Returns Some(Response) if proxied, None if should handle locally.
///
/// Resolves aliases first so a local alias row is treated as a local hit
/// when its target is local, and routed by canonical name when the
/// target lives on a peer.
pub(super) async fn try_mgmt_dispatch(
    state: &AppState,
    pv: &str,
    endpoint: &str,
    qs: &str,
    headers: &HeaderMap,
) -> Option<Response> {
    let (cluster, canonical) = match dispatch_of(state, pv, headers) {
        Dispatch::Here => return None,
        Dispatch::Refused(refused) => return Some(refused),
        Dispatch::Sent(cluster, canonical) => (cluster, canonical),
    };
    let cluster_ref = cluster.as_ref();
    let forward = |owner: ResolvedPeerDto| async move {
        let forwarded = cluster_ref
            .proxy_mgmt_get(&owner.mgmt_url, endpoint, qs)
            .await;
        OwnerAnswer::of(forwarded.unwrap_or_else(|e| ApiError::bad_gateway(e).into_response()))
    };
    answered_elsewhere(
        ask_owner(cluster.as_ref(), &canonical, forward).await,
        &canonical,
    )
}

/// Where a management request for a PV goes.
enum Dispatch {
    Here,
    Refused(Response),
    /// To the cluster, by the PV's canonical name.
    Sent(Arc<dyn ClusterRouter>, String),
}

/// Where a management request for `pv` goes. A request a peer sent is
/// not sent on, so none goes round, and is refused when nothing here
/// holds `pv`.
fn dispatch_of(state: &AppState, pv: &str, headers: &HeaderMap) -> Dispatch {
    if headers.get("X-Archiver-Proxied").is_some() {
        let name = archiver_core::registry::normalize_pv_name(pv);
        return match crate::pv_data::requested_here(state.pv_query.as_ref(), name) {
            Ok(Some(_)) => Dispatch::Here,
            Ok(None) => Dispatch::Refused(crate::cluster::not_held(format!(
                "PV {name} is not archived on this appliance"
            ))),
            Err(e) => Dispatch::Refused(ApiError::internal(e).into_response()),
        };
    }
    let Some(cluster) = state.cluster.as_ref() else {
        return Dispatch::Here;
    };
    let canonical = match state.pv_query.canonical_name(pv) {
        Ok(canonical) => canonical,
        Err(e) => return Dispatch::Refused(ApiError::internal(e).into_response()),
    };
    // Real PV exists locally → handle locally.
    match state.pv_query.get_pv(&canonical) {
        Ok(Some(rec)) if rec.alias_for.is_none() => Dispatch::Here,
        Ok(_) => Dispatch::Sent(cluster.clone(), canonical),
        Err(e) => Dispatch::Refused(ApiError::internal(e).into_response()),
    }
}

/// The answer to a management request the cluster gave, `None` when it
/// is answered here; a refusal when a peer that might own the PV did not
/// answer, since answering here could make a second owner or deny one.
fn answered_elsewhere(asked: Elsewhere<Response>, canonical: &str) -> Option<Response> {
    match asked {
        Elsewhere::Answered(resp) => Some(resp),
        Elsewhere::NotArchived => None,
        Elsewhere::Silent => Some(
            ApiError::Conflict(format!("PV {canonical}: {}", pv_control::PEER_SILENT))
                .into_response(),
        ),
    }
}

/// POST counterpart of [`try_mgmt_dispatch`] — forwards the body so
/// endpoints like `putPVTypeInfo` (Java parity cce2b1c) reach the
/// appliance that owns the PV instead of writing to the local registry.
pub(super) async fn try_mgmt_dispatch_post(
    state: &AppState,
    pv: &str,
    endpoint: &str,
    qs: &str,
    body: axum::body::Bytes,
    headers: &HeaderMap,
) -> Option<Response> {
    let (cluster, canonical) = match dispatch_of(state, pv, headers) {
        Dispatch::Here => return None,
        Dispatch::Refused(refused) => return Some(refused),
        Dispatch::Sent(cluster, canonical) => (cluster, canonical),
    };
    let endpoint_with_qs = if qs.is_empty() {
        endpoint.to_string()
    } else {
        format!("{endpoint}?{qs}")
    };
    let (cluster_ref, endpoint_with_qs, body) = (cluster.as_ref(), &endpoint_with_qs, &body);
    let forward = |owner: ResolvedPeerDto| async move {
        let forwarded = cluster_ref
            .proxy_mgmt_post(&owner.mgmt_url, endpoint_with_qs, body.clone())
            .await;
        OwnerAnswer::of(forwarded.unwrap_or_else(|e| ApiError::bad_gateway(e).into_response()))
    };
    answered_elsewhere(
        ask_owner(cluster.as_ref(), &canonical, forward).await,
        &canonical,
    )
}

/// Where each PV of a bulk request goes, by cluster ownership.
#[derive(Default)]
pub(super) struct Routed {
    pub local: Vec<String>,
    /// By the owning peer's mgmt URL.
    pub remote: std::collections::HashMap<String, Vec<String>>,
    /// Those a peer that might own them did not answer for, answered
    /// neither here nor there.
    pub silent: Vec<String>,
}

/// Route PVs to local vs remote batches based on cluster ownership.
pub(super) async fn route_pvs(state: &AppState, pvs: &[String], is_proxied: bool) -> Routed {
    let mut routed = Routed::default();
    let cluster = match state.cluster.as_ref().filter(|_| !is_proxied) {
        Some(c) => c,
        None => {
            routed.local = pvs.to_vec();
            return routed;
        }
    };

    // Pre-fetch all real local PV names and the alias map in two single
    // queries so the per-PV decision below is O(1) lookups instead of
    // N round-trips to SQLite.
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

    let canonicals: Vec<String> = pvs
        .iter()
        .map(|pv| alias_map.get(pv).cloned().unwrap_or_else(|| pv.clone()))
        .collect();
    let asked: Vec<String> = canonicals
        .iter()
        .filter(|c| !local_set.contains(*c))
        .cloned()
        .collect();
    let mut owners = cluster.locate_peers(&asked).await.into_iter();
    for (pv, canonical) in pvs.iter().zip(&canonicals) {
        let owner = if local_set.contains(canonical) {
            PeerLookupDto::NotArchived
        } else {
            owners.next().unwrap_or(PeerLookupDto::Unknown)
        };
        match owner {
            PeerLookupDto::Owner(resolved) => routed
                .remote
                .entry(resolved.mgmt_url)
                .or_default()
                .push(pv.clone()),
            PeerLookupDto::NotArchived => routed.local.push(pv.clone()),
            PeerLookupDto::Unknown => routed.silent.push(pv.clone()),
        }
    }
    routed
}

/// A bulk result for each of `silent`, as [`Routed::silent`] has them.
pub(super) fn silent_results(silent: Vec<String>) -> impl Iterator<Item = BulkResult> {
    silent.into_iter().map(|pv_name| BulkResult {
        pv_name,
        status: pv_control::PEER_SILENT.to_string(),
    })
}

/// Forward all remote PV batches to their respective peers and collect results.
pub(super) async fn forward_all_peer_batches(
    cluster: &dyn ClusterRouter,
    batches: std::collections::HashMap<String, Vec<String>>,
    endpoint: &str,
) -> Vec<BulkResult> {
    let futs: Vec<_> = batches
        .into_iter()
        .map(|(mgmt_url, batch)| async move {
            forward_pv_batch_to_peer(cluster, &mgmt_url, endpoint, &batch).await
        })
        .collect();
    let results = futures::future::join_all(futs).await;
    results.into_iter().flatten().collect()
}

/// Truncate a string to a safe length for inclusion in client-facing messages.
pub(super) fn truncate_for_display(s: &str, max_len: usize) -> &str {
    if s.len() <= max_len {
        s
    } else {
        // Find a valid UTF-8 boundary.
        let mut end = max_len;
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        &s[..end]
    }
}

/// Forward a batch of PV names to a peer and parse the response as Vec<BulkResult>.
async fn forward_pv_batch_to_peer(
    cluster: &dyn ClusterRouter,
    mgmt_url: &str,
    endpoint: &str,
    pv_names: &[String],
) -> Vec<BulkResult> {
    // Serializing a Vec<String> can't really fail, but if it ever does we
    // must NOT POST an empty body to the peer (it would either NOOP or 400
    // and we'd report success). Surface the error per-PV instead.
    let body = match serde_json::to_string(pv_names) {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(
                endpoint,
                mgmt_url,
                "Failed to serialize PV batch for peer forward: {e}"
            );
            return pv_names
                .iter()
                .map(|pv| BulkResult {
                    pv_name: pv.clone(),
                    status: format!("forward serialization failed: {e}"),
                })
                .collect();
        }
    };
    match cluster
        .proxy_mgmt_post(mgmt_url, endpoint, body.into())
        .await
    {
        Ok(resp) => {
            let status_code = resp.status();
            let body_bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap_or_default();
            if let Ok(peer_results) = serde_json::from_slice::<Vec<BulkResult>>(&body_bytes) {
                peer_results
            } else {
                // Truncate raw peer response to avoid leaking internal details.
                let raw = String::from_utf8_lossy(&body_bytes);
                let msg = truncate_for_display(&raw, 200);
                pv_names
                    .iter()
                    .map(|pv| BulkResult {
                        pv_name: pv.clone(),
                        status: format!("Peer error ({status_code}): {msg}"),
                    })
                    .collect()
            }
        }
        Err(e) => {
            tracing::warn!(mgmt_url, endpoint, "Peer connection failed: {e}");
            pv_names
                .iter()
                .map(|pv| BulkResult {
                    pv_name: pv.clone(),
                    status: "Peer connection failed".to_string(),
                })
                .collect()
        }
    }
}
