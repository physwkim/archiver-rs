//! Operational BPL endpoints: appliance metrics, manual ETL/consolidation,
//! failover-cache reset stub.

use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use crate::AppState;
use crate::dto::mgmt::PvNameParam;
use crate::errors::ApiError;

/// `GET /mgmt/bpl/getApplianceMetrics`
///
/// Returns total file counts and on-disk size per storage tier, plus the
/// total/active/paused PV counts. Java archiver exposes a similar metrics
/// surface; we return a single appliance object (cluster-wide aggregation
/// is the caller's job).
pub async fn get_appliance_metrics(
    State(state): State<AppState>,
) -> Result<impl IntoResponse, ApiError> {
    let summaries = state
        .storage
        .appliance_metrics()
        .await
        .map_err(ApiError::internal)?;

    let total = state.pv_query.count(None).unwrap_or(0);
    let active = state
        .pv_query
        .count(Some(archiver_core::registry::PvStatus::Active))
        .unwrap_or(0);
    let paused = state
        .pv_query
        .count(Some(archiver_core::registry::PvStatus::Paused))
        .unwrap_or(0);

    let stores: Vec<serde_json::Value> = summaries
        .into_iter()
        .map(|s| {
            serde_json::json!({
                "name": s.name,
                "rootFolder": s.root_folder.display().to_string(),
                "granularity": format!("{:?}", s.granularity),
                "totalFiles": s.total_files.unwrap_or(0),
                "totalSizeBytes": s.total_size_bytes.unwrap_or(0),
            })
        })
        .collect();

    let identity = state
        .cluster
        .as_ref()
        .map(|c| c.identity_name().to_string())
        .unwrap_or_else(|| "standalone".to_string());

    Ok(axum::Json(serde_json::json!({
        "appliance": identity,
        "pvCount": {
            "total": total,
            "active": active,
            "paused": paused,
        },
        "stores": stores,
    })))
}

#[derive(Deserialize)]
pub struct ApplianceQuery {
    pub appliance: Option<String>,
}

/// `GET /mgmt/bpl/getStorageMetricsForAppliance?appliance=<id>`: Java's
/// `StorageReportDetails`, the space of the filesystem each store lives
/// on, in GB. Another appliance's request goes to it, and is `[]` when
/// that appliance does not answer, as in Java. Java's ETL copy times are
/// not tracked here and are left out.
pub async fn storage_metrics_for_appliance(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ApplianceQuery>,
) -> Response {
    if let (Some(cluster), Some(appliance)) = (state.cluster.as_ref(), q.appliance.as_deref())
        && appliance != cluster.identity_name()
        && headers.get("X-Archiver-Proxied").is_none()
    {
        let Some(peer) = cluster.find_peer_by_name(appliance) else {
            return ApiError::NotFound(format!("appliance '{appliance}' is not in the cluster"))
                .into_response();
        };
        let qs = format!("appliance={}", urlencoding::encode(appliance));
        return match cluster
            .proxy_mgmt_get(&peer.mgmt_url, "getStorageMetricsForAppliance", &qs)
            .await
        {
            Ok(resp) if resp.status().is_success() => resp,
            Ok(resp) => {
                tracing::warn!(appliance, status = %resp.status(), "No storage metrics from the appliance");
                axum::Json(serde_json::json!([])).into_response()
            }
            Err(e) => {
                tracing::warn!(appliance, "No storage metrics from the appliance: {e:#}");
                axum::Json(serde_json::json!([])).into_response()
            }
        };
    }
    let roots = state.storage.store_roots();
    let mut stores = Vec::with_capacity(roots.len());
    for (name, root) in roots {
        let space =
            tokio::task::spawn_blocking(move || archiver_core::storage::disk::disk_space(&root))
                .await;
        let mut entry = serde_json::json!({ "name": name });
        match space {
            Ok(Ok(space)) => {
                let gb = |bytes: u64| bytes as f64 / (1024.0 * 1024.0 * 1024.0);
                let (total, available) = (gb(space.total), gb(space.available));
                entry["total_space"] = java_decimal(total).into();
                entry["available_space"] = java_decimal(available).into();
                entry["available_space_percent"] = java_decimal(available * 100.0 / total).into();
            }
            Ok(Err(e)) => tracing::warn!(store = name, "Cannot read the store's disk space: {e}"),
            Err(e) => tracing::warn!(store = name, "Disk space read panicked: {e}"),
        }
        stores.push(entry);
    }
    axum::Json(stores).into_response()
}

/// Java's `DecimalFormat("###,###,###,###,###,###.##")`: grouped, at most
/// two decimals rounded half to even, no trailing zeros, and no integer
/// digit for a value under one.
fn java_decimal(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return "\u{221e}".to_string();
    }
    let cents = (value * 100.0).round_ties_even() as u64;
    let int = (cents / 100).to_string();
    let mut grouped = String::new();
    for (i, digit) in int.chars().enumerate() {
        if i > 0 && (int.len() - i).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    let fraction = format!("{:02}", cents % 100);
    let fraction = fraction.trim_end_matches('0');
    match (cents / 100, fraction) {
        (_, "") => grouped,
        (0, f) => format!(".{f}"),
        (_, f) => format!("{grouped}.{f}"),
    }
}

/// `GET /mgmt/bpl/getETLFailures`: the PVs whose ETL into a store failed
/// in its latest run, with the error and how many runs in a row failed.
/// Java has no such report; its ETL failures go only to the log.
pub async fn etl_failures(State(state): State<AppState>) -> Response {
    let rfc3339 = |t: std::time::SystemTime| chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339();
    let entries: Vec<serde_json::Value> = state
        .etl_chain
        .iter()
        .flat_map(|exec| {
            exec.failures().into_iter().map(|(pv, f)| {
                serde_json::json!({
                    "pvName": pv,
                    "source": exec.source_name(),
                    "dest": exec.dest_name(),
                    "error": f.error,
                    "failedRuns": f.runs,
                    "failingSince": rfc3339(f.since),
                    "lastFailure": rfc3339(f.last),
                })
            })
        })
        .collect();
    axum::Json(entries).into_response()
}

/// `GET /mgmt/bpl/consolidateDataForPV?pv=<name>&storage=<TIER>`
///
/// Force-moves all of `pv`'s files toward the requested tier, bypassing the
/// hold/gather rules the periodic ETL respects. `storage=MTS` runs only the
/// STS→MTS executor; `storage=LTS` runs STS→MTS then MTS→LTS so files end
/// up in long-term storage.
///
/// Returns the number of files moved per executor and the resulting
/// per-tier file counts so the caller can verify the migration landed.
#[derive(Deserialize)]
pub struct ConsolidateQuery {
    pub pv: String,
    /// Destination tier name. Case-insensitive. Accepts "MTS" or "LTS".
    /// Empty / missing defaults to "LTS" (the most common operator intent).
    #[serde(default)]
    pub storage: Option<String>,
}

pub async fn consolidate_data_for_pv(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ConsolidateQuery>,
) -> Response {
    if q.pv.is_empty() {
        return ApiError::BadRequest("pv is required".to_string()).into_response();
    }
    let canonical = match state.pv_query.canonical_name(&q.pv) {
        Ok(c) => c,
        Err(e) => return ApiError::internal(e).into_response(),
    };

    // Resolve the requested target tier. Default to the deepest tier (LTS)
    // since that's the typical "consolidate everything" intent.
    let target = q
        .storage
        .as_deref()
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "LTS".to_string());

    // Forward to the peer that owns the PV when in cluster mode. ETL is a
    // local-disk operation; consolidating remotely owned data only works on
    // the appliance that holds the files.
    let qs = format!(
        "pv={}&storage={}",
        urlencoding::encode(&canonical),
        urlencoding::encode(&target),
    );
    if let Some(resp) =
        super::try_mgmt_dispatch(&state, &canonical, "consolidateDataForPV", &qs, &headers).await
    {
        return resp;
    }

    // Force-consolidation must not race a live writer. A PV that is
    // still archiving has an un-rolled live partition that the move
    // path (correctly) refuses to relocate, so "consolidate
    // everything" would silently leave the tail behind. Require the PV
    // paused — the precondition Java's consolidate endpoint enforces,
    // matching the retype / rename / meta-field edit guards.
    let record = match state.pv_query.get_pv(&canonical) {
        Ok(Some(r)) => r,
        Ok(None) => return ApiError::NotFound(format!("PV '{}' not found", q.pv)).into_response(),
        Err(e) => return ApiError::internal(e).into_response(),
    };
    if record.status != archiver_core::registry::PvStatus::Paused {
        return ApiError::Conflict(format!(
            "PV '{}' must be paused before consolidating its data",
            q.pv
        ))
        .into_response();
    }

    // Walk the etl_chain in order, running each executor up to (and including)
    // the one whose dest matches the requested tier. The chain is
    // [STS→MTS, MTS→LTS]; consolidating to MTS runs only the first, to LTS
    // runs both.
    let through = state
        .etl_chain
        .iter()
        .position(|e| e.dest_name().to_ascii_uppercase() == target);
    let chain = match through {
        Some(last) => &state.etl_chain[..=last],
        None if state.etl_chain.is_empty() => &[][..],
        None => {
            return ApiError::BadRequest(format!(
                "unknown target tier '{target}'; expected one of: {}",
                state
                    .etl_chain
                    .iter()
                    .map(|e| e.dest_name())
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
            .into_response();
        }
    };
    let mut moved: Vec<serde_json::Value> = Vec::new();
    for executor in chain {
        let count = match executor.consolidate_pv(&canonical).await {
            Ok(c) => c,
            Err(e) => return ApiError::internal(e).into_response(),
        };
        moved.push(serde_json::json!({
            "source": executor.source_name(),
            "dest": executor.dest_name(),
            "files_moved": count,
        }));
    }

    let stores = match state.storage.stores_for_pv(&canonical) {
        Ok(s) => s,
        Err(e) => return ApiError::internal(e).into_response(),
    };
    let tiers: Vec<serde_json::Value> = stores
        .into_iter()
        .map(|s| {
            serde_json::json!({
                "name": s.name,
                "files": s.pv_file_count.unwrap_or(0),
            })
        })
        .collect();

    axum::Json(serde_json::json!({
        "status": "ok",
        "pv": canonical,
        "storage": target,
        "moved": moved,
        "tiers": tiers,
    }))
    .into_response()
}

/// `GET /mgmt/bpl/getStorageUsageForPV?pv=<name>`
/// Returns per-tier file count for one PV. Forwards to the peer that
/// owns the PV in cluster mode — file counts only mean something on the
/// appliance that holds the data.
pub async fn get_storage_usage_for_pv(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(p): Query<PvNameParam>,
) -> Response {
    if p.pv.is_empty() {
        return ApiError::BadRequest("pv is required".to_string()).into_response();
    }
    let canonical = match state.pv_query.canonical_name(&p.pv) {
        Ok(c) => c,
        Err(e) => return ApiError::internal(e).into_response(),
    };
    let qs = format!("pv={}", urlencoding::encode(&canonical));
    if let Some(resp) =
        super::try_mgmt_dispatch(&state, &canonical, "getStorageUsageForPV", &qs, &headers).await
    {
        return resp;
    }
    let stores = match state.storage.stores_for_pv(&canonical) {
        Ok(s) => s,
        Err(e) => return ApiError::internal(e).into_response(),
    };
    let mut obj = serde_json::Map::new();
    for s in stores {
        obj.insert(
            s.name,
            serde_json::Value::Number(s.pv_file_count.unwrap_or(0).into()),
        );
    }
    axum::Json(serde_json::Value::Object(obj)).into_response()
}

/// `GET /mgmt/bpl/resetFailoverCaches`
///
/// Java exposes this for clearing the cross-archiver failover lookup cache.
/// We have no failover cache yet (Phase 7 introduces it), so this is a
/// no-op that returns `ok`. When failover lands the impl wires up to the
/// real cache.
pub async fn reset_failover_caches(
    State(_state): State<AppState>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(axum::Json(serde_json::json!({
        "status": "ok",
        "cleared": 0,
    })))
}

#[cfg(test)]
mod tests {
    use super::java_decimal;

    #[test]
    fn java_decimal_formats_as_decimal_format_does() {
        for (value, text) in [
            (0.0, "0"),
            (0.5, ".5"),
            (0.125, ".12"),
            (100.0, "100"),
            (1234.0, "1,234"),
            (1234.5, "1,234.5"),
            (1_234_567.891, "1,234,567.89"),
        ] {
            assert_eq!(java_decimal(value), text, "{value}");
        }
    }
}
