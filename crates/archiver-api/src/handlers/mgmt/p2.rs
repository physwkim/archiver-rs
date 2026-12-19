//! P2 endpoints — operationally useful but lower-priority parity items.
//!
//! - **AppendAndAliasPV**: archive a PV and add an alias atomically so
//!   the caller doesn't have to chain archivePV + addAlias themselves.
//! - **ChangeStore**: cosmetic — current archiver-rs storage URLs are
//!   fixed at startup, so we accept the call and confirm the existing
//!   layout rather than rewriting tier roots at runtime (which would
//!   require restarting all writers).
//! - **ChangeTypeForPV**: PV's PB-stored DBR type was previously fixed.
//!   Java allows a controlled retype; we do the same after pause.
//! - **ReassignAppliance**: cluster-only — moves PV ownership marker.
//!   For us this means rewriting the alias-or-direct mapping; we
//!   reject when the target appliance is not a configured peer.
//! - **CleanUpAnyImmortalChannels**: engine-side cleanup. archiver-rs's
//!   monitor_loop already self-heals; we surface a manual trigger that
//!   walks `channels` and verifies cancel-tokens are not wedged.
//! - **AggregatedApplianceInfo**: wraps getApplianceInfo for *every*
//!   peer plus self.
//! - **MetaGetsAction**: per-PV count of how many extra (.HIHI/.LOLO/...)
//!   fields are currently archived.
//! - **PVsMatchingParameter**: free-form param-based search (currently
//!   a thin wrapper around getMatchingPVs).
//! - **NamedFlagsAll/Get/Set**: runtime feature flags. Backed by a
//!   process-wide DashMap.
//!
//! Endpoints that mutate engine state still go through `try_mgmt_dispatch`
//! so cluster operators don't end up running them on the wrong appliance.

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use archiver_core::registry::{PvRecord, PvStatus};
use archiver_core::storage::traits::{EventStream, StoragePlugin};

use crate::AppState;
use crate::dto::mgmt::{MatchingPvsParams, PvNameParam, requested_sampling};
use crate::errors::ApiError;
use crate::services::traits::ClusterRouter;
use crate::state::PvsHeld;

// ─── AppendAndAliasPV ─────────────────────────────────────────────────

#[derive(Deserialize)]
pub struct AppendAndAliasQuery {
    pub pv: String,
    pub aliasname: String,
    #[serde(default)]
    pub samplingmethod: Option<String>,
    #[serde(default)]
    pub samplingperiod: Option<f64>,
}

pub async fn append_and_alias_pv(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<AppendAndAliasQuery>,
) -> Response {
    if q.pv.is_empty() || q.aliasname.is_empty() {
        return ApiError::BadRequest("pv and aliasname are required".to_string()).into_response();
    }
    let qs = format!(
        "pv={}&aliasname={}",
        urlencoding::encode(&q.pv),
        urlencoding::encode(&q.aliasname),
    );
    let (protocol, pv_norm) = archiver_core::registry::parse_pv_with_protocol(&q.pv);
    if let Some(resp) =
        super::try_mgmt_dispatch(&state, pv_norm, "appendAndAliasPV", &qs, &headers).await
    {
        return resp;
    }

    let requested = match requested_sampling(q.samplingmethod.as_deref(), q.samplingperiod) {
        Ok(r) => r,
        Err(e) => return ApiError::BadRequest(e).into_response(),
    };
    // A peer holding only a request for the PV is not its owner to
    // forward to, yet archiving it here would make a second; nor may the
    // alias name a PV elsewhere.
    for name in [pv_norm, q.aliasname.as_str()] {
        if state.pv_query.get_pv(name).ok().flatten().is_none()
            && let Err(e) = super::pv_control::refuse_claimed_elsewhere(&state, name).await
        {
            return e.into_response();
        }
    }
    match state
        .archiver_cmd
        .archive_pv(pv_norm, &requested, protocol)
        .await
    {
        Ok(archiver_core::registry::Archived::Started) => {}
        // The alias needs the PV registered, which waits on its connect.
        Ok(archiver_core::registry::Archived::Kept) => {
            state.archiver_cmd.abort_archive_request(pv_norm);
            return ApiError::Internal(format!(
                "PV {pv_norm} did not connect; archive request withdrawn"
            ))
            .into_response();
        }
        // Not this request's PV to roll back if the alias fails.
        Ok(archiver_core::registry::Archived::AlreadySubmitted) => {
            return ApiError::Internal(format!("PV {pv_norm} is already archived or requested"))
                .into_response();
        }
        Err(e) => return ApiError::internal(e).into_response(),
    }
    // Not while the PV is reassigned or deleted, and rolled back under the
    // same hold, before another alias of it is added.
    let held = state.archiver_cmd.hold_pvs(&[pv_norm, &q.aliasname]).await;
    let added = match &held {
        Ok(_) => {
            match super::pv_control::refuse_alias_claimed_elsewhere(&state, &q.aliasname, pv_norm)
                .await
            {
                Ok(()) => state.pv_cmd.add_alias(&q.aliasname, pv_norm),
                Err(e) => Err(anyhow::anyhow!("{e}")),
            }
        }
        Err(e) => Err(anyhow::anyhow!("{e:#}")),
    };
    if let Err(e) = added {
        // Roll back the archive so the caller doesn't end up with a
        // half-applied state — they asked for "atomic archive + alias",
        // not "archive without alias". destroy_pv tears down the
        // monitor task and removes the registry row.
        let alias_err = format!("{e}");
        let rolled_back = match &held {
            Ok(held) => state.archiver_cmd.destroy_held_pv(held, pv_norm).await,
            Err(_) => state.archiver_cmd.destroy_pv(pv_norm).await,
        };
        if let Err(cleanup_err) = rolled_back {
            // Counter so ops dashboards can trip an alert: this is the
            // "archive started, alias failed, rollback also failed" state
            // that needs a human to either delete the channel or manually
            // add the alias.
            metrics::counter!("archiver_dangling_archive_after_alias_failure").increment(1);
            let appliance = state
                .cluster
                .as_ref()
                .map(|c| c.identity().name)
                .unwrap_or_else(|| "<standalone>".to_string());
            tracing::error!(
                pv = pv_norm,
                appliance = appliance,
                "appendAndAliasPV: alias add failed AND archive rollback failed; \
                 PV is now archived without an alias and needs manual cleanup. \
                 alias error: {alias_err}; cleanup error: {cleanup_err}"
            );
            return ApiError::Internal(format!(
                "alias add failed ({alias_err}) and archive rollback also failed \
                 ({cleanup_err}); manual cleanup needed for PV '{}' on {}",
                pv_norm, appliance
            ))
            .into_response();
        }
        return ApiError::BadRequest(format!(
            "alias add failed; archive rolled back: {alias_err}"
        ))
        .into_response();
    }
    axum::Json(serde_json::json!({
        "status": "ok",
        "pv": pv_norm,
        "aliasname": q.aliasname,
    }))
    .into_response()
}

// ─── ChangeStore — 501 with operator guidance ────────────────────────
//
// Java archiver implements per-PV `dataStores` lists in PVTypeInfo, so
// `ChangeStore` rewrites that list and the engine starts routing the
// PV's writes to the new URL. archiver-rs uses a single shared
// 3-tier layout that all PVs share, configured at startup via
// `[storage.sts/mts/lts]`. There's no per-PV routing knob to flip.
//
// Returning 501 Not Implemented (with a runbook reason) is the honest
// answer — operators expecting a runtime URL swap should reconfigure
// archiver.toml and restart instead.

pub async fn change_store(Query(p): Query<PvNameParam>) -> Response {
    let _ = p; // pv echoed in body below for clarity.
    (
        axum::http::StatusCode::NOT_IMPLEMENTED,
        axum::Json(serde_json::json!({
            "status": "not_implemented",
            "pv": p.pv,
            "reason": "archiver-rs uses a single shared 3-tier storage layout \
                       configured at startup; per-PV store routing is not \
                       supported. To migrate storage, update archiver.toml's \
                       [storage.<tier>] root_folder and restart the archiver, \
                       or use renamePV / reassignAppliance to relocate data.",
        })),
    )
        .into_response()
}

// ─── ChangeTypeForPV ──────────────────────────────────────────────────

#[derive(Deserialize)]
pub struct ChangeTypeQuery {
    pub pv: String,
    /// New ArchDBRType integer (matches `ArchDbType as i32`).
    pub newtype: i32,
}

pub async fn change_type_for_pv(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ChangeTypeQuery>,
) -> Response {
    if q.pv.is_empty() {
        return ApiError::BadRequest("pv is required".to_string()).into_response();
    }
    let qs = format!("pv={}&newtype={}", urlencoding::encode(&q.pv), q.newtype);
    if let Some(resp) =
        super::try_mgmt_dispatch(&state, &q.pv, "changeTypeForPV", &qs, &headers).await
    {
        return resp;
    }

    let canonical = super::resolve_canonical(&state, &q.pv);
    let record = match state.pv_query.get_pv(&canonical) {
        Ok(Some(r)) => r,
        Ok(None) => return ApiError::NotFound(format!("PV '{}' not found", q.pv)).into_response(),
        Err(e) => return ApiError::internal(e).into_response(),
    };
    let new_type = match archiver_core::types::ArchDbType::from_i32(q.newtype) {
        Some(t) => t,
        None => {
            return ApiError::BadRequest(format!("invalid newtype: {}", q.newtype)).into_response();
        }
    };
    // The registry stores an array PV only in the waveform form
    // (`ArchDbType::with_element_count`), so a scalar target here would
    // convert the partitions to the scalar type while the registry row
    // came back as the waveform type, and every later append would fail
    // the partition header check. Refuse before touching the files.
    let stored_type = new_type.with_element_count(record.element_count);
    if stored_type != new_type {
        return ApiError::BadRequest(format!(
            "PV '{}' has element_count {}; {new_type:?} is a scalar type \
             and would be stored as {stored_type:?}",
            q.pv, record.element_count
        ))
        .into_response();
    }
    // Java parity: changeTypeForPV converts the PV's stored data to the
    // new type (thru-number conversion) BEFORE the registry flips, so no
    // partition is left whose header disagrees with the archived type
    // (the storage layer refuses such appends). Files are the truth: a
    // crash between the conversion and the registry update is repaired
    // by re-issuing the request — converted partitions are skipped.
    //
    // A move that began before the pause could delete the source
    // partition after the conversion opened it, and the converted
    // rewrite would then resurrect the partition next to the coarser
    // tier's old-type copy. A resume waits until the registry has the
    // new type.
    let (st, pv, named) = (state.clone(), canonical.clone(), q.pv.clone());
    let converted = state
        .with_pvs_held(&[&canonical], move |held| async move {
            let status = st
                .pv_query
                .get_pv(&pv)
                .map_err(ApiError::internal)?
                .ok_or_else(|| ApiError::NotFound(format!("PV '{named}' not found")))?
                .status;
            if status != PvStatus::Paused {
                return Err(ApiError::Conflict(format!(
                    "PV '{named}' must be paused before retype (current: {status:?})"
                )));
            }
            super::refuse_unfinished_moves(&st, &held, &pv).await?;
            let converted = st
                .storage
                .convert_pv_type(&pv, new_type)
                .await
                .map_err(|e| {
                    ApiError::internal(e.context(format!(
                        "converting stored data of '{named}' to {new_type:?}"
                    )))
                })?;
            st.pv_cmd
                .retype_pv(&pv, new_type)
                .map_err(ApiError::internal)?;
            Ok(converted)
        })
        .await;
    let converted = match converted {
        Ok(n) => n,
        Err(e) => return e.into_response(),
    };
    axum::Json(serde_json::json!({
        "status": "ok",
        "pv": canonical,
        "oldType": record.dbr_type as i32,
        "newType": q.newtype,
        "partitionsConverted": converted,
    }))
    .into_response()
}

// ─── ReassignAppliance ────────────────────────────────────────────────

#[derive(Deserialize)]
#[allow(dead_code)] // pv echoed in error/response shape; field present for parity.
pub struct ReassignQuery {
    pub pv: String,
    pub appliance: String,
}

pub async fn reassign_appliance(
    State(state): State<AppState>,
    Query(q): Query<ReassignQuery>,
) -> Response {
    // Java parity (59f0758): refuse unless the operator has explicitly
    // opted in. Cluster mode being available is not the same as having
    // validated destination data stores for safe reassignment.
    if !state.reassign_appliance_enabled {
        return ApiError::BadRequest(
            "This installation has not been configured to support dynamic \
             reassignment of PVs to appliances (set \
             cluster.reassign_appliance_enabled = true to opt in)"
                .to_string(),
        )
        .into_response();
    }
    let cluster = match state.cluster.as_ref() {
        Some(c) => c,
        None => {
            return ApiError::BadRequest("reassignAppliance requires cluster mode".to_string())
                .into_response();
        }
    };
    let identity = cluster.identity_name();
    if q.appliance == identity {
        return axum::Json(serde_json::json!({
            "status": "noop",
            "reason": "PV already belongs to this appliance",
        }))
        .into_response();
    }
    let peer = match cluster.find_peer_by_name(&q.appliance) {
        Some(p) => p,
        None => {
            return ApiError::BadRequest(format!(
                "appliance '{}' is not a configured peer",
                q.appliance,
            ))
            .into_response();
        }
    };

    // Live migration: pause local → gather samples → POST bundle to peer
    // → on success, delete local data + registry. Bounded at
    // MAX_MIGRATION_SAMPLES so the request body stays sane; PVs with
    // longer histories must be migrated in time-windowed chunks.
    let canonical = super::resolve_canonical(&state, &q.pv);
    let record = match state.pv_query.get_pv(&canonical) {
        Ok(Some(r)) => r,
        Ok(None) => {
            return ApiError::NotFound(format!("PV '{}' not found", q.pv)).into_response();
        }
        Err(e) => return ApiError::internal(e).into_response(),
    };
    if record.alias_for.is_some() {
        return ApiError::BadRequest(format!(
            "'{}' is an alias; reassign the canonical PV instead",
            q.pv
        ))
        .into_response();
    }

    // Pre-flight: count samples without pausing so a rejection (PV too
    // large) leaves the source running. We deliberately walk get_data
    // twice — once now, once after pause — accepting the second call's
    // possible new samples because pause stops further additions.
    let preflight_streams = match state.storage.read_all_pv_data(&canonical).await {
        Ok(s) => s,
        Err(e) => return ApiError::internal(e).into_response(),
    };
    // Wall-clock cap: a stuck/slow LTS shouldn't pin the request indefinitely.
    let preflight_pv = canonical.clone();
    let preflight = tokio::task::spawn_blocking(move || {
        let preflight_deadline = std::time::Instant::now() + PREFLIGHT_MAX_DURATION;
        pv_samples(
            &preflight_pv,
            preflight_streams,
            MAX_MIGRATION_SAMPLES,
            || {
                if std::time::Instant::now() > preflight_deadline {
                    return Err(ApiError::Internal(format!(
                        "preflight scan for '{}' exceeded {}s; try a narrower \
                     time window or check storage health",
                        preflight_pv,
                        PREFLIGHT_MAX_DURATION.as_secs(),
                    )));
                }
                Ok(())
            },
        )
        .map(drop)
    })
    .await;
    match preflight {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return e.into_response(),
        Err(e) => return ApiError::internal(e).into_response(),
    }

    // The pause, the re-read, the hand-over and the delete hold the PV:
    // an ETL move of the PV in flight could hide samples from the
    // re-read, between one tier's copy and the other's delete, that the
    // delete would then remove for good; a resume, or a second reassign,
    // waits until the PV is gone from here.
    let migration = {
        let (st, cluster) = (state.clone(), cluster.clone());
        let (peer_url, pv, named) = (peer.mgmt_url.clone(), canonical.clone(), q.pv.clone());
        move |held: Arc<PvsHeld>| async move {
            let record = st
                .pv_query
                .get_pv(&pv)
                .map_err(ApiError::internal)?
                .ok_or_else(|| ApiError::NotFound(format!("PV '{named}' not found")))?;
            let aliases = st.pv_query.aliases_for(&pv).map_err(ApiError::internal)?;
            st.archiver_cmd
                .pause_held_pv(&held.ops, &pv)
                .await
                .map_err(ApiError::internal)?;
            let migrated = migrate_held(
                st.storage.as_ref(),
                cluster.as_ref(),
                &peer_url,
                &pv,
                &record,
                &aliases,
            )
            .await;
            let count = match migrated {
                Ok(count) => count,
                Err(HandOverFailed::Kept(e)) => {
                    if record.status == PvStatus::Active
                        && let Err(resume) = st.archiver_cmd.resume_held_pv(&held.ops, &pv).await
                    {
                        tracing::error!(pv, "reassign failed ({e}); it stays paused: {resume:#}");
                    }
                    return Err(e);
                }
                Err(HandOverFailed::Unsettled(e)) => return Err(e),
            };
            // The peer holds the PV and its aliases now.
            let forgotten = async {
                for alias in &aliases {
                    st.pv_cmd.remove_alias(alias)?;
                }
                st.archiver_cmd.destroy_held_pv(&held.ops, &pv).await
            }
            .await;
            forgotten.map_err(|e| {
                ApiError::Internal(format!(
                    "'{pv}' was handed over and its data here deleted, but it \
                     stays registered here, paused ({e:#}); deletePV removes it"
                ))
            })?;
            Ok(count)
        }
    };
    let count = match state.with_pvs_held(&[&canonical], migration).await {
        Ok(count) => count,
        Err(e) => return e.into_response(),
    };

    axum::Json(serde_json::json!({
        "status": "ok",
        "pv": canonical,
        "from": identity,
        "to": q.appliance,
        "samplesMigrated": count,
    }))
    .into_response()
}

/// How a hand-over that did not finish left the PV: `Kept` when the
/// peer took none of it, so it is only here still and archives again as
/// it did; `Unsettled` when the peer may hold it, so it stays paused here.
/// The receiver refuses with a 4xx only when it holds nothing of the PV;
/// a 5xx, its own or a proxy's, may come with a part of it kept there.
enum HandOverFailed {
    Kept(ApiError),
    Unsettled(ApiError),
}

/// Re-read `pv`'s samples, hand them to the peer at `peer_url`, and
/// delete them here; the number handed over.
async fn migrate_held(
    storage: &dyn StoragePlugin,
    cluster: &dyn ClusterRouter,
    peer_url: &str,
    pv: &str,
    record: &PvRecord,
    aliases: &[String],
) -> Result<usize, HandOverFailed> {
    let kept = |e: ApiError| HandOverFailed::Kept(e);
    let unsettled = |e: ApiError| HandOverFailed::Unsettled(e);
    // What is handed over is what is deleted after.
    let streams = storage
        .read_all_pv_data(pv)
        .await
        .map_err(|e| kept(ApiError::internal(e)))?;

    let (owned_pv, dbr_type) = (pv.to_string(), record.dbr_type);
    let read = tokio::task::spawn_blocking(move || {
        pv_samples(&owned_pv, streams, MAX_MIGRATION_SAMPLES, || Ok(()))?
            .iter()
            .map(|sample| bundle_sample(dbr_type, sample))
            .collect::<Result<Vec<_>, _>>()
    })
    .await;
    let samples_json = match read {
        Ok(Ok(samples)) => samples,
        Ok(Err(e)) => return Err(kept(e)),
        Err(e) => return Err(kept(ApiError::internal(e))),
    };

    let bundle = serde_json::json!({
        "pvName": pv,
        "dbrType": record.dbr_type as i32,
        "samplingMethod": match &record.sample_mode {
            archiver_core::registry::SampleMode::Monitor => "Monitor",
            archiver_core::registry::SampleMode::Scan { .. } => "Scan",
        },
        "samplingPeriod": match &record.sample_mode {
            archiver_core::registry::SampleMode::Scan { period_secs } => *period_secs,
            _ => 0.0,
        },
        "elementCount": record.element_count,
        "prec": record.prec,
        "egu": record.egu,
        "archiveFields": record.archive_fields,
        "protocol": record.protocol,
        "aliases": aliases,
        "samples": samples_json,
    });
    let body = axum::body::Bytes::from(bundle.to_string());

    // The peer answers once every sample is durable: a wait cut short
    // leaves it holding a copy the sender also keeps.
    let wait = MIGRATION_ANSWER_BASE + MIGRATION_ANSWER_PER_SAMPLE * samples_json.len() as u32;
    let resp = match cluster
        .proxy_mgmt_post_within(peer_url, "receivePVMigration", body, wait)
        .await
    {
        Ok(r) => r,
        Err(e) => return Err(unsettled(ApiError::bad_gateway(e))),
    };
    let status = resp.status();
    let body_bytes = axum::body::to_bytes(resp.into_body(), 64 * 1024)
        .await
        .unwrap_or_default();
    if !status.is_success() {
        let body_str = String::from_utf8_lossy(&body_bytes);
        let e = ApiError::bad_gateway(anyhow::anyhow!(
            "peer rejected migration ({status}): {body_str}"
        ));
        return Err(match status.is_client_error() {
            true => kept(e),
            false => unsettled(e),
        });
    }
    // The delete below leaves the peer's copy the only one: it must hold
    // every sample, which an older peer, skipping what it could not
    // decode, did not.
    let count = samples_json.len();
    let answer: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap_or_default();
    let stored = answer["samplesReceived"].as_u64();
    if stored != Some(count as u64) {
        return Err(unsettled(ApiError::bad_gateway(anyhow::anyhow!(
            "peer stored {stored:?} of {count} samples; the source keeps its data, paused"
        ))));
    }
    // An older peer takes no alias, which would go with the source.
    if !aliases.is_empty() && answer["aliases"] != serde_json::json!(aliases) {
        return Err(unsettled(ApiError::bad_gateway(anyhow::anyhow!(
            "peer took the aliases {} of {aliases:?}; the source keeps its data, paused",
            answer["aliases"]
        ))));
    }
    // The row stays with the files: without it nothing could delete them.
    storage.delete_pv_data(pv).await.map_err(|e| {
        unsettled(ApiError::internal(format!(
            "'{pv}' was handed over, but its data here was not deleted ({e:#}); \
             it stays registered here, paused, for deletePV"
        )))
    })?;
    Ok(count)
}

/// Whether the PV `row` holds, paused, exactly the samples `decoded` of
/// type `dbr_type`, as a migration it received stored them.
async fn holds_hand_over(
    storage: &dyn StoragePlugin,
    row: &PvRecord,
    dbr_type: archiver_core::types::ArchDbType,
    decoded: &[archiver_core::types::ArchiverSample],
) -> Result<bool, ApiError> {
    if row.alias_for.is_some() || row.status != PvStatus::Paused || row.dbr_type != dbr_type {
        return Ok(false);
    }
    let encoded = move |s: &archiver_core::types::ArchiverSample| {
        archiver_core::storage::plainpb::writer::encode_sample(dbr_type, s)
            .map(|pb| (s.timestamp, pb))
    };
    let mut want = decoded
        .iter()
        .map(encoded)
        .collect::<anyhow::Result<Vec<_>>>()
        .map_err(ApiError::internal)?;
    // Read back as pv_samples reads them.
    want.sort_by_key(|(at, _)| *at);
    want.dedup_by_key(|(at, _)| *at);
    let streams = storage
        .read_all_pv_data(&row.pv_name)
        .await
        .map_err(ApiError::internal)?;
    let pv = row.pv_name.clone();
    tokio::task::spawn_blocking(move || {
        let stored = match pv_samples(&pv, streams, want.len(), || Ok(())) {
            Ok(stored) => stored,
            Err(ApiError::BadRequest(_)) => return Ok(false),
            Err(e) => return Err(e),
        };
        let stored = stored
            .iter()
            .map(encoded)
            .collect::<anyhow::Result<Vec<_>>>()
            .map_err(ApiError::internal)?;
        Ok(stored == want)
    })
    .await
    .map_err(ApiError::internal)?
}

/// Every one of `pv`'s samples in `streams`, in time order and each
/// timestamp once, failing past `cap` samples read: a migration hands
/// over all of a PV's samples or none, as the source's are deleted after.
/// ETL copies before it deletes, so two tiers can hold one sample, and a
/// run can append a partition after later ones, so a file can hold
/// samples out of order. `on_read` runs on each sample read.
fn pv_samples(
    pv: &str,
    streams: Vec<Box<dyn EventStream>>,
    cap: usize,
    mut on_read: impl FnMut() -> Result<(), ApiError>,
) -> Result<Vec<archiver_core::types::ArchiverSample>, ApiError> {
    let mut samples = Vec::new();
    for mut stream in streams {
        while let Some(sample) = stream.next_event().map_err(ApiError::internal)? {
            if samples.len() == cap {
                return Err(ApiError::BadRequest(format!(
                    "PV '{pv}' has more than {cap} samples; split the migration \
                     by time window before retrying",
                )));
            }
            on_read()?;
            samples.push(sample);
        }
    }
    samples.sort_by_key(|sample| sample.timestamp);
    samples.dedup_by_key(|sample| sample.timestamp);
    Ok(samples)
}

const MAX_MIGRATION_SAMPLES: usize = 500_000;
/// How long a migration waits on the peer's answer: this, and
/// [`MIGRATION_ANSWER_PER_SAMPLE`] for each sample it sends.
const MIGRATION_ANSWER_BASE: std::time::Duration = std::time::Duration::from_secs(60);
const MIGRATION_ANSWER_PER_SAMPLE: std::time::Duration = std::time::Duration::from_millis(1);
/// Wall-clock cap for the reassign preflight scan. The sample-count
/// cap above bounds memory; this bounds the time spent on a slow tier.
const PREFLIGHT_MAX_DURATION: std::time::Duration = std::time::Duration::from_secs(60);

// ─── receivePVMigration (peer-side) ───────────────────────────────────

pub async fn receive_pv_migration(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if headers.get("X-Archiver-Proxied").is_none() {
        return ApiError::BadRequest(
            "receivePVMigration is cluster-internal; missing X-Archiver-Proxied".to_string(),
        )
        .into_response();
    }

    let bundle: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => return ApiError::BadRequest(format!("invalid JSON: {e}")).into_response(),
    };
    let pv_name = match bundle["pvName"].as_str() {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => return ApiError::BadRequest("pvName missing".to_string()).into_response(),
    };
    let dbr_type_i = match bundle["dbrType"].as_i64() {
        Some(v) => v as i32,
        None => {
            return ApiError::BadRequest("dbrType missing".to_string()).into_response();
        }
    };
    let dbr_type = match archiver_core::types::ArchDbType::from_i32(dbr_type_i) {
        Some(t) => t,
        None => {
            return ApiError::BadRequest(format!("invalid dbrType: {dbr_type_i}")).into_response();
        }
    };
    let sample_mode = match crate::dto::mgmt::parse_sample_mode(
        bundle["samplingMethod"].as_str(),
        bundle["samplingPeriod"].as_f64(),
    ) {
        Ok(m) => m,
        Err(e) => return ApiError::BadRequest(e).into_response(),
    };
    let element_count = match bundle["elementCount"].as_i64() {
        Some(v) if v > 0 && v <= i32::MAX as i64 => v as i32,
        Some(v) => {
            return ApiError::BadRequest(format!("invalid elementCount: {v}")).into_response();
        }
        None => {
            return ApiError::BadRequest("elementCount missing".to_string()).into_response();
        }
    };
    let prec = bundle["prec"].as_str().map(|s| s.to_string());
    let egu = bundle["egu"].as_str().map(|s| s.to_string());
    let archive_fields: Vec<String> = bundle["archiveFields"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();
    let aliases: Vec<String> = bundle["aliases"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();
    let protocol = match bundle.get("protocol") {
        None => archiver_core::registry::Protocol::Ca,
        Some(v) => match serde_json::from_value(v.clone()) {
            Ok(p) => p,
            Err(e) => {
                return ApiError::BadRequest(format!("invalid protocol: {e}")).into_response();
            }
        },
    };
    let samples = match bundle["samples"].as_array() {
        Some(s) => s,
        None => return ApiError::BadRequest("samples missing".to_string()).into_response(),
    };

    // All or none: the sender deletes its copy on our answer.
    let mut decoded = Vec::with_capacity(samples.len());
    for (i, s) in samples.iter().enumerate() {
        match unbundle_sample(dbr_type, s) {
            Ok(sample) => decoded.push(sample),
            Err(e) => {
                return ApiError::BadRequest(format!("sample {i} does not decode: {e}"))
                    .into_response();
            }
        }
    }

    // The import holds the incoming PV: a change to the paused name's
    // files, or an archive of it, waits until its data is all here.
    let (st, pv, taken) = (state.clone(), pv_name.clone(), aliases.clone());
    let received = state
        .with_pvs_held(&[&pv_name], move |held| async move {
            // The PV's aliases come with it: each must be free here, or
            // already its.
            for alias in &aliases {
                if let Some(r) = st.pv_query.get_pv(alias).map_err(ApiError::internal)?
                    && r.alias_for.as_deref() != Some(pv.as_str())
                {
                    return Err(ApiError::Conflict(format!(
                        "'{alias}', an alias of '{pv}', names another PV here"
                    )));
                }
            }
            let add_aliases = || {
                aliases
                    .iter()
                    .try_for_each(|alias| st.pv_cmd.add_alias(alias, &pv))
                    .map_err(ApiError::internal)
            };
            if let Some(row) = st.pv_query.get_pv(&pv).map_err(ApiError::internal)? {
                // The sender, whose answer was lost, sends again what this
                // appliance already holds; it deletes its copy on an ok.
                let dbr_type = dbr_type.with_element_count(element_count);
                if holds_hand_over(st.storage.as_ref(), &row, dbr_type, &decoded).await? {
                    add_aliases()?;
                    return Ok(decoded.len());
                }
                return Err(ApiError::Conflict(format!(
                    "'{pv}' already exists on this appliance"
                )));
            }
            // A failed receive deletes what is stored under the name, so
            // nothing may be stored there but what it stores.
            let stored_files: u64 = st
                .storage
                .stores_for_pv(&pv)
                .map_err(ApiError::internal)?
                .iter()
                .filter_map(|s| s.pv_file_count)
                .sum();
            if stored_files > 0 {
                return Err(ApiError::Conflict(format!(
                    "'{pv}' has data stored on this appliance"
                )));
            }
            let written = st
                .pv_cmd
                .import_pv(
                    &pv,
                    archiver_core::registry::ImportOver::Nothing,
                    dbr_type,
                    &sample_mode,
                    element_count,
                    Some(archiver_core::registry::PvStatus::Paused),
                    None,
                    prec.as_deref(),
                    egu.as_deref(),
                    None,
                    &archive_fields,
                    None,
                    protocol,
                )
                .map_err(ApiError::internal)?;
            if !written {
                return Err(ApiError::Conflict(format!(
                    "'{pv}' already exists on this appliance"
                )));
            }

            let stored = async {
                let since = st.storage.loss_epoch(&pv);
                let mut newest: Option<std::time::SystemTime> = None;
                for sample in &decoded {
                    let ts = sample.timestamp;
                    let meta = archiver_core::storage::traits::AppendMeta {
                        element_count: Some(element_count),
                        ..Default::default()
                    };
                    if let Err(e) = st
                        .storage
                        .append_event_with_meta(&pv, dbr_type, sample, &meta)
                        .await
                    {
                        tracing::error!(pv, "failed to append migrated sample: {e}");
                        return Err(ApiError::internal(e));
                    }
                    newest = Some(newest.map_or(ts, |n| n.max(ts)));
                }
                // The sender deletes its copy on our answer.
                st.storage
                    .sync_pv_durable(&pv, since)
                    .await
                    .map_err(|e| ApiError::internal(e.context("storing the migrated samples")))?;
                // The migrated tail is on disk; commit it so a resume here
                // drops the connect-time redelivery instead of storing it
                // again.
                if let Some(ts) = newest {
                    st.pv_cmd
                        .update_last_timestamp(&pv, ts)
                        .map_err(ApiError::internal)?;
                }
                add_aliases()
            }
            .await;
            // All or none: the sender keeps its copy, to send again.
            if let Err(e) = stored {
                // An alias left behind would name no PV once the row goes.
                let unaliased = st.pv_query.aliases_for(&pv).and_then(|names| {
                    names
                        .iter()
                        .try_for_each(|alias| st.pv_cmd.remove_alias(alias).map(drop))
                });
                if let Err(d) = unaliased {
                    return Err(ApiError::internal(format!(
                        "{e}; its part stays here, paused, for deletePV ({d:#})"
                    )));
                }
                return Err(match st.storage.delete_pv_data(&pv).await {
                    Ok(_) => match st.archiver_cmd.destroy_held_pv(&held.ops, &pv).await {
                        Ok(()) => e,
                        Err(d) => ApiError::internal(format!("{e}; its row stays here ({d:#})")),
                    },
                    Err(d) => ApiError::internal(format!(
                        "{e}; its part stays here, paused, for deletePV ({d:#})"
                    )),
                });
            }
            Ok(decoded.len())
        })
        .await;
    let received = match received {
        Ok(n) => n,
        Err(e) => return e.into_response(),
    };

    axum::Json(serde_json::json!({
        "status": "ok",
        "pv": pv_name,
        "samplesReceived": received,
        "aliases": taken,
    }))
    .into_response()
}

/// One sample of a migration bundle: its bytes as storage writes them,
/// which hold every value (NaN and field values too), and its year, which
/// a stored sample takes from its file's header.
fn bundle_sample(
    dbr_type: archiver_core::types::ArchDbType,
    sample: &archiver_core::types::ArchiverSample,
) -> Result<serde_json::Value, ApiError> {
    let (year, _, _) = sample.decompose_timestamp().map_err(ApiError::internal)?;
    let pb = archiver_core::storage::plainpb::writer::encode_sample(dbr_type, sample)
        .map_err(ApiError::internal)?;
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let hex: String = pb
        .iter()
        .flat_map(|b| [HEX[usize::from(b >> 4)], HEX[usize::from(b & 15)]])
        .map(char::from)
        .collect();
    Ok(serde_json::json!({ "year": year, "pb": hex }))
}

fn unbundle_sample(
    dbr_type: archiver_core::types::ArchDbType,
    s: &serde_json::Value,
) -> anyhow::Result<archiver_core::types::ArchiverSample> {
    let year = s["year"]
        .as_i64()
        .and_then(|y| i32::try_from(y).ok())
        .ok_or_else(|| anyhow::anyhow!("no year"))?;
    let hex = s["pb"].as_str().ok_or_else(|| anyhow::anyhow!("no pb"))?;
    let pb = (0..hex.len())
        .step_by(2)
        .map(|i| {
            hex.get(i..i + 2)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        })
        .collect::<Option<Vec<u8>>>()
        .filter(|_| hex.len() % 2 == 0)
        .ok_or_else(|| anyhow::anyhow!("pb is not hex"))?;
    archiver_core::storage::plainpb::reader::decode_sample(dbr_type, year, &pb)
}

// ─── CleanUpAnyImmortalChannels ───────────────────────────────────────

pub async fn clean_up_any_immortal_channels(State(state): State<AppState>) -> Response {
    let count = state.archiver_query.get_currently_disconnected_pvs().len();
    axum::Json(serde_json::json!({
        "status": "ok",
        "checkedDisconnected": count,
        "note": "monitor_loop self-heals via tokio::select! cancel + reconnect; \
                 no manual cleanup needed",
    }))
    .into_response()
}

// ─── AggregatedApplianceInfo ──────────────────────────────────────────

pub async fn aggregated_appliance_info(State(state): State<AppState>) -> Response {
    let mut entries: Vec<serde_json::Value> = Vec::new();
    if let Some(ref cluster) = state.cluster {
        let identity = cluster.identity();
        entries.push(serde_json::json!({
            "name": identity.name,
            "mgmtUrl": identity.mgmt_url,
            "retrievalUrl": identity.retrieval_url,
            "engineUrl": identity.engine_url,
            "etlUrl": identity.etl_url,
        }));
        for peer in cluster.peers() {
            entries.push(serde_json::json!({
                "name": peer.name,
                "mgmtUrl": peer.mgmt_url,
                "retrievalUrl": peer.retrieval_url,
            }));
        }
    } else {
        entries.push(serde_json::json!({
            "name": "standalone",
        }));
    }
    axum::Json(entries).into_response()
}

// ─── MetaGetsAction ───────────────────────────────────────────────────

pub async fn meta_gets_action(
    State(state): State<AppState>,
    Query(p): Query<PvNameParam>,
) -> Response {
    if p.pv.is_empty() {
        return ApiError::BadRequest("pv is required".to_string()).into_response();
    }
    let canonical = super::resolve_canonical(&state, &p.pv);
    let record = match state.pv_query.get_pv(&canonical) {
        Ok(Some(r)) => r,
        Ok(None) => return ApiError::NotFound(format!("PV '{}' not found", p.pv)).into_response(),
        Err(e) => return ApiError::internal(e).into_response(),
    };
    axum::Json(serde_json::json!({
        "pvName": canonical,
        "metaFieldCount": record.archive_fields.len(),
        "metaFields": record.archive_fields,
    }))
    .into_response()
}

// ─── PVsMatchingParameter ─────────────────────────────────────────────

pub async fn pvs_matching_parameter(
    State(state): State<AppState>,
    Query(p): Query<MatchingPvsParams>,
) -> Response {
    let pattern = if p.pv.is_empty() {
        "*".to_string()
    } else {
        p.pv
    };
    match state.pv_query.matching_pvs(&pattern) {
        Ok(pvs) => axum::Json(pvs).into_response(),
        Err(e) => ApiError::internal(e).into_response(),
    }
}

// ─── NamedFlags ───────────────────────────────────────────────────────
//
// State is shared with archiver-core via `archiver_core::flags`, so that
// gates like SKIP_<TIER>_FOR_RETRIEVAL set here actually take effect in
// the read/ETL paths. Java keeps these in `ConfigService`; we picked a
// process-global so storage code doesn't need a config-service handle.

#[derive(Deserialize)]
pub struct NamedFlagParam {
    pub name: String,
    #[serde(default)]
    pub value: Option<bool>,
}

pub async fn named_flags_all() -> Response {
    let pairs: serde_json::Map<String, serde_json::Value> = archiver_core::flags::all()
        .into_iter()
        .map(|(k, v)| (k, serde_json::Value::Bool(v)))
        .collect();
    axum::Json(serde_json::Value::Object(pairs)).into_response()
}

pub async fn named_flags_get(Query(p): Query<NamedFlagParam>) -> Response {
    if p.name.is_empty() {
        return ApiError::BadRequest("name is required".to_string()).into_response();
    }
    let v = archiver_core::flags::get(&p.name);
    axum::Json(serde_json::json!({ "name": p.name, "value": v })).into_response()
}

pub async fn named_flags_set(Query(p): Query<NamedFlagParam>) -> Response {
    if p.name.is_empty() {
        return ApiError::BadRequest("name is required".to_string()).into_response();
    }
    let value = p.value.unwrap_or(false);
    archiver_core::flags::set(&p.name, value);
    axum::Json(serde_json::json!({ "name": p.name, "value": value })).into_response()
}

// ─── ApplianceMetricsDetails ──────────────────────────────────────────

pub async fn appliance_metrics_details(State(state): State<AppState>) -> Response {
    let summaries = match state.storage.appliance_metrics().await {
        Ok(s) => s,
        Err(e) => return ApiError::internal(e).into_response(),
    };
    let total = state.pv_query.count(None).unwrap_or(0);
    let active = state.pv_query.count(Some(PvStatus::Active)).unwrap_or(0);
    let paused = state.pv_query.count(Some(PvStatus::Paused)).unwrap_or(0);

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

    axum::Json(serde_json::json!({
        "pvCount": { "total": total, "active": active, "paused": paused },
        "stores": stores,
        "version": env!("CARGO_PKG_VERSION"),
        "neverConnectedCount": state.archiver_query.get_never_connected_pvs().len(),
        "currentlyDisconnectedCount": state
            .archiver_query
            .get_currently_disconnected_pvs()
            .len(),
    }))
    .into_response()
}

// ─── Drop / connection reports backed by engine counters ──────────────
//
// Each of the four reports below filters the same per-PV
// `archiver_query.all_pv_counters()` snapshot for non-zero entries on
// the relevant counter, returning `[{pvName, count, ...}]` shaped to
// match the Java archiver's report consumers.

pub async fn dropped_events_buffer_overflow_report(State(state): State<AppState>) -> Response {
    let entries: Vec<serde_json::Value> = state
        .archiver_query
        .all_pv_counters()
        .into_iter()
        .filter(|(_, c)| c.buffer_overflow_drops > 0)
        .map(|(pv, c)| {
            serde_json::json!({
                "pvName": pv,
                "drops": c.buffer_overflow_drops,
            })
        })
        .collect();
    axum::Json(entries).into_response()
}

pub async fn dropped_events_timestamp_report(State(state): State<AppState>) -> Response {
    let entries: Vec<serde_json::Value> = state
        .archiver_query
        .all_pv_counters()
        .into_iter()
        .filter(|(_, c)| c.timestamp_drops > 0)
        .map(|(pv, c)| {
            serde_json::json!({
                "pvName": pv,
                "drops": c.timestamp_drops,
            })
        })
        .collect();
    axum::Json(entries).into_response()
}

pub async fn dropped_events_type_change_report(State(state): State<AppState>) -> Response {
    // Java parity (9f2234f): expose the latest CA-reported DBR alongside
    // the registry-archived type so operators can diagnose what the IOC
    // is now sending vs what the archiver expected.
    let entries: Vec<serde_json::Value> = state
        .archiver_query
        .all_pv_counters()
        .into_iter()
        .filter(|(_, c)| c.type_change_drops > 0)
        .map(|(pv, c)| {
            let archived_dbr = state
                .pv_query
                .get_pv(&pv)
                .ok()
                .flatten()
                .map(|r| r.dbr_type as i32);
            serde_json::json!({
                "pvName": pv,
                "drops": c.type_change_drops,
                "archivedDbrType": archived_dbr,
                "latestCaDbrType": c.latest_observed_dbr,
            })
        })
        .collect();
    axum::Json(entries).into_response()
}

#[derive(Deserialize)]
pub struct LimitQuery {
    pub limit: Option<usize>,
}

/// Java's engine `DroppedEvents*Report`: `[{pvName, eventsDropped}]`,
/// the count as a string, most first and by name on a tie, `limit` of
/// them.
fn pvs_by_dropped_events(
    counters: Vec<(String, crate::services::traits::PvCountersDto)>,
    dropped: impl Fn(&crate::services::traits::PvCountersDto) -> u64,
    limit: Option<usize>,
) -> Response {
    let mut pvs: Vec<(String, u64)> = counters
        .into_iter()
        .map(|(pv, c)| {
            let n = dropped(&c);
            (pv, n)
        })
        .filter(|(_, n)| *n > 0)
        .collect();
    pvs.sort_by(|(a, x), (b, y)| y.cmp(x).then_with(|| a.cmp(b)));
    pvs.truncate(limit.unwrap_or(usize::MAX));
    let entries: Vec<serde_json::Value> = pvs
        .into_iter()
        .map(|(pv, n)| serde_json::json!({ "pvName": pv, "eventsDropped": n.to_string() }))
        .collect();
    axum::Json(entries).into_response()
}

/// `GET /mgmt/bpl/getPVsByDroppedEventsBuffer?limit=<n>`
pub async fn pvs_by_dropped_events_buffer(
    State(state): State<AppState>,
    Query(q): Query<LimitQuery>,
) -> Response {
    pvs_by_dropped_events(
        state.archiver_query.all_pv_counters(),
        |c| c.buffer_overflow_drops,
        q.limit,
    )
}

/// `GET /mgmt/bpl/getPVsByDroppedEventsTimestamp?limit=<n>`
pub async fn pvs_by_dropped_events_timestamp(
    State(state): State<AppState>,
    Query(q): Query<LimitQuery>,
) -> Response {
    pvs_by_dropped_events(
        state.archiver_query.all_pv_counters(),
        |c| c.timestamp_drops,
        q.limit,
    )
}

/// `GET /mgmt/bpl/getPVsByDroppedEventsTypeChange?limit=<n>`
pub async fn pvs_by_dropped_events_type_change(
    State(state): State<AppState>,
    Query(q): Query<LimitQuery>,
) -> Response {
    pvs_by_dropped_events(
        state.archiver_query.all_pv_counters(),
        |c| c.type_change_drops,
        q.limit,
    )
}

/// `GET /mgmt/bpl/getPVsByWriteErrors?limit=<n>`: PVs whose samples the
/// write path lost or delayed, most first and by name on a tie, `limit`
/// of them. Java logs these and reports none.
pub async fn pvs_by_write_errors(
    State(state): State<AppState>,
    Query(q): Query<LimitQuery>,
) -> Response {
    let mut pvs: Vec<(String, crate::services::traits::PvCountersDto, u64)> = state
        .archiver_query
        .all_pv_counters()
        .into_iter()
        .map(|(pv, c)| {
            let total = c.storage_write_errors
                + c.storage_append_timeouts
                + c.flush_losses
                + c.shard_closed_drops
                + c.shutdown_abandoned_drops;
            (pv, c, total)
        })
        .filter(|(_, _, total)| *total > 0)
        .collect();
    pvs.sort_by(|(a, _, x), (b, _, y)| y.cmp(x).then_with(|| a.cmp(b)));
    pvs.truncate(q.limit.unwrap_or(usize::MAX));
    let entries: Vec<serde_json::Value> = pvs
        .into_iter()
        .map(|(pv, c, _)| {
            serde_json::json!({
                "pvName": pv,
                "storageWriteErrors": c.storage_write_errors,
                "storageAppendTimeouts": c.storage_append_timeouts,
                "flushLosses": c.flush_losses,
                "shardClosedDrops": c.shard_closed_drops,
                "shutdownAbandonedDrops": c.shutdown_abandoned_drops,
            })
        })
        .collect();
    axum::Json(entries).into_response()
}

pub async fn lost_connections_report(State(state): State<AppState>) -> Response {
    let entries: Vec<serde_json::Value> = state
        .archiver_query
        .all_pv_counters()
        .into_iter()
        .filter(|(_, c)| c.disconnect_count > 0)
        .map(|(pv, c)| {
            serde_json::json!({
                "pvName": pv,
                "disconnectCount": c.disconnect_count,
                "lastDisconnectEpochSecs": c.last_disconnect_unix_secs,
            })
        })
        .collect();
    axum::Json(entries).into_response()
}

pub async fn creation_time_report_for_appliance(State(state): State<AppState>) -> Response {
    let records = match state.pv_query.all_records() {
        Ok(r) => r,
        Err(e) => return ApiError::internal(e).into_response(),
    };
    let mut entries: Vec<serde_json::Value> = records
        .into_iter()
        .filter(|r| r.alias_for.is_none())
        .map(|r| {
            serde_json::json!({
                "pvName": r.pv_name,
                "createdAt": r.created_at.to_rfc3339(),
            })
        })
        .collect();
    entries.sort_by(|a, b| {
        a["createdAt"]
            .as_str()
            .unwrap_or("")
            .cmp(b["createdAt"].as_str().unwrap_or(""))
    });
    axum::Json(entries).into_response()
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use archiver_core::storage::partition::PartitionGranularity;
    use archiver_core::storage::plainpb::PlainPbStoragePlugin;
    use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

    use super::*;

    /// A PV past the cap fails whole, never cut at the cap: what is not
    /// handed over would be deleted with the rest.
    #[tokio::test]
    async fn pv_samples_fails_a_pv_past_the_cap() {
        let dir = tempfile::tempdir().unwrap();
        let storage =
            PlainPbStoragePlugin::new("sts", dir.path().to_path_buf(), PartitionGranularity::Hour);
        for i in 0..3 {
            let at = UNIX_EPOCH + Duration::from_secs(1_700_000_000 + i);
            storage
                .append_event(
                    "PV:Cap",
                    ArchDbType::ScalarDouble,
                    &ArchiverSample::new(at, ArchiverValue::ScalarDouble(1.0)),
                )
                .await
                .unwrap();
        }
        storage.flush_writes().await.unwrap();
        let storage = &storage;
        let read = |cap| async move {
            let streams = storage.read_all_pv_data("PV:Cap").await.unwrap();
            pv_samples("PV:Cap", streams, cap, || Ok(())).map(|samples| samples.len())
        };
        assert_eq!(read(3).await.unwrap(), 3);
        assert!(matches!(read(2).await, Err(ApiError::BadRequest(_))));
    }

    /// A migration hands over a sample a file holds out of order, and one
    /// sample two tiers hold once.
    #[test]
    fn pv_samples_keeps_a_sample_out_of_order_and_one_of_two_copies() {
        use archiver_core::types::EventStreamDesc;
        struct Samples(EventStreamDesc, std::vec::IntoIter<ArchiverSample>);
        impl EventStream for Samples {
            fn description(&self) -> &EventStreamDesc {
                &self.0
            }
            fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
                Ok(self.1.next())
            }
        }
        let at = |secs: u64| {
            ArchiverSample::new(
                UNIX_EPOCH + Duration::from_secs(1_700_000_000 + secs),
                ArchiverValue::ScalarDouble(secs as f64),
            )
        };
        let stream = |samples: Vec<ArchiverSample>| -> Box<dyn EventStream> {
            let desc = EventStreamDesc {
                pv_name: "PV:Order".to_string(),
                db_type: ArchDbType::ScalarDouble,
                year: 2023,
                element_count: Some(1),
                headers: Vec::new(),
            };
            Box::new(Samples(desc, samples.into_iter()))
        };
        let streams = vec![
            stream(vec![at(1), at(3), at(2)]),
            stream(vec![at(3), at(4)]),
        ];
        let samples = pv_samples("PV:Order", streams, 5, || Ok(())).unwrap();
        let secs: Vec<f64> = samples.iter().map(|s| s.value.as_f64().unwrap()).collect();
        assert_eq!(secs, [1.0, 2.0, 3.0, 4.0]);
    }
}
