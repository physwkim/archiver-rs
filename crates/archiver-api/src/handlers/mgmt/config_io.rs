use axum::extract::State;
use axum::response::IntoResponse;

use archiver_core::registry::SampleMode;

use crate::AppState;
use crate::dto::mgmt::*;
use crate::errors::ApiError;

pub async fn export_config(State(state): State<AppState>) -> Result<impl IntoResponse, ApiError> {
    let records = state.pv_query.all_records().map_err(ApiError::internal)?;

    let exports: Vec<ExportRecord> = records
        .into_iter()
        .map(|r| {
            let (method, period) = match &r.sample_mode {
                SampleMode::Monitor => ("Monitor".to_string(), 0.0),
                SampleMode::Scan { period_secs } => ("Scan".to_string(), *period_secs),
            };
            let status_str = r.status.as_str().to_string();
            let archive_fields = if r.archive_fields.is_empty() {
                None
            } else {
                Some(r.archive_fields)
            };
            ExportRecord {
                pv_name: r.pv_name,
                dbr_type: r.dbr_type as i32,
                sampling_method: method,
                sampling_period: period,
                element_count: r.element_count,
                prec: r.prec,
                egu: r.egu,
                status: Some(status_str),
                created_at: Some(r.created_at.to_rfc3339()),
                alias_for: r.alias_for,
                archive_fields,
                policy_name: r.policy_name,
                protocol: r.protocol,
            }
        })
        .collect();

    Ok(axum::Json(exports))
}

/// Records an import holds, asks the peers about and writes at a time: a
/// hold over them all would keep every name from its other changes for
/// the whole import, and one per record would ask the peers per record.
const IMPORT_CHUNK: usize = 100;

pub async fn import_config(
    State(state): State<AppState>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ApiError> {
    let records: Vec<ExportRecord> = serde_json::from_slice(&body)
        .map_err(|e| ApiError::BadRequest(format!("Invalid JSON: {e}")))?;
    let total = records.len();
    // An alias is taken after the PVs, one of which may be its target.
    let (pvs, aliases): (Vec<_>, Vec<_>) = records.into_iter().partition(|r| r.alias_for.is_none());
    let records: Vec<ExportRecord> = pvs.into_iter().chain(aliases).collect();

    let mut imported = 0;
    let mut errors = Vec::new();
    for chunk in records.chunks(IMPORT_CHUNK) {
        // Each record's name and alias target is held from the peers'
        // answers to the writes, so that none moves to a peer meanwhile.
        let held_names: Vec<&str> = chunk
            .iter()
            .flat_map(|r| std::iter::once(r.pv_name.as_str()).chain(r.alias_for.as_deref()))
            .collect();
        let held = match state.archiver_cmd.hold_pvs(&held_names).await {
            Ok(held) => held,
            Err(e) => {
                errors.extend(chunk.iter().map(|r| format!("{}: {e}", r.pv_name)));
                continue;
            }
        };

        // A record another appliance holds is not taken here, as Java's
        // ImportConfigForAppliance refuses it (l.52-63), nor one a silent
        // peer might hold, nor one whose archived field gives this
        // appliance a `PV.FIELD` a peer holds.
        let kept: Vec<&ExportRecord> = match state.cluster {
            Some(ref cluster) => {
                let claims = chunk
                    .iter()
                    .map(|r| {
                        let fields = r.archive_fields.as_deref().unwrap_or_default();
                        super::pv_control::claims(
                            &state,
                            &r.pv_name,
                            r.alias_for.as_deref(),
                            fields,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let names: Vec<String> = claims.iter().flatten().cloned().collect();
                let mut outcomes = cluster
                    .remote_pv_statuses_detailed(&names)
                    .await
                    .into_iter();
                let mut kept = Vec::new();
                for (r, names) in chunk.iter().zip(&claims) {
                    let answers: Vec<_> = outcomes.by_ref().take(names.len()).collect();
                    let refused = names.iter().zip(answers).try_for_each(|(name, outcome)| {
                        super::pv_control::claim_refused(name, outcome)
                    });
                    match refused {
                        Ok(()) => kept.push(r),
                        Err(e) => errors.push(e),
                    }
                }
                kept
            }
            None => chunk.iter().collect(),
        };

        let result = crate::usecases::import_config::import_config(
            state.pv_cmd.as_ref(),
            state.archiver_cmd.as_ref(),
            &held,
            &kept,
        )
        .await?;
        imported += result.imported;
        errors.extend(result.errors);
    }

    let resp = serde_json::json!({
        "imported": imported,
        "total": total,
        "errors": errors,
    });
    Ok(axum::Json(resp))
}
