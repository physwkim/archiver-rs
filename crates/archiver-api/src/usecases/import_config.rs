use archiver_core::registry::{ImportOver, PvStatus};

use crate::dto::mgmt::{ExportRecord, parse_sample_mode};
use crate::errors::ApiError;
use crate::services::traits::{ArchiverCommand, PvCommandRepository};

pub struct ImportResult {
    pub imported: u64,
    pub total: usize,
    pub errors: Vec<String>,
}

pub async fn import_config(
    pv_cmd: &dyn PvCommandRepository,
    archiver_cmd: &dyn ArchiverCommand,
    records: &[ExportRecord],
) -> Result<ImportResult, ApiError> {
    let mut imported = 0u64;
    let mut errors = Vec::new();

    // An alias is taken after the PVs, one of which may be its target.
    let (pvs, aliases): (Vec<_>, Vec<_>) = records.iter().partition(|r| r.alias_for.is_none());
    for r in pvs.into_iter().chain(aliases) {
        // A record is written holding its name and an alias's PV.
        let names: Vec<&str> = std::iter::once(r.pv_name.as_str())
            .chain(r.alias_for.as_deref())
            .collect();
        let held = match archiver_cmd.hold_pvs(&names).await {
            Ok(held) => held,
            Err(e) => {
                errors.push(format!("{}: {e}", r.pv_name));
                continue;
            }
        };
        let Some(dbr_type) = archiver_core::types::ArchDbType::from_i32(r.dbr_type) else {
            errors.push(format!("{}: unknown DBRType {}", r.pv_name, r.dbr_type));
            continue;
        };
        let sample_mode = match parse_sample_mode(
            Some(r.sampling_method.as_str()),
            if r.sampling_period > 0.0 {
                Some(r.sampling_period)
            } else {
                None
            },
        ) {
            Ok(m) => m,
            Err(e) => {
                errors.push(format!("{}: {e}", r.pv_name));
                continue;
            }
        };
        let status = match r.status.as_deref().map(str::parse::<PvStatus>) {
            None => PvStatus::Active,
            Some(Ok(status)) => status,
            Some(Err(e)) => {
                errors.push(format!("{}: {e}", r.pv_name));
                continue;
            }
        };
        // An active PV is written paused; resume_pv marks it Active only
        // once its channel has started. An alias is never started.
        let start = status == PvStatus::Active && r.alias_for.is_none();

        match pv_cmd.import_pv(
            &r.pv_name,
            ImportOver::Nothing,
            dbr_type,
            &sample_mode,
            r.element_count,
            Some(if start { PvStatus::Paused } else { status }),
            r.created_at.as_deref(),
            r.prec.as_deref(),
            r.egu.as_deref(),
            r.alias_for.as_deref(),
            r.archive_fields.as_deref().unwrap_or(&[]),
            r.policy_name.as_deref(),
            r.protocol,
        ) {
            Ok(true) => {}
            Ok(false) => {
                errors.push(format!("{}: already being archived", r.pv_name));
                continue;
            }
            Err(e) => {
                tracing::warn!(pv = r.pv_name, "Import failed: {e}");
                errors.push(format!("{}: {e}", r.pv_name));
                continue;
            }
        }
        if start && let Err(e) = archiver_cmd.resume_held_pv(&held, &r.pv_name).await {
            tracing::warn!(pv = r.pv_name, "Import could not start archiving: {e}");
            errors.push(format!(
                "{}: imported paused, failed to start archiving: {e}",
                r.pv_name
            ));
            continue;
        }
        imported += 1;
    }

    Ok(ImportResult {
        imported,
        total: records.len(),
        errors,
    })
}
