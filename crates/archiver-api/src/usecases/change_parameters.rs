use archiver_core::registry::PvStatus;

use crate::dto::mgmt::sample_mode_with;
use crate::errors::ApiError;
use crate::services::traits::{ArchiverCommand, PvCommandRepository, PvQueryRepository};

pub async fn change_parameters(
    pv_query: &dyn PvQueryRepository,
    pv_cmd: &dyn PvCommandRepository,
    archiver_cmd: &dyn ArchiverCommand,
    pv: &str,
    sampling_method: Option<&str>,
    sampling_period: Option<f64>,
) -> Result<String, ApiError> {
    // One operation on the PV from the status read to the restart, so a
    // pause or resume cannot land in between and be undone.
    let held = archiver_cmd
        .hold_pvs(&[pv])
        .await
        .map_err(ApiError::internal)?;
    let record = match pv_query.get_pv(pv) {
        Ok(Some(r)) => r,
        Ok(None) => return Err(ApiError::NotFound(format!("PV {pv} not found"))),
        Err(e) => {
            return Err(ApiError::Internal(format!(
                "Failed to read parameters for {pv}: {e}"
            )));
        }
    };
    let new_mode = sample_mode_with(&record.sample_mode, sampling_method, sampling_period)
        .map_err(ApiError::BadRequest)?;

    match pv_cmd.update_sample_mode(pv, &new_mode) {
        Ok(false) => return Err(ApiError::NotFound(format!("PV {pv} not found"))),
        Err(e) => {
            return Err(ApiError::Internal(format!(
                "Failed to update parameters for {pv}: {e}"
            )));
        }
        Ok(true) => {}
    }

    if record.status == PvStatus::Active {
        // A stop that failed may still be draining the old task, which a
        // restart would run beside.
        archiver_cmd.pause_held_pv(&held, pv).await.map_err(|e| {
            ApiError::Internal(format!(
                "Updated parameters but could not stop {pv} to apply them: {e}"
            ))
        })?;
        archiver_cmd.resume_held_pv(&held, pv).await.map_err(|e| {
            ApiError::Internal(format!(
                "Updated parameters but failed to restart {pv}: {e}"
            ))
        })?;
    }

    Ok(format!("Successfully updated parameters for {pv}"))
}
