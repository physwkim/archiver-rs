use archiver_core::registry::PvRecord;

use crate::errors::ApiError;
use crate::services::traits::{ArchiverCommand, PvQueryRepository};

/// The record of `pv` when it is a real PV archived on this appliance;
/// pause, resume and delete act on nothing else (BulkPauseResumeUtils.java:
/// 132-145, DeletePV.java:90-104).
pub fn archived_pv(pv_query: &dyn PvQueryRepository, pv: &str) -> Result<PvRecord, ApiError> {
    match pv_query.get_pv(pv).map_err(ApiError::internal)? {
        Some(r) if r.alias_for.is_none() => Ok(r),
        _ => Err(ApiError::BadRequest(format!(
            "PV {pv} is not currently being archived"
        ))),
    }
}

/// The answer to a request whose PV, here when it came, is gone once it
/// holds it: a reassign or delete took it meanwhile, and the request sent
/// again finds where it went.
pub fn changed_while_waiting(pv: &str) -> ApiError {
    ApiError::Conflict(format!("'{pv}' changed while this waited; send it again"))
}

/// `pv`'s row, read under its hold by a request that found it a real PV
/// before waiting for the hold.
pub fn still_here(pv_query: &dyn PvQueryRepository, pv: &str) -> Result<PvRecord, ApiError> {
    pv_query
        .get_pv(pv)
        .map_err(ApiError::internal)?
        .filter(|r| r.alias_for.is_none())
        .ok_or_else(|| changed_while_waiting(pv))
}

pub async fn pause_pv(
    pv_query: &dyn PvQueryRepository,
    archiver_cmd: &dyn ArchiverCommand,
    pv: &str,
) -> Result<(), ApiError> {
    archived_pv(pv_query, pv)?;
    let held = archiver_cmd
        .hold_pvs(&[pv])
        .await
        .map_err(ApiError::internal)?;
    still_here(pv_query, pv)?;
    archiver_cmd
        .pause_held_pv(&held, pv)
        .await
        .map_err(|e| ApiError::Internal(format!("Failed to pause PV {pv}: {e}")))
}

pub async fn resume_pv(
    pv_query: &dyn PvQueryRepository,
    archiver_cmd: &dyn ArchiverCommand,
    pv: &str,
) -> Result<(), ApiError> {
    archived_pv(pv_query, pv)?;
    let held = archiver_cmd
        .hold_pvs(&[pv])
        .await
        .map_err(ApiError::internal)?;
    still_here(pv_query, pv)?;
    archiver_cmd
        .resume_held_pv(&held, pv)
        .await
        .map_err(|e| ApiError::Internal(format!("Failed to resume PV {pv}: {e}")))
}
