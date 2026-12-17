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

pub async fn pause_pv(
    pv_query: &dyn PvQueryRepository,
    archiver_cmd: &dyn ArchiverCommand,
    pv: &str,
) -> Result<(), ApiError> {
    archived_pv(pv_query, pv)?;
    archiver_cmd
        .pause_pv(pv)
        .await
        .map_err(|e| ApiError::Internal(format!("Failed to pause PV {pv}: {e}")))
}

pub async fn resume_pv(
    pv_query: &dyn PvQueryRepository,
    archiver_cmd: &dyn ArchiverCommand,
    pv: &str,
) -> Result<(), ApiError> {
    archived_pv(pv_query, pv)?;
    archiver_cmd
        .resume_pv(pv)
        .await
        .map_err(|e| ApiError::Internal(format!("Failed to resume PV {pv}: {e}")))
}
