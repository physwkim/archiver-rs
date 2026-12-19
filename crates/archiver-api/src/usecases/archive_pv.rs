use archiver_core::registry::{Archived, RequestedProtocol, RequestedSampling};

use crate::errors::ApiError;
use crate::services::traits::ArchiverCommand;

pub async fn archive_pv(
    archiver_cmd: &dyn ArchiverCommand,
    pv: &str,
    requested: &RequestedSampling,
    protocol: RequestedProtocol,
) -> Result<String, ApiError> {
    let archived = archiver_cmd
        .archive_pv(pv, requested, protocol)
        .await
        .map_err(|e| {
            tracing::error!(pv, "Failed to archive PV: {e}");
            ApiError::Internal(format!("Failed to archive PV {pv}"))
        })?;

    Ok(match archived {
        Archived::Started => format!("Successfully started archiving PV {pv}"),
        Archived::Kept => {
            format!("Archive request submitted for PV {pv}; it is archived once it connects")
        }
        Archived::AlreadySubmitted => already_submitted(pv),
    })
}

pub fn already_submitted(pv: &str) -> String {
    format!("Archive request for PV {pv} already submitted")
}
