use serde::{Deserialize, Serialize};

use archiver_core::registry::{Protocol, PvRecord, PvStatus, RequestedSampling, SampleMode};

#[derive(Serialize, Deserialize)]
pub struct BulkResult {
    #[serde(rename = "pvName")]
    pub pv_name: String,
    pub status: String,
}

#[derive(Serialize)]
pub struct ReportEntry {
    #[serde(rename = "pvName")]
    pub pv_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(rename = "lastEvent", skip_serializing_if = "Option::is_none")]
    pub last_event: Option<String>,
}

#[derive(Deserialize)]
pub struct ClusterParam {
    #[serde(default)]
    pub cluster: Option<bool>,
}

#[derive(Deserialize)]
pub struct AllPvsParams {
    #[serde(default)]
    pub cluster: Option<bool>,
    /// Optional cap on the response. Java parity (5ebf1e1): default is
    /// `DEFAULT_MATCHING_PVS_LIMIT` so a viewer can't OOM the JSON
    /// encoder on a 100k-PV cluster. `-1` opts out of the cap; internal
    /// callers that genuinely need every name pass it explicitly.
    #[serde(default)]
    pub limit: Option<i32>,
}

#[derive(Deserialize)]
pub struct MatchingPvsParams {
    pub pv: String,
    #[serde(default)]
    pub cluster: Option<bool>,
    /// Cap on the number of names returned. Java archiver convention:
    /// `-1` (or omitted) means unlimited; positive means top-N after
    /// sort. Default is `DEFAULT_MATCHING_PVS_LIMIT` so a `*` query
    /// can't dump the entire registry to the client.
    #[serde(default)]
    pub limit: Option<i32>,
}

#[derive(Deserialize)]
pub struct PvStatusParams {
    pub pv: String,
    #[serde(default)]
    pub cluster: Option<bool>,
}

// Java parity: wire field names are camelCase (`pvName`, `dbrType`, ...).
// Without these explicit renames a peer running the original Java archiver
// would send `pvName` while we'd try to deserialize `pv_name`, silently
// producing an all-`None` status entry on cluster lookups.
#[derive(Serialize, Deserialize)]
pub struct PvStatusResponse {
    #[serde(rename = "pvName")]
    pub pv_name: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none", default, rename = "dbrType")]
    pub dbr_type: Option<i32>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        default,
        rename = "samplingMethod"
    )]
    pub sample_mode: Option<String>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        default,
        rename = "elementCount"
    )]
    pub element_count: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none", default, rename = "lastEvent")]
    pub last_event_timestamp: Option<String>,
}

#[derive(Deserialize, Clone)]
pub struct ArchivePvRequest {
    pub pv: Option<String>,
    /// As the client wrote it, read with the method by
    /// [`ArchivePvRequest::requested_sampling`], so a bad one fails only
    /// its own entry of a batch.
    #[serde(default, alias = "samplingperiod")]
    pub sampling_period: Option<serde_json::Value>,
    #[serde(default, alias = "samplingmethod")]
    pub sampling_method: Option<String>,
    #[serde(default)]
    pub appliance: Option<String>,
}

impl ArchivePvRequest {
    /// The sampling asked for; the period a number or a string that reads
    /// as one, an empty one not given, as Java reads it
    /// (ArchivePVAction.java:103).
    pub fn requested_sampling(&self) -> Result<RequestedSampling, String> {
        let period = match &self.sampling_period {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(s)) if s.is_empty() => None,
            Some(serde_json::Value::Number(n)) => n.as_f64(),
            Some(serde_json::Value::String(s)) => Some(
                s.trim()
                    .parse()
                    .map_err(|_| format!("sampling period {s:?} is not a number"))?,
            ),
            Some(other) => return Err(format!("sampling period {other} is not a number")),
        };
        requested_sampling(self.sampling_method.as_deref(), period)
    }
}

#[derive(Deserialize)]
pub struct PausePvParams {
    pub pv: String,
}

#[derive(Serialize)]
pub struct PvCountResponse {
    pub total: u64,
    pub active: u64,
    pub paused: u64,
    /// Number of cluster peers that failed to respond (omitted when zero).
    #[serde(rename = "failedPeers", skip_serializing_if = "Option::is_none")]
    pub failed_peers: Option<usize>,
}

#[derive(Deserialize)]
pub struct DeletePvParams {
    pub pv: String,
    #[serde(rename = "deleteData", default)]
    pub delete_data: Option<bool>,
}

#[derive(Deserialize)]
pub struct ChangeParamsQuery {
    pub pv: String,
    #[serde(default)]
    pub samplingperiod: Option<f64>,
    #[serde(default)]
    pub samplingmethod: Option<String>,
}

#[derive(Deserialize)]
pub struct PvNameParam {
    pub pv: String,
}

#[derive(Serialize)]
pub struct PvTypeInfoResponse {
    #[serde(rename = "pvName")]
    pub pv_name: String,
    #[serde(rename = "DBRType")]
    pub dbr_type: i32,
    #[serde(rename = "samplingMethod")]
    pub sampling_method: String,
    #[serde(rename = "samplingPeriod")]
    pub sampling_period: f64,
    #[serde(rename = "elementCount")]
    pub element_count: i32,
    pub status: String,
    #[serde(rename = "PREC", skip_serializing_if = "Option::is_none")]
    pub prec: Option<String>,
    #[serde(rename = "EGU", skip_serializing_if = "Option::is_none")]
    pub egu: Option<String>,
    #[serde(rename = "createdAt")]
    pub created_at: String,
    #[serde(rename = "aliasFor", skip_serializing_if = "Option::is_none")]
    pub alias_for: Option<String>,
    #[serde(
        rename = "archiveFields",
        skip_serializing_if = "Vec::is_empty",
        default
    )]
    pub archive_fields: Vec<String>,
    #[serde(rename = "policyName", skip_serializing_if = "Option::is_none")]
    pub policy_name: Option<String>,
    /// Wire protocol the engine subscribes with for this PV — `"ca"`
    /// or `"pva"`. Surfaces the registry's protocol column so a
    /// dashboard can show `ca://mini:current` vs `pva://mini:current`
    /// without re-deriving from the original archivePV request.
    pub protocol: String,
}

#[derive(Serialize, Deserialize)]
pub struct ExportRecord {
    #[serde(rename = "pvName")]
    pub pv_name: String,
    #[serde(rename = "DBRType")]
    pub dbr_type: i32,
    #[serde(rename = "samplingMethod")]
    pub sampling_method: String,
    #[serde(rename = "samplingPeriod")]
    pub sampling_period: f64,
    #[serde(rename = "elementCount")]
    pub element_count: i32,
    #[serde(rename = "PREC", skip_serializing_if = "Option::is_none")]
    pub prec: Option<String>,
    #[serde(rename = "EGU", skip_serializing_if = "Option::is_none")]
    pub egu: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(rename = "createdAt", skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    /// When set, the row is an alias pointing at this target PV name.
    #[serde(rename = "aliasFor", skip_serializing_if = "Option::is_none", default)]
    pub alias_for: Option<String>,
    /// EPICS metadata field names archived alongside the value (.HIHI/.LOLO/...).
    #[serde(
        rename = "archiveFields",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub archive_fields: Option<Vec<String>>,
    /// Policy that selected the sampling configuration for this PV.
    #[serde(
        rename = "policyName",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub policy_name: Option<String>,
    #[serde(default)]
    pub protocol: Protocol,
}

// --- Conversion functions ---

pub fn parse_sample_mode(method: Option<&str>, period: Option<f64>) -> Result<SampleMode, String> {
    sample_mode_with(&SampleMode::Monitor, method, period)
}

pub fn requested_sampling(
    method: Option<&str>,
    period: Option<f64>,
) -> Result<RequestedSampling, String> {
    let mode = parse_sample_mode(method, period)?;
    Ok(if period.is_some() {
        RequestedSampling::Explicit(mode)
    } else {
        RequestedSampling::Fallback(mode)
    })
}

/// `current` with the requested method and period applied; a parameter
/// the request leaves out keeps its current value.
pub fn sample_mode_with(
    current: &SampleMode,
    method: Option<&str>,
    period: Option<f64>,
) -> Result<SampleMode, String> {
    let current_period = match current {
        SampleMode::Scan { period_secs } => Some(*period_secs),
        SampleMode::Monitor => None,
    };
    let scan = match method {
        None => current_period.is_some(),
        Some(m) if m.eq_ignore_ascii_case("scan") => true,
        Some(m) if m.eq_ignore_ascii_case("monitor") => false,
        Some(other) => {
            return Err(format!(
                "unknown sampling method {other:?}; expected SCAN or MONITOR"
            ));
        }
    };
    if !scan {
        return Ok(SampleMode::Monitor);
    }
    SampleMode::scan(period.or(current_period).unwrap_or(1.0)).map_err(|e| e.to_string())
}

pub fn record_to_report_entry(r: PvRecord) -> ReportEntry {
    let status_str = match r.status {
        PvStatus::Active => "Being archived",
        PvStatus::Paused => "Paused",
        PvStatus::Error => "Error",
        PvStatus::Inactive => "Inactive",
        PvStatus::Alias => "Alias",
    };
    ReportEntry {
        pv_name: r.pv_name,
        status: Some(status_str.to_string()),
        last_event: r
            .last_timestamp
            .map(|ts| chrono::DateTime::<chrono::Utc>::from(ts).to_rfc3339()),
    }
}

pub fn record_to_type_info(r: &PvRecord) -> PvTypeInfoResponse {
    record_to_type_info_with_name(r, None)
}

/// Like `record_to_type_info` but echoes `requested_name` in the
/// `pvName` field so an alias query carries the user-supplied name in
/// the response (Java parity, F-12 d54fbdc6 / 6ac139d0). Pass `None` to
/// fall back to the canonical name from the record.
pub fn record_to_type_info_with_name(
    r: &PvRecord,
    requested_name: Option<&str>,
) -> PvTypeInfoResponse {
    let (method, period) = match &r.sample_mode {
        SampleMode::Monitor => ("Monitor".to_string(), 0.0),
        SampleMode::Scan { period_secs } => ("Scan".to_string(), *period_secs),
    };
    let status_str = match r.status {
        PvStatus::Active => "Being archived",
        PvStatus::Paused => "Paused",
        PvStatus::Error => "Error",
        PvStatus::Inactive => "Inactive",
        PvStatus::Alias => "Alias",
    };
    PvTypeInfoResponse {
        pv_name: requested_name
            .map(|s| s.to_string())
            .unwrap_or_else(|| r.pv_name.clone()),
        dbr_type: r.dbr_type as i32,
        sampling_method: method,
        sampling_period: period,
        element_count: r.element_count,
        status: status_str.to_string(),
        prec: r.prec.clone(),
        egu: r.egu.clone(),
        created_at: r.created_at.to_rfc3339(),
        alias_for: r.alias_for.clone(),
        archive_fields: r.archive_fields.clone(),
        policy_name: r.policy_name.clone(),
        protocol: r.protocol.as_str().to_string(),
    }
}
