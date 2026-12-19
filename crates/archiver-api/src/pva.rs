//! PVA retrieval RPC service.
//!
//! Mirrors the Java archiver's PVA-side retrieval surface (`archappl/getData`,
//! `archappl/getDataAtTime`). Each request is an NTURI value with a `query`
//! sub-structure naming the PV and time range; responses are an NTTable
//! with one column per archived attribute (timestamp, value, severity,
//! status). Wired into [`run_pva_retrieval_server`] which spawns a single
//! tokio task hosting the PVA TCP+UDP listeners.
//!
//! ## Runtime requirement
//!
//! `OnRpcFn` from `epics-pva-rs` is sync, so the RPC handlers below run
//! the async retrieval pipeline inside `tokio::task::block_in_place +
//! Handle::current().block_on(...)`. **`block_in_place` requires a
//! multi-threaded tokio runtime** — calling it from a `current_thread`
//! runtime panics. archiver-rs's main binary uses `#[tokio::main]` (multi-
//! threaded by default) so this is safe in production; tests that spin
//! up a `PvaServer` must use `#[tokio::test(flavor = "multi_thread", ...)]`.
//!
//! The two RPC names exposed:
//! - `archappl/getData` — required: `pv`, `from`, `to`. Optional: `pp`
//!   (post-processor spec, e.g. `mean_60`, or named as `mean_60(PV)`),
//!   `usereduced` and `timeranges`.
//! - `archappl/getDataAtTime` — single-sample lookup at `at`, returns the
//!   most recent sample at-or-before that time. Convenience wrapper used
//!   by Phoebus DataBrowser to populate gauges.

use std::sync::Arc;
use std::time::SystemTime;

use epics_rs::pva::nt::NTTable;
use epics_rs::pva::pvdata::{FieldDesc, PvField, PvStructure, ScalarType, ScalarValue};
use epics_rs::pva::server_native::{
    PvaServer, PvaServerConfig, SharedPV, SharedSource, run_pva_server,
};

use archiver_core::retrieval::query::{Leading, sample_at};
use archiver_core::retrieval::time::instant_or;
use archiver_core::storage::plainpb::reader::PbBytesReader;
use archiver_core::storage::traits::{EventStream, PostProcessor, StoragePlugin};
use archiver_core::types::{ArchiverSample, epoch_parts};

use crate::FailoverState;
use crate::cluster::{Elsewhere, OwnerAnswer, ask_owner};
use crate::pv_data::{
    GetDataParams, RetrievalParams, parse_retrieval_params, peer_silent, read_request,
    resolve_requested, stored_here, unknown_pv,
};
use crate::services::traits::{ClusterRouter, PvQueryRepository, ResolvedPeerDto};

/// Maximum samples a single PVA RPC call may return.
const PVA_RPC_LIMIT: usize = 1_000_000;

/// Build the `SharedSource` exposing both archiver RPC PVs. `getData`
/// reads a PV another appliance of the `cluster` archives from it, and
/// merges each `failover` peer's samples, as the HTTP one does.
pub fn build_archiver_pva_source(
    storage: Arc<dyn StoragePlugin>,
    pv_query: Arc<dyn PvQueryRepository>,
    cluster: Option<Arc<dyn ClusterRouter>>,
    failover: Option<Arc<FailoverState>>,
) -> Arc<SharedSource> {
    let source = Arc::new(SharedSource::new());

    // archappl/getData — full time-range fetch.
    {
        let pv = SharedPV::new();
        // Open with a placeholder NTTable so introspection-only clients see
        // the right shape. The actual response is built per-call by the RPC
        // handler.
        let desc = response_table().build();
        let initial = response_table().create();
        // Infallible here: a freshly-created PV is never already open, and the
        // descriptor + initial value come from the same `response_table()`
        // builder so the value fits the descriptor by construction.
        pv.open(desc, initial)
            .expect("response_table() descriptor and initial value match");

        let storage = storage.clone();
        let pv_query = pv_query.clone();
        pv.on_rpc(move |_pv, _req_desc, req_value| {
            run_get_data_rpc(
                &storage,
                pv_query.as_ref(),
                cluster.as_deref(),
                failover.as_deref(),
                req_value,
            )
        });
        source.add("archappl/getData", pv);
    }

    // archappl/getDataAtTime — last sample at-or-before a given timestamp.
    {
        let pv = SharedPV::new();
        let desc = response_table().build();
        let initial = response_table().create();
        // Infallible for the same reason as `archappl/getData` above.
        pv.open(desc, initial)
            .expect("response_table() descriptor and initial value match");

        let storage = storage.clone();
        let pv_query = pv_query.clone();
        pv.on_rpc(move |_pv, _req_desc, req_value| {
            run_get_data_at_time_rpc(&storage, pv_query.as_ref(), req_value)
        });
        source.add("archappl/getDataAtTime", pv);
    }

    source
}

/// Spawn the PVA server hosting the archiver RPC PVs. Returns the running
/// `PvaServer` handle so the caller (supervisor) can stop it on shutdown.
pub async fn run_pva_retrieval_server(
    source: Arc<SharedSource>,
    bind_port: u16,
) -> anyhow::Result<()> {
    let config = PvaServerConfig {
        tcp_port: bind_port,
        ..PvaServerConfig::default()
    };
    run_pva_server(source, config)
        .await
        .map_err(|e| anyhow::anyhow!("PVA server error: {e}"))
}

/// Spawn the PVA server but return the handle so callers can `stop()` /
/// `wait()` explicitly. Mirrors `run_pva_retrieval_server` but doesn't
/// block.
pub fn start_pva_retrieval_server(
    source: Arc<SharedSource>,
    bind_port: u16,
    udp_port: u16,
) -> anyhow::Result<PvaServer> {
    let config = PvaServerConfig {
        tcp_port: bind_port,
        udp_port,
        ..PvaServerConfig::default()
    };
    // `PvaServer::start` is now fallible (binds the TCP/UDP sockets eagerly);
    // surface a bind failure to the caller instead of panicking.
    PvaServer::start(source, config).map_err(|e| anyhow::anyhow!("PVA server start error: {e}"))
}

/// NTTable column shape for archiver responses. Five columns: epoch
/// seconds, nanoseconds, value (as double), severity, status.
fn response_table() -> NTTable {
    NTTable::new()
        .add_column(ScalarType::Long, "secondsPastEpoch", Some("Time (s)"))
        .add_column(ScalarType::Int, "nanoseconds", Some("Time (ns)"))
        .add_column(ScalarType::Double, "value", Some("Value"))
        .add_column(ScalarType::Int, "severity", Some("Severity"))
        .add_column(ScalarType::Int, "status", Some("Status"))
}

/// Pull a string field out of the NTURI `query` substructure, defaulting
/// to empty when absent.
fn query_string_field(req: &PvField, name: &str) -> String {
    query_field(req, name).unwrap_or_default()
}

/// The string `name` of the request's query; none when it has no such
/// field.
fn query_field(req: &PvField, name: &str) -> Option<String> {
    nturi_query(req)?
        .fields
        .iter()
        .find_map(|(fname, fval)| match fval {
            PvField::Scalar(ScalarValue::String(s)) if fname == name => Some(s.to_string()),
            _ => None,
        })
}

fn nturi_query(req: &PvField) -> Option<&PvStructure> {
    let PvField::Structure(root) = req else {
        return None;
    };
    for (fname, fval) in &root.fields {
        if fname == "query"
            && let PvField::Structure(q) = fval
        {
            return Some(q);
        }
    }
    None
}

/// `archappl/getData` handler. Pulls pv/from/to/pp/usereduced out of the NTURI
/// query, reads the PV synchronously inside a `block_in_place` so we
/// don't deadlock the runtime, and returns the columnar response.
fn run_get_data_rpc(
    storage: &Arc<dyn StoragePlugin>,
    pv_query: &dyn PvQueryRepository,
    cluster: Option<&dyn ClusterRouter>,
    failover: Option<&FailoverState>,
    req: PvField,
) -> Result<(FieldDesc, PvField), String> {
    let field = |name| query_field(&req, name);
    let params = GetDataParams {
        pv: query_string_field(&req, "pv"),
        from: field("from"),
        to: field("to"),
        limit: None,
        usereduced: field("usereduced"),
        pp: field("pp"),
        timeranges: field("timeranges"),
    };
    if params.pv.is_empty() {
        return Err("pv field is required".to_string());
    }
    // Read as the HTTP getData reads it, as Java's PvaGetPVData does.
    let (mut rp, post) = parse_retrieval_params(&params)?;
    let samples = tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(answer(
            storage, pv_query, cluster, failover, &params, &mut rp, post,
        ))
    })
    .map_err(|e| format!("{e}"))?;
    Ok((response_table().build(), build_table_value(&samples)))
}

/// The samples `getData` answers, found as Java's PvaGetPVData finds
/// them: a PV here, or still stored here, is read here, and one another
/// appliance archives is read from it.
async fn answer(
    storage: &Arc<dyn StoragePlugin>,
    pv_query: &dyn PvQueryRepository,
    cluster: Option<&dyn ClusterRouter>,
    failover: Option<&FailoverState>,
    params: &GetDataParams,
    rp: &mut RetrievalParams,
    post: Option<Box<dyn PostProcessor>>,
) -> anyhow::Result<Vec<ArchiverSample>> {
    if !resolve_requested(pv_query, rp)? {
        let mut silent = false;
        if let Some(cluster) = cluster {
            let asked = &*rp;
            let read = |owner| async move { read_from_owner(cluster, &owner, params, asked).await };
            match ask_owner(cluster, &asked.pv_name, read).await {
                Elsewhere::Answered(samples) => return samples,
                Elsewhere::NotArchived => {}
                Elsewhere::Silent => silent = true,
            }
        }
        if !stored_here(storage.as_ref(), &rp.pv_name)? {
            anyhow::bail!(match silent {
                true => peer_silent(&rp.pv_name),
                false => unknown_pv(&rp.pv_name),
            });
        }
    }
    let stream = read_request(storage.as_ref(), failover, rp, post).await?;
    Ok(drained(stream, rp))
}

/// `params` answered by `owner`, the appliance that archives `rp`'s PV,
/// whose `getData.raw` this one reads as Java's PvaGetPVData reads it.
async fn read_from_owner(
    cluster: &dyn ClusterRouter,
    owner: &ResolvedPeerDto,
    params: &GetDataParams,
    rp: &RetrievalParams,
) -> OwnerAnswer<anyhow::Result<Vec<ArchiverSample>>> {
    let resp = match owner_answer(cluster, owner, params).await {
        Ok(resp) => resp,
        Err(e) => return OwnerAnswer::Holds(Err(e)),
    };
    let status = resp.status();
    let read = async {
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await?;
        if !status.is_success() {
            anyhow::bail!(
                "the appliance archiving {} answered {status}: {}",
                rp.pv_name,
                String::from_utf8_lossy(&body)
            );
        }
        if body.is_empty() {
            return Ok(Vec::new());
        }
        let reader = PbBytesReader::from_bytes(body.into())?;
        Ok(drained(Box::new(reader), rp))
    };
    OwnerAnswer::by(status, read.await)
}

/// `owner`'s `getData.raw` answer to `params`.
async fn owner_answer(
    cluster: &dyn ClusterRouter,
    owner: &ResolvedPeerDto,
    params: &GetDataParams,
) -> anyhow::Result<axum::response::Response> {
    // The owner sends no more than this answer keeps of it.
    let limit = PVA_RPC_LIMIT.to_string();
    let query = [
        ("pv", Some(&params.pv)),
        ("from", params.from.as_ref()),
        ("to", params.to.as_ref()),
        ("pp", params.pp.as_ref()),
        ("usereduced", params.usereduced.as_ref()),
        ("timeranges", params.timeranges.as_ref()),
        ("limit", Some(&limit)),
    ]
    .into_iter()
    .filter_map(|(name, value)| Some(format!("{name}={}", urlencoding::encode(value?))))
    .collect::<Vec<_>>()
    .join("&");
    cluster
        .proxy_retrieval(&owner.retrieval_url, "data/getData.raw", &query)
        .await
}

/// `archappl/getDataAtTime` handler. Returns one row containing the last
/// sample whose timestamp is <= `at`, or an empty table if none exists.
fn run_get_data_at_time_rpc(
    storage: &Arc<dyn StoragePlugin>,
    pv_query: &dyn PvQueryRepository,
    req: PvField,
) -> Result<(FieldDesc, PvField), String> {
    let pv_in = query_string_field(&req, "pv");
    let at = query_string_field(&req, "at");
    if pv_in.is_empty() {
        return Err("pv field is required".to_string());
    }
    let canonical = canonical_name(pv_query, &pv_in);
    let target = instant_or(Some(&at), SystemTime::now())?;

    let sample_opt = tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(sample_at(storage.as_ref(), &canonical, target))
    })
    .map_err(|e| format!("{e}"))?;

    let samples: Vec<ArchiverSample> = sample_opt.into_iter().collect();
    Ok((response_table().build(), build_table_value(&samples)))
}

/// The archived PV `pv` names: `.VAL` and an alias resolved, as the HTTP
/// retrieval resolves them.
fn canonical_name(pv_query: &dyn PvQueryRepository, pv: &str) -> String {
    let pv = archiver_core::registry::normalize_pv_name(pv);
    pv_query
        .canonical_name(pv)
        .unwrap_or_else(|_| pv.to_string())
}

/// What a PVA answer sends of `stream`: at most [`PVA_RPC_LIMIT`]
/// samples, the ones at or before the start as Java's
/// `PvaMergeDedupConsumer` sends them.
fn drained(mut stream: Box<dyn EventStream>, rp: &RetrievalParams) -> Vec<ArchiverSample> {
    let pv = rp.pv_name.as_str();
    let mut out = Vec::new();
    let mut leading = Leading::before(rp.start);
    // A stream that fails ends the answer with what it gave, as Java's
    // PvaGetPVData and the HTTP drain end it.
    'stream: loop {
        let sample = match stream.next_event() {
            Ok(Some(sample)) => sample,
            Ok(None) => break,
            Err(e) => {
                tracing::warn!(pv, "Retrieval stopped: {e:#}");
                break;
            }
        };
        for sample in leading.admit(sample).into_iter().flatten() {
            out.push(sample);
            if out.len() >= PVA_RPC_LIMIT {
                break 'stream;
            }
        }
    }
    out.extend(leading.finish());
    out
}

/// Build the NTTable response value from a list of samples.
fn build_table_value(samples: &[ArchiverSample]) -> PvField {
    let mut secs: Vec<ScalarValue> = Vec::with_capacity(samples.len());
    let mut nanos: Vec<ScalarValue> = Vec::with_capacity(samples.len());
    let mut values: Vec<ScalarValue> = Vec::with_capacity(samples.len());
    let mut severities: Vec<ScalarValue> = Vec::with_capacity(samples.len());
    let mut statuses: Vec<ScalarValue> = Vec::with_capacity(samples.len());

    for s in samples {
        let (s_secs, s_nanos) = epoch_parts(s.timestamp).unwrap_or_default();
        secs.push(ScalarValue::Long(s_secs));
        nanos.push(ScalarValue::Int(s_nanos as i32));
        // A value column of doubles holds Java's number of a sample.
        let v = s.value.java_number().unwrap_or(f64::NAN);
        values.push(ScalarValue::Double(v));
        severities.push(ScalarValue::Int(s.severity));
        statuses.push(ScalarValue::Int(s.status));
    }

    let mut root = PvStructure::new("epics:nt/NTTable:1.0");
    let labels: Vec<ScalarValue> = ["Time (s)", "Time (ns)", "Value", "Severity", "Status"]
        .iter()
        .map(|s| ScalarValue::String((*s).into()))
        .collect();
    root.fields
        .push(("labels".into(), PvField::ScalarArray(labels)));

    let mut value_struct = PvStructure::new("");
    value_struct
        .fields
        .push(("secondsPastEpoch".into(), PvField::ScalarArray(secs)));
    value_struct
        .fields
        .push(("nanoseconds".into(), PvField::ScalarArray(nanos)));
    value_struct
        .fields
        .push(("value".into(), PvField::ScalarArray(values)));
    value_struct
        .fields
        .push(("severity".into(), PvField::ScalarArray(severities)));
    value_struct
        .fields
        .push(("status".into(), PvField::ScalarArray(statuses)));
    root.fields
        .push(("value".into(), PvField::Structure(value_struct)));
    root.fields.push((
        "descriptor".into(),
        PvField::Scalar(ScalarValue::String("".into())),
    ));
    root.fields
        .push(("alarm".into(), epics_rs::pva::nt::meta::alarm_default()));
    root.fields
        .push(("timeStamp".into(), epics_rs::pva::nt::meta::time_default()));
    PvField::Structure(root)
}

/// Best-effort conversion of an ArchiverValue to f64 (matches the JSON
/// retrieval surface). Non-scalar / non-numeric types are emitted as NaN
/// so the column stays uniform; clients that need string or array data
/// should use the REST `getData.raw` endpoint instead.
#[cfg(test)]
mod tests {
    use super::*;
    use archiver_core::registry::{PvRegistry, SampleMode};
    use archiver_core::storage::partition::PartitionGranularity;
    use archiver_core::storage::plainpb::PlainPbStoragePlugin;
    use archiver_core::storage::traits::AppendMeta;
    use archiver_core::types::{ArchDbType, ArchiverValue};
    use std::sync::Arc;

    use crate::services::impls::RegistryRepository;

    /// A time before 1970 is written as its epoch seconds, rounded down,
    /// and the nanoseconds after them.
    #[test]
    fn a_time_before_1970_is_written_as_its_epoch_seconds() {
        let before = SystemTime::UNIX_EPOCH - std::time::Duration::new(1, 250_000_000);
        let PvField::Structure(table) = build_table_value(&[ArchiverSample::new(
            before,
            ArchiverValue::ScalarDouble(1.0),
        )]) else {
            panic!("expected struct");
        };
        let Some((_, PvField::Structure(columns))) =
            table.fields.iter().find(|(name, _)| name == "value")
        else {
            panic!("no value");
        };
        let column = |name: &str| match columns.fields.iter().find(|(n, _)| n == name) {
            Some((_, PvField::ScalarArray(v))) => v.clone(),
            _ => panic!("no {name}"),
        };
        assert!(matches!(
            column("secondsPastEpoch")[..],
            [ScalarValue::Long(-2)]
        ));
        assert!(matches!(
            column("nanoseconds")[..],
            [ScalarValue::Int(750_000_000)]
        ));
    }

    /// Verify the NTTable layout matches what callers expect.
    #[test]
    fn response_table_has_five_columns() {
        let table = response_table().build();
        let FieldDesc::Structure { struct_id, fields } = &table else {
            panic!("expected Structure");
        };
        assert_eq!(struct_id, "epics:nt/NTTable:1.0");
        // labels + value + descriptor + alarm + timeStamp = 5
        assert_eq!(fields.len(), 5);
    }

    /// The value column `getData` answers for `query`.
    fn values_answered(
        storage: &Arc<dyn StoragePlugin>,
        pv_query: &dyn PvQueryRepository,
        cluster: Option<&dyn ClusterRouter>,
        query: &[(&str, String)],
    ) -> Result<Vec<f64>, String> {
        let mut q = PvStructure::new("");
        for (name, value) in query {
            q.fields.push((
                (*name).into(),
                PvField::Scalar(ScalarValue::String(value.clone().into())),
            ));
        }
        let mut root = PvStructure::new("epics:nt/NTURI:1.0");
        root.fields.push(("query".into(), PvField::Structure(q)));
        let (_, value) =
            run_get_data_rpc(storage, pv_query, cluster, None, PvField::Structure(root))?;
        let PvField::Structure(resp) = value else {
            panic!("expected struct");
        };
        let Some((_, PvField::Structure(table))) =
            resp.fields.iter().find(|(name, _)| name == "value")
        else {
            panic!("no value");
        };
        let Some((_, PvField::ScalarArray(column))) =
            table.fields.iter().find(|(name, _)| name == "value")
        else {
            panic!("no value column");
        };
        Ok(column
            .iter()
            .map(|v| match v {
                ScalarValue::Double(v) => *v,
                other => panic!("{other:?}"),
            })
            .collect())
    }

    /// `getData` of `PV.FIELD` answers the field the PV archives, as the
    /// HTTP getData and Java's PvaGetPVData answer it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_data_of_a_field_answers_its_archived_values() {
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StoragePlugin> = Arc::new(PlainPbStoragePlugin::new(
            "sts",
            dir.path().to_path_buf(),
            PartitionGranularity::Year,
        ));
        let year_start = chrono::NaiveDate::from_ymd_opt(2024, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        for (offset, hihi) in [(10i64, Some("5")), (20, None), (30, Some("7.5"))] {
            let ts = year_start + chrono::Duration::seconds(offset);
            let mut sample =
                ArchiverSample::new(ts.into(), ArchiverValue::ScalarDouble(offset as f64));
            if let Some(hihi) = hihi {
                sample.field_values = vec![("HIHI".to_string(), hihi.to_string())];
            }
            storage
                .append_event_with_meta(
                    "F:PV",
                    ArchDbType::ScalarDouble,
                    &sample,
                    &AppendMeta::default(),
                )
                .await
                .unwrap();
        }
        storage.flush_writes().await.unwrap();
        let registry = Arc::new(PvRegistry::in_memory().unwrap());
        registry
            .register_pv("F:PV", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        registry
            .update_archive_fields("F:PV", &["HIHI".to_string()])
            .unwrap();
        let pv_query = RegistryRepository::new(registry);

        let values = values_answered(
            &storage,
            &pv_query,
            None,
            &[
                ("pv", "F:PV.HIHI".to_string()),
                ("from", year_start.to_rfc3339()),
                (
                    "to",
                    (year_start + chrono::Duration::seconds(59)).to_rfc3339(),
                ),
            ],
        )
        .unwrap();
        assert_eq!(values, [5.0, 7.5]);
    }

    /// `getData` answers the `timeranges` spans as the HTTP getData does,
    /// but for the sample at the first span's start, which goes out after
    /// the one before it, as every PVA answer sends it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_data_answers_the_timeranges_spans() {
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StoragePlugin> = Arc::new(PlainPbStoragePlugin::new(
            "sts",
            dir.path().to_path_buf(),
            PartitionGranularity::Year,
        ));
        let year_start = chrono::NaiveDate::from_ymd_opt(2024, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        let at = |s: i64| year_start + chrono::Duration::seconds(s);
        for s in (1..=10).filter(|&s| s != 7) {
            let sample = ArchiverSample::new(at(s).into(), ArchiverValue::ScalarDouble(s as f64));
            storage
                .append_event_with_meta(
                    "T:PV",
                    ArchDbType::ScalarDouble,
                    &sample,
                    &AppendMeta::default(),
                )
                .await
                .unwrap();
        }
        storage.flush_writes().await.unwrap();
        let registry = Arc::new(PvRegistry::in_memory().unwrap());
        registry
            .register_pv("T:PV", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        let pv_query = RegistryRepository::new(registry);
        let spans = [2, 4, 7, 8, 10, 10].map(|s| at(s).to_rfc3339()).join(",");

        let values = values_answered(
            &storage,
            &pv_query,
            None,
            &[("pv", "T:PV".to_string()), ("timeranges", spans)],
        )
        .unwrap();
        assert_eq!(values, [1.0, 2.0, 3.0, 4.0, 6.0, 8.0, 10.0]);
    }

    /// `getData` of a PV another appliance archives answers what that
    /// appliance's `getData.raw` answers the same request with, as Java's
    /// PvaGetPVData reads it; a field is routed by its PV.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_data_of_a_pv_another_appliance_archives_reads_it_there() {
        let year_start = chrono::NaiveDate::from_ymd_opt(2024, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        let owner_dir = tempfile::tempdir().unwrap();
        let owner = PlainPbStoragePlugin::new(
            "sts",
            owner_dir.path().to_path_buf(),
            PartitionGranularity::Year,
        );
        for (offset, val) in [(10i64, 1.0), (20, 2.0)] {
            let ts = year_start + chrono::Duration::seconds(offset);
            let sample = ArchiverSample::new(ts.into(), ArchiverValue::ScalarDouble(val));
            owner
                .append_event_with_meta(
                    "R:PV",
                    ArchDbType::ScalarDouble,
                    &sample,
                    &AppendMeta::default(),
                )
                .await
                .unwrap();
        }
        owner.flush_writes().await.unwrap();
        let file = archiver_core::storage::plainpb::list_pv_pb_files_pub(owner_dir.path(), "R:PV")
            .unwrap()
            .remove(0);
        let identity = crate::services::traits::ApplianceIdentityDto {
            name: "here".to_string(),
            mgmt_url: "http://here/mgmt/bpl".to_string(),
            retrieval_url: "http://here/retrieval".to_string(),
            engine_url: "http://here".to_string(),
            etl_url: "http://here".to_string(),
        };
        let owner = crate::services::traits::ResolvedPeerDto {
            mgmt_url: "http://owner/mgmt/bpl".to_string(),
            retrieval_url: "http://owner/retrieval".to_string(),
        };
        // The owner archives R:PV with its HIHI field.
        let router = crate::services::fakes::FakeClusterRouter::new(identity, Vec::new())
            .with_pv_routing("R:PV", owner.clone())
            .with_pv_routing("R:PV.HIHI", owner)
            .with_retrieval_answer(std::fs::read(file).unwrap());
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StoragePlugin> = Arc::new(PlainPbStoragePlugin::new(
            "sts",
            dir.path().to_path_buf(),
            PartitionGranularity::Year,
        ));
        let pv_query = RegistryRepository::new(Arc::new(PvRegistry::in_memory().unwrap()));
        let from = year_start.to_rfc3339();

        for pv in ["R:PV", "R:PV.HIHI"] {
            let values = values_answered(
                &storage,
                &pv_query,
                Some(&router),
                &[("pv", pv.to_string()), ("from", from.clone())],
            )
            .unwrap();
            assert_eq!(values, [1.0, 2.0], "{pv}");
        }
        let asked = |pv: &str| {
            format!(
                "http://owner/retrieval/data/getData.raw?pv={}&from={}&limit={PVA_RPC_LIMIT}",
                urlencoding::encode(pv),
                urlencoding::encode(&from)
            )
        };
        assert_eq!(router.retrievals(), [asked("R:PV"), asked("R:PV.HIHI")]);
    }

    /// `getData` of a dotted name that another appliance archives as a PV
    /// of its own is read there, though a PV of the part before the dot
    /// is archived here, without that field.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_data_of_a_dotted_pv_another_appliance_archives_reads_it_there() {
        let identity = crate::services::traits::ApplianceIdentityDto {
            name: "here".to_string(),
            mgmt_url: "http://here/mgmt/bpl".to_string(),
            retrieval_url: "http://here/retrieval".to_string(),
            engine_url: "http://here".to_string(),
            etl_url: "http://here".to_string(),
        };
        let router = crate::services::fakes::FakeClusterRouter::new(identity, Vec::new())
            .with_pv_routing(
                "MTR:X.RBV",
                crate::services::traits::ResolvedPeerDto {
                    mgmt_url: "http://owner/mgmt/bpl".to_string(),
                    retrieval_url: "http://owner/retrieval".to_string(),
                },
            )
            .with_retrieval_answer(Vec::new());
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StoragePlugin> = Arc::new(PlainPbStoragePlugin::new(
            "sts",
            dir.path().to_path_buf(),
            PartitionGranularity::Year,
        ));
        let registry = Arc::new(PvRegistry::in_memory().unwrap());
        registry
            .register_pv("MTR:X", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        let pv_query = RegistryRepository::new(registry);

        let values = values_answered(
            &storage,
            &pv_query,
            Some(&router),
            &[("pv", "MTR:X.RBV".to_string())],
        )
        .unwrap();
        assert!(values.is_empty());
        assert_eq!(
            router.retrievals(),
            [format!(
                "http://owner/retrieval/data/getData.raw?pv=MTR%3AX.RBV&limit={PVA_RPC_LIMIT}"
            )]
        );
    }

    /// `getData` of a PV whose cached owner has since given it up reads it
    /// from the appliance holding it now.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_data_of_a_pv_its_cached_owner_gave_up_reads_it_where_it_went() {
        let identity = crate::services::traits::ApplianceIdentityDto {
            name: "here".to_string(),
            mgmt_url: "http://here/mgmt/bpl".to_string(),
            retrieval_url: "http://here/retrieval".to_string(),
            engine_url: "http://here".to_string(),
            etl_url: "http://here".to_string(),
        };
        let peer = |name: &str| crate::services::traits::ResolvedPeerDto {
            mgmt_url: format!("http://{name}/mgmt/bpl"),
            retrieval_url: format!("http://{name}/retrieval"),
        };
        let router = crate::services::fakes::FakeClusterRouter::new(identity, Vec::new())
            .with_moved_pv("MOVED:PV", peer("before"), peer("after"))
            .with_retrieval_answer(Vec::new());
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StoragePlugin> = Arc::new(PlainPbStoragePlugin::new(
            "sts",
            dir.path().to_path_buf(),
            PartitionGranularity::Year,
        ));
        let pv_query = RegistryRepository::new(Arc::new(PvRegistry::in_memory().unwrap()));

        let values = values_answered(
            &storage,
            &pv_query,
            Some(&router),
            &[("pv", "MOVED:PV".to_string())],
        )
        .unwrap();
        assert!(values.is_empty());
        let asked = |at: &str| {
            format!("http://{at}/retrieval/data/getData.raw?pv=MOVED%3APV&limit={PVA_RPC_LIMIT}")
        };
        assert_eq!(router.retrievals(), [asked("before"), asked("after")]);
    }

    /// `getData` of a PV neither registered nor stored is refused, as the
    /// HTTP getData and Java's PvaGetPVData refuse it; one whose data is
    /// still stored is read, as the HTTP getData reads it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_data_refuses_a_pv_nothing_archives_or_stores() {
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StoragePlugin> = Arc::new(PlainPbStoragePlugin::new(
            "sts",
            dir.path().to_path_buf(),
            PartitionGranularity::Year,
        ));
        let year_start = chrono::NaiveDate::from_ymd_opt(2024, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        let sample = ArchiverSample::new(
            (year_start + chrono::Duration::seconds(10)).into(),
            ArchiverValue::ScalarDouble(1.0),
        );
        storage
            .append_event_with_meta(
                "RETIRED:PV",
                ArchDbType::ScalarDouble,
                &sample,
                &AppendMeta::default(),
            )
            .await
            .unwrap();
        storage.flush_writes().await.unwrap();
        let pv_query = RegistryRepository::new(Arc::new(PvRegistry::in_memory().unwrap()));
        let query = |pv: &str| {
            [
                ("pv", pv.to_string()),
                ("from", year_start.to_rfc3339()),
                (
                    "to",
                    (year_start + chrono::Duration::seconds(59)).to_rfc3339(),
                ),
            ]
        };

        let refused =
            values_answered(&storage, &pv_query, None, &query("NONEXIST:PV")).unwrap_err();
        assert!(refused.contains("Unable to find typeinfo"), "{refused}");
        let values = values_answered(&storage, &pv_query, None, &query("RETIRED:PV")).unwrap();
        assert_eq!(values, [1.0]);

        // Not while a peer that might archive it did not answer.
        let identity = crate::services::traits::ApplianceIdentityDto {
            name: "here".to_string(),
            mgmt_url: "http://here/mgmt/bpl".to_string(),
            retrieval_url: "http://here/retrieval".to_string(),
            engine_url: "http://here".to_string(),
            etl_url: "http://here".to_string(),
        };
        let silent =
            crate::services::fakes::FakeClusterRouter::new(identity, Vec::new()).with_silent_peer();
        let refused =
            values_answered(&storage, &pv_query, Some(&silent), &query("NONEXIST:PV")).unwrap_err();
        assert!(refused.contains("did not answer"), "{refused}");
        let values =
            values_answered(&storage, &pv_query, Some(&silent), &query("RETIRED:PV")).unwrap();
        assert_eq!(values, [1.0]);
    }

    /// `getData` populates the columns from real samples.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_data_returns_columns_for_stored_samples() {
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StoragePlugin> = Arc::new(PlainPbStoragePlugin::new(
            "sts",
            dir.path().to_path_buf(),
            PartitionGranularity::Year,
        ));
        let registry = Arc::new(PvRegistry::in_memory().unwrap());
        registry
            .register_pv("PV:Test", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();

        // Year-2024 samples: t=10s and t=20s.
        let year_start = chrono::NaiveDate::from_ymd_opt(2024, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        for (offset, val) in [(10u64, 1.5), (20u64, 2.5)] {
            let ts = year_start + chrono::Duration::seconds(offset as i64);
            let sample = ArchiverSample::new(ts.into(), ArchiverValue::ScalarDouble(val));
            storage
                .append_event_with_meta(
                    "PV:Test",
                    ArchDbType::ScalarDouble,
                    &sample,
                    &AppendMeta::default(),
                )
                .await
                .unwrap();
        }
        storage.flush_writes().await.unwrap();

        let pv_query: Arc<dyn PvQueryRepository> =
            Arc::new(RegistryRepository::new(registry.clone()));

        // Build a request: NTURI with query.{pv, from, to}.
        let mut q = PvStructure::new("");
        q.fields.push((
            "pv".into(),
            PvField::Scalar(ScalarValue::String("PV:Test".into())),
        ));
        q.fields.push((
            "from".into(),
            PvField::Scalar(ScalarValue::String(
                chrono::DateTime::<chrono::Utc>::from(SystemTime::from(year_start))
                    .to_rfc3339()
                    .into(),
            )),
        ));
        q.fields.push((
            "to".into(),
            PvField::Scalar(ScalarValue::String(
                chrono::DateTime::<chrono::Utc>::from(SystemTime::from(
                    year_start + chrono::Duration::seconds(60),
                ))
                .to_rfc3339()
                .into(),
            )),
        ));
        let mut root = PvStructure::new("epics:nt/NTURI:1.0");
        root.fields.push(("query".into(), PvField::Structure(q)));
        let req = PvField::Structure(root);

        let (_desc, value) =
            run_get_data_rpc(&storage, pv_query.as_ref(), None, None, req.clone()).expect("rpc ok");

        let PvField::Structure(resp) = value else {
            panic!("expected struct");
        };
        // Locate the value sub-structure.
        let value_struct = resp
            .fields
            .iter()
            .find_map(|(name, f)| {
                if name == "value" {
                    if let PvField::Structure(s) = f {
                        Some(s)
                    } else {
                        None
                    }
                } else {
                    None
                }
            })
            .unwrap();
        let lookup = |col: &str| -> &Vec<ScalarValue> {
            value_struct
                .fields
                .iter()
                .find_map(|(n, f)| {
                    if n == col {
                        if let PvField::ScalarArray(a) = f {
                            Some(a)
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                })
                .unwrap()
        };

        let secs = lookup("secondsPastEpoch");
        let values = lookup("value");
        assert_eq!(secs.len(), 2);
        assert_eq!(values.len(), 2);
        if let (ScalarValue::Double(v0), ScalarValue::Double(v1)) = (&values[0], &values[1]) {
            assert!((*v0 - 1.5).abs() < 1e-9);
            assert!((*v1 - 2.5).abs() < 1e-9);
        } else {
            panic!("expected double values");
        }

        // The same window backwards is refused.
        let PvField::Structure(mut backwards) = req else {
            unreachable!()
        };
        let Some((_, PvField::Structure(query))) = backwards.fields.first_mut() else {
            unreachable!()
        };
        let (from, to) = (query.fields[1].1.clone(), query.fields[2].1.clone());
        query.fields[1].1 = to;
        query.fields[2].1 = from;
        let refused = run_get_data_rpc(
            &storage,
            pv_query.as_ref(),
            None,
            None,
            PvField::Structure(backwards),
        );
        assert!(refused.is_err());
    }

    /// `getData` merges a failover peer's samples, as the HTTP one does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_data_merges_a_failover_peers_samples() {
        let year_start = chrono::NaiveDate::from_ymd_opt(2024, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        let at = |s: i64| SystemTime::from(year_start + chrono::Duration::seconds(s));
        let store = |dir: &std::path::Path, samples: &[(i64, f64)]| {
            let storage =
                PlainPbStoragePlugin::new("sts", dir.to_path_buf(), PartitionGranularity::Year);
            let samples: Vec<ArchiverSample> = samples
                .iter()
                .map(|&(s, v)| ArchiverSample::new(at(s), ArchiverValue::ScalarDouble(v)))
                .collect();
            async move {
                for sample in &samples {
                    storage
                        .append_event_with_meta(
                            "PV:Fo",
                            ArchDbType::ScalarDouble,
                            sample,
                            &AppendMeta::default(),
                        )
                        .await
                        .unwrap();
                }
                storage.flush_writes().await.unwrap();
                storage
            }
        };
        let local_dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StoragePlugin> =
            Arc::new(store(local_dir.path(), &[(10, 1.0), (30, 3.0)]).await);
        let peer_dir = tempfile::tempdir().unwrap();
        store(peer_dir.path(), &[(20, 2.0)]).await;
        let file = archiver_core::storage::plainpb::list_pv_pb_files_pub(peer_dir.path(), "PV:Fo")
            .unwrap()
            .remove(0);
        let body = std::fs::read(file).unwrap();
        let peer = axum::Router::new().route(
            "/retrieval/data/getData.raw",
            axum::routing::get(move || std::future::ready(body.clone())),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });
        let failover = FailoverState {
            peers: vec![format!("http://{addr}/retrieval")],
            timeout: std::time::Duration::from_secs(5),
        };

        let registry = Arc::new(PvRegistry::in_memory().unwrap());
        registry
            .register_pv("PV:Fo", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        let pv_query = RegistryRepository::new(registry);
        let mut q = PvStructure::new("");
        for (name, value) in [
            ("pv", "PV:Fo".to_string()),
            ("from", year_start.to_rfc3339()),
            (
                "to",
                (year_start + chrono::Duration::seconds(59)).to_rfc3339(),
            ),
        ] {
            q.fields.push((
                name.into(),
                PvField::Scalar(ScalarValue::String(value.into())),
            ));
        }
        let mut root = PvStructure::new("epics:nt/NTURI:1.0");
        root.fields.push(("query".into(), PvField::Structure(q)));
        let (_, value) = run_get_data_rpc(
            &storage,
            &pv_query,
            None,
            Some(&failover),
            PvField::Structure(root),
        )
        .expect("rpc ok");
        let PvField::Structure(resp) = value else {
            panic!("expected struct");
        };
        let Some((_, PvField::Structure(table))) =
            resp.fields.iter().find(|(name, _)| name == "value")
        else {
            panic!("no value");
        };
        let Some((_, PvField::ScalarArray(column))) =
            table.fields.iter().find(|(name, _)| name == "value")
        else {
            panic!("no value column");
        };
        let values: Vec<f64> = column
            .iter()
            .map(|v| match v {
                ScalarValue::Double(v) => *v,
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(values, [1.0, 2.0, 3.0]);
    }

    /// A summary of a text PV answers no bins, as the HTTP one does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_data_of_a_summary_of_text_answers_no_bins() {
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StoragePlugin> = Arc::new(PlainPbStoragePlugin::new(
            "sts",
            dir.path().to_path_buf(),
            PartitionGranularity::Year,
        ));
        let registry = Arc::new(PvRegistry::in_memory().unwrap());
        registry
            .register_pv("T:Text", ArchDbType::ScalarString, &SampleMode::Monitor, 1)
            .unwrap();
        let year_start = chrono::NaiveDate::from_ymd_opt(2024, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        for offset in [10i64, 20] {
            let ts = year_start + chrono::Duration::seconds(offset);
            let sample =
                ArchiverSample::new(ts.into(), ArchiverValue::ScalarString(format!("s{offset}")));
            storage
                .append_event_with_meta(
                    "T:Text",
                    ArchDbType::ScalarString,
                    &sample,
                    &AppendMeta::default(),
                )
                .await
                .unwrap();
        }
        storage.flush_writes().await.unwrap();
        let pv_query: Arc<dyn PvQueryRepository> =
            Arc::new(RegistryRepository::new(registry.clone()));

        let mut q = PvStructure::new("");
        for (name, value) in [
            ("pv", "mean_60(T:Text)".to_string()),
            ("from", year_start.to_rfc3339()),
            (
                "to",
                (year_start + chrono::Duration::seconds(59)).to_rfc3339(),
            ),
        ] {
            q.fields.push((
                name.into(),
                PvField::Scalar(ScalarValue::String(value.into())),
            ));
        }
        let mut root = PvStructure::new("epics:nt/NTURI:1.0");
        root.fields.push(("query".into(), PvField::Structure(q)));
        let (_, value) = run_get_data_rpc(
            &storage,
            pv_query.as_ref(),
            None,
            None,
            PvField::Structure(root),
        )
        .expect("rpc ok");
        let PvField::Structure(resp) = value else {
            panic!("expected struct");
        };
        let Some((_, PvField::Structure(table))) =
            resp.fields.iter().find(|(name, _)| name == "value")
        else {
            panic!("no value");
        };
        let Some((_, PvField::ScalarArray(column))) =
            table.fields.iter().find(|(name, _)| name == "value")
        else {
            panic!("no value column");
        };
        assert!(column.is_empty(), "{column:?}");
    }

    /// `getData` reads its PV and post-processor as Java's PvaGetPVData
    /// does: `.VAL` stripped, `fn(PV)` or `pp` naming the post-processor.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_data_reads_the_pv_and_post_processor_as_java_does() {
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StoragePlugin> = Arc::new(PlainPbStoragePlugin::new(
            "sts",
            dir.path().to_path_buf(),
            PartitionGranularity::Year,
        ));
        let registry = Arc::new(PvRegistry::in_memory().unwrap());
        registry
            .register_pv("PV:Test", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        let year_start = chrono::NaiveDate::from_ymd_opt(2024, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        for (offset, val) in [(10i64, 1.5), (20, 2.5)] {
            let ts = year_start + chrono::Duration::seconds(offset);
            let sample = ArchiverSample::new(ts.into(), ArchiverValue::ScalarDouble(val));
            storage
                .append_event_with_meta(
                    "PV:Test",
                    ArchDbType::ScalarDouble,
                    &sample,
                    &AppendMeta::default(),
                )
                .await
                .unwrap();
        }
        storage.flush_writes().await.unwrap();
        let pv_query: Arc<dyn PvQueryRepository> =
            Arc::new(RegistryRepository::new(registry.clone()));

        let values = |fields: &[(&str, &str)]| {
            let mut q = PvStructure::new("");
            let window = [
                ("from", year_start.to_rfc3339()),
                (
                    "to",
                    (year_start + chrono::Duration::seconds(59)).to_rfc3339(),
                ),
            ];
            for (name, value) in fields
                .iter()
                .map(|(n, v)| (*n, v.to_string()))
                .chain(window)
            {
                q.fields.push((
                    name.into(),
                    PvField::Scalar(ScalarValue::String(value.into())),
                ));
            }
            let mut root = PvStructure::new("epics:nt/NTURI:1.0");
            root.fields.push(("query".into(), PvField::Structure(q)));
            let (_, value) = run_get_data_rpc(
                &storage,
                pv_query.as_ref(),
                None,
                None,
                PvField::Structure(root),
            )
            .expect("rpc ok");
            let PvField::Structure(resp) = value else {
                panic!("expected struct");
            };
            let Some((_, PvField::Structure(table))) =
                resp.fields.iter().find(|(name, _)| name == "value")
            else {
                panic!("no value");
            };
            let Some((_, PvField::ScalarArray(column))) =
                table.fields.iter().find(|(name, _)| name == "value")
            else {
                panic!("no value column");
            };
            column
                .iter()
                .map(|v| match v {
                    ScalarValue::Double(v) => *v,
                    other => panic!("{other:?}"),
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(values(&[("pv", "PV:Test.VAL")]), [1.5, 2.5]);
        assert_eq!(values(&[("pv", "mean_60(PV:Test.VAL)")]), [2.0]);
        // A bin of optimized is Java's statistics waveform, whose number
        // is its first element, the mean.
        assert_eq!(values(&[("pv", "optimized_1(PV:Test)")]), [2.0]);
        // Older than two weeks, usereduced keeps a 15 minute bin's first.
        assert_eq!(values(&[("pv", "PV:Test"), ("usereduced", "true")]), [1.5]);

        let mut q = PvStructure::new("");
        for (name, value) in [
            ("pv", "optimized_1000001(PV:Test)".to_string()),
            ("from", year_start.to_rfc3339()),
            (
                "to",
                (year_start + chrono::Duration::seconds(59)).to_rfc3339(),
            ),
        ] {
            q.fields.push((
                name.into(),
                PvField::Scalar(ScalarValue::String(value.into())),
            ));
        }
        let mut root = PvStructure::new("epics:nt/NTURI:1.0");
        root.fields.push(("query".into(), PvField::Structure(q)));
        assert!(
            run_get_data_rpc(
                &storage,
                pv_query.as_ref(),
                None,
                None,
                PvField::Structure(root)
            )
            .is_err(),
            "optimized past an answer's most samples"
        );
        assert_eq!(values(&[("pv", "mean(PV:Test,60)")]), [2.0]);
        assert_eq!(values(&[("pv", "PV:Test"), ("pp", "mean_60")]), [2.0]);
    }
}
