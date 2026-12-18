//! End-to-end PVA RPC retrieval test. Spins up the archiver's PVA RPC
//! server in isolated mode (loopback + ephemeral ports), uses the
//! `epics-pva-rs` client to call `archappl/getData`, and checks the
//! returned NTTable carries the stored samples.

use std::sync::Arc;
use std::time::SystemTime;

use epics_rs::pva::nt::NTURI;
use epics_rs::pva::pvdata::{PvField, PvStructure, ScalarType, ScalarValue};
use epics_rs::pva::server_native::PvaServer;

use archiver_api::pva::build_archiver_pva_source;
use archiver_api::services::impls::RegistryRepository;
use archiver_core::registry::{PvRegistry, SampleMode};
use archiver_core::storage::partition::PartitionGranularity;
use archiver_core::storage::plainpb::PlainPbStoragePlugin;
use archiver_core::storage::traits::{AppendMeta, StoragePlugin};
use archiver_core::types::{ArchDbType, ArchiverSample, ArchiverValue};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pva_rpc_get_data_end_to_end() {
    // ── Storage with two samples in 2024 ──
    let dir = tempfile::tempdir().unwrap();
    let storage: Arc<dyn StoragePlugin> = Arc::new(PlainPbStoragePlugin::new(
        "sts",
        dir.path().to_path_buf(),
        PartitionGranularity::Year,
    ));
    let registry = Arc::new(PvRegistry::in_memory().unwrap());
    registry
        .register_pv("PV:Pva", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
        .unwrap();

    let year_start = chrono::NaiveDate::from_ymd_opt(2024, 1, 1)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc();
    for (offset, val) in [(10u64, 1.5), (20u64, 2.5)] {
        let ts: SystemTime = (year_start + chrono::Duration::seconds(offset as i64)).into();
        let sample = ArchiverSample::new(ts, ArchiverValue::ScalarDouble(val));
        storage
            .append_event_with_meta(
                "PV:Pva",
                ArchDbType::ScalarDouble,
                &sample,
                &AppendMeta::default(),
            )
            .await
            .unwrap();
    }
    storage.flush_writes().await.unwrap();

    // ── PVA server ──
    let pv_query = Arc::new(RegistryRepository::new(registry.clone()));
    let source = build_archiver_pva_source(storage.clone(), pv_query.clone(), None, None);
    let server = PvaServer::isolated(source).expect("isolated PVA server starts");

    // ── Client built against the isolated server ──
    let client = server.client_config();

    let at = |s: i64| SystemTime::from(year_start + chrono::Duration::seconds(s));
    let (values_doubles, secs_len) = get_data(&client, at(0), at(60)).await;
    assert_eq!(values_doubles.len(), 2);
    assert!((values_doubles[0] - 1.5).abs() < 1e-9);
    assert!((values_doubles[1] - 2.5).abs() < 1e-9);

    // Sanity: secondsPastEpoch column also present and has 2 entries.
    assert_eq!(secs_len, 2);

    // A window the PV holds 2.5 through answers 2.5, the sample before
    // `from`, as Java's MergeDedupConsumer sends it.
    let (values, secs) = get_data(&client, at(30), at(60)).await;
    assert_eq!((values, secs), (vec![2.5], 1));

    // A sample exactly at `at` is the one at or before it.
    let reply = rpc(
        &client,
        "archappl/getDataAtTime",
        &[("pv", "PV:Pva".into()), ("at", iso(at(10)))],
    )
    .await;
    assert_eq!(reply, (vec![1.5], 1));

    // Tear down so the test exits promptly.
    server.stop();
}

/// `archappl/getData` of `PV:Pva` from `from` to `to`: its value column and
/// how many seconds it has.
async fn get_data(
    client: &epics_rs::pva::client_native::context::PvaClient,
    from: SystemTime,
    to: SystemTime,
) -> (Vec<f64>, usize) {
    rpc(
        client,
        "archappl/getData",
        &[
            ("pv", "PV:Pva".into()),
            ("from", iso(from)),
            ("to", iso(to)),
        ],
    )
    .await
}

fn iso(t: SystemTime) -> String {
    chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339()
}

/// RPC `path` with the string arguments `args`: the reply's value column
/// and how many seconds it has.
async fn rpc(
    client: &epics_rs::pva::client_native::context::PvaClient,
    path: &str,
    args: &[(&str, String)],
) -> (Vec<f64>, usize) {
    // ── Build the NTURI request ──
    let nturi = args.iter().fold(NTURI::new(), |nturi, (name, _)| {
        nturi.arg_scalar(*name, ScalarType::String)
    });
    let req_desc = nturi.build();
    let mut query = PvStructure::new("");
    for (name, value) in args {
        query.fields.push((
            name.to_string(),
            PvField::Scalar(ScalarValue::String(value.as_str().into())),
        ));
    }
    let mut root = PvStructure::new("epics:nt/NTURI:1.0");
    root.fields.push((
        "scheme".into(),
        PvField::Scalar(ScalarValue::String("pva".into())),
    ));
    root.fields.push((
        "authority".into(),
        PvField::Scalar(ScalarValue::String("".into())),
    ));
    root.fields.push((
        "path".into(),
        PvField::Scalar(ScalarValue::String(path.into())),
    ));
    root.fields
        .push(("query".into(), PvField::Structure(query)));
    let req_value = PvField::Structure(root);

    // ── Call the RPC ──
    let (_resp_desc, resp_value) = client
        .pvrpc(path, &req_desc, &req_value)
        .await
        .expect("rpc call ok")
        .into_value()
        .expect("the reply carries an NTTable, never RpcReply::Empty");

    // ── Inspect the NTTable: value.value column should contain 1.5, 2.5 ──
    let PvField::Structure(resp) = resp_value else {
        panic!("expected struct response");
    };
    let value_struct = resp
        .fields
        .iter()
        .find_map(|(n, f)| {
            if n == "value" {
                if let PvField::Structure(s) = f {
                    Some(s)
                } else {
                    None
                }
            } else {
                None
            }
        })
        .expect("value substructure");
    // epics-pva-rs 0.13.0 added a typed-array form (`ScalarArrayTyped`)
    // and the decoder may emit either variant. Accept both.
    let values_doubles: Vec<f64> = value_struct
        .fields
        .iter()
        .find_map(|(n, f)| {
            if n != "value" {
                return None;
            }
            match f {
                PvField::ScalarArray(a) => Some(
                    a.iter()
                        .map(|v| match v {
                            ScalarValue::Double(d) => *d,
                            other => panic!("expected double in value column, got {other:?}"),
                        })
                        .collect(),
                ),
                PvField::ScalarArrayTyped(epics_rs::pva::pvdata::TypedScalarArray::Double(a)) => {
                    Some(a.to_vec())
                }
                _ => None,
            }
        })
        .expect("value column");
    let secs_len = value_struct
        .fields
        .iter()
        .find_map(|(n, f)| {
            if n != "secondsPastEpoch" {
                return None;
            }
            match f {
                PvField::ScalarArray(a) => Some(a.len()),
                PvField::ScalarArrayTyped(t) => Some(t.len()),
                _ => None,
            }
        })
        .expect("secondsPastEpoch column");
    (values_doubles, secs_len)
}
