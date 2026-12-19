use axum::Router;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;

use archiver_api::cluster::{ClusterClient, PeerLookup, RemoteStatusOutcome};
use archiver_core::config::{ApplianceIdentity, ClusterConfig, PeerConfig};

/// A peer whose getPVStatus always gives `answer`.
async fn peer(answer: fn() -> Response) -> String {
    let app = Router::new().route(
        "/mgmt/bpl/getPVStatus",
        get(move || async move { answer() }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn status(s: &'static str) -> Response {
    axum::Json(serde_json::json!({ "pvName": "X", "status": s })).into_response()
}

fn client(peers: &[String]) -> ClusterClient {
    ClusterClient::new(&ClusterConfig {
        identity: ApplianceIdentity {
            name: "local".to_string(),
            mgmt_url: "http://127.0.0.1:1/mgmt/bpl".to_string(),
            retrieval_url: "http://127.0.0.1:1/retrieval".to_string(),
            engine_url: "http://127.0.0.1:1".to_string(),
            etl_url: "http://127.0.0.1:1".to_string(),
        },
        cache_ttl_secs: 300,
        peer_timeout_secs: 5,
        peers: peers
            .iter()
            .enumerate()
            .map(|(i, url)| PeerConfig {
                name: format!("peer{i}"),
                mgmt_url: format!("{url}/mgmt/bpl"),
                retrieval_url: format!("{url}/retrieval"),
                api_key: None,
            })
            .collect(),
        api_key: None,
        reassign_appliance_enabled: false,
    })
}

#[tokio::test]
async fn a_paused_pv_is_found_on_its_peer() {
    let owner = peer(|| status("Paused")).await;
    let other = peer(|| status("Not being archived")).await;
    let cluster = client(&[other, owner.clone()]);

    let found = cluster.resolve_peer("X").await.expect("paused PV located");
    assert_eq!(found.mgmt_url, format!("{owner}/mgmt/bpl"));
}

#[tokio::test]
async fn a_peer_that_fails_leaves_the_owner_unknown() {
    let limited =
        peer(|| (StatusCode::TOO_MANY_REQUESTS, "Rate limit exceeded").into_response()).await;
    let other = peer(|| status("Not being archived")).await;
    let cluster = client(&[limited, other]);

    assert!(matches!(cluster.locate_pv("X").await, PeerLookup::Unknown));
}

#[tokio::test]
async fn every_peer_saying_no_means_not_archived() {
    let a = peer(|| status("Not being archived")).await;
    let b = peer(|| status("Not being archived")).await;
    let cluster = client(&[a, b]);

    assert!(matches!(
        cluster.locate_pv("X").await,
        PeerLookup::NotArchived
    ));
}

/// A peer that holds only a request for the PV claims it, so no other
/// appliance archives it too, but holds no data to route a client to.
#[tokio::test]
async fn a_requested_pv_is_claimed_but_has_no_owner() {
    let requested = peer(|| status("Initial sampling")).await;
    let other = peer(|| status("Not being archived")).await;
    let cluster = client(&[requested, other]);

    assert!(matches!(
        cluster.locate_pv("X").await,
        PeerLookup::NotArchived
    ));
    assert!(matches!(
        cluster.remote_pv_status_detailed("X").await,
        RemoteStatusOutcome::Found(_)
    ));
}
