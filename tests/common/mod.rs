//! Clients and environment that keep a test's EPICS traffic on this host.

use std::net::SocketAddr;
use std::sync::{Arc, Once};

use archiver_core::registry::PvRegistry;
use archiver_engine::channel_manager::{ChannelManager, PvSample};
use epics_rs::ca::client::CaClient;
use epics_rs::pva::client_native::PvaClient;
use tokio::sync::mpsc;

/// For what epics-rs takes only from the environment: a `CaClient`'s
/// name servers, and a CA server's interfaces and beacon destinations.
/// The values are the same for every test and written once, before any
/// server or client reads them.
pub fn loopback_env() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        for (name, value) in [
            ("EPICS_CA_ADDR_LIST", "127.0.0.1"),
            ("EPICS_CA_AUTO_ADDR_LIST", "NO"),
            ("EPICS_CA_NAME_SERVERS", ""),
            ("EPICS_CAS_INTF_ADDR_LIST", "127.0.0.1"),
            ("EPICS_CAS_BEACON_ADDR_LIST", "127.0.0.1"),
            ("EPICS_CAS_AUTO_BEACON_ADDR_LIST", "NO"),
        ] {
            // SAFETY: every test passes through this `Once` before it
            // creates anything that reads the environment.
            unsafe { std::env::set_var(name, value) };
        }
    });
}

/// A CA client searching `search` and nowhere else.
pub async fn ca_client(search: Vec<SocketAddr>) -> CaClient {
    loopback_env();
    let client = CaClient::new().await.expect("CA client");
    client.set_address_list(search);
    client
}

/// A manager whose CA client searches `ca_search`, and whose PVA client
/// is `pva` or, by default, one that searches nowhere.
pub async fn manager(
    registry: Arc<PvRegistry>,
    ca_search: Vec<SocketAddr>,
    pva: Option<PvaClient>,
) -> (ChannelManager, mpsc::Receiver<PvSample>) {
    let pva = pva.unwrap_or_else(|| {
        PvaClient::builder()
            .auto_addr_list(false)
            .addr_list(Vec::new())
            .name_servers(Vec::new())
            .build()
    });
    ChannelManager::new_with_clients(registry, None, 30 * 60, ca_client(ca_search).await, pva)
}
