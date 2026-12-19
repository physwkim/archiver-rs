mod supervisor;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use tokio::sync::watch;
use tracing::info;

use archiver_api::AppState;
use archiver_api::cluster::ClusterClient;
use archiver_api::security::RateLimiter;
use archiver_api::services::impls::{
    ChannelArchiverControl, ClusterClientRouter, RegistryRepository,
};
use archiver_api::services::traits::ClusterRouter;

use archiver_core::config::ArchiverConfig;
use archiver_core::etl::executor::EtlExecutor;
use archiver_core::registry::PvRegistry;
use archiver_core::storage::tiered::TieredStorage;
use archiver_core::storage::traits::StoragePlugin;
use archiver_engine::channel_manager::{self, ChannelManager};
use archiver_engine::policy::PolicyConfig;

use supervisor::RuntimeSupervisor;

/// Local-time formatter for tracing logs. tracing-subscriber's built-in
/// timers default to UTC; chrono's `Local` reads the system TZ so logs
/// match the operator's wall clock.
struct LocalTimer;

impl tracing_subscriber::fmt::time::FormatTime for LocalTimer {
    fn format_time(&self, w: &mut tracing_subscriber::fmt::format::Writer<'_>) -> std::fmt::Result {
        write!(
            w,
            "{}",
            chrono::Local::now().format("%Y-%m-%dT%H:%M:%S%.6f%:z")
        )
    }
}

/// Installed before startup: a SIGTERM or Ctrl-C that arrives while PVs
/// are being restored must still drain and flush, not kill the process.
struct Termination {
    #[cfg(unix)]
    int: tokio::signal::unix::Signal,
    #[cfg(unix)]
    term: tokio::signal::unix::Signal,
}

impl Termination {
    fn install() -> anyhow::Result<Self> {
        Ok(Self {
            #[cfg(unix)]
            int: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
                .context("Failed to install the SIGINT handler")?,
            #[cfg(unix)]
            term: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .context("Failed to install the SIGTERM handler")?,
        })
    }

    async fn wait(mut self) -> &'static str {
        #[cfg(unix)]
        tokio::select! {
            _ = self.int.recv() => "SIGINT",
            _ = self.term.recv() => "SIGTERM",
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            "Ctrl-C"
        }
    }
}

/// Print short usage / help text to stdout. Hand-rolled (no clap)
/// because the binary takes at most one positional argument and
/// otherwise reads everything from `archiver.toml`.
fn print_help() {
    println!(
        "epics-archiver {}\n\
         EPICS Archiver Appliance — Rust port.\n\
         \n\
         USAGE:\n    \
             epics-archiver [CONFIG_PATH]\n\
         \n\
         ARGUMENTS:\n    \
             CONFIG_PATH    Path to TOML config file [default: archiver.toml]\n\
         \n\
         FLAGS:\n    \
             -h, --help       Print this help text and exit\n    \
             -V, --version    Print version and exit\n\
         \n\
         ENVIRONMENT:\n    \
             RUST_LOG               Logging filter (default: info)\n    \
             EPICS_CA_ADDR_LIST     CA name resolution targets\n    \
             EPICS_CA_AUTO_ADDR_LIST  Auto-add broadcast addresses\n\
         \n\
         See README.md for the full configuration reference.\n\
         Source: https://github.com/physwkim/archiver-rs",
        env!("CARGO_PKG_VERSION"),
    );
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Handle --help / --version BEFORE initialising tracing so the
    // output is plain stdout (no log prefixes).
    let first_arg = std::env::args().nth(1);
    match first_arg.as_deref() {
        Some("-h") | Some("--help") => {
            print_help();
            return Ok(());
        }
        Some("-V") | Some("--version") => {
            println!("epics-archiver {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        _ => {}
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_timer(LocalTimer)
        .init();

    let termination = Termination::install()?;

    // Load configuration.
    let config_path = first_arg.unwrap_or_else(|| "archiver.toml".to_string());
    let config_str = tokio::fs::read_to_string(&config_path)
        .await
        .context(format!("Failed to read config file: {config_path}"))?;
    let config = ArchiverConfig::from_toml(&config_str)?;
    config.validate()?;

    info!(
        listen = format!("{}:{}", config.listen_addr, config.listen_port),
        "Starting Rust EPICS Archiver"
    );

    // Open SQLite PV registry.
    let db_path = config.storage.registry_path();
    if let Some(parent) = db_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let registry = Arc::new(PvRegistry::open(&db_path)?);
    info!(?db_path, "PV registry opened");

    let pv_count = registry.count(None)?;
    info!(pv_count, "PVs in registry");

    // Initialize storage.
    let tiered = Arc::new(TieredStorage::from_config(&config.storage));
    let migration = tiered
        .migrate_legacy_keys(&registry.all_pv_names()?)
        .context("Failed to move partitions to the Java PV name keys")?;
    if !migration.colliding.is_empty() {
        anyhow::bail!(
            "PVs {:?} share a storage key with another archived PV (':' and '-' both \
             map to '/'); their data stays under the old key. Rename or delete one PV \
             of each pair with the previous release, then start again.",
            migration.colliding
        );
    }
    if migration.moved > 0 || !migration.refused.is_empty() {
        info!(
            moved = migration.moved,
            refused = migration.refused.len(),
            "Moved partitions to the Java PV name keys"
        );
    }
    let storage: Arc<dyn StoragePlugin> = tiered.clone();

    // Shutdown signal.
    let (shutdown_tx, _shutdown_rx) = watch::channel(false);
    let mut supervisor = RuntimeSupervisor::new(shutdown_tx.clone());

    // Load policy config if specified.
    let policy = match &config.engine.policy_file {
        Some(path) => {
            let p = PolicyConfig::load(path)
                .with_context(|| format!("Failed to load policy file {path:?}"))?;
            info!(
                ?path,
                policies = p.policies.len(),
                "Loaded PV policy config"
            );
            Some(p)
        }
        None => None,
    };

    // Initialize channel manager + write loop. Drift bound is per-site
    // configurable (Java parity 6538631).
    let (channel_mgr, sample_rx) = ChannelManager::new_with_drift(
        registry.clone(),
        policy,
        config.engine.server_ioc_drift_secs,
    )
    .await?;
    let channel_mgr = Arc::new(channel_mgr);

    // Restore PVs from registry.
    let restored = channel_mgr.restore_from_registry().await?;
    info!(restored, "PVs restored from registry");
    let requests = channel_mgr.resume_archive_requests()?;
    info!(requests, "Archive requests resumed");

    // Use configured write period for timestamp flush interval.
    let flush_period = Duration::from_secs(config.engine.write_period_secs);
    let write_storage = storage.clone();
    let write_registry = registry.clone();
    let write_shutdown = supervisor.shutdown_rx();
    let shards = config.engine.write_shards.max(1);
    let pool_cfg = channel_manager::ShardedWritePoolConfig {
        shards,
        per_shard_buffer: config.engine.per_shard_buffer.map_or_else(
            || channel_manager::auto_per_shard_buffer(shards),
            |buffer| buffer.max(1),
        ),
        write_loop: channel_manager::WriteLoopConfig {
            flush_period,
            ..Default::default()
        },
    };
    // The write pool's worst-case shutdown is the shard drain budget,
    // then a wait of up to shutdown_flush_timeout for a ticker flush
    // still in flight, then the final flush + registry commit under
    // the same timeout. The supervisor must outlast all three:
    // aborting the pool mid-final-flush leaves the drained tail on
    // disk with its timestamps never committed.
    let write_pool_shutdown_budget = pool_cfg.write_loop.drain_total_budget
        + 2 * pool_cfg.write_loop.shutdown_flush_timeout
        + Duration::from_secs(5);
    info!(
        shards = pool_cfg.shards,
        per_shard_buffer = pool_cfg.per_shard_buffer,
        ?flush_period,
        "Spawning sharded write pool"
    );
    // Critical: if the pool ends before shutdown was requested, every
    // producer sees a closed channel and stops silently while the API
    // keeps reporting the PVs as Active. The supervisor turns that
    // into a shutdown and a non-zero exit so the service manager
    // restarts the process.
    supervisor.spawn_critical("write_loop", async move {
        channel_manager::run_sharded_write_pool(
            write_storage,
            write_registry,
            sample_rx,
            write_shutdown,
            pool_cfg,
        )
        .await;
    });

    // Compute ETL periods from tier config. A later stage never runs more
    // often than an earlier one (Java ETLStages.addStage).
    use archiver_core::etl::executor::etl_period_secs;
    let sts_period_secs = etl_period_secs(config.storage.sts.partition_granularity);
    let mts_period_secs =
        etl_period_secs(config.storage.mts.partition_granularity).max(sts_period_secs);

    // One set of PV file locks for the whole ETL chain and mgmt. MTS is the
    // dest of `etl_sts_mts` and the source of `etl_mts_lts` (shared
    // `tiered.mts`), so `STS→MTS` appending to a PV's MTS partition must
    // never run concurrently with `MTS→LTS` reading-then-deleting it, or the
    // appended samples are lost; per-executor locks can't serialize across
    // this boundary.
    let pv_file_locks = archiver_core::etl::pv_locks::PvFileLocks::default();
    let etl_sts_mts = Arc::new(
        EtlExecutor::new(
            tiered.sts.clone(),
            tiered.mts.clone(),
            sts_period_secs,
            config.storage.sts.hold,
            config.storage.sts.gather,
        )
        .with_shared_pv_locks(pv_file_locks.clone())
        .with_pv_registry(registry.clone()),
    );
    let etl_mts_lts = Arc::new(
        EtlExecutor::new(
            tiered.mts.clone(),
            tiered.lts.clone(),
            mts_period_secs,
            config.storage.mts.hold,
            config.storage.mts.gather,
        )
        .with_shared_pv_locks(pv_file_locks)
        .with_pv_registry(registry.clone()),
    );
    let etl_chain: Vec<Arc<EtlExecutor>> = vec![etl_sts_mts.clone(), etl_mts_lts.clone()];

    let etl1_shutdown = supervisor.shutdown_rx();
    let etl_sts_mts_run = etl_sts_mts.clone();
    supervisor.spawn("etl_sts_mts", async move {
        etl_sts_mts_run.run(etl1_shutdown).await
    });
    let etl2_shutdown = supervisor.shutdown_rx();
    let etl_mts_lts_run = etl_mts_lts.clone();
    supervisor.spawn("etl_mts_lts", async move {
        etl_mts_lts_run.run(etl2_shutdown).await
    });

    // Initialize cluster client if configured.
    let cluster: Option<Arc<dyn ClusterRouter>> = config.cluster.as_ref().map(|cc| {
        info!(
            identity = cc.identity.name,
            peers = cc.peers.len(),
            "Cluster mode enabled"
        );
        let client = Arc::new(ClusterClient::new(cc));

        // Periodic cleanup of expired PV routing cache entries.
        let cleanup_client = client.clone();
        let mut cleanup_shutdown = supervisor.shutdown_rx();
        supervisor.spawn("pv_cache_cleanup", async move {
            let mut interval = tokio::time::interval(Duration::from_secs(300));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        cleanup_client.cleanup_cache();
                    }
                    _ = cleanup_shutdown.changed() => {
                        break;
                    }
                }
            }
        });

        Arc::new(ClusterClientRouter::new(client)) as Arc<dyn ClusterRouter>
    });

    // Install Prometheus metrics recorder.
    let metrics_handle = {
        let builder = metrics_exporter_prometheus::PrometheusBuilder::new();
        match builder.install_recorder() {
            Ok(handle) => Some(handle),
            Err(e) => {
                tracing::warn!("Prometheus recorder failed: {e}");
                None
            }
        }
    };

    // Build rate limiter if configured.
    let rate_limiter = if config.security.rate_limit_rps > 0 {
        let limiter = Arc::new(RateLimiter::new(
            config.security.rate_limit_rps,
            config.security.rate_limit_burst,
        ));
        // Periodic cleanup of stale entries with shutdown support.
        let cleanup_limiter = limiter.clone();
        let mut cleanup_shutdown = supervisor.shutdown_rx();
        supervisor.spawn("rate_limiter_cleanup", async move {
            let mut interval = tokio::time::interval(Duration::from_secs(60));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        cleanup_limiter.cleanup();
                    }
                    _ = cleanup_shutdown.changed() => {
                        break;
                    }
                }
            }
        });
        info!(
            rps = config.security.rate_limit_rps,
            burst = config.security.rate_limit_burst,
            "Rate limiting enabled"
        );
        Some(limiter)
    } else {
        None
    };

    // Build REST API.
    let repo = Arc::new(RegistryRepository::new(registry.clone()));
    let archiver_impl = Arc::new(ChannelArchiverControl::new(channel_mgr.clone()));
    let cluster_api_key = config.cluster.as_ref().and_then(|cc| cc.api_key.clone());
    let failover_state = config.failover.as_ref().map(|f| {
        Arc::new(archiver_api::FailoverState {
            peers: f.peers.clone(),
            timeout: std::time::Duration::from_secs(f.timeout_secs),
        })
    });

    let reassign_appliance_enabled = config
        .cluster
        .as_ref()
        .map(|c| c.reassign_appliance_enabled)
        .unwrap_or(false);
    let app_state = AppState {
        storage: storage.clone(),
        pv_query: repo.clone(),
        pv_cmd: repo,
        archiver_query: archiver_impl.clone(),
        archiver_cmd: archiver_impl,
        cluster,
        api_keys: config.api_keys.clone(),
        cluster_api_key,
        metrics_handle,
        rate_limiter,
        trust_proxy_headers: config.security.trust_proxy_headers,
        failover: failover_state,
        etl_chain,
        reassign_appliance_enabled,
    };
    // Stop the sample producers before the write pool is told to drain,
    // so the queue tail it moves to disk is the whole tail.
    let begin_shutdown = {
        let producers = channel_mgr.clone();
        let shutdown_tx = shutdown_tx.clone();
        let producer_stop_timeout = Duration::from_secs(10);
        move || async move {
            if tokio::time::timeout(producer_stop_timeout, producers.shutdown())
                .await
                .is_err()
            {
                tracing::warn!(
                    timeout = ?producer_stop_timeout,
                    "PV tasks did not stop in time; draining the write pool anyway"
                );
            }
            let _ = shutdown_tx.send(true);
        }
    };
    // Every exit from here on drains the write pool, a serving error too:
    // its queued samples and their timestamps reach the disk.
    let served = serve(
        config,
        app_state,
        termination,
        &supervisor,
        begin_shutdown.clone(),
    )
    .await;
    if let Err(e) = &served {
        tracing::error!("REST API stopped: {e:#}");
        begin_shutdown().await;
    }
    let stopped = supervisor.shutdown(write_pool_shutdown_budget).await;
    served?;
    stopped?;
    info!("Archiver stopped");
    Ok(())
}

/// Serve the REST API, and the PVA retrieval server if configured, until
/// a signal or the supervisor asks to stop; then `begin_shutdown`.
async fn serve<F>(
    config: ArchiverConfig,
    app_state: AppState,
    termination: Termination,
    supervisor: &RuntimeSupervisor,
    begin_shutdown: impl FnOnce() -> F + Send + 'static,
) -> anyhow::Result<()>
where
    F: std::future::Future<Output = ()> + Send,
{
    // Optional PVA retrieval RPC server. Starts before the HTTP listener
    // so a startup failure surfaces while logs are still attached. The
    // server keeps running concurrently for the lifetime of the process.
    let _pva_handle = if let Some(ref pva_cfg) = config.pva {
        let source = archiver_api::pva::build_archiver_pva_source(
            app_state.storage.clone(),
            app_state.pv_query.clone(),
            app_state.cluster.clone(),
            app_state.failover.clone(),
        );
        info!(
            tcp = pva_cfg.tcp_port,
            udp = pva_cfg.udp_port,
            "Starting PVA retrieval RPC server"
        );
        Some(archiver_api::pva::start_pva_retrieval_server(
            source,
            pva_cfg.tcp_port,
            pva_cfg.udp_port,
        )?)
    } else {
        None
    };

    let app = archiver_api::build_router(app_state, &config.security);

    let addr = format!("{}:{}", config.listen_addr, config.listen_port);

    // Graceful-shutdown trigger for the HTTP server: the OS signal, or
    // the supervisor flipping the watch because a critical task died.
    let supervisor_shutdown = supervisor.shutdown_requested();
    let shutdown_signal = async move {
        tokio::select! {
            signal = termination.wait() => info!(signal, "Shutdown signal received"),
            _ = supervisor_shutdown => {
                tracing::warn!("Shutdown requested by the supervisor");
            }
        }
        begin_shutdown().await;
    };

    // Serve with optional TLS.
    if let Some(ref tls) = config.tls {
        // Install ring crypto provider for rustls (ignore if already installed).
        let _ = rustls::crypto::ring::default_provider().install_default();

        let rustls_config =
            axum_server::tls_rustls::RustlsConfig::from_pem_file(&tls.cert_path, &tls.key_path)
                .await
                .context("Failed to load TLS certificate/key")?;

        let handle = axum_server::Handle::new();
        let shutdown_handle = handle.clone();
        tokio::spawn(async move {
            shutdown_signal.await;
            shutdown_handle.graceful_shutdown(Some(Duration::from_secs(30)));
        });

        info!(addr, "REST API listening (TLS)");
        axum_server::bind_rustls(addr.parse()?, rustls_config)
            .handle(handle)
            .serve(app.into_make_service_with_connect_info::<std::net::SocketAddr>())
            .await?;
    } else {
        let listener = tokio::net::TcpListener::bind(&addr).await?;
        info!(addr, "REST API listening");

        let server = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown_signal);
        server.await?;
    }
    Ok(())
}
