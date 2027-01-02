//! Storage node of distributed Tidehunter: one [`OwnerHost`] that serves the
//! databases its coordinators provision.
//!
//! `tidehunter-storage-node <config.yaml>` prints `listening on <address>` once
//! it accepts sessions, and stops on SIGTERM or SIGINT. It exits with 0 after a
//! clean stop, 1 on an error and 2 on wrong arguments.

mod signals;

use serde::Deserialize;
use signals::StopSignals;
use std::error::Error;
use std::io::{self, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;
use tidehunter::distributed::pm_qos;
use tidehunter::distributed::tcp::{
    OwnerHost, OwnerHostConfig, ServeShutdown, TcpLimits, TlsFiles,
};
use tidehunter::metrics::Metrics;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeConfig {
    /// Address of the control sessions.
    listen: SocketAddr,
    tls: TlsFiles,
    /// Without it, [`TcpLimits::for_databases`] of the host's `max_databases`.
    #[serde(default)]
    limits: Option<TcpLimits>,
    host: OwnerHostConfig,
    /// Hold a zero CPU DMA latency request while the process runs.
    #[serde(default)]
    cpu_dma_latency: bool,
}

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    let (Some(config), None) = (args.next(), args.next()) else {
        eprintln!("usage: tidehunter-storage-node <config.yaml>");
        return ExitCode::from(2);
    };
    match run(Path::new(&config)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("tidehunter-storage-node: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run(config_path: &Path) -> Result<(), Box<dyn Error>> {
    // Before any thread exists, so that every thread inherits the blocked mask.
    let signals = StopSignals::block()?;
    let config = read_config(config_path)?;
    if config.cpu_dma_latency {
        pm_qos::hold_process_request()?;
    }
    let shutdown = Arc::new(ServeShutdown::new()?);
    // A signal that arrives during startup makes `serve` return at once.
    signals.stop_on_delivery(Arc::clone(&shutdown))?;
    let metrics = Metrics::new_in_enabled(&prometheus::Registry::new(), false);
    let limits = config
        .limits
        .unwrap_or_else(|| TcpLimits::for_databases(config.host.max_databases));
    let host = OwnerHost::open(config.host, metrics)?;
    let listener = TcpListener::bind(config.listen)?;
    let served = announce(&listener)
        .map_err(Box::<dyn Error>::from)
        .and_then(|()| Ok(host.serve(listener, config.tls, limits, shutdown)?));
    // Also after a failure: a target that stays published stays writable.
    let revoked = revoke_targets(&host);
    if let (Err(_), Err(error)) = (&served, &revoked) {
        eprintln!("tidehunter-storage-node: {error}");
    }
    served.and(revoked)
}

fn read_config(path: &Path) -> Result<NodeConfig, Box<dyn Error>> {
    let in_file = |error: &dyn Error| format!("{}: {error}", path.display());
    let bytes = std::fs::read(path).map_err(|error| in_file(&error))?;
    Ok(serde_yaml::from_slice(&bytes).map_err(|error| in_file(&error))?)
}

fn announce(listener: &TcpListener) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "listening on {}", listener.local_addr()?)?;
    stdout.flush()
}

/// Revokes the NVMe-oF targets of every open database.
fn revoke_targets(host: &OwnerHost) -> Result<(), Box<dyn Error>> {
    for (database, stats) in host.finish_live_target_shutdown()? {
        if let Some(stats) = stats
            && (stats.errors != 0 || stats.owned_namespace_count != 0)
        {
            return Err(format!(
                "database {database:02x?}: {} namespaces are still exported after {} errors",
                stats.owned_namespace_count, stats.errors
            )
            .into());
        }
    }
    Ok(())
}
