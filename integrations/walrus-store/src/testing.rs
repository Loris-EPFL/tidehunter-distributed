//! Storage servers for tests: owner hosts as threads of this process on
//! loopback TCP, with ordinary files in place of NVMe-oF targets. Never a
//! deployment route.

use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::JoinHandle;

use serde_json::json;
use tidehunter::distributed::nvmeof::NvmeofTransport;
use tidehunter::distributed::tcp::{
    LiveTargetPool, OwnerHost, OwnerHostConfig, ServeShutdown, TcpError, TcpLimits, TlsFiles,
    Transport,
};
use tidehunter::metrics::Metrics;

use crate::{Error, RemoteDatabaseConfig, Result, StoreConfig, other_error};

const MIB: usize = 1024 * 1024;
/// Above the largest Walrus sliver with 1,000 shards, 43.7 MB.
const MAX_BATCH_BYTES: usize = 48 * MIB;
const SERVER_NAME: &str = "walrus-store-test";
/// Principal of the trusted test coordinator (trusted transport only).
const COORDINATOR: [u8; 32] = [0x57; 32];
const MAX_OWNERS: u16 = 16;

fn error(error: impl std::fmt::Display) -> Error {
    other_error(format!("local cluster: {error}"))
}

fn tls() -> TlsFiles {
    TlsFiles {
        transport: Transport::TcpTrusted,
        ca: PathBuf::new(),
        cert: PathBuf::new(),
        key: PathBuf::new(),
        server_name: SERVER_NAME.into(),
    }
}

/// Running owner hosts. Dropping it stops them; a new cluster on the same
/// directory serves the same data at the same addresses, which the database
/// records.
pub struct LocalCluster {
    stop: Arc<ServeShutdown>,
    servers: Vec<JoinHandle<Result<(), TcpError>>>,
    config: RemoteDatabaseConfig,
}

impl LocalCluster {
    /// Start `owners` storage servers below `dir`. Close the store that used a
    /// previous cluster first; `owners` must not change for one `dir`.
    pub fn start(dir: &Path, owners: u16) -> Result<Self> {
        Self::start_sized(dir, owners, MAX_BATCH_BYTES)
    }

    /// [`Self::start`] with batches, and so values, of at most `max_batch_bytes`.
    /// A server's log files are two to four times that.
    pub fn start_sized(dir: &Path, owners: u16, max_batch_bytes: usize) -> Result<Self> {
        if !(1..=MAX_OWNERS).contains(&owners) {
            return Err(error("1 to 16 owners"));
        }
        let stop = Arc::new(ServeShutdown::new().map_err(error)?);
        let mut servers = Vec::with_capacity(owners.into());
        let mut endpoints = Vec::with_capacity(owners.into());
        let mut failed = None;
        for partition in 0..owners {
            match Self::serve(dir, partition, &stop) {
                Ok((server, address)) => {
                    servers.push(server);
                    endpoints.push(json!({"partition": partition, "address": address,
                        "server_name": SERVER_NAME}));
                }
                Err(cause) => {
                    failed = Some(cause);
                    break;
                }
            }
        }
        let config = failed.map_or_else(
            || Self::coordinator_config(owners, endpoints, max_batch_bytes),
            Err,
        );
        match config {
            Ok(config) => Ok(Self {
                stop,
                servers,
                config,
            }),
            Err(cause) => {
                stop.stop();
                for server in servers {
                    let _ = server.join();
                }
                Err(cause)
            }
        }
    }

    fn serve(
        dir: &Path,
        partition: u16,
        stop: &Arc<ServeShutdown>,
    ) -> Result<(JoinHandle<Result<(), TcpError>>, String)> {
        let configfs = dir.join(format!("configfs-p{partition}"));
        for name in ["hosts", "ports", "subsystems"] {
            fs::create_dir_all(configfs.join(name))?;
        }
        // The port of the last run, or a free one the first time.
        let port_file = dir.join(format!("port-p{partition}"));
        let port: u16 = match fs::read_to_string(&port_file) {
            Ok(port) => port.parse().map_err(error)?,
            Err(cause) if cause.kind() == std::io::ErrorKind::NotFound => 0,
            Err(cause) => return Err(cause.into()),
        };
        // Port ids of the fake control tree; each owner takes its own range.
        let base = partition * 32;
        let config = OwnerHostConfig {
            root: dir.join(format!("owner-p{partition}")),
            max_databases: 1,
            live_target_pool: LiveTargetPool {
                address: "127.0.0.1".into(),
                transport: NvmeofTransport::Tcp,
                public_port_base: 1 + base,
                public_service_base: 4420 + base,
                commissioning_port_base: 17 + base,
                commissioning_service_base: 4436 + base,
            },
            trusted_coordinator_id: Some(COORDINATOR),
            wal_member_read_policy: Default::default(),
            wal_prewrite: false,
            durability: Default::default(),
        };
        config.validate().map_err(error)?;
        let host =
            OwnerHost::open_with_live_fixture(config, Metrics::new(), configfs).map_err(error)?;
        let listener = TcpListener::bind(("127.0.0.1", port))?;
        let address = listener.local_addr()?;
        fs::write(&port_file, address.port().to_string())?;
        let address = address.to_string();
        let stop = Arc::clone(stop);
        let server = std::thread::Builder::new()
            .name(format!("walrus-store-owner-{partition}"))
            .spawn(move || host.serve(listener, tls(), TcpLimits::default(), stop))?;
        Ok((server, address))
    }

    fn coordinator_config(
        owners: u16,
        endpoints: Vec<serde_json::Value>,
        max_batch_bytes: usize,
    ) -> Result<RemoteDatabaseConfig> {
        let group = max_batch_bytes + 4096;
        let frame = (group + 8).next_multiple_of(4096);
        let fragment = frame.next_power_of_two();
        let config: RemoteDatabaseConfig = serde_json::from_value(json!({
            "storage": {
                "partitions": (0..owners).collect::<Vec<_>>(),
                "batch_limits": {"max_operations": 4096, "max_encoded_bytes": max_batch_bytes},
                "group_limits": {"max_batches": 32, "max_encoded_bytes": group},
                "fragment_bytes": fragment,
                "wal_file_bytes": 2 * fragment,
                "max_batches_per_partition": 4096,
                "max_reference_metadata_bytes": 16 * MIB,
            },
            "endpoints": endpoints,
            "tls": tls(),
            "timeout": {"secs": 60, "nanos": 0},
            "max_pending_batches": 64,
            "max_pending_bytes": 128 * MIB,
            "read_cache_bytes": 0,
            "live_nvme": {
                "host_nqn": "nqn.2026-12.test:walrus-store",
                "host_id": vec![0x57_u8; 16],
                "max_inflight_requests": 16,
                "max_inflight_bytes": 2 * frame + 4 * 4096,
                "connect_timeout_ms": 10_000,
                "io_timeout_ms": 60_000,
            },
            // The production index fragments are 1 GiB each and prefaulted.
            "index": {"frag_size": 16 * MIB, "wal_file_size": 64 * MIB},
        }))
        .map_err(error)?;
        config.validate().map_err(error)?;
        Ok(config)
    }

    /// The configuration of a store on these servers.
    pub fn config(&self) -> StoreConfig {
        self.config.clone().into()
    }
}

impl Drop for LocalCluster {
    fn drop(&mut self) {
        self.stop.stop();
        for server in self.servers.drain(..) {
            // A serve error shows as a failed call of the store first.
            let _ = server.join();
        }
    }
}
