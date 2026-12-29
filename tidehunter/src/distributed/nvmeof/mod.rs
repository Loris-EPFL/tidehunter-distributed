//! Live native WAL data paths over Linux NVMe-oF (kernel target, buffered
//! file backing, one permanent export subsystem per owner).

pub mod live_connect;
pub mod live_io;
pub mod live_metrics;
pub mod live_namespace;
pub mod live_pool;
pub(crate) mod live_prometheus;
/// Live WAL metadata types. Compiled in every feature set: owner-protocol
/// payloads carry them (see `tcp::live_wire`).
pub mod live_storage;
pub mod live_target;
pub(crate) mod target_accounting;

#[cfg(test)]
#[path = "kernel_write_protect_tests.rs"]
mod kernel_write_protect_tests;
use serde::{Deserialize, Serialize};
use std::fmt;

/// Cap on the current-generation WAL files of one owner that are not yet
/// retired: sixteen current shards of
/// [`live_storage::FILES_PER_SUBSYSTEM`] files. The WAL root lists every
/// sealed one. Retirement makes room; file indexes and export names are never
/// used again, so sparse retirement can spread the files over more subsystems
/// than the read grants sized from this cap. A read of another subsystem then
/// retires the least recently used idle grant, whose files attach again on
/// their next read without a reconnect while the pool keeps the controller.
pub const MAX_UNRETIRED_FILES_PER_OWNER: u64 = 16 * live_storage::FILES_PER_SUBSYSTEM;

/// Typed refusal when a new current-generation file would exceed the per-owner
/// cap. Returned before any WAL file is preallocated, witnessed, or exported.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CurrentFileCapExhausted {
    pub database: [u8; 16],
    pub partition: u32,
    /// Files of the current generation that are not retired.
    pub current_files: u64,
    pub cap: u64,
}

impl fmt::Display for CurrentFileCapExhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "current file cap exhausted: owner db-{}-p{:08x} has {} unretired current WAL files, \
             cap {}; relocation frees files",
            crate::distributed::tcp::host_identity::database_hex(&self.database),
            self.partition,
            self.current_files,
            self.cap,
        )
    }
}

impl std::error::Error for CurrentFileCapExhausted {}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NvmeofTransport {
    Tcp,
    Rdma,
}

/// Most I/O queues of a current (write) controller.
pub const MAX_IO_QUEUES: u32 = 16;

/// Most I/O queues of an archive (read) controller.
pub const MAX_ARCHIVE_IO_QUEUES: u32 = 48;

/// Bounded live controller queues; defaults use four 128-entry I/O queues.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveQueueGeometry {
    pub io_queues: u32,
    pub queue_size: u32,
}

impl Default for LiveQueueGeometry {
    fn default() -> Self {
        Self {
            io_queues: 4,
            queue_size: 128,
        }
    }
}

impl LiveQueueGeometry {
    /// The bounds of a current controller.
    pub fn validate(self) -> Result<(), &'static str> {
        self.validate_up_to(MAX_IO_QUEUES)
    }

    /// The bounds of an archive controller. They are the widest, so a connect,
    /// which serves either kind, checks these.
    pub fn validate_archive(self) -> Result<(), &'static str> {
        self.validate_up_to(MAX_ARCHIVE_IO_QUEUES)
    }

    fn validate_up_to(self, io_queues: u32) -> Result<(), &'static str> {
        if !(1..=io_queues).contains(&self.io_queues) || !(2..=128).contains(&self.queue_size) {
            return Err("invalid live queue geometry");
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveTargetConfig {
    pub address: String,
    pub service: u16,
    pub transport: NvmeofTransport,
    pub host_nqn: String,
    pub port_id: u16,
    pub state_dir: std::path::PathBuf,
    pub commissioning_port_id: u16,
    pub commissioning_service: u16,
}

/// What a target owns and how often it failed, per process. Fixture events are
/// not kernel qualifications. The fields under `cfg(test)` are events that only
/// the tests observe.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LiveTargetStats {
    pub fixture_only: bool,
    pub errors: u64,
    pub owned_namespace_count: u64,
    #[cfg(test)]
    pub namespaces_exposed: u64,
    #[cfg(test)]
    pub write_protect_successes: u64,
}
