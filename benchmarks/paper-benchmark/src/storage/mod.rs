pub mod distributed;
mod memory_reporter;
#[cfg(feature = "rocksdb-backends")]
pub mod rocks;
pub mod tidehunter;

use crate::batch::FrameLimits;
use crate::occupancy::OccupancySnapshot;
use minibytes::Bytes;
use std::time::Duration;

pub trait Storage: Sync + Send + 'static {
    fn insert(&self, k: Bytes, v: Bytes);

    /// One timed write call over `items`. The default keeps the backend's
    /// single-key path (Rocks), while Tidehunter backends override it with
    /// their native batch call.
    fn insert_batch(&self, items: Vec<(Bytes, Bytes)>) {
        for (key, value) in items {
            self.insert(key, value);
        }
    }

    fn delete_batch(&self, keys: Vec<Bytes>) {
        for key in keys {
            self.delete(key);
        }
    }

    fn get(&self, k: &[u8]) -> Option<Bytes>;

    /// One timed read call over `keys`, returning values in caller order.
    /// Tidehunter's native backend has no multi-get on `Db`, so its default
    /// loop of sequential gets is labelled `native_sequential_get`.
    fn get_many(&self, keys: &[Vec<u8>]) -> Vec<Option<Bytes>> {
        keys.iter().map(|key| self.get(key)).collect()
    }

    fn get_lt(&self, k: &[u8], iterations: usize) -> Vec<Bytes>;

    fn exists(&self, k: &[u8]) -> bool;

    fn delete(&self, k: Bytes);

    fn name(&self) -> &'static str;

    /// Label recorded in the phase result for the timed read call.
    fn read_strategy(&self) -> &'static str {
        "sequential_get"
    }

    /// Owner frame limits of a distributed backend; `None` when no owner
    /// frame caps a write batch (native, Rocks).
    fn frame_limits(&self) -> Option<FrameLimits> {
        None
    }

    /// Cumulative leased-window counters for a distributed row.
    fn occupancy_snapshot(&self) -> Option<OccupancySnapshot> {
        None
    }
    /// Graceful end of a measured run: release the database handle and drain
    /// background work before the process exits. The default keeps the
    /// in-process backends' Drop-based shutdown.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Save the index at the end of one benchmark phase. Native runs
    /// `force_rebuild_control_region`; distributed saves its index on the
    /// clean close that `close` performs, so the default reports no extra
    /// save.
    fn save_index_at_phase_end(&self) -> Result<Option<Duration>, String> {
        Ok(None)
    }

    /// First operation failure latched by a backend that cannot return a
    /// `Result` through the hot benchmark trait. Main checks this only after
    /// workload threads have joined, then still closes the database before
    /// exiting non-zero.
    fn failure(&self) -> Option<String> {
        None
    }

    /// Whether [`Self::failure`] holds a failure. The workload loops ask after
    /// every call, so that a failed call is neither counted nor timed and the
    /// phase ends; it must not allocate. A backend that panics on a failure
    /// keeps the default.
    fn failed(&self) -> bool {
        false
    }
}
