//! Adapter access that only tests use.
use super::Db;

impl Db {
    /// [`Db::try_visit_timing_metrics`], retried until no lock is busy, so a
    /// test always sees one complete set of metrics.
    pub(crate) fn visit_timing_metrics(&self, mut set: impl FnMut(&'static str, u64)) {
        let mut seen = Vec::new();
        while self
            .try_visit_timing_metrics(|name, value| seen.push((name, value)))
            .is_none()
        {
            seen.clear();
            std::thread::yield_now();
        }
        for (name, value) in seen {
            set(name, value);
        }
    }
}
