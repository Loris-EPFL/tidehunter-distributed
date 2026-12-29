//! Pull-only aggregate live NVMe metrics. Namespace identities are never metric
//! labels.
use super::LiveTargetStats;
use super::live_metrics::{LiveNvmeCounts, LiveNvmeMetrics};
use prometheus::core::{Collector, Desc};
use prometheus::proto::{Counter, Metric, MetricFamily, MetricType};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

#[cfg(test)]
mod tests;

/// Name without the prefix, value and help text of every exported series. All
/// of them are counters.
fn fields(
    c: LiveNvmeCounts,
    targets: &BTreeMap<u32, LiveTargetStats>,
) -> [(&'static str, u64, &'static str); 22] {
    let target_errors = targets
        .values()
        .filter(|target| !target.fixture_only)
        .fold(0u64, |sum, target| sum.saturating_add(target.errors));
    [
        (
            "completed_read_ops_total",
            c.completed_read_ops,
            "Completed live read operations",
        ),
        (
            "completed_read_bytes_total",
            c.completed_read_bytes,
            "Bytes completed by live read operations",
        ),
        (
            "completed_write_ops_total",
            c.completed_write_ops,
            "Completed live write operations",
        ),
        (
            "completed_write_bytes_total",
            c.completed_write_bytes,
            "Bytes completed by live write operations",
        ),
        (
            "recovery_read_ops_total",
            c.recovery_read_ops,
            "Completed live recovery read operations",
        ),
        (
            "recovery_read_bytes_total",
            c.recovery_read_bytes,
            "Bytes completed by live recovery reads",
        ),
        ("errors_total", c.errors, "Live data plane errors"),
        (
            "unknown_writes_total",
            c.unknown_writes,
            "Writes with unknown outcome",
        ),
        (
            "failed_write_ops_total",
            c.failed_write_ops,
            "Negative terminal write CQEs including retirement after a timeout",
        ),
        (
            "short_write_ops_total",
            c.short_write_ops,
            "Short terminal write CQEs including retirement after a timeout",
        ),
        (
            "leased_timed_out_writes_total",
            c.leased_timed_out_writes,
            "Leased writes failing their I/O deadline",
        ),
        (
            "leased_full_writes_total",
            c.leased_full_writes,
            "Leased writes rejected by queue credit",
        ),
        (
            "read_eio_retries_total",
            c.read_eio_retries,
            "Read CQEs that returned EIO and were resubmitted",
        ),
        (
            "read_eio_exhausted_total",
            c.read_eio_exhausted,
            "Read operations that still returned EIO after every retry",
        ),
        (
            "write_eio_retries_total",
            c.write_eio_retries,
            "Write CQEs that returned EIO and were rewritten",
        ),
        (
            "write_eio_exhausted_total",
            c.write_eio_exhausted,
            "Write operations that still failed after every rewrite",
        ),
        (
            "resume_attempts_total",
            c.resume_attempts,
            "Write-resume attempts that reached the reconnect",
        ),
        (
            "resume_refused_total",
            c.resume_refused,
            "Write resumes refused by a decision check or by the budget",
        ),
        (
            "read_controller_resumes_total",
            c.read_controller_resumes,
            "Reads re-issued on a new controller after a verified controller loss",
        ),
        (
            "leased_eventfd_unavailable_total",
            c.leased_eventfd_unavailable,
            "Write queues that run without a wake eventfd",
        ),
        (
            "target_errors_total",
            target_errors,
            "Errors at latest recorded kernel target snapshots",
        ),
        (
            "namespace_watch_degraded_total",
            crate::distributed::nvmeof::live_connect::namespace_watch_degraded_total(),
            "Namespace resolutions that fell back from kernel uevents to bounded sysfs rescans",
        ),
    ]
}

struct LiveCollector {
    descs: Vec<Desc>,
    metrics: Arc<LiveNvmeMetrics>,
}
impl Collector for LiveCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }
    fn collect(&self) -> Vec<MetricFamily> {
        self.descs
            .iter()
            .zip(fields(self.metrics.counts(), &self.metrics.targets()))
            .map(|(desc, (_, value, _))| {
                let mut data = Counter::default();
                data.set_value(value as f64);
                let mut metric = Metric::default();
                metric.set_counter(data);
                let mut family = MetricFamily::default();
                family.set_name(desc.fq_name.clone());
                family.set_help(desc.help.clone());
                family.set_field_type(MetricType::COUNTER);
                family.set_metric(vec![metric]);
                family
            })
            .collect()
    }
}

pub(crate) fn register(
    registry: &prometheus::Registry,
    metrics: Arc<LiveNvmeMetrics>,
) -> Result<(), prometheus::Error> {
    let descs = fields(LiveNvmeCounts::default(), &BTreeMap::new())
        .into_iter()
        .map(|(name, _, help)| {
            Desc::new(
                format!("tidehunter_nvmeof_live_{name}"),
                help.to_owned(),
                vec![],
                HashMap::new(),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    registry.register(Box::new(LiveCollector { descs, metrics }))
}
