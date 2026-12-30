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
    counts: &LiveNvmeCounts,
    targets: &BTreeMap<u32, LiveTargetStats>,
) -> impl Iterator<Item = (&'static str, u64, &'static str)> {
    let target_errors = targets
        .values()
        .filter(|target| !target.fixture_only)
        .fold(0u64, |sum, target| sum.saturating_add(target.errors));
    counts.exported().into_iter().chain([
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
    ])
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
            .zip(fields(&self.metrics.counts(), &self.metrics.targets()))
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
    let descs = fields(&LiveNvmeCounts::default(), &BTreeMap::new())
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
