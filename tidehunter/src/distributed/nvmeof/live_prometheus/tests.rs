use super::*;
use crate::distributed::nvmeof::LiveTargetStats;

/// Dashboards and alerts name these series: a name, type or help text changes
/// only together with this list.
#[test]
fn exported_names_types_and_help_texts_are_stable() {
    let registry = prometheus::Registry::new();
    register(&registry, LiveNvmeMetrics::new()).unwrap();
    let mut exported: Vec<String> = registry
        .gather()
        .iter()
        .map(|family| {
            let kind = match family.get_field_type() {
                MetricType::GAUGE => "gauge",
                MetricType::COUNTER => "counter",
                _ => "other",
            };
            format!("{}\t{kind}\t{}\n", family.name(), family.help())
        })
        .collect();
    exported.sort();
    let exported = exported.concat();
    let listed = include_str!("exported_metrics.txt");
    assert!(
        exported == listed,
        "the exported series differ from exported_metrics.txt; exported now:\n{exported}"
    );
}

#[test]
fn scrape_sums_producers_and_takes_each_partitions_latest_target_report() {
    let metrics = LiveNvmeMetrics::new();
    let first = metrics.register().unwrap();
    let second = metrics.register().unwrap();
    first.record_read(1, 4096);
    second.record_read(2, 8192);
    first.record_terminal_write_outcomes(1, 2);
    for (partition, errors, fixture_only) in [(2, 1, false), (2, 3, false), (3, 9, true)] {
        metrics.record_fence(
            partition,
            LiveTargetStats {
                fixture_only,
                errors,
                ..Default::default()
            },
        );
    }
    let registry = prometheus::Registry::new();
    register(&registry, metrics).unwrap();
    let families = registry.gather();
    for (name, expected) in [
        ("completed_read_ops_total", 3.0),
        ("completed_read_bytes_total", 12288.0),
        ("failed_write_ops_total", 1.0),
        ("short_write_ops_total", 2.0),
        ("target_errors_total", 3.0),
    ] {
        let name = format!("tidehunter_nvmeof_live_{name}");
        let family = families.iter().find(|f| f.name() == name).unwrap();
        let value = family.metric[0].counter.as_ref().unwrap().value();
        assert_eq!(value, expected, "{name}");
    }
}
