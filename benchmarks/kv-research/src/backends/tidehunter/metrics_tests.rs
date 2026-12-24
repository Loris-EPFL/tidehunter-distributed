//! Isolation of engine metric registration from the caller's registry.
//!
//! The engine's registration macros unwrap, so a second registration of one
//! name panics. These tests cover the paths that used to reach the caller's
//! registry and the retry whose collector was silently discarded.
use super::*;

fn probe(private: &prometheus::Registry, name: &str, value: u64) {
    let counter = prometheus::IntCounter::with_opts(prometheus::Opts::new(name, "test probe"))
        .expect("probe metric");
    private
        .register(Box::new(counter.clone()))
        .expect("probe registration");
    counter.inc_by(value);
}

fn exposition(registry: &prometheus::Registry) -> String {
    let mut text = String::new();
    prometheus::TextEncoder::new()
        .encode_utf8(&registry.gather(), &mut text)
        .expect("text exposition");
    text
}

fn sample_series(text: &str) -> Vec<String> {
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| line.rsplit_once(' ').map(|(series, _)| series.to_owned()))
        .collect()
}

fn assert_unique_series(text: &str) {
    let series = sample_series(text);
    let unique: std::collections::HashSet<&String> = series.iter().collect();
    assert_eq!(series.len(), unique.len(), "duplicate series:\n{text}");
}

#[test]
fn a_failed_open_then_a_successful_retry_exports_the_retry() {
    let registry = prometheus::Registry::new();
    // A failed open creates metrics but must not attach a forwarder.
    let (_failed, _failed_private) = isolated_engine_metrics(true);
    // The retry opened successfully and its collector must be the exported one.
    let (_metrics, private) = isolated_engine_metrics(true);
    probe(&private, "retry_probe", 7);
    assert!(forward_engine_registry(&registry, &private));
    let text = exposition(&registry);
    assert!(text.contains("retry_probe 7"), "{text}");
    assert_unique_series(&text);
    assert!(
        !text.contains("tidehunter_engine_forward_"),
        "the forwarder descriptor must stay out of the exposition: {text}"
    );
}

#[test]
fn a_second_successful_open_replaces_the_first_forwarder() {
    let registry = prometheus::Registry::new();
    let (_first, first_private) = isolated_engine_metrics(true);
    let (_second, second_private) = isolated_engine_metrics(true);
    probe(&first_private, "first_probe", 1);
    probe(&second_private, "second_probe", 2);
    assert!(forward_engine_registry(&registry, &first_private));
    assert!(forward_engine_registry(&registry, &second_private));
    let text = exposition(&registry);
    assert!(text.contains("second_probe 2"), "{text}");
    assert!(
        !text.contains("first_probe"),
        "the replaced forwarder must not export: {text}"
    );
    assert!(
        text.contains("index_size"),
        "latest engine families missing: {text}"
    );
    assert_unique_series(&text);
}

#[test]
fn a_caller_family_with_an_engine_name_does_not_panic() {
    let registry = prometheus::Registry::new();
    let existing = prometheus::IntCounter::new("lookup_result", "caller-owned family")
        .expect("caller metric name");
    registry
        .register(Box::new(existing))
        .expect("caller registration");
    let (_metrics, private) = isolated_engine_metrics(true);
    assert!(forward_engine_registry(&registry, &private));
    let text = exposition(&registry);
    assert!(
        text.contains("lookup_result 0"),
        "caller family missing: {text}"
    );
}

#[test]
fn disabled_metrics_register_nothing() {
    let (_metrics, private) = isolated_engine_metrics(false);
    assert!(private.gather().is_empty());
}
