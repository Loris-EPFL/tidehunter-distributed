//! Isolation of engine metric registration from the caller's registry.
//!
//! The engine's registration macros unwrap, so a second registration of one
//! name panics. These tests cover the two paths that used to reach the caller's
//! registry: a retry after a failed open and a caller-owned family name.
use super::*;

#[test]
fn two_opens_on_one_registry_register_engine_metrics_without_panicking() {
    let registry = prometheus::Registry::new();
    let (first, first_private) = isolated_engine_registry(&registry, true);
    let (second, second_private) = isolated_engine_registry(&registry, true);
    drop((first, second, first_private, second_private));
    let names: Vec<String> = registry
        .gather()
        .iter()
        .map(|family| family.name().to_owned())
        .collect();
    assert!(
        names.iter().any(|name| name == "index_size"),
        "forwarded engine families missing: {names:?}"
    );
}

#[test]
fn a_caller_family_with_an_engine_name_does_not_panic() {
    let registry = prometheus::Registry::new();
    let existing = prometheus::IntCounter::new("lookup_result", "caller-owned family")
        .expect("caller metric name");
    registry
        .register(Box::new(existing))
        .expect("caller registration");
    let (_metrics, _private) = isolated_engine_registry(&registry, true);
    assert!(
        registry
            .gather()
            .iter()
            .any(|family| family.name() == "lookup_result"),
        "caller family disappeared"
    );
}

#[test]
fn disabled_metrics_register_nothing_on_the_caller() {
    let registry = prometheus::Registry::new();
    let (_metrics, _private) = isolated_engine_registry(&registry, false);
    assert!(registry.gather().is_empty());
}
