//! The `leased_seal_mode` and publication keys of the coordinator config
//! document.
//!
//! Absent `leased_seal_mode` means `adaptive`, today's §5.5 seal policy;
//! `work_conserving` seals every assembled frame on the turn that found
//! it. `publication_combine_budget_us` (default 0) and
//! `publication_defer_finalize` (default false) keep today's publication
//! behaviour when absent. Unknown values fail at parse.

use super::pipeline_tests::coordinator_config;
use super::*;
use std::path::PathBuf;

fn document() -> RemoteDatabaseConfig {
    let mut config = coordinator_config(
        1,
        64,
        8,
        TlsFiles {
            transport: crate::distributed::tcp::Transport::TcpTrusted,
            ca: PathBuf::new(),
            cert: PathBuf::new(),
            key: PathBuf::new(),
            server_name: "seal-mode-fixture".into(),
        },
    );
    config.endpoints = vec![RemoteEndpoint {
        partition: 0,
        address: "127.0.0.1:1".into(),
        server_name: "seal-mode-fixture".into(),
    }];
    config
}

#[test]
fn absent_seal_and_publication_keys_mean_today_and_are_not_serialized() {
    let config = document();
    assert_eq!(config.leased_seal_mode, LeasedSealMode::Adaptive);
    assert_eq!(config.publication_combine_budget_us, 0);
    assert!(!config.publication_defer_finalize);
    assert!(!config.parallel_publication);
    let yaml = serde_yaml::to_string(&config).expect("serialize a default config");
    for key in [
        "leased_seal_mode:",
        "publication_combine_budget_us:",
        "publication_defer_finalize:",
        "parallel_publication:",
    ] {
        assert!(
            !yaml.lines().any(|line| line.starts_with(key)),
            "a default config must not grow a {key} key:\n{yaml}"
        );
    }
    let mut value = serde_yaml::to_value(&config).expect("a document value");
    for key in [
        "leased_seal_mode",
        "publication_combine_budget_us",
        "publication_defer_finalize",
        "parallel_publication",
    ] {
        value
            .as_mapping_mut()
            .expect("a mapping")
            .remove(serde_yaml::Value::from(key));
    }
    let parsed: RemoteDatabaseConfig = serde_yaml::from_value(value).expect("absent keys parse");
    assert_eq!(parsed.leased_seal_mode, LeasedSealMode::Adaptive);
    assert_eq!(parsed.publication_combine_budget_us, 0);
    assert!(!parsed.publication_defer_finalize);
    assert!(!parsed.parallel_publication);
}

#[test]
fn the_work_conserving_mode_and_publication_knobs_round_trip_by_name() {
    let mut value = serde_yaml::to_value(document()).expect("a document value");
    let mapping = value.as_mapping_mut().expect("a mapping");
    mapping.insert(
        "leased_seal_mode".into(),
        serde_yaml::Value::from("work_conserving"),
    );
    mapping.insert(
        "publication_combine_budget_us".into(),
        serde_yaml::Value::from(20),
    );
    mapping.insert(
        "publication_defer_finalize".into(),
        serde_yaml::Value::from(true),
    );
    mapping.insert(
        "parallel_publication".into(),
        serde_yaml::Value::from(true),
    );
    let parsed: RemoteDatabaseConfig = serde_yaml::from_value(value).expect("the values parse");
    assert_eq!(parsed.leased_seal_mode, LeasedSealMode::WorkConserving);
    assert_eq!(parsed.publication_combine_budget_us, 20);
    assert!(parsed.publication_defer_finalize);
    assert!(parsed.parallel_publication);
    let yaml = serde_yaml::to_string(&parsed).expect("serialize the selected knobs");
    assert!(
        yaml.contains("leased_seal_mode: work_conserving"),
        "a selected mode must name itself:\n{yaml}"
    );
    assert!(
        yaml.contains("publication_combine_budget_us: 20"),
        "a selected budget must name itself:\n{yaml}"
    );
    assert!(
        yaml.contains("publication_defer_finalize: true"),
        "a selected finalize mode must name itself:\n{yaml}"
    );
    assert!(
        yaml.contains("parallel_publication: true"),
        "a selected parallel mode must name itself:\n{yaml}"
    );
    assert!(
        serde_yaml::from_str::<RemoteDatabaseConfig>(&yaml.replace(
            "leased_seal_mode: work_conserving",
            "leased_seal_mode: hold"
        ))
        .is_err(),
        "an unknown mode value must fail at parse"
    );
}

#[test]
fn parallel_publication_validates_with_the_tracker_landed() {
    let mut config = document();
    config.parallel_publication = true;
    config
        .validate()
        .expect("the off-path tracker is implemented; the flag must validate");
}
