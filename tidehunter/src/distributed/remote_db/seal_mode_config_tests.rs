//! The `leased_seal_mode` and publication keys of the coordinator config
//! document.
//!
//! Absent `leased_seal_mode` means `work_conserving`, the default: every
//! assembled frame seals on the turn that found it. `adaptive` selects the
//! §5.5 seal policy. Absent `publication_defer_finalize` and
//! `parallel_publication` mean `true`: deferred finalize and the off-path
//! tracker publication are the default. `publication_combine_budget_us`
//! (default 0) never adds a deadline. The three mode keys are always
//! serialized, so an executed document names the mode it ran. Unknown values
//! fail at parse.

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

/// The keys that name the publication mode. An executed document carries all
/// of them: the run manifest admits a campaign arm from this document.
const MODE_KEYS: [&str; 3] = [
    "leased_seal_mode",
    "publication_defer_finalize",
    "parallel_publication",
];

/// An absent key means the parallel default: work-conserving seal, deferred
/// finalize, off-path tracker publication.
#[test]
fn absent_seal_and_publication_keys_mean_the_parallel_default() {
    let mut value = serde_yaml::to_value(document()).expect("a document value");
    for key in MODE_KEYS {
        value
            .as_mapping_mut()
            .expect("a mapping")
            .remove(serde_yaml::Value::from(key));
    }
    let parsed: RemoteDatabaseConfig = serde_yaml::from_value(value).expect("absent keys parse");
    assert_eq!(
        parsed.leased_seal_mode,
        LeasedSealMode::WorkConserving,
        "an absent seal mode is the work-conserving default"
    );
    assert!(
        parsed.publication_defer_finalize,
        "an absent finalize key defers by default"
    );
    assert!(
        parsed.parallel_publication,
        "an absent publication key publishes in parallel by default"
    );
    assert_eq!(
        parsed.publication_combine_budget_us, 0,
        "the combine budget still defaults to zero"
    );
    assert!(
        LeasedSealMode::default().is_default(),
        "the default variant names itself"
    );
}

/// The mode keys are always serialized, and an explicit old arm survives a
/// re-parse: the manifest admits either arm from the executed document.
#[test]
fn the_mode_keys_are_always_serialized() {
    // The fixture document keeps the earlier single-writer arm explicitly.
    let old_arm = serde_yaml::to_string(&document()).expect("serialize the old arm");
    for key in [
        "leased_seal_mode: adaptive",
        "publication_defer_finalize: false",
        "parallel_publication: false",
    ] {
        assert!(
            old_arm.contains(key),
            "the old arm must name itself:\n{old_arm}"
        );
    }
    let reparsed: RemoteDatabaseConfig =
        serde_yaml::from_str(&old_arm).expect("the old arm re-parses");
    assert_eq!(reparsed.leased_seal_mode, LeasedSealMode::Adaptive);
    assert!(!reparsed.publication_defer_finalize);
    assert!(!reparsed.parallel_publication);
    // The parallel default names itself too.
    let mut config = document();
    config.leased_seal_mode = LeasedSealMode::WorkConserving;
    config.publication_defer_finalize = true;
    config.parallel_publication = true;
    let default_arm = serde_yaml::to_string(&config).expect("serialize the default");
    for key in [
        "leased_seal_mode: work_conserving",
        "publication_defer_finalize: true",
        "parallel_publication: true",
    ] {
        assert!(
            default_arm.contains(key),
            "the default arm must name itself:\n{default_arm}"
        );
    }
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
    mapping.insert("parallel_publication".into(), serde_yaml::Value::from(true));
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
