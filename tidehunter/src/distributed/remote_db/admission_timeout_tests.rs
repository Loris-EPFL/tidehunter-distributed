//! The `admission_timeout` key of the coordinator config document.
//!
//! Absent means the effective outcome timeout, which covers one live frame
//! timeout when that is longer. An explicit value gives admission waits (the
//! admission queue and the segment retry loop) their own budget, so a slow
//! owner parks callers (backpressure) instead of failing their outcome wait.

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
            server_name: "admission-timeout-fixture".into(),
        },
    );
    config.endpoints = vec![RemoteEndpoint {
        partition: 0,
        address: "127.0.0.1:1".into(),
        server_name: "admission-timeout-fixture".into(),
    }];
    config
}

#[test]
fn an_absent_admission_timeout_means_the_effective_outcome_timeout() {
    let mut config = document();
    config.timeout = Duration::from_secs(10);
    config.live_nvme.io_timeout_ms = 30_000;
    assert_eq!(config.admission_timeout, None, "the fixture omits the key");
    assert_eq!(
        config.effective_outcome_timeout(),
        Duration::from_secs(61),
        "the outcome deadline covers two live frame timeouts plus one second"
    );
    assert_eq!(
        config.effective_admission_timeout(),
        config.effective_outcome_timeout(),
        "absent means the effective outcome timeout"
    );
    let yaml = serde_yaml::to_string(&config).expect("serialize a default config");
    assert!(
        !yaml
            .lines()
            .any(|line| line.starts_with("admission_timeout:")),
        "a default config must not grow an admission_timeout key:\n{yaml}"
    );
    config.validate().expect("the default document validates");
}

#[test]
fn the_derived_deadline_is_two_frame_timeouts_plus_one_second() {
    let mut config = document();
    config.timeout = Duration::from_secs(1);
    config.live_nvme.io_timeout_ms = 5_000;
    assert_eq!(
        config.effective_outcome_timeout(),
        Duration::from_secs(11),
        "two 5 s frame windows and the one-second margin"
    );
}

#[test]
fn a_configured_timeout_above_the_resume_budget_keeps_its_value() {
    let mut config = document();
    config.timeout = Duration::from_secs(60);
    config.live_nvme.io_timeout_ms = 30_000;
    assert_eq!(
        config.effective_outcome_timeout(),
        Duration::from_secs(61),
        "two 30 s frame windows plus one second exceed a 60 s configured timeout"
    );
    assert_eq!(
        config.effective_admission_timeout(),
        Duration::from_secs(61),
        "the admission default follows the outcome timeout"
    );
    config.timeout = Duration::from_secs(90);
    assert_eq!(
        config.effective_outcome_timeout(),
        Duration::from_secs(90),
        "a configured timeout above the resume budget wins"
    );
}

#[test]
fn an_explicit_admission_timeout_is_used_and_round_trips() {
    let mut config = document();
    config.admission_timeout = Some(Duration::from_secs(30));
    assert_eq!(
        config.effective_admission_timeout(),
        Duration::from_secs(30),
        "an explicit value wins over the outcome timeout"
    );
    config
        .validate()
        .expect("a configured admission budget validates");
    let yaml = serde_yaml::to_string(&config).expect("serialize the configured budget");
    assert!(
        yaml.contains("admission_timeout:"),
        "a configured value names itself:\n{yaml}"
    );
    let parsed: RemoteDatabaseConfig =
        serde_yaml::from_str(&yaml).expect("the document round-trips");
    assert_eq!(
        parsed.admission_timeout,
        Some(Duration::from_secs(30)),
        "the round trip preserves the budget"
    );
}

#[test]
fn a_zero_or_overlong_admission_timeout_fails_validation() {
    let mut config = document();
    config.admission_timeout = Some(Duration::ZERO);
    let error = config
        .validate()
        .expect_err("a zero admission budget is refused");
    assert!(
        error
            .to_string()
            .contains("invalid static TCP authority configuration"),
        "the refusal names the configuration: {error}"
    );
    config.admission_timeout = Some(Duration::from_secs(121));
    assert!(
        config.validate().is_err(),
        "an admission budget above the 120 s ceiling is refused"
    );
    config.admission_timeout = Some(Duration::from_secs(120));
    config.validate().expect("the ceiling value validates");
}
