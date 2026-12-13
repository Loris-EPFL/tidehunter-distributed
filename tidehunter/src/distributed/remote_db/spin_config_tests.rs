//! The two hand-off spin budgets: zero by default, both bounded at parse.
//!
//! A spin occupies a worker or a caller, so an unbounded budget turns a wait
//! into a busy loop. These tests pin what a document may ask for: the absent
//! keys resolve to zero and stay out of the serialized document, and a value
//! above the cap fails `validate` for each key independently.

use super::pipeline_tests::coordinator_config;
use super::*;
use std::path::PathBuf;

fn document() -> RemoteDatabaseConfig {
    coordinator_config(
        1,
        64,
        8,
        TlsFiles {
            transport: crate::distributed::tcp::Transport::TcpTrusted,
            ca: PathBuf::new(),
            cert: PathBuf::new(),
            key: PathBuf::new(),
            server_name: "contract-fixture".into(),
        },
    )
}

#[test]
fn an_absent_spin_budget_is_zero_and_is_not_serialized() {
    let config = document();
    assert_eq!(config.inbox_spin_us, 0);
    assert_eq!(config.ack_spin_us, 0);
    let yaml = serde_yaml::to_string(&config).expect("serialize a default config");
    assert!(
        !yaml
            .lines()
            .any(|line| line.starts_with("inbox_spin_us:") || line.starts_with("ack_spin_us:")),
        "a default config must not grow a spin key:\n{yaml}"
    );
}

#[test]
fn an_inbox_spin_budget_above_the_cap_is_rejected() {
    let mut config = document();
    config.inbox_spin_us = 1_001;
    let error = config.validate().expect_err("1001 us exceeds the cap");
    assert!(
        error.message().contains("inbox_spin_us 1001 exceeds 1000"),
        "the inbox key is named: {}",
        error.message()
    );
}

#[test]
fn an_ack_spin_budget_above_the_cap_is_rejected() {
    let mut config = document();
    config.ack_spin_us = 1_001;
    let error = config.validate().expect_err("1001 us exceeds the cap");
    assert!(
        error.message().contains("ack_spin_us 1001 exceeds 1000"),
        "the ack key is named: {}",
        error.message()
    );
}
