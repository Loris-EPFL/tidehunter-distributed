//! The `recovery` key of the coordinator config document.
//!
//! The key is user-visible: absent means `native`, and `committed_witness` is
//! the explicit opt-in. These tests pin the three things a document depends on:
//! the absent key resolves to the default, the opt-in value round-trips, and a
//! misspelt or removed value fails at parse instead of silently selecting a
//! contract.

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
fn an_absent_recovery_key_means_native_and_is_not_serialized() {
    let config = document();
    let yaml = serde_yaml::to_string(&config).expect("serialize a default config");
    assert!(
        !yaml.lines().any(|line| line.starts_with("recovery:")),
        "a default config must not grow a recovery key:\n{yaml}"
    );
    let mut value = serde_yaml::to_value(&config).expect("a document value");
    let removed = value
        .as_mapping_mut()
        .expect("a mapping")
        .remove(serde_yaml::Value::from("recovery"));
    assert!(
        removed.is_none(),
        "a default config must already omit the key: {removed:?}"
    );
    let parsed: RemoteDatabaseConfig = serde_yaml::from_value(value).expect("an absent key parses");
    assert_eq!(
        parsed.recovery,
        RecoveryContract::Native,
        "an absent key must select native recovery"
    );
}

#[test]
fn the_committed_witness_contract_round_trips_by_name() {
    let mut value = serde_yaml::to_value(document()).expect("a document value");
    value.as_mapping_mut().expect("a mapping").insert(
        "recovery".into(),
        serde_yaml::Value::from(RecoveryContract::CommittedWitness.as_str()),
    );
    let parsed: RemoteDatabaseConfig =
        serde_yaml::from_value(value).expect("the opt-in value parses");
    assert_eq!(
        parsed.recovery,
        RecoveryContract::CommittedWitness,
        "`committed_witness` must select the opt-in contract"
    );
    let yaml = serde_yaml::to_string(&parsed).expect("serialize the opt-in config");
    assert!(
        yaml.contains("recovery: committed_witness"),
        "an opt-in config must name its contract:\n{yaml}"
    );
}

#[test]
fn an_unknown_recovery_contract_is_refused_at_parse() {
    let mut value = serde_yaml::to_value(document()).expect("a document value");
    value
        .as_mapping_mut()
        .expect("a mapping")
        .insert("recovery".into(), serde_yaml::Value::from("witness"));
    let error = serde_yaml::from_value::<RemoteDatabaseConfig>(value)
        .expect_err("an unknown contract must be refused");
    assert!(
        error.to_string().contains("unknown variant"),
        "an unknown contract must name the accepted values: {error}"
    );
}

#[test]
fn both_contracts_have_a_distinct_label() {
    assert_eq!(RecoveryContract::Native.as_str(), "native");
    assert_eq!(
        RecoveryContract::CommittedWitness.as_str(),
        "committed_witness"
    );
    assert!(RecoveryContract::default().is_default());
    assert!(!RecoveryContract::CommittedWitness.is_default());
    assert!(!RecoveryContract::Native.is_committed_witness());
    assert!(RecoveryContract::CommittedWitness.is_committed_witness());
}

/// One put mutation on keyspace 0, as the pipeline fixtures build them.
fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

/// The contract reaches the open: only the opt-in creates and drives the
/// committed-prefix ledger, and the default acknowledges a batch with no
/// ledger artifact at all. This is the `recovery` config -> open wiring ->
/// write path path, which the client-level gate tests cannot see.
#[test]
fn the_open_wires_the_ledger_only_for_the_opt_in_contract() {
    use super::pipeline_tests::Fixture;

    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("recovery-contract-open").expect("a fixture root"),
        1,
        128,
        KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
    );
    let authority = fixture.temp.path().join("authority");
    let ledger = authority.join("commit-0.log");

    // Default contract: the open seeds every client with `native`, opens no
    // ledger, and a write is acknowledged without one.
    assert_eq!(
        fixture.config.recovery,
        RecoveryContract::Native,
        "the fixture must start on the default contract"
    );
    let db = fixture.open();
    assert!(
        std::fs::metadata(&ledger).is_err(),
        "the default open must not create {}",
        ledger.display()
    );
    db.submit(fixture.operation(0, 1), vec![put(0, 7)])
        .expect("the default contract admits a batch");
    db.drain()
        .expect("the default contract acknowledges the batch");
    assert!(
        std::fs::metadata(&ledger).is_err(),
        "the default write path must not create {}",
        ledger.display()
    );
    db.shutdown().expect("the default database shuts down");
    // The authority lock is process-global and keyed by path: the handle must
    // be dropped before the same authority opens again.
    drop(db);

    // Opt-in: the open creates the ledger and the write path fills it.
    let mut config = fixture.config.clone();
    config.recovery = RecoveryContract::CommittedWitness;
    let db = fixture
        .try_open_with(config)
        .expect("the opt-in contract opens");
    assert_eq!(
        std::fs::metadata(&ledger).map(|meta| meta.len()).ok(),
        Some(0),
        "the opt-in open creates the ledger before any frame"
    );
    db.submit(fixture.operation(0, 2), vec![put(0, 8)])
        .expect("the opt-in contract admits a batch");
    db.drain()
        .expect("the opt-in contract acknowledges the batch");
    let bytes = std::fs::metadata(&ledger)
        .expect("the opt-in write path creates the ledger")
        .len();
    assert!(
        bytes >= 89,
        "the opt-in write path must append at least one commit record, got {bytes} bytes"
    );
    db.shutdown().expect("the opt-in database shuts down");
    drop(db);
}
