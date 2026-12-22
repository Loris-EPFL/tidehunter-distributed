//! The removed `recovery` config key and the removed committed-prefix ledger.
//!
//! `committed_witness` is not on the main line. An old document that names the
//! key fails parse with the removal message (even for `native`), an absent key
//! parses, and an authority directory that holds a commit ledger is refused at
//! open without deleting the ledger.

use super::pipeline_tests::{Fixture, coordinator_config};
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
fn an_absent_recovery_key_parses_and_is_not_serialized() {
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
    let yaml = serde_yaml::to_string(&parsed).expect("serialize the parsed config");
    assert!(
        !yaml.contains("recovery:"),
        "the parsed config must not serialize a recovery key:\n{yaml}"
    );
}

#[test]
fn any_recovery_key_value_is_refused_with_the_removal_message() {
    for value in ["native", "committed_witness", "witness", "0"] {
        let mut document = serde_yaml::to_value(document()).expect("a document value");
        document
            .as_mapping_mut()
            .expect("a mapping")
            .insert("recovery".into(), serde_yaml::Value::from(value));
        let error = serde_yaml::from_value::<RemoteDatabaseConfig>(document)
            .expect_err("a removed recovery key must fail parse");
        let message = error.to_string();
        assert!(
            message.contains(
                "remote_db.recovery was removed from the main line; the only recovery contract is native. Remove the key. The stronger contract is on feat/nvmeof-extras."
            ),
            "value {value}: unexpected error: {message}"
        );
    }
}

#[test]
fn the_removed_recovery_key_refuses_explicit_null_too() {
    let mut document = serde_yaml::to_value(document()).expect("a document value");
    document
        .as_mapping_mut()
        .expect("a mapping")
        .insert("recovery".into(), serde_yaml::Value::Null);
    let error = serde_yaml::from_value::<RemoteDatabaseConfig>(document)
        .expect_err("an explicit null recovery key must fail parse");
    assert!(
        error
            .to_string()
            .contains("remote_db.recovery was removed from the main line"),
        "unexpected error: {error}"
    );
}

#[test]
fn a_commit_ledger_in_the_authority_directory_is_refused_at_open() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("recovery-ledger-refusal").expect("a fixture root"),
        1,
        128,
        KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
    );
    let authority = fixture.temp.path().join("authority");
    let ledger = authority.join("commit-0.log");

    let db = fixture.open();
    db.submit(
        fixture.operation(0, 1),
        vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: 0u32.to_be_bytes().to_vec().into(),
            value: vec![7u8; 32].into(),
        }],
    )
    .expect("seed a batch");
    db.drain().expect("acknowledge the batch");
    db.shutdown().expect("shut the database down");
    drop(db);
    assert!(
        std::fs::metadata(&ledger).is_err(),
        "the native write path must not create {}",
        ledger.display()
    );
    std::fs::write(&ledger, b"THCOMMIT").expect("write a legacy ledger");

    let error = match fixture.try_open_with(fixture.config.clone()) {
        Ok(_) => panic!("an authority directory with a commit ledger must not open"),
        Err(error) => error,
    };
    let message = error.to_string();
    assert!(
        message.contains("commit ledger found for stream 0;"),
        "the refusal names the stream: {message}"
    );
    assert!(
        message.contains("recovery=committed_witness was removed from the main line"),
        "the refusal names the removed contract: {message}"
    );
    assert!(
        message.contains("Native recovery does not use this ledger."),
        "the refusal states that native recovery ignores the ledger: {message}"
    );
    assert_eq!(
        std::fs::metadata(&ledger)
            .expect("the refused open must not delete the ledger")
            .len(),
        8,
        "the refused open must leave the ledger bytes unchanged"
    );
}
