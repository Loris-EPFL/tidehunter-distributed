use super::super::pipeline_tests::Fixture;
use super::{AuthorityStep, drop_tx, read_authority_manifest, set_step_hook};
use crate::Decision;
use crate::db::DbError;
use crate::distributed::codec::Mutation;
use crate::distributed::durability::DurableCutConfig;
use crate::distributed::remote_db::{MANIFEST, OpenInterruption, RemoteDatabase};
use crate::distributed::sui::Db;
use crate::key_shape::{KeyIndexing, KeyShape, KeyShapeBuilder, KeySpace, KeySpaceConfig, KeyType};
use crate::minibytes::Bytes;
use std::collections::HashSet;
use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn shape(entries: &[(&str, KeyIndexing, usize)]) -> KeyShape {
    let mut builder = KeyShapeBuilder::new();
    for (name, indexing, value_cache_size) in entries {
        builder.add_key_space_config_indexing(
            *name,
            indexing.clone(),
            1,
            KeyType::uniform(1),
            KeySpaceConfig::new().with_value_cache_size(*value_cache_size),
        );
    }
    builder.build()
}

fn fixed() -> KeyIndexing {
    KeyIndexing::fixed(4)
}

fn fixture(shape: KeyShape) -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new("schema-reconcile").expect("temp dir"),
        2,
        128,
        shape,
        2,
        |_| {},
        |_| {},
    )
}

fn authority_path(fixture: &Fixture) -> std::path::PathBuf {
    fixture.temp.path().join("authority")
}

fn open(fixture: &Fixture, shape: KeyShape) -> Arc<Db> {
    Db::open_remote_local_fixture(&authority_path(fixture), shape, fixture.config.clone())
        .expect("open the distributed adapter")
}

fn write(db: &Arc<Db>, ks: crate::key_shape::KeySpace, key: u32, value: u8) {
    db.insert(ks, key.to_be_bytes().to_vec(), vec![value; 32])
        .expect("insert");
}

fn read(db: &Db, ks: crate::key_shape::KeySpace, key: u32) -> Option<Vec<u8>> {
    db.get(ks, &key.to_be_bytes())
        .expect("get")
        .map(|value| value.to_vec())
}

fn close(db: Arc<Db>) {
    db.wait_for_background_threads_to_finish()
        .expect("close the distributed adapter");
}

#[test]
fn reopen_reconciles_reordered_retained_and_appended_keyspaces() {
    let initial = shape(&[("alpha", fixed(), 1), ("beta", fixed(), 1)]);
    let fixture = fixture(initial.clone());
    let db = open(&fixture, initial.clone());
    let alpha = db.ks("alpha");
    let beta = db.ks("beta");
    write(&db, alpha, 1, 11);
    write(&db, beta, 2, 22);
    close(db);

    let reordered_extended = shape(&[
        ("beta", fixed(), 9),
        ("alpha", fixed(), 8),
        ("gamma", fixed(), 7),
    ]);
    let db = open(&fixture, reordered_extended);
    let alpha = db.try_ks("alpha").expect("alpha remains exposed");
    let beta = db.try_ks("beta").expect("beta remains exposed");
    let gamma = db.try_ks("gamma").expect("gamma is appended");
    assert_eq!(
        (alpha.as_usize(), beta.as_usize(), gamma.as_usize()),
        (0, 1, 2)
    );
    assert_eq!(alpha, db.ks("alpha"));
    assert_eq!(read(&db, alpha, 1), Some(vec![11; 32]));
    assert_eq!(read(&db, beta, 2), Some(vec![22; 32]));
    assert_eq!(
        db.shape().ks(alpha).value_cache_size(),
        std::num::NonZeroUsize::new(8)
    );
    assert_eq!(
        db.shape().ks(beta).value_cache_size(),
        std::num::NonZeroUsize::new(9)
    );
    write(&db, gamma, 3, 33);
    close(db);

    let only_beta = shape(&[("beta", fixed(), 4)]);
    let db = open(&fixture, only_beta);
    assert!(db.try_ks("alpha").is_none());
    assert!(db.try_ks("gamma").is_none());
    assert_eq!(db.try_ks("beta").expect("beta exposed").as_usize(), 1);
    assert_eq!(read(&db, db.ks("beta"), 2), Some(vec![22; 32]));
    close(db);

    let all = shape(&[
        ("gamma", fixed(), 3),
        ("alpha", fixed(), 2),
        ("beta", fixed(), 1),
    ]);
    let db = open(&fixture, all);
    assert_eq!(db.try_ks("alpha").expect("alpha").as_usize(), 0);
    assert_eq!(db.try_ks("beta").expect("beta").as_usize(), 1);
    assert_eq!(db.try_ks("gamma").expect("gamma").as_usize(), 2);
    assert_eq!(read(&db, db.ks("alpha"), 1), Some(vec![11; 32]));
    assert_eq!(read(&db, db.ks("beta"), 2), Some(vec![22; 32]));
    assert_eq!(read(&db, db.ks("gamma"), 3), Some(vec![33; 32]));
    close(db);
}

#[test]
fn reopen_refuses_a_layout_change() {
    let initial = shape(&[("alpha", fixed(), 1)]);
    let fixture = fixture(initial.clone());
    let db = open(&fixture, initial);
    write(&db, db.ks("alpha"), 1, 11);
    close(db);

    let renamed_layout = shape(&[("alpha", KeyIndexing::fixed(8), 1)]);
    let error = Db::open_remote_local_fixture(
        &authority_path(&fixture),
        renamed_layout,
        fixture.config.clone(),
    )
    .err()
    .expect("layout mismatch must fail");
    let DbError::Io(io) = error else {
        panic!("layout mismatch is a typed I/O error");
    };
    assert_eq!(io.kind(), ErrorKind::InvalidInput);
    assert!(io.to_string().contains("layout"), "{io}");
}

fn assert_reopen_recovers_after_crash_at(step: AuthorityStep) {
    let initial = shape(&[("alpha", fixed(), 1), ("beta", fixed(), 1)]);
    let fixture = fixture(initial.clone());
    let db = open(&fixture, initial);
    write(&db, db.ks("alpha"), 1, 11);
    close(db);

    let extended = shape(&[
        ("alpha", fixed(), 1),
        ("beta", fixed(), 1),
        ("gamma", fixed(), 1),
    ]);
    crash_at(step);
    let crashed = Db::open_remote_local_fixture(
        &authority_path(&fixture),
        extended.clone(),
        fixture.config.clone(),
    );
    set_step_hook(None);
    assert!(crashed.is_err(), "open must fail at {step:?}");
    let manifest_path = authority_path(&fixture).join(MANIFEST);
    let manifest = read_authority_manifest(&manifest_path).expect("read manifest");
    assert!(
        manifest.shape_yaml.contains("gamma"),
        "the extended manifest is durable before owner provisioning: {step:?}"
    );

    let db = open(&fixture, extended);
    let alpha = db.try_ks("alpha").expect("alpha");
    let gamma = db.try_ks("gamma").expect("gamma");
    assert_eq!(read(&db, alpha, 1), Some(vec![11; 32]));
    write(&db, gamma, 3, 33);
    assert_eq!(read(&db, gamma, 3), Some(vec![33; 32]));
    close(db);
}

#[test]
fn reopen_recovers_after_a_manifest_crash() {
    assert_reopen_recovers_after_crash_at(AuthorityStep::ProvisionAfterManifest);
}

#[test]
fn reopen_recovers_after_an_owner_update_crash() {
    assert_reopen_recovers_after_crash_at(AuthorityStep::ProvisionAfterOwner(0));
}

#[test]
fn reopen_recovers_after_a_ready_crash() {
    assert_reopen_recovers_after_crash_at(AuthorityStep::ProvisionAfterReady);
}

fn crash_at(step: AuthorityStep) {
    set_step_hook(Some(Arc::new(move |current| {
        if current == step {
            Err(std::io::Error::other(format!("injected crash at {step:?}")))
        } else {
            Ok(())
        }
    })));
}

#[test]
fn owner_restart_after_partial_adoption_converges() {
    let initial = shape(&[("alpha", fixed(), 1)]);
    let mut fixture = fixture(initial.clone());
    let path = authority_path(&fixture);
    let db = open(&fixture, initial);
    write(&db, db.ks("alpha"), 1, 11);
    close(db);

    let extended = shape(&[("alpha", fixed(), 1), ("gamma", fixed(), 1)]);
    crash_at(AuthorityStep::ProvisionAfterOwner(0));
    let crashed = RemoteDatabase::open_local_live_fixture(&path, &extended, fixture.config.clone());
    set_step_hook(None);
    assert!(crashed.is_err(), "open stops after the first owner adopts");

    fixture.stop_owners();
    fixture
        .restart_owners()
        .expect("restart both owner processes");
    let mut reopened =
        RemoteDatabase::open_local_live_fixture(&path, &extended, fixture.config.clone())
            .expect("the restarted owners converge on the appended shape");
    assert_eq!(read_remote(&mut reopened, 0, 1), Some(11));
    reopened
        .write_batch(fixture.operation(1, 2), vec![put(1, 2, 22)])
        .expect("write the appended table");
    assert_eq!(read_remote(&mut reopened, 1, 2), Some(22));
    reopened.shutdown().expect("close");
}

#[test]
fn drop_after_a_schema_change_drops_every_owner() {
    let initial = shape(&[("alpha", fixed(), 1)]);
    let mut fixture = fixture(initial.clone());
    let path = authority_path(&fixture);
    let database = fixture.config.storage.database;
    let db = open(&fixture, initial);
    write(&db, db.ks("alpha"), 1, 11);
    close(db);
    let extended = shape(&[("alpha", fixed(), 1), ("gamma", fixed(), 1)]);
    let db = open(&fixture, extended);
    write(&db, db.ks("gamma"), 2, 22);
    close(db);
    fixture.nodes.clear();

    drop_tx::drop_remote(&path).expect("drop the extended database");
    assert!(!path.exists(), "the authority directory is removed");
    for host in &fixture.hosts {
        assert!(
            host.database(&database).is_none(),
            "every owner drops the extended database"
        );
    }
}

#[test]
fn refused_identity_mismatch_leaves_the_manifest_unchanged() {
    let initial = shape(&[("alpha", fixed(), 1)]);
    let fixture = fixture(initial.clone());
    let path = authority_path(&fixture);
    let db = open(&fixture, initial);
    write(&db, db.ks("alpha"), 1, 11);
    close(db);
    let manifest_path = path.join(MANIFEST);
    let before = std::fs::read(&manifest_path).expect("read manifest");
    let extended = shape(&[("alpha", fixed(), 1), ("gamma", fixed(), 1)]);
    let mut config = fixture.config.clone();
    config.live_nvme.host_id = [9; 16];
    let error = RemoteDatabase::open_local_live_fixture(&path, &extended, config)
        .err()
        .expect("wrong live identity is refused");
    assert_eq!(error.kind(), ErrorKind::InvalidInput, "{error}");
    assert_eq!(
        std::fs::read(&manifest_path).expect("read manifest after refusal"),
        before,
        "a refused identity changes no durable state"
    );

    let reopened = open(&fixture, extended);
    assert_eq!(read(&reopened, reopened.ks("alpha"), 1), Some(vec![11; 32]));
    write(&reopened, reopened.ks("gamma"), 2, 22);
    close(reopened);
}

#[test]
fn reopen_preserves_compactor_and_relocation_filter() {
    let compactions = Arc::new(AtomicUsize::new(0));
    let filters = Arc::new(AtomicUsize::new(0));
    let build = |entries: &[(&str, usize)]| {
        let mut builder = KeyShapeBuilder::new();
        for (name, cache) in entries {
            let compactions = Arc::clone(&compactions);
            let filters = Arc::clone(&filters);
            let config = KeySpaceConfig::new()
                .with_value_cache_size(*cache)
                .with_compactor(Box::new(move |_keys| {
                    compactions.fetch_add(1, Ordering::Relaxed);
                    HashSet::<Bytes>::new()
                }))
                .with_relocation_filter(move |_, _| {
                    filters.fetch_add(1, Ordering::Relaxed);
                    Decision::Keep
                });
            builder.add_key_space_config_indexing(*name, fixed(), 1, KeyType::uniform(1), config);
        }
        builder.build()
    };
    let fixture = fixture(build(&[("alpha", 1), ("beta", 1)]));
    let check = |db: &Db, expected: usize| {
        let alpha = db.try_ks("alpha").expect("alpha");
        let desc = db.shape().ks(alpha);
        let compactor = desc.compactor().expect("compactor survives open");
        let keys = [Bytes::from_static(b"key")];
        let mut iter = keys.iter();
        let _ = compactor(&mut iter);
        let filter = desc.relocation_filter().expect("filter survives open");
        let _ = filter(b"key", b"value");
        assert_eq!(compactions.load(Ordering::Relaxed), expected);
        assert_eq!(filters.load(Ordering::Relaxed), expected);
    };
    let db = open(&fixture, build(&[("alpha", 1), ("beta", 1)]));
    check(&db, 1);
    close(db);
    let db = open(&fixture, build(&[("beta", 2), ("alpha", 2)]));
    check(&db, 2);
    close(db);
    let db = open(&fixture, build(&[("beta", 3), ("alpha", 3), ("gamma", 3)]));
    check(&db, 3);
    close(db);
}

fn put(keyspace: u8, key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(keyspace),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 16].into(),
    }
}

fn read_remote(db: &mut RemoteDatabase, keyspace: u8, key: u32) -> Option<u8> {
    db.get(KeySpace(keyspace), &key.to_be_bytes())
        .expect("get")
        .map(|value| value[0])
}

#[test]
fn client_crash_and_reopen_with_appended_table_keeps_confirmed_write() {
    let initial = shape(&[("alpha", fixed(), 1)]);
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("schema-client-crash").expect("temp dir"),
        2,
        128,
        initial.clone(),
        2,
        |config| {
            config.durable_cut = DurableCutConfig {
                lag_ms: 3_600_000,
                ..DurableCutConfig::default()
            };
        },
        |_| {},
    );
    let db = RemoteDatabase::open_local_live_fixture(
        &authority_path(&fixture),
        &initial,
        fixture.config.clone(),
    )
    .expect("open the initial database");
    db.write_batch(fixture.operation(0, 1), vec![put(0, 1, 1)])
        .expect("write the flushed prefix");
    db.core.flush_durable().expect("flush the prefix");
    let tail = db
        .write_batch(fixture.operation(0, 2), vec![put(0, 3, 3)])
        .expect("write the confirmed tail");
    assert_eq!(tail.sequence, 1);
    db.core.test_hooks.lock().skip_shutdown_checkpoint = true;
    db.shutdown()
        .expect("crash without a coordinator checkpoint");
    drop(db);

    let extended = shape(&[("alpha", fixed(), 1), ("gamma", fixed(), 1)]);
    let mut db = RemoteDatabase::open_local_live_fixture(
        &authority_path(&fixture),
        &extended,
        fixture.config.clone(),
    )
    .expect("reopen with the appended table");
    assert_eq!(read_remote(&mut db, 0, 1), Some(1));
    assert_eq!(read_remote(&mut db, 0, 2), None);
    assert_eq!(
        read_remote(&mut db, 0, 3),
        Some(3),
        "a confirmed batch above the aborted version must survive the appended table reopen"
    );
    db.write_batch(fixture.operation(0, 4), vec![put(1, 7, 9)])
        .expect("write the appended table");
    assert_eq!(read_remote(&mut db, 1, 7), Some(9));
    db.shutdown().expect("close");
}

#[test]
fn owner_shape_crash_between_two_streams_converges_without_new_incarnation() {
    let initial = shape(&[("alpha", fixed(), 1)]);
    let fixture = fixture(initial.clone());
    let path = authority_path(&fixture);
    let first = RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
        .expect("open");
    let database = first.database_id();
    first
        .write_batch(fixture.operation(0, 1), vec![put(0, 1, 11)])
        .expect("write");
    first.shutdown().expect("close first generation");
    drop(first);
    let second = RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
        .expect("second open");
    second.shutdown().expect("close second generation");
    drop(second);

    let node = fixture.hosts[0]
        .database(&database)
        .expect("owner route after two generations");
    assert!(
        node.stream_count_for_test() >= 2,
        "the owner holds a sealed stream and the new stream"
    );
    let incarnation = node.status().expect("status").incarnation;
    node.fail_next_shape_adopt_after_for_test(1);
    let extended = shape(&[("alpha", fixed(), 1), ("gamma", fixed(), 1)]);
    let crashed = RemoteDatabase::open_local_live_fixture(&path, &extended, fixture.config.clone());
    node.clear_shape_adopt_fail_for_test();
    assert!(
        crashed.is_err(),
        "the first owner stops between two streams"
    );

    let mut reopened =
        RemoteDatabase::open_local_live_fixture(&path, &extended, fixture.config.clone())
            .expect("reopen converges the two streams");
    assert_eq!(read_remote(&mut reopened, 0, 1), Some(11));
    reopened
        .write_batch(fixture.operation(0, 2), vec![put(1, 2, 22)])
        .expect("write the appended table");
    assert_eq!(read_remote(&mut reopened, 1, 2), Some(22));
    let node = fixture.hosts[0]
        .database(&database)
        .expect("owner route after convergence");
    assert_eq!(
        node.status().expect("status").incarnation,
        incarnation,
        "shape adoption keeps the owner incarnation"
    );
    reopened.shutdown().expect("close");
}

#[test]
fn owner_restart_after_mixed_stream_adoption_converges() {
    let initial = shape(&[("alpha", fixed(), 1)]);
    let mut fixture = fixture(initial.clone());
    let path = authority_path(&fixture);
    let database = fixture.config.storage.database;
    let first = RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
        .expect("open first generation");
    first
        .write_batch(fixture.operation(0, 1), vec![put(0, 1, 11)])
        .expect("write the old table");
    first.shutdown().expect("close first generation");
    drop(first);
    let second = RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
        .expect("second generation");
    second.shutdown().expect("close second generation");
    drop(second);

    let node = fixture.hosts[0]
        .database(&database)
        .expect("owner route after two generations");
    node.fail_next_shape_adopt_after_for_test(1);
    let extended = shape(&[("alpha", fixed(), 1), ("gamma", fixed(), 1)]);
    let crashed = RemoteDatabase::open_local_live_fixture(&path, &extended, fixture.config.clone());
    node.clear_shape_adopt_fail_for_test();
    drop(node);
    assert!(
        crashed.is_err(),
        "the first owner stops between its two streams"
    );
    fixture.stop_owners();
    fixture
        .restart_owners()
        .expect("restart owners with mixed stream registrations");

    let mut reopened =
        RemoteDatabase::open_local_live_fixture(&path, &extended, fixture.config.clone())
            .expect("restarted owners converge with the appended table");
    assert_eq!(read_remote(&mut reopened, 0, 1), Some(11));
    reopened
        .write_batch(fixture.operation(1, 2), vec![put(1, 2, 22)])
        .expect("write the appended table");
    assert_eq!(read_remote(&mut reopened, 1, 2), Some(22));
    reopened.shutdown().expect("close");
}

#[test]
fn failed_shape_adopt_manifest_install_retries() {
    let initial = shape(&[("alpha", fixed(), 1)]);
    let old_yaml = initial.to_yaml().expect("initial shape yaml");
    let fixture = fixture(initial.clone());
    let path = authority_path(&fixture);
    let database = fixture.config.storage.database;
    let db = open(&fixture, initial);
    write(&db, db.ks("alpha"), 1, 11);
    close(db);
    let node = fixture.hosts[0]
        .database(&database)
        .expect("owner route before adoption");
    let owner_manifest = fixture.owner_database_root(0).join("tcp-node-inventory-v1");
    let before = std::fs::read(&owner_manifest).expect("read owner manifest");
    node.fail_next_shape_adopt_install_for_test();
    let extended = shape(&[("alpha", fixed(), 1), ("gamma", fixed(), 1)]);
    let error = RemoteDatabase::open_local_live_fixture(&path, &extended, fixture.config.clone())
        .err()
        .expect("the injected owner manifest install failure stops open");
    assert!(
        error
            .to_string()
            .contains("injected owner manifest install failure"),
        "{error}"
    );
    assert_eq!(
        node.status()
            .expect("status after failed install")
            .shape_yaml,
        old_yaml
    );
    assert_eq!(
        std::fs::read(&owner_manifest).expect("read owner manifest after failure"),
        before,
        "a failed install leaves the old owner manifest on disk"
    );

    let mut reopened =
        RemoteDatabase::open_local_live_fixture(&path, &extended, fixture.config.clone())
            .expect("retry installs the extended manifest");
    assert_eq!(read_remote(&mut reopened, 0, 1), Some(11));
    reopened
        .write_batch(fixture.operation(1, 2), vec![put(1, 2, 22)])
        .expect("write the appended table after retry");
    assert_eq!(read_remote(&mut reopened, 1, 2), Some(22));
    reopened.shutdown().expect("close");
}

#[test]
fn legacy_synchronous_authority_refuses_before_shape_extension_persists() {
    let initial = shape(&[("alpha", fixed(), 1)]);
    let fixture = fixture(initial.clone());
    let db = open(&fixture, initial);
    write(&db, db.ks("alpha"), 1, 11);
    close(db);

    let root = authority_path(&fixture);
    let mut manifest: serde_yaml::Value =
        crate::distributed::storage::read_metadata(&root.join(MANIFEST)).unwrap();
    let targets = manifest
        .get_mut("owner_control")
        .and_then(serde_yaml::Value::as_mapping_mut)
        .and_then(|control| control.get_mut("live_targets"))
        .and_then(serde_yaml::Value::as_mapping_mut)
        .expect("owner control live targets");
    let (_, target) = targets.iter_mut().next().expect("one live target");
    target
        .as_mapping_mut()
        .expect("live target mapping")
        .insert("durability_tier".into(), "synchronous".into());
    crate::distributed::storage::install_metadata(
        &root,
        MANIFEST,
        &crate::distributed::storage::encode_metadata(&manifest).unwrap(),
    )
    .unwrap();
    let before = std::fs::read(root.join(MANIFEST)).unwrap();
    let extended = shape(&[("alpha", fixed(), 1), ("gamma", fixed(), 1)]);
    let error = Db::open_remote_local_fixture(&root, extended, fixture.config.clone())
        .err()
        .expect("legacy synchronous authority must be refused");
    assert!(
        format!("{error:?}")
            .contains("durability_tier=synchronous; the synchronous tier was removed"),
        "{error:?}"
    );
    assert_eq!(std::fs::read(root.join(MANIFEST)).unwrap(), before);
}

#[test]
fn reopen_recovers_after_a_control_region_crash() {
    let initial = shape(&[("alpha", fixed(), 1)]);
    let fixture = fixture(initial.clone());
    let db = open(&fixture, initial);
    write(&db, db.ks("alpha"), 1, 11);
    close(db);

    let extended = shape(&[("alpha", fixed(), 1), ("gamma", fixed(), 1)]);
    let crashed = RemoteDatabase::open_inner_local_fixture(
        &authority_path(&fixture),
        &extended,
        fixture.config.clone(),
        Some(OpenInterruption::DuringReplay),
    );
    assert!(
        crashed.is_err(),
        "open must stop after the table and region open"
    );
    let db = open(&fixture, extended);
    let alpha = db.try_ks("alpha").expect("alpha");
    let gamma = db.try_ks("gamma").expect("gamma");
    assert_eq!(read(&db, alpha, 1), Some(vec![11; 32]));
    write(&db, gamma, 3, 33);
    assert_eq!(read(&db, gamma, 3), Some(vec![33; 32]));
    close(db);
}
