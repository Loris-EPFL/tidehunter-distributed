use super::super::pipeline_tests::Fixture;
use super::super::tests::fail_stop_without_checkpoint;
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
use std::sync::mpsc;
use std::time::{Duration, Instant};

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
fn destroy_retained_keyspace_drops_data_and_redeclare_gets_new_id() {
    let initial = shape(&[("alpha", fixed(), 1), ("beta", fixed(), 1)]);
    let fixture = fixture(initial.clone());
    let path = authority_path(&fixture);
    let db = RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
        .expect("open initial database");
    db.write_batch(fixture.operation(0, 1), vec![put(0, 1, 11)])
        .expect("write alpha");
    db.write_batch(fixture.operation(1, 2), vec![put(1, 2, 22)])
        .expect("write beta");
    db.shutdown().expect("close initial database");
    drop(db);

    let retained = shape(&[("alpha", fixed(), 1)]);
    let mut db = RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
        .expect("open with beta retained");
    assert_eq!(db.exposed_keyspaces().len(), 1);
    let declared = db
        .destroy_key_space("alpha")
        .expect_err("alpha is declared");
    assert_eq!(declared.kind(), ErrorKind::InvalidInput);
    assert!(
        db.destroy_key_space("missing").is_err(),
        "an unknown name is refused"
    );
    db.destroy_key_space("beta").expect("destroy retained beta");
    db.destroy_key_space("beta").expect("destroy is idempotent");
    assert_eq!(read_remote(&mut db, 0, 1), Some(11));
    assert_eq!(db.exposed_keyspaces().len(), 1);
    db.shutdown().expect("close after destroy");
    drop(db);

    let mut reopened =
        RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
            .expect("reopen after destroy");
    assert_eq!(read_remote(&mut reopened, 0, 1), Some(11));
    reopened.shutdown().expect("close reopened");
    drop(reopened);

    let mut redeclared =
        RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
            .expect("redeclare beta");
    let beta = redeclared.exposed_keyspaces()["beta"];
    assert_eq!(
        beta.as_usize(),
        2,
        "redeclared beta gets a fresh id after the tombstone"
    );
    assert_eq!(
        redeclared
            .get(beta, &2u32.to_be_bytes())
            .expect("read fresh beta"),
        None,
        "the new beta never sees the old beta rows"
    );
    redeclared
        .write_batch(fixture.operation(0, 3), vec![put(2, 3, 33)])
        .expect("write fresh beta");
    assert_eq!(read_remote(&mut redeclared, 2, 3), Some(33));
    redeclared.shutdown().expect("close redeclared");
    drop(redeclared);

    let second_tombstone =
        RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
            .expect("open with two beta generations");
    second_tombstone
        .destroy_key_space("beta")
        .expect("destroy the fresh beta generation");
    second_tombstone
        .shutdown()
        .expect("close after second destroy");
    drop(second_tombstone);

    let mut third =
        RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
            .expect("redeclare beta after two tombstones");
    let beta = third.exposed_keyspaces()["beta"];
    assert_eq!(
        beta.as_usize(),
        3,
        "the third beta gets id 3 after two tombstones"
    );
    assert_eq!(
        third
            .get(beta, &3u32.to_be_bytes())
            .expect("read third beta"),
        None,
        "all destroyed generations of the name are cleared"
    );
    third.shutdown().expect("close third beta");
}

#[test]
fn destroy_recovers_from_a_crash_at_every_step() {
    let initial = shape(&[("alpha", fixed(), 1), ("beta", fixed(), 1)]);
    let retained = shape(&[("alpha", fixed(), 1)]);
    let steps = [
        AuthorityStep::DestroyAfterManifest,
        AuthorityStep::DestroyBeforeOwner(0),
        AuthorityStep::DestroyAfterOwner(0),
        AuthorityStep::DestroyBeforeOwner(1),
        AuthorityStep::DestroyAfterOwner(1),
        AuthorityStep::DestroyAfterReady,
        AuthorityStep::DestroyAfterClear,
    ];
    for step in steps {
        let fixture = fixture(initial.clone());
        let path = authority_path(&fixture);
        let db = RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
            .expect("open the initial database");
        db.write_batch(fixture.operation(0, 1), vec![put(0, 1, 11)])
            .expect("write alpha");
        db.write_batch(fixture.operation(1, 2), vec![put(1, 2, 22)])
            .expect("write beta");
        db.shutdown().expect("close the initial database");
        drop(db);

        let db = RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
            .expect("open with beta retained");
        crash_at(step);
        let error = db
            .destroy_key_space("beta")
            .expect_err("the injected crash stops destroy");
        set_step_hook(None);
        assert!(
            error.to_string().contains("injected crash"),
            "the destroy crash is reported at {step:?}: {error}"
        );
        fail_stop_without_checkpoint(db);

        let mut reopened =
            RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
                .expect("reopen after the destroy crash");
        assert_eq!(
            read_remote(&mut reopened, 0, 1),
            Some(11),
            "the retained table survives a destroy crash at {step:?}"
        );
        assert_eq!(reopened.exposed_keyspaces().len(), 1, "{step:?}");
        reopened.shutdown().expect("close the reopened database");
        drop(reopened);

        let mut again =
            RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
                .expect("reopen a second time after the destroy crash");
        assert_eq!(read_remote(&mut again, 0, 1), Some(11), "{step:?}");
        again.shutdown().expect("close the second reopen");
    }
}

/// A session that reconnects or probes while the owners adopt the tombstone
/// checks an owner that still shows the table live; the check must pass.
#[test]
fn destroy_keeps_status_checks_passing_until_the_owners_adopt_the_tombstone() {
    let initial = shape(&[("alpha", fixed(), 1), ("beta", fixed(), 1)]);
    let retained = shape(&[("alpha", fixed(), 1)]);
    let fixture = fixture(initial.clone());
    let path = authority_path(&fixture);
    RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
        .expect("open the initial database")
        .shutdown()
        .expect("close the initial database");
    let db = RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
        .expect("open with beta retained");
    let core = Arc::clone(&db.core);
    let (checked, status) = mpsc::sync_channel(1);
    set_step_hook(Some(Arc::new(move |step| {
        if step == AuthorityStep::DestroyBeforeOwner(0) {
            let result = core
                .control_owner(0, |client| client.status())
                .map(drop)
                .map_err(|error| error.to_string());
            checked.send(result).expect("the test holds the receiver");
        }
        Ok(())
    })));
    let destroyed = db.destroy_key_space("beta");
    set_step_hook(None);
    assert_eq!(
        status.try_recv().expect("the hook ran"),
        Ok(()),
        "a status check before the owner adopted the tombstone"
    );
    destroyed.expect("destroy retained beta");
    db.shutdown().expect("close after destroy");
}

/// A destroy that times out leaves the table as it was: a batch admitted
/// before the close and published during the wait keeps its rows.
#[test]
fn destroy_timeout_keeps_rows_published_during_the_wait() {
    let initial = shape(&[("alpha", fixed(), 1), ("beta", fixed(), 1)]);
    let retained = shape(&[("alpha", fixed(), 1)]);
    let mut fixture = fixture(initial.clone());
    fixture.config.timeout = Duration::from_secs(5);
    let path = authority_path(&fixture);
    RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
        .expect("open the initial database")
        .shutdown()
        .expect("close the initial database");
    let mut db = RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
        .expect("open with beta retained");
    let core = Arc::clone(&db.core);
    // Parks one batch at its owner worker's publication hand-off.
    let park = |operation, mutations| {
        let (entered_tx, entered_rx) = mpsc::sync_channel(1);
        let (resume_tx, resume_rx) = mpsc::sync_channel(1);
        core.test_hooks.lock().before_publish = Some((entered_tx, resume_rx));
        let writer_core = Arc::clone(&core);
        let writer = std::thread::spawn(move || writer_core.write(operation, mutations, None));
        entered_rx
            .recv_timeout(Duration::from_secs(120))
            .expect("the batch parks before publication");
        (resume_tx, writer)
    };
    let (resume_mixed, mixed) = park(fixture.operation(0, 1), vec![put(0, 3, 13), put(1, 3, 23)]);
    let (resume_barrier, barrier) = park(fixture.operation(1, 2), vec![put(0, 4, 14)]);
    let destroyed = std::thread::scope(|scope| {
        let destroy = scope.spawn(|| db.destroy_key_space("beta"));
        let deadline = Instant::now() + Duration::from_secs(120);
        while db.core.shape_gate.read().is_none() {
            assert!(
                Instant::now() < deadline,
                "destroy must close beta before it waits for publication"
            );
            std::thread::yield_now();
        }
        resume_mixed.send(()).expect("resume the mixed write");
        mixed
            .join()
            .expect("writer thread")
            .expect("the mixed write publishes during the wait");
        destroy.join().expect("destroy thread")
    });
    resume_barrier.send(()).expect("resume the barrier write");
    barrier
        .join()
        .expect("writer thread")
        .expect("the barrier write publishes");
    assert!(
        destroyed.is_err(),
        "destroy times out while a batch admitted before the close is unpublished"
    );
    db.ensure_healthy().expect("the database stays healthy");
    assert_eq!(read_remote(&mut db, 1, 3), Some(23));
    assert_eq!(read_remote(&mut db, 0, 3), Some(13));
    db.write_batch(fixture.operation(0, 5), vec![put(1, 5, 25)])
        .expect("the table accepts writes again");
    assert_eq!(read_remote(&mut db, 1, 5), Some(25));
    db.shutdown().expect("close");
}

#[test]
fn destroy_waits_for_a_pre_tombstone_write() {
    let initial = shape(&[("alpha", fixed(), 1), ("beta", fixed(), 1)]);
    let retained = shape(&[("alpha", fixed(), 1)]);
    let fixture = fixture(initial.clone());
    let path = authority_path(&fixture);
    let first = RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
        .expect("open initial");
    first
        .write_batch(fixture.operation(0, 1), vec![put(0, 1, 11)])
        .expect("write alpha");
    first
        .write_batch(fixture.operation(1, 2), vec![put(1, 2, 22)])
        .expect("write beta");
    first.shutdown().expect("close initial");
    drop(first);

    let mut db = RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
        .expect("open retained");
    let core = Arc::clone(&db.core);
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = mpsc::sync_channel(1);
    core.test_hooks.lock().before_publish = Some((entered_tx, resume_rx));
    let operation = fixture.operation(0, 3);
    let retry_core = Arc::clone(&core);
    let (retry_tx, retry_rx) = mpsc::sync_channel(1);
    let (write_tx, write_rx) = mpsc::sync_channel(1);
    let writer = std::thread::spawn(move || {
        let result = core.write(operation, vec![put(0, 3, 13), put(1, 3, 23)], None);
        let _ = write_tx.send(result);
    });
    entered_rx
        .recv_timeout(Duration::from_secs(120))
        .expect("the mixed write parks before publication");
    let (write_result, destroy_result) = std::thread::scope(|scope| {
        let destroy = scope.spawn(|| db.destroy_key_space("beta"));
        let deadline = Instant::now() + Duration::from_secs(120);
        while db.core.shape_gate.read().is_none() {
            assert!(
                Instant::now() < deadline,
                "destroy must close beta before it waits for publication"
            );
            std::thread::yield_now();
        }
        scope.spawn(move || {
            let mutations = vec![put(0, 3, 13), put(1, 3, 23)];
            let _ = retry_tx.send(retry_core.write(operation, mutations, None));
        });
        // A refused retry returns at once; an accepted one cannot return while
        // its original is parked.
        let early = retry_rx.recv_timeout(Duration::from_secs(2));
        resume_tx.send(()).expect("resume the parked write");
        assert!(
            matches!(early, Err(mpsc::RecvTimeoutError::Timeout)),
            "a retry of an admitted batch waits for its original: {early:?}"
        );
        let write_result = write_rx
            .recv_timeout(Duration::from_secs(120))
            .expect("the parked write resolves");
        let destroy_result = destroy.join().expect("destroy thread");
        (write_result, destroy_result)
    });
    writer.join().expect("writer thread");
    assert!(
        write_result.is_ok(),
        "the pre-tombstone write publishes: {write_result:?}"
    );
    let retry_result = retry_rx
        .recv_timeout(Duration::from_secs(120))
        .expect("the retry resolves");
    assert_eq!(
        retry_result.as_ref().ok(),
        write_result.as_ref().ok(),
        "the retry resolves with its original: {retry_result:?}"
    );
    assert!(
        destroy_result.is_ok(),
        "destroy waits for the write and succeeds: {destroy_result:?}"
    );
    assert_eq!(
        read_remote(&mut db, 0, 3),
        Some(13),
        "the mixed batch's live alpha member publishes"
    );
    assert_eq!(
        db.exposed_keyspaces().len(),
        1,
        "beta stays destroyed after the mixed write"
    );
    db.ensure_healthy().expect("the database stays healthy");
    db.shutdown().expect("close");
    drop(db);

    let mut reopened =
        RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
            .expect("reopen after the racing write");
    assert_eq!(read_remote(&mut reopened, 0, 3), Some(13));
    assert_eq!(reopened.exposed_keyspaces().len(), 1);
    reopened.shutdown().expect("close reopened");
}

#[test]
fn held_checkpoint_sees_no_destroyed_rows_and_keeps_its_pinned_alpha_value() {
    let initial = shape(&[("alpha", fixed(), 1), ("beta", fixed(), 1)]);
    let retained = shape(&[("alpha", fixed(), 1)]);
    let fixture = fixture(initial.clone());
    let db = open(&fixture, initial);
    write(&db, db.ks("alpha"), 1, 11);
    write(&db, db.ks("beta"), 2, 22);
    close(db);

    let db = open(&fixture, retained.clone());
    let alpha = db.ks("alpha");
    let checkpoint_alpha = db.checkpoint();
    let checkpoint_beta = db.checkpoint();
    write(&db, alpha, 1, 99);
    db.destroy_key_space("beta").expect("destroy beta");
    assert_eq!(read(&db, alpha, 1), Some(vec![99; 32]));
    let destroyed_rows: Vec<_> = checkpoint_beta.iterator(KeySpace(1)).collect();
    assert!(
        destroyed_rows.is_empty(),
        "a held checkpoint sees a destroyed table empty like native: {destroyed_rows:?}"
    );
    let mut pinned = checkpoint_alpha.iterator(alpha);
    let (key, value) = pinned
        .next()
        .expect("the pinned checkpoint still has alpha")
        .expect("read the pinned alpha row");
    assert_eq!(key.as_ref(), 1u32.to_be_bytes(), "pinned alpha key");
    assert_eq!(
        value.as_ref(),
        [11u8; 32],
        "the pinned checkpoint keeps the value from before the overwrite"
    );
    drop(pinned);
    close(db);

    let db = open(&fixture, retained);
    assert_eq!(read(&db, db.ks("alpha"), 1), Some(vec![99; 32]));
    close(db);
}

#[test]
fn archive_restore_with_rows_of_a_destroyed_table_keeps_retained_reads() {
    let initial = shape(&[("alpha", fixed(), 1), ("beta", fixed(), 1)]);
    let retained = shape(&[("alpha", fixed(), 1)]);
    let fixture = fixture(initial.clone());
    let path = authority_path(&fixture);
    let first = RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
        .expect("open generation 1");
    first
        .write_batch(fixture.operation(0, 1), vec![put(0, 1, 11), put(1, 2, 22)])
        .expect("write generation 1");
    first.shutdown().expect("close generation 1");
    drop(first);

    let mut second =
        RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
            .expect("open generation 2");
    assert_eq!(read_remote(&mut second, 0, 1), Some(11));
    second.destroy_key_space("beta").expect("destroy beta");
    second.shutdown().expect("close generation 2");
    drop(second);

    let mut third =
        RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
            .expect("open generation 3 with the old generation archived");
    assert!(
        third.live_nvmeof_stats().is_some(),
        "the fixture uses the live archive routes"
    );
    assert_eq!(
        read_remote(&mut third, 0, 1),
        Some(11),
        "alpha reads from the archived generation that also holds destroyed beta rows"
    );
    third
        .write_batch(fixture.operation(0, 3), vec![put(0, 3, 13)])
        .expect("write generation 3 alpha");
    assert_eq!(read_remote(&mut third, 0, 3), Some(13));
    third.shutdown().expect("close generation 3");
    drop(third);

    let mut fourth =
        RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
            .expect("open generation 4 after archive restore");
    assert_eq!(read_remote(&mut fourth, 0, 1), Some(11));
    assert_eq!(read_remote(&mut fourth, 0, 3), Some(13));
    assert_eq!(fourth.exposed_keyspaces().len(), 1);
    fourth.shutdown().expect("close generation 4");
}

#[test]
fn destroy_recovers_after_between_streams_adoption_failure() {
    let initial = shape(&[("alpha", fixed(), 1), ("beta", fixed(), 1)]);
    let retained = shape(&[("alpha", fixed(), 1)]);
    let mut fixture = fixture(initial.clone());
    let path = authority_path(&fixture);
    let database = fixture.config.storage.database;
    let first = RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
        .expect("open first generation");
    first
        .write_batch(fixture.operation(0, 1), vec![put(0, 1, 11)])
        .expect("write alpha");
    first
        .write_batch(fixture.operation(1, 2), vec![put(1, 2, 22)])
        .expect("write beta");
    first.shutdown().expect("close first generation");
    drop(first);

    let second = RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
        .expect("open second generation");
    let node = fixture.hosts[0]
        .database(&database)
        .expect("owner route after two generations");
    assert!(
        node.stream_count_for_test() >= 2,
        "the owner holds a sealed stream and the new stream"
    );
    node.fail_next_shape_adopt_after_for_test(1);
    let error = second
        .destroy_key_space("beta")
        .expect_err("the injected failure stops owner adoption between streams");
    node.clear_shape_adopt_fail_for_test();
    drop(node);
    assert!(
        error.to_string().contains("injected"),
        "the adopted stream failure is reported: {error}"
    );
    assert!(
        second.destroy_key_space("beta").is_err(),
        "a failed destroy stops the database until reopen converges"
    );
    fail_stop_without_checkpoint(second);
    fixture.stop_owners();
    fixture
        .restart_owners()
        .expect("restart owners with mixed destroy registrations");

    let mut reopened =
        RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
            .expect("reopen converges the mixed destroy registrations");
    assert_eq!(read_remote(&mut reopened, 0, 1), Some(11));
    reopened
        .write_batch(fixture.operation(0, 3), vec![put(0, 3, 33)])
        .expect("write the retained table after convergence");
    assert_eq!(read_remote(&mut reopened, 0, 3), Some(33));
    reopened.shutdown().expect("close the reopened database");
    drop(reopened);

    let mut again =
        RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
            .expect("reopen a second time after convergence");
    assert_eq!(read_remote(&mut again, 0, 1), Some(11));
    assert_eq!(read_remote(&mut again, 0, 3), Some(33));
    again.shutdown().expect("close the second reopen");
}

#[cfg(feature = "test_methods")]
fn tree_bytes(path: &std::path::Path) -> u64 {
    let mut total: u64 = 0;
    let mut stack = vec![path.to_path_buf()];
    while let Some(path) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&path) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if let Ok(meta) = entry.metadata() {
                total = total.saturating_add(meta.len());
            }
        }
    }
    total
}

#[test]
#[cfg(feature = "test_methods")]
fn destroy_mixed_unsynced_tail_is_not_replayed_and_relocation_reclaims_it() {
    let initial = shape(&[("alpha", fixed(), 1), ("beta", fixed(), 1)]);
    let retained = shape(&[("alpha", fixed(), 1)]);
    let mut fixture = Fixture::new_with_root(
        tempdir::TempDir::new("schema-mixed-tail").expect("temp dir"),
        2,
        128,
        initial.clone(),
        2,
        |config| {
            config.durable_cut = DurableCutConfig {
                lag_ms: 3_600_000,
                ..DurableCutConfig::default()
            };
            config.index.relocation_max_reclaim_pct = 100;
        },
        |_| {},
    );
    let path = authority_path(&fixture);
    let first = RemoteDatabase::open_local_live_fixture(&path, &initial, fixture.config.clone())
        .expect("open the initial database");
    first.shutdown().expect("close the initial database");
    drop(first);

    let mut db = RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
        .expect("open the retained database");
    db.write_batch(fixture.operation(0, 1), vec![put(0, 1, 11), put(1, 1, 21)])
        .expect("write mixed owner 0 tail");
    db.write_batch(fixture.operation(1, 2), vec![put(0, 2, 12), put(1, 2, 22)])
        .expect("write mixed owner 1 tail");
    for seed in 3..=402u64 {
        db.write_batch(
            fixture.operation((seed % 2) as u32, seed),
            vec![put(1, seed as u32, 99)],
        )
        .expect("write the dead beta tail");
    }
    assert_eq!(read_remote(&mut db, 0, 1), Some(11));
    assert_eq!(read_remote(&mut db, 1, 1), Some(21));
    db.destroy_key_space("beta").expect("destroy beta");
    assert_eq!(db.exposed_keyspaces().len(), 1);
    fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    fixture
        .restart_owners()
        .expect("restart owners with the mixed unsynced tail");

    let db = Db::open_remote_local_fixture(&path, retained.clone(), fixture.config.clone())
        .expect("open Sui after the destroy restart");
    assert_eq!(db.try_ks("beta"), None, "destroyed beta is not exposed");
    let alpha = db.ks("alpha");
    assert_eq!(read(&db, alpha, 1), Some(vec![11; 16]));
    assert_eq!(read(&db, alpha, 2), Some(vec![12; 16]));
    db.flush()
        .expect("flush the recovered tail before relocation");
    write(&db, alpha, 3, 13);
    let before: u64 = (0..2)
        .map(|owner| tree_bytes(fixture.owner_database_root(owner)))
        .sum();
    db.start_relocation_for_test(std::time::Instant::now() + std::time::Duration::from_secs(120))
        .expect("relocation pass");
    let after: u64 = (0..2)
        .map(|owner| tree_bytes(fixture.owner_database_root(owner)))
        .sum();
    assert!(
        after < before,
        "relocation reclaims destroyed beta bytes: before={before}, after={after}"
    );
    assert_eq!(read(&db, alpha, 1), Some(vec![11; 16]));
    assert_eq!(read(&db, alpha, 2), Some(vec![12; 16]));
    assert_eq!(read(&db, alpha, 3), Some(vec![13; 32]));
    close(db);

    let mut reopened =
        RemoteDatabase::open_local_live_fixture(&path, &retained, fixture.config.clone())
            .expect("reopen after relocation");
    assert_eq!(read_remote(&mut reopened, 0, 1), Some(11));
    assert_eq!(read_remote(&mut reopened, 0, 2), Some(12));
    assert_eq!(read_remote(&mut reopened, 0, 3), Some(13));
    reopened.shutdown().expect("close after relocation");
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
