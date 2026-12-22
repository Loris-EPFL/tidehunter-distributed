use super::super::pipeline_tests::Fixture;
use super::{AuthorityStep, set_step_hook};
use crate::db::DbError;
use crate::distributed::remote_db::{MANIFEST, OpenInterruption, RemoteDatabase};
use crate::distributed::sui::Db;
use crate::key_shape::{KeyIndexing, KeyShape, KeyShapeBuilder, KeySpaceConfig, KeyType};
use std::io::ErrorKind;
use std::sync::Arc;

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

fn write(db: &Db, ks: crate::key_shape::KeySpace, key: u32, value: u8) {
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
    let crash_step = step;
    set_step_hook(Some(Arc::new(move |current| {
        if current == crash_step {
            Err(std::io::Error::other(format!(
                "injected crash at {crash_step:?}"
            )))
        } else {
            Ok(())
        }
    })));
    let crashed = Db::open_remote_local_fixture(
        &authority_path(&fixture),
        extended.clone(),
        fixture.config.clone(),
    );
    set_step_hook(None);
    assert!(crashed.is_err(), "open must fail at {step:?}");
    let manifest_path = authority_path(&fixture).join(MANIFEST);
    let manifest = std::fs::read_to_string(&manifest_path).expect("read manifest");
    assert!(
        manifest.contains("gamma"),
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
