use super::pipeline_tests::Fixture;
use super::write_core::write::owner_pin::on_owner;
use super::*;
use std::fs;

pub(super) fn checkpoint_put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

pub(super) fn recovery_metrics() -> Arc<Metrics> {
    Metrics::new_in_enabled(&prometheus::Registry::new(), false)
}

/// One WAL-based pass of a single-node database, which has no observed pass:
/// `DidWork` when the pass relocated a stripe. `metrics` are the database's,
/// and enabled.
#[cfg(feature = "test_methods")]
pub(super) fn native_relocation_pass(
    native: &crate::db::Db,
    metrics: &Metrics,
) -> crate::RelocationGate {
    let before = metrics.relocation_stripes.get();
    native.start_blocking_relocation_with_strategy(crate::RelocationStrategy::WalBased);
    if metrics.relocation_stripes.get() > before {
        crate::RelocationGate::DidWork
    } else {
        crate::RelocationGate::NoWork
    }
}

/// From here on a fail-stop of `core` stands for a crash of the coordinator:
/// its owner writers write nothing more and nothing is recorded.
pub(super) fn crash_on_fail_stop(core: &super::write_core::core::WriteCore) {
    core.forget_confirmed_for_test();
    for worker in &core.clients {
        worker.client.lock().leased_test_crash();
    }
}

pub(super) fn fail_stop_without_checkpoint(db: RemoteDatabase) {
    // A worker may durably adopt its captured root during drop. No explicit
    // checkpoint is requested here; recovery must accept either valid root.
    crash_on_fail_stop(&db.core);
    db.core
        .begin_failure(&LocalDbError::new("injected fail-stop before reopen"));
    drop(db);
}

pub(super) fn reopen_result(fixture: &Fixture) -> Result<RemoteDatabase, LocalDbError> {
    fixture.try_open_with(fixture.config.clone())
}

fn manifest(db: &RemoteDatabase) -> AuthorityManifest {
    db.core
        .with_publisher(|state| state.manifest.clone())
        .unwrap()
}

/// Config and named error of the off-Linux open tests. Those tests compile and
/// run only off Linux; on this Linux workstation they are checked by
/// `cargo check --tests --target x86_64-apple-darwin` and never executed.
#[cfg(not(target_os = "linux"))]
fn off_linux_open() -> (RemoteDatabaseConfig, KeyShape, String) {
    let config = super::pipeline_tests::coordinator_config(
        1,
        16,
        2,
        TlsFiles {
            transport: Default::default(),
            ca: std::path::PathBuf::new(),
            cert: std::path::PathBuf::new(),
            key: std::path::PathBuf::new(),
            server_name: String::new(),
        },
    );
    let shape = KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1));
    let expected = format!(
        "distributed route requires Linux (leased NVMe-oF): {}",
        std::env::consts::OS
    );
    (config, shape, expected)
}
