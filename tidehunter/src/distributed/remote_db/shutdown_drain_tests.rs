//! Shutdown and the end of the write workers.
//!
//! Shutdown must drain an accepted asynchronous control reply before the
//! session closes; without the drain the seal exchange fails behind the
//! outstanding request and the owner sees a peer close with accepted work.
//!
//! A close that returns `Ok` has sealed its owners, and a write worker that
//! panics fail-stops the database.

use super::RemoteDatabase;
use super::pipeline_tests::Fixture;
use super::write_core::write::owner_pin::on_owner;
use crate::distributed::codec::{CompleteBatch, Mutation};
use crate::distributed::hybrid::{SnapshotConfig, spawn_snapshot_thread};
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::TcpError;
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::distributed::types::{BatchId, BatchVersion};
use crate::distributed::write_timeline::WriteTimeline;
use crate::key_shape::{KeySpace, KeyType};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn put(database: &RemoteDatabase, key: u32) -> Result<(), LocalDbError> {
    on_owner(0, || {
        database.write_batch(vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: key.to_be_bytes().to_vec().into(),
            value: vec![0; 32].into(),
        }])
    })
    .map(|_| ())
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + PROGRESS_CAP;
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Closes `database` and runs `during` after the close stopped the publisher
/// and the reads, and before it closes the writers and seals.
fn close_around(database: &RemoteDatabase, during: impl FnOnce()) -> Result<(), LocalDbError> {
    let (entered, paused) = mpsc::sync_channel(1);
    let (resume, resumed) = mpsc::sync_channel(1);
    database.core.test_hooks.lock().writer_close_pause = Some((entered, resumed));
    std::thread::scope(|scope| {
        let close = scope.spawn(|| database.shutdown());
        paused
            .recv_timeout(PROGRESS_CAP)
            .expect("the close reaches the writer close");
        during();
        resume.send(()).unwrap();
        close.join().expect("the close thread panicked")
    })
}

/// The pass of the snapshot thread fails when the close stopped the publisher
/// under it. That is no failure of the database: the close still seals.
#[test]
fn a_snapshot_pass_broken_by_the_close_does_not_stop_the_seals() {
    let fixture = shutdown_fixture();
    let database = Arc::new(fixture.open());
    put(&database, 0).unwrap();
    close_around(&database, || {
        // The real thread, due at its first check. It returns at the failed
        // pass.
        let config = SnapshotConfig {
            written_bytes: u64::MAX,
            interval: Duration::ZERO,
            poll: Duration::from_millis(1),
            polls_per_check: 1,
        };
        spawn_snapshot_thread(Arc::downgrade(&database), config)
            .unwrap()
            .join()
            .unwrap();
    })
    .expect("the close is clean");
    assert_eq!(
        fixture.nodes[0].status().unwrap().active_epoch,
        None,
        "the owner is sealed"
    );
    database.shutdown().expect("no failure was recorded");
}

/// A failure that arrives after the close drained its writes skips the seals,
/// so the close must report it.
#[test]
fn a_close_that_skips_the_seals_returns_the_failure() {
    let fixture = shutdown_fixture();
    let database = fixture.open();
    put(&database, 0).unwrap();
    let error = close_around(&database, || {
        database.poison(&LocalDbError::new("injected late failure"));
    })
    .expect_err("the close skipped the seals");
    assert!(error.message().contains("injected late failure"), "{error}");
    assert!(
        fixture.nodes[0].status().unwrap().active_epoch.is_some(),
        "a failed database does not seal"
    );
}

/// A panic of a write worker answers the waiting writer with its cause and
/// fail-stops the database, well before the outcome deadline.
#[test]
fn a_write_worker_panic_answers_the_waiting_write_and_stops_the_database() {
    let fixture = shutdown_fixture();
    let database = fixture.open();
    put(&database, 0).unwrap();
    let worker = &database.core.clients[0];
    let (entered, in_worker) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let (control, write) = std::thread::scope(|scope| {
        let control = scope.spawn(|| {
            worker.control(move |_| -> Result<(), TcpError> {
                let _ = entered.send(());
                let _ = released.recv();
                panic!("injected write worker panic")
            })
        });
        in_worker.recv_timeout(PROGRESS_CAP).unwrap();
        let write = scope.spawn(|| put(&database, 1));
        wait_for("the write is admitted", || {
            database.core.admission.unfinished_of(0) != 0
        });
        release.send(()).unwrap();
        (control.join().unwrap(), write.join().unwrap())
    });
    control.expect_err("the control lost its worker");
    let error = write.expect_err("no worker sends this write");
    assert!(
        error.message().contains("owner worker thread panicked"),
        "{error}"
    );
    database.core.ensure_healthy().expect_err("fail-stopped");
    database.shutdown().expect_err("the close reports it");
}

fn partition_batch(fixture: &Fixture, sequence: u64) -> CompleteBatch {
    let id = BatchId::of_version(
        fixture.config.storage.database,
        BatchVersion { epoch: 1, sequence },
    );
    CompleteBatch::new(
        &fixture.shape,
        id.database,
        BatchVersion { epoch: 1, sequence },
        vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: 1u32.to_be_bytes().to_vec().into(),
            value: vec![sequence as u8; 32].into(),
        }],
        fixture.config.storage.batch_limits,
    )
    .unwrap()
}

fn shutdown_fixture() -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new("shutdown-drain").unwrap(),
        1,
        4096,
        crate::key_shape::KeyShape::new_single(4, 1, KeyType::uniform(1)),
        8,
        |config| {
            config.storage.batch_limits.max_operations = 8;
            config.storage.batch_limits.max_encoded_bytes = 8192;
            config.storage.group_limits.max_encoded_bytes = 16376;
            config.storage.fragment_bytes = 16384;
            config.storage.wal_file_bytes = 32768;
            config.storage.max_reference_metadata_bytes = 64 * 1024 * 1024;
            config.timeout = Duration::from_secs(5);
            config.max_pending_batches = 16;
            config.max_pending_bytes = 4 * 1024 * 1024;
            config.owner_append_occupancy = 1;
            config.read_cache_bytes = 0;
            config.read_memory_allowance_bytes = 64 * 1024 * 1024;
            config.max_pending_reads = 4;
            config.max_pending_read_bytes = 128 * 1024;
            config.live_nvme.leased_write_window = Some(1);
            config.live_nvme.max_inflight_requests = 4;
            config.live_nvme.max_inflight_bytes = 128 * 1024;
            config.live_nvme.connect_timeout_ms = 1000;
            config.live_nvme.io_timeout_ms = 1000;
        },
        |_| {},
    )
}

/// An accepted adoption is unharvested at shutdown start: the drain must wait
/// for its reply before the seal exchange and session close.
#[test]
fn shutdown_drains_an_accepted_adoption_reply_before_sealing() {
    let fixture = shutdown_fixture();
    let database = fixture.open();
    database.core.clients[0]
        .client
        .lock()
        .leased_test_coalesce_every_frame();
    on_owner(0, || {
        database.write_batch(vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: 0u32.to_be_bytes().to_vec().into(),
            value: vec![0; 32].into(),
        }])
    })
    .unwrap();
    let client = database.core.clients[0].client.clone();
    let metrics = database.core.live_metrics.as_ref().unwrap().clone();
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        if metrics.snapshot().counts.adoption_async_exchanges >= 1
            && !client.lock().leased_adoption_pending()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "initial adoption did not settle: exchanges={} pending={}",
            metrics.snapshot().counts.adoption_async_exchanges,
            client.lock().leased_adoption_pending()
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let (entered, entered_rx) = std::sync::mpsc::channel::<u8>();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let pause: Arc<dyn Fn(u8) + Send + Sync> = Arc::new(move |kind: u8| {
        let _ = entered.send(kind);
        if let Ok(release) = release_rx.lock() {
            let _ = release.recv();
        }
    });
    fixture.nodes[0].set_adopt_pause_for_test(Some(pause));
    {
        let mut locked = client.lock();
        locked
            .submit_and_drain_leased_group(
                1,
                vec![partition_batch(&fixture, 1)],
                &WriteTimeline::default(),
                2,
            )
            .expect("the second frame writes");
        locked.submit_leased_adoption(true).unwrap();
        locked.progress_session().unwrap();
        // Keep the request accepted on the owner but remove the extent state
        // the close path would harvest, so only the shutdown drain can answer
        // it.
        locked.leased_test_forget_extent_for_drain();
    }
    assert_eq!(
        entered_rx.recv_timeout(PROGRESS_CAP).unwrap(),
        34,
        "the owner accepted the adoption request"
    );
    let result = std::thread::scope(|scope| {
        let shutdown = scope.spawn(|| database.core.shutdown());
        release.send(()).expect("the paused owner reply releases");
        shutdown.join().expect("the shutdown thread panicked")
    });
    result.expect("shutdown drains the accepted reply and seals");
    assert!(
        !client.lock().checkpoint_control_pending(),
        "the accepted asynchronous control reply was drained before session close"
    );
    assert!(
        fixture.nodes[0].status().is_ok(),
        "the owner stays healthy after the drained session close"
    );
    fixture.nodes[0].set_adopt_pause_for_test(None);
}
