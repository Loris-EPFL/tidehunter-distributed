//! Shutdown must drain an accepted asynchronous control reply before the
//! session closes; without the drain the seal exchange fails behind the
//! outstanding request and the owner sees a peer close with accepted work.

use super::pipeline_tests::Fixture;
use crate::distributed::codec::{CompleteBatch, Mutation};
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::distributed::types::{BatchId, BatchVersion};
use crate::distributed::write_timeline::WriteTimeline;
use crate::key_shape::{KeySpace, KeyType};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn partition_batch(fixture: &Fixture, sequence: u64) -> CompleteBatch {
    let config = fixture.config.partition_config(1, 0);
    let id = (sequence * 1024..sequence * 1024 + 1024)
        .map(|number| {
            let mut operation = [0u8; 16];
            operation[..8].copy_from_slice(&number.to_be_bytes());
            BatchId {
                database: fixture.config.storage.database,
                operation,
            }
        })
        .find(|id| config.inventory.partition_for(*id).unwrap() == 0)
        .unwrap();
    CompleteBatch::new(
        &fixture.shape,
        id,
        BatchVersion { epoch: 1, sequence },
        vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: 1u32.to_be_bytes().to_vec().into(),
            value: vec![sequence as u8; 32].into(),
        }],
        config.batch_limits,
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
            config.max_admitted_batches = 16;
            config.max_pending_batches = 16;
            config.max_pending_bytes = 4 * 1024 * 1024;
            config.owner_append_occupancy = 1;
            config.read_cache_bytes = 0;
            config.read_memory_allowance_bytes = 64 * 1024 * 1024;
            config.read_lanes = Some(1);
            config.max_pending_reads = 4;
            config.max_pending_read_bytes = 128 * 1024;
            config.live_nvme.leased_write_window = Some(1);
            config.live_nvme.leased_flush_min_frame_bytes = 0;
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
    let operation = fixture.operation(0, 0);
    database
        .write_batch(
            operation,
            vec![Mutation::Put {
                keyspace: KeySpace(0),
                key: 0u32.to_be_bytes().to_vec().into(),
                value: vec![0; 32].into(),
            }],
        )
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
