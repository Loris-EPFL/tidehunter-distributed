//! The caller outcome deadline against the live frame deadline.
//!
//! A live frame owns its I/O until `live_nvme.io_timeout_ms`; when that expires
//! the owner worker fail-stops the database and every unresolved slot gets an
//! `Unknown` outcome. Until then the frame is alive, so a completion that lands
//! after the configured `timeout` but inside the frame deadline is a success.
//!
//! The test elapses real time on purpose: the property under test is a
//! deadline, so no hook can stand in for the clock. The wait is bounded and
//! ends once the configured deadline has passed, long before any liveness
//! guard.

use super::core::WriteCore;
use crate::distributed::codec::Mutation;
use crate::distributed::remote_db::RemoteDatabase;
use crate::distributed::remote_db::pipeline_tests::Fixture;
use crate::distributed::types::BatchVersion;
use crate::key_shape::{KeyShape, KeySpace, KeyType};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

/// Liveness guard for hook handshakes and results; never a latency bound.
const WAIT: Duration = Duration::from_secs(30);
/// The configured outcome timeout of this test, short enough to pass in a
/// test and long enough that the fixture's mTLS open does not race it.
const CONFIGURED: Duration = Duration::from_secs(1);
/// The live frame deadline, far above the configured outcome timeout so that a
/// loaded host cannot spend the caller's remaining budget before the held
/// completion is released.
const FRAME_TIMEOUT_MS: u64 = 20_000;

fn shape() -> KeyShape {
    KeyShape::new_single(4, 1, KeyType::uniform(1))
}

fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

fn version(core: &WriteCore, sequence: u64) -> BatchVersion {
    BatchVersion {
        epoch: core.epoch,
        sequence,
    }
}

fn value(db: &mut RemoteDatabase, key: u32) -> Option<Vec<u8>> {
    db.get(KeySpace(0), &key.to_be_bytes())
        .unwrap()
        .map(|value| value.to_vec())
}

#[test]
fn a_frame_slower_than_the_configured_timeout_resolves_before_the_frame_deadline() {
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.timeout = CONFIGURED;
        config.live_nvme.io_timeout_ms = FRAME_TIMEOUT_MS;
    });
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    assert_eq!(
        core.outcome_timeout,
        Duration::from_millis(FRAME_TIMEOUT_MS) * 2 + Duration::from_secs(1),
        "the caller deadline covers two live frame timeouts plus the margin"
    );
    let operation = fixture.operation(0, 1);
    let (entered, entering) = mpsc::sync_channel(1);
    let (resume, resumed) = mpsc::sync_channel(1);
    core.test_hooks.lock().before_publish = Some((entered, resumed));
    let (sender, receiver) = mpsc::sync_channel(1);
    let caller = {
        let core = Arc::clone(&core);
        thread::spawn(move || {
            let result = core.write(operation, vec![put(1, 1)], None);
            drop(core);
            let _ = sender.send(result);
        })
    };
    // The frame is written and its publication is held: the caller is parked
    // in its outcome wait. Hold past the configured timeout, well inside the
    // frame deadline, then let the completion through.
    entering.recv_timeout(WAIT).expect("publication held");
    let held = Instant::now();
    while held.elapsed() < CONFIGURED + Duration::from_millis(200) {
        thread::sleep(Duration::from_millis(10));
    }
    resume.send(()).expect("release the held publication");
    let resolved = receiver
        .recv_timeout(WAIT)
        .expect("the caller result arrives")
        .expect("a frame inside its transport deadline resolves the caller");
    assert_eq!(
        resolved,
        version(&core, 0),
        "the late completion carries the caller's version"
    );
    core.ensure_healthy()
        .expect("a slow frame is not a fail-stop");
    assert_eq!(
        value(&mut db, 1),
        Some(vec![1; 32]),
        "the caller reads its own acknowledged write"
    );
    caller.join().expect("the caller thread joins");
    drop(core);
    db.shutdown().expect("the fixture shuts down");
}
