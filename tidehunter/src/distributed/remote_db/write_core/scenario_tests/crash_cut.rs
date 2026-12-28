//! What the allocation window promises across a crash. These scenarios live in
//! their own module so `scenario_tests.rs` stays under the file-length cap;
//! helpers are the parent's.

use super::*;
use crate::distributed::remote_db::tests::crash_on_fail_stop;

/// The allocated-but-unpublished crash cut, end to end through the real caller,
/// owner worker and leased writer.
///
/// `v1` publishes key 2 = 21; a store at the next cut drains the stream, so the
/// replay start sits at `v1`'s end. The next batch (key 2 = 22, key 3 = 33) is
/// then allocated — its member frame is written at the owner and its reservation
/// is recorded — and publication is paused, exactly the state a snapshot can
/// observe: allocated, not applied. Three assertions follow from that state, and
/// the first two are the ones RustReview's re-review asked for:
///
/// 1. the start a store would record is the unpublished frame's start (the
///    extent queue head), never below the drained tail, and at or below the
///    member positions the index names after publication. Negative control: if
///    the reservation published only the tail, `fronts()` would be the *end* of
///    the unpublished frame, above its members, and the last assertion fails;
/// 2. the batch is not in the index at all: at the table's publication watermark,
///    key 2 still resolves to `v1` and the new key 3 has no position. A *value*
///    read is not used while parked — owner 0's worker is the paused one, so it
///    would wait on it — and a typed read error would be a **failure**, because it
///    would mean a position exists whose bytes cannot be read. The counter-control
///    is the release below: once published, both keys read back as the new values,
///    so "not exposed" is distinguishable from "exposed and unreadable";
/// 3. after the crash cut (no shutdown checkpoint) the published values are
///    intact and both published batches are replayed, exactly once each, because
///    no checkpoint ran. Version B extends across a contiguous surviving prefix,
///    so a durable batch is replayed rather than hidden; "never exposed" below
///    durability (the cut-prefix discard) is S5/S6's and covered by
///    `durable_cut_tests`.
///
/// The typed "value evicted during read" error belongs to a different state: an
/// acknowledged, published position whose bytes are gone (native-tier page-cache
/// loss, replay stopping at the first bad frame). This test must never see it.
#[test]
fn an_allocated_but_unpublished_batch_stays_in_the_recorded_replay_window() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let partition = 0;
    let owner = *core
        .partition_indexes
        .get(&partition)
        .expect("the owner set serves partition 0");
    assert_eq!(
        on_owner(partition, || db.write_batch(vec![put(1, 11), put(2, 21)])).unwrap(),
        version(&core, 0)
    );
    core.clients[owner]
        .control_handle()
        .drain_to(version(&core, 1))
        .unwrap();
    // Parallel publication crosses the published floor on tracker passes after
    // the acknowledgement: settle so the drained batch is crossed before the
    // paused write below freezes the frontier.
    core.wait_settled().unwrap();
    let stored = replay_start(&core, owner, partition);
    assert!(
        stored > 0,
        "a drained stream starts replay at its tail, not at zero",
    );

    // Allocate the next batch and stop it inside publication: the reservation is
    // recorded when `submit_leased_group` returns, publication runs later.
    let (hook, entered, resume) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    let late = spawn_write(&core, partition, vec![put(2, 22), put(3, 33)]);
    entered.recv_timeout(WAIT).unwrap();
    assert_eq!(core.published_next(), 1, "nothing may publish while paused");
    // The recorded start is the head of the extent queue: the start of the
    // unpublished frame. That frame need not touch the drained tail (the leased
    // writer starts it at its own offset), so the start can lie above `stored`.
    // It must never fall below `stored`, and the member positions read below
    // bound it from above.
    let paused_start = replay_start(&core, owner, partition);
    assert!(
        paused_start >= stored,
        "a store taken now must not replay below the drained tail: {paused_start} < {stored}"
    );
    // The index must not mention the batch: key 2 still resolves to `v1` and key 3
    // has no position at all. The probe goes to the table at its publication
    // watermark (`current()`, advanced together with the applied front) rather
    // than a value read, so the check does not depend on owner 0's worker, which is
    // parked inside `before_publish` (a value fetch might need it; not relied on
    // either way). `last_processed()` is
    // the wrong cut here: it is `min(durable, applied, latch)` and can sit below an
    // already-published batch, which would read an older version or none.
    let paused_cut = core.table.current();
    // `get` is exclusive at its cut, so `current()` must be the *next* unpublished
    // version for `v1` to be visible; pin that so an off-by-one fails here and not
    // as a confusing missing position below.
    assert_eq!(
        paused_cut,
        version(&core, 1),
        "current() must be the next unpublished version",
    );
    let overwritten = core
        .table
        .get(KeySpace(0), &2u32.to_be_bytes(), paused_cut)
        .unwrap()
        .expect("the published batch keeps its position");
    assert_eq!(
        overwritten.batch(),
        version(&core, 0),
        "an unpublished batch must not replace the older position",
    );
    assert!(
        core.table
            .get(KeySpace(0), &3u32.to_be_bytes(), paused_cut)
            .unwrap()
            .is_none(),
        "an unpublished new key must have no position",
    );

    resume.send(()).unwrap();
    assert_eq!(late.recv_timeout(WAIT).unwrap().unwrap(), version(&core, 1));
    // Counter-control: publication makes the same two reads answer the new values.
    assert_eq!(value(&mut db, 2), Some(vec![22; 32]));
    assert_eq!(value(&mut db, 3), Some(vec![33; 32]));
    // Native visibility lets the write return before the publication watermark advances.
    core.wait_settled().unwrap();
    // The replay start recorded while the batch was unpublished lies at or
    // below the member frames the index now names: a store taken then would
    // have replayed them. (Negative control: the end of the frame, which is
    // where a front lost to an early drain would sit, is above both members.)
    for key in [2u32, 3] {
        let position = core
            .table
            .get(KeySpace(0), &key.to_be_bytes(), core.table.current())
            .unwrap()
            .expect("the published batch names a position");
        assert!(
            paused_start <= position.offset(),
            "key {key}: replay start {paused_start} is above its frame at {}",
            position.offset()
        );
    }

    // Crash: the durable image is all that is left, no shutdown checkpoint.
    core.test_hooks.lock().skip_shutdown_checkpoint = true;
    drop(core);
    db.shutdown().unwrap();
    // The database lock is released only when the handle drops.
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 1), Some(vec![11; 32]));
    assert_eq!(value(&mut reopened, 2), Some(vec![22; 32]));
    assert_eq!(value(&mut reopened, 3), Some(vec![33; 32]));
    assert_eq!(
        reopened.recovery_stats().tail_batches,
        2,
        "no checkpoint ran, so both published batches are replayed from the owner WAL",
    );
    reopened.shutdown().unwrap();
}

/// The replay start the snapshot side reads for one owner stream: `fronts()`
/// carries every stream's `replay_from`, and a worker publishes its real
/// partition id, so the owner's entry is found by partition, never by dense slot
/// index.
fn replay_start(core: &WriteCore, owner: usize, partition: u32) -> u64 {
    core.clients[owner]
        .allocation_fronts()
        .into_iter()
        .find(|front| front.partition == partition)
        .expect("every served partition has a published front")
        .replay_from
}

/// A crash with one version unresolved and many more confirmed above it than
/// `max_pending_batches`: the held frame reached its owner's file, so reopen
/// recovers the whole prefix, the confirmed versions included.
#[test]
fn a_crash_above_a_held_owner_recovers_the_long_confirmed_suffix() {
    let fixture = hold_owner_fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    crash_on_fail_stop(&core);
    let _hold = core.clients[0]
        .client
        .lock()
        .leased_test_hold(HeldWrite::Frame(0));
    let held = spawn_write(&core, 0, vec![put(1000, 1)]);
    wait_for("the held owner frame is in flight", || {
        core.clients[0].client.lock().leased_test_slots_len() == 1
    });
    for index in 0..100u32 {
        on_owner(1 + index % 4, || {
            core.write(vec![put(2000 + index, 0x80)], None)
        })
        .unwrap();
    }
    core.begin_failure(&LocalDbError::new("test: coordinator crash"));
    core.finish_failure();
    assert!(held.recv_timeout(WAIT).unwrap().is_err());
    // The worker may already have taken the failed writer and its held
    // completion.
    {
        let mut client = core.clients[0].client.lock();
        if client.leased_test_held_completions() > 0 {
            client.leased_test_release_held();
        }
    }
    assert!(db.shutdown().is_err());
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 1000), Some(vec![1; 32]));
    for index in 0..100u32 {
        assert_eq!(value(&mut reopened, 2000 + index), Some(vec![0x80; 32]));
    }
    reopened.shutdown().unwrap();
}

/// A crash that loses the held frame: recovery stops at its version, keeps
/// every write below it and none above it, and a later write applies.
#[test]
fn a_crash_that_loses_the_held_frame_recovers_the_prefix_below_it() {
    let fixture = hold_owner_fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    crash_on_fail_stop(&core);
    for index in 0..3u32 {
        on_owner(1 + index, || core.write(vec![put(index, 1)], None)).unwrap();
    }
    // Owner 0's worker cannot take its queue while its client is locked, so
    // the frame is never written.
    let stalled = core.clients[0].client.lock();
    let lost = spawn_write(&core, 0, vec![put(1000, 1)]);
    wait_for("the lost version is allocated", || {
        core.next_sequence() == 4
    });
    for index in 0..20u32 {
        on_owner(1 + index % 4, || {
            core.write(vec![put(2000 + index, 1)], None)
        })
        .unwrap();
    }
    core.begin_failure(&LocalDbError::new("test: coordinator crash"));
    core.finish_failure();
    assert!(lost.recv_timeout(WAIT).unwrap().is_err());
    drop(stalled);
    assert!(db.shutdown().is_err());
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    for index in 0..3u32 {
        assert_eq!(value(&mut reopened, index), Some(vec![1; 32]));
    }
    assert_eq!(value(&mut reopened, 1000), None);
    for index in 0..20u32 {
        assert_eq!(value(&mut reopened, 2000 + index), None);
    }
    reopened.submit(vec![put(1000, 2)]).unwrap();
    reopened.drain().unwrap();
    assert_eq!(value(&mut reopened, 1000), Some(vec![2; 32]));
    reopened.shutdown().unwrap();
}
