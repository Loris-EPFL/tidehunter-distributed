//! W1 end to end: a leased write stream survives one owner's data-queue break
//! through the owner worker, across two fixture owners (design 11.2).
//!
//! Every wait follows an observable event (a caller reply, the worker's failure
//! flag) under a bounded cap; nothing here is a sleep or a latency premise.

use std::sync::atomic::Ordering;

use super::super::leased_tests::worker;
use super::write::owner_pin::on_owner;
use crate::distributed::codec::CompleteBatch;

use crate::distributed::storage::DurableBatch;
use crate::distributed::tcp::leased_tests::{Fixture, owner_read};
use crate::distributed::test_bounds::PROGRESS_CAP;

/// Read the record `receipt` acknowledged for `batch` back through the owner.
fn assert_reads_back(fixture: &Fixture, batch: &CompleteBatch, receipt: &DurableBatch) {
    let reference = batch
        .record_reference(receipt.appended().address(), 0)
        .expect("record reference");
    assert_eq!(
        owner_read(fixture, &reference),
        batch.mutations(),
        "batch {} does not read back after the break",
        batch.version().sequence
    );
}

/// Write 100 batches across two owners, break the second owner's data queue
/// mid-stream, and require every caller reply to arrive with a receipt that
/// reads back in order.
#[test]
fn write_survives_one_owner_connection_break() {
    {
        let fixtures = [
            Fixture::single_partition(64 * 1024),
            Fixture::single_partition(64 * 1024),
        ];
        let mut workers = Vec::with_capacity(fixtures.len());
        for fixture in &fixtures {
            // The production worker client enables the write resume; the local
            // fixture has no DMA reaper, so its detached queue drains inline.
            let mut client = fixture.writer();
            // A resume episode is bounded by two I/O deadlines, and the leased
            // fixture sets one second, so a loaded machine can spend the whole
            // budget on the episode's session setups. This test measures the
            // resume, not its latency, so the I/O deadline is the suite's hang
            // guard; every assertion below still holds.
            let mut live = client
                .leased_test_live_config()
                .expect("the writer is live")
                .clone();
            live.io_timeout_ms = PROGRESS_CAP.as_millis() as u64;
            live.connect_timeout_ms = PROGRESS_CAP.as_millis() as u64;
            client
                .configure_live_nvme(
                    &live,
                    crate::distributed::remote_db::RemoteDatabaseConfig::MAX_OWNER_APPEND_OCCUPANCY,
                )
                .expect("the writer accepts the resume budget");
            client.leased_test_resume(true);
            workers.push(worker(fixture, client));
        }
        let mut acknowledged = 0usize;
        for sequence in 0..100u64 {
            // Break the second owner's queue before the 51st acknowledgement:
            // its next submission loses its controller and the worker resumes.
            if sequence == 50 {
                workers[1]
                    .0
                    .client
                    .lock()
                    .leased_test_fail_submit(libc::ENODEV);
            }
            let owner = (sequence % 2) as usize;
            let batch = fixtures[owner].batch(sequence);
            let reply = workers[owner]
                .0
                .enqueue(1, vec![batch.clone()])
                .expect("the worker admits the batch");
            let receipts = reply
                .recv_timeout(PROGRESS_CAP)
                .expect("the caller reply arrives")
                .expect("the batch is durable");
            assert_eq!(receipts.len(), 1, "one batch, one receipt");
            assert_eq!(
                receipts[0].appended().version(),
                batch.version(),
                "the receipt names its own batch, in order"
            );
            assert_reads_back(&fixtures[owner], &batch, &receipts[0]);
            acknowledged += 1;
        }
        assert_eq!(acknowledged, 100, "every acknowledged batch has a receipt");
        let counts = fixtures[1].metrics.snapshot().counts;
        assert_eq!(counts.resume_attempts, 1, "the second owner resumes once");
        assert_eq!(counts.resume_refused, 0, "no resume was refused");
        for (owner, (worker, failure)) in workers.into_iter().enumerate() {
            let _ = worker;
            assert!(
                !failure.load(Ordering::Acquire),
                "owner {owner} fail-stopped"
            );
        }
    }
}

fn put(key: u32, value: u8) -> crate::distributed::codec::Mutation {
    use crate::key_shape::KeySpace;
    crate::distributed::codec::Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

fn value(db: &mut super::super::RemoteDatabase, key: u32) -> Option<Vec<u8>> {
    use crate::key_shape::KeySpace;
    db.get(KeySpace(0), &key.to_be_bytes())
        .expect("the reopened database serves reads")
        .map(|value| value.to_vec())
}

/// The packed layout never resumes a data break: writes the lost queue
/// admitted may still land and erase a later frame of their page. The database
/// fail-stops with an error that asks for a reopen, and the reopen serves every
/// confirmed write.
#[test]
fn a_packed_data_break_fail_stops_and_keeps_the_confirmed_writes() {
    use super::super::pipeline_tests::Fixture;
    use crate::key_shape::{KeyShape, KeyType};

    let fixture = Fixture::new_with_config(
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            config.storage.fragment_bytes = 64 * 1024;
            config.storage.wal_file_bytes = 128 * 1024;
        },
    );
    let db = fixture.open();
    on_owner(1, || db.write_batch(vec![put(1, 1)])).expect("the first write is confirmed");
    db.core.clients[1]
        .client
        .lock()
        .leased_test_fail_write(-libc::ENODEV);
    on_owner(1, || db.write_batch(vec![put(2, 2)]))
        .expect_err("a lost completion is never confirmed");
    assert!(db.core.ensure_healthy().is_err(), "the database fail-stops");
    let first = db
        .core
        .first_failure
        .get()
        .expect("the fail-stop records its first cause");
    assert!(
        first.contains("owner 1") && first.contains("reopen required"),
        "the cause names the owner and the reopen: {first}"
    );
    assert!(
        db.core.clients[1]
            .client
            .lock()
            .leased_test_rewrites()
            .is_empty(),
        "a packed data break rewrites nothing"
    );
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 1), Some(vec![1; 32]));
    on_owner(1, || reopened.write_batch(vec![put(3, 3)]))
        .expect("the reopened database accepts a new write");
    assert_eq!(value(&mut reopened, 3), Some(vec![3; 32]));
}

/// A coordinator lease that lapses between two steps of one resume is a
/// fail-stop: the step that runs next observes the lapse, no resend is
/// submitted after the lapse, the write whose completion reported the break is
/// never acknowledged, no later write is admitted, and the reopened database
/// serves the acknowledged prefix as a whole per batch.
///
/// The step seam lapses the same stamp the production renewer would repair, and
/// `lapse_for_test` keeps it lapsed, so the assertion never races the renewer
/// thread or depends on a clock. The retained state is controlled: the batch
/// that breaks is submitted and retained, and no durable-cut nudge adopts it
/// behind the worker's back, so it is still owed a resend when the resume runs
/// and the per-frame lease check is the only thing that can stop that rewrite.
#[test]
fn lease_lapse_between_resume_steps_fail_stops_and_recovers_a_prefix() {
    use super::super::pipeline_tests::Fixture;
    use crate::key_shape::{KeyShape, KeyType};
    // The default fixture geometry is one 4 KiB frame per extent, so every write
    // rolls over and the resume would probe a preleased extent. A 64 KiB extent
    // keeps the break on one open extent. A durable-cut lag longer than the test
    // keeps the coordinator from nudging the owner, so the owed frame keeps its
    // place above the owner's frontier.
    let fixture = Fixture::new_with_config(
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            // The block layout resumes the data break the lapse interrupts.
            config.frame_packing = Some(crate::distributed::remote_db::FramePacking::Off);
            config.storage.fragment_bytes = 64 * 1024;
            config.storage.wal_file_bytes = 128 * 1024;
            config.durable_cut.lag_ms = 3_600_000;
            config.durable_cut.lag_bytes = Some(1 << 40);
        },
    );
    let mut db = fixture.open();
    // One acknowledged batch on the lapsed owner: the reopen has a prefix to
    // compare against, and the worker has an open extent the resume can probe.
    on_owner(1, || db.write_batch(vec![put(1, 1), put(2, 2)]))
        .expect("the first write is acknowledged before the lapse");
    // The lapse lands after the probe of the first attempt. The next write's
    // completion reports a lost controller: its frame is submitted and retained,
    // so the resume owes it a resend and the rewrite step is where the lapsed
    // lease must stop it.
    let validity = db.lease.validity(1);
    {
        let mut client = db.core.clients[1].client.lock();
        client.leased_test_lapse_lease_after_step(3, validity);
        client.leased_test_fail_write(-libc::ENODEV);
    }
    let error = on_owner(1, || db.write_batch(vec![put(3, 3), put(4, 4)]))
        .expect_err("a lost completion is never acknowledged");
    assert!(
        error.uncertain_version.is_some(),
        "the unacknowledged batch is reported as uncertain: {error}"
    );
    // The lapse stops the first attempt at the step that rechecks the lease, and
    // the episode's retry stops at its probe. The first attempt's exact boundary
    // is the rewrite step when the retained frame is still owed and the
    // declaration step when the owner's syncer already adopted it; both are
    // inside the episode, and no resend is ever submitted after the lapse.
    let client = db.core.clients[1].client.lock();
    assert_eq!(
        client.leased_test_lapse_at(),
        Some((0, 3)),
        "the lapse lands after the probe of the first attempt"
    );
    let attempts = client.leased_test_attempt_steps().to_vec();
    assert_eq!(
        attempts.len(),
        2,
        "the episode retried once, saw attempts {attempts:?}"
    );
    assert_eq!(
        attempts[1], 2,
        "the retry stops at its probe, saw attempts {attempts:?}"
    );
    assert!(
        (3..=4).contains(&attempts[0]),
        "the first attempt stops at the data or declaration step, saw {attempts:?}"
    );
    assert!(
        client.leased_test_rewrites().is_empty(),
        "no resend is submitted after the lapse"
    );
    assert!(
        !client.leased_test_resume_targets().is_empty(),
        "the resume probed an extent before the lapse"
    );
    drop(client);
    // The database fail-stops: no write is admitted and no read is served.
    assert!(
        db.core.ensure_healthy().is_err(),
        "the database fail-stops on the lapse"
    );
    assert!(
        db.get(crate::key_shape::KeySpace(0), &5u32.to_be_bytes())
            .is_err(),
        "a failed database serves no read"
    );
    assert!(
        on_owner(1, || db.write_batch(vec![put(7, 7)])).is_err(),
        "a write after the lapse is refused"
    );
    let first = db
        .core
        .first_failure
        .get()
        .expect("the fail-stop records its first cause");
    assert!(
        first.contains("stage=live_resume"),
        "the cause names the resume: {first}"
    );
    assert!(
        first.contains("original break:"),
        "the cause names the original transient break: {first}"
    );
    assert!(
        first.contains("coordinator lease lapsed on owner partition 1"),
        "the cause names the lapse: {first}"
    );
    drop(db);
    // The reopen replays the durable image: the acknowledged batch is served,
    // the refused batch is absent, and the batch whose completion was lost is
    // resolved as a whole (its keys appear together or not at all) because its
    // frame may have reached the owner without an acknowledgement.
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 1), Some(vec![1; 32]));
    assert_eq!(value(&mut reopened, 2), Some(vec![2; 32]));
    assert_eq!(
        value(&mut reopened, 3).is_some(),
        value(&mut reopened, 4).is_some(),
        "an unacknowledged batch is served as a whole or not at all"
    );
    assert_eq!(value(&mut reopened, 7), None, "the refused batch is absent");
    on_owner(1, || reopened.write_batch(vec![put(6, 6)]))
        .expect("the reopened database accepts a new write");
    assert_eq!(value(&mut reopened, 6), Some(vec![6; 32]));
}

/// A forced owner-storage stall during a leased write load heals. The stall is
/// a test-only pause on the owner's live-extent control (the adoption reader
/// path) before its handler; the resume's inline session probe and its
/// renewal-extended budget keep it inside the absolute ceiling, with no
/// fail-stop and identical read-back. A real lease lapse in the same setup
/// still fail-stops. C1b's gate-held answer is covered separately by the
/// storage `adopted_prefix_probe_answers_above_a_held_round_gate` test.
#[test]
fn an_owner_storage_stall_heals_unless_the_lease_really_lapses() {
    use super::super::pipeline_tests::Fixture;
    use crate::distributed::test_bounds::PROGRESS_CAP;
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    fn configuration(config: &mut crate::distributed::remote_db::RemoteDatabaseConfig) {
        config.storage.fragment_bytes = 64 * 1024;
        config.storage.wal_file_bytes = 128 * 1024;
        config.durable_cut.lag_ms = 3_600_000;
        config.durable_cut.lag_bytes = Some(1 << 40);
        // The lease copy frozen at break detection is at most 2.5 s (3 s grant
        // minus the 500 ms margin). The stall outlives it, so only a step that
        // re-reads the renewing stamp can pass. The 3 s grant leaves the
        // renewer 2 s of scheduling headroom at its 600 ms cadence.
        config.coordinator_lease_ms = 3_000;
        // The test hook parks the owner's live-extent control (the adoption
        // reader); this budget is the stall the client observes on the exchange
        // that breaks.
        config.timeout = Duration::from_secs(4);
    }
    fn shape() -> crate::key_shape::KeyShape {
        crate::key_shape::KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1))
    }

    /// Three acknowledged writes establish the open extent and the load.
    fn warm(db: &mut super::super::RemoteDatabase) {
        for sequence in 0..3u64 {
            on_owner(1, || db.write_batch(vec![put(sequence as u32, 1)]))
                .expect("a warm write is acknowledged");
            assert_eq!(
                value(db, sequence as u32).as_deref(),
                Some([1u8; 32].as_slice()),
                "warm batch {sequence} reads back"
            );
        }
    }

    /// Waits until the warm writes' adoption and prelease are harvested. The
    /// stall parks the first live-extent control it sees, and a prelease waits
    /// for its reply with a lifecycle budget: the test needs that control to
    /// be the stalled write's adoption.
    fn await_quiet_controls(db: &super::super::RemoteDatabase) {
        let deadline = Instant::now() + PROGRESS_CAP;
        loop {
            {
                let client = db.core.clients[1].client.lock();
                if !client.leased_adoption_pending() && client.leased_test_ahead_state().1 {
                    return;
                }
            }
            assert!(
                Instant::now() < deadline,
                "the warm controls never settled"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    // The owner's stall is its live-extent control worker, the path that reads
    // the extent for adoption, paused before the handler. Every such control
    // (lease, prelease, adoption) parks until the test closes the release
    // channel; the write's exchange then times out at its own budget.
    fn install_adoption_stall(
        fixture: &Fixture,
    ) -> (mpsc::Receiver<u8>, std::sync::mpsc::Sender<()>) {
        let (entered, entered_rx) = mpsc::sync_channel(8);
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = std::sync::Arc::new(std::sync::Mutex::new(release_rx));
        let pause: std::sync::Arc<dyn Fn(u8) + Send + Sync> =
            std::sync::Arc::new(move |kind: u8| {
                let _ = entered.try_send(kind);
                if let Ok(release) = release_rx.lock() {
                    let _ = release.recv();
                }
            });
        fixture.nodes[1].set_adopt_pause_for_test(Some(pause));
        (entered_rx, release_tx)
    }

    // Case 1: the stall outlives the frozen lease copy; the inline probe starts
    // the resume and the renewing lease admits its retry.
    {
        let fixture = Fixture::new_with_config(128, shape(), 2, configuration);
        assert_eq!(
            fixture.config.endpoints[1].partition, 1,
            "endpoint 1 serves partition 1"
        );
        assert_eq!(
            fixture.nodes[1].config_for_test().partition.partition,
            1,
            "node 1 owns partition 1"
        );
        let mut db = fixture.open();
        db.core.clients[1]
            .client
            .lock()
            .leased_test_coalesce_every_frame();
        warm(&mut db);
        await_quiet_controls(&db);
        let (owner_entered, owner_release) = install_adoption_stall(&fixture);
        let attempts_before = db
            .live_nvmeof_stats()
            .map_or(0, |stats| stats.counts.resume_attempts);
        let (stalled_kind, retry_started, written) = std::thread::scope(|scope| {
            let writer = scope.spawn(|| on_owner(1, || db.write_batch(vec![put(50, 7)])));
            // The session probe is answered inline, so the first attempt
            // reaches its adoption step, whose live-extent control parks in
            // the stalled handler. Its exchange budget is the copy frozen at
            // the break; the retry starts only after it is spent.
            let deadline = Instant::now() + PROGRESS_CAP;
            let mut stalled_kind = None;
            let mut retry_started = false;
            loop {
                if let Ok(kind) = owner_entered.try_recv() {
                    stalled_kind.get_or_insert(kind);
                }
                let attempts = db
                    .live_nvmeof_stats()
                    .map_or(0, |stats| stats.counts.resume_attempts);
                if attempts >= attempts_before + 2 {
                    retry_started = true;
                    break;
                }
                if Instant::now() >= deadline {
                    break;
                }
                thread::sleep(Duration::from_millis(2));
            }
            drop(owner_release);
            let written = writer.join();
            (stalled_kind, retry_started, written)
        });
        assert_eq!(
            stalled_kind,
            Some(34),
            "the parked control is the frame's AdoptLiveExtent"
        );
        assert!(
            retry_started,
            "the resume retry starts once the frozen copy would have been spent"
        );
        written
            .expect("the writer joins")
            .expect("the stalled write heals without a fail-stop");
        fixture.nodes[1].set_adopt_pause_for_test(None);
        let attempts = db.core.clients[1]
            .client
            .lock()
            .leased_test_attempt_steps()
            .to_vec();
        assert_eq!(
            attempts,
            [2, 7],
            "the first attempt stops at its adoption step; the renewal admits the retry"
        );
        assert!(
            db.core.ensure_healthy().is_ok(),
            "a healed stall never fail-stops the database"
        );
        assert!(db.core.first_failure.get().is_none());
        assert_eq!(
            value(&mut db, 50).as_deref(),
            Some([7u8; 32].as_slice()),
            "the stalled write reads back after the resume"
        );
    }

    // Case 2: a real lapse in the same setup is a fail-stop. The lapse is
    // taken before submission, so the submission gate refuses the frame and
    // no acknowledgement exists to compare with the adopt control. That
    // control runs after the native ack path (worker.rs:
    // `progress_leased_flights` -> `release_leased_replies` ->
    // `submit_leased_adoption`), so an acked write whose adopt control parks
    // later is not a lapse violation; the ack contract is the gate plus the
    // renewer's observed expiry, not the timing of that control.
    {
        let fixture = Fixture::new_with_config(128, shape(), 2, configuration);
        assert_eq!(
            fixture.config.endpoints[1].partition, 1,
            "endpoint 1 serves partition 1"
        );
        assert_eq!(
            fixture.nodes[1].config_for_test().partition.partition,
            1,
            "node 1 owns partition 1"
        );
        let mut db = fixture.open();
        warm(&mut db);
        let validity = db.lease.validity(1);
        validity.lapse_for_test();
        on_owner(1, || db.write_batch(vec![put(60, 9)]))
            .expect_err("a lapsed lease never acknowledges a write");
        assert!(
            db.core.ensure_healthy().is_err(),
            "a real lapse in the same setup still fail-stops"
        );
        let first = db
            .core
            .first_failure
            .get()
            .expect("the fail-stop records its first cause");
        assert!(
            first.contains("coordinator lease lapsed on owner partition 1"),
            "the cause names the real lapse: {first}"
        );
    }
}
