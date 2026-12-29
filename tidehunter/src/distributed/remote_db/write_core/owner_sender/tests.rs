use super::*;
use crate::distributed::remote_db::Reply;
use crate::distributed::codec::{BatchLimits, CompleteBatch, Mutation};
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::distributed::types::BatchVersion;
use crate::key_shape::{KeyShape, KeySpace, KeyType};
use minibytes::Bytes;
use std::thread;

fn batch() -> CompleteBatch {
    CompleteBatch::new(
        &KeyShape::new_single(8, 1, KeyType::uniform(1)),
        [1; 16],
        BatchVersion {
            epoch: 1,
            sequence: 1,
        },
        vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: Bytes::from_static(b"12345678"),
            value: Bytes::from_static(b"value"),
        }],
        BatchLimits {
            max_operations: 8,
            max_encoded_bytes: 4096,
        },
    )
    .unwrap()
}

/// A control that carries a reply: its receiver shows what became of it.
fn a_drain(reply: Reply<()>) -> Command {
    let below_every_batch = BatchVersion {
        epoch: 0,
        sequence: 0,
    };
    Command::DrainTo(below_every_batch, reply)
}

#[test]
fn full_control_wait_releases_order_and_recaptures_its_fence() {
    let queue = Arc::new(OwnerQueue::new(4));
    let (sender, receiver) = OwnerSender::channel(1, Arc::clone(&queue), Duration::from_secs(5));
    let sender = Arc::new(sender);
    sender.send(Command::QueueReady).unwrap();
    let (waiting, entered) = mpsc::sync_channel(1);
    *sender.waiting.lock() = Some(waiting);
    let (reply, pending) = mpsc::sync_channel(1);
    let sending = Arc::clone(&sender);
    let send = thread::spawn(move || sending.send(a_drain(reply)));
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    // Full admission has no effect and must not retain owner.order.
    assert!(matches!(pending.try_recv(), Err(mpsc::TryRecvError::Empty)));
    let (earlier, _) = queue.reserve(|| 1);
    assert_eq!(earlier, 1);
    assert!(matches!(
        receiver.recv().unwrap().command,
        Command::QueueReady
    ));
    send.join().unwrap().unwrap();
    let control = receiver.recv().unwrap();
    assert_eq!(control.before_owner_seq, 2);
    let (later, _) = queue.reserve(|| 2);
    assert_eq!(later, control.before_owner_seq);
    assert!(
        queue
            .take_ready_before(control.before_owner_seq, |_| true)
            .is_none()
    );
    queue.ready(earlier, 1, batch());
    assert_eq!(
        queue
            .take_ready_before(control.before_owner_seq, |_| true)
            .expect("the earlier ready entry drains before its fence")
            .0,
        1
    );
    assert_eq!(queue.head(), control.before_owner_seq);
    let Command::DrainTo(_, reply) = control.command else {
        panic!("expected the ordered drain control");
    };
    drop(reply);
    assert!(matches!(
        pending.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
}

#[test]
fn expired_full_control_has_no_effect_and_receiver_drop_wakes_waiters() {
    let queue = Arc::new(OwnerQueue::new(2));
    let (sender, receiver) = OwnerSender::channel(1, queue, Duration::from_secs(5));
    let sender = Arc::new(sender);
    sender.send(Command::QueueReady).unwrap();
    let (reply, pending) = mpsc::sync_channel(1);
    assert!(sender.send_until(a_drain(reply), Instant::now()).is_err());
    assert!(matches!(
        pending.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
    let (waiting, entered) = mpsc::sync_channel(1);
    *sender.waiting.lock() = Some(waiting);
    let sending = Arc::clone(&sender);
    let send = thread::spawn(move || sending.send(Command::QueueReady));
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    drop(receiver);
    assert!(send.join().unwrap().is_err());
}

#[test]
fn explicit_close_wakes_full_sender_and_retains_only_admitted_commands() {
    let queue = Arc::new(OwnerQueue::new(2));
    let (sender, receiver) = OwnerSender::channel(1, queue, Duration::from_secs(5));
    let sender = Arc::new(sender);
    sender.send(Command::QueueReady).unwrap();
    let (waiting, entered) = mpsc::sync_channel(1);
    *sender.waiting.lock() = Some(waiting);
    let sending = Arc::clone(&sender);
    let (reply, pending) = mpsc::sync_channel(1);
    let send = thread::spawn(move || sending.send(a_drain(reply)));
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    sender.close();
    sender.close();
    assert!(send.join().unwrap().is_err());
    assert!(matches!(
        pending.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
    assert!(matches!(
        receiver.recv().unwrap().command,
        Command::QueueReady
    ));
    assert!(receiver.recv().is_err());
    assert!(matches!(
        sender.try_send(Command::QueueReady),
        Err(mpsc::TrySendError::Disconnected(_))
    ));
}

#[test]
fn control_handles_preserve_closed_and_deadline_admission_errors() {
    use crate::distributed::remote_db::pipeline_tests::Fixture;
    use std::sync::atomic::{AtomicBool, Ordering};

    let fixture = Fixture::new();
    let database = fixture.open();
    let mut handle = database.core.clients[0].control_handle();
    let queue = Arc::new(OwnerQueue::new(2));
    let (sender, receiver) = OwnerSender::channel(1, queue, Duration::from_secs(5));
    let sender = Arc::new(sender);
    handle.sender = Arc::downgrade(&sender);
    let invoked = Arc::new(AtomicBool::new(false));
    let observed = invoked.clone();
    let error = handle
        .control_until(Instant::now(), move |_| {
            observed.store(true, Ordering::Relaxed);
            Ok(())
        })
        .unwrap_err();
    assert_eq!(
        error.message(),
        "owner control deadline expired before admission"
    );
    sender.close();
    assert_eq!(
        handle.owner_timeline_arm(1).unwrap_err().message(),
        "TCP worker stopped"
    );
    let observed = invoked.clone();
    assert_eq!(
        handle
            .control(move |_| {
                observed.store(true, Ordering::Relaxed);
                Ok(())
            })
            .unwrap_err()
            .message(),
        "TCP worker stopped"
    );
    let observed = invoked.clone();
    assert_eq!(
        handle
            .control_until(Instant::now() + Duration::from_secs(1), move |_| {
                observed.store(true, Ordering::Relaxed);
                Ok(())
            })
            .unwrap_err()
            .message(),
        "TCP worker stopped"
    );
    assert!(!invoked.load(Ordering::Relaxed));
    assert!(receiver.recv().is_err());
    database.shutdown().unwrap();
}

/// A worker with a full local queue takes no entry, with a control pending or
/// not.
#[test]
fn a_poll_without_budget_takes_no_entry() {
    let queue = Arc::new(OwnerQueue::new(4));
    let (sender, receiver) = OwnerSender::channel(1, Arc::clone(&queue), Duration::from_secs(5));
    let (owner_sequence, _) = queue.reserve(|| 1);
    let head = queue.head();
    let bound = |budget| receiver.poll(&queue, budget, |_| {}).0;
    assert_eq!(bound(0), head);
    assert_eq!(bound(1), owner_sequence + 1);
    sender.send(Command::QueueReady).unwrap();
    assert_eq!(bound(0), head);
}

#[test]
fn a_dropped_receiver_stops_the_sender() {
    let queue = Arc::new(OwnerQueue::new(4));
    let (sender, receiver) = OwnerSender::channel(1, queue, Duration::from_secs(5));
    assert!(!sender.stopped(), "the worker holds its receiver");
    drop(receiver);
    assert!(sender.stopped(), "a gone worker is seen without a send");
}

/// The worker's wait returns on every wake: a control whose token another park
/// consumed first, a READY unpark and the close of the sender.
#[test]
fn park_recv_loses_no_wake() {
    let (done, finished) = mpsc::sync_channel(1);
    thread::spawn(move || {
        let queue = Arc::new(OwnerQueue::new(4));
        let (sender, receiver) = OwnerSender::channel(2, queue, Duration::from_secs(5));
        sender.set_worker(thread::current());
        sender.send(Command::QueueReady).unwrap();
        // Consumes the send's token, as a park between the worker's poll and
        // its wait would.
        thread::park();
        let control = receiver.park_recv().expect("the queued control");
        assert!(matches!(control.command, Command::QueueReady));
        sender.unpark_worker();
        assert!(matches!(
            receiver.park_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        sender.close();
        thread::park();
        assert!(matches!(
            receiver.park_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ));
        done.send(()).unwrap();
    });
    finished
        .recv_timeout(PROGRESS_CAP)
        .expect("every wake returns from park_recv");
}
