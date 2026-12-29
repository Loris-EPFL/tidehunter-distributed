use super::*;
use crate::config::Config;
use crate::key_shape::{KeyShape, KeyType};
use std::time::{Duration, Instant};

#[test]
fn observed_wal_busy_does_not_return_completion() {
    let (sender, receiver) = mpsc::channel();
    let (reply, result) = mpsc::sync_channel(1);
    sender
        .send(RelocationCommand::ObserveWal {
            deadline: Instant::now() + Duration::from_secs(10),
            reply,
        })
        .unwrap();
    let driver = RelocationDriver {
        db: Weak::new(),
        path: PathBuf::new(),
        receiver,
        metrics: Metrics::new(),
    };
    assert!(!driver.should_cancel_relocation());
    assert!(matches!(
        result.try_recv(),
        Ok(Err(RelocationTestError::Busy))
    ));
}

#[test]
fn observed_wal_dropped_reply_keeps_worker_alive() {
    let directory = tempdir::TempDir::new("observe_wal_relocation").unwrap();
    let db = Db::open(
        directory.path(),
        KeyShape::new_single(8, 1, KeyType::uniform(1)),
        Arc::new(Config::small()),
        Metrics::new(),
    )
    .unwrap();
    let (sender, receiver) = mpsc::channel();
    let (abandoned, abandoned_result) = mpsc::sync_channel(1);
    let (reply, result) = mpsc::sync_channel(1);
    let deadline = Instant::now() + Duration::from_secs(10);
    drop(abandoned_result);
    sender
        .send(RelocationCommand::ObserveWal {
            deadline,
            reply: abandoned,
        })
        .unwrap();
    sender
        .send(RelocationCommand::ObserveWal { deadline, reply })
        .unwrap();
    drop(sender);
    RelocationDriver {
        db: Arc::downgrade(&db),
        path: directory.path().to_path_buf(),
        receiver,
        metrics: Metrics::new(),
    }
    .run();
    let observation = result.try_recv().unwrap().unwrap();
    assert_eq!(observation.witness, RelocationWorkerWitness::Completed);
    assert_eq!(observation.gate, RelocationGate::NoWork);
    assert_eq!(
        observation.streams,
        [StreamObservation {
            stream_id: RelocationStreamId {
                partition: 0,
                fencing_generation: 0,
            },
            processed_upper: db.wal_writer.last_processed().as_u64(),
            terminal_position: 0,
            rounded_target: 0,
        }],
    );
    assert!(observation.callbacks.is_empty());
    assert_eq!(observation.copied_survivors, 0);
}
