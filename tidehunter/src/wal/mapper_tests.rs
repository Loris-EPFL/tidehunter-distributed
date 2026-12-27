//! Which WAL maps pre-fault their pages (`MAP_POPULATE`).
//!
//! The single-host engine writes through its writer map and sizes the
//! lookahead for it, so it populates. A distributed owner does not pre-fault
//! eagerly: native owners never prefault (their mapper never receives the
//! trigger), and synchronous owners prefault their open-path maps only after
//! `attach_frontier` sends the deferred `PrefaultOwnerMaps` trigger.
//! `Map::populated` records the policy that was used and is the observable
//! this file checks.

use super::*;
use crate::wal::layout::WalKind;
use std::time::Instant;

/// Upper bound for the mapper to publish the writer map and its two lookahead
/// maps. Those are three `mmap`s of 64 KiB with no I/O expected, so a longer
/// wait means a stuck mapper thread, not a slow machine.
const MAP_PUBLISH_TIMEOUT: Duration = Duration::from_secs(10);

fn layout(frag_size: u64) -> WalLayout {
    WalLayout {
        frag_size,
        max_maps: INITIAL_MAPS_BUFFER + 1,
        direct_io: false,
        wal_file_size: 8 * frag_size,
        label: "wal".to_string(),
        kind: WalKind::Replay,
        random_maps: false,
    }
}

/// Bound one mapper round trip in tests so a missing reply fails with a
/// deadline instead of blocking the test process.
#[cfg(feature = "experimental-distributed")]
fn mapper_call<T: Send + 'static>(
    what: &str,
    deadline: Duration,
    call: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T> {
    let (done, response) = mpsc::sync_channel(1);
    let worker = thread::spawn(move || {
        let _ = done.send(call());
    });
    match response.recv_timeout(deadline) {
        Ok(result) => {
            worker.join().expect("mapper call test worker panicked");
            result
        }
        Err(error) => panic!("{what} did not reply within {deadline:?}: {error}"),
    }
}

/// Read the published maps once the mapper has created the writer fragment and
/// its lookahead. The mapper publishes each map as it creates it, so the wait
/// follows that progress rather than sleeping for a fixed time.
fn wait_for_full_lookahead(wal: &Wal) -> Arc<WalMaps> {
    let expected = INITIAL_MAPS_BUFFER + 1;
    let deadline = Instant::now() + MAP_PUBLISH_TIMEOUT;
    loop {
        let maps = wal.maps.load_full();
        if maps.len() == expected {
            return maps;
        }
        assert!(
            Instant::now() < deadline,
            "mapper published {} maps, expected {expected}: {:?}",
            maps.len(),
            maps.maps.keys().collect::<Vec<_>>(),
        );
        thread::yield_now();
    }
}

/// An owner WAL maps its writer fragment and lookahead but never pre-faults.
#[cfg(feature = "experimental-distributed")]
#[test]
fn an_owner_never_prefaults_its_maps() {
    const FRAG: u64 = 64 * 1024;
    let dir = tempdir::TempDir::new("wal-owner-unpopulated").expect("temp dir");
    let wal = Wal::open_owner(dir.path(), layout(FRAG), Metrics::new(), false)
        .expect("open the owner WAL");
    let writer = wal.writer_after(None).expect("first owner writer");
    let maps = wait_for_full_lookahead(&wal);
    for (id, map) in &maps.maps {
        assert!(!map.populated, "owner map {id:?} must not be pre-faulted");
    }
    drop(writer);
}

/// The single-host WAL keeps the writer's map and its lookahead resident.
#[test]
fn a_single_host_wal_populates_its_writer_and_lookahead_maps() {
    const FRAG: u64 = 64 * 1024;
    let dir = tempdir::TempDir::new("wal-populate-native").expect("temp dir");
    let wal = Wal::open(dir.path(), layout(FRAG), Metrics::new()).expect("open the WAL");
    let writer = wal.writer_after(None).expect("first writer");
    let maps = wait_for_full_lookahead(&wal);
    assert_eq!(
        maps.len(),
        INITIAL_MAPS_BUFFER + 1,
        "the writer map and both lookahead maps are present"
    );
    for (id, map) in &maps.maps {
        assert!(
            map.populated,
            "single-host map {id:?} must pre-fault its pages"
        );
    }
    drop(writer);
}

/// A lagging map id must not make a replacement map target a removed victim
/// file. The successor file exists (current = 1), while map id 2 still lies in
/// victim file 0 and map id 3 is its last fragment. The dropped writeable maps
/// restart at the current file and leave the lookahead count unchanged.
#[cfg(feature = "experimental-distributed")]
#[test]
fn detach_replaces_maps_past_a_removed_victim_file() {
    const FRAG: u64 = 4096;
    let layout = layout(FRAG);
    assert_eq!(layout.file_for_map(MapId::new(3)), WalFileId(0));
    let dir = tempdir::TempDir::new("wal-detach-lagging-maps").expect("temp dir");
    let wal = Wal::open_owner(dir.path(), layout.clone(), Metrics::new(), false)
        .expect("open the owner WAL");
    let writer = wal.writer_after(None).expect("first owner writer");
    assert_eq!(wait_for_full_lookahead(&wal).len(), INITIAL_MAPS_BUFFER + 1);
    let preparer = writer.external_file_preparer();
    {
        let preparer = preparer.clone();
        mapper_call("create successor file", MAP_PUBLISH_TIMEOUT, move || {
            preparer.ensure(WalFileId(1))
        })
    }
    .expect("create successor file");
    let detached = {
        let preparer = preparer.clone();
        mapper_call("detach retired files", MAP_PUBLISH_TIMEOUT, move || {
            preparer.detach_retired_files(vec![WalFileId(0)], WalFileId(1))
        })
    }
    .expect("detach the retired victim while the map id lags");
    assert_eq!(detached.len(), 1);
    assert_eq!(detached[0].0, WalFileId(0));
    let maps = wal.maps.load();
    assert_eq!(
        maps.len(),
        INITIAL_MAPS_BUFFER + 1,
        "the lookahead count must not shrink after a detach"
    );
    assert!(
        maps.maps
            .keys()
            .all(|id| layout.file_for_map(*id) == WalFileId(1)),
        "replacement maps belong to the current file: {:?}",
        maps.maps.keys().collect::<Vec<_>>()
    );
    drop(preparer);
    drop(writer);
}

/// A passed victim that is still the mapper's current file has no successor to
/// hold replacement maps. It must defer with WouldBlock, not fail as an
/// invalid request.
#[cfg(feature = "experimental-distributed")]
#[test]
fn detach_defers_a_passed_current_file() {
    const FRAG: u64 = 4096;
    let dir = tempdir::TempDir::new("wal-detach-current-file").expect("temp dir");
    let wal = Wal::open_owner(dir.path(), layout(FRAG), Metrics::new(), false)
        .expect("open the owner WAL");
    let writer = wal.writer_after(None).expect("first owner writer");
    let preparer = writer.external_file_preparer();
    let error = {
        let preparer = preparer.clone();
        mapper_call("detach current file", MAP_PUBLISH_TIMEOUT, move || {
            preparer.detach_retired_files(vec![WalFileId(0)], WalFileId(1))
        })
    }
    .expect_err("the current file has no successor yet");
    assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock, "{error}");
    assert!(
        wal.files.load().get_checked(WalFileId(0)).is_some(),
        "a deferred detach keeps the current file"
    );
    drop(preparer);
    drop(writer);
}
