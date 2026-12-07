//! Which WAL maps prefault their pages (`MAP_POPULATE` at creation, or the
//! mapper thread's startup `MADV_POPULATE_READ`).
//!
//! The single-host engine writes through its writer map and sizes the
//! lookahead for it, so it populates at mmap time. A distributed owner keeps
//! the open path free of prefaults, but the mapper thread prefaults every
//! map off the open path: its own lookahead maps via `MAP_POPULATE` and the
//! writer fragment map via a startup `MADV_POPULATE_READ`. `Map::populated`
//! records the prefault and is the observable this file checks.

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
        kind: WalKind::Replay,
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

/// An owner partition log prefaults its maps off the open path: open creates
/// the writer fragment without `MAP_POPULATE`, so open never waits on a
/// prefault, and the mapper thread prefaults that fragment at startup and
/// creates its lookahead maps populated. After the mapper publishes the full
/// lookahead, every owner map reports `populated`.
#[cfg(feature = "experimental-distributed")]
#[test]
fn an_owner_partition_log_populates_its_maps_from_the_mapper_thread_off_the_open_path() {
    const FRAG: u64 = 64 * 1024;
    let dir = tempdir::TempDir::new("wal-populate-owner-mapper").expect("temp dir");
    let wal = Wal::open_owner(dir.path(), layout(FRAG), Metrics::new(), false)
        .expect("open the owner WAL");
    let writer = wal.writer_after(None).expect("first owner writer");
    let maps = wait_for_full_lookahead(&wal);
    assert_eq!(
        maps.len(),
        INITIAL_MAPS_BUFFER + 1,
        "the owner still maps its writer fragment and both lookahead fragments"
    );
    for (id, map) in &maps.maps {
        assert!(
            map.populated,
            "owner map {id:?} must be prefaulted by the mapper thread, off the open path"
        );
    }
    drop(writer);
}
