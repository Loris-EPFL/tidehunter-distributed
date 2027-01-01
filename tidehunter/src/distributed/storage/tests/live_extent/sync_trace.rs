//! The system calls behind a reported synced frontier.

use super::*;
use crate::distributed::test_strace::{self, mark, marked};

const NAME: &str = "a_reported_synced_frontier_was_synced_by_the_syncer";

/// The other barrier tests count beside the sync calls; a power cut test cuts
/// above what the owner reports. Neither notices a call that is gone. Here the
/// syncer's round must have synced the WAL file it wrote to and, for a new
/// file, its directory, before it returns the frontier it reports. That nothing
/// is published before the last sync returned is checked by
/// `failed_new_file_namespace_sync_never_acknowledges_or_advances_proof`.
#[test]
#[ignore = "needs strace; CI runs it"]
fn a_reported_synced_frontier_was_synced_by_the_syncer() {
    if let Some(scratch) = test_strace::traced_run() {
        return sync_one_frame(&scratch);
    }
    let scratch = tempdir::TempDir::new("sync-trace-owner").expect("scratch directory");
    let trace = test_strace::trace(module_path!(), NAME, scratch.path());
    let file = std::path::PathBuf::from(
        std::fs::read_to_string(scratch.path().join("wal-file")).expect("the traced run"),
    );
    let reported = marked(scratch.path(), "reported");
    let synced = trace.synced_between(&marked(scratch.path(), "round-begins"), |call| {
        call.contains(&reported)
    });
    assert!(
        synced.contains(&file),
        "the WAL file was not synced before the frontier was reported: {synced:?}"
    );
    let directory = file.parent().expect("a WAL directory");
    assert!(
        synced.contains(directory),
        "the new file's name was not synced before the frontier was reported: {synced:?}"
    );
}

/// One frame into a leased extent, then the round the syncer thread runs.
fn sync_one_frame(scratch: &std::path::Path) {
    let (_temp, config, log) = fixture();
    let grant = log.lease_live_extent(authority(&config)).unwrap();
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], grant.start);
    write(&grant, grant.start, &frame);
    mark(scratch, "round-begins");
    let synced = log.sync_for_frontier().unwrap();
    assert!(synced >= grant.start + frame.len() as u64);
    mark(scratch, "reported");
    let file = grant.segment.path.canonicalize().expect("the WAL file");
    std::fs::write(scratch.join("wal-file"), file.display().to_string()).expect("write");
}
