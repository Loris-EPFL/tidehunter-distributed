//! External WAL preparation: prewrite and live-owner extent initialization.
//!
//! Fixture notes: each test uses its own temp directory, and the FIEMAP probe
//! runs only on Linux, where the unwritten-extent flags this file asserts exist.

use super::fiemap::{assert_written_extents, extents};
use super::*;
use std::fs::OpenOptions;

fn file() -> (tempdir::TempDir, File) {
    let directory = tempdir::TempDir::new("wal-prewrite").unwrap();
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(directory.path().join("wal"))
        .unwrap();
    (directory, file)
}

#[test]
fn prewrite_zeroes_and_initializes_every_extent() {
    let (_directory, file) = file();
    let len = 2 * ZERO_BYTES as u64 + ALIGNMENT as u64;
    let preparation = ExternalPreparation::new(true, false, len, 1);
    let mut scratch = Vec::new();
    preparation
        .prepare(&file, WalFileId(0), len, &mut scratch)
        .unwrap();
    assert_eq!(preparation.ready.load(Ordering::Acquire), 1);
    let mut bytes = vec![1; len as usize];
    file.read_exact_at(&mut bytes, 0).unwrap();
    assert!(bytes.iter().all(|byte| *byte == 0));
    assert_written_extents(&file, len);
    assert_eq!(preparation.stats().0, len);
    assert!(preparation.stats().1 > 0);
    preparation
        .prepare(&file, WalFileId(0), len, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.stats().0,
        len,
        "ready files must never be zeroed again"
    );
}

#[test]
fn disabled_prewrite_preserves_existing_file_bytes() {
    let (_directory, file) = file();
    file.write_all_at(&[7; 4096], 0).unwrap();
    let preparation = ExternalPreparation::new(false, false, 8192, 0);
    let mut scratch = Vec::new();
    preparation
        .prepare(&file, WalFileId(0), 8192, &mut scratch)
        .unwrap();
    let mut bytes = [0; 4096];
    file.read_exact_at(&mut bytes, 0).unwrap();
    assert_eq!(bytes, [7; 4096]);
    assert!(scratch.is_empty());
    assert_eq!(preparation.stats(), (0, 0, 0));
}

#[test]
fn crash_before_ready_repeats_prewrite_on_restart() {
    let (_directory, file) = file();
    let preparation = ExternalPreparation::new(true, false, 8192, 1);
    // Relaxed: only this test thread arms the injected crash.
    preparation.fail_before_ready.store(true, Ordering::Relaxed);
    assert!(
        preparation
            .prepare(&file, WalFileId(0), 8192, &mut Vec::new())
            .is_err()
    );
    assert_eq!(preparation.ready.load(Ordering::Acquire), 0);
    assert_eq!(preparation.stats().0, 8192);
    // An ungranted file's surviving size/content is not a prepared marker.
    file.write_all_at(&[9; 4096], 0).unwrap();
    let restarted = ExternalPreparation::new(true, false, 8192, 1);
    assert_eq!(restarted.ready.load(Ordering::Acquire), 0);
    restarted
        .prepare(&file, WalFileId(0), 8192, &mut Vec::new())
        .unwrap();
    let mut bytes = [1; 8192];
    file.read_exact_at(&mut bytes, 0).unwrap();
    assert_eq!(bytes, [0; 8192]);
    assert_eq!(restarted.stats().0, 8192);
    assert_eq!(restarted.ready.load(Ordering::Acquire), 1);
    // An empty successor created by `ensure_external_file` and left
    // unallocated by a crash is prepared by the next restart.
    let (_successor_dir, successor_file) = self::file();
    assert_eq!(successor_file.metadata().unwrap().len(), 0);
    restarted
        .prepare(&successor_file, WalFileId(1), 8192, &mut Vec::new())
        .unwrap();
    assert_eq!(successor_file.metadata().unwrap().len(), 8192);
}

/// A live owner's `prepare` only allocates: the file-level marker publishes
/// allocation, while each lease fragment is filled separately.
#[test]
fn live_owner_preparation_leaves_fragments_unwritten() {
    const FRAG: u64 = 64 * 1024;
    let (_directory, file) = file();
    let preparation = ExternalPreparation::new(false, true, 2 * FRAG, 0);
    preparation.set_materialize_sync(true);
    preparation
        .prepare(&file, WalFileId(0), 2 * FRAG, &mut Vec::new())
        .unwrap();
    assert_eq!(
        preparation.ready.load(Ordering::Acquire),
        1,
        "allocation readiness is a file-level generation"
    );
    assert_eq!(
        preparation.stats(),
        (0, 0, 0),
        "opening and allocating write no file bytes"
    );
    assert!(
        extents(&file, 2 * FRAG)
            .iter()
            .all(|&(_, _, unwritten)| unwritten),
        "preparation leaves the fallocation unwritten"
    );
}

/// A synchronous-tier fill writes exactly the requested fragment, syncs, and
/// only then marks that fragment ready; the sibling fragment stays unwritten.
#[test]
fn fragment_materialization_writes_and_publishes_one_fragment() {
    const FRAG: u64 = 64 * 1024;
    let (_directory, file) = file();
    let preparation = ExternalPreparation::new(false, true, 2 * FRAG, 0);
    preparation.set_materialize_sync(true);
    let mut scratch = Vec::new();
    preparation
        .prepare(&file, WalFileId(0), 2 * FRAG, &mut scratch)
        .unwrap();
    assert!(!preparation.fragment_ready(0), "no fragment is ready yet");
    preparation
        .materialize_fragment(&file, 0, 0, FRAG, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.stats().0,
        FRAG,
        "one fragment fill writes {FRAG} bytes"
    );
    assert!(
        preparation.fragment_ready(0),
        "the filled fragment is published after its data barrier"
    );
    assert!(
        !preparation.fragment_ready(FRAG),
        "the next fragment is not materialized by this fill"
    );
    assert_written_extents(&file, FRAG);
    preparation
        .materialize_fragment(&file, 0, 0, FRAG, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.stats().0,
        FRAG,
        "a materialized fragment is never rewritten"
    );
}

/// The native tier acknowledges at the page cache: it asks for no fill and the
/// fallocated extents stay unwritten.
#[test]
fn native_tier_fragments_never_materialize() {
    const FRAG: u64 = 64 * 1024;
    let (_directory, file) = file();
    let preparation = ExternalPreparation::new(false, true, 2 * FRAG, 0);
    let mut scratch = Vec::new();
    preparation
        .prepare(&file, WalFileId(0), 2 * FRAG, &mut scratch)
        .unwrap();
    assert!(
        preparation.fragment_ready(0),
        "the native tier needs no fragment fill"
    );
    preparation
        .materialize_fragment(&file, 0, 0, FRAG, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.stats(),
        (0, 0, 0),
        "a native-tier owner writes no fill bytes"
    );
    assert!(
        extents(&file, 2 * FRAG)
            .iter()
            .all(|&(_, _, unwritten)| unwritten),
        "native-tier fallocation stays unwritten"
    );
}

/// A fragment below the grant watermark can never be filled again: the tier
/// switch or a late lookahead must not rewrite bytes a grant exposed.
#[test]
fn a_granted_fragment_is_never_refilled() {
    const FRAG: u64 = 64 * 1024;
    let (_directory, file) = file();
    file.write_all_at(&[0xA5; FRAG as usize], FRAG).unwrap();
    file.sync_all().unwrap();
    let preparation = ExternalPreparation::new(false, true, 2 * FRAG, 0);
    preparation.set_materialize_sync(true);
    let mut scratch = Vec::new();
    preparation
        .prepare(&file, WalFileId(0), 2 * FRAG, &mut scratch)
        .unwrap();
    preparation.note_granted_through(2 * FRAG);
    preparation
        .materialize_fragment(&file, FRAG, FRAG, FRAG, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.stats().0,
        0,
        "a granted fragment is refused, not rewritten"
    );
    let mut bytes = [0; FRAG as usize];
    file.read_exact_at(&mut bytes, FRAG).unwrap();
    assert!(
        bytes.iter().all(|byte| *byte == 0xA5),
        "granted bytes survive a late fill request"
    );
}

/// The single-host open and the retained (reopened) live stream both construct
/// preparation without the live-owner flag. Even if a tier flag were set, they
/// must never fill: a reopened stream holds acknowledged bytes.
#[test]
fn single_host_preparation_leaves_fallocation_unwritten() {
    let (_directory, file) = file();
    let len = 2 * ZERO_BYTES as u64;
    let preparation = ExternalPreparation::new(false, false, len, 0);
    preparation.set_materialize_sync(true);
    let mut scratch = Vec::new();
    preparation
        .prepare(&file, WalFileId(0), len, &mut scratch)
        .unwrap();
    preparation
        .materialize_fragment(&file, 0, 0, len, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.ready.load(Ordering::Acquire),
        1,
        "allocation alone still publishes readiness for a single-host writer"
    );
    assert_eq!(
        preparation.stats(),
        (0, 0, 0),
        "a single-host open never materializes"
    );
    assert!(
        extents(&file, len)
            .iter()
            .all(|&(_, _, unwritten)| unwritten),
        "fallocation stays unwritten without the live flag"
    );
}

/// The prewrite knob zeroes files that existed at open. A file created in this
/// run is a hole or a fallocated extent: `prepare` allocates it and writes no
/// byte, because the recovery scan reads the unwritten tail as zeros and stops
/// there (crc.rs treats a zero length as unwritten space).
#[test]
fn a_fresh_file_is_allocated_without_zero_fill_even_with_the_knob() {
    let (_directory, file) = file();
    let len = 2 * ZERO_BYTES as u64 + ALIGNMENT as u64;
    // prewritten_through = 0: no file was whole-zero-filled at open.
    let preparation = ExternalPreparation::new(true, false, len, 0);
    let mut scratch = Vec::new();
    preparation
        .prepare(&file, WalFileId(0), len, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.ready.load(Ordering::Acquire),
        1,
        "allocation publishes readiness"
    );
    assert_eq!(
        file.metadata().unwrap().len(),
        len,
        "fallocate extends the file to its span"
    );
    assert_eq!(
        preparation.stats(),
        (0, 0, 0),
        "a fresh file writes no zero-fill byte"
    );
    assert!(scratch.is_empty());
    let mut bytes = vec![0xAA; len as usize];
    file.read_exact_at(&mut bytes, 0).unwrap();
    assert!(
        bytes.iter().all(|byte| *byte == 0),
        "the unwritten allocation reads as zeros"
    );
    assert!(
        extents(&file, len)
            .iter()
            .all(|&(_, _, unwritten)| unwritten),
        "the fallocation stays unwritten"
    );
}

/// A file whole-zero-filled at open (reopened under the knob) needs no
/// fragment fill on the synchronous tier: its bytes are already written zeros,
/// and a fill would rewrite them.
#[test]
fn a_prewritten_file_needs_no_fragment_fill() {
    const FRAG: u64 = 64 * 1024;
    let (_directory, file) = file();
    // prewritten_through = 1: file 0 existed at open and was zero-filled.
    let preparation = ExternalPreparation::new(true, true, 2 * FRAG, 1);
    preparation.set_materialize_sync(true);
    let mut scratch = Vec::new();
    preparation
        .prepare(&file, WalFileId(0), 2 * FRAG, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.stats().0,
        2 * FRAG,
        "the open zero-fill wrote the file"
    );
    assert!(
        preparation.fragment_ready(0),
        "a prewritten file's fragment needs no fill"
    );
    preparation
        .materialize_fragment(&file, 0, 0, FRAG, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.stats().0,
        2 * FRAG,
        "a prewritten file is never fragment-filled"
    );
}

/// A file created in this run is fallocated only, so the synchronous tier
/// materializes its first lease fragment before a grant exposes it: the fill
/// is per fragment, never the whole file.
#[test]
fn a_fresh_file_materializes_its_fragment_on_the_synchronous_tier() {
    const FRAG: u64 = 64 * 1024;
    let (_directory, file) = file();
    // prewritten_through = 0: every file is fresh.
    let preparation = ExternalPreparation::new(true, true, 2 * FRAG, 0);
    preparation.set_materialize_sync(true);
    let mut scratch = Vec::new();
    preparation
        .prepare(&file, WalFileId(0), 2 * FRAG, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.stats(),
        (0, 0, 0),
        "the fresh open writes no zero-fill byte"
    );
    assert!(
        !preparation.fragment_ready(0),
        "the fresh fragment needs the tier fill"
    );
    preparation
        .materialize_fragment(&file, 0, 0, FRAG, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.stats().0,
        FRAG,
        "one fragment fill, not the whole file"
    );
    assert!(
        preparation.fragment_ready(0),
        "the filled fragment is published after its data barrier"
    );
    assert!(
        !preparation.fragment_ready(FRAG),
        "the sibling fragment is not materialized by this fill"
    );
}
