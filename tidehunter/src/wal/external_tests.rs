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
    let preparation = ExternalPreparation::new(true, false, 1);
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
    let preparation = ExternalPreparation::new(false, false, 0);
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
    let preparation = ExternalPreparation::new(true, false, 1);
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
    let restarted = ExternalPreparation::new(true, false, 1);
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
/// allocation, and no fragment is written.
#[test]
fn live_owner_preparation_leaves_fragments_unwritten() {
    const FRAG: u64 = 64 * 1024;
    let (_directory, file) = file();
    let preparation = ExternalPreparation::new(false, true, 0);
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

/// Every open only allocates: fallocated extents stay unwritten.
#[test]
fn native_tier_fragments_never_materialize() {
    const FRAG: u64 = 64 * 1024;
    let (_directory, file) = file();
    let preparation = ExternalPreparation::new(false, true, 0);
    let mut scratch = Vec::new();
    preparation
        .prepare(&file, WalFileId(0), 2 * FRAG, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.stats(),
        (0, 0, 0),
        "a live owner writes no fill bytes"
    );
    assert!(
        extents(&file, 2 * FRAG)
            .iter()
            .all(|&(_, _, unwritten)| unwritten),
        "fallocation stays unwritten"
    );
}

/// The single-host open and the retained (reopened) live stream both construct
/// preparation without the live-owner flag. They must never fill: a reopened
/// stream holds acknowledged bytes.
#[test]
fn single_host_preparation_leaves_fallocation_unwritten() {
    let (_directory, file) = file();
    let len = 2 * ZERO_BYTES as u64;
    let preparation = ExternalPreparation::new(false, false, 0);
    let mut scratch = Vec::new();
    preparation
        .prepare(&file, WalFileId(0), len, &mut scratch)
        .unwrap();
    assert_eq!(
        preparation.ready.load(Ordering::Acquire),
        1,
        "allocation alone still publishes readiness for a single-host writer"
    );
    assert_eq!(preparation.stats(), (0, 0, 0), "no fill bytes");
    assert!(
        extents(&file, len)
            .iter()
            .all(|&(_, _, unwritten)| unwritten),
        "fallocation stays unwritten"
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
    let preparation = ExternalPreparation::new(true, false, 0);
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


