//! What the first writer of a stream may assume about the bytes it starts on.
//!
//! A stream this open created has no bytes a writer could find stale, so its
//! writer must not rewrite the first fragment: that clear faults and journals
//! one page per 4 KiB of the fragment inside the caller's open. A stream this
//! open reopened keeps the clear, or a stale frame above the writer's start
//! would replay.

use super::*;
use crate::wal::layout::WalKind;
use std::os::unix::fs::FileExt;

fn layout(frag_size: u64) -> WalLayout {
    WalLayout {
        frag_size,
        max_maps: 8,
        direct_io: false,
        wal_file_size: 8 * frag_size,
        kind: WalKind::Index,
    }
}

fn current_file(wal: &Wal) -> Arc<File> {
    Arc::clone(wal.files.load().current_file())
}

/// A created stream keeps its fragment unwritten until the writer appends:
/// after the first writer exists, no extent of the fragment is written and the
/// file still reads as zeros.
#[cfg(all(feature = "experimental-distributed", target_os = "linux"))]
#[test]
fn a_created_stream_writer_leaves_its_first_fragment_unwritten() {
    const FRAG: u64 = 64 * 1024;
    let dir = tempdir::TempDir::new("wal-created-fragment").expect("temp dir");
    let layout = layout(FRAG);
    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).expect("open");
    let writer = wal.writer_after(None).expect("first writer");
    let file = current_file(&wal);
    file.sync_all().expect("sync the created stream");

    let extents = crate::wal::fiemap::extents(&file, FRAG);
    assert!(
        extents.iter().all(|&(_, _, unwritten)| unwritten),
        "the first writer must not write the created fragment, extents: {extents:?}"
    );
    let mut bytes = vec![0xAA; FRAG as usize];
    file.read_exact_at(&mut bytes, 0)
        .expect("read the fragment");
    assert!(
        bytes.iter().all(|byte| *byte == 0),
        "a created fragment reads as zeros"
    );
    drop(writer);
}

/// A stream this open reopened keeps the clear: bytes above the writer start
/// are zeroed, so a scan cannot resurrect a frame from an earlier generation.
#[test]
fn a_reopened_stream_writer_clears_the_bytes_above_its_start() {
    const FRAG: u64 = 64 * 1024;
    let dir = tempdir::TempDir::new("wal-reopened-fragment").expect("temp dir");
    let layout = layout(FRAG);
    {
        // First open: creates the stream and its first file.
        let _wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).expect("create");
    }
    let file = {
        let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).expect("reopen");
        current_file(&wal)
    };
    let pattern = vec![0x5A; FRAG as usize];
    file.write_all_at(&pattern, 0).expect("seed stale bytes");
    file.sync_all().expect("make the stale bytes durable");

    let wal = Wal::open(dir.path(), layout, Metrics::new()).expect("reopen with bytes");
    let _writer = wal.writer_after(None).expect("first writer");
    let mut bytes = vec![0xFF; FRAG as usize];
    file.read_exact_at(&mut bytes, 0)
        .expect("read the fragment");
    assert!(
        bytes.iter().all(|byte| *byte == 0),
        "a reopened writer clears the whole fragment above its start"
    );
}

/// The created-stream claim is one shot: a later writer on the same stream
/// must still clear, or bytes an interrupted adoption left above its start
/// would replay.
#[test]
fn a_second_writer_on_a_created_stream_still_clears_above_its_start() {
    const FRAG: u64 = 64 * 1024;
    let dir = tempdir::TempDir::new("wal-second-writer").expect("temp dir");
    let layout = layout(FRAG);
    let wal = Wal::open(dir.path(), layout, Metrics::new()).expect("open");
    let position = {
        // The first writer takes the created-stream claim and appends a frame.
        let writer = wal.writer_after(None).expect("first writer");
        writer
            .write(&PreparedWalWrite::new(&vec![7u8; 512]))
            .expect("write")
            .into_wal_position()
    };
    // The second writer starts after the frame the first one appended; the
    // bytes above that start are what it must clear (an interrupted extent
    // adoption leaves such bytes behind before the next writer recovers).
    let offset = wal.layout.next_after_wal_position(position);
    let file = current_file(&wal);
    let stale = vec![0x5A_u8; usize::try_from(FRAG - offset).expect("tail fits")];
    file.write_all_at(&stale, offset).expect("seed stale bytes");
    file.sync_all().expect("make the stale bytes durable");

    let _writer = wal.writer_after(Some(position)).expect("second writer");
    let mut bytes = vec![0xFF_u8; stale.len()];
    file.read_exact_at(&mut bytes, offset)
        .expect("read the tail");
    assert!(
        bytes.iter().all(|byte| *byte == 0),
        "a second writer on the same stream must clear the bytes above its start"
    );
}

/// A single-host open never sets the live-owner initialization flag, so the
/// writer's created fragment keeps its fallocated extents and preparation
/// writes no bytes: the zero fill is paid only by a stream that grants them.
#[cfg(all(feature = "experimental-distributed", target_os = "linux"))]
#[test]
fn a_single_host_open_runs_no_live_materialization() {
    const FRAG: u64 = 64 * 1024;
    let dir = tempdir::TempDir::new("wal-single-host-materialization").expect("temp dir");
    let wal = Wal::open(dir.path(), layout(FRAG), Metrics::new()).expect("open");
    let _writer = wal.writer_after(None).expect("first writer");
    let file = current_file(&wal);
    file.sync_all().expect("sync the created stream");
    assert_eq!(
        wal.external_prewrite_stats(),
        (0, 0, 0),
        "single-host preparation never zero fills"
    );
    let extents = crate::wal::fiemap::extents(&file, FRAG);
    assert!(
        extents.iter().all(|&(_, _, unwritten)| unwritten),
        "single-host writes leave the fragment unwritten, extents: {extents:?}"
    );
}
