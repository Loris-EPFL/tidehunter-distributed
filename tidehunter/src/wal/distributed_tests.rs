use super::*;
use crate::wal::layout::WalKind;
use crate::wal::position::WalFileId;

fn fill_fragments(dir: &Path, layout: &WalLayout, frags: u64, payload: usize) -> Vec<WalPosition> {
    let wal = Wal::open(dir, layout.clone(), Metrics::new()).unwrap();
    let writer = wal.writer_after(None).unwrap();
    (0..frags * 4)
        .map(|i| {
            writer
                .write(&PreparedWalWrite::new(&vec![i as u8; payload]))
                .unwrap()
                .into_wal_position()
        })
        .collect()
}

fn index_layout(max_maps: usize, wal_file_size: u64) -> WalLayout {
    WalLayout {
        frag_size: 1024,
        max_maps,
        direct_io: false,
        wal_file_size,
        kind: WalKind::Index,
        label: WalKind::Index.name().to_string(),
    }
}

#[test]
fn writer_initialization_clears_the_whole_fragment_suffix() {
    for old_len in [0, 512, 2048] {
        let dir = tempdir::TempDir::new("wal-zero-extension").unwrap();
        let layout = index_layout(4, 16 * 4096);
        let wal = Wal::open(dir.path(), layout, Metrics::new()).unwrap();
        wal.files.load().current_file().set_len(old_len).unwrap();
        let iterator = wal.wal_iterator_for_writer(0).unwrap();
        let fragment = iterator.map.data.len();
        // Stale bytes: a new file reads as zeros without any clear.
        write_buf_at(&iterator.map.data, 0, fragment).fill(0xa5);
        iterator.clear_fragment_from_position(0);
        assert!(
            iterator.map.data.iter().all(|byte| *byte == 0),
            "the writer's fragment starts zeroed, extension included"
        );
        // A later start position clears only its own suffix up to the
        // fragment end.
        let position = wal.layout.frag_size / 2;
        write_buf_at(&iterator.map.data, 0, fragment).fill(0xa5);
        iterator.clear_fragment_from_position(position);
        let (kept, cleared) = iterator.map.data.split_at(position as usize);
        assert!(kept.iter().all(|byte| *byte == 0xa5));
        assert!(cleared.iter().all(|byte| *byte == 0));
    }
}

#[test]
fn writer_initialization_clears_stale_frames_after_recovered_position() {
    let dir = tempdir::TempDir::new("wal-stale-tail").unwrap();
    let layout = index_layout(4, 16 * 4096);
    let first = {
        let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
        let writer = wal.writer_after(None).unwrap();
        let first = writer
            .write(&PreparedWalWrite::new(&vec![1; 100]))
            .unwrap()
            .into_wal_position();
        for value in [2, 3] {
            writer
                .write(&PreparedWalWrite::new(&vec![value; 100]))
                .unwrap()
                .into_wal_position();
        }
        wal.fsync_from(0).unwrap();
        first
    };
    {
        let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
        let writer = wal.writer_after(Some(first)).unwrap();
        writer
            .write(&PreparedWalWrite::new(&vec![4; 8]))
            .unwrap()
            .into_wal_position();
        wal.fsync_from(0).unwrap();
    }
    let wal = Wal::open(dir.path(), layout, Metrics::new()).unwrap();
    let mut iterator = wal.wal_iterator_for_scan(0).unwrap();
    assert_eq!(iterator.next().unwrap().1.as_ref(), &[1; 100]);
    assert_eq!(iterator.next().unwrap().1.as_ref(), &[4; 8]);
    assert!(iterator.next().is_err(), "stale frames must not replay");
}

#[test]
fn writer_initialization_clears_stale_next_fragment_after_iterator_advances() {
    for advance_iterator in [false, true] {
        let dir = tempdir::TempDir::new("wal-stale-next-fragment").unwrap();
        let layout = index_layout(4, 16 * 4096);
        let first = {
            let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
            let writer = wal.writer_after(None).unwrap();
            let first = writer
                .write(&PreparedWalWrite::new(&vec![1; 1016]))
                .unwrap()
                .into_wal_position();
            writer
                .write(&PreparedWalWrite::new(&vec![2; 100]))
                .unwrap()
                .into_wal_position();
            wal.fsync_from(0).unwrap();
            first
        };
        let wal = Wal::open(dir.path(), layout, Metrics::new()).unwrap();
        let position = wal.layout.next_after_wal_position(first);
        let iterator = if advance_iterator {
            let mut iterator = wal.wal_iterator_for_writer(0).unwrap();
            iterator.next().unwrap();
            assert_eq!(iterator.position, position);
            // Map the next fragment without accepting its stale frame.
            assert_eq!(iterator.read_one().unwrap().as_ref(), &[2; 100]);
            iterator
        } else {
            wal.wal_iterator_for_writer(position).unwrap()
        };
        assert_eq!(iterator.map.id, MapId(1));
        iterator.clear_fragment_from_position(position);
        assert!(iterator.map.data.iter().all(|byte| *byte == 0));
        let writer = iterator.into_writer(None);
        writer
            .write(&PreparedWalWrite::new(&vec![3; 8]))
            .unwrap()
            .into_wal_position();
        wal.fsync_from(0).unwrap();
        let mut scan = wal.wal_iterator_for_scan(0).unwrap();
        assert_eq!(scan.next().unwrap().1.as_ref(), &[1; 1016]);
        assert_eq!(scan.next().unwrap().1.as_ref(), &[3; 8]);
        assert!(
            scan.next().is_err(),
            "stale next-fragment frames must not replay"
        );
    }
}

#[test]
#[ignore = "subprocess entry point for writer_initialization_recovers_extension_before_first_write"]
fn writer_initialization_extension_crash_child() {
    let path = std::env::var_os("TH_WAL_EXTENSION_CRASH_PATH").unwrap();
    let path = Path::new(&path);
    let wal = Wal::open(path, index_layout(4, 16 * 4096), Metrics::new()).unwrap();
    let _iterator = wal.wal_iterator_for_writer(0).unwrap();
    wal.fsync_from(0).unwrap();
    File::open(path).unwrap().sync_all().unwrap();
    // Exit without dropping the mapping, as after a process crash.
    std::process::exit(47);
}

#[test]
fn writer_initialization_recovers_extension_before_first_write() {
    let dir = tempdir::TempDir::new("wal-extension-crash").unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "wal::distributed::tests::writer_initialization_extension_crash_child",
            "--ignored",
        ])
        .env("TH_WAL_EXTENSION_CRASH_PATH", dir.path())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(47), "{output:?}");
    let wal = Wal::open(dir.path(), index_layout(4, 16 * 4096), Metrics::new()).unwrap();
    let mut iterator = wal.wal_iterator_for_writer(0).unwrap();
    assert!(
        iterator.next().is_err(),
        "the extended WAL contains no frame"
    );
    // Recovery clears the fragment suffix from the writer's start.
    iterator.clear_fragment_from_position(0);
    assert!(iterator.map.data.iter().all(|byte| *byte == 0));
    let writer = iterator.into_writer(None);
    let position = writer
        .write(&PreparedWalWrite::new(&vec![5; 100]))
        .unwrap()
        .into_wal_position();
    wal.fsync_from(0).unwrap();
    assert_eq!(wal.read(position).unwrap().1.unwrap().as_ref(), &[5; 100]);
}

#[test]
fn external_reservation_reads_without_map_and_resumes_native_writes() {
    use std::os::unix::fs::MetadataExt;
    let dir = tempdir::TempDir::new("external-no-map").unwrap();
    let layout = WalLayout {
        frag_size: 4096,
        max_maps: 4,
        direct_io: false,
        wal_file_size: 8 * 4096,
        kind: WalKind::Replay,
        label: "wal".to_string(),
    };
    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let writer = wal.wal_iterator_for_writer(0).unwrap().into_writer(None);
    let preparer = writer.external_file_preparer();
    preparer.ensure(WalFileId(0)).unwrap();
    let (entered, resume) = preparer.pause_map(MapId(3));
    for _ in 0..2 {
        writer
            .reserve_external(4096)
            .unwrap()
            .guard
            .release()
            .unwrap();
    }
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    thread::scope(|scope| {
        scope.spawn(|| {
            let allocations: Vec<_> = (0..2)
                .map(|_| writer.reserve_external(4096).unwrap())
                .collect();
            tx.send(allocations).unwrap();
        });
        let result = rx.recv_timeout(Duration::from_secs(2));
        if result.is_err() {
            resume.send(()).unwrap();
            panic!("covered reservation waited for map creation");
        }
        let allocations = result.unwrap();
        let allocation = allocations.last().unwrap();
        assert_eq!(allocation.position.offset(), 3 * 4096);
        assert!(wal.get_map(MapId(3)).is_none());
        assert_eq!(
            allocation.path,
            layout.wal_file_name(dir.path(), WalFileId(0))
        );
        let metadata = std::fs::metadata(&allocation.path).unwrap();
        assert_eq!(allocation.file.metadata().unwrap().ino(), metadata.ino());
        assert_eq!(metadata.len(), layout.wal_file_size);
        let data = PreparedWalWrite::new(&vec![0x5a; 100]);
        allocation
            .file
            .write_all_at(data.frame.as_ref(), allocation.position.offset())
            .unwrap();
        let position = WalPosition::new(allocation.position.offset(), data.len() as u32);
        assert_eq!(wal.read(position).unwrap().0, ReadType::Syscall);
        assert_eq!(
            wal.read(position).unwrap().1.unwrap().as_ref(),
            &[0x5a; 100]
        );
        let (done, completion) = std::sync::mpsc::sync_channel(1);
        let uncovered = preparer.clone();
        scope.spawn(move || done.send(uncovered.ensure(WalFileId(1))).unwrap());
        assert!(completion.recv_timeout(Duration::from_millis(50)).is_err());
        resume.send(()).unwrap();
        completion
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        writer.get_writeable_map(position.offset());
        assert_eq!(wal.read(position).unwrap().0, ReadType::Mapped);
        assert_eq!(
            wal.read(position).unwrap().1.unwrap().as_ref(),
            &[0x5a; 100]
        );
        for allocation in allocations {
            allocation.guard.release().unwrap();
        }
    });
    let native = writer.write(&PreparedWalWrite::new(&vec![7; 100])).unwrap();
    assert_eq!(native.wal_position().offset(), 4 * 4096);
    drop(native);
    let latch = writer.latch();
    assert!(latch.position().as_u64() > 4 * 4096);
    writer.release_latch(latch);
    drop(preparer);
}

#[test]
fn external_unmapped_reservation_survives_watermark_at_its_file_start() {
    let dir = tempdir::TempDir::new("external-watermark").unwrap();
    let layout = WalLayout {
        frag_size: 4096,
        max_maps: 3,
        direct_io: false,
        wal_file_size: 8 * 4096,
        kind: WalKind::Replay,
        label: "wal".to_string(),
    };
    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let writer = wal.wal_iterator_for_writer(0).unwrap().into_writer(None);
    let preparer = writer.external_file_preparer();
    preparer.ensure(WalFileId(0)).unwrap();
    preparer.ensure(WalFileId(1)).unwrap();
    let allocations: Vec<_> = (0..9)
        .map(|_| writer.reserve_external(4096).unwrap())
        .collect();
    let pending = allocations.last().unwrap();
    assert_eq!(pending.position.offset(), layout.wal_file_size);
    assert!(wal.get_map(MapId(8)).is_none());
    writer
        .wal_tracker
        .min_wal_position_updated(layout.wal_file_size);
    assert!(wal.files.load().get_checked(WalFileId(1)).is_some());
    assert!(pending.path.exists());
    assert_eq!(writer.last_processed().as_u64(), 0);
    for allocation in allocations {
        allocation.guard.release().unwrap();
    }
    let latch = writer.latch();
    writer.release_latch(latch);
    writer.get_writeable_map(9 * 4096);
    writer
        .wal_tracker
        .min_wal_position_updated(layout.wal_file_size);
    assert!(wal.files.load().get_checked(WalFileId(0)).is_none());
    assert_eq!(
        preparer.ensure(WalFileId(0)).unwrap_err().to_string(),
        "WAL file missing"
    );
    drop(preparer);
}

#[test]
fn external_preparer_creates_only_the_next_file_and_preserves_writes() {
    for external in [false, true] {
        let dir = tempdir::TempDir::new("wal-external-preparer").unwrap();
        let layout = WalLayout {
            frag_size: 4096,
            max_maps: 4,
            direct_io: false,
            wal_file_size: 8 * 4096,
            kind: WalKind::Replay,
            label: "wal".to_string(),
        };
        let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
        let writer = wal.wal_iterator_for_writer(0).unwrap().into_writer(None);
        // FIFO barrier also waits for initial lookahead map creation.
        let preparer = writer.external_file_preparer();
        preparer.ensure(WalFileId(0)).unwrap();
        let current = wal.files.load().current_file_id();
        assert!(
            !layout
                .wal_file_name(dir.path(), WalFileId(current.0 + 1))
                .exists()
        );
        let error = preparer.ensure(WalFileId(current.0 + 2)).unwrap_err();
        assert_eq!(error.to_string(), "WAL file missing");
        let next = WalFileId(current.0 + 1);
        preparer.ensure(next).unwrap();
        assert_eq!(
            std::fs::metadata(layout.wal_file_name(dir.path(), next))
                .unwrap()
                .len(),
            layout.wal_file_size
        );
        // An older request must not invalidate the prepared highwater.
        preparer.ensure(current).unwrap();
        if external {
            for _ in 0..8 {
                writer
                    .reserve_external(4096)
                    .unwrap()
                    .guard
                    .release()
                    .unwrap();
            }
            let allocation = writer.reserve_external(4096).unwrap();
            assert_eq!(allocation.position.offset(), layout.wal_file_size);
            assert_eq!(
                allocation.file.metadata().unwrap().len(),
                layout.wal_file_size
            );
            let bytes = [0x5a; 4096];
            allocation.file.write_all_at(&bytes, 0).unwrap();
            let mut actual = [0; 4096];
            allocation.file.read_exact_at(&mut actual, 0).unwrap();
            assert_eq!(actual, bytes);
            allocation.guard.release().unwrap();
        } else {
            let value = vec![0x5a; 4080];
            let mut last = None;
            for _ in 0..9 {
                last = Some(
                    writer
                        .write(&PreparedWalWrite::new(&value))
                        .unwrap()
                        .into_wal_position(),
                );
            }
            let last = last.unwrap();
            assert_eq!(last.offset(), layout.wal_file_size);
            assert_eq!(wal.read(last).unwrap().1.unwrap().as_ref(), value);
            assert_eq!(
                std::fs::metadata(layout.wal_file_name(dir.path(), next))
                    .unwrap()
                    .len(),
                layout.wal_file_size
            );
        }
        drop(preparer); // Writer shutdown joins the mapper.
    }
}
#[test]
fn retained_file_unlink_preserves_inflight_read_owners_and_empty_reopen() {
    let dir = tempdir::TempDir::new("retained-wal-pins").unwrap();
    let layout = index_layout(3, 4096);
    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let writer = wal.writer_after(None).unwrap();
    let value = vec![91u8; 128];
    let position = writer
        .write(&PreparedWalWrite::new(&value))
        .unwrap()
        .into_wal_position();
    wal.persist_registered_files().unwrap();
    drop(writer);
    let mapped = wal.random_reader_at(position, 0).unwrap();
    let pinned = wal
        .plan_record_payload_range(position, 8..8 + value.len())
        .unwrap()
        .unwrap();
    let ids = wal.file_ids();
    wal.retire_files(&ids).unwrap();
    assert!(wal.read(position).unwrap().1.is_none());
    assert_eq!(mapped.read(0..value.len()).as_ref(), value);
    let mut read = vec![0; pinned.len];
    pinned.file.read_exact_at(&mut read, pinned.offset).unwrap();
    assert_eq!(read, value);
    for id in &ids {
        assert!(!layout.wal_file_name(dir.path(), *id).exists());
    }
    // A crash after unlink but before the caller records completion may
    // replay the durable retirement decision without resurrecting a file.
    wal.retire_files(&ids).unwrap();
    let reopened = Wal::open_retained(dir.path(), layout, Metrics::new()).unwrap();
    assert!(reopened.file_ids().is_empty());
    assert!(matches!(
        reopened.wal_iterator_for_scan(0),
        Err(WalError::EndOfWal)
    ));
    assert!(reopened.wal_iterator_for_writer(0).is_err());
    assert!(reopened.read(position).unwrap().1.is_none());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn persist_from_an_offset_syncs_only_that_file_and_later_ones() {
    let dir = tempdir::TempDir::new("persist-from").unwrap();
    let layout = index_layout(3, 4096);
    fill_fragments(dir.path(), &layout, 12, 200);
    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let ids = wal.file_ids();
    assert!(ids.len() >= 3, "{ids:?}");
    let last = *ids.last().unwrap();
    let start = layout.wal_file_range(last).start;
    assert_eq!(wal.persist_registered_files_from(start).unwrap(), 1);
    assert_eq!(wal.persist_registered_files_from(0).unwrap(), ids.len());
}

#[test]
fn retained_scan_never_extends_a_short_file_or_admits_a_writer() {
    let dir = tempdir::TempDir::new("retained-wal-short").unwrap();
    let layout = index_layout(3, 4096);
    let positions = fill_fragments(dir.path(), &layout, 1, 200);
    let path = layout.wal_file_name(dir.path(), WalFileId(0));
    let original_len = std::fs::metadata(&path).unwrap().len();
    let wal = Wal::open_retained(dir.path(), layout, Metrics::new()).unwrap();
    assert_eq!(
        wal.read(positions[0]).unwrap().1.unwrap().as_ref(),
        vec![0u8; 200]
    );
    assert!(matches!(
        wal.wal_iterator_for_scan(original_len),
        Err(WalError::EndOfWal)
    ));
    assert!(wal.writer_after(Some(positions[0])).is_err());
    assert_eq!(std::fs::metadata(path).unwrap().len(), original_len);
}
