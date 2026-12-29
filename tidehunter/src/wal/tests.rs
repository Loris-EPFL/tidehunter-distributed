use super::*;
use crate::wal::layout::WalKind;
use crate::wal::position::WalFileId;
use bytes::{BufMut, BytesMut};
use std::collections::HashSet;

/// A position in a file the WAL has not created yet is clamped to the
/// start of that file; one in a created file is left alone.
#[test]
fn test_within_created_files() {
    let dir = tempdir::TempDir::new("test-within-created-files").unwrap();
    let layout = WalLayout {
        frag_size: 1024,
        max_maps: 3,
        direct_io: false,
        wal_file_size: 10 << 12,
        kind: WalKind::Replay,
        label: WalKind::Replay.name().to_string(),
        random_maps: false,
    };
    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    assert_eq!(wal.file_ids(), vec![WalFileId(0)]);
    assert_eq!(wal.within_created_files(100), 100);
    assert_eq!(
        wal.within_created_files(layout.wal_file_size + 100),
        layout.wal_file_size
    );
    assert_eq!(
        wal.within_created_files(layout.wal_file_size),
        layout.wal_file_size
    );
}

#[test]
fn writer_initialization_clears_the_whole_fragment_suffix() {
    for old_len in [0, 512, 2048] {
        let dir = tempdir::TempDir::new("wal-zero-extension").unwrap();
        let layout = index_layout(4, 16 * 4096);
        let wal = Wal::open(dir.path(), layout, Metrics::new()).unwrap();
        wal.files.load().current_file().set_len(old_len).unwrap();
        let iterator = wal.wal_iterator_for_writer(0).unwrap();
        iterator.clear_fragment_from_position(0);
        assert!(
            iterator.map.data.iter().all(|byte| *byte == 0),
            "the writer's fragment starts zeroed, extension included"
        );
        // A later start position clears only its own suffix up to the
        // fragment end.
        let position = wal.layout.frag_size / 2;
        iterator.clear_fragment_from_position(position);
        assert!(
            iterator.map.data[position as usize..]
                .iter()
                .all(|byte| *byte == 0)
        );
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
            "wal::tests::writer_initialization_extension_crash_child",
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

#[cfg(feature = "experimental-distributed")]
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
        random_maps: false,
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

#[cfg(feature = "experimental-distributed")]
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
        random_maps: false,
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

#[cfg(feature = "experimental-distributed")]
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
            random_maps: false,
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
fn test_wal() {
    let dir = tempdir::TempDir::new("test-wal").unwrap();
    let layout = WalLayout {
        frag_size: 1024,
        max_maps: 3,
        direct_io: false,
        wal_file_size: 10 << 12,
        kind: WalKind::Replay,
        label: WalKind::Replay.name().to_string(),
        random_maps: false,
    };
    // todo - add second test case when there is no space for skip marker after large
    let large = vec![1u8; 1024 - 8 - CrcFrame::CRC_HEADER_LENGTH * 3 - 9];
    {
        let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
        let writer = wal.wal_iterator_for_writer(0).unwrap().into_writer(None);
        let pos = writer
            .write(&PreparedWalWrite::new(&vec![1, 2, 3]))
            .unwrap();
        let data = wal.read(*pos.wal_position()).unwrap();
        assert_eq!(&[1, 2, 3], data.1.as_ref().unwrap().as_ref());
        let pos = writer.write(&PreparedWalWrite::new(&vec![])).unwrap();
        let data = wal.read(*pos.wal_position()).unwrap();
        assert_eq!(&[] as &[u8], data.1.as_ref().unwrap().as_ref());
        drop(data);
        let pos = writer.write(&PreparedWalWrite::new(&large)).unwrap();
        let data = wal.read(*pos.wal_position()).unwrap();
        assert_eq!(&large, data.1.unwrap().as_ref());
    }
    {
        let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
        let mut wal_iterator = wal.wal_iterator_for_writer(0).unwrap();
        assert_bytes(&[1, 2, 3], wal_iterator.next());
        assert_bytes(&[], wal_iterator.next());
        assert_bytes(&large, wal_iterator.next());
        wal_iterator.next().expect_err("Error expected");
        let writer = wal_iterator.into_writer(None);
        let pos = writer
            .write(&PreparedWalWrite::new(&vec![91, 92, 93]))
            .unwrap();
        assert_eq!(pos.wal_position().offset(), 1024); // assert we skipped over to next frag
        let data = wal.read(*pos.wal_position()).unwrap();
        assert_eq!(&[91, 92, 93], data.1.unwrap().as_ref());
    }
    {
        let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
        let mut wal_iterator = wal.wal_iterator_for_scan(0).unwrap();
        let p1 = assert_bytes(&[1, 2, 3], wal_iterator.next());
        let p2 = assert_bytes(&[], wal_iterator.next());
        let p3 = assert_bytes(&large, wal_iterator.next());
        let p4 = assert_bytes(&[91, 92, 93], wal_iterator.next());
        wal_iterator.next().expect_err("Error expected");
        let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
        assert_eq!(&[1, 2, 3], wal.read(p1).unwrap().1.unwrap().as_ref());
        assert_eq!(&[] as &[u8], wal.read(p2).unwrap().1.unwrap().as_ref());
        assert_eq!(&large, wal.read(p3).unwrap().1.unwrap().as_ref());
        assert_eq!(&[91, 92, 93], wal.read(p4).unwrap().1.unwrap().as_ref());
    }
    // we wrote into two frags
    // assert_eq!(2048, fs::metadata(file).unwrap().len());
}

#[cfg(feature = "experimental-distributed")]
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

#[cfg(feature = "experimental-distributed")]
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

#[cfg(feature = "experimental-distributed")]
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

#[test]
fn test_concurrent_wal_write() {
    println!("Phase 1");
    let dir = tempdir::TempDir::new("test-wal").unwrap();
    let layout = WalLayout {
        frag_size: 512,
        max_maps: 4,
        direct_io: false,
        wal_file_size: 10 << 12,
        kind: WalKind::Replay,
        label: WalKind::Replay.name().to_string(),
        random_maps: false,
    };
    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let wal_writer = wal.wal_iterator_for_writer(0).unwrap().into_writer(None);
    let wal_writer = Arc::new(wal_writer);
    let threads = 8u64;
    let writes_per_thread = 256u64;
    let mut all_writes = HashSet::new();
    let mut jhs = Vec::with_capacity(threads as usize);
    for thread in 0..threads {
        all_writes.extend((0..writes_per_thread).map(|w| (thread << 16) + w));
        let wal_writer = wal_writer.clone();
        let jh = thread::spawn(move || {
            for write in 0..writes_per_thread {
                let value = (thread << 16) + write;
                let write = PreparedWalWrite::new(&value);
                wal_writer.write(&write).unwrap();
            }
        });
        jhs.push(jh);
    }
    for jh in jhs {
        jh.join().unwrap();
    }
    drop(wal_writer);
    drop(wal);
    println!("Phase 2");
    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let mut iterator = wal.wal_iterator_for_scan(0).unwrap();
    while let Ok((_, value)) = iterator.next() {
        let value = u64::from_be_bytes(value[..].try_into().unwrap());
        if !all_writes.remove(&value) {
            panic!("Value {value} was in wal but was not written")
        }
    }
    assert!(
        all_writes.is_empty(),
        "Some writes not found in wal({})",
        all_writes.len()
    )
}

#[test]
fn test_position() {
    let mut buf = BytesMut::new();
    WalPosition::TEST.write_to_buf(&mut buf);
    let bytes: bytes::Bytes = buf.into();
    let mut buf = bytes.as_ref();
    let position = WalPosition::read_from_buf(&mut buf);
    assert_eq!(position, WalPosition::TEST);
}

/// Test that the wal file is resized correctly when the file is corrupted in such a way that
/// the file length is not a multiple of the frag size.
#[test]
fn test_wal_tracker_integration() {
    let dir = tempdir::TempDir::new("test_wal_tracker").unwrap();
    let layout = WalLayout {
        frag_size: 1024,
        max_maps: 16,
        direct_io: false,
        wal_file_size: 10 << 12,
        kind: WalKind::Replay,
        label: WalKind::Replay.name().to_string(),
        random_maps: false,
    };
    let wal = Wal::open(dir.path(), layout, Metrics::new()).unwrap();
    let wal_iterator = wal.wal_iterator_for_writer(0).unwrap();
    let writer = wal_iterator.into_writer(None);

    // Write some data and get a guard
    let data = vec![1, 2, 3, 4, 5];
    let prepared_write = PreparedWalWrite::new(&data);
    let guard = writer.write(&prepared_write).unwrap();
    let guard_position = *guard.wal_position();

    // Wait a bit to let any immediate processing settle
    std::thread::sleep(std::time::Duration::from_millis(10));

    // Get initial last_processed from the writer
    let initial_last_processed = writer.last_processed();

    // Initial last_processed should be less than or equal to guard position
    assert!(
        initial_last_processed.as_u64() <= guard_position.offset(),
        "initial last_processed ({}) should be <= guard position ({})",
        initial_last_processed.as_u64(),
        guard_position.offset()
    );

    // Drop the guard
    drop(guard);
    std::thread::sleep(std::time::Duration::from_millis(20));

    // Check that last_processed is greater than the guard position
    let final_last_processed = writer.last_processed();
    assert!(
        final_last_processed.as_u64() > guard_position.offset(),
        "final last_processed ({}) should be > guard position ({})",
        final_last_processed.as_u64(),
        guard_position.offset()
    );
}

#[test]
fn test_wal_resize() {
    let dir = tempdir::TempDir::new("test_wal_resize").unwrap();
    let file_path = dir.path().join("wal_0000000000000000");
    let frag_size = 512;
    let layout = WalLayout {
        frag_size,
        max_maps: 3,
        direct_io: false,
        wal_file_size: 10 << 12,
        kind: WalKind::Replay,
        label: WalKind::Replay.name().to_string(),
        random_maps: false,
    };

    // Write an entry into the WAL and extract just the position (not the guard)
    let position = {
        let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
        let writer = wal.wal_iterator_for_writer(0).unwrap().into_writer(None);
        writer
            .write(&PreparedWalWrite::new(&vec![1, 2, 3]))
            .unwrap()
            .into_wal_position()
    };
    // Guard dropped immediately above, WalWriter drops here and joins background threads

    // Corrupt the file length
    let file = OpenOptions::new().write(true).open(&file_path).unwrap();
    let len = file.metadata().unwrap().len();
    file.set_len(len - frag_size / 2).unwrap();
    assert_ne!(file.metadata().unwrap().len() % frag_size, 0);

    // Re-open the WAL and ensure it resizes correctly
    let wal = Wal::open(dir.path(), layout, Metrics::new()).unwrap();
    let data = wal.read(position).unwrap();
    assert_eq!(&[1, 2, 3], data.1.unwrap().as_ref());
    assert_eq!(file.metadata().unwrap().len() % frag_size, 0);
}

#[test]
fn test_multi_file_wal() {
    let dir = tempdir::TempDir::new("test-multi-file-wal").unwrap();
    let layout = WalLayout {
        frag_size: 1024,
        max_maps: 3,
        direct_io: false,
        wal_file_size: 8192,
        kind: WalKind::Replay,
        label: WalKind::Replay.name().to_string(),
        random_maps: false,
    };
    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let writer = wal.wal_iterator_for_writer(0).unwrap().into_writer(None);
    for i in 0..100 {
        let mut data = vec![0; 256];
        data[0] = i as u8;
        writer.write(&PreparedWalWrite::new(&data)).unwrap();
    }

    // Check that multiple WAL files were created
    let wal_files = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            let name = path.file_name()?.to_str()?;
            if name.starts_with("wal_") {
                Some(name.to_string())
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(wal_files.len(), 5);

    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let mut wal_iterator = wal.wal_iterator_for_scan(0).unwrap();

    for i in 0..100 {
        let (_, data) = wal_iterator.next().unwrap();
        assert!(data[0] == i as u8 && data.len() == 256);
    }
}

#[test]
fn test_wal_random_reader_at() {
    use rand::{Rng, SeedableRng};

    let dir = tempdir::TempDir::new("test-wal-random-reader").unwrap();
    let layout = WalLayout {
        frag_size: 4096, // 4KB as requested
        max_maps: 16,
        direct_io: false,
        wal_file_size: 1024 << 12, // 4MB to handle 1000 writes
        kind: WalKind::Replay,
        label: WalKind::Replay.name().to_string(),
        random_maps: false,
    };

    let wal = Arc::new(Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap());
    let writer = wal.wal_iterator_for_writer(0).unwrap().into_writer(None);

    // Use a seeded RNG for reproducibility
    let mut rng = rand::rngs::StdRng::seed_from_u64(42);

    // Store written data and their positions for verification
    let mut written_data: Vec<(WalPosition, Vec<u8>)> = Vec::new();

    // Write 1000 random-sized values
    for i in 0..1000 {
        let size = rng.gen_range(0..=1024);
        let mut data = vec![0u8; size];
        rng.fill(&mut data[..]);

        // Also add a marker at the beginning to help with debugging
        if size >= 4 {
            data[0..4].copy_from_slice(&(i as u32).to_le_bytes());
        }

        let prepared = PreparedWalWrite::new(&data);
        let guard = writer.write(&prepared).unwrap();
        let pos = *guard.wal_position();

        written_data.push((pos, data));
    }

    // Now read each position with random offsets
    for (i, (pos, original_data)) in written_data.iter().enumerate() {
        // Skip if the data is empty
        if original_data.is_empty() {
            continue;
        }

        // Generate a random offset within the data
        let max_offset = original_data.len();
        let random_offset = rng.gen_range(0..max_offset);

        // Read using random_reader_at
        let reader = wal.random_reader_at(*pos, random_offset).unwrap();

        // Extract the data from the reader using the RandomRead trait
        use crate::lookup::RandomRead;
        let len = reader.len();
        let read_data = reader.read(0..len).to_vec();

        // Verify the read data matches the original data from the offset
        let expected_data = &original_data[random_offset..];
        assert_eq!(
            read_data.as_slice(),
            expected_data,
            "Entry {}: Data mismatch at offset {}. Size was {}",
            i,
            random_offset,
            original_data.len()
        );
    }

    // Also test reading the full data (offset 0) for a subset of entries
    for (i, (pos, original_data)) in written_data.iter().enumerate() {
        if original_data.is_empty() {
            continue;
        }

        let reader = wal.random_reader_at(*pos, 0).unwrap();
        use crate::lookup::RandomRead;
        let read_data = reader.read(0..reader.len()).to_vec();

        assert_eq!(
            read_data.as_slice(),
            original_data.as_slice(),
            "Entry {} (full read): Data mismatch",
            i
        );
    }
}

#[test]
fn test_writer_after() {
    let dir = tempdir::TempDir::new("test-writer-after").unwrap();
    let layout = WalLayout {
        frag_size: 4096,
        max_maps: 16,
        direct_io: false,
        wal_file_size: 1024 << 12, // 4MB
        kind: WalKind::Replay,
        label: WalKind::Replay.name().to_string(),
        random_maps: false,
    };

    let pos1 = {
        let wal = Arc::new(Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap());
        let writer = wal.writer_after(None).unwrap();
        writer
            .write(&PreparedWalWrite::new(&vec![1, 2, 3]))
            .unwrap()
            .into_wal_position()
    };

    let pos2 = {
        let wal = Arc::new(Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap());
        let writer = wal.writer_after(Some(pos1)).unwrap();
        writer
            .write(&PreparedWalWrite::new(&vec![4, 5, 6]))
            .unwrap()
            .into_wal_position()
    };

    let wal = Arc::new(Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap());
    assert_eq!(&[1, 2, 3], wal.read(pos1).unwrap().1.unwrap().as_ref());
    assert_eq!(&[4, 5, 6], wal.read(pos2).unwrap().1.unwrap().as_ref());
}

/// Fills `frags` fragments of a fresh WAL with 4 entries of `payload`
/// bytes each and returns their positions. With `payload` 200 an entry
/// occupies 208 bytes and the fourth leaves 192 bytes of slack in a
/// 1024-byte fragment; with 248 the four entries fill it exactly, so the
/// next write starts on the fragment boundary.
fn fill_fragments(
    dir: &Path,
    layout: &WalLayout,
    frags: u64,
    payload: usize,
) -> Vec<WalPosition> {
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
        random_maps: false,
    }
}

/// Read type a partial (index lookup style) read of `pos` takes.
fn lookup_type(wal: &Wal, pos: WalPosition) -> ReadType {
    wal.random_reader_at(pos, 0).unwrap().read_type()
}

/// Read type a whole-frame copy of `pos` takes.
fn load_type(wal: &Wal, pos: WalPosition) -> ReadType {
    wal.read(pos).unwrap().0
}

/// Blocks until the mapper thread has processed every message the
/// writer's tracker has produced so far (fragment finalizations included).
fn mapper_barrier(writer: &WalWriter) {
    writer.wal_tracker_barrier();
    // `gc(0)` deletes nothing and round-trips through the mapper thread
    // behind everything already queued to it.
    writer.gc(0).unwrap();
}

#[test]
fn test_writer_after_premapped() {
    let dir = tempdir::TempDir::new("test-writer-after-premapped").unwrap();
    // writer's fragment + 2 lookahead + room for 2 historical maps
    let layout = index_layout(5, 10 << 12);
    let positions = fill_fragments(dir.path(), &layout, 8, 200);
    let frag = |pos: &WalPosition| layout.locate(pos.offset()).0.as_u64();
    let in_frag = |f: u64| *positions.iter().find(|p| frag(p) == f).unwrap();
    let last = *positions.last().unwrap();
    assert_eq!(frag(&last), 7);

    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    // Live positions in fragments 0, 2, 5 and in the writer's own
    // fragment 7. Budget is 2, so the two most recent historical
    // fragments (5 and 2) get mapped; 0 does not, and 3 has no live data.
    let writer = wal
        .writer_after_premapped(Some(last), [in_frag(0), in_frag(2), in_frag(5), in_frag(7)])
        .unwrap();
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(7)));
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(5)));
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(2)));
    assert_eq!(ReadType::Syscall, lookup_type(&wal, in_frag(0)));
    assert_eq!(ReadType::Syscall, lookup_type(&wal, in_frag(3)));
    // Whole-frame copies bypass the lazily faulted historical maps but
    // still use the writer's pre-faulted one.
    assert_eq!(ReadType::Mapped, load_type(&wal, in_frag(7)));
    assert_eq!(ReadType::Syscall, load_type(&wal, in_frag(5)));
    assert_eq!(ReadType::Syscall, load_type(&wal, in_frag(2)));
    // Every path returns the same bytes.
    for (i, p) in positions.iter().enumerate() {
        assert_eq!(
            &[i as u8; 200][..],
            wal.read(*p).unwrap().1.unwrap().as_ref()
        );
        let reader = wal.random_reader_at(*p, 0).unwrap();
        assert_eq!(&[i as u8; 200][..], reader.read(0..reader.len()).as_ref());
    }

    // The writer still lands in fragment 7 for the first write (there
    // is room for one more entry), so reads of it are mapped.
    let pos = writer
        .write(&PreparedWalWrite::new(&vec![91u8; 100]))
        .unwrap()
        .into_wal_position();
    assert_eq!(frag(&pos), 7);
    assert_eq!(ReadType::Mapped, load_type(&wal, pos));
    assert_eq!(&[91u8; 100][..], wal.read(pos).unwrap().1.unwrap().as_ref());

    // Crossing into fragment 8 finalizes 7; the mapper then maps 10 and,
    // with 6 maps over a budget of 5, evicts the oldest historical map
    // (fragment 2). Fragment 5 stays mapped.
    let pos = writer
        .write(&PreparedWalWrite::new(&vec![92u8; 200]))
        .unwrap()
        .into_wal_position();
    assert_eq!(frag(&pos), 8);
    mapper_barrier(&writer);
    assert_eq!(ReadType::Syscall, lookup_type(&wal, in_frag(2)));
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(5)));
    assert_eq!(&[92u8; 200][..], wal.read(pos).unwrap().1.unwrap().as_ref());
}

#[test]
fn test_writer_after_premapped_no_budget() {
    let dir = tempdir::TempDir::new("test-writer-after-premapped-nb").unwrap();
    // writer's fragment + 2 lookahead: nothing left for history
    let layout = index_layout(3, 10 << 12);
    let positions = fill_fragments(dir.path(), &layout, 3, 200);
    let last = *positions.last().unwrap();
    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let _writer = wal
        .writer_after_premapped(Some(last), positions.iter().copied())
        .unwrap();
    assert_eq!(ReadType::Syscall, lookup_type(&wal, positions[0]));
    assert_eq!(ReadType::Syscall, lookup_type(&wal, positions[4]));
    assert_eq!(ReadType::Mapped, lookup_type(&wal, last));
}

#[test]
fn test_writer_after_premapped_skips_deleted_files() {
    let dir = tempdir::TempDir::new("test-writer-after-premapped-gc").unwrap();
    // 4 fragments per file
    let layout = index_layout(5, 4096);
    let positions = fill_fragments(dir.path(), &layout, 12, 200);
    let frag = |pos: &WalPosition| layout.locate(pos.offset()).0.as_u64();
    let in_frag = |f: u64| *positions.iter().find(|p| frag(p) == f).unwrap();
    let last = *positions.last().unwrap();
    assert_eq!(frag(&last), 11);
    // Sparse GC removed the middle file (fragments 4..8).
    std::fs::remove_file(layout.wal_file_name(dir.path(), WalFileId(1))).unwrap();

    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    // Candidates are visited newest first: 9 is mapped, 6 sits in the
    // deleted file and is skipped without consuming budget, so 1 is
    // mapped as well.
    let writer = wal
        .writer_after_premapped(Some(last), [in_frag(1), in_frag(6), in_frag(9)])
        .unwrap();
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(9)));
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(1)));
    assert!(!wal.is_reachable(in_frag(6)));
    assert!(wal.read(in_frag(6)).unwrap().1.is_none());
    let pos = writer
        .write(&PreparedWalWrite::new(&vec![7u8; 100]))
        .unwrap()
        .into_wal_position();
    assert_eq!(&[7u8; 100][..], wal.read(pos).unwrap().1.unwrap().as_ref());
}

/// A writer whose restored position is exactly a fragment start
/// finalizes the fragment below it on its first write. Here that
/// fragment is a premapped read-only map, which must not be treated as
/// a finalized writer fragment: no extra lookahead map, no eviction.
#[test]
fn test_writer_after_premapped_at_fragment_boundary() {
    let dir = tempdir::TempDir::new("test-writer-after-premapped-boundary").unwrap();
    let layout = index_layout(5, 10 << 12);
    let positions = fill_fragments(dir.path(), &layout, 4, 248);
    let frag = |pos: &WalPosition| layout.locate(pos.offset()).0.as_u64();
    let in_frag = |f: u64| *positions.iter().find(|p| frag(p) == f).unwrap();
    let last = *positions.last().unwrap();
    assert_eq!(frag(&last), 3);
    assert_eq!(layout.next_after_wal_position(last), 4 * 1024);

    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let writer = wal
        .writer_after_premapped(Some(last), [in_frag(1), in_frag(3)])
        .unwrap();
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(1)));
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(3)));

    // The first write lands at the start of fragment 4 and finalizes 3.
    let pos = writer
        .write(&PreparedWalWrite::new(&vec![1u8; 200]))
        .unwrap()
        .into_wal_position();
    assert_eq!(pos.offset(), 4 * 1024);
    mapper_barrier(&writer);
    // Lookahead is still fragments 5 and 6, and neither historical map
    // was evicted to make room for a third.
    assert!(wal.get_map(MapId::new(6)).is_some());
    assert!(wal.get_map(MapId::new(7)).is_none());
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(1)));
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(3)));
    assert_eq!(&[1u8; 200][..], wal.read(pos).unwrap().1.unwrap().as_ref());
}

#[test]
#[should_panic(expected = "read-only premapped fragment")]
fn test_into_writer_rejects_start_in_premapped_fragment() {
    let dir = tempdir::TempDir::new("test-into-writer-premapped").unwrap();
    let layout = index_layout(5, 10 << 12);
    let positions = fill_fragments(dir.path(), &layout, 4, 200);
    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let start = layout.next_after_wal_position(*positions.last().unwrap());
    let mut iterator = wal.wal_iterator_for_writer(start).unwrap();
    // positions[4] is in fragment 1.
    assert_eq!(1, iterator.premap_live_fragments([positions[4]]).unwrap());
    let _writer = iterator.into_writer(Some(positions[4].offset()));
}

/// A file truncated below a fragment the control region still
/// references is corruption; premapping must not grow it back with
/// zeros, which would turn loud read failures into silent misses.
#[test]
fn test_writer_after_premapped_skips_short_files() {
    let dir = tempdir::TempDir::new("test-writer-after-premapped-short").unwrap();
    // 4 fragments per file
    let layout = index_layout(5, 4096);
    let positions = fill_fragments(dir.path(), &layout, 12, 200);
    let frag = |pos: &WalPosition| layout.locate(pos.offset()).0.as_u64();
    let in_frag = |f: u64| *positions.iter().find(|p| frag(p) == f).unwrap();
    let last = *positions.last().unwrap();
    // Cut the middle file (fragments 4..8) down to fragments 4 and 5.
    let short_file = layout.wal_file_name(dir.path(), WalFileId(1));
    OpenOptions::new()
        .write(true)
        .open(&short_file)
        .unwrap()
        .set_len(2048)
        .unwrap();

    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    // Budget 2, newest first: 9 is mapped, 6 is skipped because its file
    // ends before it, so 5 is mapped as well.
    let _writer = wal
        .writer_after_premapped(Some(last), [in_frag(5), in_frag(6), in_frag(9)])
        .unwrap();
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(9)));
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(5)));
    assert_eq!(ReadType::Syscall, lookup_type(&wal, in_frag(6)));
    assert_eq!(2048, std::fs::metadata(&short_file).unwrap().len());
}

/// Sparse GC must not be held up by read-only premapped maps: deleting a
/// file drops its historical maps instead of skipping the file, while a
/// file with a writeable map is still skipped.
#[test]
fn test_delete_files_drops_premapped_maps() {
    let dir = tempdir::TempDir::new("test-delete-files-premapped").unwrap();
    // 4 fragments per file
    let layout = index_layout(5, 4096);
    let positions = fill_fragments(dir.path(), &layout, 12, 200);
    let frag = |pos: &WalPosition| layout.locate(pos.offset()).0.as_u64();
    let in_frag = |f: u64| *positions.iter().find(|p| frag(p) == f).unwrap();
    let last = *positions.last().unwrap();
    assert_eq!(frag(&last), 11);

    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let writer = wal
        .writer_after_premapped(Some(last), [in_frag(1), in_frag(5)])
        .unwrap();
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(1)));
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(5)));

    // File 0 only has a premapped map: it goes, and the map with it.
    writer.delete_files(vec![WalFileId(0)]).unwrap();
    assert!(!wal.file_ids().contains(&WalFileId(0)));
    assert!(!wal.is_reachable(in_frag(1)));
    assert!(wal.read(in_frag(1)).unwrap().1.is_none());
    assert_eq!(ReadType::Mapped, lookup_type(&wal, in_frag(5)));

    // File 2 holds the writer's fragment 11 and stays.
    writer.delete_files(vec![WalFileId(2)]).unwrap();
    assert!(wal.file_ids().contains(&WalFileId(2)));
    assert_eq!(ReadType::Mapped, lookup_type(&wal, last));
    let pos = writer
        .write(&PreparedWalWrite::new(&vec![9u8; 100]))
        .unwrap()
        .into_wal_position();
    assert_eq!(&[9u8; 100][..], wal.read(pos).unwrap().1.unwrap().as_ref());
}

/// The fragments replay maps below the writer's start are never written,
/// so they must not hold their files back from GC: a prefix GC deletes
/// every file below the watermark instead of skipping the replayed files
/// and deleting the finalized ones above them.
#[test]
fn test_gc_after_replay_deletes_whole_prefix() {
    let start = gc_after_replay_deletes_whole_prefix(256, 5 * 1024 + 300);
    assert!(
        start > 5 * 1024 && start < 6 * 1024,
        "writer starts at {start}"
    );
}

/// As above with the writer starting on the first byte of fragment 6:
/// fragment 5 is finalized by the writer's first write.
#[test]
fn test_gc_after_replay_deletes_whole_prefix_at_fragment_boundary() {
    // Frames of 256 bytes with their header: four per fragment.
    let start =
        gc_after_replay_deletes_whole_prefix(256 - CrcFrame::CRC_HEADER_LENGTH, 6 * 1024);
    assert_eq!(start, 6 * 1024);
}

/// Returns the position the writer started at after replay.
fn gc_after_replay_deletes_whole_prefix(payload_len: usize, first_run_end: u64) -> u64 {
    let dir = tempdir::TempDir::new("test-gc-after-replay").unwrap();
    // 2 fragments per file; the map window spans 4 files.
    let layout = WalLayout {
        frag_size: 1024,
        max_maps: 8,
        direct_io: false,
        wal_file_size: 2048,
        kind: WalKind::Replay,
        label: WalKind::Replay.name().to_string(),
        random_maps: false,
    };
    let data = vec![7u8; payload_len];
    let end = {
        let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
        let writer = wal.wal_iterator_for_writer(0).unwrap().into_writer(None);
        while writer.position() < first_run_end {
            writer.write(&PreparedWalWrite::new(&data)).unwrap();
        }
        writer.position()
    };

    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let mut iterator = wal.wal_iterator_for_writer(0).unwrap();
    while iterator.next().is_ok() {}
    // Replay mapped fragments 0-5 (and 6, empty, at the boundary).
    let writer = iterator.into_writer(None);
    let start = writer.position();
    assert_eq!(start, end);
    // Into fragment 8 (file 4): fragments 5-7 are finalized, the
    // replayed fragments 3 and 4 (files 1 and 2) are still mapped.
    while writer.position() < 8 * 1024 + 300 {
        writer.write(&PreparedWalWrite::new(&data)).unwrap();
    }
    writer.wal_tracker_barrier();
    writer.gc(4 * 2048).unwrap();
    let ids: Vec<u64> = wal.file_ids().iter().map(|id| id.0).collect();
    assert_eq!(ids, vec![4, 5]);
    start
}

#[track_caller]
fn assert_bytes(e: &[u8], v: Result<(WalPosition, Bytes), WalError>) -> WalPosition {
    let v = v.expect("Expected value, got nothing");
    assert_eq!(e, v.1.as_ref());
    v.0
}

impl IntoBytesFixed for u64 {
    fn len(&self) -> usize {
        8
    }

    fn write_into_bytes(&self, buf: &mut BytesMut) {
        buf.put_u64(*self)
    }
}
