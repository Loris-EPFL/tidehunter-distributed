//! Index blobs in the index WAL: their tag, their readers and load errors.

use super::*;

/// Two keyspaces of the same key size: one table, one index WAL.
fn two_keyspace_table(dir: &tempdir::TempDir, cuts: &CutSources) -> HybridTable {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("first", 4, 1, KeyType::uniform(1));
    builder.add_key_space("second", 4, 1, KeyType::uniform(1));
    HybridTable::open(
        dir.path(),
        Arc::new(builder.build()),
        &HybridIndexConfig::for_tests(),
        cuts.clone(),
        Metrics::new(),
        &[0, 1],
    )
    .expect("open table")
}

/// (a)+(b)+(c): flush a cell of each keyspace, then
/// * the raw frame is `[WAL_ENTRY_INDEX = 2][keyspace id][blob]`, the blob a
///   whole number of `(key + 48 B position)` elements;
/// * `load` returns the same rows (same physical address and CRC) per keyspace;
/// * `index_reader` (random reads, prefix skipped) finds every key at the same
///   position, and misses an absent key: the lazy-read consumer
///   (`LargeTable::lookup_disk_levels` calls exactly this `lookup_unloaded`).
///
/// Negative control (mutation run): hand the raw frame to `deserialize_index`
/// in `HybridLoader::load`: the table decode panics with "fixed-size index blob
/// length 54 is not a multiple of element size 52" (one entry).
#[test]
fn a_flushed_cell_loads_back_through_the_real_index_wal_and_agrees_with_the_reader() {
    let dir = tempdir::TempDir::new("hybrid-loader-roundtrip").expect("scratch directory");
    let cuts = CutSources::new(1);
    let table = two_keyspace_table(&dir, &cuts);
    let loader = table.loader();
    let spaces: Vec<_> = table.shape().iter_ks().collect();
    assert_eq!(spaces.len(), 2);
    for (index, desc) in spaces.into_iter().enumerate() {
        let ks = desc.id();
        for entries in [1u8, 2, 5] {
            let mut data = IndexTable::<VersionPosition>::default();
            let mut expected = Vec::new();
            for key in 1..=entries {
                let written = varied(
                    10 + u64::from(key) + 100 * index as u64,
                    1_000 * u64::from(key) + 100_000 * index as u64,
                    u32::from(key) * 7,
                );
                let key = Bytes::copy_from_slice(&[key; 4]);
                data.insert(key.clone(), written);
                expected.push((key, written));
            }
            let at = loader.flush(ks, &data).expect("write the index frame");

            let (_, frame) = loader.index_wal().read(at).expect("raw frame");
            let frame = frame.expect("the frame is present");
            assert_eq!(frame[0], 2, "WAL_ENTRY_INDEX");
            assert_eq!(frame[1], desc.id().0, "keyspace id");
            // The Header index format puts a fixed header before the elements,
            // and the V5 loader puts its fixed format tag before the body.
            let elements = frame.len()
                - WalEntry::INDEX_PREFIX_SIZE
                - crate::distributed::hybrid::loader::BLOB_TAG_LEN
                - HEADER_SIZE;
            assert_eq!(
                elements % (4 + VersionPosition::LENGTH),
                0,
                "the blob is a header plus whole 52-byte elements"
            );
            assert_eq!(
                elements / (4 + VersionPosition::LENGTH),
                usize::from(entries)
            );

            let loaded = loader.load(desc, at).expect("load the frame");
            assert_rows(&loaded, &expected);

            let reader = loader.index_reader(at).expect("random reader");
            for (key, written) in &expected {
                let found = desc
                    .index_format()
                    .lookup_unloaded_for::<VersionPosition>(desc, &reader, key, table.metrics())
                    .expect("the reader finds the key");
                assert!(found.same_physical(written), "{key:?}: reader {found:?}");
            }
            let absent = [0xEE; 4];
            assert!(
                desc.index_format()
                    .lookup_unloaded_for::<VersionPosition>(desc, &reader, &absent, table.metrics())
                    .is_none()
            );
        }
    }
}

/// A stored index tombstone (what a relocation drop leaves in a cell) survives
/// flush and load: the loaded table keeps it, and its live view omits it.
#[test]
fn a_flushed_tombstone_loads_back_as_a_tombstone() {
    let fixture = Fixture::new("hybrid-loader-tombstone");
    let ks = fixture.ks();
    let desc = fixture.table.ks_desc(ks);
    let loader = fixture.table.loader();
    let mut data = IndexTable::<VersionPosition>::default();
    let put = Bytes::copy_from_slice(&[1; 4]);
    let removed = Bytes::copy_from_slice(&[2; 4]);
    data.insert(put.clone(), position(3, 100));
    data.remove(removed.clone(), position(4, 200));
    let at = loader.flush(ks, &data).expect("write the index frame");
    let loaded = loader.load(desc, at).expect("load the frame");
    assert_eq!(
        loaded.iter_with_tombstones().count(),
        data.iter_with_tombstones().count(),
        "the tombstone is stored"
    );
    assert_eq!(loaded.iter_with_tombstones().count(), 2);
    let live: Vec<_> = loaded.iter().map(|(key, _)| key).collect();
    assert_eq!(live, vec![put], "the live view omits the tombstoned key");
}

/// One flipped byte of a flushed blob is a typed WAL-frame CRC error from the
/// index WAL read and from `load`: never a panic in the index decoder and
/// never a table built from damaged bytes.
#[test]
fn a_damaged_index_frame_is_a_typed_crc_error_not_a_panic() {
    use std::os::unix::fs::FileExt;
    let fixture = Fixture::new("hybrid-loader-crc");
    let ks = fixture.ks();
    let desc = fixture.table.ks_desc(ks);
    let loader = fixture.table.loader();
    let mut data = IndexTable::<VersionPosition>::default();
    data.insert(Bytes::copy_from_slice(&[1; 4]), position(3, 100));
    let at = loader.flush(ks, &data).expect("write the index frame");
    loader.load(desc, at).expect("the intact frame loads");

    let layout = loader.index_wal().layout();
    let file = layout.wal_file_name(
        fixture.dir.path(),
        crate::wal::position::WalFileId::from_u64(at.offset() / layout.wal_file_size),
    );
    let in_file = at.offset() % layout.wal_file_size;
    // Past the 8-byte frame header and the 2-byte entry prefix: inside the blob.
    let target = in_file + 8 + 2 + 3;
    let handle = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&file)
        .expect("the index WAL file");
    let mut byte = [0u8];
    handle
        .read_exact_at(&mut byte, target)
        .expect("read the byte");
    handle
        .write_all_at(&[byte[0] ^ 0xFF], target)
        .expect("flip it");

    assert!(
        loader.index_wal().read(at).is_err(),
        "the WAL read reports the CRC failure as an error"
    );
    let error = loader
        .load(desc, at)
        .expect_err("a damaged frame does not load");
    assert!(error.to_string().contains("index WAL read"), "{error}");
}

/// A frame that is not an index entry of the asked keyspace is a typed error
/// from `load`, never a panic and never bytes handed to the index decoder.
#[test]
fn a_frame_of_another_type_or_keyspace_is_a_typed_load_error() {
    let dir = tempdir::TempDir::new("hybrid-loader-wrong-entry").expect("scratch directory");
    let cuts = CutSources::new(1);
    let table = two_keyspace_table(&dir, &cuts);
    let loader = table.loader();
    let spaces: Vec<_> = table.shape().iter_ks().collect();
    let (first, second) = (spaces[0], spaces[1]);
    // Another entry type.
    let write = PreparedWalWrite::new(&WalEntry::Remove(first.id(), Bytes::from_static(&[7; 12])));
    let at = *loader
        .index_writer()
        .write(&write)
        .expect("write a non-index frame")
        .wal_position();
    let error = loader.load(first, at).expect_err("not an index frame");
    assert!(
        error.to_string().contains("does not hold an index entry"),
        "{error}"
    );
    // An index entry of the other keyspace.
    let mut data = IndexTable::<VersionPosition>::default();
    data.insert(Bytes::copy_from_slice(&[1; 4]), position(3, 100));
    let at = loader
        .flush(second.id(), &data)
        .expect("write the index frame");
    let error = loader.load(first, at).expect_err("another keyspace");
    assert!(
        error.to_string().contains("does not hold an index entry"),
        "{error}"
    );
    loader
        .load(second, at)
        .expect("the owning keyspace loads it");
}

/// The reopened table's cells are unloaded: a relocation view loads one through
/// `HybridLoader::load` from the index WAL the first life wrote.
#[test]
fn a_reopened_cell_loads_its_flushed_entries_through_the_loader() {
    let mut fixture = Fixture::new("hybrid-loader-reopen");
    for (key, sequence, offset) in [(1u8, 2u64, 100u64), (1, 4, 200), (2, 3, 300)] {
        fixture.publish(RecordKind::Put, key, sequence, offset);
    }
    fixture.table.advance_applied(version(5));
    fixture
        .table
        .snapshot_for_relocation(version(5))
        .expect("forced store flushes the cell");
    let ks = fixture.ks();
    fixture.reopen();
    let cell = fixture.table.shape().ks(ks).cell_id(&[1; 4]);
    let view = fixture
        .table
        .relocation_view(ks, &cell, version(6))
        .expect("the reopened cell loads");
    let found: Vec<_> = view
        .iter()
        .map(|(key, found)| (key.to_vec(), found.offset()))
        .collect();
    assert!(
        found.contains(&(vec![1; 4], member_offset(200))),
        "the newer version of key 1 is loaded: {found:?}"
    );
    assert!(
        found.contains(&(vec![2; 4], member_offset(300))),
        "key 2 is loaded: {found:?}"
    );
}

/// D30: native's relocation cutoff (`retain_above_position`) leaves no entry
/// for a key whose live positions all sit below it, so a read at any cut
/// resolves the key absent. A vector that still held the older version would
/// answer a cut between the two versions instead. The tombstone the drop
/// installs still shadows a deeper level and does not hide a later write.
#[test]
fn a_dropped_key_resolves_absent_at_every_cut() {
    let fixture = Fixture::new("hybrid-table-drop-whole-key");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.publish(RecordKind::Put, 1, 4, 300);
    fixture.table.advance_applied(version(5));
    let ks = fixture.ks();
    let cell = fixture.table.shape().ks(ks).cell_id(&[1; 4]);
    assert_eq!(
        fixture.get(1, version(3)).map(|found| found.offset()),
        Some(member_offset(100)),
        "premise: a cut below the latest version resolves the older one",
    );
    fixture
        .table
        .relocation_apply(ks, &cell, RelocationApply::Drop, &[(0, 1, 1000)])
        .expect("drop every entry of the key below the target");
    for cut in [version(3), version(5), version(9)] {
        assert!(
            fixture.get(1, cut).is_none(),
            "cut {cut:?}: a dropped key has no entry at any cut",
        );
    }
    fixture.publish(RecordKind::Put, 1, 10, 1000);
    fixture.table.advance_applied(version(11));
    assert_eq!(
        fixture.get(1, version(11)).map(|found| found.offset()),
        Some(member_offset(1000)),
        "the drop tombstone does not hide a later write",
    );
}

/// Native's relocation cutoff prunes only the L0 it rebuilds, never a deeper
/// level (`flusher.rs` `handle_command`, `RelocationFlush::Cutoff`). A key that
/// lives only in a promoted, unloaded L1 blob therefore stays readable after a
/// relocation pass. The hybrid's `Drop` applies to the cell's in-memory level
/// alone, so it keeps that key too.
///
/// Negative control (mutation run): drop through the cell's disk levels (load
/// L1 into the drop's table) and the key reads absent below.
#[test]
fn a_promoted_cell_is_not_pruned_by_the_drop() {
    let fixture = Fixture::with_config(
        "hybrid-table-drop-promoted",
        HybridIndexConfig {
            // Two rows promote the single cell, and the zero stale window makes
            // the store unload it, so nothing of it is in memory.
            l0_max_entries: Some(1),
            snapshot_unload_threshold: 0,
            ..HybridIndexConfig::for_tests()
        },
    );
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.publish(RecordKind::Put, 2, 2, 200);
    fixture.table.advance_applied(version(3));
    fixture
        .table
        .snapshot_for_relocation(version(3))
        .expect("the store promotes and unloads the cell");
    let ks = fixture.ks();
    let cell = fixture.table.shape().ks(ks).cell_id(&[1; 4]);
    fixture
        .table
        .relocation_apply(ks, &cell, RelocationApply::Drop, &[(0, 1, 1000)])
        .expect("a drop with nothing in the in-memory level");
    for cut in [version(3), version(5)] {
        assert_eq!(
            fixture.get(1, cut).map(|found| found.offset()),
            Some(member_offset(100)),
            "cut {cut:?}: a promoted cell's entry is not pruned by the drop",
        );
    }
}

// ---- V5 per-blob format tag ----

fn blob_tag_bytes(format: u32, position_len: u16, reserved: u16) -> Vec<u8> {
    let mut tag = Vec::with_capacity(crate::distributed::hybrid::loader::BLOB_TAG_LEN);
    tag.extend_from_slice(b"THIX");
    tag.extend_from_slice(&format.to_le_bytes());
    tag.extend_from_slice(&position_len.to_le_bytes());
    tag.extend_from_slice(&reserved.to_le_bytes());
    tag
}

fn write_raw_index_blob(
    table: &HybridTable,
    ks: KeySpace,
    body: Bytes,
) -> crate::wal::position::WalPosition {
    let write = PreparedWalWrite::new(&WalEntry::Index(ks, body));
    let guard = table
        .loader()
        .index_writer()
        .write(&write)
        .expect("write raw index frame");
    *guard.wal_position()
}

#[test]
fn a_flushed_blob_carries_the_v5_tag_and_load_strips_it() {
    let dir = tempdir::TempDir::new("hybrid-blob-tag").expect("scratch directory");
    let cuts = CutSources::new(1);
    let table = two_keyspace_table(&dir, &cuts);
    let desc = table.shape().iter_ks().next().expect("keyspace");
    let ks = desc.id();
    let mut data = IndexTable::<VersionPosition>::default();
    let key = Bytes::copy_from_slice(&[7; 4]);
    let written = varied(11, 1_000, 3);
    data.insert(key.clone(), written);
    let at = table.loader().flush(ks, &data).expect("flush");
    let (_, frame) = table.loader().index_wal().read(at).expect("raw frame");
    let frame = frame.expect("frame present");
    let tag = &frame[WalEntry::INDEX_PREFIX_SIZE
        ..WalEntry::INDEX_PREFIX_SIZE + crate::distributed::hybrid::loader::BLOB_TAG_LEN];
    assert_eq!(
        tag,
        blob_tag_bytes(7, u16::try_from(VersionPosition::LENGTH).expect("len"), 0).as_slice(),
        "the blob carries the format tag after the WAL entry prefix"
    );
    let loaded = table.loader().load(desc, at).expect("load strips the tag");
    assert_rows(&loaded, &[(key, written)]);
}

#[test]
fn an_untagged_or_v4_blob_is_refused_by_load() {
    let dir = tempdir::TempDir::new("hybrid-blob-untagged").expect("scratch directory");
    let cuts = CutSources::new(1);
    let table = two_keyspace_table(&dir, &cuts);
    let desc = table.shape().iter_ks().next().expect("keyspace");
    let ks = desc.id();
    let mut data = IndexTable::<VersionPosition>::default();
    data.insert(Bytes::copy_from_slice(&[7; 4]), varied(11, 1_000, 3));
    let body = desc.index_format().serialize_index_for(&data, desc);
    let at = write_raw_index_blob(&table, ks, body);

    let load_error = table
        .loader()
        .load(desc, at)
        .expect_err("untagged load must fail");
    assert_eq!(
        load_error.kind(),
        std::io::ErrorKind::InvalidData,
        "{load_error}"
    );
    assert!(
        load_error.to_string().contains("no format tag"),
        "{load_error}"
    );
}

#[test]
fn lookup_and_scan_readers_start_at_the_blob_body() {
    // Without the blob cache the reader is the file range; with it, a fill.
    for index_blob_cache_bytes in [None, Some(64 * 1024)] {
        let dir = tempdir::TempDir::new("hybrid-blob-body").expect("scratch directory");
        let cuts = CutSources::new(1);
        let config = HybridIndexConfig {
            frag_size: 4096,
            wal_file_size: 16 * 1024,
            max_maps: 3,
            max_index_maps: Some(3),
            index_blob_cache_bytes,
            index_blob_cache_min_bytes: 1,
            ..HybridIndexConfig::for_tests()
        };
        let table = HybridTable::open(dir.path(), shape(), &config, cuts, Metrics::new(), &[0])
            .expect("open table");
        let desc = table.shape().iter_ks().next().expect("keyspace");
        let ks = desc.id();
        let loader = table.loader();
        let mut data = IndexTable::<VersionPosition>::default();
        data.insert(Bytes::copy_from_slice(&[7; 4]), varied(11, 1_000, 3));
        let at = loader.flush(ks, &data).expect("tagged blob");
        // Move the index writer past the mmap window so the readers take the
        // syscall path.
        let target = 6 * config.frag_size;
        while loader.index_writer().position() < target {
            loader.flush(ks, &data).expect("churn the index window");
        }
        for reader in [
            loader.index_reader(at).expect("lookup reader"),
            loader.index_scan_reader(at).expect("scan reader"),
        ] {
            let found = desc
                .index_format()
                .lookup_unloaded_for::<VersionPosition>(desc, &reader, &[7; 4], table.metrics())
                .expect("the file-backed reader finds its key");
            assert_eq!(found.batch(), version(11), "{index_blob_cache_bytes:?}");
        }
    }
}

/// Lookups do not read the blob tag, so every database that can name an older
/// blob must be refused at open.
#[test]
fn a_database_with_the_pre_v5_blob_format_is_refused_at_open() {
    let fixture = Fixture::new("hybrid-pre-v5-format");
    fixture.publish(RecordKind::Put, 7, 3, 1_000);
    fixture.table.advance_applied(version(4));
    fixture
        .table
        .snapshot_for_relocation(version(4))
        .expect("store the region and its index blobs");
    let Fixture { dir, table, .. } = fixture;
    drop(table);
    let region = dir.path().join(crate::db::CONTROL_REGION_FILE);
    let mut bytes = std::fs::read(&region).expect("the stored region");
    // The header is a u64 sentinel and a u32 version. Version 4 named untagged
    // blobs of 48-byte positions.
    bytes[8..12].copy_from_slice(&4u32.to_le_bytes());
    std::fs::write(&region, bytes).expect("write the old version");

    let error = HybridTable::open(
        dir.path(),
        shape(),
        &HybridIndexConfig::for_tests(),
        CutSources::new(2),
        Metrics::new(),
        &[0, 1],
    )
    .err()
    .expect("a pre-V5 database is refused");
    assert!(
        error.message().contains("has version 4")
            && error.message().contains("load the database again"),
        "{error}"
    );
}

#[test]
fn a_wrong_format_or_position_length_tag_is_refused() {
    let dir = tempdir::TempDir::new("hybrid-blob-wrong-tag").expect("scratch directory");
    let cuts = CutSources::new(1);
    let table = two_keyspace_table(&dir, &cuts);
    let desc = table.shape().iter_ks().next().expect("keyspace");
    let ks = desc.id();
    let mut data = IndexTable::<VersionPosition>::default();
    data.insert(Bytes::copy_from_slice(&[7; 4]), varied(11, 1_000, 3));
    let body = desc.index_format().serialize_index_for(&data, desc);

    let good_len = u16::try_from(VersionPosition::LENGTH).expect("position length");
    let wrong_len = good_len + 1;
    let cases: Vec<(u32, u16, u16, String)> = vec![
        (4, good_len, 0, "format tag is 4".to_owned()),
        (6, good_len, 0, "format tag is 6".to_owned()),
        (7, wrong_len, 0, format!("position length is {wrong_len}")),
        (7, good_len, 1, "reserved bytes are nonzero".to_owned()),
    ];
    for (format, position_len, reserved, needle) in cases {
        let mut tagged = blob_tag_bytes(format, position_len, reserved);
        tagged.extend_from_slice(&body);
        let at = write_raw_index_blob(&table, ks, Bytes::from(tagged));
        let error = table
            .loader()
            .load(desc, at)
            .expect_err("a wrong tag must fail closed");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{error}");
        assert!(error.to_string().contains(&needle), "{error}");
    }
}
