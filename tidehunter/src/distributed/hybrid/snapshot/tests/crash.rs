//! A crash between the region's rename and its directory sync.

use super::*;

/// Copies a directory tree (files only), the way a crash freezes what is on
/// disk at one instant.
fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).expect("create crash state directory");
    for entry in std::fs::read_dir(from).expect("read state directory") {
        let entry = entry.expect("directory entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("entry type").is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).expect("copy state file");
        }
    }
}

impl Fixture {
    /// Opens a table on a frozen copy of another table's directory, with the
    /// same cut sources and index configuration.
    fn adopt(&self, dir: tempdir::TempDir) -> Fixture {
        let table = Arc::new(
            HybridTable::open(
                dir.path(),
                self.shape.clone(),
                &self.config,
                self.cuts.clone(),
                Metrics::new(),
                &[0, 1],
            )
            .expect("open crash state"),
        );
        Fixture {
            dir,
            table,
            cuts: self.cuts.clone(),
            config: self.config.clone(),
            shape: self.shape.clone(),
        }
    }
}

/// Every file under `dir`, relative to it.
fn files_under(dir: &std::path::Path) -> std::collections::BTreeSet<std::path::PathBuf> {
    fn walk(
        root: &std::path::Path,
        dir: &std::path::Path,
        files: &mut std::collections::BTreeSet<std::path::PathBuf>,
    ) {
        for entry in std::fs::read_dir(dir).expect("read directory") {
            let entry = entry.expect("directory entry");
            if entry.file_type().expect("entry type").is_dir() {
                walk(root, &entry.path(), files);
            } else {
                files.insert(
                    entry
                        .path()
                        .strip_prefix(root)
                        .expect("under the root")
                        .to_path_buf(),
                );
            }
        }
    }
    let mut files = std::collections::BTreeSet::new();
    walk(dir, dir, &mut files);
    files
}

#[test]
fn a_crash_after_the_region_rename_reopens_in_either_directory_state() {
    // Between the rename of the new region and the directory sync that makes the
    // new name durable, a crash can reopen either the previous region or the new
    // one, and the pass has not yet unlinked the index files only the previous
    // region references. The hook freezes the directory at exactly that instant;
    // the two reopen states are the frozen directory as is (new region present)
    // and the same directory with the previous region restored (old region
    // present). The production line under test is the order in
    // `rebuild_control_region`: `region.store(..)` precedes
    // `index_writer.delete_files(to_delete)`.
    //
    // The control only has teeth if the pass really unlinks something, so the
    // index WAL uses one-fragment files and the test keeps running passes until
    // one removes an index file, then freezes that pass. Moving `delete_files`
    // above `store` makes the frozen directory lack the blob's file, and the old
    // region's `indexed(previous)` below then fails to load it (the negative
    // control to run at integration; it has not been run against the real table).
    //
    // Both states reopen with the cuts at the pass's head and no owners, so the
    // put the new region does not cover is not recovered here: replay after a
    // crash is the owners-level test (S12), not this fixture.
    // One-fragment index WAL files roll quickly. Two repeatedly overwritten
    // keys keep the cell blobs small; auto-sharding is not required here.
    let frag_size = 4096;
    let fixture = Fixture::with_shape(
        "hybrid-snapshot-rename-cut",
        HybridIndexConfig {
            snapshot_unload_threshold: 0,
            frag_size,
            wal_file_size: frag_size,
            ..HybridIndexConfig::default()
        },
        two_cell_shape(),
    );
    let index_files = |fixture: &Fixture| -> std::collections::BTreeSet<_> {
        fixture
            .table
            .loader()
            .index_wal()
            .file_ids()
            .into_iter()
            .collect()
    };
    let region_path = fixture.table.region().lock().path().to_path_buf();
    let region_name = region_path
        .file_name()
        .expect("region file name")
        .to_owned();

    // Two keys in two different cells, rewritten at every version: each cell
    // blob stays a few dozen bytes, so the 4 KiB index WAL rolls past a
    // referenced file long before a blob could outgrow a fragment. The property
    // under test: the
    // crash point is the instant after the region rename and before the unlink,
    // the two directory states are the frozen directory (new region) and the
    // same directory with the previous region restored, both must reopen, and
    // the pass must really unlink a file the previous region references. That
    // needs at least two stored passes across an index-file roll: the loop runs
    // until one pass unlinks such a file, and fails if none does within 120
    // passes.
    const ROLL_KEYS: [u8; 2] = [0, 255];
    assert_ne!(
        fixture.cell_of(ROLL_KEYS[0]),
        fixture.cell_of(ROLL_KEYS[1]),
        "premise: the two roll keys are in different cells"
    );
    let mut previous = 1;
    fixture.put_key(previous, ROLL_KEYS[1], 128);
    fixture.advance(previous + 1);
    let first = rebuild_control_region(&fixture.table, false, None, &[], &[], |_| Ok(true))
        .expect("first pass");
    assert!(first.stored);

    let mut crash = None;
    for _ in 0..120 {
        let sequence = previous + 2;
        // Alternate the two cells: one pass rewrites one cell, so the other
        // cell's blob sits in an older file that the rewritten cell's previous
        // blob may share, and the pass can unlink a file the previous region
        // references once the WAL rolled between the two.
        let roll_key = ROLL_KEYS[(sequence / 2 % 2) as usize];
        fixture.put_key(sequence, roll_key, 128);
        fixture.advance(sequence + 1);
        let old_region = std::fs::read(&region_path).expect("previous region");
        let indexed_old = fixture.indexed_key(roll_key);
        let files_before = index_files(&fixture);
        // The index WAL files the previous (currently stored) region references,
        // collected the way `rebuild_control_region` collects live files. Reading
        // the region, not opening a broken directory, keeps this deterministic.
        let layout = fixture.table.loader().index_wal().layout();
        let depends_on: std::collections::BTreeSet<_> =
            HybridRegionStore::read(&region_path)
                .expect("read the stored region")
                .expect("a region is stored")
                .region
                .snapshot()
                .iter_valid_val_positions()
                .map(|position| layout.locate_file(position.offset()))
                .collect();
        let frozen = tempdir::TempDir::new("hybrid-snapshot-rename-frozen").expect("frozen dir");
        let live = fixture.dir.path().to_path_buf();
        let frozen_path = frozen.path().to_path_buf();
        fixture
            .table
            .region()
            .lock()
            .set_after_rename_hook(Box::new(move || copy_dir(&live, &frozen_path)));
        let pass = rebuild_control_region(&fixture.table, false, None, &[], &[], |_| Ok(true))
            .expect("pass");
        assert!(pass.stored);
        assert_eq!(pass.cut, version(sequence + 1));
        let removed: std::collections::BTreeSet<_> = files_before
            .difference(&index_files(&fixture))
            .copied()
            .collect();
        // Only a pass that unlinks a file the previous region references proves
        // the ordering: a file can outlive a pass because of the
        // `pre_snapshot_file` cutoff, and unlinking one the previous region never
        // named would leave state 2 passing with nothing at stake.
        if removed.is_disjoint(&depends_on) || indexed_old.is_none() {
            previous = sequence;
            continue;
        }
        let layout = fixture.table.loader().index_wal().layout();
        let unlinked_names: std::collections::BTreeSet<_> = removed
            .iter()
            .filter_map(|id| {
                layout
                    .wal_file_name(std::path::Path::new(""), *id)
                    .file_name()
                    .map(std::ffi::OsStr::to_owned)
            })
            .collect();
        crash = Some((
            frozen,
            old_region,
            indexed_old,
            previous,
            sequence,
            roll_key,
            unlinked_names,
        ));
        break;
    }
    let (frozen, old_region, indexed_old, previous, sequence, roll_key, unlinked_names) = crash.expect(
        "no pass unlinked an index file the previous region references: the index WAL never rolled",
    );
    assert!(
        indexed_old.is_some(),
        "the previous region must cover its put, or state 2 would pass on None == None"
    );
    // The frozen directory holds every file the finished pass dropped from the
    // index WAL (checked by name, because the unlink itself is the background
    // unlinker's and may or may not have run by now).
    let frozen_names: std::collections::BTreeSet<_> = files_under(frozen.path())
        .iter()
        .filter_map(|path| path.file_name().map(std::ffi::OsStr::to_owned))
        .collect();
    assert!(
        !unlinked_names.is_empty() && unlinked_names.is_subset(&frozen_names),
        "the frozen directory must still hold the files the pass removed: removed {unlinked_names:?}, frozen {frozen_names:?}"
    );

    // Build the second state from the frozen bytes before anything opens them:
    // opening a table may itself touch the directory.
    let old_dir = tempdir::TempDir::new("hybrid-snapshot-rename-old").expect("old dir");
    copy_dir(frozen.path(), old_dir.path());
    std::fs::write(old_dir.path().join(&region_name), &old_region).expect("restore old region");

    // State 1: the new name made it to disk.
    let new_present = fixture.adopt(frozen);
    assert_eq!(new_present.table.stored_cut(), version(sequence + 1));
    // The two regions differ in the batch that wrote `roll_key`: the new region
    // names the put of this pass, the previous one an older put. Plain presence
    // would be true in both states.
    let new_batch = new_present
        .indexed_key(roll_key)
        .map(|position| position.batch());
    assert_eq!(
        new_batch,
        Some(version(sequence)),
        "the new region must serve the put it covered"
    );
    assert_ne!(
        indexed_old.as_ref().map(|position| position.batch()),
        new_batch,
        "premise: the two regions name different batches for the key"
    );

    // State 2: the rename was lost, so the previous region is what reopens, and
    // the file only it references must still be there.
    let old_present = fixture.adopt(old_dir);
    assert_eq!(old_present.table.stored_cut(), version(previous + 1));
    assert_eq!(
        old_present.indexed_key(roll_key),
        indexed_old,
        "the previous region must still serve what it covered"
    );
}
