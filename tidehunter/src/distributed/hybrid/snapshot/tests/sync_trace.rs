//! The order of a store's system calls: the index files, then the region that
//! names them.

use super::*;
use crate::distributed::test_strace::{self, mark, marked};

const NAME: &str = "index_files_are_synced_before_the_region_that_names_them";

/// A power cut must not leave a stored control region that names index bytes no
/// disk has. The pass syncs the index files and their directory on its own
/// thread before it renames the region into place.
#[test]
#[ignore = "needs strace; CI runs it"]
fn index_files_are_synced_before_the_region_that_names_them() {
    if let Some(scratch) = test_strace::traced_run() {
        return store_a_region(&scratch);
    }
    let scratch = tempdir::TempDir::new("sync-trace-index").expect("scratch directory");
    let trace = test_strace::trace(module_path!(), NAME, scratch.path());
    let read = |name| std::fs::read_to_string(scratch.path().join(name)).expect("the traced run");
    // `rename("<temporary>", "<region>")`: the region is in place from here.
    let renamed = format!(", \"{}\"", read("region"));
    let synced = trace.synced_between(&marked(scratch.path(), "pass-begins"), |call| {
        call.starts_with("rename") && call.contains(&renamed)
    });
    let named = read("index-files");
    assert!(!named.is_empty(), "premise: the region names index files");
    for file in named.lines() {
        let path = synced
            .iter()
            .find(|path| path.file_name() == Some(std::ffi::OsStr::new(file)))
            .unwrap_or_else(|| {
                panic!(
                    "{file} is named by the region and was not synced before its rename: {synced:?}"
                )
            });
        let directory = path.parent().expect("an index directory");
        assert!(
            synced.contains(directory),
            "the name of {file} was not synced before the region's rename: {synced:?}"
        );
    }
}

/// One stored pass, and what its region names.
fn store_a_region(scratch: &std::path::Path) {
    let fixture = Fixture::eager("sync-trace-index-table");
    fixture.put(2);
    fixture.advance(3);
    mark(scratch, "pass-begins");
    let pass = rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true)).expect("pass");
    assert!(pass.stored, "premise: the pass stores a region");
    let region = fixture.table.region().lock().path().to_path_buf();
    let layout = fixture.table.loader().index_wal().layout();
    let named: std::collections::BTreeSet<String> = HybridRegionStore::read(&region)
        .expect("read the stored region")
        .expect("a region is stored")
        .region
        .snapshot()
        .iter_valid_val_positions()
        .map(|position| {
            let file = layout.locate_file(position.offset());
            let path = layout.wal_file_name(std::path::Path::new(""), file);
            path.display().to_string()
        })
        .collect();
    std::fs::write(scratch.join("region"), region.display().to_string()).expect("write");
    let named: Vec<_> = named.into_iter().collect();
    std::fs::write(scratch.join("index-files"), named.join("\n")).expect("write");
}
