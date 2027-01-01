//! Runs a test a second time under `strace` and reads the sync calls it made,
//! which no record kept beside a call can stand in for. Needs `strace` and the
//! right to trace a child; the tests that use it are `#[ignore]`d and named
//! `sync_trace`.

use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Names the scratch directory of the traced run.
const TRACED: &str = "TH_SYNC_TRACE_DIR";

/// The scratch directory, if this process is the traced run.
pub(crate) fn traced_run() -> Option<PathBuf> {
    std::env::var_os(TRACED).map(PathBuf::from)
}

/// Puts a point into the trace, by opening a file that does not exist.
pub(crate) fn mark(scratch: &Path, name: &str) {
    let _ = std::fs::File::open(scratch.join(name));
}

/// What the trace line of [`mark`] contains.
pub(crate) fn marked(scratch: &Path, name: &str) -> String {
    format!("\"{}\"", scratch.join(name).display())
}

/// The system calls of one traced run, one line each, thread id first.
pub(crate) struct Trace(String);

/// Runs the ignored test `name` of `module` again under `strace`, with
/// `scratch` as its [`traced_run`] directory.
pub(crate) fn trace(module: &str, name: &str, scratch: &Path) -> Trace {
    let (_, module) = module.split_once("::").expect("a crate path");
    let log = scratch.join("strace.log");
    let status = Command::new("strace")
        .args(["-f", "-y", "-qq", "-o"])
        .arg(&log)
        .args([
            "-e",
            "trace=fsync,fdatasync,openat,rename,renameat,renameat2",
        ])
        .arg(std::env::current_exe().expect("this test binary"))
        .arg(format!("{module}::{name}"))
        .args(["--exact", "--ignored", "--nocapture"])
        .env(TRACED, scratch)
        .status()
        .unwrap_or_else(|error| panic!("strace: {error}"));
    assert!(status.success(), "the traced run: {status}");
    Trace(std::fs::read_to_string(log).expect("the trace"))
}

impl Trace {
    /// The files the thread of the first line that `end` accepts synced after
    /// its last `begin` line before that.
    pub(crate) fn synced_between(
        &self,
        begin: &str,
        end: impl Fn(&str) -> bool,
    ) -> BTreeSet<PathBuf> {
        let lines: Vec<(&str, &str)> = self
            .0
            .lines()
            .filter_map(|line| line.split_once(' '))
            .map(|(thread, call)| (thread, call.trim_start()))
            .collect();
        let until = lines
            .iter()
            .position(|(_, call)| end(call))
            .expect("the traced run reached the end of the span");
        let thread = lines[until].0;
        let from = lines[..until]
            .iter()
            .rposition(|(by, call)| *by == thread && call.contains(begin))
            .expect("the span begins on the thread that ends it");
        lines[from..until]
            .iter()
            .filter(|(by, _)| *by == thread)
            .filter_map(|(_, call)| {
                let arguments = call
                    .strip_prefix("fsync(")
                    .or_else(|| call.strip_prefix("fdatasync("))?;
                let (_, path) = arguments.split_once('<')?;
                Some(PathBuf::from(path.split_once('>')?.0))
            })
            .collect()
    }
}

/// The file names of `paths`.
pub(crate) fn file_names(paths: &BTreeSet<PathBuf>) -> BTreeSet<&OsStr> {
    paths.iter().filter_map(|path| path.file_name()).collect()
}
