#![cfg(target_os = "linux")]

use super::*;
use crate::distributed::test_bounds::PROGRESS_CAP;

mod enter;
mod lanes;
mod merge;
mod pause;
mod read;
mod read_ring;
mod retry;
mod wake;
mod write_buffer;
use std::fs::OpenOptions;
use std::os::fd::AsRawFd;

fn fixture() -> (tempdir::TempDir, LiveIo) {
    fixture_limits(8192, 4, 4 * (4096 + 4095))
}

fn fixture_limits(bytes: u64, slots: usize, budget: usize) -> (tempdir::TempDir, LiveIo) {
    let dir = tempdir::TempDir::new("live-namespace").unwrap();
    let path = dir.path().join("wal");
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.set_len(bytes).unwrap();
    let namespace =
        LiveNamespace::open_local_file(&path, bytes, 4096, LiveNamespaceAccess::ReadWrite).unwrap();
    let io = LiveIo::new(namespace, slots, budget).unwrap();
    (dir, io)
}
fn completion(io: &mut LiveIo) -> LiveCompletion {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(c) = io.progress().pop() {
            return c;
        }
        assert!(
            Instant::now() < deadline,
            "local file operation did not retire"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn write_pattern(io: &mut LiveIo, offset: u64, seed: u8) -> Vec<u8> {
    let data: Vec<u8> = (0..4096).map(|n| (n % 250) as u8 ^ seed).collect();
    let deadline = Instant::now() + Duration::from_secs(10);
    assert_eq!(
        io.submit_write(900 + u64::from(seed), offset, &data, deadline)
            .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert!(matches!(completion(io).result, Ok(LiveIoResult::Written)));
    data
}
fn read_member(io: &mut LiveIo, id: u64, offset: u64, len: usize) -> Bytes {
    let deadline = Instant::now() + Duration::from_secs(10);
    assert_eq!(
        io.submit_reads(id, &[(offset, len)], deadline).unwrap(),
        LiveSubmitOutcome::Submitted
    );
    let completed = completion(io);
    assert_eq!(completed.id, id);
    let LiveIoResult::Reads(mut records) = completed.result.unwrap() else {
        panic!("expected reads")
    };
    records.pop().unwrap()
}
