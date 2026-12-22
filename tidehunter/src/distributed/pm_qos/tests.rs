use super::{CpuDmaLatency, PROCESS, hold_process_request_at};
use std::fs;
use std::io;

/// The open/write failure of an enabled startup is tested on the guard itself:
/// the process request is a one-shot cache, so a second test over a bad path
/// could observe the request another test already holds.
#[test]
fn request_writes_one_native_endian_zero_and_keeps_the_device_open() {
    let temp = tempdir::TempDir::new("pm-qos-request").unwrap();
    let path = temp.path().join("cpu_dma_latency");
    fs::write(&path, []).unwrap();
    let guard = CpuDmaLatency::request_at(&path).unwrap();
    assert_eq!(
        fs::read(&path).unwrap(),
        0i32.to_ne_bytes(),
        "the request is exactly one native-endian i32 zero"
    );
    // The request belongs to the open descriptor, not to the path: unlinking
    // the file must not cancel it.
    fs::remove_file(&path).unwrap();
    assert!(
        guard._device.metadata().is_ok(),
        "the descriptor stays open after the path disappears"
    );
}

#[test]
fn request_reports_the_path_and_errno_of_a_missing_device() {
    let temp = tempdir::TempDir::new("pm-qos-missing").unwrap();
    let path = temp.path().join("absent");
    let error = CpuDmaLatency::request_at(&path).expect_err("an absent device fails the request");
    let message = error.to_string();
    assert!(
        message.contains(&path.display().to_string()),
        "the error names the device path: {message}"
    );
    assert_eq!(
        error.kind(),
        io::ErrorKind::NotFound,
        "the error keeps the kernel errno class: {message}"
    );
    assert!(
        message.contains(&format!("os error {}", libc::ENOENT)),
        "the message carries the errno text: {message}"
    );
}

#[test]
fn request_reports_a_write_failure_with_its_errno() {
    let path = std::path::Path::new("/dev/full");
    assert!(path.exists(), "/dev/full is a Linux device node");
    let error = CpuDmaLatency::request_at(path).expect_err("/dev/full refuses the write");
    assert!(
        error.to_string().contains("/dev/full"),
        "the error names the device path: {error}"
    );
    assert_eq!(
        error.kind(),
        io::ErrorKind::StorageFull,
        "the error keeps the kernel errno class: {error}"
    );
    assert!(
        error
            .to_string()
            .contains(&format!("os error {}", libc::ENOSPC)),
        "the message carries the errno text: {error}"
    );
}

/// The request belongs to the process, not to one open database: after the
/// device path disappears, a second enabled startup reuses the held request
/// instead of opening the file again.
#[test]
fn process_request_is_held_once_across_database_lifetimes() {
    let temp = tempdir::TempDir::new("pm-qos-process").unwrap();
    let path = temp.path().join("cpu_dma_latency");
    fs::write(&path, []).unwrap();
    hold_process_request_at(&path).unwrap();
    assert_eq!(
        fs::read(&path).unwrap(),
        0i32.to_ne_bytes(),
        "the first enabled startup writes the request"
    );
    fs::remove_file(&path).unwrap();
    hold_process_request_at(&path).expect("a later startup reuses the held request");
    let held = PROCESS.lock().unwrap_or_else(|poison| poison.into_inner());
    assert!(
        held.as_ref()
            .is_some_and(|request| request._device.metadata().is_ok()),
        "the process keeps the descriptor open"
    );
}
