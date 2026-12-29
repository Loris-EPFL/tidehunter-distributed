use super::*;
use std::io::Read;
use std::process::{Command, Stdio};
use tempdir::TempDir;

#[test]
fn test_lock_stale_lock_file() {
    // A LOCK file left behind by a crashed process must not prevent reopening.
    // fcntl locks are released automatically by the OS on process exit, so the
    // file's presence alone is not an error.
    let dir = TempDir::new("test-lock-stale").unwrap();
    std::fs::write(dir.path().join("LOCK"), b"").unwrap();
    let _lock = DbLock::acquire(dir.path(), Duration::ZERO).unwrap();
}

#[test]
fn test_lock_same_process() {
    let dir = TempDir::new("test-lock").unwrap();
    let canonical = dir.path().canonicalize().unwrap();
    let lock = DbLock::acquire(dir.path(), Duration::ZERO).unwrap();

    // Verify the registry shows the DB as held without triggering the retry timeout.
    assert!(open_dbs().lock().contains(&canonical));

    drop(lock);
    // Lock released — should succeed now
    let _lock2 = DbLock::acquire(dir.path(), Duration::ZERO).unwrap();
}

#[test]
fn test_lock_registry_cleaned_up_on_drop() {
    let dir = TempDir::new("test-lock-cleanup").unwrap();
    let canonical = dir.path().canonicalize().unwrap();

    assert!(!open_dbs().lock().contains(&canonical));
    let lock = DbLock::acquire(dir.path(), Duration::ZERO).unwrap();
    assert!(open_dbs().lock().contains(&canonical));
    drop(lock);
    assert!(!open_dbs().lock().contains(&canonical));
}

#[test]
fn _subprocess_lock_probe() {
    let Ok(path) = std::env::var("TIDEHUNTER_TEST_PROBE_LOCK") else {
        return;
    };
    let result = DbLock::acquire(Path::new(&path), Duration::ZERO);
    match std::env::var("TIDEHUNTER_TEST_PROBE_EXPECT")
        .unwrap()
        .as_str()
    {
        "blocked" => assert_eq!(result.unwrap_err().kind(), io::ErrorKind::AlreadyExists),
        "free" => drop(result.unwrap()),
        other => panic!("invalid lock probe expectation: {other}"),
    }
}

fn probe_from_other_process(path: &Path, expected: &str) {
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "lock::tests::_subprocess_lock_probe",
            "--nocapture",
        ])
        .env("TIDEHUNTER_TEST_PROBE_LOCK", path)
        .env("TIDEHUNTER_TEST_PROBE_EXPECT", expected)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "child probe failed: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
fn test_lock_handoff_cannot_release_successors_process_lock() {
    let dir = TempDir::new("test-lock-handoff").unwrap();
    let mut first = DbLock::acquire(dir.path(), Duration::ZERO).unwrap();
    let (entered, paused) = std::sync::mpsc::sync_channel(1);
    let (resume, resumed) = std::sync::mpsc::sync_channel(1);
    first.after_unregister = Some((entered, Mutex::new(resumed)));
    let dropping = std::thread::spawn(move || drop(first));
    paused.recv_timeout(Duration::from_secs(5)).unwrap();

    // Pause after unregistering, before automatic field destruction.
    // Closing the old File after this same-process acquire would release
    // the successor's process-wide lock.
    let second = DbLock::acquire(dir.path(), Duration::ZERO).unwrap();
    resume.send(()).unwrap();
    dropping.join().unwrap();
    probe_from_other_process(dir.path(), "blocked");
    drop(second);
    probe_from_other_process(dir.path(), "free");
}

// This "test" is actually a subprocess entrypoint used by test_lock_cross_process.
// When TIDEHUNTER_TEST_HOLD_LOCK is set, it acquires the lock at that path, creates
// a "{path}/.ready" file to signal the parent, then waits for stdin to close.
#[test]
fn _subprocess_lock_holder() {
    let Ok(path) = std::env::var("TIDEHUNTER_TEST_HOLD_LOCK") else {
        return;
    };
    let path = PathBuf::from(path);
    let _lock =
        DbLock::acquire(&path, Duration::ZERO).expect("subprocess failed to acquire lock");
    // Signal parent via file — avoids libtest stdout capture interference
    std::fs::write(path.join(".ready"), b"").unwrap();
    // Block until parent closes stdin
    let mut buf = [0u8; 1];
    let _ = std::io::stdin().read(&mut buf);
}

#[test]
fn test_lock_cross_process() {
    let dir = TempDir::new("test-lock-cross-process").unwrap();
    let exe = std::env::current_exe().unwrap();
    let ready = dir.path().join(".ready");

    let mut child = Command::new(&exe)
        .arg("_subprocess_lock_holder")
        .env("TIDEHUNTER_TEST_HOLD_LOCK", dir.path())
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();

    // Wait for subprocess to signal it holds the lock (up to 5s)
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !ready.exists() {
        assert!(std::time::Instant::now() < deadline, "subprocess timed out");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }

    // Another process holds the lock — must fail
    let err = DbLock::acquire(dir.path(), Duration::ZERO).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);

    // Signal subprocess to exit by closing its stdin
    drop(child.stdin.take());
    child.wait().unwrap();

    // Lock released — must succeed now
    let _lock = DbLock::acquire(dir.path(), Duration::ZERO).unwrap();
}
