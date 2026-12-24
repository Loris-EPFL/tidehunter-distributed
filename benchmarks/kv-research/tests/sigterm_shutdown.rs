//! SIGTERM must run the same graceful owner shutdown as the stop file.

use serde_json::{Value, json};
use std::fs;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// An owner opens in milliseconds and tears down in tens; this caps every wait
/// on observed progress (ready file, child exit) rather than a fixed sleep.
const OWNER_DEADLINE: Duration = Duration::from_secs(120);
const POLL: Duration = Duration::from_millis(10);

struct OwnerProcess(Child);

impl Drop for OwnerProcess {
    fn drop(&mut self) {
        // A std `Child` does not kill its process on drop.
        if let Ok(None) = self.0.try_wait() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}

fn read_log(path: &std::path::Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|error| format!("<unreadable {path:?}: {error}>"))
}

#[test]
fn sigterm_stops_the_owner_cleanly_and_publishes_its_shutdown_record() {
    let guard = tempfile::TempDir::with_prefix("owner-sigterm-").expect("test tree");
    let root = guard.path();
    let storage_root = root.join("storage");
    let ready_file = root.join("ready");
    let stop_file = root.join("stop");
    let launch_path = root.join("launch.yaml");
    let launch = json!({
        "partition": 0,
        "host": {
            "root": &storage_root,
            "max_databases": 1,
            "live_target_pool": {
                "address": "127.0.0.1",
                "transport": "tcp",
                "public_port_base": 4420,
                "public_service_base": 4440,
                "commissioning_port_base": 4460,
                "commissioning_service_base": 4480,
            },
            "trusted_coordinator_id": vec![0x7d; 32],
        },
        "tls": {
            "transport": {"kind": "tcp-trusted"},
            "ca": "",
            "cert": "",
            "key": "",
            "server_name": "owner-sigterm-test",
        },
        "limits": {
            "max_frame_bytes": 16 * 1024 * 1024,
            "max_connections": 8,
            "max_reads": 8,
            "recovery_page_batches": 8,
            "io_timeout": {"secs": 10, "nanos": 0},
            "polling": "adaptive",
        },
        "listen": "127.0.0.1:0",
        "ready_file": &ready_file,
        "stop_file": &stop_file,
        "durability": {},
        "launch_nonce": "sigterm-test",
    });
    fs::write(
        &launch_path,
        serde_yaml::to_string(&launch).expect("launch yaml"),
    )
    .expect("writing the launch must succeed");

    let stdout_path = root.join("owner.stdout");
    let stderr_path = root.join("owner.stderr");
    let mut owner = OwnerProcess(
        Command::new(env!("CARGO_BIN_EXE_kv-research"))
            .arg("--experimental-storage-node")
            .arg(&launch_path)
            .stdin(Stdio::null())
            .stdout(Stdio::from(
                fs::File::create(&stdout_path).expect("owner stdout"),
            ))
            .stderr(Stdio::from(
                fs::File::create(&stderr_path).expect("owner stderr"),
            ))
            .spawn()
            .expect("spawning the storage node must succeed"),
    );

    // Readiness is published before the listener serves; a child exit is the
    // only other outcome that ends this wait.
    let ready_deadline = Instant::now() + OWNER_DEADLINE;
    loop {
        if let Some(status) = owner.0.try_wait().expect("polling the owner must succeed") {
            panic!(
                "owner exited before readiness: {status}\nstdout:\n{}\nstderr:\n{}",
                read_log(&stdout_path),
                read_log(&stderr_path)
            );
        }
        if fs::symlink_metadata(&ready_file).is_ok() {
            break;
        }
        assert!(
            Instant::now() < ready_deadline,
            "owner did not publish its ready file within {OWNER_DEADLINE:?}"
        );
        std::thread::sleep(POLL);
    }

    let pid = owner.0.id();
    // SAFETY: `kill` only reads the pid and the signal number; the owner was
    // just observed alive and the pid names this child.
    let sent = unsafe { libc::kill(pid.cast_signed(), libc::SIGTERM) };
    assert_eq!(
        sent,
        0,
        "SIGTERM must reach the owner: {}",
        std::io::Error::last_os_error()
    );
    // The monitor logs the first request before serving returns, so this line
    // names SIGTERM as the stop source, not the stop file and not a later signal.
    let started_deadline = Instant::now() + OWNER_DEADLINE;
    while !read_log(&stdout_path).contains("storage_node_shutdown=started source=sigterm") {
        if Instant::now() >= started_deadline {
            break;
        }
        std::thread::sleep(POLL);
    }
    // A second signal while the SIGTERM teardown runs must be logged and
    // ignored. It may race the exit, in which case ESRCH is the expected
    // refusal; the unit test proves the ignored duplicate deterministically.
    // SAFETY: same call contract as the SIGTERM above.
    let repeated = unsafe { libc::kill(pid.cast_signed(), libc::SIGINT) };
    if repeated != 0 {
        let error = std::io::Error::last_os_error();
        assert_eq!(
            error.raw_os_error(),
            Some(libc::ESRCH),
            "a second signal must not fail for another reason: {error}"
        );
    }

    let exit_deadline = Instant::now() + OWNER_DEADLINE;
    let status = loop {
        if let Some(status) = owner.0.try_wait().expect("polling the owner must succeed") {
            break status;
        }
        if Instant::now() >= exit_deadline {
            panic!(
                "owner did not exit within {OWNER_DEADLINE:?} after SIGTERM\nstdout:\n{}\nstderr:\n{}",
                read_log(&stdout_path),
                read_log(&stderr_path)
            );
        }
        std::thread::sleep(POLL);
    };
    let stdout = read_log(&stdout_path);
    let stderr = read_log(&stderr_path);
    assert_eq!(
        status.code(),
        Some(0),
        "SIGTERM must exit 0 after teardown, not {status}\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(
        stdout.contains("storage_node_shutdown=started source=sigterm"),
        "the owner must name SIGTERM as its stop source\nstdout:\n{stdout}"
    );

    let proof_path = launch_path.with_extension("live-target-shutdown.json");
    assert!(
        proof_path.is_file(),
        "a graceful SIGTERM shutdown must publish its record"
    );
    let proof: Value =
        serde_json::from_slice(&fs::read(&proof_path).expect("shutdown record")).expect("json");
    assert_eq!(
        proof["schema_version"],
        json!(2),
        "the record must be the host shutdown schema: {proof}"
    );
    assert_eq!(
        proof["scope"],
        json!("kernel_live_target_shutdown"),
        "the record must name the kernel shutdown scope: {proof}"
    );
    assert_eq!(
        proof["targets"],
        json!([]),
        "no database was provisioned, so the record must list no target: {proof}"
    );
    assert_eq!(
        proof["complete"],
        json!(true),
        "an owner with no routed target has nothing left to revoke: {proof}"
    );
    assert!(
        proof["serve_error"].is_null() && proof["cleanup_error"].is_null(),
        "a clean SIGTERM shutdown must record no error: {proof}"
    );
    assert_eq!(
        proof["process_id"],
        json!(pid),
        "the record must name the owner process that exited: {proof}"
    );
    assert_eq!(
        proof["owner"]["partition"],
        json!(0),
        "the record must name the owner partition: {proof}"
    );
    assert_eq!(
        proof["owner"]["root"],
        json!(storage_root.to_string_lossy()),
        "the record must name the owner root: {proof}"
    );
    assert!(
        proof["process_start_ticks"]
            .as_u64()
            .is_some_and(|ticks| ticks > 0),
        "the record must carry the owner start time: {proof}"
    );
}
