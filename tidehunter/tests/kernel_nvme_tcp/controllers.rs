//! The kernel controllers of a coordinator, taken from its statistics.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Role {
    Read,
    Write,
}

/// Deletes every controller of `role` in `stats`, as a lost connection that the
/// kernel gives up on does.
pub fn delete(stats: &str, role: Role) {
    let stats: serde_json::Value = serde_json::from_str(stats).expect("statistics");
    let controllers: BTreeSet<(u64, &str)> = stats["routes"]
        .as_array()
        .expect("routes")
        .iter()
        .filter(|route| route["writer"].is_null() == (role == Role::Read))
        .map(|route| {
            let namespace = &route["namespace_identity"];
            (
                namespace["controller_instance"].as_u64().expect("instance"),
                namespace["nqn"].as_str().expect("subsystem name"),
            )
        })
        .collect();
    assert!(!controllers.is_empty(), "no {role:?} controller: {stats}");
    let mut deleted = 0;
    for (instance, nqn) in controllers {
        let controller = PathBuf::from(format!("/sys/class/nvme/nvme{instance}"));
        // An older route names a controller that is gone, and the kernel reuses
        // its number: only a controller of this subsystem may be deleted.
        let Ok(live) = std::fs::read_to_string(controller.join("subsysnqn")) else {
            continue;
        };
        if live.trim_end() != nqn {
            continue;
        }
        std::fs::write(controller.join("delete_controller"), "1\n").expect("delete the controller");
        let deadline = Instant::now() + Duration::from_secs(60);
        while controller.exists() {
            assert!(Instant::now() < deadline, "{controller:?} is still there");
            thread::sleep(Duration::from_millis(10));
        }
        deleted += 1;
    }
    assert!(deleted > 0, "no live {role:?} controller: {stats}");
}

/// Read controllers the coordinator replaced since it opened.
pub fn read_resumes(stats: &str) -> u64 {
    let stats: serde_json::Value = serde_json::from_str(stats).expect("statistics");
    stats["read_controller_resumes"]
        .as_u64()
        .expect("read controller resumes")
}
