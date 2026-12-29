//! The kernel controllers connected to the subsystems of a test cluster.

use crate::cluster::SUBSYSTEM_PREFIX;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

/// The controllers of this cluster's subsystems, as sysfs lists them.
pub fn connected() -> Vec<PathBuf> {
    std::fs::read_dir("/sys/class/nvme")
        .expect("list the controllers")
        .filter_map(|entry| {
            let controller = entry.expect("controller entry").path();
            // A controller can go away while the directory is read.
            let subsystem = std::fs::read_to_string(controller.join("subsysnqn")).ok()?;
            subsystem
                .starts_with(SUBSYSTEM_PREFIX)
                .then_some(controller)
        })
        .collect()
}

/// Deletes every connected controller, as a lost connection that the kernel
/// gives up on does.
pub fn delete_all() {
    let controllers = connected();
    assert!(!controllers.is_empty(), "no controller to delete");
    for controller in controllers {
        std::fs::write(controller.join("delete_controller"), "1\n").expect("delete the controller");
        let deadline = Instant::now() + Duration::from_secs(60);
        while controller.exists() {
            assert!(Instant::now() < deadline, "{controller:?} is still there");
            thread::sleep(Duration::from_millis(10));
        }
    }
}
