//! Removal of the controllers a previous run left, while the database opens or
//! closes.

use super::*;

/// Controllers removed at a time, the calling thread included. A delete blocks
/// its thread in the kernel while the namespaces of its controller go, one by
/// one; the deletes of different controllers overlap.
const REMOVAL_THREADS: usize = 32;

/// What the kernel knows a controller by. Intents that share it name the same
/// controller.
fn identity(intent: &Intent) -> (&str, &str, [u8; 16]) {
    (&intent.target.nqn, &intent.host_nqn, intent.host_id)
}

impl LiveConnectionRegistry {
    /// When the removal of a controller that starts now must be over. A
    /// controller with many namespaces extends it, see `delete_deadline_for`.
    pub(super) fn removal_deadline(&self) -> Instant {
        Instant::now() + self.inner.hooks.removal_limit()
    }

    /// Removes the controllers of `intents`, then the intents. Different
    /// controllers go side by side, and each removal has its own time limit. A
    /// failed removal stops no other one: after all threads ended the first
    /// error is returned, and the intents of the failed controller stay for the
    /// next open.
    pub(super) fn retire_side_by_side(
        &self,
        mut intents: Vec<(PathBuf, Intent)>,
    ) -> io::Result<()> {
        if intents.is_empty() {
            return Ok(());
        }
        // Stable: the intents of one controller stay in path order.
        intents.sort_by(|(_, left), (_, right)| identity(left).cmp(&identity(right)));
        // Every controller is looked up before the first delete: a lookup reads
        // all of sysfs, where the deletes of other threads take entries away.
        let lookups = intents
            .chunk_by(|(_, left), (_, right)| identity(left) == identity(right))
            .map(|same| Ok((same, self.matching_controllers(&same[0].1)?)))
            .collect::<io::Result<Vec<_>>>()?;
        // One wait for udev for the whole batch: a wait per controller would
        // also wait for the events of the other removals.
        if lookups
            .iter()
            .any(|(_, controllers)| !controllers.is_empty())
        {
            let deadline = Instant::now() + Duration::from_secs(DELETE_MAX_DEADLINE_SECS);
            wait_for_udev_idle_at(&self.inner.udev_queue, deadline).map_err(|error| {
                with_context("wait for udev queue", &self.inner.udev_queue, error)
            })?;
        }
        run_side_by_side(
            "nvme-controller-removal",
            REMOVAL_THREADS,
            lookups,
            |(same, controllers)| {
                let (path, intent) = &same[0];
                for controller in controllers {
                    let deadline = self.removal_deadline();
                    self.retire_match(path, intent, controller, false, deadline, true)?;
                }
                for (path, _) in same {
                    self.remove_intent(path)?;
                }
                Ok(())
            },
        )
        .into_iter()
        .collect()
    }
}
