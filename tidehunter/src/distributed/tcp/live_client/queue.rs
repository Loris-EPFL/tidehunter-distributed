use super::*;

impl LiveWriteQueue {
    /// The caller owns this detached queue, not the client mutex, while waiting.
    pub(crate) fn drain_failed(&mut self) -> Result<(), super::TcpError> {
        self.hooks.pause_drain()?;
        let result = self.io.shutdown().map_err(super::TcpError::component);
        if self.io.outstanding() == 0 {
            self.publish_failed_counts();
        }
        result.map(|_| ())
    }

    pub(super) fn publish_failed_counts(&mut self) {
        let Some(accounting) = self.failed_accounting.take() else {
            return;
        };
        let after = self.io.write_stats();
        accounting.counters.record_write_eio(
            after
                .write_eio_retries
                .saturating_sub(self.write_eio_published.0),
            after
                .write_eio_exhausted
                .saturating_sub(self.write_eio_published.1),
        );
        self.write_eio_published = (after.write_eio_retries, after.write_eio_exhausted);
        let before = &accounting.before;
        accounting.counters.record_write(
            after
                .completed_write_ops
                .saturating_sub(before.completed_write_ops),
            after
                .completed_write_bytes
                .saturating_sub(before.completed_write_bytes),
        );
        accounting.counters.record_terminal_write_outcomes(
            after
                .failed_write_ops
                .saturating_sub(before.failed_write_ops),
            after.short_write_ops.saturating_sub(before.short_write_ops),
            after
                .short_write_bytes
                .saturating_sub(before.short_write_bytes),
        );
    }
}

impl Drop for LiveWriteQueue {
    fn drop(&mut self) {
        // Direct Client drop also retains DMA to terminal retirement. Worker
        // failures detach first, so this never waits under their client mutex.
        if self.io.outstanding() != 0 && self.io.shutdown().is_err() {
            std::process::abort();
        }
        self.publish_failed_counts();
    }
}

pub(super) fn connect_target(
    binding: &crate::distributed::nvmeof::live_storage::LiveTargetBinding,
    geometry: crate::distributed::nvmeof::LiveQueueGeometry,
) -> crate::distributed::nvmeof::live_connect::LiveConnectTarget {
    crate::distributed::nvmeof::live_connect::LiveConnectTarget {
        nqn: binding.nqn.clone(),
        uuid: binding.uuid,
        nsid: binding.nsid,
        bytes: binding.bytes,
        block_size: binding.block_size,
        address: binding.address.clone(),
        service: binding.service,
        transport: binding.transport,
        geometry,
    }
}

impl LiveWriteQueue {
    pub(super) fn matches(
        &self,
        binding: &crate::distributed::nvmeof::live_storage::LiveTargetBinding,
    ) -> bool {
        let target = &self.target;
        !binding.readonly
            && target.nqn == binding.nqn
            && target.uuid == binding.uuid
            && target.nsid == binding.nsid
            && target.bytes == binding.bytes
            && target.block_size == binding.block_size
            && target.address == binding.address
            && target.service == binding.service
            && target.transport == binding.transport
    }

    /// Whether this queue's pinned controller is verifiably gone for `error`.
    ///
    /// A local-file fixture has no kernel controller, so it never reports a
    /// loss unless a test overrides the probe.
    pub(super) fn pinned_controller_lost(
        &self,
        error: &crate::distributed::nvmeof::live_io::LiveIoError,
    ) -> bool {
        lost_controller(
            error,
            self.io.last_write_errno(),
            self.lease.as_ref(),
            self.hooks.controller_lost(),
        )
    }

    /// The same probe for one completion's captured errno. A pass that reaps
    /// several writes no longer leaves the failure's errno in the queue-level
    /// record, so the frame's own verdict must drive the classification.
    pub(super) fn completion_controller_lost(&self, errno: Option<i32>) -> bool {
        lost_controller(
            &crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite,
            errno,
            self.lease.as_ref(),
            self.hooks.controller_lost(),
        )
    }
}

/// Whether `error` names a break of `lease`'s controller rather than a device
/// verdict.
///
/// Only `EIO`, `EBADF` and `ENOSPC` are ambiguous: a cancelled command, a dead
/// namespace gendisk and a namespace whose capacity dropped while the kernel
/// stopped it, and each is also what a media or filesystem verdict returns.
/// Every other errno answers with one comparison and no sysfs read, so the write
/// path pays nothing until a break is already being classified. `last_write_errno`
/// is the completed write's errno, which an unknown write records separately.
///
/// `ENOSPC` races the teardown the way the read path's short read does, so it
/// gets one bounded second probe. A real `ENOSPC` on a live controller stays the
/// filesystem's verdict.
///
/// Both inputs are passed in, so an error path that already holds the queue
/// mutably (buffer admission) can still classify without a second borrow.
pub(super) fn lost_controller(
    error: &crate::distributed::nvmeof::live_io::LiveIoError,
    last_write_errno: Option<i32>,
    lease: Option<&std::sync::Arc<crate::distributed::nvmeof::live_pool::LiveControllerLease>>,
    override_lost: Option<bool>,
) -> bool {
    let errno = match error {
        crate::distributed::nvmeof::live_io::LiveIoError::Io(error) => error.raw_os_error(),
        // A failed write CQE reports no errno of its own: the queue records
        // the completed write's errno next to it.
        crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite => last_write_errno,
        _ => None,
    };
    let Some(errno) = errno.filter(|errno| super::is_lost_io_errno(*errno)) else {
        return false;
    };
    if let Some(lost) = override_lost {
        return lost;
    }
    let Some(lease) = lease else {
        return false;
    };
    if lease.controller_lost() {
        return true;
    }
    // `ENOSPC` is the write-side race of the read path's short read: the
    // namespace's capacity reaches zero before sysfs reflects the deletion, so
    // the first probe can still see a live controller. One bounded second
    // probe decides; the probe never loops.
    if errno == libc::ENOSPC {
        std::thread::sleep(super::CONTROLLER_LOSS_REPROBE);
        return lease.controller_lost();
    }
    false
}
