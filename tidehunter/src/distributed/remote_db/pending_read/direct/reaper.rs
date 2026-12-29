//! The reaper: it keeps the rings of calls that gave up until their terminal
//! completions arrive, then returns what they hold.

use super::*;

pub(super) struct QuarantineJob {
    pub(super) slot: usize,
    pub(super) ring: Box<ReadRing>,
    pub(super) files: SmallVec<[(Arc<FileSlot>, usize); 4]>,
    pub(super) bytes: Option<GateHold>,
    pub(super) drain_deadline: Instant,
}

pub(super) struct ReaperShared {
    pub(super) queue: Mutex<VecDeque<QuarantineJob>>,
    pub(super) wake: OwnedFd,
    pub(super) stop: AtomicBool,
    pub(super) slab: Arc<RingSlab>,
    pub(super) state: Arc<State>,
    pub(super) owners: Arc<Box<[OwnerControl]>>,
}

impl ReaperShared {
    pub(super) fn push(&self, job: QuarantineJob) {
        self.queue.lock().push_back(job);
        let _ = crate::distributed::sys::signal_eventfd(self.wake.as_raw_fd());
    }
}

pub(super) fn run_reaper(shared: &ReaperShared) {
    let mut jobs: Vec<QuarantineJob> = Vec::new();
    loop {
        {
            let mut queue = shared.queue.lock();
            jobs.extend(queue.drain(..));
        }
        if jobs.is_empty() && shared.stop.load(Ordering::SeqCst) {
            break;
        }
        if !jobs.is_empty() && shared.slab.hooks.reaper_held(&shared.stop) {
            continue;
        }
        if jobs.is_empty() {
            let mut pollfd = libc::pollfd {
                fd: shared.wake.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: one initialized pollfd names the reaper's own eventfd;
            // poll retains no pointer after it returns.
            let result = unsafe { libc::poll(&mut pollfd, 1, -1) };
            if result < 0 {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::Interrupted {
                    abort_reaper(shared, &format!("reaper wake poll failed: {error}"));
                }
            }
            if pollfd.revents != 0 {
                let _ = crate::distributed::sys::consume_eventfd(pollfd.fd);
            }
            continue;
        }
        let now = Instant::now();
        let mut timeout_ms = i32::MAX;
        for job in &jobs {
            let remaining = job.drain_deadline.saturating_duration_since(now);
            if remaining.is_zero() && job.ring.io.outstanding() > 0 {
                abort_reaper(
                    shared,
                    "quarantined read ring did not retire within the drain bound",
                );
            }
            let millis = i32::try_from(remaining.as_millis()).unwrap_or(i32::MAX);
            timeout_ms = timeout_ms.min(millis.max(0));
        }
        let mut fds = Vec::with_capacity(jobs.len() + 1);
        fds.push(libc::pollfd {
            fd: shared.wake.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        });
        for job in &jobs {
            fds.push(libc::pollfd {
                fd: job.ring.io.ring_fd(),
                events: libc::POLLIN,
                revents: 0,
            });
        }
        // SAFETY: every pollfd names a live descriptor held by the reaper's
        // eventfd or a job ring owned by this thread; poll retains no pointer.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout_ms) };
        if ready < 0 {
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                abort_reaper(shared, &format!("reaper poll failed: {error}"));
            }
        }
        if fds.first().is_some_and(|entry| entry.revents != 0) {
            let _ = crate::distributed::sys::consume_eventfd(fds[0].fd);
        }
        let mut keep = Vec::with_capacity(jobs.len());
        for mut job in jobs.drain(..) {
            let progress = job.ring.io.progress();
            match progress {
                Ok(_) => {
                    if job.ring.io.outstanding() == 0 {
                        finish_job(shared, job);
                        continue;
                    }
                }
                Err(error) if job.ring.io.outstanding() == 0 => {
                    super::super::record_first_failure(
                        &shared.state.first_failure,
                        None,
                        None,
                        "live_read_reaper",
                        &error,
                    );
                    finish_job(shared, job);
                    continue;
                }
                Err(_) => {}
            }
            // With only entries the kernel never took left, no completion can
            // arrive: drop them now instead of keeping them to the drain bound.
            if job.ring.io.abandon_unsubmitted() {
                finish_job(shared, job);
                continue;
            }
            if Instant::now() >= job.drain_deadline && job.ring.io.outstanding() > 0 {
                abort_reaper(
                    shared,
                    "quarantined read ring did not retire within the drain bound",
                );
            }
            keep.push(job);
        }
        jobs = keep;
    }
}

fn finish_job(shared: &ReaperShared, mut job: QuarantineJob) {
    if job.ring.io.outstanding() != 0 {
        abort_reaper(shared, "reaper released a ring with outstanding operations");
    }
    while let Some((slot, node)) = job.files.pop() {
        match slot.release() {
            Ok(true) => {
                if let Some(owner) = shared.owners.get(node) {
                    owner.mark_retire_pending();
                }
            }
            Ok(false) => {}
            Err(()) => {
                let message = "file slot active reference underflow";
                super::super::record_first_failure(
                    &shared.state.first_failure,
                    None,
                    None,
                    "read_credit",
                    &message,
                );
                shared.state.poison();
            }
        }
    }
    drop(job.bytes);
    job.ring.record_stats(shared.slab.counters(job.slot));
    if job.ring.io.fatal() {
        shared.slab.discard(job.slot, job.ring);
    } else {
        shared.slab.put(job.slot, job.ring);
    }
}

fn abort_reaper(shared: &ReaperShared, message: &str) {
    super::super::record_first_failure(
        &shared.state.first_failure,
        None,
        None,
        "live_read_reaper",
        &message,
    );
    eprintln!("live read reaper: {message}");
    std::process::abort();
}
