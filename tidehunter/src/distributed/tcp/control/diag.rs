//! The one log line of a slow control request or a resume probe.

use super::*;

/// Bounded milliseconds of a duration for a diagnostic line.
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// One request's control diagnostic, captured at dequeue under the queue lock
/// and reported once at completion. The blocker names the control that gated
/// the FIFO at the last park before this request was dequeued: a request
/// waits only behind the FIFO front or an executing exclusive control, so
/// that gate is its head-of-line blocker.
pub(super) struct ControlDiag {
    pub(super) id: u64,
    pub(super) kind: &'static str,
    pub(super) detail: &'static str,
    pub(super) queue_wait: Duration,
    pub(super) depth: usize,
    pub(super) blocker: Option<&'static str>,
    pub(super) probe: bool,
}

impl ControlDiag {
    /// Capture the diagnostic of one request the queue is about to dequeue.
    /// Lock: the queue lock, held by [`next_work`].
    pub(super) fn capture(work: &ControlWork, depth: usize, blocker: Option<&'static str>) -> Self {
        let queue_wait = work
            .queued
            .map_or(Duration::ZERO, |queued| queued.elapsed());
        let (kind, detail) = match &work.request {
            Request::AdoptLiveExtent { close, .. } => (
                request_kind_name(&work.request),
                if *close {
                    " close=true"
                } else {
                    " close=false"
                },
            ),
            request => (request_kind_name(request), ""),
        };
        Self {
            id: work.id,
            kind,
            detail,
            queue_wait,
            depth,
            blocker,
            probe: matches!(&work.request, Request::AdoptLiveExtent { close: false, .. }),
        }
    }

    /// Report this request once, when it completes: one timestamped line if
    /// its queue wait plus handling passed the slow threshold, or if it is a
    /// write-resume probe and the per-second pacing slot is free. The slow
    /// count rises with every request that passed the threshold, logged or
    /// not. A parked durable-progress poll is excluded: it leaves the FIFO at
    /// park time and its wait is the sync it asks for.
    pub(super) fn report(self, shared: &Shared, handling: Duration) {
        // Relaxed: evidence only, never publication of owner state.
        let total = self.queue_wait.saturating_add(handling);
        let threshold = Duration::from_millis(shared.slow_log_threshold_ms.load(Ordering::Relaxed));
        let slow = total > threshold;
        if slow {
            shared
                .context
                .control_slow_requests
                .fetch_add(1, Ordering::Relaxed);
        }
        let probe = self.probe;
        // A slow request always logs; a probe logs when its pacing slot is
        // free. The short-circuit order matters: a slow probe never spends a
        // pacing slot.
        let line_wanted = slow || (probe && shared.claim_probe_log_slot());
        if !line_wanted {
            return;
        }
        let line = format!(
            "control {}: t={} partition={} request={}{} id={} queue_wait_ms={} handle_ms={} total_ms={} fifo_depth={} blocker={}",
            if slow { "slow" } else { "probe" },
            super::wall_clock_ms(),
            shared.context.partition.partition,
            self.kind,
            self.detail,
            self.id,
            millis(self.queue_wait),
            millis(handling),
            millis(total),
            self.depth,
            self.blocker.unwrap_or("none"),
        );
        shared.hooks.log_line(&line);
        eprintln!("{line}");
    }
}
