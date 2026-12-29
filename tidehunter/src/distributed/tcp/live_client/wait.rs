use super::*;

/// Spin budget before the leased write worker blocks in the ring enter.
///
/// One park-to-wake pair of the completed-frame eventfd costs 3.79 us at p50
/// and 41 us at p90 on this class of host, and one poll plus one drain of that
/// descriptor costs 0.2 us. A completion that lands inside the park cost is
/// therefore cheaper to harvest by spinning. The budget equals that p50 cost,
/// so a spin that finds nothing spends no more CPU than the park it avoids,
/// and every slower completion still blocks in the enter. The spin itself runs
/// only when the measured write span puts the next completion inside this
/// budget, so a wait that cannot win gives the time to the submitting enter
/// instead.
pub(super) const LEASED_WAIT_SPIN_BUDGET: std::time::Duration = std::time::Duration::from_micros(4);

/// Spin iterations between two clock reads of the spin budget. One
/// `spin_loop` is a few nanoseconds on this class of host and one `Instant::now`
/// is 12 ns, so this chunk keeps the clock below a tenth of the loop and the
/// budget overshoot below 0.3 us.
pub(super) const LEASED_WAIT_SPIN_CHUNK: u32 = 64;

/// One work-wake poll slice on the acknowledgement path. It is the fallback
/// when the ring cannot watch the worker wake: the wait then polls the
/// descriptor itself, and with a flight in the ring the enter below is
/// authoritative. The ring is re-checked between two slices, so a release or
/// adopt signal that races the poll is still seen inside the window.
///
/// One poll(2) costs 0.164 us and a park-to-wake pair costs 3.79 us at p50 and
/// 41 us at p90 on this class of host, so a 50 us slice costs at most one extra
/// syscall on a wait that a working wake ends anyway, and it bounds the
/// no-wake reaction to about the p90 wake cost. `ppoll` carries the interval:
/// `poll` cannot express a timeout below one millisecond.
pub(super) const LEASED_WAIT_POLL_SLICE: std::time::Duration = std::time::Duration::from_micros(50);

/// Poll slices one wait call may spend. A hard cap, so an interrupted poll
/// cannot extend the syscall count of one call.
pub(super) const LEASED_WAIT_POLLS: u64 = 20;

/// Longest one wait call stays parked: the window the previous single poll
/// covered. Returning to the caller at this cadence keeps queue merges,
/// shutdown checks and newly admitted work on the same 1 ms progress step, so
/// a stalled frame cannot hold the worker for a whole flight deadline.
///
/// It is the outer bound of the ring wait. The ring normally watches the worker
/// wake with a poll request (`live_io.rs` `register_worker_wake`), so a
/// producer write posts a CQE and ends the enter immediately. A
/// kernel that refuses that request, a released wake, or a silent descriptor
/// leaves this clamp as the bound. The caller repeats the wait until the
/// flight deadline.
pub(super) const LEASED_WAIT_CLAMP: std::time::Duration =
    std::time::Duration::from_micros(LEASED_WAIT_POLL_SLICE.as_micros() as u64 * LEASED_WAIT_POLLS);

impl super::Client {
    /// Deadline of the next terminal event a wait must observe. A submitted
    /// slot or a covering flush owes a CQE. `None` means nothing is
    /// outstanding.
    pub(super) fn leased_wait_deadline(&self) -> Option<Instant> {
        self.live_leased
            .slots
            .iter()
            .find(|slot| !slot.completed && slot_has_flight(&self.live_leased.packed, slot))
            .map(|slot| slot.deadline)
            .into_iter()
            .chain(packed_write_deadline(&self.live_leased.packed))
            .min()
    }

    /// Submit instant of the oldest flight that still owes a completion, or
    /// `None` when nothing outstanding can post a CQE.
    ///
    /// The spin predicts one completion, so it measures from the flight that
    /// will complete first: the oldest non-completed slot with a flight, or a
    /// covering flush, whichever was submitted earlier.
    pub(super) fn leased_oldest_flight_submitted_at(&self) -> Option<Instant> {
        let slot = self
            .live_leased
            .slots
            .iter()
            .filter(|slot| !slot.completed && slot_has_flight(&self.live_leased.packed, slot))
            .map(|slot| slot.submitted_at)
            .min();
        let packed = self
            .live_leased
            .packed
            .inflight
            .iter()
            .map(|write| write.submitted_at)
            .min();
        [slot, packed].into_iter().flatten().min()
    }

    /// Whether the pre-park spin can still see the next completion.
    ///
    /// The spin spends at most [`LEASED_WAIT_SPIN_BUDGET`], so it earns that
    /// time only when the oldest flight is within the budget of its predicted
    /// CQE. The prediction is the measured leased write span. With no history
    /// there is nothing to predict against, so the wait parks at once.
    pub(super) fn leased_spin_expected(&self, now: Instant) -> bool {
        let Some(span_ns) = self.live_leased.leased_write_span_ewma_ns else {
            return false;
        };
        let Some(submitted_at) = self.leased_oldest_flight_submitted_at() else {
            return false;
        };
        let elapsed_ns = now
            .saturating_duration_since(submitted_at)
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        elapsed_ns.saturating_add(LEASED_WAIT_SPIN_BUDGET.as_nanos() as u64) >= span_ns
    }

    /// Wait for the next leased terminal event.
    ///
    /// A submitted flight (a slot or a covering flush) owes a CQE, so the ring
    /// enter is authoritative: one bounded spin when the measured write span
    /// says that CQE is due, then `io_uring_enter(GETEVENTS, min_complete=1)`
    /// for at most the clamp and never past the flight deadline. The ring also
    /// polls the worker wake, so a producer write posts a CQE and
    /// ends the enter at once; the clamp is the outer bound if that poll is
    /// unavailable. The worker is the only thread that submits on this ring;
    /// producers enqueue on their own threads and signal `worker_wake`
    /// (`remote_db.rs:3252-3260,3332`), which the ring poll turns into a
    /// completion.
    pub(crate) fn wait_leased_flights(&mut self) -> Result<(), super::TcpError> {
        // A wait is a pause in submission, so it is the flush point for an
        // open packed page: no frame may wait for an I/O that will not start.
        if self.live_leased.packed.can_flush(self.packed_page_inflight) {
            self.flush_packed_page()?;
        }
        let deadline = self.leased_wait_deadline();
        let Some(deadline) = deadline else {
            return Ok(());
        };
        let now = Instant::now();
        let remaining = deadline.saturating_duration_since(now);
        // One call covers at most the clamp window and never runs past the
        // flight deadline; the caller repeats it until that deadline.
        let window_end = deadline.min(now + LEASED_WAIT_CLAMP);
        if !remaining.is_zero() && self.wait_spin_enabled() {
            if self.leased_spin_expected(now) {
                // The spin is dead time for a frame whose SQE the kernel has
                // not received: enter it first, so the spin cannot delay the
                // very completion it predicts. `submit_pending_write` skips
                // the enter when nothing is queued. A refused enter stays
                // recorded on the queue, and the wait below reports it with
                // its own classification.
                if let Some(writer) = self.live_writer.as_mut() {
                    let _ = writer.io.submit_pending_write();
                }
                if self.spin_leased_completion(remaining.min(LEASED_WAIT_SPIN_BUDGET)) {
                    if let Some(counters) = &self.live_counters {
                        counters.record_leased_worker_spin_hit();
                    }
                    return Ok(());
                }
            } else if let Some(counters) = &self.live_counters {
                counters.record_leased_worker_spin_skip();
            }
        }
        // A flight leaves a CQE due, so the ring is ground truth and the enter
        // below blocks for it. When the ring also polls the worker wake, a
        // producer write posts its own CQE, so the same enter covers a release
        // or a new arrival without waiting for the clamp.
        let writer = self
            .live_writer
            .as_mut()
            .ok_or_else(|| super::TcpError::new("live queue missing"))?;
        let waited = writer
            .io
            .wait(window_end.saturating_duration_since(Instant::now()));
        let completed = match waited {
            Ok(completed) => completed,
            Err(error) => {
                // A wait on a lost queue is a transient break; keep its class so
                // the caller can resume instead of failing the database.
                let errno = writer.io.last_write_errno();
                let lost = writer.pinned_controller_lost(&error);
                self.live_leased.data_failed = true;
                return Err(resume::classify_io_error(error, errno, lost));
            }
        };
        if let Some(counters) = &self.live_counters {
            counters.record_leased_worker_wait(!completed);
        }
        Ok(())
    }

    /// Spin until a completion is posted or `budget` expires, without a syscall.
    ///
    /// The kernel writes a CQE into the shared completion ring without a call
    /// from this thread, so the check is one acquire load of the ring tail.
    /// This call never submits: it only decides whether a park is needed.
    pub(super) fn spin_leased_completion(&mut self, budget: std::time::Duration) -> bool {
        let Some(writer) = self.live_writer.as_mut() else {
            return false;
        };
        let started = Instant::now();
        let mut spins = 0u32;
        loop {
            if writer.io.completion_ready() {
                return true;
            }
            if spins == LEASED_WAIT_SPIN_CHUNK {
                if started.elapsed() >= budget {
                    return false;
                }
                spins = 0;
            }
            spins += 1;
            std::hint::spin_loop();
        }
    }

    /// Whether the pre-park spin may run at all. A test skips it to reach the
    /// poll loop with a completion already posted. Production leaves it on;
    /// [`Self::leased_spin_expected`] decides each wait.
    pub(super) fn wait_spin_enabled(&self) -> bool {
        !self.live_leased.hooks.skip_wait_spin()
    }
}
