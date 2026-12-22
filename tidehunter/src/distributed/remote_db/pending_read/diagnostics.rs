//! Read-profile counters and their lock-free snapshot handle.
//!
//! Split out of `pending_read.rs` to hold that file under its length ratchet.
//! The counters are cumulative atomics; `select` gates only the finite latency
//! sample, so operator counters keep counting after the sample is exhausted.

use super::*;

// A finite opt-in sample of real actor requests. No connection-control RPCs or
// extra locks are introduced on either the read owner or metrics scrape path.
macro_rules! read_diagnostics {
    ($($name:ident),+ $(,)?) => {
        #[derive(Default)]
        pub(super) struct ReadDiagnostics {
            pub(super) limit: AtomicU64,
            pub(super) remaining: AtomicU64,
            /// Per-lane completion shards. A worker completes its own lane's
            /// flights and an inline flight runs on the thread that borrowed
            /// the lane, so no completion counter here is shared between lanes
            /// (see `FlightCounters`).
            flight: FlightShards,
            /// Per-lane shards of the owner-request completion histogram
            /// (`OwnerRequestShards`), indexed by the same lane slot.
            owner_requests: OwnerRequestShards,
            $(pub(super) $name: AtomicU64,)+
        }
        #[cfg_attr(test, allow(dead_code, reason = "lane-only test hooks until lane removal"))]
impl ReadDiagnostics {
            fn visit(&self, set: &mut impl FnMut(&'static str, u64)) {
                set("read_profile_limit", self.limit.load(Ordering::Relaxed));
                set("read_profile_enabled", u64::from(self.limit.load(Ordering::Relaxed) != 0));
                // The completion export sums the lane shards and derives the
                // names that a completion used to increment one by one:
                // `completed` is every completion of both routes,
                // `nvme_completed` and `failed_owner_profile_not_applicable`
                // are those minus the sampled requests that never reached the
                // reactor. The names and values are the ones the per-name
                // counters exported.
                let flight = self.flight.totals();
                let completed = flight
                    .inline_completed
                    .saturating_add(flight.actor_completed);
                let abandoned = flight.sampled_admission_failures;
                set("read_profile_completed", completed);
                set("read_profile_actor_completed", flight.actor_completed);
                set("read_profile_inline_completed", flight.inline_completed);
                set("read_profile_inline_ns", flight.inline_ns);
                set("read_profile_errors", flight.errors);
                set(
                    "read_profile_nvme_completed",
                    completed.saturating_sub(abandoned),
                );
                set(
                    "read_profile_failed_owner_profile_not_applicable",
                    flight.errors.saturating_sub(abandoned),
                );
                set("read_profile_nvme_flight_ns", flight.flight_ns);
                set("read_profile_nvme_flight_count", flight.flight_count);
                set("read_profile_nvme_flight_max_ns", flight.flight_max_ns);
                // The per-owner-request completion histogram: cumulative
                // counts strictly below each bound, plus the total over every
                // bucket. Every completed owner request is recorded, sampled
                // or not.
                let requests = self.owner_requests.totals();
                let mut cumulative = 0u64;
                for (name, count) in OWNER_REQUEST_LE_NAMES.into_iter().zip(requests.iter()) {
                    cumulative += *count;
                    set(name, cumulative);
                }
                set(
                    "read_profile_owner_request_count",
                    cumulative.saturating_add(requests[OWNER_REQUEST_BUCKETS - 1]),
                );
                $(set(concat!("read_profile_", stringify!($name)),
                    self.$name.load(Ordering::Relaxed));)+
            }
            /// Diagnostics whose completion counters are sharded over `lanes`
            /// owner lanes. The global set is built with every lane of every
            /// owner, an owner's set with that owner's lanes; `FlightShards::get`
            /// reduces a slot to the shard either way.
            pub(super) fn with_lanes(lanes: usize) -> Self {
                Self {
                    flight: FlightShards::new(lanes),
                    owner_requests: OwnerRequestShards::new(lanes),
                    ..Self::default()
                }
            }
        }
    };
}
read_diagnostics!(
    selected,
    // Why admission returned backpressure; credit shortage is real load, the
    // others are structural.
    admission_retry_credit,
    admission_retry_flight,
    admission_retry_lane,
    admission_retry_paused,
    // Live lane inbox pressure: inbox-full events, deepest inbox (an upper
    // bound on occupancy; see `LiveLane` in `drive_live_reads`), deepest
    // actor-side overflow queue, and time requests spent in that queue.
    live_lane_full,
    live_lane_depth_max,
    live_lane_pending_max,
    live_pending_wait_ns,
    // Lane-start live export prefetches: completed, and failed. A failed one
    // leaves the lane usable and the first read retries the exchange; the
    // first error text is exported by
    // `ReadProfileMonitor::live_exports_prefetch_error`.
    live_exports_prefetched,
    live_exports_prefetch_failures,
    live_inline,
    live_inline_fallback_drain,
    live_inline_fallback_busy,
    live_inline_fallback_ring,
    live_inline_fallback_grant,
    live_inline_fallback_credit,
    live_inline_fallback_paused,
    live_inline_fallback_coalesced,
    // Multi-flight inline admission: the deepest number of concurrent inline
    // flights one lane served, and the reaping handoffs and contended
    // reap-lock attempts that kept them moving.
    live_inline_max_per_lane,
    live_inline_reap_handoffs,
    live_inline_reap_contentions,
    // Operator counters for the read deadline path: a final caller-visible
    // timeout, and a submission-time retry of an idempotent member read.
    read_timeouts,
    read_retries,
    // Admission credit and completion signalling. `admission_parks` counts a
    // real park on the credit signal, `admission_wakes` counts every wake it
    // emitted. One completion batch retires every flight that one poll
    // finished, and `completion_wakes` counts the condvar wakes that batch
    // emitted, so `completion_wakes / completion_batches` is the measured
    // wake-ups per completion.
    admission_parks,
    admission_wakes,
    completion_batches,
    completion_wakes,
    // Batched reads. `batch_pages` counts a `ReadBatch` that has at least one
    // member to fetch and `batch_waves` counts one admitted owner request, so
    // `batch_waves / batch_pages` is the measured waves per page. The per-owner
    // byte share refuses a reservation only while that owner retains bytes;
    // every refusal is load, so it is counted separately from a global
    // shortage.
    batch_pages,
    batch_waves,
    admission_retry_owner_bytes,
    // Batched decode. A page large enough to be worth one handoff is decoded by
    // the fixed decode pool; a small page and every point read decode inline on
    // the caller. `decode_pool_queue_wait_ns` is the sum, over the chunks of
    // pooled batches, of the wait from submission to a worker starting them.
    decode_pool_batches,
    decode_inline_batches,
    decode_pool_queue_wait_ns,
);

/// Fixed log2 buckets of one completed owner read request.
///
/// Bucket 0 holds durations below 1 µs; bucket `k` (1..=16) holds
/// [2^(k-1), 2^k) µs; bucket 17 holds 2^16 µs (65536 µs) and above. The
/// export is cumulative: `le_X_us` sums the buckets strictly below X µs, and
/// the overflow bucket shows only as `count` minus `le_65536_us`.
const OWNER_REQUEST_BUCKETS: usize = 18;

/// The cumulative export names, one per bound: `le_X_us` counts the
/// completed owner requests whose duration was strictly below X µs. X
/// doubles from 1 µs to 65536 µs.
const OWNER_REQUEST_LE_NAMES: [&str; 17] = [
    "read_profile_owner_request_le_1_us",
    "read_profile_owner_request_le_2_us",
    "read_profile_owner_request_le_4_us",
    "read_profile_owner_request_le_8_us",
    "read_profile_owner_request_le_16_us",
    "read_profile_owner_request_le_32_us",
    "read_profile_owner_request_le_64_us",
    "read_profile_owner_request_le_128_us",
    "read_profile_owner_request_le_256_us",
    "read_profile_owner_request_le_512_us",
    "read_profile_owner_request_le_1024_us",
    "read_profile_owner_request_le_2048_us",
    "read_profile_owner_request_le_4096_us",
    "read_profile_owner_request_le_8192_us",
    "read_profile_owner_request_le_16384_us",
    "read_profile_owner_request_le_32768_us",
    "read_profile_owner_request_le_65536_us",
];

/// The bucket one completion duration falls into.
fn owner_request_bucket(elapsed_ns: u64) -> usize {
    let us = elapsed_ns / 1_000;
    if us == 0 {
        return 0;
    }
    // 63 - leading_zeros is floor(log2(us)) for us >= 1; +1 maps the
    // magnitude to the bucket whose lower bound is 2^magnitude µs, and the
    // clamp keeps the overflow bucket (2^16 µs and above) at index 17.
    let magnitude = (63 - us.leading_zeros()) as usize;
    (magnitude + 1).min(OWNER_REQUEST_BUCKETS - 1)
}

/// One owner-request histogram shard, padded so two lanes never write the
/// same cache line: 18 buckets span three lines, so the shard takes four.
#[derive(Default)]
#[repr(align(256))]
struct OwnerRequestShard([AtomicU64; OWNER_REQUEST_BUCKETS]);

impl OwnerRequestShard {
    fn record(&self, elapsed_ns: u64) {
        // Relaxed: statistics, not a handoff.
        self.0[owner_request_bucket(elapsed_ns)].fetch_add(1, Ordering::Relaxed);
    }
}

/// The owner-request completion histogram, one shard per lane slot, fixed at
/// open, as in [`FlightShards`].
struct OwnerRequestShards {
    shards: Box<[OwnerRequestShard]>,
}

impl Default for OwnerRequestShards {
    /// One shard for a set that no configuration has sized yet (tests, a
    /// diagnostics value built before open).
    fn default() -> Self {
        Self::new(1)
    }
}

impl OwnerRequestShards {
    fn new(lanes: usize) -> Self {
        Self {
            shards: (0..lanes.max(1))
                .map(|_| OwnerRequestShard::default())
                .collect(),
        }
    }
    fn get(&self, slot: usize) -> &OwnerRequestShard {
        // Bounded by construction: the modulo keeps a slot index inside the
        // fixed shard array (an owner's set is indexed by its own lane index).
        &self.shards[slot % self.shards.len()]
    }
    /// Sequential relaxed loads: independent statistics, not a globally
    /// atomic cut.
    fn totals(&self) -> [u64; OWNER_REQUEST_BUCKETS] {
        let mut totals = [0u64; OWNER_REQUEST_BUCKETS];
        for shard in &self.shards {
            for (index, bucket) in shard.0.iter().enumerate() {
                totals[index] += bucket.load(Ordering::Relaxed);
            }
        }
        totals
    }
}

#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl ReadDiagnostics {
    /// One completed owner read request on `slot` (an owner lane): its
    /// admission-to-completion duration goes into the fixed log2 histogram.
    /// Recorded for every completed request, sampled or not: the max-of-5
    /// tail of a batched call needs the whole distribution.
    pub(super) fn note_owner_request(&self, slot: usize, elapsed_ns: u64) {
        self.owner_requests.get(slot).record(elapsed_ns);
    }
}

/// The sampled completion counters of one owner lane.
///
/// A lane worker completes its own lane's flights and an inline flight runs on
/// the caller's thread against the lane it borrowed, so every counter here is
/// written under one lane's causality only. No shard shares a cache line with
/// another lane, so a completion never contends on an atomic; `FlightShards`
/// sums the shards for the export.
#[derive(Default)]
#[repr(align(64))]
pub(super) struct FlightCounters {
    actor_completed: AtomicU64,
    inline_completed: AtomicU64,
    inline_ns: AtomicU64,
    errors: AtomicU64,
    sampled_admission_failures: AtomicU64,
    flight_ns: AtomicU64,
    flight_count: AtomicU64,
    flight_max_ns: AtomicU64,
}

/// The completion export of one `ReadDiagnostics`: the sum over its shards.
#[derive(Clone, Copy, Default)]
struct FlightTotals {
    actor_completed: u64,
    inline_completed: u64,
    inline_ns: u64,
    errors: u64,
    sampled_admission_failures: u64,
    flight_ns: u64,
    flight_count: u64,
    flight_max_ns: u64,
}

impl FlightCounters {
    /// Time one sampled flight: the sum, the sample count and the peak.
    fn timing(&self, elapsed_ns: u64) {
        // Relaxed: live timing annotations are statistics, not a handoff.
        self.flight_ns.fetch_add(elapsed_ns, Ordering::Relaxed);
        self.flight_count.fetch_add(1, Ordering::Relaxed);
        // A load first: only a new peak takes the compare-exchange loop, and a
        // stale (smaller) read can never hide a larger concurrent peak.
        if elapsed_ns > self.flight_max_ns.load(Ordering::Relaxed) {
            self.flight_max_ns.fetch_max(elapsed_ns, Ordering::Relaxed);
        }
    }
    /// One sampled completion that reached the device. `completed` and
    /// `nvme_completed` are derived from the route counters at export.
    fn actor_complete(&self, elapsed_ns: Option<u64>, failed: bool) {
        // Relaxed: completion statistics, not a flight handoff.
        self.actor_completed.fetch_add(1, Ordering::Relaxed);
        if let Some(ns) = elapsed_ns {
            self.timing(ns);
        }
        if failed {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
    }
    /// One sampled completion of the caller-inline route.
    fn inline_complete(&self, elapsed_ns: u64, failed: bool) {
        // Relaxed: completion statistics, not a flight handoff.
        self.inline_completed.fetch_add(1, Ordering::Relaxed);
        // The route's own duration sum, separate from the flight maximum and
        // count that `timing` keeps for both routes.
        self.inline_ns.fetch_add(elapsed_ns, Ordering::Relaxed);
        self.timing(elapsed_ns);
        if failed {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
    }
    /// One sampled request the coordinator could not hand to its reactor: a
    /// completion and an error of the actor route, but no NVMe flight and no
    /// owner profile, which is the difference the export applies.
    fn admission_failed(&self) {
        // Relaxed: completion statistics, not a flight handoff.
        self.actor_completed.fetch_add(1, Ordering::Relaxed);
        self.sampled_admission_failures
            .fetch_add(1, Ordering::Relaxed);
        self.errors.fetch_add(1, Ordering::Relaxed);
    }
    fn add_into(&self, totals: &mut FlightTotals) {
        // Relaxed: a snapshot is weakly consistent while reads run.
        totals.actor_completed += self.actor_completed.load(Ordering::Relaxed);
        totals.inline_completed += self.inline_completed.load(Ordering::Relaxed);
        totals.inline_ns += self.inline_ns.load(Ordering::Relaxed);
        totals.errors += self.errors.load(Ordering::Relaxed);
        totals.sampled_admission_failures +=
            self.sampled_admission_failures.load(Ordering::Relaxed);
        totals.flight_ns += self.flight_ns.load(Ordering::Relaxed);
        totals.flight_count += self.flight_count.load(Ordering::Relaxed);
        totals.flight_max_ns = totals
            .flight_max_ns
            .max(self.flight_max_ns.load(Ordering::Relaxed));
    }
}

/// One shard per owner lane, fixed at open.
///
/// The shard count is the number of lanes this set covers, so a slot (an
/// owner's lane index) never aliases two lanes' work: the global set covers
/// `owners * lanes` and an owner's set covers that owner's lanes.
pub(super) struct FlightShards {
    shards: Box<[FlightCounters]>,
}

impl Default for FlightShards {
    /// One shard for a set that no configuration has sized yet (tests, a
    /// diagnostics value built before open).
    fn default() -> Self {
        Self::new(1)
    }
}

impl FlightShards {
    fn new(lanes: usize) -> Self {
        Self {
            shards: (0..lanes.max(1))
                .map(|_| FlightCounters::default())
                .collect(),
        }
    }
    fn get(&self, slot: usize) -> &FlightCounters {
        // Bounded by construction: the modulo keeps a slot index inside the
        // fixed shard array (an owner's set is indexed by its own lane index).
        &self.shards[slot % self.shards.len()]
    }
    fn totals(&self) -> FlightTotals {
        let mut totals = FlightTotals::default();
        for shard in &self.shards {
            shard.add_into(&mut totals);
        }
        totals
    }
}

#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl ReadDiagnostics {
    /// One sampled completion of the actor route on `slot` (an owner lane).
    pub(super) fn nvme_complete(&self, slot: usize, elapsed_ns: Option<u64>, failed: bool) {
        self.flight.get(slot).actor_complete(elapsed_ns, failed);
    }
    /// One sampled completion of the caller-inline route on `slot`.
    pub(super) fn inline_flight_complete(&self, slot: usize, elapsed_ns: u64, failed: bool) {
        self.flight.get(slot).inline_complete(elapsed_ns, failed);
    }
    /// One sampled request refused before the reactor, on `slot`.
    pub(super) fn admission_failed(&self, slot: usize) {
        self.flight.get(slot).admission_failed();
    }
    /// Exported actor-route completions, summed over the shards. Test-only:
    /// production reads the name through `visit`.
    #[cfg(test)]
    pub(super) fn actor_completed(&self) -> u64 {
        self.flight.totals().actor_completed
    }
    /// Exported `completed`, summed over the shards. Test-only.
    #[cfg(test)]
    pub(super) fn completed(&self) -> u64 {
        let totals = self.flight.totals();
        totals
            .inline_completed
            .saturating_add(totals.actor_completed)
    }
    /// Exported owner-request completion total, summed over the shards.
    /// Test-only: production reads the names through `visit`.
    #[cfg(test)]
    pub(super) fn owner_request_count(&self) -> u64 {
        self.owner_requests.totals().iter().sum()
    }
    pub(super) fn select(&self) -> bool {
        // Once exhausted (and by default), no RMW or timestamp is performed.
        if self.remaining.load(Ordering::Relaxed) == 0 {
            return false;
        }
        let selected = self
            .remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if selected {
            self.selected.fetch_add(1, Ordering::Relaxed);
        }
        selected
    }
    /// True while the finite sample still selects reads.
    ///
    /// One relaxed load and no RMW: a spent sample disarms the per-read stage
    /// timers instead of leaving them armed forever. `limit` stays nonzero, so
    /// the export still reports that a sample was requested.
    pub(super) fn timing(&self) -> bool {
        self.remaining.load(Ordering::Relaxed) != 0
    }
}

/// Lock-free local snapshot handle; keeps no connection or database owner alive.
#[derive(Clone)]
pub struct ReadProfileMonitor {
    pub(super) state: Arc<State>,
}
impl ReadProfileMonitor {
    pub fn visit(&self, set: &mut impl FnMut(&'static str, u64)) {
        self.state.diagnostics.visit(set);
        set(
            "read_singleflight_coalesced_members",
            self.state.coalesced_members.load(Ordering::Relaxed),
        );
        set(
            "read_singleflight_metadata_bytes",
            self.state.flight_metadata_bytes as u64,
        );
        // Coverage of the best-effort fingerprint index: a probe miss is a
        // coalescing miss, not an error. Exported so the loss is visible.
        let (probe_misses, coalesced) = self.state.index_coverage();
        set("read_singleflight_index_probe_misses", probe_misses);
        set("read_singleflight_index_coalesced", coalesced);
    }
    /// Sequential, lock-free snapshots of configured partitions; not a global cut.
    pub fn visit_partitions(&self, set: &mut impl FnMut(u32, &'static str, u64)) {
        for (partition, diagnostics) in self.state.owner_diagnostics.iter() {
            diagnostics.visit(&mut |name, value| {
                if name.starts_with("read_profile_live_")
                    || matches!(
                        name,
                        "read_profile_completed"
                            | "read_profile_inline_completed"
                            | "read_profile_actor_completed"
                            | "read_profile_errors"
                            | "read_profile_failed_owner_profile_not_applicable"
                            | "read_profile_read_timeouts"
                            | "read_profile_read_retries"
                            | "read_profile_admission_retry_owner_bytes"
                    )
                {
                    set(*partition, name, value);
                }
            });
        }
    }
}

/// A deadline the caller observes: typed, so the value path can tell a
/// transient deadline from a broken authority and may retry the read.
pub(crate) fn deadline_error(message: &'static str) -> LocalDbError {
    LocalDbError::with_kind(std::io::ErrorKind::TimedOut, message)
}

impl State {
    /// Fingerprint-index lookups that probed without a match, and lookups that
    /// joined a flight, summed over owners.
    pub(super) fn index_coverage(&self) -> (u64, u64) {
        let mut misses = 0u64;
        let mut coalesced = 0u64;
        for registry in &self.flights {
            misses += registry.probe_misses();
            coalesced += registry.coalesced();
        }
        (misses, coalesced)
    }

    /// One caller-visible read timeout, per service and per owner partition.
    pub(super) fn note_read_timeout(&self, node: usize) {
        self.diagnostics
            .read_timeouts
            .fetch_add(1, Ordering::Relaxed);
        if let Some((_, owner)) = self.owner_diagnostics.get(node) {
            owner.read_timeouts.fetch_add(1, Ordering::Relaxed);
        }
    }
    /// Submission-time retries of one idempotent member request.
    pub(super) fn note_read_retries(&self, node: usize, retries: u8) {
        if retries == 0 {
            return;
        }
        let retries = u64::from(retries);
        self.diagnostics
            .read_retries
            .fetch_add(retries, Ordering::Relaxed);
        if let Some((_, owner)) = self.owner_diagnostics.get(node) {
            owner.read_retries.fetch_add(retries, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests;
