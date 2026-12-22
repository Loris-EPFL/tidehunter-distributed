use super::*;
use std::collections::BTreeMap;

/// The timing gate follows the sample budget: it is open while reads are
/// selected and closes when the budget is spent, while the export flag stays
/// set. One relaxed load, no read-modify-write.
#[test]
fn the_timing_gate_closes_with_the_sample_budget() {
    let diagnostics = ReadDiagnostics::default();
    diagnostics.limit.store(2, Ordering::Relaxed);
    diagnostics.remaining.store(2, Ordering::Relaxed);
    assert!(diagnostics.timing(), "an armed sample times its reads");
    assert!(diagnostics.select(), "the first read is selected");
    assert!(diagnostics.timing(), "one sample is still available");
    assert!(diagnostics.select(), "the second read is selected");
    assert!(
        !diagnostics.timing(),
        "a spent sample disarms the stage timers"
    );
    assert!(!diagnostics.select(), "a spent sample selects nothing");
    assert_eq!(
        diagnostics.limit.load(Ordering::Relaxed),
        2,
        "the export still reports that a sample was requested"
    );
    assert_eq!(
        diagnostics.selected.load(Ordering::Relaxed),
        2,
        "exactly the budget was selected"
    );
}

/// The nine exported names one completion can move.
const COMPLETION_EXPORTS: [&str; 10] = [
    "read_profile_completed",
    "read_profile_nvme_completed",
    "read_profile_failed_owner_profile_not_applicable",
    "read_profile_errors",
    "read_profile_inline_completed",
    "read_profile_inline_ns",
    "read_profile_actor_completed",
    "read_profile_nvme_flight_ns",
    "read_profile_nvme_flight_count",
    "read_profile_nvme_flight_max_ns",
];

/// The accounting before the counters were collapsed: one counter per exported
/// name, updated at each completion site. The collapsed implementation must
/// export exactly these values.
#[derive(Default)]
struct Reference {
    completed: u64,
    nvme_completed: u64,
    errors: u64,
    failed_owner: u64,
    inline_completed: u64,
    inline_ns: u64,
    actor_completed: u64,
    flight_ns: u64,
    flight_count: u64,
    flight_max_ns: u64,
}

impl Reference {
    fn timing(&mut self, ns: u64) {
        self.flight_ns += ns;
        self.flight_count += 1;
        self.flight_max_ns = self.flight_max_ns.max(ns);
    }
    /// `ReadDiagnostics::nvme_complete`.
    fn actor(&mut self, ns: Option<u64>, failed: bool) {
        self.nvme_completed += 1;
        if let Some(ns) = ns {
            self.timing(ns);
        }
        self.completed += 1;
        self.actor_completed += 1;
        if failed {
            self.errors += 1;
            self.failed_owner += 1;
        }
    }
    /// The inline route's completion block in `read_live_inline`.
    fn inline(&mut self, ns: u64, failed: bool) {
        self.completed += 1;
        self.inline_completed += 1;
        self.inline_ns += ns;
        self.timing(ns);
        self.nvme_completed += 1;
        if failed {
            self.errors += 1;
            self.failed_owner += 1;
        }
    }
    /// The admission failure of a sampled request: no NVMe flight, no profile.
    fn admission_failed(&mut self) {
        self.completed += 1;
        self.actor_completed += 1;
        self.errors += 1;
    }
    fn exports(&self) -> BTreeMap<&'static str, u64> {
        BTreeMap::from([
            ("read_profile_completed", self.completed),
            ("read_profile_nvme_completed", self.nvme_completed),
            (
                "read_profile_failed_owner_profile_not_applicable",
                self.failed_owner,
            ),
            ("read_profile_errors", self.errors),
            ("read_profile_inline_completed", self.inline_completed),
            ("read_profile_inline_ns", self.inline_ns),
            ("read_profile_actor_completed", self.actor_completed),
            ("read_profile_nvme_flight_ns", self.flight_ns),
            ("read_profile_nvme_flight_count", self.flight_count),
            ("read_profile_nvme_flight_max_ns", self.flight_max_ns),
        ])
    }
}

fn completion_exports(diagnostics: &ReadDiagnostics) -> BTreeMap<&'static str, u64> {
    let mut all = BTreeMap::new();
    diagnostics.visit(&mut |name, value| {
        all.insert(name, value);
    });
    let exports = COMPLETION_EXPORTS
        .iter()
        .map(|name| {
            (
                *name,
                *all.get(name)
                    .unwrap_or_else(|| panic!("{name} is not exported")),
            )
        })
        .collect::<BTreeMap<_, _>>();
    // No completion counter may be exported under a name this test does not
    // know: a leftover per-name counter would double count.
    let mut unexpected = Vec::new();
    for name in all.keys() {
        let completion_name = name.contains("completed")
            || name.contains("failed_owner")
            || *name == "read_profile_errors";
        if completion_name && !COMPLETION_EXPORTS.contains(name) {
            unexpected.push(*name);
        }
    }
    assert!(
        unexpected.is_empty(),
        "unexpected completion exports {unexpected:?}"
    );
    exports
}

/// One fixed completion sequence, replayed through the collapsed counters and
/// through the pre-collapse accounting: every exported name and value matches.
#[test]
fn completion_exports_match_the_pre_collapse_accounting() {
    // Three lanes of one owner: every completion is charged to a lane shard,
    // and the export must still be the sum.
    let diagnostics = ReadDiagnostics::with_lanes(3);
    let mut reference = Reference::default();
    let sequence: [(Option<u64>, bool); 8] = [
        (Some(1_000), false),
        (Some(2_500), false),
        (Some(500), false),
        (None, true),
        (Some(700), false),
        (Some(900), true),
        (Some(1_000), true),
        (Some(400), false),
    ];
    for (index, (ns, failed)) in sequence.into_iter().enumerate() {
        if index == 5 {
            // The inline route times its own flight; the actor route times only
            // a submitted one. Interleave both so both counters move.
            diagnostics.inline_flight_complete(index, 300, false);
            reference.inline(300, false);
        }
        diagnostics.nvme_complete(index, ns, failed);
        reference.actor(ns, failed);
    }
    diagnostics.inline_flight_complete(2, 200, true);
    reference.inline(200, true);
    // A sampled request refused before the reactor: completed and errors rise,
    // nvme_completed and the profile failure do not.
    diagnostics.admission_failed(1);
    reference.admission_failed();

    assert_eq!(
        completion_exports(&diagnostics),
        reference.exports(),
        "the collapsed counters export the pre-collapse values"
    );
}

/// A refused sampled admission is a completion and an error of the actor
/// route, but not an NVMe flight and not an owner-profile failure.
#[test]
fn a_refused_admission_is_not_an_nvme_completion() {
    let diagnostics = ReadDiagnostics::with_lanes(2);
    diagnostics.admission_failed(1);
    let exports = completion_exports(&diagnostics);
    assert_eq!(exports["read_profile_completed"], 1, "it is a completion");
    assert_eq!(exports["read_profile_actor_completed"], 1, "actor route");
    assert_eq!(exports["read_profile_errors"], 1, "it is an error");
    assert_eq!(
        exports["read_profile_nvme_completed"], 0,
        "no NVMe flight was admitted"
    );
    assert_eq!(
        exports["read_profile_failed_owner_profile_not_applicable"], 0,
        "no owner profile was attempted"
    );
    assert_eq!(
        exports["read_profile_nvme_flight_count"], 0,
        "a refused admission has no flight duration"
    );
}

/// Lane shards are separate counters that export as one sum: a lane's shard is
/// charged only by that lane, and the export does not lose or double count.
#[test]
fn lane_shards_export_one_sum() {
    let diagnostics = ReadDiagnostics::with_lanes(2);
    assert_eq!(diagnostics.completed(), 0, "a fresh set exports nothing");
    diagnostics.nvme_complete(0, Some(100), false);
    diagnostics.nvme_complete(1, Some(300), false);
    diagnostics.nvme_complete(1, Some(600), false);
    diagnostics.inline_flight_complete(0, 200, false);
    diagnostics.admission_failed(1);
    let exports = completion_exports(&diagnostics);
    assert_eq!(
        exports["read_profile_actor_completed"], 4,
        "both lanes' actor completions are summed, including the refused admission"
    );
    assert_eq!(
        exports["read_profile_inline_completed"], 1,
        "the inline completion lands on its lane's shard"
    );
    assert_eq!(
        exports["read_profile_completed"], 5,
        "completed counts both routes of both lanes plus the refused admission"
    );
    assert_eq!(
        exports["read_profile_nvme_flight_ns"], 1_200,
        "flight sums add across the shards"
    );
    assert_eq!(
        exports["read_profile_nvme_flight_max_ns"], 600,
        "the export keeps the largest peak of the shards"
    );
    assert_eq!(
        exports["read_profile_errors"], 1,
        "the refused admission is the only error"
    );
}

/// The untouched counters keep their exported names and values.
#[test]
fn unrelated_counters_keep_their_exports() {
    let diagnostics = ReadDiagnostics::default();
    diagnostics.live_inline.store(3, Ordering::Relaxed);
    diagnostics.batch_pages.store(7, Ordering::Relaxed);
    let mut exports = BTreeMap::new();
    diagnostics.visit(&mut |name, value| {
        exports.insert(name, value);
    });
    assert_eq!(
        exports["read_profile_live_inline"], 3,
        "an unrelated counter is exported unchanged"
    );
    assert_eq!(
        exports["read_profile_batch_pages"], 7,
        "an unrelated counter is exported unchanged"
    );
    assert!(
        exports.contains_key("read_profile_enabled"),
        "the export flag stays"
    );
}

/// Bench hook for the per-RMW cost the collapse removed: the pre-collapse
/// completion wrote one shared counter per exported name (6-8 atomic
/// read-modify-writes plus a peak compare-exchange), the collapsed one writes
/// one route counter plus the flight timing (3-4) into the completing lane's
/// shard, which no other lane touches. Both sequences run here on the same
/// machine, so the printed difference is measured, not assumed; no timing
/// assertion, so a loaded host cannot fail it. Single-threaded, so this is the
/// instruction cost: the contended-cacheline saving at high concurrency is
/// larger and is not reproducible in-process.
#[test]
#[ignore = "measurement: run with --ignored --nocapture"]
fn read_completion_rmw_cost() {
    /// The pre-collapse counters: one atomic per exported name.
    #[derive(Default)]
    struct PreCollapse {
        nvme_completed: AtomicU64,
        flight_ns: AtomicU64,
        flight_count: AtomicU64,
        flight_max_ns: AtomicU64,
        completed: AtomicU64,
        actor_completed: AtomicU64,
        errors: AtomicU64,
        failed_owner: AtomicU64,
    }
    impl PreCollapse {
        fn nvme_complete(&self, elapsed_ns: Option<u64>, failed: bool) {
            self.nvme_completed.fetch_add(1, Ordering::Relaxed);
            if let Some(ns) = elapsed_ns {
                self.flight_ns.fetch_add(ns, Ordering::Relaxed);
                self.flight_count.fetch_add(1, Ordering::Relaxed);
                self.flight_max_ns.fetch_max(ns, Ordering::Relaxed);
            }
            self.completed.fetch_add(1, Ordering::Relaxed);
            self.actor_completed.fetch_add(1, Ordering::Relaxed);
            if failed {
                self.errors.fetch_add(1, Ordering::Relaxed);
                self.failed_owner.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    const ITERATIONS: u64 = 1_000_000;
    let one = AtomicU64::new(0);
    let started = std::time::Instant::now();
    for _ in 0..ITERATIONS {
        one.fetch_add(1, Ordering::Relaxed);
    }
    let per_rmw = started.elapsed().as_nanos() as f64 / ITERATIONS as f64;

    // Steady state: the flight maximum stops moving after the first few
    // thousand samples, which is what a warm run looks like.
    let duration = |index: u64| Some(index % 5_000);
    let old = PreCollapse::default();
    let started = std::time::Instant::now();
    for index in 0..ITERATIONS {
        old.nvme_complete(duration(index), index % 64 == 0);
    }
    let old_ns = started.elapsed().as_nanos() as f64 / ITERATIONS as f64;

    // Two lanes, alternating: the completing lane's own shard, as in service.
    let new = ReadDiagnostics::with_lanes(2);
    let started = std::time::Instant::now();
    for index in 0..ITERATIONS {
        new.nvme_complete((index % 8) as usize, duration(index), index % 64 == 0);
    }
    let new_ns = started.elapsed().as_nanos() as f64 / ITERATIONS as f64;

    println!(
        "one set: relaxed fetch_add {per_rmw:.2} ns; pre-collapse {old_ns:.2} ns ({:.1} RMW); \
         collapsed {new_ns:.2} ns ({:.1} RMW); removed {:.2} ns per set, {:.2} ns per \
         completion (a completion updates the global and the owner set)",
        old_ns / per_rmw,
        new_ns / per_rmw,
        old_ns - new_ns,
        2.0 * (old_ns - new_ns)
    );
}

/// The bucket edges are the powers of two in µs: below 1 µs, then
/// [2^(k-1), 2^k) µs, and the overflow bucket at 2^16 µs and above.
#[test]
fn owner_request_buckets_split_at_the_power_of_two_edges() {
    assert_eq!(
        owner_request_bucket(0),
        0,
        "zero duration is the lowest bucket"
    );
    assert_eq!(owner_request_bucket(999), 0, "999 ns is below 1 µs");
    assert_eq!(owner_request_bucket(1_000), 1, "1 µs opens bucket 1");
    assert_eq!(
        owner_request_bucket(1_999),
        1,
        "the whole [1, 2) µs range is bucket 1"
    );
    assert_eq!(owner_request_bucket(2_000), 2, "2 µs opens bucket 2");
    assert_eq!(owner_request_bucket(3_999), 2, "[2, 4) µs is bucket 2");
    assert_eq!(owner_request_bucket(4_000), 3, "4 µs opens bucket 3");
    assert_eq!(
        owner_request_bucket(65_535_999),
        16,
        "the last µs below the overflow bound is bucket 16"
    );
    assert_eq!(
        owner_request_bucket(65_536_000),
        17,
        "65536 µs opens the overflow bucket"
    );
    assert_eq!(
        owner_request_bucket(u64::MAX),
        17,
        "the overflow bucket clamps every larger duration"
    );
    assert_eq!(
        OWNER_REQUEST_LE_NAMES.len(),
        OWNER_REQUEST_BUCKETS - 1,
        "one cumulative name per bucket but the overflow bucket"
    );
}

/// Recorded requests move the cumulative exports: one bound per request, and
/// the total over every bucket. The shards sum, so no slot loses a request.
#[test]
fn owner_request_observations_export_cumulative_counts() {
    let diagnostics = ReadDiagnostics::with_lanes(2);
    diagnostics.note_owner_request(1, 1_500);
    let mut exports = BTreeMap::new();
    diagnostics.visit(&mut |name, value| {
        exports.insert(name, value);
    });
    assert_eq!(
        exports["read_profile_owner_request_le_1_us"], 0,
        "1500 ns is not below 1 µs"
    );
    assert_eq!(
        exports["read_profile_owner_request_le_2_us"], 1,
        "1500 ns is below 2 µs: exactly one completion"
    );
    assert_eq!(
        exports["read_profile_owner_request_le_4_us"], 1,
        "the cumulative count carries through the higher bounds"
    );
    assert_eq!(
        exports["read_profile_owner_request_count"], 1,
        "the total counts every recorded request"
    );
    // A second request on another lane lands in its own bucket and shard.
    diagnostics.note_owner_request(0, 300);
    diagnostics.visit(&mut |name, value| {
        exports.insert(name, value);
    });
    assert_eq!(
        exports["read_profile_owner_request_le_1_us"], 1,
        "300 ns is below 1 µs"
    );
    assert_eq!(
        exports["read_profile_owner_request_count"], 2,
        "both lanes' requests are recorded"
    );
}
