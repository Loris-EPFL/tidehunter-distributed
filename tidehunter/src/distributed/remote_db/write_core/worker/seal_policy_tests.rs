//! Counted model of the S6 adaptive seal policy (design note §5.6).
//!
//! A row is one fleet cell: five owners, one put in flight per caller, a
//! 4 KiB frame. With `K_target` frames in flight the identity
//! `batches_per_frame = callers_per_owner / K_target` needs no timing, so the
//! model counts frames and bytes and reproduces the table exactly.
use crate::distributed::remote_db::{LeasedSealMode, LeasedSealPolicy};

const OWNERS: usize = 5;
const FRAME_BYTES: usize = 4096;

/// One row of the §5.6 table. `today_wa` is the measured cell; `None` marks a
/// caller count the note did not measure (it lists no today WA there).
struct Row {
    size: &'static str,
    callers: usize,
    today_wa: Option<usize>,
    k_target: usize,
    batches_per_frame_tenths: usize,
    proposed_wa: usize,
}

const ROWS: [Row; 6] = [
    Row {
        size: "64 B",
        callers: 16,
        today_wa: Some(2_641),
        k_target: 2,
        batches_per_frame_tenths: 16,
        proposed_wa: 2_560,
    },
    Row {
        size: "64 B",
        callers: 36,
        today_wa: None,
        k_target: 4,
        batches_per_frame_tenths: 18,
        proposed_wa: 2_276,
    },
    Row {
        size: "256 B",
        callers: 16,
        today_wa: Some(2_725),
        k_target: 2,
        batches_per_frame_tenths: 16,
        proposed_wa: 2_560,
    },
    Row {
        size: "256 B",
        callers: 36,
        today_wa: None,
        k_target: 4,
        batches_per_frame_tenths: 18,
        proposed_wa: 2_276,
    },
    Row {
        size: "1 KiB",
        callers: 16,
        today_wa: Some(2_863),
        k_target: 2,
        batches_per_frame_tenths: 16,
        proposed_wa: 2_560,
    },
    Row {
        size: "1 KiB",
        callers: 36,
        today_wa: None,
        k_target: 4,
        batches_per_frame_tenths: 18,
        proposed_wa: 2_276,
    },
];

/// Callers of one owner. The remainder owners carry the extra caller, so the
/// rows keep their exact totals (16 = 4+3+3+3+3, 36 = 8+7+7+7+7).
fn callers_of_owner(callers: usize, owner: usize) -> usize {
    callers / OWNERS + usize::from(owner < callers % OWNERS)
}

/// `K_target = ceil(callers / p_min)` per owner, clamped by the configured
/// target. The fleet totals then give `p = callers / frames` and
/// `WA = frames * frame_bytes / callers`.
#[test]
fn write_amplification_table_is_reproduced_by_counted_frames_and_bytes() {
    // §5.6 chooses K from caller occupancy alone; the optional hard target is
    // a packed-page knob and stays absent here.
    let policy = LeasedSealPolicy {
        target_inflight: None,
        max_wait_us: 0,
        min_batches_per_frame: 2.0,
        mode: LeasedSealMode::Adaptive,
    };
    for row in ROWS {
        let mut frames = 0usize;
        let mut puts = 0usize;
        for owner in 0..OWNERS {
            let callers = callers_of_owner(row.callers, owner);
            let k_target = policy.k_target(callers, usize::MAX);
            assert_eq!(
                k_target, row.k_target,
                "{} c={}: owner {owner} K_target",
                row.size, row.callers
            );
            // One put in flight per caller fills exactly `K_target` frames.
            frames += k_target;
            puts += callers;
        }
        assert_eq!(puts, row.callers, "{}: caller total", row.size);
        let tenths = puts * 10 / frames;
        assert_eq!(
            tenths, row.batches_per_frame_tenths,
            "{} c={}: batches per frame",
            row.size, row.callers
        );
        let wa = (frames * FRAME_BYTES).div_ceil(puts);
        assert_eq!(
            wa, row.proposed_wa,
            "{} c={}: WAL bytes per put",
            row.size, row.callers
        );
        if let Some(today) = row.today_wa {
            assert!(
                wa < today,
                "{} c={}: the policy did not lower write amplification: {wa} vs {today}",
                row.size,
                row.callers
            );
            let change = (today - wa) as f64 * 100.0 / today as f64;
            let documented = match (row.size, row.callers) {
                ("64 B", 16) => 3.0,
                ("256 B", 16) => 6.0,
                ("1 KiB", 16) => 11.0,
                _ => unreachable!("a measured row has a documented delta"),
            };
            assert!(
                (change.round() - documented).abs() <= 1.0,
                "{} c={}: delta {change:.1}% differs from the documented {documented}%",
                row.size,
                row.callers
            );
        }
    }
}

/// The formula itself: ceiling of `unresolved / p_min`, clamped to the
/// low-load floor and to the configured target, and `p_min == 0` leaves only
/// that target.
#[test]
fn k_target_is_the_ceiling_of_unresolved_over_p_min_below_the_target() {
    let unbounded = LeasedSealPolicy {
        target_inflight: None,
        max_wait_us: 0,
        min_batches_per_frame: 2.0,
        mode: LeasedSealMode::Adaptive,
    };
    for (unresolved, expected) in [(0, 1), (1, 1), (2, 2), (3, 2), (4, 2), (5, 3), (100, 31)] {
        assert_eq!(
            unbounded.k_target(unresolved, 31),
            expected,
            "unresolved {unresolved} at p_min 2"
        );
    }
    assert_eq!(
        unbounded.k_target(100, 31),
        31,
        "the transport limit clamps the bound"
    );
    let targeted = LeasedSealPolicy {
        target_inflight: Some(2),
        max_wait_us: 0,
        min_batches_per_frame: 2.0,
        mode: LeasedSealMode::Adaptive,
    };
    assert_eq!(
        targeted.k_target(100, 31),
        2,
        "the configured target clamps below the limit"
    );
    assert_eq!(targeted.k_target(1, 1), 1, "a one-slot window still seals");
    let disabled = LeasedSealPolicy {
        target_inflight: Some(3),
        max_wait_us: 0,
        min_batches_per_frame: 0.0,
        mode: LeasedSealMode::Adaptive,
    };
    assert_eq!(
        disabled.k_target(1, 31),
        3,
        "p_min zero leaves only the target"
    );
    assert_eq!(
        disabled.k_target(1, 2),
        2,
        "the limit still caps a disabled coalescing bound"
    );
}

/// The adaptive policy keeps low-load latency: a lone caller targets one
/// frame, and a second caller gets its own frame instead of waiting a full
/// round trip behind the first. Its coalescing bound starts to apply only
/// with more callers. The engine default is now work-conserving; this test
/// pins the adaptive arm explicitly.
#[test]
fn adaptive_policy_keeps_low_load_overlap() {
    let policy = LeasedSealPolicy {
        mode: LeasedSealMode::Adaptive,
        ..LeasedSealPolicy::default()
    };
    for unresolved in 0..=1 {
        assert_eq!(
            policy.k_target(unresolved, 31),
            1,
            "unresolved {unresolved} must target one frame"
        );
    }
    assert_eq!(
        policy.k_target(2, 31),
        2,
        "two callers must overlap as they do without the policy"
    );
    assert_eq!(
        policy.k_target(3, 31),
        2,
        "three callers coalesce into two frames"
    );
    assert_eq!(
        policy.k_target(2, 1),
        1,
        "a one-frame window cannot overlap"
    );
}

/// Work-conserving mode: `K_target` is the transport limit for every
/// unresolved count, so every assembled frame seals on the turn that found
/// it and a lone write seals at once. The configured target and the
/// coalescing bound are ignored; the limit still caps the bound.
#[test]
fn work_conserving_mode_targets_the_transport_limit() {
    let policy = LeasedSealPolicy {
        target_inflight: Some(2),
        max_wait_us: 0,
        min_batches_per_frame: 2.0,
        mode: LeasedSealMode::WorkConserving,
    };
    for unresolved in [0, 1, 2, 5, 100] {
        assert_eq!(
            policy.k_target(unresolved, 31),
            31,
            "work-conserving ignores unresolved {unresolved} and the target"
        );
    }
    assert_eq!(
        policy.k_target(100, 2),
        2,
        "the transport limit still caps the bound"
    );
    assert_eq!(
        LeasedSealPolicy::default().mode,
        LeasedSealMode::WorkConserving,
        "the default policy is the work-conserving rule"
    );
}
