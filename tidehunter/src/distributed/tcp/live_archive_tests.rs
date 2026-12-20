use super::*;
use crate::distributed::nvmeof::LiveQueueGeometry;
use crate::distributed::nvmeof::live_pool::ControllerResourceBudget;
use crate::distributed::nvmeof::live_storage::{FILES_PER_SUBSYSTEM, archive_shard_range};
use crate::distributed::tcp::live_client::LiveClientConfig;
use crate::distributed::tcp::live_wire::FencePrepareReport;

fn config(write_geometry: LiveQueueGeometry) -> LiveClientConfig {
    LiveClientConfig {
        host_nqn: "nqn.2026-01.test:coordinator".into(),
        host_id: [1; 16],
        owner_identities: Default::default(),
        max_inflight_requests: 32,
        leased_write_window: None,
        leased_sync: Default::default(),
        leased_flush_min_frame_bytes: 0,
        max_inflight_bytes: 4 * 1024 * 1024,
        connect_timeout_ms: 1000,
        io_timeout_ms: 1000,
        leased_durability: crate::distributed::durability::DurabilityTier::Native,
        lease_ahead: true,
        polled_writes: false,
        inline_reads: true,
        queue_geometry: write_geometry,
        archive_io_queues: None,
        archive_queue_size: None,
        archive_shards: None,
        archive_read_io_cap: None,
    }
}

fn report(
    archive_owner_files: u64,
    current_controllers: u32,
    old_attached_controllers: u32,
) -> FencePrepareReport {
    FencePrepareReport {
        archive_owner_files,
        current_controllers,
        current_write_geometry: None,
        max_mr: 16383,
        max_qp: 2044,
        old_attached_controllers,
    }
}

fn budget(max_mr: u64, max_qp: u64) -> ControllerResourceBudget {
    ControllerResourceBudget { max_mr, max_qp }
}

fn irdma() -> Option<ControllerResourceBudget> {
    Some(ControllerResourceBudget::from_device(16383, 2044))
}

fn plan_archive_open_for_test(
    reports: &[FencePrepareReport],
    config: &LiveClientConfig,
    budget: Option<ControllerResourceBudget>,
) -> Result<Vec<ArchiveOpenPlan>, ControllerBudgetExhausted> {
    plan_archive_open(reports, config, budget, (0, 0))
}

#[test]
fn worked_example_fits_the_irdma_budget_with_the_reconnect_reserve() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let reports: Vec<_> = (0..5).map(|_| report(1024, 1, 0)).collect();
    let plans = plan_archive_open_for_test(&reports, &config(write), irdma())
        .expect("the worked example fits irdma 16383/2044");
    assert_eq!(plans.len(), 5);
    for plan in &plans {
        assert_eq!(
            plan.geometry, write,
            "the archive geometry matches the base read geometry when the budget allows"
        );
        assert_eq!(plan.archive_shard_count, 1, "1024 files fit one shard");
        assert_eq!(
            plan.write_geometry, write,
            "the current write geometry is unchanged"
        );
    }
    // The base geometry (4/0/128) uses 10240 MR and 80 QP for the worked
    // example. A tight budget reduces io_a only as far as needed: 3/0/128
    // uses 9600 MR and 75 QP, 2/0/128 uses 8960 MR and 70 QP, and 1/0/128
    // uses 8320 MR and 65 QP.
    let reduced = plan_archive_open_for_test(&reports, &config(write), Some(budget(9600, 75)))
        .expect("a tight budget reduces io_a to three queues");
    assert_eq!(
        reduced[0].geometry,
        LiveQueueGeometry {
            io_queues: 3,
            queue_size: 128,
            poll_queues: 0,
        },
        "the budget gate reduces io_a only when needed"
    );
    let reduced = plan_archive_open_for_test(&reports, &config(write), Some(budget(8960, 70)))
        .expect("a tighter budget reduces io_a to two queues");
    assert_eq!(
        reduced[0].geometry,
        LiveQueueGeometry {
            io_queues: 2,
            queue_size: 128,
            poll_queues: 0,
        },
        "the budget gate reduces io_a to two queues"
    );
    let exact = plan_archive_open_for_test(&reports, &config(write), Some(budget(8320, 65)))
        .expect("the exact worked-example total fits at one I/O queue");
    assert_eq!(exact.len(), 5);
    assert_eq!(
        exact[0].geometry,
        LiveQueueGeometry {
            io_queues: 1,
            queue_size: 128,
            poll_queues: 0,
        },
        "the tightest fitting geometry is one I/O queue"
    );
    let error = plan_archive_open_for_test(&reports, &config(write), Some(budget(8319, 65)))
        .expect_err("one MR below the total must be refused");
    assert_eq!(error.used.0, 8320, "the reconnect reserve is included");
    assert_eq!(error.budget.max_mr, 8319);
    let error = plan_archive_open_for_test(&reports, &config(write), Some(budget(8320, 64)))
        .expect_err("one QP below the total must be refused");
    assert_eq!(error.used.1, 65, "the reconnect reserve is included");
}

#[test]
fn cpu_queue_count_is_a_soft_preference() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let reports: Vec<_> = (0..5).map(|_| report(1024, 1, 0)).collect();
    let plans = plan_archive_open_for_test(&reports, &config(write), irdma())
        .expect("50 connected queues over 16 CPUs is allowed when MR/QP fits");
    let queues: u32 = plans
        .iter()
        .map(|plan| {
            (plan.write_geometry.io_queues + plan.write_geometry.poll_queues + 1)
                + plan.archive_shard_count
                    * (plan.geometry.io_queues + plan.geometry.poll_queues + 1)
        })
        .sum();
    assert_eq!(queues, 50, "the worked example has 50 connected queues");
    assert!(queues > 16, "the queue count exceeds the CPU count");
}

#[test]
fn polled_write_rows_keep_their_poll_queue() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 1,
    };
    let plans = plan_archive_open_for_test(&[report(1024, 1, 0)], &config(write), irdma())
        .expect("polled archive geometry fits");
    assert_eq!(
        plans[0].geometry, write,
        "a polled row keeps its poll queue and base read geometry"
    );
}

#[test]
fn more_than_1024_archived_files_gives_two_shards() {
    let write = LiveQueueGeometry::default();
    let plans = plan_archive_open_for_test(&[report(1025, 1, 0)], &config(write), irdma())
        .expect("two archive shards fit");
    assert_eq!(
        plans[0].archive_shard_count, 2,
        "1025 files need two shards"
    );
    let plans = plan_archive_open_for_test(&[report(0, 1, 0)], &config(write), irdma())
        .expect("no archived files needs no archive shard");
    assert_eq!(
        plans[0].archive_shard_count, 0,
        "no archived files gives zero shards"
    );
}

#[test]
fn budget_exhaustion_is_typed_and_names_the_geometry() {
    let write = LiveQueueGeometry::default();
    let error =
        plan_archive_open_for_test(&[report(1024, 1, 0)], &config(write), Some(budget(100, 10)))
            .expect_err("a tiny budget must refuse the archive open");
    assert_eq!(
        error.geometry,
        LiveQueueGeometry {
            io_queues: 1,
            queue_size: 128,
            poll_queues: 0,
        },
        "the refusal names the selected archive geometry"
    );
    assert!(error.used.0 > error.budget.max_mr, "{error}");
    assert!(
        error
            .to_string()
            .contains("live controller resource bound exhausted"),
        "{error}"
    );
}

#[test]
fn old_attached_controllers_are_charged_at_the_largest_geometry() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let without_old = plan_archive_open_for_test(
        &[report(1024, 1, 0)],
        &config(write),
        Some(budget(100_000, 100_000)),
    )
    .expect("fits");
    let with_old = plan_archive_open_for_test(
        &[report(1024, 1, 1)],
        &config(write),
        Some(budget(100_000, 100_000)),
    )
    .expect("fits");
    assert_eq!(without_old.len(), 1);
    assert_eq!(with_old.len(), 1);
    // Without the old controller the base geometry fits 2560 MR, 20 QP.
    let without_old = plan_archive_open_for_test(
        &[report(1024, 1, 0)],
        &config(write),
        Some(budget(2560, 20)),
    )
    .expect("the base geometry fits without the old controller");
    assert_eq!(without_old[0].geometry, write);
    // With one old attached controller at the write geometry (640 MR, 5 QP)
    // the budget gate reduces io_a to 1 and still charges the old controller
    // at the write geometry: 640 reconnect + 1280 current + 256 archive + 640
    // old = 2816 MR; 5 + 10 + 2 + 5 = 22 QP.
    let error = plan_archive_open_for_test(
        &[report(1024, 1, 1)],
        &config(write),
        Some(budget(2560, 20)),
    )
    .expect_err("the old attached controller must be charged");
    assert_eq!(
        error.geometry,
        LiveQueueGeometry {
            io_queues: 1,
            queue_size: 128,
            poll_queues: 0,
        },
        "the budget gate reduces io_a to one queue"
    );
    assert_eq!(error.used.0, 2816, "old controller MR charge");
    assert_eq!(error.used.1, 22, "old controller QP charge");
}

#[test]
fn configured_archive_read_io_cap_lowers_the_geometry() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let mut capped = config(write);
    capped.archive_read_io_cap = Some(2);
    let plans = plan_archive_open_for_test(&[report(1024, 1, 0)], &capped, irdma())
        .expect("the capped geometry fits");
    assert_eq!(
        plans[0].geometry,
        LiveQueueGeometry {
            io_queues: 2,
            queue_size: 128,
            poll_queues: 0,
        },
        "the configured cap lowers the archive read I/O queue count"
    );
    let mut above_base = config(write);
    above_base.archive_read_io_cap = Some(16);
    let plans = plan_archive_open_for_test(&[report(1024, 1, 0)], &above_base, irdma())
        .expect("a cap above the base geometry does not raise it");
    assert_eq!(
        plans[0].geometry, write,
        "the configured cap can only lower the base read geometry"
    );
}

#[test]
fn tcp_has_no_mr_qp_budget() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let plans = plan_archive_open_for_test(&[report(1024, 1, 0)], &config(write), None)
        .expect("TCP has no MR/QP limit");
    assert_eq!(
        plans[0].geometry, write,
        "TCP keeps the base read geometry without a budget gate"
    );
}

#[test]
fn rdma_like_limit_refuses_before_any_connect() {
    let write = LiveQueueGeometry::default();
    let error =
        plan_archive_open_for_test(&[report(1024, 1, 0)], &config(write), Some(budget(100, 10)))
            .expect_err("an RDMA-like limit refuses the archive open");
    assert_eq!(
        error.geometry,
        LiveQueueGeometry {
            io_queues: 1,
            queue_size: 128,
            poll_queues: 0,
        },
        "the refusal names the smallest archive geometry"
    );
    assert_eq!(error.budget.max_mr, 100);
    assert_eq!(error.budget.max_qp, 10);
}

#[test]
fn archive_geometry_defaults_to_128_and_explicit_override_wins() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 32,
        poll_queues: 0,
    };
    let plans = plan_archive_open_for_test(&[report(1024, 1, 0)], &config(write), irdma())
        .expect("the default archive geometry fits the irdma budget");
    assert_eq!(
        plans[0].geometry,
        LiveQueueGeometry {
            io_queues: 4,
            queue_size: 128,
            poll_queues: 0,
        },
        "the archive queue size defaults to 128, not the base queue size"
    );
    let mut explicit = config(write);
    explicit.archive_queue_size = Some(32);
    let plans = plan_archive_open_for_test(&[report(1024, 1, 0)], &explicit, irdma())
        .expect("an explicit archive queue size fits the irdma budget");
    assert_eq!(
        plans[0].geometry,
        LiveQueueGeometry {
            io_queues: 4,
            queue_size: 32,
            poll_queues: 0,
        },
        "archive_queue_size overrides the default"
    );
    let mut explicit = config(write);
    explicit.archive_io_queues = Some(8);
    let plans = plan_archive_open_for_test(&[report(1024, 1, 0)], &explicit, irdma())
        .expect("eight explicit archive queues fit the irdma budget");
    assert_eq!(
        plans[0].geometry,
        LiveQueueGeometry {
            io_queues: 8,
            queue_size: 128,
            poll_queues: 0,
        },
        "archive_io_queues overrides the base geometry"
    );
    let mut explicit = config(write);
    explicit.archive_io_queues = Some(16);
    let plans = plan_archive_open_for_test(&[report(1024, 1, 0)], &explicit, None)
        .expect("TCP has no MR/QP limit");
    assert_eq!(
        plans[0].geometry.io_queues, 16,
        "TCP applies the explicit override without a budget gate"
    );
}

#[test]
fn budget_gate_reduces_the_explicit_archive_geometry() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let mut explicit = config(write);
    explicit.archive_io_queues = Some(8);
    // One owner, one current controller, one archive shard, no old controller.
    // At eight archive queues: 1152 reconnect + 1280 current + 1152 archive =
    // 3584 MR, 9 + 10 + 9 = 28 QP. At four queues: 640 + 1280 + 640 = 2560 MR,
    // 5 + 10 + 5 = 20 QP. At one queue: 640 + 1280 + 256 = 2176 MR, 17 QP.
    let reduced =
        plan_archive_open_for_test(&[report(1024, 1, 0)], &explicit, Some(budget(2560, 20)))
            .expect("a tight budget reduces the explicit geometry to four queues");
    assert_eq!(
        reduced[0].geometry, write,
        "the budget gate reduces the explicit archive geometry to four queues"
    );
    let reduced =
        plan_archive_open_for_test(&[report(1024, 1, 0)], &explicit, Some(budget(2176, 17)))
            .expect("the tightest budget reduces the explicit geometry to one queue");
    assert_eq!(
        reduced[0].geometry,
        LiveQueueGeometry {
            io_queues: 1,
            queue_size: 128,
            poll_queues: 0,
        },
        "the budget gate reduces the explicit archive geometry to one queue"
    );
}

#[test]
fn configured_cap_still_caps_the_explicit_archive_geometry() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let mut capped = config(write);
    capped.archive_io_queues = Some(8);
    capped.archive_read_io_cap = Some(2);
    let plans = plan_archive_open_for_test(&[report(1024, 1, 0)], &capped, irdma())
        .expect("the capped geometry fits");
    assert_eq!(
        plans[0].geometry,
        LiveQueueGeometry {
            io_queues: 2,
            queue_size: 128,
            poll_queues: 0,
        },
        "an explicit cap lowers the explicit archive geometry"
    );
    let mut above_base = config(write);
    above_base.archive_io_queues = Some(8);
    above_base.archive_read_io_cap = Some(16);
    let plans = plan_archive_open_for_test(&[report(1024, 1, 0)], &above_base, irdma())
        .expect("a cap above the explicit geometry does not raise it");
    assert_eq!(
        plans[0].geometry.io_queues, 8,
        "an explicit cap above the explicit geometry keeps eight queues"
    );
}

#[test]
fn archive_queue_size_override_sets_the_archive_queue_size() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let mut sized = config(write);
    sized.archive_queue_size = Some(32);
    let plans = plan_archive_open_for_test(&[report(1024, 1, 0)], &sized, irdma())
        .expect("the archive queue size override fits");
    assert_eq!(
        plans[0].geometry,
        LiveQueueGeometry {
            io_queues: 4,
            queue_size: 32,
            poll_queues: 0,
        },
        "archive_queue_size overrides the base queue size"
    );
}

#[test]
fn w1a_budget_usage_is_5440_mr_and_80_qp() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 32,
        poll_queues: 0,
    };
    let reports: Vec<_> = (0..5).map(|_| report(1024, 1, 0)).collect();
    let exact = plan_archive_open_for_test(&reports, &config(write), Some(budget(5440, 80)))
        .expect("the exact W1-a total fits at four archive queues");
    assert_eq!(
        exact[0].geometry.io_queues, 4,
        "the exact total keeps four archive queues"
    );
    let reduced = plan_archive_open_for_test(&reports, &config(write), Some(budget(5439, 80)))
        .expect("one MR below the total reduces the archive queues");
    assert_eq!(
        reduced[0].geometry.io_queues, 3,
        "one MR below the total reduces four archive queues to three"
    );
}

#[test]
fn lane_queue_is_balanced_round_robin() {
    let current: Vec<usize> = (0..8).map(|lane| lane_queue(lane, 4)).collect();
    let mut counts = [0usize; 4];
    for queue in current {
        counts[queue] += 1;
    }
    assert_eq!(
        counts,
        [2, 2, 2, 2],
        "eight lanes over four current queues give two lanes per queue"
    );
    let archive: Vec<usize> = (0..8).map(|lane| lane_queue(lane, 8)).collect();
    assert_eq!(
        archive,
        (0..8).collect::<Vec<_>>(),
        "eight lanes over eight archive queues map one lane to each queue"
    );
    let reduced: Vec<usize> = (0..8).map(|lane| lane_queue(lane, 3)).collect();
    let mut counts = [0usize; 3];
    for queue in reduced {
        counts[queue] += 1;
    }
    assert_eq!(
        counts,
        [3, 3, 2],
        "a reduced archive queue count keeps lanes per queue within one"
    );
}

#[test]
fn lane_pin_cpus_uses_whichever_controller_lease_exists() {
    let current: Vec<Vec<usize>> = (0..4).map(|queue| vec![queue]).collect();
    assert_eq!(
        lane_pin_cpus(8, None, Some(&current)),
        (0..8).map(|lane| Some(lane % 4)).collect::<Vec<_>>(),
        "no archive shards maps lanes to the current queues alone"
    );
    let archive: Vec<Vec<usize>> = (0..8).map(|queue| vec![queue]).collect();
    assert_eq!(
        lane_pin_cpus(8, Some(&archive), Some(&current)),
        (0..8).map(Some).collect::<Vec<_>>(),
        "eight archive queues map one lane to each archive queue"
    );
    assert_eq!(
        lane_pin_cpus(8, Some(&archive), None),
        (0..8).map(Some).collect::<Vec<_>>(),
        "an archive-only lease maps lanes to the archive queues"
    );
    assert_eq!(
        lane_pin_cpus(8, None, None),
        vec![None; 8],
        "no cached lease leaves every lane unpinned"
    );
}

#[test]
fn lane_cpu_prefers_the_balanced_current_queue() {
    let archive: Vec<Vec<usize>> = (0..8).map(|queue| vec![queue]).collect();
    let current: Vec<Vec<usize>> = (0..4).map(|queue| vec![queue, queue + 4]).collect();
    for lane in 0..8 {
        let cpu = lane_cpu(lane, &archive, &current).expect("lane has a CPU");
        assert_eq!(
            cpu, lane,
            "lane {lane} picks the CPU of archive queue {lane}"
        );
        assert_eq!(
            current.iter().position(|cpus| cpus.contains(&cpu)),
            Some(lane % 4),
            "lane {lane} CPU maps to current queue {}",
            lane % 4
        );
    }
    let disjoint_archive = vec![vec![0], vec![1]];
    let disjoint_current = vec![vec![2], vec![3]];
    assert_eq!(
        lane_cpu(0, &disjoint_archive, &disjoint_current),
        Some(0),
        "a lane with no shared CPU falls back to the first archive queue CPU"
    );
}

#[test]
fn archive_shards_sets_the_shard_count() {
    let write = LiveQueueGeometry::default();
    for (files, archive_shards, expected_shards) in [
        (3, 1, 1),
        (3, 2, 2),
        (3, 8, 3),
        (5, 2, 2),
        (5, 3, 3),
        (5, 8, 5),
        (1025, 2, 2),
        (2049, 2, 3),
    ] {
        let mut configured = config(write);
        configured.archive_shards = Some(archive_shards);
        let plans = plan_archive_open_for_test(&[report(files, 1, 0)], &configured, irdma())
            .expect("configured shard count fits");
        assert_eq!(
            plans[0].archive_shard_count, expected_shards,
            "{files} files at max {archive_shards} shards need {expected_shards} shards"
        );
        assert_eq!(
            plans[0].archive_shards,
            Some(archive_shards),
            "the plan carries the configured archive shard cap"
        );
    }
    let default = plan_archive_open_for_test(&[report(5, 1, 0)], &config(write), irdma())
        .expect("default shard count fits");
    assert_eq!(
        default[0].archive_shard_count, 1,
        "5 files fit one default shard"
    );
    assert_eq!(default[0].archive_shards, None, "unset stays absent");
    let mut explicit = config(write);
    explicit.archive_shards = Some(1);
    let explicit_plans = plan_archive_open_for_test(&[report(1025, 1, 0)], &explicit, irdma())
        .expect("explicit cap fits");
    let default_plans = plan_archive_open_for_test(&[report(1025, 1, 0)], &config(write), irdma())
        .expect("default cap fits");
    assert_eq!(
        explicit_plans[0].archive_shard_count, default_plans[0].archive_shard_count,
        "a cap below ceil(files/1024) cannot reduce the shard count"
    );
}

#[test]
fn archive_shard_ranges_are_contiguous_and_near_equal() {
    for (files, shards, expected) in [
        (3, 1, vec![(0, 3)]),
        (3, 2, vec![(0, 2), (2, 1)]),
        (5, 2, vec![(0, 3), (3, 2)]),
        (5, 3, vec![(0, 2), (2, 2), (4, 1)]),
        (1025, 2, vec![(0, 513), (513, 512)]),
        (2049, 3, vec![(0, 683), (683, 683), (1366, 683)]),
    ] {
        let ranges: Vec<(u64, u64)> = (0..shards)
            .map(|shard| archive_shard_range(files, shards, shard, Some(shards as u32)))
            .collect();
        assert_eq!(
            ranges, expected,
            "{files} files in {shards} shards must be contiguous and near-equal"
        );
        assert_eq!(
            ranges.iter().map(|(_, len)| len).sum::<u64>(),
            files,
            "every file belongs to exactly one shard"
        );
        assert!(
            ranges.iter().all(|(_, len)| *len <= FILES_PER_SUBSYSTEM),
            "no shard exceeds FILES_PER_SUBSYSTEM files"
        );
    }
    let default: Vec<(u64, u64)> = (0..2)
        .map(|shard| archive_shard_range(1025, 2, shard, None))
        .collect();
    assert_eq!(
        default,
        vec![(0, 1024), (1024, 1)],
        "unset archive_shards keeps today's 1024-file chunks"
    );
}

#[test]
fn budget_gate_counts_previous_epoch_archive_shards_still_in_the_pool() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let mut cfg = config(write);
    cfg.archive_shards = Some(2);
    let reports: Vec<_> = (0..5).map(|_| report(3, 1, 0)).collect();
    let limit = Some(budget(15_000, 200));
    let plans = plan_archive_open(&reports, &cfg, limit, (0, 0))
        .expect("the new controllers fit without old pool usage");
    assert_eq!(
        plans[0].archive_shard_count, 2,
        "3 files at max 2 shards give 2 shards"
    );
    // Previous-epoch archive shards are still in the pool: 5 owners x 2 shards
    // at 4/0/128 = 10 controllers = 6400 MR and 50 QP.
    let pool_used = (10 * 640, 10 * 5);
    let error = plan_archive_open(&reports, &cfg, limit, pool_used)
        .expect_err("previous-epoch archive shards must count against the budget");
    assert_eq!(
        error.used.0, 16_000,
        "the gate counts the pool's previous-epoch archive shards"
    );
    assert_eq!(error.used.1, 125, "the gate counts their QPs");
}
