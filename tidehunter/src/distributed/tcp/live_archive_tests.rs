use super::*;
use crate::distributed::nvmeof::LiveQueueGeometry;
use crate::distributed::nvmeof::live_pool::ControllerResourceBudget;
use crate::distributed::tcp::live_client::LiveClientConfig;
use crate::distributed::tcp::live_wire::FencePrepareReport;

fn config(write_geometry: LiveQueueGeometry) -> LiveClientConfig {
    LiveClientConfig {
        host_nqn: "nqn.2026-01.test:coordinator".into(),
        host_id: [1; 16],
        owner_identities: Default::default(),
        max_inflight_requests: 32,
        leased_write_window: None,
        max_inflight_bytes: 4 * 1024 * 1024,
        connect_timeout_ms: 1000,
        io_timeout_ms: 1000,
        polled_writes: false,
        queue_geometry: write_geometry,
        archive_io_queues: None,
        archive_queue_size: None,
        archive_read_io_cap: None,
    }
}

fn report(archive_owner_files: u64, current_controllers: u32) -> FencePrepareReport {
    FencePrepareReport {
        archive_owner_files,
        current_controllers,
        current_write_geometry: None,
        max_mr: 16383,
        max_qp: 2044,
    }
}

fn budget(max_mr: u64, max_qp: u64) -> ControllerResourceBudget {
    ControllerResourceBudget { max_mr, max_qp }
}

fn irdma() -> Option<ControllerResourceBudget> {
    Some(ControllerResourceBudget::from_device(16383, 2044))
}

#[test]
fn worked_example_fits_the_irdma_budget_with_the_reconnect_reserve() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let reports: Vec<_> = (0..5).map(|_| report(1024, 1)).collect();
    let plans = plan_archive_open(&reports, &config(write), irdma())
        .expect("the worked example fits irdma 16383/2044");
    assert_eq!(plans.len(), 5);
    for plan in &plans {
        assert_eq!(
            plan.geometry, write,
            "the archive geometry matches the base read geometry when the budget allows"
        );
        assert_eq!(plan.archive_shards, 1, "1024 files fit one shard");
        assert_eq!(
            plan.write_geometry, write,
            "the current write geometry is unchanged"
        );
    }
    // The base geometry (4/0/128) uses 10240 MR and 80 QP for the worked
    // example. A tight budget reduces io_a only as far as needed: 3/0/128
    // uses 9600 MR and 75 QP, 2/0/128 uses 8960 MR and 70 QP, and 1/0/128
    // uses 8320 MR and 65 QP.
    let reduced = plan_archive_open(&reports, &config(write), Some(budget(9600, 75)))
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
    let reduced = plan_archive_open(&reports, &config(write), Some(budget(8960, 70)))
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
    let exact = plan_archive_open(&reports, &config(write), Some(budget(8320, 65)))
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
    let shallow = plan_archive_open(&reports, &config(write), Some(budget(8319, 65)))
        .expect("one MR below the total shallows the archive queues");
    assert_eq!(shallow[0].geometry.queue_size, 64);
    assert_eq!(shallow[0].write_geometry, write);
    let fewer = plan_archive_open(&reports, &config(write), Some(budget(8320, 64)))
        .expect("one QP below the total takes a write queue");
    assert_eq!(fewer[0].write_geometry.io_queues, 3);
    // At one queue of 16: 32 MR and 2 QP per controller, so the reconnect
    // reserve and five owners of a current and an archive controller and a
    // spare need 512 MR and 32 QP.
    let error = plan_archive_open(&reports, &config(write), Some(budget(511, 65)))
        .expect_err("one MR below the smallest total must be refused");
    assert_eq!(error.used.0, 512, "the reconnect reserve is included");
    let error = plan_archive_open(&reports, &config(write), Some(budget(512, 31)))
        .expect_err("one QP below the smallest total must be refused");
    assert_eq!(error.used.1, 32, "the reconnect reserve is included");
}

/// Whatever an open lets the writers write opens again, with every file of
/// every earlier open still archived.
#[test]
fn whatever_an_open_lets_the_writers_write_opens_again() {
    let write = LiveQueueGeometry::default();
    for owners in 1..=10_usize {
        let mut archived = 0;
        let mut opens = 0;
        loop {
            let reports: Vec<_> = (0..owners).map(|_| report(archived, 1)).collect();
            let plans = plan_archive_open(&reports, &config(write), irdma())
                .unwrap_or_else(|error| panic!("{owners} owners, {archived} files each: {error}"));
            let subsystems = plans[0].writer_subsystems;
            if subsystems == 0 {
                break;
            }
            archived += subsystems * 1024;
            opens += 1;
            assert!(opens < 1024, "the archive fills the budget");
        }
    }
}

#[test]
fn the_writer_shares_the_controllers_left_in_the_budget() {
    let write = LiveQueueGeometry::default();
    let subsystems = |owners: usize| {
        let reports: Vec<_> = (0..owners).map(|_| report(0, 1)).collect();
        plan_archive_open(&reports, &config(write), irdma()).expect("fits")[0].writer_subsystems
    };
    assert_eq!(subsystems(1), 24);
    assert_eq!(subsystems(5), 4);
    assert_eq!(subsystems(10), 2);
    let tcp = plan_archive_open(&[report(0, 1)], &config(write), None).expect("no budget");
    assert_eq!(tcp[0].writer_subsystems, u64::MAX);
}

#[test]
fn cpu_queue_count_is_a_soft_preference() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let reports: Vec<_> = (0..5).map(|_| report(1024, 1)).collect();
    let plans = plan_archive_open(&reports, &config(write), irdma())
        .expect("50 connected queues over 16 CPUs is allowed when MR/QP fits");
    let queues: u32 = plans
        .iter()
        .map(|plan| {
            (plan.write_geometry.io_queues + plan.write_geometry.poll_queues + 1)
                + plan.archive_shards * (plan.geometry.io_queues + plan.geometry.poll_queues + 1)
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
    let plans = plan_archive_open(&[report(1024, 1)], &config(write), irdma())
        .expect("polled archive geometry fits");
    assert_eq!(
        plans[0].geometry, write,
        "a polled row keeps its poll queue and base read geometry"
    );
}

#[test]
fn more_than_1024_archived_files_gives_two_shards() {
    let write = LiveQueueGeometry::default();
    let plans = plan_archive_open(&[report(1025, 1)], &config(write), irdma())
        .expect("two archive shards fit");
    assert_eq!(plans[0].archive_shards, 2, "1025 files need two shards");
    let plans = plan_archive_open(&[report(0, 1)], &config(write), irdma())
        .expect("no archived files needs no archive shard");
    assert_eq!(
        plans[0].archive_shards, 0,
        "no archived files gives zero shards"
    );
}

#[test]
fn budget_exhaustion_is_typed_and_names_the_geometry() {
    let write = LiveQueueGeometry::default();
    let error = plan_archive_open(&[report(1024, 1)], &config(write), Some(budget(100, 10)))
        .expect_err("a tiny budget must refuse the archive open");
    assert_eq!(
        error.geometry,
        LiveQueueGeometry {
            io_queues: 1,
            queue_size: 16,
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
fn the_open_after_a_full_share_of_subsystems_fits() {
    let write = LiveQueueGeometry::default();
    // A single owner wrote its 24 subsystems, all archived by the next open.
    let plans = plan_archive_open(&[report(24 * 1024, 1)], &config(write), irdma())
        .expect("the previous generation's controllers are retired");
    assert_eq!(plans[0].archive_shards, 24);
    // The gate takes three archive queues: 640 reconnect + 1280 current and
    // spare + 24 shards of 512 MRs leave three controllers for the writer.
    assert_eq!(plans[0].geometry.io_queues, 3);
    assert_eq!(plans[0].writer_subsystems, 5);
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
    let plans =
        plan_archive_open(&[report(1024, 1)], &capped, irdma()).expect("the capped geometry fits");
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
    let plans = plan_archive_open(&[report(1024, 1)], &above_base, irdma())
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
    let plans = plan_archive_open(&[report(1024, 1)], &config(write), None)
        .expect("TCP has no MR/QP limit");
    assert_eq!(
        plans[0].geometry, write,
        "TCP keeps the base read geometry without a budget gate"
    );
}

#[test]
fn rdma_like_limit_refuses_before_any_connect() {
    let write = LiveQueueGeometry::default();
    let error = plan_archive_open(&[report(1024, 1)], &config(write), Some(budget(100, 10)))
        .expect_err("an RDMA-like limit refuses the archive open");
    assert_eq!(
        error.geometry,
        LiveQueueGeometry {
            io_queues: 1,
            queue_size: 16,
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
    let plans = plan_archive_open(&[report(1024, 1)], &config(write), irdma())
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
    let plans = plan_archive_open(&[report(1024, 1)], &explicit, irdma())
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
    let plans = plan_archive_open(&[report(1024, 1)], &explicit, irdma())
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
    let plans =
        plan_archive_open(&[report(1024, 1)], &explicit, None).expect("TCP has no MR/QP limit");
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
    let reduced = plan_archive_open(&[report(1024, 1)], &explicit, Some(budget(2560, 20)))
        .expect("a tight budget reduces the explicit geometry to four queues");
    assert_eq!(
        reduced[0].geometry, write,
        "the budget gate reduces the explicit archive geometry to four queues"
    );
    let reduced = plan_archive_open(&[report(1024, 1)], &explicit, Some(budget(2176, 17)))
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
    let plans =
        plan_archive_open(&[report(1024, 1)], &capped, irdma()).expect("the capped geometry fits");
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
    let plans = plan_archive_open(&[report(1024, 1)], &above_base, irdma())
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
    let plans = plan_archive_open(&[report(1024, 1)], &sized, irdma())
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
    let reports: Vec<_> = (0..5).map(|_| report(1024, 1)).collect();
    let exact = plan_archive_open(&reports, &config(write), Some(budget(5440, 80)))
        .expect("the exact W1-a total fits at four archive queues");
    assert_eq!(
        exact[0].geometry.io_queues, 4,
        "the exact total keeps four archive queues"
    );
    let reduced = plan_archive_open(&reports, &config(write), Some(budget(5439, 80)))
        .expect("one MR below the total reduces the archive queues");
    assert_eq!(
        reduced[0].geometry.io_queues, 3,
        "one MR below the total reduces four archive queues to three"
    );
}
