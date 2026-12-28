use super::*;
use crate::distributed::nvmeof::LiveQueueGeometry;
use crate::distributed::nvmeof::live_pool::{
    ControllerBudgetExhausted, ControllerResourceBudget, controller_resources,
};
use crate::distributed::nvmeof::target_accounting::ArchiveBudget;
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
        queue_geometry: write_geometry,
        archive_io_queues: None,
        archive_queue_size: None,
        archive_read_io_cap: None,
    }
}

/// The CPU count of the RDMA hosts in these tests.
const HOST_CPUS: usize = 16;

fn geometry(io_queues: u32, queue_size: u32) -> LiveQueueGeometry {
    LiveQueueGeometry {
        io_queues,
        queue_size,
    }
}

fn plan(
    reports: &[FencePrepareReport],
    config: &LiveClientConfig,
    budget: Option<ControllerResourceBudget>,
) -> Result<Vec<ArchiveOpenPlan>, ControllerBudgetExhausted> {
    plan_archive_open(reports, config, budget, HOST_CPUS)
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
    let write = geometry(4, 128);
    let reports: Vec<_> = (0..5).map(|_| report(1024, 1)).collect();
    let plans =
        plan(&reports, &config(write), irdma()).expect("the worked example fits irdma 16383/2044");
    assert_eq!(plans.len(), 5);
    for plan in &plans {
        assert_eq!(
            plan.geometry,
            geometry(16, 64),
            "a 16 CPU host reads with sixteen archive queues"
        );
        assert_eq!(plan.archive_shards, 1, "1024 files fit one shard");
        assert_eq!(
            plan.write_geometry, write,
            "the current write geometry is unchanged"
        );
    }
    // 16 x 64 uses 12928 MR and 152 QP; below that the plan is the one of
    // eight queues. 8 x 64 uses 9920 MR and 104 QP. MRs only need less depth;
    // QPs need fewer queues, at depth 32.
    let cases = [
        ((12928, 152), geometry(16, 64)),
        ((12927, 152), geometry(8, 64)),
        ((16383, 151), geometry(8, 64)),
        ((9920, 104), geometry(8, 64)),
        ((9919, 104), geometry(8, 32)),
        ((16383, 103), geometry(7, 32)),
        ((7360, 65), geometry(1, 32)),
        ((7359, 65), geometry(1, 16)),
    ];
    for ((max_mr, max_qp), archive) in cases {
        let plans = plan(&reports, &config(write), Some(budget(max_mr, max_qp)))
            .unwrap_or_else(|error| panic!("{max_mr} MR {max_qp} QP: {error}"));
        assert_eq!(plans[0].geometry, archive, "{max_mr} MR {max_qp} QP");
        assert_eq!(plans[0].write_geometry, write, "{max_mr} MR {max_qp} QP");
    }
    let fewer = plan(&reports, &config(write), Some(budget(16383, 64)))
        .expect("one QP below one archive queue takes a write queue");
    assert_eq!(fewer[0].write_geometry.io_queues, 3);
    // At one queue of 16: 32 MR and 2 QP per controller, so the reconnect
    // reserve and five owners of a current and an archive controller and a
    // spare need 512 MR and 32 QP.
    let error = plan(&reports, &config(write), Some(budget(511, 65)))
        .expect_err("one MR below the smallest total must be refused");
    assert_eq!(error.used.0, 512, "the reconnect reserve is included");
    let error = plan(&reports, &config(write), Some(budget(512, 31)))
        .expect_err("one QP below the smallest total must be refused");
    assert_eq!(error.used.1, 32, "the reconnect reserve is included");
}

/// Several streams per storage server are several owners to the plan: three
/// servers with `k` streams each. With the queues of one server divided among
/// its streams (write 4 / k, archive 16 / k) the open keeps what is configured.
#[test]
fn streams_that_divide_the_queues_of_a_server_fit_irdma() {
    // (streams per server, write queues, archive queues, archive depth)
    for (streams, write_queues, queues, depth) in [(1, 4, 16, 64), (2, 2, 8, 64), (4, 1, 4, 128)] {
        let write = geometry(write_queues, 128);
        let reports: Vec<_> = (0..3 * streams).map(|_| report(1024, 1)).collect();
        let mut explicit = config(write);
        explicit.archive_io_queues = Some(queues);
        let plans = plan(&reports, &explicit, irdma())
            .unwrap_or_else(|error| panic!("{streams} streams: {error}"));
        assert_eq!(plans.len(), reports.len());
        assert_eq!(plans[0].geometry, geometry(queues, depth), "{streams}");
        assert_eq!(plans[0].write_geometry, write, "{streams} streams");
        assert!(
            plans[0].writer_subsystems >= 2,
            "{streams} streams leave a writer {} subsystems",
            plans[0].writer_subsystems
        );
    }
}

/// Without that division the budget gate takes queues away: at two streams the
/// sixteen default archive queues become eight, and at four streams with four
/// write queues each, every archive controller is left with one queue.
#[test]
fn streams_that_each_keep_all_queues_lose_them_to_the_irdma_gate() {
    let write = geometry(4, 128);
    let reports =
        |streams: usize| -> Vec<_> { (0..3 * streams).map(|_| report(1024, 1)).collect() };
    let two = plan(&reports(2), &config(write), irdma()).expect("two streams");
    assert_eq!(two[0].geometry, geometry(8, 64));
    assert_eq!(two[0].write_geometry, write);
    let mut explicit = config(write);
    explicit.archive_io_queues = Some(4);
    for four in [config(write), explicit] {
        let plans = plan(&reports(4), &four, irdma()).expect("four streams");
        assert_eq!(plans[0].geometry, geometry(1, 16));
        assert_eq!(plans[0].write_geometry, geometry(3, 128));
    }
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
            let plans = plan(&reports, &config(write), irdma())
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
        plan(&reports, &config(write), irdma()).expect("fits")[0].writer_subsystems
    };
    assert_eq!(subsystems(1), 23);
    assert_eq!(subsystems(5), 4);
    assert_eq!(subsystems(10), 2);
    let tcp = plan(&[report(0, 1)], &config(write), None).expect("no budget");
    assert_eq!(tcp[0].writer_subsystems, u64::MAX);
}

#[test]
fn cpu_queue_count_is_a_soft_preference() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
    };
    let reports: Vec<_> = (0..5).map(|_| report(1024, 1)).collect();
    let plans = plan(&reports, &config(write), irdma())
        .expect("50 connected queues over 16 CPUs is allowed when MR/QP fits");
    let queues: u32 = plans
        .iter()
        .map(|plan| {
            (plan.write_geometry.io_queues + 1)
                + plan.archive_shards * (plan.geometry.io_queues + 1)
        })
        .sum();
    assert_eq!(queues, 110, "the worked example has 110 connected queues");
    assert!(queues > 16, "the queue count exceeds the CPU count");
}

#[test]
fn more_than_1024_archived_files_gives_two_shards() {
    let write = LiveQueueGeometry::default();
    let plans = plan(&[report(1025, 1)], &config(write), irdma()).expect("two archive shards fit");
    assert_eq!(plans[0].archive_shards, 2, "1025 files need two shards");
    let plans = plan(&[report(0, 1)], &config(write), irdma())
        .expect("no archived files needs no archive shard");
    assert_eq!(
        plans[0].archive_shards, 0,
        "no archived files gives zero shards"
    );
}

#[test]
fn budget_exhaustion_is_typed_and_names_the_geometry() {
    let write = LiveQueueGeometry::default();
    let error = plan(&[report(1024, 1)], &config(write), Some(budget(100, 10)))
        .expect_err("a tiny budget must refuse the archive open");
    assert_eq!(
        error.geometry,
        LiveQueueGeometry {
            io_queues: 1,
            queue_size: 16,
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
    let plans = plan(&[report(24 * 1024, 1)], &config(write), irdma())
        .expect("the previous generation's controllers are retired");
    assert_eq!(plans[0].archive_shards, 24);
    // 640 reconnect + 1280 current and spare + 24 shards of 576 MRs fit, and
    // leave no controller beyond the current one and the spare for the writer.
    assert_eq!(plans[0].geometry, geometry(8, 64));
    assert_eq!(plans[0].writer_subsystems, 2);
}

#[test]
fn configured_archive_read_io_cap_lowers_the_geometry() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
    };
    let mut capped = config(write);
    capped.archive_read_io_cap = Some(2);
    let plans = plan(&[report(1024, 1)], &capped, irdma()).expect("the capped geometry fits");
    assert_eq!(
        plans[0].geometry,
        LiveQueueGeometry {
            io_queues: 2,
            queue_size: 128,
        },
        "the configured cap lowers the archive read I/O queue count"
    );
    let mut above_base = config(write);
    above_base.archive_read_io_cap = Some(16);
    let plans = plan(&[report(1024, 1)], &above_base, irdma())
        .expect("a cap above the base geometry does not raise it");
    assert_eq!(
        plans[0].geometry,
        geometry(16, 64),
        "a cap above the default does not raise it"
    );
}

#[test]
fn tcp_has_no_mr_qp_budget() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
    };
    let plans = plan(&[report(1024, 1)], &config(write), None).expect("TCP has no MR/QP limit");
    assert_eq!(
        plans[0].geometry, write,
        "TCP keeps the base read geometry without a budget gate"
    );
}

#[test]
fn rdma_like_limit_refuses_before_any_connect() {
    let write = LiveQueueGeometry::default();
    let error = plan(&[report(1024, 1)], &config(write), Some(budget(100, 10)))
        .expect_err("an RDMA-like limit refuses the archive open");
    assert_eq!(
        error.geometry,
        LiveQueueGeometry {
            io_queues: 1,
            queue_size: 16,
        },
        "the refusal names the smallest archive geometry"
    );
    assert_eq!(error.budget.max_mr, 100);
    assert_eq!(error.budget.max_qp, 10);
}

#[test]
fn rdma_default_reads_with_up_to_sixteen_archive_queues() {
    // (write queues, host CPUs, archive queues, archive depth)
    let cases = [
        (4, 32, 16, 64),
        (4, 16, 16, 64),
        (4, 12, 12, 64),
        (4, 8, 8, 64),
        (4, 6, 6, 64),
        (4, 2, 4, 128),
        (1, 1, 1, 128),
        (12, 16, 16, 64),
        (12, 8, 12, 64),
    ];
    for (write, cpus, io_queues, queue_size) in cases {
        assert_eq!(
            archive_geometry(geometry(write, 32), None, None, None, Some(cpus)),
            geometry(io_queues, queue_size),
            "{write} write queues on {cpus} CPUs"
        );
    }
}

#[test]
fn explicit_archive_settings_win_over_the_rdma_default() {
    let cases = [
        // (queues, depth, cap, expected)
        (Some(2), None, None, geometry(2, 128)),
        (Some(8), None, None, geometry(8, 64)),
        (Some(16), Some(128), None, geometry(16, 128)),
        (None, Some(32), None, geometry(16, 32)),
        (None, None, Some(4), geometry(4, 128)),
        (None, None, Some(5), geometry(5, 64)),
        (Some(8), None, Some(2), geometry(2, 128)),
        (Some(8), None, Some(16), geometry(8, 64)),
    ];
    for (io_queues, queue_size, cap, expected) in cases {
        assert_eq!(
            archive_geometry(geometry(4, 32), io_queues, queue_size, cap, Some(16)),
            expected,
            "queues {io_queues:?}, depth {queue_size:?}, cap {cap:?}"
        );
    }
}

#[test]
fn the_queue_floor_is_that_of_eight_queues_and_absent_with_an_explicit_count() {
    // (write queues, explicit archive queues, read cap, host CPUs, floor)
    let cases = [
        (4, None, None, 32, Some(8)),
        (4, None, None, 6, Some(6)),
        (4, None, None, 2, Some(4)),
        (12, None, None, 32, Some(12)),
        // A cap below the write queues must not lower the write controllers.
        (4, None, Some(2), 32, Some(4)),
        (4, None, Some(12), 32, Some(8)),
        (4, Some(16), None, 32, None),
        (4, Some(8), None, 32, None),
    ];
    for (write, explicit, cap, cpus, floor) in cases {
        let mut config = config(geometry(write, 128));
        config.archive_io_queues = explicit;
        config.archive_read_io_cap = cap;
        assert_eq!(
            archive_queue_floor(&config, cpus),
            floor,
            "{write} write queues, explicit {explicit:?}, cap {cap:?}, {cpus} CPUs"
        );
    }
}

#[test]
fn tcp_keeps_the_write_queue_count_at_depth_128() {
    let write = geometry(4, 32);
    assert_eq!(
        archive_geometry(write, None, None, None, None),
        geometry(4, 128)
    );
    assert_eq!(
        archive_geometry(write, Some(16), None, None, None),
        geometry(16, 128)
    );
    let mut explicit = config(write);
    explicit.archive_io_queues = Some(16);
    let plans = plan(&[report(1024, 1)], &explicit, None).expect("TCP has no MR/QP limit");
    assert_eq!(plans[0].geometry, geometry(16, 128));
}

#[test]
fn budget_gate_gives_up_archive_depth_before_queues() {
    // Per owner count: (owners, write, archive) at irdma 16383 MR / 2044 QP
    // with one archive shard each. Before the eight queue default, write
    // 4 x 128 read 9 owners with 2 and 10 to 11 with 1 archive queue.
    let cases = [
        (
            geometry(4, 128),
            [
                (1, geometry(4, 128), geometry(16, 64)),
                (5, geometry(4, 128), geometry(16, 64)),
                (9, geometry(4, 128), geometry(8, 32)),
                (10, geometry(4, 128), geometry(8, 32)),
                (11, geometry(4, 128), geometry(3, 32)),
                (12, geometry(3, 128), geometry(1, 16)),
                (16, geometry(2, 128), geometry(1, 16)),
            ],
        ),
        (
            geometry(4, 32),
            [
                (1, geometry(4, 32), geometry(16, 64)),
                (5, geometry(4, 32), geometry(16, 64)),
                (9, geometry(4, 32), geometry(16, 64)),
                (10, geometry(4, 32), geometry(8, 64)),
                (11, geometry(4, 32), geometry(8, 64)),
                (12, geometry(4, 32), geometry(8, 64)),
                (16, geometry(4, 32), geometry(8, 64)),
            ],
        ),
    ];
    for (configured, rows) in cases {
        for (owners, write, archive) in rows {
            let reports: Vec<_> = (0..owners).map(|_| report(1024, 1)).collect();
            let plans = plan(&reports, &config(configured), irdma())
                .unwrap_or_else(|error| panic!("{owners} owners, {configured:?}: {error}"));
            assert_eq!(
                (plans[0].write_geometry, plans[0].geometry),
                (write, archive),
                "{owners} owners, configured write {configured:?}"
            );
            let (write_mr, write_qp) = controller_resources(write);
            let (archive_mr, archive_qp) = controller_resources(archive);
            let used_mr = write_mr.max(archive_mr) + owners * (2 * write_mr + archive_mr);
            let used_qp = write_qp.max(archive_qp) + owners * (2 * write_qp + archive_qp);
            let limit = irdma().expect("RDMA has a budget");
            assert!(
                used_mr <= limit.max_mr && used_qp <= limit.max_qp,
                "{owners} owners, {configured:?}: {used_mr} MR {used_qp} QP exceed {limit:?}"
            );
        }
    }
}

/// The documented worst case: with many archive shards the kept archive queues
/// leave a writer only its current subsystem and the spare.
#[test]
fn many_archive_shards_can_leave_a_writer_one_spare_subsystem() {
    // (owners, shards per owner, write, default room, smaller archive
    // setting, its room)
    let cases = [
        (2, 34, geometry(4, 32), 2, (1, 64), 23),
        (1, 24, geometry(4, 128), 2, (3, 128), 5),
    ];
    for (owners, shards, write, room, (io_queues, queue_size), smaller_room) in cases {
        let reports: Vec<_> = (0..owners).map(|_| report(shards * 1024, 1)).collect();
        let room_of = |config: &LiveClientConfig| {
            plan(&reports, config, irdma()).expect("fits")[0].writer_subsystems
        };
        assert_eq!(
            room_of(&config(write)),
            room,
            "{owners} owners, {shards} shards"
        );
        let mut smaller = config(write);
        smaller.archive_io_queues = Some(io_queues);
        smaller.archive_queue_size = Some(queue_size);
        assert_eq!(
            room_of(&smaller),
            smaller_room,
            "{owners} owners, {shards} shards, {io_queues} x {queue_size}"
        );
    }
}

/// The default takes sixteen queues only while each writer keeps the live
/// subsystem, the next one and one more, or all that eight queues leave it.
/// Otherwise it is exactly the plan of eight queues.
#[test]
fn sixteen_default_queues_never_cost_a_writer_its_floor() {
    let (mut sixteen, mut fallbacks) = (0, 0);
    for write in [geometry(4, 32), geometry(4, 128)] {
        for owners in 1..=16 {
            for shards in 0..=8 {
                let reports: Vec<_> = (0..owners).map(|_| report(shards * 1024, 1)).collect();
                let planned = |config: &LiveClientConfig| {
                    plan(&reports, config, irdma()).ok().map(|plans| plans[0])
                };
                let mut eight = config(write);
                eight.archive_io_queues = Some(8);
                let context = format!("{owners} owners, {shards} shards, {write:?}");
                let (default, eight) = match (planned(&config(write)), planned(&eight)) {
                    (Some(default), Some(eight)) => (default, eight),
                    (default, eight) => {
                        assert_eq!(default, eight, "both refuse alike: {context}");
                        continue;
                    }
                };
                assert!(
                    default.writer_subsystems >= eight.writer_subsystems.min(3),
                    "{} < {} writer subsystems: {context}",
                    default.writer_subsystems,
                    eight.writer_subsystems
                );
                if default.geometry == geometry(16, 64) {
                    sixteen += 1;
                } else {
                    assert_eq!(default, eight, "{context}");
                    fallbacks += 1;
                }
            }
        }
    }
    assert!(
        sixteen > 0 && fallbacks > 0,
        "both outcomes occur: {sixteen} of sixteen queues, {fallbacks} of eight"
    );
}

#[test]
fn sixteen_default_queues_give_way_to_writer_room() {
    let write = geometry(4, 128);
    // (shards per owner, archive, writer subsystems): three owners.
    for (shards, archive, room) in [(1, geometry(16, 64), 6), (3, geometry(8, 64), 5)] {
        let reports: Vec<_> = (0..3).map(|_| report(shards * 1024, 1)).collect();
        let plans = plan(&reports, &config(write), irdma()).expect("fits");
        assert_eq!(
            (plans[0].geometry, plans[0].writer_subsystems),
            (archive, room),
            "{shards} shards per owner"
        );
    }
}

/// An owner device can hold less than the initiator's. The plan gives up
/// queues until the check the owner runs passes, instead of failing the open
/// at the owner.
#[test]
fn a_smaller_owner_device_gets_fewer_queues_not_a_refusal() {
    let write = geometry(4, 128);
    // A large initiator device; the owner of `report` has 16383 MR, 2044 QP.
    let initiator = Some(budget(1 << 24, 1 << 17));
    let owner = ArchiveBudget {
        max_mr: 16383,
        max_qp: 2044,
        reserve_mr: 0,
        reserve_qp: 0,
    };
    for (shards, archive) in [
        (12, geometry(16, 64)),
        (13, geometry(8, 64)),
        (25, geometry(8, 64)),
        (26, geometry(8, 32)),
    ] {
        let reports = [report(shards * 1024, 1)];
        let plans = plan(&reports, &config(write), initiator).expect("the initiator fits all");
        assert_eq!(plans[0].geometry, archive, "{shards} shards");
        owner
            .validate_archive(1, plans[0].write_geometry, shards, plans[0].geometry)
            .unwrap_or_else(|error| panic!("{shards} shards: the owner refuses: {error}"));
    }
    // An explicit count wins; the owner refuses what it cannot take.
    let mut explicit = config(write);
    explicit.archive_io_queues = Some(16);
    let plans = plan(&[report(13 * 1024, 1)], &explicit, initiator).expect("initiator fits");
    assert_eq!(plans[0].geometry, geometry(16, 64));
}

#[test]
fn geometry_candidates_order_depth_then_queues_then_the_write_side() {
    let at = |write, write_depth, archive, archive_depth| {
        (
            geometry(write, write_depth),
            geometry(archive, archive_depth),
        )
    };
    assert_eq!(
        geometry_candidates(geometry(2, 32), geometry(3, 64)),
        [
            at(2, 32, 3, 64),
            at(2, 32, 3, 32),
            at(2, 32, 2, 32),
            at(2, 32, 1, 32),
            at(2, 32, 1, 16),
            at(1, 32, 1, 16),
            at(1, 16, 1, 16),
        ]
    );
    // A deeper base halves down to 32 before it gives up a queue.
    assert_eq!(
        geometry_candidates(geometry(1, 16), geometry(2, 128)),
        [
            at(1, 16, 2, 128),
            at(1, 16, 2, 64),
            at(1, 16, 2, 32),
            at(1, 16, 1, 32),
            at(1, 16, 1, 16),
        ]
    );
    // A base at or below 32 has no depth step, so no candidate twice.
    assert_eq!(
        geometry_candidates(geometry(1, 16), geometry(2, 32)),
        [at(1, 16, 2, 32), at(1, 16, 1, 32), at(1, 16, 1, 16)]
    );
    // The smallest candidate, which bounds the writers, does not depend on the
    // archive base.
    for base in [
        geometry(4, 128),
        geometry(8, 64),
        geometry(16, 32),
        geometry(4, 20),
        geometry(4, 16),
        geometry(4, 8),
    ] {
        assert_eq!(
            geometry_candidates(geometry(4, 128), base).last(),
            Some(&at(1, 16, 1, 16)),
            "base {base:?}"
        );
    }
}

#[test]
fn budget_gate_reduces_the_explicit_archive_geometry() {
    let write = geometry(4, 128);
    let mut explicit = config(write);
    explicit.archive_io_queues = Some(8);
    // One owner, one current controller, one archive shard, no old controller.
    // At 8 x 64: 640 reconnect + 1280 current + 576 archive = 2496 MR, 28 QP.
    // At 8 x 32: 2208 MR, 28 QP. At 4 x 32: 2080 MR, 20 QP. At 1 x 32: 1984
    // MR, 17 QP.
    for ((max_mr, max_qp), archive) in [
        ((2496, 28), geometry(8, 64)),
        ((2495, 28), geometry(8, 32)),
        ((2495, 20), geometry(4, 32)),
        ((2495, 17), geometry(1, 32)),
    ] {
        let plans = plan(&[report(1024, 1)], &explicit, Some(budget(max_mr, max_qp)))
            .unwrap_or_else(|error| panic!("{max_mr} MR {max_qp} QP: {error}"));
        assert_eq!(plans[0].geometry, archive, "{max_mr} MR {max_qp} QP");
        assert_eq!(plans[0].write_geometry, write, "{max_mr} MR {max_qp} QP");
    }
}

#[test]
fn configured_cap_still_caps_the_explicit_archive_geometry() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
    };
    let mut capped = config(write);
    capped.archive_io_queues = Some(8);
    capped.archive_read_io_cap = Some(2);
    let plans = plan(&[report(1024, 1)], &capped, irdma()).expect("the capped geometry fits");
    assert_eq!(
        plans[0].geometry,
        LiveQueueGeometry {
            io_queues: 2,
            queue_size: 128,
        },
        "an explicit cap lowers the explicit archive geometry"
    );
    let mut above_base = config(write);
    above_base.archive_io_queues = Some(8);
    above_base.archive_read_io_cap = Some(16);
    let plans = plan(&[report(1024, 1)], &above_base, irdma())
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
    };
    let mut sized = config(write);
    sized.archive_queue_size = Some(32);
    let plans =
        plan(&[report(1024, 1)], &sized, irdma()).expect("the archive queue size override fits");
    assert_eq!(
        plans[0].geometry,
        LiveQueueGeometry {
            io_queues: 16,
            queue_size: 32,
        },
        "archive_queue_size overrides the base queue size"
    );
}

#[test]
fn w1a_budget_usage_is_5056_mr_and_104_qp() {
    let write = geometry(4, 32);
    let reports: Vec<_> = (0..5).map(|_| report(1024, 1)).collect();
    let exact = plan(&reports, &config(write), Some(budget(5056, 104)))
        .expect("the exact W1-a total fits at 8 x 64");
    assert_eq!(exact[0].geometry, geometry(8, 64));
    let reduced = plan(&reports, &config(write), Some(budget(5055, 104)))
        .expect("one MR below the total shallows the archive queues");
    assert_eq!(reduced[0].geometry, geometry(8, 32));
}

/// Three owners with one archive shard each on irdma: the count an operator
/// configures is kept, and the gate takes depth where the MRs do not reach.
#[test]
fn configured_archive_queues_above_sixteen_on_irdma() {
    let reports: Vec<_> = (0..3).map(|_| report(1024, 1)).collect();
    // (write depth, explicit queues, planned archive depth, MRs of the plan)
    for (write_depth, queues, depth, mrs) in [
        (128, 17, 64, 8_448),
        (128, 32, 64, 12_288),
        // 48 x 64 is one MR above the device's 16,383.
        (128, 48, 32, 10_112),
        (127, 48, 64, 16_354),
    ] {
        let write = geometry(4, write_depth);
        let mut explicit = config(write);
        explicit.archive_io_queues = Some(queues);
        let plans = plan(&reports, &explicit, irdma())
            .unwrap_or_else(|error| panic!("{queues} queues: {error}"));
        let case = format!("write depth {write_depth}, {queues} queues");
        assert_eq!(plans[0].geometry, geometry(queues, depth), "{case}");
        assert_eq!(plans[0].write_geometry, write, "{case}");
        let exact = plan(&reports, &explicit, Some(budget(mrs, 2044))).expect(&case);
        assert_eq!(
            exact[0].geometry,
            geometry(queues, depth),
            "{case} at {mrs}"
        );
        let below = plan(&reports, &explicit, Some(budget(mrs - 1, 2044))).expect(&case);
        assert_ne!(
            below[0].geometry,
            geometry(queues, depth),
            "{case} below {mrs}"
        );
    }
}

/// The read arms that compare 16, 32 and 48 queues at one depth: with 64-entry
/// write queues all three get 64-entry archive queues on irdma.
#[test]
fn sixteen_thirty_two_and_forty_eight_queues_of_64_fit_beside_write_queues_of_64() {
    let write = geometry(4, 64);
    let reports: Vec<_> = (0..3).map(|_| report(1024, 1)).collect();
    // (queues, MRs of the plan, WAL subsystems left to each writer)
    for (queues, mrs, subsystems) in [(16, 6_272, 12), (32, 10_368, 8), (48, 14_464, 3)] {
        let mut explicit = config(write);
        explicit.archive_io_queues = Some(queues);
        let plans = plan(&reports, &explicit, irdma())
            .unwrap_or_else(|error| panic!("{queues} queues: {error}"));
        assert_eq!(plans[0].geometry, geometry(queues, 64), "{queues} queues");
        assert_eq!(plans[0].write_geometry, write, "{queues} queues");
        assert_eq!(plans[0].writer_subsystems, subsystems, "{queues} queues");
        let below = plan(&reports, &explicit, Some(budget(mrs - 1, 2044))).expect("plan");
        assert_eq!(
            below[0].geometry,
            geometry(queues, 32),
            "{queues} queues need {mrs} MRs at depth 64"
        );
    }
}

/// Without `archive_io_queues` a large host takes sixteen at most on RDMA, and
/// TCP keeps the write count.
#[test]
fn more_cpus_do_not_raise_the_default_archive_queues() {
    for cpus in [32, 48, 192] {
        let write = geometry(4, 128);
        assert_eq!(
            archive_geometry(write, None, None, None, Some(cpus)),
            geometry(16, 64),
            "RDMA, {cpus} CPUs"
        );
        assert_eq!(
            archive_geometry(write, None, None, None, None),
            write,
            "TCP"
        );
        assert_eq!(
            archive_geometry(write, Some(48), None, None, Some(cpus)),
            geometry(48, 64),
            "explicit, {cpus} CPUs"
        );
        assert_eq!(
            archive_queue_floor(&config(write), cpus),
            Some(8),
            "{cpus} CPUs"
        );
    }
}
