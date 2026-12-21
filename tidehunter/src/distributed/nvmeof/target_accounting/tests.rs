use super::*;

#[test]
fn recorded_target_rows_match_the_queue_cost_formula() {
    for row in TARGET_QUEUE_ACCOUNTING {
        let (mr, qp) = controller_resources(row.geometry);
        assert_eq!(
            (mr, qp),
            (row.mr, row.qp),
            "recorded row for {}/{} /{} differs from the queue cost",
            row.geometry.io_queues,
            row.geometry.poll_queues,
            row.geometry.queue_size
        );
    }
}

#[test]
fn queue_cost_extrapolates_across_io_poll_and_queue_size() {
    for io in 1..=16u32 {
        for poll in 0..=4u32 {
            for queue_size in [16u32, 32, 64, 128] {
                let geometry = LiveQueueGeometry {
                    io_queues: io,
                    poll_queues: poll,
                    queue_size,
                };
                let queues = u64::from(io + poll + 1);
                assert_eq!(
                    controller_resources(geometry),
                    (queues * u64::from(queue_size), queues),
                    "geometry {io}/{poll}/{queue_size}"
                );
            }
        }
    }
}

#[test]
fn archive_budget_accepts_the_worked_example_and_refuses_overflow() {
    let budget = ArchiveBudget::default();
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let archive = LiveQueueGeometry {
        io_queues: 1,
        queue_size: 128,
        poll_queues: 0,
    };
    // Five owners are validated per owner: one current shard, one extra
    // current reserve, one archive shard, one old attached controller and the
    // reconnect reserve.
    budget
        .validate_archive(1, write, 1, archive, 1, 1, write)
        .expect("the worked example fits the irdma0 budget");
    let tight = ArchiveBudget {
        max_mr: 1000,
        max_qp: 10,
        reserve_mr: 0,
        reserve_qp: 1,
    };
    let error = tight
        .validate_archive(1, write, 1, archive, 1, 1, write)
        .expect_err("a tight budget must refuse the archive");
    assert_eq!(error.geometry, archive);
    assert_eq!(
        error.max_qp, 9,
        "the QP reserve is subtracted from the limit"
    );
    assert!(
        error.to_string().contains("controller budget exhausted"),
        "{error}"
    );
}

#[test]
fn archive_budget_refuses_a_third_current_shard_before_archive_creation() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let archive = LiveQueueGeometry {
        io_queues: 1,
        queue_size: 128,
        poll_queues: 0,
    };
    // Two current shards plus the extra reserve, one archive shard, one old
    // attached controller and the reconnect reserve fit a 3500-MR budget;
    // three current shards plus the extra reserve exceed it.
    let tight = ArchiveBudget {
        max_mr: 3500,
        max_qp: 100,
        reserve_mr: 0,
        reserve_qp: 1,
    };
    tight
        .validate_archive(2, write, 1, archive, 1, 1, write)
        .expect("two current shards fit");
    let error = tight
        .validate_archive(3, write, 1, archive, 1, 1, write)
        .expect_err("three current shards must be refused");
    assert_eq!(error.max_mr, 3500);
    assert!(error.used_mr > error.max_mr, "{error}");
}

#[test]
fn archive_budget_counts_each_path() {
    let write = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 128,
        poll_queues: 0,
    };
    let archive = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 64,
        poll_queues: 0,
    };
    let budget = ArchiveBudget {
        max_mr: 2560,
        max_qp: 25,
        reserve_mr: 0,
        reserve_qp: 0,
    };
    budget
        .validate_archive(1, write, 1, archive, 2, 0, write)
        .expect("two archive paths fit the exact budget");
    let tight = ArchiveBudget {
        max_mr: 2559,
        max_qp: 25,
        reserve_mr: 0,
        reserve_qp: 0,
    };
    let error = tight
        .validate_archive(1, write, 1, archive, 2, 0, write)
        .expect_err("one MR below the two-path total must be refused");
    assert_eq!(error.archive_paths, 2);
    assert_eq!(error.used_mr, 2560);
    assert_eq!(error.used_qp, 25);
}
