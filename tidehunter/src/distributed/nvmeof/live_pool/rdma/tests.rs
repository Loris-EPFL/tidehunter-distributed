use super::*;
use crate::distributed::nvmeof::LiveQueueGeometry;

#[test]
fn controller_mr_and_qp_cost_include_admin_queue() {
    let full = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 32,
        poll_queues: 1,
    };
    assert_eq!(controller_resources(full), (192, 6));
    let polled_sealed = full.non_serving_read();
    assert_eq!(
        polled_sealed,
        LiveQueueGeometry {
            io_queues: 1,
            queue_size: 32,
            poll_queues: 1,
        }
    );
    assert_eq!(controller_resources(polled_sealed), (96, 3));
    let interrupt = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 32,
        poll_queues: 0,
    };
    let interrupt_sealed = interrupt.non_serving_read();
    assert_eq!(
        interrupt_sealed,
        LiveQueueGeometry {
            io_queues: 1,
            queue_size: 32,
            poll_queues: 0,
        }
    );
    assert_eq!(controller_resources(interrupt_sealed), (64, 2));
}

#[test]
fn device_budget_reserves_fixed_mr_and_qp_headroom() {
    let budget = ControllerResourceBudget::from_device(16383, 2044);
    assert_eq!(budget.max_mr, 16383 - RDMA_MR_RESERVE);
    assert_eq!(budget.max_qp, 2044 - RDMA_QP_RESERVE);
}

#[test]
fn ibv_devinfo_parse_takes_the_weakest_device_and_rejects_partial_blocks() {
    let raw = "hca_id:\tirdma0\n\tmax_qp:\t\t2044\n\tmax_mr:\t\t16383\n\
               hca_id:\tirdma1\n\tmax_qp:\t\t1024\n\tmax_mr:\t\t8191\n";
    assert_eq!(parse_ibv_devinfo_limits(raw).unwrap(), Some((8191, 1024)));
    let partial = "hca_id:\tirdma0\n\tmax_qp:\t\t2044\n";
    let error = parse_ibv_devinfo_limits(partial).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(parse_ibv_devinfo_limits("").unwrap().is_none());
}
