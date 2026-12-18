use super::*;
use crate::distributed::nvmeof::LiveQueueGeometry;

#[test]
fn controller_mr_and_qp_cost_include_admin_queue() {
    let polled = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 32,
        poll_queues: 1,
    };
    assert_eq!(controller_resources(polled), (192, 6));
    let interrupt = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 32,
        poll_queues: 0,
    };
    assert_eq!(controller_resources(interrupt), (160, 5));
}

#[test]
fn irdma_budget_admits_85_polled_or_102_interrupt_controllers() {
    let budget = ControllerResourceBudget::from_device(16383, 2044);
    assert_eq!(budget.max_mr, 16383);
    assert_eq!(budget.max_qp, 2043);
    let polled = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 32,
        poll_queues: 1,
    };
    let interrupt = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 32,
        poll_queues: 0,
    };
    assert_eq!(budget.max_controllers(polled), 85);
    assert_eq!(budget.max_controllers(interrupt), 102);
    assert!(85 * 192 <= budget.max_mr);
    assert!(86 * 192 > budget.max_mr);
    assert!(102 * 160 <= budget.max_mr);
    assert!(103 * 160 > budget.max_mr);
}

#[test]
fn device_budget_reserves_one_qp_for_base_state() {
    let budget = ControllerResourceBudget::from_device(16383, 2044);
    assert_eq!(budget.max_mr, 16383 - RDMA_MR_RESERVE);
    assert_eq!(budget.max_qp, 2044 - RDMA_QP_RESERVE);
    assert_eq!(RDMA_MR_RESERVE, 0);
    assert_eq!(RDMA_QP_RESERVE, 1);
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
