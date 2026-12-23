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
    assert_eq!(
        parse_ibv_devinfo_limits(raw, &[]).unwrap(),
        Some((8191, 1024))
    );
    let partial = "hca_id:\tirdma0\n\tmax_qp:\t\t2044\n";
    let error = parse_ibv_devinfo_limits(partial, &[]).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(parse_ibv_devinfo_limits("", &[]).unwrap().is_none());
}

const MLX5_AND_IRDMA: &str = "hca_id:\tmlx5_0\n\
\ttransport:\t\t\tInfiniBand (0)\n\
\tfw_ver:\t\t\t\t28.39.1002\n\
\tmax_mr_size:\t\t\t0xffffffffffffffff\n\
\tmax_qp:\t\t\t\t131072\n\
\tmax_qp_wr:\t\t\t32768\n\
\tmax_mr:\t\t\t\t16777216\n\
\tmax_qp_rd_atom:\t\t\t16\n\
\t\tport:\t1\n\
\t\t\tlink_layer:\t\tEthernet\n\
\t\t\tGID[  3]:\t\t::ffff:10.0.0.1, RoCE v2\n\
hca_id:\tirdma0\n\
\ttransport:\t\t\tInfiniBand (0)\n\
\tmax_mr_size:\t\t\t0x200000000\n\
\tmax_qp:\t\t\t\t2044\n\
\tmax_qp_wr:\t\t\t4063\n\
\tmax_mr:\t\t\t\t16383\n";

#[test]
fn the_limits_are_those_of_the_named_device() {
    let limits = |serving: &[&str]| {
        let serving: Vec<String> = serving.iter().map(|&name| name.to_owned()).collect();
        parse_ibv_devinfo_limits(MLX5_AND_IRDMA, &serving)
            .unwrap()
            .expect("two devices")
    };
    assert_eq!(limits(&["mlx5_0"]), (16_777_216, 131_072));
    assert_eq!(limits(&["irdma0"]), (16_383, 2044));
    assert_eq!(limits(&[]), (16_383, 2044), "none named: the weakest");
    assert_eq!(limits(&["rxe0"]), (16_383, 2044), "unknown: the weakest");
}

#[test]
fn the_route_to_a_peer_names_the_local_address() {
    assert_eq!(
        local_address_to(("127.0.0.1", 4420)),
        Some("127.0.0.1".parse().unwrap())
    );
}

#[test]
fn the_device_with_a_gid_of_the_address_serves_it() {
    let root = tempdir::TempDir::new("infiniband").unwrap();
    for (device, gid) in [
        ("mlx5_0", "0000:0000:0000:0000:0000:ffff:0a00:0001"),
        ("irdma0", "fe80:0000:0000:0000:0202:c9ff:fe00:0001"),
    ] {
        let gids = root.path().join(device).join("ports/1/gids");
        std::fs::create_dir_all(&gids).unwrap();
        std::fs::write(gids.join("0"), format!("{gid}\n")).unwrap();
    }
    assert_eq!(
        devices_serving(root.path(), "10.0.0.1".parse().unwrap()),
        ["mlx5_0"]
    );
    assert!(devices_serving(root.path(), "10.0.0.2".parse().unwrap()).is_empty());
}
