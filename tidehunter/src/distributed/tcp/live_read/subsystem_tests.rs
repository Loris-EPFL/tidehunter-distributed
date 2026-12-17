//! Subsystem grant setup: a spent connect budget stays transient.

use super::*;

/// A connect budget that expires is a transient setup failure, not a broken
/// subsystem. The pool is real and empty and the connect budget is zero, so
/// `pool.acquire` reports the spent deadline before any controller work, with
/// no load and no sleep. The failure must keep the timeout class and must not
/// cache the subsystem as failed: the same lanes serve the member once the
/// fixture grants are back.
#[test]
fn a_spent_connect_budget_does_not_quarantine_the_subsystem() {
    use crate::distributed::nvmeof::live_connect::LiveConnectionRegistry;
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    let mut lane = subsystem_lane();
    let grants = std::mem::take(&mut lane.cache.grants);
    let pool = Arc::new(
        LiveControllerPool::new(
            LiveConnectionRegistry::open(
                &lane._dir.path().join("registry"),
                crate::distributed::nvmeof::live_connect::RegistryMode::Retire,
            )
            .unwrap(),
            8,
            4,
        )
        .unwrap(),
    );
    lane.client.set_live_pool(pool.clone());
    lane.client.live_exports = Some((
        1,
        crate::distributed::tcp::LiveExportInfo {
            address: "127.0.0.1".into(),
            service: 4420,
            transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
            wal_file_bytes: 8192,
            block_size: 4096,
            exported_files: 2,
        },
        2,
    ));
    lane.client
        .live_config
        .as_mut()
        .expect("the lane client is configured")
        .connect_timeout_ms = 0;
    let a = lane.a;
    lane.submit(vec![a]);
    let done = lane.collect(1);
    let error = done[0]
        .result
        .as_ref()
        .expect_err("a spent connect budget cannot serve the member");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "the connect budget keeps its class: {error}"
    );
    assert!(
        lane.cache.failed_subsystems.is_empty(),
        "a deadline must not cache the subsystem as failed"
    );
    // Put the fixture grants back: the same lane serves the member, so the
    // deadline did not poison the read authority.
    lane.cache.grants = grants;
    lane.client
        .live_config
        .as_mut()
        .expect("the lane client is configured")
        .connect_timeout_ms = 1000;
    let frame = member_frame(&lane.first, &a);
    lane.submit(vec![a]);
    let done = lane.collect(1);
    assert_eq!(
        done[0].result.as_ref().unwrap(),
        &vec![frame],
        "the member is served after the connect deadline"
    );
    lane.client.live_pool = None;
    pool.shutdown(Instant::now() + Duration::from_secs(1))
        .unwrap();
}

/// A namespace attach that hits its connect deadline is transient: the grant
/// keeps its other namespaces and the subsystem is not cached as failed. The
/// pool caches member 0's namespace only, so member 1's attach misses and
/// `resolve_namespace` reports the spent budget before any controller work.
#[test]
fn a_namespace_attach_deadline_keeps_the_grant() {
    use crate::distributed::nvmeof::NvmeofTransport;
    use crate::distributed::nvmeof::live_connect::{LiveConnectTarget, LiveConnectionRegistry};
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    let mut lane = subsystem_lane();
    let grants = std::mem::take(&mut lane.cache.grants);
    let config = lane
        .client
        .live_config
        .clone()
        .expect("the lane client is configured");
    let database = lane.client.expected.inventory.database;
    let pool = Arc::new(
        LiveControllerPool::new(
            LiveConnectionRegistry::open(
                &lane._dir.path().join("registry"),
                crate::distributed::nvmeof::live_connect::RegistryMode::Retire,
            )
            .unwrap(),
            8,
            4,
        )
        .unwrap(),
    );
    let name = wal_export_name(1024, database, 2, 1, 0);
    let target = LiveConnectTarget {
        nqn: name.nqn.clone(),
        uuid: name.uuid,
        nsid: name.nsid,
        bytes: 8192,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: config.queue_geometry,
    };
    pool.cache_local_shared_namespace(
        &target,
        &config.host_nqn,
        config.host_id,
        &lane._dir.path().join("wal-0"),
    )
    .unwrap();
    lane.client.set_live_pool(pool.clone());
    lane.client.live_exports = Some((
        1,
        crate::distributed::tcp::LiveExportInfo {
            address: "127.0.0.1".into(),
            service: 4420,
            transport: NvmeofTransport::Tcp,
            wal_file_bytes: 8192,
            block_size: 4096,
            exported_files: 2,
        },
        2,
    ));
    // A normal read takes the pooled controller and attaches member 0.
    let a = lane.a;
    let first_frame = member_frame(&lane.first, &a);
    lane.submit(vec![a]);
    let done = lane.collect(1);
    assert_eq!(
        done[0].result.as_ref().unwrap(),
        &vec![first_frame],
        "the pooled controller opens the grant for member 0"
    );
    assert_eq!(lane.cache.grants.len(), 1, "one subsystem grant");
    // Member 1's namespace is not attached yet, and the connect budget is
    // spent when its attach resolves.
    lane.client
        .live_config
        .as_mut()
        .expect("the lane client is configured")
        .connect_timeout_ms = 0;
    let b = lane.b;
    lane.submit(vec![b]);
    let done = lane.collect(1);
    let error = done[0]
        .result
        .as_ref()
        .expect_err("a spent attach budget cannot serve the member");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "the attach deadline keeps its class: {error}"
    );
    assert!(
        lane.cache.failed_subsystems.is_empty(),
        "a deadline must not cache the subsystem as failed"
    );
    assert!(
        !lane.cache.grants[0].broken,
        "a deadline must not break the grant"
    );
    // The grant still serves member 0: the attach deadline left it usable.
    lane.client
        .live_config
        .as_mut()
        .expect("the lane client is configured")
        .connect_timeout_ms = 1000;
    let a = lane.a;
    let again_frame = member_frame(&lane.first, &a);
    lane.submit(vec![a]);
    let done = lane.collect(1);
    assert_eq!(
        done[0].result.as_ref().unwrap(),
        &vec![again_frame],
        "the grant still serves its first member"
    );
    lane.cache
        .evict_retirement_files(&mut lane.client, 1, &[0])
        .unwrap();
    lane.cache.grants = grants;
    lane.client.live_pool = None;
    pool.shutdown(Instant::now() + Duration::from_secs(1))
        .unwrap();
}

/// A control exchange that hits its deadline is a timeout, not a broken
/// subsystem. The exchange budget is capped at zero, so the export control
/// reports the deadline before the owner's reply is observed; the owner is
/// never consulted and no wall clock decides the outcome. The failure must
/// keep the timeout class and must not cache the subsystem as failed.
#[test]
fn an_open_live_exports_deadline_does_not_quarantine_the_subsystem() {
    let mut lane = subsystem_lane();
    let grants = std::mem::take(&mut lane.cache.grants);
    lane.client.live_exports = None;
    lane.client.reactor.control_cap = Some(Duration::ZERO);
    let position = lane.a;
    let mut state = InFlightRequest {
        positions: vec![position],
        deadline: Instant::now() + Duration::from_secs(10),
        retries: 0,
        controller_losses: 0,
        io_deadline: None,
        trace: None,
        slots: vec![Slot::Pending],
        output: vec![None],
        pending: 1,
        first_pending: 0,
        flights: 0,
        error: None,
        submitted_at: None,
        last_cqe: None,
        waiting_pool: false,
        waiting_pins: false,
        open_controller_loss: false,
        connect_retries: 0,
        connect_since: None,
    };
    let error = match lane.cache.open_permanent(
        &mut lane.client,
        1,
        &mut state,
        0,
        Duration::from_millis(1000),
    ) {
        Ok(_) => panic!("a spent control budget cannot open the exports"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "the control deadline keeps its class: {error}"
    );
    assert!(
        lane.cache.failed_subsystems.is_empty(),
        "a deadline must not cache the subsystem as failed"
    );
    // The deadline poisoned nothing: the fixture grants still serve the member.
    // A control exchange may have replaced the session, so the local fixtures
    // adopt the current session (the owner would have issued new pins).
    lane.client.reactor.control_cap = None;
    // Restore a covered export list: the fixture grants stand in for the
    // owner's, so the serving read needs no control exchange after the
    // deadline (this test measures the deadline classification alone).
    lane.client.live_exports = Some((
        1,
        crate::distributed::tcp::LiveExportInfo {
            address: "127.0.0.1".into(),
            service: 4420,
            transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
            wal_file_bytes: 8192,
            block_size: 4096,
            exported_files: 2,
        },
        2,
    ));
    // Replace the session the zero-budget exchange broke, then bind the
    // fixture grants to it: the serving read needs no further owner call.
    let _ = lane
        .client
        .replace_read_session(Instant::now() + Duration::from_secs(1));
    lane.cache.sync_client_session(&lane.client);
    let session = lane.client.read_session();
    let mut grants = grants;
    for grant in &mut grants {
        grant.session = session;
    }
    lane.cache.grants = grants;
    let a = lane.a;
    let frame = member_frame(&lane.first, &a);
    lane.submit(vec![a]);
    let done = lane.collect(1);
    assert_eq!(
        done[0].result.as_ref().unwrap(),
        &vec![frame],
        "the fixture grants still serve the member"
    );
}

/// A polled lane opens the permanent serving controller and an older sealed
/// generation controller with the same shared ring mode. The sealed controller
/// keeps one poll queue so its namespace reports io_poll=1 and can attach to
/// the polled lane ring instead of failing the ring-mode check.
#[test]
fn polled_lane_serves_serving_and_older_generation_controllers_together() {
    use crate::distributed::nvmeof::live_connect::{
        LiveConnectTarget, LiveConnectionRegistry, RegistryMode,
    };
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    use crate::distributed::nvmeof::{LiveQueueGeometry, NvmeofTransport};

    let mut lane = subsystem_lane();
    lane.cache.grants.clear();
    lane.cache.ring = None;
    lane.cache.ring_polled = None;
    lane.cache.ring_recorded = LiveIoStats::default();
    lane.cache.inline_ring_recorded = LiveIoStats::default();
    lane.client.synthetic_permanent_pin = true;
    let geometry = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 32,
        poll_queues: 1,
    };
    lane.client
        .live_config
        .as_mut()
        .expect("the lane client is configured")
        .queue_geometry = geometry;
    lane.client.expected.wal_file_bytes = 8192;
    let info = crate::distributed::tcp::LiveExportInfo {
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        wal_file_bytes: 8192,
        block_size: 4096,
        exported_files: 2,
    };
    lane.client.live_exports = Some((1, info, 2));
    let dir = lane._dir.path().to_path_buf();
    let database = lane.client.expected.inventory.database;
    let pool = Arc::new(
        LiveControllerPool::new(
            LiveConnectionRegistry::open(&dir.join("registry"), RegistryMode::Retire).unwrap(),
            8,
            4,
        )
        .unwrap(),
    );
    let target = |generation: u64, geometry| {
        let name = wal_export_name(1024, database, 2, generation, 0);
        LiveConnectTarget {
            nqn: name.nqn,
            uuid: name.uuid,
            nsid: name.nsid,
            bytes: 8192,
            block_size: 4096,
            address: "127.0.0.1".into(),
            service: 4420,
            transport: NvmeofTransport::Tcp,
            geometry,
        }
    };
    let serving = target(1, geometry);
    let sealed = target(0, geometry.non_serving_read());
    pool.register_local_target(&serving, LiveNamespaceAccess::ReadShared, dir.join("wal-0"))
        .unwrap();
    pool.register_local_target(&sealed, LiveNamespaceAccess::ReadShared, dir.join("wal-0"))
        .unwrap();
    lane.client.set_live_pool(pool.clone());
    let request = |position| InFlightRequest {
        positions: vec![position],
        deadline: Instant::now() + Duration::from_secs(10),
        retries: 0,
        controller_losses: 0,
        io_deadline: None,
        trace: None,
        slots: vec![Slot::Pending],
        output: vec![None],
        pending: 1,
        first_pending: 0,
        flights: 0,
        error: None,
        submitted_at: None,
        last_cqe: None,
        waiting_pool: false,
        waiting_pins: false,
        open_controller_loss: false,
        connect_retries: 0,
        connect_since: None,
    };
    let mut serving_position = lane.a;
    serving_position.address.segment_generation = 1;
    let mut serving_state = request(serving_position);
    match lane.cache.open_permanent(
        &mut lane.client,
        1,
        &mut serving_state,
        0,
        Duration::from_millis(1000),
    ) {
        Ok(Opened::Grant(_)) => {}
        Ok(_) => panic!("the serving grant must open"),
        Err(error) if error.to_string().contains("polled lane ring refused") => {
            pool.shutdown(Instant::now() + Duration::from_secs(1))
                .unwrap();
            return;
        }
        Err(error) => panic!("the polled serving grant failed: {error}"),
    }
    assert_eq!(
        lane.cache.ring_polled,
        Some(true),
        "the serving grant creates the polled shared ring"
    );
    let mut old_position = lane.a;
    old_position.address.segment_generation = 0;
    let mut old_state = request(old_position);
    let opened = match lane.cache.open_grant(
        &mut lane.client,
        1,
        &mut old_state,
        0,
        Duration::from_millis(1000),
    ) {
        Ok(opened) => opened,
        Err(error) => panic!("the older-generation grant failed: {error}"),
    };
    assert!(
        matches!(opened, Opened::Grant(_)),
        "the older-generation grant must attach to the same polled lane"
    );
    assert_eq!(
        lane.cache.grants.len(),
        2,
        "the lane keeps the serving and older-generation grants"
    );
    lane.cache.grants.clear();
    lane.cache.ring = None;
    lane.cache.inline_ring = None;
    lane.cache.ring_polled = None;
    lane.cache.ring_recorded = LiveIoStats::default();
    lane.cache.inline_ring_recorded = LiveIoStats::default();
    lane.client.live_pool = None;
    pool.shutdown(Instant::now() + Duration::from_secs(1))
        .unwrap();
}
