use super::super::progress_wait::tests::{fence_live, open_live_node};
use super::super::tests::{batch, certificates, config, metrics};
use super::*;
use crate::distributed::durability::frontier::FrontierError;
use crate::distributed::storage::LivePausePoint;
use crate::distributed::storage::live_append::append_frame;
use std::collections::HashMap;

impl StorageNode {
    /// The report a poll of stream `epoch` under `authority_epoch` would return
    /// now.
    pub(crate) fn durable_progress_for_test(
        &self,
        authority_epoch: u64,
        epoch: u64,
    ) -> Result<DurableProgressReport, TcpError> {
        let inventory = self.inventory.lock();
        let identity = PollIdentity {
            database: self.control_context.partition.inventory.database,
            partition: self.control_context.partition.partition,
            authority_epoch,
            epoch,
            incarnation: inventory.incarnation(),
        };
        let log = inventory.durable_progress_log(authority_epoch, epoch)?;
        drop(inventory);
        Ok(identity
            .report(log.map_or_else(LogDurableProgress::default, |log| log.durable_progress())))
    }
}

fn submit(
    node: &StorageNode,
    id: u64,
    request: Request,
    completed: &mpsc::SyncSender<reactor::WorkCompletion>,
) {
    let admitted = node.control.try_submit(control::ControlWork {
        id,
        session: 0,
        request,
        limits: TcpLimits::default(),
        queued: None,
        charge: 1,
        completed: completed.clone(),
        progress: None,
    });
    assert!(
        matches!(admitted, control::Submit::Accepted),
        "control queue rejected request {id}"
    );
}

/// Appends one batch to stream 1 with its frontier and syncer attached, as an
/// adopted leased frame does. Native tier: nothing waits for a sync.
fn append(node: &StorageNode, config: &NodeConfig, sequence: u64) {
    append_frame(
        &node.stream_log_for_test(1),
        crate::distributed::types::RequestAuthority { epoch: 1 },
        vec![batch(config, 1, sequence)],
    )
    .unwrap();
}

fn poll(authority_epoch: u64, epoch: u64, after: u64, max_wait_ms: u32, sync: bool) -> Request {
    Request::DurableProgress {
        authority_epoch,
        epoch,
        after,
        max_wait_ms,
        sync,
    }
}

/// With the test cap of `native_node`, a parked poll ends only by its condition, a
/// fence or shutdown: no reply depends on how fast the host runs.
const WAIT_MS: u32 = u32::MAX;
const LONG_CAP: Duration = Duration::from_secs(3600);
/// Only a hang reaches this bound.
const RECEIVE: Duration = Duration::from_secs(120);

fn receive(
    completions: &mpsc::Receiver<reactor::WorkCompletion>,
    id: u64,
) -> Result<Response, TcpError> {
    let completion = completions.recv_timeout(RECEIVE).unwrap();
    assert_eq!(completion.id, id);
    completion.response
}

fn report(response: Result<Response, TcpError>) -> DurableProgressReport {
    match response.unwrap() {
        Response::DurableProgress(report) => report,
        response => panic!("expected DurableProgress, received {}", response.as_ref()),
    }
}

fn version(sequence: u64) -> BatchVersion {
    BatchVersion { epoch: 1, sequence }
}

/// A native-tier node with active epoch 1. Native fragments are large, so a sync below
/// a fragment happens only on demand.
fn native_node(temp: &tempdir::TempDir) -> (NodeConfig, Arc<StorageNode>) {
    let mut config = config(&temp.path().join("node"));
    let node = open_live_node(&mut config, temp.path());
    node.set_durable_progress_cap_for_test(LONG_CAP);
    fence_live(&node, 1);
    (config, node)
}
