use super::super::progress_wait::tests::{fence_live, open_live_node};
use super::super::tests::{batch, config, metrics};
use super::owner::PreparerSlot;
use super::queue::WorkClass;
use super::*;
use crate::distributed::storage::RetirementOutcome;
use crate::distributed::storage::live_append::append_frame;
use crate::distributed::test_bounds::PROGRESS_CAP;

mod access;
mod archive_open;
mod archive_retirement;
mod archive_retirement_ack;
mod archive_staging;
mod controls;
mod forced_pause;
mod lifetime_export;
pub(super) mod live_fencing;
mod node;
mod preparation;
mod queue;
mod retired_syncer;
mod retirement_status_wait;
mod teardown;

use archive_retirement::{archive_retirement_fixture, archive_retirement_victims};
use archive_staging::archive_exchange_error;

// Mirror the production ownership-preserving admission API without boxing.
#[allow(clippy::result_large_err)]
fn command(
    node: &StorageNode,
    id: u64,
    request: Request,
    charge: usize,
    completed: &mpsc::SyncSender<reactor::WorkCompletion>,
) -> Result<(), ControlWork> {
    match node.control.try_submit(ControlWork {
        id,
        session: 0,
        request,
        charge,
        limits: TcpLimits::default(),
        queued: Some(Instant::now()),
        completed: completed.clone(),
        progress: None,
    }) {
        Submit::Accepted => Ok(()),
        Submit::Full(work) => Err(work),
        Submit::Stopped => panic!("control owner stopped in a test that expects a live owner"),
    }
}
fn receive(
    completions: &mpsc::Receiver<reactor::WorkCompletion>,
    id: u64,
) -> reactor::WorkCompletion {
    // The completion follows owner control progress.
    let completion = completions.recv_timeout(PROGRESS_CAP).unwrap();
    assert_eq!(completion.id, id);
    completion
}

fn open_node(config: &NodeConfig) -> Arc<StorageNode> {
    StorageNode::open(config.clone(), metrics()).unwrap()
}
