//! Opening live archives, staging the next shard and the deferred teardown.

use super::*;

fn staged_archive_nqns(node: &StorageNode) -> Vec<String> {
    node.with_live_target(|target| target.owned_archive_subsystem_nqns().unwrap())
}

pub(super) fn archive_exchange_error(node: &StorageNode, request: Request) -> TcpError {
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(command(node, 1, request, 4096, &completed).is_ok());
    match receive(&completions, 1).response {
        Err(error) => error,
        Ok(_) => panic!("expected an error reply"),
    }
}
