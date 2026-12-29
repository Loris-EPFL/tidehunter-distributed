//! Test-only constructors for injected control replies, so tests outside the
//! `tcp` module can exercise coordinator protocol fallbacks without naming the
//! private `Response` enum.

use super::*;
use crate::distributed::tcp::live_wire::{
    ArchiveRetiredEntry, ArchiveRetirementPhase, ArchiveRetirementState,
};

/// Summary of a control request answered by an injected reply.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum TestRequestSummary {
    RetireArchiveFiles { victims: Vec<(u64, u64)> },
    AckArchiveRetirement { identities: Vec<(u64, u64)> },
    WaitLiveArchiveRetirementStatus,
    LiveArchiveRetirementStatus,
    Other,
}

/// Injected control reply, converted to the private `Response` inside
/// `Client::push_test_reply`.
pub(crate) enum TestReply {
    ArchiveRetirementStatus {
        retired: Vec<live_wire::ArchiveRetiredEntry>,
        status_revision: u64,
    },
    RetireArchiveFilesAccepted {
        request_id: u64,
        pending_ids: Vec<(u64, u64)>,
        state: live_wire::ArchiveRetirementPhase,
        durable_root: bool,
    },
    ArchiveRetirementAcked {
        request_id: u64,
        identities: Vec<(u64, u64)>,
    },
    NotFound(String),
}

impl Client {
    pub(crate) fn push_test_reply(&mut self, reply: TestReply) {
        let reply = match reply {
            TestReply::ArchiveRetirementStatus {
                retired,
                status_revision,
            } => Ok(Response::LiveArchiveRetirementStatus(
                live_wire::LiveArchiveRetirementStatusReply {
                    status_revision,
                    retired,
                    shards: Vec::new(),
                    next_status: None,
                    next_retired: None,
                    archive_map_revision: 1,
                },
            )),
            TestReply::RetireArchiveFilesAccepted {
                request_id,
                pending_ids,
                state,
                durable_root,
            } => Ok(Response::RetireArchiveFilesAccepted(
                live_wire::RetireArchiveFilesAccepted {
                    request_id,
                    pending_ids,
                    state,
                    durable_root,
                },
            )),
            TestReply::ArchiveRetirementAcked {
                request_id,
                identities,
            } => Ok(Response::ArchiveRetirementAcked(
                live_wire::ArchiveRetirementAcked {
                    request_id,
                    identities,
                },
            )),
            TestReply::NotFound(message) => {
                Err(TcpError::with_kind(std::io::ErrorKind::NotFound, message))
            }
        };
        self.test_replies.push_back(reply);
    }

    pub(crate) fn take_test_request_summary(&mut self) -> Vec<TestRequestSummary> {
        std::mem::take(&mut self.test_requests)
            .into_iter()
            .map(|request| match request {
                Request::RetireArchiveFiles { victims, .. } => {
                    TestRequestSummary::RetireArchiveFiles {
                        victims: victims
                            .into_iter()
                            .map(|victim| (victim.generation, victim.file_index))
                            .collect(),
                    }
                }
                Request::AckArchiveRetirement { identities, .. } => {
                    TestRequestSummary::AckArchiveRetirement { identities }
                }
                Request::WaitLiveArchiveRetirementStatus { .. } => {
                    TestRequestSummary::WaitLiveArchiveRetirementStatus
                }
                Request::LiveArchiveRetirementStatus { .. } => {
                    TestRequestSummary::LiveArchiveRetirementStatus
                }
                _ => TestRequestSummary::Other,
            })
            .collect()
    }
}

pub(crate) fn archive_retirement_status(
    retired: Vec<ArchiveRetiredEntry>,
    status_revision: u64,
) -> TestReply {
    TestReply::ArchiveRetirementStatus {
        retired,
        status_revision,
    }
}

pub(crate) fn retire_archive_files_accepted(
    request_id: u64,
    pending_ids: Vec<(u64, u64)>,
    state: ArchiveRetirementPhase,
    durable_root: bool,
) -> TestReply {
    TestReply::RetireArchiveFilesAccepted {
        request_id,
        pending_ids,
        state,
        durable_root,
    }
}

pub(crate) fn archive_retirement_acked(request_id: u64, identities: Vec<(u64, u64)>) -> TestReply {
    TestReply::ArchiveRetirementAcked {
        request_id,
        identities,
    }
}

pub(crate) fn not_found(message: &str) -> TestReply {
    TestReply::NotFound(message.to_string())
}

pub(crate) fn retired_entry(
    generation: u64,
    file_index: u64,
    nsid: u32,
    state: ArchiveRetirementState,
) -> ArchiveRetiredEntry {
    ArchiveRetiredEntry {
        generation,
        file_index,
        nsid,
        state,
    }
}
