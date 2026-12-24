//! Test-only constructors for injected control replies, so tests outside the
//! `tcp` module can exercise coordinator protocol fallbacks without naming the
//! private `Response` enum.

use super::*;
use crate::distributed::tcp::live_wire::{
    ArchiveRetiredEntry, ArchiveRetirementPhase, ArchiveRetirementState,
};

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
