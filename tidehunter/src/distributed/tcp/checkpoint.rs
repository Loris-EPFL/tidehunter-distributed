//! Client side of WAL file retirement: the retained files of a stream and the
//! requests that remove them.

use super::*;
use crate::distributed::nvmeof::live_storage::{FILES_PER_SUBSYSTEM, wal_export_name};
use crate::distributed::storage::{RetireProof, RetirementOutcome, RetirementWitness};

/// A busy controller or owner defers maintenance, but is a refusal for a
/// direct caller. `Busy` means no durable retirement decision was made.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RetirementResult {
    Completed,
    Busy,
}
