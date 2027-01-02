//! What one observed relocation pass reports to an external harness.

use crate::Decision;
use crate::key_shape::KeySpace;
use minibytes::Bytes;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelocationGate {
    NoWork,
    DidWork,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelocationWorkerWitness {
    Completed,
}

#[derive(Debug, PartialEq, Eq)]
pub struct RelocationCallback {
    pub keyspace: KeySpace,
    pub key: Bytes,
    pub value: Bytes,
    pub wal_position: u64,
    pub decision: Decision,
}

#[derive(Debug, PartialEq, Eq)]
pub struct RelocationStreamId {
    pub partition: u32,
    pub fencing_generation: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct StreamObservation {
    pub stream_id: RelocationStreamId,
    pub processed_upper: u64,
    pub terminal_position: u64,
    pub rounded_target: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct RelocationObservation {
    pub gate: RelocationGate,
    pub streams: Vec<StreamObservation>,
    pub callbacks: Vec<RelocationCallback>,
    pub copied_survivors: u64,
    pub witness: RelocationWorkerWitness,
}

#[derive(Debug)]
pub enum RelocationTestError {
    Busy,
    DeadlineExceeded,
    WorkerStopped,
    /// A single-node database has no observed pass.
    NativeDatabase,
    /// The pass failed, with the database error it failed with.
    Native(crate::db::DbError),
}

impl std::fmt::Display for RelocationTestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Busy => f.write_str("observed relocation was rejected: worker busy"),
            Self::DeadlineExceeded => f.write_str("observed relocation exceeded its deadline"),
            Self::WorkerStopped => f.write_str("observed relocation worker stopped"),
            Self::NativeDatabase => f.write_str("observed relocation needs a distributed database"),
            Self::Native(error) => write!(f, "observed relocation failed: {error:?}"),
        }
    }
}

impl std::error::Error for RelocationTestError {}
