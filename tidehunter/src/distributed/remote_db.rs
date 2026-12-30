//! A database whose values live in the value WALs of remote owners: one copy of
//! each value, an authenticated TCP control plane and NVMe-oF for the values.
//!
//! One coordinator host holds the native directory lock and durable authority
//! manifest. Every restart durably reserves a new epoch, fences ALL registered nodes,
//! then validates a committed checkpoint and replays its complete sealed tails.
//! Copying the authority directory to another live host is unsupported; failover
//! requires a separately established lease/consensus protocol.
//!
//! Logical allocation, complete WAL authority and publication are separate. An
//! RPC timeout never authorizes skipping a batch or reusing its ID.
//! Values remain on the selected node's native WAL. The coordinator retains only
//! native-routed index references and bounded in-flight complete batches.

pub(crate) mod file_inventory;

use super::codec::{CompleteBatch, Mutation};
use super::group::FrameBatches;
use super::nvmeof::MAX_ARCHIVE_IO_QUEUES;
use super::storage::{
    DurableBatch, PartitionConfig, ScanStart, StaticInventory, WAL_REPLAY_WINDOW_BATCHES,
    check_frame_capacity, decode_metadata, encode_metadata, install_metadata,
    read_metadata_payload,
};
use super::storage::{LocalDbError, LocalDbStats, LocalInventoryConfig, LostWrites};
use super::tcp::{NodeStatus, OwnerGenerationState, TlsFiles};
use super::types::{BatchVersion, MutationVersion};
use crate::db::CONTROL_REGION_FILE;
use crate::key_shape::{KeyShape, KeySpace};
use crate::large_table::LevelStamp;
use crate::lock::DbLock;
use crate::metrics::Metrics;
use minibytes::Bytes;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::collections::VecDeque;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
