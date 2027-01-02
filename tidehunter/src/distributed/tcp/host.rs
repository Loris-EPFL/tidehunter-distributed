//! Owner host: one process, one host root, a bounded set of databases.
//!
//! The host owns the root directory lock, the durable catalogue
//! (`host/catalog.rs`), the target slot pool and the permanent drop tombstones
//! (`host/tombstone.rs`).
//! Each provisioned database is an independent [`StorageNode`] under
//! `<root>/db-<32 hex>/` with its own inventory, directory lock, reader
//! authority, live target registry and control owner.
//!
//! Sessions bind by their first request (`tcp/reactor/host_session.rs`):
//! `Status { database: None }` binds the host (provision, drop, status only);
//! `Status { database: Some(id) }` binds that database for the session's life.
//!
//! Concurrency:
//! - Catalogue, slots and tombstones have one owner, the cold lifecycle
//!   actor (`host/actor.rs`), reached only through its bounded queue.
//! - The routing map is a short `RwLock` held only to copy or replace one
//!   `Arc`; never across I/O, a sync or a wait.
//! - Lock order: host `DbLock` → database `DbLock` → database lifecycle gate
//!   → inventory/pin/reader locks. The actor takes the database lock only
//!   through `StorageNode::open` and the drop teardown.

pub mod identity;

use super::TcpError;
use crate::lock::DbLock;
use crate::metrics::Metrics;
use parking_lot::{Condvar, Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
