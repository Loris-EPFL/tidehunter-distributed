// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Explicit Sui adapter. Committed reads do not borrow the write-progress owner.
//! Remote writes share no write gate word and no flush stops them; only a
//! diagnostic write-profile arm or disarm requires write quiescence.
//!
//! Remote pruning runs native `WalBased` relocation semantics asynchronously
//! on one background worker per database (`relocation`): it calls the filters
//! over the original WAL puts in logical order up to the first Stop, removes
//! index entries only below whole-file targets, and takes no write gate.
//! Iterators are native live iterators over the coordinator's index and a held
//! checkpoint is native's latch (`iter`): a view reads versions below its
//! pinned cut and keeps promotion from passing it. Owner WAL files are retired
//! on the native watermark, never while a retained position can name them.
use super::codec::Mutation;
use super::remote_db::{ConcurrentRemoteDatabase, RemoteDatabase, RemoteDatabaseConfig};
use super::write_timeline::{WriteTimelineExport, WriteTimelineSample, WriteTimelineStage};
use crate::config::Config;
use crate::context::{DbOpKind, WalEntryKind};
use crate::db::{Db as NativeDb, DbError};
use crate::key_shape::{KeyShape, KeySpace};
use crate::lock_metrics::{self, LockClass, ShardedCounter};
use crate::metrics::{MetricHistogram, MetricIntCounter, Metrics};
use crate::minibytes::Bytes;
use parking_lot::RwLock;
use smallvec::SmallVec;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

mod coordinator_evidence;
mod drop_cells;
mod iter;
#[cfg(test)]
pub(crate) use iter::ScalarTestFault;
pub(crate) mod kv_capture;
mod relocation;
#[cfg(feature = "test_methods")]
pub use relocation::RelocationReceipt;

pub type Result<T, E = DbError> = std::result::Result<T, E>;
fn error(e: impl std::fmt::Display) -> DbError {
    DbError::Io(std::io::Error::other(e.to_string()))
}
fn remote_error_kind(e: &super::storage::LocalDbError) -> std::io::ErrorKind {
    // A manifest of the archived Exact-index engine is caller input that this
    // engine refuses; the database stays on `archive/multi-design`.
    if e.is_exact_era_manifest() {
        std::io::ErrorKind::InvalidInput
    } else {
        e.kind()
    }
}
/// Keep the typed class and the remote error payload (including an uncertain
/// write version) on a remote failure.
fn remote_error(e: super::storage::LocalDbError) -> DbError {
    let kind = remote_error_kind(&e);
    DbError::Io(std::io::Error::new(kind, e))
}
/// The same error for each slot when one failed page has no per-slot cause.
fn remote_error_copy(e: &super::storage::LocalDbError) -> DbError {
    DbError::Io(std::io::Error::new(remote_error_kind(e), e.to_string()))
}

#[cfg(test)]
mod marker_tests;
#[cfg(test)]
mod read_tests;

/// Cumulative completed spans, including failed calls and unwinding. Nanoseconds
/// are sums across callers, not wall time or means. Recording allocates nothing.
/// Errors mean Err/unwind at that boundary.
#[derive(Default)]
struct Stage {
    ns: AtomicU64,
    calls: AtomicU64,
    errors: AtomicU64,
}
struct StageTimer<'a> {
    stage: &'a Stage,
    began: Instant,
    failed: bool,
}
impl Stage {
    fn reset(&self) {
        self.ns.store(0, Ordering::Relaxed);
        self.calls.store(0, Ordering::Relaxed);
        self.errors.store(0, Ordering::Relaxed);
    }
    fn record(&self, ns: u64, failed: bool) {
        self.ns.fetch_add(ns, Ordering::Relaxed);
        if failed {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
        self.calls.fetch_add(1, Ordering::Relaxed);
    }
    fn start(&self) -> StageTimer<'_> {
        StageTimer {
            stage: self,
            began: Instant::now(),
            failed: true,
        }
    }
    fn run<T, E>(
        &self,
        f: impl FnOnce() -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        self.run_sampled(true, f)
    }
    /// Run `f` under a stage timer only while `sampled` holds.
    ///
    /// A disarmed sample costs one caller-side load: no clock, no counter and
    /// no `Drop`. `run_if` kept the call and error counts, which is what made
    /// the read profile keep recording after its sample was spent.
    fn run_sampled<T, E>(
        &self,
        sampled: bool,
        f: impl FnOnce() -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        if !sampled {
            return f();
        }
        let mut timer = self.start();
        let result = f();
        timer.failed = result.is_err();
        result
    }
    fn measure<T>(&self, f: impl FnOnce() -> T) -> T {
        let mut timer = self.start();
        let result = f();
        timer.failed = false;
        result
    }
}
impl Drop for StageTimer<'_> {
    fn drop(&mut self) {
        let ns = self.began.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.stage.record(ns, self.failed);
    }
}
/// Shards of the [`ArmGate`]; more committing threads than this share shards.
const ARM_GATE_SHARDS: usize = 16;

/// Which diagnostic write sample is armed; the commit stage timers record only
/// while one is.
const WRITE_PROFILE_ARMED: u8 = 1;
const WRITE_TIMELINE_ARMED: u8 = 2;

static NEXT_ARM_SHARD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static ARM_SHARD: usize = NEXT_ARM_SHARD.fetch_add(1, Ordering::Relaxed) % ARM_GATE_SHARDS;
}

/// One shard on its own cache line, so commits on different shards share none.
#[repr(align(64))]
#[derive(Default)]
struct ArmShard(RwLock<()>);

/// Keeps a diagnostic write-sample arm or disarm from seeing a remote commit
/// half recorded. While a sample is armed or being armed, a commit holds its
/// thread's shard, shared; an arm or disarm holds every shard. A disarmed
/// commit takes no lock. A flush takes nothing: it waits for every version
/// allocated before it began, as native, and lets later commits run.
#[derive(Default)]
struct ArmGate([ArmShard; ARM_GATE_SHARDS]);
impl ArmGate {
    fn thread_shard(&self) -> &RwLock<()> {
        &self.0[ARM_SHARD.with(|shard| *shard)].0
    }
    /// Every shard, taken in index order so two arms never deadlock.
    fn arm(&self) -> [parking_lot::RwLockWriteGuard<'_, ()>; ARM_GATE_SHARDS] {
        std::array::from_fn(|shard| self.0[shard].0.write())
    }
    fn arm_until(&self, deadline: Instant) -> Option<Vec<parking_lot::RwLockWriteGuard<'_, ()>>> {
        self.0
            .iter()
            .map(|shard| shard.0.try_write_until(deadline))
            .collect()
    }
}

macro_rules! visit_stages {
    ($set:ident, $owner:expr, $($field:ident),+ $(,)?) => {
        $(
            $set(concat!(stringify!($field), "_ns"), $owner.$field.ns.load(Ordering::Relaxed));
            $set(concat!(stringify!($field), "_calls"), $owner.$field.calls.load(Ordering::Relaxed));
            $set(concat!(stringify!($field), "_errors"), $owner.$field.errors.load(Ordering::Relaxed));
        )+
    };
}

#[derive(Default)]
struct NativeWriteProfile {
    limit: AtomicU64,
    remaining: AtomicU64,
    barrier: Stage,
    file_calls: AtomicU64,
    file_successes: AtomicU64,
    file_ns: AtomicU64,
    namespace_calls: AtomicU64,
    namespace_successes: AtomicU64,
    namespace_ns: AtomicU64,
}
impl NativeWriteProfile {
    fn select(&self) -> bool {
        self.remaining.load(Ordering::Relaxed) != 0
            && self
                .remaining
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_ok()
    }
    fn record(&self, profile: crate::db::ValueWalPersistenceProfile) {
        self.file_calls
            .fetch_add(profile.file_calls, Ordering::Relaxed);
        self.file_successes
            .fetch_add(profile.file_successes, Ordering::Relaxed);
        self.file_ns.fetch_add(profile.file_ns, Ordering::Relaxed);
        self.namespace_calls
            .fetch_add(profile.namespace_calls, Ordering::Relaxed);
        self.namespace_successes
            .fetch_add(profile.namespace_successes, Ordering::Relaxed);
        self.namespace_ns
            .fetch_add(profile.namespace_ns, Ordering::Relaxed);
    }
}

pub(crate) fn visit_write_connection_profile(
    set: &mut impl FnMut(&'static str, u64),
    profile: super::tcp::ConnectionProfile,
) {
    macro_rules! fields {
        ($prefix:literal, $value:expr; $($field:ident),+ $(,)?) => {
            $(set(concat!($prefix, stringify!($field)), $value.$field as u64);)+
        };
    }
    macro_rules! work {
        ($prefix:literal, $value:expr) => {
            fields!($prefix, $value; ns, calls, bytes, errors);
        };
    }
    fields!(
        "write_profile_connection_",
        profile;
        requests,
        receive_frame_including_idle_ns,
        request_decode_ns,
        handler_ns,
        response_encode_ns,
        response_send_ns,
        read_response_recheck_wait_ns,
        read_response_recheck_ns,
        read_response_recheck_samples,
        read_response_recheck_errors,
        append_inventory_wait_ns,
        append_inventory_residence_ns,
        append_decode_ns,
        append_group_build_ns,
        append_wal_ns,
        append_persist_ns,
        control_queue_ns,
        control_queue_samples,
        control_execution_ns,
        control_execution_samples,
    );
    fields!(
        "write_profile_client_",
        profile.client;
        request_encode_ns,
        exchange_ns,
        request_send_ns,
        response_header_ns,
        response_body_ns,
        response_decode_ns,
        record_verify_ns,
        requests,
    );
    fields!(
        "write_profile_client_socket_",
        profile.client.socket;
        fabric_drain_ns,
        fabric_drains,
        read_ns,
        write_ns,
        timeout_setup_ns,
        read_calls,
        write_calls,
        timeout_sets,
        read_bytes,
        write_bytes,
    );
    fields!(
        "write_profile_server_socket_",
        profile.socket;
        fabric_drain_ns,
        fabric_drains,
        read_ns,
        write_ns,
        timeout_setup_ns,
        read_calls,
        write_calls,
        timeout_sets,
        read_bytes,
        write_bytes,
    );
    fields!(
        "write_profile_client_transport_",
        profile.client_transport;
        frame_gate_stalls,
        retirement_stalls,
        frames_submitted,
        frames_retired,
        output_frames,
        peak_output_frames,
        output_bytes,
        peak_output_bytes,
        awaiting_retirement_frames,
        retained_reply_credit_bytes,
        peak_retained_reply_credit_bytes,
        cq_polls,
        cq_empty_polls,
        cq_completions,
        cq_max_poll_gap_ns,
        control_peer_checks,
        output_queue_ns,
        output_queue_samples,
        output_submit_ns,
        output_submit_samples,
        output_retire_ns,
        output_retire_samples,
        send_copy_ns,
        send_copy_calls,
        send_copy_bytes,
        receive_copy_ns,
        receive_copy_calls,
        receive_copy_bytes,
        send_post_ns,
        send_post_calls,
        send_post_bytes,
        send_post_would_block,
        send_post_errors,
        receive_post_ns,
        receive_post_calls,
        receive_post_bytes,
        receive_post_would_block,
        receive_post_errors,
        cq_call_ns,
        cq_timed_calls,
        cq_error_call_ns,
        cq_error_calls,
        cq_dispatch_ns,
        cq_dispatch_calls,
        cq_dispatch_errors,
        cq_poll_gap_ns,
        cq_poll_gap_samples,
        cq_poll_gap_max_ns,
    );
    if profile.client_transport.cq_timed_calls != 0 {
        fields!(
            "write_profile_client_transport_",
            profile.client_transport;
            tx_all_slots_pending_polls,
            rx_no_posted_slots_polls,
            rx_unread_slots_polls,
        );
    }
    work!(
        "write_profile_client_transport_frame_encode_",
        profile.client_transport.frame_encode
    );
    work!(
        "write_profile_client_transport_frame_decode_",
        profile.client_transport.frame_decode
    );
    work!(
        "write_profile_client_transport_plaintext_write_",
        profile.client_transport.plaintext_write
    );
    work!(
        "write_profile_client_transport_plaintext_read_",
        profile.client_transport.plaintext_read
    );
    work!(
        "write_profile_client_transport_plaintext_buffer_resize_",
        profile.client_transport.plaintext_buffer_resize
    );
    work!(
        "write_profile_client_transport_tls_write_",
        profile.client_transport.tls_write
    );
    work!(
        "write_profile_client_transport_tls_read_",
        profile.client_transport.tls_read
    );
    work!(
        "write_profile_client_transport_tls_process_",
        profile.client_transport.tls_process
    );
    fields!(
        "write_profile_transport_",
        profile.transport;
        frame_gate_stalls,
        retirement_stalls,
        frames_submitted,
        frames_retired,
        output_frames,
        peak_output_frames,
        output_bytes,
        peak_output_bytes,
        awaiting_retirement_frames,
        retained_reply_credit_bytes,
        peak_retained_reply_credit_bytes,
        cq_polls,
        cq_empty_polls,
        cq_completions,
        cq_max_poll_gap_ns,
        control_peer_checks,
        output_queue_ns,
        output_queue_samples,
        output_submit_ns,
        output_submit_samples,
        output_retire_ns,
        output_retire_samples,
        send_copy_ns,
        send_copy_calls,
        send_copy_bytes,
        receive_copy_ns,
        receive_copy_calls,
        receive_copy_bytes,
        send_post_ns,
        send_post_calls,
        send_post_bytes,
        send_post_would_block,
        send_post_errors,
        receive_post_ns,
        receive_post_calls,
        receive_post_bytes,
        receive_post_would_block,
        receive_post_errors,
        cq_call_ns,
        cq_timed_calls,
        cq_error_call_ns,
        cq_error_calls,
        cq_dispatch_ns,
        cq_dispatch_calls,
        cq_dispatch_errors,
        cq_poll_gap_ns,
        cq_poll_gap_samples,
        cq_poll_gap_max_ns,
    );
    if profile.transport.cq_timed_calls != 0 {
        fields!(
            "write_profile_transport_",
            profile.transport;
            tx_all_slots_pending_polls,
            rx_no_posted_slots_polls,
            rx_unread_slots_polls,
        );
    }
    work!(
        "write_profile_transport_frame_encode_",
        profile.transport.frame_encode
    );
    work!(
        "write_profile_transport_frame_decode_",
        profile.transport.frame_decode
    );
    work!(
        "write_profile_transport_plaintext_write_",
        profile.transport.plaintext_write
    );
    work!(
        "write_profile_transport_plaintext_read_",
        profile.transport.plaintext_read
    );
    work!(
        "write_profile_transport_plaintext_buffer_resize_",
        profile.transport.plaintext_buffer_resize
    );
    work!(
        "write_profile_transport_tls_write_",
        profile.transport.tls_write
    );
    work!(
        "write_profile_transport_tls_read_",
        profile.transport.tls_read
    );
    work!(
        "write_profile_transport_tls_process_",
        profile.transport.tls_process
    );
    fields!(
        "write_profile_polling_",
        profile.polling;
        progress_sweeps,
        idle_wait_calls,
        idle_wait_ns,
        scheduler_yields,
        busy_spin_hints,
        request_first_poll_gap_ns,
        request_first_poll_gap_max_ns,
        request_first_poll_samples,
    );
    fields!(
        "write_profile_storage_",
        profile.storage_write;
        append_calls,
        append_errors,
        append_retries,
        appended_groups,
        appended_receipts,
        append_total_ns,
        append_state_lock_wait_ns,
        append_validation_ns,
        append_basic_validation_ns,
        append_conflict_lookup_ns,
        append_geometry_capacity_ns,
        append_metadata_reservation_ns,
        append_descriptor_preparation_ns,
        append_wal_ns,
        append_publication_ns,
        persist_calls,
        persist_errors,
        persist_noops,
        persisted_receipts,
        persist_total_ns,
        persist_serialization_lock_wait_ns,
        persist_state_lock_wait_ns,
        persist_validation_ns,
        persist_wal_file_ns,
        persist_namespace_ns,
        persist_publication_ns,
        file_persist_calls,
        file_persist_successes,
        namespace_persist_calls,
        namespace_persist_successes,
        durable_publications,
    );
}

pub struct Db {
    backend: Backend,
    shape: KeyShape,
    /// Declared keyspaces resolved by name against the canonical registry.
    exposed: Option<HashMap<String, KeySpace>>,
    capture_id: u64,
    /// Engine `db_op` and `write_batch_times` handles of the remote backend;
    /// `None` on native, whose `Db` records them itself.
    engine_ops: Option<EngineOpMetrics>,
    /// The native backend's durability gate; remote commits use `commits`.
    writes: RwLock<()>,
    commits: ArmGate,
    write_armed: AtomicU8,
    write_gate_wait: Stage,
    durable_native: AtomicBool,
    native_write_profile: NativeWriteProfile,
    /// Remote commits; every writer adds, so it is split per thread.
    operations: ShardedCounter,
    /// Read by the Sui metrics sampler. Every read adds to both, so each is
    /// split per thread: readers share no counter line.
    pub read_calls: ShardedCounter,
    pub read_keys: ShardedCounter,
    /// Rows returned by remote iterators; read by the Sui metrics sampler.
    pub scan_records: Arc<AtomicU64>,
}
// One adapter is allocated per database, not per read. Keeping remote state
// inline avoids another allocation and pointer indirection on remote operations.
#[allow(clippy::large_enum_variant)]
enum Backend {
    Native(Arc<NativeDb>),
    Remote(Remote),
}
struct Remote {
    /// First field, so it drops (cancels and joins its worker) before `db`.
    relocator: relocation::RemoteRelocator,
    /// Shared only with the relocation worker, which `relocator` joins.
    db: Arc<ConcurrentRemoteDatabase>,
    scalar_read: Stage,
    bulk_read: Stage,
    write_commit: Stage,
    profile: super::remote_db::ReadProfileMonitor,
    /// Entries skipped by held-checkpoint iterators after a bounded re-resolve
    /// (see `iter`), reported as `iterator_latched_skips`: a rise means a latch
    /// may have failed to keep a row. Tombstones are not counted.
    latched_skips: Arc<AtomicU64>,
    /// Cumulative iterator read-ahead timing and batch counters.
    iterator_metrics: Arc<iter::IteratorScanMetrics>,
}
impl Remote {
    /// Join the relocation worker, then take the database out of its `Arc`.
    fn into_database(self) -> Result<ConcurrentRemoteDatabase> {
        drop(self.relocator);
        Arc::try_unwrap(self.db)
            .map_err(|_| error("remote database still shared after the relocation worker joined"))
    }
}

/// Engine `Db` operation metrics of the remote backend, resolved once per
/// keyspace at open: a Sui call never looks up a label pair or allocates.
///
/// The adapter records at the Sui API boundary, where native `Db` records for
/// its backend, so each call is observed exactly once and internal work
/// (relocation, snapshots, retries, audits) is not counted. The label values
/// are native's: `get` per key of a `multi_get`, `exists` per key of a
/// `multi_exists`, `insert` and `remove` per keyspace, and `write_batch` with
/// the native untagged `ks=""`. A committed write also counts, as native does,
/// its WAL record bytes per keyspace and kind, and a batch its puts and
/// deletes.
struct EngineOpMetrics {
    get: Vec<MetricHistogram>,
    exists: Vec<MetricHistogram>,
    insert: Vec<MetricHistogram>,
    remove: Vec<MetricHistogram>,
    record_bytes: Vec<MetricIntCounter>,
    tombstone_bytes: Vec<MetricIntCounter>,
    batch_puts: MetricIntCounter,
    batch_deletes: MetricIntCounter,
    write_batch: MetricHistogram,
    write_batch_times: MetricIntCounter,
}

/// The WAL bytes of the native record frame of `mutation`.
fn record_frame_bytes(mutation: &Mutation) -> u64 {
    (super::frame::RECORD_HEADER_LEN + mutation.native_len()) as u64
}

/// What native counts for one batch, taken before the batch moves into its
/// commit and recorded only when the commit succeeds.
#[derive(Default)]
struct BatchTally {
    puts: u64,
    deletes: u64,
    /// Record and tombstone bytes of each keyspace the batch names.
    bytes: SmallVec<[(KeySpace, u64, u64); 8]>,
}

impl BatchTally {
    fn of(mutations: &[Mutation]) -> Self {
        let mut tally = Self::default();
        for mutation in mutations {
            let (keyspace, put) = match mutation {
                Mutation::Put { keyspace, .. } => (*keyspace, true),
                Mutation::Delete { keyspace, .. } => (*keyspace, false),
                Mutation::DropCells { .. } => continue,
            };
            let at = tally
                .bytes
                .iter()
                .position(|(known, ..)| *known == keyspace)
                .unwrap_or_else(|| {
                    tally.bytes.push((keyspace, 0, 0));
                    tally.bytes.len() - 1
                });
            let bytes = record_frame_bytes(mutation);
            if put {
                tally.puts += 1;
                tally.bytes[at].1 += bytes;
            } else {
                tally.deletes += 1;
                tally.bytes[at].2 += bytes;
            }
        }
        tally
    }
}

impl EngineOpMetrics {
    fn new(metrics: &Metrics, shape: &KeyShape) -> Self {
        let ops = |op: DbOpKind| -> Vec<MetricHistogram> {
            shape
                .iter_ks()
                .map(|ks| {
                    metrics
                        .db_op_mcs
                        .with_label_values(&[op.as_ref(), ks.name()])
                })
                .collect()
        };
        let wal_bytes = |kind: WalEntryKind| -> Vec<MetricIntCounter> {
            shape
                .iter_ks()
                .map(|ks| {
                    metrics
                        .wal_written_bytes_type
                        .with_label_values(&[kind.as_ref(), ks.name()])
                })
                .collect()
        };
        Self {
            get: ops(DbOpKind::Get),
            exists: ops(DbOpKind::Exists),
            insert: ops(DbOpKind::Insert),
            remove: ops(DbOpKind::Remove),
            record_bytes: wal_bytes(WalEntryKind::Record),
            tombstone_bytes: wal_bytes(WalEntryKind::Tombstone),
            batch_puts: metrics
                .write_batch_operations
                .with_label_values(&["", "put"]),
            batch_deletes: metrics
                .write_batch_operations
                .with_label_values(&["", "delete"]),
            // Native's batch op carries the batch tag in the `ks` label; the
            // Sui adapter has no tags, so it uses native's default empty tag.
            write_batch: metrics.db_op_mcs.with_label_values(&["write_batch", ""]),
            write_batch_times: metrics.write_batch_times.with_label_values(&["", "write"]),
        }
    }

    /// The scalar read timer borrows the pre-resolved per-keyspace handle:
    /// the label lookup happened at open, and a per-call clone of it is a
    /// needless pair of `Arc` bumps on a path that records every call.
    fn get_timer(&self, ks: KeySpace) -> impl Drop + '_ {
        self.get[ks.as_usize()].mcs_timer_ref()
    }

    fn exists_timer(&self, ks: KeySpace) -> impl Drop + '_ {
        self.exists[ks.as_usize()].mcs_timer_ref()
    }

    /// The timer of one `insert`, or of one `remove` when `delete` is set.
    fn single_timer(&self, ks: KeySpace, delete: bool) -> impl Drop + '_ {
        let ops = if delete { &self.remove } else { &self.insert };
        ops[ks.as_usize()].mcs_timer_ref()
    }

    /// The WAL bytes of one committed `insert` or `remove`.
    fn record_single(&self, ks: KeySpace, delete: bool, bytes: u64) {
        let counters = if delete {
            &self.tombstone_bytes
        } else {
            &self.record_bytes
        };
        counters[ks.as_usize()].inc_by(bytes);
    }

    /// The WAL bytes and operations of one committed batch.
    fn record_batch(&self, tally: &BatchTally) {
        for &(ks, records, tombstones) in &tally.bytes {
            self.record_bytes[ks.as_usize()].inc_by(records);
            self.tombstone_bytes[ks.as_usize()].inc_by(tombstones);
        }
        self.batch_puts.inc_by(tally.puts);
        self.batch_deletes.inc_by(tally.deletes);
    }

    fn write_batch_timer(&self) -> impl Drop + '_ {
        self.write_batch.mcs_timer_ref()
    }

    fn write_batch_times_timer(&self) -> impl Drop + '_ {
        self.write_batch_times.mcs_timer_ref()
    }

    /// One `get` observation per key, as native's per-key `Db::get` loop does.
    /// The batch is one owner round trip, so each key gets an equal share of
    /// the measured call instead of an individually measured span.
    fn observe_gets(&self, ks: KeySpace, keys: usize, elapsed_mcs: u128) {
        self.observe_per_key(&self.get[ks.as_usize()], keys, elapsed_mcs);
    }

    /// One `exists` observation per key, as native's per-key `Db::exists` loop.
    fn observe_exists(&self, ks: KeySpace, keys: usize, elapsed_mcs: u128) {
        self.observe_per_key(&self.exists[ks.as_usize()], keys, elapsed_mcs);
    }

    fn observe_per_key(&self, histogram: &MetricHistogram, keys: usize, elapsed_mcs: u128) {
        if keys == 0 {
            return;
        }
        let per_key_mcs = elapsed_mcs as f64 / keys as f64;
        for _ in 0..keys {
            histogram.observe(per_key_mcs);
        }
    }
}

/// The remote batch read of the Sui adapter: one trace, one batched owner
/// fetch. Shared by `multi_get` and `multi_exists`, so only the Sui entry
/// point records the engine op metric and the internal use is not counted
/// twice.
fn remote_multi_get<K: AsRef<[u8]>>(
    remote: &Remote,
    ks: KeySpace,
    keys: &[K],
    caller_id: Option<u64>,
) -> Vec<Result<Option<Bytes>>> {
    // An empty page has nothing to resolve and no owner to contact: answer it
    // before the trace, the stage timer and the output vector exist.
    if keys.is_empty() {
        return Vec::new();
    }
    let trace = caller_id.and_then(|id| remote.db.begin_read_trace(id, keys.len()));
    // One call for any key count: the table pages internally at the value
    // reader's bounded window, so no separate large-read path exists.
    let values = remote
        .bulk_read
        .run_sampled(remote.db.read_profile_timing(), || {
            if let Some(trace) = trace.as_ref() {
                remote.db.traced_get_many(ks, keys, Some(trace))
            } else {
                remote.db.get_many(ks, keys)
            }
        });
    let output: Vec<_> = match values {
        Ok(values) => values
            .into_iter()
            .map(|value| value.map_err(remote_error))
            .collect(),
        Err(e) => keys.iter().map(|_| Err(remote_error_copy(&e))).collect(),
    };
    if let Some(trace) = trace {
        trace.event("api_finished");
        trace.finish(output.iter().all(Result::is_ok));
    }
    output
}

/// Presence page of the Sui adapter without the value-cache refill of
/// `remote_multi_get`.
fn remote_contains_many<K: AsRef<[u8]>>(
    remote: &Remote,
    ks: KeySpace,
    keys: &[K],
) -> Vec<Result<bool>> {
    if keys.is_empty() {
        return Vec::new();
    }
    let values = remote
        .bulk_read
        .run_sampled(remote.db.read_profile_timing(), || {
            remote.db.contains_many(ks, keys)
        });
    match values {
        Ok(values) => values
            .into_iter()
            .map(|value| value.map_err(remote_error))
            .collect(),
        Err(e) => keys.iter().map(|_| Err(remote_error_copy(&e))).collect(),
    }
}
impl Db {
    /// Live payload counters and verified namespace evidence, not configuration
    /// intent. Returns `None` when this database does not use live NVMe-oF.
    pub fn live_nvmeof_stats(&self) -> Option<super::nvmeof::live_metrics::LiveNvmeStats> {
        match &self.backend {
            Backend::Remote(remote) => remote.db.live_nvmeof_stats(),
            Backend::Native(_) => None,
        }
    }

    /// The provisioned database identity of a remote backend; `None` for the
    /// native backend.
    pub fn remote_database_id(&self) -> Option<[u8; 16]> {
        match &self.backend {
            Backend::Remote(remote) => Some(remote.db.database_id()),
            Backend::Native(_) => None,
        }
    }

    /// Owner persistence counters summed over owners (WAL syncs, live-frontier
    /// requests and installs). `None` for the native backend.
    pub fn owner_storage_stats(&self) -> Result<Option<super::storage::PartitionStats>> {
        match &self.backend {
            Backend::Remote(remote) => remote.db.storage_stats().map(Some).map_err(remote_error),
            Backend::Native(_) => Ok(None),
        }
    }

    /// Boundary snapshot of the remote coordinator's durable-cut diagnostics.
    pub fn durable_cut_stats(&self) -> Option<super::remote_db::DurableCutStats> {
        match &self.backend {
            Backend::Remote(remote) => Some(remote.db.durable_cut_stats()),
            Backend::Native(_) => None,
        }
    }

    /// Upper mutation version of the remote published cut (the logical
    /// frontier); `None` before the first publication and for the native
    /// backend. Benchmark observation only.
    pub fn published_frontier(&self) -> Result<Option<super::types::MutationVersion>> {
        match &self.backend {
            Backend::Remote(remote) => remote.db.published_frontier().map_err(remote_error),
            Backend::Native(_) => Ok(None),
        }
    }

    /// Final benchmark/owner teardown. Unlike ordinary close this destroys the
    /// live target's exported namespaces and is not a reopen operation.
    pub fn shutdown_live_target_final(
        self: Arc<Self>,
    ) -> Result<super::remote_db::LiveFinalShutdownEvidence> {
        let database = Arc::try_unwrap(self)
            .map_err(|_| error("Sui database still has live owners during final shutdown"))?;
        match database.backend {
            Backend::Remote(remote) => remote
                .into_database()?
                .shutdown_live_target_final()
                .map_err(remote_error),
            Backend::Native(_) => Err(error("final live shutdown requires a live remote backend")),
        }
    }

    pub fn register_nvmeof_metrics(&self, registry: &prometheus::Registry) -> Result<()> {
        match &self.backend {
            Backend::Remote(remote) => remote
                .db
                .register_nvmeof_metrics(registry)
                .map_err(remote_error),
            Backend::Native(_) => Err(error("NVMe-oF requires a remote backend")),
        }
    }

    /// Native or coordinated remote drop, classified under the target's
    /// namespace lock (never from an unlocked marker check): a remote
    /// authority drops every owner and nested remote database first; an
    /// unmarked directory with remote descendants is refused (`AlreadyExists`)
    /// instead of being removed natively. Busy gives `AlreadyExists`.
    pub fn drop_db(path: &Path) -> std::io::Result<()> {
        super::remote_db::drop_db(path, NativeDb::drop_db)
    }
    pub fn open_native(
        path: &Path,
        shape: KeyShape,
        config: Arc<Config>,
        metrics: Arc<Metrics>,
    ) -> Result<Arc<Self>> {
        let db = NativeDb::open(path, shape, config, metrics)?;
        let shape = NativeDb::load_key_shape(path)?;
        let capture_id = kv_capture::open(path, &shape, None).map_err(DbError::from)?;
        Ok(Self::new(Backend::Native(db), shape, capture_id, None))
    }
    /// Opens a coordinated remote database with metrics built from the index
    /// configuration, as native `Db::open` is given them by its caller: the
    /// `metrics_enabled` row of the index section decides whether this open
    /// collects, and the handles go to a registry private to this database.
    ///
    /// Callers that own a registry (Sui registers one per database) use
    /// [`Self::open_remote_with_metrics`] instead, so every index, read and
    /// flusher counter lands in their registry.
    pub fn open_remote(
        path: &Path,
        shape: KeyShape,
        config: RemoteDatabaseConfig,
    ) -> Result<Arc<Self>> {
        let metrics =
            Metrics::new_in_enabled(&prometheus::Registry::new(), config.index.metrics_enabled);
        Self::open_remote_with_metrics(path, shape, config, metrics)
    }

    /// [`Self::open_remote`] with the caller's metrics, exactly as native
    /// `Db::open` takes them: the caller builds them from its registry, and the
    /// coordinator's index, read and flusher counters land there. The remote
    /// adapter gauges stay separate (`register_remote_metrics` /
    /// `register_nvmeof_metrics`).
    pub fn open_remote_with_metrics(
        path: &Path,
        shape: KeyShape,
        config: RemoteDatabaseConfig,
        metrics: Arc<Metrics>,
    ) -> Result<Arc<Self>> {
        Self::open_remote_inner(path, shape, config, |path, shape, config| {
            RemoteDatabase::open(path, shape, config, metrics)
        })
    }
    /// Ordinary-file live I/O fixture only; never a hardware qualification route.
    /// The fixture is selected before open replays the live WAL, so reopening a
    /// nonempty database never touches the real route.
    #[cfg(feature = "test-utils")]
    pub fn open_remote_with_local_live_fixture(
        path: &Path,
        shape: KeyShape,
        config: RemoteDatabaseConfig,
        buffered: bool,
    ) -> Result<Arc<Self>> {
        Self::open_remote_inner(path, shape, config, |path, shape, config| {
            RemoteDatabase::open_with_local_live_fixture(path, shape, config, buffered)
        })
    }
    /// [`Self::open_remote_with_local_live_fixture`] with caller-owned metrics.
    #[cfg(feature = "test-utils")]
    pub fn open_remote_with_local_live_fixture_metrics(
        path: &Path,
        shape: KeyShape,
        config: RemoteDatabaseConfig,
        buffered: bool,
        metrics: Arc<Metrics>,
    ) -> Result<Arc<Self>> {
        Self::open_remote_inner(path, shape, config, |path, shape, config| {
            RemoteDatabase::open_with_local_live_fixture_metrics(
                path, shape, config, buffered, metrics,
            )
        })
    }
    /// `open_remote` over the unbuffered ordinary-file live I/O fixture;
    /// never a hardware qualification route.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn open_remote_local_fixture(
        path: &Path,
        shape: KeyShape,
        config: RemoteDatabaseConfig,
    ) -> Result<Arc<Self>> {
        Self::open_remote_inner(path, shape, config, |path, shape, config| {
            RemoteDatabase::open_with_local_live_fixture(path, shape, config, false)
        })
    }
    fn open_remote_inner(
        path: &Path,
        shape: KeyShape,
        config: RemoteDatabaseConfig,
        open: impl FnOnce(
            &Path,
            &KeyShape,
            RemoteDatabaseConfig,
        ) -> std::result::Result<RemoteDatabase, super::storage::LocalDbError>,
    ) -> Result<Arc<Self>> {
        // Before capture: a refused open must not create capture files.
        if let Some(unavailable) = super::sys::route_unavailable() {
            return Err(error(unavailable));
        }
        let mut db = open(path, &shape, config).map_err(remote_error)?;
        let shape = db.key_shape().clone();
        let exposed = db.exposed_keyspaces().clone();
        let capture_id =
            kv_capture::open(path, &shape, Some(&db.database_id())).map_err(DbError::from)?;
        db.configure_sui_read_cache();
        let db = Arc::new(ConcurrentRemoteDatabase::new(db).map_err(remote_error)?);
        let profile = db.read_profile_monitor();
        let relocator =
            relocation::RemoteRelocator::start_worker(Arc::clone(&db)).map_err(DbError::from)?;
        // The retained-generation table is at or above 75 % of its bound: ask
        // relocation for a pass now instead of waiting for Sui's cadence, so old
        // generations retire (and the next open can trim them) long before the
        // hard bound refuses an open. Coalesces with a queued pass. `start` fails
        // only for a worker that already ended (a filter panic in an earlier
        // pass, impossible before the first pass of a fresh worker) or one that
        // is shutting down; the relocator is then unusable and every later
        // `start_relocation` would fail the same way, so failing the open is
        // exact, not a refused hint.
        if db.stream_pressure().is_soft() {
            relocator.start().map_err(|cause| {
                error(format!("priority relocation request at open: {cause:?}"))
            })?;
        }
        Ok(Self::new(
            Backend::Remote(Remote {
                relocator,
                db,
                scalar_read: Stage::default(),
                bulk_read: Stage::default(),
                write_commit: Stage::default(),
                profile,
                latched_skips: Arc::new(AtomicU64::new(0)),
                iterator_metrics: Arc::new(iter::IteratorScanMetrics::default()),
            }),
            shape,
            capture_id,
            Some(exposed),
        ))
    }
    fn new(
        backend: Backend,
        shape: KeyShape,
        capture_id: u64,
        exposed: Option<HashMap<String, KeySpace>>,
    ) -> Arc<Self> {
        let engine_ops = match &backend {
            Backend::Native(_) => None,
            Backend::Remote(remote) => Some(EngineOpMetrics::new(
                remote.db.hybrid_table().metrics(),
                &shape,
            )),
        };
        Arc::new(Self {
            backend,
            shape,
            exposed,
            capture_id,
            engine_ops,
            writes: RwLock::new(()),
            commits: ArmGate::default(),
            write_armed: AtomicU8::new(0),
            write_gate_wait: Stage::default(),
            durable_native: AtomicBool::new(false),
            native_write_profile: NativeWriteProfile::default(),
            operations: ShardedCounter::new(),
            read_calls: ShardedCounter::new(),
            read_keys: ShardedCounter::new(),
            scan_records: Arc::new(AtomicU64::new(0)),
        })
    }
    /// The native backend's exclusive gate. Charged to one lock class, so its
    /// wait is comparable with the shared commit acquisitions.
    fn write_gate(&self) -> crate::lock_metrics::RwWriteProbe<'_, ()> {
        self.write_gate_wait
            .measure(|| lock_metrics::rwlock_write(LockClass::SuiWriteGate, &self.writes))
    }
    /// A remote commit holds its shard through acknowledgement, so an arm or
    /// disarm never resets counters under it. Independent writers overlap.
    /// `None` while no sample is armed.
    fn commit_gate(&self) -> Option<crate::lock_metrics::RwReadProbe<'_, ()>> {
        self.write_armed().then(|| {
            self.write_gate_wait.measure(|| {
                lock_metrics::rwlock_read(LockClass::SuiWriteGate, self.commits.thread_shard())
            })
        })
    }
    /// Relaxed: a sample switch. It is set, under every shard of `commits`,
    /// before the engine arms and cleared after the engine disarms. The engine
    /// publishes its armed state with `Release`, so a commit that sees the
    /// engine armed (`Acquire`) also sees this and takes its shard. A commit
    /// that read it earlier runs without a shard: the write-profile arm drains
    /// its version, and the timeline does not sample it. Only a timeline disarm
    /// that misses its deadline clears it without the shards, and a commit then
    /// records or skips one sample.
    fn write_armed(&self) -> bool {
        self.write_armed.load(Ordering::Relaxed) != 0
    }
    fn set_write_armed(&self, sample: u8, armed: bool) {
        if armed {
            self.write_armed.fetch_or(sample, Ordering::Relaxed);
        } else {
            self.write_armed.fetch_and(!sample, Ordering::Relaxed);
        }
    }
    /// Run one commit, timing it only while a write sample is armed. The call
    /// count is `operations`, so only a failure touches a shared word here.
    fn run_commit<T>(&self, stage: &Stage, commit: impl FnOnce() -> Result<T>) -> Result<T> {
        if self.write_armed() {
            return stage.run(commit);
        }
        let result = commit();
        if result.is_err() {
            stage.errors.fetch_add(1, Ordering::Relaxed);
        }
        result
    }
    /// Select the first N native foreground durability barriers; zero adds no clocks.
    /// Configure before serving. Maintenance/audit persistence is not sampled.
    pub fn set_native_write_profile_limit(&self, limit: u64) {
        self.native_write_profile
            .limit
            .store(limit, Ordering::Relaxed);
        self.native_write_profile
            .remaining
            .store(limit, Ordering::Relaxed);
    }
    /// Arm a new bounded write sample after warm-up. Remote owners activate
    /// their append-connection profilers only after the barrier is acknowledged.
    pub fn arm_write_profile(&self, limit: usize) -> Result<()> {
        if limit > 65_536 {
            return Err(error("write profile limit exceeds 65536"));
        }
        match &self.backend {
            Backend::Native(_) => {
                let _gate = self.write_gate();
                let profile = &self.native_write_profile;
                profile.limit.store(limit as u64, Ordering::Relaxed);
                profile.remaining.store(limit as u64, Ordering::Relaxed);
                profile.barrier.reset();
                for counter in [
                    &profile.file_calls,
                    &profile.file_successes,
                    &profile.file_ns,
                    &profile.namespace_calls,
                    &profile.namespace_successes,
                    &profile.namespace_ns,
                ] {
                    counter.store(0, Ordering::Relaxed);
                }
            }
            Backend::Remote(remote) => {
                self.switch_sample(WRITE_PROFILE_ARMED, limit != 0, || {
                    remote.db.arm_write_profile(limit)
                })?;
            }
        }
        Ok(())
    }
    /// Arms or disarms one remote write sample while no commit holds a shard.
    /// A failed switch keeps the state the sample had.
    fn switch_sample(
        &self,
        sample: u8,
        armed: bool,
        engine: impl FnOnce() -> std::result::Result<(), super::storage::LocalDbError>,
    ) -> Result<()> {
        let _gate = self.commits.arm();
        let was_armed = self.write_armed.load(Ordering::Relaxed) & sample != 0;
        if armed {
            self.set_write_armed(sample, true);
        }
        let switched = engine();
        self.set_write_armed(sample, if switched.is_ok() { armed } else { was_armed });
        switched.map_err(remote_error)
    }
    /// Arm request-linked coordinator diagnostics at a quiescent benchmark boundary.
    pub fn arm_write_timeline(&self, limit: usize, sample_every: usize) -> Result<()> {
        let Backend::Remote(remote) = &self.backend else {
            return Err(error("write timeline requires a remote backend"));
        };
        self.switch_sample(WRITE_TIMELINE_ARMED, limit != 0, || {
            remote.db.arm_write_timeline(limit, sample_every)
        })
    }

    /// Export after foreground measurement; incomplete records remain explicit.
    pub fn finish_write_timeline(&self) -> Result<WriteTimelineExport> {
        let Backend::Remote(remote) = &self.backend else {
            return Err(error("write timeline requires a remote backend"));
        };
        let _gate = self.commits.arm();
        let export = remote.db.finish_write_timeline();
        self.set_write_armed(WRITE_TIMELINE_ARMED, false);
        export.map_err(remote_error)
    }
    /// Finish diagnostics before an absolute monotonic deadline.
    pub fn finish_write_timeline_until(&self, deadline: Instant) -> Result<WriteTimelineExport> {
        let Backend::Remote(remote) = &self.backend else {
            return Err(error("write timeline requires a remote backend"));
        };
        let Some(_gate) = self.commits.arm_until(deadline) else {
            remote.db.write_timeline.abort();
            self.set_write_armed(WRITE_TIMELINE_ARMED, false);
            return Err(error(
                "write timeline gate deadline expired; owner disarm may be incomplete",
            ));
        };
        let export = remote.db.finish_write_timeline_until(deadline);
        self.set_write_armed(WRITE_TIMELINE_ARMED, false);
        export.map_err(remote_error)
    }

    /// Set before serving; zero disables extra actor/protocol diagnostic clocks.
    pub fn set_read_profile_limit(&self, limit: u64) {
        if let Backend::Remote(remote) = &self.backend {
            remote.db.set_read_profile_limit(limit);
        }
    }
    /// Snapshot best-effort caller-local traces; aggregate samples remain independent.
    pub fn read_trace_snapshot(&self) -> Option<super::remote_db::ReadTraceSnapshot> {
        match &self.backend {
            Backend::Remote(remote) => Some(remote.db.read_trace_snapshot()),
            Backend::Native(_) => None,
        }
    }
    /// Provider setup evidence from owner-monitor connections, not all lanes.
    #[cfg(feature = "experimental-fabric")]
    pub fn fabric_provider_evidence(
        &self,
    ) -> Option<Vec<super::remote_db::FabricProviderEvidence>> {
        match &self.backend {
            Backend::Remote(remote) => Some(remote.db.fabric_provider_evidence()),
            Backend::Native(_) => None,
        }
    }

    /// Snapshot sampled owner spans by configured partition without network I/O.
    /// Native backends have no remote owner partitions.
    pub fn visit_read_profile_partitions(&self, mut set: impl FnMut(u32, &'static str, u64)) {
        if let Backend::Remote(remote) = &self.backend {
            remote.profile.visit_partitions(&mut set);
        }
    }
    /// Drain admitted remote writes and finalize finite per-connection profile
    /// samples before a local metrics snapshot is collected.
    pub fn finish_write_profile(&self) -> Result<()> {
        match &self.backend {
            // Waits for a durable native commit still recording its sample.
            Backend::Native(_) => {
                let _gate = self.write_gate();
            }
            Backend::Remote(remote) => {
                let _gate = self.commits.arm();
                let finished = remote.db.finish_write_profile();
                self.set_write_armed(WRITE_PROFILE_ARMED, false);
                finished.map_err(remote_error)?;
            }
        }
        Ok(())
    }
    /// Refresh the cold memory-gauge snapshot when its configured interval
    /// elapsed. A cold reporter thread calls this; there is no data-path work.
    pub fn refresh_memory_stats_if_due(&self) -> bool {
        match &self.backend {
            Backend::Native(db) => db.refresh_memory_stats_if_due(),
            Backend::Remote(remote) => remote.db.report_memory_stats_if_due().is_some(),
        }
    }

    /// Publish the cold index-memory snapshot and the process allocator state
    /// into the caller's timing-metric visitor. The Sui metrics sampler is the
    /// single periodic reporter: the O(cells) walk and the `mallinfo2` sample
    /// run at most once per `memory_gauge_interval_secs` (0 disables both),
    /// and scrapes between walks emit the cached snapshot so gauge names and
    /// values stay stable.
    fn visit_memory_metrics(&self, set: &mut impl FnMut(&'static str, u64)) {
        let snapshot = match &self.backend {
            Backend::Native(db) => db.report_memory_stats_if_due(),
            Backend::Remote(remote) => remote.db.report_memory_stats_if_due(),
        };
        let Some(snapshot) = snapshot else {
            return;
        };
        snapshot.stats.visit(set);
        if let Some(allocator) = snapshot.allocator {
            allocator.visit(set);
        }
    }

    /// Local counter snapshots only. Scalar/commit totals include their nested
    /// engine stages; they are not additive CPU or wall-clock fractions.
    pub fn visit_timing_metrics(&self, mut set: impl FnMut(&'static str, u64)) {
        self.visit_memory_metrics(&mut set);
        visit_stages!(set, self, write_gate_wait);
        let profile = &self.native_write_profile;
        set(
            "native_profile_limit",
            profile.limit.load(Ordering::Relaxed),
        );
        set(
            "native_profile_available",
            u64::from(matches!(&self.backend, Backend::Native(_))),
        );
        set(
            "native_profile_barrier_calls",
            profile.barrier.calls.load(Ordering::Relaxed),
        );
        set(
            "native_profile_barrier_errors",
            profile.barrier.errors.load(Ordering::Relaxed),
        );
        set(
            "native_profile_barrier_ns",
            profile.barrier.ns.load(Ordering::Relaxed),
        );
        set(
            "native_profile_file_calls",
            profile.file_calls.load(Ordering::Relaxed),
        );
        set(
            "native_profile_file_successes",
            profile.file_successes.load(Ordering::Relaxed),
        );
        set(
            "native_profile_file_ns",
            profile.file_ns.load(Ordering::Relaxed),
        );
        set(
            "native_profile_namespace_calls",
            profile.namespace_calls.load(Ordering::Relaxed),
        );
        set(
            "native_profile_namespace_successes",
            profile.namespace_successes.load(Ordering::Relaxed),
        );
        set(
            "native_profile_namespace_ns",
            profile.namespace_ns.load(Ordering::Relaxed),
        );
        set(
            "remote_timing_available",
            u64::from(self.native().is_none()),
        );
        set("read_profile_enabled", 0);
        set("read_profile_server_available", 0);
        set("read_profile_transport_progress_available", 0);
        set("read_profile_transport_cq_available", 0);
        set("scalar_read_ns_available", 0);
        set("bulk_read_ns_available", 0);
        set("read_index_ns_available", 0);
        if let Backend::Remote(remote) = &self.backend {
            let read_timing_available = u64::from(remote.db.read_profile_enabled());
            set("scalar_read_ns_available", read_timing_available);
            set("bulk_read_ns_available", read_timing_available);
            set("read_index_ns_available", read_timing_available);
            visit_stages!(set, remote, scalar_read, bulk_read);
            set(
                "write_commit_ns",
                remote.write_commit.ns.load(Ordering::Relaxed),
            );
            set(
                "write_commit_calls",
                self.operations.load(Ordering::Relaxed),
            );
            // The population of `write_commit_ns`.
            set(
                "write_commit_timed_calls",
                remote.write_commit.calls.load(Ordering::Relaxed),
            );
            set(
                "write_commit_errors",
                remote.write_commit.errors.load(Ordering::Relaxed),
            );
            remote.profile.visit(&mut set);
            set(
                "iterator_latched_skips",
                remote.latched_skips.load(Ordering::Relaxed),
            );
            remote.iterator_metrics.visit(&mut set);
            set(
                "snapshot_latch_deferrals",
                remote.db.snapshot_latch_deferrals(),
            );
            // Pressure of the retained-generation table (owner streams against
            // the control-region bound): 1 from 75 % of the bound, where the
            // open already asked relocation to retire old generations.
            let pressure = remote.db.stream_pressure();
            set("retained_streams", pressure.streams as u64);
            set("retained_stream_pressure", u64::from(pressure.is_soft()));
            set("relocation_files_left", remote.db.relocation_files_left());
            remote.db.visit_retirement_gauges(&mut set);
            set(
                "retirement_busy_replies",
                remote.db.retirement_busy_replies(),
            );
            set("older_rows_without_end", remote.db.older_rows_without_end());
            // The value reader's cache and integrity counters: a CRC or key-binding
            // failure of a fetched member is a decode failure, counted here.
            let reader = remote.db.value_reader();
            set("value_cache_hits", reader.cache_hits());
            set("value_cache_misses", reader.cache_misses());
            set("value_decode_failures", reader.decode_failure_count());
            remote.db.visit_write_metrics(|snapshot| {
                coordinator_evidence::visit_coordinator_io(&mut set);
                let authority = snapshot.authority;
                set("write_authority_prepare_ns", authority.authority_prepare_ns);
                set("write_authority_admit_ns", authority.authority_admit_ns);
                set("write_authority_windows", authority.authority_windows);
                set("write_authority_batches", authority.authority_batches);
                set("write_storage_wait_ns", authority.storage_wait_ns);
                set("write_publication_ns", authority.publication_ns);
                set("write_dispatch_ns", authority.dispatch_ns);
                set(
                    "write_preparation_admission_ns",
                    authority.preparation_admission_ns,
                );
                set("write_checkpoint_ns", authority.checkpoint_ns);
                set("write_checkpoint_count", authority.checkpoint_count);
                set(
                    "write_background_checkpoint_suffix_batches",
                    authority.background_checkpoint_suffix_batches,
                );
                set(
                    "write_background_checkpoint_ns",
                    authority.background_checkpoint_ns,
                );
                set(
                    "write_durable_receipt_publication_blocked_batches",
                    authority.durable_receipt_publication_blocked_batches,
                );
                set(
                    "write_durable_receipt_publication_waiting_batches",
                    authority.durable_receipt_publication_waiting_batches,
                );
                set(
                    "write_durable_receipt_publication_waiting_peak",
                    authority.durable_receipt_publication_waiting_peak,
                );
                set(
                    "write_durable_receipt_publication_blocked_ns",
                    authority.durable_receipt_publication_blocked_ns,
                );
                set(
                    "write_out_of_prefix_published_batches",
                    authority.out_of_prefix_published_batches,
                );
                let pipeline = snapshot.pipeline;
                set("write_append_requests", pipeline.append_requests);
                set("write_concurrent_admitted", pipeline.concurrent_admitted);
                set(
                    "write_concurrent_pending_peak",
                    pipeline.concurrent_pending_peak as u64,
                );
                set(
                    "write_concurrent_queued_peak",
                    pipeline.concurrent_queued_peak as u64,
                );
                set(
                    "write_concurrent_queue_bytes_peak",
                    pipeline.concurrent_queue_bytes_peak as u64,
                );
                let cache = snapshot.read_cache;
                set("cache_inserts", cache.inserts);
                set("cache_bypass_admission", cache.bypass_admission);
                set("cache_rejected_oversize", cache.rejected_oversize);
                set("cache_bypass_disabled", cache.bypass_disabled);
                set("cache_bypass_eviction_limit", cache.bypass_eviction_limit);
                set("cache_admitted_bytes", cache.admitted_bytes);
                set("cache_entries", cache.entries as u64);
                let write_profile = snapshot.write_profile;
                set(
                    "write_profile_limit",
                    write_profile.limit_per_connection as u64,
                );
                set(
                    "write_profile_expected_connections",
                    write_profile.expected_connections as u64,
                );
                set(
                    "write_profile_captured_connections",
                    write_profile.captured_connections as u64,
                );
                set(
                    "write_profile_activation_errors",
                    write_profile.profile_activation_errors,
                );
                set(
                    "write_profile_capture_errors",
                    write_profile.profile_capture_errors,
                );
                set(
                    "write_profile_sampled_requests",
                    write_profile.sampled_requests,
                );
                set(
                    "write_profile_available",
                    u64::from(
                        write_profile.limit_per_connection != 0
                            && write_profile.expected_connections != 0
                            && write_profile.captured_connections
                                == write_profile.expected_connections
                            && write_profile.profile_activation_errors == 0
                            && write_profile.profile_capture_errors == 0,
                    ),
                );
                if write_profile.limit_per_connection != 0 {
                    visit_write_connection_profile(&mut set, write_profile.profile);
                }
            });
        }
    }
    pub fn try_visit_timing_metrics(&self, mut set: impl FnMut(&'static str, u64)) -> Option<()> {
        self.visit_memory_metrics(&mut set);
        visit_stages!(set, self, write_gate_wait);
        let profile = &self.native_write_profile;
        set(
            "native_profile_limit",
            profile.limit.load(Ordering::Relaxed),
        );
        set(
            "native_profile_available",
            u64::from(matches!(&self.backend, Backend::Native(_))),
        );
        set(
            "native_profile_barrier_calls",
            profile.barrier.calls.load(Ordering::Relaxed),
        );
        set(
            "native_profile_barrier_errors",
            profile.barrier.errors.load(Ordering::Relaxed),
        );
        set(
            "native_profile_barrier_ns",
            profile.barrier.ns.load(Ordering::Relaxed),
        );
        set(
            "native_profile_file_calls",
            profile.file_calls.load(Ordering::Relaxed),
        );
        set(
            "native_profile_file_successes",
            profile.file_successes.load(Ordering::Relaxed),
        );
        set(
            "native_profile_file_ns",
            profile.file_ns.load(Ordering::Relaxed),
        );
        set(
            "native_profile_namespace_calls",
            profile.namespace_calls.load(Ordering::Relaxed),
        );
        set(
            "native_profile_namespace_successes",
            profile.namespace_successes.load(Ordering::Relaxed),
        );
        set(
            "native_profile_namespace_ns",
            profile.namespace_ns.load(Ordering::Relaxed),
        );
        set(
            "remote_timing_available",
            u64::from(self.native().is_none()),
        );
        set("read_profile_enabled", 0);
        set("read_profile_server_available", 0);
        set("read_profile_transport_progress_available", 0);
        set("read_profile_transport_cq_available", 0);
        set("scalar_read_ns_available", 0);
        set("bulk_read_ns_available", 0);
        set("read_index_ns_available", 0);
        if let Backend::Remote(remote) = &self.backend {
            let read_timing_available = u64::from(remote.db.read_profile_enabled());
            set("scalar_read_ns_available", read_timing_available);
            set("bulk_read_ns_available", read_timing_available);
            set("read_index_ns_available", read_timing_available);
            visit_stages!(set, remote, scalar_read, bulk_read);
            set(
                "write_commit_ns",
                remote.write_commit.ns.load(Ordering::Relaxed),
            );
            set(
                "write_commit_calls",
                self.operations.load(Ordering::Relaxed),
            );
            // The population of `write_commit_ns`.
            set(
                "write_commit_timed_calls",
                remote.write_commit.calls.load(Ordering::Relaxed),
            );
            set(
                "write_commit_errors",
                remote.write_commit.errors.load(Ordering::Relaxed),
            );
            remote.profile.visit(&mut set);
            set(
                "iterator_latched_skips",
                remote.latched_skips.load(Ordering::Relaxed),
            );
            remote.iterator_metrics.visit(&mut set);
            set(
                "snapshot_latch_deferrals",
                remote.db.snapshot_latch_deferrals(),
            );
            // Pressure of the retained-generation table (owner streams against
            // the control-region bound): 1 from 75 % of the bound, where the
            // open already asked relocation to retire old generations.
            let pressure = remote.db.stream_pressure();
            set("retained_streams", pressure.streams as u64);
            set("retained_stream_pressure", u64::from(pressure.is_soft()));
            set("relocation_files_left", remote.db.relocation_files_left());
            remote.db.visit_retirement_gauges(&mut set);
            set(
                "retirement_busy_replies",
                remote.db.retirement_busy_replies(),
            );
            set("older_rows_without_end", remote.db.older_rows_without_end());
            // The value reader's cache and integrity counters: a CRC or key-binding
            // failure of a fetched member is a decode failure, counted here.
            let reader = remote.db.value_reader();
            set("value_cache_hits", reader.cache_hits());
            set("value_cache_misses", reader.cache_misses());
            set("value_decode_failures", reader.decode_failure_count());
            remote.db.try_visit_write_metrics(|snapshot| {
                coordinator_evidence::visit_coordinator_io(&mut set);
                let authority = snapshot.authority;
                set("write_authority_prepare_ns", authority.authority_prepare_ns);
                set("write_authority_admit_ns", authority.authority_admit_ns);
                set("write_authority_windows", authority.authority_windows);
                set("write_authority_batches", authority.authority_batches);
                set("write_storage_wait_ns", authority.storage_wait_ns);
                set("write_publication_ns", authority.publication_ns);
                set("write_dispatch_ns", authority.dispatch_ns);
                set(
                    "write_preparation_admission_ns",
                    authority.preparation_admission_ns,
                );
                set("write_checkpoint_ns", authority.checkpoint_ns);
                set("write_checkpoint_count", authority.checkpoint_count);
                set(
                    "write_background_checkpoint_suffix_batches",
                    authority.background_checkpoint_suffix_batches,
                );
                set(
                    "write_background_checkpoint_ns",
                    authority.background_checkpoint_ns,
                );
                set(
                    "write_durable_receipt_publication_blocked_batches",
                    authority.durable_receipt_publication_blocked_batches,
                );
                set(
                    "write_durable_receipt_publication_waiting_batches",
                    authority.durable_receipt_publication_waiting_batches,
                );
                set(
                    "write_durable_receipt_publication_waiting_peak",
                    authority.durable_receipt_publication_waiting_peak,
                );
                set(
                    "write_durable_receipt_publication_blocked_ns",
                    authority.durable_receipt_publication_blocked_ns,
                );
                set(
                    "write_out_of_prefix_published_batches",
                    authority.out_of_prefix_published_batches,
                );
                let pipeline = snapshot.pipeline;
                set("write_append_requests", pipeline.append_requests);
                set("write_concurrent_admitted", pipeline.concurrent_admitted);
                set(
                    "write_concurrent_pending_peak",
                    pipeline.concurrent_pending_peak as u64,
                );
                set(
                    "write_concurrent_queued_peak",
                    pipeline.concurrent_queued_peak as u64,
                );
                set(
                    "write_concurrent_queue_bytes_peak",
                    pipeline.concurrent_queue_bytes_peak as u64,
                );
                let cache = snapshot.read_cache;
                set("cache_inserts", cache.inserts);
                set("cache_bypass_admission", cache.bypass_admission);
                set("cache_rejected_oversize", cache.rejected_oversize);
                set("cache_bypass_disabled", cache.bypass_disabled);
                set("cache_bypass_eviction_limit", cache.bypass_eviction_limit);
                set("cache_admitted_bytes", cache.admitted_bytes);
                set("cache_entries", cache.entries as u64);
                let write_profile = snapshot.write_profile;
                set(
                    "write_profile_limit",
                    write_profile.limit_per_connection as u64,
                );
                set(
                    "write_profile_expected_connections",
                    write_profile.expected_connections as u64,
                );
                set(
                    "write_profile_captured_connections",
                    write_profile.captured_connections as u64,
                );
                set(
                    "write_profile_activation_errors",
                    write_profile.profile_activation_errors,
                );
                set(
                    "write_profile_capture_errors",
                    write_profile.profile_capture_errors,
                );
                set(
                    "write_profile_sampled_requests",
                    write_profile.sampled_requests,
                );
                set(
                    "write_profile_available",
                    u64::from(
                        write_profile.limit_per_connection != 0
                            && write_profile.expected_connections != 0
                            && write_profile.captured_connections
                                == write_profile.expected_connections
                            && write_profile.profile_activation_errors == 0
                            && write_profile.profile_capture_errors == 0,
                    ),
                );
                if write_profile.limit_per_connection != 0 {
                    visit_write_connection_profile(&mut set, write_profile.profile);
                }
            })?;
        }
        Some(())
    }
    pub fn native(&self) -> Option<&Arc<NativeDb>> {
        match &self.backend {
            Backend::Native(db) => Some(db),
            _ => None,
        }
    }
    #[cfg(test)]
    pub(crate) fn remote_for_test(&self) -> &ConcurrentRemoteDatabase {
        match &self.backend {
            Backend::Remote(remote) => &remote.db,
            Backend::Native(_) => panic!("test requires the remote backend"),
        }
    }
    #[cfg(test)]
    pub(crate) fn shared_write_gate_for_test(&self) -> parking_lot::RwLockReadGuard<'_, ()> {
        self.commits.thread_shard().read()
    }
    /// The remote backend returns the reconciled shape; the native backend returns the persisted registry, which omits callback closures on a config-only reopen.
    pub fn shape(&self) -> &KeyShape {
        &self.shape
    }
    pub fn shape_yaml(&self) -> Result<String> {
        self.shape.to_yaml().map_err(error)
    }
    /// Make each write of the native backend wait for a value WAL sync. The
    /// distributed backend has only native durability.
    ///
    /// # Panics
    /// Panics when `enabled` is true on a distributed database: the startup
    /// setting `TH_SYNC_WRITES` asks for a durability that does not exist.
    pub fn set_native_durable(&self, enabled: bool) {
        assert!(
            !enabled || matches!(self.backend, Backend::Native(_)),
            "TH_SYNC_WRITES=true: the distributed backend has only native durability. Unset TH_SYNC_WRITES or set it to false. Synchronous durability is on feat/nvmeof-extras."
        );
        self.durable_native.store(enabled, Ordering::Relaxed);
    }
    /// # Panics
    /// Panics when `name` is not a live keyspace; see [`Self::try_ks`].
    #[allow(clippy::expect_used, reason = "callers name a declared keyspace")]
    pub fn ks(&self, name: &str) -> KeySpace {
        self.try_ks(name).expect("declared keyspace")
    }
    pub fn try_ks(&self, name: &str) -> Option<KeySpace> {
        match &self.backend {
            Backend::Native(db) => db.try_ks(name),
            Backend::Remote(_) => self
                .exposed
                .as_ref()
                .and_then(|keyspaces| keyspaces.get(name).copied()),
        }
    }
    pub fn validate_cached_read(&self) -> Result<()> {
        match &self.backend {
            Backend::Native(_) => Ok(()),
            Backend::Remote(remote) => remote.db.validate_cached_read().map_err(remote_error),
        }
    }
    pub fn get(&self, ks: KeySpace, key: &[u8]) -> Result<Option<Bytes>> {
        if let Some(call) = kv_capture::Call::begin(self.capture_id, ks, kv_capture::GET, 1) {
            let result = self.get(ks, key);
            kv_capture::read(&call, ks, key, &result, 0);
            call.finish(result.is_ok());
            return result;
        }
        self.read_calls.fetch_add(1, Ordering::Relaxed);
        self.read_keys.fetch_add(1, Ordering::Relaxed);
        match &self.backend {
            Backend::Native(db) => db.get(ks, key),
            Backend::Remote(remote) => {
                let _timer = self
                    .engine_ops
                    .as_ref()
                    .map(|metrics| metrics.get_timer(ks));
                self.remote_get(remote, ks, key)
            }
        }
    }
    pub fn traced_get(&self, ks: KeySpace, key: &[u8], caller_id: u64) -> Result<Option<Bytes>> {
        if let Some(call) = kv_capture::Call::begin(self.capture_id, ks, kv_capture::GET, 1) {
            let result = self.traced_get(ks, key, caller_id);
            kv_capture::read(&call, ks, key, &result, 0);
            call.finish(result.is_ok());
            return result;
        }
        self.read_calls.fetch_add(1, Ordering::Relaxed);
        self.read_keys.fetch_add(1, Ordering::Relaxed);
        match &self.backend {
            Backend::Native(db) => db.get(ks, key),
            Backend::Remote(remote) => {
                let _timer = self
                    .engine_ops
                    .as_ref()
                    .map(|metrics| metrics.get_timer(ks));
                remote
                    .scalar_read
                    .run_sampled(remote.db.read_profile_timing(), || {
                        remote
                            .db
                            .traced_get(ks, key, caller_id)
                            .map_err(remote_error)
                    })
            }
        }
    }
    /// The remote scalar read, without the engine op metric: `traced_get`
    /// records its op metric once.
    fn remote_get(&self, remote: &Remote, ks: KeySpace, key: &[u8]) -> Result<Option<Bytes>> {
        remote
            .scalar_read
            .run_sampled(remote.db.read_profile_timing(), || {
                remote.db.get(ks, key).map_err(remote_error)
            })
    }
    pub fn exists(&self, ks: KeySpace, key: &[u8]) -> Result<bool> {
        if let Some(call) = kv_capture::Call::begin(self.capture_id, ks, kv_capture::EXISTS, 1) {
            let result = self.exists(ks, key);
            kv_capture::exists(&call, ks, key, &result, 0);
            call.finish(result.is_ok());
            return result;
        }
        match &self.backend {
            Backend::Native(db) => {
                self.read_calls.fetch_add(1, Ordering::Relaxed);
                self.read_keys.fetch_add(1, Ordering::Relaxed);
                db.exists(ks, key)
            }
            Backend::Remote(remote) if !self.shape.ks(ks).need_check_index_key() => {
                let _timer = self
                    .engine_ops
                    .as_ref()
                    .map(|metrics| metrics.exists_timer(ks));
                self.read_calls.fetch_add(1, Ordering::Relaxed);
                self.read_keys.fetch_add(1, Ordering::Relaxed);
                remote.db.contains(ks, key).map_err(remote_error)
            }
            Backend::Remote(remote) => {
                let _timer = self
                    .engine_ops
                    .as_ref()
                    .map(|metrics| metrics.exists_timer(ks));
                self.read_calls.fetch_add(1, Ordering::Relaxed);
                self.read_keys.fetch_add(1, Ordering::Relaxed);
                remote
                    .scalar_read
                    .run_sampled(remote.db.read_profile_timing(), || {
                        remote.db.contains(ks, key).map_err(remote_error)
                    })
            }
        }
    }
    pub fn multi_get<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
    ) -> Vec<Result<Option<Bytes>>> {
        self.multi_get_inner(ks, keys, None)
    }

    pub fn traced_multi_get<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
        caller_id: u64,
    ) -> Vec<Result<Option<Bytes>>> {
        self.multi_get_inner(ks, keys, Some(caller_id))
    }

    fn multi_get_inner<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
        caller_id: Option<u64>,
    ) -> Vec<Result<Option<Bytes>>> {
        // Sui issues empty `multi_get` pages during catch-up. They are not a
        // read: skip the capture, the counters and the vector of results.
        if keys.is_empty() {
            return Vec::new();
        }
        if let Some(call) =
            kv_capture::Call::begin(self.capture_id, ks, kv_capture::MULTI_GET, keys.len())
        {
            let result = self.multi_get_inner(ks, keys, caller_id);
            for (position, (key, value)) in keys.iter().zip(&result).enumerate() {
                kv_capture::read(&call, ks, key.as_ref(), value, position);
            }
            call.finish(result.iter().all(Result::is_ok));
            return result;
        }
        self.read_calls.fetch_add(1, Ordering::Relaxed);
        self.read_keys
            .fetch_add(keys.len() as u64, Ordering::Relaxed);
        let remote = match &self.backend {
            Backend::Native(db) => {
                return keys.iter().map(|key| db.get(ks, key.as_ref())).collect();
            }
            Backend::Remote(remote) => remote,
        };
        let began = Instant::now();
        let output = remote_multi_get(remote, ks, keys, caller_id);
        if let Some(metrics) = &self.engine_ops {
            metrics.observe_gets(ks, keys.len(), began.elapsed().as_micros());
        }
        output
    }
    pub fn multi_exists(&self, ks: KeySpace, keys: &[Vec<u8>]) -> Vec<Result<bool>> {
        // As `multi_get`: an empty page is not a call and has no keys to
        // count, so it never enters the capture or the per-key counters.
        if keys.is_empty() {
            return Vec::new();
        }
        if let Some(call) =
            kv_capture::Call::begin(self.capture_id, ks, kv_capture::MULTI_EXISTS, keys.len())
        {
            let result = self.multi_exists(ks, keys);
            for (position, (key, value)) in keys.iter().zip(&result).enumerate() {
                kv_capture::exists(&call, ks, key, value, position);
            }
            call.finish(result.iter().all(Result::is_ok));
            return result;
        }
        if self.shape.ks(ks).need_check_index_key()
            && let Backend::Remote(remote) = &self.backend
        {
            self.read_calls.fetch_add(1, Ordering::Relaxed);
            self.read_keys
                .fetch_add(keys.len() as u64, Ordering::Relaxed);
            let began = Instant::now();
            let values = remote_contains_many(remote, ks, keys);
            if let Some(metrics) = &self.engine_ops {
                metrics.observe_exists(ks, keys.len(), began.elapsed().as_micros());
            }
            return values;
        }
        self.read_calls.fetch_add(1, Ordering::Relaxed);
        self.read_keys
            .fetch_add(keys.len() as u64, Ordering::Relaxed);
        match &self.backend {
            Backend::Native(db) => keys.iter().map(|key| db.exists(ks, key)).collect(),
            Backend::Remote(remote) => keys
                .iter()
                .map(|key| {
                    let _timer = self
                        .engine_ops
                        .as_ref()
                        .map(|metrics| metrics.exists_timer(ks));
                    remote.db.contains(ks, key).map_err(remote_error)
                })
                .collect(),
        }
    }
    pub fn insert(
        self: &Arc<Self>,
        ks: KeySpace,
        key: impl Into<Bytes>,
        value: impl Into<Bytes>,
    ) -> Result<()> {
        if let Some(call) = kv_capture::Call::begin(self.capture_id, ks, kv_capture::PUT, 1) {
            let key = key.into();
            let value = value.into();
            call.member(ks, &key, Some(&value), 1, 0);
            let result = self.insert(ks, key, value);
            call.finish(result.is_ok());
            return result;
        }
        if let Backend::Native(db) = &self.backend {
            let _guard = self
                .durable_native
                .load(Ordering::Relaxed)
                .then(|| self.write_gate());
            db.insert(ks, key, value)?;
            return self.native_barrier(true);
        }
        self.commit_one(ks, key.into(), Some(value.into()))
    }
    pub fn remove(self: &Arc<Self>, ks: KeySpace, key: impl Into<Bytes>) -> Result<()> {
        if let Some(call) = kv_capture::Call::begin(self.capture_id, ks, kv_capture::DELETE, 1) {
            let key = key.into();
            call.member(ks, &key, None, 1, 0);
            let result = self.remove(ks, key);
            call.finish(result.is_ok());
            return result;
        }
        if let Backend::Native(db) = &self.backend {
            let _guard = self
                .durable_native
                .load(Ordering::Relaxed)
                .then(|| self.write_gate());
            db.remove(ks, key)?;
            return self.native_barrier(true);
        }
        self.commit_one(ks, key.into(), None)
    }
    /// One remote put, or a delete without `value`: one record committed with
    /// the gate and capture records of a [`WriteBatch`], and no builder. The
    /// builder holds an `Arc<Db>`, so each write would change the count that
    /// all writers share. Its metrics are native's `insert` or `remove`.
    fn commit_one(&self, keyspace: KeySpace, key: Bytes, value: Option<Bytes>) -> Result<()> {
        let mut capture = kv_capture::Batch::begin(self.capture_id);
        if let Some(capture) = &mut capture {
            capture.member(keyspace, &key, value.as_deref());
        }
        let mutation = match value {
            Some(value) => Mutation::Put {
                keyspace,
                key,
                value,
            },
            None => Mutation::Delete { keyspace, key },
        };
        let delete = matches!(mutation, Mutation::Delete { .. });
        let bytes = record_frame_bytes(&mutation);
        let result = {
            let _gate = self.commit_gate();
            let _timer = self
                .engine_ops
                .as_ref()
                .map(|metrics| metrics.single_timer(keyspace, delete));
            self.commit_window(vec![mutation], None)
        };
        if result.is_ok()
            && let Some(metrics) = &self.engine_ops
        {
            metrics.record_single(keyspace, delete, bytes);
        }
        if let Some(capture) = capture {
            capture.finish(result.is_ok());
        }
        result
    }
    fn native_barrier(&self, foreground: bool) -> Result<()> {
        if self.durable_native.load(Ordering::Relaxed)
            && let Backend::Native(db) = &self.backend
        {
            if foreground && self.native_write_profile.select() {
                let mut profile = crate::db::ValueWalPersistenceProfile::default();
                let result = self
                    .native_write_profile
                    .barrier
                    .run(|| db.persist_value_wal_profiled_for_benchmark(&mut profile));
                self.native_write_profile.record(profile);
                result?;
            } else {
                db.persist_value_wal_for_benchmark()?;
            }
        }
        Ok(())
    }
    /// Commit one [`WriteBatch`] with native's batch metrics.
    fn commit_remote(
        &self,
        mutations: Vec<Mutation>,
        sample: Option<WriteTimelineSample>,
    ) -> Result<()> {
        if mutations.is_empty() {
            return self.validate_cached_read();
        }
        let _batch_timer = self
            .engine_ops
            .as_ref()
            .map(EngineOpMetrics::write_batch_timer);
        let _batch_times_timer = self
            .engine_ops
            .as_ref()
            .map(EngineOpMetrics::write_batch_times_timer);
        let tally = self
            .engine_ops
            .as_ref()
            .map(|metrics| (metrics, BatchTally::of(&mutations)));
        let result = self.commit_window(mutations, sample);
        if result.is_ok()
            && let Some((metrics, tally)) = tally
        {
            metrics.record_batch(&tally);
        }
        result
    }
    fn commit_window(
        &self,
        mutations: Vec<Mutation>,
        sample: Option<WriteTimelineSample>,
    ) -> Result<()> {
        let Backend::Remote(remote) = &self.backend else {
            return Err(error("not a remote database"));
        };
        self.operations.fetch_add(1, Ordering::Relaxed);
        self.run_commit(&remote.write_commit, || {
            remote
                .db
                .write_batch_traced(mutations, sample)
                .map(|_| ())
                .map_err(remote_error)
        })
    }
    pub fn write_batch(self: &Arc<Self>) -> WriteBatch {
        let native = self.native().map(|db| db.write_batch());
        WriteBatch {
            db: self.clone(),
            native,
            mutations: Vec::new(),
            payload_bytes: 0,
            capture: kv_capture::Batch::begin(self.capture_id),
        }
    }
    /// Advisory mapped-WAL eviction at a caller-enforced quiescent benchmark boundary.
    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    pub fn evict_mapped_wal_for_benchmark(
        &self,
    ) -> Result<Vec<(u32, crate::read_probe::ReadEvidence)>> {
        let _guard = self.commits.arm();
        match &self.backend {
            Backend::Remote(remote) => remote
                .db
                .evict_mapped_wal_for_benchmark()
                .map_err(remote_error),
            Backend::Native(_) => Err(error("mapped-WAL owner eviction requires a remote backend")),
        }
    }

    /// Native: persist the value WAL. Remote: the owners' durability barrier
    /// (`flush_durable`). Neither stores an index root: the hybrid index is
    /// persisted by its own byte-driven snapshot cadence or by
    /// `force_rebuild_control_region`, as native's `flush` leaves the control
    /// region alone.
    pub fn flush(&self) -> Result<()> {
        match &self.backend {
            Backend::Native(db) => {
                let _guard = self.write_gate();
                db.persist_value_wal_for_benchmark()
            }
            // Covers every version allocated before this call; commits that
            // start later keep running, as under native's flush.
            Backend::Remote(remote) => remote.db.flush_durable().map_err(remote_error),
        }
    }
    /// Native: rebuild the control region. Remote: the same forced snapshot
    /// over the coordinator's native index (every dirty cell flushed, one
    /// region stored). No write gate is taken.
    pub fn force_rebuild_control_region(&self) -> Result<()> {
        match &self.backend {
            Backend::Native(db) => db.force_rebuild_control_region().map(|_| ()),
            Backend::Remote(remote) => remote
                .db
                .force_rebuild_index()
                .map(|_| ())
                .map_err(remote_error),
        }
    }
    pub fn wait_for_background_threads_to_finish(self: Arc<Self>) -> Result<()> {
        let db = Arc::try_unwrap(self)
            .map_err(|_| error("Sui database still has live owners during shutdown"))?;
        match db.backend {
            Backend::Native(db) => {
                db.wait_for_background_threads_to_finish();
                Ok(())
            }
            Backend::Remote(remote) => remote.into_database()?.shutdown().map_err(remote_error),
        }
    }
    pub fn iterator(self: &Arc<Self>, ks: KeySpace) -> DbIterator {
        let iterator = match &self.backend {
            Backend::Native(db) => db.iterator(ks),
            Backend::Remote(remote) => iter::live_iterator(
                &remote.db,
                Arc::clone(&self.scan_records),
                Arc::clone(&remote.iterator_metrics),
                ks,
            ),
        };
        kv_capture::CapturedIterator::wrap(DbIterator::Index(iterator), self.capture_id, ks)
    }
    /// Test observation: the live iterator with an explicit read-ahead window.
    #[cfg(test)]
    pub(crate) fn iterator_with_prefetch(
        self: &Arc<Self>,
        ks: KeySpace,
        prefetch: usize,
    ) -> DbIterator {
        let iterator = match &self.backend {
            Backend::Native(db) => db.iterator(ks),
            Backend::Remote(remote) => iter::live_iterator_with_prefetch(
                &remote.db,
                Arc::clone(&self.scan_records),
                Arc::clone(&remote.iterator_metrics),
                ks,
                prefetch,
            ),
        };
        kv_capture::CapturedIterator::wrap(DbIterator::Index(iterator), self.capture_id, ks)
    }
    /// A held read view of everything acknowledged so far, as native
    /// `DbCheckpoint`. The remote backend drains the coordinator before it pins
    /// the published cut, as `RemoteDatabase::checkpoint` does: under `native`
    /// visibility an acknowledgement does not wait for the global floor, so
    /// only the drain puts every acknowledged write below the pinned cut.
    pub fn checkpoint(self: &Arc<Self>) -> Checkpoint {
        let checkpoint = match &self.backend {
            Backend::Native(db) => Checkpoint::Native(db.checkpoint()),
            Backend::Remote(remote) => Checkpoint::Remote(iter::RemoteCheckpoint::new(
                Arc::clone(&remote.db),
                Arc::clone(&self.scan_records),
                Arc::clone(&remote.latched_skips),
                Arc::clone(&remote.iterator_metrics),
            )),
        };
        if kv_capture::enabled() {
            Checkpoint::Captured(Box::new(checkpoint), self.capture_id)
        } else {
            checkpoint
        }
    }
    pub fn remote_counters(
        &self,
    ) -> Option<(
        super::remote_db::ReadCacheStats,
        super::storage::LocalDbStats,
        u64,
    )> {
        match &self.backend {
            Backend::Remote(remote) => {
                let db = &remote.db;
                Some((
                    db.read_cache_stats(),
                    db.stats(),
                    db.live_read_submission_count(),
                ))
            }
            _ => None,
        }
    }
    pub fn try_remote_counters(
        &self,
    ) -> Option<
        Option<(
            super::remote_db::ReadCacheStats,
            super::storage::LocalDbStats,
            u64,
        )>,
    > {
        match &self.backend {
            Backend::Remote(remote) => Some(Some((
                remote.db.try_read_cache_stats()?,
                remote.db.try_stats()?,
                remote.db.live_read_submission_count(),
            ))),
            Backend::Native(_) => Some(None),
        }
    }
    pub fn try_remote_keyspace_cache_counters(
        &self,
    ) -> Option<
        Option<
            [super::remote_db::PerKeyspaceReadCacheStats; super::remote_db::KEYSPACE_COUNTER_COUNT],
        >,
    > {
        match &self.backend {
            Backend::Remote(remote) => Some(Some(remote.db.try_per_keyspace_read_cache_stats()?)),
            Backend::Native(_) => Some(None),
        }
    }
    /// Start relocation and return at once, as native does. A remote pass
    /// runs on the database's relocation worker without any write gate;
    /// requests made while one is queued or running coalesce into one pass.
    pub fn start_relocation(self: &Arc<Self>) -> Result<()> {
        let remote = match &self.backend {
            Backend::Native(db) => return db.start_relocation().map_err(error),
            Backend::Remote(remote) => remote,
        };
        let relocator = &remote.relocator;
        relocator.start().map_err(|cause| match cause {
            relocation::StartError::ShuttingDown => {
                error("relocation rejected: the database is shutting down")
            }
            relocation::StartError::WorkerStopped => {
                error("relocation worker stopped: a relocation filter panicked")
            }
        })
    }

    /// One named observed pass, waited for until `deadline` (the deadline
    /// drops only the waiter). Both backends return the native report shape
    /// (streams, ordered callbacks, copied survivors), so a native and a
    /// leased pass compare field by field. A remote pass also returns its
    /// [`RelocationReceipt`], the persistence evidence native has no analogue
    /// for; it is `None` on native.
    #[cfg(feature = "test_methods")]
    pub fn start_relocation_for_test(
        &self,
        deadline: Instant,
    ) -> std::result::Result<
        (crate::RelocationObservation, Option<RelocationReceipt>),
        crate::RelocationTestError,
    > {
        use super::remote_db::{CallbackDecision, RelocationGate};
        use crate::RelocationTestError;
        let remote = match &self.backend {
            Backend::Native(db) => {
                return db
                    .start_relocation_for_test(deadline)
                    .map(|observation| (observation, None));
            }
            Backend::Remote(remote) => remote,
        };
        let relocator = &remote.relocator;
        let report = relocator
            .run_for_test(deadline)
            .map_err(|cause| match cause {
                relocation::TestError::Busy => RelocationTestError::Busy,
                relocation::TestError::DeadlineExceeded => RelocationTestError::DeadlineExceeded,
                relocation::TestError::WorkerStopped => RelocationTestError::WorkerStopped,
                relocation::TestError::Pass(cause) => RelocationTestError::Native(error(cause)),
            })?;
        let receipt = RelocationReceipt {
            deferred: report.deferred,
            files_left: report.files_left,
            scan_cut: report.scan_cut,
            stored_target: report.stored_target,
            stored_forced: report.stored_forced,
            promotion_cut: report.promotion_cut,
            copied_survivors: report.copied_survivors,
            rejected_survivors: report.rejected_survivors,
        };
        let observation = crate::RelocationObservation {
            gate: match report.gate {
                RelocationGate::NoWork => crate::RelocationGate::NoWork,
                RelocationGate::DidWork => crate::RelocationGate::DidWork,
            },
            streams: report
                .streams
                .iter()
                .map(|stream| crate::StreamObservation {
                    stream_id: crate::RelocationStreamId {
                        partition: stream.partition,
                        fencing_generation: stream.fencing_generation,
                    },
                    processed_upper: stream.processed_upper,
                    terminal_position: stream.terminal_position,
                    rounded_target: stream.rounded_target,
                })
                .collect(),
            callbacks: report
                .callbacks
                .into_iter()
                .map(|callback| crate::RelocationCallback {
                    keyspace: callback.keyspace,
                    key: callback.key,
                    value: callback.value,
                    wal_position: callback.wal_position,
                    decision: match callback.decision {
                        CallbackDecision::Keep => crate::Decision::Keep,
                        CallbackDecision::Remove => crate::Decision::Remove,
                        CallbackDecision::Stop => crate::Decision::StopRelocation,
                    },
                })
                .collect(),
            copied_survivors: report.copied_survivors,
            witness: crate::RelocationWorkerWitness::Completed,
        };
        Ok((observation, Some(receipt)))
    }
    pub fn drop_cells_in_range(
        self: &Arc<Self>,
        ks: KeySpace,
        from: &[u8],
        to: &[u8],
    ) -> Result<()> {
        if let Some(call) =
            kv_capture::Call::begin(self.capture_id, ks, kv_capture::RANGE_DELETE, 0)
        {
            call.bound(from, false);
            call.bound(to, true);
            let result = self.drop_cells_in_range(ks, from, to);
            call.finish(result.is_ok());
            return result;
        }
        if let Backend::Native(db) = &self.backend {
            let _guard = self
                .durable_native
                .load(Ordering::Relaxed)
                .then(|| self.write_gate());
            db.drop_cells_in_range(ks, from, to)?;
            return self.native_barrier(false);
        }
        // One singleton DropCells batch under the commit gate; see
        // `drop_cells::drop_remote_cells`.
        self.drop_remote_cells(ks, from, to)
    }
}

pub struct WriteBatch {
    db: Arc<Db>,
    native: Option<crate::batch::WriteBatch>,
    mutations: Vec<Mutation>,
    payload_bytes: usize,
    capture: Option<kv_capture::Batch>,
}
impl WriteBatch {
    pub fn write(&mut self, ks: KeySpace, key: impl Into<Bytes>, value: impl Into<Bytes>) {
        let key = key.into();
        let value = value.into();
        if let Some(capture) = &mut self.capture {
            capture.member(ks, &key, Some(&value));
        }
        self.payload_bytes = self
            .payload_bytes
            .saturating_add(key.len())
            .saturating_add(value.len());
        if let Some(batch) = &mut self.native {
            batch.write(ks, key, value);
        } else {
            self.mutations.push(Mutation::Put {
                keyspace: ks,
                key,
                value,
            });
        }
    }
    pub fn delete(&mut self, ks: KeySpace, key: impl Into<Bytes>) {
        let key = key.into();
        if let Some(capture) = &mut self.capture {
            capture.member(ks, &key, None);
        }
        self.payload_bytes = self.payload_bytes.saturating_add(key.len());
        if let Some(batch) = &mut self.native {
            batch.delete(ks, key);
        } else {
            self.mutations.push(Mutation::Delete { keyspace: ks, key });
        }
    }
    pub fn size_in_bytes(&self) -> usize {
        self.payload_bytes
    }
    pub fn commit(self) -> Result<()> {
        let call = kv_capture::Call::begin(self.db.capture_id, KeySpace(0), kv_capture::BATCH, 0);
        let result = if let Some(batch) = self.native {
            let _guard = self
                .db
                .durable_native
                .load(Ordering::Relaxed)
                .then(|| self.db.write_gate());
            batch.commit().and_then(|()| self.db.native_barrier(true))
        } else {
            let _guard = self.db.commit_gate();
            self.db.commit_remote(self.mutations, None)
        };
        if let Some(capture) = self.capture {
            capture.finish(result.is_ok());
        }
        if let Some(call) = call {
            call.finish(result.is_ok());
        }
        result
    }

    /// Commit with a caller-provided measurement identity, distinct from the operation ID.
    pub fn commit_traced(self, caller_sample_id: u64) -> Result<()> {
        let call = kv_capture::Call::begin(self.db.capture_id, KeySpace(0), kv_capture::BATCH, 0);
        let result = match &self.db.backend {
            Backend::Remote(remote) => {
                let sample = remote.db.write_timeline.begin(caller_sample_id);
                let _guard = self.db.commit_gate();
                if let Some(sample) = sample {
                    remote
                        .db
                        .write_timeline
                        .event(sample, WriteTimelineStage::GateAcquired);
                }
                let result = self.db.commit_remote(self.mutations, sample);
                if let Some(sample) = sample {
                    remote.db.write_timeline.complete(
                        sample,
                        result.as_ref().err().map(|error| format!("{error:?}")),
                    );
                }
                result
            }
            Backend::Native(_) => Err(error("write timeline requires a remote backend")),
        };
        if let Some(capture) = self.capture {
            capture.finish(result.is_ok());
        }
        if let Some(call) = call {
            call.finish(result.is_ok());
        }
        result
    }
}

pub enum Checkpoint {
    Native(Arc<crate::checkpoint::DbCheckpoint>),
    Remote(iter::RemoteCheckpoint),
    Captured(Box<Checkpoint>, u64),
}
impl Checkpoint {
    pub fn iterator(self, ks: KeySpace) -> DbIterator {
        match self {
            Self::Native(checkpoint) => DbIterator::Index(checkpoint.iterator(ks)),
            Self::Remote(checkpoint) => DbIterator::Index(checkpoint.iterator(ks)),
            Self::Captured(checkpoint, db) => {
                kv_capture::CapturedIterator::wrap(checkpoint.iterator(ks), db, ks)
            }
        }
    }
    /// Test observation: give a remote checkpoint iterator a scalar fallback
    /// fault.
    #[cfg(test)]
    pub(crate) fn with_scalar_fault(mut self, fault: ScalarTestFault) -> Self {
        if let Self::Remote(checkpoint) = &mut self {
            checkpoint.set_scalar_fault(fault);
        }
        self
    }
}
// One iterator lives per scan on the caller's stack; boxing the native variant
// would add an allocation to every iterator creation on the read path.
#[allow(
    clippy::large_enum_variant,
    reason = "boxing the native iterator costs an allocation per scan creation"
)]
pub enum DbIterator {
    /// The native iterator over either backend: a native database, or the
    /// coordinator index of a remote one (see `iter`).
    Index(crate::iterators::db_iterator::DbIterator),
    Captured(Box<kv_capture::CapturedIterator>),
}
impl DbIterator {
    pub fn set_lower_bound(&mut self, bound: impl Into<Bytes>) {
        match self {
            Self::Index(iter) => iter.set_lower_bound(bound),
            Self::Captured(iter) => {
                let bound = bound.into();
                iter.bound(&bound, false);
                iter.inner.set_lower_bound(bound);
            }
        }
    }
    pub fn set_upper_bound(&mut self, bound: impl Into<Bytes>) {
        match self {
            Self::Index(iter) => iter.set_upper_bound(bound),
            Self::Captured(iter) => {
                let bound = bound.into();
                iter.bound(&bound, true);
                iter.inner.set_upper_bound(bound);
            }
        }
    }
    pub fn reverse(&mut self) {
        match self {
            Self::Index(iter) => iter.reverse(),
            Self::Captured(iter) => {
                iter.reverse();
                iter.inner.reverse();
            }
        }
    }
}
impl Iterator for DbIterator {
    type Item = Result<(Bytes, Bytes)>;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Index(iter) => iter.next(),
            Self::Captured(iter) => iter.next(),
        }
    }
}

#[cfg(test)]
mod timing_tests;
