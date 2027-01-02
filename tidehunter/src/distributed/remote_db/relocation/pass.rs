//! The relocation pass: scan, filter decisions, then stripe after stripe.

use super::*;
use crate::distributed::remote_db::write_core::core::WriteCore;

/// The first `Stop` of a pass: the cursor, version and offset of its batch.
type Stop = (usize, BatchVersion, u64);

/// What the stripe loop did.
struct StripeRun {
    copied: u64,
    rejected: u64,
    /// Store of the last stripe.
    store: StripeStore,
}

enum StripeStore {
    Stored {
        cut: BatchVersion,
        forced: bool,
        promotion_cut: BatchVersion,
    },
    /// No usable store: the pass ends without moving that stripe's starts.
    Deferred { promotion_cut: BatchVersion },
}

/// A report that copied and stored nothing.
fn report(
    core: &WriteCore,
    gate: RelocationGate,
    streams: Vec<StreamReport>,
    callbacks: Vec<CallbackRecord>,
    scan_cut: BatchVersion,
) -> RelocationReport {
    RelocationReport {
        gate,
        streams,
        callbacks,
        copied_survivors: 0,
        rejected_survivors: 0,
        scan_cut,
        stored_target: None,
        stored_forced: false,
        promotion_cut: None,
        deferred: false,
        // Relaxed: a count of the latest retirement, of this pass or the
        // snapshot thread.
        files_left: core.retirement_left.load(Ordering::Relaxed),
    }
}

/// The streams that have something to reclaim, in stripe order, and the
/// terminal of each.
fn reclaimable_spans(
    reports: &[StreamReport],
    file: u64,
    serving: u64,
) -> (Vec<StripeSpan>, BTreeMap<(u32, u64), u64>) {
    let mut spans = Vec::new();
    let mut terminals = BTreeMap::new();
    for stream in reports {
        let (partition, generation) = (stream.partition, stream.fencing_generation);
        let reclaims = if generation < serving {
            // A sealed stream only needs progress past its oldest live byte;
            // its last file may be partial.
            stream.rounded_target > stream.lo
        } else {
            // Native: one whole completed file before its bytes move.
            stream.rounded_target >= stream.lo.saturating_add(file)
        };
        if reclaims {
            spans.push(StripeSpan {
                partition,
                generation,
                start: stream.lo,
                target: stream.rounded_target,
            });
            terminals.insert((partition, generation), stream.terminal_position);
        }
    }
    spans.sort_unstable_by_key(|span| (span.generation, span.partition));
    (spans, terminals)
}

impl ConcurrentRemoteDatabase {
    /// Run one relocation pass. `observe` records every callback with its key
    /// and value (test observation only; production keeps none). `cancel` is
    /// checked between merged batches and owner polls, before any copy.
    pub(crate) fn relocation_pass(
        &self,
        observe: bool,
        cancel: &AtomicBool,
    ) -> Result<RelocationReport, LocalDbError> {
        self.ensure_healthy()?;
        let core = self.write_core();
        let _running = RelocationRunning::new(&core.relocation_running)?;
        // Relaxed: it only limits the log.
        core.retirement_warned.store(false, Ordering::Relaxed);
        let (cut, streams, any_adopted_start, frozen_publish) =
            self.freeze_relocation_scan(cancel)?;
        let file = core.config.storage.wal_file_bytes;
        let Some(q) = cut else {
            let (streams, callbacks) = (Vec::new(), Vec::new());
            return Ok(report(
                core,
                RelocationGate::NoWork,
                streams,
                callbacks,
                BatchVersion::NONE,
            ));
        };
        let mut cursors: Vec<Cursor> = streams
            .into_iter()
            .map(|scan| Cursor {
                next: Some(scan.from),
                scan,
                buffer: VecDeque::new(),
                members: VecDeque::new(),
                start: None,
                upper: None,
                above_cut: false,
            })
            .collect();
        // Relocation pages and the pass's retirements share one session per
        // owner; neither uses the owner worker's control lane.
        let mut sessions = OwnerSessions::new(core.as_ref());
        let mut callbacks = Vec::new();
        let observed = observe.then_some(&mut callbacks);
        let stop = self.scan_filtered(&mut cursors, &mut sessions, q, observed, cancel)?;
        // Native reads its live WAL, so a record appended while its scan ran
        // lies at or above its `Q` and ends the scan there. This scan ends at
        // the ends frozen with `Q`, so a publisher that was caught up gave it
        // no such record: ask whether it published since. Those batches are at
        // or above `Q`, and every record below a scanned end stays below it.
        if stop.is_none()
            && !cursors.iter().any(|cursor| cursor.above_cut)
            && core.capture_publisher()?.published_next > frozen_publish
        {
            for cursor in &mut cursors {
                cursor.above_cut = true;
            }
        }
        let pct = core.config.index.relocation_max_reclaim_pct;
        let reports = stream_reports(&cursors, stop, file, pct, core.epoch)?;
        // Only these streams can drop or copy: a stream with no whole file
        // before its target reclaims nothing, and native's early return leaves
        // its entries alone (`relocation/mod.rs`, the
        // `target_position < wal_file_size + min_wal_position` return).
        let (spans, terminals) = reclaimable_spans(&reports, file, core.epoch);
        if spans.is_empty() {
            // Native runs its GC with the whole-file target on every run that
            // has one, including a target that did not advance; the hybrid
            // retries the retirement here under the already adopted watermark.
            // A finished retained stream has no target but may still own files
            // below its adopted start; retirement must run for it too. Nothing
            // is copied, dropped or stored.
            if reports.iter().any(|stream| stream.rounded_target > 0) || any_adopted_start {
                let _retirement = core.retirement.lock();
                core_retire_dead_wal_files(core, &mut sessions)?;
            }
            // Native reports the callbacks its filters produced even when the
            // pass reclaims nothing (`relocation/mod.rs`: they are pushed
            // before the early return that leaves the gate at `NoWork`).
            return Ok(report(core, RelocationGate::NoWork, reports, callbacks, q));
        }
        let run = self.reclaim_in_stripes(q, spans, terminals, &mut sessions, cancel)?;
        let mut done = report(core, RelocationGate::DidWork, reports, callbacks, q);
        done.copied_survivors = run.copied;
        done.rejected_survivors = run.rejected;
        match run.store {
            StripeStore::Stored {
                cut,
                forced,
                promotion_cut,
            } => {
                done.stored_target = Some(cut);
                done.stored_forced = forced;
                done.promotion_cut = Some(promotion_cut);
            }
            StripeStore::Deferred { promotion_cut } => {
                done.promotion_cut = Some(promotion_cut);
                done.deferred = true;
            }
        }
        Ok(done)
    }

    /// Merges the streams in logical order up to the first `Stop` and passes
    /// every put of a filtered keyspace to its filter. Without a filter no
    /// callback runs: each owner only tells where its stream reaches `q`, and
    /// names no batch below it.
    fn scan_filtered(
        &self,
        cursors: &mut [Cursor],
        sessions: &mut OwnerSessions<&WriteCore>,
        q: BatchVersion,
        mut callbacks: Option<&mut Vec<CallbackRecord>>,
        cancel: &AtomicBool,
    ) -> Result<Option<Stop>, LocalDbError> {
        let filtered = self
            .shape
            .iter_ks()
            .any(|ks| !ks.destroyed() && ks.relocation_filter().is_some());
        let probe = (!filtered).then_some(q);
        // One page per stream first: the per-owner budget needs the stream's
        // current oldest unretired offset, and a kept survivor must never fall
        // outside a budget the pass later reclaims against.
        for cursor in cursors.iter_mut() {
            let client = sessions.get(cursor.scan.node)?;
            self.fill_cursor(client, cursor, q, probe, cancel)?;
        }
        loop {
            // Relaxed: a cancellation hint; shutdown joins the worker.
            if cancel.load(Ordering::Relaxed) {
                return Err(cancelled());
            }
            for cursor in cursors.iter_mut() {
                let client = sessions.get(cursor.scan.node)?;
                self.fill_cursor(client, cursor, q, probe, cancel)?;
            }
            let head = cursors
                .iter_mut()
                .enumerate()
                .filter_map(|(index, cursor)| {
                    let version = cursor.buffer.front()?.version;
                    Some((version, index, cursor))
                })
                .min_by_key(|&(version, ..)| version);
            let Some((_, index, cursor)) = head else {
                return Ok(None);
            };
            let Some(batch) = cursor.buffer.pop_front() else {
                return Ok(None);
            };
            for (at, put) in batch.puts.iter().enumerate() {
                let keyspace = KeySpace(put.keyspace);
                let descriptor = self.shape.ks(keyspace);
                if descriptor.destroyed() {
                    continue;
                }
                let Some(filter) = descriptor.relocation_filter() else {
                    continue;
                };
                if cursor
                    .members
                    .front()
                    .is_none_or(|(position, _)| *position != put.position)
                {
                    cursor.members = self.read_members(keyspace, &batch.puts[at..], &cursor.buffer);
                }
                let (key, value) = match cursor.members.pop_front() {
                    Some((_, Some(member))) => member,
                    // The page read failed: read this record alone, so only
                    // its own error ends the pass. As in single-node, a device
                    // or checksum error stops the database. A deadline or a
                    // refused request only defers the pass.
                    _ => self
                        .relocation_member(descriptor, &put.reduced_key, put.position)
                        .map_err(|error| {
                            let device = io::Error::from_raw_os_error(libc::EIO).kind();
                            match error.kind() {
                                io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => error,
                                kind if kind == device => error,
                                _ => error.defer_relocation(),
                            }
                        })?,
                };
                let decision = match filter(&key, &value) {
                    crate::Decision::Keep => CallbackDecision::Keep,
                    crate::Decision::Remove => CallbackDecision::Remove,
                    crate::Decision::StopRelocation => CallbackDecision::Stop,
                };
                if let Some(callbacks) = callbacks.as_deref_mut() {
                    callbacks.push(CallbackRecord {
                        keyspace,
                        key: key.clone(),
                        value,
                        wal_position: batch.address.offset,
                        decision,
                    });
                }
                match decision {
                    // Native's scan stops at the Stop record's own position, so
                    // the record and every later one survive and the earlier
                    // members of its batch (called before it in this loop) are
                    // dropped with the rest of the prefix.
                    CallbackDecision::Stop => {
                        return Ok(Some((index, batch.version, put.position.address.offset)));
                    }
                    // Native at the parity tip: a filtered keyspace decides
                    // only where to stop. `Keep` and `Remove` copy nothing.
                    CallbackDecision::Keep | CallbackDecision::Remove => {}
                }
            }
        }
    }

    /// Stripes `spans` until every stream reaches its target or a store is not
    /// usable. Each stripe copies, stores the index, adopts the callback starts
    /// and retires.
    ///
    /// `terminals` holds the unread-drop bound of each stream that has not been
    /// in a stripe yet. A filtered keyspace drops its entries below the TERMINAL
    /// unread, never below the rounded target, on the first stripe that moves
    /// its stream (`relocation/mod.rs` `relocate_stripe`,
    /// `RelocationFlush::Cutoff` carries `terminal_position`, applied once).
    ///
    /// Safety of the bound: `relocation_apply` compares an entry with the
    /// terminal of its OWN `(partition, generation)` stream only, never with
    /// another stream's terminal and never with a global offset. Each terminal
    /// is at or below the durable end the scan read, and the scan cut `Q` was
    /// frozen under `last_processed` (relocation reclaims processed bytes). A
    /// write admitted after the scan gets a position above `Q`, so it lies above
    /// its stream's terminal and is never dropped by this pass.
    fn reclaim_in_stripes(
        &self,
        q: BatchVersion,
        mut spans: Vec<StripeSpan>,
        mut terminals: BTreeMap<(u32, u64), u64>,
        sessions: &mut OwnerSessions<&WriteCore>,
        cancel: &AtomicBool,
    ) -> Result<StripeRun, LocalDbError> {
        let core = self.write_core();
        let range = stripe_range(
            core.config.index.relocation_stripe_bytes,
            core.config.storage.wal_file_bytes,
        );
        let mut copied = 0u64;
        let mut rejected = 0u64;
        let mut last_store = None;
        loop {
            // Relaxed: a cancellation hint; shutdown joins the worker.
            if cancel.load(Ordering::Relaxed) {
                return Err(cancelled());
            }
            // The stripe is shared across all streams: offsets of different
            // owner WALs are never compared, only the byte count assigned.
            let plan = stripe_plan(&spans, range);
            if plan.is_empty() {
                break;
            }
            let drop_targets: Vec<(u32, u64, u64)> = plan
                .iter()
                .filter_map(|&(partition, generation, _)| {
                    let terminal = terminals.get(&(partition, generation))?;
                    Some((partition, generation, *terminal))
                })
                .collect();
            // In log order, so that values written together stay together; a
            // stripe with too many survivors to list them is copied in key
            // order, cell by cell.
            let (stripe_copied, stripe_rejected, blocked) =
                match self.relocate_in_log_order(q, &plan, &drop_targets, cancel)? {
                    Some(done) => done,
                    None => self.relocate_cells(q, &plan, &drop_targets, cancel)?,
                };
            copied = copied.saturating_add(stripe_copied);
            rejected = rejected.saturating_add(stripe_rejected);
            // A survivor this stripe could not verify or copy keeps its
            // stream's start where it was: advancing it would let retirement
            // reclaim bytes that still hold a live value. The copy of that key
            // is not applied.
            let callback_starts: BTreeMap<(u32, u64), u64> = plan
                .iter()
                .filter(|&&(partition, generation, _)| !blocked.contains(&(partition, generation)))
                .map(|&(partition, generation, end)| ((partition, generation), end))
                .collect();
            // The durable index, the control-region fronts and the allocation
            // view the watermark reads, in one native snapshot. A re-point
            // keeps the old version, so no WAL holds it and recovery rebuilds
            // every position from the batch's own address: the stored region
            // must name a blob that holds it. The copy wrote each cell's
            // re-points; the store writes what it could not, the cells behind
            // `q` and those native's threshold names, and rewrites the region
            // even when its cut does not move, as on an idle database or under
            // a held checkpoint latch: native's
            // `rebuild_control_region_from(target)` before `wal.gc`. A stripe
            // that copied nothing may still have dropped entries
            // (`relocation_apply` returns no count), so the store runs for it
            // too.
            let StoredSnapshot {
                cut,
                stored,
                forced,
                promotion_cut,
                ..
            } = core.snapshot_table_for_relocation(q, cancel)?;
            // The store is usable only when its cut covers the scan cut and
            // every re-point is in a blob it names; a write of another cell
            // during the store does not count. The precondition is checked here
            // instead of trusted.
            if !usable_after_snapshot(stored, forced, cut, promotion_cut, q) {
                // The copies and in-memory re-points stay, unreferenced but
                // present; this stripe's start must not move and no file may
                // be retired, or a replay of the stored blobs would read
                // deleted bytes.
                return Ok(StripeRun {
                    copied,
                    rejected,
                    store: StripeStore::Deferred { promotion_cut },
                });
            }
            // Starts rise monotonically; a crash before this repeats the
            // stripe and never retires a file the start does not cover.
            core.adopt_callback_starts(&callback_starts)?;
            last_store = Some(StripeStore::Stored {
                cut,
                forced,
                promotion_cut,
            });
            core.relocation_stored()?;
            // Retirement under the advanced watermark. Like native, a held
            // checkpoint does not keep owner WAL files: the watermark is the
            // two stored terms alone (`dead_wal_files::take_snapshot`), and
            // the values it reads were re-pointed above. Like native's gc, it
            // deletes what it can and the run goes on: a file it cannot delete
            // yet (a pin, a seal in progress, an unstable page) is taken by a
            // later retirement.
            {
                let _retirement = core.retirement.lock();
                core_retire_dead_wal_files(core, sessions)?;
            }
            core.table.metrics().relocation_stripes.inc();
            for &(partition, generation, end) in &plan {
                if blocked.contains(&(partition, generation)) {
                    spans.retain(|span| {
                        span.partition != partition || span.generation != generation
                    });
                    continue;
                }
                if let Some(span) = spans
                    .iter_mut()
                    .find(|span| span.partition == partition && span.generation == generation)
                {
                    span.start = span.start.max(end);
                }
                terminals.remove(&(partition, generation));
            }
            spans.retain(|span| span.start < span.target);
            core.relocation_stripe_done()?;
        }
        let Some(store) = last_store else {
            return Err(LocalDbError::new("relocation stripe loop made no progress"));
        };
        Ok(StripeRun {
            copied,
            rejected,
            store,
        })
    }
}
