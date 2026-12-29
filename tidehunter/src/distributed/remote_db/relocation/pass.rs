//! The relocation pass: scan, filter decisions, then stripe after stripe.

use super::*;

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
        let pct = core.config.index.relocation_max_reclaim_pct;
        // Native reports the callbacks its filters produced even when the
        // pass has no whole file before a target and reclaims nothing
        // (`relocation/mod.rs`: the observed callbacks are pushed before the
        // `target_position < wal_file_size + min_wal_position` early return
        // leaves the gate at `NoWork`). The scan is paid for either way, so a
        // `NoWork` report carries it too.
        let empty =
            |streams: Vec<StreamReport>, callbacks: Vec<CallbackRecord>, scan_cut: BatchVersion| {
                RelocationReport {
                    gate: RelocationGate::NoWork,
                    streams,
                    callbacks,
                    copied_survivors: 0,
                    rejected_survivors: 0,
                    scan_cut,
                    stored_target: None,
                    stored_forced: false,
                    promotion_cut: None,
                    deferred: false,
                    // Relaxed: a count of the latest retirement.
                    files_left: core.retirement_left.load(Ordering::Relaxed),
                }
            };
        let Some(q) = cut else {
            return Ok(empty(Vec::new(), Vec::new(), BatchVersion::NONE));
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
        // Without a filter no callback runs: each owner only tells where its
        // stream reaches `q`, and names no batch below it.
        let filtered = self
            .shape
            .iter_ks()
            .any(|ks| !ks.destroyed() && ks.relocation_filter().is_some());
        let probe = (!filtered).then_some(q);
        // One page per stream first: the per-owner budget needs the stream's
        // current oldest unretired offset, and a kept survivor must never fall
        // outside a budget the pass later reclaims against.
        for cursor in &mut cursors {
            let client = sessions.get(cursor.scan.node)?;
            self.fill_cursor(client, cursor, q, probe, cancel)?;
        }
        let mut callbacks = Vec::new();
        let mut stop: Option<(usize, BatchVersion, u64)> = None;
        'merge: loop {
            // Relaxed: a cancellation hint; shutdown joins the worker.
            if cancel.load(Ordering::Relaxed) {
                return Err(cancelled());
            }
            for cursor in &mut cursors {
                let client = sessions.get(cursor.scan.node)?;
                self.fill_cursor(client, cursor, q, probe, cancel)?;
            }
            let Some(index) = (0..cursors.len())
                .filter(|&index| !cursors[index].buffer.is_empty())
                .min_by_key(|&index| cursors[index].buffer[0].version)
            else {
                break;
            };
            let batch = cursors[index]
                .buffer
                .pop_front()
                .ok_or_else(|| LocalDbError::new("relocation merge head vanished"))?;
            for (at, put) in batch.puts.iter().enumerate() {
                let keyspace = KeySpace(put.keyspace);
                let descriptor = self.shape.ks(keyspace);
                if descriptor.destroyed() {
                    continue;
                }
                let Some(filter) = descriptor.relocation_filter() else {
                    continue;
                };
                let cursor = &mut cursors[index];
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
                if observe {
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
                        stop = Some((index, batch.version, put.position.address.offset));
                        break 'merge;
                    }
                    // Native at the parity tip: a filtered keyspace decides
                    // only where to stop. `Keep` and `Remove` copy nothing.
                    CallbackDecision::Keep | CallbackDecision::Remove => {}
                }
            }
        }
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
        let reports = stream_reports(&cursors, stop, file, pct, core.epoch)?;
        // One exclusive byte end per stream below which its files are
        // reclaimed: the native whole-file target.
        let mut targets: Vec<(u32, u64, u64)> = reports
            .iter()
            .map(|stream| {
                (
                    stream.partition,
                    stream.fencing_generation,
                    stream.rounded_target,
                )
            })
            .collect();
        targets.retain(|&(partition, generation, target)| {
            let lo = reports
                .iter()
                .find(|stream| {
                    stream.partition == partition && stream.fencing_generation == generation
                })
                .map_or(0, |stream| stream.lo);
            if generation < core.epoch {
                // A sealed stream only needs progress past its oldest live
                // byte; its last file may be partial.
                target > lo
            } else {
                // Native: one whole completed file before its bytes move.
                target >= lo.saturating_add(file)
            }
        });
        if targets.is_empty() {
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
            return Ok(empty(reports, callbacks, q));
        }
        // Native's unread-drop bound: a filtered keyspace drops its entries
        // below the TERMINAL unread, never below the rounded target
        // (`relocation/mod.rs` `relocate_stripe`, `RelocationFlush::Cutoff`
        // carries `terminal_position`). Entries between the target and the
        // terminal go with them, exactly as native's cutoff removes them.
        //
        // Safety of the bound: `relocation_apply` compares an entry with the
        // terminal of its OWN `(partition, generation)` stream only, never
        // with another stream's terminal and never with a global offset. Each
        // terminal is at or below the durable end the scan read, and the scan
        // cut `Q` was frozen under `last_processed` (paper 4.4: relocation
        // reclaims processed bytes). A write admitted after the scan gets a
        // position above `Q`, so it lies above its stream's terminal and is
        // never dropped by this pass.
        // Only the streams that qualified above can drop: a stream with no
        // whole file before its target reclaims nothing, and native's early
        // return leaves its entries alone (`relocation/mod.rs`, the
        // `target_position < wal_file_size + min_wal_position` return).
        let mut spans: Vec<StripeSpan> = targets
            .iter()
            .map(|&(partition, generation, target)| {
                let lo = reports
                    .iter()
                    .find(|stream| {
                        stream.partition == partition && stream.fencing_generation == generation
                    })
                    .map_or(0, |stream| stream.lo);
                StripeSpan {
                    partition,
                    generation,
                    start: lo,
                    target,
                }
            })
            .collect();
        spans.sort_unstable_by_key(|span| (span.generation, span.partition));
        let cutoffs: BTreeMap<(u32, u64), u64> = reports
            .iter()
            .map(|stream| {
                (
                    (stream.partition, stream.fencing_generation),
                    stream.terminal_position,
                )
            })
            .collect();
        // A filtered keyspace drops below its terminal unread on the first
        // stripe that moves its stream, as native applies its cutoff once in
        // the first stripe of the run. Later stripes of the stream have no
        // entry left below the terminal.
        let mut pending_cutoff: BTreeSet<(u32, u64)> = spans
            .iter()
            .map(|span| (span.partition, span.generation))
            .collect();
        let range = stripe_range(core.config.index.relocation_stripe_bytes, file);
        let mut copied = 0u64;
        let mut rejected = 0u64;
        let mut last_store: Option<(BatchVersion, bool, BatchVersion)> = None;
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
                    if !pending_cutoff.contains(&(partition, generation)) {
                        return None;
                    }
                    Some(
                        cutoffs
                            .get(&(partition, generation))
                            .copied()
                            .map(|terminal| (partition, generation, terminal))
                            .ok_or_else(|| LocalDbError::new("relocation cutoff lost a stream")),
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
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
            // reclaim bytes that still hold a live value. The copy of that
            // key is not applied.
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
            // `q` and those native's threshold names, and rewrites the
            // region even when its cut does not move, as on an idle database
            // or under a held checkpoint latch: native's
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
            // The store is usable only when its cut covers the scan cut
            // (Amendment 13a) and every re-point is in a blob it names; a write
            // of another cell during the store does not count. The
            // precondition is checked here instead of trusted.
            let usable = usable_after_snapshot(stored, forced, cut, promotion_cut, q);
            if !usable {
                // The copies and in-memory re-points stay, unreferenced but
                // present; this stripe's start must not move and no file may
                // be retired, or a replay of the stored blobs would read
                // deleted bytes.
                return Ok(RelocationReport {
                    gate: RelocationGate::DidWork,
                    streams: reports,
                    callbacks,
                    copied_survivors: copied,
                    rejected_survivors: rejected,
                    scan_cut: q,
                    stored_target: None,
                    stored_forced: false,
                    promotion_cut: Some(promotion_cut),
                    deferred: true,
                    files_left: core.retirement_left.load(Ordering::Relaxed),
                });
            }
            // Starts rise monotonically; a crash before this repeats the
            // stripe and never retires a file the start does not cover.
            core.adopt_callback_starts(&callback_starts)?;
            last_store = Some((cut, forced, promotion_cut));
            core.relocation_stored()?;
            // Retirement under the advanced watermark. Like native, a held
            // checkpoint does not keep owner WAL files: the watermark is the
            // two stored terms alone (`dead_wal_files::take_snapshot`), and
            // the values it reads were re-pointed above. Like
            // native's gc, it deletes what it can and the run goes on: a file
            // it cannot delete yet (a pin, a seal in progress, an unstable
            // page) is taken by a later retirement.
            {
                let _retirement = core.retirement.lock();
                core_retire_dead_wal_files(core, &mut sessions)?;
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
                pending_cutoff.remove(&(partition, generation));
            }
            spans.retain(|span| span.start < span.target);
            core.relocation_stripe_done()?;
        }
        let Some((cut, forced, promotion_cut)) = last_store else {
            return Err(LocalDbError::new("relocation stripe loop made no progress"));
        };
        Ok(RelocationReport {
            gate: RelocationGate::DidWork,
            streams: reports,
            callbacks,
            copied_survivors: copied,
            rejected_survivors: rejected,
            scan_cut: q,
            stored_target: Some(cut),
            stored_forced: forced,
            promotion_cut: Some(promotion_cut),
            deferred: false,
            // Relaxed: a count of the latest retirement, of this pass or the
            // snapshot thread.
            files_left: core.retirement_left.load(Ordering::Relaxed),
        })
    }
}
