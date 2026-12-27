//! Monotone, never-reused fencing generations with bounded retained state
//! (roadmap Phase 5 L1).
//!
//! The authority manifest allocates generations from `next_generation` and
//! keeps only generations whose streams may still be needed: the last served
//! one and every older one still referenced. Durable order of one open:
//!
//! 1. one manifest replacement drops a previous `Reserved` (it never served),
//!    appends `Reserved(g)` and advances `next_generation`; only then is any
//!    owner fenced to `g`;
//! 2. after every fence, a frozen page sweep of every owner ledger; each owner
//!    trims the empty generations the authority no longer names (those of
//!    opens that failed); checkpoint load and replay of the retained union;
//! 3. the open-time durable-cut record, then `Served(g)`;
//! 4. offline trim of each eligible older generation `s`, one at a time:
//!    the coordinator proves the durable control region covers every stream of
//!    `s` and no relocation callback start leaves a suffix (the native value
//!    watermark), the owners report readiness, then ONE manifest replacement
//!    excludes `s` and sets `trim_pending = Some(s)`; owner trims; the cut
//!    truncation of `s` is forgotten; `trim_pending` is cleared.
//!
//! Step 4 runs on the constructed core before the durable-cut actor starts and
//! before the handle is returned, so no foreground write, read or durability
//! poll can observe or race it.

use super::durable_cut::{self, CutRecord};
use super::write_core::core::WriteCore;
use super::*;
use crate::distributed::hybrid::region::StreamFront;
use crate::distributed::tcp::{
    InventoryGeneration, NodeStatus, OwnerGenerationState, TrimReadiness,
};

/// L2 requires a provisioned identity and owner lifecycle metadata.
///
/// Format 11 is the native-index hybrid (I9) with log frames; format 10 wrote
/// persistence groups. The archive branch wrote formats 6 to 9 with the Exact
/// index; each of them can name a checkpoint that this engine cannot read. The
/// open refuses every earlier manifest before any fence. An older binary refuses
/// a format-11 manifest by its own ceiling. Raising the constant is the only
/// gate: a database must never open with its Exact
/// checkpoint ignored. A database that the archive branch created stays on that
/// branch (`archive/multi-design`).
pub(super) const AUTHORITY_FORMAT: u32 = 11;

/// The authority manifest formats of the Exact-index engine (`archive/multi-design`):
/// 6 (unlimited fencing generations), 7 (`DropCells`), 8 (asynchronous
/// relocation), 9 (multi-database owner host). Format 5 is the removed per-cell
/// mode (`PER_CELL_MANIFEST_FORMAT`). Formats below 5 and above 11 get the
/// generic refusal.
const EXACT_ERA_FORMATS: std::ops::RangeInclusive<u32> = 6..=9;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum GenerationState {
    /// Allocated and possibly fenced; no handle has been returned.
    Reserved,
    /// May have served: a handle could have been returned. Not "writable now".
    Served,
    /// A reservation that never served, folded by an earlier build; the next
    /// reservation drops it.
    Aborted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AuthorityGeneration {
    pub generation: u64,
    pub state: GenerationState,
}

#[derive(Deserialize)]
struct FormatProbe {
    format: u32,
    #[serde(flatten)]
    mode: AuthorityMode,
}

/// Read the authority manifest; another format fails with its number before
/// any current field is interpreted, and the store is never rewritten. Every
/// Exact-era format is named as a removed mode: its checkpoint is not an index
/// this engine can read.
pub(super) fn read_authority_manifest(path: &Path) -> Result<AuthorityManifest, LocalDbError> {
    let payload = read_metadata_payload(path).map_err(LocalDbError::component)?;
    let probe: FormatProbe = decode_metadata(&payload).map_err(LocalDbError::component)?;
    probe.mode.reject_legacy_mode(probe.format)?;
    if probe.format != AUTHORITY_FORMAT {
        if EXACT_ERA_FORMATS.contains(&probe.format) {
            return Err(legacy_mode_error(&format!(
                "exact_index (authority manifest format {})",
                probe.format
            ))
            .mark_exact_era_manifest());
        }
        return Err(LocalDbError::new(format!(
            "unsupported distributed authority manifest format {} (expected {AUTHORITY_FORMAT})",
            probe.format
        )));
    }
    decode_metadata(&payload).map_err(LocalDbError::component)
}

/// Manifest invariants: nonzero strictly ascending generations below
/// `next_generation` (holes allowed); at most one `Reserved`, and only as the
/// highest allocated generation; `trim_pending` allocated, older than the
/// newest retained generation and not retained.
pub(super) fn validate(manifest: &AuthorityManifest) -> Result<(), LocalDbError> {
    let next = manifest.next_generation;
    let generations = &manifest.generations;
    let reserved = generations
        .iter()
        .filter(|entry| entry.state == GenerationState::Reserved)
        .count();
    let invalid = next == 0
        || generations
            .iter()
            .any(|entry| entry.generation == 0 || entry.generation >= next)
        || generations
            .windows(2)
            .any(|pair| pair[0].generation >= pair[1].generation)
        || reserved > 1
        || (reserved == 1
            && generations.last().is_none_or(|last| {
                last.state != GenerationState::Reserved
                    || last.generation.checked_add(1) != Some(next)
            }))
        || manifest.trim_pending.is_some_and(|pending| {
            pending == 0
                || pending >= next
                || generations.iter().any(|entry| entry.generation == pending)
                || generations
                    .last()
                    .is_none_or(|last| last.generation < pending)
        });
    if invalid {
        return Err(LocalDbError::new(
            "authority fencing generation history is inconsistent",
        ));
    }
    Ok(())
}

/// Allocate the next generation. One durable replacement (by the caller) drops
/// every reservation that never served and holds `Reserved(g)` and the advanced
/// counter, so failed opens leave nothing behind here. Overflow mutates nothing.
pub(super) fn reserve(
    manifest: &mut AuthorityManifest,
    database: [u8; 16],
) -> Result<u64, LocalDbError> {
    let generation = manifest.next_generation;
    let next = generation.checked_add(1).ok_or_else(|| {
        LocalDbError::new(format!(
            "fencing generation exhausted for database {}",
            hex(&database)
        ))
    })?;
    if generation > u64::from(u32::MAX) {
        return Err(LocalDbError::new(format!(
            "fencing generation {generation} exceeds the u32 position cap for database {}",
            hex(&database)
        )));
    }
    manifest
        .generations
        .retain(|entry| entry.state == GenerationState::Served);
    manifest.generations.push(AuthorityGeneration {
        generation,
        state: GenerationState::Reserved,
    });
    manifest.next_generation = next;
    Ok(generation)
}

/// Record that `generation` may serve. Persisted after the open-time cut
/// record and before any `generation`-owned retention or trim.
pub(super) fn mark_served(
    manifest: &mut AuthorityManifest,
    generation: u64,
) -> Result<(), LocalDbError> {
    match manifest.generations.last_mut() {
        Some(last) if last.generation == generation && last.state == GenerationState::Reserved => {
            last.state = GenerationState::Served;
            Ok(())
        }
        _ => Err(LocalDbError::new(
            "authority reservation changed before activation",
        )),
    }
}

/// Generations below `current` that may have served, ascending: the retained
/// ones. A reservation that never served gets no recovery entry.
pub(super) fn served_below(manifest: &AuthorityManifest, current: u64) -> Vec<u64> {
    manifest
        .generations
        .iter()
        .filter(|entry| entry.generation < current && entry.state == GenerationState::Served)
        .map(|entry| entry.generation)
        .collect()
}

/// Pre-reservation owner check: no owner can have accepted a generation this
/// authority never allocated.
pub(super) fn check_owner_status(
    partition: u32,
    status: &NodeStatus,
    manifest: &AuthorityManifest,
) -> Result<(), LocalDbError> {
    let allocated = manifest.next_generation.saturating_sub(1);
    if status.highest_fenced_generation > allocated {
        return Err(disagrees(
            partition,
            format_args!(
                "owner high-water {} exceeds the allocated generation {allocated}",
                status.highest_fenced_generation
            ),
        ));
    }
    Ok(())
}

/// Validate one owner's complete fenced ledger against the authority. Returns
/// the owner history used for checkpoint load and replay (the served
/// generations below `current`) and the unused generations the owner must
/// trim: ones the authority does not name, which hold no accepted data (failed
/// opens). Data in a generation the authority does not name fails the open. A
/// generation named by authority `trim_pending` is in neither list: the
/// pending trim removes it.
pub(super) fn owner_history(
    partition: u32,
    entries: &[InventoryGeneration],
    manifest: &AuthorityManifest,
    current: u64,
) -> Result<(Vec<u64>, Vec<u64>), LocalDbError> {
    let Some((last, older)) = entries.split_last() else {
        return Err(disagrees(partition, "the fenced generation is absent"));
    };
    if last.generation != current || last.state != OwnerGenerationState::Active {
        return Err(disagrees(
            partition,
            format_args!("generation {current} is not the newest active entry"),
        ));
    }
    let mut history = Vec::with_capacity(older.len());
    let mut unused = Vec::new();
    for entry in older {
        if !matches!(
            entry.state,
            OwnerGenerationState::Sealed | OwnerGenerationState::Abandoned
        ) {
            return Err(disagrees(
                partition,
                format_args!("older generation {} is not sealed", entry.generation),
            ));
        }
        let retained = manifest.generations.iter().any(|authority| {
            authority.generation == entry.generation && authority.state == GenerationState::Served
        });
        if retained {
            history.push(entry.generation);
        } else if manifest.trim_pending != Some(entry.generation) {
            if entry.durable_end > 0 {
                return Err(LocalDbError::with_kind(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "owner {partition} fencing inventory disagrees: unknown generation {} \
                         holds accepted WAL data",
                        entry.generation
                    ),
                ));
            }
            unused.push(entry.generation);
        }
    }
    for served in manifest
        .generations
        .iter()
        .filter(|entry| entry.generation < current && entry.state == GenerationState::Served)
    {
        if history.binary_search(&served.generation).is_err() {
            return Err(disagrees(
                partition,
                format_args!("served generation {} is absent", served.generation),
            ));
        }
    }
    Ok((history, unused))
}

/// Test-only coordinator crash points inside the trim transaction.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TrimCrash {
    /// The archive retirement helper returned; the trim intent is not committed.
    AfterArchiveRetire,
    /// The archive retirement request was accepted; the coordinator has not
    /// acknowledged it yet.
    AfterArchiveRetireRequest,
    /// No crash: the budget of the archive retirement acknowledgement is
    /// already spent.
    ArchiveAckTimeout,
    /// The first owner acknowledged one file; nothing else is acknowledged.
    AfterPartialArchiveAck,
    /// Every file is acknowledged and removed; no archive shard is deleted.
    BeforeArchiveShardDelete,
    /// No crash: wait on [`ACK_STALL`] before the first acknowledgement.
    StallBeforeArchiveAck,
    /// Every owner reported readiness; nothing was committed.
    BeforeCommit,
    /// The manifest excludes the generation and names it in `trim_pending`.
    AfterCommit,
    /// This many owners acknowledged the trim.
    AfterOwnerAcks(usize),
    /// The cut truncation was forgotten; `trim_pending` is still set.
    BeforeClear,
}

/// Offline maintenance of step 4. `record` is the open-time durable-cut record
/// that the actor will own once this returns.
pub(super) fn maintain(
    core: &Arc<WriteCore>,
    record: &mut Option<CutRecord>,
    #[cfg(test)] crash: Option<TrimCrash>,
) -> Result<(), LocalDbError> {
    let pending = core
        .publisher
        .request(|reply| super::write_core::publisher_actor::ControlMsg::Manifest { reply })?
        .trim_pending;
    if let Some(generation) = pending {
        finish_trim(
            core,
            record,
            generation,
            #[cfg(test)]
            crash,
        )?;
    }
    let candidates = {
        let manifest = core
            .publisher
            .request(|reply| super::write_core::publisher_actor::ControlMsg::Manifest { reply })?;
        served_below(&manifest, core.epoch)
    };
    for generation in candidates {
        if !coordinator_eligible(core, generation) {
            continue;
        }
        if !owners_ready(core, generation)? {
            continue;
        }
        // An archived generation retires through the archive retirement
        // protocol before the trim intent is committed: the owner revokes the
        // archive namespace, unlinks the file and clears the cleanup root.
        // The helper is idempotent, so a crash-cut retry repeats it safely.
        let retirement = super::archive_retirement::retire_archived_generation(
            core,
            generation,
            #[cfg(test)]
            crash,
        )?;
        if retirement == super::archive_retirement::ArchiveRetirement::Deferred {
            continue;
        }
        #[cfg(test)]
        if crash == Some(TrimCrash::AfterArchiveRetire) {
            return Err(injected(core, "after archive retire"));
        }
        #[cfg(test)]
        if crash == Some(TrimCrash::BeforeCommit) {
            return Err(injected(core, "before trim commit"));
        }
        commit_trim(core, generation)?;
        finish_trim(
            core,
            record,
            generation,
            #[cfg(test)]
            crash,
        )?;
    }
    Ok(())
}

/// Coordinator-side proof that no durable or selectable state needs bytes,
/// positions or proofs of `generation`: the serving generation cannot be
/// trimmed, the durable control region covers every one of its streams (per
/// stream `replay_from`, the native watermark term), no relocation callback
/// start leaves a suffix to scan, and no incomplete replay position remains.
/// The owner proves its own side (no unretired file, no pin) in
/// `check_trim_generation`.
fn coordinator_eligible(core: &WriteCore, generation: u64) -> bool {
    if generation == core.epoch {
        return false;
    }
    let fronts = core.table.stored_fronts();
    let partitions: Vec<u32> = core
        .config
        .endpoints
        .iter()
        .map(|endpoint| endpoint.partition)
        .collect();
    let Ok(state) = core.capture_publisher() else {
        // No proof of no live position: never trim on an unavailable view.
        return false;
    };
    generation_unused(
        &state.positions,
        &state.callback_starts,
        &fronts,
        generation,
        &partitions,
    )
}

/// The pure eligibility predicate, **fail closed**: `generation` is unused only
/// when every owner partition has a position for it and each one needs no
/// replay (the durable control region covers the stream), no relocation suffix
/// (the adopted start reaches the stream end) and nothing incomplete. A missing
/// position is "no proof of no live position", never "empty": open records an
/// explicit empty entry where an owner's complete ledger proves the generation
/// holds nothing.
pub(super) fn generation_unused(
    positions: &BTreeMap<(u32, u64), StreamPosition>,
    callback_starts: &BTreeMap<(u32, u64), u64>,
    fronts: &[StreamFront],
    generation: u64,
    partitions: &[u32],
) -> bool {
    !partitions.is_empty()
        && partitions.iter().all(|&partition| {
            let key = (partition, generation);
            let Some(position) = positions.get(&key) else {
                return false;
            };
            // A stream the durable region never named is covered only when it
            // holds no byte at all: an empty stream needs no replay start, while
            // a non-empty one absent from the region predates the last snapshot.
            // A named stream is covered when the region's `replay_from` reaches
            // its whole durable prefix.
            let covered = fronts
                .iter()
                .find(|front| (front.partition, front.generation) == key)
                .map_or(position.durable_end == 0, |front| {
                    front.replay_from >= position.durable_end
                });
            // The relocation term, per stream: no adopted start means no pass
            // has copied the survivors, so a stream with bytes is never
            // trim-eligible. Only a stream with nothing to copy (empty) passes
            // with a start of zero.
            position.complete
                && covered
                && callback_starts.get(&key).copied().unwrap_or(0) >= position.durable_end
        })
}

/// Trims from each owner the generations [`owner_history`] found unused. Only
/// after the whole open is validated: an open that fails must not change an
/// owner, because another authority may name them. A failed trim leaves the
/// generation for the next open.
pub(super) fn trim_unused(core: &WriteCore, unused: &[Vec<u64>]) {
    let authority = core.epoch;
    let mut stopped = vec![false; unused.len()];
    // One generation per owner at a time, the owners side by side.
    for round in 0..unused.iter().map(Vec::len).max().unwrap_or(0) {
        let trims: Vec<_> = unused
            .iter()
            .enumerate()
            .filter(|(node, _)| !stopped[*node])
            .filter_map(|(node, generations)| {
                let generation = *generations.get(round)?;
                let trim = core.start_owner_control(node, move |client| {
                    client.trim_generation(authority, generation)
                });
                Some((node, generation, trim))
            })
            .collect();
        for (node, generation, trim) in trims {
            if let Err(error) = trim.and_then(super::receive) {
                eprintln!(
                    "owner {} keeps unused generation {generation}: {error}",
                    core.config.endpoints[node].partition
                );
                stopped[node] = true;
            }
        }
    }
}

/// Every owner must accept the candidate; `Blocked` defers it. An unreachable
/// RF1 owner is an error, never absence.
fn owners_ready(core: &WriteCore, generation: u64) -> Result<bool, LocalDbError> {
    let authority = core.epoch;
    let asked = (0..core.config.endpoints.len())
        .map(|node| {
            core.start_owner_control(node, move |client| {
                client.check_trim_generation(authority, generation)
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    for readiness in asked {
        if super::receive(readiness)? == TrimReadiness::Blocked {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The atomic authority commit: exclude `generation` from the retained state
/// and record `trim_pending`, in one manifest replacement. No index root names
/// a generation any more: the stored index carries addresses, and the
/// eligibility proof already showed the control region covers the stream.
fn commit_trim(core: &Arc<WriteCore>, generation: u64) -> Result<(), LocalDbError> {
    // Replay planning and the watermark drop the stream on the actor; a crash
    // before the owners trim repeats `finish_trim` from `trim_pending`.
    let manifest = core.publisher.request(|reply| {
        super::write_core::publisher_actor::ControlMsg::TrimCommit { generation, reply }
    })??;
    persist_manifest(&core.path, &manifest, CoordinatorIoCategory::Open).map(|_| ())
}

/// Owner trims, then the cut truncation, then the authority intent. Repeatable
/// after any crash: owners treat an already-trimmed generation as success only
/// with the same absent-state checks.
fn finish_trim(
    core: &WriteCore,
    record: &mut Option<CutRecord>,
    generation: u64,
    #[cfg(test)] crash: Option<TrimCrash>,
) -> Result<(), LocalDbError> {
    #[cfg(test)]
    if crash == Some(TrimCrash::AfterCommit) {
        return Err(injected(core, "after trim commit"));
    }
    let authority = core.epoch;
    let owners = core.config.endpoints.len();
    // The injected crash after `acks` owners asks no owner beyond them.
    #[cfg(test)]
    let owners = match crash {
        Some(TrimCrash::AfterOwnerAcks(acks)) => owners.min(acks),
        _ => owners,
    };
    // Every owner gets its request before the first reply is awaited, and
    // every reply is awaited before an error returns.
    let trims = (0..owners)
        .map(|node| {
            core.start_owner_control(node, move |client| {
                client.trim_generation(authority, generation)
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    trims
        .into_iter()
        .map(|trim| super::receive(trim).map(drop))
        .fold(Ok(()), Result::and)?;
    #[cfg(test)]
    if matches!(crash, Some(TrimCrash::AfterOwnerAcks(_))) {
        return Err(injected(core, "after owner trim acknowledgements"));
    }
    if let Some(record) = record.as_mut()
        && record.forget_retired_generation(generation)
    {
        durable_cut::persist_open_record(&core.path, record)?;
    }
    #[cfg(test)]
    if crash == Some(TrimCrash::BeforeClear) {
        return Err(injected(core, "before trim intent clear"));
    }
    let manifest = core.publisher.request(|reply| {
        super::write_core::publisher_actor::ControlMsg::ClearTrimIntent { generation, reply }
    })??;
    persist_manifest(&core.path, &manifest, CoordinatorIoCategory::Open).map(|_| ())
}

/// The channels of the one test that uses [`TrimCrash::StallBeforeArchiveAck`]:
/// the coordinator reports on the first and waits on the second.
#[cfg(test)]
pub(crate) static ACK_STALL: std::sync::Mutex<
    Option<(
        std::sync::mpsc::SyncSender<()>,
        std::sync::mpsc::Receiver<()>,
    )>,
> = std::sync::Mutex::new(None);

/// A simulated power cut: every earlier step was installed with a synced
/// rename, and the graceful shutdown checkpoint is suppressed so the next open
/// sees exactly the durable state at this boundary.
#[cfg(test)]
pub(super) fn injected(core: &WriteCore, point: &str) -> LocalDbError {
    core.test_hooks.lock().skip_shutdown_checkpoint = true;
    LocalDbError::new(format!("injected coordinator crash {point}"))
}

fn disagrees(partition: u32, reason: impl std::fmt::Display) -> LocalDbError {
    LocalDbError::new(format!(
        "owner {partition} fencing inventory disagrees: {reason}"
    ))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
#[path = "fencing_generations_tests.rs"]
mod tests;
