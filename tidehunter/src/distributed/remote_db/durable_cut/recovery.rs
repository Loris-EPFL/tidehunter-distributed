//! What an open keeps: the longest prefix of the batches that survived, in
//! version order.

use super::*;

/// One recovered epoch's end and the reason it stopped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveredCut {
    pub epoch: u64,
    /// First sequence not kept for this epoch.
    pub recovered_end: u64,
    /// The previous `truncations` end for this epoch, if one existed.
    pub last_persisted_cut: Option<u64>,
    /// A prior entry existed and `recovered_end < last_persisted_cut`.
    pub recovered_below_last: bool,
    pub reason: RecoveryReason,
}

/// Why a recovered epoch ended where it did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryReason {
    /// No gap and no older-epoch stop.
    None,
    /// A missing sequence or a tail below a prior recorded end.
    Gap,
    /// A newer epoch rejected because an older retained epoch ended below its
    /// recorded end.
    OlderEpoch,
}

impl RecoveryReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Gap => "gap",
            Self::OlderEpoch => "older_epoch",
        }
    }
}

/// The open-time recovery decision.
pub(in crate::distributed::remote_db) struct RecoveryResult {
    /// The resulting cut record, whether or not open changed it. Trim needs it
    /// to forget a retired generation even when this open changed nothing.
    pub record: CutRecord,
    /// True when the resulting entries differ from the loaded record and must
    /// be persisted before this epoch serves.
    pub changed: bool,
    /// One entry per recovered epoch (including newer epochs stopped globally).
    pub recovered: Vec<RecoveredCut>,
    /// The recovered state's cut for the stored-head check: the global stop,
    /// else the latest served epoch's recovered end, never below the region
    /// cut that the stored index already covers.
    pub recovered_state_cut: BatchVersion,
}

/// Progress of one tracked epoch (`epoch >= cut.epoch`).
#[derive(Clone, Copy)]
struct EpochProgress {
    /// Next sequence the contiguous surviving prefix expects.
    expected: u64,
    /// A batch with `sequence > expected` was observed.
    gap: bool,
    /// No later batch of this epoch is kept.
    stopped: bool,
}

/// Replay filter built at open from the record, before tail replay.
pub(in crate::distributed::remote_db) struct RecoveryPlan {
    database: [u8; 16],
    cut: BatchVersion,
    truncations: Vec<EpochCut>,
    recorded: BTreeMap<u64, u64>,
    epochs: BTreeMap<u64, EpochProgress>,
    /// Batches at or after this version are rejected after an older retained
    /// epoch ended below its recorded end.
    global_stop: Option<BatchVersion>,
    /// Epoch whose cross-epoch check already ran. Versions arrive in ascending
    /// order, so no earlier epoch's end can change after a newer one starts.
    checked_epoch: Option<u64>,
    /// An epoch whose first sequence is not 0, which only a test open makes.
    first: Option<(u64, u64)>,
    pub discarded: u64,
}

impl RecoveryPlan {
    /// `cut` is the loaded table's opened cut (exclusive): epochs below its
    /// epoch are already in the stored index and are not replayed or checked.
    pub(in crate::distributed::remote_db) fn new(
        record: Option<CutRecord>,
        database: [u8; 16],
        cut: BatchVersion,
    ) -> Self {
        let truncations = record.map_or_else(Vec::new, |record| record.truncations);
        let recorded: BTreeMap<_, _> = truncations
            .iter()
            .map(|cut| (cut.epoch, cut.next))
            .collect();
        let mut plan = Self {
            database,
            cut,
            truncations,
            recorded,
            epochs: BTreeMap::new(),
            global_stop: None,
            checked_epoch: None,
            first: None,
            discarded: 0,
        };
        // Seed every epoch the record names at or above the cut with its start.
        let seeded: Vec<u64> = plan
            .recorded
            .keys()
            .copied()
            .filter(|&epoch| epoch >= plan.cut.epoch)
            .collect();
        for epoch in seeded {
            plan.touch(epoch);
        }
        plan
    }

    /// The sequences of `epoch` started at `sequence` (test opens).
    pub(in crate::distributed::remote_db) fn starting(mut self, first: Option<(u64, u64)>) -> Self {
        self.first = first;
        if let Some((epoch, _)) = first {
            let start = self.start(epoch);
            if let Some(progress) = self.epochs.get_mut(&epoch) {
                progress.expected = start;
            }
        }
        self
    }

    fn start(&self, epoch: u64) -> u64 {
        match self.first {
            _ if epoch == self.cut.epoch => self.cut.sequence,
            Some((first, sequence)) if first == epoch => sequence,
            _ => 0,
        }
    }

    fn touch(&mut self, epoch: u64) -> &mut EpochProgress {
        let start = self.start(epoch);
        self.epochs.entry(epoch).or_insert(EpochProgress {
            expected: start,
            gap: false,
            stopped: false,
        })
    }

    /// Stop globally when an earlier retained epoch with a recorded end is
    /// already below that end. Returns true when a batch of `epoch` must be
    /// rejected for that reason.
    fn stop_from_older_epoch(&mut self, epoch: u64) -> bool {
        let found = self
            .recorded
            .range(self.cut.epoch..epoch)
            .find_map(|(&earlier, &next)| {
                let expected = self
                    .epochs
                    .get(&earlier)
                    .map_or_else(|| self.start(earlier), |progress| progress.expected);
                (expected < next).then_some((earlier, expected))
            });
        if let Some((earlier, expected)) = found {
            self.global_stop = Some(BatchVersion {
                epoch: earlier,
                sequence: expected,
            });
            return true;
        }
        false
    }

    /// Whether replay keeps this batch. Replay visits streams in ascending
    /// version order, so each epoch's surviving prefix is one pass.
    pub(in crate::distributed::remote_db) fn keep(&mut self, version: BatchVersion) -> bool {
        if version < self.cut {
            // Below the stored region cut: read again and dropped by the
            // replay source, never checked as a recovery epoch.
            return true;
        }
        if let Some(stop) = self.global_stop
            && version >= stop
        {
            self.touch(version.epoch);
            self.discarded += 1;
            return false;
        }
        if self.global_stop.is_none() && self.checked_epoch != Some(version.epoch) {
            self.checked_epoch = Some(version.epoch);
            if self.stop_from_older_epoch(version.epoch) {
                self.touch(version.epoch);
                self.discarded += 1;
                return false;
            }
        }
        let recorded = self.recorded.get(&version.epoch).copied();
        let progress = self.touch(version.epoch);
        let keep = if progress.stopped {
            false
        } else if recorded.is_some_and(|next| version.sequence >= next) {
            progress.stopped = true;
            false
        } else if version.sequence == progress.expected {
            progress.expected = progress.expected.saturating_add(1);
            true
        } else {
            if version.sequence > progress.expected {
                progress.gap = true;
            }
            progress.stopped = true;
            false
        };
        self.discarded += u64::from(!keep);
        keep
    }

    /// Persist the open-time entries before `epoch` activates, and report every
    /// recovered epoch. `retained` is the authority's served retained
    /// generations below the new serving epoch, ascending.
    pub(in crate::distributed::remote_db) fn finish(
        mut self,
        epoch: u64,
        retained: &[u64],
    ) -> RecoveryResult {
        for &served in retained {
            if served < epoch && served >= self.cut.epoch {
                self.touch(served);
            }
        }
        // Every served retained epoch at or above the cut was touched above.
        let tracked: Vec<u64> = self
            .epochs
            .keys()
            .chain(self.recorded.keys())
            .copied()
            .filter(|&e| e >= self.cut.epoch && e < epoch)
            .collect::<std::collections::BTreeSet<u64>>()
            .into_iter()
            .collect();
        // Apply the cross-epoch check for epochs that had no surviving batch.
        if self.global_stop.is_none() {
            for &earlier in &tracked {
                let Some(&next) = self.recorded.get(&earlier) else {
                    continue;
                };
                let expected = self
                    .epochs
                    .get(&earlier)
                    .map_or_else(|| self.start(earlier), |progress| progress.expected);
                if expected < next && tracked.iter().any(|&later| later > earlier) {
                    self.global_stop = Some(BatchVersion {
                        epoch: earlier,
                        sequence: expected,
                    });
                    break;
                }
            }
        }
        let stop = self.global_stop;
        let mut recovered = Vec::with_capacity(tracked.len());
        let mut next_by_epoch = BTreeMap::new();
        for &tracked_epoch in &tracked {
            let progress = self.epochs.get(&tracked_epoch);
            let observed =
                progress.map_or_else(|| self.start(tracked_epoch), |progress| progress.expected);
            let last_persisted_cut = self.recorded.get(&tracked_epoch).copied();
            let (recovered_end, reason) = if stop.is_some_and(|stop| tracked_epoch > stop.epoch) {
                (self.start(tracked_epoch), RecoveryReason::OlderEpoch)
            } else {
                let next = last_persisted_cut.map_or(observed, |previous| previous.min(observed));
                let gap = progress.is_some_and(|progress| progress.gap)
                    || last_persisted_cut.is_some_and(|previous| next < previous);
                (
                    next,
                    if gap {
                        RecoveryReason::Gap
                    } else {
                        RecoveryReason::None
                    },
                )
            };
            let recovered_below_last =
                last_persisted_cut.is_some_and(|previous| recovered_end < previous);
            next_by_epoch.insert(tracked_epoch, recovered_end);
            recovered.push(RecoveredCut {
                epoch: tracked_epoch,
                recovered_end,
                last_persisted_cut,
                recovered_below_last,
                reason,
            });
        }
        // Existing entries stay; epochs > the global stop are lowered to their
        // start, and every tracked epoch gets its observed (never raised) end.
        let mut entries: BTreeMap<u64, u64> = self
            .truncations
            .iter()
            .map(|cut| (cut.epoch, cut.next))
            .collect();
        if let Some(stop) = stop {
            for (&cut_epoch, next) in &mut entries {
                if cut_epoch > stop.epoch {
                    *next = 0;
                }
            }
        }
        for (&tracked_epoch, &next) in &next_by_epoch {
            if let Some(existing) = entries.get_mut(&tracked_epoch) {
                *existing = (*existing).min(next);
            } else {
                entries.insert(tracked_epoch, next);
            }
        }
        let truncations: Vec<EpochCut> = entries
            .into_iter()
            .map(|(epoch, next)| EpochCut { epoch, next })
            .collect();
        let changed = truncations != self.truncations;
        let record = CutRecord {
            format: FORMAT,
            database: self.database,
            truncations,
        };
        let last_served = retained
            .iter()
            .copied()
            .filter(|&served| served < epoch)
            .max();
        let recovered_state_cut = match stop {
            Some(stop) => stop,
            None => last_served
                .map_or_else(
                    || BatchVersion {
                        epoch: 0,
                        sequence: 0,
                    },
                    |served| BatchVersion {
                        epoch: served,
                        sequence: next_by_epoch.get(&served).copied().unwrap_or(0),
                    },
                )
                .max(self.cut),
        };
        RecoveryResult {
            record,
            changed,
            recovered,
            recovered_state_cut,
        }
    }
}
