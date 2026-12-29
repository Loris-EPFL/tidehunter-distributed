//! One reader thread per owner stream of the generation being replayed, each
//! handing its pages to the merge over a rendezvous channel.

use super::{OwnerPages, ReplaySourceError, StreamStart};
use crate::distributed::tcp::{Client, RecoveryControl, RecoveryPage, RecoveryStage, TcpError};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};

/// One page handed from a producer thread to the merge: the cursor it was
/// requested from, and the owner's verdict.
pub(super) type ProducedPage = (u64, Result<RecoveryPage, ReplaySourceError>);

/// Pages one producer may queue ahead of the merge.
///
/// A rendezvous channel is the smallest window: the producer starts the next
/// page read as soon as the merge takes the delivered page, so that read
/// overlaps the merge's decode and index work without buffering a second page.
/// A page's frame bytes are bounded by the owner, so the pipeline holds at most
/// one page per stream in the producer and one in the merge.
const REPLAY_PAGE_WINDOW: usize = 0;

/// [`OwnerPages`] served by one reader thread per stream of the generation
/// being replayed.
///
/// The replay is a k-way merge of independent owner streams: a page read from
/// one owner does not depend on any other stream, so reading them one at a time
/// makes replay wait for the sum of the owner round trips instead of for the
/// slowest one. Each thread reads one stream and hands whole validated pages
/// over a bounded channel. A producer blocks only on its own stream's full
/// window, and the merge drains every stream in version order, so no producer
/// can wait for a stream the merge is not about to consume.
///
/// The producers of a generation start at the merge's first request for one of
/// its streams, so replay holds pages of one generation only: at most two per
/// owner, however many generations are retained. The plan names each stream
/// once ([`super::stream_starts`]), so there is at most one producer thread per
/// owner at a time.
///
/// A partition may retain more than one fencing generation, and its one client
/// serves all of them. The client is therefore behind a mutex, held only for
/// one page read and never while a producer waits on its channel.
pub(super) struct PrefetchedPages<'scope, 'env, 'client> {
    pub(super) scope: &'scope std::thread::Scope<'scope, 'env>,
    /// `locks[i]` is the client of `partitions[i]`; a plan stream with no
    /// client is left without a producer, and [`OwnerPages::read_page`]
    /// refuses it with [`ReplaySourceError::UnknownPartition`].
    pub(super) locks: &'scope [Mutex<&'client mut Client>],
    pub(super) partitions: &'scope [u32],
    /// The plan, in merge order.
    pub(super) starts: Vec<StreamStart>,
    /// Plan indexes below this one have their producers started.
    pub(super) started: usize,
    /// That plan index's pages; `None` before its generation starts and when
    /// no connection serves its partition.
    pub(super) pages: Vec<Option<Receiver<ProducedPage>>>,
    pub(super) page_limit: usize,
    pub(super) authority_epoch: u64,
    pub(super) control: Arc<RecoveryControl>,
}

impl PrefetchedPages<'_, '_, '_> {
    /// Starts one page producer per stream of the next generation.
    fn start_generation(&mut self) -> Result<(), ReplaySourceError> {
        let Some(generation) = self.starts.get(self.started).map(|start| start.generation) else {
            return Ok(());
        };
        // Applying the generation before this one is local work: it must not
        // count against the owner deadline.
        self.control.progressed();
        while let Some(&stream) = self.starts.get(self.started) {
            if stream.generation != generation {
                break;
            }
            let index = self.started;
            self.started += 1;
            let locks = self.locks;
            let Some(client) = self
                .partitions
                .iter()
                .position(|served| *served == stream.partition)
                .and_then(|client| locks.get(client))
            else {
                continue;
            };
            let (sender, receiver) = sync_channel(REPLAY_PAGE_WINDOW);
            self.pages[index] = Some(receiver);
            let (page_limit, authority_epoch) = (self.page_limit, self.authority_epoch);
            let control = Arc::clone(&self.control);
            std::thread::Builder::new()
                .name(format!(
                    "th-replay-{}-{}",
                    stream.partition, stream.generation
                ))
                .spawn_scoped(self.scope, move || {
                    produce_stream(
                        client,
                        stream,
                        sender,
                        page_limit,
                        authority_epoch,
                        &control,
                    );
                })
                .map_err(|error| {
                    ReplaySourceError::Transport(TcpError::with_kind(
                        error.kind(),
                        format!("failed to start a replay producer: {error}"),
                    ))
                })?;
        }
        Ok(())
    }
}

impl OwnerPages for PrefetchedPages<'_, '_, '_> {
    fn read_page(
        &mut self,
        partition: u32,
        generation: u64,
        from: u64,
        limit: usize,
        _require_end: u64,
    ) -> Result<RecoveryPage, ReplaySourceError> {
        let index = self
            .starts
            .binary_search_by_key(&(generation, partition), |start| {
                (start.generation, start.partition)
            })
            .map_err(|_| ReplaySourceError::UnknownPartition(partition))?;
        if limit != self.page_limit {
            return Err(ReplaySourceError::InvalidPage(
                "replay page limit changed between requests",
            ));
        }
        while index >= self.started {
            self.start_generation()?;
        }
        let pages = self.pages[index]
            .as_ref()
            .ok_or(ReplaySourceError::UnknownPartition(partition))?;
        // A producer that ended without a verdict for the merge's cursor broke
        // the pipeline invariant: the merge only asks for a cursor its own page
        // stream produced, and every page is followed by the next or an error.
        // A cancelled or expired shared control is a real replay failure, not
        // an invalid page, so surface its stored first cause.
        let (read_from, page) = pages.recv().map_err(|_| {
            if let Some(error) =
                self.control
                    .check(RecoveryStage::LocalHandOff, partition, generation)
            {
                ReplaySourceError::Transport(error)
            } else {
                ReplaySourceError::InvalidPage("owner replay producer ended before its stream")
            }
        })?;
        if read_from != from {
            return Err(ReplaySourceError::InvalidPage(
                "owner page does not follow its requested cursor",
            ));
        }
        page
    }
}

/// Outcome of one producer step: advance to the next cursor or stop the stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ProduceStep {
    Continue(u64),
    Stop,
}

/// One producer step. The client guard is released before any channel send:
/// the merge may wait on another stream of the same partition, whose producer
/// needs this mutex, while this producer blocks on its rendezvous channel.
///
/// `after_lock` runs once the client is held.
pub(super) fn produce_step<C, F, H>(
    client: &Mutex<C>,
    from: u64,
    sender: &SyncSender<ProducedPage>,
    control: &RecoveryControl,
    mut read: F,
    after_lock: H,
) -> ProduceStep
where
    F: FnMut(&mut C, u64) -> Result<RecoveryPage, TcpError>,
    H: FnOnce(),
{
    let result = {
        // The lock covers one page read only. A poisoned lock means another
        // producer panicked; this open fails through that panic, so recovering
        // the guard here only keeps the unrelated page from panicking too.
        let mut client = client
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        after_lock();
        if control.cancelled() {
            None
        } else {
            Some(read(&mut client, from))
        }
    };
    let result = match result {
        Some(result) => result,
        None => {
            let _ = sender.send((
                from,
                Err(ReplaySourceError::Transport(control.cancelled_failure())),
            ));
            return ProduceStep::Stop;
        }
    };
    match result {
        Ok(page) => {
            let next = match page.next {
                Some(next) => match u64::try_from(next) {
                    Ok(next) if next > from => Some(next),
                    _ => {
                        control.cancel_with(&TcpError::with_kind(
                            std::io::ErrorKind::InvalidData,
                            "page cursor does not advance",
                        ));
                        let _ = sender.send((
                            from,
                            Err(ReplaySourceError::InvalidPage(
                                "page cursor does not advance",
                            )),
                        ));
                        return ProduceStep::Stop;
                    }
                },
                None => None,
            };
            if sender.send((from, Ok(page))).is_err() {
                return ProduceStep::Stop;
            }
            // The producer waited only on the local merge, not on an owner or
            // archive read. A slow spill on the merge thread must not charge
            // that wait to the shared owner deadline.
            control.progressed();
            match next {
                Some(next) => ProduceStep::Continue(next),
                None => ProduceStep::Stop,
            }
        }
        Err(error) => {
            control.cancel_with(&error);
            let _ = sender.send((from, Err(ReplaySourceError::Transport(error))));
            ProduceStep::Stop
        }
    }
}

/// Read one stream into its channel.
///
/// The request cursor is exactly the previous page's `next`, so the owner's
/// boundary walk runs once per stream and every later page starts at a proven
/// frame boundary. A cursor that does not advance is a malformed page: report
/// it instead of reading the same page forever.
fn produce_stream(
    client: &Mutex<&mut Client>,
    stream: StreamStart,
    sender: SyncSender<ProducedPage>,
    page_limit: usize,
    authority_epoch: u64,
    control: &RecoveryControl,
) {
    let mut cursor = Some(stream.from);
    while let Some(from) = cursor {
        let read = |client: &mut &mut Client, from| {
            client.replay_live_wal_page_controlled(
                authority_epoch,
                stream.generation,
                from,
                page_limit,
                stream.from,
                control,
            )
        };
        match produce_step(client, from, &sender, control, read, || {}) {
            ProduceStep::Continue(next) => cursor = Some(next),
            ProduceStep::Stop => return,
        }
    }
}
