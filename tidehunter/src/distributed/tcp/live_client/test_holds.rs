//! Test-only holds on leased write completions. A hold names the write it
//! wants, never a flight id: ids are shared by frames, page writes and tail
//! markers, so a predicted one can name nothing. A hold that matched no write
//! panics when it is released or dropped.

use super::super::Client;
use crate::distributed::nvmeof::live_io::LiveIo;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// The leased write whose completion a test holds back.
#[derive(Clone, Copy, Debug)]
pub(crate) enum HeldWrite {
    /// The first write submitted with bytes of the frame sealed `n` frames from
    /// now (0 is the next one): the frame's own write, or the first packed page
    /// write that carries part of it. A packed frame that starts in a page
    /// still in flight is first carried by the write of the pages after it.
    Frame(u64),
    /// The next extent tail marker write.
    Marker,
    /// Every frame, page and marker write from now on.
    Every,
}

/// An armed hold. Keep it until the end of the test or release it: dropping it
/// checks that it matched a write.
#[must_use = "dropping a hold checks that it matched a write"]
pub(crate) struct CompletionHold {
    key: u64,
    write: HeldWrite,
    matched: Arc<AtomicBool>,
}

impl CompletionHold {
    fn check(&self) {
        // Acquire: pairs with the store of the thread that submitted the write.
        assert!(
            self.matched.load(Ordering::Acquire),
            "the hold of {:?} matched no write",
            self.write
        );
    }
}

impl Drop for CompletionHold {
    fn drop(&mut self) {
        // A failing test keeps its own panic.
        if !std::thread::panicking() {
            self.check();
        }
    }
}

struct Armed {
    key: u64,
    target: Target,
    /// Request ids of the matched writes.
    ids: Vec<u64>,
    matched: Arc<AtomicBool>,
}

enum Target {
    /// The `ordinal`th sealed frame; its bytes in the segment are known once it
    /// is sealed.
    Frame {
        ordinal: u64,
        bytes: Option<Range<u64>>,
    },
    Marker,
    Every,
}

/// The holds of one leased writer.
#[derive(Default)]
pub(super) struct TestHolds {
    frames_sealed: u64,
    keys: u64,
    armed: Vec<Armed>,
}

impl TestHolds {
    fn arm(&mut self, write: HeldWrite) -> CompletionHold {
        let target = match write {
            HeldWrite::Frame(ahead) => Target::Frame {
                ordinal: self.frames_sealed + ahead,
                bytes: None,
            },
            HeldWrite::Marker => Target::Marker,
            HeldWrite::Every => Target::Every,
        };
        let matched = Arc::new(AtomicBool::new(false));
        self.keys += 1;
        self.armed.push(Armed {
            key: self.keys,
            target,
            ids: Vec::new(),
            matched: Arc::clone(&matched),
        });
        CompletionHold {
            key: self.keys,
            write,
            matched,
        }
    }

    /// A frame got its position: `len` bytes at segment `offset`.
    pub(super) fn frame_sealed(&mut self, offset: u64, len: usize) {
        for armed in &mut self.armed {
            if let Target::Frame { ordinal, bytes } = &mut armed.target
                && *ordinal == self.frames_sealed
            {
                *bytes = Some(offset..offset + len as u64);
            }
        }
        self.frames_sealed += 1;
    }

    /// The queue accepted the write `id` of `len` bytes at segment `offset`.
    /// Its completion cannot be harvested before this returns.
    pub(super) fn write_submitted(
        &mut self,
        io: &mut LiveIo,
        id: u64,
        offset: u64,
        len: usize,
        marker: bool,
    ) {
        let written = offset..offset + len as u64;
        for armed in &mut self.armed {
            let wanted = match &armed.target {
                Target::Frame { bytes, .. } => {
                    !marker
                        && armed.ids.is_empty()
                        && bytes.as_ref().is_some_and(|bytes| {
                            written.start < bytes.end && bytes.start < written.end
                        })
                }
                Target::Marker => marker && armed.ids.is_empty(),
                Target::Every => true,
            };
            if wanted {
                io.hold_also(id);
                armed.ids.push(id);
                armed.matched.store(true, Ordering::Release);
            }
        }
    }
}

impl Client {
    /// Leases an extent and binds the write queue when none is open yet.
    pub(crate) fn leased_test_open_queue(&mut self) {
        if self.live_leased.current.is_none() {
            let leased = self.lease_live_extent(1).unwrap();
            self.install_leased_extent(leased).unwrap();
        }
        self.ensure_leased_queue().unwrap();
    }

    /// Holds back the completion of `write` until it is released.
    pub(crate) fn leased_test_hold(&mut self, write: HeldWrite) -> CompletionHold {
        self.leased_test_open_queue();
        self.live_leased.holds.arm(write)
    }

    /// Releases one hold; the others stay.
    pub(crate) fn leased_test_release(&mut self, hold: CompletionHold) {
        hold.check();
        let armed = &mut self.live_leased.holds.armed;
        let index = armed
            .iter()
            .position(|entry| entry.key == hold.key)
            .expect("the hold belongs to this writer");
        let ids = armed.remove(index).ids;
        let io = &mut self.live_writer.as_mut().unwrap().io;
        for id in ids {
            io.unhold(id);
        }
    }

    /// Releases every hold.
    pub(crate) fn leased_test_release_held(&mut self) {
        for armed in self.live_leased.holds.armed.drain(..) {
            assert!(
                armed.matched.load(Ordering::Acquire),
                "a released hold matched no write"
            );
        }
        self.live_writer.as_mut().unwrap().io.release_held();
    }

    /// Completions the queue reaped and holds back.
    pub(crate) fn leased_test_held_completions(&self) -> usize {
        self.live_writer
            .as_ref()
            .map_or(0, |writer| writer.io.held_completion_count())
    }
}
