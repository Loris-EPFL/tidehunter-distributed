//! Test build of the table's hooks.

use crate::distributed::storage::LocalDbError;
use parking_lot::Mutex;
use std::cell::RefCell;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

/// One-shot pause: the signal that it was reached and the resume channel.
type Pause = (mpsc::SyncSender<()>, mpsc::Receiver<()>);

/// How long a paused thread waits for its test before it goes on.
const PAUSE_LIMIT: Duration = Duration::from_secs(120);

fn pause((entered, resume): Pause) {
    let _ = entered.send(());
    let _ = resume.recv_timeout(PAUSE_LIMIT);
}

/// No staged member fails or panics.
const NO_MEMBER: u64 = u64::MAX;

/// Hooks of one table.
pub(in crate::distributed::hybrid) struct Hooks {
    /// Park a pass after it chose its head, to prove single-flight.
    pub(super) pass_pause: Mutex<Option<Pause>>,
    /// Runs between the publication sample and the real latch of a pin.
    pub(super) after_pin_sample: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    /// Pin in the naive order, without the low latch.
    pub(super) naive_pin: AtomicBool,
    /// Park a publication after the shard group of this ordinal.
    pub(super) insert_member_pause: Mutex<Option<(usize, Pause)>>,
    /// Fail a publication after staging the group containing this staged
    /// member (0-based), before the commit.
    pub(super) fail_insert_member: AtomicU64,
    /// Wait until this many shard groups have staged before failing.
    pub(super) fail_after_staged_groups: AtomicUsize,
    /// Number of shard groups staged in the current failure run.
    pub(super) staged_insert_groups: AtomicUsize,
    /// Panic a publication after staging the group containing this staged
    /// member (0-based), before the commit.
    pub(super) panic_insert_member: AtomicU64,
    /// Number of shard-group tasks executed through the commit pool.
    pub(super) commit_pool_tasks: AtomicUsize,
}

impl Default for Hooks {
    fn default() -> Self {
        Self {
            pass_pause: Mutex::new(None),
            after_pin_sample: Mutex::new(None),
            naive_pin: AtomicBool::new(false),
            insert_member_pause: Mutex::new(None),
            fail_insert_member: AtomicU64::new(NO_MEMBER),
            fail_after_staged_groups: AtomicUsize::new(0),
            staged_insert_groups: AtomicUsize::new(0),
            panic_insert_member: AtomicU64::new(NO_MEMBER),
            commit_pool_tasks: AtomicUsize::new(0),
        }
    }
}

impl Hooks {
    pub(in crate::distributed::hybrid) fn after_head_chosen(&self) {
        let paused = self.pass_pause.lock().take();
        if let Some(paused) = paused {
            pause(paused);
        }
    }

    pub(super) fn pins_low(&self) -> bool {
        !self.naive_pin.load(Ordering::Relaxed)
    }

    pub(super) fn after_pin_sample(&self) {
        if let Some(hook) = &*self.after_pin_sample.lock() {
            hook();
        }
    }

    pub(super) fn group_staged(&self, members: Range<usize>) -> Result<(), LocalDbError> {
        let members = members.start as u64..members.end as u64;
        let _: usize = self.staged_insert_groups.fetch_add(1, Ordering::SeqCst);
        if members.contains(&self.fail_insert_member.load(Ordering::Relaxed)) {
            let wait_for = self.fail_after_staged_groups.load(Ordering::SeqCst);
            for _ in 0..10_000_000 {
                if self.staged_insert_groups.load(Ordering::SeqCst) >= wait_for {
                    break;
                }
                std::thread::yield_now();
            }
            self.fail_insert_member.store(NO_MEMBER, Ordering::Relaxed);
            return Err(LocalDbError::new("injected insert member failure"));
        }
        if members.contains(&self.panic_insert_member.load(Ordering::Relaxed)) {
            self.panic_insert_member.store(NO_MEMBER, Ordering::Relaxed);
            panic!("injected insert member panic");
        }
        Ok(())
    }

    pub(super) fn commit_pool_task(&self) {
        let _: usize = self.commit_pool_tasks.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn after_group(&self, group: usize) {
        let paused = {
            let mut slot = self.insert_member_pause.lock();
            if slot.as_ref().is_some_and(|(at, _)| *at == group) {
                slot.take()
            } else {
                None
            }
        };
        if let Some((_, paused)) = paused {
            pause(paused);
        }
    }
}

std::thread_local! {
    /// Run between the two reads of a flush's frontier and its byte position.
    static BEFORE_FLUSHED_AT_BYTES: RefCell<Option<Box<dyn FnOnce()>>> =
        const { RefCell::new(None) };
}

pub(super) fn set_before_flushed_at_bytes_hook(hook: impl FnOnce() + 'static) {
    BEFORE_FLUSHED_AT_BYTES.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

pub(super) fn clear_before_flushed_at_bytes_hook() {
    BEFORE_FLUSHED_AT_BYTES.with(|slot| *slot.borrow_mut() = None);
}

pub(super) fn before_flushed_at_bytes() {
    if let Some(hook) = BEFORE_FLUSHED_AT_BYTES.with(|slot| slot.borrow_mut().take()) {
        hook();
    }
}
