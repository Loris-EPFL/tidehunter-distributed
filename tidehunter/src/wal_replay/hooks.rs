//! Test hook on replay's spill path.
//!
//! Replay runs inside `Db::open`, before the handle a test installs failpoints
//! on exists, so the hook is thread-local: the test that opens the database
//! receives the callback, and replays in other tests (which run on other
//! threads of the same process) are unaffected. Nothing here is compiled into
//! a production build.
//!
//! The callback runs after a spill completed and before replay reads its next
//! frame, which is the window a crash can leave the database in: the spill's
//! index blobs are written and no control region refers to them. A test
//! panics from the callback to cut that window and reopens the directory.

use std::cell::RefCell;

/// One spill as the driver saw it.
#[derive(Copy, Clone, Debug)]
pub(crate) struct Spill {
    /// 1 for the first spill of this replay.
    pub(crate) ordinal: usize,
    /// Entries the spill applied: the buffer's size when it crossed the budget.
    pub(crate) buffered: usize,
    /// The budget it crossed.
    pub(crate) budget: usize,
}

type Hook = Box<dyn FnMut(&Spill)>;

thread_local! {
    static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
}

/// Installs `hook` for the current thread and removes it when the guard drops.
pub(crate) fn install(hook: impl FnMut(&Spill) + 'static) -> Installed {
    HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    Installed
}

/// Removes the current thread's hook on drop, including while a panic unwinds.
#[must_use = "the hook stays installed while the guard lives"]
pub(crate) struct Installed;

impl Drop for Installed {
    fn drop(&mut self) {
        HOOK.with(|slot| *slot.borrow_mut() = None);
    }
}

/// Reports a completed spill to the current thread's hook, if one is
/// installed. The hook must not call back into this module: the slot is
/// mutably borrowed for the call.
pub(crate) fn after_spill(spill: Spill) {
    HOOK.with(|slot| {
        if let Some(hook) = slot.borrow_mut().as_mut() {
            hook(&spill);
        }
    });
}
