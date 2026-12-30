use std::cell::RefCell;
use std::collections::VecDeque;

thread_local! {
    /// The candidates of the next batches, taken in turn; empty without a
    /// pin.
    static PIN: RefCell<VecDeque<(usize, usize)>> = const { RefCell::new(VecDeque::new()) };
}

/// Runs `write` with `first` and `second` as the candidate owners of every
/// batch it plans on this thread.
pub(in crate::distributed::remote_db) fn on_candidates<T>(
    first: usize,
    second: usize,
    write: impl FnOnce() -> T,
) -> T {
    pinned_to([(first, second)].into(), write)
}

/// Runs `write` with every batch it plans on this thread on `owner`.
pub(in crate::distributed::remote_db) fn on_owner<T>(owner: u32, write: impl FnOnce() -> T) -> T {
    on_owners(&[owner], write)
}

/// Runs `write` with the batches it plans on this thread on `owners` in
/// turn. An owner is an endpoint index, which in the fixtures is its
/// partition.
pub(in crate::distributed::remote_db) fn on_owners<T>(
    owners: &[u32],
    write: impl FnOnce() -> T,
) -> T {
    let candidates = owners
        .iter()
        .map(|&owner| (owner as usize, owner as usize))
        .collect();
    pinned_to(candidates, write)
}

fn pinned_to<T>(candidates: VecDeque<(usize, usize)>, write: impl FnOnce() -> T) -> T {
    let _restore = Restore(PIN.replace(candidates));
    write()
}

pub(in crate::distributed::remote_db::write_core) fn next_pinned() -> Option<(usize, usize)> {
    PIN.with_borrow_mut(|pin| {
        let next = pin.front().copied()?;
        pin.rotate_left(1);
        Some(next)
    })
}

struct Restore(VecDeque<(usize, usize)>);

impl Drop for Restore {
    fn drop(&mut self) {
        PIN.set(std::mem::take(&mut self.0));
    }
}
