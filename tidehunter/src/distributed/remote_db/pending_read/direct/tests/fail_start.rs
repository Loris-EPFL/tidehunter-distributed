//! Fails a construction on this thread after some actors started.

use super::super::{Arc, Client, LocalDbError, Mutex};
use std::cell::RefCell;
use std::sync::Weak;

/// The owner to fail at, and the control clients taken until then.
type Armed = Option<(usize, Vec<Weak<Mutex<Client>>>)>;

std::thread_local! {
    static ARMED: RefCell<Armed> = const { RefCell::new(None) };
}

/// Fail at owner `node`.
pub(in super::super::super) fn arm(node: usize) {
    ARMED.set(Some((node, Vec::new())));
}

/// The control clients the failed construction had taken.
pub(in super::super::super) fn clients() -> Vec<Weak<Mutex<Client>>> {
    ARMED.take().map_or_else(Vec::new, |(_, clients)| clients)
}

pub(in super::super) fn check(
    node: usize,
    client: &Arc<Mutex<Client>>,
) -> Result<(), LocalDbError> {
    ARMED.with_borrow_mut(|armed| match armed {
        Some((fail_at, clients)) => {
            clients.push(Arc::downgrade(client));
            if node == *fail_at {
                return Err(LocalDbError::new("injected construction failure"));
            }
            Ok(())
        }
        None => Ok(()),
    })
}
