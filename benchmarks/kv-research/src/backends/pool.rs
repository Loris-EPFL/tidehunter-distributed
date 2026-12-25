//! Connections of one client, one for each call in flight: a caller never
//! shares its connection, so a server can serve every caller's at once. A
//! server that binds a connection to one worker thread would otherwise run
//! one thread for the whole client.

use std::sync::{Mutex, PoisonError};

use tokio::sync::{Semaphore, SemaphorePermit};

/// At least the callers of the widest cell, so that none waits for another's
/// connection; the same number for every store whose client has connections.
pub(crate) const CONNECTIONS_PER_SERVER: usize = 64;

pub(crate) struct Pool<T> {
    free: Mutex<Vec<T>>,
    permits: Semaphore,
}

impl<T> Pool<T> {
    pub(crate) fn new(connections: Vec<T>) -> Self {
        let permits = Semaphore::new(connections.len());
        Self {
            free: Mutex::new(connections),
            permits,
        }
    }

    /// Borrow a connection that no other call holds, waiting for one if all do.
    pub(crate) async fn take(&self) -> Taken<'_, T> {
        let permit = self
            .permits
            .acquire()
            .await
            .expect("the pool's semaphore is never closed");
        // The lock covers one push or pop and cannot be left inconsistent.
        let connection = self
            .free
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
            .expect("a permit stands for a free connection");
        Taken {
            connection: Some(connection),
            pool: self,
            _permit: permit,
        }
    }
}

/// The borrowed connection; it returns to the pool when dropped, also when the
/// call is cancelled.
pub(crate) struct Taken<'a, T> {
    connection: Option<T>,
    pool: &'a Pool<T>,
    // Released after `drop` has returned the connection.
    _permit: SemaphorePermit<'a>,
}

impl<T> std::ops::Deref for Taken<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.connection.as_ref().expect("present until dropped")
    }
}

impl<T> Drop for Taken<'_, T> {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            self.pool
                .free
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(connection);
        }
    }
}

#[cfg(test)]
mod tests;
