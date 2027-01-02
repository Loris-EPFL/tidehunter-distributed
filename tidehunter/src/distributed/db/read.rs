//! Point and batched reads of either backend.

use super::*;
use crate::distributed::storage::LocalDbError;

/// The remote batch read: one batched owner fetch. The
/// caller records the engine op metric.
fn remote_multi_get<K: AsRef<[u8]>>(
    remote: &Remote,
    ks: KeySpace,
    keys: &[K],
) -> Vec<Result<Option<Bytes>>> {
    // An empty page has nothing to resolve and no owner to contact: answer it
    // before the output vector exists.
    if keys.is_empty() {
        return Vec::new();
    }
    // One call for any key count: the table pages internally at the value
    // reader's bounded window, so no separate large-read path exists.
    match remote.db.get_many(ks, keys) {
        Ok(values) => values
            .into_iter()
            .map(|value| value.map_err(|e| call_error(&remote.db, e)))
            .collect(),
        Err(e) => page_error(remote, keys.len(), e),
    }
}

/// Presence page without the value-cache refill of
/// `remote_multi_get`.
fn remote_contains_many<K: AsRef<[u8]>>(
    remote: &Remote,
    ks: KeySpace,
    keys: &[K],
) -> Vec<Result<bool>> {
    if keys.is_empty() {
        return Vec::new();
    }
    match remote.db.contains_many(ks, keys) {
        Ok(values) => values
            .into_iter()
            .map(|value| value.map_err(|e| call_error(&remote.db, e)))
            .collect(),
        Err(e) => page_error(remote, keys.len(), e),
    }
}

/// The error of a failed page in each of its `slots`.
fn page_error<T>(remote: &Remote, slots: usize, e: LocalDbError) -> Vec<Result<T>> {
    let e = remote.db.after_fail_stop(e);
    (0..slots).map(|_| Err(remote_error_copy(&e))).collect()
}

impl Db {
    /// The value of `key`, as native's `get`.
    pub fn get(&self, ks: KeySpace, key: &[u8]) -> Result<Option<Bytes>> {
        self.read_calls.fetch_add(1, Ordering::Relaxed);
        self.read_keys.fetch_add(1, Ordering::Relaxed);
        match &self.backend {
            Backend::Native(db) => db.get(ks, key),
            Backend::Remote(remote) => {
                let _timer = self
                    .engine_ops
                    .as_ref()
                    .map(|metrics| metrics.get_timer(ks));
                remote
                    .db
                    .get(ks, key)
                    .map_err(|e| call_error(&remote.db, e))
            }
        }
    }
    /// Whether `key` is present, as native's `exists`.
    pub fn exists(&self, ks: KeySpace, key: &[u8]) -> Result<bool> {
        self.read_calls.fetch_add(1, Ordering::Relaxed);
        self.read_keys.fetch_add(1, Ordering::Relaxed);
        match &self.backend {
            Backend::Native(db) => db.exists(ks, key),
            Backend::Remote(remote) => {
                let _timer = self
                    .engine_ops
                    .as_ref()
                    .map(|metrics| metrics.exists_timer(ks));
                remote
                    .db
                    .contains(ks, key)
                    .map_err(|e| call_error(&remote.db, e))
            }
        }
    }
    /// [`Self::get`] of every key, answered in caller order. A remote database
    /// reads the values of one owner together.
    pub fn multi_get<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
    ) -> Vec<Result<Option<Bytes>>> {
        // Callers issue empty pages during catch-up. They are not a read: skip
        // the counters and the vector of results.
        if keys.is_empty() {
            return Vec::new();
        }
        self.read_calls.fetch_add(1, Ordering::Relaxed);
        self.read_keys
            .fetch_add(keys.len() as u64, Ordering::Relaxed);
        let remote = match &self.backend {
            Backend::Native(db) => {
                return keys.iter().map(|key| db.get(ks, key.as_ref())).collect();
            }
            Backend::Remote(remote) => remote,
        };
        let began = Instant::now();
        let output = remote_multi_get(remote, ks, keys);
        if let Some(metrics) = &self.engine_ops {
            metrics.observe_gets(ks, keys.len(), began.elapsed().as_micros());
        }
        output
    }
    /// [`Self::exists`] of every key, answered in caller order.
    pub fn multi_exists(&self, ks: KeySpace, keys: &[Vec<u8>]) -> Vec<Result<bool>> {
        // As `multi_get`: an empty page is not a call and has no keys to
        // count.
        if keys.is_empty() {
            return Vec::new();
        }
        self.read_calls.fetch_add(1, Ordering::Relaxed);
        self.read_keys
            .fetch_add(keys.len() as u64, Ordering::Relaxed);
        if self.shape.ks(ks).need_check_index_key()
            && let Backend::Remote(remote) = &self.backend
        {
            let began = Instant::now();
            let values = remote_contains_many(remote, ks, keys);
            if let Some(metrics) = &self.engine_ops {
                metrics.observe_exists(ks, keys.len(), began.elapsed().as_micros());
            }
            return values;
        }
        match &self.backend {
            Backend::Native(db) => keys.iter().map(|key| db.exists(ks, key)).collect(),
            Backend::Remote(remote) => keys
                .iter()
                .map(|key| {
                    let _timer = self
                        .engine_ops
                        .as_ref()
                        .map(|metrics| metrics.exists_timer(ks));
                    remote
                        .db
                        .contains(ks, key)
                        .map_err(|e| call_error(&remote.db, e))
                })
                .collect(),
        }
    }
}
