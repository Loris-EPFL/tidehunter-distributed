//! 3FS through its KVCache library (branch `vnext`), over the C interface of
//! `threefs_shim.cpp`.
//!
//! The library's calls are synchronous. The runner issues each operation on a
//! dedicated worker thread, so a call blocks that thread and nothing else, like
//! the other blocking adapters; a deadline is the library's own.
//!
//! A batch is one library call: every value is written or read by itself, and
//! one failure fails the call. A value is copied once into registered memory on
//! a write and once out of it on a read.

use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::io;
use std::ptr::NonNull;

use serde::Deserialize;
use serde_json::json;
use tidehunter::minibytes::Bytes;

use crate::backend::{BackendInfo, BackendResult, BatchAtomicity, KvBackend};

/// The 3FS commit the library is built from.
pub const COMMIT: &str = "20e7166e210ee281e4a9994f148545c1e6a21006";
const ERROR_BYTES: usize = 512;

#[repr(C)]
struct Handle {
    _private: [u8; 0],
}

#[repr(C)]
#[derive(Clone, Copy)]
struct Slice {
    data: *const u8,
    length: usize,
}

impl Slice {
    fn of(bytes: &[u8]) -> Self {
        Self {
            data: bytes.as_ptr(),
            length: bytes.len(),
        }
    }
}

type Found = unsafe extern "C" fn(*mut c_void, usize, *const u8, usize);

unsafe extern "C" {
    fn th_3fs_open(
        launcher: *const c_char,
        table: *const c_char,
        max_value: usize,
        batch: usize,
        error: *mut c_char,
        capacity: usize,
    ) -> *mut Handle;
    fn th_3fs_write(
        handle: *mut Handle,
        count: usize,
        keys: *const Slice,
        values: *const Slice,
        timeout_us: u64,
        error: *mut c_char,
        capacity: usize,
    ) -> c_int;
    fn th_3fs_read(
        handle: *mut Handle,
        count: usize,
        keys: *const Slice,
        timeout_us: u64,
        found: Found,
        context: *mut c_void,
        error: *mut c_char,
        capacity: usize,
    ) -> c_int;
    fn th_3fs_remove(
        handle: *mut Handle,
        key: Slice,
        timeout_us: u64,
        error: *mut c_char,
        capacity: usize,
    ) -> c_int;
    fn th_3fs_close(handle: *mut Handle);
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    /// The launcher file: cluster id, RDMA devices, management address.
    launcher: String,
    table: String,
    max_value_bytes: usize,
    max_batch: usize,
    request_timeout_ms: u64,
    required_replication_factor: usize,
    /// The servers' settings as the lifecycle set them; recorded, not observed.
    #[serde(default)]
    server_settings: serde_json::Value,
}

impl Options {
    fn parse(value: &serde_json::Value) -> BackendResult<Self> {
        let options = Self::deserialize(value)?;
        if options.launcher.is_empty() || options.table.is_empty() {
            return Err(invalid("launcher and table must be given"));
        }
        if options.required_replication_factor != 1 {
            return Err(invalid("required_replication_factor must be 1"));
        }
        if !(1..=4 << 20).contains(&options.max_value_bytes)
            || !(1..=1024).contains(&options.max_batch)
            || options.request_timeout_ms == 0
        {
            return Err(invalid(
                "max_value_bytes (up to 4 MiB), max_batch (up to 1024) and request_timeout_ms must be positive",
            ));
        }
        Ok(options)
    }
}

pub fn validate_options(value: &serde_json::Value) -> BackendResult<()> {
    Options::parse(value).map(|_| ())
}

fn invalid(message: &str) -> Box<dyn std::error::Error + Send + Sync> {
    io::Error::new(io::ErrorKind::InvalidData, message.to_owned()).into()
}

/// The message the shim left in `buffer`.
fn failure(buffer: &[u8; ERROR_BYTES]) -> Box<dyn std::error::Error + Send + Sync> {
    let message = CStr::from_bytes_until_nul(buffer)
        .map_or_else(|_| "unreadable error".into(), CStr::to_string_lossy);
    io::Error::other(format!("3FS: {message}")).into()
}

/// Run one shim call that reports through an error buffer.
fn call(run: impl FnOnce(*mut c_char, usize) -> c_int) -> BackendResult<()> {
    let mut error = [0; ERROR_BYTES];
    if run(error.as_mut_ptr().cast(), error.len()) == 0 {
        Ok(())
    } else {
        Err(failure(&error))
    }
}

/// Copies one found value while the library's buffer is valid.
///
/// # Safety
/// `context` must be the `&mut Vec<Option<Bytes>>` of the running read, and
/// `data` must point to `length` initialized bytes.
unsafe extern "C" fn keep(context: *mut c_void, index: usize, data: *const u8, length: usize) {
    // SAFETY: the contract above; the shim calls back on the reading thread
    // only, before `th_3fs_read` returns, so the borrow is exclusive.
    let values = unsafe { &mut *context.cast::<Vec<Option<Bytes>>>() };
    // SAFETY: `data` points to `length` bytes the library just wrote.
    let value = unsafe { std::slice::from_raw_parts(data, length) };
    if let Some(slot) = values.get_mut(index) {
        *slot = Some(Bytes::from(value.to_vec()));
    }
}

pub struct ThreeFsBackend {
    handle: NonNull<Handle>,
    timeout_us: u64,
    info: BackendInfo,
}

// SAFETY: every shim function but `th_3fs_close` may run on any thread at once:
// the region pool is guarded by a mutex, and the library's synchronous calls
// hand the work to its own executors. `close` runs in `Drop`, which owns `self`.
unsafe impl Send for ThreeFsBackend {}
// SAFETY: as above.
unsafe impl Sync for ThreeFsBackend {}

impl Drop for ThreeFsBackend {
    fn drop(&mut self) {
        // SAFETY: `handle` came from `th_3fs_open` and no call borrows it.
        unsafe { th_3fs_close(self.handle.as_ptr()) }
    }
}

impl ThreeFsBackend {
    pub fn open(value: &serde_json::Value) -> BackendResult<Self> {
        let options = Options::parse(value)?;
        let launcher = CString::new(options.launcher.as_str())?;
        let table = CString::new(options.table.as_str())?;
        let mut error = [0; ERROR_BYTES];
        // SAFETY: both strings are NUL terminated and the buffer has the
        // given length.
        let handle = unsafe {
            th_3fs_open(
                launcher.as_ptr(),
                table.as_ptr(),
                options.max_value_bytes,
                options.max_batch,
                error.as_mut_ptr().cast(),
                error.len(),
            )
        };
        let handle = NonNull::new(handle).ok_or_else(|| failure(&error))?;
        let info = BackendInfo {
            name: "3fs".into(),
            server_version: COMMIT.into(),
            client_version: "3FS KvCacheLib (MIT), same commit".into(),
            acknowledgement: "reply after the chunk is written to the device with direct IO and its metadata is in RocksDB; whether the metadata log is synced first is the server setting sync_when_write".into(),
            consistency: "chain replication; one copy per chain".into(),
            replication_factor: options.required_replication_factor,
            measurement_boundary: "synchronous library call over RDMA through materialized responses".into(),
            get_many_strategy: "one library read call; not atomic".into(),
            batch_atomicity: BatchAtomicity::Independent,
            topology: json!({"table": options.table}),
            configuration: json!({
                "max_value_bytes": options.max_value_bytes,
                "max_batch": options.max_batch,
                "request_timeout_ms": options.request_timeout_ms,
                "reads_update_access_time": false,
                "server_settings_declared": options.server_settings,
            }),
        };
        Ok(Self {
            handle,
            timeout_us: options.request_timeout_ms.saturating_mul(1000),
            info,
        })
    }

    fn read(&self, keys: &[Slice]) -> BackendResult<Vec<Option<Bytes>>> {
        let mut values: Vec<Option<Bytes>> = vec![None; keys.len()];
        call(|error, capacity| {
            // SAFETY: `keys` points into buffers the caller keeps alive over
            // the call, and `values` is what `keep` expects.
            unsafe {
                th_3fs_read(
                    self.handle.as_ptr(),
                    keys.len(),
                    keys.as_ptr(),
                    self.timeout_us,
                    keep,
                    (&raw mut values).cast(),
                    error,
                    capacity,
                )
            }
        })?;
        Ok(values)
    }

    fn write(&self, keys: &[Slice], values: &[Slice]) -> BackendResult<()> {
        call(|error, capacity| {
            // SAFETY: both arrays have `keys.len()` entries over buffers the
            // caller keeps alive over the call.
            unsafe {
                th_3fs_write(
                    self.handle.as_ptr(),
                    keys.len(),
                    keys.as_ptr(),
                    values.as_ptr(),
                    self.timeout_us,
                    error,
                    capacity,
                )
            }
        })
    }
}

impl KvBackend for ThreeFsBackend {
    fn info(&self) -> BackendInfo {
        self.info.clone()
    }

    async fn get(&self, key: &[u8]) -> BackendResult<Option<Bytes>> {
        Ok(self.read(&[Slice::of(key)])?.pop().flatten())
    }

    async fn put(&self, key: Bytes, value: Bytes) -> BackendResult<()> {
        self.write(&[Slice::of(&key)], &[Slice::of(&value)])
    }

    async fn delete(&self, key: Bytes) -> BackendResult<()> {
        call(|error, capacity| {
            // SAFETY: `key` lives over the call.
            unsafe {
                th_3fs_remove(
                    self.handle.as_ptr(),
                    Slice::of(&key),
                    self.timeout_us,
                    error,
                    capacity,
                )
            }
        })
    }

    async fn get_many(&self, keys: &[Bytes]) -> BackendResult<Vec<Option<Bytes>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        // Raw pointers must not live across an await; there is none here.
        let keys: Vec<Slice> = keys.iter().map(|key| Slice::of(key)).collect();
        self.read(&keys)
    }

    async fn put_batch(&self, entries: &[(Bytes, Bytes)]) -> BackendResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let (keys, values): (Vec<Slice>, Vec<Slice>) = entries
            .iter()
            .map(|(key, value)| (Slice::of(key), Slice::of(value)))
            .unzip();
        self.write(&keys, &values)
    }
}

#[cfg(test)]
mod tests;
