//! The Python class LMCache's `native_plugin` adapter loads.
//!
//! Buffers are taken and released with the interpreter attached: a submit
//! exports them, they travel with their job, and `drain_completions`, `close`
//! or the drop of the connector gets them back and drops them. Worker threads
//! never touch Python.

use pyo3::buffer::PyUntypedBuffer;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::intern;
use pyo3::prelude::*;
use std::path::PathBuf;
use std::sync::{Mutex, PoisonError};

use crate::connector::{Completion, Connector, HostBuffer, Op, Options};
use crate::engine::EngineStore;

struct Buffer(PyUntypedBuffer);

// SAFETY: only C-contiguous buffers are accepted, so `buf_ptr` covers
// `len_bytes` contiguous bytes. The export keeps the Python object alive, but
// that is not what keeps the memory: LMCache's views are ctypes overlays on its
// L1 buffer, and the export holds only the overlay. LMCache keeps the memory
// and keeps others off it: an L1 object stays locked until the completion (the
// lock expires after `write_ttl_seconds`, 600, or `read_ttl_seconds`, 300, so a
// job must end within that), and at shutdown it calls the adapter's `close`
// first and leaves L1 allocated if that raises (`storage_manager.py`, `close`).
unsafe impl HostBuffer for Buffer {
    fn ptr(&self) -> *mut u8 {
        self.0.buf_ptr().cast()
    }

    fn len(&self) -> usize {
        self.0.len_bytes()
    }

    fn writable(&self) -> bool {
        !self.0.readonly()
    }
}

fn with_buffers(
    keys: Vec<String>,
    views: Vec<Bound<'_, PyAny>>,
) -> PyResult<Vec<(String, Buffer)>> {
    if keys.len() != views.len() {
        return Err(PyValueError::new_err(format!(
            "{} keys and {} buffers",
            keys.len(),
            views.len()
        )));
    }
    keys.into_iter()
        .zip(views)
        .map(|(key, view)| {
            let buffer = PyUntypedBuffer::get(&view)?;
            if !buffer.is_c_contiguous() {
                return Err(PyValueError::new_err("a buffer is not contiguous"));
            }
            Ok((key, Buffer(buffer)))
        })
        .collect()
}

/// One entry of `drain_completions`: id, ok, error text, per key results.
type Done = (u64, bool, String, Vec<bool>);

#[pyclass]
struct TideHunterConnector {
    /// `None` after `close`. Held only for calls that neither block nor attach
    /// to the interpreter.
    inner: Mutex<Option<Connector<EngineStore, Buffer>>>,
}

impl Drop for TideHunterConnector {
    /// A connector that was not closed: without this, the queued requests
    /// would finish while every Python thread waits, and the database would
    /// not be closed.
    fn drop(&mut self) {
        let inner = self.inner.get_mut().unwrap_or_else(PoisonError::into_inner);
        let Some(connector) = inner.take() else {
            return;
        };
        Python::attach(|py| {
            if let Err(error) = shut_down(py, connector) {
                PyRuntimeError::new_err(error).write_unraisable(py, None);
            }
        });
    }
}

impl TideHunterConnector {
    fn with<T>(&self, call: impl FnOnce(&Connector<EngineStore, Buffer>) -> T) -> PyResult<T> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(call)
            .ok_or_else(|| PyRuntimeError::new_err("the connector is closed"))
    }
}

/// LMCache's adapter reads only the flags, so the error text is logged here.
/// A failing log call must not lose completions that are already taken from
/// the connector: its error goes to `sys.unraisablehook`.
fn report(py: Python<'_>, completion: &Completion<Buffer>) {
    let Some(error) = &completion.error else {
        return;
    };
    let logged = py
        .import(intern!(py, "logging"))
        .and_then(|logging| {
            logging.call_method1(
                intern!(py, "getLogger"),
                (intern!(py, "tidehunter_lmcache"),),
            )
        })
        .and_then(|logger| {
            logger.call_method1(
                intern!(py, "error"),
                ("request %d: %s", completion.id, error),
            )
        });
    if let Err(cause) = logged {
        cause.write_unraisable(py, None);
    }
}

/// Finishes the queued requests and closes the database with the interpreter
/// detached, then releases the buffers.
fn shut_down(py: Python<'_>, connector: Connector<EngineStore, Buffer>) -> Result<(), String> {
    let (done, closed) = py.detach(|| connector.close());
    for completion in &done {
        report(py, completion);
    }
    closed
}

#[pymethods]
impl TideHunterConnector {
    /// Either `database_dir` and `remote_config` (distributed engine) or
    /// `native_path` (single-node engine in this process).
    #[new]
    #[pyo3(signature = (database_dir=None, remote_config=None, native_path=None, workers=4,
        queue_depth=1024, chunk_bytes=67_108_864, reclaim_after_deletes=1024))]
    #[allow(clippy::too_many_arguments, reason = "the adapter_params of LMCache")]
    fn new(
        py: Python<'_>,
        database_dir: Option<PathBuf>,
        remote_config: Option<PathBuf>,
        native_path: Option<PathBuf>,
        workers: usize,
        queue_depth: usize,
        chunk_bytes: usize,
        reclaim_after_deletes: usize,
    ) -> PyResult<Self> {
        let connector = py.detach(|| {
            let (store, limit) = match (database_dir, remote_config, native_path) {
                (Some(directory), Some(config), None) => {
                    EngineStore::open_remote(&directory, &config)
                }
                (None, None, Some(directory)) => EngineStore::open_native(&directory),
                _ => Err("give database_dir and remote_config, or native_path".to_owned()),
            }
            .map_err(PyRuntimeError::new_err)?;
            Connector::new(
                store,
                Options {
                    workers,
                    queue_depth,
                    chunk_bytes,
                    batch_bytes: limit.bytes,
                    batch_operations: limit.operations,
                    reclaim_after_deletes,
                },
            )
            .map_err(PyErr::from)
        })?;
        Ok(Self {
            inner: Mutex::new(Some(connector)),
        })
    }

    fn event_fd(&self) -> PyResult<i32> {
        self.with(Connector::event_fd)
    }

    fn submit_batch_set(&self, keys: Vec<String>, views: Vec<Bound<'_, PyAny>>) -> PyResult<u64> {
        let entries = with_buffers(keys, views)?;
        self.with(|connector| connector.submit(Op::Set(entries)))
    }

    fn submit_batch_get(&self, keys: Vec<String>, views: Vec<Bound<'_, PyAny>>) -> PyResult<u64> {
        let entries = with_buffers(keys, views)?;
        self.with(|connector| connector.submit(Op::Get(entries)))
    }

    fn submit_batch_exists(&self, keys: Vec<String>) -> PyResult<u64> {
        self.with(|connector| connector.submit(Op::Exists(keys)))
    }

    fn submit_batch_delete(&self, keys: Vec<String>) -> PyResult<u64> {
        self.with(|connector| connector.submit(Op::Delete(keys)))
    }

    /// Every finished request. The buffers of those requests are released here.
    fn drain_completions(&self, py: Python<'_>) -> PyResult<Vec<Done>> {
        let done = self.with(Connector::drain)?;
        Ok(done
            .into_iter()
            .map(|completion| {
                report(py, &completion);
                (
                    completion.id,
                    completion.error.is_none(),
                    completion.error.unwrap_or_default(),
                    completion.results,
                )
            })
            .collect())
    }

    /// Finishes the queued requests and closes the database. A second call
    /// does nothing.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let connector = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(connector) = connector else {
            return Ok(());
        };
        shut_down(py, connector).map_err(PyRuntimeError::new_err)
    }
}

#[pymodule]
fn tidehunter_lmcache(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<TideHunterConnector>()
}
