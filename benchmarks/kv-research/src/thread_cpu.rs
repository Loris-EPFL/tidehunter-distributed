//! Per-thread CPU evidence for the measurement window.
//!
//! The runner joins its client and worker threads inside the measured phase, so
//! a host sampler of `/proc/<pid>/task` loses exactly the threads that burned
//! the CPU. Each harness thread therefore records its own cumulative CPU from
//! `/proc/self/task/<tid>/stat` just before it exits, and the boundary sweep
//! covers the long-lived engine threads by a start-to-end delta of the same
//! counters. The two sources are disjoint: a thread recorded at exit is absent
//! from the end sweep, and a thread present at both boundaries reports only its
//! delta.
//!
//! The counters are `utime + stime` in clock ticks (`_SC_CLK_TCK`, 100 on every
//! supported kernel), the same quantity the host sampler and the cgroup bracket
//! use, so the shares stay comparable.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// One `/proc/.../stat` sample: the fields the attribution needs.
#[derive(Clone)]
struct ThreadSample {
    tid: u32,
    name: String,
    utime: u64,
    stime: u64,
}

impl ThreadSample {
    fn ticks(&self) -> u64 {
        self.utime.saturating_add(self.stime)
    }
}

/// The window start: every live thread and the process-wide total.
#[derive(Default)]
struct WindowStart {
    threads: Vec<ThreadSample>,
    process: Option<ThreadSample>,
}

#[derive(Default)]
pub(crate) struct ThreadCpuRecorder {
    /// True between `open` and `close`; an exiting thread samples itself only
    /// while it is set, so threads from other phases cost one load.
    open: AtomicBool,
    start: Mutex<WindowStart>,
    /// Threads that recorded themselves at exit while the window was open.
    exited: Mutex<Vec<ThreadSample>>,
    /// Client-shard pools created inside the window, split by dispatch mode.
    direct_pools: AtomicU64,
    worker_pools: AtomicU64,
}

fn clock_ticks_per_second() -> u64 {
    // SAFETY: `sysconf` reads one process-wide constant and has no preconditions.
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    // A non-positive return means the constant is unavailable; Linux always
    // reports 100, which keeps the conversion defined instead of dividing by 0.
    u64::try_from(ticks)
        .ok()
        .filter(|ticks| *ticks > 0)
        .unwrap_or(100)
}

/// Split one `/proc/<pid>/stat` line into the sample fields.
///
/// The command name is the only field that may contain a space or a closing
/// parenthesis, so the parse starts after the last `)` and counts from the
/// `state` field (field 3). `utime` is field 14 and `stime` field 15.
fn parse_stat(content: &str) -> Option<ThreadSample> {
    let open = content.find('(')?;
    let close = content.rfind(')')?;
    let tid = content[..open].trim().parse().ok()?;
    let name = content[open + 1..close].to_owned();
    let mut fields = content[close + 1..].split_whitespace();
    let utime = fields.nth(11)?.parse().ok()?;
    let stime = fields.next()?.parse().ok()?;
    Some(ThreadSample {
        tid,
        name,
        utime,
        stime,
    })
}

fn read_tid(tid: u32) -> Option<ThreadSample> {
    let content = std::fs::read_to_string(format!("/proc/self/task/{tid}/stat")).ok()?;
    parse_stat(&content)
}

fn read_process() -> Option<ThreadSample> {
    let content = std::fs::read_to_string("/proc/self/stat").ok()?;
    parse_stat(&content)
}

fn current_tid() -> Option<u32> {
    // SAFETY: `gettid` has no arguments and no failure mode beyond a negative
    // errno value, which the conversion rejects.
    let tid = unsafe { libc::syscall(libc::SYS_gettid) };
    u32::try_from(tid).ok()
}

/// Sample every thread of this process.
fn sweep() -> Vec<ThreadSample> {
    let Ok(entries) = std::fs::read_dir("/proc/self/task") else {
        return Vec::new();
    };
    entries
        .filter_map(Result::ok)
        .filter_map(|entry| entry.file_name().to_string_lossy().parse::<u32>().ok())
        .filter_map(read_tid)
        .collect()
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    // A poisoned list comes from a panic in an unrelated thread while it pushed
    // its own sample; the diagnosis is still readable, so keep using it.
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

impl ThreadCpuRecorder {
    /// Start a window. Call it before the measured phase creates its threads.
    pub(crate) fn open(&self) {
        {
            let mut start = lock(&self.start);
            start.threads.clear();
            start.threads.extend(sweep());
            start.process = read_process();
        }
        lock(&self.exited).clear();
        self.direct_pools.store(0, Ordering::Relaxed);
        self.worker_pools.store(0, Ordering::Relaxed);
        self.open.store(true, Ordering::Release);
    }

    /// Record how one client-shard pool was created inside the window.
    pub(crate) fn note_pool(&self, direct: bool) {
        if !self.open.load(Ordering::Acquire) {
            return;
        }
        let counter = if direct {
            &self.direct_pools
        } else {
            &self.worker_pools
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Record the calling thread's cumulative CPU if a window is open.
    ///
    /// Called once when a harness thread exits, so it allocates two strings at
    /// most; a thread that exits outside the window pays one relaxed load.
    pub(crate) fn record_current_thread_exit(&self) {
        if !self.open.load(Ordering::Acquire) {
            return;
        }
        let Some(tid) = current_tid() else {
            return;
        };
        let Some(sample) = read_tid(tid) else {
            return;
        };
        lock(&self.exited).push(sample);
    }

    /// Close the window and render the per-thread table.
    pub(crate) fn close(&self) -> serde_json::Value {
        self.open.store(false, Ordering::Release);
        let ticks_per_second = clock_ticks_per_second();
        let (start_threads, start_process) = {
            let start = lock(&self.start);
            (start.threads.clone(), start.process.clone())
        };
        let exited = lock(&self.exited).clone();
        let end = sweep();
        let start_ticks = |tid: u32| {
            start_threads
                .iter()
                .find(|row| row.tid == tid)
                .map(ThreadSample::ticks)
        };
        let mut rows = Vec::with_capacity(exited.len() + end.len());
        // A thread that exited before the close keeps its own last sample. A
        // thread that was already running when the window opened spends only the
        // remainder of its life in it, so subtract that start sample.
        for sample in &exited {
            let base = start_ticks(sample.tid).unwrap_or(0);
            rows.push(thread_row(
                sample,
                sample.ticks().saturating_sub(base),
                "thread_exit",
            ));
        }
        for sample in &end {
            let ticks = match start_ticks(sample.tid) {
                Some(base) => sample.ticks().saturating_sub(base),
                None => sample.ticks(),
            };
            rows.push(thread_row(sample, ticks, "boundary"));
        }
        let process = match (start_process, read_process()) {
            (Some(start), Some(end)) => serde_json::json!({
                "available": true,
                "utime_ticks": end.utime.saturating_sub(start.utime),
                "stime_ticks": end.stime.saturating_sub(start.stime),
                "cpu_ticks": end.ticks().saturating_sub(start.ticks()),
            }),
            _ => {
                serde_json::json!({"available": false, "reason": "/proc/self/stat unavailable at a boundary"})
            }
        };
        let attributed: u64 = rows
            .iter()
            .filter_map(|row| row.get("cpu_ticks").and_then(serde_json::Value::as_u64))
            .fold(0, u64::saturating_add);
        let process_ticks = process
            .get("cpu_ticks")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        serde_json::json!({
            "schema_version": 1,
            "scope": "measurement_window",
            "phase": "measurement",
            "source": "in_process",
            "method": "each harness thread samples /proc/self/task/<tid>/stat at exit; surviving threads are sampled at the window start and end and reported as a delta",
            "clock_ticks_per_second": ticks_per_second,
            "dispatch": {
                "direct_pools": self.direct_pools.load(Ordering::Relaxed),
                "worker_pools": self.worker_pools.load(Ordering::Relaxed),
                "scope": "one pool per client shard created inside the window; a direct pool issues each call on its dispatch thread",
            },
            "process": process,
            "attributed": {
                "cpu_ticks": attributed,
                "cpu_seconds": ticks_to_seconds(attributed, ticks_per_second),
                "threads": rows.len(),
            },
            "unattributed": {
                "cpu_ticks": process_ticks.saturating_sub(attributed),
                "cpu_seconds": ticks_to_seconds(process_ticks.saturating_sub(attributed), ticks_per_second),
            },
            "threads": rows,
            "limitations": [
                "CPU time is utime+stime in clock ticks; a thread that exits before the end sweep is covered only by its own exit sample.",
                "The clock tick is 10 ms, so a thread below one tick reports zero.",
                "Guest time is included in stime, so a virtualized runner adds guest CPU to the thread that executed it.",
            ],
        })
    }
}

fn thread_row(sample: &ThreadSample, ticks: u64, sampled: &str) -> serde_json::Value {
    serde_json::json!({
        "tid": sample.tid,
        "name": sample.name,
        "cpu_ticks": ticks,
        "utime_ticks": sample.utime,
        "stime_ticks": sample.stime,
        "sampled": sampled,
    })
}

fn ticks_to_seconds(ticks: u64, ticks_per_second: u64) -> f64 {
    ticks as f64 / ticks_per_second as f64
}

#[cfg(test)]
mod tests;
