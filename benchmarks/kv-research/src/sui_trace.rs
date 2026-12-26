//! Replay of a Sui mainnet object trace (`experiments/kv-comparison/
//! sui_trace_prepare.py`): the object versions are written in the frames of the
//! original checkpoints, then the recorded multi-gets are read with a number of
//! callers. The harness drives one open database over stdin, one JSON command a
//! line, and drops the owners' page cache between the commands of a cold cell.
//!
//! Every record has a key and a value derived from its number in the trace, so
//! each value read is checked byte for byte.

use crate::backend::{BackendResult, KvBackend};
use crate::backends;
use crate::config::BackendSpec;
use serde::Deserialize;
use std::io::{BufRead, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tidehunter::minibytes::Bytes;
use tokio::runtime::Handle;

const MAGIC: &[u8; 8] = b"SUITRC1\n";
/// Largest object of the trace is about 132 KB.
const MAX_VALUE: u32 = 4 * 1024 * 1024;
/// The value size and key count of the junk that rotates the WAL files and
/// keeps a write in flight while relocation runs.
const JUNK_VALUE: usize = 4096;
const JUNK_KEYS: u64 = 10_000;
/// Encoded bytes of one batch operation beside its value: key and lengths.
const OPERATION_BYTES: usize = 64;
/// Records of one batch that keeps a write in flight, and the pause after it.
const CHURN_RECORDS: usize = 4;
const CHURN_PAUSE: Duration = Duration::from_millis(10);
const CHURN_LOOK: Duration = Duration::from_secs(1);
/// Each reply is one line with this prefix: the engine writes to stdout too.
const REPLY: &str = "@sui ";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    backend: BackendSpec,
    trace: PathBuf,
    seed: u64,
    /// The database's batch limits: a longer checkpoint frame is split.
    max_batch_records: usize,
    max_batch_bytes: usize,
    /// The most callers a read command asks for.
    max_callers: usize,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Command {
    Load,
    Read {
        set: SetKind,
        callers: usize,
        millis: u64,
        /// Stop when every multi-get ran once, instead of beginning again.
        #[serde(default)]
        once: bool,
    },
    Junk {
        bytes: u64,
        writers: usize,
    },
    ChurnUntil {
        retired: u64,
        millis: u64,
    },
    Counters,
    Quit,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SetKind {
    /// The multi-gets as Sui issued them.
    Recorded,
    /// The same reads, dealt at random into multi-gets of the same sizes.
    Shuffled,
}

/// Value size per record, records per checkpoint frame, and the multi-gets as
/// record numbers.
#[derive(Debug, PartialEq)]
struct Trace {
    sizes: Vec<u32>,
    frames: Vec<u32>,
    /// `multiget_ends[i]` is the end of multi-get `i` in `reads`.
    multiget_ends: Vec<usize>,
    reads: Vec<u32>,
}

/// The next `count` words of `rest`.
fn take<'a>(rest: &mut &'a [u8], count: usize) -> Result<&'a [u8], String> {
    let length = count.checked_mul(4).ok_or("trace counts overflow a size")?;
    let (head, tail) = rest
        .split_at_checked(length)
        .ok_or("the trace is shorter than its counts")?;
    *rest = tail;
    Ok(head)
}

impl Trace {
    fn parse(bytes: &[u8]) -> Result<Self, String> {
        let mut rest = bytes.strip_prefix(MAGIC).ok_or("not a Sui trace")?;
        let header = words(take(&mut rest, 4)?);
        let sizes = words(take(&mut rest, header[0] as usize)?);
        let frames = words(take(&mut rest, header[1] as usize)?);
        let lengths = words(take(&mut rest, header[2] as usize)?);
        let reads = words(take(&mut rest, header[3] as usize)?);
        let records = sizes.len();
        if !rest.is_empty() {
            return Err("bytes follow the trace".into());
        }
        if sizes.iter().any(|&size| size == 0 || size > MAX_VALUE) {
            return Err("a record size is zero or too large".into());
        }
        if frames.iter().map(|&count| u64::from(count)).sum::<u64>() != records as u64 {
            return Err("the frames do not cover the records".into());
        }
        let mut end = 0usize;
        let mut multiget_ends = Vec::with_capacity(lengths.len());
        for &length in &lengths {
            if length == 0 {
                return Err("an empty multi-get".into());
            }
            end += length as usize;
            multiget_ends.push(end);
        }
        if end != reads.len() || reads.iter().any(|&record| record as usize >= records) {
            return Err("the multi-gets do not match the reads".into());
        }
        if multiget_ends.is_empty() {
            return Err("no multi-get".into());
        }
        Ok(Self {
            sizes,
            frames,
            multiget_ends,
            reads,
        })
    }

    fn multiget<'a>(&self, reads: &'a [u32], index: usize) -> &'a [u32] {
        let start = index
            .checked_sub(1)
            .map_or(0, |previous| self.multiget_ends[previous]);
        &reads[start..self.multiget_ends[index]]
    }

    /// The reads in a random order fixed by `seed`.
    fn shuffled(&self, seed: u64) -> Vec<u32> {
        let mut reads = self.reads.clone();
        for index in (1..reads.len()).rev() {
            let other = mix(seed ^ index as u64) % (index as u64 + 1);
            reads.swap(index, other as usize);
        }
        reads
    }
}

fn words(bytes: &[u8]) -> Vec<u32> {
    bytes
        .chunks_exact(4)
        .map(|word| u32::from_le_bytes([word[0], word[1], word[2], word[3]]))
        .collect()
}

/// SplitMix64.
fn mix(value: u64) -> u64 {
    let mut value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

/// The 32-byte key of a record: uniform, as object ids are.
fn key_of(seed: u64, record: u64) -> [u8; 32] {
    let mut key = [0; 32];
    for (part, bytes) in key.chunks_exact_mut(8).enumerate() {
        bytes.copy_from_slice(&mix(seed ^ (record * 4 + part as u64)).to_le_bytes());
    }
    key
}

/// The 8-byte words of a record's value.
fn value_words(seed: u64, record: u64) -> impl Iterator<Item = [u8; 8]> {
    let state = mix(!seed ^ record);
    (0u64..).map(move |index| mix(state ^ index).to_le_bytes())
}

fn value_of(seed: u64, record: u64, size: usize) -> Vec<u8> {
    let mut value = vec![0; size];
    for (bytes, word) in value.chunks_mut(8).zip(value_words(seed, record)) {
        bytes.copy_from_slice(&word[..bytes.len()]);
    }
    value
}

fn is_value_of(value: &[u8], seed: u64, record: u64, size: usize) -> bool {
    value.len() == size
        && value
            .chunks(8)
            .zip(value_words(seed, record))
            .all(|(bytes, word)| bytes == &word[..bytes.len()])
}

/// The batches of one frame: its records in order, each batch within the limits.
fn batches(sizes: &[u32], max_records: usize, max_bytes: usize) -> Vec<Range<usize>> {
    let mut found = Vec::new();
    let (mut start, mut bytes) = (0, 0);
    for (index, &size) in sizes.iter().enumerate() {
        let operation = size as usize + OPERATION_BYTES;
        if index > start && (index - start == max_records || bytes + operation > max_bytes) {
            found.push(start..index);
            start = index;
            bytes = 0;
        }
        bytes += operation;
    }
    if start < sizes.len() {
        found.push(start..sizes.len());
    }
    found
}

/// What one caller saw.
#[derive(Default)]
struct Tally {
    /// Nanoseconds of every multi-get, and of those with two values or more.
    all: Vec<u32>,
    batched: Vec<u32>,
    values: u64,
    value_bytes: u64,
    wrong: u64,
    missing: u64,
    errors: u64,
    first_problem: Option<String>,
}

impl Tally {
    fn merge(&mut self, other: Self) {
        self.all.extend(other.all);
        self.batched.extend(other.batched);
        self.values += other.values;
        self.value_bytes += other.value_bytes;
        self.wrong += other.wrong;
        self.missing += other.missing;
        self.errors += other.errors;
        if self.first_problem.is_none() {
            self.first_problem = other.first_problem;
        }
    }

    fn problem(&mut self, text: impl FnOnce() -> String) {
        if self.first_problem.is_none() {
            self.first_problem = Some(text());
        }
    }
}

struct Cell<'a> {
    trace: &'a Trace,
    reads: &'a [u32],
    seed: u64,
    once: bool,
    deadline: Instant,
    /// The next multi-get. Relaxed: it only deals out indices into data that
    /// does not change.
    next: AtomicUsize,
}

impl Cell<'_> {
    fn call<B: KvBackend>(&self, backend: &B, runtime: &Handle) -> Tally {
        let mut tally = Tally::default();
        let mut keys = Vec::new();
        let count = self.trace.multiget_ends.len();
        while Instant::now() < self.deadline {
            let next = self.next.fetch_add(1, Ordering::Relaxed);
            if self.once && next >= count {
                break;
            }
            let records = self.trace.multiget(self.reads, next % count);
            keys.clear();
            keys.extend(
                records
                    .iter()
                    .map(|&record| Bytes::from(key_of(self.seed, record.into()).to_vec())),
            );
            let started = Instant::now();
            let result = runtime.block_on(backend.get_many(&keys));
            let elapsed = u32::try_from(started.elapsed().as_nanos()).unwrap_or(u32::MAX);
            tally.all.push(elapsed);
            if records.len() > 1 {
                tally.batched.push(elapsed);
            }
            match result {
                Ok(values) if values.len() == records.len() => {
                    for (value, &record) in values.iter().zip(records) {
                        let size = self.trace.sizes[record as usize] as usize;
                        match value {
                            Some(value) if is_value_of(value, self.seed, record.into(), size) => {
                                tally.values += 1;
                                tally.value_bytes += size as u64;
                            }
                            Some(value) => {
                                tally.wrong += 1;
                                tally.problem(|| {
                                    format!(
                                        "record {record}: {} bytes read, {size} written, or other \
                                         contents",
                                        value.len()
                                    )
                                });
                            }
                            None => {
                                tally.missing += 1;
                                tally.problem(|| format!("record {record}: no value"));
                            }
                        }
                    }
                }
                Ok(values) => {
                    tally.wrong += records.len() as u64;
                    tally.problem(|| format!("{} values for {} keys", values.len(), records.len()));
                }
                Err(error) => {
                    tally.errors += 1;
                    tally.problem(|| error.to_string());
                }
            }
        }
        tally
    }
}

/// Nanosecond percentiles of the samples, which are sorted here.
fn latency(samples: &mut [u32]) -> serde_json::Value {
    samples.sort_unstable();
    let at = |per_thousand: usize| {
        (samples.len() * per_thousand)
            .div_ceil(1000)
            .checked_sub(1)
            .map(|index| samples[index])
    };
    let sum: u64 = samples.iter().map(|&sample| u64::from(sample)).sum();
    serde_json::json!({
        "count": samples.len(),
        "mean_ns": (!samples.is_empty()).then(|| sum / samples.len() as u64),
        "p50_ns": at(500),
        "p99_ns": at(990),
        "p999_ns": at(999),
        "max_ns": samples.last(),
    })
}

struct Replay<B> {
    backend: B,
    runtime: Handle,
    trace: Trace,
    shuffled: Vec<u32>,
    config: Config,
    junk_written: u64,
}

impl<B: KvBackend> Replay<B> {
    fn observe(&self) -> serde_json::Value {
        let observation = self
            .backend
            .read_observation()
            .unwrap_or_else(|error| serde_json::json!({"error": error.to_string()}));
        serde_json::json!({
            "observation": observation,
            "counters": self.backend.cell_counters(),
        })
    }

    fn counter(&self, name: &str) -> Option<f64> {
        self.backend.cell_counters()?.get(name)?.as_f64()
    }

    fn put(&self, records: impl Iterator<Item = (u64, usize)>) -> BackendResult<()> {
        let entries: Vec<(Bytes, Bytes)> = records
            .map(|(record, size)| {
                (
                    Bytes::from(key_of(self.config.seed, record).to_vec()),
                    Bytes::from(value_of(self.config.seed, record, size)),
                )
            })
            .collect();
        self.runtime.block_on(self.backend.put_batch(&entries))
    }

    /// Every record in trace order, one batch a checkpoint frame.
    fn load(&self) -> BackendResult<serde_json::Value> {
        let started = Instant::now();
        let (mut first, mut written, mut split) = (0usize, 0u64, 0u64);
        for &count in &self.trace.frames {
            let sizes = &self.trace.sizes[first..first + count as usize];
            let parts = batches(
                sizes,
                self.config.max_batch_records,
                self.config.max_batch_bytes,
            );
            split += u64::from(parts.len() > 1);
            written += parts.len() as u64;
            for part in parts {
                self.put(part.map(|index| ((first + index) as u64, sizes[index] as usize)))?;
            }
            first += count as usize;
        }
        Ok(serde_json::json!({
            "records": first,
            "frames": self.trace.frames.len(),
            "batches": written,
            "split_frames": split,
            "value_bytes": self.trace.sizes.iter().map(|&size| u64::from(size)).sum::<u64>(),
            "elapsed_ns": crate::duration_ns(started.elapsed()),
        }))
    }

    fn read(
        &mut self,
        set: SetKind,
        callers: usize,
        millis: u64,
        once: bool,
    ) -> BackendResult<serde_json::Value> {
        if callers == 0 || callers > self.config.max_callers {
            return Err(format!("callers must be 1..={}", self.config.max_callers).into());
        }
        if matches!(set, SetKind::Shuffled) && self.shuffled.is_empty() {
            self.shuffled = self.trace.shuffled(self.config.seed);
        }
        let reads = match set {
            SetKind::Recorded => &self.trace.reads,
            SetKind::Shuffled => &self.shuffled,
        };
        let before = self.observe();
        let started = Instant::now();
        let cell = Cell {
            trace: &self.trace,
            reads,
            seed: self.config.seed,
            once,
            deadline: started + Duration::from_millis(millis),
            next: AtomicUsize::new(0),
        };
        let (backend, runtime) = (&self.backend, &self.runtime);
        let mut tally = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..callers)
                .map(|_| scope.spawn(|| cell.call(backend, runtime)))
                .collect();
            let mut tally = Tally::default();
            for thread in threads {
                tally.merge(thread.join().map_err(|_| "a caller panicked")?);
            }
            BackendResult::Ok(tally)
        })?;
        let elapsed = crate::duration_ns(started.elapsed());
        let after = self.observe();
        Ok(serde_json::json!({
            "multigets": tally.all.len(),
            "whole_set": once && cell.next.into_inner() >= self.trace.multiget_ends.len(),
            "values": tally.values,
            "value_bytes": tally.value_bytes,
            "wrong": tally.wrong,
            "missing": tally.missing,
            "errors": tally.errors,
            "first_problem": tally.first_problem,
            "elapsed_ns": elapsed,
            "latency": latency(&mut tally.all),
            "latency_two_or_more": latency(&mut tally.batched),
            "before": before,
            "after": after,
        }))
    }

    /// Junk records of `count` in one batch, on the ids after the trace.
    fn junk_batch(&self, claimed: u64, count: usize) -> BackendResult<()> {
        let first = self.trace.sizes.len() as u64;
        self.put((0..count as u64).map(|index| (first + (claimed + index) % JUNK_KEYS, JUNK_VALUE)))
    }

    fn junk_records_per_batch(&self) -> usize {
        (self.config.max_batch_bytes / (JUNK_VALUE + OPERATION_BYTES))
            .min(self.config.max_batch_records)
            .max(1)
    }

    fn junk(&mut self, bytes: u64, writers: usize) -> BackendResult<serde_json::Value> {
        let per_batch = self.junk_records_per_batch();
        let records = bytes.div_ceil(JUNK_VALUE as u64);
        let next = AtomicU64::new(0);
        let started = Instant::now();
        let replay = &*self;
        std::thread::scope(|scope| {
            let threads: Vec<_> = (0..writers.max(1))
                .map(|_| {
                    scope.spawn(|| -> BackendResult<()> {
                        loop {
                            // Relaxed: it only counts out the records to write.
                            let claimed = next.fetch_add(per_batch as u64, Ordering::Relaxed);
                            if claimed >= records {
                                return Ok(());
                            }
                            replay.junk_batch(claimed, per_batch)?;
                        }
                    })
                })
                .collect();
            for thread in threads {
                thread.join().map_err(|_| "a writer panicked")??;
            }
            BackendResult::Ok(())
        })?;
        self.junk_written += records;
        Ok(serde_json::json!({
            "value_bytes": records * JUNK_VALUE as u64,
            "elapsed_ns": crate::duration_ns(started.elapsed()),
        }))
    }

    /// Keep one write under way until `retired` more WAL files are retired: a
    /// relocation pass of the frozen engine needs one to finish.
    fn churn_until(&mut self, retired: u64, millis: u64) -> BackendResult<serde_json::Value> {
        const NAME: &str = "wal_retired_files";
        let started = Instant::now();
        let before = self.observe();
        let start = self.counter(NAME).ok_or("no count of retired WAL files")?;
        let mut look = started + CHURN_LOOK;
        let mut claimed = self.junk_written;
        let mut reached = false;
        while !reached && started.elapsed() < Duration::from_millis(millis) {
            self.junk_batch(claimed, CHURN_RECORDS)?;
            claimed += CHURN_RECORDS as u64;
            std::thread::sleep(CHURN_PAUSE);
            if Instant::now() >= look {
                look += CHURN_LOOK;
                let found = self.counter(NAME).ok_or("no count of retired WAL files")?;
                reached = found - start >= retired as f64;
            }
        }
        self.junk_written = claimed;
        Ok(serde_json::json!({
            "reached": reached,
            "elapsed_ns": crate::duration_ns(started.elapsed()),
            "before": before,
            "after": self.observe(),
        }))
    }

    fn serve(mut self) -> BackendResult<()> {
        let mut output = std::io::stdout();
        let mut reply = |value: serde_json::Value| -> BackendResult<()> {
            writeln!(output, "{REPLY}{value}")?;
            output.flush()?;
            Ok(())
        };
        reply(serde_json::json!({
            "op": "open",
            "records": self.trace.sizes.len(),
            "multigets": self.trace.multiget_ends.len(),
            "reads": self.trace.reads.len(),
            "configuration": self.backend.info(),
        }))?;
        for line in std::io::stdin().lock().lines() {
            let line = line?;
            let command: Command = serde_json::from_str(&line)?;
            let (op, mut result) = match command {
                Command::Load => ("load", self.load()?),
                Command::Read {
                    set,
                    callers,
                    millis,
                    once,
                } => ("read", self.read(set, callers, millis, once)?),
                Command::Junk { bytes, writers } => ("junk", self.junk(bytes, writers)?),
                Command::ChurnUntil { retired, millis } => {
                    ("churn_until", self.churn_until(retired, millis)?)
                }
                Command::Counters => ("counters", self.observe()),
                Command::Quit => break,
            };
            result["op"] = op.into();
            reply(result)?;
        }
        let runtime = self.runtime.clone();
        runtime.block_on(self.backend.shutdown())?;
        reply(serde_json::json!({"op": "closed"}))
    }
}

fn replay<B: KvBackend>(
    backend: B,
    runtime: Handle,
    trace: Trace,
    config: Config,
) -> BackendResult<()> {
    Replay {
        backend,
        runtime,
        trace,
        shuffled: Vec::new(),
        config,
        junk_written: 0,
    }
    .serve()
}

/// `kv-research sui-trace --config FILE`: open the database, then run the
/// commands of stdin.
pub fn run(config: &Path) -> BackendResult<()> {
    let mut config: Config = serde_json::from_slice(&std::fs::read(config)?)?;
    let trace = Trace::parse(&std::fs::read(&config.trace)?)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let registry = prometheus::Registry::new();
    let handle = runtime.handle().clone();
    match config.backend.kind.as_str() {
        "native" => {
            backends::native::normalize_options(&mut config.backend.options)?;
            backends::validate_options("native", &config.backend.options)?;
            let mut backend =
                runtime.block_on(backends::native::open(&config.backend.options, &registry))?;
            backend.set_read_width(config.max_callers)?;
            replay(backend, handle, trace, config)
        }
        "tidehunter" => {
            backends::validate_options("tidehunter", &config.backend.options)?;
            let backend = runtime.block_on(backends::tidehunter::open(
                &config.backend.options,
                &registry,
            ))?;
            replay(backend, handle, trace, config)
        }
        other => Err(format!("sui-trace runs tidehunter or native, not {other}").into()),
    }
}

#[cfg(test)]
mod tests;
