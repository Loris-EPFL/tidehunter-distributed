//! Batched paper-client calls: size bounds, owner frame-cap checks, distinct
//! key selection and the machine-readable phase result line.
//!
//! The owner frame geometry replicated here mirrors the engine:
//! `CompleteBatch` header 96 bytes and member header 8 bytes plus the native
//! `WalEntry::Record` length `4 + key + value` (`distributed/codec.rs`,
//! `db.rs` `record_len`), wrapped in a group of 16 header bytes plus an
//! 8-byte-aligned member (`distributed/group.rs`). The frame cap is the
//! block-rounded group bound used by `distributed/group/packed.rs`'s
//! `max_frame` and `storage.rs`'s live geometry check.

use crate::configs::{ReadMode, StressClientParameters};
use crate::occupancy::OccupancySummary;
use rand::Rng;
use rand_distr::{Distribution, Zipf};
use std::collections::{HashMap, HashSet};
use tidehunter::distributed::group::{CompleteGroup, GROUP_HEADER_LEN};

/// Largest batch either flag accepts.
pub const MAX_BATCH_SIZE: usize = 256;

/// `CompleteBatch::HEADER_LEN` in `distributed/codec.rs`.
pub const BATCH_HEADER_BYTES: u64 = 96;
/// `CompleteBatch::MEMBER_HEADER_LEN` in `distributed/codec.rs`.
pub const MEMBER_HEADER_BYTES: u64 = 8;
/// `WalEntry::record_len` fixed header (type, keyspace, key length).
pub const NATIVE_RECORD_HEADER_BYTES: u64 = 4;
/// `GROUP_HEADER_LEN` in `distributed/group.rs`.
pub const GROUP_HEADER_BYTES: u64 = GROUP_HEADER_LEN as u64;
/// Native outer CRC header length (`CrcFrame::CRC_HEADER_LENGTH`).
pub const FRAME_HEADER_BYTES: u64 = 8;

/// The owner-side limits that bound one write batch, parsed from the
/// distributed effective configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameLimits {
    /// Block-rounded frame cap: `(group_max_encoded_bytes + 8)` rounded up to
    /// 4 KiB. This is `packed::scan`'s `max_frame` for the prepared owner.
    pub max_frame_bytes: u64,
    pub group_max_encoded_bytes: u64,
    pub batch_max_encoded_bytes: u64,
    pub batch_max_operations: u64,
    pub fragment_bytes: u64,
}

impl FrameLimits {
    /// Parses `owner_limits` from the distributed effective configuration
    /// printed and recorded at open.
    pub fn from_effective_configuration(effective: &serde_json::Value) -> Result<Self, String> {
        let limits = effective
            .get("owner_limits")
            .ok_or_else(|| "effective configuration has no owner_limits".to_owned())?;
        let read = |key: &str| -> Result<u64, String> {
            limits
                .get(key)
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| format!("owner_limits.{key} is missing or not an integer"))
        };
        let group_max_encoded_bytes = read("group_max_encoded_bytes")?;
        Ok(Self {
            max_frame_bytes: frame_cap_bytes(group_max_encoded_bytes),
            group_max_encoded_bytes,
            batch_max_encoded_bytes: read("batch_max_encoded_bytes")?,
            batch_max_operations: read("batch_max_operations")?,
            fragment_bytes: read("fragment_bytes")?,
        })
    }
}

/// Block-rounded physical frame bound for a group bound, matching
/// `storage.rs` (`(max_encoded + 8 + 4095) & !4095`) and `packed.rs`
/// (`(group_max + 8).div_ceil(4096) * 4096`).
pub fn frame_cap_bytes(group_max_encoded_bytes: u64) -> u64 {
    group_max_encoded_bytes
        .saturating_add(FRAME_HEADER_BYTES)
        .div_ceil(4096)
        .saturating_mul(4096)
}

fn align4096(bytes: u64) -> u64 {
    bytes.saturating_add(4095) & !4095
}

/// Encoded `CompleteBatch` payload length for `puts` Put mutations, excluding
/// the outer native CRC header.
pub fn batch_encoded_bytes(puts: usize, key_len: usize, value_len: usize) -> u64 {
    let member = MEMBER_HEADER_BYTES
        .saturating_add(NATIVE_RECORD_HEADER_BYTES)
        .saturating_add(key_len as u64)
        .saturating_add(value_len as u64);
    BATCH_HEADER_BYTES.saturating_add(puts as u64 * member)
}

/// `CompleteGroup::encoded_len_for_batches` for one batch, using the engine's
/// public member alignment (`CompleteGroup::encoded_member_len`).
pub fn group_encoded_bytes(batch_bytes: u64) -> u64 {
    let Ok(batch_bytes) = usize::try_from(batch_bytes) else {
        return u64::MAX;
    };
    match CompleteGroup::encoded_member_len(batch_bytes) {
        Ok(member) => GROUP_HEADER_BYTES.saturating_add(member as u64),
        Err(_) => u64::MAX,
    }
}

/// Largest batch the group/frame cap admits up to the CLI cap, ignoring the
/// owner batch limits. Returns 0 when even one put does not fit.
pub fn frame_max_write_batch_size(limits: &FrameLimits, key_len: usize, value_len: usize) -> usize {
    let mut accepted = 0usize;
    for candidate in 1..=MAX_BATCH_SIZE {
        let batch = batch_encoded_bytes(candidate, key_len, value_len);
        let group = group_encoded_bytes(batch);
        let frame = align4096(group.saturating_add(FRAME_HEADER_BYTES));
        if group <= limits.group_max_encoded_bytes && frame <= limits.max_frame_bytes {
            accepted = candidate;
        } else {
            break;
        }
    }
    accepted
}

/// Largest `--write-batch-size` the owner limits and the CLI cap admit for
/// this key and value size.
pub fn max_write_batch_size(limits: &FrameLimits, key_len: usize, value_len: usize) -> usize {
    let upper = limits.batch_max_operations.min(MAX_BATCH_SIZE as u64) as usize;
    let mut accepted = 0usize;
    for candidate in 1..=upper {
        let batch = batch_encoded_bytes(candidate, key_len, value_len);
        if batch > limits.batch_max_encoded_bytes {
            break;
        }
        let group = group_encoded_bytes(batch);
        let frame = align4096(group.saturating_add(FRAME_HEADER_BYTES));
        if group > limits.group_max_encoded_bytes || frame > limits.max_frame_bytes {
            break;
        }
        accepted = candidate;
    }
    accepted
}

/// Refuses a write batch the owner would reject mid-row. The message names the
/// failed bound, the frame cap, the value size and the largest admitted `k`.
pub fn check_write_batch(
    limits: &FrameLimits,
    write_batch_size: usize,
    key_len: usize,
    value_len: usize,
) -> Result<(), String> {
    if write_batch_size == 0 || write_batch_size > MAX_BATCH_SIZE {
        return Err(format!(
            "write batch size {write_batch_size} is outside 1..={MAX_BATCH_SIZE}"
        ));
    }
    let batch = batch_encoded_bytes(write_batch_size, key_len, value_len);
    let group = group_encoded_bytes(batch);
    let frame = align4096(group.saturating_add(FRAME_HEADER_BYTES));
    let max_k = max_write_batch_size(limits, key_len, value_len);
    let frame_max_k = frame_max_write_batch_size(limits, key_len, value_len);
    if write_batch_size as u64 > limits.batch_max_operations {
        return Err(format!(
            "write batch size {write_batch_size} (value_size={value_len}, key_len={key_len}) exceeds owner batch max_operations {} (max_write_batch_size={max_k}, max_frame_bytes={}, group_max_encoded_bytes={}, batch_max_encoded_bytes={}, frame_max_write_batch_size={frame_max_k})",
            limits.batch_max_operations,
            limits.max_frame_bytes,
            limits.group_max_encoded_bytes,
            limits.batch_max_encoded_bytes
        ));
    }
    if batch > limits.batch_max_encoded_bytes {
        return Err(format!(
            "write batch size {write_batch_size} (value_size={value_len}, key_len={key_len}) encodes {batch} bytes, above owner batch max_encoded_bytes {} (max_write_batch_size={max_k}, max_frame_bytes={}, group_max_encoded_bytes={}, frame_max_write_batch_size={frame_max_k})",
            limits.batch_max_encoded_bytes, limits.max_frame_bytes, limits.group_max_encoded_bytes
        ));
    }
    if group > limits.group_max_encoded_bytes || frame > limits.max_frame_bytes {
        return Err(format!(
            "write batch size {write_batch_size} (value_size={value_len}, key_len={key_len}) exceeds the owner frame cap: max_frame_bytes={}, group_max_encoded_bytes={}, group_encoded_bytes={group}, physical_frame_bytes={frame}, batch_encoded_bytes={batch}, max_write_batch_size={max_k}, frame_max_write_batch_size={frame_max_k}",
            limits.max_frame_bytes, limits.group_max_encoded_bytes
        ));
    }
    Ok(())
}

/// Refuses invalid batch flags or a batched read mode with no multi-key call.
pub fn validate_batch_config(params: &StressClientParameters) -> Result<(), String> {
    for (flag, value) in [
        ("--write-batch-size", params.write_batch_size),
        ("--read-batch-size", params.read_batch_size),
    ] {
        if value == 0 || value > MAX_BATCH_SIZE {
            return Err(format!(
                "{flag} must be in 1..={MAX_BATCH_SIZE}, got {value}"
            ));
        }
    }
    if params.read_batch_size > 1 && !matches!(params.read_mode, ReadMode::Get) {
        return Err(format!(
            "--read-batch-size {} requires --read-mode get; read_mode {:?} has no batched multi-key call",
            params.read_batch_size, params.read_mode
        ));
    }
    Ok(())
}

/// One existing-key position drawn with the same range rule as a single
/// write: Zipf over `1..=upper_bound` reversed, or uniform `0..upper_bound`.
pub fn select_one_existing<R: Rng>(rng: &mut R, upper_bound: u64, zipf_exponent: f64) -> u64 {
    if zipf_exponent != 0.0 && upper_bound > 1 {
        let zipf = Zipf::new(upper_bound, zipf_exponent).unwrap();
        let sample = zipf.sample(rng) as u64;
        upper_bound - sample
    } else if upper_bound > 0 {
        rng.gen_range(0..upper_bound)
    } else {
        0
    }
}

/// `count` distinct existing-key positions in `0..upper_bound`, deterministic
/// for a given RNG. Uniform selection is an exact partial Fisher-Yates sweep
/// (one RNG draw per key). Zipf keeps the single-write draw rule with a bounded
/// rejection budget; if the heavy head prevents `count` distinct draws, the
/// remaining positions are filled deterministically from the low end.
pub fn select_distinct_existing<R: Rng>(
    rng: &mut R,
    upper_bound: u64,
    zipf_exponent: f64,
    count: usize,
) -> Vec<u64> {
    if count == 0 || upper_bound == 0 {
        return Vec::new();
    }
    let wanted = count.min(usize::try_from(upper_bound).unwrap_or(usize::MAX));
    if wanted == 1 {
        return vec![select_one_existing(rng, upper_bound, zipf_exponent)];
    }
    if zipf_exponent == 0.0 || upper_bound <= 1 {
        let mut chosen = Vec::with_capacity(wanted);
        let mut swaps: HashMap<u64, u64> = HashMap::with_capacity(wanted);
        for index in 0..wanted as u64 {
            let other = rng.gen_range(index..upper_bound);
            let current = *swaps.get(&index).unwrap_or(&index);
            let replacement = *swaps.get(&other).unwrap_or(&other);
            swaps.insert(index, replacement);
            swaps.insert(other, current);
            chosen.push(replacement);
        }
        return chosen;
    }
    let mut seen: HashSet<u64> = HashSet::with_capacity(wanted);
    let mut chosen = Vec::with_capacity(wanted);
    let attempts = wanted.saturating_mul(64).max(64);
    for _ in 0..attempts {
        if chosen.len() == wanted {
            break;
        }
        let position = select_one_existing(rng, upper_bound, zipf_exponent);
        if seen.insert(position) {
            chosen.push(position);
        }
    }
    if chosen.len() < wanted {
        let mut position = 0u64;
        while chosen.len() < wanted {
            if seen.insert(position) {
                chosen.push(position);
            }
            position += 1;
        }
    }
    chosen
}

/// The exclusive upper bound the single-write selection rule uses for thread
/// `index`: `global_pos(highest_local_pos) + 1`.
pub fn global_upper_bound(highest_local_pos: usize, write_threads: usize, index: u64) -> u64 {
    (highest_local_pos as u64)
        .saturating_mul(write_threads as u64)
        .saturating_add(index)
        .saturating_add(1)
}

/// The phase result fields recorded in the `RAW` line for both phases.
#[derive(Clone, Debug)]
pub struct PhaseReport<'a> {
    pub phase: &'a str,
    pub calls: u64,
    pub keys: u64,
    pub elapsed_ns: u64,
    pub write_batch_size: usize,
    pub read_batch_size: usize,
    pub mean_latency_micros: f64,
    /// Upper bounds of the histogram's exact nearest-rank buckets at
    /// p50, p90, p99, p99.9, p99.99, p99.999.
    pub percentiles_micros: [u64; 6],
    pub read_strategy: &'a str,
    pub occupancy: Option<&'a OccupancySummary>,
}

impl PhaseReport<'_> {
    pub fn calls_per_second(&self) -> f64 {
        if self.elapsed_ns == 0 {
            0.0
        } else {
            self.calls as f64 / (self.elapsed_ns as f64 / 1e9)
        }
    }

    pub fn keys_per_second(&self) -> f64 {
        if self.elapsed_ns == 0 {
            0.0
        } else {
            self.keys as f64 / (self.elapsed_ns as f64 / 1e9)
        }
    }

    /// The existing `RAW phase=... ops=... elapsed_ns=...` prefix stays first
    /// so old parsers keep matching; new fields follow on the same line.
    pub fn raw_line(&self) -> String {
        let p = &self.percentiles_micros;
        let mut line = format!(
            "RAW phase={} ops={} elapsed_ns={} keys={} write_batch_size={} read_batch_size={} calls_per_second={:.3} keys_per_second={:.3} mean_latency_micros={:.3} p50_micros={} p90_micros={} p99_micros={} p999_micros={} p9999_micros={} p99999_micros={} read_strategy={}",
            self.phase,
            self.calls,
            self.elapsed_ns,
            self.keys,
            self.write_batch_size,
            self.read_batch_size,
            self.calls_per_second(),
            self.keys_per_second(),
            self.mean_latency_micros,
            p[0],
            p[1],
            p[2],
            p[3],
            p[4],
            p[5],
            self.read_strategy
        );
        if let Some(occupancy) = self.occupancy {
            line.push_str(&format!(
                " leased_write_window={} leased_window_bound={} leased_window_frames_mean={:.3} leased_window_frames_max={} leased_window_samples={} leased_packed_page_deferrals={} leased_packed_page_deferral_ns={} leased_packed_page_overlap_waits={} leased_packed_page_overlap_wait_ns={} leased_write_ns={} leased_write_samples={} read_inline_fallback_drain={} read_inline_fallback_busy={} read_inline_fallback_ring={} read_inline_fallback_grant={} read_inline_fallback_credit={} read_inline_fallback_paused={} read_inline_fallback_coalesced={} read_inline_fallbacks={} live_inline_reap_contentions={} live_inline_reap_handoffs={}",
                format_optional(occupancy.write_window),
                format_optional(occupancy.write_window_bound),
                occupancy.mean_frames_in_flight_per_owner,
                occupancy.max_frames_in_flight_per_owner,
                occupancy.engine_samples,
                occupancy.leased_packed_page_deferrals,
                occupancy.leased_packed_page_deferral_ns,
                occupancy.leased_packed_page_overlap_waits,
                occupancy.leased_packed_page_overlap_wait_ns,
                occupancy.leased_write_ns,
                occupancy.leased_write_samples,
                occupancy.read_inline_fallback_drain,
                occupancy.read_inline_fallback_busy,
                occupancy.read_inline_fallback_ring,
                occupancy.read_inline_fallback_grant,
                occupancy.read_inline_fallback_credit,
                occupancy.read_inline_fallback_paused,
                occupancy.read_inline_fallback_coalesced,
                occupancy.read_inline_fallbacks,
                occupancy.live_inline_reap_contentions,
                occupancy.live_inline_reap_handoffs
            ));
        }
        line
    }
}

fn format_optional(value: Option<u64>) -> String {
    value.map_or_else(|| "none".to_owned(), |number| number.to_string())
}

#[cfg(test)]
mod tests;
