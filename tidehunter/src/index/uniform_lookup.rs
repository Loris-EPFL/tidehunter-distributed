use bytes::BytesMut;
use minibytes::Bytes;
use serde::{Deserialize, Serialize};
use std::ops::Range;
use std::time::Instant;

use super::index_format::{Direction, IndexFormat, IndexIterCache};
use crate::index::index_format::{PREFIX_LENGTH, binary_search};
use crate::key_shape::CELL_PREFIX_LENGTH;
use crate::metrics::Metrics;
use crate::wal::position::{IndexPosition, WalPosition};
use crate::{index::index_table::IndexTable, key_shape::KeySpaceDesc, lookup::RandomRead};

const DEFAULT_WINDOW_SIZE: usize = 800;
const NUM_WINDOW_SIZES: usize = 1;

#[derive(Clone, Serialize, Deserialize)]
pub struct UniformLookupIndex {
    window_sizes: Vec<Vec<usize>>,
}

impl Default for UniformLookupIndex {
    fn default() -> Self {
        Self::new()
    }
}

impl UniformLookupIndex {
    pub fn new() -> Self {
        let mut matrix = Vec::with_capacity(NUM_WINDOW_SIZES);
        for _ in 0..NUM_WINDOW_SIZES {
            let row = vec![DEFAULT_WINDOW_SIZE; NUM_WINDOW_SIZES];
            matrix.push(row);
        }

        Self {
            window_sizes: matrix,
        }
    }

    pub fn new_with_window_size(window_size: usize) -> Self {
        let mut matrix = Vec::with_capacity(NUM_WINDOW_SIZES);
        for _ in 0..NUM_WINDOW_SIZES {
            let row = vec![window_size; NUM_WINDOW_SIZES];
            matrix.push(row);
        }

        Self {
            window_sizes: matrix,
        }
    }

    #[allow(clippy::assertions_on_constants)] // todo use static assertion
    fn probable_key_offset_and_window_size(
        &self,
        ks: &KeySpaceDesc,
        cell_prefix_range: &Range<u64>,
        key: &[u8],
        file_length: usize,
    ) -> (usize, usize) {
        let long_prefix_range_start = cell_prefix_range
            .start
            .saturating_mul(1 << ((PREFIX_LENGTH - CELL_PREFIX_LENGTH) * 8));
        let long_prefix_range_end = cell_prefix_range
            .end
            .saturating_mul(1 << ((PREFIX_LENGTH - CELL_PREFIX_LENGTH) * 8));
        let cell_width = long_prefix_range_end.saturating_sub(long_prefix_range_start);

        assert!(PREFIX_LENGTH >= CELL_PREFIX_LENGTH);
        assert!(PREFIX_LENGTH <= 8); // we want the prefix to fit in u64
        let prefix = ks.index_prefix_u64(key);
        if long_prefix_range_start > prefix || prefix > long_prefix_range_end {
            panic!(
                "Key prefix out of range: key prefix={prefix}, long_prefix_range={long_prefix_range_start}..{long_prefix_range_end}"
            );
        }
        let prefix_pos = prefix.saturating_sub(long_prefix_range_start);
        // cannot cause overflow because prefix_pos is always smaller than cell_width
        let probable_offset =
            (((prefix_pos as u128) * (file_length as u128) / (cell_width as u128)) as usize)
                .clamp(0, file_length - 1);
        let half_window_size = self.window_sizes[0][0] / 2; // todo lookup by N and p

        (probable_offset, half_window_size)
    }

    fn lookup_window(
        half_window_size: usize,
        estimated_offset: usize,
        element_size: usize,
        file_length: usize,
    ) -> (usize, usize) {
        // make sure to align to element size
        let estimated_offset = estimated_offset / element_size * element_size;
        let from_offset = estimated_offset.saturating_sub(half_window_size * element_size);
        let to_offset = estimated_offset
            .saturating_add(half_window_size * element_size)
            .clamp(0, file_length);
        (from_offset, to_offset)
    }

    fn move_window_up(
        to_offset: usize,
        half_window_size: usize,
        element_size: usize,
        file_length: usize,
    ) -> (usize, usize) {
        let window_size = 2 * half_window_size * element_size;
        let new_from_offset = (to_offset.saturating_sub(element_size)).clamp(0, file_length);
        let new_to_offset = new_from_offset
            .saturating_add(window_size)
            .clamp(0, file_length);
        (new_from_offset, new_to_offset)
    }

    fn move_window_down(
        from_offset: usize,
        half_window_size: usize,
        element_size: usize,
        file_length: usize,
    ) -> (usize, usize) {
        let window_size = 2 * half_window_size * element_size;
        let new_to_offset = (from_offset + element_size).clamp(0, file_length);
        let new_from_offset = new_to_offset
            .saturating_sub(window_size)
            .clamp(0, file_length);
        (new_from_offset, new_to_offset)
    }

    fn next_entry_unloaded_no_prev<P: IndexPosition>(
        &self,
        ks: &KeySpaceDesc,
        reader: &impl RandomRead,
        direction: Direction,
        metrics: &Metrics,
    ) -> Option<(Bytes, P)> {
        let key_size = ks.require_index_key_size("uniform lookup index");
        let element_size = key_size + P::LENGTH;
        let file_length = reader.len();

        // Read a window from the beginning or end of the file
        let window_size = self.window_sizes[0][0];
        let (from_offset, to_offset) = match direction {
            Direction::Forward => (0, (window_size * element_size).min(file_length)),
            Direction::Backward => {
                let from = file_length.saturating_sub(window_size * element_size);
                (from, file_length)
            }
        };

        if from_offset >= to_offset || from_offset >= file_length {
            return None;
        }

        let io_start = Instant::now();
        let buffer = reader.read(from_offset..to_offset);
        metrics
            .lookup_io_mcs
            .inc_by(io_start.elapsed().as_micros() as u64);
        metrics.lookup_io_bytes.inc_by(buffer.len() as u64);

        if buffer.is_empty() || buffer.len() < element_size {
            return None;
        }

        let entry_count = buffer.len() / element_size;
        if entry_count == 0 {
            return None;
        }

        // Return first or last entry based on direction
        let pos = direction.first_in_range(0..entry_count);

        let entry_start = pos * element_size;
        let key = buffer.slice(entry_start..entry_start + key_size);
        let value_bytes = &buffer[entry_start + key_size..entry_start + element_size];
        let pos = P::read_blob_exact(value_bytes);

        Some((key, pos))
    }
}

impl IndexFormat for UniformLookupIndex {
    fn serialize_index<P: IndexPosition>(&self, table: &IndexTable<P>, ks: &KeySpaceDesc) -> Bytes {
        let key_size = ks.require_index_key_size("uniform lookup index");
        let capacity = (key_size + P::LENGTH) * table.len();
        let mut out = BytesMut::with_capacity(capacity);
        table.serialize_index_entries(ks, &mut out);
        out.to_vec().into()
    }

    fn deserialize_index<P: IndexPosition>(&self, ks: &KeySpaceDesc, b: Bytes) -> IndexTable<P> {
        IndexTable::<P>::deserialize_index_entries(ks, b)
    }

    fn lookup_unloaded<P: IndexPosition>(
        &self,
        ks: &KeySpaceDesc,
        reader: &impl RandomRead,
        key: &[u8],
        metrics: &Metrics,
    ) -> Option<P> {
        // todo simplify this function
        // compute cell and prefix
        let key_size = ks.require_index_key_size("uniform lookup index");
        let element_size = key_size + P::LENGTH;
        assert_eq!(key.len(), key_size);
        let cell = ks.cell_id(key);
        let cell_prefix_range = ks.index_prefix_range(&cell);

        // compute probable offset
        let file_length = reader.len();
        let (probable_offset, half_window_size) =
            self.probable_key_offset_and_window_size(ks, &cell_prefix_range, key, file_length);

        // compute start and end of the window around probable offset
        let (mut from_offset, mut to_offset) =
            Self::lookup_window(half_window_size, probable_offset, element_size, file_length);

        let mut iterations = 0;
        loop {
            iterations += 1;
            if (to_offset - from_offset < element_size) || (from_offset >= file_length) {
                metrics.lookup_iterations.observe(iterations as f64);
                return None;
            }
            let io_start = Instant::now();
            let buffer = reader.read(from_offset..to_offset);
            metrics
                .lookup_io_mcs
                .inc_by(io_start.elapsed().as_micros() as u64);
            metrics.lookup_io_bytes.inc_by(buffer.len() as u64);

            let first_element_key = &buffer[..key_size];
            let last_element_key =
                &buffer[buffer.len() - element_size..buffer.len() - element_size + key_size];
            // first check if the buffer range contains the key
            if key < first_element_key && from_offset != 0 {
                // key is smaller than the first element in the buffer
                (from_offset, to_offset) = Self::move_window_down(
                    from_offset,
                    half_window_size,
                    element_size,
                    file_length,
                );
                continue;
            }
            if key > last_element_key && to_offset != file_length {
                // key is larger than the last element in the buffer
                (from_offset, to_offset) =
                    Self::move_window_up(to_offset, half_window_size, element_size, file_length);
                continue;
            }

            // if the key is in the index, it must be in this buffer, iterate over the buffer to find the key
            debug_assert_eq!(buffer.len() % element_size, 0);
            let count = buffer.len() / element_size;
            if count == 0 {
                metrics.lookup_iterations.observe(iterations as f64);
                return None; // no entries in this buffer window
            }

            // Use the extracted binary search function
            let (_, _, result) = binary_search::<P>(&buffer, key, element_size, key_size, metrics);
            metrics.lookup_iterations.observe(iterations as f64);
            return result;
        }
    }

    fn next_entry_unloaded<P: IndexPosition>(
        &self,
        ks: &KeySpaceDesc,
        reader: &impl RandomRead,
        prev: Option<&[u8]>,
        direction: Direction,
        metrics: &Metrics,
        position: WalPosition,
        cache: &mut Option<IndexIterCache>,
    ) -> Option<(Bytes, P)> {
        let key_size = ks.require_index_key_size("uniform lookup index");
        let element_size = key_size + P::LENGTH;
        let file_length = reader.len();

        // Invalidate stale cache (flush detected between calls).
        if let Some(c) = cache.as_ref()
            && c.position() != position
        {
            *cache = None;
        }

        // If there's no previous key, just start at the beginning/end.
        // We don't cache this case; the second call will have a prev_key and
        // will populate the cache then.
        let Some(prev_key) = prev else {
            *cache = None;
            return self.next_entry_unloaded_no_prev::<P>(ks, reader, direction, metrics);
        };

        assert_eq!(prev_key.len(), key_size);

        // --- Cache check ---
        // Try to serve the result directly from the cached window buffer.
        if let Some(IndexIterCache::UniformLookup {
            from_offset: cached_from,
            to_offset: cached_to,
            buffer: cached_buf,
            last_returned_pos: cached_lrp,
            ..
        }) = cache.as_ref()
        {
            let (cached_from, cached_to, last_pos) = (*cached_from, *cached_to, *cached_lrp);
            let entry_count = cached_buf.len() / element_size;
            if entry_count > 0 {
                let first_key = &cached_buf[..key_size];
                let last_key = &cached_buf
                    [cached_buf.len() - element_size..cached_buf.len() - element_size + key_size];

                // prev_key is in range if it lies within [first_key, last_key],
                // or we're already at a file boundary (no more data beyond).
                let in_range = (prev_key >= first_key || cached_from == 0)
                    && (prev_key <= last_key || cached_to == file_length);

                if in_range {
                    // --- O(1) sequential path ---
                    // If prev_key matches the last entry we returned, the next
                    // entry is at last_pos ± 1 — no binary search needed.
                    let key_at_last =
                        &cached_buf[last_pos * element_size..last_pos * element_size + key_size];

                    let next_pos_opt: Option<usize> = if key_at_last == prev_key {
                        match direction {
                            Direction::Forward => {
                                let p = last_pos + 1;
                                if p < entry_count {
                                    Some(p)
                                } else if cached_to == file_length {
                                    return None; // End of file.
                                } else {
                                    None // Need to read more data; fall through.
                                }
                            }
                            Direction::Backward => {
                                if last_pos == 0 {
                                    if cached_from == 0 {
                                        return None; // Beginning of file.
                                    }
                                    None // Need to read earlier data; fall through.
                                } else {
                                    Some(last_pos - 1)
                                }
                            }
                        }
                    } else {
                        // --- Binary search fallback (non-sequential access) ---
                        let (found_pos, insertion_point, _) = binary_search::<P>(
                            cached_buf,
                            prev_key,
                            element_size,
                            key_size,
                            metrics,
                        );

                        match direction {
                            Direction::Forward => {
                                let raw = if let Some(p) = found_pos {
                                    p + 1
                                } else {
                                    insertion_point
                                };
                                if raw < entry_count {
                                    Some(raw)
                                } else if cached_to == file_length {
                                    return None;
                                } else {
                                    None
                                }
                            }
                            Direction::Backward => {
                                if let Some(p) = found_pos {
                                    if p == 0 {
                                        if cached_from == 0 {
                                            return None;
                                        }
                                        None
                                    } else {
                                        Some(p - 1)
                                    }
                                } else if insertion_point == 0 {
                                    if cached_from == 0 {
                                        return None;
                                    }
                                    None
                                } else {
                                    Some(insertion_point - 1)
                                }
                            }
                        }
                    };

                    if let Some(next_pos) = next_pos_opt {
                        // Full cache hit: return from the existing buffer.
                        let entry_start = next_pos * element_size;
                        let key = cached_buf.slice(entry_start..entry_start + key_size);
                        let value_bytes =
                            &cached_buf[entry_start + key_size..entry_start + element_size];
                        let pos = P::read_blob_exact(value_bytes);
                        // Update last_returned_pos so next call uses O(1).
                        if let Some(IndexIterCache::UniformLookup {
                            last_returned_pos, ..
                        }) = cache.as_mut()
                        {
                            *last_returned_pos = next_pos;
                        }
                        return Some((key, pos));
                    }
                    // else: fall through to disk-based window search below
                }
            }
        }

        // --- Cache miss: run the window search logic and populate the cache. ---

        // Find the cell and compute probable offset.
        let cell = ks.cell_id(prev_key);
        let cell_prefix_range = ks.index_prefix_range(&cell);
        let (probable_offset, half_window_size) =
            self.probable_key_offset_and_window_size(ks, &cell_prefix_range, prev_key, file_length);

        let (mut from_offset, mut to_offset) =
            Self::lookup_window(half_window_size, probable_offset, element_size, file_length);

        let mut iterations = 0;
        loop {
            iterations += 1;
            if (to_offset - from_offset < element_size) || (from_offset >= file_length) {
                metrics.lookup_iterations.observe(iterations as f64);
                return None;
            }

            let io_start = Instant::now();
            let buffer = reader.read(from_offset..to_offset);
            metrics
                .lookup_io_mcs
                .inc_by(io_start.elapsed().as_micros() as u64);
            metrics.lookup_io_bytes.inc_by(buffer.len() as u64);

            let first_element_key = &buffer[..key_size];
            let last_element_key =
                &buffer[buffer.len() - element_size..buffer.len() - element_size + key_size];

            // Check if the buffer range contains the key
            if prev_key < first_element_key && from_offset != 0 {
                (from_offset, to_offset) = Self::move_window_down(
                    from_offset,
                    half_window_size,
                    element_size,
                    file_length,
                );
                continue;
            }

            if prev_key > last_element_key && to_offset != file_length {
                (from_offset, to_offset) =
                    Self::move_window_up(to_offset, half_window_size, element_size, file_length);
                continue;
            }

            let entry_count = buffer.len() / element_size;
            if entry_count == 0 {
                metrics.lookup_iterations.observe(iterations as f64);
                return None;
            }

            let (found_pos, insertion_point, _) =
                binary_search::<P>(&buffer, prev_key, element_size, key_size, metrics);

            let next_pos = match direction {
                Direction::Forward => {
                    if let Some(pos) = found_pos {
                        pos + 1
                    } else {
                        insertion_point
                    }
                }
                Direction::Backward => {
                    if let Some(pos) = found_pos {
                        if pos == 0 {
                            if from_offset == 0 {
                                return None;
                            }
                            (from_offset, to_offset) = Self::move_window_down(
                                from_offset,
                                half_window_size,
                                element_size,
                                file_length,
                            );
                            continue;
                        }
                        pos - 1
                    } else {
                        if insertion_point == 0 {
                            if from_offset == 0 {
                                return None;
                            }
                            (from_offset, to_offset) = Self::move_window_down(
                                from_offset,
                                half_window_size,
                                element_size,
                                file_length,
                            );
                            continue;
                        }
                        insertion_point - 1
                    }
                }
            };

            if next_pos >= entry_count {
                if to_offset == file_length {
                    metrics.lookup_iterations.observe(iterations as f64);
                    return None;
                }
                (from_offset, to_offset) =
                    Self::move_window_up(to_offset, half_window_size, element_size, file_length);
                continue;
            }

            // Populate cache with the window we just read.
            *cache = Some(IndexIterCache::UniformLookup {
                position,
                from_offset,
                to_offset,
                buffer: buffer.clone(),
                last_returned_pos: next_pos,
            });

            let entry_start = next_pos * element_size;
            let key = buffer.slice(entry_start..entry_start + key_size);
            let value_bytes = &buffer[entry_start + key_size..entry_start + element_size];
            let pos = P::read_blob_exact(value_bytes);

            metrics.lookup_iterations.observe(iterations as f64);
            return Some((key, pos));
        }
    }
}

#[cfg(test)]
mod test;
