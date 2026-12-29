use super::*;

impl LiveIo {
    /// Plan one read whose ranges name namespaces by plain descriptor.
    pub(crate) fn plan_read_request_direct(
        &self,
        ranges: &[(RawFd, u64, u64, usize)],
    ) -> Result<ReadPlan, LiveIoError> {
        let reads = self.plan_reads_direct(ranges)?;
        Ok(ReadPlan { reads })
    }

    pub(super) fn plan_charge(&self, reads: &[PlannedRead]) -> Result<usize, LiveIoError> {
        let slack = (self.block_size as usize).max(4096) - 1;
        reads
            .iter()
            .try_fold(0usize, |total, read| {
                total.checked_add(if read.len == 0 {
                    0
                } else {
                    read.len.checked_add(slack)?
                })
            })
            .ok_or(LiveIoError::Invalid("request charge overflow"))
    }

    /// Plan one read across namespaces named by plain descriptors. Each range
    /// is `(fd, namespace_bytes, offset, len)`. Ranges on the same descriptor
    /// may merge; different descriptors never merge.
    pub(super) fn plan_reads_direct(
        &self,
        ranges: &[(RawFd, u64, u64, usize)],
    ) -> Result<SmallVec<[PlannedRead; 1]>, LiveIoError> {
        if ranges.is_empty() || ranges.len() > self.slots * MAX_MERGE_MEMBERS {
            return Err(LiveIoError::Invalid("request exceeds member limit"));
        }
        // Built in this frame: `with_capacity` returns the inline array by value.
        let mut aligned = SmallVec::<[AlignedRange; 32]>::new();
        aligned.reserve(ranges.len());
        for (index, &(fd, bytes, offset, len)) in ranges.iter().enumerate() {
            if fd < 0 {
                return Err(LiveIoError::Invalid("invalid descriptor"));
            }
            let (start, size, member) = self.range(bytes, offset, len)?;
            aligned.push(AlignedRange {
                file_index: fd as usize,
                direct_fd: Some(fd),
                offset: start,
                len: size,
                member,
                member_len: len,
                index,
            });
        }
        self.plan_aligned(&mut aligned, ranges.len())
    }

    /// Sorts and merges `aligned` in place: the array is too large to move.
    pub(super) fn plan_aligned(
        &self,
        aligned: &mut [AlignedRange],
        range_count: usize,
    ) -> Result<SmallVec<[PlannedRead; 1]>, LiveIoError> {
        aligned.sort_unstable_by_key(|range| {
            (range.direct_fd, range.file_index, range.offset, range.index)
        });
        let slack = (self.block_size as usize).max(4096) - 1;
        let max_read = self.max_bytes.saturating_sub(slack).min(u32::MAX as usize);
        let mut reads = SmallVec::<[PlannedRead; 1]>::with_capacity(range_count);
        for &mut AlignedRange {
            file_index,
            direct_fd,
            offset,
            len,
            member,
            member_len,
            index,
        } in aligned
        {
            let end = offset + len as u64; // range() checked namespace bounds.
            if let Some(read) = reads.last_mut() {
                let read_end = read.offset + read.len as u64;
                let merged_len = end.max(read_end) - read.offset;
                if read.file_index == file_index
                    && read.direct_fd == direct_fd
                    && offset <= read_end
                    && read.members.len() < MAX_MERGE_MEMBERS
                    && merged_len <= max_read as u64
                {
                    read.len = merged_len as usize;
                    read.members.push(MemberSlice {
                        index,
                        start: (offset - read.offset) as usize + member,
                        len: member_len,
                    });
                    continue;
                }
            }
            reads.push(PlannedRead {
                file_index,
                direct_fd,
                offset,
                len,
                members: smallvec::smallvec![MemberSlice {
                    index,
                    start: member,
                    len: member_len
                }],
            });
        }
        Ok(reads)
    }

    pub(super) fn range(
        &self,
        bytes: u64,
        offset: u64,
        len: usize,
    ) -> Result<(u64, usize, usize), LiveIoError> {
        if len == 0 {
            return Err(LiveIoError::Invalid("empty range"));
        }
        let block = u64::from(self.block_size);
        let end = offset
            .checked_add(u64::try_from(len).map_err(|_| LiveIoError::Invalid("range overflow"))?)
            .ok_or(LiveIoError::Invalid("range overflow"))?;
        if end > bytes {
            return Err(LiveIoError::Invalid("range exceeds namespace"));
        }
        let start = offset / block * block;
        let aligned_end = end
            .checked_add(block - 1)
            .ok_or(LiveIoError::Invalid("range overflow"))?
            / block
            * block;
        let size = usize::try_from(aligned_end - start)
            .map_err(|_| LiveIoError::Invalid("range overflow"))?;
        if size > u32::MAX as usize {
            return Err(LiveIoError::Invalid("range too large"));
        }
        Ok((start, size, (offset - start) as usize))
    }
}
