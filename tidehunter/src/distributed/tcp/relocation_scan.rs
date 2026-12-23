//! Coordinator side of the R1 `RelocationPage` request.
use super::*;
use crate::distributed::storage::{RelocationCursor, RelocationPage};

impl Client {
    /// Metadata of the complete batches of one stream in `[from, end)`, or,
    /// with a `cut`, only the first batch at or above it, without puts. An
    /// empty page with `available_end < end` means the owner has not adopted
    /// the requested bytes yet. The reply is checked against the request: one
    /// partition and generation, ascending addresses and versions inside the
    /// interval, and every put reference bound to its batch.
    pub(crate) fn relocation_page(
        &mut self,
        authority_generation: u64,
        source_generation: u64,
        from: u64,
        end: u64,
        cut: Option<BatchVersion>,
        limit: u16,
    ) -> Result<RelocationPage, TcpError> {
        if limit == 0 || from > end || source_generation > authority_generation {
            return Err(TcpError::new("invalid relocation page request"));
        }
        let from = RelocationCursor::at(from);
        let mut page = self.relocation_reply(
            authority_generation,
            source_generation,
            from,
            end,
            cut,
            limit,
        )?;
        // A reply that ends inside a group frame is followed by the next one of
        // the same frame: the caller gets whole batches.
        while let Some(from) = page.next.filter(|next| next.is_split()) {
            let reply = self.relocation_reply(
                authority_generation,
                source_generation,
                from,
                end,
                cut,
                limit,
            )?;
            if !append_reply(&mut page, reply, from) {
                return self.wrong_response("RelocationPage", "a reply does not continue its page");
            }
        }
        Ok(page)
    }

    /// One reply, checked against its request.
    fn relocation_reply(
        &mut self,
        authority_generation: u64,
        source_generation: u64,
        from: RelocationCursor,
        end: u64,
        cut: Option<BatchVersion>,
        limit: u16,
    ) -> Result<RelocationPage, TcpError> {
        let partition = self.expected.partition;
        match self.request(Request::RelocationPage {
            authority_generation,
            source_generation,
            from,
            end,
            cut,
            limit,
        })? {
            Response::RelocationPage(page)
                if valid_page(&page, partition, source_generation, from, end) =>
            {
                Ok(*page)
            }
            response => self.wrong_variant(
                "RelocationPage",
                &response,
                "RelocationPage of the requested stream with ascending batches inside the \
                 interval and every put bound to its batch",
            ),
        }
    }
}

/// Adds the reply that continues `page` from the split cursor `from`: the puts
/// of the batch it cut, then later batches.
fn append_reply(page: &mut RelocationPage, reply: RelocationPage, from: RelocationCursor) -> bool {
    // The adopted end never moves back.
    if reply.available_end < page.available_end {
        return false;
    }
    let mut batches = reply.batches.into_iter();
    if from.puts > 0 {
        let (Some(last), Some(rest)) = (page.batches.last_mut(), batches.next()) else {
            return false;
        };
        if (rest.version, rest.address) != (last.version, last.address) {
            return false;
        }
        last.puts.extend(rest.puts);
    }
    if let (Some(last), Some(first)) = (page.batches.last(), batches.as_slice().first())
        && first.version <= last.version
    {
        return false;
    }
    page.batches.extend(batches);
    page.available_end = reply.available_end;
    page.next = reply.next;
    true
}

/// The owner returns whole groups, so a page can exceed the requested batch
/// count by one group; the frame byte limit bounds a reply instead, and a
/// cursor inside a group moves forward. `end` is a coverage bound: a batch
/// starts below it, and a returned cursor is below it (the owner returns none
/// once its cursor reaches `end`).
fn valid_page(
    page: &RelocationPage,
    partition: u32,
    generation: u64,
    from: RelocationCursor,
    end: u64,
) -> bool {
    let behind = page.available_end < end;
    let mut cursor = from.offset;
    let mut last = None;
    let batches_valid = page.batches.iter().all(|batch| {
        let address = batch.address;
        let Some(batch_end) = address.offset.checked_add(u64::from(address.len)) else {
            return false;
        };
        let ordered = last.is_none_or(|last| last < batch.version);
        last = Some(batch.version);
        let inside = address.offset >= cursor && address.offset < end;
        cursor = batch_end;
        ordered
            && inside
            && address.partition == partition
            && address.segment_generation == generation
            && batch.version.epoch == generation
            && batch.puts.iter().all(|put| {
                let member = put.position.address;
                put.position.batch == batch.version
                    && member.partition == partition
                    && member.segment_generation == generation
                    && member.offset >= address.offset
                    && member
                        .offset
                        .checked_add(u64::from(member.len))
                        .is_some_and(|member_end| member_end <= batch_end)
            })
    });
    batches_valid
        && page.start >= from.offset
        && (!behind || (page.batches.is_empty() && page.next == Some(from)))
        && page.next.is_none_or(|next| {
            (behind || next > from)
                && if next.is_split() {
                    next.offset < end
                } else {
                    next.offset <= end && next.offset >= cursor
                }
        })
}
