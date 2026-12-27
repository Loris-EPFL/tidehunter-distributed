//! Coordinator side of the read-only `FileInventoryPage` request.
use super::*;
use crate::distributed::remote_db::file_inventory::{FileInventoryReply, MAX_FILE_INVENTORY_PAGE};

impl Client {
    /// One sorted owner WAL file page of `source_generation`, strictly after
    /// `after`. Read-only: same authentication as retirement, no side effects.
    pub(crate) fn file_inventory_page(
        &mut self,
        authority_generation: u64,
        source_generation: u64,
        after: Option<u64>,
        limit: u16,
    ) -> Result<FileInventoryReply, TcpError> {
        if limit == 0 || limit > MAX_FILE_INVENTORY_PAGE || source_generation > authority_generation
        {
            return Err(TcpError::new("invalid file inventory page request"));
        }
        let bytes = self.expected.wal_file_bytes;
        let partition = self.expected.partition;
        match self.request(Request::FileInventoryPage {
            authority_generation,
            source_generation,
            after,
            limit,
        })? {
            Response::FileInventoryPage(reply) => {
                match page_fault(&reply, partition, source_generation, after, limit, bytes) {
                    None => Ok(*reply),
                    Some(fault) => {
                        self.wrong_response("FileInventoryPage", format_args!("{fault}"))
                    }
                }
            }
            response => self.wrong_variant("FileInventoryPage", &response, "FileInventoryPage"),
        }
    }
}

/// The first condition that the reply to a page request does not meet.
fn page_fault(
    reply: &FileInventoryReply,
    partition: u32,
    source_generation: u64,
    after: Option<u64>,
    limit: u16,
    wal_file_bytes: u64,
) -> Option<String> {
    if reply.partition != partition {
        return Some(format!("partition {}, asked {partition}", reply.partition));
    }
    if reply.source_generation != source_generation {
        return Some(format!(
            "source generation {}, asked {source_generation}",
            reply.source_generation
        ));
    }
    if reply.rows.len() > usize::from(limit) {
        return Some(format!("{} rows above the limit {limit}", reply.rows.len()));
    }
    if let Some((scan, synced)) = reply.wal_scan_from.zip(reply.wal_synced_end)
        && scan > synced
    {
        return Some(format!(
            "wal_scan_from {scan} above wal_synced_end {synced}"
        ));
    }
    let mut previous = after;
    for row in &reply.rows {
        let start = row.file_start;
        if previous.is_some_and(|previous| start <= previous) {
            return Some(format!(
                "file start {start} not above the cursor or the row before"
            ));
        }
        previous = Some(start);
        if !start.is_multiple_of(wal_file_bytes) {
            return Some(format!("file start {start} not file aligned"));
        }
        if row.logical_bytes > wal_file_bytes {
            return Some(format!(
                "file {start}: {} bytes above the file size",
                row.logical_bytes
            ));
        }
        let Some(end) = start.checked_add(wal_file_bytes) else {
            return Some(format!("file {start}: end overflows"));
        };
        if let Some(through) = row.validated_through
            && through > end
        {
            return Some(format!(
                "file {start}: validated through {through}, above its end {end}"
            ));
        }
        let Some(seal) = row.seal else { continue };
        if (seal.start, seal.end, seal.device, seal.inode) != (start, end, row.device, row.inode) {
            return Some(format!("file {start}: seal {seal:?} names another file"));
        }
        if reply.wal_synced_end.is_none_or(|synced| end > synced) {
            return Some(format!(
                "file {start}: seal ends at {end}, above wal_synced_end {:?}",
                reply.wal_synced_end
            ));
        }
    }
    None
}
