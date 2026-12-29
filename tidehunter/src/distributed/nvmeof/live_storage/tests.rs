//! Parsing of archive shard names: production only builds them, tests check them.
use super::*;

mod archive_names;
mod export_names;

impl LiveReadPin {
    /// A pin built without a record lease.
    pub(crate) fn new(
        segment: LiveWalSegment,
        file_pin: Arc<std::sync::atomic::AtomicUsize>,
        log_pins: Arc<std::sync::atomic::AtomicUsize>,
    ) -> Self {
        Self {
            segment,
            file_pin,
            log_pins,
        }
    }
}

/// Parse the archive epoch from an archive shard NQN of `database` and
/// `partition`, or `None` when the NQN is not an archive shard of that scope.
pub fn parse_archive_shard_epoch(nqn: &str, database: [u8; 16], partition: u32) -> Option<u64> {
    let prefix = format!(
        "nqn.2026-01.local.tidehunter:{}sub-arch-",
        crate::distributed::tcp::host_identity::subsystem_scope(&database, partition)
    );
    let rest = nqn.strip_prefix(&prefix)?;
    let (epoch_hex, shard_hex) = rest.split_once("-s")?;
    if epoch_hex.len() != 16 || shard_hex.len() != 4 {
        return None;
    }
    let epoch = u64::from_str_radix(epoch_hex, 16).ok()?;
    let shard = u32::from_str_radix(shard_hex, 16).ok()?;
    // Rebuild with the canonical builder so `+`/uppercase forms and trailing
    // junk are rejected and the parser cannot drift from the builder.
    (archive_shard_nqn(database, partition, epoch, shard) == nqn).then_some(epoch)
}
