//! The persisted files of the durable cut: the open-time record and the
//! mark of a fail-stop.

use super::*;

/// Record file in the authority directory. Written by open before an epoch
/// activates, and by offline trim when it forgets a retired generation. The
/// name stays fixed across formats, so an older record fails to load instead of
/// reading as absent.
pub(in crate::distributed::remote_db) const RECORD: &str = "durable-cut.v1";
/// Format 3 holds `format`, `database` and `truncations`.
pub(super) const FORMAT: u32 = 3;

/// Every batch of `epoch` with a sequence below `next` is covered.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::distributed::remote_db) struct EpochCut {
    pub epoch: u64,
    pub next: u64,
}

/// The persisted cut record (CRC-framed YAML, like the authority manifest).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::distributed::remote_db) struct CutRecord {
    pub(super) format: u32,
    pub(super) database: [u8; 16],
    /// One entry per tracked epoch: recovery kept only the batches of `epoch`
    /// below `next`. Every later recovery honours it, so a discarded batch
    /// never returns. Epochs ascend; at most one entry per retained fencing
    /// generation: an offline open drops the entry of a trimmed generation
    /// (`forget_retired_generation`).
    pub(super) truncations: Vec<EpochCut>,
}

impl CutRecord {
    /// Probe the top-level `format` before any full-struct deserialization.
    /// A missing record is `Ok(())`; any other read error fails the open.
    pub(in crate::distributed::remote_db) fn probe_format(path: &Path) -> Result<(), LocalDbError> {
        Self::current_payload(&path.join(RECORD)).map(drop)
    }

    /// The payload of the record `file` when it has the current format; `None`
    /// only when the file does not exist.
    fn current_payload(file: &Path) -> Result<Option<Vec<u8>>, LocalDbError> {
        let failed = |error: StorageError| {
            LocalDbError::new(format!("durable cut record {}: {error}", file.display()))
        };
        let payload = match read_metadata_payload(file) {
            Ok(payload) => payload,
            Err(StorageError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None);
            }
            Err(error) => return Err(failed(error)),
        };
        let value: serde_yaml::Value = decode_metadata(&payload).map_err(failed)?;
        let format = value
            .as_mapping()
            .and_then(|mapping| mapping.get(serde_yaml::Value::from("format")));
        let integer = format
            .and_then(serde_yaml::Value::as_i64)
            .map(i128::from)
            .or_else(|| format.and_then(serde_yaml::Value::as_u64).map(i128::from));
        match integer {
            Some(3) => Ok(Some(payload)),
            Some(2) => Err(LocalDbError::new(format!(
                "durable cut record {} has format 2, written by an older build; this release requires format 3 and does not migrate old databases. Load the database again into a new directory.",
                file.display()
            ))),
            Some(other) => Err(LocalDbError::new(format!(
                "durable cut record {} has unsupported format {other}; this release requires format 3. Load the database again into a new directory.",
                file.display()
            ))),
            None => Err(LocalDbError::new(format!(
                "durable cut record {} has an invalid format field; expected integer 3",
                file.display()
            ))),
        }
    }

    /// Read and validate the record; `None` only when the file does not exist.
    /// Any other error (permission, I/O, a directory in its place) fails the open:
    /// an unreadable record must never read as "no truncations".
    pub(in crate::distributed::remote_db) fn load(
        path: &Path,
        database: [u8; 16],
        current_epoch: u64,
    ) -> Result<Option<Self>, LocalDbError> {
        let file = path.join(RECORD);
        let Some(payload) = Self::current_payload(&file)? else {
            return Ok(None);
        };
        let record: Self = decode_metadata(&payload).map_err(|error| {
            LocalDbError::new(format!("durable cut record {}: {error}", file.display()))
        })?;
        let ascending = record
            .truncations
            .windows(2)
            .all(|pair| pair[0].epoch < pair[1].epoch);
        let last = record.truncations.last().map(|cut| cut.epoch);
        if record.format != FORMAT
            || record.database != database
            || !ascending
            || last.is_some_and(|epoch| epoch >= current_epoch)
        {
            return Err(LocalDbError::new(format!(
                "durable cut record {} differs from the authority",
                file.display()
            )));
        }
        Ok(Some(record))
    }

    /// A crash after this and before the epoch activates is safe: the next
    /// open finds the same truncation and an empty tracked epoch.
    pub(in crate::distributed::remote_db) fn persist(
        &self,
        path: &Path,
    ) -> Result<(), LocalDbError> {
        let bytes = encode_metadata(self).map_err(LocalDbError::component)?;
        install_metadata(path, RECORD, &bytes).map_err(|error| {
            LocalDbError::new(format!(
                "durable cut record {}: {error}",
                path.join(RECORD).display()
            ))
        })
    }

    /// Drop the truncation of a trimmed fencing generation. Offline open only:
    /// after every owner acknowledged the trim and before a durable-cut actor
    /// starts. Returns whether the record changed.
    pub(in crate::distributed::remote_db) fn forget_retired_generation(
        &mut self,
        generation: u64,
    ) -> bool {
        let before = self.truncations.len();
        self.truncations.retain(|cut| cut.epoch != generation);
        self.truncations.len() != before
    }
}

/// The highest version a fail-stopped database had confirmed, written on the
/// failure path so that an open that recovers less says so. It decides nothing.
pub(in crate::distributed::remote_db) const CONFIRMED: &str = "confirmed-at-fail-stop.v1";

/// The loss for which an open was refused, so that the next one refuses before
/// it fences and reserves no generation, until the configuration names that
/// loss. An open that names it fences and recovers again.
pub(in crate::distributed::remote_db) const REFUSED: &str = "refused-lost-writes.v1";

pub(in crate::distributed::remote_db) fn mark_refused(
    path: &Path,
    lost: LostWrites,
) -> Result<(), LocalDbError> {
    let bytes = encode_metadata(&lost).map_err(LocalDbError::component)?;
    install_metadata(path, REFUSED, &bytes).map_err(LocalDbError::component)
}

/// `None` when no open was refused for lost writes, or the mark cannot be read.
pub(in crate::distributed::remote_db) fn refused_mark(path: &Path) -> Option<LostWrites> {
    read_mark(&path.join(REFUSED))
}

fn read_mark<T: serde::de::DeserializeOwned>(file: &Path) -> Option<T> {
    match read_metadata(file) {
        Ok(mark) => Some(mark),
        Err(StorageError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            eprintln!("unreadable {}: {error}", file.display());
            None
        }
    }
}

pub(in crate::distributed::remote_db) fn mark_confirmed(
    path: &Path,
    version: BatchVersion,
) -> Result<(), LocalDbError> {
    let bytes = encode_metadata(&version).map_err(LocalDbError::component)?;
    install_metadata(path, CONFIRMED, &bytes).map_err(LocalDbError::component)
}

/// `None` when no fail-stop left a mark. A mark that cannot be read is an
/// error: the open would drop what it stands for.
pub(in crate::distributed::remote_db) fn confirmed_mark(
    path: &Path,
) -> Result<Option<BatchVersion>, LocalDbError> {
    let file = path.join(CONFIRMED);
    match read_metadata(&file) {
        Ok(mark) => Ok(Some(mark)),
        Err(StorageError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(LocalDbError::new(format!(
            "open refused: the record of the confirmed writes cannot be read: {}: {error}; \
             removing the file gives up its check for lost writes",
            file.display()
        ))),
    }
}

/// The next open need not report the same loss again: removes the mark of the
/// fail-stop and that of a refused open.
pub(in crate::distributed::remote_db) fn clear_confirmed_mark(path: &Path) {
    for name in [CONFIRMED, REFUSED] {
        let file = path.join(name);
        if let Err(error) = std::fs::remove_file(&file)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!("cannot remove {}: {error}", file.display());
        }
    }
}

/// Refuse an authority directory written under the `committed_witness` recovery
/// contract, which this release does not support. Its commit ledger
/// (`commit-<partition>.log`) sits next to the cut record; native recovery does
/// not use it, so the database must first be flushed and exported by the build
/// that wrote it.
pub(in crate::distributed::remote_db) fn reject_commit_ledgers(
    authority: &Path,
) -> Result<(), LocalDbError> {
    let entries = match std::fs::read_dir(authority) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(LocalDbError::new(format!(
                "commit ledger scan {}: {error}",
                authority.display()
            )));
        }
    };
    let mut ledgers = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| {
            LocalDbError::new(format!(
                "commit ledger scan {}: {error}",
                authority.display()
            ))
        })?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name
            .strip_prefix("commit-")
            .and_then(|rest| rest.strip_suffix(".log"))
            .is_some_and(|stream| !stream.is_empty())
            && entry.file_type().is_ok_and(|kind| kind.is_file())
        {
            ledgers.push(name.to_owned());
        }
    }
    ledgers.sort_unstable();
    let Some(name) = ledgers.first() else {
        return Ok(());
    };
    let stream = name
        .strip_prefix("commit-")
        .and_then(|rest| rest.strip_suffix(".log"))
        .unwrap_or(name);
    Err(LocalDbError::new(format!(
        "commit ledger found for stream {stream}; recovery=committed_witness is not supported. Flush and export this database with the build that wrote it, or create a new database. Native recovery does not use this ledger."
    )))
}
