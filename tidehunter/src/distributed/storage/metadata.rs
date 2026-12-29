//! The metadata files of a log directory: registration and SEAL records, the
//! synced rename that installs them, and the WAL file names beside them.

use super::*;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(super) struct Registration {
    pub(super) format: u32,
    pub(super) config: PartitionConfig,
    pub(super) shape_yaml: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(super) struct SealedEnd {
    pub(super) format: u32,
    pub(super) epoch: u64,
    pub(super) generation: u64,
    pub(super) physical_end: u64,
}

/// Version 6: without the frame count.
pub(super) const SEAL_FORMAT: u32 = 6;

/// The stored SEAL of stream `(epoch, generation)` in `path`.
pub(super) fn read_seal(
    path: &Path,
    epoch: u64,
    generation: u64,
) -> Result<SealedEnd, StorageError> {
    let seal: SealedEnd = read_metadata(&path.join(SEAL))?;
    if seal.format != SEAL_FORMAT {
        return Err(StorageError::Invalid(
            "sealed WAL of an older format: load the database again into a new directory",
        ));
    }
    if seal.epoch != epoch || seal.generation != generation {
        return Err(StorageError::Invalid("sealed WAL identity mismatch"));
    }
    Ok(seal)
}

/// What the coordinator's stored index says about a stream to recover. The
/// default reads the whole stream.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScanStart {
    /// Batches below are in the stored index: the scan starts at the frame that
    /// holds this offset.
    pub replay_from: u64,
    /// End of the last frame the owner had reported synced: a scan that stops
    /// below it has lost synced data.
    pub synced_end: u64,
}

/// Read the durable sealed end used by generation trim after the log is closed.
pub(crate) fn trim_sealed_end(path: &Path, generation: u64) -> Result<Option<u64>, StorageError> {
    let seal_path = path.join(SEAL);
    match fs::symlink_metadata(&seal_path) {
        Ok(metadata) if metadata.file_type().is_file() => {}
        Ok(_) => return Err(StorageError::Invalid("invalid sealed WAL metadata")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    Ok(Some(read_seal(path, generation, generation)?.physical_end))
}

/// Persist the zero end for a never-activated generation before trim intent.
pub(crate) fn install_empty_trim_seal(path: &Path, generation: u64) -> Result<(), StorageError> {
    if let Some(end) = trim_sealed_end(path, generation)? {
        return if end == 0 {
            // A prior rename may have succeeded before its directory sync failed.
            File::open(path)?.sync_all()?;
            Ok(())
        } else {
            Err(StorageError::Invalid(
                "abandoned generation has nonzero sealed end",
            ))
        };
    }
    let seal = SealedEnd {
        format: SEAL_FORMAT,
        epoch: generation,
        generation,
        physical_end: 0,
    };
    install_metadata(path, SEAL, &encode_metadata(&seal)?)?;
    Ok(())
}

pub(crate) fn encode_metadata(value: &impl Serialize) -> Result<Vec<u8>, StorageError> {
    let bytes = serde_yaml::to_string(value)
        .map_err(|_| StorageError::Invalid("metadata serialization failed"))?
        .into_bytes();
    if bytes.len() as u64 + 8 > MAX_METADATA_BYTES {
        return Err(StorageError::Invalid("metadata exceeds limit"));
    }
    Ok(CrcFrame::new(&bytes).as_ref().to_vec())
}

pub(crate) fn read_metadata<T: serde::de::DeserializeOwned>(
    path: &Path,
) -> Result<T, StorageError> {
    decode_metadata(&read_metadata_payload(path)?)
}

/// Decode the payload [`read_metadata_payload`] returned.
pub(crate) fn decode_metadata<T: serde::de::DeserializeOwned>(
    payload: &[u8],
) -> Result<T, StorageError> {
    serde_yaml::from_slice(payload).map_err(|_| StorageError::Invalid("metadata format invalid"))
}

/// The checked payload of a metadata file, for a caller that decodes it twice.
pub(crate) fn read_metadata_payload(path: &Path) -> Result<Vec<u8>, StorageError> {
    let file = File::open(path)?;
    if file.metadata()?.len() > MAX_METADATA_BYTES {
        return Err(StorageError::Invalid("metadata exceeds limit"));
    }
    let mut bytes = Vec::new();
    file.take(MAX_METADATA_BYTES + 1).read_to_end(&mut bytes)?;
    let payload = CrcFrame::read_from_slice(&bytes, 0)
        .map_err(|_| StorageError::Invalid("metadata CRC invalid"))?;
    if payload.len() + 8 != bytes.len() {
        return Err(StorageError::Invalid("metadata trailing bytes"));
    }
    // The frame header precedes the payload.
    bytes.drain(..8);
    Ok(bytes)
}

pub(crate) fn install_metadata(path: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let temporary = path.join(format!(".{name}.pending"));
    // Exclusive directory ownership makes replacing an interrupted temporary
    // safe; the authoritative file is only changed by a synced rename.
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(temporary, path.join(name))?;
    File::open(path)?.sync_all()
}

pub(super) fn wal_file_entry(
    entry: &fs::DirEntry,
    config: &PartitionConfig,
) -> Result<Option<(u64, u64)>, StorageError> {
    let Some(id) = wal_file_id(entry)? else {
        return Ok(None);
    };
    let metadata = entry.metadata()?;
    if !entry.file_type()?.is_file() || metadata.len() > config.wal_file_bytes {
        return Err(StorageError::Invalid("invalid WAL file"));
    }
    id.checked_mul(config.wal_file_bytes)
        .ok_or(StorageError::Invalid("WAL file offset overflow"))?;
    Ok(Some((id, metadata.len())))
}

/// The file index a log directory entry names, `None` for another file.
pub(super) fn wal_file_id(entry: &fs::DirEntry) -> Result<Option<u64>, StorageError> {
    let name = entry.file_name();
    let name = name
        .to_str()
        .ok_or(StorageError::Invalid("non-UTF8 log filename"))?;
    if !name.starts_with("wal") {
        return Ok(None);
    }
    let name = name
        .strip_prefix("wal_")
        .ok_or(StorageError::Invalid("invalid WAL filename"))?;
    if name.len() != 16
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(StorageError::Invalid("noncanonical WAL filename"));
    }
    u64::from_str_radix(name, 16)
        .map(Some)
        .map_err(|_| StorageError::Invalid("invalid WAL filename"))
}

pub(super) fn highest_wal_end(path: &Path, config: &PartitionConfig) -> Result<u64, StorageError> {
    let mut end = 0;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let Some((id, length)) = wal_file_entry(&entry, config)? else {
            continue;
        };
        let length = length
            .max(config.fragment_bytes)
            .div_ceil(config.fragment_bytes)
            .checked_mul(config.fragment_bytes)
            .ok_or(StorageError::Invalid("WAL length overflow"))?;
        end = end.max(
            id.checked_mul(config.wal_file_bytes)
                .and_then(|base| base.checked_add(length))
                .ok_or(StorageError::Invalid("WAL file offset overflow"))?,
        );
    }
    Ok(end)
}

