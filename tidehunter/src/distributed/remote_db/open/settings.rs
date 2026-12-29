//! The resolved settings of an open, written for operators.

use super::*;

/// Resolved settings written at the end of a successful distributed open.
pub(in crate::distributed::remote_db) const EFFECTIVE_SETTINGS_FILE: &str =
    "effective-settings.json";

/// Writes the resolved distributed settings file in the coordinator directory.
///
/// The document contains no credentials: only the resolved
/// `RemoteDatabaseConfig`, its hybrid index configuration, the key shape, and
/// the settings each owner reported when it served this epoch. The temporary
/// file is created beside the target so the rename is atomic on one filesystem.
pub(in crate::distributed::remote_db) fn write_effective_settings(
    path: &Path,
    config: &RemoteDatabaseConfig,
    shape_yaml: &str,
    owners: &[NodeStatus],
) -> Result<(), LocalDbError> {
    let mut owner_rows: Vec<_> = owners
        .iter()
        .map(|status| {
            serde_json::json!({
                "partition": status.partition.partition,
                "shape_yaml": status.shape_yaml,
                "max_frame_bytes": status.max_frame_bytes,
                "max_reads": status.max_reads,
                "recovery_page_batches": status.recovery_page_batches,
                "live_nvmeof": status.live_nvmeof,
                "batch_limits": status.partition.batch_limits,
                "group_limits": status.partition.group_limits,
                "fragment_bytes": status.partition.fragment_bytes,
                "wal_file_bytes": status.partition.wal_file_bytes,
                "max_batches": status.partition.max_batches,
                "max_reference_metadata_bytes": status.partition.max_reference_metadata_bytes,
                "inventory_partitions": status.partition.inventory.partitions,
            })
        })
        .collect();
    owner_rows.sort_by_key(|row| row["partition"].as_u64());
    let document = serde_json::json!({
        "schema_version": 1,
        "remote_database_config": config,
        "hybrid_index_config": &config.index,
        "key_shape_yaml": shape_yaml,
        "owners": owner_rows,
    });
    let bytes = serde_json::to_vec_pretty(&document).map_err(LocalDbError::component)?;
    let target = path.join(EFFECTIVE_SETTINGS_FILE);
    let temporary = path.join(format!(".{EFFECTIVE_SETTINGS_FILE}.tmp"));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temporary)
        .map_err(|error| {
            LocalDbError::with_kind(
                error.kind(),
                format!("create {}: {error}", temporary.display()),
            )
        })?;
    let written = file.write_all(&bytes).and_then(|()| file.flush());
    drop(file);
    if let Err(error) = written {
        let _ = std::fs::remove_file(&temporary);
        return Err(LocalDbError::with_kind(
            error.kind(),
            format!("write {}: {error}", temporary.display()),
        ));
    }
    std::fs::rename(&temporary, &target).map_err(|error| {
        let _ = std::fs::remove_file(&temporary);
        LocalDbError::with_kind(
            error.kind(),
            format!(
                "rename {} to {}: {error}",
                temporary.display(),
                target.display()
            ),
        )
    })
}
