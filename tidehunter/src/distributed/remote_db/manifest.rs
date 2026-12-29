//! The authority manifest: the durable record of one database's storage
//! geometry, endpoints and fencing generations.

use super::*;

pub(super) const MANIFEST: &str = "tcp-database-authority-v1";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct AuthorityManifest {
    pub(super) format: u32,
    pub(super) storage: LocalInventoryConfig,
    #[serde(flatten)]
    pub(super) mode: AuthorityMode,
    pub(super) endpoints: Vec<RemoteEndpoint>,
    pub(super) shape_yaml: String,
    /// The data-plane mode and initiator identity survive authority reopen.
    #[serde(default)]
    pub(super) live_nvme_identity: Option<(String, [u8; 16])>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) live_nvme_owner_identities:
        BTreeMap<u32, crate::distributed::tcp::LiveInitiatorIdentity>,
    /// Next fencing generation to allocate; never reused (L1).
    pub(super) next_generation: u64,
    /// Retained generations, strictly ascending; see `fencing_generations`.
    pub(super) generations: Vec<AuthorityGeneration>,
    /// Excluded generation whose owner trims are not all acknowledged yet.
    pub(super) trim_pending: Option<u64>,
    /// Adopted relocation callback starts, ascending by `(partition,
    /// generation)`; they only rise (`callback_starts`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) callback_starts: Vec<CallbackStart>,
    pub(super) lifecycle: Option<AuthorityLifecycle>,
    pub(super) owner_control: Option<OwnerControlConfig>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct AuthorityMode {
    /// Always `wal_replay`. Kept so that a legacy manifest (absent field means
    /// `on_disk`, or `memory_only`) fails open with a named mode.
    #[serde(default = "legacy_manifest_history")]
    pub(super) history_persistence: String,
    /// Presence markers of the removed per-cell checkpoint mode. Exact never
    /// writes these keys; any present value, explicit null included, fails
    /// open as a legacy mode.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub(super) checkpoint_mode: Option<serde_yaml::Value>,
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub(super) cell_checkpoint: Option<serde_yaml::Value>,
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub(super) cell_checkpoint_obsolete: Option<serde_yaml::Value>,
}

/// A present key is `Some`, even when its value is null; only an absent key
/// takes the `None` default. Plain `Option` would read null as absent.
pub(super) fn present_value<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<serde_yaml::Value>, D::Error> {
    serde_yaml::Value::deserialize(deserializer).map(Some)
}

pub(super) const MANIFEST_HISTORY: &str = "wal_replay";
/// Authority manifest format of the removed per-cell checkpoint mode.
pub(super) const PER_CELL_MANIFEST_FORMAT: u32 = 5;

pub(super) fn legacy_manifest_history() -> String {
    "on_disk".into()
}

pub(super) fn legacy_mode_error(mode: &str) -> LocalDbError {
    LocalDbError::new(format!(
        "unsupported legacy distributed mode {mode}: use archive/multi-design"
    ))
}

impl AuthorityMode {
    /// Reject manifests of removed modes before any fence or cleanup.
    pub(super) fn reject_legacy_mode(&self, format: u32) -> Result<(), LocalDbError> {
        if format == PER_CELL_MANIFEST_FORMAT
            || self.checkpoint_mode.is_some()
            || self.cell_checkpoint.is_some()
            || self.cell_checkpoint_obsolete.is_some()
        {
            return Err(legacy_mode_error("per_cell"));
        }
        if self.history_persistence != MANIFEST_HISTORY {
            return Err(legacy_mode_error(&self.history_persistence));
        }
        Ok(())
    }
}

pub(super) fn new_authority_manifest(
    config: &RemoteDatabaseConfig,
    shape_yaml: &str,
) -> AuthorityManifest {
    AuthorityManifest {
        format: fencing_generations::AUTHORITY_FORMAT,
        storage: config.storage.clone(),
        mode: AuthorityMode {
            history_persistence: MANIFEST_HISTORY.into(),
            checkpoint_mode: None,
            cell_checkpoint: None,
            cell_checkpoint_obsolete: None,
        },
        endpoints: config.endpoints.clone(),
        shape_yaml: shape_yaml.to_owned(),
        live_nvme_identity: Some((config.live_nvme.host_nqn.clone(), config.live_nvme.host_id)),
        live_nvme_owner_identities: config.live_nvme.owner_identities.clone(),
        next_generation: 1,
        generations: Vec::new(),
        trim_pending: None,
        callback_starts: Vec::new(),
        lifecycle: None,
        owner_control: None,
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct StreamPosition {
    pub(super) partition: u32,
    pub(super) epoch: u64,
    pub(super) last_offset: Option<u64>,
    pub(super) durable_end: u64,
    pub(super) complete: bool,
}

/// R1 durable callback cursor of one stream: the next relocation scan of
/// `(partition, fencing_generation)` starts at file-aligned offset `from`.
/// Monotone across adopted cursors; never an owner replay cursor.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(super) struct CallbackStart {
    pub(super) partition: u32,
    pub(super) fencing_generation: u64,
    pub(super) from: u64,
}

pub(super) fn persist_manifest(
    path: &Path,
    manifest: &AuthorityManifest,
    category: CoordinatorIoCategory,
) -> Result<FileIo, LocalDbError> {
    coordinator_io::install_counted(
        path,
        MANIFEST,
        &encode_metadata(manifest).map_err(LocalDbError::component)?,
        category,
    )
    .map_err(LocalDbError::component)
}
