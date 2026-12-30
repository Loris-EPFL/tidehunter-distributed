mod access;

use super::*;
use crate::distributed::storage::live_append::append_frame;
use crate::distributed::tcp::progress_wait::tests::live_fixture;
use crate::distributed::tcp::tests::{config, metrics};

impl NodeInventory {
    /// Write-protect the files of `epoch` still in use and leave them
    /// undrained, as a fence that failed at its drain does.
    pub(in crate::distributed::tcp) fn protect_undrained<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
        epoch: u64,
    ) -> Result<(), TcpError> {
        if let Some(target) = live_target(inventory, slot)? {
            Self::protect_live_targets(inventory, target, epoch)?;
        }
        Ok(())
    }

    /// Fence an exclusively owned inventory. A live inventory needs its target
    /// registry: use `fence` with the lifecycle gate instead.
    pub(crate) fn fence_to(&mut self, epoch: u64) -> Result<NodeStatus, TcpError> {
        let mut inventory = self;
        Self::fence(
            &mut inventory,
            &mut LifecycleSlot::default(),
            epoch,
            &[],
            false,
            |_| Ok(()),
        )
    }

    /// Seal an exclusively owned inventory. A live inventory needs its target
    /// registry: use `seal_epoch` with the lifecycle gate instead.
    pub(crate) fn seal(&mut self, epoch: u64) -> Result<(), TcpError> {
        let mut inventory = self;
        Self::seal_epoch(&mut inventory, &mut LifecycleSlot::default(), epoch, |_| {
            Ok(())
        })
    }
}

/// An inventory with the journal-only live target under `root`.
fn open_live_inventory(config: &mut NodeConfig, root: &Path) -> Result<NodeInventory, TcpError> {
    let configfs = live_fixture(config, root);
    with_live_target_fixture(configfs, || NodeInventory::open(config.clone(), metrics()))
}

/// Fence through the lifecycle gate the inventory owns, as a live target
/// requires.
fn fence(inventory: &mut NodeInventory, epoch: u64) -> Result<NodeStatus, TcpError> {
    let lifecycle = inventory.lifecycle.clone();
    let mut slot = lifecycle.lock();
    NodeInventory::fence(&mut &mut *inventory, &mut slot, epoch, &[], false, |_| {
        Ok(())
    })
}

fn seal(inventory: &mut NodeInventory, epoch: u64) -> Result<(), TcpError> {
    let lifecycle = inventory.lifecycle.clone();
    let mut slot = lifecycle.lock();
    NodeInventory::seal_epoch(&mut &mut *inventory, &mut slot, epoch, |_| Ok(()))
}

/// Write `value` as `file` in a closed owner root and check that open
/// fails with legacy `mode` before any mutation.
fn assert_legacy_open_rejected(file: &str, value: serde_yaml::Value, mode: &str) {
    let temporary = tempdir::TempDir::new("node-legacy-state").unwrap();
    let config = config(&temporary.path().join("node"));
    let mut inventory = NodeInventory::open(config.clone(), metrics()).unwrap();
    inventory.fence_to(1).unwrap();
    drop(inventory);
    install_metadata(&config.root, file, &encode_metadata(&value).unwrap()).unwrap();
    let listing = || {
        let mut names: Vec<_> = fs::read_dir(&config.root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let (before, manifest) = (listing(), fs::read(config.root.join(MANIFEST)).unwrap());
    let error = match NodeInventory::open(config.clone(), metrics()) {
        Ok(_) => panic!("legacy owner state {mode} opened"),
        Err(error) => error.to_string(),
    };
    assert!(
        error.contains(&format!(
            "unsupported legacy distributed mode {mode}: use archive/multi-design"
        )),
        "{error}"
    );
    assert_eq!(listing(), before);
    assert_eq!(fs::read(config.root.join(MANIFEST)).unwrap(), manifest);
}

fn legacy_marker(spdk: serde_yaml::Value, export_mode: Option<&str>) -> serde_yaml::Value {
    let mut config = serde_yaml::Mapping::new();
    config.insert("address".into(), "127.0.0.1".into());
    config.insert("spdk".into(), spdk);
    if let Some(mode) = export_mode {
        config.insert("export_mode".into(), mode.into());
    }
    let mut marker = serde_yaml::Mapping::new();
    marker.insert("config".into(), config.into());
    marker.insert("identity".into(), serde_yaml::Mapping::new().into());
    marker.into()
}
