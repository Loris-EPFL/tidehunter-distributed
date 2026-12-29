//! Ordinary filesystem attributes model configfs for tests. They do not model
//! kernel I/O and give no evidence of target drain semantics.
use super::{LiveTargetConfig, LiveTargetIdentity, LiveTargetManager, hooks, invalid, path_error};
use std::fs::{self, OpenOptions};
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

impl LiveTargetManager {
    /// Ordinary-file fixture: no kernel target proves target I/O drain.
    pub(crate) fn open_fixture(config: LiveTargetConfig, configfs: PathBuf) -> io::Result<Self> {
        Self::open_inner(config, configfs, true, None, hooks::Hooks::default())
    }

    pub(crate) fn open_existing_fixture(
        config: LiveTargetConfig,
        configfs: PathBuf,
        expected: LiveTargetIdentity,
    ) -> io::Result<Self> {
        Self::open_inner(
            config,
            configfs,
            true,
            Some(expected),
            hooks::Hooks::default(),
        )
    }

    /// The attributes configfs creates together with a directory.
    pub(super) fn fixture_attributes(&self, relative: &Path) -> io::Result<()> {
        if !self.fixture {
            return Ok(());
        }
        let p = self.full(relative)?;
        let parts: Vec<_> = relative
            .components()
            .map(|p| p.as_os_str().to_string_lossy().into_owned())
            .collect();
        if parts.len() == 2 && parts[0] == "ports" {
            fs::create_dir(p.join("subsystems"))?;
            for name in ["addr_trtype", "addr_adrfam", "addr_traddr", "addr_trsvcid"] {
                fs::write(p.join(name), "")?;
            }
            fs::write(p.join("param_inline_data_size"), "-1")?;
        } else if parts.len() == 2 && parts[0] == "subsystems" {
            fs::create_dir(p.join("namespaces"))?;
            fs::create_dir(p.join("allowed_hosts"))?;
            fs::write(p.join("attr_allow_any_host"), "0")?;
        } else if parts.len() == 4 && parts[0] == "subsystems" && parts[2] == "namespaces" {
            for name in ["device_path", "device_uuid", "buffered_io", "enable"] {
                fs::write(p.join(name), if name == "enable" { "0" } else { "" })?;
            }
        }
        Ok(())
    }

    /// The kernel removes a directory's attributes with the directory.
    pub(super) fn fixture_remove_attributes(&self, relative: &Path) -> io::Result<()> {
        if !self.fixture {
            return Ok(());
        }
        self.remove_fixture_tree(relative)
    }

    fn remove_fixture_tree(&self, relative: &Path) -> io::Result<()> {
        let p = self.full(relative)?;
        if fs::symlink_metadata(&p)?.file_type().is_symlink() {
            return Ok(());
        }
        for entry in fs::read_dir(p)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                self.remove_fixture_tree(&relative.join(entry.file_name()))?;
                fs::remove_dir(entry.path())?;
            } else if entry.file_type()?.is_file() {
                fs::remove_file(entry.path())?;
            } else {
                return Err(invalid("unexpected fixture object"));
            }
        }
        Ok(())
    }

    /// The write-protection marker is the one attribute a fixture creates on
    /// demand; every other one must already exist, as in configfs.
    pub(super) fn fixture_write_protect_file(
        &self,
        relative: &Path,
        path: &Path,
    ) -> io::Result<()> {
        if !self.fixture
            || relative
                .file_name()
                .is_none_or(|name| name != "write_protect")
        {
            return Ok(());
        }
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(path)
            .map_err(|e| path_error("create target attribute", path, e))?;
        Ok(())
    }
}
