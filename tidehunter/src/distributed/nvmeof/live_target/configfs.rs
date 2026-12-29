//! The configfs changes, each one step a test can cut.
use super::*;

pub(super) fn subsystem_path(nqn: &str) -> PathBuf {
    PathBuf::from("subsystems").join(nqn)
}

impl LiveTargetManager {
    pub(super) fn port_link(&self, port: u16, nqn: &str) -> PathBuf {
        PathBuf::from("ports")
            .join(port.to_string())
            .join("subsystems")
            .join(nqn)
    }

    /// Unlink one subsystem from the public and the commissioning port.
    pub(super) fn remove_port_links(&self, nqn: &str) -> io::Result<()> {
        for port in [self.config.port_id, self.config.commissioning_port_id] {
            self.remove_link_if_present(&self.port_link(port, nqn))?;
        }
        Ok(())
    }

    pub(super) fn remove_allowed_hosts(&self, sub: &Path) -> io::Result<()> {
        let allowed = sub.join("allowed_hosts");
        for entry in configfs_entries(&self.full(&allowed)?)? {
            self.remove_link(&allowed.join(entry.file_name()))?;
        }
        Ok(())
    }
}

pub(super) fn attribute(p: &Path) -> io::Result<String> {
    Ok(fs::read_to_string(p)
        .map_err(|e| path_error("read target attribute", p, e))?
        .trim()
        .to_owned())
}

pub(super) fn optional_attribute(p: &Path) -> io::Result<Option<String>> {
    match fs::read_to_string(p) {
        Ok(value) => Ok(Some(value.trim().to_owned())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(path_error("read target attribute", p, error)),
    }
}

/// Writes one existing configfs attribute and reads it back.
pub(super) fn write_attribute(path: &Path, value: &str) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .map_err(|e| path_error("open target attribute for write", path, e))?;
    file.write_all(value.as_bytes())
        .map_err(|e| path_error("write target attribute", path, e))?;
    if attribute(path)? != value {
        return Err(invalid("configfs attribute readback mismatch"));
    }
    Ok(())
}

impl LiveTargetManager {
    pub(super) fn full(&self, relative: &Path) -> io::Result<PathBuf> {
        if relative.as_os_str().is_empty()
            || relative
                .components()
                .any(|c| !matches!(c, Component::Normal(_)))
        {
            return Err(invalid("invalid registered configfs path"));
        }
        Ok(self.configfs.join(relative))
    }

    pub(super) fn create_dir(&self, relative: &Path) -> io::Result<PathBuf> {
        let full = self.full(relative)?;
        self.hooks.configfs_step(self.fixture)?;
        fs::create_dir(&full).map_err(|e| path_error("create configfs directory", &full, e))?;
        // configfs creates a directory's attributes with the directory. The
        // fixture models that before any later step.
        self.fixture_attributes(relative)?;
        Ok(full)
    }

    pub(super) fn create_link(&self, relative: &Path, destination: &Path) -> io::Result<()> {
        let full = self.full(relative)?;
        let target = self.full(destination)?;
        self.hooks.configfs_step(self.fixture)?;
        symlink(&target, &full).map_err(|e| path_error("create configfs link", &full, e))
    }

    pub(super) fn link_if_absent(&self, relative: &Path, destination: &Path) -> io::Result<()> {
        let full = self.full(relative)?;
        match fs::symlink_metadata(&full) {
            Ok(_) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.create_link(relative, destination)
            }
            Err(error) => Err(path_error("inspect configfs link", &full, error)),
        }
    }

    pub(super) fn remove_link(&self, relative: &Path) -> io::Result<()> {
        let full = self.full(relative)?;
        self.hooks.configfs_step(self.fixture)?;
        fs::remove_file(&full).map_err(|e| path_error("remove configfs link", &full, e))
    }

    pub(super) fn remove_link_if_present(&self, relative: &Path) -> io::Result<()> {
        let full = self.full(relative)?;
        match fs::symlink_metadata(&full) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(path_error("inspect configfs link", &full, error)),
            Ok(_) => self.remove_link(relative),
        }
    }

    pub(super) fn remove_dir(&self, relative: &Path) -> io::Result<()> {
        let full = self.full(relative)?;
        // Fail before the fixture child cleanup, so a crash leaves a complete
        // object that the next scan can recognize instead of an empty shell.
        self.hooks.configfs_step(self.fixture)?;
        self.fixture_remove_attributes(relative)?;
        fs::remove_dir(&full).map_err(|e| path_error("remove configfs directory", &full, e))
    }

    pub(super) fn put(&self, relative: &Path, value: &str) -> io::Result<()> {
        let path = self.full(relative)?;
        self.hooks.configfs_step(self.fixture)?;
        self.fixture_write_protect_file(relative, &path)?;
        write_attribute(&path, value)
    }
}
