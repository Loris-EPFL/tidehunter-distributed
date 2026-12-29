//! Checks of the target configuration and of the protected paths.
use super::*;

pub(super) fn nqn_valid(s: &str) -> bool {
    s.starts_with("nqn.")
        && s.len() > 4
        && s.len() <= 223
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b':' | b'-'))
}

/// The DB/partition scope shared by every owned configfs object: the
/// coordinator host NQN without its trailing `host`. It keeps the NQN prefix,
/// so `scope + "commission"` is itself a valid initiator NQN.
pub(super) fn owner_scope(host_nqn: &str) -> io::Result<&str> {
    host_nqn
        .strip_suffix("host")
        .filter(|scope| scope.starts_with(NQN_PREFIX) && scope.ends_with('-'))
        .ok_or_else(|| invalid("invalid target configuration"))
}

pub(super) fn check_path(path: &Path, private: bool) -> io::Result<()> {
    if !path.is_absolute()
        || path
            .components()
            .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
    {
        return Err(invalid("path must be absolute and canonical"));
    }
    for p in path.ancestors() {
        let m = fs::symlink_metadata(p)
            .map_err(|e| path_error("inspect protected target path", p, e))?;
        if m.file_type().is_symlink() || m.uid() != 0 || m.mode() & 0o022 != 0 {
            return Err(invalid("path is not root protected"));
        }
    }
    if private
        && fs::metadata(path)
            .map_err(|e| path_error("inspect target state permissions", path, e))?
            .mode()
            & 0o077
            != 0
    {
        return Err(invalid("state directory is not private"));
    }
    Ok(())
}

pub(crate) fn validate_config(c: &LiveTargetConfig) -> io::Result<()> {
    if c.address.parse::<IpAddr>().is_err()
        || !nqn_valid(&c.host_nqn)
        || c.service == 0
        || c.port_id == 0
        || c.commissioning_service == 0
        || c.commissioning_port_id == 0
        || c.port_id == c.commissioning_port_id
        || (c.address.parse::<IpAddr>().ok() == Some(IpAddr::from([127, 0, 0, 1]))
            && c.service == c.commissioning_service)
    {
        return Err(invalid("invalid target configuration"));
    }
    owner_scope(&c.host_nqn)?;
    Ok(())
}

pub(super) fn check_configfs() -> io::Result<()> {
    // The mount table is consulted on every production open; a normal directory
    // masquerading as nvmet must never turn a disable into a successful no-op.
    let mounts = fs::read_to_string("/proc/self/mountinfo")
        .map_err(|e| path_error("read mount table", Path::new("/proc/self/mountinfo"), e))?;
    let mut covering: Option<(&str, &str)> = None;
    for line in mounts.lines() {
        let Some((before, after)) = line.split_once(" - ") else {
            continue;
        };
        let Some(mount) = before.split_whitespace().nth(4) else {
            continue;
        };
        let Some(kind) = after.split_whitespace().next() else {
            continue;
        };
        if (CONFIGFS == mount
            || CONFIGFS
                .strip_prefix(mount)
                .is_some_and(|s| s.starts_with('/')))
            && covering.is_none_or(|(previous, _)| mount.len() >= previous.len())
        {
            covering = Some((mount, kind));
        }
    }
    if covering.is_none_or(|(_, kind)| kind != "configfs")
        || !fs::metadata(CONFIGFS)
            .map_err(|e| path_error("inspect nvmet configfs", Path::new(CONFIGFS), e))?
            .is_dir()
    {
        return Err(invalid("nvmet is not on mounted configfs"));
    }
    Ok(())
}
