#!/usr/bin/env python3
"""Snapshot isolation and free-space preflight for the local benchmark storage.

The rehearsal keeps the owner database on a loop ext4 image under
`/var/lib/th-reh/img`. Btrfs snapshots are copy-on-write: a snapshot pins the
image extents that exist when it is made, and every later benchmark write
copies the pinned extent, so the image and all of its churn stay allocated
until the snapshot is deleted. One 700 GiB sparse image therefore turns every
root snapshot into a growing 700 GiB anchor and the free space never comes
back. A nested Btrfs subvolume is not part of a snapshot of its parent, so the
image and the other high-churn trees belong there.

These helpers name the snapshotted subvolume of a path, refuse a large image
inside one, and check the free space of the backing filesystem before a run.
"""
import os
from pathlib import Path
import stat as stat_module
from typing import NamedTuple

SNAPPER_CONFIG_DIR = Path("/etc/snapper/configs")
SYS_BLOCK = Path("/sys/block")
GIB = 1024 ** 3
# Every Btrfs subvolume root directory has this inode. A nested subvolume keeps
# it when it is visible through its parent mount, so the walk below finds a
# nested subvolume that /proc/mounts does not name.
BTRFS_ROOT_INO = 256
# Free space the backing filesystem keeps after a run starts. A benchmark that
# reaches zero free space on Btrfs stalls instead of failing cleanly.
FREE_FLOOR_GIB = 20
FREE_FLOOR_ENV = "TH_DISK_FLOOR_GIB"

_MOUNT_ESCAPES = (("\\040", " "), ("\\011", "\t"), ("\\012", "\n"), ("\\134", "\\"))


class LabStorageError(RuntimeError):
    pass


class Mount(NamedTuple):
    target: str
    source: str
    fstype: str
    options: dict


def _unescape(field):
    for escape, char in _MOUNT_ESCAPES:
        field = field.replace(escape, char)
    return field


def covering_mount(path, mounts=None):
    """The mount whose target longest-prefixes `path`, or None."""
    text = str(Path(path).resolve())
    lines = (Path("/proc/mounts").read_text().splitlines()
             if mounts is None else mounts)
    best = None
    for line in lines:
        fields = line.split()
        if len(fields) < 4:
            continue
        target = _unescape(fields[1])
        if not (target == "/" or text == target
                or text.startswith(target.rstrip("/") + "/")):
            continue
        if best is not None and len(target) <= len(best.target):
            continue
        options = dict(item.split("=", 1) if "=" in item else (item, "")
                       for item in fields[3].split(","))
        best = Mount(target, fields[0].split("[", 1)[0], fields[2], options)
    return best


def subvolume_root(path, *, mounts=None, stat=os.stat):
    """The nearest Btrfs subvolume root that contains `path`, or None.

    The parent mount does not name a nested subvolume, so the walk identifies
    it by its root inode. Only a Btrfs path is walked: another filesystem can
    also have an inode 256.
    """
    found = covering_mount(path, mounts)
    if found is None:
        raise LabStorageError(f"no mount covers {path}")
    if found.fstype != "btrfs":
        return None
    current = Path(path).resolve()
    try:
        while True:
            info = stat(current)
            if (stat_module.S_ISDIR(info.st_mode)
                    and info.st_ino == BTRFS_ROOT_INO):
                return current
            if current.parent == current:
                return None
            current = current.parent
    except OSError as error:
        raise LabStorageError(
            f"cannot inspect the Btrfs subvolume of {path}: {error}") from error


def _snapper_values(text):
    values = {}
    for line in text.splitlines():
        if line.lstrip().startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"')
    return values


def snapper_subvolumes(config_dir=SNAPPER_CONFIG_DIR, *, mounts=None, stat=os.stat):
    """The Btrfs subvolume roots that the Snapper configs in `config_dir` snapshot."""
    directory = Path(config_dir)
    result = set()
    if not directory.is_dir():
        return result
    for config in sorted(directory.iterdir()):
        if not config.is_file():
            continue
        target = _snapper_values(config.read_text()).get("SUBVOLUME")
        if not target:
            continue
        try:
            root = subvolume_root(target, mounts=mounts, stat=stat)
        except LabStorageError:
            continue
        if root is not None:
            result.add(root)
    return result


def require_unsnapshotted(path, *, config_dir=SNAPPER_CONFIG_DIR,
                          mounts=None, stat=os.stat):
    """Refuse a path inside a Btrfs subvolume that Snapper snapshots."""
    found = covering_mount(path, mounts)
    if found is None:
        raise LabStorageError(f"no mount covers {path}")
    if found.fstype != "btrfs":
        return found
    root = subvolume_root(path, mounts=mounts, stat=stat)
    if root is None:
        raise LabStorageError(
            f"cannot name the Btrfs subvolume of {path} ({found.target})")
    covered = snapper_subvolumes(config_dir, mounts=mounts, stat=stat)
    if root in covered:
        names = ", ".join(sorted(str(item) for item in covered))
        raise LabStorageError(
            f"{path} is inside the Btrfs subvolume {root}, which Snapper "
            f"snapshots ({names}). A snapshot pins the image extents and every "
            "later write copies them, so the image and its churn stay allocated "
            "in every snapshot. Put it in a nested subvolume outside the "
            "snapshotted one, for example /var/lib/th-reh/img.")
    return found


def free_bytes(path):
    """Free bytes of the filesystem that holds `path`."""
    stats = os.statvfs(str(path))
    return stats.f_bavail * stats.f_frsize


def free_floor_bytes():
    """The free space a run leaves on the backing filesystem."""
    value = os.environ.get(FREE_FLOOR_ENV)
    return int(round(float(value) * GIB)) if value else FREE_FLOOR_GIB * GIB


def require_free_space(path, needed=0, reserve=0):
    """Refuse when `path` has less than `needed` plus `reserve` bytes free."""
    available = free_bytes(path)
    if available < needed + reserve:
        raise LabStorageError(
            f"{path} has {available / GIB:.1f} GiB free; "
            f"{needed / GIB:.1f} GiB is needed and "
            f"{reserve / GIB:.1f} GiB must stay free")
    return available


def _kernel_unescape(text):
    # sysfs escape sequences: \x20 for a space and \x0a for a newline.
    out = []
    index = 0
    while index < len(text):
        if text[index] == "\\" and text[index + 1:index + 2] == "x":
            out.append(chr(int(text[index + 2:index + 4], 16)))
            index += 4
            continue
        out.append(text[index])
        index += 1
    return "".join(out)


def loop_backing_file(source, sys_block=SYS_BLOCK):
    """The file behind a loop device, from the kernel's sysfs record."""
    name = Path(source).name
    if not name.startswith("loop"):
        raise LabStorageError(f"{source} is not a loop device")
    record = Path(sys_block) / name / "loop" / "backing_file"
    try:
        text = record.read_text().strip()
    except OSError as error:
        raise LabStorageError(
            f"cannot read the backing file of {source}: {error}") from error
    if not text:
        raise LabStorageError(f"{source} has no backing file")
    return Path(_kernel_unescape(text))


def image_backing_path(work_root, *, mounts=None, sys_block=SYS_BLOCK):
    """The file that backs the loop mount of `work_root`.

    A work root that is not a loop mount is its own backing path, so the
    isolation check still names the filesystem the run writes to.
    """
    found = covering_mount(work_root, mounts)
    if found is None:
        raise LabStorageError(f"no mount covers {work_root}")
    if not found.source.startswith("/dev/loop"):
        return Path(work_root)
    return loop_backing_file(found.source, sys_block)


def require_image_storage(work_root, *, config_dir=SNAPPER_CONFIG_DIR,
                          mounts=None, sys_block=SYS_BLOCK, stat=os.stat,
                          floor=0):
    """Refuse a benchmark image inside a snapshotted subvolume or without space.

    Returns the image backing path and the free bytes of its filesystem.
    """
    backing = image_backing_path(work_root, mounts=mounts, sys_block=sys_block)
    require_unsnapshotted(backing, config_dir=config_dir, mounts=mounts, stat=stat)
    available = require_free_space(backing.parent, 0, floor)
    return backing, available
