#!/usr/bin/env python3
"""Create the loop ext4 benchmark image inside an unsnapshotted subvolume.

The rehearsal owners and the coordinator store run on the ext4 loop image
`/var/lib/th-reh/img/lab-ext4.img`, mounted at `/var/lib/th-reh/ext4`. The
image must not live in a subvolume that Snapper snapshots: a snapshot pins the
image extents and every later write copies them, so the image and its churn
stay allocated until the snapshot is deleted.

The command refuses a snapshotted location and a size the backing filesystem
cannot hold, then creates the image, checks it, mounts it and trims it:

    python3 experiments/gcp-rdma/provision_lab_image.py \
        /var/lib/th-reh/img/lab-ext4.img --size-gib 700

`--check` runs the preflight only, against the location of an existing image.
"""
import argparse
import os
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import lab_storage  # noqa: E402

MKFS = ("mkfs.ext4", "-F", "-T", "largefile4",
        "-E", "lazy_itable_init=0,lazy_journal_init=0")
DEFAULT_SIZE_GIB = 700
DEFAULT_MOUNT = Path("/var/lib/th-reh/ext4")


def run(argv):
    result = subprocess.run([str(item) for item in argv],
                            capture_output=True, text=True)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()
        raise lab_storage.LabStorageError(
            " ".join(str(item) for item in argv) + " failed: " + detail)
    return result.stdout


def check(image, size, *, config_dir=lab_storage.SNAPPER_CONFIG_DIR,
          mounts=None, sys_block=lab_storage.SYS_BLOCK, stat=os.stat):
    """Refuse a location that snapshots the image or cannot hold it."""
    if not image.parent.is_dir():
        raise lab_storage.LabStorageError(
            f"the image directory {image.parent} does not exist; create the "
            "nested subvolume first")
    lab_storage.require_unsnapshotted(image.parent, config_dir=config_dir,
                                      mounts=mounts, stat=stat)
    return lab_storage.require_free_space(image.parent, size,
                                          lab_storage.free_floor_bytes())


def create(image, size, mountpoint, *, sys_block=lab_storage.SYS_BLOCK):
    """Create, check, mount and trim the image. The caller ran `check`."""
    if os.geteuid() != 0:
        raise lab_storage.LabStorageError(
            "the image provisioning needs root; run it through the privileged route")
    if image.exists():
        raise lab_storage.LabStorageError(
            f"{image} exists; refusing to overwrite a benchmark image")
    if os.path.ismount(mountpoint):
        raise lab_storage.LabStorageError(f"{mountpoint} is already mounted")
    mountpoint.mkdir(parents=True, exist_ok=True)
    with open(image, "wb") as handle:
        handle.truncate(size)
    run([*MKFS, image])
    device = run(["losetup", "--find", "--show", "--direct-io=off",
                  image]).strip()
    discard = Path(sys_block) / Path(device).name / "queue" / "discard_max_bytes"
    if discard.read_text().strip() in ("", "0"):
        raise lab_storage.LabStorageError(
            f"{device} cannot discard, so the ext4 free space would never reach "
            f"the backing filesystem; {image.parent} must support discard")
    if subprocess.run(["e2fsck", "-p", device]).returncode not in (0, 1):
        raise lab_storage.LabStorageError(f"e2fsck failed on {device}")
    run(["mount", "-t", "ext4", device, mountpoint])
    run(["fstrim", "-v", mountpoint])
    return device


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("image", type=Path,
                        help="image path, for example /var/lib/th-reh/img/lab-ext4.img")
    parser.add_argument("--size-gib", type=float, default=DEFAULT_SIZE_GIB,
                        help="apparent image size in GiB (sparse)")
    parser.add_argument("--mount", type=Path, default=DEFAULT_MOUNT,
                        help="mount point of the image")
    parser.add_argument("--check", action="store_true",
                        help="run the preflight only; create nothing")
    args = parser.parse_args(argv)
    image = args.image.resolve()
    size = int(round(args.size_gib * lab_storage.GIB))
    try:
        available = check(image, size)
        if args.check:
            print(f"{image.parent}: {available / lab_storage.GIB:.1f} GiB free; "
                  f"{size / lab_storage.GIB:.1f} GiB image and "
                  f"{lab_storage.free_floor_bytes() / lab_storage.GIB:.1f} GiB "
                  "reserve required")
            return 0
        device = create(image, size, args.mount)
    except lab_storage.LabStorageError as error:
        print("image provisioning refused: " + str(error), file=sys.stderr)
        return 2
    print(f"{image}: {size} bytes sparse, {device} mounted at {args.mount}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
