# Lab benchmark storage: snapshot isolation

The desktop root filesystem is Btrfs subvolume `@` on `/dev/nvme0n1p1`, and
Snapper snapshots it (`/etc/snapper/configs/root`, `SUBVOLUME="/"`). The
benchmark image `/var/lib/th-reh/img/lab-ext4.img` (700 GiB sparse ext4) and
the rehearsal trees were plain directories inside `@`, so every root snapshot
pinned their extents and copied every later write. They now live in nested
Btrfs subvolumes, which a snapshot of `@` does not contain.

## Subvolume layout

```
ID 256 top level 5   path @                         mounted /
ID 380 top level 256 path var/lib/th-reh            inode 256, nested in @
ID 381 top level 380 path var/lib/th-reh/img        inode 256, nested in 380
```

`/var/lib/th-reh` and `/var/lib/th-reh/img` are subvolume root directories
(inode 256) and are visible through the `@` mount. No `/etc/fstab` entry is
needed and none was added: a nested subvolume is reachable at its path without
a mount. Snapper's only configured subvolume is `/`, so
`snapper_subvolumes() == {"/"}` and neither new subvolume is covered.

The ext4 loop mount is container-managed by `th-lab-mount` as before:

```
device        /var/lib/th-reh/img/lab-ext4.img
loop          /dev/loop0 (losetup --direct-io=off)
mount         /dev/loop0 on /var/lib/th-reh/ext4 type ext4 (rw,relatime)
ext4          688G size, 38G used, 620G available, 6%
```

`th-lab-mount` was stopped and recreated with its original command
(`findmnt` guard, `losetup -j` reuse, `losetup --find --show --direct-io=off`,
`e2fsck -p`, `mount -t ext4`). The new container printed
`/dev/loop0: clean, 19844/45875200 files, 12887770/183500800 blocks`.

## Migration

The ext4 filesystem was unmounted and `/dev/loop0` detached before any copy.
The source image passed `e2fsck -fn` (exit 0) and its SHA-256 was taken.

| property | original | copy |
|---|---|---|
| apparent size | 751619276800 B (700 GiB) | 751619276800 B |
| allocated blocks | 48954960 (23.34 GiB) | 42180304 (20.11 GiB), 42138992 after trim |
| mode/owner | 644 root:root | 644 root:root |
| SHA-256 | 9485fcc5dd0a568439b7be8b4717d848e4814c04ae493411798e3ba2037d23f9 | same |
| `e2fsck -fn` | clean, 19844 files, 12887770/183500800 blocks | clean, same counts |

The copy used `cp -a --sparse=always`, so zero blocks became holes: the copy
allocates 3.2 GiB less than the original with identical content. `cp
--reflink=always` was tried first and refused the image with `EINVAL` even
inside one subvolume (small and 8 MiB files clone, the 700 GiB sparse image
does not; the original inode also carries NOCOW, and Btrfs does not share
nodatacow extents).

The original inode carried `C` (NOCOW), and `cp` preserves mode, owner and
timestamps but not chattr flags: the first copy became COW and Btrfs marked it
`m` (NOCOMPRESS). The image was therefore copied once more with the flag in
place before the data: an empty destination file, `chattr +C`, then `cp -a
--sparse=always --reflink=never -p`. The result carries `C`, has the same
42138992 blocks as the copied image and a clean `e2fsck -fn`. Its SHA-256
matches the image it was copied from, `a51f7ede9273275bb5bb45ae60a42035c20a8ae
bdeee47521d203a516e76fe01`. That digest differs from the migration digest
because the ext4 filesystem was mounted and unmounted in between and ext4
updates its superblock mount counters; the ext4 inode and block counts are
unchanged.

NOCOW is preserved as the image's storage characteristic, not as the fix:
snapshot isolation comes from the nested Btrfs subvolume alone. NOCOW does not
remove a subvolume from a snapshot, and nothing here relies on it for that.

The 47 other entries of `/var/lib/th-reh` (rehearsal stores, `perflib`,
`nocow`, `.kv-rehearsal.lock`) were copied with `rsync -aHAX --numeric-ids`
(2437 entries) and verified with `rsync -aHAXn --checksum --itemize-changes`:
the only difference was the timestamp of `./`. After the verification the
originals were removed and the new subvolume was moved into place.

## Space

- `/var/lib/th-reh`: 762 GiB apparent (700 GiB image plus the mounted 38 GiB
  ext4), 59 GiB allocated on Btrfs (the image is 42138992 blocks, 20.1 GiB,
  inode flag `C` (NOCOW) as the original had; the mounted ext4 adds 38 GiB).
- `/`: 1.9 TiB, 765 GiB used, 1.1 TiB available; Btrfs used 763.51 GiB, free
  1.05 TiB. The desktop is shared, so other builds move these numbers.
- Discard: `fstrim -v /var/lib/th-reh/ext4` trimmed 650.8 GiB through the loop;
  `/sys/block/loop0/queue/discard_max_bytes` is 4294966784, so the loop passes
  discards to Btrfs.

## Verification snapshot

`snapper -c root create --description lab-storage-verify --cleanup-algorithm
number` created snapshot 115, then:

```
/.snapshots/115/snapshot/var/lib/th-reh             empty directory
find <snapshot>/var/lib/th-reh -mindepth 1 | wc -l  0
<snapshot>/var/lib/th-reh/img/lab-ext4.img          absent
live /var/lib/th-reh/img/lab-ext4.img               present
```

Snapshot 115 was deleted with `snapper -c root delete 115`. Snapper removed
the snapshot subvolume but left the empty `/.snapshots/115` directory, which
was removed with `rmdir`. `snapper -c root list` is back to `{0, 6}` (6 is the
original 2026-06-23 installation snapshot); no other snapshot was created,
deleted or changed, and no snapshot policy was edited.

Observed without action from this task: `/.snapshots/114` was an empty
leftover directory at 01:39, not a Btrfs subvolume (`btrfs subvolume list`
listed only `.snapshots/6/snapshot`), so no snapshot pinned the old image. It
was gone before the first `snapper list` at 02:04, which already showed only
0 and 6. This task created snapshot 115 and deleted only 115.

## Preflight

`experiments/gcp-rdma/lab_storage.py` names the subvolume root of a path by
walking to the directory with inode 256, because a nested subvolume is not a
separate mount and `/proc/mounts` only names its parent. It refuses a path
inside a subvolume that a Snapper config snapshots, and a backing filesystem
with less than 20 GiB (`TH_DISK_FLOOR_GIB`) free.

- `rehearse_kv.preflight` resolves the loop backing file from
  `/sys/block/<loop>/loop/backing_file` and runs the check before the driver
  container starts, on the host: that call is the gate. The inner call runs in
  the driver container, which has no `/etc/snapper/configs`, so it cannot see
  a snapshotted subvolume there and passes; it can only refuse a missing loop
  backing file. Live host result: `('/var/lib/th-reh/img/lab-ext4.img', ...)`
  with 1080.5 GiB free.
- `provision_lab_image.py --check` prints
  `/var/lib/th-reh/img: 1080.5 GiB free; 700.0 GiB image and 20.0 GiB reserve
  required`.
- Negative check: `require_unsnapshotted("/var/lib/docker")` is refused with
  the snapshotted subvolume `/` and the remedy. A probe inside the snapshotted
  root is refused, a probe in `/var/lib/th-reh/img` passes.

## High-churn paths and decisions

| path | subvolume root | snapshotted | decision |
|---|---|---|---|
| `/var/lib/th-reh` | `/var/lib/th-reh` | no | isolated as a nested subvolume |
| `/var/lib/th-reh/img` | `/var/lib/th-reh/img` | no | isolated as a dedicated nested subvolume |
| `/var/lib/th-reh/sui-tps`, `reh-*`, `perflab` | `/var/lib/th-reh` | no | covered by the subvolume above, no code change |
| `/home/hybr1d/th/fr` (3.2 GiB) | `/home` (`@home`) | no | no action: Snapper configs cover only `/` |
| `/home/hybr1d/th/fc` (2.3 GiB build output) | `/home` (`@home`) | no | no action, same reason |
| `/var/tmp` | `/var/tmp` (`@tmp`) | no | no action |
| `/tmp` | tmpfs | no | no action |

## Changed files

- `experiments/gcp-rdma/lab_storage.py`: mount lookup, subvolume-root walk,
  Snapper coverage, free-space floor, loop backing-file lookup.
- `experiments/gcp-rdma/rehearse_kv.py`: `preflight` refuses a snapshotted
  image or a short backing filesystem; `_covering_mount` delegates to the
  shared lookup.
- `experiments/gcp-rdma/provision_lab_image.py`: creates or checks the image
  with the same preflight, refuses an existing image or a location without
  discard.
- `experiments/gcp-rdma/test_lab_storage.py`: 18 unit tests, all pass on the
  desktop, also on the rebased tree.
- `experiments/gcp-rdma/REHEARSAL-MAP.md`: image location and preflight.

Tests on the desktop: `test_lab_storage` 18/18, and the modules that import
`rehearse_kv` (`test_rehearse_kv`, `test_rehearse_kv_owner_count`,
`test_rehearse_launch`) 146 tests with 1 error,
`RehearsalEndpointTests.test_unset_endpoints_stay_on_cloud_urls`, which fails
the same way on the unmodified base commit e20b2201 (a test double does not
accept `read_only`). The full `discover -p 'test_*.py'` run also fails in
`test_manual_campaign`/`test_manual_sui` on missing external manifests, before
and independently of this change.

Desktop: `~/th/lab-storage.sh` (`check`, `ensure`, `image`, `mount`, `trim`)
holds the host layout and the `th-lab-mount` recreation. `~/th/trim-loop3.sh`
already trims the same mount path through `run-slot.sh` and is unchanged; it
was restarted after the migration (PID 3456251, its 96-iteration loop, first
entry `loop3-1` at 02:07). `with_slots_4h.sh` drops the same image path from
the page cache and is unchanged.
