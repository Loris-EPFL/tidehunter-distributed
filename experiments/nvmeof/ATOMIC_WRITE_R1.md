# R1 qualification: NVMe atomic write unit across power failure

Read-only check. No device write, no module load, no cluster run.

Date: 2026-12-01. Design under test: `local://ParLeased.md` Part II, section 16.1
(requirement R1), section 16.4 (verification), section 17 (page ordering).

## 1. Requirement and decision rule

R1 as written in the design: one logical block (LBA) is written atomically on
power loss. The same content, never a byte mixture.

The packed-frame design rewrites the open 4,096-byte page with one Write
command (section 16, section 17.2). Therefore the check must answer two
questions:

1. Is a 512-byte write atomic across power loss?
2. Is a 4,096-byte write atomic across power loss?

The tool reports three verdicts:

| verdict | meaning |
|---|---|
| `PASS` | The specification guarantees that a write of this size is all-old or all-new, and the range does not cross an atomic boundary. |
| `FAIL` | The guaranteed unit is smaller than this size, or a boundary splits the range. Section 2.1.4.3 then gives no guarantee. |
| `UNKNOWN` | The atomic unit is not available. This is the result when Identify data cannot be read, or when the backing object hides the guarantee. |

`FAIL` is not an empirical tear. It is the absence of a contract for that write
size.

## 2. Fields and encoding

Sources:

* NVM Express NVM Command Set Specification, Revision 1.2, section 2.1.4,
  Figure 114 (Identify Namespace), Figure 117 (Identify Controller):
  <https://nvmexpress.org/wp-content/uploads/NVM-Express-NVM-Command-Set-Specification-Revision-1.2-2025.08.01-Ratified.pdf>
* NVM Express Base Specification, Revision 2.3, Figure 328 (Identify
  Controller, I/O Command Set Independent):
  <https://nvmexpress.org/wp-content/uploads/NVM-Express-Base-Specification-Revision-2.3-2025.08.01-Ratified.pdf>

| field | location | encoding |
|---|---|---|
| AWUN | Identify Controller bytes 527:526 | 0's based: value + 1 logical blocks |
| AWUPF | Identify Controller bytes 529:528 | 0's based: value + 1 logical blocks |
| NSFEAT (NSABP) | Identify Namespace byte 24, bit 1 | 1 = NAWUN, NAWUPF, NACWU are defined |
| NAWUN | Identify Namespace bytes 35:34 | 0 = use AWUN; non-zero = value + 1 blocks |
| NAWUPF | Identify Namespace bytes 37:36 | 0 = use AWUPF; non-zero = value + 1 blocks |
| NABSN | Identify Namespace bytes 41:40 | 0 = no normal boundaries; else value + 1 blocks |
| NABO | Identify Namespace bytes 43:42 | LBA of the first boundary |
| NABSPF | Identify Namespace bytes 45:44 | 0 = no power-fail boundaries; else value + 1 blocks |

The encoding has two traps:

1. NAWUN, NAWUPF and NACWU are reserved when NSABP is clear. Do not read them.
2. NAWUPF value 0 does **not** mean one block. It means "use AWUPF".
   Only a non-zero NAWUPF is 0's based.

The effective power-fail unit is:

```
blocks = (NSABP and NAWUPF != 0) ? NAWUPF + 1 : AWUPF + 1
bytes  = blocks * (1 << ds)          # ds from lbafs[flbas & 0x0f]
```

A 4,096-byte page write needs `bytes >= 4096` and no boundary crossing.
Section 2.1.4.4 defines a crossing: a range must not contain
`NABO + y * NABSPF` for any `y >= 0`.

AWUN and NAWUN do not apply here. Section 2.1.4.2 states that AWUN/NAWUN "does
not have any applicability to write errors caused by power failure".

Section 2.1.4.3 is the decisive text: if a write is larger than AWUPF/NAWUPF,
"there is no guarantee of the data returned on subsequent reads of the
associated logical blocks". An 8-LBA write on a device with AWUPF = 0 (one LBA)
is such a write.

## 3. Tool

`experiments/nvmeof/atomic_write.py` is a standalone CLI. It prints JSON and
does not write to a device.

```sh
# all local NVMe namespaces; run as root to read Identify
sudo python3 experiments/nvmeof/atomic_write.py --all --host my-host

# one namespace, with the owner WAL filesystem check of design section 16.4
sudo python3 experiments/nvmeof/atomic_write.py --device /dev/nvme0n1 \
  --wal-dir /var/lib/tidehunter/wal --host my-host

# nvmet exports: host view, backing object, verdict
sudo python3 experiments/nvmeof/atomic_write.py --all \
  --nvmet-root /sys/kernel/config/nvmet --host target

# automation: exit 1 unless every target passes 4,096 bytes
sudo python3 experiments/nvmeof/atomic_write.py --all --require 4096

# offline: replay captured Identify JSON
python3 experiments/nvmeof/atomic_write.py \
  --id-ctrl-json experiments/nvmeof/fixtures/id-ctrl-samsung-pm9a1.json \
  --id-ns-json experiments/nvmeof/fixtures/id-ns-samsung-pm9a1.json --no-nvmet
```

Exit codes: 0 on success, 1 when `--require` is not met, 2 on usage error.

The root-only `/dev/nvme0` node is not readable by the login user. The tool
then falls back to `/sys/block/<ns>/queue` and reports `UNKNOWN`, because Linux
does not copy AWUPF to sysfs. Do not treat the sysfs value as a substitute.

Unit tests: `cd experiments/nvmeof && python3 -m unittest test_atomic_write`.

## 4. Local laptop, 2026-12-01

Host: kernel 7.2.6-76070206-generic, nvme-cli 2.8.

The login user cannot open `/dev/nvme0` (mode 0600, owner root). The
unprivileged run gives `UNKNOWN` for both devices and records
`/dev/nvme0: Permission denied`. The values below come from one extra
read-only run as root: `nvme id-ctrl` and `nvme id-ns` only, inside a read-only
chroot of the host root. No Write, Flush or Format command was sent.

| device | model | LBA | AWUN | AWUPF | NSFEAT | NSABP | NAWUPF | power-fail unit | R1 @ 512 | R1 @ 4096 |
|---|---|---|---|---|---|---|---|---|---|---|
| `/dev/nvme0n1` | Samsung PM9A1 1024 GB | 512 | 1023 (1024 LBA = 524,288 B) | 0 (1 LBA = 512 B) | 0x08 | 0 | reserved | **512 B** | **PASS** | **FAIL** |
| `/dev/nvme1n1` | Micron CT1000P510SSD8 | 512 | 255 (256 LBA = 131,072 B) | 0 (1 LBA = 512 B) | 0x08 | 0 | reserved | **512 B** | **PASS** | **FAIL** |

`NSFEAT = 0x08` is bit 3 (UID Reuse). NSABP (bit 1) is clear. Therefore NAWUN,
NAWUPF and NABSPF are reserved, and the controller AWUPF is the only applicable
field.

The kernel queue data agrees with the 512-byte unit:

| device | logical | physical | `atomic_write_max_bytes` | `atomic_write_unit_*` | `atomic_write_boundary_bytes` |
|---|---|---|---|---|---|
| `/dev/nvme0n1` | 512 | 512 | 512 | 512 / 512 | 0 |
| `/dev/nvme1n1` | 512 | 512 | 512 | 512 / 512 | 0 |

The kernel value is derived, not a copy of AWUPF. `nvme_configure_atomic_write`
sets the unit to one LBA when NAWUPF is not reported, and it ignores AWUPF:
<https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/tree/drivers/nvme/host/core.c?h=v6.17>

WAL filesystem (`--wal-dir /var/lib/th-reh`): ext4 on `/dev/nvme1n1p3`, mount
options `rw,noatime,errors=remount-ro`, block size 4,096. It is local, and the
block size is larger than the LBA. Section 16.4 of the design is satisfied for
the owner filesystem.

### Effect on the synchronous tier

* 512-byte writes: the synchronous tier can rely on R1 on this laptop. Both
  devices guarantee an all-old-or-all-new 512-byte write.
* 4,096-byte page rewrites: the synchronous tier **cannot** rely on R1 on this
  laptop. AWUPF = 0 gives a 512-byte unit only. A 4,096-byte Write is eight
  times the guaranteed unit, and section 2.1.4.3 removes the guarantee for it.
  The section 16.1 tear argument needs each LBA of the page to be old or new.
  The specification does not promise that granularity for a command larger
  than AWUPF.

The design's section 16.4 check `require awupf >= 1` is therefore too weak.
`awupf >= 1` is exactly 1 LBA and does not cover a 4,096-byte page write.
The correct check for packed page rewrites is `(AWUPF + 1) * LBA >= 4096`, or
LBA = 4,096 with AWUPF >= 1. An alternative that keeps this laptop in bounds is
to issue eight 512-byte atomic writes per page rewrite, but that costs eight
commands per page and removes the single-write shape of section 17.2.
The sanctioned fallback is section 16.4 (a): `packed_rewrite = false` for the
synchronous tier.

This is a contract result, not a measured tear. A device may in practice tear
at 512-byte granularity. That behaviour is not guaranteed by the specification
and must not be used as a safety argument.

## 5. NVMe-oF namespaces exported by nvmet

The host-visible Identify data is generated by nvmet, not by the backing
device. Source: Linux v6.17.

| property | nvmet value | source |
|---|---|---|
| Identify Controller AWUN, AWUPF | 0 and 0 (1 LBA) | `drivers/nvme/target/admin-cmd.c:746-747`, comment: "We can't support atomic writes bigger than a LBA without support from the backend device" |
| Identify Namespace NSFEAT bit 1 | set, for block-backed namespaces | `drivers/nvme/target/io-cmd-bdev.c:27` |
| NAWUN, NAWUPF, NACWU | `physical_block_size / logical_block_size - 1` | `drivers/nvme/target/io-cmd-bdev.c:16-30` |
| NABSPF, NABO | 0 | same function |
| file-backed namespace | NSABP clear, no namespace atomic fields | `nvmet_execute_identify_ns` calls `nvmet_bdev_set_limits` only when `ns->bdev` exists, `admin-cmd.c:883-884` |

Links:

* <https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/tree/drivers/nvme/target/io-cmd-bdev.c?h=v6.17>
* <https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/tree/drivers/nvme/target/admin-cmd.c?h=v6.17>
* <https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/tree/drivers/nvme/target/io-cmd-file.c?h=v6.17>
* <https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/tree/drivers/block/loop.c?h=v6.17>

Consequence: the host sees one LBA for a 512/512 backing, and sees 4,096 bytes
for a 512/4,096 backing. The second value comes from the physical block size,
not from the backing device's AWUPF. `[INFERENCE]` A 512/4,096 backing NVMe
with AWUPF = 0 would be advertised to the initiator as atomic at 4,096 bytes,
although the backing guarantees 512 bytes. The host-visible value is not
evidence for the target.

The tool reports both sides: `host_namespaces` (when a local controller with
the same NQN is connected) and `backing`. Each host entry includes the Identify
fields and its own verdict when nvme-cli can read the controller. The export
verdict depends on the backing:

| backing (`device_path`) | nvmet path | R1 @ 512 | R1 @ 4096 | reason |
|---|---|---|---|---|
| block device (`/dev/nvmeXn1`, `/dev/sdX`) | `nvmet-bdev` | PASS if the backing limit is at least 512 B | PASS only if the backing limit is at least 4,096 B | the tool uses `min(host-visible unit, backing atomic_write_max_bytes)`; raw backing AWUPF needs `nvme id-ctrl` on the target |
| regular file, `buffered_io=1` | `nvmet-file`, page cache | UNKNOWN | UNKNOWN | the host page cache and writeback define persistence; there is no power-fail unit for the file |
| regular file, `buffered_io=0` (default) | `nvmet-file`, `O_DIRECT` | UNKNOWN | UNKNOWN | the write reaches the backing filesystem; ext4 and XFS do not contract an atomic write unit for arbitrary files |
| loop device | `nvmet-bdev` over `loop` | UNKNOWN | UNKNOWN | loop writes to the backing file through `vfs`; `IOCB_DIRECT` is used only with `LO_FLAGS_DIRECT_IO`. The loop queue reported 0 for all atomic write attributes on this laptop |
| null_blk | `nvmet-bdev` over `null_blk` | UNKNOWN | UNKNOWN | memory-backed: nothing survives power loss. Valid for a simulated crash rehearsal only |

If the target kernel does not export `atomic_write_max_bytes`, a block-backed
result is `UNKNOWN`. Then run `nvme id-ctrl` on the backing device and replay
the capture with `--id-ctrl-json` and `--id-ns-json`.

The nvmet configfs attributes used by the tool are `device_path`,
`buffered_io`, `enable`, and the port `addr_trtype`, `addr_traddr`,
`addr_trsvcid` files. The scan is read-only.

On this laptop nvmet is loaded, but `subsystems/` and `ports/` are empty. The
live scan returned zero exports. The nvmet tests use a temporary configfs tree.

## 6. GCP run instructions

Run on the GCP guest that owns the local SSD. Do not run from the coordinator.
The tool does not load modules or change configfs. It is safe to run while a
rehearsal is active.

```sh
# find the local SSD: model "Google EphemeralDisk"
lsblk -o NAME,SIZE,MODEL
sudo nvme list

# survey every namespace, including the boot disk
sudo python3 experiments/nvmeof/atomic_write.py --all \
  --wal-dir /mnt/disks/local-ssd/tidehunter-wal --host gcp-local-ssd \
  | tee /var/tmp/gcp-local-ssd-r1.json

# gate on the local SSD only; repeat --device for each local SSD namespace
sudo python3 experiments/nvmeof/atomic_write.py --device /dev/nvme1n1 \
  --require 4096 | tee /var/tmp/gcp-local-ssd-gate.json
```

Interpretation:

* `summary.ok = true`: every namespace guarantees a 4,096-byte power-fail
  write. The synchronous tier can use packed page rewrites.
* `summary.ok = false` with `4096 = FAIL`: the device guarantees less than
  4,096 bytes. Set `packed_rewrite = false` for the synchronous tier, or use
  4,096-byte LBAs if the device supports them.
* `512 = PASS` and `4096 = FAIL` is the expected laptop result. It means the
  device meets R1 at LBA granularity only, and not at page granularity.
* `--all` includes the boot disk. Gate `--require` on the local-SSD
  namespaces only, or a boot disk with a 512-byte unit fails the run.

For the NVMe-oF arm, also run the tool on the target with
`--nvmet-root /sys/kernel/config/nvmet`, and on the initiator with `--all`.
Compare `nvmet_exports[].r1` with the initiator's `targets[].r1`.

Store the JSON with the campaign results. The numbers, not the model, decide
`packed_rewrite` for each fleet.

## 7. Verdicts

| platform | R1 @ 512 | R1 @ 4096 | synchronous tier and packed pages |
|---|---|---|---|
| laptop, `/dev/nvme0n1` Samsung PM9A1 | PASS | FAIL | 512-byte writes only; use section 16.4 fallback (a) for 4,096-byte page rewrites |
| laptop, `/dev/nvme1n1` Micron P510 | PASS | FAIL | same |
| GCP `local-ssd` | run section 6 | run section 6 | decide from the JSON |
| nvmet block-backed export | depends on the backing | depends on the backing | qualify the backing, not the host-visible Identify |
| nvmet file-, loop- or null_blk-backed export | UNKNOWN | UNKNOWN | do not use the synchronous tier; rehearsal only |

## 8. Limits of this check

* No power cut was performed. The result is a contract check.
* The tool reads Identify data. It does not measure tearing.
* Linux ignores AWUPF for its queue limit. Only NAWUPF is used
  (`nvme_configure_atomic_write`). Therefore sysfs is not a substitute for
  Identify, and an unprivileged run returns `UNKNOWN`.
* nvmet derives NAWUPF from the block-size ratio. It does not read the backing
  device's AWUPF.
* The tool qualifies the device. A buffered file path can merge adjacent dirty
  pages into a larger write before the device sees it. The device AWUPF then no
  longer bounds the command size. Submit the 4,096-byte page as one `O_DIRECT`
  write or as one write to the raw namespace, and keep the WAL file aligned to
  4,096 bytes.
