#!/usr/bin/env python3
"""Read-only check of requirement R1 for packed page rewrites.

R1: one logical block (LBA) is written atomically across power loss.
The packed-frame design rewrites a 4,096-byte page, so the check reports the
guaranteed power-fail atomic unit at 512 B and at 4,096 B.

The tool reads NVMe Identify data, the active LBA format and nvmet configfs.
It does not write to a device. It never loads or unloads kernel modules.
"""
import argparse
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

SCHEMA = 1
NSFEAT_NSABP = 1 << 1
SIZES = (512, 4096)

SPEC = {
    "base_2_3": "NVM Express Base Specification, Revision 2.3, "
                "https://nvmexpress.org/wp-content/uploads/NVM-Express-Base-Specification-Revision-2.3-2025.08.01-Ratified.pdf",
    "nvm_command_set_1_2": "NVM Express NVM Command Set Specification, Revision 1.2, "
                           "https://nvmexpress.org/wp-content/uploads/NVM-Express-NVM-Command-Set-Specification-Revision-1.2-2025.08.01-Ratified.pdf",
    "controller_fields": "NVM Command Set 1.2, Figure 117: AWUN at bytes 527:526, AWUPF at bytes 529:528",
    "namespace_fields": "NVM Command Set 1.2, Figure 114: NAWUN at bytes 35:34, NAWUPF at "
                        "bytes 37:36, NAWUN/NAWUPF/NABSN/NABO/NABSPF at bytes 35:44",
    "nsfeat_nsabp": "NVM Command Set 1.2, Figure 114, byte 24, bit 1 (NSABP)",
    "power_fail": "NVM Command Set 1.2, section 2.1.4.3 (AWUPF/NAWUPF), section 2.1.4.4 "
                  "(atomic boundaries)",
    "encoding": "AWUN/AWUPF and NABSPF are 0's based. NAWUN/NAWUPF value 0 means "
                "'use the controller field'; a non-zero value is 0's based.",
}

NETWORK_FS = {"nfs", "nfs4", "cifs", "smb3", "ceph", "9p", "glusterfs", "lustre",
              "afs", "fuse.sshfs", "fuse.rclone"}


def read_text(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None


def integer(value):
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    try:
        return int(str(value), 0)
    except ValueError:
        return None


ANSI = re.compile(r"\x1b\[[0-9;]*m")


def run(cmd, timeout=20):
    result = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, timeout=timeout,
                            check=False)
    if result.returncode:
        detail = ""
        try:
            document = json.loads(result.stdout)
            if isinstance(document, dict) and "error" in document:
                detail = str(document["error"])
        except json.JSONDecodeError:
            pass
        if not detail:
            detail = ANSI.sub("", (result.stderr or result.stdout)).strip()
            detail = detail.splitlines()[0] if detail else ""
        raise RuntimeError(f"{' '.join(cmd)} failed: {detail}")
    return result.stdout


def nvme_json(args):
    payload = run(["nvme", *args, "--output-format=json"])
    try:
        document = json.loads(payload)
    except json.JSONDecodeError as error:
        raise RuntimeError(f"nvme returned invalid JSON: {error}") from error
    if isinstance(document, dict) and "error" in document:
        raise RuntimeError(str(document["error"]))
    return document


def active_lba_bytes(namespace):
    """Return the data size of the active LBA format, in bytes."""
    formats = namespace.get("lbafs")
    if formats is None:
        formats = namespace.get("lbaf")
    formats = formats or []
    flbas = integer(namespace.get("flbas"))
    if flbas is None:
        flbas = 0
    index = flbas & 0x0F
    if index >= len(formats):
        return None
    ds = integer(formats[index].get("ds"))
    return (1 << ds) if ds is not None else None


def atomic_facts(controller, namespace, lba_bytes=None):
    """Derive the guaranteed atomic units from Identify data.

    The namespace fields are reserved when NSABP is clear. A zero NAWUPF or
    NAWUN means 'same as the Identify Controller field'; a non-zero value is
    0's based. See SPEC['encoding'].
    """
    lba = lba_bytes or active_lba_bytes(namespace)
    nsfeat = integer(namespace.get("nsfeat")) or 0
    nsabp = bool(nsfeat & NSFEAT_NSABP)
    awun = integer(controller.get("awun"))
    awupf = integer(controller.get("awupf"))
    nawun = integer(namespace.get("nawun"))
    nawupf = integer(namespace.get("nawupf"))

    facts = {
        "lba_bytes": lba,
        "nsfeat": nsfeat,
        "nsabp": nsabp,
        "awun": awun,
        "awupf": awupf,
        "nawun": nawun if nsabp else None,
        "nawupf": nawupf if nsabp else None,
        "nabspf": None,
        "nabo": None,
        "awun_blocks": None,
        "awupf_blocks": None,
        "power_fail_source": None,
        "power_fail_bytes": None,
        "boundary_bytes": None,
        "boundary_offset_bytes": None,
    }

    if nsabp and nawupf is not None and nawupf != 0:
        facts["awupf_blocks"] = nawupf + 1
        facts["power_fail_source"] = "NAWUPF"
    elif awupf is not None:
        facts["awupf_blocks"] = awupf + 1
        facts["power_fail_source"] = "AWUPF" if not (nsabp and nawupf == 0) else \
            "AWUPF (NAWUPF=0)"

    if nsabp and nawun is not None and nawun != 0:
        facts["awun_blocks"] = nawun + 1
    elif awun is not None:
        facts["awun_blocks"] = awun + 1

    nabspf = integer(namespace.get("nabspf")) or 0
    nabo = integer(namespace.get("nabo")) or 0
    if nsabp:
        facts["nabspf"] = nabspf
        facts["nabo"] = nabo
        facts["boundary_bytes"] = (nabspf + 1) * lba if (nabspf and lba) else 0
        facts["boundary_offset_bytes"] = nabo * lba if lba else 0
    else:
        facts["boundary_bytes"] = 0
        facts["boundary_offset_bytes"] = 0

    if lba and facts["awupf_blocks"] is not None:
        facts["power_fail_bytes"] = facts["awupf_blocks"] * lba
    if lba and facts["awun_blocks"] is not None:
        facts["awun_bytes"] = facts["awun_blocks"] * lba
    return facts


def classify(power_fail_bytes, lba_bytes, boundary_bytes=0,
             boundary_offset_bytes=0):
    """Classify R1 at 512 B and 4,096 B.

    PASS: the specification guarantees that a write of this size is all-old or
    all-new, and the range does not cross an atomic boundary.
    FAIL: the guaranteed unit is smaller, or a boundary splits the range.
    UNKNOWN: the atomic unit is not available.
    """
    verdicts = {}
    for size in SIZES:
        item = {"verdict": "UNKNOWN", "basis": ""}
        if power_fail_bytes is None:
            item["basis"] = ("atomic write unit unavailable: Identify data was not "
                             "read; run as root or on the target")
        elif size > power_fail_bytes:
            item["verdict"] = "FAIL"
            item["basis"] = (
                f"guaranteed power-fail unit is {power_fail_bytes} B; a {size} B "
                "write is larger, so section 2.1.4.3 gives no guarantee for the "
                "returned data")
        elif boundary_bytes and size > boundary_bytes:
            item["verdict"] = "FAIL"
            item["basis"] = (
                f"a {size} B write is larger than the {boundary_bytes} B atomic "
                "boundary; section 2.1.4.4 removes the guarantee across a boundary")
        elif boundary_bytes and (boundary_bytes % size or
                                 boundary_offset_bytes % size):
            item["verdict"] = "FAIL"
            item["basis"] = (
                f"a {size} B aligned write can cross an atomic boundary of "
                f"{boundary_bytes} B with offset {boundary_offset_bytes} B")
        else:
            item["verdict"] = "PASS"
            item["basis"] = (
                f"guaranteed power-fail unit {power_fail_bytes} B covers a "
                f"{size} B write; the LBA size is {lba_bytes} B")
        verdicts[str(size)] = item
    return verdicts


def sysfs_limits(block_name, sys_block_root="/sys/block"):
    base = Path(sys_block_root) / block_name / "queue"

    def field(key):
        return integer(read_text(base / key))

    return {
        "logical_block_size": field("logical_block_size"),
        "physical_block_size": field("physical_block_size"),
        "atomic_write_max_bytes": field("atomic_write_max_bytes"),
        "atomic_write_unit_min_bytes": field("atomic_write_unit_min_bytes"),
        "atomic_write_unit_max_bytes": field("atomic_write_unit_max_bytes"),
        "atomic_write_boundary_bytes": field("atomic_write_boundary_bytes"),
    }


def filesystem_check(path):
    resolved = Path(path).resolve()
    try:
        stat = os.statvfs(resolved)
    except OSError as error:
        return {"path": str(resolved), "error": str(error)}
    best = None
    try:
        with open("/proc/self/mounts", encoding="utf-8") as mounts:
            for line in mounts:
                parts = line.split()
                if len(parts) < 4:
                    continue
                mountpoint = parts[1].replace("\\040", " ")
                try:
                    if resolved == Path(mountpoint) or \
                            Path(mountpoint) in resolved.parents:
                        if best is None or len(mountpoint) > len(best[1]):
                            best = (parts[0], mountpoint, parts[2], parts[3])
                except OSError:
                    continue
    except OSError:
        pass
    fstype = best[2] if best else None
    return {
        "path": str(resolved),
        "block_size_bytes": stat.f_bsize,
        "fragment_size_bytes": stat.f_frsize,
        "source": best[0] if best else None,
        "mount_point": best[1] if best else None,
        "fstype": fstype,
        "mount_options": best[3].split(",") if best else None,
        "local_filesystem": (fstype not in NETWORK_FS) if fstype else None,
    }


def classify_backing(device_path, sys_block_root="/sys/block"):
    """Describe the nvmet backing object. Read-only."""
    if not device_path:
        return {"kind": "unset", "device_path": None}
    path = Path(device_path)
    detail = {"device_path": device_path}
    if not device_path.startswith("/dev/"):
        detail["kind"] = "file"
        detail["regular_file"] = path.is_file()
        return detail
    name = Path(os.path.realpath(device_path)).name
    detail["block_device"] = name
    detail["limits"] = sysfs_limits(name, sys_block_root)
    if name.startswith("loop"):
        detail["kind"] = "loop"
        backing = read_text(Path(sys_block_root) / name / "loop" / "backing_file")
        detail["backing_file"] = backing
        direct = read_text(Path(sys_block_root) / name / "loop" / "direct_io")
        detail["direct_io"] = (direct == "1") if direct is not None else None
    elif name.startswith("nullb"):
        detail["kind"] = "null_blk"
    elif name.startswith("dm-"):
        detail["kind"] = "device-mapper"
    elif re.fullmatch(r"md\d+", name):
        detail["kind"] = "md"
    else:
        detail["kind"] = "block"
    return detail


def backing_verdicts(backing, host_claim=None):
    """Verdicts for an nvmet export.

    The host-visible Identify fields describe the target's NVM subsystem. The
    guarantee on the target depends on the backing object.
    """
    kind = backing.get("kind")
    lba = host_claim.get("lba_bytes") if host_claim else None
    if lba is None:
        lba = backing.get("limits", {}).get("logical_block_size")
    if kind == "block":
        host_pf = host_claim.get("power_fail_bytes") if host_claim else None
        backing_pf = backing.get("limits", {}).get("atomic_write_max_bytes")
        if not backing_pf:
            effective = None
        elif host_pf is None:
            effective = backing_pf
        else:
            effective = min(host_pf, backing_pf)
        verdicts = classify(effective, lba,
                            (host_claim or {}).get("boundary_bytes") or 0,
                            (host_claim or {}).get("boundary_offset_bytes") or 0)
        basis = ("min(host-visible unit, backing Linux atomic_write_max_bytes); "
                 "raw backing AWUPF needs Identify on the target")
        for size in SIZES:
            verdicts[str(size)]["basis"] = verdicts[str(size)]["basis"] + "; " + basis
        return verdicts
    if kind == "null_blk":
        reason = ("memory-backed null_blk does not survive power loss; valid for "
                  "simulated crash tests only")
    elif kind == "loop":
        reason = ("loop writes go through the backing file unless direct_io is "
                  "set, and the loop queue advertises no atomic write unit")
    elif kind == "file":
        reason = ("file-backed namespace: nvmet uses the page cache when "
                  "buffered_io=1 and O_DIRECT otherwise; neither gives a "
                  "power-fail atomic unit for the file")
    elif kind == "device-mapper":
        reason = ("device-mapper stacking can split a write; the atomic unit is "
                  "not readable from the mapped queue")
    elif kind == "md":
        reason = "md stacking can split a write across member devices"
    else:
        reason = "backing object is not qualified"
    verdicts = {}
    for size in SIZES:
        verdicts[str(size)] = {
            "verdict": "UNKNOWN",
            "basis": f"atomicity depends on the backing ({kind}): {reason}",
        }
    return verdicts


def scan_nvmet(root, sys_block_root="/sys/block", host_lookup=True):
    root = Path(root)
    exports = []
    port_index = {}
    ports_root = root / "ports"
    if ports_root.is_dir():
        for port in sorted(ports_root.iterdir()):
            linked = port / "subsystems"
            if not linked.is_dir():
                continue
            transport = {
                "trtype": read_text(port / "addr_trtype"),
                "traddr": read_text(port / "addr_traddr"),
                "trsvcid": read_text(port / "addr_trsvcid"),
            }
            for link in linked.iterdir():
                port_index.setdefault(link.name, []).append(dict(transport,
                                                                 port=port.name))
    subsystems_root = root / "subsystems"
    if not subsystems_root.is_dir():
        return exports
    for subsystem in sorted(subsystems_root.iterdir()):
        nqn = subsystem.name
        host_devices = host_namespaces(nqn) if host_lookup else []
        for directory in sorted((subsystem / "namespaces").glob("*")):
            if not directory.is_dir():
                continue
            device_path = read_text(directory / "device_path")
            backing = classify_backing(device_path, sys_block_root)
            buffered = read_text(directory / "buffered_io")
            enabled = read_text(directory / "enable")
            host_claims = [host_view(device, sys_block_root)
                           for device in host_devices]
            claim = host_claims[0] if host_claims else None
            exports.append({
                "nqn": nqn,
                "nsid": int(directory.name) if directory.name.isdigit()
                        else directory.name,
                "enabled": (enabled == "1") if enabled is not None else None,
                "device_path": device_path,
                "buffered_io": (buffered == "1") if buffered is not None else None,
                "ports": port_index.get(nqn, []),
                "backing": backing,
                "host_namespaces": host_claims,
                "r1": backing_verdicts(backing, claim),
            })
    return exports


def host_view(device, sys_block_root="/sys/block"):
    """What a local initiator sees for one namespace. Read-only."""
    limits = sysfs_limits(Path(device).name, sys_block_root)
    controller = f"/dev/{re.sub(r'n\d+$', '', Path(device).name)}"
    view = {
        "device": device,
        "limits": limits,
        "lba_bytes": limits["logical_block_size"],
        "identify": None,
        "identify_error": None,
    }
    try:
        controller_data = nvme_json(["id-ctrl", controller])
        namespace_data = nvme_json(["id-ns", device])
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        view["identify_error"] = str(error)
        return view
    lba = active_lba_bytes(namespace_data) or limits["logical_block_size"]
    facts = atomic_facts(controller_data, namespace_data, lba)
    view.update({
        "lba_bytes": lba,
        "identify": {
            "awun": facts["awun"],
            "awupf": facts["awupf"],
            "nsfeat": facts["nsfeat"],
            "nsabp": facts["nsabp"],
            "nawun": facts["nawun"],
            "nawupf": facts["nawupf"],
            "nabspf": facts["nabspf"],
            "nabo": facts["nabo"],
        },
        "power_fail_bytes": facts["power_fail_bytes"],
        "power_fail_source": facts["power_fail_source"],
        "boundary_bytes": facts["boundary_bytes"],
        "boundary_offset_bytes": facts["boundary_offset_bytes"],
    })
    view["r1"] = classify(facts["power_fail_bytes"], lba,
                          facts["boundary_bytes"] or 0,
                          facts["boundary_offset_bytes"] or 0)
    return view


def host_namespaces(nqn):
    found = []
    class_root = Path("/sys/class/nvme")
    if not class_root.is_dir():
        return found
    for controller in sorted(class_root.glob("nvme[0-9]*")):
        if not controller.is_dir() or read_text(controller / "subsysnqn") != nqn:
            continue
        for entry in sorted(controller.iterdir()):
            if re.fullmatch(re.escape(controller.name) + r"n\d+", entry.name):
                found.append(f"/dev/{entry.name}")
    return found


def local_target(device, controller_data, namespace_data, identify_error=None,
                 sys_block_root="/sys/block", label=None):
    name = Path(device).name
    limits = sysfs_limits(name, sys_block_root)
    lba = active_lba_bytes(namespace_data) if namespace_data else None
    if lba is None:
        lba = limits["logical_block_size"]
    facts = atomic_facts(controller_data or {}, namespace_data or {}, lba)
    target = {
        "kind": "local-nvme",
        "label": label or name,
        "device": device,
        "source": ("nvme-cli identify" if namespace_data else
                   "nvme-cli id-ctrl + sysfs" if controller_data else
                   "sysfs queue limits"),
        "lba_bytes": lba,
        "limits": limits,
        "identify": {
            "awun": facts["awun"],
            "awupf": facts["awupf"],
            "nsfeat": facts["nsfeat"] if namespace_data else None,
            "nsabp": facts["nsabp"] if namespace_data else None,
            "nawun": facts["nawun"],
            "nawupf": facts["nawupf"],
            "nabspf": facts["nabspf"],
            "nabo": facts["nabo"],
        },
        "effective": {
            "awun_blocks": facts["awun_blocks"],
            "awupf_blocks": facts["awupf_blocks"],
            "power_fail_source": facts["power_fail_source"],
            "power_fail_bytes": facts["power_fail_bytes"],
            "boundary_bytes": facts["boundary_bytes"],
            "boundary_offset_bytes": facts["boundary_offset_bytes"],
        },
        "r1": classify(facts["power_fail_bytes"], lba,
                       facts["boundary_bytes"] or 0,
                       facts["boundary_offset_bytes"] or 0),
    }
    if identify_error:
        target["identify_error"] = identify_error
    return target


def all_local_devices(sys_block_root="/sys/block"):
    devices = []
    class_root = Path("/sys/class/nvme")
    if not class_root.is_dir():
        return devices
    for controller in sorted(class_root.glob("nvme[0-9]*")):
        if not controller.is_dir():
            continue
        for entry in sorted(controller.iterdir()):
            if re.fullmatch(re.escape(controller.name) + r"n\d+", entry.name):
                devices.append(f"/dev/{entry.name}")
    return devices


def collect_local(devices, sys_block_root="/sys/block", use_cli=True):
    targets = []
    controller_cache = {}
    for device in devices:
        name = Path(device).name
        controller_name = re.sub(r"n\d+$", "", name)
        controller_path = f"/dev/{controller_name}"
        controller_data = controller_cache.get(controller_path)
        identify_error = None
        namespace_data = None
        if use_cli:
            try:
                if controller_path not in controller_cache:
                    controller_data = nvme_json(["id-ctrl", controller_path])
                    controller_cache[controller_path] = controller_data
                namespace_data = nvme_json(["id-ns", device])
            except (RuntimeError, OSError, subprocess.SubprocessError) as error:
                identify_error = str(error)
                controller_data = controller_cache.get(controller_path) or {}
        targets.append(local_target(device, controller_data, namespace_data,
                                    identify_error, sys_block_root))
    return targets


def nvme_cli_version():
    try:
        return run(["nvme", "version"]).strip().splitlines()[0]
    except (RuntimeError, OSError, subprocess.SubprocessError):
        return None


def offline_target(id_ctrl_path, id_ns_path, label, lba_bytes=None,
                   sys_block_root="/sys/block", backing=None):
    controller = json.loads(Path(id_ctrl_path).read_text())
    namespace = json.loads(Path(id_ns_path).read_text())
    target = {
        "kind": "captured-json",
        "label": label,
        "device": None,
        "source": "captured JSON",
        "lba_bytes": lba_bytes or active_lba_bytes(namespace),
        "limits": None,
    }
    facts = atomic_facts(controller, namespace, target["lba_bytes"])
    target["identify"] = {
        "awun": facts["awun"],
        "awupf": facts["awupf"],
        "nsfeat": facts["nsfeat"],
        "nsabp": facts["nsabp"],
        "nawun": facts["nawun"],
        "nawupf": facts["nawupf"],
        "nabspf": facts["nabspf"],
        "nabo": facts["nabo"],
    }
    target["effective"] = {
        "awun_blocks": facts["awun_blocks"],
        "awupf_blocks": facts["awupf_blocks"],
        "power_fail_source": facts["power_fail_source"],
        "power_fail_bytes": facts["power_fail_bytes"],
        "boundary_bytes": facts["boundary_bytes"],
        "boundary_offset_bytes": facts["boundary_offset_bytes"],
    }
    if backing:
        target["backing"] = backing
        target["r1"] = backing_verdicts(backing, facts)
    else:
        target["r1"] = classify(facts["power_fail_bytes"], target["lba_bytes"],
                                facts["boundary_bytes"] or 0,
                                facts["boundary_offset_bytes"] or 0)
    return target


def summarize(targets, exports, require):
    counts = {str(size): {"PASS": 0, "FAIL": 0, "UNKNOWN": 0} for size in SIZES}
    for target in targets + exports:
        for size in SIZES:
            counts[str(size)][target["r1"][str(size)]["verdict"]] += 1
    ok = None
    if require:
        ok = all(item["r1"][require]["verdict"] == "PASS"
                 for item in targets + exports)
    return {"counts": counts, "require": require, "ok": ok}


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Read-only qualification of NVMe power-fail atomicity (R1).")
    parser.add_argument("--device", action="append", default=[],
                        help="NVMe namespace device, e.g. /dev/nvme0n1")
    parser.add_argument("--all", action="store_true",
                        help="check every local NVMe namespace")
    parser.add_argument("--id-ctrl-json", type=Path,
                        help="captured `nvme id-ctrl --output-format=json` file")
    parser.add_argument("--id-ns-json", type=Path,
                        help="captured `nvme id-ns --output-format=json` file")
    parser.add_argument("--label", default="captured")
    parser.add_argument("--nvmet-root", type=Path,
                        default=Path("/sys/kernel/config/nvmet"))
    parser.add_argument("--no-nvmet", action="store_true")
    parser.add_argument("--sys-block-root", type=Path, default=Path("/sys/block"),
                        help=argparse.SUPPRESS)
    parser.add_argument("--wal-dir", type=Path,
                        help="WAL directory: report filesystem block size and type")
    parser.add_argument("--require", choices=[str(size) for size in SIZES],
                        help="exit 1 unless every target passes this size")
    parser.add_argument("--host", default=None,
                        help="label for this host, e.g. laptop or gcp-local-ssd")
    args = parser.parse_args(argv)

    if bool(args.id_ctrl_json) != bool(args.id_ns_json):
        parser.error("--id-ctrl-json and --id-ns-json are required together")

    targets = []
    if args.id_ctrl_json:
        targets.append(offline_target(args.id_ctrl_json, args.id_ns_json,
                                      args.label,
                                      sys_block_root=args.sys_block_root))
    else:
        devices = args.device or (all_local_devices(args.sys_block_root)
                                  if args.all else [])
        if not devices:
            parser.error("give --device, --all, or a captured JSON pair")
        targets = collect_local(devices, args.sys_block_root)
    exports = [] if args.no_nvmet else scan_nvmet(args.nvmet_root,
                                                  args.sys_block_root)

    report = {
        "schema": SCHEMA,
        "tool": "atomic_write_r1",
        "generated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "host": {"label": args.host, "kernel": os.uname().release,
                 "nvme_cli": nvme_cli_version()},
        "spec": SPEC,
        "targets": targets,
        "nvmet_exports": exports,
        "summary": summarize(targets, exports, args.require),
    }
    if args.wal_dir is not None:
        report["wal_filesystem"] = filesystem_check(args.wal_dir)
    json.dump(report, sys.stdout, indent=2)
    sys.stdout.write("\n")
    return 1 if report["summary"]["ok"] is False else 0


if __name__ == "__main__":
    sys.exit(main())
