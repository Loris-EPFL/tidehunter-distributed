"""The paid 3FS test on four VMs: three storage servers and one client that also
runs FoundationDB and the management daemon.

Each VM boots a startup script that fetches the package from the bucket; the
storage hosts then take commands from a mailbox in the bucket and the client runs
`threefs_store.py trial`, which writes its report there. Compute Engine deletes
every VM at its termination time, whatever happens. Placement is the spread
policy of the store fleets: one machine per availability domain.

No VM powers itself off. Every step leaves a mark in the bucket, a failed one its
command. `launch` and `probe` then watch: every minute the state of every VM and
the objects of the run are read, and the run is deleted as soon as the current
attempt of the client host's trial has ended, a mark is an error, a VM is not
running, or nothing new has appeared for five minutes. Logs are collected after
the deletion.

The trial runs as attempt N of a script that leads its own process group and
ends with the mark `end-N`. `restart` moves the run to the next attempt before it
kills that group, so no end of an earlier attempt ends the run.

    package SOURCE SDK CLIENT OUT   on the build host: images and files in one archive
    plan RUN                        print every command; changes nothing
    bucket-check RUN                write, list, read and remove one object
    probe RUN PACKAGE --go          one VM runs the whole trial on a small set
    launch RUN PACKAGE --go         the four VMs; only with the owner's GO
    watch RUN                       watch a launched run and delete it at its end
    restart RUN KEYS_DONE --go      kill the trial and go on from the keys it had written
    delete RUN --go
"""

import argparse
import datetime
import json
import shlex
import subprocess
import sys
import tarfile
import tempfile
import time
from pathlib import Path

import threefs_store as store

PROJECT, ZONE, REGION = "mysten-research", "us-central1-a", "us-central1"
BUCKET = "mysten-research-bench-artifacts"
IMAGE = "bench-img-3012611b9ce24218-image"
MACHINE = "z4m-highmem-16"
ACCOUNT = f"bench-guest@{PROJECT}.iam.gserviceaccount.com"
# The owner has no rights of their own on the bucket.
BUCKET_ACCESS = f"--impersonate-service-account={ACCOUNT}"
SUBNET = f"projects/{PROJECT}/regions/{REGION}/subnetworks/default"
RDMA_SUBNET = f"projects/{PROJECT}/regions/{REGION}/subnetworks/falcon-rdma-{ZONE}"
# Sweep, three value sizes with their fills and read-backs, the long overwrite
# and the control: about five hours.
MAX_RUN = datetime.timedelta(hours=6)
PROBE_MAX_RUN = datetime.timedelta(minutes=20)
QUIET_SECONDS = 5 * 60
# After a failure the fleet waits this long for its live watcher's evidence.
EVIDENCE_SECONDS = 5 * 60
ENDED = "the client host ended"
PYTHON = "/usr/bin/python3.11"
# The same path on every host: configuration and data directories live under it.
BASE = "/mnt/3fs"
PACKAGE = "3fs-package.tar.gz"
NODES = (10001, 10002, 10003)

def common(run):
    """The head of every startup script: logs, the bucket's marks, the package."""
    mark = f"https://storage.googleapis.com/upload/storage/v1/b/{BUCKET}/o?uploadType=media&name=runs%2F{run}%2Fbox%2Fmarks%2F"
    return f"""#!/bin/bash
set -Eeux
exec > >(tee -a /var/log/3fs-trial.log /dev/console) 2>&1
token() {{ curl -sf -H 'Metadata-Flavor: Google' \\
  http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token \\
  | {PYTHON} -c 'import json,sys; print(json.load(sys.stdin)["access_token"])'; }}
# The token stays out of the trace, which goes to the serial console.
auth() {{ set +x; echo "Authorization: Bearer $(token)"; }}
mark() {{ curl -sf --retry 3 -X POST -H @<(auth) -H 'Content-Type: text/plain' \\
  --data-binary "${{2:-}}" "{mark}$(hostname -s)-$1" >/dev/null || echo "mark $1 failed"; }}
trap 'mark error "line $LINENO: $BASH_COMMAND"' ERR
mark boot
sysctl -w kernel.io_uring_disabled=0 || true
mkdir -p {BASE}
curl -sf --retry 5 -H @<(auth) -o /var/tmp/{PACKAGE} "{object_url(run)}"
mkdir -p /opt/3fs && tar -C /opt/3fs -xzf /var/tmp/{PACKAGE}
mark fetched
systemctl start docker
docker load -i /opt/3fs/images.tar
mark images
# The image names the RDMA interface `rdma0` on most boots and `enp0s5` on some,
# so it is found through its device; its address comes some time after the boot.
for _ in $(seq 120); do
  nic=$(rdma link show irdma0/1 | sed -n 's/.* netdev \\([^ ]*\\).*/\\1/p')
  address=$(ip -4 -o addr show "${{nic:-none}}" | awk '{{print $4}}' | cut -d/ -f1) || true
  [ -n "$address" ] && break
  sleep 1
done
[ -n "$address" ]
"""


# One local SSD holds the data of a server, as for every store.
LOCAL_SSD = f"""
ls -l /dev/disk/by-id/ | grep -i nvme
device=$(readlink -f /dev/disk/by-id/google-local-nvme-ssd-0)
mkfs.ext4 -F -T largefile4 -E lazy_itable_init=0,lazy_journal_init=0 "$device"
mount -o noatime "$device" {BASE}
mkdir -p {BASE}/run
mark disk
"""


def names(run):
    # `bench-*` is the store launcher's: it refuses resources it does not lease.
    if not run.startswith("th-3fs-"):
        raise ValueError("a run is named th-3fs-*")
    return [f"{run}-s{index}" for index in (1, 2, 3)] + [f"{run}-app"]


def mailbox_url(run):
    return f"gs://{BUCKET}/runs/{run}/box"


def object_url(run):
    name = f"runs%2F{run}%2F{PACKAGE}"
    return f"https://storage.googleapis.com/storage/v1/b/{BUCKET}/o/{name}?alt=media"


SCRIPT = "/opt/3fs/scripts/threefs_store.py"


TRIAL = "/var/tmp/3fs-trial.sh"
TRIAL_GROUP = "/var/run/3fs-trial.pid"
MARKS = "/var/tmp/3fs-marks.sh"
LOGS = "/var/log/3fs-trial.log /dev/console"


def trial_script(command, marks=MARKS, group=TRIAL_GROUP, logs=LOGS):
    """Attempt `$1` of the trial `command`, further arguments after it. Started
    with `setsid`: it records the group `restart` kills, and marks its end."""
    return f"""#!/bin/bash
exec > >(tee -a {logs}) 2>&1
echo $$ > {group}
. {marks}
attempt=$1
shift
status=0
{command} "$@" || status=$?
mark "end-$attempt" "$status"
"""


def start_attempt(attempt, extra="", script=TRIAL):
    return f"setsid bash {script} {attempt} {extra} > /dev/null 2>&1 < /dev/null &"


def restart_script(attempt, keys_done):
    """What `restart` runs on the client host."""
    return f"""set -eu
kill -KILL -- -"$(cat {TRIAL_GROUP})" || true
docker ps -q --filter ancestor={store.IMAGES["admin-cli"]} | xargs -r docker kill || true
{start_attempt(attempt, f"--resume {keys_done}")}
"""


def trial(run, extra):
    """The client host's trial as attempt 1; its end ends the run."""
    command = (f'{PYTHON} {SCRIPT} trial --source /opt/3fs/source --root {BASE}/run --logs /var/tmp/3fs-logs '
               f'--address "$(cat /var/tmp/3fs-address)" --device irdma0 --mailbox {mailbox_url(run)} {extra} '
               f'--client /opt/3fs/client/kv-research --sdk /opt/3fs/sdk --client-image {store.IMAGES["admin-cli"]}')
    return f"""
echo "$address" > /var/tmp/3fs-address
declare -f token auth mark > {MARKS}
cat > {TRIAL} <<'TRIAL'
{trial_script(command)}TRIAL
{start_attempt(1)}
wait $! || true
"""


def startup(run, node=None, part="ab"):
    """The startup script of storage host `node`, or of the client host."""
    if node:
        return common(run) + LOCAL_SSD + f"""
{PYTHON} {SCRIPT} agent --mailbox {mailbox_url(run)} --node {node}
mark agent-stopped
"""
    # The client host's configuration and logs are on its local SSD too.
    return common(run) + LOCAL_SSD + trial(run, f"--part {part}")


def probe_startup(run):
    """One VM with everything: the verbs of the images on the RDMA device, then
    the whole trial through the bucket mailbox, its three servers on this host."""
    small = {key: store.TEST[key] for key in ("targets_per_node", "rdmabuf_count", "big_rdmabuf_count",
                                              "hot_chunk_cache", "server_memory_mib", "server_cpus")}
    agents = "\n".join(f"{PYTHON} {SCRIPT} agent --mailbox {mailbox_url(run)} --node {node} &" for node in NODES)
    return common(run) + LOCAL_SSD + f"""
docker run --rm --network host --privileged --ulimit memlock=-1 -v /dev/infiniband:/dev/infiniband \\
  --entrypoint ibv_devinfo {store.IMAGES["storage"]} -v -d irdma0
mark verbs
{agents}
""" + trial(run, f"--keys 20000 --cell-seconds 2 --sweep-seconds 2 --control-seconds 3 --settings {shlex.quote(json.dumps(small))}")


def commands(run, directory, part="ab", probe=False):
    """(create commands, delete commands); writes the startup scripts into `directory`."""
    policy = f"{run}-placement"
    create = [] if probe else [["gcloud", "compute", "resource-policies", "create", "group-placement", policy,
                                f"--project={PROJECT}", f"--region={REGION}", "--availability-domain-count=4",
                                "--quiet"]]
    vms = [run] if probe else names(run)
    end = (datetime.datetime.now(datetime.timezone.utc) + (PROBE_MAX_RUN if probe else MAX_RUN)).strftime(
        "%Y-%m-%dT%H:%M:%SZ")
    for index, name in enumerate(vms):
        node = NODES[index] if index < len(NODES) else None
        path = Path(directory) / f"{name}.sh"
        path.write_text(probe_startup(run) if probe else startup(run, node, part))
        create.append([
            "gcloud", "compute", "instances", "create", name, f"--project={PROJECT}", f"--zone={ZONE}",
            f"--machine-type={MACHINE}", f"--image={IMAGE}", f"--image-project={PROJECT}",
            "--boot-disk-size=80GB", "--boot-disk-type=hyperdisk-balanced",
            f"--network-interface=nic-type=GVNIC,subnet={SUBNET}",
            f"--network-interface=nic-type=IRDMA,subnet={RDMA_SUBNET},no-address",
            *([] if probe else [f"--resource-policies={policy}"]),
            f"--service-account={ACCOUNT}", "--scopes=cloud-platform",
            "--maintenance-policy=TERMINATE", "--no-restart-on-failure",
            f"--termination-time={end}", "--instance-termination-action=DELETE",
            f"--labels=campaign=threefs-trial,run={run}",
            f"--metadata-from-file=startup-script={path}", "--quiet"])
    delete = [["gcloud", "compute", "instances", "delete", *vms, f"--project={PROJECT}",
               f"--zone={ZONE}", "--delete-disks=all", "--quiet"]]
    if not probe:
        delete.append(["gcloud", "compute", "resource-policies", "delete", policy, f"--project={PROJECT}",
                       f"--region={REGION}", "--quiet"])
    return create, delete


def cloud(*arguments):
    """(succeeded, output) of a read-only gcloud call; a call that hangs failed."""
    try:
        done = subprocess.run(["gcloud", *arguments, f"--project={PROJECT}"], capture_output=True, text=True,
                              timeout=120)
    except subprocess.TimeoutExpired:
        return False, ""
    return done.returncode == 0, done.stdout


def storage(*arguments):
    return cloud("storage", *arguments, BUCKET_ACCESS)


def bucket_check(run):
    """The bucket rights the launcher and the watch need, on one object."""
    with tempfile.NamedTemporaryFile("w") as probe:
        probe.write("ok\n")
        probe.flush()
        url = f"gs://{BUCKET}/runs/{run}/check"
        for step in (("cp", probe.name, url), ("ls", "-l", url), ("cat", url), ("rm", url)):
            done, output = storage(*step)
            print(step[0], "ok" if done else "FAILED", output.strip()[:200], flush=True)
            if not done:
                sys.exit(1)


def current_attempt(run):
    found, text = storage("cat", f"{mailbox_url(run)}/attempt")
    return int(text) if found else 1


def ended(run, vms, listing):
    """Why the run is over, from its VMs and its bucket objects; None while it runs."""
    client = vms[-1]
    if f"/marks/{client}-end-" in listing:
        end = f"/marks/{client}-end-{current_attempt(run)}"
        if any(word.endswith(end) for word in listing.split()):
            read, status = storage("cat", f"{mailbox_url(run)}{end}")
            if read:
                return ENDED if status.strip() == "0" else f"the trial failed with status {status.strip()}"
    if "-error" in listing:
        return "a startup script failed"
    listed, states = cloud("compute", "instances", "list", f"--filter=name~^{run}",
                           "--format=value(name,status)")
    if listed:
        running = [line.split()[0] for line in states.splitlines() if line.split()[1] == "RUNNING"]
        if missing := sorted(set(vms) - set(running)):
            return f"not running: {', '.join(missing)}"
    return None


def restart(run, app, keys_done):
    """The next attempt of the client host's trial, on the running machines."""
    attempt = current_attempt(run) + 1
    with tempfile.NamedTemporaryFile("w") as file:
        file.write(str(attempt))
        file.flush()
        # Before the old attempt is killed: its end must no longer count.
        if not storage("cp", file.name, f"{mailbox_url(run)}/attempt")[0]:
            sys.exit("the attempt number could not be written; nothing was killed")
    print(f"attempt {attempt}", flush=True)
    subprocess.run([str(Path.home() / "th/bin/vmlive"), app, ZONE], input=restart_script(attempt, keys_done),
                   text=True, check=True, timeout=200)


def collect(run, vms, live):
    """Copy what the run has left so far, so that a lost machine loses nothing."""
    if not storage("rsync", "-r", mailbox_url(run), str(live / "box"))[0]:
        print("the live copy of the bucket failed", flush=True)
    for name in vms:
        read, serial = cloud("compute", "instances", "get-serial-port-output", name, f"--zone={ZONE}")
        if read:
            (live / f"{name}.serial.log").write_text(serial)


def watch(run, vms, delete, out):
    """Until the run is over, then delete it, then collect what it left."""
    listing, changed, reason = "", time.monotonic(), "the watch was interrupted"
    live = Path.home() / "th" / "live" / run
    try:
        live.mkdir(parents=True, exist_ok=True)
        while True:
            collect(run, vms, live)
            listed, found = storage("ls", "-l", f"{mailbox_url(run)}/**")
            if listed and found != listing:
                listing, changed = found, time.monotonic()
                newest = max((line.split() for line in found.splitlines() if "gs://" in line),
                             key=lambda fields: fields[1])
                _, stage = storage("cat", f"{mailbox_url(run)}/results/report.json")
                _, fill = storage("cat", f"{mailbox_url(run)}/results/progress-fill-4096-4096.json")
                print(f"{newest[1]} {newest[2].split('/box/')[-1]} {stage.strip()[-300:]} {fill.strip()[:300]}",
                      flush=True)
            if found_reason := ended(run, vms, listing):
                reason = found_reason
                break
            if time.monotonic() - changed > QUIET_SECONDS:
                reason = f"no progress mark for {QUIET_SECONDS} s"
                break
            time.sleep(60)
        if reason != ENDED:
            # The watcher of the fleet gets five minutes to look inside first.
            print(f"failed: {reason}; waiting for {live}/evidence-done", flush=True)
            deadline = time.monotonic() + EVIDENCE_SECONDS
            while time.monotonic() < deadline and not (live / "evidence-done").exists():
                collect(run, vms, live)
                time.sleep(20)
    finally:
        print(f"end of run: {reason}; deleting", flush=True)
        out.mkdir(parents=True, exist_ok=True)
        for name in vms:
            _, serial = cloud("compute", "instances", "get-serial-port-output", name, f"--zone={ZONE}")
            (out / f"{name}.serial.log").write_text(serial)
        for step in delete:
            subprocess.run(step, check=False)
        for kind in (("instances",), ("disks",), ("resource-policies",)):
            _, left = cloud("compute", *kind, "list", f"--filter=name~^{run}", "--format=value(name)")
            print(f"{kind[0]} left: {left.split() or 'none'}", flush=True)
        copied, _ = storage("cp", "-r", mailbox_url(run), str(out))
        # Without a local copy the bucket holds the only results.
        removed = copied and storage("rm", "-r", f"gs://{BUCKET}/runs/{run}")[0]
        print(f"bucket objects copied: {copied}, removed: {removed}; logs in {out}", flush=True)


def package(source, sdk, client, output):
    """Images, the demo and default config files, the scripts, the client and its library."""
    source = Path(source)
    with tempfile.TemporaryDirectory() as work:
        images = Path(work) / "images.tar"
        subprocess.run(["docker", "save", "-o", str(images), *store.IMAGES.values(), store.FDB_IMAGE.split("@")[0]],
                       check=True)
        with tarfile.open(output, "w:gz", compresslevel=1) as archive:
            archive.add(images, "images.tar")
            for path in ("deploy/demo/kvcache", "runtime/configs"):
                archive.add(source / path, f"source/{path}")
            for path in Path(__file__).parent.glob("*.py"):
                archive.add(path, f"scripts/{path.name}")
            archive.add(client, "client/kv-research")
            archive.add(Path(sdk) / "libhf3fs_kvcache.so", "sdk/libhf3fs_kvcache.so")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command",
                        choices=["package", "plan", "bucket-check", "probe", "launch", "watch", "restart", "delete"])
    parser.add_argument("arguments", nargs="+")
    parser.add_argument("--part", choices=["a", "ab"], default="ab")
    parser.add_argument("--go", action="store_true", help="the owner's GO; without it nothing is changed")
    options = parser.parse_args()
    if options.command == "package":
        package(*options.arguments)
        return
    run = options.arguments[0]
    if options.command == "bucket-check":
        names(run)
        bucket_check(run)
        return
    probe = options.command == "probe" or run.endswith("-probe")
    vms = names(run)
    if probe:
        vms = [run]
    if options.command == "restart":
        if not options.go:
            sys.exit("refused: --go is needed to change cloud resources")
        restart(run, vms[-1], int(options.arguments[1]))
        return
    out = Path.home() / "th/3fs/runs" / run
    with tempfile.TemporaryDirectory() as directory:
        create, delete = commands(run, directory, options.part, probe)
        if options.command == "watch":
            watch(run, vms, delete, out)
            return
        starting = options.command in ("launch", "probe")
        if starting:
            upload = ["gcloud", "storage", "cp", options.arguments[1], f"gs://{BUCKET}/runs/{run}/{PACKAGE}",
                      f"--project={PROJECT}", BUCKET_ACCESS]
            steps = [upload, *create]
        else:
            steps = create + delete if options.command == "plan" else delete
        for step in steps:
            print(shlex.join(step), flush=True)
            if options.command == "plan":
                continue
            if not options.go:
                sys.exit("refused: --go is needed to change cloud resources")
            done = subprocess.run(step, check=False).returncode == 0
            if not done:
                if starting:
                    for undo in delete:
                        subprocess.run(undo, check=False)
                sys.exit(f"failed: {shlex.join(step[:5])}")
        if starting:
            watch(run, vms, delete, out)


if __name__ == "__main__":
    main()
