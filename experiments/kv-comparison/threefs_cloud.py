"""The paid 3FS test on four VMs: three storage servers and one client that also
runs FoundationDB and the management daemon.

The guests have no SSH path. Each boots a startup script that fetches the package
from the bucket; the storage hosts then take commands from a mailbox in the
bucket and the client runs `threefs_store.py trial`, which writes its report
there. Every VM is deleted by Compute Engine after `MAX_RUN`, whatever happens.

    package SOURCE SDK CLIENT OUT   on the build host: images and files in one archive
    plan RUN                        print every command; changes nothing
    launch RUN PACKAGE --go         only with the owner's GO
    watch RUN                       the report so far
    delete RUN --go
"""

import argparse
import shlex
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

import threefs_store as store

PROJECT, ZONE, REGION = "mysten-research", "us-central1-a", "us-central1"
BUCKET = "mysten-research-bench-artifacts"
IMAGE = "bench-img-3012611b9ce24218-image"
MACHINE = "z4m-highmem-16"
ACCOUNT = f"bench-guest@{PROJECT}.iam.gserviceaccount.com"
SUBNET = f"projects/{PROJECT}/regions/{REGION}/subnetworks/default"
RDMA_SUBNET = f"projects/{PROJECT}/regions/{REGION}/subnetworks/falcon-rdma-{ZONE}"
MAX_RUN = "2h"
PYTHON = "/usr/bin/python3.11"
# The same path on every host: configuration and data directories live under it.
BASE = "/mnt/3fs"
PACKAGE = "3fs-package.tar.gz"
NODES = (10001, 10002, 10003)

COMMON = f"""#!/bin/bash
set -eux
exec > >(tee -a /var/log/3fs-trial.log /dev/console) 2>&1
sysctl -w kernel.io_uring_disabled=0 || true
mkdir -p {BASE}
"""

FETCH = f"""
token() {{ curl -sf -H 'Metadata-Flavor: Google' \\
  http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token \\
  | {PYTHON} -c 'import json,sys; print(json.load(sys.stdin)["access_token"])'; }}
curl -sf --retry 5 -H "Authorization: Bearer $(token)" -o /var/tmp/{PACKAGE} "$OBJECT"
mkdir -p /opt/3fs && tar -C /opt/3fs -xzf /var/tmp/{PACKAGE}
systemctl start docker
docker load -i /opt/3fs/images.tar
"""


def names(run):
    return [f"{run}-s{index}" for index in (1, 2, 3)] + [f"{run}-app"]


def mailbox_url(run):
    return f"gs://{BUCKET}/runs/{run}/box"


def object_url(run):
    name = f"runs%2F{run}%2F{PACKAGE}"
    return f"https://storage.googleapis.com/storage/v1/b/{BUCKET}/o/{name}?alt=media"


def startup(run, node=None, part="ab"):
    """The startup script of storage host `node`, or of the client host."""
    head = COMMON + f'OBJECT="{object_url(run)}"' + FETCH
    script = f"/opt/3fs/scripts/threefs_store.py"
    if node:
        # One local SSD holds the data of the server, as for every store.
        return head + f"""
device=$(readlink -f /dev/disk/by-id/google-local-nvme-ssd-0)
mkfs.ext4 -F -T largefile4 -E lazy_itable_init=0,lazy_journal_init=0 "$device"
mount -o noatime "$device" {BASE}
mkdir -p {BASE}/run
{PYTHON} {script} agent --mailbox {mailbox_url(run)} --node {node}
"""
    return head + f"""
mkdir -p {BASE}/run
address=$(ip -4 -o addr show rdma0 | awk '{{print $4}}' | cut -d/ -f1)
{PYTHON} {script} trial --source /opt/3fs/source --root {BASE}/run --logs /var/tmp/3fs-logs \\
  --address "$address" --device irdma0 --mailbox {mailbox_url(run)} --part {part} \\
  --client /opt/3fs/client/kv-research --sdk /opt/3fs/sdk --client-image {store.IMAGES["admin-cli"]} \\
  || echo trial failed
shutdown -h now
"""


def commands(run, directory, part="ab"):
    """(create commands, delete commands); writes the startup scripts into `directory`."""
    policy = f"{run}-placement"
    create = [["gcloud", "compute", "resource-policies", "create", "group-placement", policy,
               f"--project={PROJECT}", f"--region={REGION}", "--collocation=collocated", "--vm-count=4", "--quiet"]]
    for index, name in enumerate(names(run)):
        node = NODES[index] if index < len(NODES) else None
        path = Path(directory) / f"{name}.sh"
        path.write_text(startup(run, node, part))
        create.append([
            "gcloud", "compute", "instances", "create", name, f"--project={PROJECT}", f"--zone={ZONE}",
            f"--machine-type={MACHINE}", f"--image={IMAGE}", f"--image-project={PROJECT}",
            "--boot-disk-size=80GB", "--boot-disk-type=hyperdisk-balanced",
            f"--network-interface=nic-type=GVNIC,subnet={SUBNET},no-address",
            f"--network-interface=nic-type=IRDMA,subnet={RDMA_SUBNET},no-address",
            f"--resource-policies={policy}", f"--service-account={ACCOUNT}", "--scopes=cloud-platform",
            "--maintenance-policy=TERMINATE", "--no-restart-on-failure",
            f"--max-run-duration={MAX_RUN}", "--instance-termination-action=DELETE",
            f"--labels=campaign=threefs-trial,run={run}",
            f"--metadata-from-file=startup-script={path}", "--quiet"])
    delete = [["gcloud", "compute", "instances", "delete", *names(run), f"--project={PROJECT}",
               f"--zone={ZONE}", "--delete-disks=all", "--quiet"],
              ["gcloud", "compute", "resource-policies", "delete", policy, f"--project={PROJECT}",
               f"--region={REGION}", "--quiet"]]
    return create, delete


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
    parser.add_argument("command", choices=["package", "plan", "launch", "watch", "delete"])
    parser.add_argument("arguments", nargs="+")
    parser.add_argument("--part", choices=["a", "ab"], default="ab")
    parser.add_argument("--go", action="store_true", help="the owner's GO; without it nothing is changed")
    options = parser.parse_args()
    if options.command == "package":
        package(*options.arguments)
        return
    run = options.arguments[0]
    if options.command == "watch":
        subprocess.run(["gcloud", "storage", "cat", f"{mailbox_url(run)}/results/report.json",
                        f"--project={PROJECT}"], check=False)
        return
    with tempfile.TemporaryDirectory() as directory:
        create, delete = commands(run, directory, options.part)
        if options.command == "launch":
            upload = ["gcloud", "storage", "cp", options.arguments[1], f"gs://{BUCKET}/runs/{run}/{PACKAGE}",
                      f"--project={PROJECT}"]
            steps = [upload, *create]
        else:
            steps = create + delete if options.command == "plan" else delete
        for step in steps:
            print(shlex.join(step), flush=True)
            if options.command == "plan":
                continue
            if not options.go:
                sys.exit("refused: --go is needed to change cloud resources")
            subprocess.run(step, check=True)


if __name__ == "__main__":
    main()
