"""One VM for `kvrocks_blob_ab.py`: a z4m-highmem-16 without public address,
deleted by its termination time whatever happens. Run on the desktop:
`package CLIENT OUT`, `launch OUT` (creates, watches, deletes), `launch OUT
--dry-run` (prints the startup script and the commands)."""

import argparse
import datetime
import json
from pathlib import Path
import subprocess
import tarfile
import time

PROJECT, ZONE, REGION = "mysten-research", "us-central1-a", "us-central1"
BUCKET = "mysten-research-bench-artifacts"
IMAGE = "bench-img-3012611b9ce24218-image"
ACCOUNT = f"bench-guest@{PROJECT}.iam.gserviceaccount.com"
SUBNET = f"projects/{PROJECT}/regions/{REGION}/subnetworks/default"
ACCESS = f"--impersonate-service-account={ACCOUNT}"
SERVER_IMAGE = "apache/kvrocks:2.17.0"
USD_PER_HOUR = 3.287109973
CEILING_USD, CEILING_FACTOR = 8.0, 14500 / 11834
# USD 7.6 at the ceiling factor, with room for the deletion.
MAX_MINUTES = 112
# The runner starts no pair it cannot end by then.
RESERVE_MINUTES = 6


def startup(run, deadline):
    upload = f"https://storage.googleapis.com/upload/storage/v1/b/{BUCKET}/o?uploadType=media&name=runs%2F{run}%2Fbox%2F"
    package = f"https://storage.googleapis.com/storage/v1/b/{BUCKET}/o/runs%2F{run}%2Fpackage.tar.gz?alt=media"
    delete = f"https://compute.googleapis.com/compute/v1/projects/{PROJECT}/zones/{ZONE}/instances/{run}"
    return f"""#!/bin/bash
set -Eeux
exec > >(tee -a /var/log/kvb.log /dev/console) 2>&1
token() {{ curl -sf -H 'Metadata-Flavor: Google' \\
  http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token \\
  | python3.11 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])'; }}
# The token stays out of the trace, which goes to the serial console.
auth() {{ set +x; echo "Authorization: Bearer $(token)"; }}
put() {{ curl -sf --retry 3 -X POST -H @<(auth) -H 'Content-Type: application/octet-stream' \\
  --data-binary @"$2" "{upload}$1" >/dev/null || echo "upload $1 failed"; }}
copy() {{
  journalctl -k --no-pager > /var/tmp/dmesg.log || true
  tar -C /mnt/kvb -czf /var/tmp/results.tgz --exclude=snapshot --exclude=work --ignore-failed-read run || true
  put results.tgz /var/tmp/results.tgz; put kvb.log /var/log/kvb.log; put dmesg.log /var/tmp/dmesg.log
}}
finish() {{
  status=$?
  set +e
  copy
  echo "$status" > /var/tmp/end; put end /var/tmp/end
  curl -sf -X DELETE -H @<(auth) "{delete}" >/dev/null || echo "self-deletion refused"
}}
trap finish EXIT
date +%s > /var/tmp/boot; put boot /var/tmp/boot
device=$(readlink -f /dev/disk/by-id/google-local-nvme-ssd-0)
mkfs.ext4 -F -T largefile4 -E lazy_itable_init=0,lazy_journal_init=0 "$device"
mkdir -p /mnt/kvb && mount -o noatime "$device" /mnt/kvb
mkdir -p /mnt/kvb/run /opt/kvb
curl -sf --retry 5 -H @<(auth) -o /var/tmp/package.tar.gz "{package}"
tar -C /opt/kvb -xzf /var/tmp/package.tar.gz
systemctl start docker
docker load -i /opt/kvb/images.tar
docker image inspect --format '{{{{.Id}}}}' {SERVER_IMAGE}
( while sleep 60; do copy; done ) > /dev/null 2>&1 &
cd /opt/kvb/scripts
timeout $(( {deadline} + 120 - $(date +%s) )) python3.11 -B kvrocks_blob_ab.py all /mnt/kvb/run /opt/kvb/kv-research \\
  --deadline {deadline} --image {SERVER_IMAGE}
"""


def package(client, out):
    """The server image, the scripts and the client."""
    out.mkdir(parents=True, exist_ok=True)
    images = out / "images.tar"
    subprocess.run(["docker", "save", "-o", str(images), SERVER_IMAGE], check=True)
    with tarfile.open(out / "package.tar.gz", "w:gz", compresslevel=1) as archive:
        archive.add(images, "images.tar")
        archive.add(client, "kv-research")
        for path in Path(__file__).parent.glob("*.py"):
            archive.add(path, f"scripts/{path.name}")
    images.unlink()


def gcloud(*arguments, check=False):
    """(succeeded, output); a call that hangs failed."""
    try:
        done = subprocess.run(["gcloud", *arguments, f"--project={PROJECT}"], capture_output=True, text=True,
                              timeout=180)
    except subprocess.TimeoutExpired:
        done = subprocess.CompletedProcess([], 1, "", "timed out")
    if check and done.returncode:
        raise RuntimeError(f"gcloud {arguments[:3]}: {done.stderr[-600:]}")
    return done.returncode == 0, done.stdout


def create_command(run, script, end):
    return ["compute", "instances", "create", run, f"--zone={ZONE}", "--machine-type=z4m-highmem-16",
            f"--image={IMAGE}", f"--image-project={PROJECT}",
            "--boot-disk-size=80GB", "--boot-disk-type=hyperdisk-balanced",
            # No public address: the subnet reaches Google's APIs privately,
            # and ssh comes through IAP.
            f"--network-interface=nic-type=GVNIC,subnet={SUBNET},no-address",
            f"--service-account={ACCOUNT}", "--scopes=cloud-platform",
            "--maintenance-policy=TERMINATE", "--no-restart-on-failure",
            f"--termination-time={end}", "--instance-termination-action=DELETE",
            f"--labels=campaign=kvrocks-blob-ab,run={run}",
            f"--metadata-from-file=startup-script={script}", "--quiet"]


def watch(run, live, hard_end):
    """Copy what the VM has uploaded once a minute, until it is gone."""
    box = f"gs://{BUCKET}/runs/{run}/box"
    seen, alarms = "", set()
    while True:
        for name in ("kvb.log", "results.tgz", "dmesg.log", "end"):
            gcloud("storage", "cp", f"{box}/{name}", str(live / name), ACCESS)
        log = (live / "kvb.log").read_text(errors="replace") if (live / "kvb.log").exists() else ""
        for line in log.splitlines():
            if ("ALARM" in line or "Traceback" in line or "budget stop" in line) and line not in alarms:
                alarms.add(line)
                print(line, flush=True)
                with (live / "ALARMS").open("a") as stream:
                    stream.write(line + "\n")
        status = "\n".join(line for line in log.splitlines() if " run " in line or "pair " in line or "fill" in line)
        if status != seen:
            print(status[len(seen):].strip(), flush=True)
            seen = status
        listed, listing = gcloud("compute", "instances", "list", f"--filter=name={run}", "--format=value(status)")
        if listed and not listing.strip():
            print("the VM is gone", flush=True)
            return
        if (live / "end").exists() or time.time() > hard_end:
            print("deleting the VM", flush=True)
            gcloud("compute", "instances", "delete", run, f"--zone={ZONE}", "--delete-disks=all", "--quiet")
        time.sleep(60)


def launch(out, dry_run):
    run = f"th-kvb-{datetime.datetime.now():%H%M}"
    now = datetime.datetime.now(datetime.timezone.utc)
    end = now + datetime.timedelta(minutes=MAX_MINUTES)
    ceiling = MAX_MINUTES / 60 * USD_PER_HOUR * CEILING_FACTOR
    assert ceiling <= CEILING_USD, ceiling
    live = Path.home() / "th/live" / run
    live.mkdir(parents=True, exist_ok=True)
    script = live / "startup.sh"
    script.write_text(startup(run, int(end.timestamp()) - RESERVE_MINUTES * 60))
    command = create_command(run, script, end.strftime("%Y-%m-%dT%H:%M:%SZ"))
    delete = ["compute", "instances", "delete", run, f"--zone={ZONE}", "--delete-disks=all", "--quiet"]
    print(f"{run}: deleted at {end:%H:%M} UTC at the latest, at most USD {ceiling:.2f} with the factor", flush=True)
    if dry_run:
        print(script.read_text())
        print("create:", " ".join(command))
        print("delete:", " ".join(delete))
        return
    gcloud("storage", "cp", str(out / "package.tar.gz"), f"gs://{BUCKET}/runs/{run}/package.tar.gz", ACCESS,
           check=True)
    try:
        gcloud(*command, check=True)
        print(f"created {run}", flush=True)
        watch(run, live, end.timestamp())
    finally:
        listed, listing = gcloud("compute", "instances", "list", f"--filter=name={run}", "--format=value(status)")
        if not listed or listing.strip():
            print("deleting the VM", gcloud(*delete), flush=True)
        _, left = gcloud("compute", "instances", "list", f"--filter=name={run}", "--format=value(name,status)")
        gcloud("storage", "rm", f"gs://{BUCKET}/runs/{run}/package.tar.gz", ACCESS)
        hours = (datetime.datetime.now(datetime.timezone.utc) - now).total_seconds() / 3600
        print(f"left: {left.strip() or 'nothing'}; at most {hours:.2f} h, USD {hours * USD_PER_HOUR:.2f}", flush=True)
        (live / "cost.json").write_text(json.dumps({"hours": hours, "usd": hours * USD_PER_HOUR}))


def main():
    parser = argparse.ArgumentParser()
    actions = parser.add_subparsers(dest="action", required=True)
    build = actions.add_parser("package")
    build.add_argument("client", type=Path)
    build.add_argument("out", type=Path)
    start = actions.add_parser("launch")
    start.add_argument("out", type=Path)
    start.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.action == "package":
        package(args.client.resolve(), args.out.resolve())
    else:
        launch(args.out.resolve(), args.dry_run)


if __name__ == "__main__":
    main()
