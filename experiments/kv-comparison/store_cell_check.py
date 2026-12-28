"""Every cell file a fleet's cases hand to `kv-research`, read by the packaged
binary's own parser (`--validate-config`), which contacts no store. The dry run
marks a fleet only when this passes: a field the client does not know stops a
case only after its fill.

Run inside `experiments/kv-comparison` of the package's own tree:
    python3 store_cell_check.py <package-dir> <fleet>...
"""
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, ".")
import next_fleet_campaign
import store_trial
import store_trial_case
import two_clients

# Client processes of a client-server store under the loads.
LOAD_PROCESSES = 8


def client_configs(job):
    """`(label, config)` of every client run of `job`, as the case builds them.
    The store is replaced by the null backend: its options are what the hosts
    give at run time."""
    revision = "0" * 40
    # The case gives each fill a namespace of its own when it starts.
    job = {"key_namespace_hex": "0" * 32, **job}
    found = [("fill", store_trial_case.client_config(job, {}, revision, 3600))]
    for number, again in enumerate(job.get("rereads", ())):
        session = {**job, "relocation": again.get("relocation", job.get("relocation")),
                   "client_shards": again.get("client_shards", job.get("client_shards")),
                   "unverified": again.get("unverified")}
        found.append((f"reread {number} {again.get('queues')}", store_trial_case.client_config(
            session, {}, revision, 3600, again["cells"])))
    if planned := job.get("max_throughput"):
        import store_trial_max as loads
        seconds = planned.get("seconds", loads.SECONDS) if isinstance(planned, dict) else loads.SECONDS
        cells, _ = loads.plan(loads.LOADS, seconds, loads.FIXED)
        whole = store_trial_case.client_config(job, {}, revision, 3600, cells)
        processes = 1 if store_trial.STORES[job["store"]]["kind"] == "tidehunter" else LOAD_PROCESSES
        found.append(("loads", loads.split(whole, processes - 1, processes)))
    for label, config in found:
        config["backend"] = {"kind": "null", "options": {}}
        if job.get("clients") == 2:
            for index in (0, 1):
                yield f"{label} client {index}", two_clients.split_config(config, index)
        else:
            # A tree without `one_client` hands its cells to one client as they are.
            yield label, getattr(two_clients, "one_client", lambda same: same)(config)


def handed_over(config):
    """A session whose calls go through worker threads instead of straight to
    the engine: fewer client shards than its largest caller count."""
    shards = config["execution"]["client_shards"]
    most = max((cell["concurrency"] for cell in config["phases"].get("cells", ())), default=0)
    return f"{shards} client shards for {most} callers" if shards < most else None


def refused(binary, config, directory):
    """What the packaged client says against `config`, or `None`."""
    path = directory / "config.json"
    path.write_text(json.dumps(config))
    libraries = binary.parent.parent / "lib"
    done = subprocess.run([binary, "--config", path, "--validate-config"], capture_output=True,
                          text=True, timeout=120,
                          env={**os.environ, "LD_LIBRARY_PATH": str(libraries)})
    return None if done.returncode == 0 else (done.stderr.strip() or f"exit {done.returncode}")


def check(binary, fleet):
    """The first refusal of each case of `fleet`, and how many files were read."""
    problems, read = [], 0
    with tempfile.TemporaryDirectory() as temporary:
        for job in next_fleet_campaign.fleet_cells(f"fair_store_matrix_{fleet}"):
            try:
                for label, config in client_configs(job):
                    read += 1
                    if wrong := handed_over(config) or refused(binary, config, Path(temporary)):
                        problems.append(f"{job['case_id']} {label}: {wrong[:600]}")
                        break
            except (KeyError, TypeError, ValueError) as error:
                problems.append(f"{job['case_id']}: {type(error).__name__}: {error}")
    return problems, read


def main(argv):
    package, fleets = Path(argv[0]), argv[1:]
    binary = package / "package/runtime/bin/kv-research"
    bad = 0
    for fleet in fleets:
        problems, read = check(binary, fleet)
        if problems or not read:
            bad = 1
            print(f"FAIL cells {fleet}: {'; '.join(problems) or 'no cell file'}")
        else:
            print(f"OK cells {fleet}: {read} files")
    return bad


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
