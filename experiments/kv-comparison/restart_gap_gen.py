"""Jobs of the desktop restart checks (RestartGap), built from owner-streams'
one-log-per-server case, three owners, 4 KiB values. Usage (run in
experiments/kv-comparison): restart_gap_gen.py files|kills <out-dir>

files: one case per data size with 8 MiB owner WAL files (the engine's
smallest for the research geometry), one kill of the application each: what an
open costs as the files of the previous run grow.
kills: the h8-kill load (600,000 keys, 64 MiB files, 10,000 writes/s plus
reads), ten kills of the application."""
import json
import sys
from pathlib import Path

sys.path.insert(0, ".")
import next_fleet_campaign
import store_matrix

mode, out = sys.argv[1], Path(sys.argv[2])
out.mkdir(parents=True, exist_ok=True)
spec = next_fleet_campaign.cloud_spec(next_fleet_campaign.TRIAL)
spec.pop("fleet_memory_mib")
spec.pop("client_memory_mib")
(out / "spec.json").write_text(json.dumps(spec, indent=1))
LIMITS = {"server_cpus": 4, "server_memory_mib": 3072, "rates": {"read": 100, "write": 100},
          "share_in_calls": 0.5, "fill_keys_per_second": 100, "fill_report_seconds": 5,
          "network_proof": False, "memory_root": "off", "settle_seconds": 60, "activity": False,
          "activity_after_seconds": 3, "blob_wait_seconds": 30, "disk_sample_seconds": 5,
          "long_cell_seconds": 20, "settings": {}}
if mode == "files":
    # (suffix, fill keys, owner WAL file bytes): 8 MiB files hold about 2,000
    # values, so the fill leaves about keys/2000 files across the three owners.
    CASES = [(f"f{keys // 2000}", keys, 8 * 1024**2,
              {"application_kills": 1, "pre_seconds": 10, "write_rate": 1000,
               "since_before_kill_seconds": 5, "least_after_seconds": 5})
             for keys in map(int, sys.argv[3].split(","))]
elif mode == "kills":
    CASES = [("akill", 600_000, 64 * 1024**2,
              {"application_kills": 10, "pre_seconds": 20, "since_before_kill_seconds": 15,
               "least_after_seconds": 10})]
elif mode == "stall":
    # The first kill of `kills`, three times on a fresh data set each, watched
    # long enough for an application that burns cores to be caught.
    CASES = [(f"stall{number}", 600_000, 64 * 1024**2,
              {"application_kills": 1, "pre_seconds": 20, "since_before_kill_seconds": 15,
               "least_after_seconds": 90})
             for number in range(3)]
else:
    raise SystemExit("mode: files, kills or stall")
base = store_matrix.custom_jobs(next_fleet_campaign.TRIAL, "owner-streams")[0]
jobs = []
for suffix, keys, file_bytes, test in CASES:
    job = json.loads(json.dumps(base))
    job.pop("check_case", None)
    job.pop("needs_seconds", None)
    job.pop("put_stages", None)
    job["cells"] = [dict(cell, seconds=5) for cell in job["cells"]]
    job["rereads"] = []
    job["restart_test"] = test
    job.update(keys=keys, test_limits=LIMITS, case_limit_seconds=7000,
               owner_wal_geometry="research", owner_wal_file_bytes=file_bytes,
               measurement_operations=200_000_000, case_id=f"{job['case_id']}{suffix}")
    job["engine_override"] = {**job.get("engine_override", {}), "mutexes": 1024}
    jobs.append(job)
    print(job["case_id"], job["owner_count"], keys, file_bytes, test)
(out / "one-kills.json").write_text(json.dumps({"jobs": jobs}, indent=1))
