"""Opens and loss per application kill of a restart_gap.sh run, from the case
checkpoints. Usage: restart_gap_sum.py <result dir>"""
import json
import re
import sys
import tarfile
from pathlib import Path

for archive in sorted(Path(sys.argv[1]).glob("*.tar.gz")):
    with tarfile.open(archive) as tar:
        receipt = json.load(tar.extractfile("receipt.json"))
        names = tar.getnames()
        print(f"== {archive.name} status={receipt.get('status')} "
              f"restart={receipt['restart_test'].get('status', '')[:300]}")
        for test in receipt["restart_test"]["tests"]:
            kill = test.get("kill", {}).get("t_kill")
            turn = next((int(name.split("/")[1].rsplit("-", 1)[1]) for name in names
                         if re.match(rf"restart/{test['test']}-\d\d/", name)
                         and test.get("error") is None), None)
            print(f"-- {test['test']} turn={turn} first_read_s={test.get('first_read_s')} "
                  f"acked={test.get('acknowledged_writes')} error={test.get('error', '')[:200]}")
            for opened in test.get("opens", []):
                since = "" if kill is None else f" at kill+{opened['started'] - kill:.1f}s"
                error = opened.get("error", "").strip().splitlines()
                print(f"   open run={opened['run']} ok={opened['ok']} took={opened['seconds']}s{since}"
                      f" {error[-1][:250] if error else ''}")
            if found := test.get("verify"):
                print(f"   verify checked={found['keys_checked']} old={found['old']} "
                      f"missing={found['missing']} wrong={found['wrong']} "
                      f"unread={found['unread_with_error']} "
                      f"lost_before={found['lost_acknowledged_before_kill']} "
                      f"lost_after={found['lost_acknowledged_after_kill']}")
        for name in names:
            if re.match(r"restart/.*/application-\d+\.log$", name):
                for line in tar.extractfile(name).read().decode(errors="replace").splitlines():
                    if line.startswith(("RECOVERY TIMINGS", "DURABLE CUT", "live archive geometry",
                                        "RECOVERY REPLAY")):
                        print(f"   {name}: {line[:400]}")
