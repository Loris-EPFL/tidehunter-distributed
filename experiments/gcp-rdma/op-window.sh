#!/bin/bash
# Operator helper for fair GCP windows: preflight check, launch and stop.
# Usage: op-window.sh check  <go.json>
#        op-window.sh launch <unit-name> <go.json> <out-dir>
#        op-window.sh stop   <unit-name>
#        op-window.sh spend  <go.json> <measured_usd>
#        op-window.sh extend <minutes>
set -euo pipefail
cmd=${1:?}

check_go() {
  local go
  go=$(realpath "$1")
  local rc=0
  repo=$(jq -r '.repo' "$go")
  rev=$(jq -r '.arguments.revision' "$go")
  pkg=$(jq -r '.arguments.package_dir' "$go")
  echo "GO   $go"
  echo "repo $repo"
  echo "rev  $rev"
  echo "pkg  $pkg"
  # 1 checkout identity
  if [ -n "$(git -C "$repo" status --porcelain)" ]; then echo "FAIL checkout dirty"; rc=1; fi
  head=$(git -C "$repo" rev-parse HEAD)
  if [ "$head" != "$rev" ]; then echo "FAIL checkout HEAD $head != GO revision $rev"; rc=1; else echo "ok checkout at $rev"; fi
  tree=$(jq -r '.source_tree_sha256' "$go")
  echo "note source_tree_sha256 $tree"
  # 2 package content
  if [ "$(grep -c fleet_memory_mib "$pkg/package/source/experiments/gcp-rdma/gcp_runtime.py" || true)" -lt 1 ]; then echo "FAIL fleet_memory_mib absent"; rc=1; fi
  if [ ! -f "$pkg/package/source/experiments/gcp-rdma/nvmeof_path_probe.py" ]; then echo "FAIL nvmeof_path_probe.py absent"; rc=1; fi
  if [ "$(strings "$pkg/package/runtime/bin/kv-research" | grep -c poll_queues || true)" -lt 1 ]; then echo "FAIL poll_queues absent from binary"; rc=1; fi
  for f in kv-research valkey-server valkey-cli valkey-benchmark; do
    if [ ! -f "$pkg/package/runtime/bin/$f" ]; then echo "FAIL runtime/bin/$f absent (valkey trio)"; rc=1; fi
  done
  want=$(jq -r '.binary_sha256' "$pkg/package-receipt.json")
  have=$(sha256sum "$pkg/package/runtime/bin/kv-research" | cut -d' ' -f1)
  if [ "$want" != "$have" ]; then echo "FAIL binary sha256 $have != receipt $want"; rc=1; else echo "ok binary sha256 ${have:0:12}"; fi
  # 3 offline admission and package identity
  ( cd "$repo" && PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=experiments/gcp-rdma:experiments/kv-comparison python3 - "$go" <<'PY'
import json, sys
from pathlib import Path
sys.path.insert(0,'experiments/gcp-rdma'); sys.path.insert(0,'experiments/kv-comparison')
import manual_campaign, fair_campaign
go = json.load(open(sys.argv[1])); a = go['arguments']; pkg = Path(a['package_dir'])
assert json.loads((pkg/'spec.json').read_text()) == a['spec'], 'package spec differs from GO spec'
raw = json.loads(Path(go['budget_document']).read_text())
campaign = fair_campaign.admit_window_budget(a['spec'], a['skip_case_ids'], raw, go['watch_stop_usd'])
fair_campaign.admit_spec(a['spec'])
receipt = json.loads((pkg/'package-receipt.json').read_text())
q = go['qualified_package']
for k in ('sha256','manifest_sha256','binary_sha256','source_sha256'):
    assert q[k] == receipt[k], f'qualified_package {k} differs from receipt'
serial = 1
try:
    manual_campaign.admit_campaign_cap(
        manual_campaign.reservation_quote(a['spec'], a['spec']['machine_type'])[2],
        watch_stop_usd=go['watch_stop_usd'], value={"campaign": campaign})
except Exception as e:
    print('admission: campaign cap refused:', e); sys.exit(3)
machine = a['spec']['machine_type']
ceiling = manual_campaign.reservation_quote(a['spec'], machine)[2]
manual_campaign._admit_package(a['package_dir'], a['revision'], a['spec'])
print('ok admission: cases %d, runnable %d, skipped %d, ceiling_cents %d, spent %.2f'
      % (a['spec']['max_cases'], a['spec']['max_cases'] - len(a['skip_case_ids']),
         len(a['skip_case_ids']), ceiling, campaign['spent_usd']))
print('admitted_ceiling_usd %.2f' % (ceiling/100))
PY
  ) || rc=1
  # 4 quiescence
  if gcloud compute instances list --project=mysten-research --format='value(name)' | grep -q '^bench-'; then echo "FAIL bench-* instance present"; rc=1; fi
  if gcloud compute disks list --project=mysten-research --format='value(name)' | grep -q '^bench-'; then echo "FAIL bench-* disk present"; rc=1; fi
  if gcloud compute resource-policies list --project=mysten-research --format='value(name)' | grep -q '^bench-'; then echo "FAIL bench-* policy present"; rc=1; fi
  lease=$(gcloud storage cat --impersonate-service-account=bench-guest@mysten-research.iam.gserviceaccount.com gs://mysten-research-bench-artifacts/lifecycle/active-runs.json 2>/dev/null)
  if [ "$(printf '%s' "$lease" | jq -r '.runs|length')" != "0" ]; then echo "FAIL lease registry not empty: $lease"; rc=1; fi
  if systemctl --user list-units 'fair-*' --state=active --no-legend | grep -q .; then echo "FAIL a fair-* unit is active"; rc=1; fi
  [ "$(jq -r '.execution_status' "$go")" = "AUTHORIZED" ] && echo "note GO is AUTHORIZED (intended just before launch)" || echo "note GO execution_status $(jq -r '.execution_status' "$go")"
  if [ $rc -eq 0 ]; then echo "CHECK PASS"; else echo "CHECK FAIL"; fi
  return $rc
}

launch_window() {
  local unit=$1 go=$2 out=$3
  repo=$(jq -r '.repo' "$go")
  stem=$(basename "$go" -go.json)
  mkdir -p "$out"
  # Stop signals only the controller first (KillMode=mixed) and give its
  # graceful stop path the full export reserve plus teardown window.
  systemd-run --user --unit="fair-$unit" --collect \
    --working-directory="$repo" \
    -p KillMode=mixed \
    -p TimeoutStopSec=1800 \
    -p StandardOutput=append:"$out/$stem.log" \
    -p StandardError=append:"$out/$stem.log" \
    --setenv=PYTHONDONTWRITEBYTECODE=1 \
    /usr/bin/python3 experiments/gcp-rdma/run-focused-gcp-campaign.py --go "$go"
}

go_for_unit() {
  local unit=$1 pid go
  pid=$(systemctl --user show "$unit" -p MainPID --value)
  if [ -z "$pid" ] || [ "$pid" = "0" ] || [ ! -r "/proc/$pid/cmdline" ]; then
    return 1
  fi
  go=$(tr '\0' '\n' < "/proc/$pid/cmdline" | awk 'prev=="--go"{print; exit}{prev=$0}')
  [ -n "$go" ] && [ -f "$go" ] || return 1
  printf '%s\n' "$go"
}

active_go() {
  local -a units
  mapfile -t units < <(systemctl --user list-units 'fair-*' --state=active --no-legend | awk '{print $1}')
  if [ "${#units[@]}" -ne 1 ]; then
    echo "FAIL expected one active fair-* unit, found ${#units[@]}" >&2
    return 1
  fi
  go_for_unit "${units[0]}" || {
    echo "FAIL cannot resolve --go from active unit ${units[0]}" >&2
    return 1
  }
}

stop_window() {
  local requested=$1 unit go out state limit start elapsed
  case "$requested" in
    fair-*) unit=$requested ;;
    *) unit="fair-$requested" ;;
  esac
  if ! systemctl --user is-active --quiet "$unit"; then
    echo "FAIL unit $unit is not active" >&2
    return 1
  fi
  go=$(go_for_unit "$unit") || {
    echo "FAIL cannot resolve --go from active unit $unit" >&2
    return 1
  }
  out=$(jq -r '.arguments.output' "$go")
  if [ -z "$out" ] || [ "$out" = "null" ]; then
    echo "FAIL GO $go has no arguments.output" >&2
    return 1
  fi
  state="$out/state.json"
  echo "stopping $unit (GO $go)"
  systemctl --user stop --no-block "$unit"
  limit=${OP_WINDOW_STOP_TIMEOUT:-1800}
  start=$SECONDS
  while :; do
    if [ -f "$state" ] && jq -e '.cleanup_verified == true' "$state" >/dev/null 2>&1 \
        && ! systemctl --user is-active --quiet "$unit"; then
      echo "ok cleanup_verified true ($state)"
      return 0
    fi
    if ! systemctl --user is-active --quiet "$unit"; then
      if [ -f "$state" ] && jq -e '.cleanup_verified == true' "$state" >/dev/null 2>&1; then
        echo "ok cleanup_verified true ($state)"
        return 0
      fi
      echo "FAIL unit $unit stopped without cleanup_verified in $state" >&2
      return 1
    fi
    elapsed=$((SECONDS - start))
    if [ "$elapsed" -ge "$limit" ]; then
      echo "FAIL timeout waiting for cleanup_verified ($limit s) for $unit" >&2
      return 1
    fi
    sleep 2
  done
}

extend_window() {
  local minutes=$1 go repo
  case "$minutes" in
    ''|*[!0-9]*)
      echo "usage: $0 extend <positive minutes>" >&2
      return 2
      ;;
  esac
  if [ "$minutes" -le 0 ]; then
    echo "usage: $0 extend <positive minutes>" >&2
    return 2
  fi
  go=$(active_go)
  repo=$(jq -r '.repo' "$go")
  ( cd "$repo" && PYTHONDONTWRITEBYTECODE=1 \
      PYTHONPATH=experiments/gcp-rdma:experiments/kv-comparison \
      python3 experiments/gcp-rdma/window_extend.py extend --go "$go" \
      --minutes "$minutes" )
}

set_spend() {
  local go spent
  go=$(realpath "$1"); spent=$2
  python3 - "$go" "$spent" <<'PY'
import json, sys
from pathlib import Path
go_path, spent = Path(sys.argv[1]), float(sys.argv[2])
g = json.loads(go_path.read_text())
path = Path(g['budget_document'])
b = json.loads(path.read_text())
b['campaign']['spent_usd'] = spent
path.write_text(json.dumps(b, indent=2, sort_keys=True))
print('spent_usd', b['campaign']['spent_usd'], 'stop', b['campaign']['watch_stop_usd'],
      'cap', b['campaign']['cap_usd'], 'in', path)
PY
  check_go "$go"
}

case "$cmd" in
  check) check_go "$2" ;;
  spend) set_spend "$2" "$3" ;;
  launch) launch_window "$2" "$3" "$4" ;;
  stop) stop_window "$2" ;;
  extend) extend_window "$2" ;;
  *) echo "usage: $0 check <go.json> | spend <go.json> <measured_usd> | launch <unit> <go.json> <out-dir> | stop <unit> | extend <minutes>" >&2; exit 2 ;;
esac
