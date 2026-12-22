#!/bin/bash
# Operator helper for fair GCP windows: preflight check, launch, stop and extend.
# Two independent fair windows may run side by side when their GOs, unit names,
# outputs and budget documents differ; the lease registry reserves both ceilings.
# Usage: op-window.sh check  <go.json>
#        op-window.sh launch <unit-name> <go.json> <out-dir>
#        op-window.sh stop   <unit-name>
#        op-window.sh spend  <go.json> <measured_usd>
#        op-window.sh extend <minutes> [unit-name]
set -euo pipefail
cmd=${1:?}

LEASE_URI=gs://mysten-research-bench-artifacts/lifecycle/active-runs.json
LEGACY_LEASE_URI=gs://mysten-research-bench-artifacts/lifecycle/active-run.json
LEASE_SA=bench-guest@mysten-research.iam.gserviceaccount.com

normalize_unit() {
  case "$1" in
    fair-*) printf '%s\n' "$1" ;;
    *) printf '%s\n' "fair-$1" ;;
  esac
}

check_active_go_conflicts() {
  local go=$1 rc=0 unit active_go active_out active_budget out budget
  out=$(realpath -m "$(jq -r '.arguments.output // empty' "$go")")
  budget=$(jq -r '.budget_document // empty' "$go")
  [ -n "$budget" ] && budget=$(realpath -m "$budget")
  while IFS= read -r unit; do
    [ -n "$unit" ] || continue
    if ! active_go=$(go_for_unit "$unit" 2>/dev/null); then
      echo "FAIL cannot resolve GO for active unit $unit"; rc=1; continue
    fi
    if [ "$(realpath -m "$active_go")" = "$go" ]; then
      echo "FAIL GO already active in $unit"; rc=1
    fi
    active_out=$(jq -r '.arguments.output // empty' "$active_go" 2>/dev/null || true)
    if [ -n "$out" ] && [ -n "$active_out" ] && [ "$(realpath -m "$active_out")" = "$out" ]; then
      echo "FAIL output $out already belongs to active $unit"; rc=1
    fi
    active_budget=$(jq -r '.budget_document // empty' "$active_go" 2>/dev/null || true)
    if [ -n "$budget" ] && [ -n "$active_budget" ] && [ "$(realpath -m "$active_budget")" = "$budget" ]; then
      echo "FAIL budget document $budget already belongs to active $unit"; rc=1
    fi
  done < <(systemctl --user list-units 'fair-*' --state=active --no-legend 2>/dev/null | awk '{print $1}')
  return $rc
}

check_go() {
  local go
  go=$(realpath "$1")
  local rc=0
  repo=$(jq -r '.repo' "$go")
  rev=$(jq -r '.arguments.revision' "$go")
  pkg=$(jq -r '.arguments.package_dir' "$go")
  out=$(jq -r '.arguments.output // empty' "$go")
  budget=$(jq -r '.budget_document // empty' "$go")
  echo "GO   $go"
  echo "repo $repo"
  echo "rev  $rev"
  echo "pkg  $pkg"
  echo "out  $out"
  echo "budget $budget"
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
  # 3 lease registry and live sibling reservations
  local lease="" legacy="" active_count=0 active_cents=0 max_runs=3
  if ! lease=$(gcloud storage cat --impersonate-service-account=$LEASE_SA "$LEASE_URI" 2>/dev/null); then
    echo "FAIL cannot read lease registry"; rc=1
  elif ! printf '%s' "$lease" | jq -e '.version == 2 and (.runs|type=="object")' >/dev/null 2>&1; then
    echo "FAIL invalid lease registry"; rc=1
  else
    if legacy=$(gcloud storage cat --impersonate-service-account=$LEASE_SA "$LEGACY_LEASE_URI" 2>/dev/null) && [ -n "$legacy" ]; then
      echo "FAIL legacy active-run.json present; resolve legacy lease before side-by-side check"; rc=1
    fi
    active_count=$(printf '%s' "$lease" | jq -r '.runs|length')
    if printf '%s' "$lease" | jq -e '.runs | to_entries | all(.value | (.reservation.cents | type=="number") and (.reservation.cents > 0) and (.reservation.cents == (.reservation.cents|floor)))' >/dev/null 2>&1; then
      active_cents=$(printf '%s' "$lease" | jq -r '[.runs[].reservation.cents] | add // 0')
    else
      echo "FAIL active lease lacks a valid reservation ceiling"; rc=1
    fi
    max_runs=$(jq -r '.arguments.config.max_concurrent_runs // 3' "$go")
    if ! [[ "$max_runs" =~ ^[0-9]+$ ]] || [ "$max_runs" -le 0 ]; then
      echo "FAIL invalid max_concurrent_runs $max_runs"; rc=1
    elif [ "$active_count" -ge "$max_runs" ]; then
      echo "FAIL active lease capacity full ($active_count/$max_runs)"; rc=1
    fi
    echo "note active_leases $active_count active_reserved_cents $active_cents max_concurrent_runs $max_runs"
  fi
  # 4 offline admission and package identity (includes live sibling ceilings)
  ( cd "$repo" && PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=experiments/gcp-rdma:experiments/kv-comparison python3 - "$go" "$active_cents" <<'PY'
import json, sys
from pathlib import Path
sys.path.insert(0,'experiments/gcp-rdma'); sys.path.insert(0,'experiments/kv-comparison')
import manual_campaign, fair_campaign
go = json.load(open(sys.argv[1])); a = go['arguments']; pkg = Path(a['package_dir'])
active_cents = int(sys.argv[2])
assert json.loads((pkg/'spec.json').read_text()) == a['spec'], 'package spec differs from GO spec'
raw = json.loads(Path(go['budget_document']).read_text())
campaign = fair_campaign.admit_window_budget(a['spec'], a['skip_case_ids'], raw, go['watch_stop_usd'])
fair_campaign.admit_spec(a['spec'])
receipt = json.loads((pkg/'package-receipt.json').read_text())
q = go['qualified_package']
for k in ('sha256','manifest_sha256','binary_sha256','source_sha256'):
    assert q[k] == receipt[k], f'qualified_package {k} differs from receipt'
serial = 1
ceiling = manual_campaign.reservation_quote(a['spec'], a['spec']['machine_type'])[2]
decision = manual_campaign.admit_campaign_cap(
    ceiling, watch_stop_usd=go['watch_stop_usd'], value={"campaign": campaign})
spent = manual_campaign.gcp_budget._cents(campaign['spent_usd'])
limit = decision['limit_cents']
combined = spent + active_cents + ceiling
if combined > limit:
    print(f"admission: campaign cap: ${spent / 100:.2f} spent + ${active_cents / 100:.2f} active reserved + ${ceiling / 100:.2f} fleet ceiling = ${combined / 100:.2f} exceeds ${limit / 100:.2f}")
    sys.exit(3)
machine = a['spec']['machine_type']
manual_campaign._admit_package(a['package_dir'], a['revision'], a['spec'])
print('ok admission: cases %d, runnable %d, skipped %d, ceiling_cents %d, spent %.2f, active_reserved_cents %d, combined_cents %d, limit_cents %d'
      % (a['spec']['max_cases'], a['spec']['max_cases'] - len(a['skip_case_ids']),
         len(a['skip_case_ids']), ceiling, campaign['spent_usd'], active_cents, combined, limit))
print('admitted_ceiling_usd %.2f' % (ceiling/100))
PY
  ) || rc=1
  # 5 unit/GO/output/budget collision with other live windows
  check_active_go_conflicts "$go" || rc=1
  # 6 quiescence: allow only resources owned by active leases; reject orphans
  local instances disks policies allowed_ids=() rid state_key state_json id
  if [ "$rc" -eq 0 ] || [ "$active_count" -gt 0 ]; then
    if printf '%s' "${lease:-}" | jq -e '.version == 2 and (.runs|type=="object")' >/dev/null 2>&1; then
      while IFS= read -r rid; do
        [ -n "$rid" ] || continue
        state_key=$(printf '%s' "$lease" | jq -r --arg rid "$rid" '.runs[$rid].state_key // empty')
        if [ -z "$state_key" ]; then echo "FAIL active lease $rid lacks state_key"; rc=1; continue; fi
        if ! state_json=$(gcloud storage cat --impersonate-service-account=$LEASE_SA "gs://mysten-research-bench-artifacts/$state_key" 2>/dev/null); then
          echo "FAIL cannot read active lease state $state_key"; rc=1; continue
        fi
        while IFS= read -r id; do [ -n "$id" ] && allowed_ids+=("$id"); done < <(printf '%s' "$state_json" | jq -r --arg rid "$rid" '(([.children[]? | select(type=="object") | .run_id] + [$rid])[]) | select(type=="string" and test("^bench-[0-9a-f]{16}$"))' | sort -u)
      done < <(printf '%s' "$lease" | jq -r '.runs|keys[]')
    fi
  fi
  if ! instances=$(gcloud compute instances list --project=mysten-research --format='value(name)' 2>/dev/null); then
    echo "FAIL cannot list instances"; rc=1; instances=""
  fi
  if ! disks=$(gcloud compute disks list --project=mysten-research --format='value(name)' 2>/dev/null); then
    echo "FAIL cannot list disks"; rc=1; disks=""
  fi
  if ! policies=$(gcloud compute resource-policies list --project=mysten-research --format='value(name)' 2>/dev/null); then
    echo "FAIL cannot list resource policies"; rc=1; policies=""
  fi
  local allowed_re="" unowned=""
  if [ "${#allowed_ids[@]}" -gt 0 ]; then
    allowed_re="^($(IFS='|'; printf '%s' "${allowed_ids[*]}"))-"
  fi
  for pair in "instance:$instances" "disk:$disks" "policy:$policies"; do
    kind=${pair%%:*}; list=${pair#*:}
    if [ -n "$allowed_re" ]; then
      unowned=$(printf '%s\n' "$list" | grep '^bench-' | grep -Ev "$allowed_re" || true)
    else
      unowned=$(printf '%s\n' "$list" | grep '^bench-' || true)
    fi
    if [ -n "$unowned" ]; then
      echo "FAIL unowned bench-* $kind present: $(printf '%s' "$unowned" | tr '\n' ' ')"
      rc=1
    elif [ -n "$allowed_re" ] && printf '%s\n' "$list" | grep -q '^bench-'; then
      echo "ok active bench-* $kind belong to active leases"
    fi
  done
  [ "$(jq -r '.execution_status' "$go")" = "AUTHORIZED" ] && echo "note GO is AUTHORIZED (intended just before launch)" || echo "note GO execution_status $(jq -r '.execution_status' "$go")"
  if [ $rc -eq 0 ]; then echo "CHECK PASS"; else echo "CHECK FAIL"; fi
  return $rc
}

launch_window() {
  local unit=$1 go=$2 out=$3
  go=$(realpath "$go")
  if systemctl --user is-active --quiet "fair-$unit"; then
    echo "FAIL unit fair-$unit is already active" >&2
    return 1
  fi
  check_active_go_conflicts "$go" || return 1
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
  unit=$(normalize_unit "$requested")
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
  local minutes=${1:-} unit=${2:-} go repo
  case "$minutes" in
    ''|*[!0-9]*)
      echo "usage: $0 extend <positive minutes> [unit-name]" >&2
      return 2
      ;;
  esac
  if [ "$minutes" -le 0 ]; then
    echo "usage: $0 extend <positive minutes> [unit-name]" >&2
    return 2
  fi
  if [ -n "$unit" ]; then
    unit=$(normalize_unit "$unit")
    if ! systemctl --user is-active --quiet "$unit"; then
      echo "FAIL unit $unit is not active" >&2
      return 1
    fi
    go=$(go_for_unit "$unit") || {
      echo "FAIL cannot resolve --go from active unit $unit" >&2
      return 1
    }
  else
    go=$(active_go)
  fi
  repo=$(jq -r '.repo' "$go")
  ( cd "$repo" && PYTHONDONTWRITEBYTECODE=1 \
      PYTHONPATH=experiments/gcp-rdma:experiments/kv-comparison \
      python3 experiments/gcp-rdma/window_extend.py extend --go "$go" \
      --minutes "$minutes" )
}

set_spend() {
  local go spent unit active_go
  go=$(realpath "$1"); spent=$2
  while IFS= read -r unit; do
    [ -n "$unit" ] || continue
    active_go=$(go_for_unit "$unit" 2>/dev/null) || continue
    if [ "$(realpath -m "$active_go")" = "$go" ]; then
      echo "FAIL GO $go is active in $unit; refusing to change spend while running" >&2
      return 1
    fi
  done < <(systemctl --user list-units 'fair-*' --state=active --no-legend 2>/dev/null | awk '{print $1}')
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
  extend) extend_window "${2:-}" "${3:-}" ;;
  *) echo "usage: $0 check <go.json> | spend <go.json> <measured_usd> | launch <unit> <go.json> <out-dir> | stop <unit> | extend <minutes> [unit]" >&2; exit 2 ;;
esac
