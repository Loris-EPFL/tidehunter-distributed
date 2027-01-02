#!/usr/bin/env bash
# usage: kill-test.sh 1|2|3|4|5   (one per day, only once the node has caught up)
#   1  SIGTERM the node and start it again (control)
#   2  SIGSTOP one storage process for 30 s
#   3  kill -9 one storage process and start it again
#   4  kill -9 the node under load and start it again
#   5  take one data link down for 3 minutes
# Passes if the node runs and executes beyond the checkpoint it had within 10
# minutes. Evidence is kept before every restart.
source "$(dirname "$0")/common.sh"

case ${1:-} in 1|2|3|4|5) ;; *) sed -n '2,10p' "$0"; exit 2 ;; esac
running "$NODE_BOX" || die "the node does not run"

read -r victim address < <(servers)

executed() {
  curl -sS -m 10 http://127.0.0.1:9184/metrics 2>/dev/null |
    awk '$1 == "last_executed_checkpoint" {print int($2)}'
}

restart_node() {
  save_node_log
  start_node
}

before=$(executed)
[ -n "$before" ] || die "the node answers no metrics"
event "kill test $1 starts at checkpoint $before"
: >"$OUT/fault"
trap 'rm -f "$OUT/fault"; date -Is >"$OUT/fault-end"' EXIT

case $1 in
  1)
    docker stop -t 600 "$NODE_BOX" >/dev/null
    restart_node ;;
  2)
    on "$victim" "docker kill --signal STOP $STORE_BOX >/dev/null && sleep 30; docker kill --signal CONT $STORE_BOX >/dev/null" ;;
  3)
    on "$victim" "docker kill --signal KILL $STORE_BOX >/dev/null"
    sleep 30
    collect_evidence
    on "$victim" "docker start $STORE_BOX >/dev/null"
    sleep 10
    running "$NODE_BOX" && docker stop -t 120 "$NODE_BOX" >/dev/null
    restart_node ;;
  4)
    docker kill --signal KILL "$NODE_BOX" >/dev/null
    collect_evidence
    restart_node ;;
  5)
    interface=$(on "$victim" "ip -o -4 addr show | awk -v a=$address/ 'index(\$4, a) == 1 {print \$2}'")
    [ -n "$interface" ] || die "$victim has no interface with $address"
    on "$victim" "docker run --rm $STORAGE_IMAGE ip -V" >/dev/null || die "$STORAGE_IMAGE has no ip command"
    # shellcheck disable=SC2016  # expanded on the Spark
    route=$(on "$victim" 'echo "$SSH_CONNECTION"' | awk '{print $3}')
    [ "$route" != "$address" ] || die "ssh to $victim runs over the link to cut"
    # The trap brings the link up even when this host or ssh goes away.
    on "$victim" "docker run -d --rm --privileged --network host $STORAGE_IMAGE sh -c \
      'trap \"ip link set $interface up\" EXIT; ip link set $interface down; sleep 180'" >/dev/null
    event "link $interface of $victim down for 180 s"
    sleep 200 ;;
esac

passed=
for _ in $(seq 60); do
  now=$(executed)
  if running "$NODE_BOX" && [ -n "$now" ] && [ "$now" -gt $((before + 100)) ]; then
    passed=1
    break
  fi
  sleep 10
done
if [ -n "$passed" ]; then
  event "kill test $1 PASSED: executing at checkpoint $now"
else
  collect_evidence
  event "kill test $1 FAILED: node $(running "$NODE_BOX" && echo runs || echo stopped), checkpoint ${now:-none} after $before"
  docker logs --tail 40 "$NODE_BOX" 2>&1 | grep -iE 'panicked|lost writes|refused|error' >>"$OUT/events.log" || true
  exit 1
fi
