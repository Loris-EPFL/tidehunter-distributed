#!/bin/bash
# Desktop restart checks (RestartGap) on the rehearsal fleet: loop NVMe/TCP,
# three owner processes. usage: restart_gap.sh <package 8 hex> files <keys,...>
#        restart_gap.sh <package 8 hex> kills
# Harness: ~/th/src/RestartGap/experiments over the package's source.
# Results: ~/th/evidence/restartgap-<mode>-<time>/.
set -uo pipefail
R=${1:?package}; MODE=${2:?files or kills}; SIZES=${3:-}
F=$HOME/th/fc; P=$F/package-store-$R; H=$HOME/th/src/RestartGap
W=/var/lib/th-reh/ext4; TAG=rsgap
E=$HOME/th/evidence/restartgap-$MODE-$(date +%d%H%M); mkdir -p $E/in
avail=$(awk '/^MemAvailable/ {print int($2/1024/1024)}' /proc/meminfo)
[ $avail -ge 32 ] || { echo "only $avail GiB available, need 32"; exit 1; }
T=$H/pkg; rm -rf $T; mkdir -p $H; cp -a $P/package/source $T; cp -a $H/experiments/. $T/experiments/
rev=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["revision"])' $P/package/manifest.json)
sha=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["source_sha256"])' $P/package/manifest.json)
(cd $T/experiments/kv-comparison && PYTHONDONTWRITEBYTECODE=1 python3 restart_gap_gen.py $MODE $E/in $SIZES) || exit 1
python3 $T/experiments/kv-comparison/restart_gap_watch.py $E/controllers.jsonl & watcher=$!
if [ $MODE = stall ]; then
  # As root on the host, as lab-storage.sh does: read the processes' stacks.
  docker run -d --rm --name rsgap-stall --privileged --pid=host --oom-score-adj 1000 tidehunter-rehearsal:latest \
    nsenter -t 1 -m -u -i -n -p -- python3 $T/experiments/kv-comparison/restart_gap_stall.py $W/reh-$TAG $E/stall ${RSGAP_BASELINE:-} >/dev/null
fi
since=$(date '+%Y-%m-%d %H:%M:%S')
echo "started $since package $R mode $MODE $SIZES"
cd $T
for try in $(seq 60); do
  env TH_LOCAL_UNREVIEWED_CELLS=1 TH_REHEARSAL_SPREAD_HOSTS=3 TH_REHEARSAL_OWNER_MEMORY=4g timeout 9000 \
    python3 -B experiments/gcp-rdma/rehearse_kv.py --root-setup-ok --clean-previous \
    --binary $P/package/runtime/bin/kv-research --libs $P/package/runtime/lib \
    --source-revision $rev --source-sha256 $sha --spec $E/in/spec.json \
    --jobs $E/in/one-kills.json --work $W --tag $TAG --keep > $E/run.log 2>&1
  grep -qE "another KV rehearsal holds|rehearsal addresses already exist|invalid NVMe device name" $E/run.log || break
  sleep 20
done
kill $watcher
docker rm -f rsgap-stall >/dev/null 2>&1
grep -q '"complete": true' $E/run.log && echo "PASS $(date +%T)" || { echo "FAILED $(date +%T)"; grep "rehearsal failed" $E/run.log | cut -c1-900; }
cp $W/reh-$TAG/fixture/case-checkpoints/*.tar.gz $E/
journalctl -k --since "$since" --no-pager -o short-precise > $E/kernel.log
grep -cE 'Bad page|BUG:|Oops|general protection' $E/kernel.log
[ ! -d $W/reh-$TAG/losses ] || docker run --rm -v $W/reh-$TAG/losses:/src:ro -v $E:/dst --entrypoint sh tidehunter-rehearsal:latest \
  -c "mkdir -p /dst/losses && cp -a --sparse=always /src/. /dst/losses/ && chown -R $(id -u):$(id -g) /dst/losses"
python3 $T/experiments/kv-comparison/restart_gap_sum.py $E | tee $E/summary.txt
docker ps -a --format '{{.Names}}' | grep "^reh-$TAG-" | xargs -r docker rm -f >/dev/null
docker run --rm -v $W:/w --entrypoint rm tidehunter-rehearsal:latest -rf /w/reh-$TAG
echo "results in $E"
