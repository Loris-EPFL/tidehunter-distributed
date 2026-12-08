#!/bin/bash
# 10x the reduced-batch corrupt-member test on fi14 and fi13 (interleaved).
T=distributed::remote_db::reduced_key_batch_tests::a_corrupt_member_frame_fails_the_whole_reduced_batch
for i in $(seq 1 10); do
  for tree in fi14 fi13; do
    ( cd ~/th/src/$tree && CARGO_TARGET_DIR=~/th/target/$tree cargo +1.90 test --locked -q -p tidehunter --features experimental-distributed,test-utils,test_methods --lib -- --exact $T >/tmp/rep-$tree-$i.log 2>&1; echo "$tree $i rc=$?" )
  done
done
echo REP-DONE
