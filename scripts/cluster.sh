#!/usr/bin/env bash
# Starts a local 3-node cluster with the dashboard and failure injection enabled.
#   ./scripts/cluster.sh        then open http://localhost:9001
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f target/raftkv.jar ] || ./scripts/build.sh
PEERS="n1=http://localhost:9001,n2=http://localhost:9002,n3=http://localhost:9003"
mkdir -p data
for i in 1 2 3; do
  java -jar target/raftkv.jar node --id n$i --port 900$i --peers "$PEERS" --data ./data --enable-admin true > data/n$i.log 2>&1 &
  echo "started n$i (pid $!) -> http://localhost:900$i   log: data/n$i.log"
done
echo "Dashboard: http://localhost:9001   Stop the cluster with: kill \$(jobs -p)"
wait
