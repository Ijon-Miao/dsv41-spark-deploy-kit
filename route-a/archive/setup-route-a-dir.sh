#!/bin/sh
# Prepare the isolated /root/route-a-1214 tree on all 4 Sparks without touching
# /root/dsv41-1214 or existing containers/images/weights.
set -eu
BASE="/root/route-a-1214"
SRC="/root/dsv41-1214/uncensored"

mkdir -p "$BASE/scripts" "$BASE/engine" "$BASE/kvcache" "$BASE/state" "$BASE/logs" "$BASE/systemd"
chmod 0755 "$BASE" "$BASE/scripts" "$BASE/engine" "$BASE/kvcache" "$BASE/state" "$BASE/logs" "$BASE/systemd"

# Copy unchanged support scripts from the existing deployment into the new tree.
cp -a "$SRC/stop.sh" "$BASE/stop.sh"
cp -a "$SRC/start-switchless.sh" "$BASE/start-switchless.sh"
cp -a "$SRC/scripts/config.sh" "$BASE/scripts/config.sh"
cp -a "$SRC/scripts/nodes.sh" "$BASE/scripts/nodes.sh"
cp -a "$SRC/scripts/banner.sh" "$BASE/scripts/banner.sh"

for worker in 192.0.2.2 203.0.113.1 198.18.0.1; do
  ssh -o BatchMode=yes -o ConnectTimeout=10 "root@$worker" \
    "mkdir -p $BASE/engine $BASE/kvcache $BASE/state $BASE/logs && chmod 0755 $BASE $BASE/engine $BASE/kvcache $BASE/state $BASE/logs"
done

echo "SETUP_OK $BASE"
