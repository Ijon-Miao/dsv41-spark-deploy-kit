#!/bin/sh
# Install the uploaded route-a deployment files into /root/route-a-1214.
set -eu
UP="/tmp/route-a-upload"
BASE="/root/route-a-1214"

cp "$UP/start.sh" "$BASE/start.sh"
cp "$UP/local.sh" "$BASE/scripts/local.sh"
cp "$UP/dsv41-route-a.service" "$BASE/systemd/dsv41-route-a.service"
patch -d "$BASE" -p1 -i "$UP/nodes.sh.patch"
chmod +x "$BASE/start.sh" "$BASE/stop.sh" "$BASE/start-switchless.sh"
bash -n "$BASE/start.sh" "$BASE/stop.sh" "$BASE/start-switchless.sh" \
  "$BASE/scripts/config.sh" "$BASE/scripts/nodes.sh" "$BASE/scripts/local.sh"
echo "INSTALL_OK"
