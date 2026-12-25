#!/bin/sh
# Roll back to the original 1214-Uncensored service on all 4 Sparks.
set -eu
BASE="/root/route-a-1214"
echo "ROLLBACK_START $(date -Is)"
if [ -x "$BASE/stop.sh" ]; then
  "$BASE/stop.sh" || true
fi
systemctl stop dsv41-route-a.service 2>/dev/null || true
systemctl disable dsv41-route-a.service 2>/dev/null || true
rm -f /etc/systemd/system/dsv41-route-a.service
systemctl daemon-reload
systemctl enable dsv41-flash-uncensored.service >/dev/null 2>&1 || true
systemctl start dsv41-flash-uncensored.service
echo "ROLLBACK_OLD_STATE=$(systemctl is-active dsv41-flash-uncensored.service)"
docker ps --filter "name=dsv41-flash-unc-tf" --format "{{.Names}} {{.Image}} {{.Status}}"
curl -s -m 5 http://127.0.0.1:8888/health; echo
echo "ROLLBACK_DONE $(date -Is)"
