#!/bin/sh
# Verify the route-a deployment on rank 0 and the three workers (read-only checks).
set -eu
BASE="/root/route-a-1214"
BEARER="$(cat /run/dsv41-flash/api-key)"
echo "SERVICE=$(systemctl is-active dsv41-route-a.service 2>&1 || true) OLD=$(systemctl is-active dsv41-flash-uncensored.service 2>&1 || true)"
echo "=== rank0 container ==="
docker ps --filter "name=dsv41-route-a-tf" --format "{{.Names}} {{.Image}} {{.Status}}"
echo "=== metrics ==="
curl -s -m 5 http://127.0.0.1:8888/metrics | awk '/^tensorfold:(requests_running|requests_waiting|generation_tokens_running|prompt_tokens_total|prompt_tokens_cached_total) /{print}'
echo "=== models ==="
curl -s -m 10 -H "Authorization: Bearer $BEARER" http://127.0.0.1:8888/v1/models | head -c 600; echo
echo "=== rank0 disk log ==="
docker logs dsv41-route-a-tf 2>&1 | grep -E "dsv41 prompt disk|prompt cache|serving |ready|listening" | tail -25 || true
echo "=== rank0 kvcache ==="
find "$BASE/kvcache" -maxdepth 3 -type f -printf "%p %s\n" 2>/dev/null | head -20 || true
for worker in 192.0.2.2 203.0.113.1 198.18.0.1; do
  echo "=== $worker ==="
  ssh -o BatchMode=yes -o ConnectTimeout=10 "root@$worker" \
    "docker ps --filter 'name=dsv41-route-a-tf' --format '{{.Names}} {{.Image}} {{.Status}}'; docker logs dsv41-route-a-tf 2>&1 | grep -E 'dsv41 prompt disk' | tail -8; find $BASE/kvcache -maxdepth 3 -type f -printf '%p %s\n' 2>/dev/null | head -10"
done
