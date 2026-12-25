#!/bin/sh
# After restarting the route-a stack, replay the exact request and inspect disk restore logs.
set -eu
BASE="/root/route-a-1214"
BEARER="$(cat /run/dsv41-flash/api-key)"
REQ="$BASE/logs/route-a-test-request.json"
RESP_FILE="$BASE/logs/route-a-replay-response.json"

HTTP="$(curl -s -m 300 -o "$RESP_FILE" -w '%{http_code}' \
  -H "Authorization: Bearer $BEARER" -H 'Content-Type: application/json' \
  --data-binary @"$REQ" http://127.0.0.1:8888/v1/chat/completions)"
echo "HTTP=$HTTP"
python3 - "$RESP_FILE" <<'PY'
import json
import sys
r = json.load(open(sys.argv[1], encoding="utf-8"))
if r.get("error"):
    raise SystemExit("error: " + str(r["error"]))
u = r.get("usage", {})
p = u.get("prompt_tokens")
c = u.get("prompt_tokens_details", {}).get("cached_tokens")
print("prompt_tokens=%s cached_tokens=%s completion_tokens=%s" % (p, c, u.get("completion_tokens")))
PY
echo "=== rank0 disk log after replay ==="
docker logs dsv41-route-a-tf 2>&1 | grep -E "dsv41 prompt disk|prompt cache" | tail -30 || true
echo "=== rank0 metrics ==="
curl -s -m 5 http://127.0.0.1:8888/metrics | grep -E "prompt_tokens_(total|cached_total)|requests_(running|waiting)|generation_tokens_running" || true
