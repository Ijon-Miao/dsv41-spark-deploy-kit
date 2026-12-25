#!/bin/sh
# Send one ~6k-token chat request to the route-a stack and confirm prompt snapshots land on local NVMe.
set -eu
BASE="/root/route-a-1214"
BEARER="$(cat /run/dsv41-flash/api-key)"
REQ="$BASE/logs/route-a-test-request.json"

python3 - "$REQ" <<'PY'
import json
import sys
sentence = "The quick brown fox jumps over the lazy dog while the route-a prompt cache verifies local NVMe persistence. "
text = " ".join(f"{i}: {sentence}" for i in range(260))
body = {
    "model": "DeepSeek-V4.1-Flash-1214-Uncensored",
    "max_tokens": 8,
    "temperature": 0,
    "chat_template_kwargs": {"enable_thinking": False},
    "messages": [{"role": "user", "content": "Read this text and then reply with only OK.\n\n" + text}],
}
with open(sys.argv[1], "w", encoding="utf-8") as f:
    json.dump(body, f)
print("request_bytes", len(json.dumps(body)))
PY

RESP_FILE="$BASE/logs/route-a-test-response.json"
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
m = r["choices"][0]["message"]
print("prompt_tokens=%s cached_tokens=%s completion_tokens=%s content=%r" % (p, c, u.get("completion_tokens"), (m.get("content") or "")[:40]))
if not isinstance(p, int) or p < 4096:
    raise SystemExit("prompt too short for two 2048-token chunk boundaries: %r" % p)
PY

n=0
for i in $(seq 1 45); do
  n=$(find "$BASE/kvcache" -type f -name '*.tfsnap' 2>/dev/null | wc -l)
  echo "poll=$i files=$n"
  [ "$n" -gt 0 ] && break
  sleep 2
done
find "$BASE/kvcache" -maxdepth 3 -type f -printf '%p %s\n' 2>/dev/null || true
[ "$n" -gt 0 ] || { echo "NO_SNAPSHOT_FILES"; exit 1; }
echo "SAVE_TEST_OK files=$n"
