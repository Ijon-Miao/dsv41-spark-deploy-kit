#!/usr/bin/env python3
"""Install per-start SHA-256 API-key auth for the dsv41-flash TensorFold service.

Run this ON THE HEAD, after the recipe is at /root/dsv41-flash and the service starts
once. It writes:

  /root/dsv41-flash/scripts/gen-api-key.sh
  /root/dsv41-flash/start.sh          (5 changes; backup: start.sh.bak-api-key)
  /etc/systemd/system/dsv41-flash.service.d/20-api-key.conf

It does not restart the model. Review the files, then `systemctl restart dsv41-flash`.

Idempotent: re-running it rewrites the generator/drop-in and skips an already patched
start.sh.
"""
import os
import pathlib
import shutil
import subprocess

BASE = pathlib.Path("/root/dsv41-flash").resolve()
SCRIPTS = (BASE / "scripts").resolve()
UNITD = pathlib.Path("/etc/systemd/system/dsv41-flash.service.d").resolve()

START = (BASE / "start.sh").resolve()
GEN = (SCRIPTS / "gen-api-key.sh").resolve()
BAK = (BASE / "start.sh.bak-api-key").resolve()
DROPIN = (UNITD / "20-api-key.conf").resolve()

for p, parent in ((START, BASE), (BAK, BASE), (GEN, SCRIPTS), (DROPIN, UNITD)):
    assert p.parent == parent, "%s is not directly in %s" % (p, parent)
    assert ".." not in p.parts, "path traversal in %s" % p
assert START.is_file(), "start.sh missing"
assert SCRIPTS.is_dir(), "scripts dir missing"
assert UNITD.is_dir(), "drop-in dir missing"

GEN_SH = r"""#!/usr/bin/env bash
# This start's API key: 32 bytes from /dev/urandom, SHA-256, 64 lowercase hex. Written to
# tmpfs (/run), mode 0600, so it disappears at power-off. The unit runs it as ExecStartPre;
# start.sh passes the file to rank 0 with --api-key-file.
set -euo pipefail
umask 077
install -d -m 0700 /run/dsv41-flash
tmp=$(mktemp /run/dsv41-flash/.api-key.XXXXXX)
trap 'rm -f "$tmp"' EXIT
head -c 32 /dev/urandom | sha256sum | cut -d' ' -f1 > "$tmp"
chmod 0600 "$tmp"
mv -f "$tmp" /run/dsv41-flash/api-key
trap - EXIT
printf 'dsv41-flash API KEY: %s\n' "$(cat /run/dsv41-flash/api-key)"
"""

DROPIN_CONF = r"""[Service]
# Fresh random SHA-256 API key on every start (boot and manual restart).
ExecStartPre=/root/dsv41-flash/scripts/gen-api-key.sh
# Keep the key at the end of the journal, so `systemctl status` shows this start's key.
ExecStartPost=/bin/sh -c 'echo; echo "dsv41-flash API KEY: $(cat /run/dsv41-flash/api-key)"'
"""

START_BLOCK = r'''
# dsv41 API key: scripts/gen-api-key.sh (systemd ExecStartPre) writes this start's random
# SHA-256 key to tmpfs. The engine enforces it via --api-key-file; this script mounts the
# file into rank 0 and sends the key in its readiness/smoke checks. A manual ./start.sh
# reuses the current key, or makes one when the file is absent.
API_KEY_FILE=/run/dsv41-flash/api-key
if [[ ! -r "$API_KEY_FILE" ]]; then /root/dsv41-flash/scripts/gen-api-key.sh >/dev/null; fi
SERVICE_KEY=$(cat "$API_KEY_FILE")
api_curl() { curl -H "Authorization: Bearer $SERVICE_KEY" "$@"; }
'''


def patch_once(s, old, new, label):
    n = s.count(old)
    assert n == 1, "%s: anchor found %d times" % (label, n)
    return s.replace(old, new, 1)


# 1. generator ---------------------------------------------------------------
GEN.write_text(GEN_SH, encoding="utf-8")
os.chmod(GEN, 0o755)
print("wrote", GEN)

# 2. start.sh ----------------------------------------------------------------
s = START.read_text(encoding="utf-8")
if "dsv41 API key" in s:
    print("start.sh: already patched")
else:
    anchor = 'URL="http://$API_HOST:$PORT"\n'
    s = patch_once(s, anchor, anchor + START_BLOCK, "URL anchor")
    s = patch_once(
        s,
        'SERVE+=("$@")',
        'SERVE+=(--api-key-file "$API_KEY_FILE" --metrics-open)\nSERVE+=("$@")',
        "SERVE extra args",
    )
    s = patch_once(
        s,
        'here=(docker run -d --name "$CONTAINER_NAME" $RUN_ARGS -v "$HF_CACHE:/hf:ro")\n',
        'here=(docker run -d --name "$CONTAINER_NAME" $RUN_ARGS -v "$HF_CACHE:/hf:ro")\n'
        'here+=(-v /run/dsv41-flash:/run/dsv41-flash:ro)\n',
        "rank 0 docker run",
    )
    s = patch_once(
        s,
        'until curl -sf --max-time 5 "$URL/v1/models" >/dev/null 2>&1; do',
        'until api_curl -sf --max-time 5 "$URL/v1/models" >/dev/null 2>&1; do',
        "readiness curl",
    )
    s = patch_once(
        s,
        'if smoke=$(curl -s --max-time 300',
        'if smoke=$(api_curl -s --max-time 300',
        "smoke curl",
    )
    shutil.copy2(START, BAK)
    START.write_text(s, encoding="utf-8")
    os.chmod(START, 0o755)
    print("start.sh: patched, backup", BAK)

# 3. drop-in -----------------------------------------------------------------
DROPIN.write_text(DROPIN_CONF, encoding="utf-8")
os.chmod(DROPIN, 0o644)
print("wrote", DROPIN)

# 4. checks ------------------------------------------------------------------
for args in (["bash", "-n", str(START)], ["bash", "-n", str(GEN)]):
    r = subprocess.run(args, capture_output=True, text=True)
    print(" ".join(str(x) for x in args), "->", "ok" if r.returncode == 0 else r.stderr.strip())
    assert r.returncode == 0

r = subprocess.run(["systemctl", "daemon-reload"], capture_output=True, text=True)
print("daemon-reload ->", r.returncode)

print("\n--- patched lines ---")
for i, line in enumerate(START.read_text(encoding="utf-8").splitlines(), 1):
    if any(k in line for k in ("API_KEY_FILE", "SERVICE_KEY", "api_curl",
                               "api-key-file", "metrics-open", "dsv41-flash:/run")):
        print("%4d: %s" % (i, line))

print("\n--- drop-in ---")
print(DROPIN.read_text(encoding="utf-8"))
