#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# test-recovery-readiness.sh — offline self-test for recovery-readiness.sh.
#
# Builds temporary fixtures under mktemp with PATH mocks for
# docker/systemctl/ssh/systemd-analyze (never touches live services or keys)
# and verifies:
#   * positive fixture -> PASS (exit 0), status JSON written with 14 checks
#   * flushed whitelist chains -> FAIL (exit 2); disabled whitelist checks -> WARN (exit 1)
#   * missing persistent key backup -> FAIL (exit 2), business files untouched
#   * wrong manifest hash -> FAIL (exit 2)
#   * symlinked engram shard -> FAIL (exit 2)
#   * missing manifest -> WARN (exit 1)
#   * legacy old local.sh addresses -> WARN (exit 1) naming the drift
#   * API key content is never printed or written to status JSON
# -----------------------------------------------------------------------------
set -uo pipefail

DEPLOY_DIR="$(cd -- "$(dirname -- "$(readlink -f "$0")")/.." && pwd -P)"
READINESS="$DEPLOY_DIR/scripts/recovery-readiness.sh"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/test-readiness.XXXXXX")" || exit 1
KEEP="${TEST_KEEP:-0}"
cleanup() {
  if [[ "$KEEP" == "1" ]]; then
    echo "kept test dir: $TMP"
  else
    rm -rf "$TMP"
  fi
}
trap cleanup EXIT

MOCK="$TMP/mockbin"
ROOT="$TMP/root"
OLD="$TMP/old"
WEIGHTS="$TMP/weights"
STATE="$ROOT/state"
OUT="$TMP/output.log"
CALLS="$TMP/calls.log"
SECRET="FIXTURE_KEY_ABC123"
mkdir -p "$MOCK" "$WEIGHTS"

FAILURES=0
CASE=""
pass() { printf 'PASS %s: %s\n' "$CASE" "$1"; }
fail() {
  printf 'FAIL %s: %s\n' "$CASE" "$1" >&2
  FAILURES=$((FAILURES + 1))
}
assert_eq() {
  local expected="$1" actual="$2" label="${3:-value}"
  [[ "$actual" == "$expected" ]] && pass "$label=$actual" || fail "$label expected $expected, got $actual"
}
assert_grep() {
  local pattern="$1" file="$2" label="${3:-$1}"
  grep -q -- "$pattern" "$file" 2>/dev/null && pass "found $label" || fail "missing $label (pattern: $pattern)"
}
assert_not_grep() {
  local pattern="$1" file="$2" label="${3:-$1}"
  if grep -q -- "$pattern" "$file" 2>/dev/null; then
    fail "unexpected $label (pattern: $pattern)"
  else
    pass "absent $label"
  fi
}

if ! python3 -c 'print(1)' >/dev/null 2>&1; then
  if command -v python >/dev/null 2>&1; then
    printf '#!/usr/bin/env bash\nexec python "$@"\n' >"$MOCK/python3"
    chmod +x "$MOCK/python3"
  fi
fi

cat >"$MOCK/systemctl" <<'MOCK_SYSTEMCTL'
#!/usr/bin/env bash
printf 'systemctl %s\n' "$*" >>"$MOCK_CALLS"
case "$*" in
  show*Environment*)
    if [[ "${MOCK_EMPTY_SYSTEMD_ENV:-0}" == "1" ]]; then
      echo "Environment=HOME=/root"
      exit 0
    fi
    echo "Environment=HOME=/root WAIT_TIMEOUT=3600 WORKER=root@192.0.2.2 WORKER2=root@203.0.113.1 WORKER3=root@198.18.0.1 MASTER_ADDR=192.0.2.1"
    exit 0
    ;;
  is-active*dsv41-api-whitelist.service*|is-active*dsv41-host-whitelist.service*)
    if [[ "${MOCK_WHITELIST_INACTIVE:-0}" == "1" ]]; then echo "inactive"; exit 3; fi
    echo "active"; exit 0
    ;;
  is-enabled*dsv41-api-whitelist.service*|is-enabled*dsv41-host-whitelist.service*)
    echo "enabled"; exit 0
    ;;
esac
exit 0
MOCK_SYSTEMCTL

cat >"$MOCK/systemd-analyze" <<'MOCK_VERIFY'
#!/usr/bin/env bash
printf 'systemd-analyze %s\n' "$*" >>"$MOCK_CALLS"
if [[ "${MOCK_VERIFY_RC:-0}" != "0" ]]; then
  echo "dsv41-flash-uncensored.service: simulated verify error" >&2
  exit "${MOCK_VERIFY_RC}"
fi
exit 0
MOCK_VERIFY

cat >"$MOCK/docker" <<'MOCK_DOCKER'
#!/usr/bin/env bash
printf 'docker %s\n' "$*" >>"$MOCK_CALLS"
case "$1" in
  image)
    exit "${MOCK_IMAGE_RC:-0}"
    ;;
  inspect)
    cat "$MOCK_LOCAL_ENV_FILE"
    exit 0
    ;;
esac
exit 0
MOCK_DOCKER

cat >"$MOCK/ssh" <<'MOCK_SSH'
#!/usr/bin/env bash
printf 'ssh %s\n' "$*" >>"$MOCK_CALLS"
host=""
cmd=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    -o) shift 2 ;;
    -o*) shift ;;
    *@*) host="$1"; shift; cmd="$*"; break ;;
    *) shift ;;
  esac
done
case " ${MOCK_SSH_FAIL_HOSTS:-} " in
  *" ${host#*@} "*) exit 255 ;;
esac
case "$cmd" in
  true) exit 0 ;;
  *".safetensors"*) cat "$MOCK_WORKER_ENGRAM_FILE" ;;
  *sha256sum*) cat "$MOCK_WORKER_HASH_FILE" ;;
  *"docker inspect"*) cat "$MOCK_WORKER_ENV_FILE" ;;
  *) exit 0 ;;
esac
exit 0
MOCK_SSH
cat >"$MOCK/iptables" <<'MOCK_IPTABLES'
#!/usr/bin/env bash
printf 'iptables %s\n' "$*" >>"$MOCK_CALLS"
if [[ "${MOCK_IPTABLES_FLUSHED:-0}" == "1" ]]; then
  case "$*" in
    -C\ INPUT\ *) exit 1 ;;
    -S\ DSV41_API|-S\ DSV41_HOST) exit 0 ;;
  esac
fi
case "$*" in
  -C\ INPUT\ *) exit "${MOCK_IPTABLES_JUMP_RC:-0}" ;;
  -S\ DSV41_API)
    printf '%s\n' '-N DSV41_API' '-A DSV41_API -i lo -j ACCEPT' \
      '-A DSV41_API -s 10.0.0.0/8 -j ACCEPT' '-A DSV41_API -s 192.168.0.0/16 -j ACCEPT' \
      '-A DSV41_API -j DROP'
    exit 0 ;;
  -S\ DSV41_HOST)
    printf '%s\n' '-N DSV41_HOST' \
      '-A DSV41_HOST -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT' \
      '-A DSV41_HOST -i lo -j ACCEPT' '-A DSV41_HOST -s 10.0.0.0/8 -j ACCEPT' \
      '-A DSV41_HOST -s 192.168.0.0/16 -j ACCEPT' '-A DSV41_HOST -j DROP'
    exit 0 ;;
esac
exit 0
MOCK_IPTABLES
chmod +x "$MOCK/systemctl" "$MOCK/systemd-analyze" "$MOCK/docker" "$MOCK/ssh" "$MOCK/iptables"
# Use the python3 shim (when needed) for this test script's own JSON assertions too.
export PATH="$MOCK:$PATH"

# Write a sha256sum-style manifest for the fixture root.
write_manifest() {
  local manifest="$1"
  local rollback_hash unit_hash scripts_hash dropin_hash
  rollback_hash="$(sha256sum "$ROOT/rollback.sh" | awk '{print $1}')"
  unit_hash="$(sha256sum "$ROOT/systemd/dsv41-route-a.service" | awk '{print $1}')"
  scripts_hash="$(sha256sum "$ROOT/scripts/local.sh" | awk '{print $1}')"
  dropin_hash="$(sha256sum "$ROOT/systemd/dsv41-flash-uncensored.rollback-env.conf" | awk '{print $1}')"
  {
    printf '%s  /root/route-a-1214/rollback.sh\n' "$rollback_hash"
    printf '%s  /root/route-a-1214/systemd/dsv41-route-a.service\n' "$unit_hash"
    printf '%s  /root/upgrade-1214/route-a/release/route-a/scripts/local.sh\n' "$scripts_hash"
    printf '%s  ./systemd/dsv41-flash-uncensored.rollback-env.conf\n' "$dropin_hash"
  } >"$manifest"
}

# Build the full positive fixture from scratch.
build_fixture() {
  local ring_workers="${1:-ring}"
  rm -rf "$ROOT" "$OLD"
  mkdir -p "$ROOT/engram" "$ROOT/engine/native/bin" "$ROOT/engine/bin" "$ROOT/engine/lib" \
    "$ROOT/systemd" "$ROOT/scripts" "$ROOT/ops" "$STATE/secrets" \
    "$OLD/systemd" "$OLD/uncensored/scripts" "$WEIGHTS"

  printf 'engram-shard-47-data' >"$ROOT/engram/model-00047-of-00048.safetensors"
  printf 'engram-shard-48-data' >"$ROOT/engram/model-00048-of-00048.safetensors"
  printf 'native-binary' >"$ROOT/engine/native/bin/tensorfold-native"
  printf 'lanes-binary' >"$ROOT/engine/bin/tf-dsv41-lanes"
  printf 'grammar-library' >"$ROOT/engine/lib/libtfgrammar.so"
  printf '[Service]\nEnvironment=SOCKET_IFNAME=enp1s0f0np0\n' >"$ROOT/systemd/dsv41-flash-uncensored.rollback-env.conf"
  printf '[Unit]\nDescription=fixture route-a\n' >"$ROOT/systemd/dsv41-route-a.service"
  printf '#!/usr/bin/env bash\nexit 0\n' >"$ROOT/ops/dsv41-api-whitelist.sh"
  printf '#!/usr/bin/env bash\nexit 0\n' >"$ROOT/ops/dsv41-host-whitelist.sh"
  chmod +x "$ROOT/ops/dsv41-api-whitelist.sh" "$ROOT/ops/dsv41-host-whitelist.sh"
  printf '[Unit]\nDescription=fixture api whitelist\n' >"$ROOT/systemd/dsv41-api-whitelist.service"
  printf '[Unit]\nDescription=fixture host whitelist\n' >"$ROOT/systemd/dsv41-host-whitelist.service"
  if [[ "$ring_workers" == "ring" ]]; then
    printf 'WORKER="root@192.0.2.2"\nWORKER2="root@203.0.113.1"\nWORKER3="root@198.18.0.1"\n' >"$ROOT/scripts/local.sh"
  else
    printf 'WORKER="root@192.0.2.2"\nWORKER2="root@203.0.113.1"\nWORKER3="root@198.18.0.1"\n' >"$ROOT/scripts/local.sh"
  fi
  cat >"$ROOT/rollback.sh" <<'MOCK_ROLLBACK'
#!/usr/bin/env bash
if [[ "${1:-}" == "--dry-run" ]]; then
  echo "ROLLBACK_DRY_RUN fixture"
  echo "PASS: rollback dry-run plan printed; nothing was stopped, started, or modified"
  exit 0
fi
exit 0
MOCK_ROLLBACK
  chmod +x "$ROOT/rollback.sh"

  printf '%s\n' "$SECRET" >"$STATE/secrets/api-key"
  chmod 700 "$STATE/secrets"
  chmod 600 "$STATE/secrets/api-key"
  printf '%s\n' "$SECRET" >"$TMP/live-api-key"
  chmod 600 "$TMP/live-api-key"
  printf '{"schema": "route-a-rto-baseline/v1", "cold_start_seconds": 38.5, "rollback_seconds": 52.0, "samples": 3, "stop_started_at": "%s", "ready_at": "%s", "models_http_status": 200, "key_restored_from_backup": true, "failure_reason": "", "updated_at": "%s"}\n' \
    "$(date -Iseconds)" "$(date -Iseconds)" "$(date -Iseconds)" >"$STATE/rto-baseline.json"

  : >"$OLD/systemd/dsv41-flash-uncensored.service"
  printf '#!/usr/bin/env bash\nexit 0\n' >"$OLD/uncensored/start-switchless.sh"
  printf '#!/usr/bin/env bash\nexit 0\n' >"$OLD/uncensored/stop.sh"
  chmod +x "$OLD/uncensored/start-switchless.sh" "$OLD/uncensored/stop.sh"
  if [[ "$ring_workers" == "ring" ]]; then
    printf 'WORKER="root@192.0.2.2"\nWORKER2="root@203.0.113.1"\nWORKER3="root@198.18.0.1"\n' >"$OLD/uncensored/scripts/local.sh"
  else
    printf 'WORKER="203.0.113.11"\nWORKER2="203.0.113.12"\nWORKER3="203.0.113.13"\n' >"$OLD/uncensored/scripts/local.sh"
  fi

  # Worker fixtures matching rank 0 (engram listing, engine hashes, container env).
  local f name kind size
  {
    for f in "$ROOT/engram"/*.safetensors; do
      name="${f##*/}"
      if [[ -L "$f" ]]; then kind="symlink"; else kind="regular"; fi
      size="$(stat -c '%s' "$f")"
      printf '%s|%s|%s\n' "$name" "$kind" "$size"
    done | LC_ALL=C sort
  } >"$TMP/worker-engram.list"
  (
    cd "$ROOT/engine" || exit 1
    for rel in native/bin/tensorfold-native bin/tf-dsv41-lanes lib/libtfgrammar.so; do
      hash="$(sha256sum "$rel" | awk '{print $1}')"
      printf '%s %s\n' "$rel" "$hash"
    done | LC_ALL=C sort
  ) >"$TMP/worker-engine.hash"
  printf 'TF_DS_WINDOW=2097152\nTF_DS_STREAMS=16\nTF_DS_PROMPT_DISK_GIB=200\nTF_DS_PROMPT_DISK_TAG=route-a-1214unc-842f75fc-20261224\n' >"$TMP/worker-env.txt"
  cp "$TMP/worker-env.txt" "$TMP/local-env.txt"

  write_manifest "$STATE/deploy-manifest.sha256"
}

# Snapshot of every fixture file except the gate's own state artifacts.
business_snapshot() {
  (
    cd "$ROOT" || exit 1
    find . -type f \
      ! -path './state/readiness-status.json*' ! -path './state/.readiness-*' \
      ! -path './state/readiness.lock*' ! -path './state/readiness.lock.d/*' \
      -exec sha256sum {} + 2>/dev/null | LC_ALL=C sort
  )
}

# Run the readiness gate against the fixture. Sets RC.
run_readiness() {
  env PATH="$MOCK:$PATH" \
    MOCK_CALLS="$CALLS" \
    MOCK_LOCAL_ENV_FILE="$TMP/local-env.txt" \
    MOCK_WORKER_ENGRAM_FILE="$TMP/worker-engram.list" \
    MOCK_WORKER_HASH_FILE="$TMP/worker-engine.hash" \
    MOCK_WORKER_ENV_FILE="$TMP/worker-env.txt" \
    READINESS_ROOT="$ROOT" \
    READINESS_STATE_DIR="$STATE" \
    READINESS_STATUS_FILE="$STATE/readiness-status.json" \
    READINESS_LOCK_FILE="$STATE/readiness.lock" \
    READINESS_KEY_LIVE="$TMP/live-api-key" \
    READINESS_KEY_BACKUP="${READINESS_KEY_BACKUP_OVERRIDE:-$STATE/secrets/api-key}" \
    READINESS_KEY_SECRETS_DIR="${READINESS_KEY_SECRETS_DIR_OVERRIDE:-$STATE/secrets}" \
    READINESS_MANIFEST="${READINESS_MANIFEST_OVERRIDE:-$STATE/deploy-manifest.sha256}" \
    READINESS_MANIFEST_REQUIRED="${READINESS_MANIFEST_REQUIRED_OVERRIDE:-0}" \
    READINESS_API_WHITELIST_REQUIRED="${READINESS_API_WHITELIST_REQUIRED_OVERRIDE:-1}" \
    READINESS_HOST_WHITELIST_REQUIRED="${READINESS_HOST_WHITELIST_REQUIRED_OVERRIDE:-1}" \
    MOCK_IPTABLES_FLUSHED="${MOCK_IPTABLES_FLUSHED:-0}" \
    MOCK_IPTABLES_JUMP_RC="${MOCK_IPTABLES_JUMP_RC:-0}" \
    MOCK_WHITELIST_INACTIVE="${MOCK_WHITELIST_INACTIVE:-0}" \
    READINESS_OLD_ROOT="$OLD" \
    READINESS_OLD_UNIT="$OLD/systemd/dsv41-flash-uncensored.service" \
    READINESS_OLD_WEIGHTS="$WEIGHTS" \
    READINESS_OLD_LOCAL_SH="$OLD/uncensored/scripts/local.sh" \
    READINESS_OLD_START_SH="$OLD/uncensored/start-switchless.sh" \
    READINESS_OLD_STOP_SH="$OLD/uncensored/stop.sh" \
    READINESS_EXPECT_UID="$(id -u)" \
    READINESS_EXPECT_GID="$(id -g)" \
    READINESS_EXPECT_KEY_FILE_MODE="$(stat -c '%a' "$TMP/live-api-key" 2>/dev/null || echo 600)" \
    READINESS_EXPECT_KEY_DIR_MODE="$(stat -c '%a' "$STATE/secrets" 2>/dev/null || echo 700)" \
    READINESS_SSH_RETRIES=1 \
    READINESS_SSH_RETRY_DELAY=0 \
    "$@" \
    bash "$READINESS" >"$OUT" 2>&1
  RC=$?
}

# --- 1. positive fixture --------------------------------------------------------
CASE="positive"
build_fixture ring
: >"$CALLS"
run_readiness
assert_eq 0 "$RC" "exit code"
assert_grep "PASS key-live:" "$OUT" "key-live pass"
assert_grep "PASS key-backup:" "$OUT" "key-backup pass"
assert_grep "PASS engram-files:" "$OUT" "engram-files pass"
assert_grep "PASS engine-sha:" "$OUT" "engine-sha pass"
assert_grep "PASS container-env:" "$OUT" "container-env pass"
assert_grep "PASS rollback-assets:" "$OUT" "rollback-assets pass"
assert_grep "PASS old-unit-verify:" "$OUT" "old-unit-verify pass"
assert_grep "PASS ring-ssh:" "$OUT" "ring-ssh pass"
assert_grep "PASS manifest:" "$OUT" "manifest pass"
assert_grep "PASS rollback-dry-run:" "$OUT" "rollback-dry-run pass"
assert_grep "PASS rto-baseline:" "$OUT" "rto-baseline pass"
assert_grep "PASS api-whitelist:" "$OUT" "api-whitelist pass"
assert_grep "PASS host-whitelist:" "$OUT" "host-whitelist pass"
assert_grep "source=systemd" "$OUT" "ring workers parsed from systemctl show Environment"
assert_grep "root@192.0.2.2 true" "$CALLS" "ssh reachability checked on ring address"
assert_not_grep "203.0.113.11" "$CALLS" "legacy management IP never used"
assert_not_grep "$SECRET" "$OUT" "API key not printed"
if [[ -f "$STATE/readiness-status.json" ]]; then
  pass "readiness-status.json written"
  if python3 - "$STATE/readiness-status.json" "$SECRET" <<'PY'
import json, sys
raw = open(sys.argv[1], encoding="utf-8").read()
doc = json.loads(raw)
assert doc["overall"] == "PASS", doc["overall"]
assert doc["exit_code"] == 0
assert len(doc["checks"]) == 14, len(doc["checks"])
assert doc["rto_baseline"]["cold_start_seconds"] == 38.5
assert sys.argv[2] not in raw
PY
  then pass "status JSON valid PASS with 14 checks and no key"; else fail "status JSON invalid"; fi
else
  fail "readiness-status.json missing"
fi

# --- 2. missing key backup -> FAIL(2), business files untouched ----------------
CASE="missing-key-backup"
build_fixture ring
before="$(business_snapshot)"
: >"$CALLS"
READINESS_KEY_BACKUP_OVERRIDE="$ROOT/nonexistent-api-key" run_readiness
assert_eq 2 "$RC" "exit code"
assert_grep "FAIL key-backup:" "$OUT" "key-backup FAIL reported"
assert_grep "readiness-status.json" "$OUT" "status path reported"
after="$(business_snapshot)"
[[ "$before" == "$after" ]] && pass "business files unchanged" || fail "business files were modified on FAIL"
assert_not_grep "$SECRET" "$OUT" "API key not printed"
if [[ -f "$STATE/readiness-status.json" ]]; then
  assert_grep '"overall": "FAIL"' "$STATE/readiness-status.json" "status JSON overall FAIL"
  assert_not_grep "$SECRET" "$STATE/readiness-status.json" "API key not written to status JSON"
fi

# --- 3. wrong manifest hash -> FAIL(2) ----------------------------------------
CASE="bad-manifest-hash"
build_fixture ring
printf '%064d  rollback.sh\n' 0 >"$TMP/bad.manifest"
READINESS_MANIFEST_OVERRIDE="$TMP/bad.manifest" run_readiness
assert_eq 2 "$RC" "exit code"
assert_grep "FAIL manifest:" "$OUT" "manifest FAIL reported"
assert_grep "sha256 mismatch: rollback.sh" "$OUT" "mismatch named"

# --- 4. symlinked engram shard -> FAIL(2) --------------------------------------
CASE="engram-symlink"
build_fixture ring
mv "$ROOT/engram/model-00048-of-00048.safetensors" "$TMP/engram-target"
MSYS=winsymlinks:nativestrict ln -s "$TMP/engram-target" "$ROOT/engram/model-00048-of-00048.safetensors"
# Worker listing still has the old regular entry: rank0 itself must already fail.
run_readiness
assert_eq 2 "$RC" "exit code"
assert_grep "FAIL engram-files:" "$OUT" "engram-files FAIL reported"
assert_grep "symlink" "$OUT" "symlink reason reported"

# --- 5. missing manifest -> WARN(1) -------------------------------------------
CASE="missing-manifest"
build_fixture ring
READINESS_MANIFEST_OVERRIDE="$TMP/no-such.manifest" run_readiness
assert_eq 1 "$RC" "exit code"
assert_grep "WARN manifest:" "$OUT" "missing manifest WARN"

# --- 6. missing manifest with required=1 -> FAIL(2) ---------------------------
CASE="missing-manifest-required"
build_fixture ring
READINESS_MANIFEST_OVERRIDE="$TMP/no-such.manifest" READINESS_MANIFEST_REQUIRED_OVERRIDE=1 run_readiness
assert_eq 2 "$RC" "exit code"
assert_grep "FAIL manifest:" "$OUT" "required missing manifest FAIL"

# --- 7. legacy old local.sh address drift --------------------------------------
CASE="old-local-drift-systemd-source"
build_fixture drift
run_readiness
assert_eq 0 "$RC" "exit code"
assert_grep "PASS old-local-addresses:" "$OUT" "legacy drift is informational PASS when systemd Environment supplies the ring workers"
assert_grep "203.0.113.11" "$OUT" "legacy addresses named"

CASE="old-local-drift-local-sh-source"
build_fixture drift
run_readiness MOCK_EMPTY_SYSTEMD_ENV=1
assert_eq 1 "$RC" "exit code"
assert_grep "WARN old-local-addresses:" "$OUT" "old local drift WARN when old unit Environment lacks worker entries"
assert_grep "203.0.113.11" "$OUT" "legacy addresses named"

# --- 7b. flushed whitelist chains -> FAIL(2) ---------------------------------
CASE="whitelist-flushed"
build_fixture ring
MOCK_IPTABLES_FLUSHED=1 run_readiness
assert_eq 2 "$RC" "exit code"
assert_grep "FAIL api-whitelist:" "$OUT" "api-whitelist FAIL"
assert_grep "FAIL host-whitelist:" "$OUT" "host-whitelist FAIL"
assert_grep "chain DSV41_API missing" "$OUT" "missing API chain named"
assert_grep "chain DSV41_HOST missing" "$OUT" "missing HOST chain named"

CASE="whitelist-inactive-service"
build_fixture ring
MOCK_WHITELIST_INACTIVE=1 run_readiness
assert_eq 2 "$RC" "exit code"
assert_grep "dsv41-api-whitelist.service is 'inactive'" "$OUT" "inactive API whitelist service named"
assert_grep "dsv41-host-whitelist.service is 'inactive'" "$OUT" "inactive HOST whitelist service named"

CASE="whitelist-disabled-opt-out"
build_fixture ring
READINESS_API_WHITELIST_REQUIRED_OVERRIDE=0 READINESS_HOST_WHITELIST_REQUIRED_OVERRIDE=0 run_readiness
assert_eq 1 "$RC" "exit code"
assert_grep "WARN api-whitelist:" "$OUT" "api-whitelist disabled WARN"
assert_grep "WARN host-whitelist:" "$OUT" "host-whitelist disabled WARN"

# --- 8. RTO baseline with samples < 3 -> WARN(1) -------------------------------
CASE="rto-samples-low"
build_fixture ring
sed -i 's/"samples": 3/"samples": 2/' "$STATE/rto-baseline.json"
run_readiness
assert_eq 1 "$RC" "exit code"
assert_grep "WARN rto-baseline:" "$OUT" "RTO samples<3 WARN"
assert_grep "samples=2" "$OUT" "sample count named"

# --- 9. RTO baseline invalid field cases --------------------------------------
CASE="rto-missing-updated-at"
build_fixture ring
python3 - "$STATE/rto-baseline.json" <<'PY'
import json, sys
p = sys.argv[1]
d = json.load(open(p))
d.pop("updated_at", None)
json.dump(d, open(p, "w"))
PY
run_readiness
assert_eq 1 "$RC" "exit code"
assert_grep "WARN rto-baseline:" "$OUT" "missing updated_at WARN"
assert_grep "updated_at" "$OUT" "updated_at named"

CASE="rto-too-slow"
build_fixture ring
python3 - "$STATE/rto-baseline.json" <<'PY'
import json, sys
p = sys.argv[1]
d = json.load(open(p))
d["cold_start_seconds"] = 181.0
json.dump(d, open(p, "w"))
PY
run_readiness
assert_eq 1 "$RC" "exit code"
assert_grep "WARN rto-baseline:" "$OUT" "RTO>180 WARN"
assert_grep "exceed RTO limit" "$OUT" "RTO limit named"

CASE="rto-ready-before-stop"
build_fixture ring
python3 - "$STATE/rto-baseline.json" <<'PY'
import json, sys
p = sys.argv[1]
d = json.load(open(p))
d["ready_at"] = "2000-01-01T00:00:00+00:00"
json.dump(d, open(p, "w"))
PY
run_readiness
assert_eq 1 "$RC" "exit code"
assert_grep "WARN rto-baseline:" "$OUT" "ready<stop WARN"
assert_grep "precedes stop_started_at" "$OUT" "ordering reason named"

# --- summary ------------------------------------------------------------------
if (( FAILURES == 0 )); then
  echo "PASS test-recovery-readiness: all cases passed"
  exit 0
fi
echo "FAIL test-recovery-readiness: $FAILURES assertion(s) failed" >&2
exit 1
