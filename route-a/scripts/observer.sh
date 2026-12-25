#!/usr/bin/env bash
# Route-A SLI observer (rank 0): 30s sampling of /health + /metrics into
# state/observer/YYYY-MM-DD.jsonl.gz, 2min ring-SSH worker + kvcache probes,
# 5min system/clock/log samples, and rank3 external-probe pull.
#
# Safety contract:
#   * read-only against the running service: no restart, no writes to business dirs;
#     all state lives under state/observer/ and state/observer-status.json (backup + atomic replace);
#   * the API key is read only in-process when /metrics requires auth and is never printed or stored;
#   * PASS/WARN/FAIL verdict with exit codes 0/1/2; --check is read-only, --self-test uses its own temp dir.
#
# Usage: observer.sh [--once | --check | --self-test] [--fixture FILE]
# Env overrides: OBSERVER_BASE_DIR, OBSERVER_STATE_DIR, OBSERVER_DIR, OBSERVER_API_BASE,
#   OBSERVER_HEALTH_URL, OBSERVER_METRICS_URL, OBSERVER_KEY_FILE, OBSERVER_CONTAINER,
#   OBSERVER_KVCACHE_DIR, OBSERVER_QUOTA_GIB, OBSERVER_WORKERS, OBSERVER_SSH_KEY,
#   OBSERVER_PROBE_HOST, OBSERVER_PROBE_REMOTE_DIR, OBSERVER_NOW, OBSERVER_KEEP_DAYS,
#   OBSERVER_MAX_BYTES, OBSERVER_HOST, OBSERVER_PYTHON, OBSERVER_FIXTURE.
set -euo pipefail

BASE_DIR="${OBSERVER_BASE_DIR:-/root/route-a-1214}"
STATE_DIR="${OBSERVER_STATE_DIR:-$BASE_DIR/state}"
OBS_DIR="${OBSERVER_DIR:-$STATE_DIR/observer}"
PYTHON_BIN="${OBSERVER_PYTHON:-python3}"
export OBSERVER_BASE_DIR="$BASE_DIR"
export OBSERVER_STATE_DIR="$STATE_DIR"
export OBSERVER_DIR="$OBS_DIR"

if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
  printf 'OBSERVER FAIL python interpreter not found: %s\n' "$PYTHON_BIN"
  exit 2
fi

MODE_WRITE=1
for arg in "$@"; do
  case "$arg" in
    --check|--self-test) MODE_WRITE=0 ;;
  esac
done

LOCKDIR=""
cleanup_lock() {
  if [[ -n "$LOCKDIR" ]]; then
    rmdir "$LOCKDIR" 2>/dev/null || true
  fi
}

if [[ "$MODE_WRITE" -eq 1 ]]; then
  mkdir -p "$OBS_DIR"
  if command -v flock >/dev/null 2>&1; then
    exec 9>"$OBS_DIR/observer.lock"
    if ! flock -n 9; then
      printf 'OBSERVER WARN busy-skip (lock held: %s/observer.lock)\n' "$OBS_DIR"
      exit 0
    fi
  else
    LOCKDIR="$OBS_DIR/.observer.lockdir"
    if ! mkdir "$LOCKDIR" 2>/dev/null; then
      printf 'OBSERVER WARN busy-skip (lockdir held: %s)\n' "$LOCKDIR"
      exit 0
    fi
  fi
fi

RC=0
set +e
"$PYTHON_BIN" - "$@" <<'PY'
"""Route-A SLI observer core: collection, alerting, daily gzip jsonl history, self-test."""
from __future__ import annotations

import argparse
import concurrent.futures
import copy
import gzip
import json
import math
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import zlib
import urllib.request
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone

# ---------------------------------------------------------------------------
# Constants and thresholds (aligned with VALUE-PLAN-16 reliability-sli-history-probe)
# ---------------------------------------------------------------------------
SCHEMA_VERSION = 1
GIB = 1024 ** 3

HTTP_TIMEOUT_S = 5.0
SSH_CONNECT_TIMEOUT_S = 4
SSH_CMD_TIMEOUT_S = 8

WORKER_PROBE_INTERVAL_S = 120.0
SYSTEM_SAMPLE_INTERVAL_S = 300.0
PROBE_PULL_INTERVAL_S = 120.0
# After a failed rank3 probe pull, retry sooner than the full pull interval.
PROBE_RETRY_INTERVAL_S = 60.0
DUE_TOLERANCE_S = 5.0

S5XX_WINDOW_S = 300.0
ERROR_RATE_FAIL_RATIO = 0.005
QUEUE_WAITING_STREAK_WARN = 3

BASELINE_WINDOW_S = 3600.0
TTFT_SPIKE_FACTOR = 2.0
TTFT_MIN_INTERVAL_SAMPLES = 3
TTFT_MIN_BASELINE_SAMPLES = 10
CACHE_DROP_ABS = 0.20
CACHE_DROP_REL_FACTOR = 0.5
CACHE_DROP_REL_MIN_BASE = 0.30
CACHE_MIN_PROMPT_DELTA = 1024
CACHE_MIN_BASELINE_PROMPT = 4096

KVCACHE_WARN_RATIO = 0.70
KVCACHE_FAIL_RATIO = 0.85
KVCACHE_ETA_TARGET_RATIO = 0.80
KVCACHE_ETA_WARN_HOURS = 24.0
KVCACHE_MIN_GROWTH_SPAN_S = 600.0
KVCACHE_HISTORY_S = 3600.0
DEFAULT_KVCACHE_QUOTA_GIB = 200

CLOCK_STRATUM_WARN = 10
CLOCK_OFFSET_WARN_MS = 100.0
CLOCK_OFFSET_FAIL_MS = 1000.0
PROBE_STALE_S = 300.0
# Cold-start grace: route-a takes ~70-140s to become ready on boot; during the
# bounded starting window startup-state failures are degraded to WARN.
STACK_START_GRACE_STATE_S = 360.0
STACK_START_GRACE_BOOT_S = 300.0
# systemd units stuck in auto-restart with this many restarts are looping.
HOST_RESTART_LOOP_WARN = 10
HOST_RESTART_LOOP_HARD = 50
# Ops liveness thresholds (5min sample cadence).
RECOVERY_HEARTBEAT_MAX_AGE_S = 900.0
TIMER_DEFAULT_MAX_AGE_S = 93600.0  # daily timers + 2h slack
TIMER_MAX_AGE_S = {
    "dsv41-route-a-recovery.timer": 900.0,
    "dsv41-route-a-observer.timer": 300.0,
    "dsv41-cost-sampler.timer": 300.0,
    "dsv41-prompt-cache-history.timer": 900.0,
    "dsv41-storage-inventory.timer": TIMER_DEFAULT_MAX_AGE_S,
    "dsv41-route-a-readiness.timer": TIMER_DEFAULT_MAX_AGE_S,
    "dsv41-route-a-drift.timer": TIMER_DEFAULT_MAX_AGE_S,
    "dsv41-ops-health.timer": 3900.0,
}
TIMER_NAMES = (
    "dsv41-route-a-recovery.timer",
    "dsv41-route-a-observer.timer",
    "dsv41-route-a-readiness.timer",
    "dsv41-route-a-drift.timer",
    "dsv41-cost-sampler.timer",
    "dsv41-prompt-cache-history.timer",
    "dsv41-storage-inventory.timer",
    "dsv41-ops-health.timer",
)
TELEMETRY_STREAMS = (
    ("cost-telemetry", "cost-telemetry", ".jsonl", 300.0),
    ("cache-history", "cache-history", ".jsonl", 900.0),
    ("observer", "observer", ".jsonl.gz", 120.0),
)

KEEP_DAYS_DEFAULT = 14
MAX_BYTES_DEFAULT = 200 * 1024 * 1024
MAX_INTERVALS = 130

DEFAULT_WORKERS = "root@192.0.2.2 root@203.0.113.1 root@198.18.0.1"
DEFAULT_API_BASE = "http://127.0.0.1:8888"
DEFAULT_KEY_FILE = "/run/dsv41-flash/api-key"
DEFAULT_CONTAINER = "dsv41-route-a-tf"
DEFAULT_PROBE_HOST = "root@198.18.0.1"
DEFAULT_PROBE_REMOTE_DIR = "/root/route-a-1214/state/probe"

LEVEL_ORDER = {"PASS": 0, "WARN": 1, "FAIL": 2}
EXIT_CODES = {"PASS": 0, "WARN": 1, "FAIL": 2}

CHECK_KEYS = (
    "health", "metrics", "containers", "workers", "http_5xx", "queue",
    "ttft_p95", "cache_hit", "kvcache", "probe", "clock", "logs", "nv_err", "state", "ops",
)
HIST_EDGES = (0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0)
SAMPLE_FILE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})\.jsonl\.gz$")
DOCKER_TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2})?$")
LABEL_RE = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)\s*=\s*"((?:[^"\\]|\\.)*)"')
OFFSET_RE = re.compile(r"([+-]?\d+(?:\.\d+)?)\s*(seconds?|milliseconds?|microseconds?|nanoseconds?)")

WORKER_PROBE_SCRIPT = r"""set -u
want_logs="${1:-0}"
container="${2:-dsv41-route-a-tf}"
kv_dir="${3:-/root/route-a-1214/kvcache}"
host="$(hostname 2>/dev/null || echo unknown)"
state="unknown"
restarts="-1"
started=""
quota=""
if command -v docker >/dev/null 2>&1; then
  line="$(docker inspect -f '{{.State.Status}}|{{.RestartCount}}|{{.State.StartedAt}}' "$container" 2>/dev/null || true)"
  if [ -n "$line" ]; then
    state="${line%%|*}"
    rest="${line#*|}"
    restarts="${rest%%|*}"
    started="${rest#*|}"
  else
    state="missing"
  fi
  quota="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$container" 2>/dev/null | sed -n 's/^TF_DS_PROMPT_DISK_GIB=//p' | head -n 1 || true)"
fi
count="0"
bytes="0"
if [ -d "$kv_dir" ]; then
  stats="$(find "$kv_dir" -type f -name '*.tfsnap' -printf '%s\n' 2>/dev/null | awk '{n++; s+=$1} END{printf "%d %d", n+0, s+0}' || true)"
  count="${stats%% *}"
  bytes="${stats##* }"
fi
disk_total="0"
disk_free="0"
if df_out="$(df -B1 --output=size,avail "$kv_dir" 2>/dev/null | awk 'NR==2{print $1" "$2}' || true)"; then
  if [ -n "$df_out" ]; then
    disk_total="${df_out%% *}"
    disk_free="${df_out##* }"
  fi
fi
log_errors="-1"
log_warns="-1"
nv_err="-1"
if [ "$want_logs" = "1" ]; then
  if command -v docker >/dev/null 2>&1; then
    logs="$(docker logs "$container" --since 5m 2>&1 || true)"
    log_errors="$(printf '%s\n' "$logs" | grep -ciE 'error|panic|fatal' || true)"
    log_warns="$(printf '%s\n' "$logs" | grep -ciE 'warn' || true)"
  fi
  if command -v journalctl >/dev/null 2>&1; then
    nv_err="$(journalctl -k --since '6 min ago' --no-pager 2>/dev/null | grep -c 'NV_ERR_NO_MEMORY' || true)"
  fi
fi
printf 'host=%s\n' "$host"
printf 'state=%s\n' "$state"
printf 'restarts=%s\n' "$restarts"
printf 'started=%s\n' "$started"
printf 'quota_gib=%s\n' "$quota"
printf 'count=%s\n' "$count"
printf 'bytes=%s\n' "$bytes"
printf 'disk_total=%s\n' "$disk_total"
printf 'disk_free=%s\n' "$disk_free"
printf 'log_errors=%s\n' "$log_errors"
printf 'log_warns=%s\n' "$log_warns"
printf 'nv_err=%s\n' "$nv_err"
"""

PROBE_PULL_SCRIPT = r"""set -u
dir="$1"
d1="$2"
d2="$3"
for d in "$d1" "$d2"; do
  f="$dir/$d.jsonl"
  if [ -f "$f" ]; then
    tail -n 8 "$f" 2>/dev/null || true
  fi
done
"""


# ---------------------------------------------------------------------------
# Configuration and small helpers
# ---------------------------------------------------------------------------
@dataclass
class Config:
    base_dir: str
    state_dir: str
    observer_dir: str
    api_base: str
    health_url: str
    metrics_url: str
    key_file: str
    container: str
    kvcache_dir: str
    quota_gib: int | None
    workers: list
    ssh_key: str | None
    probe_host: str
    probe_remote_dir: str
    now_override: float | None
    keep_days: int
    max_bytes: int
    fixture_path: str | None
    host: str


def _env_float(name: str) -> float | None:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return None
    try:
        return float(raw)
    except ValueError:
        return None


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def config_from_env() -> Config:
    base = os.environ.get("OBSERVER_BASE_DIR", "/root/route-a-1214")
    state = os.environ.get("OBSERVER_STATE_DIR", os.path.join(base, "state"))
    obs = os.environ.get("OBSERVER_DIR", os.path.join(state, "observer"))
    api = os.environ.get("OBSERVER_API_BASE", DEFAULT_API_BASE).rstrip("/")
    health_url = os.environ.get("OBSERVER_HEALTH_URL", api + "/health")
    metrics_url = os.environ.get("OBSERVER_METRICS_URL", api + "/metrics")
    workers_raw = os.environ.get("OBSERVER_WORKERS", DEFAULT_WORKERS)
    workers = [w for w in workers_raw.split() if w]
    return Config(
        base_dir=base,
        state_dir=state,
        observer_dir=obs,
        api_base=api,
        health_url=health_url,
        metrics_url=metrics_url,
        key_file=os.environ.get("OBSERVER_KEY_FILE", DEFAULT_KEY_FILE),
        container=os.environ.get("OBSERVER_CONTAINER", DEFAULT_CONTAINER),
        kvcache_dir=os.environ.get("OBSERVER_KVCACHE_DIR", os.path.join(base, "kvcache")),
        quota_gib=(_env_int("OBSERVER_QUOTA_GIB", 0) or None),
        workers=workers,
        ssh_key=os.environ.get("OBSERVER_SSH_KEY") or None,
        probe_host=os.environ.get("OBSERVER_PROBE_HOST", DEFAULT_PROBE_HOST),
        probe_remote_dir=os.environ.get("OBSERVER_PROBE_REMOTE_DIR", DEFAULT_PROBE_REMOTE_DIR),
        now_override=_env_float("OBSERVER_NOW"),
        keep_days=max(1, _env_int("OBSERVER_KEEP_DAYS", KEEP_DAYS_DEFAULT)),
        max_bytes=max(1024, _env_int("OBSERVER_MAX_BYTES", MAX_BYTES_DEFAULT)),
        fixture_path=os.environ.get("OBSERVER_FIXTURE") or None,
        host=os.environ.get("OBSERVER_HOST") or socket.gethostname(),
    )


def format_iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def format_day(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")


def parse_docker_time(raw: str | None) -> float | None:
    if not raw:
        return None
    match = DOCKER_TS_RE.match(raw.strip())
    if not match:
        return None
    base, frac, tz = match.group(1), match.group(2) or "", match.group(3) or "Z"
    tzs = "+00:00" if tz == "Z" else tz
    micro = (frac + "000000")[:6]
    try:
        dt = datetime.fromisoformat(f"{base}.{micro}{tzs}")
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def uptime_from_started(started_at: str | None, now: float) -> float | None:
    started = parse_docker_time(started_at)
    if started is None:
        return None
    return round(max(0.0, now - started), 1)


def _int_or_none(raw: str | None) -> int | None:
    if raw is None:
        return None
    raw = raw.strip()
    if raw == "":
        return None
    try:
        return int(float(raw))
    except ValueError:
        return None


def _truncate(text: str | None, limit: int = 160) -> str:
    if not text:
        return ""
    flat = " ".join(str(text).strip().split())
    return flat[:limit]


def run_cmd(argv: list, timeout: float, input_text: str | None = None):
    try:
        return subprocess.run(
            argv, input=input_text, text=True, capture_output=True,
            timeout=timeout, check=False,
        )
    except FileNotFoundError:
        return subprocess.CompletedProcess(argv, 127, "", "command not found")
    except subprocess.TimeoutExpired:
        return subprocess.CompletedProcess(argv, 124, "", "timeout")


# ---------------------------------------------------------------------------
# Prometheus text parsing and snapshot extraction
# ---------------------------------------------------------------------------
def _unescape_label(raw: str) -> str:
    return raw.replace('\\"', '"').replace("\\n", "\n").replace("\\\\", "\\")


def parse_prometheus(text: str) -> dict:
    samples = []
    parse_errors = 0
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        labels: dict = {}
        if "{" in line:
            brace = line.index("{")
            name = line[:brace].strip()
            close = line.rfind("}")
            if close < brace:
                parse_errors += 1
                continue
            label_text = line[brace + 1:close]
            rest = line[close + 1:].strip()
            for match in LABEL_RE.finditer(label_text):
                labels[match.group(1)] = _unescape_label(match.group(2))
        else:
            parts = line.split()
            if len(parts) < 2:
                parse_errors += 1
                continue
            name = parts[0]
            rest = " ".join(parts[1:])
        value_parts = rest.split()
        if not value_parts:
            parse_errors += 1
            continue
        try:
            value = float(value_parts[0])
        except ValueError:
            parse_errors += 1
            continue
        if math.isnan(value) or math.isinf(value):
            continue
        samples.append((name, labels, value))
    return {"samples": samples, "parse_errors": parse_errors}


def _scalar_value(samples: list, name: str) -> float | None:
    for sname, labels, value in samples:
        if sname == name and not labels:
            return value
    return None


def _extract_hist(samples: list, prefix: str, base: str, missing: list) -> dict:
    bname = prefix + base + "_bucket"
    cname = prefix + base + "_count"
    sname = prefix + base + "_sum"
    finite: dict = {}
    count = None
    total = None
    for name, labels, value in samples:
        if name == bname and "le" in labels:
            try:
                edge = float(labels["le"])
            except ValueError:
                continue
            if math.isinf(edge):
                continue
            finite[labels["le"]] = int(round(value))
        elif name == cname and not labels:
            count = int(round(value))
        elif name == sname and not labels:
            total = float(value)
    if not finite or count is None or total is None:
        missing.append(base)
        return {"buckets": {}, "sum": 0.0, "count": 0}
    ordered = {le: finite[le] for le in sorted(finite, key=lambda s: float(s))}
    return {"buckets": ordered, "sum": round(total, 6), "count": count}


def extract_snapshot(parsed: dict, prefix: str = "tensorfold:") -> tuple[dict | None, list]:
    samples = parsed["samples"]
    missing: list = []
    by_key_status: dict = {}
    for name, labels, value in samples:
        if name == prefix + "requests_total" and "key" in labels and "status" in labels:
            key = f"{labels['key']}|{labels['status']}"
            by_key_status[key] = by_key_status.get(key, 0) + int(round(value))
    if not by_key_status:
        missing.append("requests_total")

    def required(name: str) -> float:
        value = _scalar_value(samples, prefix + name)
        if value is None:
            missing.append(name)
            return 0.0
        return value

    def optional(name: str) -> float:
        value = _scalar_value(samples, prefix + name)
        return 0.0 if value is None else value

    running = required("requests_running")
    waiting = required("requests_waiting")
    prompt = required("prompt_tokens_total")
    kv_ratio_max = 0.0
    for name, labels, value in samples:
        if name == prefix + "kv_cache_usage_ratio" and "pool" in labels:
            kv_ratio_max = max(kv_ratio_max, float(value))
    latency = _extract_hist(samples, prefix, "request_latency_seconds", missing)
    ttft = _extract_hist(samples, prefix, "time_to_first_token_seconds", missing)
    reasoning_by_effort: dict = {}
    for name, labels, value in samples:
        if name == prefix + "reasoning_tokens_total" and "effort" in labels:
            reasoning_by_effort[labels["effort"]] = int(round(value))
    reasoning_total = int(sum(reasoning_by_effort.values())) if reasoning_by_effort else int(round(optional("reasoning_tokens_total")))
    snapshot = {
        "requests": {"by_key_status": by_key_status, "total": int(sum(by_key_status.values()))},
        "gauges": {
            "requests_running": int(round(running)),
            "requests_waiting": int(round(waiting)),
            "generation_tokens_running": int(round(optional("generation_tokens_running"))),
            "kv_cache_usage_ratio_max": round(kv_ratio_max, 6),
            "device_memory_bytes": int(round(optional("device_memory_bytes"))),
            "device_memory_peak_bytes": int(round(optional("device_memory_peak_bytes"))),
        },
        "counters": {
            "prompt_tokens_total": int(round(prompt)),
            "prompt_tokens_cached_total": int(round(optional("prompt_tokens_cached_total"))),
            "generation_tokens_total": int(round(optional("generation_tokens_total"))),
            "reasoning_tokens_total": reasoning_total,
            "reasoning_tokens_by_effort": reasoning_by_effort,
            "mtp_drafted_total": int(round(optional("mtp_drafted_total"))),
            "mtp_accepted_total": int(round(optional("mtp_accepted_total"))),
            "decode_rounds_total": int(round(optional("decode_rounds_total"))),
            "client_disconnections_total": int(round(optional("client_disconnections_total"))),
            "preemptions_total": int(round(optional("preemptions_total"))),
        },
        "hist": {"latency": latency, "ttft": ttft},
    }
    return snapshot, missing


def _bucket_schema_changed(prev: dict | None, cur: dict) -> bool:
    if not prev:
        return False
    for name in ("latency", "ttft"):
        p = list((prev.get("hist", {}).get(name, {}).get("buckets") or {}).keys())
        c = list((cur.get("hist", {}).get(name, {}).get("buckets") or {}).keys())
        if p and c and p != c:
            return True
    return False


MONOTONIC_COUNTER_KEYS = (
    "prompt_tokens_total", "prompt_tokens_cached_total", "generation_tokens_total",
    "reasoning_tokens_total", "mtp_drafted_total", "mtp_accepted_total", "decode_rounds_total",
    "client_disconnections_total", "preemptions_total",
)


def detect_rollback(prev: dict, cur: dict) -> tuple[bool, list]:
    reasons: list = []
    for key in MONOTONIC_COUNTER_KEYS:
        if cur["counters"].get(key, 0) < prev["counters"].get(key, 0):
            reasons.append(key)
    for hname in ("latency", "ttft"):
        if cur["hist"][hname]["count"] < prev["hist"][hname]["count"]:
            reasons.append(f"{hname}_count")
        if cur["hist"][hname]["sum"] < prev["hist"][hname]["sum"]:
            reasons.append(f"{hname}_sum")
    if cur["requests"]["total"] < prev["requests"]["total"]:
        reasons.append("requests_total")
    for key, prev_val in prev["requests"]["by_key_status"].items():
        if key in cur["requests"]["by_key_status"] and cur["requests"]["by_key_status"][key] < prev_val:
            reasons.append("requests_total:" + key)
    unique = sorted(set(reasons))
    return bool(unique), unique


def hist_percentiles(buckets: dict, count: int) -> dict:
    result = {"p50": None, "p95": None, "p99": None, "over_range": False}
    if count <= 0 or not buckets:
        return result
    edges = sorted(((float(le), le) for le in buckets), key=lambda pair: pair[0])
    for qname, q in (("p50", 0.50), ("p95", 0.95), ("p99", 0.99)):
        target = q * count
        prev_le = 0.0
        prev_cum = 0
        value = None
        over = False
        for le_val, le_key in edges:
            cum = int(buckets[le_key])
            if cum >= target:
                if cum <= prev_cum:
                    value = le_val
                else:
                    frac = (target - prev_cum) / float(cum - prev_cum)
                    value = prev_le + frac * (le_val - prev_le)
                break
            prev_le = le_val
            prev_cum = cum
        if value is None:
            value = prev_le
            over = True
        result[qname] = round(max(0.0, float(value)), 4)
        if qname == "p99" and over:
            result["over_range"] = True
        if over and qname == "p95":
            result["p95_over_range"] = True
        if over and qname == "p50":
            result["p50_over_range"] = True
    return result


def _hist_delta(prev_h: dict | None, cur_h: dict, restart: bool) -> dict:
    if prev_h is None or restart:
        buckets = {le: int(val) for le, val in cur_h["buckets"].items()}
        count = int(cur_h["count"])
        total = float(cur_h["sum"])
    else:
        count = max(0, int(cur_h["count"]) - int(prev_h["count"]))
        total = max(0.0, float(cur_h["sum"]) - float(prev_h["sum"]))
        if count == 0:
            total = 0.0
            buckets = {le: 0 for le in cur_h["buckets"]}
        else:
            buckets = {}
            running = 0
            for le, val in cur_h["buckets"].items():
                diff = max(0, int(val) - int(prev_h["buckets"].get(le, 0)))
                if diff < running:
                    diff = running
                if diff > count:
                    diff = count
                buckets[le] = diff
                running = diff
    pct = hist_percentiles(buckets, count)
    result = {"count": count, "sum": round(total, 6),
              "p50": pct["p50"], "p95": pct["p95"], "p99": pct["p99"],
              "over_range": pct["over_range"]}
    if pct.get("p50_over_range"):
        result["p50_over_range"] = True
    if pct.get("p95_over_range"):
        result["p95_over_range"] = True
    result["_buckets"] = buckets
    return result


def compute_delta(prev: dict | None, cur: dict, restart: bool, prev_ts: float | None, now_ts: float) -> dict:
    empty_hist = {"count": 0, "sum": 0.0, "p50": None, "p95": None, "p99": None, "over_range": False}
    if prev is None:
        return {
            "no_baseline": True, "dt": 0.0, "requests": 0, "by_status": {},
            "s5xx": 0, "err_rate": 0.0, "prompt_tokens": 0, "cached_tokens": 0,
            "cache_hit_ratio": None, "ttft": dict(empty_hist), "latency": dict(empty_hist),
            "restart_detected": False, "_ttft_buckets": {}, "_latency_buckets": {},
        }
    base = None if restart else prev
    by_status: dict = {}
    for key, val in cur["requests"]["by_key_status"].items():
        prev_val = 0 if base is None else base["requests"]["by_key_status"].get(key, 0)
        diff = max(0, int(val) - int(prev_val))
        if diff == 0:
            continue
        status = key.rsplit("|", 1)[-1]
        by_status[status] = by_status.get(status, 0) + diff
    req_total = sum(by_status.values())
    s5xx = sum(v for status, v in by_status.items() if status.isdigit() and 500 <= int(status) <= 599)
    err_rate = (s5xx / req_total) if req_total > 0 else 0.0

    def counter_delta(name: str) -> int:
        cur_val = int(cur["counters"].get(name, 0))
        prev_val = 0 if base is None else int(base["counters"].get(name, 0))
        return max(0, cur_val - prev_val)

    prompt = counter_delta("prompt_tokens_total")
    cached = counter_delta("prompt_tokens_cached_total")
    ratio = None
    if prompt > 0:
        ratio = round(min(1.0, max(0.0, cached / float(prompt))), 6)
    latency = _hist_delta(base["hist"]["latency"] if base else None, cur["hist"]["latency"], restart)
    ttft = _hist_delta(base["hist"]["ttft"] if base else None, cur["hist"]["ttft"], restart)
    dt = round(max(0.0, now_ts - prev_ts), 3) if prev_ts is not None else 0.0
    return {
        "no_baseline": False,
        "dt": dt,
        "requests": req_total,
        "by_status": by_status,
        "s5xx": s5xx,
        "err_rate": round(err_rate, 6),
        "prompt_tokens": prompt,
        "cached_tokens": cached,
        "cache_hit_ratio": ratio,
        "ttft": {k: v for k, v in ttft.items() if not k.startswith("_")},
        "latency": {k: v for k, v in latency.items() if not k.startswith("_")},
        "restart_detected": bool(restart),
        "_ttft_buckets": ttft["_buckets"],
        "_latency_buckets": latency["_buckets"],
    }


def aggregate_intervals(intervals: list) -> dict:
    buckets: dict = {}
    count = 0
    total = 0.0
    prompt = 0
    cached = 0
    for entry in intervals:
        for le, val in (entry.get("tb") or {}).items():
            buckets[le] = buckets.get(le, 0) + int(val)
        count += int(entry.get("tc", 0))
        total += float(entry.get("ts", 0.0))
        prompt += int(entry.get("p", 0))
        cached += int(entry.get("c", 0))
    return {"buckets": buckets, "count": count, "sum": total,
            "pct": hist_percentiles(buckets, count), "prompt": prompt, "cached": cached}


# ---------------------------------------------------------------------------
# HTTP collection
# ---------------------------------------------------------------------------
class _NoProxyOpener:
    def __init__(self):
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def get(self, url: str, headers: dict | None = None, timeout: float = HTTP_TIMEOUT_S) -> dict:
        start = time.monotonic()
        request = urllib.request.Request(url, headers=headers or {}, method="GET")
        try:
            with self._opener.open(request, timeout=timeout) as response:
                body = response.read().decode("utf-8", errors="replace")
                ms = round((time.monotonic() - start) * 1000.0, 1)
                return {"code": int(response.status), "text": body, "ms": ms, "error": None}
        except urllib.error.HTTPError as exc:
            try:
                body = exc.read().decode("utf-8", errors="replace")
            except Exception:
                body = ""
            ms = round((time.monotonic() - start) * 1000.0, 1)
            return {"code": int(exc.code), "text": body, "ms": ms, "error": None}
        except Exception as exc:
            ms = round((time.monotonic() - start) * 1000.0, 1)
            return {"code": 0, "text": "", "ms": ms, "error": f"{type(exc).__name__}: {_truncate(str(exc), 120)}"}


_HTTP = _NoProxyOpener()


def read_key_value(path: str) -> str | None:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            value = handle.read().strip()
        return value or None
    except OSError:
        return None


def collect_health_live(cfg: Config) -> dict:
    raw = _HTTP.get(cfg.health_url)
    status = ""
    body_valid = False
    if raw["text"]:
        try:
            parsed = json.loads(raw["text"])
            if isinstance(parsed, dict) and isinstance(parsed.get("status"), str):
                status = parsed["status"]
                body_valid = True
        except ValueError:
            body_valid = False
    return {
        "code": int(raw["code"]), "status": status, "ok": int(raw["code"]) == 200,
        "ms": raw["ms"], "body_valid": body_valid, "error": raw["error"],
    }


def fetch_metrics_with_key(getter, url: str, key_file: str) -> dict:
    raw = getter(url, None)
    result = {"code": int(raw["code"]), "text": raw.get("text", ""), "ms": raw.get("ms", 0.0),
              "error": raw.get("error"), "auth": "open" if int(raw["code"]) == 200 else "none",
              "used_key": False}
    if result["code"] in (401, 403):
        if result.get("error") is None:
            result["error"] = f"http_{result['code']}"
        key = read_key_value(key_file)
        if key:
            retry = getter(url, {"Authorization": "Bearer " + key})
            retry_code = int(retry["code"])
            result = {"code": retry_code, "text": retry.get("text", ""),
                      "ms": retry.get("ms", 0.0),
                      "error": retry.get("error") or (None if retry_code == 200 else f"http_{retry_code}"),
                      "auth": "key" if retry_code == 200 else "key_rejected",
                      "used_key": True}
        else:
            result["auth"] = "none"
            result["error"] = result.get("error") or "key_unavailable_for_metrics"
    return result


def collect_metrics_live(cfg: Config) -> dict:
    def getter(url: str, headers: dict | None) -> dict:
        return _HTTP.get(url, headers=headers)

    return fetch_metrics_with_key(getter, cfg.metrics_url, cfg.key_file)


# ---------------------------------------------------------------------------
# Docker and kvcache local collection
# ---------------------------------------------------------------------------
def collect_local_docker_live(cfg: Config) -> dict:
    proc = run_cmd(
        ["docker", "inspect", "-f", "{{.State.Status}}|{{.RestartCount}}|{{.State.StartedAt}}", cfg.container],
        timeout=5,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        return {"state": "unknown", "restart_count": None, "started_at": None,
                "quota_gib": None, "error": _truncate(proc.stderr or "docker inspect failed", 140)}
    parts = proc.stdout.strip().split("|", 2)
    state = parts[0] if parts else "unknown"
    restarts = _int_or_none(parts[1]) if len(parts) > 1 else None
    started = parts[2] if len(parts) > 2 else None
    quota = None
    env_proc = run_cmd(
        ["docker", "inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}", cfg.container],
        timeout=5,
    )
    if env_proc.returncode == 0:
        for line in env_proc.stdout.splitlines():
            if line.startswith("TF_DS_PROMPT_DISK_GIB="):
                quota = _int_or_none(line.split("=", 1)[1])
                break
    return {"state": state, "restart_count": restarts, "started_at": started,
            "quota_gib": quota, "error": None}


def collect_local_kvcache_live(cfg: Config) -> dict:
    now = time.time()
    result = {"count": 0, "bytes": 0, "disk_total": None, "disk_free": None,
              "checked_at": now, "error": None}
    root = cfg.kvcache_dir
    if not os.path.isdir(root):
        result["error"] = f"kvcache dir missing: {root}"
        return result
    count = 0
    total = 0
    try:
        for dirpath, _dirnames, filenames in os.walk(root):
            for name in filenames:
                if not name.endswith(".tfsnap"):
                    continue
                try:
                    stat = os.stat(os.path.join(dirpath, name))
                except OSError:
                    continue
                count += 1
                total += stat.st_size
        usage = shutil.disk_usage(root)
        result.update({"count": count, "bytes": total, "disk_total": usage.total, "disk_free": usage.free})
    except OSError as exc:
        result["error"] = f"kvcache scan failed: {_truncate(str(exc), 120)}"
    return result


def resolve_quota_gib(cfg: Config, docker: dict | None) -> int:
    if cfg.quota_gib:
        return int(cfg.quota_gib)
    if docker and docker.get("quota_gib"):
        return int(docker["quota_gib"])
    local_sh = os.path.join(cfg.base_dir, "scripts", "local.sh")
    try:
        with open(local_sh, "r", encoding="utf-8") as handle:
            match = re.search(r'PROMPT_DISK_GIB="?(\d+)"?', handle.read())
        if match:
            return int(match.group(1))
    except OSError:
        pass
    return DEFAULT_KVCACHE_QUOTA_GIB


# ---------------------------------------------------------------------------
# Worker SSH probe and rank3 probe pull
# ---------------------------------------------------------------------------
def ssh_run(cfg: Config, host: str, script: str, args: list, timeout: float = SSH_CMD_TIMEOUT_S) -> tuple[str | None, str | None]:
    cmd: list = []
    timeout_bin = shutil.which("timeout")
    if timeout_bin:
        cmd += [timeout_bin, str(int(timeout))]
    cmd += [
        "ssh", "-o", "BatchMode=yes",
        "-o", f"ConnectTimeout={SSH_CONNECT_TIMEOUT_S}",
        "-o", "StrictHostKeyChecking=accept-new",
    ]
    if cfg.ssh_key:
        cmd += ["-i", cfg.ssh_key]
    cmd += [host, "bash", "-s", "--"] + [str(a) for a in args]
    try:
        proc = subprocess.run(cmd, input=script, text=True, capture_output=True,
                              timeout=timeout + 3, check=False)
    except subprocess.TimeoutExpired:
        return None, "ssh_timeout"
    except FileNotFoundError:
        return None, "ssh_missing"
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip().splitlines()
        return None, f"ssh_rc={proc.returncode} {_truncate(err[-1] if err else '', 110)}".strip()
    return proc.stdout, None


def _parse_kv_lines(text: str) -> dict:
    out: dict = {}
    for line in text.splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            out[key.strip()] = value.strip()
    return out


def probe_worker_remote(cfg: Config, host: str, want_logs: bool, now: float) -> dict:
    worker_kv_dir = os.environ.get("OBSERVER_WORKER_KVCACHE_DIR", "/root/route-a-1214/kvcache")
    out, err = ssh_run(cfg, host, WORKER_PROBE_SCRIPT, [1 if want_logs else 0, cfg.container, worker_kv_dir], timeout=SSH_CMD_TIMEOUT_S)
    if err is not None:
        return {"ok": False, "error": err, "checked_at": now}
    fields = _parse_kv_lines(out or "")
    if not fields:
        return {"ok": False, "error": "empty worker probe output", "checked_at": now}
    restarts = _int_or_none(fields.get("restarts"))
    if restarts is not None and restarts < 0:
        restarts = None
    count = _int_or_none(fields.get("count")) or 0
    nbytes = _int_or_none(fields.get("bytes")) or 0
    disk_total = _int_or_none(fields.get("disk_total"))
    disk_free = _int_or_none(fields.get("disk_free"))
    quota = _int_or_none(fields.get("quota_gib"))
    logs = None
    nv = None
    if want_logs:
        errs = _int_or_none(fields.get("log_errors"))
        warns = _int_or_none(fields.get("log_warns"))
        logs = {"errors": errs if errs is not None and errs >= 0 else None,
                "warns": warns if warns is not None and warns >= 0 else None}
        nv_val = _int_or_none(fields.get("nv_err"))
        nv = nv_val if nv_val is not None and nv_val >= 0 else None
    return {
        "ok": True,
        "host": fields.get("host") or host,
        "container_state": fields.get("state") or "unknown",
        "restart_count": restarts,
        "started_at": fields.get("started") or None,
        "quota_gib": quota,
        "kvcache": {"count": count, "bytes": nbytes},
        "disk": {"total": disk_total, "free": disk_free},
        "logs": logs,
        "nv_err_no_memory": nv,
        "checked_at": now,
        "error": None,
    }


def collect_workers_live(cfg: Config, now: float, want_logs: bool) -> dict:
    if not cfg.workers:
        return {}
    results: dict = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(4, len(cfg.workers))) as pool:
        futures = {pool.submit(probe_worker_remote, cfg, host, want_logs, now): host for host in cfg.workers}
        for future in concurrent.futures.as_completed(futures):
            host = futures[future]
            try:
                results[host] = future.result()
            except Exception as exc:  # noqa: BLE001 - probe failures must never crash the observer
                results[host] = {"ok": False, "error": f"probe_exception {type(exc).__name__}", "checked_at": now}
    return results


def normalize_probe_line(obj: dict) -> dict | None:
    if not isinstance(obj, dict) or obj.get("ts") is None:
        return None
    try:
        ts = float(obj["ts"])
    except (TypeError, ValueError):
        return None
    health = obj.get("health") if isinstance(obj.get("health"), dict) else {}
    models = obj.get("models") if isinstance(obj.get("models"), dict) else {}
    return {
        "ts": ts,
        "iso": obj.get("iso"),
        "host": obj.get("host"),
        "level": obj.get("level") or "UNKNOWN",
        "health_code": health.get("code", obj.get("health_code")),
        "health_status": health.get("status", obj.get("health_status")),
        "models_code": models.get("code", obj.get("models_code")),
        "alerts": obj.get("alerts") or [],
    }


def _latest_probe_from_lines(lines: list) -> dict | None:
    best = None
    for raw in lines:
        if isinstance(raw, dict):
            obj = raw
        else:
            try:
                obj = json.loads(str(raw))
            except ValueError:
                continue
        normalized = normalize_probe_line(obj)
        if normalized is None:
            continue
        if best is None or normalized["ts"] > best["ts"]:
            best = normalized
    return best


def collect_probe_pull_live(cfg: Config, now: float) -> dict:
    day1 = datetime.fromtimestamp(now, timezone.utc).strftime("%Y%m%d")
    day2 = (datetime.fromtimestamp(now, timezone.utc) - timedelta(days=1)).strftime("%Y%m%d")
    out, err = ssh_run(cfg, cfg.probe_host, PROBE_PULL_SCRIPT, [cfg.probe_remote_dir, day1, day2], timeout=SSH_CMD_TIMEOUT_S)
    if err is not None:
        return {"latest": None, "error": err}
    lines = [line for line in (out or "").splitlines() if line.strip()]
    latest = _latest_probe_from_lines(lines)
    return {"latest": latest, "error": None}


def summarize_probe_state(ps: dict, now: float) -> dict:
    last = ps.get("last")
    info = {"pulled_at": ps.get("pulled_at"), "pull_error": ps.get("pull_error"),
            "last_ts": last.get("ts") if last else None, "age_s": None,
            "level": last.get("level") if last else None,
            "host": last.get("host") if last else None,
            "health_code": last.get("health_code") if last else None,
            "health_status": last.get("health_status") if last else None,
            "models_code": last.get("models_code") if last else None}
    if last and last.get("ts") is not None:
        info["age_s"] = round(max(0.0, now - float(last["ts"])), 1)
    return info


# ---------------------------------------------------------------------------
# System, clock and log sampling (5 min cadence)
# ---------------------------------------------------------------------------
def _parse_meminfo(text: str) -> dict:
    kb: dict = {}
    for line in text.splitlines():
        if ":" in line:
            key, rest = line.split(":", 1)
            parts = rest.strip().split()
            if parts:
                try:
                    kb[key.strip()] = int(parts[0])
                except ValueError:
                    pass
    return {
        "mem_total": kb.get("MemTotal", 0) * 1024,
        "mem_available": kb.get("MemAvailable", 0) * 1024,
        "swap_total": kb.get("SwapTotal", 0) * 1024,
        "swap_free": kb.get("SwapFree", 0) * 1024,
    }


def _parse_psi_line(line: str) -> dict:
    out: dict = {}
    parts = line.split()
    if not parts:
        return out
    out["kind"] = parts[0]
    for item in parts[1:]:
        if "=" in item:
            key, val = item.split("=", 1)
            try:
                out[key] = float(val) if key.startswith("avg") else int(val)
            except ValueError:
                pass
    return out


def _read_psi(name: str) -> dict:
    result: dict = {}
    try:
        with open(f"/proc/pressure/{name}", "r", encoding="utf-8") as handle:
            for line in handle:
                parsed = _parse_psi_line(line)
                kind = parsed.get("kind")
                if kind == "some":
                    result["some_avg10"] = parsed.get("avg10", 0.0)
                    result["some_total"] = parsed.get("total", 0)
                elif kind == "full":
                    result["full_avg10"] = parsed.get("avg10", 0.0)
                    result["full_total"] = parsed.get("total", 0)
    except OSError:
        pass
    return result


def _count_log_lines(text: str) -> dict:
    errors = 0
    warns = 0
    for line in text.splitlines():
        if re.search(r"error|panic|fatal", line, re.I):
            errors += 1
        if re.search(r"warn", line, re.I):
            warns += 1
    return {"errors": errors, "warns": warns}


def collect_system_live(cfg: Config, workers_fresh: dict, now: float) -> dict:
    block = {
        "sampled_at": now,
        "mem_total": 0, "mem_available": 0, "swap_total": 0, "swap_free": 0,
        "psi": {"cpu": _read_psi("cpu"), "memory": _read_psi("memory"), "io": _read_psi("io")},
        "logs": {}, "nv_err_no_memory_5m": {},
    }
    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as handle:
            block.update(_parse_meminfo(handle.read()))
    except OSError:
        pass
    logs_proc = run_cmd(["docker", "logs", cfg.container, "--since", "5m"], timeout=8)
    if logs_proc.returncode == 0:
        # docker logs sends container stdout to stdout and stderr to stderr; count both like the
        # worker probe's `docker logs ... 2>&1` so startup stderr errors are not missed.
        block["logs"]["rank0"] = _count_log_lines((logs_proc.stdout or "") + (logs_proc.stderr or ""))
    else:
        block["logs"]["rank0"] = {"errors": None, "warns": None}
    nv_proc = run_cmd(["journalctl", "-k", "--since", "6 min ago", "--no-pager"], timeout=8)
    if nv_proc.returncode == 0:
        block["nv_err_no_memory_5m"]["rank0"] = sum(
            1 for line in (nv_proc.stdout or "").splitlines() if "NV_ERR_NO_MEMORY" in line
        )
    else:
        block["nv_err_no_memory_5m"]["rank0"] = None
    for idx, host in enumerate(cfg.workers, start=1):
        res = (workers_fresh or {}).get(host) or {}
        label = f"rank{idx}"
        if res.get("ok") and res.get("logs") is not None:
            block["logs"][label] = res["logs"]
        if res.get("ok") and res.get("nv_err_no_memory") is not None:
            block["nv_err_no_memory_5m"][label] = res["nv_err_no_memory"]
    return block


def _offset_ms_from_text(text: str) -> float | None:
    match = OFFSET_RE.search(text)
    if not match:
        return None
    value = float(match.group(1))
    unit = match.group(2).lower()
    if unit.startswith("nanosecond"):
        factor = 1e-6
    elif unit.startswith("microsecond"):
        factor = 1e-3
    elif unit.startswith("millisecond"):
        factor = 1.0
    else:
        factor = 1e3
    return round(value * factor, 6)


def parse_chrony_tracking(text: str) -> dict:
    fields: dict = {}
    for line in text.splitlines():
        if ":" in line:
            key, value = line.split(":", 1)
            fields[key.strip()] = value.strip()
    stratum = None
    try:
        stratum = int(fields.get("Stratum", "").strip())
    except ValueError:
        stratum = None
    ref_raw = fields.get("Reference ID", "")
    ref_id = ref_raw.split()[0] if ref_raw.split() else ""
    ref_name = ""
    paren = re.search(r"\(([^)]*)\)", ref_raw)
    if paren:
        ref_name = paren.group(1).strip()
    system_ms = _offset_ms_from_text(fields.get("System time", ""))
    last_ms = _offset_ms_from_text(fields.get("Last offset", ""))
    rms_ms = _offset_ms_from_text(fields.get("RMS offset", ""))
    offsets = [abs(x) for x in (system_ms, last_ms) if x is not None]
    offset_ms = round(max(offsets), 6) if offsets else None
    return {
        "stratum": stratum,
        "ref_id": ref_id,
        "ref_name": ref_name,
        "system_time_ms": system_ms,
        "last_offset_ms": last_ms,
        "rms_offset_ms": rms_ms,
        "offset_ms": offset_ms,
        "leap": fields.get("Leap status") or "",
    }


def collect_clock_live(cfg: Config, now: float) -> dict:
    proc = run_cmd(["chronyc", "-n", "tracking"], timeout=5)
    if proc.returncode != 0 or not (proc.stdout or "").strip():
        return {"ts": now, "source": "chronyc", "error": _truncate(proc.stderr or "chronyc tracking failed", 130),
                "stratum": None, "offset_ms": None, "ref_id": "", "ref_name": "", "leap": "",
                "ntp_synchronized": None}
    parsed = parse_chrony_tracking(proc.stdout)
    parsed.update({"ts": now, "source": "chronyc", "error": None})
    td = run_cmd(["timedatectl", "show", "-p", "NTPSynchronized", "--value"], timeout=3)
    if td.returncode == 0:
        parsed["ntp_synchronized"] = td.stdout.strip() == "yes"
    else:
        parsed["ntp_synchronized"] = None
    return parsed


def evaluate_clock(clock: dict | None) -> list:
    alerts = []
    if not clock:
        return alerts
    if clock.get("error"):
        alerts.append(("WARN", "clock_unavailable", f"clock sample error: {_truncate(clock.get('error'), 100)}"))
        return alerts
    stratum = clock.get("stratum")
    if stratum is None:
        alerts.append(("WARN", "clock_unavailable", "chrony stratum unavailable"))
    elif int(stratum) >= CLOCK_STRATUM_WARN:
        ref_id = clock.get("ref_id") or "?"
        ref_name = clock.get("ref_name") or ""
        alerts.append((
            "WARN", "clock_stratum",
            f"chrony stratum {stratum} >= {CLOCK_STRATUM_WARN} (RefID {ref_id} {ref_name}; local/offline ref accepted baseline until NTP/PTP)",
        ))
    offset_ms = clock.get("offset_ms")
    if offset_ms is not None:
        if offset_ms > CLOCK_OFFSET_FAIL_MS:
            alerts.append(("FAIL", "clock_offset", f"clock offset {offset_ms:.1f}ms > {CLOCK_OFFSET_FAIL_MS:.0f}ms"))
        elif offset_ms > CLOCK_OFFSET_WARN_MS:
            alerts.append(("WARN", "clock_offset", f"clock offset {offset_ms:.1f}ms > {CLOCK_OFFSET_WARN_MS:.0f}ms"))
    leap = clock.get("leap")
    if leap and leap != "Normal":
        alerts.append(("WARN", "clock_leap", f"chrony leap status {leap}"))
    return alerts


# ---------------------------------------------------------------------------
# Fixture loading (env / --fixture)
# ---------------------------------------------------------------------------
def load_fixture(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError("fixture root must be a JSON object")
    return data


def normalize_fixture_health(fx: dict) -> dict:
    code = int(fx.get("code", 200))
    status = fx.get("status") or ""
    body_valid = bool(fx.get("body_valid", True))
    if "body" in fx:
        try:
            parsed = json.loads(fx["body"])
            if isinstance(parsed, dict) and isinstance(parsed.get("status"), str):
                status = parsed["status"]
                body_valid = True
            else:
                body_valid = False
        except (ValueError, TypeError):
            body_valid = False
    if not status and code == 200 and body_valid:
        status = "ok"
    return {"code": code, "status": status, "ok": code == 200,
            "ms": float(fx.get("ms", 0.5)), "body_valid": body_valid, "error": fx.get("error")}


def fixture_metrics(fx: dict, key_file: str) -> dict:
    code = int(fx.get("code", 200))
    text = fx.get("text") or fx.get("metrics_text") or ""
    auth = fx.get("auth", "open")
    error = fx.get("error")
    used_key = False
    if fx.get("require_key"):
        key = read_key_value(key_file)
        if key:
            code = int(fx.get("code_with_key", 200))
            auth = "key"
            used_key = True
            error = None if code == 200 else error
        else:
            code = 401
            auth = "none"
            error = error or "key_unavailable_for_metrics"
    if code != 200 and not error:
        error = f"http_{code}"
    return {"code": code, "text": text if code == 200 else "", "ms": float(fx.get("ms", 0.5)),
            "error": error, "auth": auth, "used_key": used_key}


def normalize_fixture_docker(fx: dict, now: float) -> dict:
    if fx.get("error"):
        return {"state": "unknown", "restart_count": None, "started_at": None,
                "quota_gib": fx.get("quota_gib"), "error": fx.get("error")}
    return {"state": fx.get("state", "running"), "restart_count": fx.get("restart_count", 0),
            "started_at": fx.get("started_at", ""), "quota_gib": fx.get("quota_gib"), "error": None}


def normalize_fixture_local_kv(fixture: dict, docker: dict, now: float) -> dict:
    kv = fixture.get("local_kv") or docker.get("kvcache") or {}
    if kv.get("error"):
        return {"count": 0, "bytes": 0, "disk_total": None, "disk_free": None,
                "checked_at": now, "error": kv["error"]}
    return {"count": int(kv.get("count", 0)), "bytes": int(kv.get("bytes", 0)),
            "disk_total": kv.get("disk_total"), "disk_free": kv.get("disk_free"),
            "checked_at": now, "error": None}


def build_fixture_workers(fixture: dict, cfg: Config, now: float) -> dict:
    fxw = fixture.get("workers") or {}
    results: dict = {}
    for host in cfg.workers:
        entry = fxw.get(host)
        if entry is None:
            results[host] = {"ok": False, "error": "fixture_missing_worker", "checked_at": now}
            continue
        if entry.get("ok") is False or entry.get("error"):
            results[host] = {"ok": False, "error": entry.get("error") or "fixture_worker_error", "checked_at": now}
            continue
        kvcache = entry.get("kvcache") or {"count": entry.get("count", 0), "bytes": entry.get("bytes", 0)}
        disk = entry.get("disk") or {"total": entry.get("disk_total"), "free": entry.get("disk_free")}
        results[host] = {
            "ok": True,
            "host": entry.get("host") or host,
            "container_state": entry.get("container_state", entry.get("state", "running")),
            "restart_count": entry.get("restart_count", 0),
            "started_at": entry.get("started_at", ""),
            "quota_gib": entry.get("quota_gib"),
            "kvcache": {"count": int(kvcache.get("count", 0)), "bytes": int(kvcache.get("bytes", 0))},
            "disk": {"total": disk.get("total"), "free": disk.get("free")},
            "logs": entry.get("logs"),
            "nv_err_no_memory": entry.get("nv_err", entry.get("nv_err_no_memory")),
            "checked_at": now,
            "error": None,
        }
    return results


def default_system_block(now: float) -> dict:
    return {
        "sampled_at": now,
        "mem_total": 0, "mem_available": 0, "swap_total": 0, "swap_free": 0,
        "psi": {
            "cpu": {"some_avg10": 0.0, "some_total": 0},
            "memory": {"some_avg10": 0.0, "full_avg10": 0.0, "some_total": 0},
            "io": {"some_avg10": 0.0, "some_total": 0},
        },
        "logs": {"rank0": {"errors": 0, "warns": 0}},
        "nv_err_no_memory_5m": {"rank0": 0},
    }


def build_fixture_system(fx_sys: dict, workers: dict, cfg: Config, now: float) -> dict:
    block = default_system_block(now)
    for key in ("mem_total", "mem_available", "swap_total", "swap_free", "psi"):
        if key in fx_sys:
            block[key] = fx_sys[key]
    block["logs"] = dict(fx_sys.get("logs") or block["logs"])
    block["nv_err_no_memory_5m"] = dict(fx_sys.get("nv_err_no_memory_5m") or block["nv_err_no_memory_5m"])
    block["sampled_at"] = now
    for idx, host in enumerate(cfg.workers, start=1):
        res = (workers or {}).get(host) or {}
        label = f"rank{idx}"
        if res.get("ok") and res.get("logs") is not None:
            block["logs"][label] = res["logs"]
        if res.get("ok") and res.get("nv_err_no_memory") is not None:
            block["nv_err_no_memory_5m"][label] = res["nv_err_no_memory"]
    return block


def normalize_fixture_clock(fx: dict, now: float) -> dict:
    base = {"ts": now, "source": "fixture", "stratum": 1, "ref_id": "TEST", "ref_name": "",
            "system_time_ms": 0.0, "last_offset_ms": 0.0, "rms_offset_ms": 0.0,
            "offset_ms": 0.0, "leap": "Normal", "ntp_synchronized": True, "error": None}
    base.update(fx or {})
    base["ts"] = now
    return base


def parse_fixture_probe_lines(lines: list, error: str | None) -> dict:
    if error:
        return {"latest": None, "error": error}
    return {"latest": _latest_probe_from_lines(lines or []), "error": None}


# ---------------------------------------------------------------------------
# Kvcache block building
# ---------------------------------------------------------------------------
def build_kvcache_block(cfg: Config, local_kv: dict, workers: dict, prev_history: list, docker: dict | None, now: float) -> tuple[dict, list]:
    quota_gib = resolve_quota_gib(cfg, docker)
    quota_bytes = quota_gib * GIB

    def make_node(host: str, count: int, nbytes: int, disk_total, disk_free, error=None) -> dict:
        if error:
            return {"host": host, "error": error}
        ratio = round(nbytes / float(quota_bytes), 6) if quota_bytes > 0 else None
        return {"host": host, "count": int(count), "bytes": int(nbytes), "ratio": ratio,
                "disk_total": disk_total, "disk_free": disk_free}

    nodes: dict = {}
    if local_kv.get("error"):
        nodes["rank0"] = {"host": cfg.host, "error": local_kv["error"]}
    else:
        nodes["rank0"] = make_node(cfg.host, local_kv.get("count", 0), local_kv.get("bytes", 0),
                                   local_kv.get("disk_total"), local_kv.get("disk_free"))
    for idx, host in enumerate(cfg.workers, start=1):
        label = f"rank{idx}"
        res = (workers or {}).get(host)
        if not res or not res.get("ok"):
            nodes[label] = {"host": host, "error": (res or {}).get("error") or "not_probed"}
            continue
        kv = res.get("kvcache") or {}
        disk = res.get("disk") or {}
        nodes[label] = make_node(res.get("host") or host, kv.get("count", 0), kv.get("bytes", 0),
                                 disk.get("total"), disk.get("free"))
    valid = [node for node in nodes.values() if node.get("ratio") is not None]
    max_ratio = max(node["ratio"] for node in valid) if valid else None
    max_bytes = max(node["bytes"] for node in valid) if valid else None
    history = []
    for entry in (prev_history or []):
        try:
            t_val, b_val = float(entry[0]), int(entry[1])
        except (TypeError, ValueError, IndexError):
            continue
        if now - t_val <= KVCACHE_HISTORY_S:
            history.append([t_val, b_val])
    if max_bytes is not None:
        history.append([now, int(max_bytes)])
    history.sort(key=lambda pair: pair[0])
    growth = None
    eta = None
    if len(history) >= 2:
        first_t, first_b = history[0]
        last_t, last_b = history[-1]
        span = last_t - first_t
        if span >= KVCACHE_MIN_GROWTH_SPAN_S:
            growth = round((last_b - first_b) / span * 3600.0, 1)
            if growth > 0:
                target = KVCACHE_ETA_TARGET_RATIO * quota_bytes
                if max_bytes is not None:
                    eta = round(max(0.0, (target - max_bytes) / growth), 2)
    block = {
        "sampled_at": now,
        "quota_gib": quota_gib,
        "quota_bytes": quota_bytes,
        "nodes": nodes,
        "max_ratio": max_ratio,
        "max_bytes": max_bytes,
        "growth_bytes_per_hour": growth,
        "eta_hours_to_80pct": eta,
        "eta_target_ratio": KVCACHE_ETA_TARGET_RATIO,
        "history_points": len(history),
    }
    return block, history


# ---------------------------------------------------------------------------
# State and file-writing helpers (backup + atomic replace / truncate rollback)
# ---------------------------------------------------------------------------
def fresh_state() -> dict:
    return {
        "v": SCHEMA_VERSION, "cycle": 0, "last_ts": None, "last_snapshot": None,
        "local_docker": None, "workers": {}, "kvcache": None, "kvcache_history": [],
        "system": None, "clock": None, "probe": {},
        "last_worker_ts": None, "last_system_ts": None, "last_probe_pull_ts": None,
        "recent_5xx": [], "queue_waiting_streak": 0, "intervals_1h": [],
    }


def load_state(path: str) -> tuple[dict, bool, bool]:
    """Return (state, existed, corrupt). Never deletes the old file."""
    if not os.path.exists(path):
        return fresh_state(), False, False
    try:
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
        if not isinstance(data, dict):
            raise ValueError("state root is not an object")
        merged = fresh_state()
        merged.update(data)
        return merged, True, False
    except (OSError, ValueError):
        return fresh_state(), True, True


def atomic_write_json(path: str, obj: dict) -> None:
    """Write via temp + fsync, keep a .bak of the previous file, replace atomically."""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, mode=0o700, exist_ok=True)
    tmp_path = f"{path}.tmp.{os.getpid()}"
    backup_path = path + ".bak"
    try:
        with open(tmp_path, "w", encoding="utf-8") as handle:
            json.dump(obj, handle, ensure_ascii=False, separators=(",", ":"))
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        if os.path.exists(path):
            shutil.copy2(path, backup_path)
        os.replace(tmp_path, path)
    except Exception:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except OSError:
            pass
        raise


def append_gz_line(path: str, record: dict) -> None:
    """Append one gzip member; on failure truncate back to the previous size (rollback)."""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, mode=0o700, exist_ok=True)
    line = (json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
    member = gzip.compress(line, compresslevel=6)
    old_size = os.path.getsize(path) if os.path.exists(path) else 0
    try:
        with open(path, "ab") as handle:
            handle.write(member)
            handle.flush()
            os.fsync(handle.fileno())
    except Exception:
        try:
            with open(path, "r+b") as handle:
                handle.truncate(old_size)
        except OSError:
            pass
        raise


def enforce_retention(cfg: Config, now: float) -> list:
    """Delete only our own old YYYY-MM-DD.jsonl.gz files (age or 200MB cap). Never touches foreign files."""
    removed: list = []
    obs_dir = cfg.observer_dir
    if not os.path.isdir(obs_dir):
        return removed
    today = datetime.fromtimestamp(now, timezone.utc).date()
    cutoff = today - timedelta(days=cfg.keep_days - 1)
    today_name = today.strftime("%Y-%m-%d") + ".jsonl.gz"
    own: list = []
    for name in os.listdir(obs_dir):
        match = SAMPLE_FILE_RE.match(name)
        if not match:
            continue
        path = os.path.join(obs_dir, name)
        try:
            if not os.path.isfile(path):
                continue
        except OSError:
            continue
        file_date = datetime.strptime(match.group(1), "%Y-%m-%d").date()
        if file_date < cutoff:
            try:
                os.remove(path)
                removed.append(name)
            except OSError:
                pass
            continue
        try:
            own.append((match.group(1), name, path, os.path.getsize(path)))
        except OSError:
            continue
    own.sort(key=lambda item: item[0])
    total = sum(item[3] for item in own)
    for _date, name, path, size in own:
        if total <= cfg.max_bytes:
            break
        if name == today_name:
            continue
        try:
            os.remove(path)
            total -= size
            removed.append(name)
        except OSError:
            pass
    return removed


# ---------------------------------------------------------------------------
# Alerts and evaluation
# ---------------------------------------------------------------------------
def add_alert(alerts: list, checks: dict, level: str, name: str, msg: str, check_key: str,
              detail: str | None = None) -> None:
    alert = {"level": level, "name": name, "msg": _truncate(msg, 240)}
    if detail is not None:
        alert["detail"] = _truncate(detail, 240)
    alerts.append(alert)
    if check_key in checks and LEVEL_ORDER[level] > LEVEL_ORDER[checks[check_key]]:
        checks[check_key] = level


def _increased(cur, prev) -> bool:
    return isinstance(cur, int) and isinstance(prev, int) and cur > prev


def add_restart_event(events: list, scope: str, host: str, reason: str, detail: dict) -> None:
    for event in events:
        if event.get("type") == "restart" and event.get("scope") == scope:
            if reason not in event["reasons"]:
                event["reasons"].append(reason)
            for key, value in detail.items():
                if value is not None:
                    event["detail"][key] = value
            return
    events.append({"type": "restart", "scope": scope, "host": host, "reasons": [reason],
                   "detail": {k: v for k, v in detail.items() if v is not None}})


def rank_label_for(cfg: Config, host: str) -> str:
    try:
        return f"rank{cfg.workers.index(host) + 1}"
    except ValueError:
        return host


def due(last_ts, interval: float, now: float, force: bool) -> bool:
    if force or last_ts is None:
        return True
    try:
        return (now - float(last_ts)) >= (interval - DUE_TOLERANCE_S)
    except (TypeError, ValueError):
        return True


def resolve_now(cfg: Config, fixture: dict | None) -> float:
    if cfg.now_override is not None:
        return float(cfg.now_override)
    if fixture is not None and fixture.get("now") is not None:
        return float(fixture["now"])
    return time.time()



def _boot_uptime_s() -> float | None:
    try:
        with open("/proc/uptime", "r", encoding="utf-8") as handle:
            return float(handle.read().split()[0])
    except (OSError, ValueError, IndexError):
        return None


def _parse_show_blocks(text: str) -> list:
    blocks: list = []
    current: dict = {}
    for raw in (text or "").splitlines():
        line = raw.strip()
        if not line:
            if current:
                blocks.append(current)
                current = {}
            continue
        if "=" in line:
            key, value = line.split("=", 1)
            current[key.strip()] = value.strip()
    if current:
        blocks.append(current)
    return blocks


def _systemctl_bin() -> str:
    return os.environ.get("OBSERVER_SYSTEMCTL_BIN", "systemctl")


def is_stack_starting(stack: dict | None) -> bool:
    if not isinstance(stack, dict):
        return False
    state = str(stack.get("state") or "unknown")
    if state == "active":
        return False
    state_age = stack.get("state_age_s")
    boot_uptime = stack.get("boot_uptime_s")
    if state in ("activating", "reloading") and state_age is None:
        return True
    if state in ("activating", "reloading") and float(state_age) <= STACK_START_GRACE_STATE_S:
        return True
    if boot_uptime is not None and float(boot_uptime) <= STACK_START_GRACE_BOOT_S and state != "active":
        # Bounded boot grace: only when the service state itself is recent or unknown.
        if state_age is None or float(state_age) <= STACK_START_GRACE_STATE_S:
            return True
    return False


def collect_stack_state_live() -> dict:
    service = os.environ.get("OBSERVER_STACK_SERVICE", "dsv41-route-a.service")
    uptime_s = _boot_uptime_s()
    result = {"state": "unknown", "sub_state": "", "state_age_s": None,
              "boot_uptime_s": uptime_s, "starting": False, "error": None}
    proc = run_cmd([
        _systemctl_bin(), "show", "-p", "ActiveState", "-p", "SubState",
        "-p", "StateChangeTimestampMonotonic", "-p", "ActiveEnterTimestampMonotonic", service,
    ], timeout=4)
    if proc.returncode != 0:
        result["error"] = _truncate(proc.stderr or "systemctl show failed", 120)
        return result
    props: dict = {}
    for line in (proc.stdout or "").splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            props[key.strip()] = value.strip()
    state = props.get("ActiveState") or "unknown"
    sub_state = props.get("SubState") or ""
    change_us = 0
    try:
        change_us = int(props.get("StateChangeTimestampMonotonic") or 0)
    except ValueError:
        change_us = 0
    state_age = None
    if change_us > 0:
        if uptime_s is not None:
            state_age = round(max(0.0, uptime_s - change_us / 1_000_000.0), 1)
        else:
            state_age = round(max(0.0, time.monotonic() - change_us / 1_000_000.0), 1)
    result.update({"state": state, "sub_state": sub_state, "state_age_s": state_age})
    result["starting"] = is_stack_starting(result)
    return result


def normalize_fixture_stack(fx_stack: dict | None) -> dict:
    base = {"state": "active", "sub_state": "running", "state_age_s": 0.0,
            "boot_uptime_s": 100000.0, "starting": False, "error": None}
    if isinstance(fx_stack, dict):
        base.update(fx_stack)
    if not isinstance(fx_stack, dict) or "starting" not in fx_stack:
        base["starting"] = is_stack_starting(base)
    return base


def collect_host_units_live() -> dict:
    result = {"entries": [], "error": None}
    proc = run_cmd([
        _systemctl_bin(), "list-units", "--all", "--plain", "--no-legend",
        "--state=activating,failed", "--no-pager",
    ], timeout=5)
    if proc.returncode != 0:
        result["error"] = _truncate(proc.stderr or "systemctl list-units failed", 120)
        return result
    units = []
    for line in (proc.stdout or "").splitlines():
        parts = line.split()
        if parts:
            units.append(parts[0])
    units = units[:40]
    if not units:
        return result
    show = run_cmd([
        _systemctl_bin(), "show", "-p", "Id", "-p", "ActiveState", "-p", "SubState",
        "-p", "NRestarts", "-p", "Result", *units,
    ], timeout=6)
    if show.returncode != 0:
        result["error"] = _truncate(show.stderr or "systemctl show units failed", 120)
        return result
    for block in _parse_show_blocks(show.stdout or ""):
        nrestarts = _int_or_none(block.get("NRestarts"))
        result["entries"].append({
            "unit": block.get("Id") or "?",
            "active_state": block.get("ActiveState") or "",
            "sub_state": block.get("SubState") or "",
            "nrestarts": nrestarts if nrestarts is not None else 0,
            "result": block.get("Result") or "",
        })
    return result


def normalize_fixture_host_units(fx_units) -> dict:
    if isinstance(fx_units, dict):
        return {"entries": list(fx_units.get("entries") or []), "error": fx_units.get("error")}
    if isinstance(fx_units, list):
        return {"entries": list(fx_units), "error": None}
    return {"entries": [], "error": None}


def _latest_mtime(directory: str, suffix: str) -> float | None:
    try:
        names = os.listdir(directory)
    except OSError:
        return None
    best = None
    for name in names:
        if not name.endswith(suffix):
            continue
        try:
            mtime = os.path.getmtime(os.path.join(directory, name))
        except OSError:
            continue
        if best is None or mtime > best:
            best = mtime
    return best


def collect_ops_live(cfg: Config, now: float) -> dict:
    ops: dict = {"failed_units": [], "timers": [], "recovery": None, "telemetry": []}
    uptime_s = _boot_uptime_s()
    failed_proc = run_cmd([_systemctl_bin(), "--failed", "--no-legend", "--plain", "--no-pager"], timeout=4)
    if failed_proc.returncode == 0:
        for line in (failed_proc.stdout or "").splitlines():
            parts = line.split()
            if parts:
                ops["failed_units"].append(parts[0])
    show = run_cmd([
        _systemctl_bin(), "show", "-p", "Id", "-p", "ActiveState", "-p", "UnitFileState",
        "-p", "LastTriggerUSecMonotonic", *TIMER_NAMES,
    ], timeout=5)
    blocks = {}
    if show.returncode == 0:
        for block in _parse_show_blocks(show.stdout or ""):
            if block.get("Id"):
                blocks[block["Id"]] = block
    for timer in TIMER_NAMES:
        max_age = TIMER_MAX_AGE_S.get(timer, TIMER_DEFAULT_MAX_AGE_S)
        block = blocks.get(timer)
        entry = {"name": timer, "missing": block is None,
                 "active_state": "", "unit_file_state": "", "last_trigger_age_s": None,
                 "never_triggered": False, "max_age_s": max_age}
        if block is not None:
            entry["active_state"] = block.get("ActiveState") or ""
            entry["unit_file_state"] = block.get("UnitFileState") or ""
            try:
                last_us = int(block.get("LastTriggerUSecMonotonic") or 0)
            except ValueError:
                last_us = 0
            if last_us > 0:
                if uptime_s is not None:
                    entry["last_trigger_age_s"] = round(max(0.0, uptime_s - last_us / 1_000_000.0), 1)
                else:
                    entry["last_trigger_age_s"] = round(max(0.0, time.monotonic() - last_us / 1_000_000.0), 1)
            elif uptime_s is not None and uptime_s > max_age:
                entry["never_triggered"] = True
        ops["timers"].append(entry)

    rec_path = os.environ.get("OBSERVER_RECOVERY_STATE", os.path.join(cfg.state_dir, "recovery.json"))
    if os.path.isfile(rec_path):
        try:
            with open(rec_path, "r", encoding="utf-8") as handle:
                doc = json.load(handle)
            if isinstance(doc, dict):
                hb = doc.get("last_heartbeat_epoch") or doc.get("updated_epoch") or 0
                try:
                    hb = int(hb)
                except (TypeError, ValueError):
                    hb = 0
                age = round(max(0.0, now - hb), 1) if hb > 0 else None
                inconsistent = []
                if int(doc.get("last_action_ts") or 0) == 0:
                    if str(doc.get("last_action_kind") or ""):
                        inconsistent.append("last_action_kind")
                    if int(doc.get("last_restart_epoch") or 0) > 0:
                        inconsistent.append("last_restart_epoch")
                    if int(doc.get("last_rollback_epoch") or 0) > 0:
                        inconsistent.append("last_rollback_epoch")
                ops["recovery"] = {"present": True, "phase": str(doc.get("phase") or "UNKNOWN"),
                                   "heartbeat_age_s": age, "inconsistent": inconsistent}
            else:
                ops["recovery"] = {"present": True, "phase": "UNKNOWN", "heartbeat_age_s": None,
                                   "inconsistent": [], "error": "not-a-json-object"}
        except (OSError, ValueError) as exc:
            ops["recovery"] = {"present": True, "phase": "UNKNOWN", "heartbeat_age_s": None,
                               "inconsistent": [], "error": _truncate(str(exc), 100)}
    else:
        ops["recovery"] = {"present": False, "phase": "MISSING", "heartbeat_age_s": None,
                           "inconsistent": []}

    for name, directory, suffix, max_age in TELEMETRY_STREAMS:
        full = os.path.join(cfg.state_dir, directory)
        mtime = _latest_mtime(full, suffix)
        if mtime is None:
            ops["telemetry"].append({"name": name, "present": False, "age_s": None, "max_age_s": max_age})
        else:
            ops["telemetry"].append({"name": name, "present": True,
                                     "age_s": round(max(0.0, now - mtime), 1), "max_age_s": max_age})
    return ops


def build_fixture_ops(fx_ops) -> dict:
    if not isinstance(fx_ops, dict):
        return {"failed_units": [], "timers": [], "recovery": None, "telemetry": []}
    ops: dict = {"failed_units": list(fx_ops.get("failed_units") or []),
                 "timers": list(fx_ops.get("timers") or []),
                 "recovery": fx_ops.get("recovery"),
                 "telemetry": list(fx_ops.get("telemetry") or [])}
    if isinstance(ops["recovery"], dict):
        rec = dict(ops["recovery"])
        rec.setdefault("present", True)
        rec.setdefault("phase", "HEALTHY")
        rec.setdefault("inconsistent", [])
        ops["recovery"] = rec
    for timer in ops["timers"]:
        if isinstance(timer, dict) and "name" in timer:
            timer.setdefault("max_age_s", TIMER_MAX_AGE_S.get(str(timer.get("name")), TIMER_DEFAULT_MAX_AGE_S))
    telemetry = []
    for entry in ops["telemetry"]:
        if isinstance(entry, dict):
            item = dict(entry)
            item.setdefault("present", True)
            item.setdefault("max_age_s", 300.0)
            telemetry.append(item)
    ops["telemetry"] = telemetry
    return ops


def evaluate_alerts(cfg: Config, state: dict, now: float, *, health: dict, metrics_res: dict,
                    snapshot: dict | None, missing: list, parse_errors: int, delta: dict | None,
                    prev_snapshot: dict | None, docker: dict, sys_fresh: dict | None,
                    events: list, prev_clock: dict | None = None,
                    stack: dict | None = None, host_units: dict | None = None,
                    ops: dict | None = None) -> tuple[list, dict, dict, dict]:
    alerts: list = []
    checks = {key: "PASS" for key in CHECK_KEYS}
    extra: dict = {}
    starting = is_stack_starting(stack)
    start_prefix = "stack starting: " if starting else ""

    # health
    if health.get("error") or int(health.get("code", 0)) != 200:
        add_alert(alerts, checks, "WARN" if starting else "FAIL", "health",
                  f"{start_prefix}health HTTP {health.get('code')} error={health.get('error')}", "health")
    elif not health.get("body_valid") or not health.get("status"):
        add_alert(alerts, checks, "WARN", "health_body", "health 200 but status missing/invalid JSON", "health")

    # metrics
    if int(metrics_res.get("code", 0)) != 200:
        add_alert(alerts, checks, "WARN" if starting else "FAIL", "metrics",
                  f"{start_prefix}metrics HTTP {metrics_res.get('code')} auth={metrics_res.get('auth')} error={metrics_res.get('error')}", "metrics")
    elif snapshot is None or missing:
        add_alert(alerts, checks, "WARN" if starting else "FAIL", "metrics_missing",
                  f"{start_prefix}missing required series: " + ",".join(missing), "metrics")
    elif parse_errors > 0:
        add_alert(alerts, checks, "WARN", "metrics_parse", f"metrics text parse errors={parse_errors}", "metrics")
    if snapshot is not None and _bucket_schema_changed(prev_snapshot, snapshot):
        add_alert(alerts, checks, "WARN", "metrics_schema", "histogram bucket edges changed vs previous sample", "metrics")

    # 5xx rolling window
    ring = []
    for entry in (state.get("recent_5xx") or []):
        try:
            if now - float(entry[0]) <= S5XX_WINDOW_S + 1.0:
                ring.append([float(entry[0]), int(entry[1]), int(entry[2])])
        except (TypeError, ValueError, IndexError):
            continue
    if delta is not None and not delta.get("no_baseline"):
        ring.append([now, int(delta.get("s5xx", 0)), int(delta.get("requests", 0))])
    state["recent_5xx"] = ring
    s5xx_5m = sum(entry[1] for entry in ring)
    total_5m = sum(entry[2] for entry in ring)
    rate_5m = (s5xx_5m / float(total_5m)) if total_5m > 0 else 0.0
    if s5xx_5m > 0:
        if rate_5m > ERROR_RATE_FAIL_RATIO:
            add_alert(alerts, checks, "FAIL", "http_error_rate",
                      f"{s5xx_5m} 5xx / {total_5m} replies in 5m = {rate_5m * 100:.2f}% > {ERROR_RATE_FAIL_RATIO * 100:.1f}%", "http_5xx")
        else:
            add_alert(alerts, checks, "WARN", "http_5xx", f"{s5xx_5m} 5xx in 5m (rate={rate_5m * 100:.2f}%)", "http_5xx")
    extra["s5xx_5m"] = s5xx_5m
    extra["total_5m"] = total_5m
    extra["rate_5m"] = round(rate_5m, 6)

    # queue streak
    waiting = None
    if snapshot is not None:
        waiting = int(snapshot["gauges"]["requests_waiting"])
    streak = int(state.get("queue_waiting_streak", 0) or 0)
    if waiting is not None:
        streak = streak + 1 if waiting > 0 else 0
    state["queue_waiting_streak"] = streak
    if waiting is not None and streak >= QUEUE_WAITING_STREAK_WARN:
        add_alert(alerts, checks, "WARN", "queue_waiting",
                  f"requests_waiting>0 for {streak} consecutive samples (waiting={waiting})", "queue")
    extra["waiting"] = waiting
    extra["streak"] = streak

    # TTFT baseline and cache hit ratio (rolling 1h)
    intervals = []
    for entry in (state.get("intervals_1h") or []):
        try:
            if now - float(entry.get("t", 0)) <= BASELINE_WINDOW_S:
                intervals.append(entry)
        except (TypeError, ValueError):
            continue
    extra["ttft"] = {}
    extra["cache"] = {}
    if delta is not None and not delta.get("no_baseline"):
        base_agg = aggregate_intervals(intervals)
        cur_ttft = delta.get("ttft") or {}
        cur_count = int(cur_ttft.get("count", 0))
        cur_p95 = cur_ttft.get("p95")
        base_p95 = base_agg["pct"].get("p95")
        base_count = base_agg["count"]
        extra["ttft"] = {
            "interval_p95_ms": round(cur_p95 * 1000.0, 1) if cur_p95 is not None else None,
            "baseline_p95_ms": round(base_p95 * 1000.0, 1) if base_p95 is not None else None,
            "interval_count": cur_count,
            "baseline_count": base_count,
        }
        if (cur_count >= TTFT_MIN_INTERVAL_SAMPLES and base_count >= TTFT_MIN_BASELINE_SAMPLES
                and base_p95 is not None and base_p95 > 0 and cur_p95 is not None
                and cur_p95 > TTFT_SPIKE_FACTOR * base_p95):
            add_alert(alerts, checks, "WARN", "ttft_p95_spike",
                      f"TTFT P95 {cur_p95 * 1000:.0f}ms > {TTFT_SPIKE_FACTOR:.1f}x 1h baseline {base_p95 * 1000:.0f}ms (n={cur_count})",
                      "ttft_p95")
        prompt_d = int(delta.get("prompt_tokens", 0))
        cached_d = int(delta.get("cached_tokens", 0))
        cur_ratio = delta.get("cache_hit_ratio")
        base_prompt = base_agg["prompt"]
        base_ratio = (base_agg["cached"] / float(base_prompt)) if base_prompt > 0 else None
        extra["cache"] = {
            "interval_ratio": cur_ratio,
            "baseline_ratio": round(base_ratio, 6) if base_ratio is not None else None,
            "interval_prompt_tokens": prompt_d,
        }
        if (cur_ratio is not None and base_ratio is not None
                and prompt_d >= CACHE_MIN_PROMPT_DELTA and base_prompt >= CACHE_MIN_BASELINE_PROMPT):
            drop = base_ratio - cur_ratio
            if drop >= CACHE_DROP_ABS or (base_ratio >= CACHE_DROP_REL_MIN_BASE and cur_ratio < base_ratio * CACHE_DROP_REL_FACTOR):
                add_alert(alerts, checks, "WARN", "cache_hit_drop",
                          f"prompt cache hit {base_ratio * 100:.1f}% -> {cur_ratio * 100:.1f}% (prompt_tokens={prompt_d})", "cache_hit")
        entry = {
            "t": now,
            "tb": delta.get("_ttft_buckets") or {},
            "tc": cur_count,
            "ts": round(float(cur_ttft.get("sum", 0.0)), 6),
            "p": prompt_d,
            "c": cached_d,
        }
        intervals.append(entry)
        intervals = intervals[-MAX_INTERVALS:]
    state["intervals_1h"] = intervals

    # local container and workers
    if docker.get("error"):
        add_alert(alerts, checks, "WARN", "docker_unavailable", f"local docker inspect failed: {_truncate(docker.get('error'), 100)}", "containers")
    elif docker.get("state") != "running":
        add_alert(alerts, checks, "WARN" if starting else "FAIL", "container_not_running",
                  f"{start_prefix}local container {cfg.container} state={docker.get('state')}", "containers")
    workers_state = state.get("workers") or {}
    for host in cfg.workers:
        res = workers_state.get(host)
        if res is None:
            add_alert(alerts, checks, "WARN", "worker_probe_failed", f"{host}: no probe data", "workers")
            continue
        if not res.get("ok"):
            add_alert(alerts, checks, "WARN", "worker_probe_failed", f"{host}: {_truncate(res.get('error'), 110)}", "workers")
            continue
        container_state = res.get("container_state")
        if container_state in ("unknown", "", None):
            add_alert(alerts, checks, "WARN", "worker_probe_failed", f"{host}: container state unknown", "workers")
        elif container_state != "running":
            add_alert(alerts, checks, "WARN" if starting else "FAIL", "container_not_running",
                      f"{start_prefix}{host} container state={container_state}", "containers")

    restart_events = [event for event in events if event.get("type") == "restart"]
    if restart_events:
        desc = "; ".join(f"{event.get('scope')}:{'+'.join(event.get('reasons', []))}" for event in restart_events[:4])
        add_alert(alerts, checks, "WARN", "restart", f"restart detected: {desc}", "containers")

    # kvcache
    kv_block = state.get("kvcache")
    extra["kvcache"] = {}
    if kv_block:
        max_ratio = kv_block.get("max_ratio")
        eta = kv_block.get("eta_hours_to_80pct")
        extra["kvcache"] = {"max_ratio": max_ratio, "eta_hours": eta,
                            "quota_gib": kv_block.get("quota_gib"),
                            "growth_bytes_per_hour": kv_block.get("growth_bytes_per_hour")}
        if max_ratio is None:
            add_alert(alerts, checks, "WARN", "kvcache_unavailable", "no valid kvcache node samples", "kvcache")
        else:
            if max_ratio > KVCACHE_FAIL_RATIO:
                add_alert(alerts, checks, "FAIL", "kvcache_usage",
                          f"kvcache max ratio {max_ratio * 100:.1f}% > {KVCACHE_FAIL_RATIO * 100:.0f}%", "kvcache")
            elif max_ratio > KVCACHE_WARN_RATIO:
                add_alert(alerts, checks, "WARN", "kvcache_usage",
                          f"kvcache max ratio {max_ratio * 100:.1f}% > {KVCACHE_WARN_RATIO * 100:.0f}%", "kvcache")
        if eta is not None and eta < KVCACHE_ETA_WARN_HOURS:
            add_alert(alerts, checks, "WARN", "kvcache_eta",
                      f"kvcache ETA to 80% {eta:.1f}h < {KVCACHE_ETA_WARN_HOURS:.0f}h (growth={kv_block.get('growth_bytes_per_hour')} B/h)", "kvcache")
        nodes = kv_block.get("nodes") or {}
        if nodes.get("rank0", {}).get("error") and max_ratio is not None:
            add_alert(alerts, checks, "WARN", "kvcache_local_error", f"rank0 kvcache: {_truncate(nodes['rank0']['error'], 100)}", "kvcache")

    # clock (stored most recent 5min sample; evaluated every cycle)
    clock = state.get("clock")
    clock_info = {}
    if clock:
        for level, name, msg in evaluate_clock(clock):
            add_alert(alerts, checks, level, name, msg, "clock")
        if prev_clock and prev_clock.get("error") is None and clock.get("error") is None:
            changes = []
            for key in ("stratum", "ref_id", "ref_name", "ntp_synchronized"):
                old, new = prev_clock.get(key), clock.get(key)
                if old != new:
                    changes.append(f"{key}:{old}->{new}")
            if changes:
                add_alert(alerts, checks, "WARN", "clock_change",
                          "clock state changed since previous 5min sample: " + ",".join(changes), "clock")
        clock_info = {
            "stratum": clock.get("stratum"), "offset_ms": clock.get("offset_ms"),
            "ref_id": clock.get("ref_id"), "ref_name": clock.get("ref_name"),
            "system_time_ms": clock.get("system_time_ms"),
            "last_offset_ms": clock.get("last_offset_ms"),
            "rms_offset_ms": clock.get("rms_offset_ms"),
            "leap": clock.get("leap"), "ntp_synchronized": clock.get("ntp_synchronized"),
            "sampled_at": clock.get("ts"),
        }
    extra["clock"] = clock_info

    # log error/warn + NV_ERR deltas only on fresh 5min samples
    if sys_fresh is not None:
        logs = sys_fresh.get("logs") or {}
        err_total = sum(int(v.get("errors") or 0) for v in logs.values() if isinstance(v, dict))
        warn_total = sum(int(v.get("warns") or 0) for v in logs.values() if isinstance(v, dict))
        if err_total > 0:
            add_alert(alerts, checks, "WARN", "log_error_increment", f"log error lines in last 5m: {err_total}", "logs")
        if warn_total > 0:
            add_alert(alerts, checks, "WARN", "log_warn_increment", f"log warn lines in last 5m: {warn_total}", "logs")
        nv = sys_fresh.get("nv_err_no_memory_5m") or {}
        nv_total = sum(int(v or 0) for v in nv.values() if isinstance(v, (int, float)))
        nv_parts = []
        for nv_key in sorted(nv.keys(), key=str):
            nv_val = nv.get(nv_key)
            if not isinstance(nv_val, (int, float)):
                continue
            nv_label = str(nv_key)
            if not nv_label.startswith("rank"):
                nv_label = rank_label_for(cfg, nv_label)
            nv_parts.append(f"{nv_label}={int(nv_val)}")
        nv_detail = " ".join(nv_parts)
        if nv_total > 0:
            add_alert(alerts, checks, "WARN", "nv_err_no_memory",
                      f"NV_ERR_NO_MEMORY lines in last 5m: {nv_total} [{nv_detail or 'rank detail unavailable'}; known FE boot-load SKU phenomenon, not OOM unless Xid/OOMKilled]",
                      "nv_err", detail=nv_detail)

    # rank3 external probe
    ps = state.get("probe") or {}
    probe_info = summarize_probe_state(ps, now)
    if ps.get("pull_error"):
        add_alert(alerts, checks, "WARN", "probe_pull_failed", f"rank3 probe pull failed: {_truncate(ps.get('pull_error'), 110)}", "probe")
    last_probe = ps.get("last")
    if not last_probe or last_probe.get("ts") is None:
        add_alert(alerts, checks, "WARN", "probe_missing", "no rank3 external probe sample received", "probe")
    else:
        age = max(0.0, now - float(last_probe["ts"]))
        probe_info["age_s"] = round(age, 1)
        if age > PROBE_STALE_S:
            add_alert(alerts, checks, "WARN", "probe_stale",
                      f"rank3 probe stale {age:.0f}s > {PROBE_STALE_S:.0f}s (last level={last_probe.get('level')})", "probe")
        elif last_probe.get("level") == "FAIL":
            add_alert(alerts, checks, "FAIL", "probe_fail",
                      f"rank3 probe FAIL: health={last_probe.get('health_code')}/{last_probe.get('health_status')} models={last_probe.get('models_code')}", "probe")
        elif last_probe.get("level") == "WARN":
            add_alert(alerts, checks, "WARN", "probe_warn",
                      f"rank3 probe WARN: health={last_probe.get('health_code')}/{last_probe.get('health_status')} models={last_probe.get('models_code')}", "probe")
    extra["probe"] = probe_info
    extra["stack"] = {"state": (stack or {}).get("state"), "sub_state": (stack or {}).get("sub_state"),
                      "state_age_s": (stack or {}).get("state_age_s"),
                      "boot_uptime_s": (stack or {}).get("boot_uptime_s"), "starting": starting}

    # Host systemd units in activating/failed loops (e.g. OEM VNC/agent units).
    units_block = host_units or {}
    loop_units = []
    for entry in units_block.get("entries") or []:
        if not isinstance(entry, dict):
            continue
        nrestarts = entry.get("nrestarts")
        if not isinstance(nrestarts, (int, float)):
            continue
        active_state = entry.get("active_state")
        sub_state = entry.get("sub_state")
        if ((active_state == "activating" and sub_state == "auto-restart" and nrestarts >= HOST_RESTART_LOOP_WARN)
                or nrestarts >= HOST_RESTART_LOOP_HARD):
            loop_units.append(f"{entry.get('unit') or '?'}(NRestarts={int(nrestarts)})")
    if loop_units:
        add_alert(alerts, checks, "WARN", "unit_restart_loop",
                  "systemd units in restart loop: " + ", ".join(loop_units[:8]), "ops",
                  detail=";".join(loop_units[:8]))
    extra["host_units"] = {"entries": len(units_block.get("entries") or []),
                           "loop_units": loop_units[:8],
                           "error": units_block.get("error")}

    # Ops liveness: failed units, timers, recovery controller heartbeat, telemetry freshness.
    ops_block = ops or {}
    ops_summary: dict = {}
    failed_units = [str(u) for u in (ops_block.get("failed_units") or []) if str(u)]
    ops_summary["failed_units"] = failed_units[:12]
    if failed_units:
        add_alert(alerts, checks, "WARN", "ops_failed_units",
                  "failed systemd units: " + ", ".join(failed_units[:8]), "ops")
    bad_timers = []
    for entry in ops_block.get("timers") or []:
        if not isinstance(entry, dict):
            continue
        name = str(entry.get("name") or entry.get("unit") or "?")
        reasons = []
        if entry.get("missing"):
            reasons.append("missing")
        active_state = entry.get("active_state")
        if active_state and active_state != "active":
            reasons.append(f"state={active_state}")
        unit_file_state = entry.get("unit_file_state")
        if unit_file_state and unit_file_state not in ("enabled", "static", "enabled-runtime"):
            reasons.append(f"enabled={unit_file_state}")
        max_age = entry.get("max_age_s", TIMER_MAX_AGE_S.get(name, TIMER_DEFAULT_MAX_AGE_S))
        age = entry.get("last_trigger_age_s")
        if entry.get("never_triggered"):
            reasons.append("never_triggered")
        elif isinstance(age, (int, float)) and isinstance(max_age, (int, float)) and age > max_age:
            reasons.append(f"age={age:.0f}s>{max_age:.0f}s")
        if reasons:
            bad_timers.append(f"{name}({','.join(reasons)})")
    ops_summary["bad_timers"] = bad_timers[:12]
    if bad_timers:
        add_alert(alerts, checks, "WARN", "ops_timer",
                  "timer liveness: " + ", ".join(bad_timers[:6]), "ops",
                  detail=";".join(bad_timers[:6]))
    recovery = ops_block.get("recovery")
    if isinstance(recovery, dict):
        ops_summary["recovery"] = recovery
        if not recovery.get("present", True):
            add_alert(alerts, checks, "WARN", "recovery_state_missing",
                      "recovery controller state/recovery.json missing", "ops")
        else:
            hb_age = recovery.get("heartbeat_age_s")
            phase = recovery.get("phase", "UNKNOWN")
            if isinstance(hb_age, (int, float)) and hb_age > RECOVERY_HEARTBEAT_MAX_AGE_S:
                add_alert(alerts, checks, "WARN", "recovery_controller_stale",
                          f"recovery controller heartbeat stale {hb_age:.0f}s > {RECOVERY_HEARTBEAT_MAX_AGE_S:.0f}s (phase={phase})",
                          "ops")
            inconsistent = recovery.get("inconsistent") or []
            if inconsistent:
                add_alert(alerts, checks, "WARN", "recovery_state_inconsistent",
                          "recovery.json last_action_ts=0 but " + ",".join(str(x) for x in inconsistent) + " set",
                          "ops")
    stale_telemetry = []
    for entry in ops_block.get("telemetry") or []:
        if not isinstance(entry, dict):
            continue
        name = str(entry.get("name") or "?")
        max_age = entry.get("max_age_s", 300.0)
        age = entry.get("age_s")
        if not entry.get("present", True):
            stale_telemetry.append(f"{name}(missing)")
        elif isinstance(age, (int, float)) and isinstance(max_age, (int, float)) and age > max_age:
            stale_telemetry.append(f"{name}(age={age:.0f}s>{max_age:.0f}s)")
    ops_summary["telemetry"] = ops_block.get("telemetry") or []
    ops_summary["stale_telemetry"] = stale_telemetry
    if stale_telemetry:
        add_alert(alerts, checks, "WARN", "ops_telemetry_stale",
                  "telemetry freshness: " + ", ".join(stale_telemetry[:6]), "ops",
                  detail=";".join(stale_telemetry[:6]))
    extra["ops"] = ops_summary
    return alerts, checks, extra, clock_info


# ---------------------------------------------------------------------------
# One observation cycle
# ---------------------------------------------------------------------------
def strip_private(delta: dict | None) -> dict | None:
    if delta is None:
        return None
    return {k: v for k, v in delta.items() if not k.startswith("_")}


def run_cycle(cfg: Config, fixture: dict | None = None, write: bool = True, force_collect: bool = False) -> dict:
    now = resolve_now(cfg, fixture)
    iso = format_iso(now)
    state_path = os.path.join(cfg.observer_dir, "state.json")
    status_path = os.path.join(cfg.state_dir, "observer-status.json")
    state, _existed, corrupt = load_state(state_path)
    events: list = []
    alerts: list = []
    checks = {key: "PASS" for key in CHECK_KEYS}
    if corrupt:
        add_alert(alerts, checks, "WARN", "state_corrupt", "state.json unreadable; started fresh (old file kept as .bak on write)", "state")

    due_system = due(state.get("last_system_ts"), SYSTEM_SAMPLE_INTERVAL_S, now, force_collect)
    due_worker = due(state.get("last_worker_ts"), WORKER_PROBE_INTERVAL_S, now, force_collect)
    due_probe = due(state.get("last_probe_pull_ts"), PROBE_PULL_INTERVAL_S, now, force_collect)
    due_worker_probe = due_worker or due_system

    # 0) route-a service start state (cold-start grace detection)
    if fixture is not None:
        stack = normalize_fixture_stack(
            fixture.get("stack") if fixture.get("stack") is not None else fixture.get("service")
        )
    else:
        stack = collect_stack_state_live()

    # 1) health + metrics (always fresh)
    if fixture is not None:
        health = normalize_fixture_health(fixture.get("health") or {})
        metrics_res = fixture_metrics(fixture.get("metrics") or {}, cfg.key_file)
    else:
        health = collect_health_live(cfg)
        metrics_res = collect_metrics_live(cfg)

    snapshot = None
    missing: list = []
    parse_errors = 0
    if int(metrics_res.get("code", 0)) == 200 and metrics_res.get("text"):
        parsed = parse_prometheus(metrics_res["text"])
        parse_errors = parsed["parse_errors"]
        snapshot, missing = extract_snapshot(parsed)
    prev_snapshot = state.get("last_snapshot")

    # 2) local docker every cycle (cheap)
    if fixture is not None:
        docker = normalize_fixture_docker(fixture.get("docker") or {}, now)
    else:
        docker = collect_local_docker_live(cfg)
    prev_local = state.get("local_docker") or {}
    if docker and not docker.get("error") and _increased(docker.get("restart_count"), prev_local.get("restart_count")):
        add_restart_event(events, "local", cfg.host, "docker_restart_count", {
            "restart_count": docker.get("restart_count"),
            "docker_started_at": docker.get("started_at"),
            "uptime_seconds": uptime_from_started(docker.get("started_at"), now),
        })

    # 3) delta + counter rollback detection
    delta = None
    rollback_reasons: list = []
    if snapshot is not None:
        if prev_snapshot is not None:
            rollback, rollback_reasons = detect_rollback(prev_snapshot, snapshot)
            if rollback:
                add_restart_event(events, "local", cfg.host, "counter_rollback", {
                    "counters": rollback_reasons,
                    "docker_started_at": docker.get("started_at") if docker and not docker.get("error") else None,
                    "docker_restart_count": docker.get("restart_count") if docker and not docker.get("error") else None,
                    "uptime_seconds": uptime_from_started(docker.get("started_at") if docker else None, now),
                })
            delta = compute_delta(prev_snapshot, snapshot, rollback, state.get("last_ts"), now)
        else:
            delta = compute_delta(None, snapshot, False, None, now)

    # 4) worker + kvcache probe (every 2min; also at 5min marks to align log/NV windows)
    fresh_workers = None
    if due_worker_probe:
        if fixture is not None:
            fresh_local_kv = normalize_fixture_local_kv(fixture, docker, now)
            fresh_workers = build_fixture_workers(fixture, cfg, now)
        else:
            fresh_local_kv = collect_local_kvcache_live(cfg)
            fresh_workers = collect_workers_live(cfg, now, want_logs=due_system)
        prev_workers = state.get("workers") or {}
        for host, res in fresh_workers.items():
            prev = prev_workers.get(host) or {}
            if res.get("ok") and prev.get("ok") and _increased(res.get("restart_count"), prev.get("restart_count")):
                add_restart_event(events, rank_label_for(cfg, host), host, "worker_docker_restart_count", {
                    "restart_count": res.get("restart_count"),
                    "docker_started_at": res.get("started_at"),
                    "uptime_seconds": uptime_from_started(res.get("started_at"), now),
                })
        kv_block, history = build_kvcache_block(
            cfg, fresh_local_kv, fresh_workers, state.get("kvcache_history") or [], docker, now,
        )
        state["kvcache"] = kv_block
        state["kvcache_history"] = history
        state["workers"] = fresh_workers
        state["last_worker_ts"] = now

    # 5) system / clock / host units / ops liveness (every 5min)
    sys_fresh = None
    prev_clock = state.get("clock")
    if due_system:
        if fixture is not None:
            sys_fresh = build_fixture_system(fixture.get("system") or {}, fresh_workers if due_worker_probe else (state.get("workers") or {}), cfg, now)
            clock_block = normalize_fixture_clock(fixture.get("clock") or {}, now)
            host_units = normalize_fixture_host_units(fixture.get("host_units"))
            ops_block = build_fixture_ops(fixture.get("ops"))
        else:
            sys_fresh = collect_system_live(cfg, fresh_workers if due_worker_probe else (state.get("workers") or {}), now)
            clock_block = collect_clock_live(cfg, now)
            host_units = collect_host_units_live()
            ops_block = collect_ops_live(cfg, now)
        state["system"] = sys_fresh
        state["clock"] = clock_block
        state["host_units"] = host_units
        state["ops"] = ops_block
        state["last_system_ts"] = now
    host_units = state.get("host_units") or {"entries": [], "error": None}
    ops_block = state.get("ops") or {"failed_units": [], "timers": [], "recovery": None, "telemetry": []}

    # 6) rank3 probe pull (every 2min)
    probe_sample_block = None
    if due_probe:
        if fixture is not None:
            pull = parse_fixture_probe_lines(fixture.get("probe_lines") or [], fixture.get("probe_error"))
        else:
            pull = collect_probe_pull_live(cfg, now)
        ps = state.get("probe") or {}
        if pull.get("latest") is not None:
            ps["last"] = pull["latest"]
            ps["last_ts"] = pull["latest"].get("ts")
        ps["pulled_at"] = now
        ps["pull_error"] = pull.get("error")
        state["probe"] = ps
        if pull.get("error"):
            # Retry a failed pull after PROBE_RETRY_INTERVAL_S (60s), not the full 120s interval.
            state["last_probe_pull_ts"] = now - (PROBE_PULL_INTERVAL_S - PROBE_RETRY_INTERVAL_S)
        else:
            state["last_probe_pull_ts"] = now
        probe_sample_block = summarize_probe_state(ps, now)

    # 7) evaluate alerts
    eval_alerts, eval_checks, extra, clock_info = evaluate_alerts(
        cfg, state, now, health=health, metrics_res=metrics_res, snapshot=snapshot,
        missing=missing, parse_errors=parse_errors, delta=delta, prev_snapshot=prev_snapshot,
        docker=docker, sys_fresh=sys_fresh, events=events, prev_clock=prev_clock,
        stack=stack, host_units=host_units, ops=ops_block,
    )
    alerts = alerts + eval_alerts
    for key, val in eval_checks.items():
        if LEVEL_ORDER[val] > LEVEL_ORDER[checks[key]]:
            checks[key] = val
    level = "PASS"
    for alert in alerts:
        if LEVEL_ORDER[alert["level"]] > LEVEL_ORDER[level]:
            level = alert["level"]
    exit_code = EXIT_CODES[level]

    # 8) build sample record
    record = {
        "v": SCHEMA_VERSION, "ts": round(now, 3), "iso": iso, "host": cfg.host, "level": level,
        "health": health, "metrics_ok": snapshot is not None,
    }
    if snapshot is not None:
        record["m"] = snapshot
    if delta is not None:
        record["delta"] = strip_private(delta)
    if snapshot is not None:
        record["queue"] = {"waiting_streak": int(state.get("queue_waiting_streak", 0) or 0)}
    if due_worker_probe and state.get("kvcache") is not None:
        record["kv"] = state["kvcache"]
    if due_system and sys_fresh is not None:
        sys_for_sample = copy.deepcopy(sys_fresh)
        sys_for_sample["clock"] = clock_info if clock_info else {"stratum": None}
        record["sys"] = sys_for_sample
    if due_probe and probe_sample_block is not None:
        record["probe"] = probe_sample_block
    if extra.get("stack") and (extra["stack"].get("starting") or extra["stack"].get("state") not in (None, "active")):
        record["stack"] = extra["stack"]
    if due_system and extra.get("ops") is not None:
        record["ops"] = extra["ops"]
    if events:
        record["events"] = events
    record["alerts"] = alerts

    # 9) state update
    if snapshot is not None:
        state["last_snapshot"] = snapshot
    state["last_ts"] = now
    state["cycle"] = int(state.get("cycle", 0)) + 1
    state["local_docker"] = docker
    state["level"] = level

    summary = {
        "health_code": health.get("code"),
        "health_status": health.get("status"),
        "metrics_auth": metrics_res.get("auth"),
        "requests_delta": delta.get("requests") if isinstance(delta, dict) else None,
        "s5xx_5m": extra.get("s5xx_5m"),
        "total_5m": extra.get("total_5m"),
        "err_rate_5m": extra.get("rate_5m"),
        "requests_waiting": extra.get("waiting"),
        "waiting_streak": extra.get("streak"),
        "ttft": extra.get("ttft"),
        "cache": extra.get("cache"),
        "kvcache": extra.get("kvcache"),
        "probe": extra.get("probe"),
        "clock": clock_info,
        "local_container_state": docker.get("state") if docker else None,
        "local_restart_count": docker.get("restart_count") if docker else None,
        "workers_ok": sum(1 for res in (state.get("workers") or {}).values() if res.get("ok")),
        "workers_total": len(cfg.workers),
        "workers_due": due_worker_probe,
        "system_due": due_system,
        "probe_due": due_probe,
        "stack": extra.get("stack"),
        "ops": extra.get("ops"),
        "host_units": extra.get("host_units"),
    }

    sample_file = None
    retention_removed: list = []
    if write:
        day = format_day(now)
        sample_path = os.path.join(cfg.observer_dir, day + ".jsonl.gz")
        append_gz_line(sample_path, record)
        retention_removed = enforce_retention(cfg, now)
        sample_file = sample_path
        atomic_write_json(state_path, state)
        status = {
            "v": SCHEMA_VERSION, "updated_at": iso, "ts": round(now, 3), "host": cfg.host,
            "level": level, "exit_code": exit_code, "alerts": alerts, "checks": checks,
            "summary": summary, "retention_removed": retention_removed,
            "sample_file": sample_path, "state_file": state_path,
        }
        atomic_write_json(status_path, status)
    else:
        status = {
            "v": SCHEMA_VERSION, "updated_at": iso, "ts": round(now, 3), "host": cfg.host,
            "level": level, "exit_code": exit_code, "alerts": alerts, "checks": checks,
            "summary": summary, "retention_removed": [],
            "sample_file": None, "state_file": state_path,
        }
    return {
        "level": level, "exit_code": exit_code, "iso": iso, "now": now,
        "alerts": alerts, "checks": checks, "status": status, "sample": record,
        "sample_file": sample_file, "retention_removed": retention_removed,
    }


def format_summary(prefix: str, result: dict) -> str:
    alerts = result["alerts"]
    names = ",".join(f"{a['level']}:{a['name']}" for a in alerts[:6]) or "none"
    summary = result["status"]["summary"]
    kv = summary.get("kvcache") or {}
    kv_ratio = kv.get("max_ratio")
    kv_txt = f"{kv_ratio * 100:.1f}%" if isinstance(kv_ratio, (int, float)) else "na"
    probe = summary.get("probe") or {}
    age = probe.get("age_s")
    clock = summary.get("clock") or {}
    parts = [
        prefix, result["level"], f"ts={result['iso']}",
        f"health={summary.get('health_code')}",
        f"req_delta={summary.get('requests_delta')}",
        f"5xx_5m={summary.get('s5xx_5m')}",
        f"kv={kv_txt}",
        f"probe_age={age if age is not None else 'na'}s",
        f"workers={summary.get('workers_ok')}/{summary.get('workers_total')}",
        f"clock_stratum={clock.get('stratum')}",
        f"alerts={names}",
    ]
    return " ".join(str(p) for p in parts)


# ---------------------------------------------------------------------------
# Self-test
# ---------------------------------------------------------------------------
def hist_buckets(delays: list) -> list:
    return [sum(1 for d in delays if d <= edge) for edge in HIST_EDGES]


def make_metrics_text(*, req: dict | None = None, waiting: int = 0, running: int = 0,
                      prompt: int = 1000, cached: int = 500,
                      latency_delays: list | None = None, ttft_delays: list | None = None,
                      extra_lines: str = "") -> str:
    req = req or {("file-1", "200"): 10}
    latency_delays = latency_delays or []
    ttft_delays = ttft_delays or []
    lines = []
    for (key, status), value in sorted(req.items()):
        lines.append(f'tensorfold:requests_total{{key="{key}",status="{status}"}} {value}')
    lines.append(f"tensorfold:requests_running {running}")
    lines.append(f"tensorfold:requests_waiting {waiting}")
    lines.append("tensorfold:generation_tokens_running 0")
    lines.append(f"tensorfold:prompt_tokens_total {prompt}")
    lines.append(f"tensorfold:prompt_tokens_cached_total {cached}")
    lines.append("tensorfold:generation_tokens_total 0")
    lines.append("tensorfold:kv_cache_usage_ratio{pool=\"0\"} 0")
    lines.append("tensorfold:device_memory_bytes 100")
    lines.append("tensorfold:device_memory_peak_bytes 100")
    for base, delays in (("request_latency_seconds", latency_delays), ("time_to_first_token_seconds", ttft_delays)):
        buckets = hist_buckets(delays)
        for edge, count in zip(HIST_EDGES, buckets):
            lines.append(f'tensorfold:{base}_bucket{{le="{edge}"}} {count}')
        lines.append(f'tensorfold:{base}_sum {sum(delays):.6f}')
        lines.append(f"tensorfold:{base}_count {len(delays)}")
    if extra_lines:
        lines.append(extra_lines)
    return "\n".join(lines) + "\n"


def make_fixture(*, now: float, req: dict | None = None, waiting: int = 0, running: int = 0,
                 prompt: int = 1000, cached: int = 500,
                 latency_delays: list | None = None, ttft_delays: list | None = None,
                 metrics_text: str | None = None, metrics_override: dict | None = None,
                 health: dict | None = None, docker: dict | None = None,
                 local_kv: dict | None = None, workers: dict | None = None,
                 system: dict | None = None, clock: dict | None = None,
                 probe_lines: list | None = None, probe_error: str | None = None,
                 stack: dict | None = None, host_units=None, ops: dict | None = None) -> dict:
    default_docker = {"state": "running", "restart_count": 0,
                      "started_at": "2026-12-24T12:00:00Z", "quota_gib": None}
    if docker:
        default_docker.update(docker)
    default_worker = {
        "ok": True, "host": "test-w1", "container_state": "running",
        "restart_count": 0, "started_at": "2026-12-24T12:00:00Z",
        "kvcache": {"count": 1, "bytes": 1024}, "disk": {"total": 100 * GIB, "free": 80 * GIB},
        "logs": {"errors": 0, "warns": 0}, "nv_err": 0,
    }
    if workers is not None:
        merged_workers = workers
    else:
        merged_workers = {"root@w1": dict(default_worker)}
    if metrics_text is None:
        metrics_text = make_metrics_text(req=req, waiting=waiting, running=running,
                                         prompt=prompt, cached=cached,
                                         latency_delays=latency_delays, ttft_delays=ttft_delays)
    metrics_fx = {"code": 200, "text": metrics_text, "auth": "open"}
    if metrics_override:
        metrics_fx.update(metrics_override)
    fixture = {
        "now": now,
        "host": "test-host",
        "health": health if health is not None else {"code": 200, "body": '{"status": "ok"}', "ms": 0.5},
        "metrics": metrics_fx,
        "docker": default_docker,
        "workers": merged_workers,
        "probe_lines": probe_lines if probe_lines is not None else [
            json.dumps({"ts": now, "iso": format_iso(now), "host": "spark4", "level": "PASS",
                        "health": {"code": 200, "status": "ok"}, "models": {"code": 401}, "alerts": []})
        ],
    }
    if local_kv is not None:
        fixture["local_kv"] = local_kv
    if system is not None:
        fixture["system"] = system
    if clock is not None:
        fixture["clock"] = clock
    if probe_error is not None:
        fixture["probe_error"] = probe_error
    if stack is not None:
        fixture["stack"] = stack
    if host_units is not None:
        fixture["host_units"] = host_units
    if ops is not None:
        fixture["ops"] = ops
    return fixture


def run_self_test() -> int:
    tmp = tempfile.mkdtemp(prefix="route-a-observer-selftest-")
    results: list = []

    def check(name: str, cond, detail: str = "") -> None:
        ok = bool(cond)
        results.append((name, ok))
        suffix = "" if ok else f" detail={detail[:180]}"
        print(f"SELF-TEST {'PASS' if ok else 'FAIL'} {name}{suffix}")

    base_now = datetime(2026, 12, 24, 13, 0, 0, tzinfo=timezone.utc).timestamp()

    def cfg_for(name: str, **overrides) -> Config:
        base = os.path.join(tmp, name)
        params = dict(
            base_dir=base, state_dir=os.path.join(base, "state"),
            observer_dir=os.path.join(base, "state", "observer"),
            api_base="http://127.0.0.1:1", health_url="http://127.0.0.1:1/health",
            metrics_url="http://127.0.0.1:1/metrics",
            key_file=os.path.join(base, "nokey"), container="dsv41-route-a-tf",
            kvcache_dir=os.path.join(base, "kvcache"), quota_gib=None,
            workers=["root@w1"], ssh_key=None, probe_host="root@w1",
            probe_remote_dir="/nonexistent", now_override=None,
            keep_days=14, max_bytes=MAX_BYTES_DEFAULT, fixture_path=None, host="test-host",
        )
        params.update(overrides)
        return Config(**params)

    def seed_state(cfg: Config, mutate) -> None:
        state_path = os.path.join(cfg.observer_dir, "state.json")
        with open(state_path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
        mutate(data)
        with open(state_path, "w", encoding="utf-8") as handle:
            json.dump(data, handle)

    try:
        # 1) parser basics + required series
        txt = make_metrics_text(req={("file-1", "200"): 5, ("unauthenticated", "401"): 2},
                                prompt=100, cached=50, latency_delays=[0.2], ttft_delays=[0.3])
        snap, missing = extract_snapshot(parse_prometheus(txt))
        check("parse_basic", not missing and snap["requests"]["total"] == 7
              and snap["hist"]["ttft"]["count"] == 1 and snap["hist"]["latency"]["buckets"]["0.25"] == 1)
        partial = "\n".join(line for line in txt.splitlines() if "time_to_first_token" not in line)
        _snap2, missing2 = extract_snapshot(parse_prometheus(partial))
        check("parse_missing_required", "time_to_first_token_seconds" in missing2, str(missing2))

        # 2) baseline first cycle writes sample + status, no baseline delta
        cfg = cfg_for("baseline")
        fx1 = make_fixture(now=base_now, req={("file-1", "200"): 100}, prompt=1000, cached=500,
                           latency_delays=[0.2, 0.3], ttft_delays=[0.1, 0.2])
        r1 = run_cycle(cfg, fixture=fx1, write=True)
        day = format_day(base_now)
        sample_path = os.path.join(cfg.observer_dir, day + ".jsonl.gz")
        check("baseline_pass", r1["level"] == "PASS" and r1["exit_code"] == 0, str(r1["alerts"]))
        check("baseline_no_baseline_flag", r1["sample"]["delta"].get("no_baseline") is True)
        check("sample_file_written", os.path.exists(sample_path) and os.path.exists(os.path.join(cfg.state_dir, "observer-status.json")))
        with gzip.open(sample_path, "rt", encoding="utf-8") as handle:
            lines = [json.loads(line) for line in handle if line.strip()]
        check("sample_gz_roundtrip", len(lines) == 1 and lines[0]["ts"] == round(base_now, 3))

        # 3) second cycle delta
        fx2 = make_fixture(now=base_now + 30, req={("file-1", "200"): 110, ("file-1", "400"): 1},
                           prompt=1500, cached=700,
                           latency_delays=[0.2, 0.3, 0.4], ttft_delays=[0.1, 0.2, 0.15])
        r2 = run_cycle(cfg, fixture=fx2, write=True)
        d2 = r2["sample"]["delta"]
        check("delta_requests", d2["requests"] == 11 and d2["by_status"] == {"200": 10, "400": 1}, json.dumps(d2.get("by_status")))
        check("delta_counters", d2["prompt_tokens"] == 500 and d2["cached_tokens"] == 200 and d2["cache_hit_ratio"] == 0.4)
        check("delta_ttft", d2["ttft"]["count"] == 1 and d2["ttft"]["p50"] is not None)
        check("second_cycle_pass", r2["level"] == "PASS", str(r2["alerts"]))
        with gzip.open(sample_path, "rt", encoding="utf-8") as handle:
            lines = [json.loads(line) for line in handle if line.strip()]
        check("multi_member_gz_append", len(lines) == 2 and lines[1]["delta"]["requests"] == 11)

        # 4) 5xx alert: single 5xx -> WARN; rate > 0.5% -> FAIL
        cfg = cfg_for("http5xx")
        fx1 = make_fixture(now=base_now, req={("file-1", "200"): 1000}, prompt=1000, cached=500)
        run_cycle(cfg, fixture=fx1, write=True)
        fx2 = make_fixture(now=base_now + 30, req={("file-1", "200"): 1199, ("file-1", "500"): 1}, prompt=1000, cached=500)
        r_warn = run_cycle(cfg, fixture=fx2, write=True)
        check("http_5xx_warn", r_warn["level"] == "WARN" and any(a["name"] == "http_5xx" for a in r_warn["alerts"]), str(r_warn["alerts"]))
        fx3 = make_fixture(now=base_now + 60, req={("file-1", "200"): 1199, ("file-1", "500"): 2}, prompt=1000, cached=500)
        r_fail = run_cycle(cfg, fixture=fx3, write=True)
        check("http_error_rate_fail", r_fail["level"] == "FAIL" and any(a["name"] == "http_error_rate" for a in r_fail["alerts"]), str(r_fail["alerts"]))

        # 5) counter rollback -> restart event with docker StartedAt/uptime
        cfg = cfg_for("rollback")
        fx1 = make_fixture(now=base_now, req={("file-1", "200"): 100}, prompt=5000, cached=4000,
                           latency_delays=[0.5], ttft_delays=[0.5])
        run_cycle(cfg, fixture=fx1, write=True)
        fx2 = make_fixture(now=base_now + 30, req={("file-1", "200"): 3}, prompt=300, cached=100,
                           latency_delays=[0.2], ttft_delays=[0.2],
                           docker={"started_at": "2026-12-24T12:59:45Z", "restart_count": 0})
        r = run_cycle(cfg, fixture=fx2, write=True)
        events = r["sample"].get("events") or []
        check("rollback_detected", r["sample"]["delta"]["restart_detected"] is True
              and r["sample"]["delta"]["requests"] == 3 and r["sample"]["delta"]["by_status"] == {"200": 3},
              json.dumps(r["sample"]["delta"]))
        check("restart_event_detail", bool(events) and events[0]["type"] == "restart"
              and "counter_rollback" in events[0]["reasons"]
              and events[0]["detail"].get("uptime_seconds") == 45.0,
              json.dumps(events))
        check("restart_level_warn", r["level"] == "WARN" and r["exit_code"] == 1
              and any(a["name"] == "restart" for a in r["alerts"]), str(r["alerts"]))

        # 6) queue waiting > 0 for 3 consecutive samples
        cfg = cfg_for("queue")
        levels = []
        for idx in range(3):
            fx = make_fixture(now=base_now + idx * 30, req={("file-1", "200"): 100 + idx},
                              prompt=1000, cached=500, waiting=2)
            res = run_cycle(cfg, fixture=fx, write=True)
            levels.append(res["level"])
            last_res = res
        check("queue_three_samples", levels == ["PASS", "PASS", "WARN"]
              and any(a["name"] == "queue_waiting" for a in last_res["alerts"]), str(levels))

        # 7) TTFT P95 > 2x 1h baseline
        cfg = cfg_for("ttft")
        fx1 = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=10000, cached=8000,
                           latency_delays=[1.0] * 4, ttft_delays=[1.0] * 4)
        run_cycle(cfg, fixture=fx1, write=True)

        def seed_ttft(data):
            entries = []
            for idx in range(8):
                entries.append({"t": base_now - 600 + idx * 30, "tb": dict(zip([str(e) for e in HIST_EDGES], hist_buckets([1.0] * 4))),
                                "tc": 4, "ts": 4.0, "p": 10000, "c": 8000})
            data["intervals_1h"] = entries
        seed_state(cfg, seed_ttft)
        fx2 = make_fixture(now=base_now + 30, req={("file-1", "200"): 20}, prompt=20000, cached=16000,
                           latency_delays=[1.0] * 4 + [8.0] * 4, ttft_delays=[1.0] * 4 + [8.0] * 4)
        r = run_cycle(cfg, fixture=fx2, write=True)
        check("ttft_p95_spike", r["level"] == "WARN" and any(a["name"] == "ttft_p95_spike" for a in r["alerts"]), str(r["alerts"]))

        # 8) prompt cache hit ratio sudden drop
        cfg = cfg_for("cache")
        fx1 = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=900)
        run_cycle(cfg, fixture=fx1, write=True)

        def seed_cache(data):
            data["intervals_1h"] = [{"t": base_now - 300, "tb": {}, "tc": 0, "ts": 0.0, "p": 100000, "c": 90000}]
        seed_state(cfg, seed_cache)
        fx2 = make_fixture(now=base_now + 30, req={("file-1", "200"): 20}, prompt=11000, cached=1900)
        r = run_cycle(cfg, fixture=fx2, write=True)
        check("cache_hit_drop", r["level"] == "WARN" and any(a["name"] == "cache_hit_drop" for a in r["alerts"]), str(r["alerts"]))

        # 9) kvcache thresholds: 70% WARN, 85% FAIL, ETA<24h WARN
        cfg = cfg_for("kv70", quota_gib=10)
        worker_75 = {"ok": True, "host": "test-w1", "container_state": "running", "restart_count": 0,
                     "kvcache": {"count": 1, "bytes": int(7.5 * GIB)},
                     "disk": {"total": 100 * GIB, "free": 50 * GIB},
                     "logs": {"errors": 0, "warns": 0}, "nv_err": 0}
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          local_kv={"count": 1, "bytes": int(7.5 * GIB), "disk_total": 100 * GIB, "disk_free": 50 * GIB},
                          workers={"root@w1": worker_75})
        r = run_cycle(cfg, fixture=fx, write=True)
        check("kvcache_70_warn", r["level"] == "WARN" and any(a["name"] == "kvcache_usage" and a["level"] == "WARN" for a in r["alerts"]), str(r["alerts"]))
        cfg = cfg_for("kv85", quota_gib=10)
        worker_86 = {"ok": True, "host": "test-w1", "container_state": "running", "restart_count": 0,
                     "kvcache": {"count": 1, "bytes": int(8.6 * GIB)},
                     "disk": {"total": 100 * GIB, "free": 50 * GIB},
                     "logs": {"errors": 0, "warns": 0}, "nv_err": 0}
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          local_kv={"count": 1, "bytes": int(8.6 * GIB), "disk_total": 100 * GIB, "disk_free": 50 * GIB},
                          workers={"root@w1": worker_86})
        r = run_cycle(cfg, fixture=fx, write=True)
        check("kvcache_85_fail", r["level"] == "FAIL" and any(a["name"] == "kvcache_usage" and a["level"] == "FAIL" for a in r["alerts"]), str(r["alerts"]))

        cfg = cfg_for("kv_eta", quota_gib=10)
        worker_a = {"ok": True, "host": "test-w1", "container_state": "running", "restart_count": 0,
                    "kvcache": {"count": 1, "bytes": 4 * GIB}, "disk": {"total": 100 * GIB, "free": 50 * GIB},
                    "logs": {"errors": 0, "warns": 0}, "nv_err": 0}
        fx_a = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                            local_kv={"count": 1, "bytes": 4 * GIB, "disk_total": 100 * GIB, "disk_free": 50 * GIB},
                            workers={"root@w1": worker_a})
        run_cycle(cfg, fixture=fx_a, write=True)
        worker_b = dict(worker_a, kvcache={"count": 1, "bytes": 6 * GIB})
        fx_b = make_fixture(now=base_now + 1200, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                            local_kv={"count": 1, "bytes": 6 * GIB, "disk_total": 100 * GIB, "disk_free": 50 * GIB},
                            workers={"root@w1": worker_b})
        r = run_cycle(cfg, fixture=fx_b, write=True)
        check("kvcache_eta_warn", r["level"] == "WARN" and any(a["name"] == "kvcache_eta" for a in r["alerts"]), str(r["alerts"]))

        # 10) clock thresholds
        cfg = cfg_for("clock10")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          clock={"stratum": 10, "offset_ms": 0.0, "ref_id": "7F7F0101", "leap": "Normal"})
        r = run_cycle(cfg, fixture=fx, write=True)
        check("clock_stratum_warn", r["level"] == "WARN" and any(a["name"] == "clock_stratum" for a in r["alerts"]), str(r["alerts"]))
        cfg = cfg_for("clockoffset")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          clock={"stratum": 1, "offset_ms": 200.0, "leap": "Normal"})
        r = run_cycle(cfg, fixture=fx, write=True)
        check("clock_offset_warn", r["level"] == "WARN" and any(a["name"] == "clock_offset" and a["level"] == "WARN" for a in r["alerts"]), str(r["alerts"]))
        cfg = cfg_for("clockoffsetfail")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          clock={"stratum": 1, "offset_ms": 2000.0, "leap": "Normal"})
        r = run_cycle(cfg, fixture=fx, write=True)
        check("clock_offset_fail", r["level"] == "FAIL" and any(a["name"] == "clock_offset" and a["level"] == "FAIL" for a in r["alerts"]), str(r["alerts"]))
        cfg = cfg_for("clockchange")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          clock={"stratum": 2, "offset_ms": 0.0, "ref_id": "AAAA", "ref_name": "srcA",
                                 "system_time_ms": 0.1, "last_offset_ms": 0.2, "rms_offset_ms": 0.3,
                                 "leap": "Normal", "ntp_synchronized": False})
        r = run_cycle(cfg, fixture=fx, write=True)
        sample_clock = (r["sample"].get("sys") or {}).get("clock") or {}
        check("clock_fields_recorded", sample_clock.get("ref_name") == "srcA"
              and sample_clock.get("system_time_ms") == 0.1
              and sample_clock.get("last_offset_ms") == 0.2
              and sample_clock.get("rms_offset_ms") == 0.3, json.dumps(sample_clock))
        fx2 = make_fixture(now=base_now + 300, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                           clock={"stratum": 3, "offset_ms": 0.0, "ref_id": "BBBB", "ref_name": "srcB",
                                  "leap": "Normal", "ntp_synchronized": True})
        r2 = run_cycle(cfg, fixture=fx2, write=True)
        check("clock_change_warn", r2["level"] == "WARN"
              and any(a["name"] == "clock_change" for a in r2["alerts"]), str(r2["alerts"]))

        # 11) health / container / worker failures
        cfg = cfg_for("health500")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          health={"code": 500, "body": "", "error": "http_500"})
        r = run_cycle(cfg, fixture=fx, write=True)
        check("health_fail", r["level"] == "FAIL" and any(a["name"] == "health" and a["level"] == "FAIL" for a in r["alerts"]), str(r["alerts"]))

        cfg = cfg_for("containerexited")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          docker={"state": "exited", "restart_count": 1})
        r = run_cycle(cfg, fixture=fx, write=True)
        check("container_fail", r["level"] == "FAIL" and any(a["name"] == "container_not_running" for a in r["alerts"]), str(r["alerts"]))

        cfg = cfg_for("workersshfail")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          workers={"root@w1": {"ok": False, "error": "ssh_timeout"}})
        r = run_cycle(cfg, fixture=fx, write=True)
        check("worker_ssh_warn_only", r["level"] == "WARN" and r["exit_code"] == 1
              and any(a["name"] == "worker_probe_failed" for a in r["alerts"]), str(r["alerts"]))

        cfg = cfg_for("workerexited")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          workers={"root@w1": {"ok": True, "host": "test-w1", "container_state": "exited",
                                               "restart_count": 0, "kvcache": {"count": 1, "bytes": 1024},
                                               "disk": {"total": 100 * GIB, "free": 80 * GIB},
                                               "logs": {"errors": 0, "warns": 0}, "nv_err": 0}})
        r = run_cycle(cfg, fixture=fx, write=True)
        check("worker_container_fail", r["level"] == "FAIL" and any(a["name"] == "container_not_running" for a in r["alerts"]), str(r["alerts"]))

        # 12) rank3 probe stale / fail / warn
        cfg = cfg_for("probestale")
        old_line = json.dumps({"ts": base_now - 400, "host": "spark4", "level": "PASS",
                               "health": {"code": 200, "status": "ok"}, "models": {"code": 401}})
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500, probe_lines=[old_line])
        r = run_cycle(cfg, fixture=fx, write=True)
        check("probe_stale_warn", r["level"] == "WARN" and any(a["name"] == "probe_stale" for a in r["alerts"]), str(r["alerts"]))
        cfg = cfg_for("probefail")
        fail_line = json.dumps({"ts": base_now, "host": "spark4", "level": "FAIL",
                                "health": {"code": 200, "status": "weird"}, "models": {"code": 401}})
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500, probe_lines=[fail_line])
        r = run_cycle(cfg, fixture=fx, write=True)
        check("probe_fail_fail", r["level"] == "FAIL" and any(a["name"] == "probe_fail" for a in r["alerts"]), str(r["alerts"]))
        cfg = cfg_for("probewarn")
        warn_line = json.dumps({"ts": base_now, "host": "spark4", "level": "WARN",
                                "health": {"code": 0, "status": ""}, "models": {"code": 401}})
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500, probe_lines=[warn_line])
        r = run_cycle(cfg, fixture=fx, write=True)
        check("probe_warn_warn", r["level"] == "WARN" and any(a["name"] == "probe_warn" for a in r["alerts"]), str(r["alerts"]))

        # 13) missing required metrics -> FAIL
        cfg = cfg_for("missingmetrics")
        bad_text = "\n".join(line for line in make_metrics_text(prompt=10, cached=5).splitlines()
                             if "time_to_first_token" not in line)
        fx = make_fixture(now=base_now, metrics_text=bad_text)
        r = run_cycle(cfg, fixture=fx, write=True)
        check("metrics_missing_fail", r["level"] == "FAIL" and any(a["name"] == "metrics_missing" for a in r["alerts"]), str(r["alerts"]))

        # 14) metrics key fallback (no key printed/stored) + missing key -> FAIL
        cfg = cfg_for("metricsauth")
        os.makedirs(cfg.base_dir, exist_ok=True)
        secret = "SECRET-TEST-KEY-DO-NOT-PRINT-123456"
        key_path = os.path.join(cfg.base_dir, "api-key")
        with open(key_path, "w", encoding="utf-8") as handle:
            handle.write(secret + "\n")
        cfg = replace(cfg, key_file=key_path)
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          metrics_override={"require_key": True})
        r = run_cycle(cfg, fixture=fx, write=True)
        check("metrics_key_auth_ok", r["level"] == "PASS" and r["status"]["summary"]["metrics_auth"] == "key", str(r["alerts"]))
        blob = json.dumps(r, ensure_ascii=False)
        file_blobs = []
        for dirpath, _dirs, names in os.walk(cfg.base_dir):
            for name in names:
                path = os.path.join(dirpath, name)
                if os.path.abspath(path) == os.path.abspath(key_path):
                    continue
                if name.endswith(".gz"):
                    with gzip.open(path, "rt", encoding="utf-8", errors="replace") as handle:
                        file_blobs.append(handle.read())
                else:
                    with open(path, "r", encoding="utf-8", errors="replace") as handle:
                        file_blobs.append(handle.read())
        check("key_not_leaked", secret not in blob and all(secret not in text for text in file_blobs))
        cfg_nokey = cfg_for("metricsnokey")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          metrics_override={"require_key": True})
        r = run_cycle(cfg_nokey, fixture=fx, write=True)
        check("metrics_no_key_fail", r["level"] == "FAIL" and any(a["name"] == "metrics" for a in r["alerts"]), str(r["alerts"]))

        # 14b) fetch_metrics_with_key unit check via fake getter
        calls = []

        def fake_getter(url, headers):
            calls.append(dict(headers or {}))
            if headers and headers.get("Authorization") == "Bearer " + secret:
                return {"code": 200, "text": "ok", "ms": 0.1, "error": None}
            return {"code": 401, "text": "", "ms": 0.1, "error": None}

        got = fetch_metrics_with_key(fake_getter, "http://127.0.0.1:1/metrics", key_path)
        check("key_fallback_only_after_401", got["code"] == 200 and got["auth"] == "key"
              and len(calls) == 2 and ("Authorization" not in calls[0]) and secret not in json.dumps(got),
              json.dumps(got))

        # 15) logs / NV_ERR increments on fresh 5min sample
        cfg = cfg_for("logsys")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          system={"logs": {"rank0": {"errors": 2, "warns": 1}},
                                  "nv_err_no_memory_5m": {"rank0": 5}},
                          workers={"root@w1": {"ok": True, "host": "test-w1", "container_state": "running",
                                               "restart_count": 0, "kvcache": {"count": 1, "bytes": 1024},
                                               "disk": {"total": 100 * GIB, "free": 80 * GIB},
                                               "logs": {"errors": 1, "warns": 3}, "nv_err": 0}})
        r = run_cycle(cfg, fixture=fx, write=True)
        names = {a["name"] for a in r["alerts"]}
        check("log_nv_increments", {"log_error_increment", "log_warn_increment", "nv_err_no_memory"} <= names
              and r["level"] == "WARN", str(r["alerts"]))

        # 16) retention: keep days + only own files deleted
        cfg = cfg_for("retention", keep_days=1)
        os.makedirs(cfg.observer_dir, exist_ok=True)
        old_own = os.path.join(cfg.observer_dir, "2020-01-01.jsonl.gz")
        foreign_txt = os.path.join(cfg.observer_dir, "notes.txt")
        foreign_gz = os.path.join(cfg.observer_dir, "notes.jsonl.gz")
        for path in (old_own, foreign_txt, foreign_gz):
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("x")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500)
        run_cycle(cfg, fixture=fx, write=True)
        check("retention_only_own_old", (not os.path.exists(old_own)) and os.path.exists(foreign_txt)
              and os.path.exists(foreign_gz) and os.path.exists(os.path.join(cfg.observer_dir, format_day(base_now) + ".jsonl.gz")),
              str(os.listdir(cfg.observer_dir)))

        cfg = cfg_for("retention_cap", keep_days=14, max_bytes=1024)
        os.makedirs(cfg.observer_dir, exist_ok=True)
        older_a = os.path.join(cfg.observer_dir, "2026-12-20.jsonl.gz")
        older_b = os.path.join(cfg.observer_dir, "2026-12-21.jsonl.gz")
        keep_foreign = os.path.join(cfg.observer_dir, "keep.txt")
        for path in (older_a, older_b, keep_foreign):
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("x" * 2048)
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500)
        run_cycle(cfg, fixture=fx, write=True)
        check("retention_size_cap", (not os.path.exists(older_a)) and os.path.exists(keep_foreign)
              and os.path.exists(os.path.join(cfg.observer_dir, format_day(base_now) + ".jsonl.gz")),
              str(os.listdir(cfg.observer_dir)))

        # 17) --check writes nothing
        cfg = cfg_for("checkonly")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500)
        r = run_cycle(cfg, fixture=fx, write=False, force_collect=True)
        check("check_mode_readonly", r["level"] == "PASS" and not os.path.exists(cfg.observer_dir)
              and not os.path.exists(os.path.join(cfg.state_dir, "observer-status.json")))

        # 18) corrupt state -> WARN once, recovered after write
        cfg = cfg_for("corrupt")
        os.makedirs(cfg.observer_dir, exist_ok=True)
        with open(os.path.join(cfg.observer_dir, "state.json"), "w", encoding="utf-8") as handle:
            handle.write("{not json")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500)
        r = run_cycle(cfg, fixture=fx, write=True)
        check("state_corrupt_warn", r["level"] == "WARN" and any(a["name"] == "state_corrupt" for a in r["alerts"]), str(r["alerts"]))
        r_next = run_cycle(cfg, fixture=make_fixture(now=base_now + 30, req={("file-1", "200"): 11}, prompt=1000, cached=500), write=True)
        check("state_recovered", all(a["name"] != "state_corrupt" for a in r_next["alerts"]), str(r_next["alerts"]))

        # 19) summary never contains key material for normal PASS run
        cfg = cfg_for("summaryclean")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500)
        r = run_cycle(cfg, fixture=fx, write=True)
        line = format_summary("OBSERVER", r)
        check("summary_format", line.startswith("OBSERVER PASS") and "alerts=none" in line, line[:160])

        # 20) cold-start grace: activating stack degrades startup failures to WARN (exit 1)
        cfg = cfg_for("stackstart")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          health={"code": 0, "body": "", "error": "conn_refused"},
                          metrics_override={"code": 0, "text": "", "auth": "none", "error": "conn_refused"},
                          docker={"state": "unknown", "restart_count": None, "started_at": None, "quota_gib": None,
                                  "error": "No such object"},
                          stack={"state": "activating", "sub_state": "start", "state_age_s": 5.0,
                                 "boot_uptime_s": 20.0})
        r = run_cycle(cfg, fixture=fx, write=True)
        names_levels = {(a["name"], a["level"]) for a in r["alerts"]}
        check("stack_starting_warn", r["level"] == "WARN" and r["exit_code"] == 1
              and ("health", "WARN") in names_levels and ("metrics", "WARN") in names_levels
              and not any(a["level"] == "FAIL" for a in r["alerts"]), str(r["alerts"]))
        check("stack_starting_flag", r["status"]["summary"]["stack"]["starting"] is True,
              str(r["status"]["summary"].get("stack")))

        # 21) expired grace (failed state, old state age) remains FAIL
        cfg = cfg_for("stackexpired")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          health={"code": 500, "body": "", "error": "http_500"},
                          stack={"state": "failed", "sub_state": "failed", "state_age_s": 1000.0,
                                 "boot_uptime_s": 5000.0})
        r = run_cycle(cfg, fixture=fx, write=True)
        check("stack_grace_expired_fail", r["level"] == "FAIL"
              and any(a["name"] == "health" and a["level"] == "FAIL" for a in r["alerts"]), str(r["alerts"]))

        # 22) host systemd unit restart loop -> WARN unit_restart_loop
        cfg = cfg_for("loopingunits")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          host_units=[{"unit": "vncserver@1.service", "active_state": "activating",
                                       "sub_state": "auto-restart", "nrestarts": 1147, "result": "exit-code"},
                                      {"unit": "hdmi-vnc.service", "active_state": "active",
                                       "sub_state": "running", "nrestarts": 1, "result": "success"}])
        r = run_cycle(cfg, fixture=fx, write=True)
        check("unit_restart_loop_warn", r["level"] == "WARN"
              and any(a["name"] == "unit_restart_loop" and "vncserver@1.service" in a["msg"] for a in r["alerts"]),
              str(r["alerts"]))

        # 23) rank3 probe stale threshold 300s (250s is fresh) + failed pull retries at 60s
        cfg = cfg_for("probe250")
        fresh_line = json.dumps({"ts": base_now - 250, "host": "spark4", "level": "PASS",
                                 "health": {"code": 200, "status": "ok"}, "models": {"code": 401}})
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500, probe_lines=[fresh_line])
        r = run_cycle(cfg, fixture=fx, write=True)
        check("probe_250s_not_stale", all(a["name"] != "probe_stale" for a in r["alerts"]), str(r["alerts"]))

        cfg = cfg_for("proberetry")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500, probe_error="ssh_timeout")
        r = run_cycle(cfg, fixture=fx, write=True)
        check("probe_retry_first", any(a["name"] == "probe_pull_failed" for a in r["alerts"]), str(r["alerts"]))
        r30 = run_cycle(cfg, fixture=make_fixture(now=base_now + 30, req={("file-1", "200"): 10}, prompt=1000, cached=500), write=True)
        r65 = run_cycle(cfg, fixture=make_fixture(now=base_now + 65, req={("file-1", "200"): 10}, prompt=1000, cached=500), write=True)
        check("probe_retry_60s", r30["status"]["summary"]["probe_due"] is False
              and r65["status"]["summary"]["probe_due"] is True,
              "r30=%s r65=%s" % (r30["status"]["summary"]["probe_due"], r65["status"]["summary"]["probe_due"]))

        # 24) ops liveness: failed unit / stale timer / stale recovery / stale telemetry
        cfg = cfg_for("opsalerts")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          ops={"failed_units": ["dsv41-cost-sampler.service"],
                               "timers": [{"name": "dsv41-route-a-observer.timer", "active_state": "inactive",
                                           "unit_file_state": "enabled", "last_trigger_age_s": 400.0}],
                               "recovery": {"present": True, "phase": "HEALTHY", "heartbeat_age_s": 1000.0,
                                            "inconsistent": ["last_action_kind"]},
                               "telemetry": [{"name": "cost-telemetry", "age_s": 450.0, "present": True, "max_age_s": 300.0}]})
        r = run_cycle(cfg, fixture=fx, write=True)
        names = {a["name"] for a in r["alerts"]}
        check("ops_liveness_alerts", {"ops_failed_units", "ops_timer", "recovery_controller_stale",
                                      "recovery_state_inconsistent", "ops_telemetry_stale"} <= names
              and r["level"] == "WARN", str(r["alerts"]))

        # 25) nv_err alert carries per-rank detail
        cfg = cfg_for("nvdetail")
        fx = make_fixture(now=base_now, req={("file-1", "200"): 10}, prompt=1000, cached=500,
                          system={"logs": {"rank0": {"errors": 0, "warns": 0}},
                                  "nv_err_no_memory_5m": {"rank0": 1, "rank3": 2}},
                          workers={})
        r = run_cycle(cfg, fixture=fx, write=True)
        nv_alert = next((a for a in r["alerts"] if a["name"] == "nv_err_no_memory"), None)
        check("nv_err_per_rank_detail", nv_alert is not None and "rank0=1" in nv_alert["msg"]
              and "rank3=2" in nv_alert["msg"] and nv_alert.get("detail") == "rank0=1 rank3=2",
              str(nv_alert))

    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    failed = [name for name, ok in results if not ok]
    ok = not failed
    print(f"SELF-TEST {'PASS' if ok else 'FAIL'} {len(results) - len(failed)}/{len(results)} checks")
    return 0 if ok else 2


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def main(argv: list) -> int:
    parser = argparse.ArgumentParser(
        prog="observer.sh",
        description="Route-A SLI observer: 30s /health+/metrics sampling, alerts, gzip jsonl history.",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="run one observation cycle, append sample and update status (default)")
    mode.add_argument("--check", action="store_true", help="run one observation cycle read-only (no state writes)")
    mode.add_argument("--self-test", action="store_true", help="run built-in fixture tests in a temp dir")
    parser.add_argument("--fixture", metavar="FILE", help="read collection data from a JSON fixture file (env OBSERVER_FIXTURE)")
    args = parser.parse_args(argv)

    if args.self_test:
        return run_self_test()
    cfg = config_from_env()
    if args.fixture:
        cfg = replace(cfg, fixture_path=args.fixture)
    fixture = None
    if cfg.fixture_path:
        fixture = load_fixture(cfg.fixture_path)
    write = not args.check
    result = run_cycle(cfg, fixture=fixture, write=write, force_collect=args.check)
    prefix = "OBSERVER CHECK" if args.check else "OBSERVER"
    print(format_summary(prefix, result))
    if result["retention_removed"]:
        print(f"OBSERVER retention removed={','.join(result['retention_removed'])}")
    return int(result["exit_code"])


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001 - always emit a verdict + exit code 2
        print(f"OBSERVER FAIL internal_error: {type(exc).__name__}: {_truncate(str(exc), 200)}")
        sys.exit(2)
PY
RC=$?
set -e
cleanup_lock
exit "$RC"
