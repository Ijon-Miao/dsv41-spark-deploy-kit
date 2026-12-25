#!/usr/bin/env python3
"""Route-A SLI query tool (read-only, 无需回滚).

Reads the observer's local history state/observer/YYYY-MM-DD.jsonl.gz and prints
availability, request counts by status, TTFT / total latency P50/P95/P99 from
histogram deltas, prompt-cache hit ratio, queue peaks, kvcache usage/growth/ETA,
restart events + downtime, and clock status for a --since window.

Usage:
  route-a-sli --since 10m [--json]
  route-a-sli --from 2026-12-24T12:00:00Z --to 2026-12-24T13:00:00Z --json
  route-a-sli --observer-dir DIR --since 1h
  route-a-sli --self-test
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import re
import shutil
import sys
import tempfile
import time
import zlib
from datetime import datetime, timedelta, timezone

SCHEMA_VERSION = 1
GIB = 1024 ** 3
BASELINE_ETA_TARGET_RATIO = 0.80
CLOCK_STRATUM_WARN = 10
CLOCK_OFFSET_WARN_MS = 100.0
CLOCK_OFFSET_FAIL_MS = 1000.0
GAP_WARN_S = 60.0
LEVEL_ORDER = {"PASS": 0, "WARN": 1, "FAIL": 2}
FILE_DATE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})")
WINDOW_RE = re.compile(r"^(\d+(?:\.\d+)?)([smhd])$")
REQUEST_ACCOUNTING_NOTE = (
    "requests_total includes unauthenticated /health and /metrics replies (200) and "
    "unauthenticated /v1/models,/v1/capabilities replies (401); exclude key='unauthenticated' "
    "when reconciling API POST counts against access logs."
)
DOWNTIME_METHOD = (
    "sum of consecutive health!=200 sample intervals at observer cadence (30s resolution); "
    "restarts shorter than one interval may show zero downtime but still appear in restarts."
)


def format_iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_ts(raw: str) -> float:
    raw = raw.strip()
    try:
        return float(raw)
    except ValueError:
        pass
    text = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def parse_window(raw: str) -> float | None:
    raw = raw.strip().lower()
    if raw == "all":
        return None
    match = WINDOW_RE.match(raw)
    if not match:
        raise ValueError(f"invalid window '{raw}' (use e.g. 10m, 1h, 24h, 7d, all)")
    value = float(match.group(1))
    unit = match.group(2)
    factor = {"s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}[unit]
    seconds = value * factor
    if seconds <= 0:
        raise ValueError("window must be positive")
    return seconds


def ms(value: float | None) -> float | None:
    return round(value * 1000.0, 1) if value is not None else None


# ---------------------------------------------------------------------------
# Histogram helpers (same bucket semantics as observer.sh)
# ---------------------------------------------------------------------------
def hist_percentiles(buckets: dict, count: int) -> dict:
    result = {"p50": None, "p95": None, "p99": None, "over_range": False,
              "p50_over_range": False, "p95_over_range": False}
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
        if over:
            result[qname + "_over_range"] = True
            result["over_range"] = True
    return result


def _hist_bucket_delta(prev_h: dict | None, cur_h: dict, restart: bool) -> tuple[dict, int, float]:
    if prev_h is None or restart:
        buckets = {le: int(val) for le, val in (cur_h.get("buckets") or {}).items()}
        return buckets, int(cur_h.get("count", 0)), float(cur_h.get("sum", 0.0))
    cur_count = int(cur_h.get("count", 0))
    prev_count = int(prev_h.get("count", 0))
    count = max(0, cur_count - prev_count)
    total = max(0.0, float(cur_h.get("sum", 0.0)) - float(prev_h.get("sum", 0.0)))
    if count == 0:
        return {le: 0 for le in (cur_h.get("buckets") or {})}, 0, 0.0
    prev_buckets = prev_h.get("buckets") or {}
    out: dict = {}
    running = 0
    for le, val in (cur_h.get("buckets") or {}).items():
        diff = max(0, int(val) - int(prev_buckets.get(le, 0)))
        if diff < running:
            diff = running
        if diff > count:
            diff = count
        out[le] = diff
        running = diff
    return out, count, total


MONOTONIC_COUNTER_KEYS = (
    "prompt_tokens_total", "prompt_tokens_cached_total", "generation_tokens_total",
    "mtp_drafted_total", "mtp_accepted_total", "decode_rounds_total",
    "client_disconnections_total", "preemptions_total",
)


def detect_rollback(prev_m: dict, cur_m: dict) -> bool:
    for key in MONOTONIC_COUNTER_KEYS:
        if int(cur_m["counters"].get(key, 0)) < int(prev_m["counters"].get(key, 0)):
            return True
    for hname in ("latency", "ttft"):
        if int(cur_m["hist"][hname].get("count", 0)) < int(prev_m["hist"][hname].get("count", 0)):
            return True
        if float(cur_m["hist"][hname].get("sum", 0.0)) < float(prev_m["hist"][hname].get("sum", 0.0)):
            return True
    if int(cur_m["requests"].get("total", 0)) < int(prev_m["requests"].get("total", 0)):
        return True
    prev_ks = prev_m["requests"].get("by_key_status") or {}
    cur_ks = cur_m["requests"].get("by_key_status") or {}
    for key, prev_val in prev_ks.items():
        if key in cur_ks and int(cur_ks[key]) < int(prev_val):
            return True
    return False


def interval_delta(prev_m: dict, cur_m: dict, restart_hint: bool) -> dict:
    restart = bool(restart_hint) or detect_rollback(prev_m, cur_m)
    prev_ks = {} if restart else (prev_m["requests"].get("by_key_status") or {})
    cur_ks = cur_m["requests"].get("by_key_status") or {}
    by_key: dict = {}
    by_status: dict = {}
    for key, val in cur_ks.items():
        diff = max(0, int(val) - int(prev_ks.get(key, 0)))
        if diff <= 0:
            continue
        by_key[key] = diff
        status = key.rsplit("|", 1)[-1]
        by_status[status] = by_status.get(status, 0) + diff
    prompt = max(0, int(cur_m["counters"].get("prompt_tokens_total", 0))
                 - (0 if restart else int(prev_m["counters"].get("prompt_tokens_total", 0))))
    cached = max(0, int(cur_m["counters"].get("prompt_tokens_cached_total", 0))
                 - (0 if restart else int(prev_m["counters"].get("prompt_tokens_cached_total", 0))))
    lat_buckets, lat_count, lat_sum = _hist_bucket_delta(
        None if restart else prev_m["hist"]["latency"], cur_m["hist"]["latency"], restart)
    ttft_buckets, ttft_count, ttft_sum = _hist_bucket_delta(
        None if restart else prev_m["hist"]["ttft"], cur_m["hist"]["ttft"], restart)
    return {
        "by_key_status": by_key,
        "by_status": by_status,
        "prompt_tokens": prompt,
        "cached_tokens": cached,
        "latency": {"buckets": lat_buckets, "count": lat_count, "sum": lat_sum},
        "ttft": {"buckets": ttft_buckets, "count": ttft_count, "sum": ttft_sum},
        "restart": restart,
    }


def accumulate_hist(acc: dict, buckets: dict, count: int, total: float) -> None:
    for le, val in buckets.items():
        acc["buckets"][le] = acc["buckets"].get(le, 0) + int(val)
    acc["count"] += int(count)
    acc["sum"] += float(total)


def hist_summary(acc: dict) -> dict:
    pct = hist_percentiles(acc["buckets"], acc["count"])
    mean = (acc["sum"] / acc["count"]) if acc["count"] > 0 else None
    return {
        "count": acc["count"],
        "sum_s": round(acc["sum"], 3),
        "mean_s": round(mean, 4) if mean is not None else None,
        "p50_s": pct["p50"], "p95_s": pct["p95"], "p99_s": pct["p99"],
        "p50_ms": ms(pct["p50"]), "p95_ms": ms(pct["p95"]), "p99_ms": ms(pct["p99"]),
        "over_range": bool(pct["over_range"]),
    }


def _status_int(status: str) -> int | None:
    try:
        return int(status)
    except (TypeError, ValueError):
        return None


def availability(total: int, s5xx: int) -> float | None:
    if total <= 0:
        return None
    return round(max(0.0, 1.0 - s5xx / float(total)), 6)


def split_status_counts(by_status: dict) -> dict:
    out = {"2xx": 0, "4xx": 0, "5xx": 0, "other": 0}
    for status, count in by_status.items():
        code = _status_int(status)
        if code is None:
            out["other"] += int(count)
        elif 200 <= code <= 299:
            out["2xx"] += int(count)
        elif 400 <= code <= 499:
            out["4xx"] += int(count)
        elif 500 <= code <= 599:
            out["5xx"] += int(count)
        else:
            out["other"] += int(count)
    return out


# ---------------------------------------------------------------------------
# Loading history
# ---------------------------------------------------------------------------
def read_gzip_text_tolerant(path: str) -> tuple[str, bool]:
    """Read concatenated gzip members, skipping a truncated/corrupt tail member.

    Returns (decoded_text, damaged). Complete members before the damaged tail are
    kept so a crash or power loss during append_gz_line cannot hide earlier samples.
    """
    with open(path, "rb") as handle:
        raw = handle.read()
    chunks = []
    pos = 0
    damaged = False
    while pos < len(raw):
        dec = zlib.decompressobj(16 + zlib.MAX_WBITS)
        try:
            out = dec.decompress(raw[pos:])
            out += dec.flush()
        except (zlib.error, EOFError):
            damaged = True
            break
        if not dec.eof:
            damaged = True
            break
        chunks.append(out)
        consumed = len(raw) - pos - len(dec.unused_data)
        if consumed <= 0:
            damaged = True
            break
        pos += consumed
    return b"".join(chunks).decode("utf-8", "replace"), damaged


def load_samples(observer_dir: str, from_ts: float, to_ts: float) -> tuple[list, dict]:
    meta = {"files": [], "corrupt_lines": 0, "unreadable_files": [], "truncated_files": []}
    paths = []
    if not os.path.isdir(observer_dir):
        return [], meta
    for name in sorted(os.listdir(observer_dir)):
        if name.endswith(".jsonl.gz") or name.endswith(".jsonl"):
            paths.append(os.path.join(observer_dir, name))
    from_day = datetime.fromtimestamp(from_ts, timezone.utc).date() if from_ts > 0 else None
    to_day = datetime.fromtimestamp(to_ts, timezone.utc).date()
    samples = []
    for path in paths:
        name = os.path.basename(path)
        match = FILE_DATE_RE.match(name)
        if match and from_day is not None:
            try:
                file_day = datetime.strptime(match.group(1), "%Y-%m-%d").date()
            except ValueError:
                file_day = None
            if file_day is not None and (file_day < from_day - timedelta(days=1) or file_day > to_day + timedelta(days=1)):
                continue
        try:
            if name.endswith(".gz"):
                content, damaged = read_gzip_text_tolerant(path)
                if damaged:
                    meta["truncated_files"].append(name)
            else:
                with open(path, "r", encoding="utf-8", errors="replace") as handle:
                    content = handle.read()
        except OSError:
            meta["unreadable_files"].append(name)
            continue
        meta["files"].append(name)
        for line in content.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except ValueError:
                meta["corrupt_lines"] += 1
                continue
            if not isinstance(record, dict) or record.get("ts") is None:
                meta["corrupt_lines"] += 1
                continue
            try:
                record["ts"] = float(record["ts"])
            except (TypeError, ValueError):
                meta["corrupt_lines"] += 1
                continue
            samples.append(record)
    samples.sort(key=lambda item: item["ts"])
    return samples, meta


# ---------------------------------------------------------------------------
# Analysis
# ---------------------------------------------------------------------------
def evaluate_clock_value(clock: dict | None) -> tuple[str, list]:
    alerts: list = []
    if not clock:
        return "PASS", alerts
    level = "PASS"

    def add(lvl: str, name: str, msg: str) -> None:
        nonlocal level
        alerts.append({"level": lvl, "name": name, "msg": msg})
        if LEVEL_ORDER[lvl] > LEVEL_ORDER[level]:
            level = lvl

    if clock.get("error"):
        add("WARN", "clock_unavailable", f"clock error: {clock.get('error')}")
        return level, alerts
    stratum = clock.get("stratum")
    if stratum is None:
        add("WARN", "clock_unavailable", "stratum unavailable")
    elif int(stratum) >= CLOCK_STRATUM_WARN:
        add("WARN", "clock_stratum",
            f"stratum {stratum} >= {CLOCK_STRATUM_WARN} (RefID {clock.get('ref_id') or '?'}; local/offline ref baseline)")
    offset_ms = clock.get("offset_ms")
    if offset_ms is not None:
        if offset_ms > CLOCK_OFFSET_FAIL_MS:
            add("FAIL", "clock_offset", f"offset {offset_ms:.1f}ms > {CLOCK_OFFSET_FAIL_MS:.0f}ms")
        elif offset_ms > CLOCK_OFFSET_WARN_MS:
            add("WARN", "clock_offset", f"offset {offset_ms:.1f}ms > {CLOCK_OFFSET_WARN_MS:.0f}ms")
    leap = clock.get("leap")
    if leap and leap != "Normal":
        add("WARN", "clock_leap", f"leap status {leap}")
    return level, alerts


def analyze(samples: list, meta: dict, from_ts: float, to_ts: float) -> dict:
    window = [s for s in samples if from_ts < s["ts"] <= to_ts]
    # baseline = last sample at or before from_ts
    baseline = None
    for sample in samples:
        if sample["ts"] <= from_ts:
            baseline = sample
        else:
            break
    # ordered samples up to to_ts for interval pairing
    ordered = [s for s in samples if s["ts"] <= to_ts]
    if baseline is not None and (not ordered or ordered[0]["ts"] > baseline["ts"]):
        ordered = [baseline] + ordered
    window_ts = {id(s): True for s in window}

    totals = {
        "by_status": {}, "by_key_status": {}, "api_by_status": {}, "api_total": 0,
        "probe_by_status": {}, "probe_total": 0,
        "latency": {"buckets": {}, "count": 0, "sum": 0.0},
        "ttft": {"buckets": {}, "count": 0, "sum": 0.0},
        "prompt_tokens": 0, "cached_tokens": 0, "intervals": 0, "s5xx": 0, "total": 0,
    }
    restart_events: list = []
    seen_restart = set()
    queue = {"peak_waiting": 0, "peak_running": 0, "peak_kv_cache_usage_ratio": 0.0,
             "samples_with_waiting": 0, "max_waiting_streak": 0}
    health_levels = {"PASS": 0, "WARN": 0, "FAIL": 0}
    alert_counts: dict = {}
    alert_recent: list = []

    prev_sample = None
    for sample in ordered:
        in_window = id(sample) in window_ts
        m = sample.get("m")
        delta_stored = sample.get("delta") or {}
        if in_window:
            h = sample.get("health") or {}
            ok = h.get("ok", h.get("code") == 200)
            if not ok:
                health_levels["FAIL"] += 1
            else:
                health_levels["PASS"] += 1
            for alert in (sample.get("alerts") or []):
                name = alert.get("name") or "unknown"
                entry = alert_counts.setdefault(name, {"level": alert.get("level") or "WARN", "count": 0})
                entry["count"] += 1
                if LEVEL_ORDER.get(alert.get("level") or "WARN", 1) > LEVEL_ORDER.get(entry["level"], 1):
                    entry["level"] = alert.get("level")
                alert_recent.append({"ts": sample["ts"], "iso": format_iso(sample["ts"]),
                                     "level": alert.get("level"), "name": name,
                                     "msg": alert.get("msg")})
            if m:
                gauges = m.get("gauges") or {}
                waiting = int(gauges.get("requests_waiting", 0) or 0)
                running = int(gauges.get("requests_running", 0) or 0)
                kv_ratio = float(gauges.get("kv_cache_usage_ratio_max", 0.0) or 0.0)
                queue["peak_waiting"] = max(queue["peak_waiting"], waiting)
                queue["peak_running"] = max(queue["peak_running"], running)
                queue["peak_kv_cache_usage_ratio"] = round(max(queue["peak_kv_cache_usage_ratio"], kv_ratio), 6)
                if waiting > 0:
                    queue["samples_with_waiting"] += 1
                streak = int((sample.get("queue") or {}).get("waiting_streak", 0) or 0)
                queue["max_waiting_streak"] = max(queue["max_waiting_streak"], streak)
        # interval delta from previous sample snapshot
        if prev_sample is not None and m and prev_sample.get("m"):
            hint = bool(delta_stored.get("restart_detected")) if in_window else False
            d = interval_delta(prev_sample["m"], m, hint)
            if in_window:
                totals["intervals"] += 1
                totals["prompt_tokens"] += d["prompt_tokens"]
                totals["cached_tokens"] += d["cached_tokens"]
                accumulate_hist(totals["latency"], d["latency"]["buckets"], d["latency"]["count"], d["latency"]["sum"])
                accumulate_hist(totals["ttft"], d["ttft"]["buckets"], d["ttft"]["count"], d["ttft"]["sum"])
                for status, count in d["by_status"].items():
                    totals["by_status"][status] = totals["by_status"].get(status, 0) + count
                for key, count in d["by_key_status"].items():
                    totals["by_key_status"][key] = totals["by_key_status"].get(key, 0) + count
                    key_label, status = key.rsplit("|", 1)
                    if key_label == "unauthenticated":
                        totals["probe_by_status"][status] = totals["probe_by_status"].get(status, 0) + count
                        totals["probe_total"] += count
                    else:
                        totals["api_by_status"][status] = totals["api_by_status"].get(status, 0) + count
                        totals["api_total"] += count
        prev_sample = sample
        if in_window:
            for event in (sample.get("events") or []):
                if event.get("type") != "restart":
                    continue
                dedupe_key = (round(sample["ts"], 3), event.get("scope"))
                if dedupe_key in seen_restart:
                    continue
                seen_restart.add(dedupe_key)
                restart_events.append({
                    "ts": sample["ts"], "iso": format_iso(sample["ts"]),
                    "scope": event.get("scope"), "host": event.get("host"),
                    "reasons": event.get("reasons") or [], "detail": event.get("detail") or {},
                })
            if delta_stored.get("restart_detected"):
                dedupe_key = (round(sample["ts"], 3), "local")
                if dedupe_key not in seen_restart:
                    seen_restart.add(dedupe_key)
                    restart_events.append({
                        "ts": sample["ts"], "iso": format_iso(sample["ts"]),
                        "scope": "local", "host": sample.get("host"),
                        "reasons": ["counter_rollback"], "detail": {},
                    })

    totals["total"] = sum(totals["by_status"].values())
    totals["s5xx"] = split_status_counts(totals["by_status"])["5xx"]
    api_s5xx = split_status_counts(totals["api_by_status"])["5xx"]
    probe_s5xx = split_status_counts(totals["probe_by_status"])["5xx"]

    # downtime from health failures in window
    downtime_runs: list = []
    downtime_seconds = 0.0
    bad_start = None
    health_fail_samples = 0
    for sample in window:
        h = sample.get("health")
        if not h:
            continue
        ok = h.get("ok", h.get("code") == 200)
        ts = sample["ts"]
        if not ok:
            health_fail_samples += 1
            if bad_start is None:
                bad_start = ts
        elif bad_start is not None:
            secs = max(0.0, ts - bad_start)
            downtime_seconds += secs
            downtime_runs.append({"from_ts": bad_start, "to_iso": format_iso(bad_start),
                                  "to_ts": ts, "end_iso": format_iso(ts), "seconds": round(secs, 1)})
            bad_start = None
    if bad_start is not None:
        end_ts = max(to_ts, bad_start)
        secs = max(0.0, end_ts - bad_start)
        downtime_seconds += secs
        downtime_runs.append({"from_ts": bad_start, "from_iso": format_iso(bad_start),
                              "to_ts": end_ts, "end_iso": format_iso(end_ts),
                              "seconds": round(secs, 1), "open": True})

    # gaps between window samples
    gaps = []
    for idx in range(1, len(window)):
        gap = window[idx]["ts"] - window[idx - 1]["ts"]
        if gap > GAP_WARN_S:
            gaps.append(round(gap, 1))

    # kvcache: latest block <= to and growth over window points
    kv_points = [(s["ts"], s["kv"]) for s in ordered if s.get("kv")]
    latest_kv_ts = None
    latest_kv = None
    if kv_points:
        latest_kv_ts, latest_kv = kv_points[-1]
    kv_growth = None
    kv_span = None
    kv_eta = None
    if kv_points:
        win_points = [p for p in kv_points if from_ts < p[0] <= to_ts]
        if len(win_points) >= 2:
            first_ts, first_kv = win_points[0]
            last_ts, last_kv = win_points[-1]
            if first_kv.get("max_bytes") is not None and last_kv.get("max_bytes") is not None:
                span = last_ts - first_ts
                kv_span = round(span, 1)
                if span >= 120.0:
                    kv_growth = round((float(last_kv["max_bytes"]) - float(first_kv["max_bytes"])) / span * 3600.0, 1)
    if latest_kv and latest_kv.get("quota_bytes") and latest_kv.get("max_bytes") is not None:
        quota_bytes = float(latest_kv["quota_bytes"])
        if kv_growth is not None and kv_growth > 0:
            target = BASELINE_ETA_TARGET_RATIO * quota_bytes
            kv_eta = round(max(0.0, (target - float(latest_kv["max_bytes"])) / kv_growth), 2)

    # clock: latest <= to, worst offset inside window (or latest if no sys sample in window)
    clock_points = [(s["ts"], s["sys"]["clock"]) for s in ordered
                    if s.get("sys") and isinstance(s["sys"].get("clock"), dict)]
    clock_out: dict = {"available": False, "age_s": None, "latest": None, "worst_offset_ms": None,
                       "stratums": [], "verdict": "PASS", "alerts": []}
    if clock_points:
        latest_clock_ts, latest_clock = clock_points[-1]
        latest_clock = dict(latest_clock)
        latest_clock["sampled_at"] = latest_clock_ts
        in_win = [c for t, c in clock_points if from_ts < t <= to_ts]
        offsets = [abs(float(c.get("offset_ms"))) for c in (in_win or [latest_clock]) if c.get("offset_ms") is not None]
        stratums = sorted({int(c["stratum"]) for c in in_win if c.get("stratum") is not None})
        verdict, clock_alerts = evaluate_clock_value(latest_clock)
        for _t, c in clock_points:
            if from_ts < _t <= to_ts:
                lvl, extra_alerts = evaluate_clock_value(c)
                if LEVEL_ORDER[lvl] > LEVEL_ORDER[verdict]:
                    verdict = lvl
                for alert in extra_alerts:
                    if alert["name"] not in {a["name"] for a in clock_alerts}:
                        clock_alerts.append(alert)
        clock_out = {
            "available": True, "age_s": round(max(0.0, to_ts - latest_clock_ts), 1),
            "latest": {
                "stratum": latest_clock.get("stratum"), "ref_id": latest_clock.get("ref_id"),
                "ref_name": latest_clock.get("ref_name"), "offset_ms": latest_clock.get("offset_ms"),
                "system_time_ms": latest_clock.get("system_time_ms"),
                "last_offset_ms": latest_clock.get("last_offset_ms"),
                "rms_offset_ms": latest_clock.get("rms_offset_ms"),
                "leap": latest_clock.get("leap"),
                "ntp_synchronized": latest_clock.get("ntp_synchronized"),
                "sampled_at": latest_clock_ts, "sampled_iso": format_iso(latest_clock_ts),
            },
            "worst_offset_ms": round(max(offsets), 6) if offsets else None,
            "stratums": stratums,
            "verdict": verdict,
            "alerts": clock_alerts,
        }

    # alerts aggregate
    alert_recent.sort(key=lambda item: item["ts"])
    recent_tail = alert_recent[-10:]
    samples_with_alerts = sum(1 for s in window if s.get("alerts"))
    sample_level_counts = {"PASS": 0, "WARN": 0, "FAIL": 0}
    for s in window:
        lvl = s.get("level") or "PASS"
        if lvl in sample_level_counts:
            sample_level_counts[lvl] += 1

    ttft_summary = hist_summary(totals["ttft"])
    latency_summary = hist_summary(totals["latency"])
    cache_ratio = None
    if totals["prompt_tokens"] > 0:
        cache_ratio = round(min(1.0, max(0.0, totals["cached_tokens"] / float(totals["prompt_tokens"]))), 6)
    avg_interval = None
    if len(window) >= 2:
        avg_interval = round((window[-1]["ts"] - window[0]["ts"]) / float(len(window) - 1), 1)

    return {
        "tool": "route-a-sli", "version": SCHEMA_VERSION,
        "window": {"from_ts": from_ts, "to_ts": to_ts,
                   "from_iso": format_iso(from_ts) if from_ts > 0 else "beginning",
                   "to_iso": format_iso(to_ts)},
        "samples": {
            "files": meta["files"], "unreadable_files": meta["unreadable_files"],
            "truncated_files": meta.get("truncated_files", []),
            "corrupt_lines": meta["corrupt_lines"],
            "loaded": len(samples), "in_window": len(window), "intervals": totals["intervals"],
            "baseline_used": baseline is not None,
            "first_ts": window[0]["ts"] if window else None,
            "first_iso": format_iso(window[0]["ts"]) if window else None,
            "last_ts": window[-1]["ts"] if window else None,
            "last_iso": format_iso(window[-1]["ts"]) if window else None,
            "avg_interval_s": avg_interval, "gaps_over_60s": gaps,
        },
        "availability": {
            "total_requests": totals["total"], "5xx": totals["s5xx"],
            "availability": availability(totals["total"], totals["s5xx"]),
            "api": {"total": totals["api_total"], "5xx": api_s5xx,
                    "availability": availability(totals["api_total"], api_s5xx)},
            "unauthenticated": {"total": totals["probe_total"], "5xx": probe_s5xx},
            "by_status": dict(sorted(totals["by_status"].items())),
            "api_by_status": dict(sorted(totals["api_by_status"].items())),
            "probe_by_status": dict(sorted(totals["probe_by_status"].items())),
            "reconciliation_note": REQUEST_ACCOUNTING_NOTE,
        },
        "requests": {
            "total": totals["total"], "by_status": dict(sorted(totals["by_status"].items())),
            "classes": split_status_counts(totals["by_status"]),
            "by_key_status": dict(sorted(totals["by_key_status"].items())),
        },
        "latency": {"ttft": ttft_summary, "total": latency_summary},
        "cache": {
            "prompt_tokens": totals["prompt_tokens"], "cached_tokens": totals["cached_tokens"],
            "hit_ratio": cache_ratio,
        },
        "queue": queue,
        "kvcache": {
            "available": latest_kv is not None,
            "age_s": round(max(0.0, to_ts - latest_kv_ts), 1) if latest_kv_ts is not None else None,
            "quota_gib": latest_kv.get("quota_gib") if latest_kv else None,
            "quota_bytes": latest_kv.get("quota_bytes") if latest_kv else None,
            "max_ratio": latest_kv.get("max_ratio") if latest_kv else None,
            "max_bytes": latest_kv.get("max_bytes") if latest_kv else None,
            "nodes": latest_kv.get("nodes") if latest_kv else None,
            "growth_bytes_per_hour": kv_growth,
            "eta_hours_to_80pct": kv_eta,
            "growth_span_s": kv_span,
            "observer_eta_hours": latest_kv.get("eta_hours_to_80pct") if latest_kv else None,
            "sampled_at": latest_kv_ts, "sampled_iso": format_iso(latest_kv_ts) if latest_kv_ts else None,
        },
        "restarts": {"count": len(restart_events), "events": restart_events},
        "downtime": {
            "seconds": round(downtime_seconds, 1), "health_fail_samples": health_fail_samples,
            "runs": downtime_runs, "method": DOWNTIME_METHOD,
        },
        "clock": clock_out,
        "alerts": {
            "samples_with_alerts": samples_with_alerts,
            "sample_levels": sample_level_counts,
            "by_name": alert_counts,
            "recent": recent_tail,
        },
        "notes": [
            REQUEST_ACCOUNTING_NOTE,
            "percentiles are interpolated from Prometheus histogram bucket deltas (bucket resolution 0.01..300s); over_range=true means the percentile exceeds the last finite bucket (300s).",
            "window deltas start after the baseline sample at/before --since; boundary error is at most one 30s sample interval.",
        ],
    }


def print_human(result: dict) -> None:
    w = result["window"]
    s = result["samples"]
    print(f"route-a-sli  {w['from_iso']} .. {w['to_iso']}")
    print(f"samples      files={len(s['files'])} loaded={s['loaded']} in_window={s['in_window']} "
          f"intervals={s['intervals']} avg_interval={s['avg_interval_s']}s gaps>60s={len(s['gaps_over_60s'])} corrupt={s['corrupt_lines']}")
    av = result["availability"]
    av_pct = f"{av['availability'] * 100:.2f}%" if av["availability"] is not None else "n/a"
    api_av = f"{av['api']['availability'] * 100:.2f}%" if av["api"]["availability"] is not None else "n/a"
    print(f"availability {av_pct}  total={av['total_requests']} 5xx={av['5xx']} | "
          f"api total={av['api']['total']} avail={api_av} 5xx={av['api']['5xx']} | "
          f"unauth/probe total={av['unauthenticated']['total']}")
    by_status = " ".join(f"{k}={v}" for k, v in result["requests"]["by_status"].items()) or "none"
    print(f"requests     {by_status}")
    for label, key in (("ttft", "ttft"), ("latency", "total")):
        h = result["latency"][key]
        if h["count"] > 0:
            print(f"{label:<12} n={h['count']} P50={h['p50_ms']}ms P95={h['p95_ms']}ms P99={h['p99_ms']}ms "
                  f"mean={ms(h['mean_s'])}ms over_range={h['over_range']}")
        else:
            print(f"{label:<12} n=0")
    cache = result["cache"]
    ratio = f"{cache['hit_ratio'] * 100:.1f}%" if cache["hit_ratio"] is not None else "n/a"
    print(f"cache        prompt_tokens={cache['prompt_tokens']} cached_tokens={cache['cached_tokens']} hit_ratio={ratio}")
    q = result["queue"]
    print(f"queue        peak_waiting={q['peak_waiting']} peak_running={q['peak_running']} "
          f"waiting_samples={q['samples_with_waiting']} max_streak={q['max_waiting_streak']}")
    kv = result["kvcache"]
    if kv["available"]:
        ratio_txt = f"{kv['max_ratio'] * 100:.1f}%" if kv["max_ratio"] is not None else "n/a"
        growth_txt = f"{kv['growth_bytes_per_hour'] / GIB:.2f}GiB/h" if kv["growth_bytes_per_hour"] is not None else "n/a"
        eta_txt = f"{kv['eta_hours_to_80pct']:.1f}h" if kv["eta_hours_to_80pct"] is not None else "n/a"
        nodes = len(kv["nodes"] or {}) if isinstance(kv["nodes"], dict) else 0
        print(f"kvcache      quota={kv['quota_gib']}GiB max_ratio={ratio_txt} bytes={kv['max_bytes']} "
              f"growth={growth_txt} eta_80={eta_txt} nodes={nodes} age={kv['age_s']}s")
    else:
        print("kvcache      n/a (no kv samples)")
    restarts = result["restarts"]
    print(f"restarts     count={restarts['count']}")
    for event in restarts["events"][:10]:
        print(f"  restart    {event['iso']} scope={event['scope']} host={event['host']} reasons={','.join(event['reasons'])}")
    down = result["downtime"]
    print(f"downtime     {down['seconds']}s health_fail_samples={down['health_fail_samples']}")
    clock = result["clock"]
    if clock["available"]:
        latest = clock["latest"]
        synced = latest.get("ntp_synchronized")
        synced_txt = "n/a" if synced is None else ("yes" if synced else "no")
        print(f"clock        verdict={clock['verdict']} stratum={latest['stratum']} offset={latest['offset_ms']}ms "
              f"leap={latest['leap']} ntp_synced={synced_txt} age={clock['age_s']}s")
    else:
        print("clock        n/a (no clock samples)")
    alerts = result["alerts"]
    lv = alerts["sample_levels"]
    print(f"alerts       samples_with_alerts={alerts['samples_with_alerts']} PASS={lv['PASS']} WARN={lv['WARN']} FAIL={lv['FAIL']}")
    for name, info in sorted(alerts["by_name"].items(), key=lambda pair: (-pair[1]["count"], pair[0])):
        print(f"  alert      {info['level']} {name} x{info['count']}")


# ---------------------------------------------------------------------------
# Self-test (temp dir only, cleaned up)
# ---------------------------------------------------------------------------
def run_self_test() -> int:
    tmp = tempfile.mkdtemp(prefix="route-a-sli-selftest-")
    results: list = []

    def check(name: str, cond, detail: str = "") -> None:
        results.append((name, bool(cond)))
        print(f"SELF-TEST {'PASS' if bool(cond) else 'FAIL'} {name}" + ("" if cond else f" detail={str(detail)[:160]}"))

    def snap(req_ks, prompt, cached, lat_delays, ttft_delays, waiting=0, running=0):
        edges = [0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0]

        def buckets(delays):
            return {str(edge): sum(1 for d in delays if d <= edge) for edge in edges}
        return {
            "requests": {"by_key_status": dict(req_ks), "total": sum(req_ks.values())},
            "gauges": {"requests_running": running, "requests_waiting": waiting, "generation_tokens_running": 0,
                       "kv_cache_usage_ratio_max": 0.0, "device_memory_bytes": 0, "device_memory_peak_bytes": 0},
            "counters": {"prompt_tokens_total": prompt, "prompt_tokens_cached_total": cached,
                         "generation_tokens_total": 0, "mtp_drafted_total": 0, "mtp_accepted_total": 0,
                         "decode_rounds_total": 0, "client_disconnections_total": 0, "preemptions_total": 0},
            "hist": {"latency": {"buckets": buckets(lat_delays), "sum": round(sum(lat_delays), 6), "count": len(lat_delays)},
                     "ttft": {"buckets": buckets(ttft_delays), "sum": round(sum(ttft_delays), 6), "count": len(ttft_delays)}},
        }

    base = datetime(2026, 12, 24, 13, 0, 0, tzinfo=timezone.utc).timestamp()
    try:
        observer_dir = os.path.join(tmp, "state", "observer")
        os.makedirs(observer_dir)
        samples = []
        m0 = snap({"file-1|200": 100, "unauthenticated|200": 10}, 1000, 900, [0.2] * 4, [0.1] * 4)
        samples.append({"v": 1, "ts": base, "iso": format_iso(base), "host": "t", "level": "PASS",
                        "health": {"code": 200, "ok": True}, "metrics_ok": True, "m": m0,
                        "delta": {"no_baseline": True}, "alerts": []})
        m1 = snap({"file-1|200": 104, "file-1|500": 1, "unauthenticated|200": 18},
                  1100, 980, [0.2] * 4 + [0.2, 0.3, 4.0, 0.15], [0.1] * 4 + [0.1, 0.15, 0.2, 0.3],
                  waiting=0, running=0)
        samples.append({"v": 1, "ts": base + 30, "iso": format_iso(base + 30), "host": "t", "level": "FAIL",
                        "health": {"code": 200, "ok": True}, "metrics_ok": True, "m": m1,
                        "delta": {"restart_detected": False}, "alerts": [{"level": "FAIL", "name": "http_error_rate", "msg": "x"}]})
        m2 = snap({"file-1|200": 106, "file-1|500": 1, "unauthenticated|200": 26},
                  1200, 1070, [0.2] * 4 + [0.2, 0.3, 4.0, 0.15, 0.2, 0.25],
                  [0.1] * 4 + [0.1, 0.15, 0.2, 0.3, 0.12, 0.13], waiting=2, running=1)
        samples.append({"v": 1, "ts": base + 60, "iso": format_iso(base + 60), "host": "t", "level": "WARN",
                        "health": {"code": 503, "ok": False}, "metrics_ok": True, "m": m2,
                        "delta": {"restart_detected": False}, "events": [
                            {"type": "restart", "scope": "local", "host": "t", "reasons": ["counter_rollback"],
                             "detail": {"uptime_seconds": 12.0}}],
                        "kv": {"sampled_at": base + 60, "quota_gib": 200, "quota_bytes": 200 * GIB,
                               "max_ratio": 0.15, "max_bytes": 30 * GIB,
                               "nodes": {"rank0": {"ratio": 0.15}}, "eta_hours_to_80pct": None},
                        "sys": {"clock": {"stratum": 10, "ref_id": "7F7F0101", "ref_name": "", "offset_ms": 0.0,
                                          "leap": "Normal", "ntp_synchronized": False}},
                        "alerts": [{"level": "WARN", "name": "probe_stale", "msg": "x"}]})
        path = os.path.join(observer_dir, format_iso(base)[:10] + ".jsonl.gz")
        with gzip.open(path, "wt", encoding="utf-8") as handle:
            for sample in samples:
                handle.write(json.dumps(sample) + "\n")
        loaded, meta = load_samples(observer_dir, base - 600, base + 120)
        check("load_samples", len(loaded) == 3 and "corrupt_lines" in meta)
        result = analyze(loaded, meta, base, base + 90)
        av = result["availability"]
        check("requests_delta", result["requests"]["total"] == 23 and result["requests"]["by_status"].get("500") == 1,
              json.dumps(result["requests"]["by_status"]))
        check("api_vs_probe_split", av["api"]["total"] == 7 and av["unauthenticated"]["total"] == 16,
              json.dumps(av))
        ttft = result["latency"]["ttft"]
        check("ttft_hist", ttft["count"] == 6 and ttft["p50_ms"] is not None and ttft["p95_ms"] is not None,
              json.dumps(ttft))
        check("cache_ratio", result["cache"]["prompt_tokens"] == 200 and result["cache"]["cached_tokens"] == 170
              and result["cache"]["hit_ratio"] == 0.85, json.dumps(result["cache"]))
        check("queue_peak", result["queue"]["peak_waiting"] == 2 and result["queue"]["samples_with_waiting"] == 1)
        check("restarts_list", result["restarts"]["count"] == 1
              and result["restarts"]["events"][0]["scope"] == "local", json.dumps(result["restarts"]))
        check("downtime_30s", result["downtime"]["seconds"] == 30.0 and result["downtime"]["health_fail_samples"] == 1,
              json.dumps(result["downtime"]))
        check("clock_warn", result["clock"]["verdict"] == "WARN"
              and result["clock"]["latest"]["stratum"] == 10, json.dumps(result["clock"]))
        check("kvcache_latest", result["kvcache"]["available"] and result["kvcache"]["max_ratio"] == 0.15)
        # restart delta computation from snapshots
        d = interval_delta(m0, m1, False)
        check("interval_delta", d["by_status"] == {"200": 12, "500": 1} and d["ttft"]["count"] == 4
              and d["prompt_tokens"] == 100 and d["cached_tokens"] == 80, json.dumps(d["by_status"]))
        d_reset = interval_delta(m1, m0, False)
        check("rollback_auto_detected", d_reset["restart"] is True)
        h = hist_percentiles({"0.01": 0, "0.05": 5, "0.1": 10}, 10)
        check("percentile_interpolation", h["p50"] == 0.05 and h["p95"] == 0.095, json.dumps(h))
        # corrupt line tolerance
        with open(path, "ab") as handle:
            handle.write(gzip.compress(b"{bad json}\n"))
        loaded2, meta2 = load_samples(observer_dir, base - 600, base + 120)
        check("corrupt_line_tolerated", len(loaded2) == 3 and meta2["corrupt_lines"] == 1, json.dumps(meta2))
        # truncated gzip tail member after a valid member: keep earlier samples, flag file
        good_tail = gzip.compress((json.dumps({"v": 1, "ts": base + 90, "iso": format_iso(base + 90), "host": "t"}) + "\n").encode())
        bad_tail = gzip.compress((json.dumps({"v": 1, "ts": base + 120, "iso": format_iso(base + 120), "host": "t"}) + "\n").encode())[:18]
        with open(path, "ab") as handle:
            handle.write(good_tail)
            handle.write(bad_tail)
        loaded3, meta3 = load_samples(observer_dir, base - 600, base + 120)
        check("truncated_gzip_member_tolerated",
              len(loaded3) == 4 and path.endswith(".jsonl.gz") and os.path.basename(path) in meta3["truncated_files"],
              json.dumps(meta3))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    failed = [name for name, ok in results if not ok]
    ok = not failed
    print(f"SELF-TEST {'PASS' if ok else 'FAIL'} {len(results) - len(failed)}/{len(results)} checks")
    return 0 if ok else 2


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def default_observer_dir() -> str:
    base = os.environ.get("ROUTE_A_BASE", "/root/route-a-1214")
    state_dir = os.environ.get("ROUTE_A_STATE_DIR", os.path.join(base, "state"))
    return os.environ.get("ROUTE_A_OBSERVER_DIR", os.path.join(state_dir, "observer"))


def main(argv: list) -> int:
    parser = argparse.ArgumentParser(
        prog="route-a-sli",
        description="Query Route-A observer history: availability, status counts, TTFT/latency percentiles, cache, queue, kvcache ETA, restarts, clock.",
    )
    parser.add_argument("--since", default="1h", help="window relative to now/--to, e.g. 10m, 1h, 24h, 7d, all (default 1h)")
    parser.add_argument("--from", dest="from_raw", help="absolute start (epoch or ISO8601 UTC); overrides --since")
    parser.add_argument("--to", dest="to_raw", help="absolute end (epoch or ISO8601 UTC); default now")
    parser.add_argument("--observer-dir", help="observer history dir (default $ROUTE_A_STATE_DIR/observer or /root/route-a-1214/state/observer)")
    parser.add_argument("--json", action="store_true", help="print JSON instead of the human report")
    parser.add_argument("--self-test", action="store_true", help="run built-in self-test in a temp dir")
    args = parser.parse_args(argv)

    if args.self_test:
        return run_self_test()
    to_ts = parse_ts(args.to_raw) if args.to_raw else time.time()
    if args.from_raw:
        from_ts = parse_ts(args.from_raw)
    else:
        window_s = parse_window(args.since)
        from_ts = 0.0 if window_s is None else max(0.0, to_ts - window_s)
    observer_dir = args.observer_dir or default_observer_dir()
    samples, meta = load_samples(observer_dir, from_ts, to_ts)
    window = [s for s in samples if from_ts < s["ts"] <= to_ts]
    if not window:
        message = f"route-a-sli WARN no samples in window ({format_iso(from_ts) if from_ts > 0 else 'beginning'} .. {format_iso(to_ts)}) dir={observer_dir} files={len(meta['files'])}"
        if args.json:
            print(json.dumps({"tool": "route-a-sli", "error": "no_samples", "observer_dir": observer_dir,
                              "files": meta["files"], "from_ts": from_ts, "to_ts": to_ts}, ensure_ascii=False))
        else:
            print(message)
        return 1
    result = analyze(samples, meta, from_ts, to_ts)
    interval_count = result["samples"]["intervals"]
    if interval_count == 0:
        result["warning"] = "only one sample in window (no interval deltas yet; wait >=30s for a second observer sample)"
    result["verdict"] = "PASS" if interval_count > 0 else "WARN"
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        print_human(result)
        if interval_count == 0:
            print("WARN         only one sample in window; request/latency deltas need at least two samples")
        else:
            print(f"PASS route-a-sli: intervals={interval_count} samples={len(window)} window={format_iso(from_ts) if from_ts > 0 else 'beginning'}..{format_iso(to_ts)}")
    return 0 if interval_count > 0 else 1


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001
        print(f"route-a-sli FAIL error: {type(exc).__name__}: {str(exc)[:200]}")
        sys.exit(2)
