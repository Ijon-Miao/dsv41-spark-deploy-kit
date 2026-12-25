#!/usr/bin/env python3
"""route-a-cache-report.py — prompt 缓存 ROI 账本离线报表（只读）。

读取 dsv41-prompt-cache-history.sh 写入的 JSONL（默认
/root/route-a-1214/state/cache-history/YYYYMMDD.jsonl），输出 Markdown 或 CSV：
命中率、每请求 prompt、RAM states/evicted、快照数/字节与小时增量、
disk restoring 次数/tokens、每 GiB 快照换回的 prefill 秒数、到 160/200 GiB 的 ETA、
以及“保留 / 降配 / 调大 RAM 缓存”三选项收益-风险表。

不读取 prompt 文本、API key 或客户端身份。
退出码：0 = PASS，1 = WARN，2 = FAIL。
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

GIB = 1024 ** 3
MIB = 1024 ** 2
DEFAULT_CACHE_HISTORY_DIR = "/root/route-a-1214/state/cache-history"
DEFAULT_PROMPT_DISK_GIB = 200.0
DEFAULT_PROMPT_CACHE_GIB = 2.0
DEFAULT_BENCH_FAST_TPS = 3257.0
DEFAULT_BENCH_SLOW_TPS = 1629.0
# 实测 1M 快照：938,095,056 B / 1,046,991 tokens ≈ 896 B/token。
DEFAULT_BYTES_PER_TOKEN = 896.0
DEFAULT_HIT_WARN_PCT = 85.0
DEFAULT_KVCACHE_WARN_PCT = 70.0
DEFAULT_KVCACHE_FAIL_PCT = 85.0
DEFAULT_ETA_WARN_HOURS = 24.0
DEFAULT_STALE_MINUTES = 15.0
DEFAULT_MAX_GAP_SECONDS = 600.0  # 采集器 timer 间隔 5min，2× 间隔视为缺口
DEFAULT_GAP_CHECK_HOURS = 24.0

def dig(data: Any, *keys: str, default: Any = None) -> Any:
    """安全读取嵌套字典字段。"""
    cur = data
    for key in keys:
        if not isinstance(cur, dict) or key not in cur:
            return default
        cur = cur[key]
    return cur


def as_float(value: Any, default: float | None = None) -> float | None:
    if value is None or isinstance(value, bool):
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def as_num_text(value: float | None, digits: int = 2) -> str:
    if value is None:
        return "N/A"
    return f"{value:.{digits}f}"


def load_samples(paths: Iterable[Path]) -> tuple[list[dict[str, Any]], list[str]]:
    samples: list[dict[str, Any]] = []
    errors: list[str] = []
    for path in paths:
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            errors.append(f"{path}: {exc}")
            continue
        for lineno, line in enumerate(text.splitlines(), 1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                row = json.loads(stripped)
            except json.JSONDecodeError:
                errors.append(f"{path}:{lineno}: invalid JSON")
                continue
            if not isinstance(row, dict) or as_float(row.get("epoch")) is None:
                errors.append(f"{path}:{lineno}: missing epoch")
                continue
            samples.append(row)
    samples.sort(key=lambda row: as_float(row.get("epoch"), 0.0) or 0.0)
    return samples, errors


def discover_paths(directory: Path, files: list[str], days: float | None) -> list[Path]:
    if files:
        return [Path(item) for item in files]
    if not directory.is_dir():
        return []
    candidates = sorted(
        p for p in directory.iterdir()
        if p.is_file() and len(p.name) == 14 and p.name.endswith(".jsonl") and p.name[:8].isdigit()
    )
    if days and days > 0 and candidates:
        # 以最新文件日期为基准列出最近 N+1 天文件，避免把 30 天历史都读入。
        latest = candidates[-1].name[:8]
        try:
            latest_dt = datetime.strptime(latest, "%Y%m%d")
            cutoff = latest_dt.timestamp() - (days + 1) * 86400
            candidates = [p for p in candidates if p.stat().st_mtime >= cutoff]
        except (ValueError, OSError):
            pass
    return candidates


def filter_samples(
    samples: list[dict[str, Any]],
    since: float | None,
    until: float | None,
    days: float | None,
) -> list[dict[str, Any]]:
    result = list(samples)
    if result and days and days > 0 and since is None and until is None:
        last_epoch = as_float(result[-1].get("epoch"), 0.0) or 0.0
        since = last_epoch - days * 86400.0
    if since is not None:
        result = [r for r in result if (as_float(r.get("epoch"), 0.0) or 0.0) >= since]
    if until is not None:
        result = [r for r in result if (as_float(r.get("epoch"), 0.0) or 0.0) <= until]
    return result


def counter_delta_events(
    samples: list[dict[str, Any]],
    getter: Callable[[dict[str, Any]], float | None],
) -> tuple[float, list[int]]:
    """单调计数器增量；回退视为进程重启：计入重启后首个累计值并记录回退样本下标。"""
    total = 0.0
    reset_indices: list[int] = []
    prev: float | None = None
    for index, sample in enumerate(samples):
        value = getter(sample)
        if value is None:
            continue
        if prev is not None:
            if value >= prev:
                total += value - prev
            else:
                reset_indices.append(index)
                total += value
        prev = value
    return total, reset_indices


def counter_delta(samples: list[dict[str, Any]], getter: Callable[[dict[str, Any]], float | None]) -> tuple[float, int]:
    """对单调计数器求增量；遇到回退视为进程重启，计入重启后首个累计值并计 1 次 reset。"""
    total, reset_indices = counter_delta_events(samples, getter)
    return total, len(reset_indices)


def merged_reset_count(event_lists: Iterable[Iterable[int]]) -> int:
    """多个同步回退的指标按样本下标并集计数，避免同一重启被重复累加。"""
    merged: set[int] = set()
    for events in event_lists:
        merged.update(events)
    return len(merged)


def find_gaps(
    samples: list[dict[str, Any]],
    max_gap_seconds: float,
    since: float | None = None,
    until: float | None = None,
) -> list[dict[str, float]]:
    if max_gap_seconds <= 0:
        return []
    points: list[float] = []
    for sample in samples:
        epoch = as_float(sample.get("epoch"), 0.0) or 0.0
        if since is not None and epoch < since:
            continue
        if until is not None and epoch > until:
            continue
        points.append(epoch)
    points.sort()
    gaps: list[dict[str, float]] = []
    for t0, t1 in zip(points, points[1:]):
        dt = t1 - t0
        if dt > max_gap_seconds:
            gaps.append({"start": t0, "end": t1, "seconds": dt})
    return gaps


def last_value(samples: list[dict[str, Any]], getter: Callable[[dict[str, Any]], float | None]) -> float | None:
    for sample in reversed(samples):
        value = getter(sample)
        if value is not None:
            return value
    return None


def first_value(samples: list[dict[str, Any]], getter: Callable[[dict[str, Any]], float | None]) -> float | None:
    for sample in samples:
        value = getter(sample)
        if value is not None:
            return value
    return None


def parse_iso_epoch(text: str | None) -> float | None:
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def epoch_to_utc(epoch: float | None) -> str:
    if epoch is None:
        return "N/A"
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def sample_hour_label(sample: dict[str, Any]) -> str:
    ts = sample.get("ts")
    if isinstance(ts, str) and len(ts) >= 13:
        return ts[:13]
    epoch = as_float(sample.get("epoch"), 0.0) or 0.0
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H")


def compute_report(
    samples: list[dict[str, Any]],
    *,
    errors: list[str] | None = None,
    prompt_disk_gib: float = DEFAULT_PROMPT_DISK_GIB,
    prompt_cache_gib: float = DEFAULT_PROMPT_CACHE_GIB,
    warn_gib: float | None = None,
    bench_fast_tps: float = DEFAULT_BENCH_FAST_TPS,
    bench_slow_tps: float = DEFAULT_BENCH_SLOW_TPS,
    bytes_per_token: float = DEFAULT_BYTES_PER_TOKEN,
    hit_warn_pct: float = DEFAULT_HIT_WARN_PCT,
    kvcache_warn_pct: float = DEFAULT_KVCACHE_WARN_PCT,
    kvcache_fail_pct: float = DEFAULT_KVCACHE_FAIL_PCT,
    eta_warn_hours: float = DEFAULT_ETA_WARN_HOURS,
    max_gap_seconds: float = DEFAULT_MAX_GAP_SECONDS,
) -> dict[str, Any]:
    warnings: list[dict[str, str]] = []
    errors = list(errors or [])

    def warn(code: str, message: str, severity: str = "WARN") -> None:
        warnings.append({"code": code, "severity": severity, "message": message})

    if errors:
        warn("bad_jsonl_lines", f"{len(errors)} 行 JSONL 无法解析", "WARN")
    if not samples:
        warn("no_samples", "未找到可用样本", "FAIL")
    elif len(samples) < 2:
        warn("insufficient_samples", f"仅 {len(samples)} 个样本，无法计算窗口增量/ETA")

    if samples:
        first_epoch = as_float(samples[0].get("epoch"), 0.0) or 0.0
        last_epoch = as_float(samples[-1].get("epoch"), 0.0) or 0.0
    else:
        first_epoch = last_epoch = 0.0
    span_hours = max(0.0, (last_epoch - first_epoch) / 3600.0)

    # /metrics 计数增量
    req_done_delta, req_events = counter_delta_events(samples, lambda s: as_float(dig(s, "req", "done")))
    prompt_delta, prompt_events = counter_delta_events(samples, lambda s: as_float(dig(s, "tok", "prompt")))
    cached_delta, cached_events = counter_delta_events(samples, lambda s: as_float(dig(s, "tok", "cached")))
    gen_delta, gen_events = counter_delta_events(samples, lambda s: as_float(dig(s, "tok", "gen")))
    pre_s_delta, pre_events = counter_delta_events(samples, lambda s: as_float(dig(s, "hist", "pre_s")))
    dec_s_delta, dec_events = counter_delta_events(samples, lambda s: as_float(dig(s, "hist", "dec_s")))
    lat_s_delta, lat_events = counter_delta_events(samples, lambda s: as_float(dig(s, "hist", "lat_s")))
    lat_n_delta, lat_n_events = counter_delta_events(samples, lambda s: as_float(dig(s, "hist", "lat_n")))

    gaps = find_gaps(samples, max_gap_seconds)
    gap_seconds = sum(gap["seconds"] for gap in gaps)
    if gaps:
        warn(
            "telemetry_gap",
            f"检测到 {len(gaps)} 个遥测缺口（>{max_gap_seconds:g}s，合计 {gap_seconds:.0f}s，"
            f"最大 {max(gap['seconds'] for gap in gaps):.0f}s）",
        )

    uncached_delta = max(0.0, prompt_delta - cached_delta)
    latest_prompt = last_value(samples, lambda s: as_float(dig(s, "tok", "prompt"))) or 0.0
    latest_cached = last_value(samples, lambda s: as_float(dig(s, "tok", "cached"))) or 0.0
    latest_done = last_value(samples, lambda s: as_float(dig(s, "req", "done"))) or 0.0

    hit_ratio_window = (cached_delta / prompt_delta * 100.0) if prompt_delta > 0 else None
    hit_ratio_cum = (latest_cached / latest_prompt * 100.0) if latest_prompt > 0 else None
    hit_ratio = hit_ratio_window if hit_ratio_window is not None else hit_ratio_cum
    hit_ratio_basis = "window" if hit_ratio_window is not None else "cumulative"

    request_delta = req_done_delta if req_done_delta > 0 else lat_n_delta
    per_request_prompt = (prompt_delta / request_delta) if request_delta > 0 else (
        latest_prompt / latest_done if latest_done > 0 else None
    )
    per_request_cached = (cached_delta / request_delta) if request_delta > 0 else None
    per_request_output = (gen_delta / request_delta) if request_delta > 0 else None

    runtime_uncached_tps = (uncached_delta / pre_s_delta) if pre_s_delta > 0 and uncached_delta > 0 else None
    runtime_prompt_tps = (prompt_delta / pre_s_delta) if pre_s_delta > 0 and prompt_delta > 0 else None

    # RAM 缓存状态
    cache_known = bool(last_value(samples, lambda s: as_float(dig(s, "cache", "known"), 0.0)) or 0.0)
    ram_states = last_value(samples, lambda s: as_float(dig(s, "cache", "states"))) or 0.0
    ram_held_mib = last_value(samples, lambda s: as_float(dig(s, "cache", "held_mib"))) or 0.0
    ram_spare_mib = last_value(samples, lambda s: as_float(dig(s, "cache", "spare_mib"))) or 0.0
    ram_budget_mib = last_value(samples, lambda s: as_float(dig(s, "cache", "budget_mib"))) or 0.0
    ram_evicted_delta, _ = counter_delta(samples, lambda s: as_float(dig(s, "cache", "evicted")))
    ram_hits_delta, _ = counter_delta(samples, lambda s: as_float(dig(s, "cache", "hits")))
    ram_misses_delta, _ = counter_delta(samples, lambda s: as_float(dig(s, "cache", "misses")))
    ram_recalled_delta, _ = counter_delta(samples, lambda s: as_float(dig(s, "cache", "recalled")))
    ram_failed_delta, _ = counter_delta(samples, lambda s: as_float(dig(s, "cache", "failed")))
    # 仅 /metrics 单调计数器参与 reset 次数并集；cache.* 来自日志解析，瞬态 logs_unavailable 会归零，
    # 不能作为引擎重启判据。
    resets = merged_reset_count([
        req_events, prompt_events, cached_events, gen_events,
        pre_events, dec_events, lat_events, lat_n_events,
    ])
    if resets > 0:
        warn("counter_reset", f"检测到计数器回退/引擎重启 {resets} 次，增量按正值累计")
    ram_evicted_last = last_value(samples, lambda s: as_float(dig(s, "cache", "evicted")))
    ram_failed_last = last_value(samples, lambda s: as_float(dig(s, "cache", "failed")))
    ram_recalled_last = last_value(samples, lambda s: as_float(dig(s, "cache", "recalled")))
    ram_recall_failed_last = last_value(samples, lambda s: as_float(dig(s, "cache", "recall_failed")))

    mib_per_state = (ram_held_mib / ram_states) if ram_states > 0 else None
    configured_budget_mib = prompt_cache_gib * 1024.0
    states_at_configured = (
        ram_states * configured_budget_mib / ram_held_mib
        if ram_states > 0 and ram_held_mib > 0 else None
    )
    budget_mismatch = (
        cache_known and ram_budget_mib > 0 and abs(ram_budget_mib - configured_budget_mib) > 1.0
    )

    # kvcache 快照与增量
    kv_count_first = first_value(samples, lambda s: as_float(dig(s, "kv", "count"))) or 0.0
    kv_count_last = last_value(samples, lambda s: as_float(dig(s, "kv", "count"))) or 0.0
    kv_bytes_first = first_value(samples, lambda s: as_float(dig(s, "kv", "bytes"))) or 0.0
    kv_bytes_last = last_value(samples, lambda s: as_float(dig(s, "kv", "bytes"))) or 0.0
    kv_count_net = kv_count_last - kv_count_first
    kv_bytes_net = kv_bytes_last - kv_bytes_first
    quota_bytes = prompt_disk_gib * GIB
    target_warn_gib = (
        (prompt_disk_gib * kvcache_warn_pct / 100.0) if warn_gib is None else warn_gib
    )
    warn_target_bytes = target_warn_gib * GIB
    kv_usage_pct = (kv_bytes_last / quota_bytes * 100.0) if quota_bytes > 0 else 0.0

    intervals: list[dict[str, float | str]] = []
    for prev, cur in zip(samples, samples[1:]):
        t0 = as_float(prev.get("epoch"), 0.0) or 0.0
        t1 = as_float(cur.get("epoch"), 0.0) or 0.0
        dt = t1 - t0
        if dt <= 0:
            continue
        b0 = as_float(dig(prev, "kv", "bytes"), 0.0) or 0.0
        b1 = as_float(dig(cur, "kv", "bytes"), 0.0) or 0.0
        c0 = as_float(dig(prev, "kv", "count"), 0.0) or 0.0
        c1 = as_float(dig(cur, "kv", "count"), 0.0) or 0.0
        intervals.append({
            "start": t0,
            "end": t1,
            "dt_hours": dt / 3600.0,
            "delta_bytes": b1 - b0,
            "delta_count": c1 - c0,
            "rate_gib_h": (b1 - b0) / GIB / (dt / 3600.0),
            "rate_files_h": (c1 - c0) / (dt / 3600.0),
            "hour": sample_hour_label(cur),
        })

    avg_rate_bytes_h = (kv_bytes_net / span_hours) if span_hours > 0 else None
    # File-time (kv.newest mtime) estimate alongside the sampling-window rate: the collector
    # stores the newest snapshot mtime; its advance brackets when files actually landed.
    # Samples with an empty kvcache carry the sentinel newest=0 and must be ignored.
    newest_values = [
        v for v in (as_float(dig(s, "kv", "newest")) for s in samples)
        if v is not None and v > 0
    ]
    kv_newest_first = newest_values[0] if newest_values else None
    kv_newest_last = newest_values[-1] if newest_values else None
    file_span_hours = (
        (kv_newest_last - kv_newest_first) / 3600.0
        if kv_newest_first is not None and kv_newest_last is not None and kv_newest_last > kv_newest_first
        else None
    )
    file_rate_bytes_h = (kv_bytes_net / file_span_hours) if file_span_hours and file_span_hours > 0 else None
    positive_rates = [iv["rate_gib_h"] * GIB for iv in intervals if iv["delta_bytes"] > 0]
    peak_rate_bytes_h = max(positive_rates) if positive_rates else None
    recent_intervals = [
        iv for iv in intervals
        if (iv["end"] >= last_epoch - 3600.0) and (iv["dt_hours"] > 0)
    ]
    recent_rate_bytes_h: float | None = None
    if recent_intervals:
        recent_delta = sum(iv["delta_bytes"] for iv in recent_intervals)
        recent_hours = sum(iv["dt_hours"] for iv in recent_intervals)
        if recent_hours > 0:
            recent_rate_bytes_h = recent_delta / recent_hours

    hourly: dict[str, dict[str, float | str]] = {}
    for iv in intervals:
        hour = str(iv["hour"])
        slot = hourly.setdefault(hour, {
            "hour": hour, "delta_bytes": 0.0, "delta_count": 0.0, "dt_hours": 0.0,
        })
        slot["delta_bytes"] += iv["delta_bytes"]
        slot["delta_count"] += iv["delta_count"]
        slot["dt_hours"] += iv["dt_hours"]
    hourly_rows = []
    for hour in sorted(hourly):
        slot = hourly[hour]
        dt_hours = float(slot["dt_hours"])
        slot["rate_gib_h"] = (float(slot["delta_bytes"]) / GIB / dt_hours) if dt_hours > 0 else None
        slot["rate_files_h"] = (float(slot["delta_count"]) / dt_hours) if dt_hours > 0 else None
        hourly_rows.append(slot)

    def eta_for(target_bytes: float, rate_bytes_h: float | None) -> dict[str, Any]:
        remaining = target_bytes - kv_bytes_last
        if remaining <= 0:
            return {"remaining_gib": remaining / GIB, "hours": 0.0, "eta_epoch": last_epoch, "reached": True}
        if rate_bytes_h is None or rate_bytes_h <= 0:
            return {"remaining_gib": remaining / GIB, "hours": None, "eta_epoch": None, "reached": False}
        hours = remaining / rate_bytes_h
        return {
            "remaining_gib": remaining / GIB,
            "hours": hours,
            "eta_epoch": last_epoch + hours * 3600.0,
            "reached": False,
        }

    eta = {
        "avg_rate_gib_h": (avg_rate_bytes_h / GIB) if avg_rate_bytes_h is not None else None,
        "recent_rate_gib_h": (recent_rate_bytes_h / GIB) if recent_rate_bytes_h is not None else None,
        "peak_rate_gib_h": (peak_rate_bytes_h / GIB) if peak_rate_bytes_h is not None else None,
        "file_rate_gib_h": (file_rate_bytes_h / GIB) if file_rate_bytes_h is not None else None,
        "file_time_span_hours": file_span_hours,
        "newest_mtime_first": kv_newest_first,
        "newest_mtime_last": kv_newest_last,
        "to_warn_file": eta_for(warn_target_bytes, file_rate_bytes_h),
        "to_quota_file": eta_for(quota_bytes, file_rate_bytes_h),
        "warn_target_gib": target_warn_gib,
        "quota_gib": prompt_disk_gib,
        "to_warn": {
            "avg": eta_for(warn_target_bytes, avg_rate_bytes_h),
            "recent": eta_for(warn_target_bytes, recent_rate_bytes_h),
            "peak": eta_for(warn_target_bytes, peak_rate_bytes_h),
        },
        "to_quota": {
            "avg": eta_for(quota_bytes, avg_rate_bytes_h),
            "recent": eta_for(quota_bytes, recent_rate_bytes_h),
            "peak": eta_for(quota_bytes, peak_rate_bytes_h),
        },
    }

    # disk restoring 与每 GiB 换回 prefill 秒
    restoring_n = sum(as_float(dig(s, "disk", "restoring_n"), 0.0) or 0.0 for s in samples)
    restoring_tok = sum(as_float(dig(s, "disk", "restoring_tok"), 0.0) or 0.0 for s in samples)
    disk_failed_n = sum(as_float(dig(s, "disk", "failed_n"), 0.0) or 0.0 for s in samples)
    kv_gib_last = kv_bytes_last / GIB
    tokens_per_gib = (GIB / bytes_per_token) if bytes_per_token > 0 else None
    theoretical_prefill_s_per_gib = {
        "fast": (tokens_per_gib / bench_fast_tps) if tokens_per_gib and bench_fast_tps > 0 else None,
        "slow": (tokens_per_gib / bench_slow_tps) if tokens_per_gib and bench_slow_tps > 0 else None,
        "runtime": (tokens_per_gib / runtime_uncached_tps) if tokens_per_gib and runtime_uncached_tps else None,
    }
    observed_tokens_per_gib = (restoring_tok / kv_gib_last) if kv_gib_last > 0 else None
    observed_prefill_s_per_gib = {
        "fast": (observed_tokens_per_gib / bench_fast_tps) if observed_tokens_per_gib and bench_fast_tps > 0 else None,
        "slow": (observed_tokens_per_gib / bench_slow_tps) if observed_tokens_per_gib and bench_slow_tps > 0 else None,
        "runtime": (observed_tokens_per_gib / runtime_uncached_tps) if observed_tokens_per_gib and runtime_uncached_tps else None,
    }
    saved_prefill_seconds = {
        "fast": (cached_delta / bench_fast_tps) if bench_fast_tps > 0 else None,
        "slow": (cached_delta / bench_slow_tps) if bench_slow_tps > 0 else None,
        "runtime": (cached_delta / runtime_uncached_tps) if runtime_uncached_tps else None,
    }

    # 阈值告警
    if hit_ratio is not None and hit_ratio < hit_warn_pct:
        warn("hit_ratio_low", f"缓存命中率 {hit_ratio:.2f}% < {hit_warn_pct:.1f}% ({hit_ratio_basis})")
    if kv_usage_pct >= kvcache_fail_pct:
        warn("kvcache_usage_fail", f"kvcache 用量 {kv_usage_pct:.2f}% ≥ {kvcache_fail_pct:.1f}%", "FAIL")
    elif kv_usage_pct >= kvcache_warn_pct:
        warn("kvcache_usage_warn", f"kvcache 用量 {kv_usage_pct:.2f}% ≥ {kvcache_warn_pct:.1f}%")
    warn_eta = eta["to_warn"]["avg"]
    if warn_eta["hours"] is not None and 0 < warn_eta["hours"] < eta_warn_hours:
        warn("eta_under_24h", f"到 {target_warn_gib:.0f} GiB 的 ETA 约 {warn_eta['hours']:.1f}h < {eta_warn_hours:.0f}h")
    if disk_failed_n > 0:
        warn("disk_failed_events", f"窗口内 prompt disk 失败事件 {disk_failed_n:.0f} 次")
    if ram_evicted_delta > 0:
        warn("ram_evicted_growing", f"窗口内 RAM 缓存 evicted +{ram_evicted_delta:.0f}")
    if budget_mismatch:
        warn(
            "ram_budget_mismatch",
            f"配置 PROMPT_CACHE_GIB={prompt_cache_gib:g} GiB 与运行日志 budget="
            f"{ram_budget_mib:.0f} MiB ({ram_budget_mib / 1024.0:g} GiB) 不一致"
            "（item4 配置可能尚未重启生效）",
        )
    if not cache_known:
        warn("no_cache_summary", "样本中尚无 prompt cache 汇总字段")
    latest_mem = last_value(samples, lambda s: as_float(dig(s, "host", "mem_avail_mib")))
    latest_swap = last_value(samples, lambda s: as_float(dig(s, "host", "swap_used_mib")))
    latest_psi = last_value(samples, lambda s: as_float(dig(s, "host", "psi_some10")))

    # 三选项收益-风险表
    eta_warn_h = eta["to_warn"]["avg"]["hours"]
    eta_quota_h = eta["to_quota"]["avg"]["hours"]
    eta_text = f"到 {target_warn_gib:.0f} GiB 约 {eta_warn_h:.1f}h" if eta_warn_h is not None else "增速不足/无 ETA"
    eta_quota_text = f"到 {prompt_disk_gib:.0f} GiB 约 {eta_quota_h:.1f}h" if eta_quota_h is not None else "无 ETA"
    restore_roi_text = (
        f"窗口 restoring {restoring_n:.0f} 次/{restoring_tok:.0f} tokens，"
        f"观测 {as_num_text(observed_tokens_per_gib, 0)} tokens/GiB"
        if restoring_n > 0 else "窗口内无 disk restoring"
    )
    options = [
        {
            "option": f"保留现状（disk {prompt_disk_gib:g} GiB + RAM {prompt_cache_gib:g} GiB，当前配置）",
            "benefit": (
                f"维持长 prompt 磁盘召回；无 4-rank quota 变更/重启风险；当前命中率 {as_num_text(hit_ratio)}%，"
                f"每请求 prompt {as_num_text(per_request_prompt, 0)} tokens"
            ),
            "risk": (
                f"按均速 {as_num_text(eta['avg_rate_gib_h'])} GiB/h {eta_text}、{eta_quota_text}；"
                f"当前占用 {kv_usage_pct:.2f}%，NVMe 写入与满配额 LRU 抖动"
            ),
            "recommendation": (
                "若命中率≥85%、restoring 失败=0 且 ETA 不迫近：保持并周报观察"
            ),
        },
        {
            "option": "降配（disk quota 200→100/150 GiB，或引擎侧 TTL/准入：仅持久化 ≥64K tokens/重复 prompt）",
            "benefit": (
                "延长满配额覆盖窗口、降低写放大与 LRU 驱逐；目标削减无效写入 30–50%（需 7 天数据确认）；"
                f"当前 {restore_roi_text}"
            ),
            "risk": (
                "可能减少旧快照命中；TF_DS_PROMPT_DISK_GIB 需 4 rank 同步并重启（v4 hello 校验 quota）；"
                "禁止运行时外部 rm .tfsnap（索引可能失配）"
            ),
            "recommendation": (
                f"若 7 天后 restoring tokens/GiB 仍低且 {eta_text}：先 dry-run 评估，再 4 rank 同步降配"
            ),
        },
        {
            "option": f"调大 RAM 缓存（当前 {prompt_cache_gib:g} GiB；可小步试验更大预算或回退 0.5 GiB）",
            "benefit": (
                f"提高 RAM hits、减少 evicted（窗口 evicted +{ram_evicted_delta:.0f}，最新 spare {ram_spare_mib:.0f} MiB，"
                f"{prompt_cache_gib:g} GiB 预算预计可容纳约 {as_num_text(states_at_configured, 0)} states）"
            ),
            "risk": (
                f"统一内存余量紧张：MemAvailable {as_num_text(latest_mem, 1)} MiB、Swap used {as_num_text(latest_swap, 1)} MiB、"
                f"PSI some10 {as_num_text(latest_psi)}；可能触发 NVRM NO_MEMORY"
            ),
            "recommendation": (
                "仅当 MemAvailable≥15 GiB、swap 增长<1 GiB、PSI 稳定时维护窗口小步试验；未达阈值立即回退 0.5 GiB"
            ),
        },
    ]

    if any(item["severity"] == "FAIL" for item in warnings):
        status, exit_code = "FAIL", 2
    elif any(item["severity"] == "WARN" for item in warnings):
        status, exit_code = "WARN", 1
    else:
        status, exit_code = "PASS", 0

    return {
        "status": status,
        "exit_code": exit_code,
        "warnings": warnings,
        "errors": errors,
        "samples": len(samples),
        "first_epoch": first_epoch,
        "last_epoch": last_epoch,
        "span_hours": span_hours,
        "resets": resets,
        "gap_count": len(gaps),
        "gap_seconds": gap_seconds,
        "max_gap_seconds_observed": max((gap["seconds"] for gap in gaps), default=0.0),
        "gaps": gaps,
        "request_delta": request_delta,
        "prompt_delta": prompt_delta,
        "cached_delta": cached_delta,
        "uncached_delta": uncached_delta,
        "gen_delta": gen_delta,
        "pre_s_delta": pre_s_delta,
        "dec_s_delta": dec_s_delta,
        "lat_s_delta": lat_s_delta,
        "latest_prompt_total": latest_prompt,
        "latest_cached_total": latest_cached,
        "hit_ratio_pct": hit_ratio,
        "hit_ratio_basis": hit_ratio_basis,
        "per_request_prompt": per_request_prompt,
        "per_request_cached": per_request_cached,
        "per_request_output": per_request_output,
        "runtime_uncached_prefill_tps": runtime_uncached_tps,
        "runtime_prompt_prefill_tps": runtime_prompt_tps,
        "ram": {
            "known": cache_known,
            "states": ram_states,
            "held_mib": ram_held_mib,
            "spare_mib": ram_spare_mib,
            "budget_mib": ram_budget_mib,
            "configured_gib": prompt_cache_gib,
            "mib_per_state": mib_per_state,
            "states_at_configured": states_at_configured,
            "budget_mismatch": budget_mismatch,
            "hits_delta": ram_hits_delta,
            "misses_delta": ram_misses_delta,
            "evicted_delta": ram_evicted_delta,
            "failed_delta": ram_failed_delta,
            "recalled_delta": ram_recalled_delta,
            "evicted_last": ram_evicted_last,
            "failed_last": ram_failed_last,
            "recalled_last": ram_recalled_last,
            "recall_failed_last": ram_recall_failed_last,
        },
        "kv": {
            "count_first": kv_count_first,
            "count_last": kv_count_last,
            "count_net": kv_count_net,
            "bytes_first": kv_bytes_first,
            "bytes_last": kv_bytes_last,
            "bytes_net": kv_bytes_net,
            "gib_last": kv_gib_last,
            "usage_pct": kv_usage_pct,
            "quota_gib": prompt_disk_gib,
            "warn_target_gib": target_warn_gib,
            "avg_files_h": (kv_count_net / span_hours) if span_hours > 0 else None,
        },
        "hourly": hourly_rows,
        "eta": eta,
        "restoring": {
            "count": restoring_n,
            "tokens": restoring_tok,
            "failed": disk_failed_n,
            "tokens_per_gib_density": tokens_per_gib,
            "theoretical_prefill_s_per_gib": theoretical_prefill_s_per_gib,
            "observed_tokens_per_gib": observed_tokens_per_gib,
            "observed_prefill_s_per_gib": observed_prefill_s_per_gib,
            "cached_saved_prefill_seconds": saved_prefill_seconds,
        },
        "options": options,
        "bench": {"fast_tps": bench_fast_tps, "slow_tps": bench_slow_tps, "bytes_per_token": bytes_per_token},
        "host": {"mem_avail_mib": latest_mem, "swap_used_mib": latest_swap, "psi_some10": latest_psi},
        "thresholds": {
            "hit_warn_pct": hit_warn_pct,
            "kvcache_warn_pct": kvcache_warn_pct,
            "kvcache_fail_pct": kvcache_fail_pct,
            "eta_warn_hours": eta_warn_hours,
            "max_gap_seconds": max_gap_seconds,
        },
    }


def fmt_eta(value: dict[str, Any]) -> str:
    if value.get("reached"):
        return "已到达"
    hours = value.get("hours")
    if hours is None:
        return "N/A"
    return f"{hours:.1f} h ({epoch_to_utc(value.get('eta_epoch'))})"


def render_markdown(report: dict[str, Any]) -> str:
    lines: list[str] = []
    add = lines.append
    add("# route-a Prompt 缓存 ROI 账本")
    add("")
    add(f"- 状态：**{report['status']}**")
    add(f"- 样本：{report['samples']} 条，窗口 {epoch_to_utc(report['first_epoch'])} → {epoch_to_utc(report['last_epoch'])}（{report['span_hours']:.2f} h）")
    add(f"- 口径：/metrics histogram count 为完成请求；命中率按窗口增量计算（无增量时用累计值；本次 basis={report['hit_ratio_basis']}）")
    if report.get("gap_count"):
        add(f"- 遥测缺口：{report['gap_count']} 个（合计 {report['gap_seconds']:.0f}s，最大 {report['max_gap_seconds_observed']:.0f}s）")
    add("")
    if report["warnings"]:
        add("## 阈值告警")
        for item in report["warnings"]:
            add(f"- [{item['severity']}] {item['code']}: {item['message']}")
        add("")
    else:
        add("## 阈值告警")
        add("- 无")
        add("")

    hit = report["hit_ratio_pct"]
    add("## 1. 缓存命中与效率")
    add("")
    add("| 指标 | 值 | 说明 |")
    add("|---|---:|---|")
    add(f"| 完成请求数（增量） | {report['request_delta']:.0f} | latency histogram count delta |")
    add(f"| prompt tokens（增量） | {report['prompt_delta']:.0f} | /metrics prompt_tokens_total |")
    add(f"| cached tokens（增量） | {report['cached_delta']:.0f} | /metrics prompt_tokens_cached_total |")
    add(f"| uncached tokens（增量） | {report['uncached_delta']:.0f} | prompt - cached |")
    add(f"| 缓存命中率 | {as_num_text(hit)}% | 阈值 <{report['thresholds']['hit_warn_pct']:g}% WARN |")
    add(f"| 累计命中率（最新） | {as_num_text((report['latest_cached_total'] / report['latest_prompt_total'] * 100.0) if report['latest_prompt_total'] > 0 else None)}% | 累计 cached/prompt |")
    add(f"| 每请求 prompt tokens | {as_num_text(report['per_request_prompt'], 1)} | 窗口增量（无增量回退累计/完成） |")
    add(f"| 每请求 cached tokens | {as_num_text(report['per_request_cached'], 1)} | 窗口增量 |")
    add(f"| 每请求输出 tokens | {as_num_text(report['per_request_output'], 1)} | 窗口增量 |")
    add(f"| 运行期未缓存 prefill 速率 | {as_num_text(report['runtime_uncached_prefill_tps'], 1)} tok/s | uncached / prefill_seconds |")
    add(f"| 运行期 prompt 聚合 prefill 速率 | {as_num_text(report['runtime_prompt_prefill_tps'], 1)} tok/s | prompt / prefill_seconds |")
    add("")

    ram = report["ram"]
    restoring = report["restoring"]
    add("## 2. RAM prompt cache（配置由 item4 设置）")
    add("")
    add("| 指标 | 值 | 说明 |")
    add("|---|---:|---|")
    add(f"| 配置 PROMPT_CACHE_GIB | {ram['configured_gib']:g} GiB | 报告参数/环境配置 |")
    add(f"| 运行日志 budget | {ram['budget_mib'] / 1024.0:g} GiB ({ram['budget_mib']:.0f} MiB) | prompt cache 汇总最后一行 |")
    add(f"| states / held / spare | {ram['states']:.0f} / {ram['held_mib']:.0f} / {ram['spare_mib']:.0f} MiB | 最新样本 |")
    add(f"| 每 state 占用 | {as_num_text(ram['mib_per_state'], 2)} MiB | held / states |")
    add(f"| 配置预算预计 states | {as_num_text(ram['states_at_configured'], 0)} | 按当前每 state 估算 |")
    add(f"| 窗口 hits / misses | {ram['hits_delta']:.0f} / {ram['misses_delta']:.0f} | 日志汇总计数增量 |")
    add(f"| 窗口 evicted / failed | {ram['evicted_delta']:.0f} / {ram['failed_delta']:.0f} | 最新累计 evicted={as_num_text(ram['evicted_last'], 0)} failed={as_num_text(ram['failed_last'], 0)} |")
    add(f"| 窗口 recalled / recall_failed | {ram['recalled_delta']:.0f} / {as_num_text(ram['recall_failed_last'], 0)} | 磁盘召回 |")
    if ram["budget_mismatch"]:
        add(f"| 配置一致性 | **不一致** | 配置 {ram['configured_gib']:g} GiB vs 运行日志 {ram['budget_mib'] / 1024.0:g} GiB（可能未重启生效） |")
    add("")

    kv = report["kv"]
    eta = report["eta"]
    add("## 3. 磁盘快照与容量 ETA")
    add("")
    add("> kvcache 口径：rank0 本地 `find .tfsnap -printf '%s %T@'` 汇总（单节点 200 GiB 配额；采集器不通过 SSH 汇总 4 rank）。")
    add("")
    add("| 指标 | 值 | 说明 |")
    add("|---|---:|---|")
    add(f"| 快照数 / 字节 | {kv['count_last']:.0f} / {kv['gib_last']:.2f} GiB | 最新 find .tfsnap 汇总 |")
    add(f"| 窗口净增 | {kv['count_net']:+.0f} 文件 / {kv['bytes_net'] / GIB:+.2f} GiB | 首末样本差 |")
    add(f"| 平均增量 | {as_num_text(eta['avg_rate_gib_h'])} GiB/h / {as_num_text(kv['avg_files_h'])} 文件/h | 净增 / 采样窗口时长 |")
    add(f"| 文件时间口径增量 | {as_num_text(eta['file_rate_gib_h'])} GiB/h | kv.newest mtime 推进 {as_num_text(eta['file_time_span_hours'], 2)} h；与采样窗口口径并列，差异来自文件实际落盘时段 |")
    add(f"| 近 1h 增量 | {as_num_text(eta['recent_rate_gib_h'])} GiB/h | 最近 1h 区间 |")
    add(f"| 峰值区间增量 | {as_num_text(eta['peak_rate_gib_h'])} GiB/h | 相邻样本最大正向速率 |")
    add(f"| 配额占用 | {kv['usage_pct']:.2f}% of {kv['quota_gib']:g} GiB | ≥{report['thresholds']['kvcache_warn_pct']:g}% WARN，≥{report['thresholds']['kvcache_fail_pct']:g}% FAIL |")
    add(f"| 到 {eta['warn_target_gib']:.0f} GiB ETA（平均/近1h/峰值） | {fmt_eta(eta['to_warn']['avg'])} / {fmt_eta(eta['to_warn']['recent'])} / {fmt_eta(eta['to_warn']['peak'])} | 剩余 {eta['to_warn']['avg']['remaining_gib']:.2f} GiB |")
    add(f"| 到 {eta['quota_gib']:.0f} GiB ETA（平均/近1h/峰值） | {fmt_eta(eta['to_quota']['avg'])} / {fmt_eta(eta['to_quota']['recent'])} / {fmt_eta(eta['to_quota']['peak'])} | 剩余 {eta['to_quota']['avg']['remaining_gib']:.2f} GiB |")
    add(f"| 文件时间口径 ETA（到 {eta['warn_target_gib']:.0f} / {eta['quota_gib']:.0f} GiB） | {fmt_eta(eta['to_warn_file'])} / {fmt_eta(eta['to_quota_file'])} | newest mtime 速率 {as_num_text(eta['file_rate_gib_h'])} GiB/h，跨度 {as_num_text(eta['file_time_span_hours'], 2)} h |")
    add("")
    if report["hourly"]:
        add("### 每小时快照增量")
        add("")
        add("| 小时 | +文件数 | +GiB | 观测时长 h | GiB/h |")
        add("|---|---:|---:|---:|---:|")
        for row in report["hourly"]:
            add(
                f"| {row['hour']} | {row['delta_count']:+.0f} | {row['delta_bytes'] / GIB:+.3f} | "
                f"{row['dt_hours']:.2f} | {as_num_text(row['rate_gib_h'], 2)} |"
            )
        add("")

    add("## 4. 磁盘召回与每 GiB 换回 prefill 秒数")
    add("")
    add(f"- 窗口 restoring：{restoring['count']:.0f} 次 / {restoring['tokens']:.0f} tokens；失败 {restoring['failed']:.0f} 次")
    add(f"- 快照密度口径：{report['bench']['bytes_per_token']:g} B/token（1M 快照 938,095,056 B / 1,046,991 tokens），1 GiB ≈ {as_num_text(restoring['tokens_per_gib_density'], 0)} tokens")
    add("")
    add("| 口径 | 每 GiB 换回 prefill 秒 | 说明 |")
    add("|---|---:|---|")
    add(f"| 理论满额召回 @ bench {report['bench']['fast_tps']:.0f} tok/s | {as_num_text(restoring['theoretical_prefill_s_per_gib']['fast'], 1)} s/GiB | 262K prefill bench |")
    add(f"| 理论满额召回 @ bench {report['bench']['slow_tps']:.0f} tok/s | {as_num_text(restoring['theoretical_prefill_s_per_gib']['slow'], 1)} s/GiB | 1M 冷 prefill bench（含并发干扰） |")
    add(f"| 理论满额召回 @ 运行期 {as_num_text(report['runtime_uncached_prefill_tps'], 1)} tok/s | {as_num_text(restoring['theoretical_prefill_s_per_gib']['runtime'], 1)} s/GiB | 运行期 uncached/prefill_time |")
    add(f"| 窗口观测召回 | {as_num_text(restoring['observed_prefill_s_per_gib']['fast'], 2)} s/GiB @ bench fast | 观测 {as_num_text(restoring['observed_tokens_per_gib'], 0)} tokens/GiB（restoring_tokens / 当前快照 GiB，仅参考） |")
    add("")
    add("缓存节省等效 prefill：")
    add("")
    add("| 口径 | 窗口缓存节省 | 等价小时 |")
    add("|---|---:|---:|")
    for key, label in (
        ("fast", f"bench {report['bench']['fast_tps']:.0f} tok/s"),
        ("slow", f"bench {report['bench']['slow_tps']:.0f} tok/s"),
        ("runtime", "运行期未缓存 prefill 速率"),
    ):
        sec = restoring["cached_saved_prefill_seconds"].get(key)
        add(f"| {label} | {as_num_text(sec, 1)} s | {as_num_text((sec / 3600.0) if sec is not None else None, 2)} h |")
    add("")

    add("## 5. 三选项收益-风险表")
    add("")
    add("| 选项 | 收益 | 风险 | 建议/触发条件 |")
    add("|---|---|---|---|")
    for opt in report["options"]:
        add(f"| {opt['option']} | {opt['benefit']} | {opt['risk']} | {opt['recommendation']} |")
    add("")
    add("> 说明：命中率受长对话影响，不能线性外推到短请求；quota 变更需 4 rank 一致并重启；")
    add("> 禁止运行时外部 rm .tfsnap（索引可能失配）；RAM 扩容必须配合内存水位守护与即时回退。")
    add("")
    return "\n".join(lines)


def report_csv_rows(report: dict[str, Any]) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []

    def add(section: str, metric: str, value: Any, unit: str = "", note: str = "") -> None:
        if value is None:
            text = "N/A"
        elif isinstance(value, float):
            text = f"{value:.4f}".rstrip("0").rstrip(".")
        else:
            text = str(value)
        rows.append({"section": section, "metric": metric, "value": text, "unit": unit, "note": note})

    add("meta", "status", report["status"], "", "")
    add("meta", "samples", report["samples"], "rows", "")
    add("meta", "span_hours", report["span_hours"], "h", "")
    add("meta", "first_epoch", report["first_epoch"], "epoch", epoch_to_utc(report["first_epoch"]))
    add("meta", "last_epoch", report["last_epoch"], "epoch", epoch_to_utc(report["last_epoch"]))
    add("meta", "resets", report["resets"], "", "")
    add("meta", "gap_count", report["gap_count"], "intervals", "")
    add("meta", "gap_seconds", report["gap_seconds"], "s", "")
    add("metrics", "requests_delta", report["request_delta"], "requests", "latency histogram count")
    add("metrics", "prompt_tokens_delta", report["prompt_delta"], "tokens", "")
    add("metrics", "cached_tokens_delta", report["cached_delta"], "tokens", "")
    add("metrics", "uncached_tokens_delta", report["uncached_delta"], "tokens", "")
    add("metrics", "generation_tokens_delta", report["gen_delta"], "tokens", "")
    add("metrics", "hit_ratio_pct", report["hit_ratio_pct"], "%", report["hit_ratio_basis"])
    add("metrics", "per_request_prompt_tokens", report["per_request_prompt"], "tokens/req", "")
    add("metrics", "per_request_cached_tokens", report["per_request_cached"], "tokens/req", "")
    add("metrics", "per_request_output_tokens", report["per_request_output"], "tokens/req", "")
    add("metrics", "prefill_seconds_delta", report["pre_s_delta"], "s", "")
    add("metrics", "decode_seconds_delta", report["dec_s_delta"], "s", "")
    add("metrics", "runtime_uncached_prefill_tps", report["runtime_uncached_prefill_tps"], "tok/s", "")
    add("metrics", "runtime_prompt_prefill_tps", report["runtime_prompt_prefill_tps"], "tok/s", "")
    ram = report["ram"]
    for key in (
        "configured_gib", "budget_mib", "states", "held_mib", "spare_mib", "mib_per_state",
        "states_at_configured", "hits_delta", "misses_delta", "evicted_delta", "failed_delta",
        "recalled_delta", "evicted_last", "failed_last", "recalled_last", "recall_failed_last",
    ):
        add("ram_cache", key, ram[key], "", "")
    add("ram_cache", "budget_mismatch", ram["budget_mismatch"], "bool", "")
    kv = report["kv"]
    for key in (
        "count_first", "count_last", "count_net", "bytes_first", "bytes_last", "bytes_net",
        "gib_last", "usage_pct", "quota_gib", "warn_target_gib", "avg_files_h",
    ):
        add("kvcache", key, kv[key], "", "")
    eta = report["eta"]
    add("eta", "avg_rate_gib_h", eta["avg_rate_gib_h"], "GiB/h", "")
    add("eta", "recent_rate_gib_h", eta["recent_rate_gib_h"], "GiB/h", "")
    add("eta", "peak_rate_gib_h", eta["peak_rate_gib_h"], "GiB/h", "")
    add("eta", "file_rate_gib_h", eta["file_rate_gib_h"], "GiB/h", "kv.newest mtime rate")
    add("eta", "file_time_span_hours", eta["file_time_span_hours"], "h", "newest mtime span")
    for target_name in ("to_warn", "to_quota"):
        for rate_name in ("avg", "recent", "peak"):
            cell = eta[target_name][rate_name]
            add("eta", f"{target_name}_{rate_name}_hours", cell["hours"], "h", epoch_to_utc(cell.get("eta_epoch")))
            add("eta", f"{target_name}_{rate_name}_remaining_gib", cell["remaining_gib"], "GiB", "")
        file_cell = eta[f"{target_name}_file"]
        add("eta", f"{target_name}_file_hours", file_cell["hours"], "h", epoch_to_utc(file_cell.get("eta_epoch")))
        add("eta", f"{target_name}_file_remaining_gib", file_cell["remaining_gib"], "GiB", "")
    restoring = report["restoring"]
    add("restoring", "count", restoring["count"], "events", "")
    add("restoring", "tokens", restoring["tokens"], "tokens", "")
    add("restoring", "failed", restoring["failed"], "events", "")
    add("restoring", "tokens_per_gib_density", restoring["tokens_per_gib_density"], "tokens/GiB", "")
    add("restoring", "observed_tokens_per_gib", restoring["observed_tokens_per_gib"], "tokens/GiB", "")
    for key in ("fast", "slow", "runtime"):
        add("restoring", f"theoretical_prefill_s_per_gib_{key}", restoring["theoretical_prefill_s_per_gib"][key], "s/GiB", "")
        add("restoring", f"observed_prefill_s_per_gib_{key}", restoring["observed_prefill_s_per_gib"][key], "s/GiB", "")
        add("restoring", f"cached_saved_prefill_s_{key}", restoring["cached_saved_prefill_seconds"][key], "s", "")
    for row in report["hourly"]:
        add(
            "hourly", f"{row['hour']}_delta", row["delta_bytes"], "bytes",
            f"files={row['delta_count']:+.0f}; dt_h={row['dt_hours']:.2f}; gib_h={as_num_text(row['rate_gib_h'], 2)}",
        )
    for index, opt in enumerate(report["options"], 1):
        add("option", f"option_{index}", opt["option"], "", opt["recommendation"])
    for item in report["warnings"]:
        add("warning", item["code"], item["message"], item["severity"], "")
    return rows


def render_csv(report: dict[str, Any]) -> str:
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=["section", "metric", "value", "unit", "note"])
    writer.writeheader()
    for row in report_csv_rows(report):
        writer.writerow(row)
    return buffer.getvalue()


def write_text_safely(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def check_latest(
    paths: list[Path],
    stale_minutes: float,
    now_epoch: float | None,
    *,
    max_gap_seconds: float = DEFAULT_MAX_GAP_SECONDS,
    gap_check_hours: float = DEFAULT_GAP_CHECK_HOURS,
    report_kwargs: dict[str, Any] | None = None,
) -> tuple[str, int, str]:
    if not paths:
        return "FAIL", 2, "FAIL check: no cache-history JSONL found"
    samples, errors = load_samples(paths)
    if not samples:
        return "FAIL", 2, f"FAIL check: no valid samples (errors={len(errors)})"
    last = samples[-1]
    epoch = as_float(last.get("epoch"), 0.0) or 0.0
    now = now_epoch if now_epoch is not None else datetime.now(tz=timezone.utc).timestamp()
    age_min = (now - epoch) / 60.0
    window_since = (now - gap_check_hours * 3600.0) if gap_check_hours > 0 else None
    gaps = find_gaps(samples, max_gap_seconds, since=window_since, until=now)
    recent = filter_samples(samples, window_since, now, None)

    threshold_codes: list[str] = []
    threshold_status = "PASS"
    if len(recent) >= 2:
        kwargs = dict(report_kwargs or {})
        kwargs["max_gap_seconds"] = max_gap_seconds
        report = compute_report(recent, **kwargs)
        threshold_codes = [f"{item['code']}:{item['severity']}" for item in report["warnings"]]
        threshold_status = report["status"]

    detail_parts = [
        f"samples={len(samples)}",
        f"last={epoch_to_utc(epoch)}",
        f"age={age_min:.1f}min",
        f"status={last.get('status', '?')}",
        f"errors={len(errors)}",
    ]
    if gaps:
        gap_total = sum(gap["seconds"] for gap in gaps)
        gap_max = max(gap["seconds"] for gap in gaps)
        detail_parts.append(f"gaps={len(gaps)} gap_total_s={gap_total:.0f} gap_max_s={gap_max:.0f}")
    if threshold_codes:
        detail_parts.append("thresholds=[" + ",".join(threshold_codes) + "]")
    detail = " ".join(detail_parts)

    if threshold_status == "FAIL":
        return "FAIL", 2, f"FAIL check: threshold FAIL {detail}"
    if age_min > stale_minutes:
        return "WARN", 1, f"WARN check: stale sample (age {age_min:.1f}min > {stale_minutes:g}min) {detail}"
    if age_min < -5.0:
        return "WARN", 1, f"WARN check: sample timestamp in the future {detail}"
    if gaps:
        return "WARN", 1, f"WARN check: telemetry gap detected {detail}"
    if errors:
        return "WARN", 1, f"WARN check: {detail}"
    if threshold_status == "WARN":
        return "WARN", 1, f"WARN check: threshold WARN {detail}"
    return "PASS", 0, f"PASS check: {detail}"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="route-a prompt cache ROI report (read-only)")
    parser.add_argument("--dir", default=os.environ.get("CACHE_HISTORY_DIR", DEFAULT_CACHE_HISTORY_DIR))
    parser.add_argument("--file", action="append", default=[])
    parser.add_argument("--since", default=None, help="ISO timestamp or epoch")
    parser.add_argument("--until", default=None, help="ISO timestamp or epoch")
    parser.add_argument("--days", type=float, default=0.0, help="仅保留最近 N 天（0=全部）")
    parser.add_argument("--format", choices=["md", "csv", "json"], default="md")
    parser.add_argument("--output", default=None)
    parser.add_argument("--csv-output", default=None)
    parser.add_argument("--prompt-disk-gib", type=float, default=float(os.environ.get("PROMPT_DISK_GIB", DEFAULT_PROMPT_DISK_GIB)))
    parser.add_argument("--prompt-cache-gib", type=float, default=float(os.environ.get("PROMPT_CACHE_GIB", DEFAULT_PROMPT_CACHE_GIB)))
    parser.add_argument("--warn-gib", type=float, default=None)
    parser.add_argument("--bench-fast-tps", type=float, default=DEFAULT_BENCH_FAST_TPS)
    parser.add_argument("--bench-slow-tps", type=float, default=DEFAULT_BENCH_SLOW_TPS)
    parser.add_argument("--bytes-per-token", type=float, default=DEFAULT_BYTES_PER_TOKEN)
    parser.add_argument("--hit-warn-pct", type=float, default=DEFAULT_HIT_WARN_PCT)
    parser.add_argument("--kvcache-warn-pct", type=float,
                        default=float(os.environ.get("KVCACHE_WARN_PCT", DEFAULT_KVCACHE_WARN_PCT)))
    parser.add_argument("--kvcache-fail-pct", type=float,
                        default=float(os.environ.get("KVCACHE_FAIL_PCT", DEFAULT_KVCACHE_FAIL_PCT)))
    parser.add_argument("--eta-warn-hours", type=float, default=DEFAULT_ETA_WARN_HOURS)
    parser.add_argument("--max-gap-seconds", type=float, default=DEFAULT_MAX_GAP_SECONDS,
                        help="相邻样本间隔超过该值视为遥测缺口（<=0 禁用）")
    parser.add_argument("--gap-check-hours", type=float, default=DEFAULT_GAP_CHECK_HOURS,
                        help="--check 模式的缺口/阈值扫描窗口（小时）")
    parser.add_argument("--stale-minutes", type=float, default=DEFAULT_STALE_MINUTES,
                        help="--check 模式最新样本允许的最大年龄（分钟）")
    parser.add_argument("--now", type=float, default=None, help="check 模式下的当前 epoch（测试用）")
    parser.add_argument("--check", action="store_true", help="检查缓存历史新鲜度/缺口/阈值")
    parser.add_argument("--self-test", action="store_true")
    return parser


def parse_since_until(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return float(value)
    except ValueError:
        pass
    epoch = parse_iso_epoch(value)
    if epoch is None:
        raise ValueError(f"invalid time value: {value}")
    return epoch


def synthetic_samples() -> list[dict[str, Any]]:
    start = 1798100000.0
    end = start + 6 * 3600.0
    base = {
        "req": {"done": 20, "ok": 100, "c4": 1, "c5": 0, "unauth": 300, "running": 0, "waiting": 0},
        "tok": {"prompt": 1000000, "cached": 900000, "gen": 3000},
        "hist": {"lat_n": 20, "lat_s": 100.0, "pre_n": 20, "pre_s": 40.0, "dec_n": 20, "dec_s": 50.0, "ttft_n": 20, "ttft_s": 60.0},
        "cache": {
            "known": 1, "states": 310, "held_mib": 2000, "spare_mib": 48, "budget_mib": 2048,
            "hits": 1, "misses": 0, "evicted": 0, "refused": 0, "failed": 0, "recalled": 0, "recall_failed": 0,
        },
        "disk": {"restoring_n": 0, "restoring_tok": 0, "failed_n": 0},
        "kv": {"count": 10, "bytes": 2 * GIB, "newest": start, "oldest": start - 100},
        "host": {"mem_avail_mib": 28000.0, "swap_used_mib": 5000.0, "psi_some10": 0.10, "psi_full10": 0.02, "load1": 1.2},
    }
    base["epoch"] = start
    base["ts"] = datetime.fromtimestamp(start, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00")
    end_row = {
        "ts": datetime.fromtimestamp(end, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00"),
        "epoch": end,
        "req": {"done": 20 + 445, "ok": 100, "c4": 1, "c5": 0, "unauth": 300, "running": 0, "waiting": 0},
        "tok": {"prompt": 1000000 + 71866559, "cached": 900000 + 65294336, "gen": 3000 + 272260},
        "hist": {
            "lat_n": 20 + 450, "lat_s": 100.0 + 17465.996,
            "pre_n": 20 + 445, "pre_s": 40.0 + 6647.922,
            "dec_n": 20 + 445, "dec_s": 50.0 + 6608.891,
            "ttft_n": 20 + 445, "ttft_s": 60.0 + 9625.009,
        },
        "cache": {
            "known": 1, "states": 310, "held_mib": 2000, "spare_mib": 48, "budget_mib": 2048,
            "hits": 281, "misses": 164, "evicted": 2, "refused": 0, "failed": 4, "recalled": 3, "recall_failed": 0,
        },
        "disk": {"restoring_n": 4, "restoring_tok": 917504, "failed_n": 0},
        "kv": {"count": 10 + 166, "bytes": 2 * GIB + 31393159936, "newest": end, "oldest": start},
        "host": {"mem_avail_mib": 27000.0, "swap_used_mib": 5100.0, "psi_some10": 0.20, "psi_full10": 0.05, "load1": 1.4},
    }
    return [base, end_row]


def synthetic_healthy_samples() -> list[dict[str, Any]]:
    """2 个相隔 300s（正常采集间隔）的健康样本，用于 --check PASS 与阈值边界测试。"""
    start = 1798130000.0
    end = start + 300.0

    def make_row(epoch: float, values: dict[str, float]) -> dict[str, Any]:
        return {
            "ts": datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00"),
            "epoch": epoch,
            "req": {"done": values["done"], "ok": values["done"], "c4": 0, "c5": 0,
                    "unauth": values["done"] // 2, "running": 0, "waiting": 0},
            "tok": {"prompt": values["prompt"], "cached": values["cached"], "gen": values["gen"]},
            "hist": {
                "lat_n": values["done"], "lat_s": values["lat_s"],
                "pre_n": values["done"], "pre_s": values["pre_s"],
                "dec_n": values["done"], "dec_s": values["dec_s"],
                "ttft_n": values["done"], "ttft_s": values["ttft_s"],
            },
            "cache": {
                "known": 1, "states": values["states"], "held_mib": values["held_mib"],
                "spare_mib": values["spare_mib"], "budget_mib": 2048,
                "hits": values["hits"], "misses": values["misses"], "evicted": 0,
                "refused": 0, "failed": 0, "recalled": 0, "recall_failed": 0,
            },
            "disk": {"restoring_n": 0, "restoring_tok": 0, "failed_n": 0},
            "kv": {"count": values["count"], "bytes": values["bytes"],
                   "newest": epoch, "oldest": start - 100},
            "host": {"mem_avail_mib": 28000.0, "swap_used_mib": 5000.0,
                     "psi_some10": 0.05, "psi_full10": 0.01, "load1": 1.0},
        }

    base_values = {
        "done": 100, "prompt": 1_000_000, "cached": 900_000, "gen": 10_000,
        "lat_s": 200.0, "pre_s": 50.0, "dec_s": 100.0, "ttft_s": 20.0,
        "states": 310, "held_mib": 2000, "spare_mib": 48, "hits": 1000, "misses": 100,
        "count": 100, "bytes": 2 * GIB,
    }
    end_values = {
        "done": 105, "prompt": 1_100_000, "cached": 990_000, "gen": 11_000,
        "lat_s": 210.0, "pre_s": 52.5, "dec_s": 105.0, "ttft_s": 21.0,
        "states": 315, "held_mib": 2020, "spare_mib": 28, "hits": 1010, "misses": 101,
        "count": 101, "bytes": 2 * GIB + 100 * MIB,
    }
    return [make_row(start, base_values), make_row(end, end_values)]


def synthetic_reset_samples() -> list[dict[str, Any]]:
    """4 个样本：第 3 个样本计数器整体回退（模拟引擎重启），重启后首个累计值应计入。"""
    base = 1798110000.0
    rows = (
        (10, 1000, 800, 100, 10.0, 20.0, 40.0, 10, 100, 10, 0),
        (14, 1400, 1120, 140, 14.0, 28.0, 56.0, 14, 110, 12, 1),
        (3, 300, 240, 30, 3.0, 6.0, 12.0, 3, 5, 1, 0),
        (5, 500, 400, 50, 5.0, 10.0, 20.0, 5, 7, 2, 1),
    )
    samples: list[dict[str, Any]] = []
    for index, (done, prompt, cached, gen, pre_s, dec_s, lat_s, lat_n, hits, misses, evicted) in enumerate(rows):
        epoch = base + index * 60.0
        samples.append({
            "ts": datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00"),
            "epoch": epoch,
            "req": {"done": done, "ok": done, "c4": 0, "c5": 0, "unauth": 0, "running": 0, "waiting": 0},
            "tok": {"prompt": prompt, "cached": cached, "gen": gen},
            "hist": {
                "lat_n": lat_n, "lat_s": lat_s, "pre_n": done, "pre_s": pre_s,
                "dec_n": done, "dec_s": dec_s, "ttft_n": done, "ttft_s": 0.0,
            },
            "cache": {
                "known": 1, "states": 310, "held_mib": 2000, "spare_mib": 48, "budget_mib": 2048,
                "hits": hits, "misses": misses, "evicted": evicted, "refused": 0,
                "failed": 0, "recalled": 0, "recall_failed": 0,
            },
            "disk": {"restoring_n": 0, "restoring_tok": 0, "failed_n": 0},
            "kv": {"count": 10 + index, "bytes": 2 * GIB + index * 100 * MIB,
                   "newest": epoch, "oldest": base},
            "host": {"mem_avail_mib": 28000.0, "swap_used_mib": 5000.0,
                     "psi_some10": 0.10, "psi_full10": 0.02, "load1": 1.2},
        })
    return samples


def self_test() -> int:
    samples = synthetic_samples()
    report = compute_report(samples, prompt_disk_gib=200.0, prompt_cache_gib=2.0)
    assert report["samples"] == 2
    assert abs(report["request_delta"] - 445.0) < 1e-6
    assert abs(report["prompt_delta"] - 71866559.0) < 1e-6
    assert abs(report["cached_delta"] - 65294336.0) < 1e-6
    expected_hit = 65294336.0 / 71866559.0 * 100.0
    assert report["hit_ratio_pct"] is not None
    assert abs(report["hit_ratio_pct"] - expected_hit) < 1e-6
    assert 90.8 < report["hit_ratio_pct"] < 90.9
    assert abs(report["kv"]["count_last"] - 176.0) < 1e-6
    assert abs(report["kv"]["gib_last"] - (2 * GIB + 31393159936) / GIB) < 1e-6
    assert report["eta"]["avg_rate_gib_h"] is not None and report["eta"]["avg_rate_gib_h"] > 4.5
    assert report["eta"]["file_rate_gib_h"] is not None and report["eta"]["file_rate_gib_h"] > 4.5
    assert report["eta"]["to_quota"]["avg"]["hours"] is not None
    assert report["restoring"]["count"] == 4
    assert report["restoring"]["tokens"] == 917504
    assert len(report["options"]) == 3
    assert len(report["hourly"]) >= 1
    assert report["gap_count"] == 1 and abs(report["gap_seconds"] - 21600.0) < 1e-6
    assert any(w["code"] == "telemetry_gap" for w in report["warnings"]), report["warnings"]
    assert report["thresholds"]["kvcache_warn_pct"] == 70.0
    assert report["thresholds"]["kvcache_fail_pct"] == 85.0
    assert abs(report["eta"]["warn_target_gib"] - 140.0) < 1e-6
    md = render_markdown(report)
    for needle in ("缓存命中率", "保留现状", "降配", "调大 RAM 缓存", "ETA", "每 GiB", "文件时间口径"):
        assert needle in md, needle
    csv_text = render_csv(report)
    parsed_rows = list(csv.DictReader(io.StringIO(csv_text)))
    assert any(r["metric"] == "hit_ratio_pct" for r in parsed_rows)
    assert any(r["section"] == "option" for r in parsed_rows)

    # 空 kvcache 首样本 newest=0（哨兵）必须被忽略，文件时间估算仍基于后续 >0 的 mtime
    empty_first = synthetic_samples()
    empty_first[0]["kv"]["newest"] = 0
    empty_first[0]["kv"]["bytes"] = 0
    empty_first[0]["kv"]["count"] = 0
    empty_report = compute_report(empty_first, prompt_disk_gib=200.0, prompt_cache_gib=2.0)
    assert empty_report["eta"]["newest_mtime_first"] == empty_first[1]["kv"]["newest"]
    assert empty_report["eta"]["file_rate_gib_h"] is None
    # 阈值测试：低命中率 -> WARN
    low_hit = synthetic_samples()
    low_hit[1]["tok"]["cached"] = 1000000 + 30000000
    low_report = compute_report(low_hit, prompt_disk_gib=200.0, prompt_cache_gib=2.0)
    assert low_report["status"] == "WARN" and low_report["exit_code"] == 1, low_report["warnings"]

    # 阈值测试：kvcache 90% -> FAIL
    high_kv = synthetic_samples()
    high_kv[1]["kv"]["bytes"] = int(190 * GIB)
    high_report = compute_report(high_kv, prompt_disk_gib=200.0, prompt_cache_gib=2.0)
    assert high_report["status"] == "FAIL" and high_report["exit_code"] == 2, high_report["warnings"]

    # 预算不一致提示（日志 512 MiB vs 配置 2 GiB）
    old_cfg = synthetic_samples()
    old_cfg[0]["cache"]["budget_mib"] = 512
    old_cfg[1]["cache"]["budget_mib"] = 512
    old_report = compute_report(old_cfg, prompt_disk_gib=200.0, prompt_cache_gib=2.0)
    assert old_report["ram"]["budget_mismatch"] is True
    assert any(w["code"] == "ram_budget_mismatch" for w in old_report["warnings"])

    # 空样本 -> FAIL
    empty_report = compute_report([])
    assert empty_report["status"] == "FAIL" and empty_report["exit_code"] == 2

    # counter 回退：重启后首个累计值计入，多指标同步回退只计 1 次 reset
    total, resets = counter_delta(
        [{"v": 10}, {"v": 14}, {"v": 3}, {"v": 5}],
        lambda row: as_float(row.get("v")),
    )
    assert abs(total - 9.0) < 1e-6 and resets == 1, (total, resets)
    reset_report = compute_report(synthetic_reset_samples(), prompt_disk_gib=200.0, prompt_cache_gib=2.0)
    assert abs(reset_report["request_delta"] - 9.0) < 1e-6, reset_report["request_delta"]  # 4 + 3 + 2
    assert abs(reset_report["prompt_delta"] - 900.0) < 1e-6, reset_report["prompt_delta"]
    assert abs(reset_report["cached_delta"] - 720.0) < 1e-6, reset_report["cached_delta"]
    assert abs(reset_report["gen_delta"] - 90.0) < 1e-6, reset_report["gen_delta"]
    assert abs(reset_report["pre_s_delta"] - 9.0) < 1e-6, reset_report["pre_s_delta"]
    assert abs(reset_report["lat_s_delta"] - 36.0) < 1e-6, reset_report["lat_s_delta"]
    assert reset_report["resets"] == 1, reset_report["resets"]
    assert any(w["code"] == "counter_reset" for w in reset_report["warnings"]), reset_report["warnings"]

    # kvcache 阈值边界：70% WARN / 85% FAIL
    def run_kv_boundary(bytes_value: int) -> dict[str, Any]:
        boundary = synthetic_healthy_samples()
        boundary[1]["kv"]["bytes"] = bytes_value
        return compute_report(boundary, prompt_disk_gib=200.0, prompt_cache_gib=2.0)

    below_warn = run_kv_boundary(int(140 * GIB) - 1024)
    assert not {w["code"] for w in below_warn["warnings"]} & {"kvcache_usage_warn", "kvcache_usage_fail"}
    at_warn = run_kv_boundary(int(140 * GIB))
    warn_codes = {w["code"] for w in at_warn["warnings"]}
    assert "kvcache_usage_warn" in warn_codes and "kvcache_usage_fail" not in warn_codes, warn_codes
    below_fail = run_kv_boundary(int(170 * GIB) - 1024)
    below_fail_codes = {w["code"] for w in below_fail["warnings"]}
    assert "kvcache_usage_warn" in below_fail_codes and "kvcache_usage_fail" not in below_fail_codes, below_fail_codes
    at_fail = run_kv_boundary(int(170 * GIB))
    assert any(w["code"] == "kvcache_usage_fail" for w in at_fail["warnings"]), at_fail["warnings"]
    assert at_fail["status"] == "FAIL" and at_fail["exit_code"] == 2

    # 文件读写与日期筛选
    healthy = synthetic_healthy_samples()
    with tempfile.TemporaryDirectory(prefix="dsv41-cache-report-test.") as tmp:
        path = Path(tmp) / "20261224.jsonl"
        path.write_text("\n".join(json.dumps(r) for r in samples) + "\n", encoding="utf-8")
        loaded, errors = load_samples([path])
        assert not errors and len(loaded) == 2
        filtered = filter_samples(loaded, None, None, 1.0)
        assert len(filtered) == 2
        report_file = compute_report(loaded, errors=errors)
        assert report_file["samples"] == 2

        # --check：健康样本 PASS，过期 WARN，缺失 FAIL，缺口 WARN
        healthy_path = Path(tmp) / "20261225.jsonl"
        healthy_path.write_text("\n".join(json.dumps(r) for r in healthy) + "\n", encoding="utf-8")
        healthy_end = healthy[-1]["epoch"]
        base_report = compute_report(healthy, prompt_disk_gib=200.0, prompt_cache_gib=2.0)
        assert base_report["status"] == "PASS", base_report["warnings"]
        status, code, msg = check_latest([healthy_path], 15.0, healthy_end + 60.0)
        assert status == "PASS" and code == 0, msg
        status, code, msg = check_latest([healthy_path], 15.0, healthy_end + 3600.0)
        assert status == "WARN" and code == 1, msg
        status, code, msg = check_latest([healthy_path], 15.0, healthy_end + 60.0,
                                         max_gap_seconds=120.0, gap_check_hours=24.0)
        assert status == "WARN" and code == 1 and "gap" in msg.lower(), msg
        # --check 阈值检测：kvcache 85% -> FAIL/2
        fail_samples = synthetic_healthy_samples()
        fail_samples[1]["kv"]["bytes"] = int(170 * GIB)
        fail_path = Path(tmp) / "20261225-kvfail.jsonl"
        fail_path.write_text("\n".join(json.dumps(r) for r in fail_samples) + "\n", encoding="utf-8")
        fail_end = fail_samples[-1]["epoch"]
        status, code, msg = check_latest(
            [fail_path], 15.0, fail_end + 60.0,
            report_kwargs={"prompt_disk_gib": 200.0, "prompt_cache_gib": 2.0},
        )
        assert status == "FAIL" and code == 2 and "kvcache_usage_fail" in msg, msg
        status, code, msg = check_latest([], 15.0, healthy_end)
        assert status == "FAIL" and code == 2, msg

    print("PASS self-test: cache report computations, counter reset, kvcache thresholds, "
          "telemetry gaps, check mode, markdown/csv and JSONL loading verified")
    return 0


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8")
        except Exception:
            pass
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.self_test:
        return self_test()

    report_kwargs = {
        "prompt_disk_gib": args.prompt_disk_gib,
        "prompt_cache_gib": args.prompt_cache_gib,
        "warn_gib": args.warn_gib,
        "bench_fast_tps": args.bench_fast_tps,
        "bench_slow_tps": args.bench_slow_tps,
        "bytes_per_token": args.bytes_per_token,
        "hit_warn_pct": args.hit_warn_pct,
        "kvcache_warn_pct": args.kvcache_warn_pct,
        "kvcache_fail_pct": args.kvcache_fail_pct,
        "eta_warn_hours": args.eta_warn_hours,
        "max_gap_seconds": args.max_gap_seconds,
    }
    if args.check:
        paths = discover_paths(Path(args.dir), args.file, args.days if args.days > 0 else None)
        status, code, message = check_latest(
            paths, args.stale_minutes, args.now,
            max_gap_seconds=args.max_gap_seconds,
            gap_check_hours=args.gap_check_hours,
            report_kwargs=report_kwargs,
        )
        print(message)
        return code

    try:
        since = parse_since_until(args.since)
        until = parse_since_until(args.until)
    except ValueError as exc:
        print(f"FAIL {exc}", file=sys.stderr)
        return 2
    paths = discover_paths(Path(args.dir), args.file, args.days if args.days > 0 else None)
    samples, errors = load_samples(paths)
    samples = filter_samples(samples, since, until, args.days if args.days > 0 else None)
    report = compute_report(samples, errors=errors, **report_kwargs)
    if not samples:
        report["warnings"][0]["message"] = f"未找到可用样本（dir={args.dir}, files={len(paths)}）"

    if args.format == "md":
        text = render_markdown(report)
    elif args.format == "csv":
        text = render_csv(report)
    else:
        text = json.dumps(report, ensure_ascii=False, indent=2)

    try:
        if args.output:
            write_text_safely(Path(args.output), text)
        else:
            sys.stdout.write(text)
            if not text.endswith("\n"):
                sys.stdout.write("\n")
        if args.csv_output:
            write_text_safely(Path(args.csv_output), render_csv(report))
    except OSError as exc:
        print(f"FAIL cannot write report output: {exc}", file=sys.stderr)
        return 2
    if args.output:
        print(f"STATUS={report['status']} (exit={report['exit_code']})", file=sys.stderr)
    return int(report["exit_code"])


if __name__ == "__main__":
    sys.exit(main())
