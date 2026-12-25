#!/usr/bin/env python3
"""unit_cost_report.py — route-a 单位算力成本与能效周报（只读）。

读取 dsv41-cost-sampler.sh 写入的 JSONL（默认
/root/route-a-1214/state/cost-telemetry/YYYYMMDD.jsonl），输出 Markdown / CSV / JSON：
  - 请求量、prompt/输出 tokens、缓存命中率
  - 每 1M cached/uncached prompt token 的 prefill/decode GPU 秒
    （bench 3,257 / 1,629 tok/s 与运行期 prefill_time 双口径）
  - GPU-rail Wh/1M tokens（空闲/忙分开；GB10 仅 GPU rail，不含 SoC/整机/PSU）
  - 平均/峰值并发 vs 16 lanes、按小时突发画像
  - 缓存节省等效 GPU 小时
  - 可选货币化：PRICE_CNY_PER_KWH、HARDWARE_AMORT_CNY_PER_DAY
    （未配置时只输出物理量，不编造任何货币值）
  - 阈值告警：命中率<85%、成本/1M 环比>20%、空闲占比>阈值

退出码：0 = PASS，1 = WARN，2 = FAIL。
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import math
import os
import sys
import tempfile
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

DEFAULT_TELEMETRY_DIR = "/root/route-a-1214/state/cost-telemetry"
DEFAULT_LANES = 16
DEFAULT_NODES = 4
DEFAULT_DAYS = 7.0
DEFAULT_HIT_WARN_PCT = 85.0
DEFAULT_MOM_WARN_PCT = 20.0
DEFAULT_IDLE_WARN_PCT = 80.0
DEFAULT_BENCH_FAST_TPS = 3257.0   # 262,150 prompt prefill 80.49s ≈ 3,257 tok/s
DEFAULT_BENCH_SLOW_TPS = 1629.0   # 1,046,991 prompt cold prefill 642.70s ≈ 1,629 tok/s（含并发干扰）
DEFAULT_BENCH_DECODE_TPS = 149.1  # long_output single 149.1 tok/s
# extra_route_a_20261224.json:
#   cold_1m_repeat:  prefill 0.930291s, cached 1,046,528 → 0.8889 s/1M cached
#   bench_262k_repeat: prefill 1.307970s, cached 260,096 → 5.029 s/1M cached
DEFAULT_CACHED_1M_S_PER_M = 0.889
DEFAULT_CACHED_262K_S_PER_M = 5.029
DEFAULT_STALE_MINUTES = 10.0
DEFAULT_MAX_GAP_SECONDS = 120.0
DEFAULT_GAP_CHECK_HOURS = 24.0


def dig(data: Any, *keys: str, default: Any = None) -> Any:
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
        number = float(value)
    except (TypeError, ValueError):
        return default
    if math.isnan(number) or math.isinf(number):
        return default
    return number


def fmt(value: float | None, digits: int = 2) -> str:
    if value is None:
        return "N/A"
    return f"{value:.{digits}f}"


def epoch_to_utc(epoch: float | None) -> str:
    if epoch is None:
        return "N/A"
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def parse_iso_epoch(text: str | None) -> float | None:
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def hour_label(sample: dict[str, Any]) -> str:
    """UTC hour bucket (the report window is also displayed in UTC)."""
    epoch = as_float(sample.get("epoch"))
    if epoch is not None:
        return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H")
    ts = sample.get("ts")
    if isinstance(ts, str) and len(ts) >= 13:
        return ts[:13]
    return "1970-01-01T00"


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
        try:
            latest = datetime.strptime(candidates[-1].name[:8], "%Y%m%d").timestamp()
            cutoff = latest - (days + 1) * 86400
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
    """单调计数器增量；回退视为重启：计入重启后首个累计值并记录回退样本下标。"""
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


@dataclass
class ReportConfig:
    lanes: int = DEFAULT_LANES
    nodes: int = DEFAULT_NODES
    price_cny_per_kwh: float | None = None
    hardware_amort_cny_per_day: float | None = None
    bench_fast_tps: float = DEFAULT_BENCH_FAST_TPS
    bench_slow_tps: float = DEFAULT_BENCH_SLOW_TPS
    bench_decode_tps: float = DEFAULT_BENCH_DECODE_TPS
    cached_1m_s_per_m: float = DEFAULT_CACHED_1M_S_PER_M
    cached_262k_s_per_m: float = DEFAULT_CACHED_262K_S_PER_M
    hit_warn_pct: float = DEFAULT_HIT_WARN_PCT
    mom_warn_pct: float = DEFAULT_MOM_WARN_PCT
    idle_warn_pct: float = DEFAULT_IDLE_WARN_PCT
    max_gap_seconds: float = DEFAULT_MAX_GAP_SECONDS
    since: float | None = None
    until: float | None = None
    days: float | None = DEFAULT_DAYS


def summarize_window(samples: list[dict[str, Any]], cfg: ReportConfig) -> dict[str, Any]:
    if samples:
        first_epoch = as_float(samples[0].get("epoch"), 0.0) or 0.0
        last_epoch = as_float(samples[-1].get("epoch"), 0.0) or 0.0
    else:
        first_epoch = last_epoch = 0.0
    span_s = max(0.0, last_epoch - first_epoch)
    span_h = span_s / 3600.0

    lat_n_delta, lat_n_events = counter_delta_events(samples, lambda s: as_float(dig(s, "sec", "lat_n")))
    req_done_delta, req_events = counter_delta_events(samples, lambda s: as_float(dig(s, "req", "done")))
    prompt_delta, prompt_events = counter_delta_events(samples, lambda s: as_float(dig(s, "tok", "prompt")))
    cached_delta, cached_events = counter_delta_events(samples, lambda s: as_float(dig(s, "tok", "cached")))
    gen_delta, gen_events = counter_delta_events(samples, lambda s: as_float(dig(s, "tok", "gen")))
    pre_s_delta, pre_events = counter_delta_events(samples, lambda s: as_float(dig(s, "sec", "pre")))
    dec_s_delta, dec_events = counter_delta_events(samples, lambda s: as_float(dig(s, "sec", "dec")))
    lat_s_delta, lat_events = counter_delta_events(samples, lambda s: as_float(dig(s, "sec", "lat")))
    ttft_s_delta, ttft_events = counter_delta_events(samples, lambda s: as_float(dig(s, "sec", "ttft")))
    ttft_n_present = any(as_float(dig(s, "sec", "ttft_n")) is not None for s in samples)
    ttft_n_delta, ttft_n_events = counter_delta_events(samples, lambda s: as_float(dig(s, "sec", "ttft_n")))
    ok_delta, ok_events = counter_delta_events(samples, lambda s: as_float(dig(s, "req", "ok")))
    c4_delta, c4_events = counter_delta_events(samples, lambda s: as_float(dig(s, "req", "c4")))
    c5_delta, c5_events = counter_delta_events(samples, lambda s: as_float(dig(s, "req", "c5")))
    resets = merged_reset_count([
        lat_n_events, req_events, prompt_events, cached_events, gen_events, pre_events,
        dec_events, lat_events, ttft_events, ttft_n_events, ok_events, c4_events, c5_events,
    ])

    completed = lat_n_delta if lat_n_delta > 0 else req_done_delta
    uncached_delta = max(0.0, prompt_delta - cached_delta)
    hit_ratio = (cached_delta / prompt_delta * 100.0) if prompt_delta > 0 else None

    avg_latency_s = (lat_s_delta / lat_n_delta) if lat_n_delta > 0 else None
    if ttft_n_present:
        ttft_count = ttft_n_delta
        ttft_count_basis = "sec.ttft_n"
    else:
        ttft_count = lat_n_delta
        ttft_count_basis = "sec.lat_n_fallback"
    avg_ttft_s = (ttft_s_delta / ttft_count) if ttft_count > 0 else None
    decode_tps_runtime = (gen_delta / dec_s_delta) if dec_s_delta > 0 and gen_delta > 0 else None
    prefill_tps_uncached_runtime = (
        uncached_delta / pre_s_delta if pre_s_delta > 0 and uncached_delta > 0 else None
    )
    prefill_tps_prompt_runtime = (
        prompt_delta / pre_s_delta if pre_s_delta > 0 and prompt_delta > 0 else None
    )

    gpu_sec_per_1m = {
        "cached_prefill_bench_1m": cfg.cached_1m_s_per_m,
        "cached_prefill_bench_262k": cfg.cached_262k_s_per_m,
        "uncached_prefill_bench_fast": (1e6 / cfg.bench_fast_tps) if cfg.bench_fast_tps > 0 else None,
        "uncached_prefill_bench_slow": (1e6 / cfg.bench_slow_tps) if cfg.bench_slow_tps > 0 else None,
        "uncached_prefill_runtime": (
            pre_s_delta / uncached_delta * 1e6 if uncached_delta > 0 and pre_s_delta > 0 else None
        ),
        "prompt_prefill_bench_fast": (1e6 / cfg.bench_fast_tps) if cfg.bench_fast_tps > 0 else None,
        "prompt_prefill_bench_slow": (1e6 / cfg.bench_slow_tps) if cfg.bench_slow_tps > 0 else None,
        "prompt_prefill_runtime_mixed": (
            pre_s_delta / prompt_delta * 1e6 if prompt_delta > 0 and pre_s_delta > 0 else None
        ),
        "cached_prefill_runtime_mixed_share": (
            pre_s_delta / cached_delta * 1e6 if cached_delta > 0 and pre_s_delta > 0 else None
        ),
        "decode_bench_long_output": (1e6 / cfg.bench_decode_tps) if cfg.bench_decode_tps > 0 else None,
        "decode_runtime": (
            dec_s_delta / gen_delta * 1e6 if gen_delta > 0 and dec_s_delta > 0 else None
        ),
    }

    # 逐区间：energy / idle-busy / hourly
    energy_total_local_wh = 0.0
    energy_busy_local_wh = 0.0
    energy_idle_local_wh = 0.0
    busy_seconds = 0.0
    idle_seconds = 0.0
    power_seconds = 0.0
    power_missing_intervals = 0
    power_present = False
    gaps: list[dict[str, float]] = []
    gap_seconds = 0.0
    hourly: dict[str, dict[str, Any]] = {}
    for sample in samples:
        label = hour_label(sample)
        slot = hourly.setdefault(label, {
            "hour": label, "requests": 0.0, "prompt_tokens": 0.0, "gen_tokens": 0.0,
            "running_sum": 0.0, "running_samples": 0, "peak_running": 0.0, "peak_waiting": 0.0,
        })
        running = as_float(dig(sample, "req", "running"), 0.0) or 0.0
        waiting = as_float(dig(sample, "req", "waiting"), 0.0) or 0.0
        slot["running_sum"] += running
        slot["running_samples"] += 1
        slot["peak_running"] = max(slot["peak_running"], running)
        slot["peak_waiting"] = max(slot["peak_waiting"], waiting)

    for prev, cur in zip(samples, samples[1:]):
        t0 = as_float(prev.get("epoch"), 0.0) or 0.0
        t1 = as_float(cur.get("epoch"), 0.0) or 0.0
        dt = t1 - t0
        if dt <= 0:
            continue
        done0 = as_float(dig(prev, "req", "done"), 0.0) or 0.0
        done1 = as_float(dig(cur, "req", "done"), 0.0) or 0.0
        done_delta = done1 - done0 if done1 >= done0 else 0.0
        prompt0 = as_float(dig(prev, "tok", "prompt"), 0.0) or 0.0
        prompt1 = as_float(dig(cur, "tok", "prompt"), 0.0) or 0.0
        prompt_iv = prompt1 - prompt0 if prompt1 >= prompt0 else 0.0
        gen0 = as_float(dig(prev, "tok", "gen"), 0.0) or 0.0
        gen1 = as_float(dig(cur, "tok", "gen"), 0.0) or 0.0
        gen_iv = gen1 - gen0 if gen1 >= gen0 else 0.0

        running0 = as_float(dig(prev, "req", "running"), 0.0) or 0.0
        running1 = as_float(dig(cur, "req", "running"), 0.0) or 0.0
        waiting0 = as_float(dig(prev, "req", "waiting"), 0.0) or 0.0
        waiting1 = as_float(dig(cur, "req", "waiting"), 0.0) or 0.0
        busy = (running0 > 0 or running1 > 0 or waiting0 > 0 or waiting1 > 0 or
                done_delta > 0 or prompt_iv > 0)

        hour = hour_label(cur)
        slot = hourly[hour]
        slot["requests"] += done_delta
        slot["prompt_tokens"] += prompt_iv
        slot["gen_tokens"] += gen_iv

        if cfg.max_gap_seconds > 0 and dt > cfg.max_gap_seconds:
            gaps.append({"start": t0, "end": t1, "seconds": dt})
            gap_seconds += dt
            continue

        if busy:
            busy_seconds += dt
        else:
            idle_seconds += dt

        w0 = as_float(dig(prev, "gpu", "w"))
        w1 = as_float(dig(cur, "gpu", "w"))
        if w0 is None or w1 is None:
            power_missing_intervals += 1
        else:
            power_present = True
            avg_w = (w0 + w1) / 2.0
            wh = avg_w * dt / 3600.0
            energy_total_local_wh += wh
            power_seconds += dt
            if busy:
                energy_busy_local_wh += wh
            else:
                energy_idle_local_wh += wh

    nodes = max(1, int(cfg.nodes))
    energy_total_wh = energy_total_local_wh * nodes
    energy_busy_wh = energy_busy_local_wh * nodes
    energy_idle_wh = energy_idle_local_wh * nodes
    total_activity_seconds = busy_seconds + idle_seconds
    idle_time_share_pct = (idle_seconds / total_activity_seconds * 100.0) if total_activity_seconds > 0 else None
    idle_energy_share_pct = (
        energy_idle_wh / energy_total_wh * 100.0 if power_present and energy_total_wh > 0 else None
    )
    avg_power_w = (energy_total_local_wh / (power_seconds / 3600.0)) if power_seconds > 0 else None
    avg_power_busy_w = (energy_busy_local_wh / (busy_seconds / 3600.0)) if power_present and busy_seconds > 0 else None
    avg_power_idle_w = (energy_idle_local_wh / (idle_seconds / 3600.0)) if power_present and idle_seconds > 0 else None
    kwh_total = energy_total_wh / 1000.0 if power_present else None
    span_days = span_s / 86400.0 if span_s > 0 else 0.0
    # 日能耗按有功率样本覆盖时长折算，避免遥测缺口把 kWh/天 系统性拉低。
    kwh_per_day = (
        kwh_total / (power_seconds / 86400.0)
        if (kwh_total is not None and power_seconds > 0) else None
    )

    total_tokens = prompt_delta + gen_delta
    total_tokens_m = total_tokens / 1e6
    prompt_m = prompt_delta / 1e6
    uncached_m = uncached_delta / 1e6
    output_m = gen_delta / 1e6

    def per_m(wh: float | None, tokens_m: float) -> float | None:
        if wh is None or tokens_m <= 0:
            return None
        return wh / tokens_m

    wh_per_m = {
        "all_in_total": per_m(energy_total_wh if power_present else None, total_tokens_m),
        "busy_only_total": per_m(energy_busy_wh if power_present else None, total_tokens_m),
        "all_in_prompt": per_m(energy_total_wh if power_present else None, prompt_m),
        "all_in_uncached_prompt": per_m(energy_total_wh if power_present else None, uncached_m),
        "all_in_output": per_m(energy_total_wh if power_present else None, output_m),
        "busy_only_output": per_m(energy_busy_wh if power_present else None, output_m),
        "idle_only_total": None,
    }

    # 并发
    avg_inflight_latency = (lat_s_delta / span_s) if span_s > 0 else None
    running_values = [
        as_float(dig(s, "req", "running"), 0.0) or 0.0 for s in samples
    ]
    waiting_values = [
        as_float(dig(s, "req", "waiting"), 0.0) or 0.0 for s in samples
    ]
    avg_running_samples = (sum(running_values) / len(running_values)) if running_values else None
    peak_running = max(running_values) if running_values else None
    peak_waiting = max(waiting_values) if waiting_values else None
    lanes = max(1, int(cfg.lanes))
    concurrency = {
        "lanes": lanes,
        "avg_inflight_from_latency": avg_inflight_latency,
        "avg_lane_occupancy_pct": (
            (avg_inflight_latency / lanes * 100.0) if avg_inflight_latency is not None else None
        ),
        "avg_running_samples": avg_running_samples,
        "peak_running": peak_running,
        "peak_running_pct": (peak_running / lanes * 100.0) if peak_running is not None else None,
        "peak_waiting": peak_waiting,
        "peak_waiting_pct": (peak_waiting / lanes * 100.0) if peak_waiting is not None else None,
    }

    hourly_rows: list[dict[str, Any]] = []
    for hour in sorted(hourly):
        slot = hourly[hour]
        running_samples = slot.pop("running_samples") or 0
        running_sum = slot.pop("running_sum")
        slot["avg_running"] = (running_sum / running_samples) if running_samples else None
        slot["peak_running_pct"] = (slot["peak_running"] / lanes * 100.0)
        hourly_rows.append(slot)
    peaks = sorted((row["requests"] for row in hourly_rows), reverse=True)
    total_hourly_requests = sum(row["requests"] for row in hourly_rows)
    active_hours = sum(1 for row in hourly_rows if row["requests"] > 0)
    burst = {
        "hours": len(hourly_rows),
        "active_hours": active_hours,
        "peak_requests_per_hour": peaks[0] if peaks else None,
        "top3_requests_share_pct": (
            (sum(peaks[:3]) / total_hourly_requests * 100.0)
            if total_hourly_requests > 0 and len(peaks) > 3 else
            (100.0 if total_hourly_requests > 0 else None)
        ),
        "requests_per_active_hour": (
            total_hourly_requests / active_hours if active_hours > 0 else None
        ),
    }

    # 缓存节省等效 GPU 小时
    saved_seconds = {
        "bench_fast": (cached_delta / cfg.bench_fast_tps) if cfg.bench_fast_tps > 0 else None,
        "bench_slow": (cached_delta / cfg.bench_slow_tps) if cfg.bench_slow_tps > 0 else None,
        "runtime_uncached": (
            cached_delta / prefill_tps_uncached_runtime if prefill_tps_uncached_runtime else None
        ),
    }
    saved_hours = {
        key: (value / 3600.0 if value is not None else None) for key, value in saved_seconds.items()
    }
    saved_vs_actual_ratio = (
        saved_seconds["runtime_uncached"] / pre_s_delta
        if saved_seconds["runtime_uncached"] is not None and pre_s_delta > 0 else None
    )

    # 货币化（未配置则全部 None，不编造值）
    price = cfg.price_cny_per_kwh
    amort_day = cfg.hardware_amort_cny_per_day
    electricity_cny = (kwh_total * price) if (price is not None and kwh_total is not None) else None
    amort_cny = (amort_day * span_days) if (amort_day is not None and span_days > 0) else (
        0.0 if amort_day is not None else None
    )
    if electricity_cny is not None and amort_cny is not None:
        total_cny: float | None = electricity_cny + amort_cny
        cost_basis = "electricity+amortization"
    elif electricity_cny is not None:
        total_cny = electricity_cny
        cost_basis = "electricity_only"
    elif amort_cny is not None:
        total_cny = amort_cny
        cost_basis = "amortization_only"
    else:
        total_cny = None
        cost_basis = "none"

    def cny_per_m(total: float | None, tokens_m: float) -> float | None:
        if total is None or tokens_m <= 0:
            return None
        return total / tokens_m

    cost = {
        "price_cny_per_kwh": price,
        "hardware_amort_cny_per_day": amort_day,
        "energy_kwh": kwh_total,
        "energy_kwh_per_day": kwh_per_day,
        "electricity_cny": electricity_cny,
        "amortization_cny": amort_cny,
        "total_cny": total_cny,
        "cost_basis": cost_basis,
        "cost_per_1m_total_tokens": cny_per_m(total_cny, total_tokens_m),
        "cost_per_1m_prompt_tokens": cny_per_m(total_cny, prompt_m),
        "cost_per_1m_output_tokens": cny_per_m(total_cny, output_m),
        "cost_per_request": (total_cny / completed) if (total_cny is not None and completed > 0) else None,
    }

    return {
        "samples": len(samples),
        "first_epoch": first_epoch,
        "last_epoch": last_epoch,
        "span_s": span_s,
        "span_hours": span_h,
        "covered_seconds": busy_seconds + idle_seconds,
        "gap_count": len(gaps),
        "gap_seconds": gap_seconds,
        "max_gap_seconds_observed": max((g["seconds"] for g in gaps), default=0.0),
        "gaps": gaps,
        "resets": resets,
        "requests": completed,
        "http_ok_delta": ok_delta,
        "http_4xx_delta": c4_delta,
        "http_5xx_delta": c5_delta,
        "prompt_tokens": prompt_delta,
        "cached_tokens": cached_delta,
        "uncached_tokens": uncached_delta,
        "generation_tokens": gen_delta,
        "hit_ratio_pct": hit_ratio,
        "per_request_prompt": (prompt_delta / completed) if completed > 0 else None,
        "per_request_output": (gen_delta / completed) if completed > 0 else None,
        "prefill_seconds": pre_s_delta,
        "decode_seconds": dec_s_delta,
        "latency_seconds": lat_s_delta,
        "ttft_seconds": ttft_s_delta,
        "ttft_count": ttft_count,
        "ttft_count_basis": ttft_count_basis,
        "avg_latency_s": avg_latency_s,
        "avg_ttft_s": avg_ttft_s,
        "decode_tps_runtime": decode_tps_runtime,
        "prefill_tps_uncached_runtime": prefill_tps_uncached_runtime,
        "prefill_tps_prompt_runtime": prefill_tps_prompt_runtime,
        "gpu_sec_per_1m": gpu_sec_per_1m,
        "power": {
            "present": power_present,
            "nodes": nodes,
            "missing_intervals": power_missing_intervals,
            "energy_total_wh": energy_total_wh if power_present else None,
            "energy_busy_wh": energy_busy_wh if power_present else None,
            "energy_idle_wh": energy_idle_wh if power_present else None,
            "avg_power_w_rank0": avg_power_w,
            "avg_power_busy_w_rank0": avg_power_busy_w,
            "avg_power_idle_w_rank0": avg_power_idle_w,
            "idle_time_share_pct": idle_time_share_pct,
            "idle_energy_share_pct": idle_energy_share_pct,
            "busy_seconds": busy_seconds,
            "idle_seconds": idle_seconds,
            "wh_per_1m": wh_per_m,
        },
        "concurrency": concurrency,
        "hourly": hourly_rows,
        "burst": burst,
        "cache_savings": {
            "saved_prefill_seconds": saved_seconds,
            "saved_gpu_hours": saved_hours,
            "saved_vs_actual_ratio": saved_vs_actual_ratio,
            "actual_prefill_hours": pre_s_delta / 3600.0,
        },
        "cost": cost,
        "total_tokens": total_tokens,
    }


def compute_report(
    samples: list[dict[str, Any]],
    cfg: ReportConfig | None = None,
    *,
    errors: list[str] | None = None,
) -> dict[str, Any]:
    cfg = cfg or ReportConfig()
    errors = list(errors or [])
    warnings: list[dict[str, str]] = []

    def warn(code: str, message: str, severity: str = "WARN") -> None:
        warnings.append({"code": code, "severity": severity, "message": message})

    current = filter_samples(samples, cfg.since, cfg.until, cfg.days)
    summary = summarize_window(current, cfg)

    if errors:
        warn("bad_jsonl_lines", f"{len(errors)} 行 JSONL 无法解析", "WARN")
    if not current:
        warn("no_samples", "当前窗口没有可用样本", "FAIL")
    elif len(current) < 2:
        warn("insufficient_samples", f"当前窗口仅 {len(current)} 个样本，无法计算增量/环比")

    previous_summary: dict[str, Any] | None = None
    mom: dict[str, Any] = {"available": False, "basis": None, "pct": None}
    if len(current) >= 2 and summary["span_s"] > 0:
        prev_until = summary["first_epoch"]
        prev_since = prev_until - summary["span_s"]
        previous = filter_samples(samples, prev_since, prev_until, None)
        if len(previous) >= 2:
            previous_summary = summarize_window(previous, cfg)
            cur_cost = summary["cost"]["cost_per_1m_total_tokens"]
            prev_cost = previous_summary["cost"]["cost_per_1m_total_tokens"]
            cur_wh = summary["power"]["wh_per_1m"]["all_in_total"]
            prev_wh = previous_summary["power"]["wh_per_1m"]["all_in_total"]
            if cur_cost is not None and prev_cost is not None:
                basis = "cost_cny_per_1m_total_tokens"
                cur_val, prev_val = cur_cost, prev_cost
            elif cur_wh is not None and prev_wh is not None:
                basis = "gpu_rail_wh_per_1m_total_tokens"
                cur_val, prev_val = cur_wh, prev_wh
            else:
                basis, cur_val, prev_val = None, None, None
            if basis is not None and prev_val is not None and prev_val > 0:
                mom = {
                    "available": True,
                    "basis": basis,
                    "current": cur_val,
                    "previous": prev_val,
                    "pct": (cur_val - prev_val) / prev_val * 100.0,
                    "window_seconds": summary["span_s"],
                }

    if summary["resets"] > 0:
        warn("counter_reset", f"检测到计数器回退/引擎重启 {summary['resets']} 次，增量按正值累计")
    if summary["gap_count"] > 0:
        warn(
            "telemetry_gap",
            f"检测到 {summary['gap_count']} 个遥测缺口（>{cfg.max_gap_seconds:g}s，合计 "
            f"{summary['gap_seconds']:.0f}s，最大 {summary['max_gap_seconds_observed']:.0f}s），"
            "已从忙闲/能耗积分剔除",
        )
    hit = summary["hit_ratio_pct"]
    if hit is not None and hit < cfg.hit_warn_pct:
        warn("hit_ratio_low", f"缓存命中率 {hit:.2f}% < {cfg.hit_warn_pct:.1f}%")
    if cfg.price_cny_per_kwh is not None and (cfg.price_cny_per_kwh < 0 or math.isnan(cfg.price_cny_per_kwh)):
        warn("invalid_price_config", "PRICE_CNY_PER_KWH 必须 ≥ 0", "FAIL")
    if cfg.hardware_amort_cny_per_day is not None and (
        cfg.hardware_amort_cny_per_day < 0 or math.isnan(cfg.hardware_amort_cny_per_day)
    ):
        warn("invalid_amort_config", "HARDWARE_AMORT_CNY_PER_DAY 必须 ≥ 0", "FAIL")
    if not summary["power"]["present"]:
        warn("gpu_power_unavailable", "窗口内缺少 nvidia-smi GPU rail power.draw 样本")
    idle_share = summary["power"]["idle_time_share_pct"]
    if idle_share is not None and idle_share > cfg.idle_warn_pct:
        warn("idle_share_high", f"空闲时间占比 {idle_share:.1f}% > {cfg.idle_warn_pct:.1f}%")
    if mom.get("available") and mom.get("pct") is not None and mom["pct"] > cfg.mom_warn_pct:
        warn(
            "cost_per_1m_mom_high",
            f"成本/1M 环比 +{mom['pct']:.1f}% > {cfg.mom_warn_pct:.1f}% ({mom['basis']})",
        )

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
        "config": {
            "lanes": cfg.lanes,
            "nodes": cfg.nodes,
            "price_cny_per_kwh": cfg.price_cny_per_kwh,
            "hardware_amort_cny_per_day": cfg.hardware_amort_cny_per_day,
            "bench_fast_tps": cfg.bench_fast_tps,
            "bench_slow_tps": cfg.bench_slow_tps,
            "bench_decode_tps": cfg.bench_decode_tps,
            "cached_1m_s_per_m": cfg.cached_1m_s_per_m,
            "cached_262k_s_per_m": cfg.cached_262k_s_per_m,
            "hit_warn_pct": cfg.hit_warn_pct,
            "mom_warn_pct": cfg.mom_warn_pct,
            "idle_warn_pct": cfg.idle_warn_pct,
            "max_gap_seconds": cfg.max_gap_seconds,
        },
        "summary": summary,
        "mom": mom,
        "previous": previous_summary,
    }


def render_markdown(report: dict[str, Any]) -> str:
    s = report["summary"]
    cfg = report["config"]
    power = s["power"]
    conc = s["concurrency"]
    mom = report["mom"]
    cost = s["cost"]
    lines: list[str] = []
    add = lines.append
    add("# route-a 单位算力成本与能效周报")
    add("")
    add(f"- 状态：**{report['status']}**")
    add(f"- 样本：{s['samples']} 条，窗口 {epoch_to_utc(s['first_epoch'])} → {epoch_to_utc(s['last_epoch'])}（{s['span_hours']:.2f} h）")
    add("- 口径：完成请求使用 request_latency_seconds_count 增量（排除 /health、/metrics 未鉴权探针）；"
        "GPU 秒为 /metrics prefill/decode 时间（4 卡流水单流等效，未×4 卡数）。")
    add("")
    add("## 阈值告警")
    if report["warnings"]:
        for item in report["warnings"]:
            add(f"- [{item['severity']}] {item['code']}: {item['message']}")
    else:
        add("- 无")
    add("")

    add("## 1. 请求、token 与缓存命中")
    add("")
    add("| 指标 | 值 | 说明 |")
    add("|---|---:|---|")
    add(f"| 完成请求数 | {s['requests']:.0f} | latency histogram count |")
    add(f"| HTTP 2xx / 4xx / 5xx（鉴权流量增量） | {s['http_ok_delta']:.0f} / {s['http_4xx_delta']:.0f} / {s['http_5xx_delta']:.0f} | 不含 key 标签 |")
    add(f"| prompt tokens | {s['prompt_tokens']:.0f} | cached {s['cached_tokens']:.0f} / uncached {s['uncached_tokens']:.0f} |")
    add(f"| generation tokens | {s['generation_tokens']:.0f} | |")
    add(f"| 缓存命中率 | {fmt(s['hit_ratio_pct'])}% | 阈值 <{cfg['hit_warn_pct']:g}% WARN |")
    add(f"| 每请求 prompt / 输出 tokens | {fmt(s['per_request_prompt'], 1)} / {fmt(s['per_request_output'], 1)} | |")
    add(f"| 平均请求延迟 / TTFT | {fmt(s['avg_latency_s'])} s / {fmt(s['avg_ttft_s'])} s | latency sum ÷ lat_n；TTFT sum ÷ {s['ttft_count_basis']} |")
    add(f"| 运行期解码速率 | {fmt(s['decode_tps_runtime'], 2)} tok/s | generation_tokens ÷ decode_seconds |")
    add(f"| 运行期 uncached prefill 速率 | {fmt(s['prefill_tps_uncached_runtime'], 1)} tok/s | uncached_tokens ÷ prefill_seconds |")
    add(f"| 运行期 prompt 聚合 prefill 速率 | {fmt(s['prefill_tps_prompt_runtime'], 1)} tok/s | prompt_tokens ÷ prefill_seconds |")
    add("")

    g = s["gpu_sec_per_1m"]
    add("## 2. 每 1M tokens 的 GPU 秒（bench 与运行期双口径）")
    add("")
    add("| token 类型 | bench 口径 | 运行期口径 |")
    add("|---|---:|---:|")
    add(f"| cached prompt token（prefill） | 1M repeat {fmt(g['cached_prefill_bench_1m'], 3)} s/1M；262K repeat {fmt(g['cached_prefill_bench_262k'], 3)} s/1M | 运行期无独立 cached 计时；混合 prompt {fmt(g['prompt_prefill_runtime_mixed'], 1)} s/1M（按 cached 分摊上限 {fmt(g['cached_prefill_runtime_mixed_share'], 1)} s/1M） |")
    add(f"| uncached prompt token（prefill） | {cfg['bench_fast_tps']:.0f} tok/s → {fmt(g['uncached_prefill_bench_fast'], 1)} s/1M；{cfg['bench_slow_tps']:.0f} tok/s → {fmt(g['uncached_prefill_bench_slow'], 1)} s/1M | prefill_seconds ÷ uncached → {fmt(g['uncached_prefill_runtime'], 1)} s/1M |")
    add(f"| output token（decode） | long_output {cfg['bench_decode_tps']:.0f} tok/s → {fmt(g['decode_bench_long_output'], 1)} s/1M | decode_seconds ÷ generation → {fmt(g['decode_runtime'], 1)} s/1M |")
    add("")
    add("> bench 口径：262K prompt 80.49s ≈ 3,257 tok/s；1M 冷 prefill 642.70s ≈ 1,629 tok/s（该次含外部并发干扰）；"
        "1M/262K 重发 cached prefill 分别 0.93s/1.31s（extra_route_a_20261224.json）。")
    add("")

    wh = power["wh_per_1m"]
    add("## 3. GPU rail 能耗（空闲/忙分开）")
    add("")
    add(f"> **口径限制**：`nvidia-smi` 仅暴露 GB10 GPU rail（power limit N/A，hwmon 无 power*_input）；"
        f"采样器记录 rank0 本地 GPU，本报告按 ×{power['nodes']} 节点线性估算集群 GPU rail。"
        "**不含 SoC/内存/PSU/整机功耗**，不能代表整机 kWh。")
    add("")
    add("| 指标 | 值 | 说明 |")
    add("|---|---:|---|")
    add(f"| GPU rail 能耗（总） | {fmt(power['energy_total_wh'], 2)} Wh | 梯形积分 ×{power['nodes']} 节点 |")
    add(f"| 忙时 / 空闲能耗 | {fmt(power['energy_busy_wh'], 2)} / {fmt(power['energy_idle_wh'], 2)} Wh | 区间有请求/运行即忙 |")
    add(f"| 空闲时间占比 / 空闲能耗占比 | {fmt(power['idle_time_share_pct'], 1)}% / {fmt(power['idle_energy_share_pct'], 1)}% | 阈值 >{cfg['idle_warn_pct']:g}% WARN |")
    add(f"| rank0 平均功率（总/忙/空闲） | {fmt(power['avg_power_w_rank0'], 2)} / {fmt(power['avg_power_busy_w_rank0'], 2)} / {fmt(power['avg_power_idle_w_rank0'], 2)} W | GPU rail |")
    add(f"| 日能耗 | {fmt(s['cost']['energy_kwh_per_day'], 3)} kWh/天 | 仅 GPU rail ×{power['nodes']}；按有功率样本覆盖时长折算 |")
    add(f"| 全包 Wh/1M tokens（含空闲） | {fmt(wh['all_in_total'], 2)} Wh/1M | 总能耗 ÷ (prompt+output) |")
    add(f"| 忙时 Wh/1M tokens | {fmt(wh['busy_only_total'], 2)} Wh/1M | 仅忙时能耗 ÷ (prompt+output) |")
    add(f"| 全包 Wh/1M prompt / uncached prompt / output | {fmt(wh['all_in_prompt'], 2)} / {fmt(wh['all_in_uncached_prompt'], 2)} / {fmt(wh['all_in_output'], 2)} | 空闲能耗按 token 类型分摊 |")
    add(f"| 仅空闲 Wh/1M tokens | N/A | 空闲期无 token 产出（空闲能耗单列 {fmt(power['energy_idle_wh'], 2)} Wh） |")
    if power["missing_intervals"]:
        add(f"| 缺失功率区间 | {power['missing_intervals']:.0f} | 该区间不计入能耗 |")
    if s.get("gap_count"):
        add(f"| 遥测缺口区间 | {s['gap_count']:.0f} 个 / {s['gap_seconds']:.0f} s | 间隔 >{cfg['max_gap_seconds']:g}s，不计入忙闲/能耗积分（最大 {s['max_gap_seconds_observed']:.0f}s） |")
    add("")
    add("> 60s 点采样 + 梯形积分；忙时判定包含 running/waiting 端点或区间内完成请求/prompt 增量，"
        "短请求突发可能被部分归入空闲，Wh/1M 仅作内部容量/计费评审基线；"
        "相邻样本间隔超过 max_gap_seconds 的缺口区间从忙闲/能耗积分中剔除。")
    add("")

    add("## 4. 并发与突发画像")
    add("")
    add("| 指标 | 值 | 说明 |")
    add("|---|---:|---|")
    add(f"| 平均在途并发（按延迟） | {fmt(conc['avg_inflight_from_latency'])} / {conc['lanes']} lanes | latency_seconds_sum ÷ 窗口秒数 |")
    add(f"| 平均 lanes 占用率 | {fmt(conc['avg_lane_occupancy_pct'], 1)}% | 按延迟推算的在途并发 ÷ {conc['lanes']} lanes |")
    add(f"| 平均 running 采样值 | {fmt(conc['avg_running_samples'])} | gauge 点采样均值 |")
    add(f"| 峰值 running / waiting | {fmt(conc['peak_running'], 0)} / {fmt(conc['peak_waiting'], 0)} | 峰值 running {fmt(conc['peak_running_pct'], 1)}% of {conc['lanes']} lanes |")
    add(f"| 峰值请求/小时 | {fmt(s['burst']['peak_requests_per_hour'], 0)} | {s['burst']['hours']:.0f} 小时中活跃 {s['burst']['active_hours']:.0f} 小时 |")
    add(f"| Top3 小时请求占比 | {fmt(s['burst']['top3_requests_share_pct'], 1)}% | 突发集中度（≤3 小时窗口时恒为 100%） |")
    add(f"| 活跃小时均请求 | {fmt(s['burst']['requests_per_active_hour'], 1)} req/h | |")
    add("")
    if s["hourly"]:
        add("### 按小时画像（UTC）")
        add("")
        add("| 小时 | 请求 | prompt tokens | 输出 tokens | 平均 running | 峰值 running | 峰值 waiting |")
        add("|---|---:|---:|---:|---:|---:|---:|")
        for row in s["hourly"]:
            add(
                f"| {row['hour']} | {row['requests']:.0f} | {row['prompt_tokens']:.0f} | {row['gen_tokens']:.0f} | "
                f"{fmt(row['avg_running'])} | {row['peak_running']:.0f} | {row['peak_waiting']:.0f} |"
            )
        add("")

    sv = s["cache_savings"]
    add("## 5. 缓存节省等效 GPU 小时")
    add("")
    add(f"- 窗口 cached tokens：{s['cached_tokens']:.0f}；实际 prefill 时间：{sv['actual_prefill_hours']:.2f} h")
    add("")
    add("| 口径 | 节省秒 | 等效 GPU 小时 |")
    add("|---|---:|---:|")
    add(f"| bench {cfg['bench_fast_tps']:.0f} tok/s | {fmt(sv['saved_prefill_seconds']['bench_fast'], 1)} s | {fmt(sv['saved_gpu_hours']['bench_fast'], 2)} h |")
    add(f"| bench {cfg['bench_slow_tps']:.0f} tok/s | {fmt(sv['saved_prefill_seconds']['bench_slow'], 1)} s | {fmt(sv['saved_gpu_hours']['bench_slow'], 2)} h |")
    add(f"| 运行期 uncached prefill 速率 | {fmt(sv['saved_prefill_seconds']['runtime_uncached'], 1)} s | {fmt(sv['saved_gpu_hours']['runtime_uncached'], 2)} h |")
    add(f"- 运行期口径节省/实际 prefill 倍数：{fmt(sv['saved_vs_actual_ratio'], 2)}×（等效 GPU 小时按引擎时间，4 卡累计卡时需×4）")
    add("")

    add("## 6. 成本（参数化；未配置不编造货币值）")
    add("")
    price_text = "未配置（仅物理量）" if cost["price_cny_per_kwh"] is None else f"{cost['price_cny_per_kwh']:g} CNY/kWh"
    amort_text = (
        "未配置（不计算折旧）" if cost["hardware_amort_cny_per_day"] is None
        else f"{cost['hardware_amort_cny_per_day']:g} CNY/天"
    )
    add(f"- PRICE_CNY_PER_KWH：{price_text}")
    add(f"- HARDWARE_AMORT_CNY_PER_DAY：{amort_text}")
    add(f"- 成本口径：{cost['cost_basis']}；仅 GPU rail 电费，不含 SoC/整机/PSU/机房 PUE")
    add("")
    add("| 指标 | 值 |")
    add("|---|---:|")
    add(f"| GPU rail 电费 | {fmt(cost['electricity_cny'], 4)} CNY |" if cost["electricity_cny"] is not None else "| GPU rail 电费 | 未配置 PRICE_CNY_PER_KWH |")
    add(f"| 硬件摊销（窗口） | {fmt(cost['amortization_cny'], 4)} CNY |" if cost["amortization_cny"] is not None else "| 硬件摊销（窗口） | 未配置 HARDWARE_AMORT_CNY_PER_DAY |")
    add(f"| 总成本（窗口） | {fmt(cost['total_cny'], 4)} CNY |" if cost["total_cny"] is not None else "| 总成本（窗口） | N/A（未配置价格参数） |")
    add(f"| 成本/1M tokens | {fmt(cost['cost_per_1m_total_tokens'], 4)} CNY/1M |" if cost["cost_per_1m_total_tokens"] is not None else "| 成本/1M tokens | N/A |")
    add(f"| 成本/1M prompt / output tokens | {fmt(cost['cost_per_1m_prompt_tokens'], 4)} / {fmt(cost['cost_per_1m_output_tokens'], 4)} CNY/1M |")
    add(f"| 成本/请求 | {fmt(cost['cost_per_request'], 6)} CNY/req |")
    add("")

    add("## 7. 成本/1M 环比")
    add("")
    if mom.get("available"):
        add(f"- 口径：{mom['basis']}；本期 {fmt(mom['current'], 4)} vs 上期 {fmt(mom['previous'], 4)}，环比 **{mom['pct']:+.1f}%**（阈值 +{cfg['mom_warn_pct']:g}% WARN）")
        add(f"- 对比窗口长度：{mom['window_seconds'] / 3600.0:.2f} h（前一个等长窗口）")
    else:
        add("- N/A：数据不足两个等长窗口，或当前未配置价格且缺少功率样本")
    add("")

    add("## 8. 口径与未覆盖项")
    add("")
    add("- **GB10 仅 GPU rail**：`nvidia-smi` power.draw 不含 SoC/内存/PSU/整机；正式 kWh/碳核算需 PDU/电表或 IPMI/RAPL。")
    add(f"- **采样节点**：sampler 仅记录 rank0 本地 GPU rail；本报告按 ×{power['nodes']} 节点线性估算，"
        "若节点功耗不同需用 `--nodes 1` 查看单节点。")
    add("- **requests_total** 含未鉴权 /health、/metrics 探针；完成请求口径使用 latency histogram count。")
    add(f"- **TTFT 口径**：平均 TTFT = time_to_first_token_seconds_sum 增量 ÷ time_to_first_token_seconds_count"
        f"（sec.ttft_n）；本次分母来源 {s['ttft_count_basis']}。旧样本缺 sec.ttft_n 时回退 lat_n。")
    add("- **遥测缺口**：相邻样本间隔超过 max_gap_seconds 视为采集缺失，不计入空闲/忙时占比与能耗积分，"
        "但跨缺口的计数器净增量仍计入 token/请求总量（若缺口内发生重启则按 counter reset 处理）。")
    add("- **bench 口径**：1M 冷 prefill 642.70s 期间有外部并发请求，仅参考值；当前样本可能包含 bench 阶段。")
    add("- **未执行/未覆盖**：满载功耗、整机 kWh、价格基线、按调用方/团队身份分摊（sampler 不读 key/身份）、自动停机/降频评估（power.limit N/A）。")
    add("- 首期需连续采集 7 天后再作为正式基线；本报告不修改任何服务配置。")
    add("")
    return "\n".join(lines)


def csv_rows(report: dict[str, Any]) -> list[dict[str, str]]:
    s = report["summary"]
    power = s["power"]
    conc = s["concurrency"]
    cost = s["cost"]
    mom = report["mom"]
    rows: list[dict[str, str]] = []

    def add(section: str, metric: str, value: Any, unit: str = "", note: str = "") -> None:
        if value is None:
            text = "N/A"
        elif isinstance(value, bool):
            text = "true" if value else "false"
        elif isinstance(value, float):
            text = f"{value:.6f}".rstrip("0").rstrip(".")
        else:
            text = str(value)
        rows.append({"section": section, "metric": metric, "value": text, "unit": unit, "note": note})

    add("meta", "status", report["status"])
    add("meta", "samples", s["samples"], "rows")
    add("meta", "span_hours", s["span_hours"], "h")
    add("meta", "first_epoch", s["first_epoch"], "epoch", epoch_to_utc(s["first_epoch"]))
    add("meta", "last_epoch", s["last_epoch"], "epoch", epoch_to_utc(s["last_epoch"]))
    add("meta", "resets", s["resets"], "", "")
    add("meta", "gap_count", s["gap_count"], "intervals", "")
    add("meta", "gap_seconds", s["gap_seconds"], "s", "")
    for key in (
        "requests", "prompt_tokens", "cached_tokens", "uncached_tokens", "generation_tokens",
        "hit_ratio_pct", "per_request_prompt", "per_request_output", "prefill_seconds",
        "decode_seconds", "latency_seconds", "ttft_seconds", "ttft_count", "avg_latency_s", "avg_ttft_s",
        "decode_tps_runtime", "prefill_tps_uncached_runtime", "prefill_tps_prompt_runtime",
        "http_ok_delta", "http_4xx_delta", "http_5xx_delta",
    ):
        add("tokens", key, s[key], "")
    add("tokens", "ttft_count_basis", s["ttft_count_basis"], "")
    for key, value in s["gpu_sec_per_1m"].items():
        add("gpu_sec_per_1m", key, value, "s/1M")
    for key in (
        "present", "nodes", "missing_intervals", "energy_total_wh", "energy_busy_wh", "energy_idle_wh",
        "avg_power_w_rank0", "avg_power_busy_w_rank0", "avg_power_idle_w_rank0",
        "idle_time_share_pct", "idle_energy_share_pct", "busy_seconds", "idle_seconds",
    ):
        add("power", key, power[key], "")
    for key, value in power["wh_per_1m"].items():
        add("power_wh_per_1m", key, value, "Wh/1M")
    for key in (
        "lanes", "avg_inflight_from_latency", "avg_lane_occupancy_pct", "avg_running_samples",
        "peak_running", "peak_running_pct", "peak_waiting", "peak_waiting_pct",
    ):
        add("concurrency", key, conc[key], "")
    for key, value in s["burst"].items():
        add("burst", key, value, "")
    for row in s["hourly"]:
        add(
            "hourly", f"{row['hour']}_requests", row["requests"], "requests",
            f"prompt={row['prompt_tokens']:.0f}; gen={row['gen_tokens']:.0f}; "
            f"avg_running={fmt(row['avg_running'])}; peak_running={row['peak_running']:.0f}",
        )
    for key, value in s["cache_savings"]["saved_gpu_hours"].items():
        add("cache_savings", f"saved_gpu_hours_{key}", value, "h")
    for key, value in s["cache_savings"]["saved_prefill_seconds"].items():
        add("cache_savings", f"saved_prefill_seconds_{key}", value, "s")
    add("cache_savings", "saved_vs_actual_ratio", s["cache_savings"]["saved_vs_actual_ratio"], "x")
    for key in (
        "price_cny_per_kwh", "hardware_amort_cny_per_day", "energy_kwh", "energy_kwh_per_day",
        "electricity_cny", "amortization_cny", "total_cny", "cost_per_1m_total_tokens",
        "cost_per_1m_prompt_tokens", "cost_per_1m_output_tokens", "cost_per_request",
    ):
        add("cost", key, cost[key], "")
    add("cost", "cost_basis", cost["cost_basis"])
    add("mom", "available", mom.get("available", False))
    add("mom", "basis", mom.get("basis"))
    add("mom", "current", mom.get("current"))
    add("mom", "previous", mom.get("previous"))
    add("mom", "pct", mom.get("pct"), "%")
    for item in report["warnings"]:
        add("warning", item["code"], item["message"], item["severity"])
    return rows


def render_csv(report: dict[str, Any]) -> str:
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=["section", "metric", "value", "unit", "note"])
    writer.writeheader()
    for row in csv_rows(report):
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
    cfg: ReportConfig | None = None,
) -> tuple[str, int, str]:
    if not paths:
        return "FAIL", 2, "FAIL check: no telemetry JSONL found"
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
        base_cfg = cfg or ReportConfig()
        window_cfg = replace(base_cfg, since=window_since, until=now, days=0.0,
                             max_gap_seconds=max_gap_seconds)
        report = compute_report(samples, window_cfg)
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


def synthetic_samples() -> list[dict[str, Any]]:
    base = 1798100000.0
    samples: list[dict[str, Any]] = []
    totals = {
        "done": 0, "prompt": 0, "cached": 0, "gen": 0,
        "lat_n": 0, "lat": 0.0, "pre": 0.0, "dec": 0.0, "ttft": 0.0,
    }
    running = 0
    power = 20.0
    for index in range(121):  # 0..7200s, 60s interval
        if index > 0:
            if index <= 60:
                # 上一小时：每分钟 1 个请求，满载（相对 1 lane）20W
                active = True
                req_n = 1
                prompt_tok = 100_000
                cached_tok = 90_000
                gen_tok = 1_500
                lat_s = 50.0
                pre_s = 10.0
                dec_s = 40.0
                ttft_s = 11.0
                power = 20.0
            else:
                # 当前小时：前 30 分钟每分钟 1 个请求（30 req/h），后 30 分钟空闲 10W
                active = index <= 90
                req_n = 1 if active else 0
                prompt_tok = 100_000 if active else 0
                cached_tok = 90_000 if active else 0
                gen_tok = 1_500 if active else 0
                lat_s = 50.0 if active else 0.0
                pre_s = 10.0 if active else 0.0
                dec_s = 40.0 if active else 0.0
                ttft_s = 11.0 if active else 0.0
                power = 20.0 if active else 10.0
            running = 1 if active else 0
            totals["done"] += req_n
            totals["lat_n"] += req_n
            totals["prompt"] += prompt_tok
            totals["cached"] += cached_tok
            totals["gen"] += gen_tok
            totals["lat"] += lat_s
            totals["pre"] += pre_s
            totals["dec"] += dec_s
            totals["ttft"] += ttft_s
        epoch = base + index * 60.0
        ts = datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00")
        samples.append({
            "ts": ts,
            "epoch": epoch,
            "req": {
                "done": totals["done"], "ok": totals["done"], "c4": 0, "c5": 0,
                "unauth": 0, "unauth_ok": 0, "unauth4": 0,
                "running": running, "waiting": 0,
            },
            "tok": {
                "prompt": totals["prompt"], "cached": totals["cached"], "gen": totals["gen"],
            },
            "sec": {
                "lat_n": totals["lat_n"], "lat": totals["lat"],
                "pre_n": totals["lat_n"], "pre": totals["pre"],
                "dec_n": totals["lat_n"], "dec": totals["dec"],
                "ttft_n": totals["lat_n"], "ttft": totals["ttft"],
            },
            "gpu": {"w": power, "util": 50 if running else 0, "n": 1},
            "host": {"mem": 28000.0, "swap": 5000.0, "psi10": 0.1, "psif10": 0.02, "load1": 1.2},
            "kv": {"count": 100, "bytes": 1000},
            "status": "PASS", "warn": [],
        })
    return samples


def synthetic_reset_samples() -> list[dict[str, Any]]:
    """4 个样本：第 3 个样本计数器整体回退（模拟引擎重启），重启后首个累计值应计入。"""
    base = 1798110000.0
    rows = (
        (10, 1000, 800, 100, 10.0, 20.0, 40.0, 8.0, 10),
        (14, 1400, 1120, 140, 14.0, 28.0, 56.0, 11.2, 14),
        (3, 300, 240, 30, 3.0, 6.0, 12.0, 2.4, 3),
        (5, 500, 400, 50, 5.0, 10.0, 20.0, 4.0, 5),
    )
    samples: list[dict[str, Any]] = []
    for index, (done, prompt, cached, gen, pre, dec, lat, ttft, ttft_n) in enumerate(rows):
        epoch = base + index * 60.0
        samples.append({
            "ts": datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00"),
            "epoch": epoch,
            "req": {
                "done": done, "ok": done, "c4": 0, "c5": 0,
                "unauth": 0, "unauth_ok": 0, "unauth4": 0,
                "running": 0, "waiting": 0,
            },
            "tok": {"prompt": prompt, "cached": cached, "gen": gen},
            "sec": {
                "lat_n": done, "lat": lat, "pre_n": done, "pre": pre,
                "dec_n": done, "dec": dec, "ttft_n": ttft_n, "ttft": ttft,
            },
            "gpu": {"w": 50.0, "util": 80, "n": 1},
            "host": {"mem": 28000.0, "swap": 5000.0, "psi10": 0.1, "psif10": 0.02, "load1": 1.2},
            "kv": {"count": 100, "bytes": 1000},
            "status": "PASS", "warn": [],
        })
    return samples


def synthetic_gap_samples(gap_seconds: float = 4419.0) -> list[dict[str, Any]]:
    """10 个活跃样本 + 4419s 缺口（计数不变）+ 10 个活跃样本，用于验证缺口不计入空闲。"""
    base = 1798120000.0
    epochs = [base + index * 60.0 for index in range(10)]
    epoch_before_gap = epochs[-1]
    epochs.extend(epoch_before_gap + gap_seconds + index * 60.0 for index in range(10))
    counters = {"done": 0, "prompt": 0, "cached": 0, "gen": 0,
                "lat": 0.0, "pre": 0.0, "dec": 0.0, "ttft": 0.0}
    samples: list[dict[str, Any]] = []
    for index, epoch in enumerate(epochs):
        if index > 0 and index != 10:
            # index==10 是缺口后首个样本，保持计数不变，使该区间在旧逻辑下被判为空闲
            counters["done"] += 1
            counters["prompt"] += 100_000
            counters["cached"] += 90_000
            counters["gen"] += 1_500
            counters["lat"] += 50.0
            counters["pre"] += 10.0
            counters["dec"] += 40.0
            counters["ttft"] += 11.0
        samples.append({
            "ts": datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00"),
            "epoch": epoch,
            "req": {
                "done": counters["done"], "ok": counters["done"], "c4": 0, "c5": 0,
                "unauth": 0, "unauth_ok": 0, "unauth4": 0,
                "running": 0, "waiting": 0,
            },
            "tok": {
                "prompt": counters["prompt"], "cached": counters["cached"], "gen": counters["gen"],
            },
            "sec": {
                "lat_n": counters["done"], "lat": counters["lat"],
                "pre_n": counters["done"], "pre": counters["pre"],
                "dec_n": counters["done"], "dec": counters["dec"],
                "ttft_n": counters["done"], "ttft": counters["ttft"],
            },
            "gpu": {"w": 20.0, "util": 50, "n": 1},
            "host": {"mem": 28000.0, "swap": 5000.0, "psi10": 0.1, "psif10": 0.02, "load1": 1.2},
            "kv": {"count": 100, "bytes": 1000},
            "status": "PASS", "warn": [],
        })
    return samples


def self_test() -> int:
    samples = synthetic_samples()
    base = 1798100000.0
    current_since = base + 3600.0
    current_until = base + 7200.0
    cfg = ReportConfig(
        lanes=16,
        nodes=1,
        price_cny_per_kwh=0.8,
        hardware_amort_cny_per_day=100.0,
        since=current_since,
        until=current_until,
        days=0.0,
    )
    report = compute_report(samples, cfg)
    s = report["summary"]
    assert s["samples"] == 61, s["samples"]
    assert abs(s["requests"] - 30.0) < 1e-6, s["requests"]
    assert abs(s["prompt_tokens"] - 3_000_000.0) < 1e-6, s["prompt_tokens"]
    assert abs(s["cached_tokens"] - 2_700_000.0) < 1e-6, s["cached_tokens"]
    assert abs(s["hit_ratio_pct"] - 90.0) < 1e-6, s["hit_ratio_pct"]
    assert abs(s["gpu_sec_per_1m"]["uncached_prefill_runtime"] - 1000.0) < 1e-6
    assert 307.0 < s["gpu_sec_per_1m"]["uncached_prefill_bench_fast"] < 307.1
    assert 613.8 < s["gpu_sec_per_1m"]["uncached_prefill_bench_slow"] < 614.0
    assert abs(s["gpu_sec_per_1m"]["cached_prefill_bench_1m"] - 0.889) < 1e-9
    assert abs(s["gpu_sec_per_1m"]["cached_prefill_bench_262k"] - 5.029) < 1e-9
    assert abs(s["gpu_sec_per_1m"]["decode_runtime"] - (30 * 40.0 / (30 * 1500.0) * 1e6)) < 1e-6
    assert abs(s["concurrency"]["avg_inflight_from_latency"] - (30 * 50.0 / 3600.0)) < 1e-6
    assert abs(s["burst"]["peak_requests_per_hour"] - 30.0) < 1e-6
    assert s["power"]["present"] is True
    assert s["power"]["energy_total_wh"] > 0
    assert s["power"]["energy_busy_wh"] > s["power"]["energy_idle_wh"]
    assert 40.0 < s["power"]["idle_time_share_pct"] < 60.0, s["power"]["idle_time_share_pct"]
    assert s["cost"]["cost_basis"] == "electricity+amortization"
    expected_amort = 100.0 * (3600.0 / 86400.0)
    expected_elec = s["cost"]["energy_kwh"] * 0.8
    assert abs(s["cost"]["amortization_cny"] - expected_amort) < 1e-6
    assert abs(s["cost"]["electricity_cny"] - expected_elec) < 1e-6
    expected_cost_per_m = (expected_amort + expected_elec) / ((3_000_000 + 30 * 1500) / 1e6)
    assert abs(s["cost"]["cost_per_1m_total_tokens"] - expected_cost_per_m) < 1e-6
    # 当前小时平均 tokens 更少 → 成本/1M 环比 >20%
    assert report["mom"]["available"] is True, report["mom"]
    assert report["mom"]["pct"] > 20.0, report["mom"]
    assert any(w["code"] == "cost_per_1m_mom_high" for w in report["warnings"]), report["warnings"]
    assert report["status"] == "WARN" and report["exit_code"] == 1

    md = render_markdown(report)
    for needle in ("单位算力成本", "GPU rail", "每 1M", "并发与突发", "缓存节省", "不含 SoC", "PRICE_CNY_PER_KWH"):
        assert needle in md, needle
    csv_text = render_csv(report)
    rows = list(csv.DictReader(io.StringIO(csv_text)))
    assert any(r["metric"] == "hit_ratio_pct" for r in rows)
    assert any(r["metric"] == "cost_per_1m_total_tokens" for r in rows)
    assert any(r["section"] == "hourly" for r in rows)

    # 未配置价格：不得编造货币值
    cfg_nomoney = ReportConfig(lanes=16, nodes=1, since=current_since, until=current_until, days=0.0)
    report_nomoney = compute_report(samples, cfg_nomoney)
    assert report_nomoney["summary"]["cost"]["total_cny"] is None
    assert report_nomoney["summary"]["cost"]["cost_per_1m_total_tokens"] is None
    md_nomoney = render_markdown(report_nomoney)
    assert "未配置" in md_nomoney
    # 未配置价格时环比退化为物理代理 GPU-rail Wh/1M
    assert report_nomoney["mom"]["basis"] == "gpu_rail_wh_per_1m_total_tokens", report_nomoney["mom"]

    # 低命中率阈值（含窗口首样本，避免被误判为计数器回退）
    low_hit = synthetic_samples()
    for row in low_hit[60:]:
        row["tok"]["cached"] = row["tok"]["prompt"] // 2
    low_cfg = ReportConfig(lanes=16, nodes=1, since=current_since, until=current_until, days=0.0)
    low_report = compute_report(low_hit, low_cfg)
    assert any(w["code"] == "hit_ratio_low" for w in low_report["warnings"]), low_report["warnings"]

    # 空闲占比阈值：无活动窗口
    idle_samples = synthetic_samples()
    for row in idle_samples[61:]:
        row["req"]["running"] = 0
        row["gpu"]["w"] = 10.0
    # 去掉当前窗口内的请求增量（保持计数器恒定）
    frozen = json.loads(json.dumps(idle_samples))
    boundary = frozen[60]
    for row in frozen[61:]:
        for section, keys in (
            ("req", ("done", "ok")),
            ("tok", ("prompt", "cached", "gen")),
            ("sec", ("lat_n", "lat", "pre_n", "pre", "dec_n", "dec", "ttft_n", "ttft")),
        ):
            for key in keys:
                row[section][key] = boundary[section][key]
    idle_report = compute_report(frozen, low_cfg)
    assert any(w["code"] == "idle_share_high" for w in idle_report["warnings"]), idle_report["warnings"]

    # 空样本 -> FAIL
    empty_report = compute_report([], ReportConfig(days=0.0))
    assert empty_report["status"] == "FAIL" and empty_report["exit_code"] == 2

    # counter 回退：重启后首个累计值计入，多指标同步回退只计 1 次 reset
    total, resets = counter_delta(
        [{"v": 10}, {"v": 14}, {"v": 3}, {"v": 5}],
        lambda row: as_float(row.get("v")),
    )
    assert abs(total - 9.0) < 1e-6 and resets == 1, (total, resets)

    reset_base = 1798110000.0
    reset_cfg = ReportConfig(lanes=16, nodes=1, since=reset_base, until=reset_base + 180.0, days=0.0)
    reset_report = compute_report(synthetic_reset_samples(), reset_cfg)
    rs = reset_report["summary"]
    assert abs(rs["requests"] - 9.0) < 1e-6, rs["requests"]          # 4 + 3 + 2
    assert abs(rs["prompt_tokens"] - 900.0) < 1e-6, rs["prompt_tokens"]
    assert abs(rs["cached_tokens"] - 720.0) < 1e-6, rs["cached_tokens"]
    assert abs(rs["generation_tokens"] - 90.0) < 1e-6, rs["generation_tokens"]
    assert abs(rs["avg_latency_s"] - 4.0) < 1e-6, rs["avg_latency_s"]
    assert rs["resets"] == 1, rs["resets"]                           # 多个同步回退指标不重复计数
    assert any(w["code"] == "counter_reset" for w in reset_report["warnings"]), reset_report["warnings"]

    # TTFT：使用 sec.ttft_n 作分母；旧样本缺 ttft_n 时回退 lat_n
    ttft_samples = synthetic_reset_samples()
    for row, ttft_n in zip(ttft_samples, (5, 9, 2, 4)):
        row["sec"]["ttft_n"] = ttft_n
    ttft_report = compute_report(ttft_samples, reset_cfg)
    ts = ttft_report["summary"]
    assert ts["ttft_count"] == 8.0, ts["ttft_count"]              # 4 + 2 + 2
    assert ts["ttft_count_basis"] == "sec.ttft_n", ts["ttft_count_basis"]
    assert abs(ts["avg_ttft_s"] - 7.2 / 8.0) < 1e-6, ts["avg_ttft_s"]
    fallback_samples = synthetic_reset_samples()
    for row in fallback_samples:
        row["sec"].pop("ttft_n", None)
    fallback_report = compute_report(fallback_samples, reset_cfg)
    fs = fallback_report["summary"]
    assert fs["ttft_count_basis"] == "sec.lat_n_fallback", fs["ttft_count_basis"]
    assert abs(fs["avg_ttft_s"] - 0.8) < 1e-6, fs["avg_ttft_s"]

    # 遥测缺口：4419s 缺口不计入空闲时间/空闲能耗，并产生 telemetry_gap 告警
    gap_base = 1798120000.0
    gap_samples = synthetic_gap_samples()
    gap_end = gap_samples[-1]["epoch"]
    gap_cfg = ReportConfig(lanes=16, nodes=1, since=gap_base, until=gap_end, days=0.0)
    gap_report = compute_report(gap_samples, gap_cfg)
    gs = gap_report["summary"]
    assert gs["gap_count"] == 1 and abs(gs["gap_seconds"] - 4419.0) < 1e-6, gs["gap_seconds"]
    assert abs(gs["max_gap_seconds_observed"] - 4419.0) < 1e-6
    assert abs(gs["covered_seconds"] - 1080.0) < 1e-6, gs["covered_seconds"]
    assert gs["power"]["idle_seconds"] == 0.0, gs["power"]["idle_seconds"]
    assert gs["power"]["energy_idle_wh"] == 0.0, gs["power"]["energy_idle_wh"]
    assert abs(gs["power"]["energy_total_wh"] - 6.0) < 1e-6, gs["power"]["energy_total_wh"]
    assert gs["power"]["idle_time_share_pct"] == 0.0, gs["power"]["idle_time_share_pct"]
    assert abs(gs["requests"] - 18.0) < 1e-6, gs["requests"]
    gap_codes = {w["code"] for w in gap_report["warnings"]}
    assert "telemetry_gap" in gap_codes and "idle_share_high" not in gap_codes, gap_codes
    # 对照：若禁用缺口检测（阈值大于缺口），该区间会被当作空闲并触发 idle_share_high
    contaminated_cfg = ReportConfig(
        lanes=16, nodes=1, since=gap_base, until=gap_end, days=0.0, max_gap_seconds=10_000.0,
    )
    contaminated = compute_report(gap_samples, contaminated_cfg)
    assert contaminated["summary"]["power"]["idle_seconds"] == 4419.0
    assert any(w["code"] == "idle_share_high" for w in contaminated["warnings"]), contaminated["warnings"]

    # 非法 --since/--until -> ValueError（CLI 捕获后输出 FAIL 并返回 2）
    assert parse_time_arg(None) is None
    for bad in ("bogus", "2026-13-99"):
        try:
            parse_time_arg(bad)
            raise AssertionError(f"expected ValueError for {bad}")
        except ValueError:
            pass

    # 检查模式
    with tempfile.TemporaryDirectory(prefix="dsv41-unit-cost-test.") as tmp:
        path = Path(tmp) / "20261224.jsonl"
        path.write_text("\n".join(json.dumps(r) for r in samples) + "\n", encoding="utf-8")
        os.utime(path, (base, base))
        loaded, errors = load_samples([path])
        assert not errors and len(loaded) == 121
        status, code, msg = check_latest([path], 10.0, base + 7200.0 + 60.0)
        assert status == "PASS" and code == 0, msg
        status, code, msg = check_latest([path], 10.0, base + 7200.0 + 3600.0)
        assert status == "WARN" and code == 1, msg
        status, code, msg = check_latest([], 10.0, base)
        assert status == "FAIL" and code == 2, msg
        # explicit --since/--until skips the --days mtime pre-filter
        old = Path(tmp) / "20261130.jsonl"
        old.write_text(json.dumps(samples[0]) + "\n", encoding="utf-8")
        os.utime(old, (base - 30 * 86400, base - 30 * 86400))
        assert len(discover_paths(Path(tmp), [], 7.0)) == 1
        assert len(discover_paths(Path(tmp), [], None)) == 2

        # --check 缺口检测：最新样本新鲜但窗口内存在 4419s 缺口 -> WARN
        gap_path = Path(tmp) / "gap.jsonl"
        gap_path.write_text("\n".join(json.dumps(r) for r in gap_samples) + "\n", encoding="utf-8")
        status, code, msg = check_latest(
            [gap_path], 10.0, gap_end + 60.0, max_gap_seconds=120.0, gap_check_hours=24.0,
        )
        assert status == "WARN" and code == 1 and "gap" in msg.lower(), msg

        # --check 阈值检测：全历史低命中率且无 reset/缺口 -> WARN（threshold）
        low_check = synthetic_samples()
        for row in low_check:
            row["tok"]["cached"] = row["tok"]["prompt"] // 2
        low_path = Path(tmp) / "lowhit.jsonl"
        low_path.write_text("\n".join(json.dumps(r) for r in low_check) + "\n", encoding="utf-8")
        low_end = low_check[-1]["epoch"]
        status, code, msg = check_latest([low_path], 10.0, low_end + 60.0)
        assert status == "WARN" and code == 1 and "hit_ratio_low" in msg, msg

    print("PASS self-test: unit cost math, bench/runtime dual calibers, power, concurrency, "
          "cost/month-over-month, counter reset, TTFT denominator, telemetry gaps and threshold checks verified")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="route-a unit compute cost report (read-only)")
    parser.add_argument("--dir", default=os.environ.get("COST_TELEMETRY_DIR", DEFAULT_TELEMETRY_DIR))
    parser.add_argument("--file", action="append", default=[])
    parser.add_argument("--since", default=None)
    parser.add_argument("--until", default=None)
    parser.add_argument("--days", type=float, default=DEFAULT_DAYS, help="默认 7 天；0=全部")
    parser.add_argument("--lanes", type=int, default=DEFAULT_LANES)
    parser.add_argument("--nodes", type=int, default=DEFAULT_NODES,
                        help="GPU rail 节点数估算（sampler 仅记录 rank0 本地；默认 4）")
    parser.add_argument("--price-cny-per-kwh", type=float,
                        default=as_float(os.environ.get("PRICE_CNY_PER_KWH")))
    parser.add_argument("--hardware-amort-cny-per-day", type=float,
                        default=as_float(os.environ.get("HARDWARE_AMORT_CNY_PER_DAY")))
    parser.add_argument("--bench-fast-tps", type=float, default=DEFAULT_BENCH_FAST_TPS)
    parser.add_argument("--bench-slow-tps", type=float, default=DEFAULT_BENCH_SLOW_TPS)
    parser.add_argument("--bench-decode-tps", type=float, default=DEFAULT_BENCH_DECODE_TPS)
    parser.add_argument("--hit-warn-pct", type=float, default=DEFAULT_HIT_WARN_PCT)
    parser.add_argument("--mom-warn-pct", type=float, default=DEFAULT_MOM_WARN_PCT)
    parser.add_argument("--idle-warn-pct", type=float, default=DEFAULT_IDLE_WARN_PCT)
    parser.add_argument("--max-gap-seconds", type=float, default=DEFAULT_MAX_GAP_SECONDS,
                        help="相邻样本间隔超过该值视为遥测缺口（不计入忙闲/能耗积分；<=0 禁用）")
    parser.add_argument("--gap-check-hours", type=float, default=DEFAULT_GAP_CHECK_HOURS,
                        help="--check 模式的缺口/阈值扫描窗口（小时）")
    parser.add_argument("--format", choices=["md", "csv", "json"], default="md")
    parser.add_argument("--output", default=None)
    parser.add_argument("--csv-output", default=None)
    parser.add_argument("--check", action="store_true", help="检查遥测目录/最新样本新鲜度")
    parser.add_argument("--stale-minutes", type=float, default=DEFAULT_STALE_MINUTES)
    parser.add_argument("--now", type=float, default=None, help="check 模式下的当前 epoch（测试用）")
    parser.add_argument("--self-test", action="store_true")
    return parser


def parse_time_arg(value: str | None) -> float | None:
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

    days = None if args.days <= 0 else args.days
    if args.check:
        paths = discover_paths(Path(args.dir), args.file, days)
        check_cfg = ReportConfig(
            lanes=args.lanes,
            nodes=args.nodes,
            price_cny_per_kwh=args.price_cny_per_kwh,
            hardware_amort_cny_per_day=args.hardware_amort_cny_per_day,
            bench_fast_tps=args.bench_fast_tps,
            bench_slow_tps=args.bench_slow_tps,
            bench_decode_tps=args.bench_decode_tps,
            hit_warn_pct=args.hit_warn_pct,
            mom_warn_pct=args.mom_warn_pct,
            idle_warn_pct=args.idle_warn_pct,
            max_gap_seconds=args.max_gap_seconds,
        )
        status, code, message = check_latest(
            paths, args.stale_minutes, args.now,
            max_gap_seconds=args.max_gap_seconds,
            gap_check_hours=args.gap_check_hours,
            cfg=check_cfg,
        )
        print(message)
        return code

    try:
        since = parse_time_arg(args.since)
        until = parse_time_arg(args.until)
    except ValueError as exc:
        print(f"FAIL {exc}", file=sys.stderr)
        return 2
    explicit_window = since is not None or until is not None
    paths = discover_paths(Path(args.dir), args.file, None if explicit_window else days)
    samples, errors = load_samples(paths)
    cfg = ReportConfig(
        lanes=args.lanes,
        nodes=args.nodes,
        price_cny_per_kwh=args.price_cny_per_kwh,
        hardware_amort_cny_per_day=args.hardware_amort_cny_per_day,
        bench_fast_tps=args.bench_fast_tps,
        bench_slow_tps=args.bench_slow_tps,
        bench_decode_tps=args.bench_decode_tps,
        hit_warn_pct=args.hit_warn_pct,
        mom_warn_pct=args.mom_warn_pct,
        idle_warn_pct=args.idle_warn_pct,
        max_gap_seconds=args.max_gap_seconds,
        since=since,
        until=until,
        days=days,
    )
    report = compute_report(samples, cfg, errors=errors)
    if not filter_samples(samples, since, until, days):
        report["warnings"] = [
            {"code": "no_samples", "severity": "FAIL",
             "message": f"未找到可用样本（dir={args.dir}, files={len(paths)}）"}
        ]
        report["status"], report["exit_code"] = "FAIL", 2

    if args.format == "md":
        text = render_markdown(report)
    elif args.format == "csv":
        text = render_csv(report)
    else:
        text = json.dumps(report, ensure_ascii=False, indent=2)

    try:
        if args.output:
            write_text_safely(Path(args.output), text)
            print(f"STATUS={report['status']} (exit={report['exit_code']})", file=sys.stderr)
        else:
            sys.stdout.write(text)
            if not text.endswith("\n"):
                sys.stdout.write("\n")
        if args.csv_output:
            write_text_safely(Path(args.csv_output), render_csv(report))
    except OSError as exc:
        print(f"FAIL cannot write report output: {exc}", file=sys.stderr)
        return 2
    return int(report["exit_code"])


if __name__ == "__main__":
    sys.exit(main())
