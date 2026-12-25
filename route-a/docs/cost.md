# 单位算力成本与能效基线（cost / unit economics）

覆盖 `cost-ops-unit-economics`：60s 只读采样 + 周报（tokens/GPU-hour、GPU-rail Wh/1M tokens、并发/突发画像、缓存节省等效 GPU 小时）。所有采集只读、不影响服务，不记录 prompt 文本、API key 或客户端身份。

> **限制声明（必须同时阅读）**：DGX Spark GB10 只有 **GPU rail** 功率/利用率读数（`nvidia-smi power.draw`；power limit 为 N/A，**没有 SoC/整机/PSU 传感器**），且采样器仅在 rank0 本地 GPU 采样、按 `--nodes 4` 外推聚合。因此本文所有 Wh/1M tokens 与空闲功耗均为 **GPU-rail 物理量下限**，不代表整机功耗；满载功耗、整机 kWh 与电价基线尚未实测。未配置价格/折旧参数时不输出任何货币值。

---

## 1. 组件

| 组件 | 位置 | 触发 | 写范围 |
|---|---|---|---|
| 成本采样器 | `ops/dsv41-cost-sampler.sh`（`dsv41-cost-sampler.service`）+ `dsv41-cost-sampler.timer` | 每 **60s**（`OnActiveSec=2min`、`OnUnitActiveSec=60s`，`AccuracySec=5s`，`Persistent=true`） | `state/cost-telemetry/YYYYMMDD.jsonl`（自身目录） |
| 周报包装 | `ops/dsv41-unit-cost-report.sh` → `tools/unit_cost_report.py` | 按需只读 | 仅 `--output` 指定路径（临时文件 + 原子替换） |

### 1.1 采样器（`ops/dsv41-cost-sampler.sh`）

- 每行追加一条 JSONL，单行 <1 KB、日增 <1 MB，保留 `KEEP_DAYS=90` 天；追加失败按写入前字节数 truncate 回滚，写失败不影响 `dsv41-route-a.service`。
- 字段：
  - 时间戳（ISO + epoch）；
  - `/metrics`：`requests_total` 聚合、`prompt_tokens_total` / `prompt_tokens_cached_total` / `generation_tokens_total`、latency/prefill/decode/ttft 直方图 count+sum、`requests_running`/`requests_waiting`；
  - `nvidia-smi`：GPU rail `power.draw`（W）与 `utilization.gpu`（%）——仅 rank0 本地 GPU，仅 GPU rail；
  - `MemAvailable` / Swap / PSI memory some10+full10 / load1；
  - kvcache `.tfsnap` 文件数与字节。
- 模式：`--once`（timer）、`--check`（采集/解析校验，只读不写）、`--self-test`（mktemp 临时目录 fixture）、`--fixture DIR`（离线输入 `metrics.txt`/`gpu.txt`/`tfsnap.txt`/`meminfo/...`）。
- 环境覆盖：`COST_TELEMETRY_DIR`、`METRICS_URL`、`NVIDIA_SMI_BIN`、`KVCACHE_DIR`、`KEEP_DAYS` 等（见脚本头部）。
- 输出 `PASS/WARN/FAIL`，退出码 `0/1/2`。

### 1.2 报表（`ops/dsv41-unit-cost-report.sh` / `tools/unit_cost_report.py`）

```bash
# 最近 7 天 Markdown / CSV / JSON
/root/route-a-1214/ops/dsv41-unit-cost-report.sh --days 7 --format md
/root/route-a-1214/ops/dsv41-unit-cost-report.sh --days 7 --format json --output /tmp/unit-cost.json
# 遥测目录/最新样本新鲜度检查（默认 stale 10 分钟）
/root/route-a-1214/ops/dsv41-unit-cost-report.sh --check
# 自测（临时 fixture，含 dummy 价格参数公式验证）
python3 /root/route-a-1214/tools/unit_cost_report.py --self-test
```

参数：`--dir`（默认 `state/cost-telemetry`）、`--file`、`--since`/`--until`/`--days`（默认 7；**显式提供 `--since`/`--until` 时跳过 `--days` 的 mtime 文件预筛，仅按时间窗口过滤**）、`--nodes 4`、`--lanes 16`、`--format md|csv|json`、`--output`、`--csv-output`、`--price-cny-per-kwh`、`--hardware-amort-cny-per-day`、`--bench-fast-tps 3257`、`--bench-slow-tps 1629`、`--bench-decode-tps 149.1`、`--hit-warn-pct 85`、`--mom-warn-pct 20`、`--idle-warn-pct 80`、`--stale-minutes 10`、`--max-gap-seconds 120`、`--gap-check-hours 24`、`--check`。

输出内容：

- 请求量、prompt/输出 tokens、缓存命中率（完成请求用 latency count 口径）；
- 每 1M cached/uncached prompt token 的 prefill/decode GPU 秒（bench 3,257/1,629 tok/s 与运行期 `prefill_time` 双口径）；
- **GPU-rail Wh/1M tokens**（空闲/忙分开）；
- 平均/峰值并发 vs 16 lanes（平均 lanes 占用率字段为 `avg_lane_occupancy_pct`，按延迟推算在途并发 ÷ lanes）、按小时突发画像（小时桶统一按 UTC 展示，与报告窗口 UTC 口径一致）；
- 缓存节省等效 GPU 小时；
- 可选货币化：仅当提供 `PRICE_CNY_PER_KWH` / `HARDWARE_AMORT_CNY_PER_DAY`（或同名参数）时输出；否则只输出物理量，不编造货币值；
- 阈值告警：命中率 <85%、成本/1M 环比 >20%、空闲占比 >80%、最新样本超过 10 分钟（check 模式）、**遥测缺口** `telemetry_gap`（相邻样本间隔 > `--max-gap-seconds`，默认 120s）。
- **口径修复（第二轮复审 cost-ops-1/2/3）**：
  - `counter_delta` 在计数器回退时把重启后首个累计值计入窗口总量（`total += value`），多指标同步回退按事件并集计 1 次 reset（不再对 `req.done`/`sec.lat_n` 等重复求和）；summary 保留 `counter_reset` 告警与真实 reset 次数。
  - 遥测缺口区间（`dt > --max-gap-seconds`）**不参与忙闲时长/梯形功率积分**（避免把 4419s 缺口当成空闲），新增 summary 字段 `gaps`/`gap_count`/`gap_seconds`/`max_gap_seconds_observed`/`covered_seconds`，`kwh_per_day` 按有采样覆盖时长折算；`--check` 同时扫描最近 `--gap-check-hours` 窗口的缺口与阈值。
  - 平均 TTFT 改用 `sec.ttft_n` 作分母（`ttft_s_delta / ttft_n_delta`），旧 JSONL 无该字段时回退 latency count 并在 `ttft_count_basis` 标记 `sec.lat_n_fallback`；summary 新增 `ttft_count`。

退出码：`0=PASS`、`1=WARN`、`2=FAIL`。

---

## 2. 2026-12-24 基线（证据窗口 6h11m）

| 指标 | 基线值 | 说明 |
|---|---:|---|
| 完成请求 / 采样时长 | 445 / 6h11m | 来自 Value Plan `cost-ops-unit-economics` 证据窗口 |
| prompt tokens | 71.87M（90.85% cached） | `/metrics` 差值 |
| output tokens | 0.27M | |
| 1M uncached prompt prefill GPU 时间 | ≈307 s（按 262K 实测 3,257 tok/s） | 单流等效 |
| 1M cached 重发 TTFT | 1.54–2.21 s | 约 140–300× 时间差 |
| 缓存节省 | 约 18.4h 聚合 prefill（或 5.6h 单流等价）/ 6.3h 服务时间 | 由 90.85% 命中、65.29M cached tokens 推算 |
| 平均并发 / 峰值 | ≈0.78 / 16 lanes（4.9%）；91% 请求集中在 3h 突发；峰值 219 req/h | 支撑“不扩容/按需扩容”决策 |
| 空闲 GPU rail 功耗 | 4 节点约 4×9.2 W ≈ 37 W（≈0.88 kWh/天） | **仅 GPU rail**，不含 SoC/整机/PSU |

> 结论口径：当前证据足以说明缓存 ROI 与低平均并发，**不足以**做整机能效或电费结算；任何货币化必须在提供价格与折旧参数后按公式重算，并注明参数来源。

---

## 3. 验证与未运行项

已运行（只读/临时 fixture，不改线上）：`python -m py_compile tools/unit_cost_report.py`（RC=0）；`bash ops/dsv41-cost-sampler.sh --self-test`（PASS，RC=0，日志 `.gate-logs/cost-sampler-selftest.log`）；`bash ops/dsv41-unit-cost-report.sh --self-test`（PASS，RC=0，日志 `.gate-logs/unit-cost-report-selftest.log`，含 dummy 价格公式、非法 `--since` FAIL/2 与写输出失败 FAIL/2 校验）；`python tools/unit_cost_report.py --self-test`（PASS，RC=0）。`tools/docs-check.sh`、`tools/client-compat-smoke.py --dry-run` 另行通过。第二轮复审后复跑：`unit_cost_report.py --self-test`、`route-a-cache-report.py --self-test`、`ops/dsv41-unit-cost-report.sh --self-test` 均 PASS（新增 counter 回退/多指标 reset 去重、4419s 缺口剔除、TTFT `sec.ttft_n`、70/85 阈值边界夹具；日志 `.gate-logs/cost-fix-20261225-selftests.log`、`cost-fix-20261225-py-compile.log`、`cost-fix-20261225-unit-cost-wrapper.log`）。

线上验收（2026-12-25，PASS）：

1. `ops/dsv41-cost-sampler.sh --check` PASS（rc=0）；`--once` PASS（rc=0）：`done=24 prompt=1570 cached=0 gen=289 gpu_rail=9.05W/0% mem_avail=29576.8MiB kv=210/41915653280B warn=[]`。
2. `state/cost-telemetry/20261225.jsonl` 10 行合法 JSON（字段 `ts/epoch/req/tok/sec/gpu{scope=rank0_gpu_rail,w,util}/host/kv/status/warn`；无 key/prompt 文本）。
3. `ops/dsv41-unit-cost-report.sh` 可运行并输出物理量（23 completed requests、prompt 1562/cached 0、平均延迟 0.34s、TTFT 0.17s、GPU-rail 平均 9.03W、0.867 kWh/day 口径；重启后缓存计数从 0 起步导致命中率 0% WARN 属预期）。
4. `dsv41-cost-sampler.timer` enabled+active（60s）；采样/报表只读，无写生产文件。

后续观测（**尚未完成**）：

1. 连续 7 天运行 `dsv41-cost-sampler.sh`；任取两个时间点核对 JSONL 中 `prompt_tokens_total`/`requests` 差值与 `/metrics` 计数差一致（误差 0），确认文件总量 <10 MB。
2. 用真实 7 天数据复现基线（445 完成、71.87M prompt、90.85% cached、0.78 平均并发、峰值 219 req/h、1M uncached vs cached 时间差）并与 `sar -u`、`nvidia-smi` 手采值对比。
3. 报告附带未覆盖项：SoC/整机/PSU 功耗、满载功耗、整机 kWh、价格基线——均 **not measured**（未配置价格/折旧参数时不输出任何货币值）；不得在结论中当成已知。
