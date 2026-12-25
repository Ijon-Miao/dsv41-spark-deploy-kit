# Prompt 缓存容量、ROI 账本与内存预算（prompt-cache）

覆盖 `perf-prompt-cache-budget`（RAM prompt cache 预算 0.5 → 2 GiB）与 `cost-ops-prompt-cache-roi`（把快照当容量资产经营：7 天召回 ROI 账本、保留/写放大策略与小步 RAM 试验）。所有采样/报表均为只读，不读取 prompt 文本、API key 或客户端身份。

---

## 1. 两级缓存与当前配置

| 层级 | 位置/参数 | 当前 route-a 值 | 说明 |
|---|---|---|---|
| RAM prompt states | `--prompt-cache-gib`（`scripts/config.sh` 的 `PROMPT_CACHE_GIB`） | **`2` GiB**（`DEFAULT_PROMPT_CACHE_GIB=2`，`MIN=0.5`，`MAX=8`，强制 0.5 GiB 步长；`start.sh` 的 `prepare_launch_arguments` 里 `serve_args+=(--prompt-cache-gib "$PROMPT_CACHE_GIB")` 显式传入，可用 `grep -n 'prompt-cache-gib' start.sh` 定位） | 引擎未显式传该 flag 时默认 0.5 GiB；route-a 配置为 2 GiB；状态按约 6.4 MiB/state 计约 316 个（0.5 GiB 约 79 个，503 MiB/512 MiB 无 spare）；**per-rank** +约 1.5 GiB 统一内存（leader 与 follower 每状态均分配，4 台 Spark 合计约 +6 GiB；build-33 实测启动 room 13.9 GiB（13.6–15.0 GiB，随统一内存宿主机占用波动）的约 10–11%/节点） |
| NVMe 持久化快照 | `TF_DS_PROMPT_DISK_DIR=/var/lib/tensorfold/kvcache`、`TF_DS_PROMPT_DISK_GIB=200`、`TF_DS_PROMPT_DISK_TAG=route-a-1214unc-842f75fc-20261224` | 每 rank **200 GiB** 配额，4 rank 各自 `rank<r>/`（0700），`.tfsnap` 文件 0600；宿主机 `/root/route-a-1214/kvcache` 读写挂载 | **权重/量化/kit 变更必须更换 `TF_DS_PROMPT_DISK_TAG`**（TAG 是 snapshot build key 的一部分）；**引擎二进制变更**的兼容边界由模型常量 `snapshot_engine_version`（`families/dsv41/model.zig`，当前 `route-a-poc-v2`，参与 build key）决定——该常量与保存布局（`snapCopy`/`extentSegments`）兼容时 engine-only 发布可沿用同一 TAG（build-33 多次 engine-only 发布即如此）；若改动保存布局/格式常量，必须同步升级 `snapshot_engine_version` 或更换 TAG，且发布链路会记录并校验该常量（不一致拒绝）。v4 hello 校验四节点 quota 一致；启动扫描日志 `dsv41 prompt disk: rank 0 N snapshot(s), X MiB of 204800 MiB ...` |

相关 serve flag（均属于 `cli.zig` flags 表，`/v1/capabilities.serve.flags` 可见）：`--prompt-cache-gib`、`--prompt-cache-over-cap`、`--snapshot-dir`（native 仅支持 `none`）、`--max-snapshots`（native 仅支持 `0`）、`--learn`/`--learn-dir`/`--learn-gib`。

`PROMPT_CACHE_GIB` 环境变量/`local.sh` 可覆盖，`config.sh` 强制 0.5–8 的 GiB 数且必须为 0.5 的整数倍（`require_gib_range`，如 `2.25` 被拒绝）；`start.sh` 启动参数只认该范围。`scripts/test-config-budget.sh` 自测覆盖默认 2、覆盖 0.5、越界/步长/非数值拒绝与 `start.sh` 传参断言。**回退/小步试验以 0.5 GiB 为步长**：`2 → 1 → 0.5`（或试验 `2 → 4`），必须在维护窗口执行并回读启动日志 memory summary 与 `free -m`；CUDA 路径没有对 `--prompt-cache-over-cap`/CUDA room 做显式上限钳制，4–8 GiB 属受控试验区，须 4 节点内存核对与 A/B 数据后再改。

**变更前备份与 SHA-256（`scripts/local.sh` / `start.sh`）**：

```bash
ts=$(date -u +%Y%m%dT%H%M%SZ); mkdir -p /root/route-a-1214/state/backups/cache-$ts
cp -a /root/route-a-1214/scripts/local.sh /root/route-a-1214/start.sh /root/route-a-1214/state/backups/cache-$ts/
(cd /root/route-a-1214 && sha256sum scripts/local.sh start.sh) | tee /root/route-a-1214/state/backups/cache-$ts/SHA256SUMS
# 修改 PROMPT_CACHE_GIB 后复算并比对；恢复时从备份目录拷回并运行 scripts/drift-check.sh
```

---

## 2. 快照写入与召回口径（账本分子/分母必须一致）

### 2.1 写入（write）

- 请求完成且 prompt cache 状态保留后，每个 rank 各写一份快照到 `kvcache/rank<r>/<sha>.tfsnap`；挂载点内 `/var/lib/tensorfold/kvcache`。
- 实测规模：
  - 6,514 prompt tokens 请求：4 rank 各 `12,153,296 B`（约 1.86 KB/token）；
  - 1,046,991 prompt tokens 请求：`943fa3f9...tfsnap` 每 rank `938,095,056 B`（约 **896 B/token**，`tools/route-a-cache-report.py` 默认 `DEFAULT_BYTES_PER_TOKEN=896`）。
- 保留策略：每 rank 配额 200 GiB；按当前观测增长速率（Value Plan 记录 2.3–8.4 GiB/h）到 80% 告警线（160 GiB）约 **15–56h**，按 6h 窗口均速估算到 200 GiB 约 34h（峰值约 13h）。到配额后按 LRU/淘汰策略回收，需关注写放大与满配额抖动。

### 2.2 召回（recall）

- 重启恢复：启动扫描 `kvcache`，日志 `rank 0 1 snapshot(s), 11 MiB of 204800 MiB`；重放同一请求时异步恢复：
  - `dsv41 prompt disk: restoring 6144 tokens asynchronously into slot 0`
  - `prompt cache: 6514 tokens, resumed at 6144, kept 0; ... hits 1, misses 1, ... recalled 1, recall_failed 0`
  - `/metrics` `tensorfold:prompt_tokens_cached_total 6144`；响应 `usage.prompt_tokens_details.cached_tokens=6144`。
- 实测收益（BENCH-COMPARE-20261224 §3.2）：
  - 1M prompt 冷 prefill **642.70 s**（含并发干扰，参考值）；同 prompt 重发 **TTFT 2.21 s**（prefill 0.93 s，`cached_tokens=1,046,528`，命中 99.96%）；
  - 262K prompt 重发 TTFT 1.54 s（cached 260,096 / 262,150 = 99.2%）；30K 重发 TTFT 1.07 s（93.7%）。
- 命中率口径：`cached_tokens / prompt_tokens`（聚合用 `/metrics` 的 `prompt_tokens_cached_total / prompt_tokens_total`）；报表按历史 JSONL 的计数差值计算，避免把 `/health` 等请求混入（见 `docs/observability.md` 的 `requests_total` 口径说明）。`recalled`/`recall_failed` 来自 `docker logs` 的 `prompt cache:` 行。

### 2.3 基线数字（2026-12-24，6h11m 采样窗口）

| 指标 | 基线值 | 备注 |
|---|---:|---|
| 完成请求 / prompt tokens | 445 / 71.87M | 另有 0.27M output |
| 命中率 | **90.85%** | 等价避免 65.29M prompt tokens 重算 |
| 避免的 prefill 时间 | 约 18.4h 聚合（实测 988.6 tok/s）；或 5.6h 单流等价（bench 262K 3,257 tok/s） | 相当于每 6.3h 服务时间 |
| 每 +1pp 命中率 | 约 **0.72M** prompt tokens（同等流量） | ≈ 221 s（bench 3,257 tok/s）或 727 s（聚合 988.6 tok/s） |
| kvcache 快照 | 采样时 176 文件 / 31.1 GiB；21:13 存储巡检 180 文件 / 31.36 GiB/rank（15.7% of 200 GiB） | 见 `docs/storage-lifecycle.md` §1 |
| disk restoring 事件 | 4 次 | 启动/重放时异步恢复 |

> 目标：在不牺牲长 prompt 重放的前提下，用 7 天数据确认并削减无效写入 30–50%（保留/写放大策略）；是否放大 RAM 缓存需 A/B 验证，不得仅凭估算扩大统一内存占用。

---

## 3. 采集与报表工具

### 3.1 历史采集（`ops/dsv41-prompt-cache-history.sh`）

- 触发：`dsv41-prompt-cache-history.timer` 每 **5 分钟**（`OnActiveSec=3min`、`OnUnitActiveSec=5min`，`AccuracySec=30s`，`Persistent=true`）→ `ops/dsv41-prompt-cache-history.sh --once`。
- 输出：`state/cache-history/YYYYMMDD.jsonl`（默认 `CACHE_HISTORY_DIR=/root/route-a-1214/state/cache-history`；每行 <1 KB，保留 `KEEP_DAYS=30` 天；追加失败按写入前字节数 truncate 回滚，不影响服务）。
- 采集字段（只读）：`/metrics` 的请求/token/cache 计数与延迟、`kvcache` 的 `.tfsnap` 数量/字节（`find -printf '%s %T@'`）、`docker logs` 中 `prompt cache:` 与 `prompt disk: restoring/failed` 行、`/proc` 的 `MemAvailable`/Swap/PSI/load。
- 模式：`--once`（timer）、`--check`（只读校验，不写）、`--self-test`（mktemp fixture 自测）、`--fixture DIR`。输出 `PASS/WARN/FAIL`，退出码 `0/1/2`。
- 环境覆盖：`CACHE_HISTORY_DIR`、`METRICS_URL`、`CONTAINER_NAME`、`KVCACHE_DIR`、`PROMPT_DISK_GIB`、`KEEP_DAYS`、`HTTP_TIMEOUT`、`LOG_LOOKBACK_SECONDS`、`DOCKER_BIN`、`PROC_DIR`、`KVCACHE_WARN_PCT`、`KVCACHE_FAIL_PCT`。
- **修复记录（2026-12-25）**：旧版本第 537 行以 `2>/dev/null` 丢弃 `docker logs` 的 stderr（`"${docker_cmd[@]}" 2>/dev/null | run_log_awk`），而引擎日志（含 `prompt cache:` 摘要行）全部写到 stderr，导致摘要无法被采集（`cache_states=0 held=0/0MiB warn=[no_cache_summary]`，JSONL `cache.known=0`/`budget_mib=0`）。现已改为合并 `docker logs` 的 stdout+stderr（`2>&1 | run_log_awk`）后解析；修复版 `--check` 线上只读复验：`rc=0`、`hit=99.85% prompt=10802512 cached=10786816 kv=211 files/39.07GiB (19.53% of 200GiB) cache_states=3 held=19/2048MiB evicted=0 restoring=0/0 failed=0 warn=[]`（证据 `.gate-logs/cache-history-check-fixed.log`）。发布安装后再执行 `--once` 写入 `cache.known=1`/`budget_mib=2048` 的 JSONL 样本（复验见 §4.2）。

### 3.2 ROI 报表（`tools/route-a-cache-report.py`）

```bash
# 最近 7 天 Markdown / CSV / JSON
python3 /root/route-a-1214/tools/route-a-cache-report.py --days 7 --format md
python3 /root/route-a-1214/tools/route-a-cache-report.py --since 2026-12-24T00:00:00Z --format json --output /tmp/cache-roi.json
# 新鲜度/缺口/阈值校验（只读不写）
python3 /root/route-a-1214/tools/route-a-cache-report.py --check
# 自测（临时 fixture）
python3 /root/route-a-1214/tools/route-a-cache-report.py --self-test
```

- 输入：`--dir`（默认 `state/cache-history`）、`--file`（可重复）、`--since`/`--until`/`--days`；参数化 `--prompt-disk-gib 200`、`--prompt-cache-gib 2`、`--hit-warn-pct 85`、`--kvcache-warn-pct 70`、`--kvcache-fail-pct 85`、`--eta-warn-hours 24`、`--bench-fast-tps 3257`、`--bench-slow-tps 1629`、`--bytes-per-token 896`、`--max-gap-seconds 600`（采集器 timer 间隔 5min，2× 间隔视为缺口）、`--gap-check-hours 24`、`--stale-minutes 15`、`--now`（测试用 epoch）。
- 输出：命中率、每请求 prompt、RAM states/evicted、快照数/字节与小时增量、disk restoring 次数/tokens、每 GiB 快照换回的 prefill 秒数、到 140 GiB（70% WARN 阈值）/200 GiB（配额）的 ETA（采样窗口 avg/recent/peak 与文件时间口径 `to_warn_file/to_quota_file`），以及“保留 / 降配 / 调大 RAM 缓存”三选项收益-风险表；Markdown §3 含“文件时间口径增量”与文件时间 ETA 行，CSV 含 `eta.file_rate_gib_h`/`file_time_span_hours`/`to_warn_file_*`/`to_quota_file_*`，JSON 顶层 `thresholds` 记录 `kvcache_warn_pct`/`kvcache_fail_pct` 等阈值；`kv.newest<=0`（空 kvcache 哨兵）在文件时间估算中被忽略。退出码 `0=PASS`、`1=WARN`、`2=FAIL`（命中率 <85%、kvcache ≥70%/85%、ETA <24h 等触发 WARN/FAIL）。fixture 基线复现输出见 `.gate-logs/cache-report-baseline.log`（90.85% 等基线数字；真实 7 天采集需部署后在维护窗口补跑）。
- `--check` 语义：无 JSONL 或无合法样本 → `FAIL`(2)；最近 `--gap-check-hours`（默认 24h）采样窗口内阈值 `FAIL` → `FAIL`(2)；最新样本年龄 > `--stale-minutes`（默认 15min）、时间戳在未来 >5min、窗口内存在遥测缺口（`telemetry_gap`）或窗口内阈值 `WARN` → `WARN`(1)；其余 `PASS`(0)。缺口/阈值明细在输出行 `samples=… last=… age=…min gaps=… threshold=…` 中给出。
- 不读取 prompt 文本、API key 或客户端身份。
- **口径说明（文件时间 vs 采样时间）**：上表 ETA 的“平均/近1h/峰值”按采样 epoch 与 bytes/count 差值计算；报表 §3 另列“文件时间口径增量”，基于每样本 `kv.newest`（最新 `.tfsnap` mtime）推进量估算文件实际落盘速率，二者并列展示以免混淆。

---

## 4. 验收记录与回退（2026-12-25 发布后实测）

### 4.1 2 GiB 预算验收（发布后实测 PASS；24h 长时观察待续）

- 发布后容器 Cmd 含 `--prompt-cache-gib 2`；**build-33 实测启动摘要**：`model 86.21 GiB; 16 streams at once, 0.00 GiB each at a 1048576-token window, of 13.9 GiB left after a 12.2 GiB reserve; prompts in 2048-row chunks`（room 随统一内存宿主机占用在 13.6–15.0 GiB 波动；旧 build-15 摘要 `model 83.62 GiB ... 16.1 GiB left` 仅作历史参考）。
- 节点内存：`free -m` total 124607 MiB、available 29839 MiB；Swap used 1946 MiB；`/proc/pressure/memory` some avg10=0.00 avg60=0.06 avg300=0.07；bench 结束后 MemAvailable 27.3 GiB、Swap 1946 MiB 全程不变、PSI≈0（`TF_DS_PROMPT_DISK_GIB=200`、tag `route-a-1214unc-842f75fc-20261224` 4 节点一致）。
- 发布后首条缓存日志：`0 states, 0 MiB and 0 MiB spare of 2048 MiB (hits 0, misses 24, evicted 0, refused 0, failed 0, recalled 0, recall_failed 0)`；bench 后（容器日志 `20261225-115000-rank0.log.gz` 共 304 条 `prompt cache:` 行，全部 `evicted 0`）最后状态 `8 states, 51 MiB and 0 MiB spare of 2048 MiB (hits 16, misses 291, evicted 0, refused 0, failed 0, recalled 8, recall_failed 0)`（drain 接受的长请求后为 9 states / 57 MiB），无 `evicted`/`refused`/`failed`/`recall_failed` 异常。
- **持续观测（timer 已启用）**：24h `states/held/spare/evicted` 与 `recalled` 由 observer（30s）与 cache-history（5min）timer 连续采集；**采样时间 2026-12-25 16:14（16:55:36 四节点重启前）** 为 `cache_states=30 held=191/2048 MiB evicted=0 refused=0 failed=0 recalled=7 recall_failed=0`；重启后 RAM states/命中计数自 0 重计属预期（**19:57:36 采样**：`cache_states=5 held=31/2048 MiB hits=5 misses=130 evicted=0 refused=0 failed=0 recalled=5 recall_failed=0`，JSONL 跨重启对账按 counter_reset 处理）。RAM 缓存 0.5/1/4 GiB 步长 A/B 试验未触发：2 GiB 预算下 `MemAvailable 25.1–27.3 GiB`、PSI≈0、无驱逐/失败，无回退信号；若后续 `evicted` 持续增长或内存压力上升按 `2 → 1 → 0.5` GiB 回退（改 `PROMPT_CACHE_GIB` 后维护窗口重启）并记录证伪结果，不盲目扩到 4 GiB 以上。
- 基准对照（发布前同 prompt 基线，`extra_route_a_20261224.json`）：30K repeat TTFT 1.0707 s（prefill 1.0085）、262K repeat 1.5359 s（1.3080）、1M repeat 2.2062 s（0.9303）。发布后最终实测见 §4.3（prepare 与磁盘快照恢复优化后 warm repeat 已无回归）。

### 4.2 ROI 账本验收（stderr 重定向 bug 已修复并复验）

- **初验 FAIL（已修复）**：旧 `ops/dsv41-prompt-cache-history.sh:537` 用 `2>/dev/null` 丢弃 `docker logs` 的 stderr，而引擎的 `prompt cache:` 摘要行全部在 stderr；`--check` / `--once` 均以 rc=1 WARN 结束，输出 `cache_states=0 held=0/0MiB evicted=0 restoring=0/0 failed=0 warn=[no_cache_summary]`，JSONL 每行 `cache.known=0`、`budget_mib=0`，报表显示 `budget 0 GiB`。
- **修复**：改为 `2>&1 | run_log_awk` 合并 stdout+stderr 后解析。**修复版只读复验（2026-12-25，rank0 线上服务，`--check`）**：`PASS cache-history [check/no-write]: hit=99.85% prompt=10802512 cached=10786816 kv=211 files/39.07GiB (19.53% of 200GiB) cache_states=3 held=19/2048MiB evicted=0 restoring=0/0 failed=0 warn=[]`，退出码 0（证据 `.gate-logs/cache-history-check-fixed.log`）。
- 历史失败说明：11:53:26 timer 采样恰逢排空停启窗口（服务已停）→ `cannot read metrics`、rc=2；服务恢复后手动 `--once` rc=0 并追加样本。该次失败属预期窗口（服务不可用），维护窗口内该 timer 可能报 FAIL。
- 发布安装后以 `/root/route-a-1214/ops/dsv41-prompt-cache-history.sh --once` 写入带 `cache.known=1`/`budget_mib=2048` 的新样本，并用 `route-a-cache-report.py --days 7` 确认 `budget 2 GiB` 与 `cache` 字段恢复（发布后记录见最终验收摘要）。旧 JSONL 样本中的 `known=0` 行保留为历史，不回改。
- **持续观测（timer 已启用）**：7 天连续采集与逐日 JSONL↔`/metrics` 对账由已启用的 5 分钟 `dsv41-prompt-cache-history.timer` 持续写入 `state/cache-history/20261225.jsonl`（**2026-12-25 16:14（重启前）**采样 `hit=92.43% prompt=2829421 cached=2615296 kv=243 files/41.59GiB (20.79% of 200GiB) cache_states=30 held=191/2048MiB evicted=0 restoring=0/0 failed=0`；**19:57:36 重启后**采样 `hit=95.51% prompt=358071 cached=342016 kv=249 files/42.31GiB (21.15% of 200GiB) cache_states=5 held=31/2048MiB evicted=0 restoring=0/0 failed=0 recalled=5`）；RAM 缓存 1/4 GiB 试验未触发（2 GiB 无内存压力与驱逐失败），保留为观测决策项。
- 历史基线口径：基线 90.85%、176 文件/31.1 GiB、4 次 restoring 与三选项收益-风险表由 fixture 基线日志（`.gate-logs/cache-report-baseline.log`）复现；真实 7 天数据需后续积累。

### 4.3 发布后性能验收（perf-prompt-prepare-dedup / perf-fill-drain-burst / perf-thinking-tail-budget / perf-prompt-cache-budget）

最终复验分两个窗口：**① build-33 clean 全量基准 2026-12-25 19:39–19:41**（release `20261225-165853`，engine manifest `f0daea19d3ae…`，`native=f10c978a9ce6… lanes=1db32dc5e8ef… lib=934b23ec281b…`；窗口内 149 个 POST 全部来自 127.0.0.1 的基准本身、无外部 IP）与 ② 发布期 15:50–16:10 的 build-15 基线复验（`bench_route_a_final_20261225.json` / `extra_route_a_final_20261225.json`）。证据：`.probe/route-a/bench_route_a_build33clean_20261225.json` / `.log`、`.gate-logs/build33clean-meta-20261225.json`、`.gate-logs/build33clean-engine-key-20261225.sha256`（build-33 clean 全量：quality 10/10、long 4 项 needle 全 True、multimodal 状态与基线一致、limits 同基线并暴露 align2048 边界 500，已列入第二轮复审修复）；`.probe/route-a/bench_route_a_finalclean_concurrency_20261225.json` 是 **build-32 clean 引擎**（release `20261225-154859`）的仅 concurrency 运行，只作对照；`.probe/route-a/bench_route_a_final33_20261225.json`（n=16 TTFT 1.1969 s）运行期间有外部 198.51.100.20 的 81K–90K-token 请求重叠，已判定污染、不得作为 build-33 结论。**结论：`perf-prompt-prepare-dedup`、`perf-fill-drain-burst`、`perf-thinking-tail-budget`、`perf-prompt-cache-budget` 全部 PASS（build-33 clean n=16 TTFT mean 0.7690 s ≤ 1.0、p95 1.2315 s ≤ 1.5、吞吐 175.8 tok/s 与 build-32 clean 176.6 持平）。**

- **perf-fill-drain-burst — PASS（phase-1 排空 + 首 draft 批处理 + phase-2 短 prompt 合并 prefill 批处理）**：**build-33 clean 全量基准（2026-12-25 19:39，release `20261225-165853`，engine manifest `f0daea19…`）** n=16 三轮 TTFT mean **0.7528/0.7445/0.8098 s（均值 0.7690 s）**，硬门限 mean≤1.0 s 达成（基线 1.6445 s，**-53.2%**）；p95 **1.2729/1.2364/1.1851 s（均值 1.2315 s）**，硬门限 p95≤1.5 s 达成（基线 3.1087 s，**-60.4%**）；全部请求 200（n=1..20 各轮 `ok=n/n`）；聚合吞吐（tokens/s wall，n=16 三轮）**165.68/180.695/180.959（均值 175.8）**，n=1/2/4/8/16/20 = 62.9/91.9/118.8/155.3/175.8/165.6。对照：build-32 clean 引擎（release `20261225-154859`）n=16 TTFT mean 0.7471 s / p95 1.0662 s / 吞吐 176.6，n=1/2/4/8/16/20 = 60.2/88.8/115.4/152.6/176.6/162.2；build-33 与 build-32 在噪声内持平；build-33 `final33` 那次 n=16 1.1969 s 的测量有外部 81K–90K-token 请求污染，已废弃。实现：phase-1 `drainFills` 连续完成单 chunk prompt（上限 lanes/0.5 s，遇 advanced/restore/fatal/cancel 立即退出）+ `beginFillBurst/endFillBurst` 合并首 draft；phase-2 引擎批处理（`fillBatchShort`/`prefill_batch` vtable/`Kind.fill_batch=17` 帧）：LaneHost 对 ≤128 token、纯文本且无图片/grammar/structure/think_budget/loop_guard/call/reuse.saved 的突发请求 coalesce 3 ms（每批最多 8 条），每 prompt 独立 slot/Chunk/cache view 执行 Engram/attention，每层把所有 prompt 的 `x` 拼批执行一次 MoE+gather 再按 world 回填 `gm`，最后逐 prompt head 与 taps；附带 pinned `UploadStage`（消除 pageable H2D staging 同步，批处理与 verify 后同步重置）与短 prompt `EngramPrefetch`（submit 侧异步读 Engram 行，≤128 token 命中；磁盘关闭时保持 `self.disk == null` 首行早返回语义）。单测覆盖 1-chunk/多-chunk 混合、cancel、restore、fatal（lanes 76/76、build_test 409/411 仅 baseline direct_io 失败）。
- **perf-prompt-prepare-dedup — PASS**：
  - 改善（最终复验）：`prepare_seconds` 1M repeat `0.416/0.405 s`、262K `0.119 s`、30K `0.013/0.025 s`；TTFT−prefill 差 1M repeat 1.276 → **0.412 s（-67.7%）**、262K 0.228 → 0.121 s（-46.9%）、30K 0.062 → 0.027 s（-56.5%）；prepare 去重有效。
  - warm repeat 已恢复并优于基线：1M repeat TTFT **1.398 s** vs 2.206 s（**-36.6%**；prefill 0.986 vs 0.930 s，restore 日志 `0.06s` host cache 命中）；262K **1.376 s** vs 1.536 s（**-10.4%**；prefill 1.255 vs 1.308 s，restore `0.01s` 命中）；30K **0.972 s** vs 1.071 s（**-9.2%**；prefill 0.945 vs 1.009 s）。`cold_1m_first` 2.885 s（cached 1046528，磁盘 restore 0.92 s + 剩余 463 token 计算，prefill 2.461 s）；long 4K/16K/65K/262K cached prefill 0.870/0.979/1.160/1.869 s、TTFT 0.874/0.992/1.200/1.986 s（基线 1.537/4.821/17.084/80.489 s，因磁盘快照命中而大幅下降），needle 全 True。
  - 恢复路径优化：load bounce 16 MiB；`readFileIntoBuf` 直接 pread 到可复用 host buffer 并 SHA-256 校验；leader/follower 并行 restore；2 槽 content-addressed host payload 缓存（`min_cache_bytes=16 MiB`，2K 小快照不占槽，避免驱逐 262K/1M 大项）；burst 首 draft 改为一次批量后端 pass。证据：restore 日志（1M repeat `0.06s`、262K repeat `0.01s`）。
  - 无回退项：single short/long_output/thinking = 0.117/0.135/0.163 s（基线 0.121/0.136/0.167，9/9）；quality 10/10（`content_sha256` 与基线一致）；limits（1048571；400/400/500 与基线一致）；multimodal 18 个非视频用例状态 `200×5/400×10/500×1`（与基线去除 2 个视频用例后一致；本次 `DSV41_VIDEO_4S`/`DSV41_VIDEO_30S` 未设置）。
  - 已知未补测限制仍保留：`suffixBoundarySafe`/BPE 跨边界 fallback、`probeSuffix` 模板错误/OOM fallback、suffix/prefix 64 条 LRU 淘汰无专项测试；`prefixKey` 仍按 raw pre-user 消息 hash（等价消息不同 raw 形态可能 miss）；缓存仅按 64 条限制无字节上限；fallback 路径已复用同一 normalized 结果。
- **perf-thinking-tail-budget — PASS**：`/metrics` 存在 `tensorfold:reasoning_tokens_total{effort='none'|'default'|'minimal'|'low'|'medium'|'high'|'xhigh'|'max'|'other'}`；ops 验收快照 `max=27`、`other=78`，发送 `effort=33` 请求后 `other` 0→9、`thinking_budget` 请求后 `max` 0→19；发送 `{max_tokens:64, priority:'background'}` → HTTP 200、`content='Paris'`、usage `reasoning_tokens=0`、`tensorfold.enable_thinking=false`、`reasoning_effort='none'`，日志 `thinking=False effort=none reasoning=0`；容器 Cmd 无 `--thinking-budget`（默认 0 不设上限）。发布后 bench 两轮 `single.thinking` 各 2 请求 × reasoning 58 使 `max` 27→143→259、`other=78` 不变（>0）。证据：ops 验收记录与 `bench_route_a_after16_20261224.json`。
- **perf-prompt-cache-budget — PASS**：Cmd 含 `--prompt-cache-gib 2`；build-33 实测启动摘要 `model 86.21 GiB; ... of 13.9 GiB left after a 12.2 GiB reserve`（room 13.6–15.0 GiB 随宿主占用波动）；发布后 bench 后 MemAvailable 27.3 GiB、Swap 1946 MiB 全程不变、PSI≈0；prompt cache `8 states/51 MiB of 2048 MiB`、304 条日志 `evicted 0/refused 0/failed 0`（见 §4.1）。

> 运维观测项：24h 连续内存/驱逐观察与 7 天 ROI 账本采集由已启用的周期 timer（observer 30s、cost-sampler 60s、cache-history 5min、storage-inventory 每日）持续写入 `state/{observer,cost-telemetry,cache-history}`（2026-12-25 16:11 重启前样本 `states=27/held=172MiB/budget=2048MiB/evicted=0/refused=0/failed=0/recalled=7/recall_failed=0`；19:57:36 重启后样本 `states=5/held=31MiB/budget=2048MiB/hits=5/misses=130/evicted=0/refused=0/failed=0/recalled=5/recall_failed=0`，重启后计数归零属下预期）；RAM 缓存 1/4 GiB 试验未触发：当前 2 GiB 预算下无内存压力、无驱逐失败，保留为观测决策项。`perf-fill-drain-burst`、`perf-prompt-prepare-dedup` 与全部 16 项功能/性能修复已关闭；ROI 脚本 stderr bug 与 client-compat-smoke 脚本 bug 已修复并复验通过。
