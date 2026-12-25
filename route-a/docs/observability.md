# SLI 观测与外部合成探测（observability）

在无 Prometheus 的前提下提供 **30s 粒度时序 SLI 历史**（默认保留 14 天）与 **rank3 外部合成探针**（每 60s），覆盖 `reliability-sli-history-probe`。所有采集均为只读，不重启服务、不打印/落盘 API key 与 prompt 文本。

| 组件 | 位置（线上 `/root/route-a-1214`） | 触发 | 写范围 |
|---|---|---|---|
| SLI observer | `scripts/observer.sh`（`dsv41-route-a-observer.service`）+ `dsv41-route-a-observer.timer`（每 30s） | 30s | `state/observer/YYYY-MM-DD.jsonl.gz`、`state/observer-status.json`（自身目录） |
| SLI 查询 | `scripts/route-a-sli` → `tools/route-a-sli.py` | 按需（只读） | 不写 |
| 外部合成探针（rank3） | `scripts/external-probe.sh`（`dsv41-route-a-probe.service`）+ `dsv41-route-a-probe.timer`（每 60s，仅 rank3） | 60s | rank3 `state/probe/YYYYMMDD.jsonl`（自身目录） |
| 探针拉取 | observer 每 120s 经环网 SSH 拉取 rank3 `state/probe/` | 内嵌于 observer | 仅读远端、写本地 observer 样本 |
| 运维健康巡检 | `scripts/ops-health.sh`（`dsv41-ops-health.service`）+ `dsv41-ops-health.timer`（每小时，`RandomizedDelaySec=120`） | 1h | 不写（只读） |
| 失败告警记录 | `scripts/ops-alert.sh`（`dsv41-ops-failure.service`，由 observer/readiness/drift/storage/cost/cache/ops-health 等 unit 的 `OnFailure=` 触发） | 事件 | `logs/ops-alerts.jsonl`（追加）+ `logger -p daemon.err -t dsv41-ops` |

---

## 1. SLI observer（rank0）

### 1.1 采集内容

每次 30s 采样（`observer.sh` 头部与内嵌 Python 配置）：

- `GET /health` 与 `GET /metrics`（`/metrics` 需 key 时仅在进程内读取 `/run/dsv41-flash/api-key`，**从不打印或存储**）。
- `/metrics` 计数器快照（每个样本保存累计值，区间差值/占比由 `route-a-sli` 或离线差分计算）：`requests_total`（按 `key`/状态聚合）、`prompt_tokens_total`、`prompt_tokens_cached_total`、`generation_tokens_total`、`reasoning_tokens_total`（按 `effort` 标签聚合为 `reasoning_tokens_total` 与 `reasoning_tokens_by_effort`；`compute_delta` 目前不对其做区间差分，逐区间 decode 占比需离线差分）、直方图（TTFT `time_to_first_token_seconds` 与总延迟 `request_latency_seconds` 的 count+sum；`request_prefill_seconds`/`request_decode_seconds` 暂不写入 observer 快照）、`requests_running`、`requests_waiting`。请求日志 `done` 行同时输出 `reasoning=<n>` 与 `effort=<label>`。
- 4 个容器状态（本地 docker + 环网 SSH 至 rank1/2/3）：2 分钟一次 worker 容器 + kvcache 探针；5 分钟一次系统/日志采样（`/proc/meminfo`、`/proc/pressure`、rank0 与 worker `docker logs --since 5m 2>&1` 的 error/warn 计数、`journalctl -k` 的 `NV_ERR_NO_MEMORY` 计数；不运行 `nvidia-smi`，不额外解析 Xid，也不检查 state 体积）。
- rank3 外部探针结果拉取（120s 一次，默认 `root@198.18.0.1:/root/route-a-1214/state/probe`）。
- 本地容器 kvcache（`/root/route-a-1214/kvcache`）文件数/字节与增长趋势（`OBSERVER_KVCACHE_QUOTA_GIB` 默认 200）。

### 1.2 输出与保留

- 历史文件：`state/observer/YYYY-MM-DD.jsonl.gz`（按天 gzip 轮转）；默认 `OBSERVER_KEEP_DAYS=14`、`OBSERVER_MAX_BYTES=200 MiB`（仅清理自身目录旧文件）。
- 最新状态：`state/observer-status.json`（备份旧副本 + 原子替换），包含每项检查的 PASS/WARN/FAIL 与摘要。
- 锁：`state/observer/observer.lock`（flock；无 flock 时 mkdir 回退）；锁忙时 `OBSERVER WARN busy-skip` 并退出 0，不排队。

### 1.3 判定与阈值（`observer.sh` 常量）

| 检查 key | 阈值/规则 | 级别 |
|---|---|---|
| `health` | `/health` 请求失败或 HTTP 非 200 → FAIL；HTTP 200 但 body 非合法 JSON 或 `status` 缺失 → WARN（observer 不校验 status 枚举；`ok`/`draining`/`degraded` 枚举由 rank3 `external-probe.sh` 校验） | WARN/FAIL |
| `http_5xx` | 5 分钟窗口内 5xx delta `>0` 记 WARN；同时 5xx 比例 `>0.005`（0.5%）升级 FAIL | WARN/FAIL |
| `queue` | `requests_waiting` 连续 `3` 次采样 > 0 | WARN |
| `ttft_p95` | TTFT P95 相对 1h 基线 `> 2.0×`（至少 3 个当前样本 + 10 个基线样本） | WARN |
| `cache_hit` | 缓存命中率下降绝对值 `≥ 0.20` 或相对 `> 0.5`（prompt 增量 ≥1024、基线 ≥4096 才判定） | WARN |
| `kvcache` | 使用率 `>70%` WARN、`>85%` FAIL（配额 200 GiB）；预计到 80% 配额 `<24h` WARN（按 ≥600s 增长跨度估算） | WARN/FAIL |
| `probe` | rank3 探针超过 `300s` 未更新判定 stale（原 180s 无余量；拉取失败重试缩短至 60s） | WARN |
| `clock` | NTP stratum `≥10` WARN；offset `>100ms` WARN、`>1000ms` FAIL；与上一份 5 分钟样本相比 `stratum`/`ref_id`/`ref_name`/`ntp_synchronized` 任一变化 → `clock_change` WARN | WARN/FAIL |
| `containers`/`workers` | 容器非 Running / worker 不可达 | WARN/FAIL |
| `logs`/`nv_err`/`state` | `logs`：rank0 与 worker 容器的 `docker logs --since 5m 2>&1` 中 error/panic/fatal 与 warn 行数增量（>0 WARN）；`nv_err`：`journalctl -k` 近 6 分钟 `NV_ERR_NO_MEMORY` 行数（>0 WARN，`detail` 带分 rank 明细如 `rank0=1 rank3=2`）。**已知 SKU 现象**：仅 FE 节点（rank0 spark1、rank3 spark4，`NVIDIA_DGX_Spark`）在 route-a 启动/模型加载窗口与高负载压测时出现 `NVRM: nvCheckOkFailedNoLog ... Out of memory [NV_ERR_NO_MEMORY] ... _memdescAllocInternal`；xFUSION 节点（rank1 spark2、rank2 spark3）无。判定口径：`Xid=0`、容器 `OOMKilled=false`、`MemAvailable` 仍充足（实测 27.4/28.6 GiB）时保持 WARN、不按真实 OOM 处理；若在非启动窗口持续出现，按真实故障排查；`state`：仅 `state.json` 无法解析时 `state_corrupt` WARN（无 state 体积检查） | WARN |
| `ops`（新增，`CHECK_KEYS` 14→15） | failed units（`systemctl --failed` 非空）、timer liveness（8 个 timer：7 契约 + `dsv41-ops-health.timer`，需 active+enabled 且上次触发年龄在阈值内：recovery 900s、observer/cost-sampler 300s、prompt-cache-history 900s、ops-health 3900s、日级 readiness/drift/storage-inventory 93600s）、recovery controller 心跳（`state/recovery.json` `last_heartbeat_epoch` 回退 `updated_epoch` ≤900s；`last_action_ts=0` 时 `last_action_kind`/`last_restart_epoch`/`last_rollback_epoch` 必须为空/0）、遥测新鲜度（cost-telemetry 300s、cache-history 900s、observer 120s） | WARN |

- 启动/冷启动宽限：`dsv41-route-a.service` 处于 `activating`/`reloading` 且状态年龄 ≤360s，或启动 uptime ≤300s 且服务非 `active` 且状态年龄 ≤360s 时，`health`/`metrics`/缺指标/容器未运行相关告警降级 WARN（`stack.starting=true`，避免开机 70–140s 内误报 FAIL）；超过宽限仍按原级别。`unit_restart_loop`：宿主机 unit 处于 `activating+auto-restart` 且 `NRestarts≥10`（或任意状态 `NRestarts≥50`）记 WARN，detail 列 unit 名与 `NRestarts`（如 OEM VNC/agent 循环，仅报告不自动处理）。observer unit 增加 `After=dsv41-route-a.service`（不设 `Wants`，不触发启动）。新增环境变量：`OBSERVER_STACK_SERVICE`（默认 `dsv41-route-a.service`）、`OBSERVER_SYSTEMCTL_BIN`、`OBSERVER_RECOVERY_STATE`（默认 `state/recovery.json`）。
- 退出码：`0=PASS`、`1=WARN`、`2=FAIL`；unit 配置 `SuccessExitStatus=0 1`（WARN 是 rank0 本地时钟 stratum=10 下的常态基线，只有 FAIL 标记 unit failed 以便告警）。
- 运行模式：
  ```bash
  OBSERVER_STATE_DIR=/root/route-a-1214/state /root/route-a-1214/scripts/observer.sh --once    # timer 使用
  OBSERVER_STATE_DIR=/root/route-a-1214/state /root/route-a-1214/scripts/observer.sh --check   # 只读校验，不写
  OBSERVER_STATE_DIR=/root/route-a-1214/state /root/route-a-1214/scripts/observer.sh --self-test # mktemp 临时目录自测
  ```
  （`--check`/`--self-test` 为只读/临时目录模式；写模式只写 `OBSERVER_STATE_DIR` 下的自身文件。）

---

## 2. SLI 查询（`scripts/route-a-sli` → `tools/route-a-sli.py`）

```bash
# 最近 10 分钟 / 1 小时 / 24 小时
/root/route-a-1214/scripts/route-a-sli --since 10m
/root/route-a-1214/scripts/route-a-sli --since 1h --json
/root/route-a-1214/scripts/route-a-sli --from 2026-12-24T12:00:00Z --to 2026-12-24T13:00:00Z --json
/root/route-a-1214/scripts/route-a-sli --observer-dir /root/route-a-1214/state/observer --since 24h
/root/route-a-1214/tools/route-a-sli.py --self-test
```

输出（只读历史，不访问服务）：

- 可用性（`requests_total` 区间增量的 `1 - 5xx/总请求`，并给出 API 与 `unauthenticated` 拆分；`/health` 非 200 只累计到 downtime，不计入可用性）；
- 请求计数（按状态码、按 key label / `unauthenticated`）；
- TTFT / 总延迟 **P50/P95/P99**（由 `/metrics` 直方图桶差值计算；仅采集 TTFT 与 total 两种延迟直方图）；
- prompt cache 命中率、队列峰值、kvcache 使用量/增长/ETA；
- **restart 事件与停机时间**（当 `/metrics` 计数器回退时判定 `restart_detected=true`）；
- 时钟状态（stratum/offset）。

口径说明（`tools/route-a-sli.py` 常量）：

- `requests_total` **包含**未鉴权的 `/health`、`/metrics` 200 响应，以及未鉴权访问 `/v1/models`、`/v1/capabilities` 的 401；与 access log 的 POST 计数对账时应排除 `key='unauthenticated'`。
- 停机时间按 30s 采样粒度累加连续 `health!=200` 区间；短于一个采样间隔的重启可能显示 0 downtime，但仍会出现在 restart 事件中。
- 窗口差值从 `--since` 之前最近一个基线样本开始，边界误差最多一个 30s 样本间隔。

---

## 3. rank3 外部合成探针（`scripts/external-probe.sh`）

目的：把“本机 `/health`”与“真实访问路径”解耦，验证环网到 rank0 API 的入口可用性与鉴权门。

- 部署位置：仅 rank3（`WORKER3` = `root@198.18.0.1` / spark4），由 `release-route-a.sh --apply` 安装 `scripts/external-probe.sh` 与 `systemd/dsv41-route-a-probe.{service,timer}` 并启用 timer（`--no-restart` 不安装）。
- 目标：`PROBE_TARGET_BASE=http://192.0.2.1:8888`（环网 rank0 入口，可由 `PROBE_TARGET_BASE`/`PROBE_HEALTH_URL`/`PROBE_MODELS_URL` 覆盖）。
- 检查（**不读取、不使用、不打印任何 API key**）：
  1. `GET /health` → 期望 HTTP 200 且 `status ∈ {ok, draining, degraded}`；
  2. `GET /v1/models`（不带 key）→ 期望 HTTP **401**。
- 判定/退出码：`0=PASS`、`1=WARN`（连接/超时/其他 HTTP 码；环网抖动不让 observer 卡死）、`2=FAIL`（health 200 但 status 非法、health 5xx、或未鉴权 `/v1/models` 返回 2xx）；unit `SuccessExitStatus=0 1`。
- 输出：rank3 `state/probe/YYYYMMDD.jsonl`（追加；自有文件按 `PROBE_KEEP_DAYS=14`、`PROBE_MAX_BYTES=20 MiB` 清理）。
- 运行模式：`--once`（timer）、`--check`（只读）、`--self-test`（临时 fixture）。

---

## 4. 基线、验收与未完成观测项

- **时间锚点与离线基线**：`README.md` 声明 rank0 为集群时间锚点（worker/探针日志时间以此为准）；当前未接外源 NTP/PTP，接受离线/本地时钟基线，由 observer 的 stratum/offset 阈值告警与 `clock_change`（stratum/ref_id/ref_name/ntp_synchronized 变更）兜底；接入外源后基线随实测收敛。
- 2026-12-24 基线事实（Value Plan `reliability-sli-history-probe`）：rank0 时钟 stratum 10、rank3 offset 52µs；kvcache 观测增长 2.3–8.4 GiB/h 时，到 80% 配额（160 GiB）约 15–56h，可供提前排期。
- 线上验收（2026-12-25，PASS）：
  1. `observer.sh --once` 运行（rc=1 WARN）并追加样本；`state/observer/2026-12-25.jsonl.gz` 生成 20 个样本、20/20 为合法 JSON（字段 `v/ts/iso/host/level/health/metrics_ok/delta/m/queue/kv/probe/sys/alerts`；无 key/bearer/prompt_text token）；`dsv41-route-a-observer.timer` enabled+active（30s）；`observer-status.json`：13 checks PASS，`clock` WARN（stratum 10 ≥10，RefID 本地/离线基线），`probe` PASS（age 10.9s），`alerts=[clock_stratum]`。
  2. `scripts/route-a-sli --since 10m` rc=0：availability **100.00%**（108 total、0 5xx；api 39/100%、unauth 69）；`--since 20m` 覆盖排空/故障注入窗口（03:36:23–03:56:23Z）：samples=39、availability 99.37%（636 total、5xx=4；api 349/98.85%）、requests 200=586/400=30/401=16/500=4、TTFT n=279 P50=716.3ms P95=2455.3ms、cache hit 98.5%、kvcache 19.5%，restarts=2（03:51:44 与 03:54:47 local，`reasons=counter_rollback`）、downtime 185.6s——停机/5xx 来自本次人为排空停启与 rank3 故障注入，属预期测试窗口。
  3. rank3 外部探针：`dsv41-route-a-probe.timer` enabled+active，`external-probe.sh --once` PASS（health 200、未鉴权 `/v1/models` 401，probe age 10.9s）。
  4. 夹具/回归：`observer-selftest.log`（46/46 checks，RC=0）、`route-a-sli-selftest.log`（15/15 checks，RC=0）、`storage-inventory-selftest.log`（7/7，RC=0）通过（见 `.gate-logs/`）。
- 尚未完成的观测项：24h soak（`route-a-sli --since 24h` 输出可用性、TTFT P95、kvcache ETA；`requests_total` 增量与 access log POST 数对账排除 `unauthenticated`；`state` 用量 <10 MB/天；journal 无异常）；`clock` WARN 为当前已知基线（未接外源 NTP/PTP），接入后随实测收敛。
- 只读查询不影响服务；observer 单次开销 <1s/30s，14 天历史磁盘 <50 MB（压缩后约 1–2 MB/天）。

---

## 5. 运维健康巡检与失败告警（ops-health / ops-alert）

`scripts/ops-health.sh` 是每小时只读巡检入口（`--once` 为 timer 入口，`--check` 为同逻辑只读校验，`--self-test` 用 mktemp fixture 自测；不写状态文件）。退出码 `0=PASS`、`1=WARN`、`2=FAIL`，unit 设 `SuccessExitStatus=0 1`（PASS/WARN 是周期常态），仅 FAIL 会把 unit 标为 failed 并触发 `OnFailure=dsv41-ops-failure.service`。

检查项（阈值可用 `OPS_*` 环境变量覆盖）：

1. **failed units**：`systemctl --failed` 中 route-a 托管 unit 失败 → FAIL；其他宿主机 unit 失败 → WARN（detail 列出 unit 名）。
2. **timer liveness**：7 个契约 timer + `dsv41-ops-health.timer` 需 active+enabled 且上次触发年龄在允许范围内（recovery ≤900s、observer/cost-sampler ≤300s、prompt-cache-history ≤900s、其余含小时/日级与 ops-health 宽松阈值）。
3. **recovery controller 心跳**：`state/recovery.json` 的 `last_heartbeat_epoch`（回退 `updated_epoch`）≤900s（`OPS_RECOVERY_MAX_AGE_SECONDS`），并检查 action 字段一致性。
4. **遥测新鲜度**：`state/cost-telemetry` 300s、`state/cache-history` 900s、`state/observer` 120s（最新文件 mtime；可用 `OPS_*_STALE_SECONDS` 覆盖）。
5. **容量/成本阈值**：root 磁盘 ≥70% WARN / ≥80% FAIL；kvcache 占配额 ≥70% WARN / ≥85% FAIL（`OPS_ROOT_WARN_PCT`/`OPS_ROOT_FAIL_PCT`/`OPS_KVCACHE_WARN_PCT`/`OPS_KVCACHE_FAIL_PCT`）；可选运行 `ops/dsv41-unit-cost-report.sh --check`（`OPS_RUN_COST_CHECK=1`）。

`scripts/ops-alert.sh` 是各 unit 的 `OnFailure=dsv41-ops-failure.service` 目标：oneshot 追加一行 JSON 到 `logs/ops-alerts.jsonl`（字段 `ts`/`epoch`/`host`/`source`/`event`/`unit`/`failed_units`），并写 `logger -p daemon.err -t dsv41-ops` syslog；**从不重启、停止或修改任何服务**；支持 `--self-test`。自测/验收证据见 `.gate-logs/ops-fix-20261225-observer-selftest.log`（observer 55/55 checks）、`.gate-logs/ops-fix-20261225-remotetests.log`（`ops-health` 7/7 cases、`ops-alert --self-test` PASS）与 `.gate-logs/ops-fix-20261225-release-selftest.log`。
- 线上验收（2026-12-25 build-34 发布后）：`ops-health --once` 输出 `FAILED_UNITS none`、`TIMERS active=enabled last_trigger_fresh (8 timers)`、`RECOVERY heartbeat fresh`、3 条 `TELEMETRY fresh`、2 条 `THRESHOLD PASS`、`REPORT unit-cost-report check WARN`（历史 24h 遥测缺口）→ `SUMMARY status=WARN pass=8 warn=1 fail=0 readonly=1`（RC=1 属周期允许）。发布后修复两处实测差异：① `systemctl show` 多 unit 时 `LastTriggerUSecMonotonic` 可能位于 `Id` 之前导致错位 → 改为逐 timer 查询；② 真实 systemd 返回人类可读时长（如 `3h 41min 24.116062s`）而非微秒数字 → 增加 `parse_monotonic_us` 兼容两种格式（自测 8/8，含 `human_monotonic_pass`；证据 `.gate-logs/ops-fix-20261225-ops-health-selftest.log`、`.gate-logs/ops-health-after-34.log`）。
