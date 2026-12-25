# route-a 恢复、排空与常驻门禁（recovery / drain / readiness）

本文覆盖 `reliability-drain-stop`、`reliability-single-recovery-controller`、`reliability-recovery-readiness` 三项交付的运维契约：受控停机排空、单一恢复编排器与全局熔断、每日只读恢复就绪度门禁，以及回滚脚本与 timers 清单。所有脚本从 `/root/route-a-1214` 运行（staging：`.probe/route-a/deploy/`）。

> 只读/写入边界：`recovery-readiness.sh`、`route-a-status.sh`、`rollback.sh --dry-run` 为只读（仅写自身状态文件或完全不写）；`stop.sh`、`rollback.sh`、`recovery-controller.sh` 执行动作前会备份/记录状态。任何脚本都不打印或落盘 API key 内容。

---

## 1. 受控停机排空（`stop.sh` 与引擎 lifecycle）

### 1.1 引擎侧排空语义（`routes.zig`、`control.zig`、`server.zig`、`stop.sh`）

| 信号/动作 | 行为 |
|---|---|
| `SIGUSR1`（仅排空） | 进入 draining：**不关闭监听**；`/health` 返回 `{"status":"draining"}`；所有 `inference=true` 的 POST 路由（`/v1/chat/completions`、`/v1/completions`、`/v1/responses`、`/v1/messages`）立即返回 **503** + JSON `error.code="draining"` + `Retry-After: 5`；在途请求继续运行至完成并落盘；`/metrics`、`/v1/tokenize`、`/v1/messages/count_tokens`、`/v1/capabilities`、`/health` 仍可用。 |
| `SIGTERM` / `SIGINT` | 进入 draining 并停止接受新连接；`server.zig:297-298,324-328` 在 `control.stopping()` 时通过 `conn.idle_cancel=cancelIdleRead` 取消空闲 keep-alive 读等待，`http_conn.zig:53-55,88-115,123-128` 以 200ms 分片轮询取消。随后等待最多 `TF_SHUTDOWN_DRAIN_SECONDS`（默认 **2**，允许 0，最大 3600；非法值回落 2 并 warning；`start.sh` 已透传该变量）后退出。`/v1/capabilities.lifecycle` 公布 `graceful_drain: true`、`shutdown_drain_seconds_default: 2`。**空闲连接在 SIGTERM 时主动取消，仅仍在处理中的请求占用 drain 窗口**（`drain_signal_test.zig:348-380` 已断言 `TF_SHUTDOWN_DRAIN_SECONDS=5` 下 SIGTERM <2s 返回 0），因此不会再因空闲 keep-alive 连接触发 `docker stop -t 30` 的 SIGKILL/ExitCode=137。worker 角色（`tf-dsv41-lanes` follower，容器 PID 1）同样由 `lanes.installFollowerSignals()` 安装 SIGTERM/SIGINT handler，`follow()` 以 100ms 分片轮询停止标志并正常退出（`lanes.zig` 的 `follower_stop` / `installFollowerSignals`），使 `docker stop` 不再依赖超时 SIGKILL。 |
| 503 响应体 | `{"error":{"message":"the server is draining for maintenance and is not accepting new inference requests; retry after the Retry-After seconds","type":"server_error","param":null,"code":"draining"}}`，`Retry-After: 5`（`routes.zig:128-147`）。 |

客户端建议：收到 503 + `code=draining` 时按 `Retry-After` 退避重试；维护结束后重试即可，不需换 key。

### 1.2 `stop.sh` 排空流程（rank0 是唯一 API 入口；worker 不收信号）

`stop.sh` 参数（环境变量，默认值）：

| 变量 | 默认 | 说明 |
|---|---:|---|
| `DRAIN_TIMEOUT` | `900` 秒 | 等待排空上限；**超时则非零退出且不停止任何容器**（重新运行或 `FORCE=1`） |
| `DRAIN_POLL_INTERVAL` | `1` 秒 | 轮询 `/health`、`/metrics` 间隔 |
| `DRAIN_STABLE_READS` | `2` | 连续读到 `status=draining` 且四项指标之和为 0 的次数（约 1s 一次）：graceful 引擎为 `requests_running + requests_waiting + prompt_disk_pending_saves + prompt_disk_pending_loads == 0` |
| `DRAIN_REQUIRE_PENDING_METRICS` | `0` | `0`：graceful 引擎缺少 pending 指标时 WARN 并回退为只等 `requests_running+requests_waiting`；`1`：缺指标直接 FAIL（fail-closed，不停止容器） |
| `DRAIN_FALLBACK_STABLE_SECONDS` | `15` 秒 | 旧引擎不公布 `graceful_drain=true` 时的 fallback 窗口（不发 SIGUSR1，并 warning 新请求无法被拒绝；只等 running+waiting） |
| `FORCE` | `0` | `FORCE=1` 跳过排空走旧停止路径并告警（在途请求与待落盘快照会被截断，仅在排空卡死时使用） |
| `STOP_TIMEOUT` | `30` 秒 | 每 rank `docker stop` 等待；同时校验返回码与容器状态（`exited`/`Running=false`/`ExitCode`），确认 exited 后才 `docker rm -f` |
| `DRY_RUN=1` | — | 只打印将排空/停止的对象，不做任何变更 |
| `MAINTENANCE_SECONDS` | `1800` 秒 | 手工执行 `stop.sh` 时写入 `state/maintenance.until`，恢复控制器在该时间前只观察不动作 |

流程（`stop.sh`）：

1. 手工调用时先取 `state/recovery.lock`，避免与恢复控制器并发；锁被占用则 busy-skip（WARN，不停止）。systemd 调用（带 `INVOCATION_ID`）或控制器/`start.sh`/`rollback.sh` 委托（`RECOVERY_LOCK_HELD=1`）跳过自身取锁与维护标记。
2. 检查 rank0 容器正在运行且 `GET /v1/capabilities` 的 `lifecycle.graceful_drain == true` → `docker kill -s SIGUSR1`；随后等待 `/health=draining` 且 `/metrics` 四项指标 `requests_running + requests_waiting + prompt_disk_pending_saves + prompt_disk_pending_loads` 均为 0 连续 `DRAIN_STABLE_READS` 次（每次先记录读取值，完成日志包含四项数值与 `pending_metrics=reported`）。
3. pending 指标缺失策略：新引擎应暴露 `tensorfold:prompt_disk_pending_saves` 与 `tensorfold:prompt_disk_pending_loads`；若 `graceful_drain=true` 但 `/metrics` 缺少任一指标，默认打印 `WARN: graceful_drain=true but /metrics lacks ...` 与 `DRAIN_WARN pending_metrics_missing; fallback=running+waiting`，按安全策略回退为只等 `requests_running+requests_waiting`（无法确认落盘归零）；设置 `DRAIN_REQUIRE_PENDING_METRICS=1` 时改为 `FAIL`（不停止任何容器）。
4. 超时：打印 `FAIL: drain timed out after ...s (health=..., requests_running=..., requests_waiting=..., prompt_disk_pending_saves=..., prompt_disk_pending_loads=..., pending_metrics=...)`，退出非零，**不停止任何容器**。
5. 逐 rank `docker stop -t STOP_TIMEOUT`，保存压缩日志（`LOG_KEEP=10` 份），确认退出后再移除容器；rank0 `ExitCode` 非 0（含 137/143）视为失败并保留容器供检查，不执行 `docker rm -f`。worker 上 `ExitCode=137`（SIGKILL：容器可能已被外部停止或 PID 1 未及时处理 SIGTERM）按“已停止”处理：记录 WARN、保存日志并 `docker rm -f`，不再因 137 尸体阻塞整个 stack 的停止/恢复（其他非 0 退出码仍 fail-closed 保留容器）。
6. 当前状态：新引擎已暴露 `tensorfold:prompt_disk_pending_saves` / `tensorfold:prompt_disk_pending_loads`（`server/metrics.zig`、`core/lane_host.zig`、`families/dsv41/lanes.zig`、`families/dsv41/native.zig`、`native/cuda.zig`），脚本与 mock 夹具已覆盖“pending>0 绝不停止、归零后才停止、缺指标 WARN 回退/strict 失败”；**2026-12-25 11:49:43–11:50:02 已在线上完成一次带在途请求的真机排空停启实测（结果见 §6.1）**。

systemd 侧：`dsv41-route-a.service` 为 `Type=oneshot` + `RemainAfterExit=yes` + `ExecStop=/root/route-a-1214/stop.sh`，`TimeoutStopSec=960`（`DRAIN_TIMEOUT 900 + STOP_TIMEOUT 30` 留余量），`Restart=no`，`OnFailure=dsv41-route-a-failure.service`。

验收（2026-12-25 已执行部分与剩余项）：已完成一次带 32,698-token 在途长请求的 `systemctl stop` → 排空 → 4 容器停止 → `systemctl start` 实测（在途请求 HTTP 200、draining 期间新推理 POST 返回 503 + `Retry-After: 5`、`pending_saves=1` 归零后才停止、排空 10s、总停止 17.06s、重启就绪 66.08s；详见 §6.1）。**尚未执行**：200K–1M 长请求的排空实测、排空后重放同一请求验证 `cached_tokens>0`、线上 `DRAIN_TIMEOUT=10` 超时反向测试与 `FORCE=1` 线上测试（后两者仅由 `scripts/test-stop-drain.sh` mock 夹具覆盖）。

---

## 2. 单一恢复编排器（`scripts/recovery-controller.sh`）

`reliability-single-recovery-controller`：把健康检查、`OnFailure`、重启、回滚收敛为**一个写者**和**一个全局熔断**，消除 restart↔rollback 竞态与重复整栈重启。

### 2.1 入口与锁

- 定时入口：`dsv41-route-a-recovery.timer`（每 **30s**）→ `dsv41-route-a-recovery.service` → `scripts/recovery-controller.sh --timer`。
- 失败入口：`dsv41-route-a.service` 的 `OnFailure=dsv41-route-a-failure.service` → `scripts/recovery-controller.sh --on-failure`；**只记录事件与状态，从不直接动作**。
- 共享锁：`state/recovery.lock`（flock；无 flock 时 mkdir 回退），`rollback.sh`、手工 `stop.sh` 与 `start.sh` 均遵循同一锁与 `active_lease` 契约；锁忙时追加 busy-skip 事件并退出 0（不排队风暴）。
- 状态文件：`state/recovery.json`（原子替换 + `.bak` 旧副本）；事件流：`logs/recovery-events.jsonl`（每条含 `requests_running`/`requests_waiting`/`metrics_http` 字段与 `detail` 证据）；维护标记：`state/maintenance.until`；动作前 active lease 带过期时间（`RECOVERY_LEASE_GRACE` 默认 120s，持有者崩溃后安全接管）。每次 timer 运行即写心跳 `last_heartbeat_epoch`/`last_heartbeat_at`，健康稳态刷新 `last_success_epoch`；`actions_last_hour` 每次 `state_save` 统一裁剪到滚动 1 小时（observer 与 ops-health 的 `ops` 检查以心跳 ≤900s 判活）。
- `start.sh` 启动开始获取 `state/recovery.lock`（fd 7，非阻塞重试 `START_RECOVERY_LOCK_ATTEMPTS` 默认 25 次 × `START_RECOVERY_LOCK_DELAY` 0.2s ≈5s；重试窗口后仍忙则明确失败提示 recovery 动作进行中），避免 `OnFailure` 日志记录进程仅持有锁数毫秒时与 `start.sh` 抢锁导致启动失败；随后检查 `state/recovery.json` 的未过期 `active_lease`：仅当 `action=restart` 且 `INVOCATION_ID` 非空（controller 的 `systemctl restart` 启动）允许继续；手工启动（无 `INVOCATION_ID`）或 `action=rollback` 等其它 lease 一律拒绝并提示等待；lease 已过期或 state 损坏时告警后继续。controller 在 `systemctl restart` 前已释放 flock 仅保留 lease，因此不会与 `start.sh` 死锁；`start.sh` 调用 `stop.sh` 时传入 `RECOVERY_LOCK_HELD=1` 避免二次取锁。`START_LOCK_CHECK_ONLY=1` 为 fixture 测试钩子（完成锁与 lease 校验后退出）。

### 2.2 阶段与策略

阶段：`HEALTHY`、`DEGRADED`、`RECOVERING`、`ROLLBACKING`、`ROLLED_BACK`、`COOLDOWN`、`NEEDS_OPERATOR`。

- **健康判定**：4 个 rank 容器均 Running **且** rank0 `/health` 200 且 `status=ok` **且** `/metrics` 可读出数值型 `requests_running`/`requests_waiting`；`status=draining` 视为有意排空，只观察不动作。`/metrics` 返回 401/403 时 controller 在进程内读取 `/run/dsv41-flash/api-key` 重试一次（永不打印/落盘 key）；指标不可读该次按不健康记录（`metrics=http/<code> running=? waiting=?`）。
- **审计证据**：`HEALTH_SUMMARY`、事件 JSON、事件 detail 与 `state/recovery.json.last_health_summary` 均包含 `requests_running`/`requests_waiting`；`route-a-status.sh` 显示 `last_health` 与最近事件的 running/waiting。
- **动作阈值**：连续 `RECOVERY_FAILURE_THRESHOLD=3` 次不健康才动作；动作是带超时的 `systemctl restart dsv41-route-a.service`（`RECOVERY_RESTART_TIMEOUT=1500`）并做事后校验。
- **全局熔断**：滚动 1 小时内最多 `RECOVERY_MAX_ACTIONS_PER_HOUR=3` 次自动动作；两次重启至少间隔 `RECOVERY_MIN_RESTART_INTERVAL=600` 秒。
- **连续失败**：连续 `RECOVERY_MAX_RECOVERY_FAILURES=3` 次恢复动作失败（含 rollback 失败）→ 进入 `NEEDS_OPERATOR`；该状态是粘性的，直到人工 `--reset` 前不执行任何自动动作（含再次 rollback），但检测到旧栈 active 仍优先归为 `ROLLED_BACK`。
- **AUTO_HEAL 观察期（默认）**：未设置或 `AUTO_HEAL=observe` 时，首次运行在 `state/recovery.json` 记录 `first_enabled_epoch` 与 `observe_until_epoch = first_enabled_epoch + 86400`（`RECOVERY_OBSERVE_SECONDS` 默认 86400s）及 `auto_heal_mode="observe"`、`observing=true`；观察期内失败继续记录/计数但**不执行 restart**（事件 `observe_only` 记录剩余时间）。到期后自动 `observing=false` 进入可动作状态。`AUTO_HEAL=1` 显式覆盖立即动作（供运维/故障注入验收）；`AUTO_HEAL=0` 永久禁用动作（observe-only）。systemd unit 不硬编码 `AUTO_HEAL`，默认即 observe。
- **AUTO_ROLLBACK**：默认 `0`（不自动切回旧栈）；非零时在连续恢复失败达到上限后委托 `rollback.sh`，通过 `RECOVERY_LOCK_HELD=1` 共享锁；失败后置 `NEEDS_OPERATOR`。
- **旧栈运行中**：检测到 `dsv41-flash-uncensored.service=active` → 状态 `ROLLED_BACK`，只观察，绝不在回滚后重启新栈。
- **维护窗口**：`maintenance_until` 或 `state/maintenance.until` 未到期 → 只观察不动作；`systemctl stop` 后的 `inactive` 与 disabled/masked unit 同样只观察不抢启。
- 其他模式：`--reset`（人工重置状态，保留 first_enabled/observe_until 窗口记录；同时清空 `last_action_kind`、`last_restart_epoch`、`last_rollback_epoch`，与 `last_action_ts=0` 保持一致）、`--help`。退出码：`0` PASS/observe、`1` WARN（degraded/cooldown）、`2` FAIL（动作失败或 NEEDS_OPERATOR）。

### 2.3 运维查询

```bash
# 只读状态总览（phase/连续失败/1h 动作数/last action/维护窗口/lease/readiness/最近事件）
/root/route-a-1214/scripts/route-a-status.sh
/root/route-a-1214/scripts/route-a-status.sh --json

# 状态文件与事件流
cat /root/route-a-1214/state/recovery.json
tail -n 20 /root/route-a-1214/logs/recovery-events.jsonl

# 人工重置（仅在解除 NEEDS_OPERATOR 后；会备份旧状态，保留观察期窗口记录）
/root/route-a-1214/scripts/recovery-controller.sh --reset

# AUTO_HEAL 默认 observe 24h；需要立即动作的验收/故障注入可显式覆盖（仅本次进程环境）：
# AUTO_HEAL=1 /root/route-a-1214/scripts/recovery-controller.sh --timer
```

`route-a-status.sh` 为**只读**（不写文件）；输出 `auto_heal: mode=... observing=... first_enabled=... observe_until=... remaining=...s` 与 `last_health: ... running=... waiting=...`；退出码 `0` HEALTHY/ROLLED_BACK、`1` DEGRADED/COOLDOWN/UNKNOWN、`2` NEEDS_OPERATOR。

### 2.4 线上验收（2026-12-25）

- **单写者与默认 observe 窗口**：rank0 仅 1 个 `dsv41-route-a-recovery.timer`（`OnActiveSec=30s`、`OnUnitActiveSec=30s`、`AccuracySec=5s`、`Persistent=true`，`ExecStart=recovery-controller.sh --timer`，`TimeoutStartSec=1800`）与 1 个 OnFailure（仅 `dsv41-route-a.service` → `dsv41-route-a-failure.service`，oneshot，`--on-failure` 只记录）；`Restart=no`；unit 无 `AUTO_HEAL` drop-in/硬编码（注释明确默认 observe）。`state/recovery.json`：`phase=HEALTHY`、`first_enabled_epoch=1798169300`（2026-12-25T11:28:20+08:00）→ `observe_until_epoch=1798255700`（2026-12-26T11:28:20+08:00，+86400s）、`auto_heal_mode="observe"`、`observing=true`。**2026-12-25 14:02 修复**：仅含 `OnBootSec`+`OnUnitActiveSec` 的周期 timer 在长时停止后重新 `enable --now` 时，因相对基准（上次 service 激活/开机）已过期，systemd 显示 active 但 `NextElapse=infinity` 不再触发；已将 recovery/observer/cost-sampler/prompt-cache-history/probe 五个周期 timer 的首触发改为 `OnActiveSec`（timer 激活时刻起算），重启后可正常排程（每日 `OnCalendar` 的 readiness/drift/storage-inventory 不受影响）。
- **故障注入初验（2026-12-25 11:52，已修复）**：对 rank3 执行 `docker stop` 时 worker PID 1 未注册 SIGTERM handler，容器等待超时后被 SIGKILL（`ExitCode=137`）；旧 `stop.sh` 把 worker 137 判 FAIL 保留容器，随后 `OnFailure` 与 controller restart 的 `start.sh` 抢 `recovery.lock`，导致第 3 周期 `restart rc=1 in 9s`、`0/4` 容器、进入 COOLDOWN，最后人工 `systemctl start` 63.12s 恢复。该失败暴露了 4 个代码缺口，均已修复：
  - worker `tf-dsv41-lanes` 增加显式 SIGTERM/SIGINT handler（`lanes.installFollowerSignals` + `follow()` 100ms 分片轮询停止标志），容器 PID 1 可正常退出；
  - `stop.sh` 对 worker `ExitCode=137` 按“已停止”处理（WARN + 保存日志 + `docker rm -f`），rank0 非 0 仍 fail-closed；
  - `start.sh` 获取 `recovery.lock` 改为有界重试（25×0.2s），容忍 `OnFailure` 记录进程的毫秒级持锁；
  - controller restart 动作结果以实时健康（4 容器 + `/health` + `/v1/models`）为准，`systemctl` 返回码仅记录审计。
- **故障注入复验（2026-12-25 12:33–12:35，PASS）**：先停 `dsv41-route-a-recovery.timer`，对 rank3 执行 `docker stop dsv41-route-a-tf`：**3s、rc=0、容器 `exited ExitCode=0`**（新 handler 生效）。随后 `AUTO_HEAL=1 recovery-controller.sh --once` 连续三轮：
  - 第 1/2 周期：耗时 2s/1s，`WARN degraded (1/3)`、`(2/3)`，未动作（`requests_running=0`/`requests_waiting=0`/`metrics_http=200` 审计字段齐全）；
  - 第 3 周期：耗时 83s（action 80s），输出 `PASS: recovery action restart succeeded in 80s (http=200 status=ok containers=4/4 metrics=http/200 running=0 waiting=0)`；事件流记录 `degraded`、`action_start`、`action_success`；`state/recovery.json` 回到 `phase=HEALTHY`、`consecutive_failures=0`、`consecutive_recovery_failures=0`、`active_lease={}`。
  - 恢复默认：启动 recovery timer 并执行一次默认 `--once`，state 恢复 `auto_heal_mode="observe"`、`observing=true`、`first_enabled_epoch=1798169300`、`observe_until_epoch=1798255700`；timer `active`。证据 `.probe/route-a/.gate-logs/recovery-retest-*.log`。
- **回滚演练（2026-12-25 12:35:42–12:36:54，PASS）**：停观察/成本/缓存/巡检/漂移/readiness/恢复/probe timers 后，在集群空闲条件下执行真实 `/root/route-a-1214/rollback.sh`：
  - 排空停止 route-a：1s drain 完成（pending 指标 0/0 reported），4 rank 容器依次退出 0 并移除（rank0 3s，worker 各 2s；新 worker SIGTERM handler 生效）；
  - 回滚切换旧栈：`ROLLBACK_OLD_STATE=active`，4 节点旧容器 `dsv41-flash-unc-tf` Up，`/health` 200，带 key `/v1/models` 200 且模型名 `DeepSeek-V4.1-Flash-1214-Uncensored`；`state/recovery.json` 置 `ROLLED_BACK`；`ROLLBACK_RC=0`，**总耗时 72s**；
  - 返回 route-a：停止旧服务后从回滚备份恢复 `dsv41-route-a.service` 并启动（78s 就绪），随后在最终文档/门禁同步后再次 `release-route-a.sh --apply` 完成标准发布（见下条）。
- **RTO 基线**：已按模板写入 `/root/route-a-1214/state/rto-baseline.json`（`schema=route-a-rto-baseline/v1`、`samples=3`、`cold_start_seconds=69.73`、`rollback_seconds=72.0`、`models_http_status=200`、`key_restored_from_backup=true`、`failure_reason=""`、`updated_at=2026-12-25T12:38:00+08:00`）。3 个 cold start 实测：11:50 维护启动 66.08s、11:53 人工恢复 63.12s、12:34 控制器 restart 80s；rollback 实测 72s。key 链路：live 与 `state/secrets/api-key` `cmp` 一致，停止/启动/回滚均未轮换 key；缺失 live 时的恢复路径由 `start.sh` fixture 覆盖；基线文件不含任何 key 内容。`recovery-readiness.sh --once` 因此达到 **12 PASS / 0 WARN / 0 FAIL，exit 0**（证据 `.gate-logs/readiness-final.log`）。

---

## 3. 每日恢复就绪度门禁（`scripts/recovery-readiness.sh`）

`dsv41-route-a-readiness.timer`（每日 **04:30**，`Persistent=true`）→ `dsv41-route-a-readiness.service`（oneshot，`TimeoutStartSec=600`）→ `scripts/recovery-readiness.sh`。

- **只读**：只写自身状态文件 `state/readiness-status.json`（旧副本 `.bak` + 原子替换）与 journal；**不打印/不落盘 key 内容**（只做 `stat`/字节数/`cmp -s`）。
- 检查项（`recovery-readiness.sh:1-33`）：

| 检查 | 内容 | 失败级别 |
|---|---|---|
| `key-live` | `/run/dsv41-flash/api-key` 可读、普通文件、非空 | FAIL |
| `key-backup` | `state/secrets/api-key` 存在、文件 0600 root、目录 0700 root，且 `cmp -s` 与 live key 一致 | 缺失/不一致 FAIL |
| `engram-files` | 4 rank 各恰好 2 个普通（非 symlink）`*.safetensors`，名称/大小一致（只 stat，不哈希 200 GB） | FAIL |
| `engine-sha` | 4 rank 三个关键 engine 产物 SHA-256 一致 | FAIL |
| `container-env` | 4 rank 容器 `TF_DS_PROMPT_DISK_TAG/…_GIB/…WINDOW/…STREAMS` 一致 | FAIL |
| `rollback-assets` | 旧 unit/drop-in/脚本/旧镜像/权重目录存在 | FAIL |
| `old-unit-verify` | `systemd-analyze verify` 旧 unit（可用时） | — |
| `ring-ssh` | 3 个环网 worker ssh 可达（从 `systemctl show` Environment 或 `scripts/local.sh` 解析，不用旧硬编码管理 IP） | FAIL |
| `old-local-addresses` | 旧 `local.sh` 仍硬编码不同（legacy 管理网）地址时的检查：若旧 unit 的 systemd `Environment` 已提供环网 worker（`WORKER/WORKER2/WORKER3`，`WORKER_SOURCE=systemd`），旧 `local.sh` 不参与回滚路径（`rollback.sh` 使用旧 unit Environment/环网 SSH），记为 PASS 并在 detail 中列出 legacy 地址；仅当旧 unit Environment 缺失、回滚被迫依赖旧 `local.sh` 时才 WARN | PASS/WARN |
| `manifest` | `rollback.sh`、unit、scripts SHA-256 与 `state/deploy-manifest.sha256` 一致；manifest 缺失为 WARN（`READINESS_MANIFEST_REQUIRED=1` 时 FAIL） | WARN/FAIL |
| `rollback-dry-run` | 执行 `rollback.sh --dry-run` 并检查退出 0 | FAIL |
| `rto-baseline` | `state/rto-baseline.json` 已记录且新鲜（`READINESS_RTO_MAX_AGE_DAYS=90`；缺失/过期 WARN）；要求 `samples>=3`、`cold_start_seconds>0`、`rollback_seconds>0`、cold/rollback ≤180s（3min RTO）、`stop_started_at`/`ready_at`/`updated_at` ISO 时间戳且 ready≥stop、`models_http_status`、`key_restored_from_backup`、失败演练需 `failure_reason`（模板见 `docs/rto-baseline-template.json`） | WARN |
| `api-whitelist` | tcp/8888 白名单运行态：`iptables` `DSV41_API` 链存在且规则符合（lo、10.0.0.0/8、192.168.0.0/16 ACCEPT、末尾 DROP）、`INPUT` 有跳转、`dsv41-api-whitelist.service` active+enabled、release 资产（脚本/unit）存在；`READINESS_API_WHITELIST_REQUIRED=1`（默认；设 `0` 可关闭该检查） | FAIL（要求时） |
| `host-whitelist` | 管理面白名单运行态：`DSV41_HOST` 链（tcp 22/5900/8090/9101；`ESTABLISHED,RELATED`、lo、10.0.0.0/8、192.168.0.0/16 ACCEPT、末尾 DROP）、`INPUT` 跳转、`dsv41-host-whitelist.service` active+enabled、release 资产存在；`READINESS_HOST_WHITELIST_REQUIRED=1`（默认；设 `0` 可关闭） | FAIL（要求时） |

- 检查项总计 **14 项**（原 12 + `api-whitelist` + `host-whitelist`）；`READINESS_API_WHITELIST_REQUIRED`/`READINESS_HOST_WHITELIST_REQUIRED` 默认 `1`，在无 iptables/公开套件环境可显式设 `0`。
- 退出码 `0=PASS`、`1=WARN`、`2=FAIL`；`route-a-status.sh` 与 `state/readiness-status.json` 展示最近结果。
- 可覆盖环境变量（夹具/测试）：`READINESS_ROOT`、`READINESS_STATE_DIR`、`READINESS_KEY_LIVE`、`READINESS_KEY_BACKUP`、`READINESS_MANIFEST`、`READINESS_ROLLBACK_DRY_RUN`、`READINESS_API_WHITELIST_REQUIRED`、`READINESS_HOST_WHITELIST_REQUIRED`、`READINESS_IPTABLES_BIN` 等（见脚本头部 36–66 行）。
- 当前实现状态：`key-live` 指向 `/run/dsv41-flash/api-key`；`start.sh` 启动时会把 live key 同步到 `state/secrets/api-key`（0600，目录 0700），live 缺失时从该备份恢复，两者皆无才失败退出。若备份尚未创建，门禁会明确报 FAIL/WARN（Value Plan 预期“暴露 key 备份缺失”），按既有 `life-1` 备份流程补齐后复跑应为 PASS。
- **2026-12-25 线上验收（初验 → 修复 → 复验）**：
  - 初验 `./scripts/recovery-readiness.sh --once` 为 exit 1（WARN），10 PASS / 2 WARN / 0 FAIL：`old-local-addresses`（旧 local.sh legacy 地址）与 `rto-baseline`（文件未写入）。
  - 修复：① `old-local-addresses` 在旧 unit systemd `Environment` 已提供环网 worker（`WORKER_SOURCE=systemd`）且 `rollback.sh` 不依赖旧 local.sh 时改为 PASS（detail 保留 legacy 地址）；仅当旧 unit Environment 无 worker、回滚被迫依赖旧 local.sh 时仍 WARN。② 按模板写入 3 次实测的 `state/rto-baseline.json`（见 §2.4）。
  - 复验（2026-12-25 12:39，`./scripts/recovery-readiness.sh --once`）：exit 0，**12 PASS / 0 WARN / 0 FAIL**，耗时 6s；`old-local-addresses` PASS（说明旧 local.sh 地址未参与回滚）、`rto-baseline` PASS（`age=0.0d cold_start_seconds=69.7 rollback_seconds=72.0 samples=3 models=200`），其余 key/engram/engine/container-env/rollback-assets/old-unit-verify/ring-ssh/manifest（147 条目）/rollback-dry-run 全 PASS。证据 `.probe/route-a/.gate-logs/readiness-final.log`。

---

## 4. 回滚（`rollback.sh`）

```bash
/root/route-a-1214/rollback.sh --dry-run   # 只读计划，不写任何文件
/root/route-a-1214/rollback.sh             # 真正回滚到 1214-Uncensored
```

- 取共享 `state/recovery.lock`；锁被占或控制器有未过期 lease → busy-skip 事件并退出 0。controller 调用时带 `RECOVERY_LOCK_HELD=1` 且自身持有 lease：允许直接执行，不重复取锁/不 busy-skip。
- 真实回滚开始前统一 `systemctl stop` + `systemctl disable` 所有 rank0 定时器（7 个契约 timer，若 unit 文件存在还含 `dsv41-ops-health.timer`；不停止 `recovery.service`，因为 controller 可能正是调用者）以及 rank3 `dsv41-route-a-probe.timer`（由 `WORKER3`/`ROLLBACK_PROBE_HOST` 解析）；任一 stop/disable 失败会事件记录 `timer_stop_failed` 并 **fail-closed** 置 `NEEDS_OPERATOR`。随后把 `state/recovery.json` 原子写为 `phase=ROLLBACKING`（保留调用者 lease，备份 `.bak`）；成功写 `phase=ROLLED_BACK`（清空 `active_lease`、记录 `last_rollback_epoch`）并追加 `rollback_done`；任何失败写 `phase=NEEDS_OPERATOR` + `needs_operator_reason` 并追加 `rollback_failed`（若由 controller 调用则保留 lease 直至 controller 重新取锁）。
- 失败时上述 timers 已处于 stop+disabled；人工修复并处理后需按需重新 `systemctl enable --now` 对应 timer / `recovery-controller.sh --reset`。
- 移除/覆盖新 unit 或已有 drop-in 前，先复制到 `state/rollback-backup/<timestamp>-<pid>/`；每次真实回滚追加审计事件到 `logs/recovery-events.jsonl`。
- 安装 `systemd/dsv41-flash-uncensored.rollback-env.conf`（`SOCKET_IFNAME=enp1s0f0np0`，补偿 ranks 1–2 的 `wlP9s9` down），重新启用并启动 `dsv41-flash-uncensored.service`，打印 health；保持原回滚语义。`--dry-run` 严格零写（不取锁、不写 state/opt 事件/备份，不调用 systemctl），仍打印计划并返回 0。
- 不改动 `/root/dsv41-1214` 原部署、权重、镜像或原 API key；回滚后新栈容器/unit 已移除，恢复控制器进入 `ROLLED_BACK` 只观察。

---

## 5. Timers 与 unit 清单

| unit | 触发 | 类型/说明 |
|---|---|---|
| `dsv41-route-a.service` | 开机/手工 | 主服务；`ExecStart=/root/route-a-1214/start-switchless.sh`，`ExecStop=/root/route-a-1214/stop.sh`，`OnFailure=dsv41-route-a-failure.service`，`Conflicts=dsv41-flash-uncensored.service dsv41-flash.service`；`After/Wants` 包含 `dsv41-fabric-routes.service`，`start.sh` 等待 worker SSH 就绪（默认 300s）；旧栈 wants 链接由 `release-route-a.sh --apply` 移入备份，旧 unit 软链接保留供回滚 |
| `dsv41-route-a-failure.service` | OnFailure | 只记录事件与状态（`recovery-controller.sh --on-failure`），不动作 |
| `dsv41-route-a-recovery.{service,timer}` | 每 30s | 单一恢复编排器（`--timer`） |
| `dsv41-route-a-readiness.{service,timer}` | 每日 04:30 | 只读恢复就绪度门禁 |
| `dsv41-route-a-observer.{service,timer}` | 每 30s | SLI 观测（见 `docs/observability.md`） |
| `dsv41-route-a-drift.{service,timer}` | 每日 05:20 | 部署 SHA-256 漂移检查（见 `docs/release.md`） |
| `dsv41-cost-sampler.{service,timer}` | 每 60s | 单位成本采样（见 `docs/cost.md`） |
| `dsv41-prompt-cache-history.{service,timer}` | 每 5min | prompt cache ROI 历史采样（见 `docs/prompt-cache.md`） |
| `dsv41-storage-inventory.{service,timer}` | 每日 03:40 ±600s | 存储只读巡检（见 `docs/storage-lifecycle.md`） |
| `dsv41-ops-health.{service,timer}` | 每小时（`RandomizedDelaySec=120`） | 只读运维健康巡检（failed units/timer liveness/心跳/遥测/阈值；见 `docs/observability.md`） |
| `dsv41-ops-failure.service` | OnFailure | 记录失败事件到 `logs/ops-alerts.jsonl` + syslog（`scripts/ops-alert.sh`，不动作；observer/readiness/drift/storage/cost/cache/ops-health 等 unit 的 `OnFailure=`） |
| `dsv41-api-whitelist.service` | 开机/手工 | 应用/撤销 tcp/8888 白名单（`ops/dsv41-api-whitelist.sh apply\|flush`） |
| `dsv41-host-whitelist.service` | 开机/手工 | 应用/撤销管理面白名单（`ops/dsv41-host-whitelist.sh apply\|flush`，tcp 22/5900/8090/9101） |
| `dsv41-route-a-probe.{service,timer}` | rank3 每 60s | 外部合成探针（见 `docs/observability.md`） |

8 个 rank0 timer（7 个契约 timer + `dsv41-ops-health.timer`）由 `release-route-a.sh --apply` 在 rank0 安装并 `enable` + `restart`；`dsv41-api-whitelist.service`/`dsv41-host-whitelist.service` 在服务健康后由 `--apply` `enable` + `restart` 生效；`dsv41-route-a-probe.{service,timer}` + `scripts/external-probe.sh` 由 `--apply` 安装到 rank3（`WORKER3`）并启用。`--no-restart` 安装文件/unit 与 engine 并更新 manifest，但不启用 timers/白名单 unit/rank3 probe；`--engine-only` 只更新 engine 与 manifest（会全量重建 deploy manifest，见 `docs/release.md`）。

---

## 6. 验收记录（2026-12-25 实测与剩余项）

### 6.1 排空停启（线上实测，PASS）

证据：`.probe/route-a/accept-20261225/drain-stop-result.json`（`drain-stop-test.py`，2026-12-25 11:49:43–11:50:02+08:00）与 `start-rto-result.json`（11:50:13–11:51:22+08:00）。

- 基线：`/health` 200 `ok`；`requests_running=0`、`requests_waiting=0`、`prompt_disk_pending_saves=0`、`prompt_disk_pending_loads=0`；kvcache 210 个 `.tfsnap`。
- 在途请求：发起 32,698-token 长请求（`max_tokens` 使 prefill 显著），0.203s 时观测到 `requests_running=1`；执行 `systemctl stop dsv41-route-a.service`（`ExecStop=stop.sh`）后，3.233s 观测到 `/health=draining`。
- draining 期间新请求：新发短推理 POST 返回 **HTTP 503**，body 含 `"code": "draining"`、响应头 `Retry-After: 5`；共 46 个 draining 采样。
- pending disk 等待：`prompt_disk_pending_saves` 在 t=9.697–10.505s 的 5 个采样点为 1（`prompt_disk_pending_loads` 始终 0）；`stop.sh` 等到 `requests_running+requests_waiting+prompt_disk_pending_saves+prompt_disk_pending_loads==0` 连续 2 次才停止，journal：`Drain complete in 10s: /health status=draining, requests_running=0 requests_waiting=0 prompt_disk_pending_saves=0 prompt_disk_pending_loads=0 pending_metrics=reported (2 consecutive reads)`。
- 在途结果：长请求最终 **HTTP 200**、`finish_reason=stop`、内容校验通过（`long_request.ok=true`；prompt_tokens=32702、completion=9、prefill 10.697s、wall 10.83s）；容器访问日志为 200。
- 落盘：kvcache 新增 `e7f1896239fb8db8a7bbb54069fd4fe8ebd7dc9377b6a6dc73639cb2234030aa.tfsnap`（34,025,936 B）；引擎日志 `prompt disk counts (shutdown): saves submitted 1 ok 1 failed 0 canceled 0; loads ok 16 failed 0 ... fatal 0`。
- 耗时：`stop.sh` 总耗时 **17.06s**（排空 10s + 停 4 容器 3–4s；`stop_elapsed_lt_timeout=true`，`DRAIN_TIMEOUT=900`）；`containers_after_stop` 显示 4 节点容器均已移除；journal 无 `cut off`/`force` 行，`stop.sh` 返回 0 并输出 `PASS`。
- 重启 RTO 实测：`systemctl start dsv41-route-a.service` 调用 64.65s，启动后 **66.08s** 就绪（`/health` ok、`/v1/models` 200、4 容器 Running）；启动扫描 `rank 0 211 snapshot(s), 40006 MiB of 204800 MiB`，`startup_error_lines=[]`，`passed=true`。
- **未执行项**：200K–1M 长请求排空、排空后重放同一请求验证 `cached_tokens>0`、线上 `DRAIN_TIMEOUT=10` 超时反向测试与 `FORCE=1` 线上测试均**未执行**（后两者由 `scripts/test-stop-drain.sh` mock 夹具覆盖）。

### 6.2 故障注入（线上实测，复验 PASS，见 §2.4）

- 已执行（初验失败后修复并复验）：2026-12-25 12:33 对 rank3 执行 `docker stop dsv41-route-a-tf`（3s、rc=0、`ExitCode=0`，新 SIGTERM handler 生效）；显式 `AUTO_HEAL=1 recovery-controller.sh --once` 第 1/2 周期 degraded (1/3)/(2/3) 不动作，第 3 周期触发 **1 次** `restart` 动作并成功（80s，`http=200 status=ok containers=4/4`），事件流记录 `degraded`/`action_start`/`action_success`，`state=HEALTHY`、`consecutive_failures=0`；随后恢复 timers 与默认 `AUTO_HEAL=observe`（`observing=true`、`observe_until=1798255700`）。
- 已执行（回滚演练）：真实 `rollback.sh` 72s 切换到旧栈（4 容器 Up、`/v1/models` 200、`DeepSeek-V4.1-Flash-1214-Uncensored`、`state=ROLLED_BACK`），随后恢复 route-a 并重新发布；详见 §2.4。
- 未执行：rank0 容器停机注入、`kill -9` controller 中途接管、`NEEDS_OPERATOR` 3 连败路径等线上演练（mock 单测见下）。

### 6.3 单元/夹具测试与只读检查

1. `PATH` mock docker/ssh/systemctl 单测：`scripts/test-recovery-controller.sh` 覆盖 rank0/worker down、health 500、第 3 次才动作、仅 1 次 restart、锁竞争 busy-skip、rollback 中只观察、连续失败转 NEEDS_OPERATOR、lease 过期接管、AUTO_HEAL 默认 24h 观察期与到期后动作、`AUTO_HEAL=1` 覆盖、`/metrics` requests 证据（含 in-process key 鉴权重试且不打印 key）、metrics 不可读按不健康、disabled/masked unit、损坏 state JSON、动作超时、kill -9 辅助进程后租约过期安全接管不重复动作、rollback 失败置 NEEDS_OPERATOR；`scripts/test-stop-drain.sh` 覆盖 pending_saves/pending_loads>0 不停止、归零后才停止、pending 指标缺失 WARN 回退与 strict 失败、排空超时/`FORCE=1`、`start.sh` recovery.lock busy/active_lease 手工拒绝/`INVOCATION_ID` restart 允许/rollback 拒绝/过期与损坏 state 允许。**HTTP 503 拒绝新推理**由 Zig 集成测试 `server/drain_test.zig:154-273` 与 `server/drain_signal_test.zig:279-346` 覆盖（`draining` 下四条推理路由返回 503 + `Retry-After: 5`，health/metrics/tokenize/capabilities 仍用）。2026-12-25 发布门禁 `gate-summary.json`：807 tests passed（10 suites，含 `server_tests` 125/127、`engine_api_tests` 73/73 等，唯一失败为允许的 `direct_io` baseline）。
2. 现网只读：`scripts/recovery-readiness.sh --once`（**12 PASS / 0 WARN / 0 FAIL，exit 0**，见 §3）、`scripts/route-a-status.sh`（`PASS: route-a recovery phase=HEALTHY`，rc=0）、`scripts/drift-check.sh`（发布后 `DRIFT PASS` 并与 manifest 一致）、`rollback.sh --dry-run`（退出 0）。
3. 维护窗口故障注入与回滚演练：见 §2.4 与 §6.2（worker SIGTERM 正常退出、显式 AUTO_HEAL=1 单次 restart 80s 成功恢复 4/4、真实 rollback 72s 旧栈可用并重新发布；rank0 停机注入与 kill -9 controller 线上演练未执行）。
4. RTO 基线：`state/rto-baseline.json` 已写入并通过 readiness 校验（`samples=3`、`cold_start_seconds=69.73`、`rollback_seconds=72.0`、`models_http_status=200`、`key_restored_from_backup=true`、`updated_at=2026-12-25T12:38:00+08:00`）；3 个实测 cold start 为 66.08s / 63.12s / 80s，rollback 实测 72s。`start.sh` 在停止/移除旧容器**之前**运行 `advisory_readiness_gate`（timeout 60s，FAIL/WARN 只告警不阻断），并以 `READINESS_ALLOW_NO_CONTAINER=1` 让冷启动/systemd restart 后容器缺失时 container-env 降级为 WARN（其余 11 项仍校验）。

### 6.4 整机重启自启动实测（2026-12-25，PASS）

- 16:55:36 对 4 节点执行 `systemctl reboot`；4 节点 `boot_id` 全部变化（rank0 `d306ace2-8b8c-459a-ba44-795c1239785a`、rank1 `1090e0f7-16c3-4106-aff0-d9f35ee93cc9`、rank2 `5d6bcb30-3651-4f18-9fcb-57071bb9060f`、rank3 `16adaa07-2b96-487d-8d27-0a02b351eda7`，此前均已连续运行 8 天）。
- 时间线：rank0 16:56:08 启动；16:56:34 systemd 自动拉起 `dsv41-route-a.service`（`enabled`；旧 `dsv41-flash-uncensored.service` 的 `multi-user.target.wants` 链接 absent、`/etc/systemd/system` unit 软链接 present）；16:56:45 `[start.sh] API key: restored /run/dsv41-flash/api-key from persistent backup (0600)`；16:57:43 `dsv41 prompt disk: rank 0 249 snapshot(s), 43320 MiB of 204800 MiB`；16:57:50 `Server answered after 39s`、smoke test OK、4 容器 Running；从触发 reboot 到全栈就绪 **141s**。
- 复验（分时点）：`systemctl is-active/enabled=active/enabled`、`systemctl is-system-running=running`、readiness **12 pass / 0 warn / 0 fail**、`drift-check` **DRIFT PASS: 150 files**、`route-a-status` `phase=HEALTHY, containers=4/4, running=0`、live key 与备份 `cmp` 相等、7 个 rank0 timers 与 rank3 probe timer 恢复排程/执行、`/v1/models`（Bearer）200。**`systemctl --failed` 需分时点读**：16:57:56 的 `reboot-verify-20261225.log` 第 40 行实际记录 **`failed=1`**（`dsv41-route-a-observer.service` 冷启动早于 route-a 就绪的 3 次瞬态 FAIL，约 16:58:10 自行恢复）；16:58 之后定点复核（18:21/18:33）`systemctl --failed` 为 **0**。该冷启动瞬态已在第二轮复审修复（observer.service `After=dsv41-route-a.service` + 启动 360s/300s 宽限期降级 WARN，build-34 发布后生效）。证据 `.gate-logs/reboot-verify-20261225.log`。
- 本次固化修复：① `release-route-a.sh --apply` 新增 `ensure_boot_activation`（enable route-a；仅把旧 wants 链接可逆移动到 `state/releases/<ts>/backup/`，保留 unit 软链接作为 rollback asset；曾试过 `systemctl disable`，会删除 `/etc/systemd/system` 旧 unit 软链接，已恢复并改为 mv 方案）；② `dsv41-route-a.service` 增加 `After/Wants=dsv41-fabric-routes.service`；③ `start.sh` 增加 `wait_for_workers`（`WORKER_WAIT_TIMEOUT` 默认 300s）覆盖 worker 尚未完成启动的窗口。

### 6.5 第二轮复审 build-34 发布与验证（2026-12-25 20:33–20:41，PASS）

- 全量 `--apply --yes` 发布 `20261225-203359`（preflight `pass=44 warn=4 fail=0`、apply `pass=53 warn=4 fail=0`、wall 101s、132 files/units、8 timers + `dsv41-api-whitelist.service`/`dsv41-host-whitelist.service` + rank3 probe enabled、`snapshot_engine_version=route-a-poc-v2`、备份 `state/releases/20261225-203359/backup/`），引擎 build-34 4 节点 manifest `c0e7185b4af5…`（`native=96d3827350b0… lanes=ccf15feb0c22… lib=934b23ec281b…`）。
- 首次发布后 readiness/drift 暴露 `DSV41_HOST` 规则校验 bug：实际 `iptables -S` 输出 `-m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT`（与添加时的 `ESTABLISHED,RELATED` 顺序不同）→ 修复为同时接受两种顺序（`drift-check.sh`/`recovery-readiness.sh`）；随后 `ops-health --once` 暴露 timer liveness 解析 bug（多 timer `systemctl show` 的 `LastTriggerUSecMonotonic` 字段位于 `Id` 之前导致错位，且真实 systemd 返回人类可读时长 `3h 41min 24.1s` 而非微秒）→ 改为逐 timer 查询并兼容两种格式（自测新增 `human_monotonic_pass`，8/8 PASS）。两者经 `--apply --yes --no-restart` 发布 `20261225-203637`/`203908`/`204134`/`204247`（最后一轮为文档同步；服务未重启）。
- 最终验证：`/health` ok、`/v1/models` 200、readiness **14 pass / 0 warn / 0 fail**、`DRIFT PASS: 152 files`、8 timers active+enabled、两白名单 unit active+enabled（`DSV41_API`/`DSV41_HOST` 链已生效）、`systemctl --failed`=0、`ops-health --once` 8 PASS / 1 WARN（`unit-cost-report` 历史遥测缺口，exit 1 属允许）、`recovery.json` 经 `--reset` 清除历史 action 元数据后心跳/字段一致（heartbeat age 4s）。
