# route-a 发布、预检门禁与 SHA-256 漂移检查（release）

`cost-ops-release-preflight-drift` 把 route-a 发布收口为一条命令：4 节点 build-key/容量预检门禁 + 原子安装备份 + SHA-256 漂移定时检查。脚本：`release-route-a.sh`、`scripts/drift-check.sh`；timers：`dsv41-route-a-drift.{service,timer}`。

> 默认 `--dry-run` **零写**；只有 `--apply` 才备份/安装/切换。`--apply` 在非交互环境必须加 `--yes` 且要求 root。脚本不打印或落盘任何 API key 值（仅 stat/字节数/权限）。

---

## 1. 发布包契约（payload）

默认发布目录：`/root/upgrade-1214/route-a/release`（可用 `--payload DIR` 覆盖），包含：

```text
release/
├── route-a/          # 与 staging .probe/route-a/deploy/ 镜像：release-route-a.sh start.sh stop.sh rollback.sh start-switchless.sh README.md scripts/ systemd/ ops/ tools/ docs/ archive/
├── route-a-poc.patch # 可选但推荐：补丁 sha256 记入 manifest.json（缺失 WARN 并记录 status=missing）
├── engine/           # ReleaseFast 构建前缀；关键产物 native/bin/tensorfold-native、bin/tf-dsv41-lanes、lib/libtfgrammar.so
└── gate-logs/        # test-last.log、gate-summary.json、native-build.log/native-last.log、realprobe-last.log（门禁结果）
```

门禁日志要求：

- 优先读取 `gate-logs/gate-summary.json`：必须存在、可解析、`ok=true`；文件 mtime 与 JSON 内 `timestamp` 均须 ≤ `RELEASE_GATE_MAX_AGE_HOURS`（默认 **24 小时**）；`suites` 必须含 `snapshot_disk`/`snapshot_store`/`prompt_cache`/`lanes`/`native`（passed>0、failed=0、rc=0）、`docs_check`（rc=0）、可选 `server_tests`（failed=0）与 `build_test`（仅允许 1 failed 且 baseline 含 direct_io）。
- `gate-logs/realprobe*.log` 必须存在、新鲜且所有 `RC=`/`PROBE_RC=` 均为 0。
- 缺失 `gate-summary.json` 时回落解析 `gate-logs/test-last.log`：要求 snapshot_disk / store / prompt_cache / lanes / native、`docs_check` RC=0、`direct_io`-only `build_test` 与 `build_test_full`、realprobe/native build `RC=0` 均满足。

模板/脚本关注文件（`ROUTE_A_REQUIRED_FILES`）：`release-route-a.sh`、`start.sh`、`stop.sh`、`rollback.sh`、`start-switchless.sh`、`README.md`、`scripts/local.sh`、`scripts/config.sh`、`scripts/drift-check.sh`、`tools/gen-api-docs.js`、`tools/docs-check.sh`、`docs/api-reference.md`、`docs/openapi.json`、`systemd/dsv41-route-a.service`、`systemd/dsv41-flash-uncensored.rollback-env.conf`。

---

## 2. 命令与选项

```bash
cd /root/route-a-1214
./release-route-a.sh --dry-run                 # 默认模式：只读预检 + JSON 摘要，零写
./release-route-a.sh --apply --yes             # 备份 → 安装 → 切换 → 校验 → 启用 timers/rank3 probe
./release-route-a.sh --apply --yes --no-restart   # 安装文件/units/engine/manifest，不重启、不启用 timers / rank3 probe
./release-route-a.sh --apply --yes --engine-only  # 仅备份/分发/校验 engine 并更新 manifest
./release-route-a.sh --self-test               # mock ssh/docker/systemctl/curl 的本地夹具测试，不写生产
```

`--self-test` 的 mock docker 支持 `inspect`、`ps` 与 `logs`：`logs` 从 node mockdir 读取可配置日志文件 `container.log`（持久输出）和 `container.fatal_once`（一次性 fatal 夹具行，读出后重命名为 `.consumed`），用于验证 fatal/panic 日志触发自动回滚的路径；完整用例清单见 §7。

| 选项 | 行为 |
|---|---|
| `--dry-run`（默认） | 只读预检；输出 `PREFLIGHT PASS|FAIL (pass=.. warn=.. fail=..)` 与一行 `RELEASE_JSON {...}`；PASS=0 / WARN=1 / FAIL=2；任何写操作都不执行 |
| `--apply` | 需要 root；非交互需 `--yes`；先完整预检 PASS，再取 `state/release.lock`（失败自动回滚备份） |
| `--yes` | 跳过交互确认 |
| `--no-restart` | 安装 route-a 文件/units 并分发 engine、写 manifest；**不**停/启服务、**不**启用 timers、**不**启用白名单 unit、**不**安装 rank3 probe |
| `--engine-only` | 只备份/分发/校验 engine、更新 manifest（`--engine-only` 仍**全量重建** deploy manifest：route-a 全部文件 + engine 全部文件 + 已安装 units），不重启 |
| `--payload DIR` | 指定发布 payload 目录（默认 `/root/upgrade-1214/route-a/release`） |
| `--self-test` | 在隔离 fixture 中运行预检/安装/回滚/漂移等测试（dry-run、archive 缺失、symlink engram、engine 不一致、quota 不一致、磁盘不足、gate 交叉校验、kit tamper/allowlisted warn、Engram header 不一致、fatal 日志回滚、真实 `fatal channel error` 无冒号行回滚、正常 `fatal 0`/`non-fatal` 负向夹具、未登记文件 drift WARN、完整 engine manifest 校验、`--engine-only` 全量 manifest、failed-new 回滚、prune 非 payload 文件、白名单运行态 drift、`snapshot_engine_version` 常量校验等；共 140 条断言，详见 §7） |

---

## 3. 预检项（`--dry-run` 全跑，零写）

| 分组 | 检查内容 |
|---|---|
| `payload_config` | 载入 payload 的 `scripts/config.sh` + `scripts/local.sh`（环境覆盖）；校验 `PROMPT_DISK_TAG`/`PROMPT_DISK_GIB` 正整数、`POOL`/`PARALLEL` 正整数、`PROMPT_CACHE_GIB`/`THINKING_BUDGET` 等；打印 `TAG/GIB/WINDOW/STREAMS/PROMPT_CACHE_GIB/THINKING_BUDGET`（不含 key） |
| `payload_structure` | `route-a/`、`engine/`、`gate-logs/` 与 `scripts/` `systemd/` `ops/` `tools/` `docs/` `archive/` 存在；必需文件存在且非 symlink；`route-a/` 下（maxdepth 4）不得有任何 symlink；含 15 个 cluster unit + 2 个 rank3 unit（`dsv41-route-a-probe.{service,timer}`）+ 5 个 ops/whitelist unit（`dsv41-ops-failure.service`、`dsv41-ops-health.{service,timer}`、`dsv41-api-whitelist.service`、`dsv41-host-whitelist.service`）与 4 个新脚本（`scripts/ops-health.sh`、`scripts/ops-alert.sh`、`ops/dsv41-api-whitelist.sh`、`ops/dsv41-host-whitelist.sh`）及 `scripts/external-probe.sh` |
| `payload_syntax` | 所有 shell `bash -n`；Python 内存编译（`__pycache__/*.pyc/*.pyo/*.bak.*` 非发布产物统一忽略） |
| `python_compile` | 对 payload Python 文件在临时副本上 `python -m py_compile`（忽略 `__pycache__`/`*.pyc`/`*.bak.*`） |
| `payload_engine` | `engine/` 关键产物存在/非 symlink 且计算 SHA-256，生成确定性文件清单摘要（`PAYLOAD_ENGINE_MANIFEST_SHA256`） |
| `gate` | `gate-logs/gate-summary.json` 文件 mtime 与内嵌 `timestamp` 均新鲜、`ok=true`、`suites` 完整（含 `docs_check` 与 direct_io-only `build_test`）；**每个**匹配到的 `realprobe*.log` 与 native build 日志都必须新鲜且全部 `RC=0`（任一缺失/非 0 即 FAIL）；同时交叉校验 `test-last.log` 存在的 core suite 计数与 summary 一致；或 `test-last.log` 满足全部回归项（含 `docs_check` RC=0、必须同时存在并校验 `build_test` 与 `build_test_full`、realprobe/native 全部 RC=0） |
| 每节点（rank0..rank3） `node_reachable` | 只读探针经本机/环网 SSH 返回主机名、engine 目录等；任一节点不可达 → FAIL 并跳过跨节点一致性 |
| 每节点 `engine_hashes` | 3 个关键 engine 产物可读并哈希 |
| 每节点 `engram` | engram 目录恰好 2 个**普通文件**（非 symlink）`model-00047-of-00048.safetensors`、`model-00048-of-00048.safetensors`；大小与 **build-key 头部摘要**（8 字节 header length + JSON header，最多 256 MiB；异常夹具回退 4096 字节）跨 4 节点一致 |
| 每节点 `model_assets` | `config.json`、`token_map`、kit 文件数、`SHA256SUMS` sha、按 `SHA256SUMS` 列出的全部文件实际内容摘要 `MODEL_KIT_CONTENT_SHA`，以及 `sha256sum -c` 校验状态：`bad` 判 FAIL；仅 `vision/gate_bias_vl.safetensors` 这一已知可选 vision bias 与 SHA256SUMS 不一致时输出 `model_assets_kit` WARN（仍需 4 节点实际内容一致） |
| 每节点 `container_env` | 运行容器存在，`TF_DS_PROMPT_DISK_TAG/GIB/WINDOW/STREAMS` 与 payload 配置一致 |
| 每节点 `disk` | 根盘可用 ≥ `quota + 10% + 5 GiB`（`DISK_HEADROOM_PERCENT=10`、`DISK_HEADROOM_FLOOR_GIB=5`；quota=200 GiB 时需 ≥225 GiB） |
| 每节点 `memory` | `MemAvailable ≥ RELEASE_MIN_AVAILABLE_MIB`（默认 **20480 MiB**）；`SwapUsed` 当前仅记录用于诊断/后续基线对比，**未设 swap 增量硬门槛**（value plan §2d 的 swap 增量需先有基线后再启用） |
| `port` | rank0 端口（默认 8888）在监听；worker 端口空闲 |
| `api_key`（rank0） | `/run/dsv41-flash/api-key` 为可读、普通、非空文件（仅记录字节数与 mode，**值从不打印**）；mode 非 600 给出 WARN |
| `rollback_assets` | 旧 unit、rollback drop-in、白名单 unit 与 `/etc` 旧 unit 软链接存在 |
| 跨节点 | `engine_cluster_equal`（4 节点当前 engine 一致；与 payload 相同/不同均 PASS 并提示是否升级）、`engram_sizes`（4 节点大小与 header sha 一致）、`model_assets_cluster`（config/token_map/kit 文件数/SHA256SUMS/实际内容摘要一致）；`vision/gate_bias_vl.safetensors` 若与 SHA256SUMS 不一致仅在 4 节点实际内容一致时以 WARN 暴露 |
| `payload_patch` | `route-a-poc.patch`（或环境变量 `PAYLOAD_PATCH_FILE` 指定的路径）存在时记录 sha256；缺失给出 WARN 且 manifest.json 记录 `status=missing` |
| `snapshot_engine_version` | 从 payload patch/元数据提取 `snapshot_engine_version = "..."` 常量（可用 `RELEASE_SNAPSHOT_ENGINE_VERSION` 覆盖，`RELEASE_SNAPSHOT_ENGINE_VERSION_EXPECTED` 校验）；缺失仅 WARN（过渡），格式非法/与期望不符 FAIL；值/Source/status 记录到 preflight 和 `manifest.json` 的 `snapshot_engine_version:{value,source,status}`。TAG 仍隔离权重/kit/配置，保存态布局常量用于变更边界判断 |

预检任一 FAIL → `PREFLIGHT FAIL`、输出 JSON、退出非零、**不写任何文件、不动服务**。

---

## 4. `--apply` 执行顺序（含失败自动回滚）

`apply_release`（`release-route-a.sh` 的 `apply_release()` 函数；可用 `grep -n '^apply_release()' release-route-a.sh` 定位）：

1. 确认（`--yes`）→ 初始化 `RELEASE_TS` 与 `state/releases/<ts>/`（日志、锁、备份目录）。
2. 再次 `python -m py_compile`（失败即退出，未改任何文件）。
3. `backup_all`：备份 route-a 文件、units（含新增 ops/white-list 脚本与 unit）、engine、旧 `deploy-manifest.sha256` 到 `state/releases/<ts>/backup/`，写 `SHA256SUMS` 并校验备份。
4. `prune_non_payload_files`：把 BASE 下不属于 payload allowlist 的文件/废弃产物（外部 refusal probe 脚本、`__pycache__`/`*.pyc`/`*.bak.*` 等）**移动**到 `state/releases/<ts>/backup/pruned/`（只移动不删除，避免被 manifest 吸收或触发 untracked WARN）。
5. `install_route_a_files`：逐文件临时文件 + `mv` 原子安装（含 shebang 的脚本安装为 0755，其余文件 0644；systemd unit 0644；`__pycache__`/`*.pyc`/`*.pyo`/`*.bak.*` 非发布产物不安装），记录 `installed-new-files.txt`，随后 `verify_installed_route_a` 校验安装后 SHA-256 与 payload 一致（非发布产物跳过）。
6. 若 `--no-restart`：分发/校验 engine、写 manifest，结束（不重启、不启用 timers/白名单 unit/probe）。
7. 停恢复 timer → `systemctl stop dsv41-route-a.service`（走 `ExecStop=stop.sh` 排空）→ 向 rank0..rank3 分发 engine 并校验 3 个关键产物 → `systemctl start dsv41-route-a.service`。
8. `poll_ready`：等待服务就绪（`RELEASE_READY_TIMEOUT` 默认 240s）；就绪条件除 systemd active、`/health` 200、Bearer `/v1/models` 200、4 容器 Running 外，还只读扫描 rank0 与 3 个 worker 容器近 5 分钟日志中的真实 fatal/panic 行（`(^|[^[:alnum:]_-])(fatal([^[:alnum:]_-]|$)|panic:)`，覆盖无冒号的 `dsv41 prompt disk: fatal channel error (...)` 与 `fatal N>0` counts；仅排除正常启动的 `prompt disk counts ... fatal 0` 与 `non-fatal`/`not fatal` 文案；发现即失败，不发推理 POST）。
9. 写 manifest：`state/deploy-manifest.sha256` 与 `state/releases/<ts>/manifest.json`（发布身份、payload/engine hash、`route_a_poc_patch` 状态/sha256、gate 信息、`snapshot_engine_version`、timers_enabled、白名单/rank3 probe 状态、deploy manifest 路径；**不含任何 key**）。deploy manifest 只收录 payload allowlist（payload `route-a/` 文件、`engine/` 全部文件、payload 中已安装 cluster units；不扫描吸收宿主机外部文件）。
10. 固化开机自启：`ensure_boot_activation` 确保 `dsv41-route-a.service` enabled；若旧 `dsv41-flash-uncensored.service` 的 `multi-user.target.wants` 链接存在，则**移动**到 `state/releases/<ts>/backup/disabled-dsv41-flash-uncensored.service.wants`（不调用 `systemctl disable`，保留 `/etc/systemd/system/dsv41-flash-uncensored.service` unit 软链接作为 rollback asset；若该软链接缺失则恢复指向 `/root/dsv41-1214/systemd/dsv41-flash-uncensored.service`）。
11. 启用 rank0 的 8 个 timer（7 个契约 timer + `dsv41-ops-health.timer`，即 `dsv41-route-a-recovery/readiness/observer/drift/cost-sampler/prompt-cache-history/storage-inventory/ops-health`），启用 `dsv41-api-whitelist.service` 与 `dsv41-host-whitelist.service`（`enable` + `restart`，应用 `DSV41_API`/`DSV41_HOST` 链），并安装/启用 rank3 `dsv41-route-a-probe.{service,timer}` + `scripts/external-probe.sh`（`WORKER3`，需 payload 存在文件）。
12. 任一步失败：按备份 `restore`（`rollback_after_failure`），本 release **新增**且旧备份不存在的文件/unit 移到 `state/releases/<ts>/backup/failed-new/`（files 与 units 分开），输出 `ROLLBACK: ...` 与 FAIL JSON；服务已健康但 timer/白名单/probe 失败时保留服务运行并报 FAIL 供人工处理。

成功输出 `RELEASE RESULT PASS`、`RELEASE_JSON`（含 `status`、`preflight`、`gate`、`engine_manifest_sha256`、`timers_enabled`、`rank3_probe`、`deploy_manifest`、`manifest_json` 等字段）；退出码 `0=PASS`、`1=WARN`、`2=FAIL`。

---

## 5. 漂移检查（`scripts/drift-check.sh`）

- **只读【无需回滚】**：不写任何文件、不自动修复。
- 对比对象：运行中的文件、engine 产物、已安装 systemd units ↔ `/root/route-a-1214/state/deploy-manifest.sha256`（仅 `release-route-a.sh --apply` 可写该 manifest）。
- 判定：
  - **FAIL(2)**：manifest 缺失/格式错误；被跟踪文件缺失、被改或变成 symlink；白名单运行态缺失或规则不符（`DRIFT_WHITELIST_REQUIRED=1` 默认：`INPUT` 到 tcp/8888 `DSV41_API` 跳转 + 链规则 lo/10.0.0.0/8/192.168.0.0/16 ACCEPT/DROP；tcp 22/5900/8090/9101 到 `DSV41_HOST` 跳转 + 链规则 `ESTABLISHED,RELATED`/lo/10.0.0.0/8/192.168.0.0/16 ACCEPT/DROP；无 iptables 也按失败报告；设 `DRIFT_WHITELIST_REQUIRED=0` 可跳过）。
  - **WARN(1)**：被跟踪目录中出现未登记的额外文件（非发布产物 `__pycache__/*.pyc/*.pyo/*.bak.*` 忽略，不计 WARN）。
  - **PASS(0)**：全部一致。
- 用法：
  ```bash
  /root/route-a-1214/scripts/drift-check.sh
  /root/route-a-1214/scripts/drift-check.sh --manifest /path/to/deploy-manifest.sha256
  ```
- 定时：`dsv41-route-a-drift.timer` 每日 **05:20**（`Persistent=true`）→ `dsv41-route-a-drift.service`（只读，`TimeoutStartSec=180`；`OnFailure=dsv41-ops-failure.service`）；`--no-restart`/`--engine-only` 也会调用 `build_deploy_manifest` **全量重建** `state/deploy-manifest.sha256`（payload allowlist：route-a 全部文件 + engine 全部文件 + payload 已安装 cluster units；`--engine-only` 不是“只更新 engine 哈希”）。
- 与 readiness 联动：`recovery-readiness.sh` 的 `manifest` 项校验 `rollback.sh`/unit/scripts 与 `deploy-manifest.sha256` 一致（缺失 WARN，`READINESS_MANIFEST_REQUIRED=1` 时 FAIL）。

---

## 6. 验收（2026-12-25 实测结果）

- 文档门禁：`bash tools/docs-check.sh` PASS（RC=0；8 项检查通过：生成文档一致、16 路由/12 分发路径覆盖、63 cli flags（37 native）与 README/手册 serve flag 存在、`docs/client-integration.md` 覆盖 16 端点）。
- `--dry-run` 基线（发布前 2026-12-25 11:20 于 rank0 实跑）：`PREFLIGHT PASS (pass=43 warn=4 fail=0)`、RELEASE_JSON `status=WARN`、**RC=1**；4 条 WARN 均为 allowlisted `model_assets_kit`（`vision/gate_bias_vl.safetensors` 与 `kit/SHA256SUMS` 不一致，4 节点实际内容一致仍 PASS）。日志 `.gate-logs/release-dry-run.log`；gate `tests=807`（`gate-summary.json ok=true`）、payload engine `native=caf83a433c01 lanes=fd2e18a6f955 lib=934b23ec281b`（files=20，manifest `26551144d0bd`），当时运行 engine 与 payload 不同 → upgrade pending。该基线为可接受基线，不是 FAIL；fixture 的 baseline-dry-run 使用干净 kit，保持 `PREFLIGHT PASS` + `status=PASS` + RC=0，allowlisted WARN 路径由 `kit-allowlist-warn` 单独回归。
- `--apply` 实测（PASS）：2026-12-25 11:26:21–11:28:23+08:00（UTC 03:26:21–03:28:23），`release_id=20261225-112621`，wall time **约 122s（2m02s，≤5 分钟目标）**；`RELEASE RESULT PASS (mode=apply, release=20261225-112621)`，`APPLY_RC=0`，应用阶段 `pass=49 warn=4 fail=0`（4 WARN 同为上述 allowlisted kit 基线）。执行内容：`PREFLIGHT PASS (pass=43 warn=4 fail=0)` → 备份并校验 SHA256SUMS → `118 files/units installed atomically and verified against payload sha256` → 停服务（走排空）→ 4 节点 engine 分发并校验（full manifest `26551144d0bd`，关键产物 `caf83a433c01/fd2e18a6f955/934b23ec281b`）→ `readiness: ready after 69s`（service=active、/health=200、/v1/models=200、4 容器 Running、无 fatal 日志）→ 写 `state/deploy-manifest.sha256`（138 条目）与 `state/releases/20261225-112621/manifest.json`（`api_key_included=false`、`route_a_poc_patch sha256=842f75fc76eb...`、started/finished）→ 启用 rank0 7 个 timers + rank3 `dsv41-route-a-probe.{service,timer}`。日志 `.gate-logs/release-apply.log`，不含 key。
- **回滚备份位置**：`/root/route-a-1214/state/releases/20261225-112621/backup/`（含 `engine/`、`files/`、`units/` 与 `SHA256SUMS` 35 条目，`sha256sum -c SHA256SUMS --quiet` 通过）。
- 发布后校验：`scripts/drift-check.sh` → `DRIFT PASS: 138 files match /root/route-a-1214/state/deploy-manifest.sha256`（rc=0）；`recovery-readiness.sh` 的 `manifest` 项 PASS（138 条目一致）；7 个 rank0 timers（recovery/readiness/observer/drift/cost-sampler/prompt-cache-history/storage-inventory）+ rank3 probe timer enabled+active；4 容器 Running；`/health` 200；`manifest.json` 记录 `api_key_included=false`。
- **最终发布（2026-12-25 14:03–14:08，release `20261225-140354` + `20261225-140800 --no-restart`）**：全量 apply PASS（`PREFLIGHT PASS pass=43 warn=4 fail=0`，`pass=49 warn=4 fail=0`，ready 78s；127 files/units；build-15 engine 4 节点 manifest `80e174d7678a`，关键产物 `native=996e73463725 lanes=510a685e33b9 lib=0bb96c812ae0`）；`DRIFT PASS: 147 files`；readiness `12 pass/0 warn/0 fail`；`client-compat-smoke` 16/16；恢复控制器状态 `HEALTHY`（`containers=4/4`）。同时修复周期 timer 在长时停用后 `OnBootSec+OnUnitActiveSec` 基准过期不再触发的问题（5 个周期 timer 改为 `OnActiveSec`，恢复计时器实跑 `14:06:08/14:06:10 PASS healthy`，observer/cost/cache-history 均已按新周期写入）。`20261225-140800 --no-restart` 安装 recovery-controller 健康摘要落盘与锁测试兼容修复，服务未重启。
- **build-33 最终发布（2026-12-25 15:59–16:17，engine-only `20261225-155935` + 全量 no-restart `20261225-161447` / `20261225-161529` / 最终文档 `20261225-161702`）**：clean 引擎 build-33（gate `tests=807/811`、`lanes 76/76`、`docs-check 10/10`、realprobe 2/2；关键产物 `native=f10c978a9ce6 lanes=1db32dc5e8ef lib=934b23ec281b`，engine manifest `f0daea19d3ae`，20 files / 158,838,784 B）先经 engine-only apply 分发到 4 节点并 `systemctl restart dsv41-route-a.service`（ready，4 容器运行）；随后全量 `--apply --yes --no-restart` 发布（dry-run `PREFLIGHT PASS pass=43 warn=4 fail=0` / apply `pass=47 warn=4 fail=0`，`127 files/units installed`，`engine_postinstall` 4 节点 manifest 一致；备份 `state/releases/20261225-1617*/backup/`；因引擎已是 build-33，未再次重启）。`drift-check` 16:15 复验 `DRIFT PASS: 149 files`；16:17 外部并发客户端会话在 `tools/` 新增 3 个 refusal probe 脚本曾触发 1 个 untracked WARN；最终 `161803`（及后续文档同步）重建 manifest 后 `drift-check` **DRIFT PASS: 150 files**。证据：`release-engine-only-33.log`、`release-apply-final33-no-restart.log`、`release-apply-final33-docs-no-restart.log`、`release-apply-final33-last-no-restart.log`、`release-apply-final33-v4-no-restart.log`、`release-dry-run-final33.log`、`drift-final33.log`。
- **开机自启固化与整机重启验证（2026-12-25 16:50–16:58，release `20261225-165007` + `20261225-165330`）**：新增 `ensure_boot_activation`（`systemctl enable dsv41-route-a.service`；把旧 `dsv41-flash-uncensored.service` 的 wants 链接移动至 release backup，保留 `/etc/systemd/system/dsv41-flash-uncensored.service` unit 软链接作为 rollback asset）、`start.sh wait_for_workers`（默认 300s）和 unit `After/Wants=dsv41-fabric-routes.service`。两次全量 `--apply --yes` 均 `RELEASE RESULT PASS`（`165007` 误用 `systemctl disable` 曾移除旧 unit 软链接，已恢复、修正脚本并在 `165330` 验证 `legacy boot wants link absent` + `rollback-assets` PASS；readiness 12/12）。随后 16:55:36 四节点 `systemctl reboot` 实测：rank0 16:56:08 启动、16:56:34 自动拉起服务、16:56:45 从备份恢复 API key、16:57:43 扫描 249 个 prompt snapshot、16:57:50 就绪（`Server answered after 39s`，总 141s）；复验 readiness 12/12、drift 150、`phase=HEALTHY`、4 容器 Running；`systemctl --failed` 分时点：16:57:56 `reboot-verify` 日志记录 `failed=1`（observer 冷启动瞬态，约 16:58:10 恢复），16:58 后（18:21/18:33）复核为 0。证据 `.gate-logs/release-bootfix.log`、`release-bootfix2.log`、`reboot-verify-20261225.log`。
- **第二轮复审 build-34 发布（2026-12-25 20:33–20:41，全量 `20261225-203359` + no-restart 修正 `20261225-203637`/`203908`/`204134`/`204247`（最后一轮为文档同步））**：clean 引擎 build-34（gate `tests=828/832`、`snapshot_disk 17`、`snapshot_store 47`、`prompt_cache 42`、`server_tests 133`+2 skipped、`build_test 416/418` 仅 baseline direct_io 失败、`engine_api 78`、`lanes 77`、`native 6`、`docs-check 10/10`、`realprobe 2/2`）；关键产物 `native=96d3827350b0… lanes=ccf15feb0c22… lib=934b23ec281b…`，engine manifest `c0e7185b4af5…`（20 files / 158,848,160 B）；`route-a-poc.patch` sha `9317b19299d7…`（`snapshot_engine_version=route-a-poc-v2`）。`--dry-run`：`PREFLIGHT PASS (pass=44 warn=4 fail=0)`+RC=1（4 条 allowlisted kit WARN）；全量 `--apply --yes`：`RELEASE RESULT PASS`、`pass=53 warn=4 fail=0`、wall **101s**、132 files/units、8 timers + 2 白名单 unit + rank3 probe enabled、备份 `state/releases/20261225-203359/backup/`（prune 旧 `.bak.*` 到 `backup/pruned/`）。发布后 `--no-restart` 两次修正（① `iptables -S` 的 conntrack 状态顺序为 `RELATED,ESTABLISHED`，`drift-check.sh`/`recovery-readiness.sh` 改为同时接受两种顺序；② `ops-health.sh` 改为逐 timer 查询 `systemctl show` 并兼容人类可读 monotonic 时长，自测 8/8）→ 最终 readiness **14 pass / 0 warn / 0 fail**、`DRIFT PASS: 152 files`、`ops-health --once` 8 PASS / 1 WARN（`unit-cost-report` 历史 24h 遥测缺口）/ 0 FAIL、client-compat-smoke 16/16、API 边界冒烟 9/9。证据：`.gate-logs/release-dry-run-34.log`、`release-apply-34.log`、`release-apply-34-fix*-no-restart.log`、`readiness-after-34.log`、`drift-after-34.log`、`ops-health-after-34.log`、`api-smoke-34.log`、`client-compat-smoke-after-34.log`。
- fixture：`release-route-a.sh --self-test` 隔离 fixture 执行通过（**140 条断言**，0 失败，`SELF-TEST PASS`，RC=0；相对 121 条新增 19 条：archive 缺失、`--engine-only` 全量 manifest、failed-new 回滚、prune 非 payload 文件、白名单运行态 drift、`snapshot_engine_version` 常量与缺失/非法用例等；日志 `.gate-logs/ops-fix-20261225-release-selftest.log`）。
- 漂移演练：在 fixture 改一个副本 SHA，断言 `drift-check.sh` 报 FAIL(2)；在 `scripts/` 新增一个未登记文件，断言报 WARN(1) 且输出 `untracked file`；恢复后 PASS(0)；均在 `--self-test` Case 9 覆盖。

---

## 7. 自测用例（`--self-test`，隔离 fixture）

fixture 使用 `mktemp` 隔离目录：复制当前 staging 的 route-a 文件/units/docs/tools 到 `payload/route-a/`，生成小体积 engine 与 gate-logs；构造 4 个节点目录（node0..node3）和 mock 二进制（ssh/docker/systemctl/curl/df/free/ss/stat）；只操作 fixture 临时目录并在结束时清理。mock docker `logs` 读取 `${node}/mock/container.log`（持久可配置日志行）及 `${node}/mock/container.fatal_once`（一次性 fatal 行，读出后改名为 `.consumed`），使 fatal 日志能先触发 readiness 失败、再让 rollback 后的健康轮询恢复通过。

| # | 用例 | 覆盖/断言 |
|---|---|---|
| 1 | `baseline-dry-run` | `--dry-run` → `PREFLIGHT PASS` / `status=PASS` / RC=0；前后树快照六哈希一致（零写）；输出不含 fixture key |
| 2 | `symlink-engram` | rank1 worker engram `model-00047` 模拟为 symlink → `PREFLIGHT FAIL` / RC=2，详情含 `symbolic link` |
| 3 | `engine-hash-mismatch` | rank2 `bin/tf-dsv41-lanes` 篡改 → `PREFLIGHT FAIL` / RC=2，`engine_cluster_equal` 报 `differs` |
| 4 | `quota-mismatch` | rank1 容器 `TF_DS_PROMPT_DISK_GIB=199` → `PREFLIGHT FAIL` / RC=2，详情含实际/期望值 |
| 5 | `disk-insufficient` | rank2 根盘可用 220 GiB（< 225 GiB）→ `PREFLIGHT FAIL` / RC=2，详情含 `< required 225 GiB` |
| 6 | `gate-not-ok` | `gate-summary.json` `ok=false` → `PREFLIGHT FAIL` / RC=2，`gate-summary.json not ok` |
| 7 | `gate-log-fallback` | 缺 `gate-summary.json`，但 `test-last.log`/`native-build.log`/realprobe 满足回落条件 → `PREFLIGHT PASS` / RC=0 |
| 8 | `fixture-apply` | 完整 `--apply --yes`：备份 SHA256SUMS、prune 非 payload 文件到 `backup/pruned/`、安装与 4 节点 engine hash、`manifest.json`（解析/schema/mode/gate/api_key_included=false/`snapshot_engine_version`）、`deploy-manifest.sha256` 覆盖 `scripts/local.sh`、8 个 timers（含 `dsv41-ops-health.timer`）、2 个白名单 unit（`dsv41-api-whitelist.service`/`dsv41-host-whitelist.service`）、rank3 probe、日志/state 不含 key、live key 不变 |
| 9 | `drift-check` | `DRIFT PASS`(0) → 篡改 `scripts/config.sh` → `DRIFT FAIL`(2)/`sha256 mismatch` → 恢复 `DRIFT PASS`(0) → 新增未登记 `scripts/untracked-extra.sh` → `DRIFT WARN`(1)/`untracked file` → 删除后恢复 |
| 10 | `engine-only-dry-run` | `--dry-run --engine-only` → `PREFLIGHT PASS` / RC=0 |
| 11 | `gate-old-timestamp` | 直接调用 `gate_parse_summary`，JSON 内 `timestamp=2000-01-01T00:00:00Z`（文件 mtime 新鲜）→ 输出 `ERR:summary timestamp stale`，且不为 `OK:` |
| 12 | `gate-missing-test-last` | 有 `gate-summary.json` 但缺 `test-last.log` → `ERR:test-last.log missing beside gate-summary.json` |
| 13 | `gate-missing-native-build` | 有 summary 但缺 native build 日志 → `ERR:native build log missing beside gate-summary.json` |
| 14 | `gate-missing-realprobe` | 有 summary 但缺 `realprobe*.log` → `ERR:realprobe log missing` |
| 15 | `gate-count-mismatch` | `test-last.log` snapshot_disk 写 `All 2 tests passed.` 而 summary `passed=1` → `ERR:test-last.log snapshot_disk disagrees with summary suites` |
| 16 | `kit-tamper` | rank1 `kit/data.bin` 篡改（不在 allowlist）→ `PREFLIGHT FAIL` / RC=2，`rank1 model_assets` 报 `kit/SHA256SUMS verify=bad` |
| 17 | `kit-allowlist-warn` | 4 节点同时加入 `vision/gate_bias_vl.safetensors` 错误 SHA256SUMS（实际内容 4 节点一致）→ `PREFLIGHT PASS`、`status=WARN`、`"warn":4,"fail":0`、RC=1、4 行 `[WARN] rankN model_assets_kit`，且无 `PREFLIGHT FAIL` |
| 18 | `engram-header-mismatch` | rank1 worker `model-00047` 保持同大小 12345 B、仅改首字节使 build-key 头部摘要不同 → `PREFLIGHT FAIL` / RC=2，`engram_sizes` 报 `shard 47 header`，单节点 `rank1 engram` 仍 PASS |
| 19 | `fatal-log-rollback` | mock docker logs 在 rank0 输出普通行（含真实 `dsv41 prompt disk counts ... fatal 0`、`not fatal` 文案）+ 一次性 `fatal:` 行 → `--apply --yes` readiness 失败（输出 `recent fatal/panic log lines on rank0`），自动执行 `rollback_after_failure` 恢复备份并启动旧 route-a（`ROLLBACK: switch failed ...`、`ROLLBACK: previous route-a deployment restored and healthy`），最终 `RELEASE RESULT FAIL` / `status=FAIL` / RC=2；未走 `rollback.sh` 兜底，`container.fatal_once.consumed` 存在，rank0/rank1 保留 `engine.failed.*` 快照 |
| 20 | `fatal-channel-error-rollback` / `fatal-filter-regex` | mock docker logs 输出真实无冒号 `error: dsv41 prompt disk: fatal channel error (DiskChannelFatal); ...` → `--apply --yes` readiness FAIL 并回滚旧 route-a（`RELEASE RESULT FAIL`/RC=2，`fatal_once.consumed` 存在）；同时断言 normal `fatal 0`/`not fatal` 过滤忽略、`fatal 1` counts 被检出 |

断言统计：原 Case 1–10 为 **68** 条断言（全部保留），表 #11–#20 覆盖 5 个解析器级 gate 交叉校验子场景 + kit tamper、kit allowlist warn、Engram header、fatal rollback/正则等，第二轮修复前累计 **121** 条。第二轮复审新增 **19** 条：`archive-required`（archive 缺失 → PREFLIGHT FAIL，3 条）、`engine-only-apply`（manifest mode=engine-only 且全量 `files_sha256` 含 `scripts/local.sh`/`README.md`，3 条）、`drift-check-whitelist`（白名单链/跳转缺失 FAIL、恢复 PASS 等，4 条）、`gate-native-any-fail`（任一 native build 日志 RC≠0 拒绝，2 条）、`gate-realprobe-any-fail`（任一 realprobe 日志 RC≠0 拒绝，2 条）及 fixture-apply 内新增断言 5 条（`snapshot_engine_version` 记录、failed-new 回滚、prune 非 payload 文件、8 timers + 2 白名单 unit、`__pycache__`/`*.bak.*` 忽略）。合计 **140** 条 `SELF-TEST [PASS]`、0 条 FAIL；隔离 fixture 运行输出 `SELF-TEST PASS` 且 `SELFTEST_RC=0`（日志见 `.gate-logs/ops-fix-20261225-release-selftest.log`）。`--dry-run` 真实 payload 基线沿用 §6 的 `PREFLIGHT PASS (pass=43 warn=4 fail=0)` / `status=WARN` / RC=1。
