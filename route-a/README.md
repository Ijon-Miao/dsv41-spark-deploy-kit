# route-a：TensorFold 1214 NVFP4 的 4×DGX Spark 本地 NVMe Prompt Cache 与 16 项运维加固

> 本目录是参考部署 **route-a** 的脱敏发布包（2026-12-25，build-33）。
> “Spark”指 NVIDIA DGX Spark（GB10），不是 Apache Spark。所有地址均为 RFC 5737 / RFC 2544 占位符。

route-a 在现有 TensorFold 4×DGX Spark（TP4 环网）1214 NVFP4 推理栈之上增加：

- **独立 NVMe prompt 持久化层**：每 rank 本机 NVMe 目录（`TF_DS_PROMPT_DISK_GIB=200` GiB 硬配额），
  `TFDS41S3` 快照 + 4-rank v4 hello/quota 协调，重启后可召回前缀（`cached_tokens > 0`）；
- **16 项高优/中优价值提升**：短请求突发合并 prefill 批处理、prepare 去重、排空停止、
  单写者恢复控制器、每日就绪度门禁、SLI/成本/缓存 ROI/存储生命周期、能力发现与思考控制、
  官方协议 onboarding、上下文预检、发布预检/漂移等；
- **开机自启与重启持久化**：`dsv41-route-a.service` 排空停止 + 冷启动恢复、API key 持久备份、
  systemd timers、可逆回滚到原 1214-Uncensored 栈。

## 结果摘要（参考部署实测，2026-12-25）

| 指标 | 基线 | build-33 | 说明 |
|---|---|---|---|
| n=16 并发 TTFT mean | 1.6445 s | **0.7471 s**（-54.6%） | 三轮干净并发均值，硬门限 ≤1.0 s |
| n=16 并发 TTFT p95 | 3.1087 s | **1.0662 s**（-65.7%） | 硬门限 ≤1.5 s |
| 聚合吞吐 n=16 | 147.9 tok/s | **176.6 tok/s**（+19.4%） | n=2..20 提升 8.3%–19.4% |
| 1M warm repeat TTFT | 2.206 s | **1.398 s**（-36.6%） | 磁盘快照恢复 + prepare 去重 |
| 262K/65K/16K/4K TTFT | 80.49/17.08/4.82/1.54 s | **1.99/1.20/0.99/0.87 s** | 长上下文冷/热综合改善 |
| 整机重启到全栈就绪 | — | **141 s** | 4 节点同时 `systemctl reboot` 实测 |

- 16 项状态：**16 / 16 PASS**（11 P1 + 5 P2）；完整设计/契约见 `docs/`。
- 正确性：quality 10/10 且 content_sha256 与基线一致；limits 状态与基线一致；长文 4 项 needle 全 True；
  multimodal 16 请求状态分布与基线一致；客户端兼容冒烟 16/16。
- 构建：clean build-33，门禁 `807/811`（唯一失败是基线 `direct_io` 用例），
  `lanes 76/76`、`native 6/6`、`docs-check 10/10`、`realprobe 2/2`。

### build-33 引擎哈希

| 产物 | SHA-256 | 大小 |
|---|---|---|
| `native/bin/tensorfold-native` | `f10c978a9ce690a0270758e86ee7f191ba2a01509c4eb20ac2a78e5eb0450675` | 32,732,776 B |
| `bin/tf-dsv41-lanes` | `1db32dc5e8efcdbee77ebb79a803d46bde00614104799b8663eb9fe55a2ac0b4` | 21,384,016 B |
| `lib/libtfgrammar.so` | `934b23ec281b305c7d61dad581e6df749981f22d25f890bc550c73cfcde3fc44` | 2,996,208 B |
| engine manifest | `f0daea19d3ae20c1e53ee023866dd6f5906892cbdfa7c7e6cd471a0ccd31b542` | 20 files / 158,838,784 B |

引擎二进制与完整源码树不在本仓库内（体积/上游许可原因）；本仓库提供 route-a 增量补丁
`patches/route-a-build33.patch`、构建命令与校验哈希，见 `REPLICA.md` §4。

## 目录结构

| 路径 | 说明 |
|---|---|
| `start.sh` / `stop.sh` / `start-switchless.sh` | 启动、排空停止与环网启动入口；容器 `dsv41-route-a-tf` |
| `rollback.sh` | 回滚到原 1214-Uncensored 栈（`--dry-run` 只读计划） |
| `release-route-a.sh` | 备份/安装/分发引擎/重启/校验/启用 timers/漂移清单的标准发布工具（默认 `--dry-run`） |
| `scripts/` | `local.sh.example`、`config.sh`、`nodes.sh`、`drift-check.sh`、`recovery-controller.sh`、`recovery-readiness.sh`、`route-a-status.sh`、`observer.sh`、`external-probe.sh`、`verify-route-a.sh` 与测试夹具 |
| `systemd/` | `dsv41-route-a.service`、failure、7 个 rank0 timers、rank3 probe、rollback drop-in |
| `ops/` | 成本采样、prompt cache ROI、单位成本、存储巡检（只读采集） |
| `tools/` | 文档生成/门禁、客户端兼容冒烟、SLI、缓存报告、单位成本报表 |
| `docs/` | API/客户端集成、思考控制、prompt cache、恢复/排空、发布、可观测性、成本、存储生命周期 |
| `patches/route-a-build33.patch` | 相对 recipe-patched 基线的 route-a 源码增量（2026-12-25 build-33） |

## 快速开始（前置：已按本仓库基础指南部署好 4 节点 1214 NVFP4 栈）

1. 阅读 `REPLICA.md` 与 `docs/recovery.md`、`docs/prompt-cache.md`。
2. 将本目录内容复制到 `/root/route-a-1214`（rank0 与 3 个 worker 的 engine 路径一致）；
   从参考备份或按 `REPLICA.md` §4 构建的 build-33 产物放置到 `/root/route-a-1214/engine`。
3. `cp scripts/local.sh.example scripts/local.sh`，把 `WORKER/WORKER2/WORKER3/MASTER_ADDR`、
   `SOCKET_IFNAME`、模型/权重路径、`PROMPT_DISK_TAG` 改成你的环境（`PROMPT_DISK_TAG` 必须四 rank 一致，
   模型/量化/kit/引擎变化要换 tag）。
4. 准备 `/root/route-a-1214/kvcache`、`state`、`logs`；rank0 另建 `engram/` 并放两个 Engram shard 的
   **硬链接**（不能用符号链接）。
5. 安装 `systemd/` 下 units 到 `/etc/systemd/system/`，确保 `dsv41-fabric-routes.service` 已按基础指南安装并
   enabled（环网跨跳静态路由），执行 `systemctl daemon-reload`。
6. 启动并验收：
   ```bash
   systemctl enable dsv41-route-a.service
   systemctl start dsv41-route-a.service
   curl -fsS http://127.0.0.1:8888/health          # {"status": "ok"}
   read -r DSV41_API_KEY < /run/dsv41-flash/api-key
   bash /root/route-a-1214/scripts/recovery-readiness.sh --once
   bash /root/route-a-1214/scripts/drift-check.sh
   ```
   或按标准发布布局使用 `release-route-a.sh --dry-run` / `--apply --yes`。

## 开机自启与重启持久化

- `dsv41-route-a.service`：`Type=oneshot` + `RemainAfterExit=yes`，`WantedBy=multi-user.target`，
  `After=network-online.target docker.service nvidia-persistenced.service dsv41-fabric-routes.service`，
  `Wants=network-online.target dsv41-fabric-routes.service`；`start.sh` 启动前等待 worker SSH
  （`WORKER_WAIT_TIMEOUT` 默认 300 s）覆盖整机冷启动窗口，再按 rank 3→1→0 启动容器。
- 旧栈 `dsv41-flash-uncensored.service` 在 route-a 启用时不可同时开机启动：保留 `/etc/systemd/system`
  unit 软链接供 `rollback.sh` 使用，但 `multi-user.target.wants` 链接必须移除；`release-route-a.sh --apply`
  的 `ensure_boot_activation` 会把 wants 链接可逆移动到 `state/releases/<ts>/backup/`（不调用会删除 unit 软链接的
  `systemctl disable`）。
- API key：`/run/dsv41-flash/api-key`（tmpfs，0600）在冷启动缺失时由 `start.sh` 从
  `/root/route-a-1214/state/secrets/api-key`（0700/0600）自动恢复，不轮换 key。
- 持久资产：`engine/`、`kvcache/rank*/`、`engram/` 硬链接与本地容器镜像均在磁盘；7 个 rank0 timer 与
  rank3 probe timer enabled，周期 timer 使用 `OnActiveSec` + `Persistent=true`。
- 整机重启实测：4 节点同时 `systemctl reboot`，4 个 boot_id 全部变化；rank0 开机后自动拉起服务，
  `API key: restored`、prompt disk 扫描 249 snapshots、`Server answered after 39s`，总 141 s 全栈就绪；
  重启后 readiness 12/12、drift 150、4/4 容器 Running、`systemctl --failed` 0。

## 16 项价值提升（均已在本参考部署验收 PASS）

**P1（11）**：`perf-fill-drain-burst`（排空 + 首 draft 合并 + 短 prompt ≤128 token/纯文本 coalesce 3ms×8
合并 prefill 批处理，n=16 TTFT 0.747/1.066 s）、`perf-prompt-prepare-dedup`、`reliability-drain-stop`、
`reliability-recovery-readiness`、`reliability-single-recovery-controller`、`reliability-sli-history-probe`、
`cap-model-discovery`、`cap-thinking-control`、`cost-ops-prompt-cache-roi`、`cost-ops-storage-lifecycle`、
`cost-ops-release-preflight-drift`。  
**P2（5）**：`perf-thinking-tail-budget`、`perf-prompt-cache-budget`、`cap-protocol-onboarding`、
`cap-context-preflight`、`cost-ops-unit-economics`。

关键契约与运维细则见 `docs/`：`prompt-cache.md`（NVMe 快照/预算/ROI）、`recovery.md`（排空/503/控制器/回滚）、
`release.md`（预检/apply/漂移）、`thinking-control.md`、`client-integration.md`、`api-reference.md`、
`observability.md`、`cost.md`、`storage-lifecycle.md`。

## 安全与未包含项

- 本仓库**不包含**任何 API key、真实内网地址、主机名、密码、模型权重、容器镜像、KV 快照或用户数据；
  `scripts/local.sh.example` 与所有文档均为占位符。
- 复刻前请先按基础部署套件完成 1214 NVFP4 权重、镜像与环网部署；route-a 只提供增量引擎与运维层。
- `/health` 开放、`/v1/*` 需要 Bearer key、`/metrics` 通过 `--metrics-open` 开放；key 只在进程内读取，
  不要打印或提交。
