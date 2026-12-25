# route-a 复刻指南（脱敏版，2026-12-25 build-34）

本指南面向已按本仓库基础文档（`docs/deployment-manual.md`、`docs/1214-nvfp4-variant-b.md`）部署好
4×DGX Spark 1214 NVFP4 服务的环境，说明如何叠加 route-a（NVMe prompt cache + 16 项加固）。

> 占位符沿用仓库 README：`spark1`..`spark4`（`spark1`=rank0/head）、
> 环网段 `192.0.2.0/24` / `198.51.100.0/24` / `203.0.113.0/24` / `198.18.0.0/24`、
> `<HEAD_LAN_IP>`、`<IMAGE_TAG>`。本目录脚本/文档已脱敏；`scripts/local.sh.example` 需复制为
> `scripts/local.sh` 后按你的实际地址/路径修改。

## 1. 前置条件

1. **硬件/系统**：4 台 NVIDIA DGX Spark（GB10，GB10 共享内存）的**混合 SKU**（参考部署：2 台 NVIDIA FE
   `NVIDIA_DGX_Spark`/board `P4242`/4 TB NVMe，2 台 XFUSION FusionXpark GB10 OEM/board `BC67MBSAA`/2 TB NVMe；
   兼容纯 FE 或纯 OEM），Ubuntu 24.04，驱动 580.196.07，本地 NVMe ≥ 2 TB/台（route-a `openDisk` 预检硬条件）；
   4 台 CX7 环形互联，`dsv41-fabric-routes.service` 已安装并在 4 台 enabled（跨跳静态路由）。
   FE 节点在启动/高负载窗口可见已知 `NVRM: ... NV_ERR_NO_MEMORY`（`Xid=0`、容器未 OOM，属 SKU 已知现象，不判故障）。
2. **基础栈已工作**：4 节点 1214 NVFP4 服务、`<IMAGE_TAG>`（本地 `tensorfold-dsv41:native-26ca509cac1c`
   或同内容镜像）、`/models` 权重与 `/models/hf` 缓存视图、worker Engram shard 47/48 普通文件。
   route-a 参考部署使用变体 B 布局（experts NVFP4 + Engram 保留 FP8，约 492 GB；uncensored 为 variant B
   硬链接 + 1.45 GB dense overlay，按实际 `LOCAL_WEIGHTS_SRC`/`MODEL_ID`/`MODEL_REVISION`/`SERVED_NAME` 配置）。
3. **rank0 Engram 硬链接**：`/root/route-a-1214/engram/` 放两个指向 worker 同源 Engram 表的**硬链接**
   （`model-00047-of-00048.safetensors`、`model-00048-of-00048.safetensors`）；route-a 的 build-key
   只统计 regular file，符号链接会被跳过。
4. **API key**：4 台共享 `/run/dsv41-flash/api-key`（tmpfs 目录 0700/文件 0600）。route-a 不生成/轮换 key；
   启动时同步备份到 `/root/route-a-1214/state/secrets/api-key`（0700/0600），冷启动缺失时自动恢复。
5. **SSH**：rank0 root 到 3 个 ring worker 免密 SSH（`WORKER`/`WORKER2`/`WORKER3`）。
6. **目录**：4 台 `/root/route-a-1214/{engine,kvcache,state,logs}`；rank0 另需本目录文件、
   `engram/`。`engine/` 四台必须一致（build-34：20 files / 158,848,160 B；清单哈希
   `c0e7185b4af52559cc9866a82c81ae20974cd8c6d983c6f474731cc37c58efb5`）。
7. **引擎**：本仓库不分发二进制；从内部 build-34 备份复制，或按 §4 从 recipe-patched 基线 + 本仓库
   `patches/route-a-build34.patch` 构建。验证关键产物哈希见 `README.md`。

## 2. 安装与启动

1. **复制部署文件**：将本 `route-a/` 目录内容复制到 rank0 的 `/root/route-a-1214`（rank0 需要
   `scripts/`、`systemd/`、`ops/`、`tools/`、`docs/`；worker 只需要 `engine/`、`kvcache/`、`state/`、`logs/`）。
2. **配置**：
   ```bash
   cp /root/route-a-1214/scripts/local.sh.example /root/route-a-1214/scripts/local.sh
   # 编辑 local.sh：
   # - WORKER/WORKER2/WORKER3 = root@<环网地址>（按物理环序），MASTER_ADDR=<rank0 环网地址>
   # - SOCKET_IFNAME=<环网接口>（如 enp1s0f0np0）
   # - HF_CACHE/NFS_VOLUME/LOCAL_WEIGHTS_SRC/MODEL_ID/MODEL_REVISION/SERVED_NAME/IMAGE
   # - ENGINE_BIN_DIR=/root/route-a-1214/engine, ENGRAM_HOST_DIR=/root/route-a-1214/engram
   # - PROMPT_DISK_GIB=200（四 rank 一致）, PROMPT_DISK_TAG=<你的唯一 tag>（模型/量化/kit/引擎变更要换）
   # - PROMPT_CACHE_GIB=2, THINKING_BUDGET=0（见 scripts/config.sh）
   ```
3. **准备目录与硬链接**：
   ```bash
   # 四台
   install -d -m 0755 /root/route-a-1214/{kvcache,state,logs}
   # rank0
   install -d -m 0755 /root/route-a-1214/engram
   ln /root/.cache/dsv41-tensorfold/engram-1214nvfp/model-00047-of-00048.safetensors /root/route-a-1214/engram/
   ln /root/.cache/dsv41-tensorfold/engram-1214nvfp/model-00048-of-00048.safetensors /root/route-a-1214/engram/
   ```
   把 build-34 `engine/` 放到 4 台 `/root/route-a-1214/engine` 并核对三件产物 SHA-256。
   从 ZIP/Windows 复制后若可执行位丢失，请恢复：`chmod +x release-route-a.sh rollback.sh start*.sh stop.sh scripts/*.sh ops/*.sh tools/gen-api-docs.js tools/docs-check.sh tools/client-compat-smoke.py`（仓库 git 已跟踪 100755）。
4. **安装 systemd**：将 `systemd/` 下 `dsv41-route-a.service`、`dsv41-route-a-failure.service`、
   `dsv41-route-a-{recovery,readiness,observer,drift}.{service,timer}`、
   `dsv41-cost-sampler.{service,timer}`、`dsv41-prompt-cache-history.{service,timer}`、
   `dsv41-storage-inventory.{service,timer}`、`dsv41-ops-health.{service,timer}`、`dsv41-ops-failure.service`、
   `dsv41-api-whitelist.service`、`dsv41-host-whitelist.service` 安装到 rank0 `/etc/systemd/system/`；rank3 另装
   `dsv41-route-a-probe.{service,timer}` 与 `scripts/external-probe.sh`；
   4 台确认 `dsv41-fabric-routes.service` enabled。执行 `systemctl daemon-reload`。
   白名单 unit 依赖 `iptables`：`dsv41-api-whitelist.service`（`DSV41_API` tcp/8888）与 `dsv41-host-whitelist.service`
   （`DSV41_HOST` tcp 22/5900/8090/9101；`ESTABLISHED,RELATED`/lo/`<PRIVATE_CIDR>`/192.168.0.0/16 ACCEPT + DROP，示例默认 `10.0.0.0/8`）可由
   `ops/dsv41-api-whitelist.sh apply|flush|reapply`、`ops/dsv41-host-whitelist.sh apply|flush|reapply` 手工管理，
   支持 `--dry-run` 与 `--self-test`；无 iptables 的公开测试环境可用 `DRIFT_WHITELIST_REQUIRED=0`、
   `READINESS_API_WHITELIST_REQUIRED=0`、`READINESS_HOST_WHITELIST_REQUIRED=0` 关闭运行态检查。
5. **首启**：
   ```bash
   systemctl enable dsv41-route-a.service
   systemctl start dsv41-route-a.service
   ```
   或使用标准发布工具（需要 payload 布局 `/root/upgrade-1214/route-a/release/{route-a,engine,gate-logs}`）：
   ```bash
   /root/upgrade-1214/route-a/release/route-a/release-route-a.sh --dry-run
   /root/upgrade-1214/route-a/release/route-a/release-route-a.sh --apply --yes
   ```
   发布工具会备份、prune 非 payload 文件到 `backup/pruned/`、安装、分发引擎、重启并轮询就绪（含 fatal 日志扫描）、写 manifest（含 `snapshot_engine_version`）、启用 8 个
   rank0 timers（7 契约 + `dsv41-ops-health.timer`）、2 个白名单 unit 与 rank3 probe，并执行 `ensure_boot_activation`（enable route-a；把旧
   `dsv41-flash-uncensored.service` 的 wants 链接移动至 `state/releases/<ts>/backup/`，保留 unit 软链接）。

## 3. 验收与重启测试

```bash
systemctl is-enabled dsv41-route-a.service                 # enabled
systemctl is-active dsv41-route-a.service                  # active
curl -fsS http://127.0.0.1:8888/health                     # {"status": "ok"}
read -r DSV41_API_KEY < /run/dsv41-flash/api-key
curl -fsS http://127.0.0.1:8888/v1/models -H "Authorization: Bearer $DSV41_API_KEY"
bash /root/route-a-1214/scripts/recovery-readiness.sh --once   # 14 pass / 0 warn / 0 fail（含 api/host 白名单运行态）
bash /root/route-a-1214/scripts/drift-check.sh                 # DRIFT PASS（含白名单链校验；清单由本次发布生成）
```

整机重启（4 台）后应自动恢复：等待 API 就绪（约 2–3 分钟）**并再等一个 observer tick（30s）**后检查 `systemctl --failed` 为空、
`journalctl -u dsv41-route-a.service | grep "API key: restored"` 出现、4 容器 Running、readiness 14/14、drift PASS。
（build-33 原版 observer 在冷启动早于 route-a 就绪时可能短暂 `failed=1`，约 16:58:10 自恢复；build-34 已修复：`After=dsv41-route-a.service` + 启动 360s/300s 宽限期降级 WARN。）
参考部署实测从头 reboot 到全栈就绪约 141 s（rank0 开机后 39 s 服务响应）。
验收 `drift-check.sh` 的条目数取决于发布方式：参考主机 build-34 发布后为 **152** 条（含白名单脚本/unit、ops 巡检资产；`__pycache__`/`*.pyc`/`*.bak.*` 被忽略），
只用本仓库发布得到的是按本次 payload 实际文件数，应以本机 `DRIFT PASS: N files` 为准。
build-34 发布后实测：`ops-health --once` 8 PASS / 1 WARN（`unit-cost-report` 历史 24h 遥测缺口）/ 0 FAIL，
`client-compat-smoke` 16/16、API 边界冒烟 9/9（负数/超窗口/非法 `max_tokens`、`count_tokens` 3 字段、`tokenize` 14 字段、Anthropic 400）。

## 4. 从源码构建 build-34

- 基线：TensorFold dsv41 fork（`deepseek-v41-zig-tp4`，commit `ba03026`）叠加 recipe 补丁后的
  `zig/src`；本仓库的 `patches/route-a-build34.patch` 是该基线上的 route-a 增量
  （26,290 行 diff，47 文件；相对上游 recipe 的基线不在本仓库分发）。
- 在含镜像与 Zig 的 build 主机上：
  ```bash
  docker run -d --name route-a-build-34 --entrypoint /opt/zig/zig -e HOME=/root \
    -v /root/upgrade-1214/route-a/tensorfold:/tensorfold \
    -v /root/upgrade-1214/route-a/release/engine:/out \
    -w /tensorfold tensorfold-dsv41:native-26ca509cac1c \
    build -Dnvcc=/usr/local/cuda/bin/nvcc -Dsm=121 -Doptimize=ReleaseFast \
    -Dxgrammar=/opt/xgrammar --prefix /out -j20 install native grammar
  ```
- 构建/门禁参考：`zig build test` 唯一可容忍失败为基线 `direct_io` 用例（build-34：416/418，1 skipped、1 failed）；关键产物 SHA-256 必须与
  `README.md` 的 build-34 哈希一致。

## 5. 回滚与安全

- 保留原 1214-Uncensored 栈时：先 `/root/route-a-1214/rollback.sh --dry-run`，确认后运行
  `/root/route-a-1214/rollback.sh`；它需要旧 unit、旧部署目录与 `state/rollback-backup` 资产。
- 本目录已替换所有真实私网地址/主机名为占位符；不要提交真实 key、模型权重、容器镜像或用户日志。
- 关键文档：`README.md`（总览/结果/哈希）、`docs/recovery.md`（排空/控制器/回滚/重启）、
  `docs/prompt-cache.md`（NVMe 快照/预算/ROI）、`docs/release.md`（预检/发布/漂移）、
  `docs/api-reference.md` 与 `docs/openapi.json`、`docs/client-integration.md`、`docs/thinking-control.md`。
