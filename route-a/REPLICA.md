# route-a 复刻指南（脱敏版，2026-12-25 build-33）

本指南面向已按本仓库基础文档（`docs/deployment-manual.md`、`docs/1214-nvfp4-variant-b.md`）部署好
4×DGX Spark 1214 NVFP4 服务的环境，说明如何叠加 route-a（NVMe prompt cache + 16 项加固）。

> 占位符沿用仓库 README：`spark1`..`spark4`（`spark1`=rank0/head）、
> 环网段 `192.0.2.0/24` / `198.51.100.0/24` / `203.0.113.0/24` / `198.18.0.0/24`、
> `<HEAD_LAN_IP>`、`<IMAGE_TAG>`。本目录脚本/文档已脱敏；`scripts/local.sh.example` 需复制为
> `scripts/local.sh` 后按你的实际地址/路径修改。

## 1. 前置条件

1. **硬件/系统**：4 台 NVIDIA DGX Spark（GB10，GB10 共享内存），Ubuntu 24.04，驱动 580.196.07，
   本地 NVMe ≥ 2 TB/台（route-a `openDisk` 预检硬条件）；4 台 CX7 环形互联，
   `dsv41-fabric-routes.service` 已安装并在 4 台 enabled（跨跳静态路由）。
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
   `engram/`。`engine/` 四台必须一致（build-33：20 files / 158,838,784 B；清单哈希
   `f0daea19d3ae20c1e53ee023866dd6f5906892cbdfa7c7e6cd471a0ccd31b542`）。
7. **引擎**：本仓库不分发二进制；从内部 build-33 备份复制，或按 §4 从 recipe-patched 基线 + 本仓库
   `patches/route-a-build33.patch` 构建。验证关键产物哈希见 `README.md`。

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
   把 build-33 `engine/` 放到 4 台 `/root/route-a-1214/engine` 并核对三件产物 SHA-256。
4. **安装 systemd**：将 `systemd/` 下 `dsv41-route-a.service`、`dsv41-route-a-failure.service`、
   `dsv41-route-a-{recovery,readiness,observer,drift}.{service,timer}`、
   `dsv41-cost-sampler.{service,timer}`、`dsv41-prompt-cache-history.{service,timer}`、
   `dsv41-storage-inventory.{service,timer}` 安装到 rank0 `/etc/systemd/system/`；rank3 另装
   `dsv41-route-a-probe.{service,timer}` 与 `scripts/external-probe.sh`；
   4 台确认 `dsv41-fabric-routes.service` enabled。执行 `systemctl daemon-reload`。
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
   发布工具会备份、安装、分发引擎、重启并轮询就绪（含 fatal 日志扫描）、写 manifest、启用 7 个
   rank0 timers 与 rank3 probe，并执行 `ensure_boot_activation`（enable route-a；把旧
   `dsv41-flash-uncensored.service` 的 wants 链接移动至 `state/releases/<ts>/backup/`，保留 unit 软链接）。

## 3. 验收与重启测试

```bash
systemctl is-enabled dsv41-route-a.service                 # enabled
systemctl is-active dsv41-route-a.service                  # active
curl -fsS http://127.0.0.1:8888/health                     # {"status": "ok"}
read -r DSV41_API_KEY < /run/dsv41-flash/api-key
curl -fsS http://127.0.0.1:8888/v1/models -H "Authorization: Bearer $DSV41_API_KEY"
bash /root/route-a-1214/scripts/recovery-readiness.sh --once   # 12 pass / 0 warn / 0 fail
bash /root/route-a-1214/scripts/drift-check.sh                 # DRIFT PASS（清单由本次发布生成）
```

整机重启（4 台）后应自动恢复：`systemctl --failed` 为空、`journalctl -u dsv41-route-a.service | grep "API key: restored"`
出现、4 容器 Running、readiness 12/12、drift PASS。参考部署实测从头 reboot 到全栈就绪约 141 s
（rank0 开机后 39 s 服务响应）。

## 4. 从源码构建 build-33

- 基线：TensorFold dsv41 fork（`deepseek-v41-zig-tp4`，commit `ba03026`）叠加 recipe 补丁后的
  `zig/src`；本仓库的 `patches/route-a-build33.patch` 是该基线上的 route-a 增量
  （24,977 行 diff；相对上游 recipe 的基线不在本仓库分发）。
- 在含镜像与 Zig 的 build 主机上：
  ```bash
  docker run -d --name route-a-build-33 --entrypoint /opt/zig/zig -e HOME=/root \
    -v /root/upgrade-1214/route-a/tensorfold:/tensorfold \
    -v /root/upgrade-1214/route-a/release/engine:/out \
    -w /tensorfold tensorfold-dsv41:native-26ca509cac1c \
    build -Dnvcc=/usr/local/cuda/bin/nvcc -Dsm=121 -Doptimize=ReleaseFast \
    -Dxgrammar=/opt/xgrammar --prefix /out -j20 install native grammar
  ```
- 构建/门禁参考：`zig build test` 唯一可容忍失败为基线 `direct_io` 用例；关键产物 SHA-256 必须与
  `README.md` 的 build-33 哈希一致。

## 5. 回滚与安全

- 保留原 1214-Uncensored 栈时：先 `/root/route-a-1214/rollback.sh --dry-run`，确认后运行
  `/root/route-a-1214/rollback.sh`；它需要旧 unit、旧部署目录与 `state/rollback-backup` 资产。
- 本目录已替换所有真实私网地址/主机名为占位符；不要提交真实 key、模型权重、容器镜像或用户日志。
- 关键文档：`README.md`（总览/结果/哈希）、`docs/recovery.md`（排空/控制器/回滚/重启）、
  `docs/prompt-cache.md`（NVMe 快照/预算/ROI）、`docs/release.md`（预检/发布/漂移）、
  `docs/api-reference.md` 与 `docs/openapi.json`、`docs/client-integration.md`、`docs/thinking-control.md`。
