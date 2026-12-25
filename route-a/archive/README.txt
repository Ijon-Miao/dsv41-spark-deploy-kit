# route-a 独立部署目录（/root/route-a-1214）

2026-12-24 已在该目录完成 4×DGX Spark 的 route-a（TensorFold dsv41 本地 NVMe prompt cache，
TFDS41S3 v3 + 协议 v4 hello/quota）生产切换与端到端验证。原 `/root/dsv41-1214` 部署、原镜像、
权重 `/models/hf`、原 API key、原 `/root/.local/state` 下的状态均未被修改或覆盖。

## 当前状态（2026-12-24）

- 新服务：`dsv41-route-a.service` = enabled + active，4 台容器均为 `dsv41-route-a-tf`
  （镜像仍为 `tensorfold-dsv41:native-26ca509cac1c`）。
- 原服务：`dsv41-flash-uncensored.service` = inactive（仅移除了开机 wants 链接；unit 文件软链接
  `/etc/systemd/system/dsv41-flash-uncensored.service -> /root/dsv41-1214/systemd/dsv41-flash-uncensored.service`
  已恢复，原文件完整保留）。
- API：`http://127.0.0.1:8888/v1`，served name `DeepSeek-V4.1-Flash-1214-Uncensored`，沿用原 API key。
- 验证结果：长 prompt 6514 tokens 请求（`logs/route-a-test-request.json`）触发四 rank 同时落盘
  `kvcache/rank{0,1,2,3}/db31491f...b38cca9.tfsnap`（各 12,153,296 B）；重启新栈后启动扫描显示
  `rank 0 1 snapshot(s), 11 MiB of 204800 MiB`，同一请求重放 `cached_tokens=6144`，
  日志 `dsv41 prompt disk: restoring 6144 tokens asynchronously into slot 0`、`recalled 1, recall_failed 0`，
  无 warning/error。

## 目录规划

- `start.sh` / `stop.sh` / `start-switchless.sh`：独立启动脚本副本；容器名 `dsv41-route-a-tf`，
  不写原容器/镜像；镜像不变，仅只读挂载 `engine/` 到 `/opt/tensorfold`，读写挂载 `kvcache/` 到
  `/var/lib/tensorfold/kvcache`；不生成/轮换 API key（只读复用 `/run/dsv41-flash/api-key`）。
- `engine/`：从 `/root/upgrade-1214/route-a/tensorfold`（45 个配方补丁 + route-a 补丁）用镜像内
  Zig 0.17.0 构建的完整安装前缀，4 台节点关键产物 SHA-256 一致。
- `engram/`：**仅 rank0 使用**，包含两个指向 Engram 表 shard 的硬链接
  `model-00047-of-00048.safetensors`、`model-00048-of-00048.safetensors`，通过只读挂载 `/engram`
  让 rank0 与 worker 的 `TF_DS_ENGRAM` 目录拥有相同文件集合。必须使用硬链接/普通文件而非符号链接
  （route-a 的 build-key `engramTableNames` 只统计 `kind == .file` 的 `*.safetensors`，会跳过 symlink）。
- `kvcache/`：每节点本地 NVMe prompt snapshot 根目录；引擎在其中创建 `rank<r>/`（0700）。
- `state/`：独立 NCCL graph XML、start.lock 等运行状态（worker 上也位于 `/root/route-a-1214/state`）。
- `logs/`：启停日志、测试请求/响应与失败诊断记录（含首次启动 build_key 失败的 rank 日志）。
- `scripts/local.sh`：
  - `SOCKET_IFNAME=enp1s0f0np0`（`wlP9s9` 在 rank1/2 当前为 down，四机环网 TCP 已验证全互通）
  - `TF_DS_PROMPT_DISK_DIR=/var/lib/tensorfold/kvcache`
  - `TF_DS_PROMPT_DISK_GIB=200`（4 rank 一致，v4 hello 校验 quota）
  - `TF_DS_PROMPT_DISK_TAG=route-a-1214unc-842f75fc-20261224`（权重/量化/kit/引擎变更需换 tag）
- `systemd/dsv41-route-a.service`：独立 unit 副本（`/etc/systemd/system/dsv41-route-a.service`），
  声明 `Conflicts=dsv41-flash-uncensored.service dsv41-flash.service`。
- `systemd/dsv41-flash-uncensored.rollback-env.conf`：仅回滚时安装的旧服务 drop-in
  （`SOCKET_IFNAME=enp1s0f0np0`，用于补偿 ranks 1-2 的 wlP9s9 断开）。

## 启停与回滚

- 启动/停止：`systemctl start dsv41-route-a.service` / `systemctl stop dsv41-route-a.service`。
- 回滚到原 1214-Uncensored：执行 `/root/route-a-1214/rollback.sh`。它会停止并移除新栈容器与 unit，
  为旧服务安装 `SOCKET_IFNAME=enp1s0f0np0` drop-in 后启用并启动 `dsv41-flash-uncensored.service`。
- 手动检查：`sh /root/route-a-1214/scripts/verify-route-a.sh`；
  落盘/恢复测试：`sh /root/route-a-1214/scripts/test-save.sh`、`sh /root/route-a-1214/scripts/test-replay.sh`。
