# route-a 存储生命周期与冷数据归档矩阵（storage-lifecycle）

- 日期：2026-12-24（CST，采集窗口 21:13–21:25）
- 范围：4×DGX Spark（rank0 spark1、rank1 spark2、rank2 spark3、rank3 spark4）根盘 `/`
- 性质：**只读库存与归档矩阵**；本项未执行任何移动、删除、剪枝、mask 或服务重启；未打印或落盘 API key / prompt 文本
- 配套只读巡检：`/root/route-a-1214/ops/dsv41-storage-inventory.sh`（staging: `ops/dsv41-storage-inventory.sh`）
- 定时任务：`dsv41-storage-inventory.timer`（每日 03:40 ±600s）→ `dsv41-storage-inventory.service`（只读，摘要写 journal）
- 依据：`VALUE-PLAN-16-20261224.json` 的 `cost-ops-storage-lifecycle`；`research/spark-nvme-deploy-plan.md`（每 rank 200 GiB kvcache、启动预检余量）；kvcache 使用率阈值为 **70% WARN / 85% FAIL**（第二轮复审 cost-ops-5 统一，与 observer/cache-history/cache-report 一致）；本文件所有数字来自本轮只读采集

> 只读标注：本项巡检脚本与本文档均为**只读【无需回滚】**；不执行删除/移动/剪枝。冷数据回收必须在获得所有者授权后按第 5 节四步流程另行执行。

---

## 1. 当前实测容量与水位（2026-12-24 21:13–21:25 CST）

采集命令（只读）：

- `bash .probe/node.sh 203.0.113.10 '<只读命令>'`（rank0）
- `bash .probe/node.sh 203.0.113.13 '<只读命令>'`（rank3）
- rank0 经环网只读 SSH：`root@192.0.2.2`（rank1）、`root@203.0.113.1`（rank2）、`root@198.18.0.1`（rank3，即 spark4）
- `bash .probe/node.sh 203.0.113.10 'bash /tmp/<mktemp 脚本副本>'` 运行 `ops/dsv41-storage-inventory.sh` 一次全集群只读实跑（脚本自身使用 mktemp 临时目录，运行后清理；未改动 `/root/route-a-1214`）

| rank | 主机名 | 访问入口 | 根盘设备/文件系统 | 总容量 | 已用 | 可用 | 使用率 | inode 使用率 | kvcache（文件/大小） | 去重后扫描唯一字节 |
|---|---|---|---|---|---|---:|---:|---:|---:|---|---:|
| rank0 | spark1 | 203.0.113.10 | `/dev/nvme0n1p2` ext4 | 3.67 TiB | 1.92 TiB | 1.56 TiB | **56%** | 1%（1,814,826 / 250,036,224） | 180 / 31.36 GiB | 1.79 TiB（1,965,191,933,023 B） |
| rank1 | spark2 | 192.0.2.2 | `/dev/nvme0n1p2` ext4 | 1.83 TiB | 998.56 GiB | 782.28 GiB | **57%** | 1%（1,106,782 / 124,993,536） | 180 / 31.36 GiB | 886.85 GiB（952,247,611,486 B） |
| rank2 | spark3 | 203.0.113.1 | `/dev/nvme0n1p2` ext4 | 1.83 TiB | 985.27 GiB | 795.57 GiB | **56%** | 1%（1,104,605 / 124,993,536） | 180 / 31.36 GiB | 886.98 GiB（952,392,067,508 B） |
| rank3 | spark4 | 203.0.113.13 / 198.18.0.1 | `/dev/nvme0n1p2` ext4 | 3.67 TiB | 1.06 TiB | 2.42 TiB | **31%** | 1%（2,061,048 / 250,036,224） | 180 / 31.36 GiB | 891.18 GiB（956,893,546,834 B） |

说明：

- 根盘使用率全部 <70%，巡检判定 **PASS**（阈值：≥70% WARN、≥80% FAIL）。
- 4 节点 kvcache 合计 125.45 GiB，每节点 31.36 GiB / 180 个 `.tfsnap` 文件；相对每 rank 200 GiB 逻辑配额为 **15.7%**（告警线 70% = 140 GiB WARN、85% = 170 GiB FAIL）。
- rank0 与 rank3 为 4TB NVMe（`df` 3.67 TiB），rank1/rank2 实测为 2TB NVMe（`df` 1.83 TiB）；rank1/2 已用水位 56–57%，余量 782–796 GiB，仍高于 225 GiB 护栏（见第 7 节）。
- “去重后扫描唯一字节”为 `ops/dsv41-storage-inventory.sh` 对 `/models /root /var/lib/docker /var/log/journal /root/route-a-1214/kvcache` 按 inode 去重后的全局唯一字节（first-seen 归属），非 `df` 已用总量（`df` 还包含 OS、`/usr`、`/var` 等未扫描部分）。

### 1.1 rank0 路径明细（inode/links 去重口径）

巡检输出（`ops/dsv41-storage-inventory.sh`）实测：

| 路径 | 条目数 | 唯一 inode | 表观字节（重复计硬链接） | 去重后字节 | 硬链接额外字节 | 共享 inode / 字节 |
|---|---:|---:|---:|---:|---:|---:|
| `/`（df 口径） | — | — | — | 1.92 TiB used / 1.56 TiB avail | — | — |
| `/models` | 1040 | 781 | 3.12 TiB | **1.68 TiB**（1,849,443,424,440 B） | 1.44 TiB | 87 / 492.45 GiB |
| `/root`（已剪枝 kvcache 子树） | 114,867 | 114,865 | 235.74 GiB | **46.61 GiB**（50,048,221,068 B） | 189.13 GiB | 0 / 0 |
| `/var/lib/docker` | 313,220 | 313,214 | 24.54 GiB | **24.54 GiB**（26,346,118,619 B） | 4.12 MiB | 5 / 4.06 MiB |
| `/var/log/journal` | 78 | 78 | 5.29 GiB | **5.29 GiB**（5,679,087,616 B） | 0 | 0 / 0 |
| `/root/route-a-1214/kvcache` | 180 | 180 | 31.36 GiB | **31.36 GiB**（33,675,081,280 B） | 0 | 0 / 0 |
| 全局去重合计 | 429,385 | 429,118 | 3.41 TiB | **1.79 TiB**（1,965,191,933,023 B） | 1.62 TiB | 92 / 492.46 GiB |

rank0 `/models` 分项（`du -sh` + 去重归属）：

| 路径 | 实测占用 | 说明 |
|---|---:|---|
| `/models/hf/tensorfold-dsv41/1214unc1` | 300 G（`rank-cache` 4 文件共 299.28 GiB） | **保护资产**：route-a 当前活跃 prompt cache，禁止删除 |
| `/models/hf/tensorfold-dsv41/1214nvfp` | 300 G（`rank-cache` 4 文件共 299.28 GiB；`model` 软链树 244 K + token map 856 K） | **T2 候选**：legacy 栈 `1214nvfp` 缓存（见第 3 节） |
| `/models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4/blobs` | 492 G（共享 87 inode，492.45 GiB） | **保护资产**：与 NVFP4-v1 / Uncensored-v1 / engram 硬链接共享，禁止删除 |
| `/models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-Uncensored-NVFP4/blobs` | 1.4 G（表观） | **保护资产**：共享同一批 blobs |
| `/models/DeepSeek-V4.1-Flash-1214-src` | 476 G（去重 475.26 GiB） | **T3 候选**：转换源权重，shard47/48 `links=1` 独占（inode 44826807/44826809） |
| `/models/LTX-2.5-uncensored-v1.1-FP8` | 156 G（去重 155.45 GiB） | **T1 候选**：两个 LTX unit 均 `inactive + disabled`（本次复核） |
| `/models/hf/tensorfold-dsv41/kit-6033ea48` | 711 M | 小型 kit，保留 |
| `/models/DeepSeek-V4.1-Flash-1214-NVFP4-v1` | 表观 492 G（去重 0 额外） | 与 hub blobs 硬链接共享，禁止单路径删除 |

rank0 `/root` 主要分项（去重 46.61 GiB；另有 engram 189.13 GiB 硬链接表观计入、唯一字节归入 `/models` 共享 blobs）：

| 路径 | 表观/实测 | 说明 |
|---|---:|---|
| `/root/route-a-1214/engram` | 190 G（2 文件 189.13 GiB，`links=5`） | **保护资产**：与模型 blobs 硬链接共享，禁止删除/改链接 |
| `/root/route-a-1214/kvcache` | 31.36 GiB（180 文件） | **保护资产**：活跃 prompt cache |
| `/root/route-a-1214/engine` | 151.22 MiB | 回滚/运行资产，保留 |
| `/root/cleanup-2026-12-12` | 31.83 GiB（`du` 32 G） | **T1 候选**：`root/pkg` 下 `glm53-save.tar` 10.59 GiB、`base-rebuilt.tar` 10.52 GiB、`nvcr-pytorch-2607-arm64.tar` 10.52 GiB 及 wheel；需核对 3 个 tar 用途 |
| `/root/ltx25-comfy` | 5.82 GiB（`du` 6.0 G） | **T1 候选**：LTX 相关，两个 LTX unit 已 inactive+disabled |
| `/root/ltx25-demosaic` | 707.91 MiB（`du` 736 M） | T1 可选（同属 LTX 栈，需所有者确认） |
| `/root/upgrade-1214` | 4.12 GiB（`du` 4.3 G） | **T1 候选**：route-a 构建/源码归档，可压缩保留 |
| `/root/.cache` | 2.04 GiB（其中 pip 2.0 G） | **T1 候选**（仅 pip 缓存，经批准后清理）；`/root/.cache/dsv41-tensorfold` 在 rank0 仅 1.6 M |
| `/root/dsv41-1214` | 1.36 GiB（`du` 1.4 G） | **保护资产**：原栈 unit/脚本/原始产物，回滚依赖 |
| `/root/.nv` | 430.54 MiB | 保留 |
| `/root/vendor-cache` | 168.70 MiB | 保留 |
| `/tmp` | 1007 M（`du`，未纳入扫描根） | 经批准清理 1214/nvfp4 临时目录，预计 ~1 G |

rank0 Top 文件（巡检 `TOPFILE` 前 12 项，唯一 inode）：
- 94.56 GiB：`/models/DeepSeek-V4.1-Flash-1214-src/model-00048-of-00048.safetensors`（links=1，T3）与 `model-00047`（links=1，94.56 GiB）
- 94.56 GiB ×2：`/models/DeepSeek-V4.1-Flash-1214-Uncensored-NVFP4-v1/model-00047/48`（links=5，共享保护 inode 19267744 / 19267764）
- 74.80–74.84 GiB ×8：`1214unc1/rank-cache` 与 `1214nvfp/rank-cache` 各 4 个 rank 分片（`rank0of4`…`rank3of4`，links=1，互不共享）
- 12.25–20.80 GiB：LTX-2.5 各权重分片（T1）

rank0 Top 目录（`TOPDIR`，去重归属）：`/models/hf` 599.26 GiB、`/models/DeepSeek-V4.1-Flash-1214-Uncensored-NVFP4-v1` 492.45 GiB（共享 blobs first-seen 归属）、`/models/DeepSeek-V4.1-Flash-1214-src` 475.26 GiB、`/models/LTX-2.5-uncensored-v1.1-FP8` 155.45 GiB、`/root/cleanup-2026-12-12` 31.83 GiB、`/root/route-a-1214/kvcache/rank0` 31.36 GiB、`/var/lib/docker/rootfs` 23.38 GiB、`/root/ltx25-comfy` 5.82 GiB、`/root/upgrade-1214` 4.12 GiB、`/root/.cache` 2.04 GiB、`/root/dsv41-1214` 1.36 GiB、`/var/lib/docker/buildkit` 1.15 GiB。

### 1.2 硬链接与 inode 保护关系（必须按 inode 判断，禁止按路径单删）

- 模型共享 inode（rank0）：`stat -c '%i links=%h %s %n'` 实测
  - `inode 19267744 links=5 101,535,150,936 B` → `model-00047-of-00048.safetensors`
  - `inode 19267764 links=5 101,537,926,640 B` → `model-00048-of-00048.safetensors`
  - 同一 inode 的 5 个路径：`/root/route-a-1214/engram/…`、`/models/DeepSeek-V4.1-Flash-1214-NVFP4-v1/…`、`/models/DeepSeek-V4.1-Flash-1214-Uncensored-NVFP4-v1/…`、`hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4/blobs/…`、`hub/models--local--DeepSeek-V4.1-Flash-1214-Uncensored-NVFP4/blobs/…`
  - 结论：任一模型目录或 hub blobs 被单路径删除都会破坏 engram 与另一模型视图；`du` 单路径统计会把 492.45 GiB 共享数据重复计算。
- 转换源独立：`/models/DeepSeek-V4.1-Flash-1214-src/model-00047/48` 为独立 inode（44826807 / 44826809，`links=1`），与共享 blobs 不共享，因此 T3 可释放真实 475.26 GiB（前提是外部归档/可重建已确认）。
- worker engram 独立副本：rank1/2/3 的 `/root/.cache/dsv41-tensorfold/engram-1214nvfp/model-00047/48` 均为 `links=1`（189.13 GiB/节点，唯一占用），不是 rank0 的硬链接共享；仍属保护资产（引擎只读挂载）。
- rank3 `/models` 共享 88 inode / 492.46 GiB（links=4：无 rank0 的 engram 硬链接路径）；rank1/rank2 共享 93 inode / 492.46 GiB。
- 硬链接统计口径：`find -links +1` 在 rank0 `/models /root` 命中 348 个路径、87 个唯一共享 inode、表观路径字节 2.315 TB；巡检脚本按 inode 去重后唯一共享字节 492.45 GiB（模型 blobs）+ engram 表观 189.13 GiB 重计入 `/root` 的 `hardlink_extra`。

### 1.3 `/var/lib/docker` 与 `docker system df` 口径差异（只读核对，未 prune）

| 节点 | `docker system df` 汇总（采集时点） | 物理 `du -s -B1 /var/lib/docker` | `find` 去重字节 | 差值（reported − du） | 备注 |
|---|---|---:|---:|---:|---|
| rank0 | Images 37.89 GB（2 个，仅 1 active）、Containers 124.4 MB、Build Cache 258 项 38.78 GB（reclaimable **25.95 GB**；20:32 审计时点 26.08 GB，随 docker 活动变化）、reported 合计 ~76.79 GB | 25.39 GiB（27,267,612,672 B；rootfs 24.26 GiB、buildkit 1.14 GiB） | 24.54 GiB（313,220 文件） | ~49.53 GB | 逻辑镜像/构建缓存统计与 overlayfs 物理占用不一致 |
| rank1 | Images 37.88 GB、Containers 335.9 kB、Build Cache 76 项 16.02 GB（reclaimable 16.02 GB） | 24.14 GiB（25,923,211,264 B） | 23.27 GiB | ~27.98 GB | 同模式 |
| rank2 | Images 37.88 GB、Containers 340 kB、Build Cache 76 项 16.02 GB（reclaimable 16.02 GB） | 24.14 GiB（25,923,153,920 B） | 23.27 GiB | ~27.98 GB | 同模式 |
| rank3 | Images 37.88 GB、Containers 335.9 kB、Build Cache 302 项 73.43 GB（全部 marked reclaimable） | 24.15 GiB（25,927,761,920 B；rootfs 24.14 GiB、buildkit 5.07 MiB） | 23.27 GiB | ~85.38 GB | 同模式；buildkit 物理仅 5.07 MiB 却报 73.43 GB |

结论与护栏：

- `docker system df` 的 Images/Build Cache 与 `du -sh /var/lib/docker/*` **实测不一致**（尤其是 Build Cache 38.78/73.43 GB vs buildkit 1.14 GiB/5.07 MiB）。
- 本项**不把 25.95 GB / 73.43 GB 计入承诺回收收益**；任何 `docker builder prune` / `docker system prune` 必须另开维护窗口，先做 `docker system df -v` 与 `du` 逐项核对、记录物理可用字节前后变化并由所有者批准。本项未执行 prune。
- 巡检脚本每次运行都会打印 `DOCKER_SYSTEM_DF`、`DOCKER_DIFF`、`DOCKER_DU_ENTRY` 三类 `[INFO]` 行，便于趋势核对。

### 1.4 journal

| 节点 | `journalctl --disk-usage` | `du -sh /var/log/journal` | 巡检 find 逻辑字节（去重） |
|---|---:|---:|---:|
| rank0 | 3.9 G | 4.0 G | 5.29 GiB（78 文件） |
| rank1 | — | 184 M | 208.00 MiB（11 文件） |
| rank2 | — | 227 M | 248.00 MiB（7 文件） |
| rank3 | 2.9 G | 3.0 G | 3.37 GiB（101 文件） |

journal 由 `storage-health-2` 方案单独治理，本项仅纳入只读库存，不重复设定清理动作。find 逻辑字节与 `du`/`journalctl` 差异来自 journal 文件 sparse/预分配块，脚本保留原始字节与文件数并打印 `journalctl --disk-usage` 供对照。

---

## 2. 保护资产清单（任何阶段禁止删除/移动/覆盖）

| 类别 | 路径 | 实测事实 | 保护原因 |
|---|---|---|---|
| 模型共享 blobs | `/models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4/blobs` | 492.45 GiB 共享（87 inode rank0 / 88 workers），links 最高 5 | 被 1214nvfp/1214unc1 model 软链树、NVFP4-v1 / Uncensored-v1 与 engram 共用；单删会使 1214-Uncensored 立即不可服务 |
| 模型共享 blobs | `/models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-Uncensored-NVFP4/blobs` | 表观 1.4 G，共享 inode | 同上 |
| 活跃 prompt cache | `/models/hf/tensorfold-dsv41/1214unc1/rank-cache` | rank0 4 文件 299.28 GiB；每 worker 1 文件 ~74.8 GiB | route-a `lsof -p 627856` 只打开 `1214unc1/rank-cache/rank0of4-32676342247b8fd6c342.bin`，并只读挂载 engram；禁止删除 |
| engram 硬链接（rank0） | `/root/route-a-1214/engram/model-00047/48-of-00048.safetensors` | 189.13 GiB，`links=5`（与模型 blobs 同 inode） | route-a 只读挂载 `/engram`；删除或改断链接会破坏 engram 表 |
| engram 副本（worker） | `/root/.cache/dsv41-tensorfold/engram-1214nvfp/model-00047/48` | 每节点 189.13 GiB，`links=1` | 引擎启动/运行依赖的只读 engram 文件；非共享也不可删 |
| 活跃 kvcache | `/root/route-a-1214/kvcache` | 每节点 180 文件 / 31.36 GiB | route-a NVMe prompt cache（配额 200 GiB/rank） |
| 运行状态 | `/root/route-a-1214/state`、`/root/route-a-1214/logs` | rank0 state 含 NCCL graph XML 与 start.lock；logs 含启停/基准/测试记录 | 运行状态、审计与故障诊断资产；`state/secrets/api-key` 若按约定创建（目录 0700/文件 0600）属 secret，脚本/文档不读取内容、不打印；当前 rank0 实测 state 下无 secrets 目录 |
| 回滚/运行资产 | `/root/route-a-1214/rollback.sh`、`start.sh`、`stop.sh`、`scripts/`、`systemd/`、`engine/` | rank0 全部存在；worker 有 engine（151 M）与 dsv41-1214 | 回滚到 1214-Uncensored 与启动依赖；engine 为当前运行挂载 |
| 原栈与 legacy 元数据 | `/root/dsv41-1214`；`/models/hf/tensorfold-dsv41/1214nvfp/model` 软链树 + `dsv41_token_map.json` | `/root/dsv41-1214` rank0 1.36 GiB、各节点存在；1214nvfp/model 244 K | 原服务/回滚基线；T2 只可归档 `1214nvfp/rank-cache`，必须保留其 `model` 元数据软链树 |
| 任意硬链接共享 inode | `find <root> -links +1` 命中的所有 inode | rank0 `/models /root` 348 路径 / 87 共享 inode | 删除任一硬链接路径前必须核对全部 links；`du` 单路径会重复计数 |

明确禁止：

- 删除/移动/覆写上述保护项，或在未确认 inode links 的情况下删除模型目录、hub blobs、engram、kvcache；
- 未获所有者书面授权删除任何文件；直接 `rm` 候选目录；未做 SHA-256 清单与恢复 SOP 的移动；
- 未经维护窗口与批准执行 `docker prune` / `docker builder prune`；把 `docker system df` 的 reclaimable 当作承诺收益；
- 并发搬运 300 G/476 G 大文件导致 IO 争用；打印或落盘 API key、prompt 文本。

---

## 3. T1 / T2 / T3 归档矩阵（仅方案，未执行）

收益估算基于 `df` 3.67 TiB 总盘 / rank0 当前已用 1.92 TiB（56%）；`du` 取整与 ext4 预留会造成 ±几 GiB 偏差。每阶段完成后必须用 `df -h /` 实测对比（预期 T1 ≈190–200 GiB、T2 ≈300 GiB、T3 ≈476 GiB）。

### T1：可逆、立即可行（仅 rank0，名义 ~200 GiB；所有者确认后执行）

| 序号 | 候选路径 | 实测大小 | 先决条件/确认人 | 预估收益 | 备注 |
|---|---|---:|---|---:|---|
| T1-1 | `/root/cleanup-2026-12-12` | 31.83 GiB（`du` 32 G） | 核对 `root/pkg` 3 个 tar 用途（`glm53-save.tar` 10.59 GiB、`base-rebuilt.tar` 10.52 GiB、`nvcr-pytorch-2607-arm64.tar` 10.52 GiB）并由资产所有者确认 | ~32 GiB | 先做最小候选“隔离→恢复”演练 |
| T1-2 | `/models/LTX-2.5-uncensored-v1.1-FP8` + `/root/ltx25-comfy`（可选 `/root/ltx25-demosaic` 0.69 GiB） | 155.45 GiB + 5.82 GiB（+0.69 GiB） | `ltx25-uncensored.service`、`ltx25-demosaic.service` 均实测 `inactive + disabled`；须所有者确认退役 LTX 栈 | ~161 GiB | 大件，放最后并需所有者签字；外迁到外部存储 |
| T1-3 | `/root/upgrade-1214` | 4.12 GiB（`du` 4.3 G） | 确认 route-a 构建/源码已有 release 归档副本后压缩（不删除源码历史） | ~4 GiB（压缩后） | 建议 `tar -I zstd` 压缩保留并附 SHA-256 |
| T1-4 | `/root/.cache/pip`（仅 pip） | 2.0 GiB（`.cache` 共 2.04 GiB） | 所有者批准清理缓存 | ~2 GiB | 可重建缓存，低风险 |
| T1-5 | `/tmp` 中 1214/nvfp4 临时目录 | ~1.0 GiB（`/tmp` 实测 1007 M） | 所有者确认非在跑任务产物 | ~1 GiB | 仅临时目录，需逐个核对 |
| **T1 合计** | | | | **~200 GiB（计划口径 ~197 GiB）** | rank0 `df` 已用 2.0T → ~1.81T（56% → ~49%） |

### T2：legacy 栈退役后归档（rank0 +300 GiB；worker 可另释放 ~224.5 GiB）

| 序号 | 候选路径 | 实测大小 | 先决条件/确认人 | 预估收益 | 备注 |
|---|---|---:|---|---:|---|
| T2-1 | `/models/hf/tensorfold-dsv41/1214nvfp/rank-cache` | rank0：4 文件 299.28 GiB（`rank0of4`…`rank3of4`）；rank1：`rank1of4` 74.80 GiB；rank2：`rank3of4` 74.84 GiB；rank3：`rank2of4` 74.84 GiB；全集群 ~523.77 GiB | ① 按 `docs-release-security-1` 将 `dsv41-flash.service` mask（当前 `inactive + linked`）；② 确认无需回滚到 1214nvfp；③ 保留 `1214nvfp/model` 软链树与 token map；④ 所有者签字 | rank0 **~300 GiB**（四节点都归档则 ~524 GiB） | 已核对：route-a 活跃进程只读 `1214unc1/rank-cache/rank0of4…` + engram；legacy `dsv41-flash.service` 配置引用 `MODEL_ID=local/DeepSeek-V4.1-Flash-1214-NVFP4` / `MODEL_REVISION=1214nvfp4v1` 且为 inactive；到 1214unc1 的回滚不读 1214nvfp/rank-cache。`1214unc1/rank-cache` 仍属保护资产，不在 T2 |

### T3：转换源权重外迁（仅 rank0，+475.26 GiB / ~476 G）

| 序号 | 候选路径 | 实测大小 | 先决条件/确认人 | 预估收益 | 备注 |
|---|---|---:|---|---:|---|
| T3-1 | `/models/DeepSeek-V4.1-Flash-1214-src` | 475.26 GiB（`du` 476 G）；shard47/48 inode 独立 `links=1` | 外部归档完整落盘并回读校验 SHA-256，且确认可从源重建或保留完整恢复命令；所有者签字后外迁 | ~476 GiB | 可能是重新量化/构建的唯一源；无外置存储或未验证恢复前不得删除；移动耗时数小时，需空闲窗口 + 限速 |

### 累计收益与水位预测（rank0 线性估算）

| 阶段 | 释放量（累计） | rank0 已用（估算） | 根盘水位（估算） |
|---|---:|---:|---:|
| 当前 | — | 2.0 T | 56% |
| T1 完成 | ~197 GiB | ~1.81 T | ~49% |
| T1+T2 完成 | ~497 GiB | ~1.52 T | ~41% |
| T1+T2+T3 完成 | ~973 GiB（0.95 TiB） | ~1.05 T | ~28% |

说明：T2 worker 侧 ~224.5 GiB 为可选附加收益（需各节点同样确认 legacy 栈退役与所有者授权），不计入上述 rank0 主导的 0.19–0.95 TiB 估算。Docker prune 收益（25.95 GB / 73.43 GB）未计入。

---

## 4. 四步“外迁-隔离-确认-回收”流程（任何执行前需授权）

> 当前仅制定流程，**未执行任何一步**。授权后每个候选按以下四步执行并留存证据。

1. **外迁（Copy Out）**
   - 先 dry-run（`rsync -n` 等只读预演）列出目标路径、字节数与将写入目标；确认外部归档盘可用容量 ≥ 候选大小（全部 T1+T2+T3 至少预留 ~1.0 TiB，含校验/暂存余量）。
   - 空闲维护窗口执行，使用 `ionice -c3`/`nice` 与带宽限速，避免与模型加载/推理争用 IO；大件（T2 300 G、T3 476 G）分段进行，禁止并发搬运。
   - 外迁后立即生成 **SHA-256 清单**（每个文件/分片）+ 恢复 SOP（目标路径、权限/属主、软链/硬链接重建命令、校验命令），落盘到归档介质与 `/root/route-a-1214/logs/`（或 EVIDENCE）并记录所有者确认人、时间。
2. **隔离（Quarantine，不直接 rm）**
   - 外迁副本校验通过前，原路径保持不变；校验通过并经所有者确认后，将原路径重命名/移入隔离区（外置盘 quarantine 或单独隔离卷，保留 **30 天**），禁止 `rm -rf` 直接删除。
   - 硬链接资产：禁止单独隔离共享 inode 的路径；如确需处理，先 `stat` 核对 links 全部路径与依赖进程 `lsof`，仅允许移动独立 inode（如 T3 src：`links=1`）。
3. **确认（Verify）**
   - 每阶段完成后核对：`df -h /` 释放量符合预期（T1 ≈190–200 GiB、T2 ≈300 GiB、T3 ≈476 GiB，考虑取整/预留）；`systemctl is-active dsv41-route-a.service` active；4 节点 `docker ps` 均为 `dsv41-route-a-tf`；只读 GET `http://192.0.2.1:8888/health` 与 `/v1/models` 返回 200（rank3/各节点只读验证）；kvcache 文件数（180）与大小无异常且日志无新增 warning/error；`ops/dsv41-storage-inventory.sh` 运行 PASS/WARN（无 FAIL）；SHA-256 回读一致。
   - 先在最小候选（`cleanup-2026-12-12` 32 G 或 pip 2 G）上完成一次“隔离→恢复”SHA-256 回退演练，通过后才允许扩到 T2/T3。
4. **回收（Reclaim，30 天后且再次授权）**
   - 隔离满 30 天且所有者确认无需恢复后，才允许回收隔离区/外置暂存副本；保留 SHA-256 清单与恢复记录到 EVIDENCE/README。
   - 任何 prune（Docker 等）独立于本流程，需单独维护窗口与批准；记录物理可用字节前后变化。

---

## 5. 容量护栏与巡检

### 5.1 护栏阈值（脚本硬编码默认值，可用 env 覆盖）

| 检查 | PASS | WARN | FAIL |
|---|---|---|---|
| 根盘 `/` 使用率 | <70% | ≥70% | ≥80% |
| 根盘可用空间（200 GiB kvcache 配额 + 10% + 5 GiB 安全垫；引擎预检 `quota + max(5%,1GiB)`） | ≥225 GiB | <225 GiB | <210 GiB（引擎启动预检 `quota + max(5%,1GiB)`） |
| kvcache 使用量（每 rank 配额 200 GiB） | <70%（<140 GiB） | ≥70%（≥140 GiB） | ≥85%（≥170 GiB） |
| 保护项缺失 / 模型共享/engram 缺失 | 核心保护项存在且 links 仅报告（不校验期望 links） | engram 目录存在但 0 个 model 文件记 WARN；回滚资产 7 项全缺记 WARN（逐项缺失仅 `[INFO] ... skipped=1`）；可选 hub_uncensored_blobs 缺失仅 INFO | 核心保护项（1214unc1、hub blobs、kvcache、state/logs、engram 目录）缺失记 FAIL |
| Worker SSH 可达性 | 可巡检 | 不可达仅 WARN 并标 `unreachable=1` | — |

判定口径补充（与 `ops/dsv41-storage-inventory.sh` 一致）：engram 的 `links` 值只打印报告（rank0 实测 links=5、worker links=1）供人工核对，脚本不做期望 links 校验；回滚资产逐项缺失只输出 `[INFO] ... exists=0 skipped=1`，仅当 7 项全部缺失才记 `[WARN] ... assets_found=0`；可选 `hub_uncensored_blobs` 缺失也只记 INFO；engram 目录存在但 0 个 model 文件记 WARN，engram 目录全部不存在记 FAIL。

当前实测：根盘 56%/57%/56%/31%（全部 PASS）；可用空间 1.56 TiB / 782 GiB / 796 GiB / 2.42 TiB（全部 PASS）；kvcache 31.36 GiB = 15.7%（全部 PASS）；保护项全部 PASS；4 节点 SSH 全部可达。

### 5.2 运行规则

- 每周至少查看一次 `journalctl -u dsv41-storage-inventory.service` 的 `SUMMARY`/`[OVERALL]` 趋势；timer 每日 03:40 自动触发（`Persistent=true`，随机延迟 600 s）。
- 根盘 **≥70% 启动归档评审**（评估 T1/T2/T3 与新增模型需求）；**≥80% 停止新增模型/基准/构建产物并强制处理**（执行授权后的外迁/隔离）。
- 每节点 kvcache 预留 `200 GiB 配额 + ≥10% 余量`；引擎预检要求 ≥210 GiB 可用，建议保持 ≥225 GiB；当前余量远高于护栏。
- 新模型/权重/构建产物纳入“先登记大小与存放位置”checklist（路径、所有者、预估字节、计划归档层），避免根盘写满导致 kvcache/日志/模型加载失败。
- Docker 缓存只在独立维护窗口核对后处理，不按 `docker system df` 虚高 reclaimable 记账；journal 交给 `storage-health-2`。
- 巡检脚本纯只读（`ProtectSystem=strict`、`ProtectHome=read-only`、`PrivateTmp=yes`，仅自身 `mktemp` 临时目录；【无需回滚】），不执行任何移动/删除/剪枝。

### 5.3 巡检脚本用法与验收记录

```bash
# 线上（rank0 自动巡检本机 + rank1/2/3 环网 worker；rank3 默认仅本机）
/root/route-a-1214/ops/dsv41-storage-inventory.sh

# 只读本机 / fixture / 自测
/root/route-a-1214/ops/dsv41-storage-inventory.sh --no-remote --label rank3
/root/route-a-1214/ops/dsv41-storage-inventory.sh --fixture /path/to/fixture
/root/route-a-1214/ops/dsv41-storage-inventory.sh --self-test
```

- 环境覆盖：`STORAGE_WARN_PCT`、`STORAGE_FAIL_PCT`、`STORAGE_KVCACHE_DIR`、`STORAGE_KVCACHE_QUOTA_GIB`、`STORAGE_KVCACHE_WARN_FRACTION`（默认 70）、`STORAGE_KVCACHE_FAIL_FRACTION`（默认 85，与 observer/cache-history/cache-report 统一为 70% WARN / 85% FAIL；detail 输出 warn/fail 字节）、`STORAGE_FREE_WARN_GIB`、`STORAGE_FREE_FAIL_GIB`、`STORAGE_SCAN_PATHS`、`STORAGE_WORKERS`、`STORAGE_SSH_CMD/KEY/USER/TIMEOUT`、`STORAGE_WORKER_TIMEOUT`、`STORAGE_TOP_N`、`STORAGE_SKIP_DOCKER`、`STORAGE_DOCKER_DIR`、`STORAGE_DF_PCT`（fixture 模拟根盘使用率）。
- 输出：`[PASS]/[WARN]/[FAIL]/[INFO]` + `SUMMARY` + `[OVERALL]`；退出码 0=PASS / 1=WARN / 2=FAIL；systemd 配置 `SuccessExitStatus=0 1`，FAIL(2) 标记 unit failed。
- 本轮验收（2026-12-24）：
  - 本地 `--self-test`：`SELF-TEST summary passed=7 failed=0 status=PASS`（覆盖 fixture PASS、根盘 70% WARN/80% FAIL、kvcache 70% WARN/85% FAIL、可用空间 WARN/FAIL、worker 不可达 WARN、fixture 只读性）。
  - rank3 单机 `--no-remote --label rank3`：`SUMMARY host=spark4 ... status=PASS exit=0 root_used_pct=31 ... unique_bytes=956893546834 ... warnings=0 fails=0`；`[OVERALL] status=PASS exit=0 nodes=1`。
  - rank0 + 3 worker（经 rank0 临时 mktemp 脚本只读运行）：本地 rank0 `SUMMARY ... status=PASS exit=0 root_used_pct=56 ... unique_bytes=1965191933023`；rank1/rank2/rank3 均 `status=PASS exit=0`；`[OVERALL] status=PASS exit=0 nodes=4 pass=4 warn=0 fail=0 unreachable=0`。
  - 负向阈值只读验证（rank3，`STORAGE_KVCACHE_QUOTA_GIB=1 STORAGE_SKIP_DOCKER=1 --no-remote`）：输出 `[FAIL] KVCACHE ... quota=1GiB ... used_pct=3136.2%`、`SUMMARY host=spark4 ... status=FAIL exit=2`、`[OVERALL] status=FAIL exit=2 nodes=1 pass=0 warn=0 fail=1 unreachable=0`，退出码 2；未写入任何数据。
- 2026-12-25 线上验收（`cost-ops-storage-lifecycle` PASS）：`ops/dsv41-storage-inventory.sh`（只读，约 2.5 分钟）输出 `OVERALL status=PASS exit=0 nodes=4 pass=4 warn=0 fail=0 unreachable=0`；各节点根盘使用率/可用：rank0 56%/1.55 TiB、rank1 57%/774.31 GiB、rank2 56%/787.59 GiB、rank3 31%/2.41 TiB（均 <70% WARN）；`GUARD free-space` PASS（≥225 GiB）；`KVCACHE` PASS 210 文件/41,915,653,280 B = 39.04 GiB（占 200 GiB 的 19.5%，4 节点）；`PROTECT` PASS（`1214unc1`、`hub_nvfp4_blobs`、`kvcache/state/logs`、rank0 ENGRAM 2 文件 links=5、回滚资产）；未删除/移动/剪枝任何文件。
- 未运行项：T1/T2/T3 任何外迁/隔离/回收、Docker prune、unit mask、SHA-256 回退演练均 **not run**（等待所有者授权与维护窗口）。

---

## 6. 当前状态声明与后续授权步骤

**当前未执行任何移动/删除/剪枝**：本交付仅新增只读巡检脚本、只读 unit/timer 与本文档；采集过程仅使用 `df`/`du`/`stat`/`find`/`readlink`/`lsof`/`docker system df`/`journalctl --disk-usage`/`systemctl is-active|is-enabled` 等只读命令及 `ops/dsv41-storage-inventory.sh` 的只读巡检；未修改 `/root/route-a-1214`、`/root/dsv41-1214`、权重、镜像、原 API key 或服务状态；未删除任何文件；未运行 docker prune；测试脚本自身 mktemp 临时文件已在运行后清理。

后续若执行冷数据回收，需依次完成：

1. 所有者逐项确认 T1/T2/T3 候选与确认人（写入 EVIDENCE/README），尤其 LTX 栈退役、`cleanup-2026-12-12` 3 个 tar 用途、T3 唯一源风险。
2. 准备外部归档目标（容量 ≥1 TiB、可写、可回读），制定每个候选的恢复 SOP 与验收人。
3. 选择维护窗口，先做最小候选（`cleanup-2026-12-12` 32 G 或 pip 2 G）的“隔离→恢复”SHA-256 回退演练。
4. T2 执行前按 `docs-release-security-1` mask `dsv41-flash.service` 并确认无需回滚到 1214nvfp；保留 `1214nvfp/model` 元数据软链树。
5. 每阶段按第 4 节“外迁-隔离-确认-回收”执行，隔离保留 30 天；每步后运行 `ops/dsv41-storage-inventory.sh` 并对比 `df -h /` 实际释放量。
6. Docker prune 与 journal 清理分别由对应方案/窗口处理，不与本矩阵混做。
