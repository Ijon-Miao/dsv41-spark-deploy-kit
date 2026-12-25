# DeepSeek-V4.1-Flash-1214 NVFP4 变体 A（experts NVFP4 + Engram MXFP4）

> 公开脱敏版部署与验证指南。本文不含真实主机名、内网 IP、个人路径、账号或任何可用凭据。  
> 适用对象：希望了解、部署或复核 **变体 A**——`deepseek-ai/DeepSeek-V4.1-Flash-1214` 的 routed experts 转成 NVFP4、同时把 Engram 压缩为 MXFP4 的版本——的读者。  
> 脱敏占位符与仓库其他文档一致，见 [`README.md`](../README.md) 的 Placeholders 章节。

---

## 0. 这个版本是什么

**变体 A** 是一个兼容 `nvidia/DeepSeek-V4.1-Flash-1017-NVFP4` 布局的 1214 转换版本：

- 40 层 routed experts 量化为 NVFP4 张量（与变体 B 的 experts 格式相同）；
- **Engram 大表从源 FP8 转换为 MXFP4（有损）**：约 203 GB → 约 105 GB；
- 其他非 expert 张量保持源字节不变（除 engram 相关 shards 47/48 被替换外）；
- `config.json` 的 `engram_embed_quant = "mxfp4"`、`moe_quant_algo = "NVFP4"`；
- 输出 checkpoint 约 **400 GB**（48 shards，87 个普通文件），tensor 数据字节和 `428,966,398,040`，普通文件总字节 `429,009,013,769`。

上游 pin：

| 组件 | 值 |
|---|---|
| 源模型 | `deepseek-ai/DeepSeek-V4.1-Flash-1214` @ `8108c1f477ea07125394e8be834696f6f9b13cfe` |
| 参考格式 | `nvidia/DeepSeek-V4.1-Flash-1017-NVFP4` @ `480550d349ede47a048eb65a276c5c01a06256e2` |
| 引擎/配方 | TensorFold 原生栈，4 台 DGX Spark TP4 ring |
| 容器镜像 | `<IMAGE_TAG>`（本次使用的本地构建为 `tensorfold-dsv41:native-<hash>`，基底 `nvcr.io/nvidia/pytorch:26.07`） |

与变体 B 的差异速查：

| 项目 | 变体 A（本文） | 变体 B |
|---|---|---|
| engram 处理 | **FP8 → MXFP4（有损，约 105 GB）** | 保持源 FP8 字节不变（约 203 GB） |
| `engram_embed_quant` | **`mxfp4`** | `fp8` |
| checkpoint 体积 | **约 400 GB** | 约 492 GB |
| worker engram 缓存 | **约 98 GB** | 约 190 GB |
| 说明 | 更省磁盘/内存；engram 有损 | 保留 engram 精度；测试性能不慢于 A，优先 B |

> A 的构建审计记录了 engram MXFP4 的有损性质（采样行 `rel_l2 ≈ 0.12`、SNR 约 18 dB）；同时 A 的 `hf_quant_config.json` 与 1017 参考并非逐字节一致，旧版元数据排除规则也与后来 B 的修复不同。复现 A 时应按 A 自身口径检查，**不要用 B 的“engram 字节不变”标准去要求 A**。

---

## 1. 占位符与拓扑

### 1.1 机器与地址

| 角色 | 主机占位 | 环网地址（示例 RFC 5737/2544） | 说明 |
|---|---|---|---|
| head / rank0 | `spark1` | `192.0.2.1`、`198.18.0.2` | API 入口 `:8888`、systemd 单元所在机 |
| worker 1 / rank1 | `spark2` | `192.0.2.2`、`198.51.100.1` | `WORKER` |
| worker 2 | `spark3` | `198.51.100.2`、`203.0.113.1` | `WORKER2`；`ORDER=auto` 下可能映射为 node3 |
| worker 3 | `spark4` | `203.0.113.2`、`198.18.0.1` | `WORKER3`；`ORDER=auto` 下可能映射为 node2 |

```text
spark1(r0) --192.0.2.0/24-- spark2 --198.51.100.0/24-- spark3 --203.0.113.0/24-- spark4 --198.18.0.0/24-- spark1
```

其他占位符：

| 占位符 | 含义 |
|---|---|
| `<HEAD_LAN_IP>` | head 的 LAN/Wi-Fi 地址，客户端访问 `http://<HEAD_LAN_IP>:8888/v1` |
| `<IMAGE_TAG>` | 本地构建的 TensorFold 镜像，例如 `tensorfold-dsv41:native-<hash>` |
| `<64HEX>` | 每次启动生成的 64 位 hex API key（不要提交真实值） |
| `<RING_IP_SPARK2/3/4>` | 三台 worker 的环网地址，按实际接线替换 |

### 1.2 环境依赖

- 4 台 NVIDIA DGX Spark（GB10，aarch64，约 121 GiB 统一内存，Ubuntu 24.04），2 个 CX7 口按环接线，无外网。
- head 上 Docker、systemd、`nvidia-persistenced`；三台 worker 上 `docker.service`、`dsv41-fabric-routes.service`。
- 转换/校验脚本使用容器 `<IMAGE_TAG>` 内的 Python 3、`numpy`、`torch`、`safetensors`；宿主机不需要 `numpy`。
- 配方：`/root/dsv41-flash/`（`start-switchless.sh`、`start.sh`、`stop.sh`、`scripts/prepare.sh`、`scripts/config.sh`、`scripts/local.sh`、`model/chat_template.jinja`）。
- 源权重：`/models/DeepSeek-V4.1-Flash-1214-src`（48 shards，约 476 GiB）。
- 参考：`/models/DeepSeek-V4.1-Flash-1017-NVFP4`（400 GB，只读参考）。
- A 输出：`/models/DeepSeek-V4.1-Flash-1214-NVFP4`（约 400 GB）。
- 工作目录：`/tmp/1214-conv/`（工具、报告、manifest）、`/root/1214work/`（日志、分发/测试脚本、备份）。

磁盘与缓存预算（A）：

| 项目 | head | 每台 worker |
|---|---|---|
| A checkpoint | 约 400 GB | 约 400 GB |
| rank-cache（`8108c1f4`） | 4 份约 300 GB | 1 份约 75 GB |
| engram 缓存（`engram-8108c1f4`） | — | 约 98 GB（从 MXFP4 engram 生成） |
| 额外余量 | 建议 ≥ 100 GB | 建议 ≥ 100 GB |

---

## 2. 核心原理

### 2.1 1214 源模型与 shard 布局

- 源模型 `deepseek-ai/DeepSeek-V4.1-Flash-1214` 共 48 个 shards：
  - `model-00001`、`00002`、`00043`–`00046` 等不含 routed experts 的 shard 原样复制；
  - `model-00047`、`00048` 包含 Engram 大表；**在 A 中这两个 shard 被转换为 MXFP4，不是原样字节**；
  - layer `L = 0..39` 的 experts 位于 `model-{L+3:05d}-of-00048.safetensors`。
- 每个 expert 三个投影 `w1/w3/w2`；4-bit 码 packed 存放：
  - `w1/w3.weight`：`I8 [2304, 2560]`（逻辑 K=5120），`w1/w3.scale`：`F8_E8M0 [2304, 160]`（per-32）；
  - `w2.weight`：`I8 [5120, 1152]`（逻辑 K=2304），`w2.scale`：`F8_E8M0 [5120, 72]`（per-32）。
- 目标 NVFP4 experts：
  - `weight`：`U8` 同形状（w1/w3 `[2304, 2560]`，w2 `[5120, 1152]`）；
  - `weight_scale`：`F8_E4M3` per-16（w1/w3 `[2304, 320]`，w2 `[5120, 144]`）；
  - `weight_scale_2`：`F32` 标量；
  - `input_scale`：`F32` 标量。

### 2.2 Experts 转换规则（A/B 相同）

工具：`prod/convert_layer.py` / `convert_layers.py` / `copy_unchanged.py`。

1. **weight**：源 `I8` packed nibble 码复制到 `U8`，仅把 nibble `0x8`（-0）规范化为 `0x0`（+0）。
2. **weight_scale**：源 per-32 `F8_E8M0` 拆为两个 per-16 `F8_E4M3`，相邻列必须相等：

```text
ref_smax = 该行源 per-32 scale 的最大值
rel = s - ref_smax + 8           # 断言 -9 <= rel <= 8
enc = (rel + 7) << 3             if rel >= -6
      1 << (rel + 9)             otherwise
```

3. **weight_scale_2**：`w1/w3` 共享 `G_exp = max(smax_w1, smax_w3) - 135`；`w2` 独立 `G_exp = smax_w2 - 135`；写入 `F32(2^G_exp)`。
4. **input_scale**：每 `(layer, expert, projection)` 取参考 1017-NVFP4 同位置 `input_scale` 的 raw float32 × 2.0（指数 +1），`w1 == w3` 位级相等；不是 1214 重新校准值。

### 2.3 Engram 转换（A 特有，有损）

源 Engram（shards 47/48）为 FP8：
- 层 1：`layers.1.engram.embed.weight` `F8_E4M3 [384006168, 256]` + `.scale` `F8_E8M0 [384006168, 8]`；
- 层 14：`layers.14.engram.embed.weight` `F8_E4M3 [384016682, 256]` + `.scale` `F8_E8M0 [384016682, 8]`。

A 将其转换为 MXFP4 packed 格式：
- `weight` → `U8 [384006168, 128]`（层 1）/ `[384016682, 128]`（层 14）；
- `scale` 保持 `F8_E8M0`（8 列）；
- 转换后的 engram 是**有损**的：构建审计对采样行给出的 `rel_l2 ≈ 0.12`、`snr_db ≈ 18.3 dB`，并非逐位等于源 FP8；
- A 的 `config.json` 必须写 `engram_embed_quant="mxfp4"`、`engram_embed_block_size=32`、`engram_embed_scale_dtype="ue8m0"`、`engram_embed_layers=[1,14]`。

> 本公开仓库不包含有损 engram 压缩脚本；如果需要重建 A，请使用 A 构建方的压缩实现与 `audit_a.json` 审计口径。若只是部署/复核已有 A checkpoint，按第 3、4 节执行。

### 2.4 元数据与引擎选路

A 的 `config.json` 顶层结构与 1017 兼容（11 个顶层键；`quantization_config` 17 键），关键字段：

- `moe_quant_algo: "NVFP4"`（引擎据此选择 NVFP4 路径）；
- `quant_method: "fp8"`、`weight_block_size: [32,32]`、`scale_fmt: "ue8m0"`、`expert_dtype: "fp4"`、`group_size: 16`、`quant_algo: "MIXED_PRECISION"`、`producer: {"name":"modelopt","version":"dsv4-nvfp4-experts"}`；
- `ignore`: 含 `*.attn.*`、`*.ffn.shared_experts.*`、`head`、`mtp.*`；
- `quantized_layers`: `layers.0.ffn.experts` … `layers.39.ffn.experts` 共 40 项；
- `engram_embed_quant: "mxfp4"`；
- `model.safetensors.index.json`：188,245 keys，`metadata.total_size = 428,966,398,040`；
- A 保留 `chat_template.jinja`、嵌套 `inference/config.json` 等非权重文件（与当前 1214 源目录结构一致）；构建 A 时的旧审计规则曾把这些列为“多余”，部署时请以实际文件存在为准，不要按旧规则删除。
- `hf_quant_config.json` 使用 A 自己的文件；不要强行用 1017 的文件覆盖（`audit_a.json` 曾记录 A 的该文件与 1017 不是字节相同）。

---

## 3. A 的转换/校验要点

> A 与 B 的 experts 部分使用相同的张量规则；区别在 engram 有损压缩与元数据 `engram_embed_quant=mxfp4`。以下为复核已有 A checkpoint 时的校验要点（命令均在 head 容器内运行，镜像为 `<IMAGE_TAG>`）。

### 3.1 Experts 张量统计复核

```bash
docker run --rm --network none \
  -v /models:/models:ro \
  --entrypoint python3 <IMAGE_TAG> - <<'PY'
import json
from pathlib import Path
p = Path("/models/DeepSeek-V4.1-Flash-1214-NVFP4")
cfg = json.loads((p / "config.json").read_text())
idx = json.loads((p / "model.safetensors.index.json").read_text())
q = cfg["quantization_config"]
print("engram_embed_quant:", q.get("engram_embed_quant"))
print("moe_quant_algo:", q.get("moe_quant_algo"))
print("quantized_layers:", len(q.get("quantized_layers", {})))
print("index keys:", len(idx["weight_map"]), "total_size:", idx["metadata"]["total_size"])
print("shards:", len(list(p.glob("model-*-of-00048.safetensors"))))
PY
```

期望输出：`engram_embed_quant: mxfp4`、`moe_quant_algo: NVFP4`、`quantized_layers: 40`、`index keys: 188245`、`total_size: 428966398040`、`shards: 48`。

### 3.2 Experts 公式与反量化复核

可使用 `prod/verify_full.py` / `prod/audit_a.py` 中的 experts 检查逻辑对 A 做以下断言（以 A 自身口径为准）：

- 46,080 个 expert 张量中 `pair_bad == 0`、`formula_bad_own == 0`、`input_bad == 0`、`input_pair_bad == 0`、`nibble8_total == 0`；
- `weight_scale_2` 全部为精确 2 的幂；A 的审计记录中 `ws2_unequal_w13` 统计为 748（w1/w3 pair-max 公式与 1017 的某些专家不同，这是 A 构建结果，不是部署故障）；
- 如需逐位比对 experts，可将 A 的 experts 反量化与源 MXFP4 逐专家比较（fp64 路径同 B 的 `verify_full.py --stage fp64`）。

### 3.3 Engram 复核（A 特有）

对 shards 47/48 检查：

- 层 1/14 的目标 `engram.embed.weight` 为 `U8`，第二维为 128；`.scale` 为 `F8_E8M0`，第二维为 8；
- 记录抽样行的 `rel_l2` / `max_abs` / `snr_db`（A 的审计样本约为 `rel_l2=0.12`、`snr_db=18.3 dB`），确认没有非有限值；
- **不要**对 A 的 engram 做“与源 FP8 字节相同”断言；若需要无损 engram，请使用变体 B。

### 3.4 文件清单与哈希

A checkpoint 参考（与构建记录一致）：

```bash
find /models/DeepSeek-V4.1-Flash-1214-NVFP4 -type f | wc -l          # 87
python3 - <<'PY'
import os
root = "/models/DeepSeek-V4.1-Flash-1214-NVFP4"
print(sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(root) for f in fs))
PY
# 期望 429009013769
```

## 4. 部署到四台 Spark

### 4.1 分发 A checkpoint

每台机器保留一份完整 A checkpoint（48 shards）：

```bash
rsync -aH --partial --inplace --info=progress2 \
  /models/DeepSeek-V4.1-Flash-1214-NVFP4/ \
  root@<RING_IP_SPARK2>:/models/DeepSeek-V4.1-Flash-1214-NVFP4/
# 对 spark3、spark4 重复（替换目标环网地址）
```

或使用 `dist_send.py`/`dist_recv.py` raw TCP（注意 `dist_recv.py` 示例只允许 loopback/私有网段 bind；公开环境按自己的环网网段调整白名单）。分发后每台核对 87 个文件、总字节 `429,009,013,769`。

### 4.2 A 的 `scripts/local.sh`

在 head 的 `/root/dsv41-flash/scripts/local.sh` 写入（占位地址按实际环网替换）：

```bash
WORKER=192.0.2.2              # spark2
WORKER2=203.0.113.1           # spark3（按实际环网地址替换）
WORKER3=198.18.0.1            # spark4（按实际环网地址替换）
HF_CACHE=/models/hf
NFS_VOLUME=/models/hf
LOCAL_WEIGHTS_SRC=/models/DeepSeek-V4.1-Flash-1214-NVFP4
NVFP4=1
MODEL_ID=deepseek-ai/DeepSeek-V4.1-Flash-1214
MODEL_REVISION=8108c1f477ea07125394e8be834696f6f9b13cfe
SERVED_NAME=DeepSeek-V4.1-Flash-1214
OFFLINE_BUILD=1
```

关键派生值：

- `MODEL_REVISION` 前缀 `8108c1f4`（实际脚本取前 8 位）→ `DATA_SUB=tensorfold-dsv41/8108c1f4`；
- worker engram 缓存：`~/.cache/dsv41-tensorfold/engram-8108c1f4`（约 98 GB/worker）；
- rank-cache：`/models/hf/tensorfold-dsv41/8108c1f4/rank-cache`（head 4 份约 300 GB；worker 各 1 份约 75 GB）；
- hub：`/models/hf/hub/models--deepseek-ai--DeepSeek-V4.1-Flash-1214`（`refs/main` 可为 revision 或按配方约定）；
- `SERVED_NAME=DeepSeek-V4.1-Flash-1214`。

> `prepB_worker.sh` 是 B 专用脚本（硬编码 `/models/DeepSeek-V4.1-Flash-1214-NVFP4-v1` 与 `engram-1214nvfp`），**不要用于 A**；A 的 worker 缓存直接由 `scripts/prepare.sh` 生成。

### 4.3 prepare 与启动

```bash
cd /root/dsv41-flash
./scripts/prepare.sh
# 成功结尾：
#   [prepare.sh] Done: all 4 Sparks are ready.
```

systemd（仓库内模板）：

- `/etc/systemd/system/dsv41-flash.service`；
- drop-in `10-ring.conf`（必须含 `HOME=/root` 与环网 worker 地址）；
- drop-in `20-api-key.conf`（仅当 `/run/dsv41-flash/api-key` 缺失时调用 `gen-api-key.sh` 创建 key；普通重启不轮换、不向 journal 输出 key）；
- 启动：

```bash
systemctl daemon-reload
systemctl enable --now dsv41-flash.service
systemctl is-enabled dsv41-flash.service
systemctl is-active dsv41-flash.service
```

### 4.4 服务验收

```bash
curl -s http://127.0.0.1:8888/health; echo
read -r DSV41_API_KEY < /run/dsv41-flash/api-key
curl -s -H "Authorization: Bearer $DSV41_API_KEY" http://127.0.0.1:8888/v1/models; echo
curl -s -H "Authorization: Bearer $DSV41_API_KEY" \
  -H 'Content-Type: application/json' \
  --data-binary '{"model":"DeepSeek-V4.1-Flash-1214","max_tokens":16,"temperature":0,"chat_template_kwargs":{"enable_thinking":false},"messages":[{"role":"user","content":"Reply with OK."}]}' \
  http://127.0.0.1:8888/v1/chat/completions; echo
unset DSV41_API_KEY
```

预期：`/health` ok；`/v1/models` 返回 `DeepSeek-V4.1-Flash-1214`；smoke 回复 `OK`；启动日志模型占用约 83.61 GiB。

---

## 5. A 的测试方法与结果

使用与 B 完全相同的 `bench_api.py`（`DSV41_API_KEY` 环境变量传 key，stdout JSON/stderr 日志，视频素材用 `DSV41_VIDEO_4S`/`DSV41_VIDEO_30S`）：

```bash
read -r DSV41_API_KEY < /run/dsv41-flash/api-key
export DSV41_API_KEY
export DSV41_VIDEO_4S="$(cat /root/1214work/bench/clip4s.b64)"
export DSV41_VIDEO_30S="$(cat /root/1214work/bench/clip30s.b64)"
nohup python3 /root/1214work/bench/bench_api.py \
  --label A --host 127.0.0.1 --port 8888 \
  --model DeepSeek-V4.1-Flash-1214 \
  --stages preflight,single,quality,limits,long,multimodal,concurrency \
  --long-targets 4096,16384,65536,262144 \
  > /root/1214work/bench/bench_A.json \
  2> /root/1214work/bench/bench_A.log < /dev/null &
unset DSV41_API_KEY DSV41_VIDEO_4S DSV41_VIDEO_30S
```

### 5.1 单路与并发

| 场景 | A 结果 |
|---|---|
| short（256 输出，5 次） | 平均 64.6 tok/s，TTFT 0.124 s，completion 平均 103.4 |
| long_output（1500 tokens，2 次） | 平均 145.2 tok/s，TTFT 0.173 s |
| thinking（2 次） | 平均 87.6 tok/s，TTFT 0.167 s |

| 并发 n | A 平均聚合 tok/s | 备注 |
|---|---|---|
| 1 | 61 | 全部 200 |
| 2 | 77 | 全部 200 |
| 4 | 107 | 全部 200 |
| 8 | 137 | 全部 200 |
| 16 | 153（max 159） | 全部 200 |
| 20 | 147 | 16 路运行 + 4 路排队，全部 200 |

### 5.2 长上下文、质量与多模态

- 长上下文 needle（4k/16k/65k/262k）：A 全部命中；prefill 约 1.51 / 4.81 / 17.55 / 77.40 秒。
- 10 个质量用例：A 全部正确（中英文、数学 7006652、代码、逻辑、翻译、JSON）。
- 多模态（与 B 行为一致）：64×64 PNG/JPEG 黄色圆 → `Circle yellow`；1×1 红 → `Red`；2048×2048 蓝 → `Blue`；16 图请求 200 但模型计数输出 `15`；4s 视频 → `Red blue`；30s 视频受 `TF_VIDEO_MAX_FRAMES=32` 限制；像素 >134,217,728 → 400；坏 PNG/base64/缺 URL/非 `data:` URL/system 图片/placeholder/audio/坏视频 → 400；33MiB body → 400 `request body exceeds the 32 MiB limit`。
- 上下文边界：最大 `CONTEXT=1,048,576`，`max_tokens` 默认 32,768；prompt 5 tokens 时 chat 允许 reply `1,048,571`；`allowed+1` → 400；`allowed-25` 落入引擎 50-token/2048 对齐缝隙 → 500 `the prompt and its max_tokens do not fit the context window`（A/B 相同，已知行为）。

### 5.3 内存与 A/B 对比

- 启动模型内存约 83.61 GiB（与 B 相同）；
- 压测期间四机 `MemAvailable` 最低约 26.49 / 28.95 / 29.16 / 28.18 GiB（A，head/worker1/worker2/worker3 实测记录）；B 为 27.16 / 29.62 / 29.35 / 28.58 GiB，B 略好或基本相同；
- 性能上 B 在 short/long/thinking 和并发各档不慢于 A（多数略快），且 B 保留 FP8 engram，因此优先使用 B；A 保留作回滚/对比。

---

## 6. 运维、开机自启与切换

### 6.1 启停与日志

```bash
systemctl status dsv41-flash.service --no-pager
systemctl restart dsv41-flash.service
docker logs --tail 50 dsv41-flash-tf
curl -s http://127.0.0.1:8888/health
```

不要同时使用手工 `start-switchless.sh` 与 systemd 启动同一套容器；若遇到 NCCL `ncclGetUniqueId` 失败：先停服务、四台 `docker rm -f dsv41-flash-tf`，再单次 `systemctl start`。

### 6.2 开机自启（A）

- head 的 `dsv41-flash.service` enabled；`ExecStartPre` 仅在 `/run/dsv41-flash/api-key` 缺失时调用 `gen-api-key.sh`（普通重启沿用现有 key，不打印 key）；
- `start.sh` 校验 prepared marker，匹配则跳过 prepare，启动 head 容器并通过 SSH 环网地址拉起三台 worker；
- worker 无独立 `dsv41-flash.service`，容器 `restart=no`，由 head 服务驱动；四台 `docker.service` 与 `dsv41-fabric-routes.service` enabled；
- 若 head 早于 worker 启动，`Restart=on-failure` + `RestartSec=60` + `StartLimitIntervalSec=0` 会重试直到四台就绪；
- 只重启单台 worker 时，head 已 active 的 oneshot 不会自动拉起它，需要手动 `systemctl restart dsv41-flash.service`；
- API key 在 tmpfs `/run/dsv41-flash/api-key`，断电/重启会重新生成，客户端需重新读取。

### 6.3 A ↔ B 切换

切换版本只需替换 `/root/dsv41-flash/scripts/local.sh`，然后：

```bash
cd /root/dsv41-flash
./scripts/prepare.sh
systemctl restart dsv41-flash.service
# 验证 health / models / smoke；重启后 key 会轮换
```

- 切到 A：使用第 4.2 节的 `local.sh`；
- 切到 B：改用 B 文档中的 `local.sh`（`/models/DeepSeek-V4.1-Flash-1214-NVFP4-v1`、`MODEL_REVISION=1214nvfp4v1`、`engram-1214nvfp`）；
- 切换前不要删除另一版本的 checkpoint、hub、rank-cache、engram 缓存，否则 prepare 需要重建。A/B 各自独立目录，避免复用旧 `prepared` marker。

---

## 7. 排错与验收

### 7.1 排错

1. **宿主机缺 `numpy`**：全部容器内跑 `verify`/转换脚本；
2. **engram 校验差异**：A 的 engram 是有损 MXFP4，不能用源 FP8 字节相等作为验收；检查 `engram_embed_quant == "mxfp4"`、目标 shape 和抽样误差范围；
3. **不要用 `prepB_worker.sh` 处理 A**：该脚本路径/目录名硬编码 B；
4. **worker 缓存/目录冲突**：A 使用 `8108c1f4` 子目录和 `engram-8108c1f4`；B 使用 `1214nvfp` 和 `engram-1214nvfp`；不要混用；
5. **chat_template**：`prepare.sh` 的 cp 会跟随 hub snapshot 软链接；保持 hub blob 与 checkpoint 模板的 inode 关系正确（同 B 文档 3.7 节）；
6. **API key 401**：服务重启后 key 轮换，重新从 `/run/dsv41-flash/api-key` 读取，不要打印/提交 key；
7. **上下文 500 缝隙、多模态 400 边界**：与 B 相同的引擎/服务端限制，见 5.2 节。

### 7.2 验收清单（A）

- [ ] A checkpoint：48 shards、87 文件、普通文件字节 429,009,013,769；
- [ ] `config.json`：`engram_embed_quant=mxfp4`、`moe_quant_algo=NVFP4`、40 个 quantized_layers；
- [ ] index：188,245 keys、total_size 428,966,398,040；
- [ ] experts 统计：pair/formula/input/w1==w3 等按 A 口径通过，nibble8=0；
- [ ] engram 抽样误差在预期范围（记录 rel_l2/SNR），无非有限值；
- [ ] 四台 A checkpoint 文件清单/字节数一致；
- [ ] `local.sh` 使用 A 路径与 `MODEL_REVISION=8108c1f4...`；
- [ ] `prepare.sh` 输出 `Done: all 4 Sparks are ready.`；
- [ ] `dsv41-flash.service` enabled/active，`/health` ok，`/v1/models` 返回 `DeepSeek-V4.1-Flash-1214`，smoke `OK`；
- [ ] 基准、长上下文、多模态边界结果已记录；
- [ ] 启动自启链路已核对。
