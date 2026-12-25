# DeepSeek-V4.1-Flash-1214 NVFP4 变体 B（仅 experts NVFP4，Engram 保持 FP8）

> 公开脱敏版部署与验证指南。本文不含真实主机名、内网 IP、个人路径、账号或任何可用凭据。  
> 适用对象：希望把 `deepseek-ai/DeepSeek-V4.1-Flash-1214` 的 **routed experts** 转成 NVFP4，并在 4 台 NVIDIA DGX Spark 上用 TensorFold TP4 部署、验证和压测的读者。  
> 脱敏占位符与仓库其他文档一致，见 [`README.md`](../README.md) 的 Placeholders 章节。

---

## 0. 这个版本是什么

**变体 B** 是“只把 experts 量化成 NVFP4”的版本：

- 40 层 routed experts 按 `nvidia/DeepSeek-V4.1-Flash-1017-NVFP4` 的 NVFP4 张量格式重排/换算；
- 所有非 expert 张量逐字节保持官方 1214 源不变；
- **Engram 表（shards 47/48）保持官方 FP8 原始字节不变**（有损转换发生在变体 A，不在 B）；
- 生成 1017-NVFP4 兼容的 `config.json`（`engram_embed_quant="fp8"`、`moe_quant_algo="NVFP4"`）与 `hf_quant_config.json`；
- 输出 checkpoint 大小约 **492 GB**（48 shards，87 个普通文件，61 个顶层条目含隐藏文件）；tensor 数据字节和 `527,273,322,840`，普通文件总字节 `527,316,198,295`。

上游 pin：

| 组件 | 值 |
|---|---|
| 源模型 | `deepseek-ai/DeepSeek-V4.1-Flash-1214` @ `8108c1f477ea07125394e8be834696f6f9b13cfe` |
| 参考格式 | `nvidia/DeepSeek-V4.1-Flash-1017-NVFP4` @ `480550d349ede47a048eb65a276c5c01a06256e2` |
| 引擎/配方 | TensorFold 原生栈，4 台 DGX Spark TP4 ring |
| 容器镜像 | `<IMAGE_TAG>`（本次使用的本地构建为 `tensorfold-dsv41:native-<hash>`，基底 `nvcr.io/nvidia/pytorch:26.07`） |

与变体 A 的差异速查：

| 项目 | 变体 A | 变体 B（本文） |
|---|---|---|
| engram 处理 | FP8 → MXFP4（有损，约 105 GB） | **保持源 FP8 字节不变（约 203 GB）** |
| `engram_embed_quant` | `mxfp4` | **`fp8`** |
| checkpoint 体积 | 约 400 GB | **约 492 GB** |
| worker engram 缓存 | 约 98 GB | **约 190 GB** |
| 推荐度 | 较小、engram 有损 | **测试不慢于 A 且保留 FP8 engram，优先 B** |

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

> **关于 `ORDER=auto`**：`start.sh` 在无交换机环网上会按环的物理顺序排 2D split。实际 `prepare.sh` 日志里的 `node N` 才是该机器在本轮的 rank-cache 编号；不要只按 `WORKER` 变量顺序猜。示例集群中 `spark2→1、spark3→3、spark4→2`。

### 1.2 环境依赖

- 4 台 NVIDIA DGX Spark（GB10，aarch64，约 121 GiB 统一内存，Ubuntu 24.04），2 个 CX7 口按环接线，无外网。
- head 有 Docker、systemd、`nvidia-persistenced`；三台 worker 有 `docker.service`、`dsv41-fabric-routes.service`。
- 所有转换/校验工具在容器 `<IMAGE_TAG>` 内运行，镜像内需要：Python 3、`numpy`、`torch`、`safetensors`、`Pillow`、`av`；宿主机不需要 `numpy`。
- 配方放在 `/root/dsv41-flash/`（`start-switchless.sh`、`start.sh`、`stop.sh`、`scripts/prepare.sh`、`scripts/config.sh`、`scripts/local.sh`、`model/chat_template.jinja`）。
- 源权重放在每台或至少 head 的 `/models/DeepSeek-V4.1-Flash-1214-src`（48 shards，约 476 GiB）。
- 参考 1017-NVFP4 放在 `/models/DeepSeek-V4.1-Flash-1017-NVFP4`（只读参考，约 400 GB）。
- 最终 B 输出目录：`/models/DeepSeek-V4.1-Flash-1214-NVFP4-v1`。
- 工作区目录：`/tmp/1214-conv/`（`tools/`、`prior.bin`、`manifests/`、`reports/`、`READY`）、`/root/1214work/`（日志、分发脚本、测试脚本、备份）。

磁盘与缓存预算（B）：

| 项目 | head | 每台 worker |
|---|---|---|
| B checkpoint | 约 492 GB | 约 492 GB |
| rank-cache | 4 份约 300 GB | 1 份约 75 GB |
| engram 缓存 | — | 约 190 GB（shards 47/48） |
| 额外余量 | 建议 ≥ 100 GB | 建议 ≥ 100 GB |

---

## 2. 核心原理

### 2.1 1214 源模型与 shard 布局

- 源模型 `deepseek-ai/DeepSeek-V4.1-Flash-1214` 共 48 个 shards：
  - `model-00001`、`00002`、`00043`–`00048`：不包含需要转换的 routed experts，整文件原样复制；
  - 其中 `00047`、`00048` 是 FP8 engram 大表；**B 保留其原始字节，因此这两个 shard 与源完全一致**；
  - layer `L = 0..39` 的 experts 位于 `model-{L+3:05d}-of-00048.safetensors`。
- 每个 expert 有三个投影 `w1`、`w3`、`w2`；4-bit 码按每字节两个 packed 存放：
  - `w1/w3.weight`：`I8 [2304, 2560]`（逻辑 K=5120），`w1/w3.scale`：`F8_E8M0 [2304, 160]`（per-32）；
  - `w2.weight`：`I8 [5120, 1152]`（逻辑 K=2304），`w2.scale`：`F8_E8M0 [5120, 72]`（per-32）。
- 目标 NVFP4 张量：
  - `weight`：`U8 [2304, 2560]`（w1/w3）或 `[5120, 1152]`（w2）；
  - `weight_scale`：`F8_E4M3` per-16（w1/w3 `[2304, 320]`，w2 `[5120, 144]`）；
  - `weight_scale_2`：`F32` 标量（per-tensor）；
  - `input_scale`：`F32` 标量（per-expert/projection）。

### 2.2 转换规则（仅 experts）

工具：`prod/convert_layer.py` / `convert_layers.py` / `copy_unchanged.py`。

1. **weight**：源 `I8` packed nibble 码原样复制到 `U8`，唯一改动是把 nibble `0x8`（-0）改为 `0x0`（+0）；其余码不变。
2. **weight_scale**：源 per-32 `F8_E8M0` scale 拆成两个 per-16 `F8_E4M3`，相邻两列必须相等；编码公式（脚本 fail-loud，不满足即报错）：

```text
ref_smax = 该行源 per-32 scale 的最大值
rel = s - ref_smax + 8           # 断言 -9 <= rel <= 8
enc = (rel + 7) << 3             if rel >= -6
      1 << (rel + 9)             otherwise
```

3. **weight_scale_2**：per-tensor 2 的幂，`F32(2^G_exp)`：
   - `w1` 和 `w3` 共享 `G_exp = max(smax_w1, smax_w3) - 135`；
   - `w2` 独立 `G_exp = smax_w2 - 135`。
4. **input_scale**：每 `(layer, expert, projection)` 取参考 1017-NVFP4 同位置 `input_scale` 的 raw float32 值 × 2.0（指数 +1），`w1 == w3` 位级相等。该值是 1017 prior ×2，**不是**在 1214 上重新校准的。
5. 其余所有非 expert 张量逐张量复制（sha256 与源一致），8 个整 shard 原样复制。

### 2.3 元数据契约

`config.json` 由 1214 源 config 复制顶层 11 键，仅替换 `quantization_config`：

- 17 键结构与 1017-NVFP4 一致；
- `moe_quant_algo: "NVFP4"`（引擎按此选 NVFP4 路径）；
- `quant_method: "fp8"`、`weight_block_size: [32,32]`、`scale_fmt: "ue8m0"`、`expert_dtype: "fp4"`、`group_size: 16`、`quant_algo: "MIXED_PRECISION"`、`producer: {"name":"modelopt","version":"dsv4-nvfp4-experts"}`；
- `ignore`: `["*.attn.*", "*.ffn.shared_experts.*", "head", "mtp.*"]`；
- `quantized_layers`: 恰好 `layers.0.ffn.experts` … `layers.39.ffn.experts` 共 40 项，每项 `{"quant_algo":"NVFP4","group_size":16}`；
- **B 专属字段**：`engram_embed_quant: "fp8"`（A 为 `"mxfp4"`）；`engram_embed_layers: [1, 14]`、`engram_embed_block_size: 32`、`engram_embed_scale_dtype: "ue8m0"`。

其他元数据：

- `hf_quant_config.json`：逐字节复制参考 1017-NVFP4 文件（producer/quantized_layers 校验通过）；
- 非权重文件从 1214 源复制，**只排除根目录 `config.json`、根目录 `model.safetensors.index.json`、shard 文件、`.sha256/.part/.tmp`、`.cache/`**；必须保留嵌套的 `inference/config.json` 和根 `chat_template.jinja`（本次踩坑修复点）；
- `model.safetensors.index.json`：188,245 个 key，`metadata.total_size = 527,273,322,840`；
- HF hub snapshot：`models--local--DeepSeek-V4.1-Flash-1214-NVFP4/snapshots/1214nvfp4v1`，`refs/main = 1214nvfp4v1`；
- `READY` 记录全部校验报告、manifest、哈希、hub 状态。

---

## 3. 从零转换与校验（B 口径）

> 以下命令在 head（spark1）root shell 执行。容器镜像统一用 `<IMAGE_TAG>` 替换；挂载 `/tmp/1214-conv` 为 `/work`，读取 `/models` 用 `:ro`。

### 3.1 前置检查

```bash
# 换成本集群真实地址/镜像
ssh root@<HEAD_LAN_IP> 'hostname; date; df -h /models; free -h'
curl -s http://<HEAD_LAN_IP>:8888/health; echo
docker ps --format '{{.Names}} {{.Status}}'
```

确认 `/models/DeepSeek-V4.1-Flash-1214-src`、`/models/DeepSeek-V4.1-Flash-1017-NVFP4` 存在，目标目录 `/models/DeepSeek-V4.1-Flash-1214-NVFP4-v1` 尚不存在（或明确备份后再覆盖）。

### 3.2 工具与源权重校验

将转换脚本放在 `/tmp/1214-conv/tools/`：`convert_layer.py`、`convert_layers.py`、`copy_unchanged.py`、`build_index.py`、`build_meta.py`、`extract_prior_full.py`、`verify_source.py`、`verify_full.py`、`make_hub.py`、`make_ready.py`，以及源校验清单 `source_local_manifest.json` 和参考 `input_scale_1017.json`。

源清单生成方式（在能读取源权重的机器上）：

```bash
python3 prod/make_source_manifest.py /path/to/DeepSeek-V4.1-Flash-1214 /tmp/1214-conv/tools/source_local_manifest.json
```

只读校验源：

```bash
docker run --rm --network none \
  -v /models:/models:ro -v /tmp/1214-conv:/work:rw \
  --entrypoint python3 <IMAGE_TAG> \
  /work/tools/verify_source.py \
  --src-root /models/DeepSeek-V4.1-Flash-1214-src \
  --expected /work/tools/source_local_manifest.json \
  --report /work/reports/source_verify.json --workers 8
```

验收：`/tmp/1214-conv/reports/source_verify.json` 中 `ok: true`，48 shards 精确匹配，无 `.part/.tmp`。

### 3.3 提取 1017 `input_scale` 先验

```bash
docker run --rm --network none \
  -v /models:/models:ro -v /tmp/1214-conv:/work:rw \
  --entrypoint python3 <IMAGE_TAG> \
  /work/tools/extract_prior_full.py \
  --root /models/DeepSeek-V4.1-Flash-1017-NVFP4 \
  --out-bin /work/prior.bin \
  --summary /work/prior_summary.json \
  --json-ref /work/tools/input_scale_1017.json
```

验收：`prior.bin` 为 **184,320 B**（40×384×3×4）；46,080 个值有限且 >0；15,360 对 `w1==w3`；与 JSON 逐位一致。

### 3.4 转换 40 层 experts（shards 3..42）

```bash
docker run --rm --network none \
  -v /models:/models:ro -v /tmp/1214-conv:/work:rw \
  --entrypoint python3 <IMAGE_TAG> \
  /work/tools/convert_layers.py \
  --src-root /models/DeepSeek-V4.1-Flash-1214-src \
  --out-root /work/out \
  --prior-bin /work/prior.bin \
  --manifest-dir /work/manifests \
  --layers 0-39 --workers 4 --resume \
  > /work/logs/convert_layers.stdout.log 2>&1
```

验收：`/work/manifests/convert_driver_summary.json` 的 `status == "ok"`、`layers_done` 包含 0..39；失败立即重跑（`--resume` 跳过已通过 sha 校验的层）。单层耗时约 45–65 秒（4 并发）。

### 3.5 原样复制 8 shards + index + metadata

```bash
# 1) 原样复制 shards 1,2,43,44,45,46,47,48（47/48 为 FP8 engram）
docker run --rm --network none \
  -v /models:/models:ro -v /tmp/1214-conv:/work:rw \
  --entrypoint python3 <IMAGE_TAG> \
  /work/tools/copy_unchanged.py \
  --src-root /models/DeepSeek-V4.1-Flash-1214-src \
  --out-root /work/out \
  --manifest-dir /work/manifests \
  --shards 1,2,43,44,45,46,47,48 --resume

# 2) 构建并断言 index
docker run --rm --network none \
  -v /models:/models:ro -v /tmp/1214-conv:/work:rw \
  --entrypoint python3 <IMAGE_TAG> \
  /work/tools/build_index.py \
  --src-root /models/DeepSeek-V4.1-Flash-1214-src \
  --ref1017 /models/DeepSeek-V4.1-Flash-1017-NVFP4 \
  --out-root /work/out \
  --manifest-dir /work/manifests

# 3) 生成 config / hf_quant_config / 复制非权重文件
docker run --rm --network none \
  -v /models:/models:ro -v /tmp/1214-conv:/work:rw \
  --entrypoint python3 <IMAGE_TAG> \
  /work/tools/build_meta.py \
  --src-root /models/DeepSeek-V4.1-Flash-1214-src \
  --ref1017 /models/DeepSeek-V4.1-Flash-1017-NVFP4 \
  --out-root /work/out \
  --manifest-dir /work/manifests
```

验收：

- index 188,245 keys，`total_size=527,273,322,840`；
- `build_meta` 输出 `copied 36 files`，包含根 `chat_template.jinja` 和 `inference/config.json`；
- `config.json` 的 `engram_embed_quant == "fp8"`、`moe_quant_algo == "NVFP4"`，quantized_layers 恰好 40 项。

### 3.6 全量校验（全过才允许分发）

```bash
for ST in structure metadata unchanged stats fp64; do
  echo "=== $ST ==="
  docker run --rm --network none \
    -v /models:/models:ro -v /tmp/1214-conv:/work:rw \
    --entrypoint python3 <IMAGE_TAG> \
    /work/tools/verify_full.py --stage "$ST" \
    --src-root /models/DeepSeek-V4.1-Flash-1214-src \
    --out-root /work/out \
    --ref1017 /models/DeepSeek-V4.1-Flash-1017-NVFP4 \
    --prior-bin /work/prior.bin \
    --report-dir /work/reports --workers 4
done
```

各阶段含义：

| stage | 验证内容 | 参考结果 |
|---|---|---|
| `structure` | 48 shards、index 188,245 keys、total_size、weight_map、shape、offset、无残留 | 16/16 PASS |
| `metadata` | config 11 顶层键/17 quant 键、`engram_embed_quant=fp8`、hf_quant_config、36 复制文件、tokenizer、根 `chat_template.jinja` + `inference/config.json` 存在 | 20/20 PASS |
| `unchanged` | 8 个原样 shard 整文件 sha256==源（213,801,933,368 B）；40 个转换 shard 中非专家张量 sha==源（7,706,516,928 B） | PASS |
| `stats` | 全部 46,080 个 expert 张量：scale 成对相等、E4M3 公式、rel 范围、nibble8=0、weight_scale_2 精确 2^G、input_scale == f32(2*prior)、w1==w3 | PASS |
| `fp64` | layer 0/13/27/39 全部 384 experts×3 做 fp64 反量化对比，`max_abs_diff=0.0`、mismatch=0 | PASS |

GPU 内核检查（可选，推荐）：

```bash
for L in 0 3 14 27 39; do
  docker run --rm --gpus all --network none \
    -v /models:/models:ro \
    --entrypoint python3 <IMAGE_TAG> \
    /tensorfold/tools/dsv41-zig/native/check_nvfp4.py \
    /models/DeepSeek-V4.1-Flash-1214-NVFP4-v1 "$L" 12 \
    /models/DeepSeek-V4.1-Flash-1214-src
done
```

每层最后一行应为 `all NVFP4 checks hold`。

### 3.7 落盘、HF hub、READY

```bash
mv /tmp/1214-conv/out /models/DeepSeek-V4.1-Flash-1214-NVFP4-v1

docker run --rm --network none \
  -v /models:/models:rw -v /tmp/1214-conv:/work:rw \
  --entrypoint python3 <IMAGE_TAG> \
  /work/tools/make_hub.py \
  --ckpt-root /models/DeepSeek-V4.1-Flash-1214-NVFP4-v1 \
  --hub-dir /models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4 \
  --rev 1214nvfp4v1 \
  --report /work/reports/hub_snapshot.json
```

**必须处理的 chat_template 坑**：`prepare.sh` 会 `cp /root/dsv41-flash/model/chat_template.jinja` 到 hub snapshot 视图。如果 hub `blobs/chat_template.jinja` 是 checkpoint 官方文件的硬链接，`cp` 会跟随软链接改写 checkpoint 文件。正确做法是让 hub blob 保存配方的独立副本，checkpoint 保留官方模板：

```bash
rm -f /models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4/blobs/chat_template.jinja
cp --preserve=timestamps /root/dsv41-flash/model/chat_template.jinja \
  /models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4/blobs/chat_template.jinja
stat -c '%i %s %n' \
  /models/DeepSeek-V4.1-Flash-1214-NVFP4-v1/chat_template.jinja \
  /models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4/blobs/chat_template.jinja
```

验收：checkpoint 的模板为官方约 17,077 B，hub blob 为配方约 11,416 B，两者 inode 不同。

生成 READY：

```bash
docker run --rm --network none \
  -v /models:/models:ro -v /tmp/1214-conv:/work:rw \
  --entrypoint python3 <IMAGE_TAG> \
  /work/tools/make_ready.py \
  --work-dir /work \
  --final-dir /models/DeepSeek-V4.1-Flash-1214-NVFP4-v1 \
  --hub-dir /models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4
```

验收：`READY` 中 `ok: true`、`fails: []`、`final_files_count: 61`、`shards: 48`、`metadata_copied_files: 36`、`gpu_checks` 5 层 ok。最终普通文件计数应为 87：

```bash
find /models/DeepSeek-V4.1-Flash-1214-NVFP4-v1 -type f | wc -l       # 87
```

---

## 4. 部署到四台 Spark

### 4.1 分发 B checkpoint 到三台 worker

使用 raw-TCP 分发脚本或 `rsync`（两者选一；都要逐文件校验）。

`rsync` 示例（在 head 上，目标地址替换为你的环网地址）：

```bash
rsync -aH --partial --inplace --info=progress2 \
  /models/DeepSeek-V4.1-Flash-1214-NVFP4-v1/ \
  root@<RING_IP_SPARK2>:/models/DeepSeek-V4.1-Flash-1214-NVFP4-v1/
```

或使用仓库/工作区的 `dist_send.py` + `dist_recv.py`（本次使用 raw TCP，端口示例 `45682`；`dist_recv.py` 示例只允许 loopback/私有网段的 bind，公开使用时按自己的环网网段调整白名单）：

```bash
# 在每台 worker（先启动接收端；用绝对路径并脱离终端）
setsid -f python3 /root/1214work/dist_recv.py \
  /models/DeepSeek-V4.1-Flash-1214-NVFP4-v1 \
  <WORKER_RING_IP> 45682 /root/1214work/dist_recv.log \
  >/dev/null 2>&1 </dev/null

# 在 head 启动发送端
setsid -f python3 /root/1214work/dist_send.py \
  /models/DeepSeek-V4.1-Flash-1214-NVFP4-v1 \
  <WORKER_RING_IP> 45682 /root/1214work/dist_send.log 3 \
  >/dev/null 2>&1 </dev/null
```

验收：每台 worker 87 个文件、普通文件总字节 `527,316,198,295`，日志出现 `ALL FILES TRANSFERRED AND VERIFIED`。

### 4.2 版本 B 的 `scripts/local.sh`

在 head 的 `/root/dsv41-flash/scripts/local.sh` 写入（占位地址按实际环网替换；保持 `WORKER` 按物理环顺序）：

```bash
WORKER=192.0.2.2              # spark2
WORKER2=203.0.113.1           # spark3（按实际环网地址替换）
WORKER3=198.18.0.1            # spark4（按实际环网地址替换）
HF_CACHE=/models/hf
NFS_VOLUME=/models/hf
LOCAL_WEIGHTS_SRC=/models/DeepSeek-V4.1-Flash-1214-NVFP4-v1
NVFP4=1
MODEL_ID=local/DeepSeek-V4.1-Flash-1214-NVFP4
MODEL_REVISION=1214nvfp4v1
SERVED_NAME=DeepSeek-V4.1-Flash-1214
OFFLINE_BUILD=1
```

关键派生值：

- `MODEL_REVISION` 前 8 位 `1214nvfp` → `DATA_SUB=tensorfold-dsv41/1214nvfp`；
- worker engram 缓存目录 `~/.cache/dsv41-tensorfold/engram-1214nvfp`；
- hub：`/models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4`；
- 必须设置 `SERVED_NAME=DeepSeek-V4.1-Flash-1214`，否则配方默认名会变成 1017。

### 4.3 可选：提前生成 worker 缓存

`scripts/prepare.sh` 会自动完成，也可在 worker 提前并行生成 rank-cache 和 engram 副本（脚本中的镜像名/路径按你的实际环境替换）：

```bash
# worker spark2 / spark3 / spark4 分别执行一次，参数 NODE 取 prepare 日志确认的 node 编号
# 本示例：spark2=1、spark3=3、spark4=2
setsid -f bash /root/1214work/prepB_worker.sh 1 >/dev/null 2>&1 </dev/null
```

脚本行为：

- 容器内运行 `tf-dsv41-rank-cache /ckpt /out "$NODE" 4 --parity` 生成 `/models/hf/tensorfold-dsv41/1214nvfp/rank-cache/rank{N}of4-*.bin`（约 75 GB/worker）；
- 并行把 `model-00047-of-00048.safetensors`、`model-00048-of-00048.safetensors` 复制到 `~/.cache/dsv41-tensorfold/engram-1214nvfp`（先 `.part` 再改名，约 190 GB/worker）。

如果重复启动出现两个 `prepB_worker.sh` 竞争写 `.partial/.part`，先按 PID 停止重复进程、删不完整文件，再用单实例重跑；不要用宽泛的 `pkill -f`（可能匹配到 ssh 包装命令）。

### 4.4 prepare 与启动

在 head 执行：

```bash
cd /root/dsv41-flash
./scripts/prepare.sh
# 首次生成 hub 视图、4 份 head rank-cache、3 台 worker rank-cache + engram 副本；
# 全部成功时结尾输出：
#   [prepare.sh] Done: all 4 Sparks are ready.
```

systemd 配置（仓库内已有脱敏模板）：

- `/etc/systemd/system/dsv41-flash.service`：`Type=oneshot`、`RemainAfterExit=yes`、`Restart=on-failure`、`RestartSec=60`、`StartLimitIntervalSec=0`；
- `/etc/systemd/system/dsv41-flash.service.d/10-ring.conf`：必须设置 `HOME=/root` 和环网 `WORKER/WORKER2/WORKER3/MASTER_ADDR`；
- `20-api-key.conf`：`ExecStartPre` 生成新 key，`ExecStartPost` 在 journal 末尾打印 key；
- 启动：

```bash
systemctl daemon-reload
systemctl enable --now dsv41-flash.service
systemctl is-enabled dsv41-flash.service
systemctl is-active dsv41-flash.service
```

> `prepare.sh` 手工执行时如果使用管理网 IP，而 systemd drop-in 覆盖为环网 IP，首次 `systemctl start` 会按 systemd 环境自动重跑一次 prepare（缓存齐全时约 1 分钟）；这是正常的 marker 校验行为。

### 4.5 服务验收

```bash
systemctl status dsv41-flash.service --no-pager
curl -s http://127.0.0.1:8888/health; echo

read -r DSV41_API_KEY < /run/dsv41-flash/api-key
curl -s -H "Authorization: Bearer $DSV41_API_KEY" http://127.0.0.1:8888/v1/models; echo

curl -s -H "Authorization: Bearer $DSV41_API_KEY" \
  -H 'Content-Type: application/json' \
  --data-binary '{"model":"DeepSeek-V4.1-Flash-1214","max_tokens":16,"temperature":0,"chat_template_kwargs":{"enable_thinking":false},"messages":[{"role":"user","content":"Reply with OK."}]}' \
  http://127.0.0.1:8888/v1/chat/completions; echo
unset DSV41_API_KEY
```

预期：`/health` 为 `{"status":"ok"}`，`/v1/models` 返回 `DeepSeek-V4.1-Flash-1214`，smoke 回复 `OK`；容器启动日志显示模型占用约 83.61 GiB、四台加载约 35 秒。

---

## 5. 对比测试：方法与 B 的结果

### 5.1 测试脚本

来源为工作区的 `bench/bench_api.py`（放到 `/root/1214work/bench/` 或任意目录），特点：

- Python 标准库 `http.client`，多模态阶段使用 Pillow 生成 PNG/JPEG 测试图；
- API key 只从环境变量 `DSV41_API_KEY` 读取，结果 JSON 输出 stdout，进度日志输出 stderr；视频素材通过 `DSV41_VIDEO_4S`/`DSV41_VIDEO_30S` 注入；
- 支持 `--stages preflight,single,quality,limits,long,multimodal,concurrency`。

运行：

```bash
read -r DSV41_API_KEY < /run/dsv41-flash/api-key
export DSV41_API_KEY
export DSV41_VIDEO_4S="$(cat /root/1214work/bench/clip4s.b64)"
export DSV41_VIDEO_30S="$(cat /root/1214work/bench/clip30s.b64)"

nohup python3 /root/1214work/bench/bench_api.py \
  --label B --host 127.0.0.1 --port 8888 \
  --model DeepSeek-V4.1-Flash-1214 \
  --stages preflight,single,quality,limits,long,multimodal,concurrency \
  --long-targets 4096,16384,65536,262144 \
  > /root/1214work/bench/bench_B.json \
  2> /root/1214work/bench/bench_B.log < /dev/null &

unset DSV41_API_KEY DSV41_VIDEO_4S DSV41_VIDEO_30S
```

内存采样（3 秒间隔，四机顺序读取 `/proc/meminfo`）：

```bash
nohup /root/1214work/bench/mem_sampler.sh \
  /root/1214work/bench/mem_B.csv 3 >/dev/null 2>&1 < /dev/null &
```

### 5.2 B 基准结果

单路（`tensorfold.tokens_per_second`）：

| 场景 | B 结果 |
|---|---|
| short（256 tokens 输出，5 次） | 平均 67.7 tok/s，TTFT 0.130 s，completion 平均 103 |
| long_output（1500 tokens，2 次） | 平均 152.7 tok/s，TTFT 0.134 s |
| thinking（2 次） | 平均 109.6 tok/s，TTFT 0.163 s |

并发平均聚合 tok/s：

| n | B | 说明 |
|---|---|---|
| 1 | 64 | 全部 200 |
| 2 | 90 | 全部 200 |
| 4 | 113 | 全部 200 |
| 8 | 138 | 全部 200 |
| 16 | 159（max 162） | 全部 200 |
| 20 | 154 | 16 路运行 + 4 路排队，20/20 200 |

长上下文 needle（`BLUE-OTTER-7319`，4k/16k/65k/262k）：全部命中；prefill 约 1.56 / 4.82 / 17.13 / 77.50 秒。

质量用例 10 个（中英文、数学、代码、逻辑、翻译、JSON）：全部回答正确；其中数学 `1234*5678=7006652`、JSON Paris/France 正确。与 A 对比：5 个用例逐字节一致（`capital_au`、`code_fib`、`music_bach`、`translate_fox`、`json_paris`），其余 5 个语义正确、措辞不同。

### 5.3 上下文/输出边界（A/B 相同）

- 最大上下文 `CONTEXT = 1,048,576`；请求未给 `max_tokens` 默认 `32,768`；
- prompt `"hi"` 渲染 5 tokens 时 chat 允许最大回复 `1,048,571`；
- `max_tokens=1,048,572` → HTTP 400 `context_length_exceeded`；
- `max_tokens=1,048,546`（`allowed-25`）chat 通过但引擎返回 HTTP **500** `the prompt and its max_tokens do not fit the context window`：引擎池子要求 `prompt + max_tokens + 50` 并按 2048 对齐（`align2048`），存在约 49 tokens 的最后缝隙；这是已知引擎错误映射问题，A/B 相同，未修改引擎；
- 并发运行上限 16，超过排队不拒绝；池总容量 `2,097,152`。

### 5.4 多模态边界

| 用例 | 结果 |
|---|---|
| 64×64 PNG/JPEG 黄色圆 | 200，`Circle yellow`，prompt_tokens 206 |
| 1×1 红色 PNG | 200，`Red`（198） |
| 2048×2048 蓝色 PNG | 200，`Blue`（1008） |
| 16 张 64×64 图 | 200，pt 2978，模型回答 `15`（模型计数能力，不是接口失败） |
| 4 秒视频（前红后蓝） | 200，pt 1654，`Red blue` |
| 30 秒视频 | 200，pt 6542，受默认 `TF_VIDEO_MAX_FRAMES=32` 限制 |
| 16384×8193 fake PNG（134,234,112 px） | 400，`Image size ... exceeds limit of 134217728 pixels...` |
| 坏 PNG/非法 base64/缺 URL/非 `data:` URL/system 图片/placeholder 注入/audio | 400 `invalid_request_error` |
| 坏视频 | 400 `video input: Invalid data found...` |
| 33MiB 请求体（声明） | HTTP 400 `request body exceeds the 32 MiB limit` |
| 带图上下文探测 | rendered prompt 190 tokens，chat 允许 1,048,386；`allowed+1` → 400，`allowed-25` → 500（同上对齐缝隙） |

其他源码限制：只接受 user/tool 消息中的 base64 `data:` URL；图片像素上限 134,217,728；body 上限 32MiB；视频默认 2fps/32 帧/最大边 768；audio 不支持。

### 5.5 资源观测

- 启动日志模型占用约 83.61 GiB（四机统一内存）；压测期间四机 `MemAvailable` 最低约 27.16 / 29.62 / 29.35 / 28.58 GiB（head / worker1 / worker2 / worker3，顺序按四台实测记录）。
- 最终四台各保留 B checkpoint 约 492 GB + B rank-cache（head 4 份约 300 GB、worker 各约 75 GB）+ worker engram 约 190 GB。

---

## 6. 运维、开机自启、切换与回滚

### 6.1 启停与日志

```bash
systemctl status dsv41-flash.service --no-pager
systemctl restart dsv41-flash.service
docker logs --tail 50 dsv41-flash-tf
curl -s http://127.0.0.1:8888/health
```

不要同时使用手工 `start-switchless.sh` 与 systemd 启动同一套容器；重启/启动只用一个入口，避免 NCCL `ncclGetUniqueId` 与残留容器冲突。若发生 NCCL 启动失败：先停服务、四台 `docker rm -f dsv41-flash-tf`，再单次 `systemctl start`。

### 6.2 开机自启（B）

- head 上 `dsv41-flash.service` 必须 `enabled`；`Type=oneshot` + `RemainAfterExit=yes`；`Restart=on-failure`、`RestartSec=60`、`StartLimitIntervalSec=0`、`TimeoutStartSec=0`；
- `ExecStartPre` 仅在 `/run/dsv41-flash/api-key` 缺失时调用 `scripts/gen-api-key.sh`（tmpfs，0600；普通重启不轮换，不打印 key）；`ExecStart=start-switchless.sh` → `start.sh`；
- `start.sh` 读取 `scripts/local.sh`（B 配置），校验 `/root/.local/state/dsv41-tensorfold/prepared` 的 marker（包含 model revision、image、worker 地址等）；匹配则跳过 prepare，直接启动 head 容器并通过 SSH 环网地址拉起三台 worker；
- 三台 worker 没有独立的 `dsv41-flash.service`，容器 `restart=no`，由 head 启动脚本驱动；四台 `docker.service` 与 `dsv41-fabric-routes.service` enabled，环网地址由 netplan 静态持久化；
- 若 head 先启动、worker 尚未就绪，systemd 每 60 秒重试；四机正常开机后约 1 分钟 ready；
- **如果只单独重启一台 worker**，head 上已 active 的 oneshot 服务不会自动感知，需要手动 `systemctl restart dsv41-flash.service`。

> 注意：不同集群的 WiFi/管理网地址可能变化，但 systemd drop-in 和 `10-ring.conf` 应固定使用静态环网地址；NCCL bootstrap 用网卡名（如 `wlan0`）而不是 IP。

### 6.3 API key 与客户端

- key 每次服务启动重新生成，位于 `/run/dsv41-flash/api-key`（tmpfs，0600，断电消失）；不要打印/提交 key；
- `/v1/*` 需要 `Authorization: Bearer <key>` 或 `x-api-key`；`/health` 与 `/metrics` 开放；
- 重启服务后旧 key 立即失效，所有客户端必须重新读取新 key；不要把 key 写入仓库或脚本字面量；
- 本仓库的 `scripts/verify_api.py` 通过环境变量 `DSV41_API_KEY` 读取 key，可用于验收。

### 6.4 切换/回滚

- 保留另一版本（A）的 checkpoint、hub、rank-cache、engram 缓存和 `local.sh` 备份；
- 回滚步骤：把 `local.sh` 换成目标版本配置 → `cd /root/dsv41-flash && ./scripts/prepare.sh` → `systemctl restart dsv41-flash.service` → 验证 health/models/smoke；重启后 key 会变化；
- 切换前确认 `prepared` marker 与当前 `local.sh` 一致；若不一致 prepare 会重跑（缓存齐时约 1 分钟）。

---

## 7. 排错清单

1. **宿主机 `ModuleNotFoundError: numpy`**：所有 `verify_full.py` / `convert_layer.py` 用容器执行。
2. **元数据少文件**：只排除根级 `config.json` 和根级 `model.safetensors.index.json`；保留嵌套 `inference/config.json` 和根 `chat_template.jinja`。
3. **chat_template 被覆盖**：按 3.7 节替换 hub blob 为独立配方副本，checkpoint 保留官方模板。
4. **worker 重复预生成**：`ps -eo pid,ppid,args` 找 PID 后精确终止，清理 `.partial/.part` 后单实例重跑。
5. **后台任务被 SSH 断开杀掉**：使用 `setsid -f ... >/dev/null 2>&1 </dev/null` 或 `nohup ... < /dev/null &`；使用绝对路径，不用 `cd && cmd &` 假设后续命令都在子 shell。
6. **`pkill -f` 误杀 ssh 包装**：用明确 PID，不要匹配宽泛字符串。
7. **worker 编号**：以 `prepare.sh` 输出的 `node N` 为准；`prepB_worker.sh <N>` 的 N 可能不是 `WORKER` 变量顺序（`ORDER=auto` 会重排）。
8. **上下文 500 缝隙**：`max_tokens` 落在最后约 49 tokens 时 chat 通过、引擎返回 500；A/B 相同，属于已知引擎行为。
9. **多模态 400**：检查是否为 base64 `data:` URL、是否在 user/tool 消息中、是否超出 134,217,728 像素或 32 MiB body；视频是否超过 32 帧限制。
10. **key 401**：检查服务是否刚重启过（key 已轮换），重新从 `/run/dsv41-flash/api-key` 读取。

---

## 8. 验收清单（B）

- [ ] 源 48 shards 校验 `source_verify.json` ok=true；
- [ ] `prior.bin` 184,320 B，46,080 个 input_scale 通过；
- [ ] 40 层转换 `convert_driver_summary.json` status=ok；
- [ ] 8 个原样 shards 整文件 sha256==源；
- [ ] index 188,245 keys，total_size 527,273,322,840；
- [ ] `config.json` `engram_embed_quant=fp8`、`moe_quant_algo=NVFP4`、40 个 quantized_layers；
- [ ] verify structure 16/16、metadata 20/20、unchanged/stats/fp64 全部 ok；
- [ ] `check_nvfp4.py` 5 层输出 `all NVFP4 checks hold`；
- [ ] READY ok=true，hub snapshot 61 entries / 48 shards / 87 files；
- [ ] 三台 worker B 文件 87 个、字节 527,316,198,295；
- [ ] `local.sh` 为 B，`prepare.sh` 输出 `Done: all 4 Sparks are ready.`；
- [ ] `dsv41-flash.service` enabled/active，`/health` ok，`/v1/models` 返回 `DeepSeek-V4.1-Flash-1214`，smoke 返回 OK；
- [ ] B 基准、长上下文、质量、多模态边界结果已记录；
- [ ] 开机自启链路（unit enabled、worker docker/fabric-routes enabled、prepared marker 匹配）已检查。
