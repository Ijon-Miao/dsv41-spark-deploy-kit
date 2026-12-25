# 多协议客户端接入指南（route-a / TensorFold native）

本文面向接入 `http://<rank0>:8888` 的客户端开发者，覆盖 4 类已实现协议：OpenAI Chat/Completions、OpenAI Responses、Anthropic Messages、vLLM tokenize/detokenize，以及认证、流式、思考控制、预算预检与错误契约。

> **真源声明**：机器可读的能力真源是 `GET /v1/capabilities`（需 API key），其次是 `GET /v1/models` 的富化字段。本文与 `docs/api-reference.md`、`docs/openapi.json`、`docs/thinking-control.md` 均由实现生成或逐条核对；如与运行时返回值不一致，以 `/v1/capabilities`、`/v1/models`、`/v1/tokenize` 的实时响应为准，并按下文第 8 节做冒烟与文档门禁回归。
>
> 本文依据 2026-12-24 本地源码副本 `.probe/route-a/patched/zig/src/server/`（`routes.zig`、`openai.zig`、`responses.zig`、`responses_translate.zig`、`anthropic.zig`、`anthropic_translate.zig`、`tokens.zig`、`fields.zig`、`auth.zig`、`server.zig`、`http_body.zig`、`sse.zig`、`video.zig`、`messages.zig`、`chat.zig`）逐条核对。**未在本文档编写时执行任何线上推理 POST**。

---

## 1. 协议矩阵

| 协议 | 路径（canonical / alias） | 非流式 | 流式 SSE | 工具调用 | 思考控制 | 备注 |
|---|---|---:|---:|---:|---|---|
| OpenAI Chat Completions | `POST /v1/chat/completions`（suffix 匹配 `/*/chat/completions`） | 是 | 是 | `tools[].function`、`tool_choice`、`parallel_tool_calls` | `reasoning_effort`（名称或整数 1–100）、`thinking_budget`、`chat_template_kwargs` | 默认沿用服务端 `--thinking --reasoning-effort max` |
| OpenAI Completions | `POST /v1/completions`（suffix 匹配 `/*/completions`） | 是 | 是 | — | 同上（`reasoning_effort`/`thinking_budget` 顶层字段） | `prompt` 可为字符串、token id 数组或文本数组；响应 `object: text_completion` |
| OpenAI Responses | `POST /v1/responses`（alias `/responses`）；`GET`/`DELETE /v1/responses/{response_id}`（alias `/responses/{response_id}`） | 是 | 是 | `tools[].type="function"`、`function_call` / `function_call_output` items | `reasoning.effort`（名称或整数 1–100）、顶层 `thinking_budget` | 默认 `store: true`，内存 store 1024 条 / 256 MiB；`previous_response_id` 依赖 store |
| Anthropic Messages | `POST /v1/messages`（alias `/messages`）；`POST /v1/messages/count_tokens`（alias `/messages/count_tokens`） | 是 | 是（typed SSE events） | 仅 `type:"custom"` 的客户端函数工具；`tool_use` / `tool_result` blocks | `thinking` block（`disabled`/`enabled`/`adaptive`）、`output_config.effort`（名称或整数 1–100） | **省略 `thinking` 默认关闭**（与 chat/responses 相反） |
| vLLM tokenize / detokenize | `POST /v1/tokenize`（alias `/tokenize`）、`POST /v1/detokenize`（alias `/detokenize`） | 是（纯 JSON） | 否 | 以 `tools`/`tool_choice` 参与渲染计数 | `reasoning_effort`、`chat_template_kwargs` 参与渲染计数 | 返回 `count`、`max_model_len`、`tokens` 及预算预检字段 |

端点完整清单见 `docs/api-reference.md` 的 **Endpoints** 表（由 `tools/gen-api-docs.js` 从 `routes.zig` 的 `endpoints` 表生成，与 `/v1/capabilities` 的 `endpoints` 同源）。

### 1.1 明确支持与明确不支持（逐协议）

#### OpenAI Chat Completions（`/v1/chat/completions`）

支持：

- `messages`（`system`/`developer`/`user`/`assistant`/`tool`）、`temperature`、`top_p`、`top_k`、`min_p`、`seed`、`max_tokens`、`max_completion_tokens`、`stop`（非空字符串或非空字符串数组）、`ignore_eos`、`stream`、`stream_options.include_usage`。
- `tools`（函数工具；`tools[].function.name` 必填）、`tool_choice`（`none`/`auto`/`required`/命名函数）、`parallel_tool_calls`（`false` 时只返回/流出一个调用）。
- `response_format`（`text`/`json_object`/`json_schema`，见 `grammar.fields`）、`reasoning_effort`、`thinking_budget`、`chat_template_kwargs`（`enable_thinking`、`thinking`、`reasoning_effort`）、`draft`、`priority`（`"background"`）、`return_token_ids`。
- 图片/视频（仅视觉引擎，见 1.2 限制）：OpenAI 格式 `content` 数组中的 `image_url`（`data:` base64）与 `video_url`（`data:` base64）。

明确拒绝（400，除非特别说明）：

- `n` 不是 1：`n must be 1; multiple choices are not supported`。
- `logprobs: true`：`logprobs are not supported by this model or backend`；`top_logprobs` 出现即 400（任何非 null 值（含 0）都会先因缺少 `logprobs: true` 返回 400；`logprobs: true` 本身也会被拒绝）。
- 顶层媒体字段（`image`、`images`、`image_url`、`input_image`、`audio`、`input_audio`、`video`、`video_url`）或 `modalities` 非 `["text"]`：`this server accepts and produces text only; image, audio and video are unsupported`（图片只能位于 `messages[].content[]` 且引擎具备 vision）。
- 无视觉能力的引擎收到任何图片/视频 part：`this server accepts text parts only; image, audio and video inputs are unsupported`。
- 远程 `http(s)://` 图片/视频 URL：`image input: image URLs are off on this server (send a base64 data URL)` / `video input: video_url must be a base64 data: URL (remote URLs are off on this server)`。
- `audio` / `input_audio`：任何协议均不支持。

#### OpenAI Completions（`/v1/completions`）

- `prompt`：字符串、token id 整数数组，或由字符串/整数数组组成的数组；空 `prompt` 按空文本处理。
- 流式仅发送文本增量（`text`），无 `delta` 对象；非流式返回 `choices[0].text`、`finish_reason`、`logprobs: null`。
- 其他采样/思考字段与 chat 共用同一检查；不支持 `messages` 语义（`messages` 仅在非空数组时作为历史输入处理，见 `openai.plan`）。

#### OpenAI Responses（`/v1/responses`）

支持：

- 输入：`input` 为字符串或非空 item 数组；item 类型仅 `message`（`role`: `user`/`assistant`/`system`/`developer`；content 支持 `input_text`/`output_text`/`text`/`refusal`/`input_image`）、`function_call`、`function_call_output`、`reasoning`（明文 `content[].text`）。
- `instructions`（字符串）、`max_output_tokens`、`temperature`、`top_p`、`top_k`、`min_p`、`seed`、`stop`、`parallel_tool_calls`、`draft`、`thinking_budget`、`ignore_eos`、`priority`、`return_token_ids`、`chat_template_kwargs`（经 `passed` 透传）。
- `reasoning: {effort, summary}`（`effort` 支持名称或整数 1–100；`summary` 仅回显）、`text.format`（`text`/`json_object`/`json_schema`）。
- `tools` 仅 `type:"function"`；`tool_choice` 支持 `none`/`auto`/`required`/`{"type":"function","name":...}`/`{"type":"allowed_tools","mode":"auto"|"required","tools":[function...]}`。
- `store`：缺省 `true`；`false` 不写入内存 store。
- `previous_response_id`：沿存储链取回历史消息（含 `store: false` 的父响应不存在时 400）。
- `metadata`：最多 16 对字符串；key ≤ 64 字符，value ≤ 512 字符。
- `include`：非空即 400（`include is not supported (...)`，reasoning 以明文 `reasoning` item 返回，不加密）。
- `truncation`：仅接受 `"disabled"`；其他值 400（超长 prompt 直接拒绝而非截断）。
- `top_logprobs`：出现即 400（含 `0`；任何非 null 值都会先触发 `top_logprobs requires logprobs: true`，而 `logprobs: true` 本身也被 `probabilityOptions` 拒绝）。

明确拒绝（400）：

| 字段 | 行为 | 实现位置 |
|---|---|---|
| `background`（truthy） | `background responses are not supported: send the request and wait for it` | `responses_translate.zig:14-19` |
| `conversation`（truthy） | `conversations are not supported: send previous_response_id or the items` | 同上 |
| `prompt`（truthy） | `prompt templates are not supported: send input and instructions` | 同上 |
| `context_management`（truthy） | `context management is not supported` | 同上 |
| `include`（非空） | `include is not supported (...)` | `responses_translate.zig:257-266` |
| encrypted reasoning | input 中 `reasoning` item 带 `encrypted_content` 且无明文 `content` 时：`encrypted reasoning is not supported: send the reasoning item's content` | `responses_translate.zig:157` |
| 非 `function` tools | `tools of type ... are not supported: this server runs function tools only` | `responses_translate.zig:173` |
| 未知 input item 类型 | `input items of type ... are not supported: send messages, function_call, function_call_output and reasoning items` | `responses_translate.zig:159` |
| 未知 content part 类型 | `content parts of type ... are not supported: send input_text or input_image` | `responses_translate.zig:62` |
| `input_image` 使用 file id | `input_image needs an image_url (a URL or data URL); file ids are not supported` | `responses_translate.zig:54` |
| `function_call_output` 非法 output | `a function_call_output's output must be a string or input_text and input_image parts` | `responses_translate.zig:89` |

**Responses 内存 store 语义（必须告知客户端）**：

- 每条完成响应保存为一条 entry（仅内存，进程重启即丢失）；上限 **1024 条 / 256 MiB**（`responses.zig:40-46`），超限按最旧优先淘汰（`Store.put`）。
- `previous_response_id` 命中被删除（`DELETE /v1/responses/{id}`）、淘汰或从未 store 的 id 时，返回 **400**：`previous response 'resp_...' is not stored here (store: false, deleted, or evicted): send the conversation's items instead`。
- `GET /v1/responses/{id}` 未命中返回 404（`no stored response has id '...'`，`param: "response_id"`）；`DELETE` 成功返回 `{"id": ..., "object": "response", "deleted": true}`，未命中 404。
- 流式 `store: true` 在发出 `response.completed`/`response.incomplete` 时写入 store。

#### Anthropic Messages（`/v1/messages`、`/v1/messages/count_tokens`）

支持：

- 顶层：`model`（必填）、`messages`（`user`/`assistant`/`system`）、`system`（仅 text blocks）、`max_tokens`（仅 JSON 正整数；JSON 字符串如 `"16"` 会 400 `max_tokens must be a positive integer`；`count_tokens` 可不传）、`stream`、`temperature`、`top_p`、`top_k`、`stop_sequences`（非空字符串数组）、`tools`、`tool_choice`、`output_config`（`effort`、`format.json_schema`）、`thinking`（`disabled`/`enabled`/`adaptive`；`enabled` 需 `budget_tokens` 为正且小于 `max_tokens`）、`context_management`。
- content blocks：`text`、`image`（仅 `user` role 与 `tool_result` 内）、`thinking`（仅 `assistant`）、`tool_use`（仅 `assistant`，`input` 必须为对象）、`tool_result`（仅 `user`；`content` 为 text/image blocks；`is_error: true` 前置 `Tool error: ` 文本）。
- `tool_choice`：`auto`/`none`/`any`/`tool`（命名）；`disable_parallel_tool_use` 映射为 `parallel_tool_calls: false`。
- `context_management`：仅接受 `edits` 为空或每项严格等于 `{"type":"clear_thinking_20251015","keep":"all"}`；其他 400（`context_management supports clear_thinking with keep: all only`）。
- 错误体为 Anthropic 格式（`{"type":"error","error":{"type":"...","message":"..."}}`）；401 返回 `authentication_error`。

明确拒绝（400）：

- `tools` 中非 `custom` 类型（含服务端内置工具）：`only client-defined function tools are supported`；`tool.input_schema` 必须为对象。
- `container`、`mcp_servers`、`service_tier`：仅接受空数组或字符串 `"auto"`；其他值：`<name> is not supported by this server`（`anthropic_translate.zig:209-212`）。
- `redacted_thinking` block：`redacted thinking cannot be decoded by this local model; send plaintext thinking`。
- mid-conversation `system` message 的前一条必须为 `user` 或 `system`，后一条为 `assistant` 或 `system`（结束按虚拟 assistant 处理），否则 400；`clear_at` 仅可缺省/`null`/`"never"`、不得带 per-message `output_config`（`anthropic_translate.zig:82-93`）。
- `image.source.type` 仅 `base64`/`url` 语法可通过翻译；`url` 会在渲染阶段因服务器仅接受 `data:` base64 而 400；`file` id 不支持（`image.source.type must be base64 or url; file IDs are unsupported`）。`base64` 的 `media_type` 仅接受 `image/jpeg`、`image/png`、`image/gif`、`image/webp`。
- `thinking.type` 非 `disabled`/`enabled`/`adaptive`；`thinking.enabled` 的 `budget_tokens` 缺失、非正或 `>= max_tokens`：`thinking.budget_tokens must be positive and less than max_tokens`（`count_tokens` 跳过 `max_tokens` 比较）。
- `output_config.effort` 非名称且非 1–100 整数：`output_config.effort must be an integer from 1 to 100, or one of none, minimal, low, medium, high, xhigh or max`。
- `output_config.format` 非 `json_schema` + `schema` 对象；`tool_choice.type` 非法；`stop_sequences` 含空串。
- `audio`（所有协议）与远程 URL 媒体：不支持/拒绝。

`count_tokens` 响应：`{"input_tokens": N, "reply_budget_tokens": ..., "max_concurrent_streams_for_prompt": ...}`（后两项为 additive 预算预检字段，见 `docs/api-reference.md` 与 `README.md` 的预算矩阵）。

#### vLLM tokenize / detokenize

- `POST /v1/tokenize`：`messages`（与 chat 相同渲染，含 `tools`/`tool_choice`/`reasoning_effort`/`chat_template_kwargs`；`add_generation_prompt` 默认 `true`）**或** `prompt` 字符串（`add_special_tokens` 默认 `true`）。`return_token_strs: true` 追加 `token_strs`。请求 `max_tokens` 可选（0 或缺省 = 服务端默认），非整数/负数 400。
- 响应在原 `count`、`max_model_len`、`tokens`（+可选 `token_strs`）之外新增：`default_max_tokens`、`reply_budget_tokens`、`requested_max_tokens`、`requested_max_tokens_fits`、`recommended_max_tokens`、`context_pool_tokens`、`extent_tokens`、`max_concurrent_streams_for_prompt`、`limits_exceeded`、`align_tokens`（2048）、`reserve_tokens`（50）。**超限时仍返回 HTTP 200**，由 `limits_exceeded=true` 提示客户端调整。
- `POST /v1/detokenize`：`{"tokens":[...]}` 或 `{"tokens":[[...]]}`（仅一个 prompt）；响应 `{"prompt": "..."}`；token id 越界或非整数 400。
- 错误体：`{"error":{"message":"...","type":"invalid_request_error"}}`（容量类错误 503）。

### 1.2 媒体与请求限制（全协议）

| 限制 | 值 | 实现/行为 |
|---|---|---|
| 请求体上限 | **33,554,432 B（32 MiB）** | `http_body.limit`；超限 400 `request body exceeds the 32 MiB limit`，连接关闭 |
| 图片像素上限 | **134,217,728**（2 × Pillow `MAX_IMAGE_PIXELS`） | `families/dsv41/picture.zig:150`、`pil.zig:13`；超限拒绝 |
| 图片输入 | 仅 `data:` URL 且 `;base64,`；支持 `image/jpeg`/`png`/`gif`/`webp`（Anthropic `media_type` 白名单） | 远程 `http(s)` URL 关闭；file id 不支持 |
| 视频输入 | 仅 `video_url` 的 `data:` base64；`TF_VIDEO_FPS` 默认 **2**，`TF_VIDEO_MAX_FRAMES` 默认 **32**（超长视频均匀抽帧），`TF_VIDEO_MAX_SIDE` 默认 **768** 像素 | `video.zig`；需容器内 `python3` + PyAV + Pillow；坏视频/无帧 400 |
| 音频 | **不支持**（`audio`/`input_audio`/Anthropic audio block） | 400 |
| 图片位置（Chat/Responses） | 仅 `user` 消息与 `tool_result`（chat `tool` 消息） | 图片在 system/assistant 中被拒；消息文本含图片占位符 token 被拒 |
| 多模态前提 | 引擎 `info.vision != null`；route-a 具备视觉（`/v1/models` 的 `input_modalities=["text","image","video"]`） | 无 vision 时 `/v1/models` 仅 `["text"]`，媒体输入 400 |
| 一次响应 choice 数 | `n` 仅 1 | 多 choice 不支持 |
| 单请求上下文 | `context_window`（route-a 1,048,576），`max_output_tokens` 默认 32,768 | 见 `/v1/capabilities.model` |
| 共享池 | `context_pool`（route-a 2,097,152，`TF_DS_WINDOW`） | `/v1/tokenize` 返回实时并发档位 |

> 所有“不支持”都是**显式 400**（不是静默忽略）；客户端应在发送前检查 `docs/api-reference.md` 与 `/v1/capabilities`，避免把不支持的字段当可用。

---

## 2. 五分钟 Quickstart

### 2.1 准备 key 与环境（不落盘、不打印）

所有 `/v1/*` 路由都需要 API key。服务器同时接受 `Authorization: Bearer <key>` 与 `x-api-key: <key>`（`auth.zig:165-185`）。route-a 复用原 tmpfs key：`/run/dsv41-flash/api-key`；启动脚本 `start.sh` 不生成/轮换 key，而是把 live key 同步到持久备份 `/root/route-a-1214/state/secrets/api-key`（目录 0700、文件 0600，`root:root`），live 缺失时从备份恢复（0600），两者皆无才失败退出。

```bash
# 在 rank0 上把 key 读进环境变量（不 echo、不写文件）
export TF_KEY="$(cat /run/dsv41-flash/api-key)"
export TF_BASE="http://127.0.0.1:8888"
```

先做能力发现（只读，无推理）：

```bash
curl -s -H "Authorization: Bearer $TF_KEY" "$TF_BASE/v1/models"
curl -s -H "Authorization: Bearer $TF_KEY" "$TF_BASE/v1/capabilities"
```

别把 `TF_KEY` 写进 shell 历史/脚本/示例；轮换与备份流程见 `README.md` 的“认证与 key 文件”与既有 1214 流程。

### 2.2 OpenAI Python SDK（`openai >= 1.x`）

```python
import os
from openai import OpenAI

client = OpenAI(
    base_url=os.environ.get("TF_BASE", "http://127.0.0.1:8888") + "/v1",
    api_key=os.environ["TF_KEY"],  # 只从环境变量读，不打印
)

resp = client.chat.completions.create(
    model="DeepSeek-V4.1-Flash-1214-Uncensored",
    messages=[{"role": "user", "content": "Reply with the single word OK."}],
    max_tokens=16,
)
print(resp.choices[0].message.content, resp.choices[0].finish_reason)
print(resp.usage.prompt_tokens, resp.usage.prompt_tokens_details.cached_tokens)
```

模型名说明：`model` 可以是 `served_name` 或 `/v1/models` 的任一 `id`（alias）；其他未知名称不报错，响应中的 `model` 回退为 `served_name`（`openai.replyModel`，`openai.zig:106-109`）。

### 2.3 OpenAI JS SDK（`openai` npm 包）

```js
import OpenAI from "openai";

const client = new OpenAI({
  baseURL: `${process.env.TF_BASE ?? "http://127.0.0.1:8888"}/v1`,
  apiKey: process.env.TF_KEY,
});

const resp = await client.chat.completions.create({
  model: "DeepSeek-V4.1-Flash-1214-Uncensored",
  messages: [{ role: "user", content: "Reply with OK." }],
  max_tokens: 16,
});
console.log(resp.choices[0].message.content, resp.choices[0].finish_reason);
```

### 2.4 Anthropic SDK 与 Claude Code（`/v1/messages`）

```python
import os
import anthropic

client = anthropic.Anthropic(
    base_url=os.environ.get("TF_BASE", "http://127.0.0.1:8888"),  # 注意：不含 /v1
    api_key=os.environ["TF_KEY"],
)

msg = client.messages.create(
    model="DeepSeek-V4.1-Flash-1214-Uncensored",
    max_tokens=4096,
    messages=[{"role": "user", "content": "Reply with the single word OK."}],
    # 不传 thinking -> 默认关闭（与 chat/responses 相反）
)
print(msg.stop_reason, msg.usage.input_tokens, msg.usage.output_tokens)
```

Claude Code（`claude` CLI）接入：

```bash
export ANTHROPIC_BASE_URL="http://127.0.0.1:8888"     # Claude Code 会拼 /v1/messages
export ANTHROPIC_AUTH_TOKEN="$TF_KEY"                 # 或 ANTHROPIC_API_KEY（x-api-key）
export ANTHROPIC_MODEL="DeepSeek-V4.1-Flash-1214-Uncensored"
claude
```

- `ANTHROPIC_AUTH_TOKEN` 以 `Authorization: Bearer` 发送，`ANTHROPIC_API_KEY` 以 `x-api-key` 发送；两者服务器都接受（`auth.zig:165-185`）。
- Claude Code 会发送 `tools`（client-defined custom functions）与 `tool_choice`；服务器仅接受 `type:"custom"` 工具（见 1.1）；若客户端发送服务端内置工具类型会被 400 拒绝。
- 省略 `thinking` 时 `/v1/messages` 默认关闭思考（`anthropic_translate.zig:273-286`：`{"type":"disabled"}` + `reasoning_effort: "none"`，此时 `output_config.effort` 也会被覆盖为 `none`）；需要思考请显式传 `thinking: {"type":"enabled","budget_tokens":N}` 且 `N < max_tokens`，并可用 `output_config: {"effort": 33}` 指定整数 effort。详见 `docs/thinking-control.md`。

Responses 的 `previous_response_id`（内存 store 链）：

```python
r1 = client.responses.create(
    model="DeepSeek-V4.1-Flash-1214-Uncensored",
    input="Remember the number 17.",
)
r2 = client.responses.create(
    model="DeepSeek-V4.1-Flash-1214-Uncensored",
    previous_response_id=r1.id,
    input="What number did I ask you to remember?",
)
# r1 在 store 中保留 1024 条/256MiB；重启、DELETE 或淘汰后 previous_response_id 会 400
```

### 2.5 curl（Windows Git Bash 必须用 `--data-binary @file`）

Windows Git Bash 下把中文/长 JSON 直接内联到命令行可能按 GBK 编码发送导致 400（手册 §6.4 已记录）。把请求体写为 UTF-8 JSON 文件（不含 key），再用 `--data-binary @file` 发送：

```bash
# 1) 写请求体文件（UTF-8，不含 key）
cat > /tmp/chat.json <<'JSON'
{"model":"DeepSeek-V4.1-Flash-1214-Uncensored",
 "messages":[{"role":"user","content":"Reply with OK."}],
 "max_tokens":16}
JSON

# 2) Chat
curl -s -H "Authorization: Bearer $TF_KEY" -H "Content-Type: application/json" \
  --data-binary @/tmp/chat.json "$TF_BASE/v1/chat/completions"

# 3) Responses
cat > /tmp/resp.json <<'JSON'
{"model":"DeepSeek-V4.1-Flash-1214-Uncensored","input":"Reply with OK.","max_output_tokens":16}
JSON
curl -s -H "Authorization: Bearer $TF_KEY" -H "Content-Type: application/json" \
  --data-binary @/tmp/resp.json "$TF_BASE/v1/responses"

# 4) Anthropic Messages（省略 thinking 默认关闭）
cat > /tmp/msg.json <<'JSON'
{"model":"DeepSeek-V4.1-Flash-1214-Uncensored","max_tokens":64,
 "messages":[{"role":"user","content":"Reply with OK."}]}
JSON
curl -s -H "x-api-key: $TF_KEY" -H "Content-Type: application/json" \
  --data-binary @/tmp/msg.json "$TF_BASE/v1/messages"

# 5) Tokenize 预算预检（只计数，不推理）
cat > /tmp/tok.json <<'JSON'
{"messages":[{"role":"user","content":"Reply with OK."}],"max_tokens":1024}
JSON
curl -s -H "Authorization: Bearer $TF_KEY" -H "Content-Type: application/json" \
  --data-binary @/tmp/tok.json "$TF_BASE/v1/tokenize"
```

流式请求同理：在 JSON 中加 `"stream": true`，或 Header 设 `Accept: text/event-stream`（服务器以请求体的 `stream` 字段决定，`anthropic`/`responses` 同）。

---

## 3. 流式与响应字段

### 3.1 SSE 基础

- 所有流式响应返回 `200` + `Content-Type: text/event-stream`、`Cache-Control: no-cache`、`Connection: close`（`sse.zig:6-12`）；流结束后服务器关闭连接。
- **心跳**：流静默超过 `sse_keepalive_s`（服务端配置默认 **15 秒**，`server.zig:37`）时发送保活：
  - Chat/Completions：SSE 注释行 `: keepalive\n\n`（客户端应忽略注释）。
  - Responses：SSE 注释行 `: keepalive\n\n`。
  - Anthropic：`event: ping\ndata: {"type":"ping"}\n\n`。
- 客户端断开后服务器在下一个生成轮次检测取消并停止生成（`stream_live.zig`）；被取消的请求不会保留半写入的 store entry。
- 上下文超限（`context_length_exceeded`）在流式路径有两种行为：preflight 阶段可拒绝时，chat 无工具时先发 role chunk，再在流内发 `data: {"error": ...}` + `[DONE]`；其他拒绝在流开始前以 400 JSON 返回（`openai.zig:343-352, 448-490`）。

### 3.2 OpenAI Chat / Completions 流

Chat 流（`openai.zig:255-277, 443-522`）：

1. 若无工具，首个 chunk 为 role delta：`{"delta":{"role":"assistant"},"finish_reason":null}`。
2. 文本增量：`{"delta":{"content":"..."}}`；思考增量：`{"delta":{"reasoning_content":"..."}}`；工具调用增量：`{"delta":{"tool_calls":[{"index":0,"id":"call_...","type":"function","function":{"name":"...","arguments":"..."}}]}}`（`tool_calls` 可能分片出现；`parallel_tool_calls:false` 时只发一个调用）。
3. 结束 chunk：`delta` 为空对象（或 `{"content":""}`），带 `finish_reason`（`stop` / `length` / `tool_calls`），并附加 `exact_mode`、可选 `stop_sequence`、`tensorfold`、`speculative` 与默认 `usage`。
4. 若请求 `stream_options: {"include_usage": true}`：结束 chunk **不带** `usage`，随后额外发送一个 chunk：`{"id":..., "object":"chat.completion.chunk", "choices":[], "usage":{...}}`（`openai.zig:512-520`）。
5. 最后一行 `data: [DONE]`。

Completions 流：每个 chunk 的 `choices[0]` 为 `{"text":"...","finish_reason":null,"logprobs":null}`；结束 chunk 同上（含 `finish_reason` 与 extras）。

`usage`（Chat/Completions，`openai.zig:283-296`）：

```json
{
  "prompt_tokens": 12,
  "completion_tokens": 5,
  "total_tokens": 17,
  "prompt_tokens_details": {"cached_tokens": 0},
  "completion_tokens_details": {"reasoning_tokens": 0}
}
```

`tensorfold` extras（非 OpenAI 标准扩展，`chat.zig:570-606`、`openai.zig:299-304`）：

- 顶层 `exact_mode: "exact"`（固定标签）、可选 `stop_sequence`（命中的 stop 字符串）、`tensorfold` 对象、`speculative` 对象。
- `tensorfold` 含：`enable_thinking`、`reasoning_effort`（关闭时为 `"none"`）、`engine`、`tokens_per_second`、`seconds`、`prepare_seconds`、`prefill_seconds`、`prefill_widths`、`prefill_raised`、`time_to_first_token`、`sampling`（`"exact"`/`"greedy"`）、`drafts`、`token_sha`、`min_rows`、可选 `loop`（`{"period":N}`）、可选 `token_ids`（仅 `return_token_ids: true` 时）。
- `speculative` 含：`rounds`、`drafted`、`accepted`、`acceptance_rate`、`tokens_per_round`、可选 `proposer`。

非流式 Chat 响应 `message` 含 `role:"assistant"`、`content`（有工具调用时为 `null`）、可选 `reasoning_content`、可选 `tool_calls`；`finish_reason` 与 `tensorfold`/`exact_mode`/`speculative` 在顶层。

### 3.3 OpenAI Responses 流

`stream: true` 时按顺序发送 typed SSE events（每个事件同时带 `event: <type>` 与 `data: {"type":..., "sequence_number": n, ...}`，`responses.zig:260-268`）：

- `response.created`、`response.in_progress`（含初始 `response` 对象）。
- `response.output_item.added`（`output_index`、`item`）与 `response.content_part.added`（message/reasoning）。
- `response.reasoning_text.delta` / `response.output_text.delta`（`item_id`、`output_index`、`content_index`、`delta`；文本事件额外带 `logprobs: []`）。
- `response.function_call_arguments.delta` / `.done`。
- `response.output_text.done` / `response.reasoning_text.done`、`response.content_part.done`、`response.output_item.done`。
- 终态：`response.completed`（`status:"completed"`）、`response.incomplete`（`status:"incomplete"`、`incomplete_details: {"reason":"max_output_tokens"}`）、或 `response.failed`（`error: {"code":"invalid_prompt"|"server_error","message":...}`）。
- 每个终态事件都携带完整 `response` 对象（含 `output` items、`usage`、可选 `tensorfold`）。

非流式响应：`object:"response"`、`status`、`output`（`reasoning` item 的 `content[].type="reasoning_text"`、`message` item 的 `output_text`、`function_call` item 的 `call_id`/`name`/`arguments`）、`usage`：

```json
{
  "input_tokens": 12,
  "input_tokens_details": {"cached_tokens": 0},
  "output_tokens": 8,
  "output_tokens_details": {"reasoning_tokens": 3},
  "total_tokens": 20
}
```

`previous_response_id` 的 `input` 只追加新 items；历史消息由 store 中父链恢复（`responses.zig:112-138`）。`store: false` 的响应不会入链，但可在响应体里直接拿到本轮 `output` 交给下一轮 `input`。

### 3.4 Anthropic Messages 流（typed events）

`stream: true` 时事件顺序（`anthropic.zig:190-293`）：

1. `message_start`：`{"type":"message_start","message":{id,type:"message",role:"assistant",model,content:[],stop_reason:null,stop_sequence:null,usage:{...零值...}}}`。
2. 按内容块依次：
   - `content_block_start`（`index`、`content_block`：`{"type":"thinking","thinking":""}` / `{"type":"text","text":""}` / `{"type":"tool_use","id":...,"name":...,"input":{}}`）。
   - `content_block_delta`，delta 类型：`thinking_delta`（`{"thinking":"..."}`）、`text_delta`（`{"text":"..."}`）、`signature_delta`（本地 reasoning 无签名，固定 `{"signature":""}`）、`input_json_delta`（`{"partial_json":"..."}`）。
   - `content_block_stop`。
3. `message_delta`：`{"delta":{"stop_reason":"end_turn|max_tokens|tool_use|stop_sequence","stop_sequence":...},"usage":{...真实 usage...}}`。
4. `message_stop`。
5. 保活为 `event: ping`；生成失败时为 `event: error`（Anthropic 错误对象）。

非流式响应 `content` 块：`thinking`（`{"type":"thinking","thinking":"...","signature":""}`）、`text`、`tool_use`（`id`/`name`/`input` 对象）；`stop_reason` 映射规则：`tool_calls`→`tool_use`、`length`→`max_tokens`、其余→`end_turn`，命中 `stop_sequences`→`stop_sequence`。

Anthropic `usage`（`anthropic.zig:394-412`）：

```json
{
  "input_tokens": 12,
  "output_tokens": 8,
  "cache_creation_input_tokens": 0,
  "cache_read_input_tokens": 0,
  "output_tokens_details": {"thinking_tokens": 3}
}
```

说明：`input_tokens = prompt_tokens - cached_tokens`；`cache_creation_input_tokens` 恒为 0（本服务无 cache 写入计费）；`cache_read_input_tokens = prompt_tokens_details.cached_tokens`；`output_tokens_details.thinking_tokens` 对应 `completion_tokens_details.reasoning_tokens`（仅当该字段存在时出现）。

### 3.5 `finish=length` 与预算提示

- Chat/Completions：`finish_reason: "length"`；Anthropic：`stop_reason: "max_tokens"`；Responses：`status: "incomplete"` + `incomplete_details.reason: "max_output_tokens"`。
- 若在思考模式下因 `max_tokens` 截断且正文为空（文本都在 `reasoning_content`），服务端会记录一条 warning（`chat.zig:614-615`）：
  `warning: a reply reached max_tokens while still thinking, so its content is empty and its text is all in reasoning_content; raise max_tokens, or send chat_template_kwargs {"enable_thinking": false} (server: --no-thinking)`
  客户端应提高 `max_tokens`、设置 `thinking_budget`，或（交互式不推荐直接全关）调整 effort。
- 推荐交互式预算：`max_tokens: 4096` + `thinking_budget: 1024`（Anthropic：`thinking: {"type":"enabled","budget_tokens":1024}` + `max_tokens: 4096`），详见 `docs/thinking-control.md`。
- 任何 `finish_reason=length` 都表示输出预算不足，**不是**错误；客户端可按需续写（新请求携带已有对话）。

---

## 4. 思考控制（摘要，完整说明见 `docs/thinking-control.md`）

| 协议 | 字段 | 省略时默认 | 整数 effort | 预算字段 |
|---|---|---|---|---|
| Chat | 顶层 `reasoning_effort`、`thinking_budget`、`chat_template_kwargs` | 服务端 `--thinking --reasoning-effort max`（route-a 默认开启） | 1–100（JSON int 或整值数字串，原样透传不取整） | `thinking_budget`（非负整数；0/省略/`null` = 服务端默认；负数或超 i64 范围 400） |
| Responses | `reasoning.effort`、顶层 `thinking_budget` | 同 Chat（默认开启，effort=max） | 1–100 | 顶层 `thinking_budget`（同上，负数/超范围 400） |
| Anthropic Messages | `output_config.effort`、`thinking:{type, budget_tokens}` | **关闭**（`thinking.type=disabled`、`reasoning_effort=none`） | 1–100（经 `output_config.effort`） | `thinking.budget_tokens`（必须为正且 `< max_tokens`） |

名称 → 模板数值（`families/dsv41/text.zig:13-20`、`/v1/capabilities.reasoning.efforts`）：`minimal=25`、`low=50`、`medium=62`、`high=75`、`xhigh=88`、`max=100`；`none` 关闭思考。越界（0、101）、小数或 `"33.5"` 均 400（`reasoning_effort must be an integer from 1 to 100, or one of none, minimal, low, medium, high, xhigh or max`）。

`thinking_budget` 仅在聊天模板含 `</think>` 时生效（`/v1/capabilities.reasoning.thinking_budget_supported` 为运行时应答）；服务端默认由 `--thinking-budget` 设置（`config.sh` 默认 0=不设上限），`--loop-guard` 在思考块未关闭时打断短周期循环。设置 `thinking_budget` 会禁用引擎的 draft 共享路径，高并发下可能影响吞吐（Value Plan `cap-thinking-control` 风险项）。

---

## 5. Tokenize 与预算预检（摘要）

发送前调用 `POST /v1/tokenize` 可拿到完整预算预检字段；`POST /v1/messages/count_tokens` 只返回
`input_tokens`、`reply_budget_tokens`、`max_concurrent_streams_for_prompt` 三个字段（不含
`requested_*`/`extent_tokens`/`limits_exceeded`，不新增响应字段）：

- `count`（tokenize）/ `input_tokens`（count_tokens）：与 chat 同一模板、同一 `tools`/思考设置下的渲染 token 数。**必须传与正式请求相同的 `tools`、`reasoning_effort`/`chat_template_kwargs`/`thinking`，否则计数会偏小**。
- `reply_budget_tokens = max(0, align2048(context_window) - count - 50)`（两个端点都有）。
- `recommended_max_tokens = min(default_max_tokens, reply_budget_tokens)`（仅 `/v1/tokenize`）。
- `extent_tokens = align2048(count + recommended_max_tokens + 50)`（仅 `/v1/tokenize`）。
- `max_concurrent_streams_for_prompt = min(parallel, floor(context_pool / extent_tokens))`（`context_pool` 未知时为 `null`；两个端点都有）。
- `requested_max_tokens_fits`、`limits_exceeded`（仅 `/v1/tokenize`；超限仍 200，客户端据此调整）。
- **多模态占位**：`/v1/tokenize` 的 `messages` 分支与 `/v1/messages/count_tokens` 会像 chat 一样执行 `normalizeImages` 并展开图片/视频占位 token（`prompt.spans`），因此含图/视频请求的 `count`/`input_tokens` 与预算字段与 chat 实际 `prompt_len` 同源；text-only 部署仍对图片/视频请求返回 400。`messages` 的 `max_tokens` 仍必须为非负整数（整数字符串容忍），`0`/缺省用默认值。
- **窗口末端准入（build-34）**：Chat/Responses 回复空间 = `max(0, floor(window/2048)×2048 − prompt − 50)`（`admission.chatRoom`，`window < 2048` 保留 `window − prompt` 兼容规则）；`room < 1` 或显式 `max_tokens`/`max_output_tokens` 超过 room → **400 `context_length_exceeded`**；省略 `max_tokens` → 钳到 room（HTTP 200）；引擎 `PromptTooLong` 也映射为 400 `context_length_exceeded`（不再返回 500）。

route-a 参考矩阵（`context_window=1,048,576`、`pool=2,097,152`、`parallel=16`、默认 `max_tokens=32,768`）见 `docs/api-reference.md` 与 `README.md`；`TF_DS_WINDOW` 是部署期运行时值，**以 `/v1/tokenize` 返回为准**。1M prompt 使用默认 32,768 时仅 1 路并发，改用 `recommended_max_tokens=1,535` 可容纳 2 路；1M 冷 prefill 约 643 s，缓存命中重发约 2.21 s（BENCH-COMPARE-20261224 §3.2）。

---

## 6. 认证与 key 文件

### 6.1 请求头

- `Authorization: Bearer <key>`：大小写不敏感 `Bearer`，值两侧空白裁剪后必须匹配 key（`auth.zig:173-176`）。
- `x-api-key: <key>`：直接匹配（`auth.zig:178`）。
- 同一请求两者都带时任一匹配即可；`OPTIONS` 不鉴权（CORS preflight）。

### 6.2 鉴权范围（`auth.zig:227-236`）

- 需 key：所有 `/v1/*`（含 `/v1/models`、`/v1/capabilities`、`/v1/messages`、`/v1/responses`、`/v1/tokenize`、`/v1/detokenize`、`/v1/completions`、`/v1/chat/completions`、`/v1/decisions`、`/v1/metrics`）；以及无 `/v1` 前缀的 `/metrics`、`/dashboard`、`/stats`、`/tokenize`、`/detokenize`、`/models`、`/messages`、`/messages/count_tokens`、`/chat/completions`、`/completions`、`/decisions`、`/responses`、`/responses/*` 和以 `/chat/completions`、`/completions`、`/decisions`、`/models` 结尾的路径。
- 不需 key：`/health` 与 `/`（只返回状态，启用 key 时只返回 `{"status":"ok"|"draining"}`）。
- `--metrics-open` 时 `/metrics` 与 `/v1/metrics` 不需要 key。
- 401 响应体因协议不同（`server.zig:321-333`）：
  - `/v1/messages`、`/messages`、`/v1/messages/count_tokens`、`/messages/count_tokens`：`{"type":"error","error":{"type":"authentication_error","message":"A valid API key is required"}}`
  - 其他路径：`{"error":{"message":"A valid API key is required","type":"invalid_request_error","param":null,"code":"invalid_api_key"}}`
  - 均带 `WWW-Authenticate: Bearer`、`Connection: close`，并立即关闭连接。

### 6.3 Key 来源与 `label: key` 多行文件

服务端 key 来源（`auth.zig`、`cli.zig`）：

- `--api-key <key>`（可重复，label 为 `cli-1`、`cli-2`…）；
- 环境变量 `TENSORFOLD_API_KEY`（逗号分隔多 key，label 为 `env-1`…）；
- `--api-key-file <path>`（推荐；route-a 用 `/run/dsv41-flash/api-key` 或持久备份 `/root/route-a-1214/state/secrets/api-key`）。

key 文件格式与校验（`auth.zig:75-134`）：

```text
# 以 # 开头的行与空行忽略；每行一个 key，或 "label: key"
ops: <key-1>
ci: <key-2>
<key-3>            # 无冒号 -> 自动 label file-3
```

- **label 规则**：1–64 个 ASCII 字母/数字/点/下划线/连字符（`[A-Za-z0-9._-]`）；冒号前 label 两侧空白裁剪；非法 label 整个文件拒载（`API key labels need 1-64 letters, digits, dots, underscores or hyphens`）。
- key 本身：非空、UTF-8、不得含空白或控制字符（`API keys must be nonempty text without whitespace`）。
- 文件安全要求：必须是普通文件（非 symlink，`NOFOLLOW`），权限不得对 group/other 可读（**0600**，否则拒载：`API key file must be a regular file unreadable by other users; use chmod 600`）；≤ 1 MiB；至少 1 个 key；行尾 `\r\n`/`\n` 均可。
- **热重载**：`SIGHUP` 立即重读；平时最多每秒检查一次 `stat`（dev/ino/mtime/size/mode），变化即原子替换。重读失败会 fail-closed：旧 key 立即失效，已认证路径全部关闭并记录 `API key file reload refused; authenticated routes remain closed`，直到文件恢复合法。
- **轮换**：route-a 不生成/轮换 key，只读复用 `/run/dsv41-flash/api-key`（启动时同步/恢复 `state/secrets/api-key` 备份）；轮换流程见 `README.md` 的“认证与 key 文件”及既有 1214 运维流程（不在此重复）。任何脚本/文档都不打印 key、不把 key 写入日志或 manifest。

---

## 7. 错误契约

| 状态 | 场景 | 响应结构 |
|---:|---|---|
| 400 | 参数/字段不支持、解析失败、reasoning_effort 越界、max_tokens 非法 | Chat/Completions：普通请求拒绝仅 `{"error":{"message":...,"type":"invalid_request_error"}}`（无 `param`/`code`；`.other`/`.server` 仅 `{"error":{"message":...}}`；上下文超限才追加 `param`/`code`）；Responses：translate 阶段拒绝为 `{"error":{"message":...,"type":"invalid_request_error","param":null,"code":null}}`，chat-plan 阶段拒绝（如 `reasoning.effort`、`thinking_budget`）经 OpenAI errorBody 透传，仅 `message`+`type`（无 `param`/`code`）；Anthropic：`{"type":"error","error":{"type":"invalid_request_error","message":...}}`；tokenize/detokenize：`{"error":{"message":...,"type":"invalid_request_error"}}`。`max_tokens` 边界：Chat/Completions/Responses 的 `-5`/`-5.0`/`"-5"` 兼容钳为 1（200），`0`/缺省用 `default_max_tokens`，非整数 400；Anthropic `max_tokens` 必须为 JSON 正整数（`"16"`/`0`/负数/`1.5` 400 `max_tokens must be a positive integer`）；超 i64 的正整数在 Chat/Responses 按超限报 400 `context_length_exceeded` |
| 400 | 上下文超限（Chat/Completions/Responses/Anthropic） | Chat/Completions：`error.code="context_length_exceeded"`、`param` 为 `messages` 或 `prompt`，消息包含可用预算提示；`room = max(0, floor(window/2048)×2048 − prompt − 50)`，`room < 1` 或显式 `max_tokens` 超 room → 400；省略 `max_tokens` 被钳到 room（200）；Responses 流式 `response.failed.error.code=context_length_exceeded`；Anthropic 非流式 400 `invalid_request_error`（message 含 `maximum context length`） |
| 400 | Responses `previous_response_id` 不存在/已删/被淘汰 | `{"error":{"message":"previous response ... is not stored here (store: false, deleted, or evicted): send the conversation's items instead","type":"invalid_request_error","param":null,"code":null}}` |
| 404 | 未知路径 / `GET`/`DELETE /v1/responses/{id}` 未命中 | 未知路径：`{"error":{"message":"unknown path ..."}}`；Responses：`{"error":{"message":"no stored response has id ...","type":"invalid_request_error","param":"response_id","code":null}}` |
| 401 | 缺 key/错 key | 见 6.2，带 `WWW-Authenticate: Bearer` |
| 404 | `/dashboard`、`/stats` 未启用 `--dashboard` | 走未知路径 404 |
| 500 | 生成失败 / 内部错误 | Chat：`{"error":{"message":"the reply failed"}}` 或具体 message；Anthropic：`{"type":"error","error":{"type":"api_error","message":...}}`；流式内为 `error` 事件 |
| 503 | 排空中（draining）的新推理 POST | `{"error":{"message":"the server is draining for maintenance and is not accepting new inference requests; retry after the Retry-After seconds","type":"server_error","param":null,"code":"draining"}}` + `Retry-After: 5`；仅影响 `inference=true` 路由（chat/completions/responses/messages），`/v1/tokenize`、`/v1/messages/count_tokens`、`/metrics`、`/health` 仍可用 |
| 503 | 引擎忙（`error.Busy`） | Chat/Completions 非流式 503 `{"error":{"message":"the engine is busy; retry shortly","type":"invalid_request_error"}}`；Chat/Completions 流式发 `{"message":...,"type":"server_error","code":"overloaded"}` 错误事件后 `[DONE]`；Anthropic 非流式与流式均 503 `overloaded_error`（`type=server_error` 的 Anthropic SSE 事件也映射为 503 `overloaded_error`）；Responses 流式失败事件 code：`context_length_exceeded`（超限）/`invalid_prompt`（请求类）/`server_error`（服务类）；tokenize/count_tokens 容量类 503 |
| 501 | 不支持的 HTTP 方法 | **HTML 错误页**（`Content-Type: text/html;charset=utf-8`、`Connection: close`），页面含 `Error code: 501` 与 `Message: Unsupported method (...)`；不是 JSON（`routes.zig:110-113` 调用 `http_conn.sendError`，模板见 `http_conn.zig:372-410`） |

重试建议：503 + `Retry-After: 5`（draining）和 503 busy 可退避重试；400/401/404 不重试；流中断开时不要自动重放到非幂等端点，应携带已有对话重新发起。

---

## 8. 客户端兼容冒烟（`tools/client-compat-smoke.py`）

- 位置：`/root/route-a-1214/tools/client-compat-smoke.py`（staging：`.probe/route-a/deploy/tools/client-compat-smoke.py`）。
- **包含推理 POST，只能由维护窗口显式执行**；**不接入** `scripts/verify-route-a.sh` 只读巡检，也不进自动 CI 对生产运行。
- key 仅从环境变量（`ROUTE_A_API_KEY`/`TF_API_KEY`/`TENSORFOLD_API_KEY`，可用 `--key-env` 指定）或 `--key-file` 读入，**不打印、不落盘**。
- `--dry-run` 只构造请求并打印计划（不读 key、不联网），适合只读预检：
  ```bash
  python tools/client-compat-smoke.py --dry-run
  ```
- 维护窗口执行（示例）：
  ```bash
  python tools/client-compat-smoke.py --base-url http://127.0.0.1:8888 \
    --key-file /run/dsv41-flash/api-key
  ```
- 覆盖 16 个用例：Chat（非流式、流式、流式+`include_usage`、`tool_calls`、`thinking_budget`）、Responses（非流式、流式、`previous_response_id` 链、`function_call`、`reasoning.effort=33`+`thinking_budget`）、Anthropic（非流式 thinking、typed SSE 流、`tool_use`、`count_tokens`）、vLLM（`tokenize` 预算字段、`detokenize` 往返）。输出每个用例 `PASS`/`WARN`/`FAIL` 与最终汇总，退出码 `0=PASS`、`1=WARN`、`2=FAIL`。
- 结果留档：建议把 stdout 保存到 `/root/route-a-1214/logs/client-compat-smoke-<UTC>.log`（不包含 key）。

### 8.1 2026-12-25 线上验收记录

- **初验问题（已修复）**：首次执行 `python3 /root/route-a-1214/tools/client-compat-smoke.py --base-url http://127.0.0.1:8888 --key-file /run/dsv41-flash/api-key` 退出码 2，**12/16 PASS、2 WARN、2 FAIL**；FAIL/WARN 均为脚本自身校验逻辑 bug，不是服务问题：
  - `chat_stream` / `chat_stream_usage` 的 FAIL `'finish_reason=None != stop'`：脚本 `get_path` 仅遍历 dict、不支持列表下标，读取 `choices[0].finish_reason` 失败返回 `None`；手工 POST 流式响应本身 HTTP 200 `text/event-stream`，流中包含正确 `finish_reason=stop`，`stream_options.include_usage` 的 `usage` 正常返回。
  - `chat_thinking_budget` / `responses_thinking_effort` 的 WARN `'reasoning_tokens=14 exceeded thinking_budget=1024/512 + 128 tolerance'`：`Asserter.warn(condition, msg)` 在条件为假时才记录 warning，调用处把“未超预算”写成条件而把“超预算”写成消息，谓词写反导致假 WARN（实际 `reasoning_tokens=14` ≤ 1024/512）。
- **修复**：`tools/client-compat-smoke.py` 的 `get_path` 支持 list 的 int 下标；超预算警告谓词改为 `reasoning_tokens <= budget + tolerance`（`Asserter.warn` 在条件为假时告警，即真正超预算才 WARN）。修复后本地 `--self-test` PASS。
- **修复后复验（2026-12-25，rank0 对当前线上服务单发小请求）**：`LIVE client-compat-smoke: target=http://127.0.0.1:8888 ... cases=16` → **16/16 PASS、0 warn、0 fail，退出码 0**；覆盖 Chat（非流式/流式/流式+usage/tool_calls/thinking_budget）、Responses（非流式/流式/previous_response_id/function_call/thinking_effort）、Anthropic（非流式/流式/tool_use/count_tokens）与 vLLM tokenize/detokenize。证据：`.probe/route-a/.gate-logs/client-compat-smoke-fixed.log`。服务协议面与独立单发请求一致；所有请求为小规模单发，key 仅从 `/run/dsv41-flash/api-key` 读入且未打印。
- **build-34 发布后复验（2026-12-25 20:41）**：client-compat-smoke **16/16 PASS**；API 边界冒烟 **9/9 PASS**（`chat max_tokens=-5` → 200 且 completion_tokens=1；`max_tokens=2000000` → 400 `context_length_exceeded`；`max_tokens=1.5` → 400；`messages/count_tokens` 顶层恰 3 字段；`tokenize` 顶层 14 字段且 `requested_max_tokens=128`；Anthropic `max_tokens=-5`/`"16"` → 400 `invalid_request_error`；`/health` 200、`/v1/models` 200）。证据：`.gate-logs/client-compat-smoke-after-34.log`、`.gate-logs/api-smoke-34.log`。
- 发布后以安装副本 `/root/route-a-1214/tools/client-compat-smoke.py` 复跑应保持 16/16 PASS（发布记录见 `docs/recovery.md`/`README.md`）。

## 9. 参考

- `docs/api-reference.md`：由 `tools/gen-api-docs.js` 从 `routes.zig`/`cli.zig` 等源生成的端点、限额、serve flags 与预算矩阵。
- `docs/openapi.json`：OpenAPI 3.1 文档（同源生成）。
- `docs/thinking-control.md`：三协议思考控制与预算完整语义。
- `README.md`：部署、能力发现、思考控制、预算预检、缓存/成本、恢复排空、SLI、发布、存储、成本基线。
- `1214-nvfp4-work/1214-NVFP4-4xSpark-从转换到上线-新手手册.md` §6.5–§6.7。
- 文档门禁：`bash tools/docs-check.sh`（只读；漂移非零退出）。
