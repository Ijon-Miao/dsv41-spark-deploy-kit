# 思考控制与推理预算（thinking control）

本文档逐条对应 `cap-thinking-control` 实现：三协议接受**整数 `reasoning_effort`（1–100）**、暴露并文档化 `thinking_budget` 与协议默认差异。所有行为以本地源码副本 `.probe/route-a/patched/zig/src/server/`（`fields.zig`、`chat.zig`、`prompt.zig`、`tokens.zig`、`openai.zig`、`responses_translate.zig`、`anthropic_translate.zig`、`server.zig`、`cli.zig`）与 `families/dsv41/text.zig` 为准；运行时应答真源为 `GET /v1/models` 与 `GET /v1/capabilities` 的 `reasoning` 段。

> 本项只补“中间档位 / 预算 / 文档 / 测试”；关闭 thinking 的说明与 `finish=length` warning 的请求 ID 仍由既有 `api-semantics-2` 负责，本文不重复修改其契约。

---

## 1. 三协议字段对照

| 协议 | 请求字段 | 省略时默认 | 名称/整数 | 预算字段 | 备注 |
|---|---|---|---|---|---|
| OpenAI Chat `/v1/chat/completions` | 顶层 `reasoning_effort`、`thinking_budget`；或 `chat_template_kwargs.reasoning_effort` / `.enable_thinking` / `.thinking` | 服务端默认：`--thinking` 开 + `--reasoning-effort`（route-a = `max`） | 名称或整数 1–100（JSON int 或整值数字串） | 顶层 `thinking_budget`（非负整数；0/省略/`null` = 服务端 `--thinking-budget`，默认 0=不设上限；负数或超 i64 范围 400） | `chat_template_kwargs` 的 `enable_thinking` 优先级高于顶层 `reasoning_effort` 的隐含开关（见 `fields.thinkingFields`） |
| OpenAI Responses `/v1/responses` | `reasoning.effort`；顶层 `thinking_budget`（经 `passed` 透传）；`chat_template_kwargs` | 同 Chat：默认开启，effort 走服务端默认（route-a=max） | 名称或整数 1–100 | 顶层 `thinking_budget`（非负；负数/超范围 400） | `reasoning.summary` 仅回显，不参与推理 |
| Anthropic Messages `/v1/messages` | `thinking: {"type": "disabled"|"enabled"|"adaptive", "budget_tokens": N}`；`output_config.effort`（名称或整数 1–100） | **思考关闭**：`thinking.type=disabled` + `reasoning_effort=none`（`anthropic_translate.zig:273-286`） | 名称或整数 1–100（仅 `output_config.effort`） | `thinking.budget_tokens`：`type=enabled` 时必填正整数且 **< max_tokens** | `type=adaptive` 等同开启但无 level 参数（模板按默认）；`count_tokens` 不强校验 `budget_tokens < max_tokens` |
| vLLM `/v1/tokenize` | `messages` 分支接受 `reasoning_effort`、`chat_template_kwargs`；`prompt` 分支不渲染模板 | 与 Chat 默认一致（`enable_thinking` 省略 → 服务端 `enable_thinking`） | 名称或整数 1–100 | `thinking_budget` 不参与 token 计数（仅渲染 prompt 前缀） | 用于得到与正式 chat 请求一致的 token 数 |
| Anthropic `/v1/messages/count_tokens` | `thinking`、`output_config.effort` | 同 Messages：省略 `thinking` 为关闭 | 名称或整数 1–100 | `budget_tokens` 接受但 `count_tokens` 不校验上限 | 返回 `input_tokens` + 预算预检字段 |

### 1.1 整数 `reasoning_effort`（1–100）

- 输入形式：JSON 整数（如 `33`）或整值数字串（如 `"33"`，容忍前后空白与 `+`/`-`；`pyIntText` 语义）。
- 1–100 内的整数**原样透传、不就近取整**：`33` 渲染为模板的 `Reasoning Effort: 33`（`fields.zig:210-251`、`prompt.zig:89-90`、`hf_text.zig:263-265`）。
- 整数会隐含 `enable_thinking = true`（`out.enable = true`，`fields.zig:249`）；除非请求同时通过 `chat_template_kwargs.enable_thinking=false` 覆盖（`fields.zig:252-255`）。
- 明确 400 的非法值：
  - 整数越界：`0`、`101`、`-1`；
  - 小数/浮点：`50.5`、`"33.5"`、`33.0`（JSON float 非整值；JSON `33.0` 解析为 float 时 `effortNumber` 走 `.int`/`.string` 分支，不会当整数接受）；
  - 其他字符串：`"ultra"`、`"high5"`；
  - 错误消息固定：`reasoning_effort must be an integer from 1 to 100, or one of none, minimal, low, medium, high, xhigh or max`（`fields.effort_range_message`）。
- Anthropic `output_config.effort` 使用同一校验，但错误消息为：`output_config.effort must be an integer from 1 to 100, or one of none, minimal, low, medium, high, xhigh or max`（`anthropic_translate.zig:253-259`）。
- 内部字段 `reasoning_effort_value` 是服务端在 `openai.plan` 中写入采样选项的**内部 allowlist 字段**，客户端顶层同名输入会被忽略、不能伪造（`openai.zig:156-158`；`thinking_control_test.zig:409`）。

### 1.2 名称 → 模板数值（引擎 `Info.efforts`）

| 名称 | 数值 | 说明 |
|---|---:|---|
| `none` | — | 关闭思考（不渲染 effort；`-` 表示无） |
| `minimal` | 25 | 引擎 family 给出的对应值 |
| `low` | 50 | 与模型卡 `low` 一致 |
| `medium` | 62 | |
| `high` | 75 | 与模型卡 `high` 一致 |
| `xhigh` | 88 | |
| `max` | 100 | 与模型卡 `max` 一致；route-a 默认 |

- 运行时表：`GET /v1/capabilities` 与 `GET /v1/models[].reasoning` 均暴露 `efforts: [{name, value}, ...]`、`accepts_integer_effort`、`thinking_budget_supported`、`loop_guard`、`messages_default_thinking` 及 `default_enable_thinking`/`default_thinking`（`status_routes.zig`）。
- 名称解析：`server.effortFor` 先取请求名称（或服务端 `--reasoning-effort`），再用 `fields.coerceEffort` 映射到模板支持级别；`families/dsv41/text.zig:13-20` 的六个名称全部由引擎直接给出数值。整数不走 `coerceEffort`，而是以 `effort_value` 原样交给模板。
- 等价性：名称 `low` 与整数 `50` 渲染的模板 effort 数字相同（均 `50`）；整数 `33` 与任何名称不等价，不会向上/向下取整（`thinking_control_test.zig:230`）。

### 1.3 `thinking_budget` 与 `</think>`

- Chat / Responses：顶层 `thinking_budget` 为非负整数（token 预算）；0、缺省或 `null` 回退到服务端 `--thinking-budget`（`config.sh` 的 `DEFAULT_THINKING_BUDGET`/`MAX_THINKING_BUDGET` 默认 `0` 表示不设上限、范围 0–1,048,576，仅正数才传给引擎；校验在 `config.sh` 的 `THINKING_BUDGET` 段，启动参数拼接见 `start.sh` 的 `--thinking-budget`；可用 `grep -n 'THINKING_BUDGET' config.sh start.sh` 定位）。**负数及超出 i64 的范围值（如 `-99999999999999999999`、`-1e20`、`99999999999999999999`）均返回 400**（`thinking_budget must be a non-negative integer...` / `thinking_budget is out of range`），校验直接读取任意精度十进制文本，不能借回绕或溢出绕过服务端默认上限；请求级预算优先于服务端默认。
- Anthropic：`thinking: {"type":"enabled","budget_tokens":N}`，且 `N > 0` 且 `N < max_tokens`；否则 400 `thinking.budget_tokens must be positive and less than max_tokens`。
- **生效条件**：只有服务端加载的聊天模板包含 `</think>` 时预算才生效（`srv.think_close.len > 0` → `request.think_close`/`think_budget`，`chat.zig:207-215`）。运行时真源：`GET /v1/capabilities` 的 `reasoning.thinking_budget_supported`（布尔）。模板不含 `</think>` 时，`thinking_budget` 被**静默忽略**（不会 400，也不影响整数 effort 透传；`thinking_control_test.zig:389-407`）。
- `--loop-guard`：仅在模板含 `</think>` 时开启；在思考块未关闭时打断短周期循环（`chat.zig:210`；`request.loop_guard`）。它独立于 token 预算，不消耗 `thinking_budget`。
- 预算命中时由引擎在达到预算处强制注入 `</think>` 后继续正文生成（`core/lanes/stream.zig` 在 `think_budget` 时注入关闭标记；见 Value Plan `cap-thinking-control` 证据 5）；客户端看到的是正常回复（`finish_reason=stop`），无特殊错误。
- **性能提示**：`think_budget > 0` 会使请求退出引擎的 draft 共享路径（Value Plan 风险项），高并发下可能降低吞吐；批量/后台场景优先用关闭 thinking 或较小编号 effort，而非超大 budget。

### 1.4 协议默认差异（不要“对齐”掉 Anthropic 默认）

| 场景 | 实际行为 | 实现 |
|---|---|---|
| Anthropic `/v1/messages` 省略 `thinking` | 默认关闭：翻译为 `chat_template_kwargs.enable_thinking=false` 且 `reasoning_effort="none"` | `anthropic_translate.zig:273-286` |
| Anthropic 省略 `thinking` 但带 `output_config.effort` | 仍关闭：`reasoning_effort` 被设回 `none`（要生效必须同时开启 `thinking.type=enabled/adaptive`） | 同上 |
| Anthropic `thinking.type=enabled` + `output_config.effort=33` | 开启 + 整数 33 + `budget_tokens` | `thinking_control_test.zig:319-369` |
| Anthropic `thinking.type=enabled` 但未传 `output_config.effort` | 开启，effort 走服务端默认 `--reasoning-effort`（route-a = `max`=100） | `chat.zig:167`；`server.effortFor` |
| Chat / Responses 省略思考字段 | 用服务端 `--thinking` 与 `--reasoning-effort`；route-a 启动参数为 `--thinking --reasoning-effort max`，即**默认开启、effort=100** | `start.sh` 的 `--reasoning-effort` 参数拼接（`grep -n 'reasoning-effort' start.sh`）；`server/chat.zig` 的 `prepare`（`grep -n 'enable_thinking' server/chat.zig`） |
| Chat 请求 `priority: "background"` 或短标题请求（`isTitleRequest`：无 tools、首条 system、总字符 <4096 且含 `title`） | 未显式设置 `chat_template_kwargs.enable_thinking` **且**未显式传 `reasoning_effort`（非 `none`）时默认**关闭思考**；任一显式设置都会开启（`enable_thinking:false` 优先）。带 tools 的请求或普通短 system prompt 不会被误判为标题请求 | `chat.zig:158-165`；`fields.zig:244-255`；`messages.zig:322-338` |
| Completions 使用 `prompt`（legacy prompt 路径，非 `messages`） | 强制 `thinking=false`（不渲染聊天模板） | `chat.zig:166` |
| 请求 `reasoning_effort: "none"` | 关闭思考（`enable=false`） | `fields.zig:241-243` |
| `chat_template_kwargs.enable_thinking: false` | 关闭思考（即使服务端默认开启） | `fields.zig:252-255` |

> Anthropic 省略 `thinking` 默认关闭是协议语义，不为“对齐”而改成默认开启；文档明确写出差异。Chat/Responses 客户端若要不思考，可传 `chat_template_kwargs: {"enable_thinking": false}` 或 `reasoning_effort: "none"`。

---

## 2. 服务端参数（`tensorfold-native serve`）

| 参数 | 默认（route-a `config.sh`/`start.sh`） | 作用 |
|---|---|---|
| `--thinking` / `--no-thinking` | `THINKING=1` → 传 `--thinking` | Chat/Completions/Responses 的默认思考开关 |
| `--reasoning-effort` | `REASONING_EFFORT=max` → 传 `--reasoning-effort max` | 请求省略 effort 时的默认档位（`low`/`medium`/`high`/`xhigh`/`max`） |
| `--thinking-budget` | `THINKING_BUDGET=0` → 不传（仅正值传） | 服务端默认思考预算上限（请求级可覆盖） |
| `--loop-guard` | 默认关闭（未在 start.sh 传） | 模板含 `</think>` 时打断短周期循环 |
| `--max-tokens` | `MAX_TOKENS=32768` → `--max-tokens 32768` | 请求省略 `max_tokens` 时的默认回复预算 |

以上 flag 均在 `cli.zig` 的 `flags` 表中并出现在 `/v1/capabilities.serve.flags`（native 集合）；完整列表见 `docs/api-reference.md`。运行时可用：

```bash
# 只读查看服务端能力（不要把 key 打进日志）
docker exec dsv41-route-a-tf tensorfold-native capabilities --json
curl -s -H "Authorization: Bearer $TF_KEY" http://127.0.0.1:8888/v1/capabilities
```

---

## 3. 客户端示例

### 3.1 Chat：整数 effort + 预算（推荐交互式）

```json
POST /v1/chat/completions
{
  "model": "DeepSeek-V4.1-Flash-1214-Uncensored",
  "messages": [{"role": "user", "content": "..."}],
  "max_tokens": 4096,
  "thinking_budget": 1024,
  "reasoning_effort": 33
}
```

- 推荐交互式请求：`max_tokens: 4096` + `thinking_budget: 1024`（而不是完全关闭思考）；中间档位取整数 33/50/62 等。
- 渲染日志（`done` 行）应显示 `thinking=True effort=33 reasoning=<≈≤1024>`；响应 `finish_reason=stop` 时 `content` 非空、`completion_tokens_details.reasoning_tokens` 约 ≤ 1024（2026-12-25 线上实测：`reasoning_effort=33` + `thinking_budget=64`（`max_tokens=512`）返回 HTTP 200、`finish_reason=stop`、`content='4'` 非空、`reasoning_tokens=19`（≤64），日志 `thinking=True effort=33 reasoning=9`；详见 §5）。

### 3.2 Responses：`reasoning.effort` + `thinking_budget`

```json
POST /v1/responses
{
  "model": "DeepSeek-V4.1-Flash-1214-Uncensored",
  "input": "...",
  "max_output_tokens": 4096,
  "reasoning": {"effort": 33},
  "thinking_budget": 1024
}
```

`max_output_tokens` 映射为 chat `max_tokens`，`reasoning.effort` 映射为 `reasoning_effort`（`responses_translate.zig:306-310`）。

### 3.3 Anthropic：显式开启思考 + 预算

```json
POST /v1/messages
{
  "model": "DeepSeek-V4.1-Flash-1214-Uncensored",
  "max_tokens": 4096,
  "messages": [{"role": "user", "content": "..."}],
  "thinking": {"type": "enabled", "budget_tokens": 1024},
  "output_config": {"effort": 33}
}
```

- 若省略 `thinking`：默认关闭（见 1.4）。
- `budget_tokens >= max_tokens` 或 ≤ 0：400。

### 3.4 Tokenize 预检与 chat 一致

`POST /v1/tokenize` 的 `messages` 分支复用同一 `fields.thinkingFields` 与 `prompt.renderIds`（`tokens.zig:50-62`）；要得到与正式请求一致的 `count`，必须传相同的 `reasoning_effort`/`chat_template_kwargs`/`tools`。示例：

```json
POST /v1/tokenize
{
  "messages": [{"role": "user", "content": "..."}],
  "reasoning_effort": 33,
  "tools": [...],
  "max_tokens": 4096
}
```

---

## 4. 失败、边界与告警

| 情况 | 客户端看到 | 处理建议 |
|---|---|---|
| 整数 effort 越界/小数（0、101、50.5、`"33.5"`） | 400，含 1–100 范围消息 | 改为 1–100 整数或合法名称 |
| `output_config.effort` 非法 | 400（Anthropic 错误体） | 同上 |
| `thinking.budget_tokens` 缺失/非正/≥`max_tokens` | 400 `thinking.budget_tokens must be positive and less than max_tokens` | 降低 budget 或提高 max_tokens |
| `thinking.type` 非 `disabled`/`enabled`/`adaptive` | 400 `thinking.type must be disabled, enabled or adaptive` | 修正类型 |
| 模板不含 `</think>`（`thinking_budget_supported: false`） | 预算被忽略，请求仍 200 | 不要依赖预算；用 effort/关闭思考 |
| `max_tokens` 在思考未结束时耗尽 | `finish_reason=length`（Anthropic `stop_reason=max_tokens`；Responses `incomplete`/`max_output_tokens`）；若正文为空，服务端日志记录 `warning: a reply reached max_tokens while still thinking...` | 提高 `max_tokens`、设置 `thinking_budget`，或调低 effort / 关闭思考；交互式推荐 4096 + 1024 |
| 客户端伪造 `reasoning_effort_value` | 被忽略（不能覆盖真实 effort） | 使用公开字段 `reasoning_effort` |

---

## 5. 实现与测试证据（含 2026-12-25 线上验收）

- 单测（Zig，在 Zig 0.17.0 构建容器执行；2026-12-25 发布门禁 `gate-summary.json`：`server_tests` 125/127 passed（2 skipped）、`engine_api_tests` 73/73、807 tests passed，唯一失败为允许的 `direct_io` baseline）：
  - `server/thinking_control_test.zig`：整数 33 原样渲染；`low` 与 50 等价；越界/浮点 400；`thinking_budget=64` 写入 `request.think_budget`；Anthropic `output_config.effort=33` + `budget_tokens=1024`/`max_tokens=4096` 翻译正确、`budget_tokens>=max_tokens` 400；Responses `reasoning.effort=33` 透传；模板无 `</think>` 时预算不生效；伪造 `reasoning_effort_value` 无效。
  - `server/thinking_budget_test.zig`（本项新增 4 项 + 回归）：background/标题默认关闭与显式 `enable_thinking`/`reasoning_effort` 覆盖、带 tools 标题与普通短 system 不误判、服务端预算与请求覆盖、Chat+Responses 负 `thinking_budget` 400、reasoning tokens usage+`reasoning_tokens_total{effort}` metrics、`--thinking-budget` flag 解析。
- 离线/只读检查：`bash tools/docs-check.sh`（文档与 flags/路由门禁）、`python tools/client-compat-smoke.py --dry-run`（构造 16 个请求，含 thinking 用例）、`python -m py_compile`（冒烟脚本语法）。
- 线上验收（2026-12-25 实测，`cap-thinking-control` PASS + `perf-thinking-tail-budget` PASS）：
  1. `POST /v1/chat/completions {"max_tokens":128,"reasoning_effort":33}` → HTTP 200、`finish_reason=stop`，响应 `tensorfold.reasoning_effort='33'`、`enable_thinking=true`，日志 `thinking=True effort=33 reasoning=9`；`reasoning_effort=0` → HTTP 400 且消息为 `reasoning_effort must be an integer from 1 to 100, or one of none, minimal, low, medium, high, xhigh or max`。
  2. `POST /v1/chat/completions {"max_tokens":512,"thinking_budget":64}` → HTTP 200、`finish_reason=stop`、`content='4'` 非空、`completion_tokens_details.reasoning_tokens=19`（≤64），日志 `thinking=True ...`。
  3. `POST /v1/chat/completions {"max_tokens":64,"priority":"background"}` → HTTP 200、`content='Paris'`、`reasoning_tokens=0`、`tensorfold.enable_thinking=false`、`reasoning_effort='none'`，日志 `thinking=False effort=none reasoning=0`。
  4. `/v1/capabilities` 与 `/v1/models`：带 key 200 / 无 key 401；`/v1/models` 含 `context_length=1048576`、`max_output_tokens=32768`、`input_modalities=['text','image','video']`、`output_modalities=['text']`、`reasoning.efforts` 6 档（minimal:25, low:50, medium:62, high:75, xhigh:88, max:100）、`accepts_integer_effort=true`、`limits.max_body_bytes=33554432`；`/v1/capabilities` 顶层含 `engine/model/endpoints/lifecycle/serve`，`serve` 含 37 个 flags 与 env（不含 key 值/主机路径）。
  5. `/metrics` 存在 `tensorfold:reasoning_tokens_total{effort='none'|'default'|'minimal'|'low'|'medium'|'high'|'xhigh'|'max'|'other'}`；`effort=33` 请求后 `other` 0→9、`thinking_budget` 请求后 `max` 0→19（ops 验收快照 `max=27`/`other=78`；发布后 bench 两轮各加 116 → `max=259`、`other=78`）；容器 Cmd 无 `--thinking-budget`（默认 0 不设上限）。
  6. `python tools/client-compat-smoke.py --key-file ...`：初验因脚本自身校验逻辑 bug（`get_path` 不支持 int 下标、超预算 warn 谓词反写）退出码 2（12/16 PASS、2 WARN、2 FAIL）；修复后复验 **16/16 PASS、0 WARN、exit 0**，详见 `docs/client-integration.md` §8.1。

## 6. 风险与注意

- **开全局 `--thinking-budget` 门禁与回滚（版本说明 2026-12-24）**：默认 `THINKING_BUDGET=0` 不变。启用 `THINKING_BUDGET=4096`（或 2048）前必须在维护窗口以同 prompt 跑 `bench_api.py` quality 10/10 + thinking + single A/B 与自定义难题集，确认无质量回退；任一 quality 失败立即回滚为 `THINKING_BUDGET=0` 并在维护窗口重启 `dsv41-route-a.service`。请求级 `thinking_budget`/关闭 thinking 覆盖保留，且不建议在后台/非交互请求使用大 budget。`THINKING_BUDGET` 校验拒绝 2^64 等回绕值并规范化前导零。
- **观测与容量规划**：`/metrics` 暴露 `tensorfold:reasoning_tokens_total{effort=...}`，done 日志带 `reasoning=<n> effort=<label>`，observer 30s 样本记录 `reasoning_tokens_total` 与 `reasoning_tokens_by_effort`；容量与并发规划需计入 thinking 输出（thinking 请求 historically 占 ~94.5% 生成 tokens），不能按无思考流量估算 lane 占用。
- **Prompt 前缀变化**：effort 数值/名称进入聊天模板前缀，改变 effort 会改变前缀与缓存命中；同值名称与整数必须与等值名称渲染一致（已用测试锁定）。
- **Anthropic 默认关闭**：不要为了“对齐默认”改协议语义；否则会改变现有 Claude/Anthropic 客户端行为。
- **预算与并发**：`thinking_budget > 0` 会禁用 draft 共享路径，高并发下影响吞吐；大流量场景优先按请求设置或使用较小 effort。
- **不重复项**：关闭 thinking 的说明与 `finish=length` warning 请求 ID 属于 `api-semantics-2`；CLI `--help` 文本修正属于 `api-semantics-4`；本文只覆盖思考档位、预算、默认差异与对应文档/测试。
