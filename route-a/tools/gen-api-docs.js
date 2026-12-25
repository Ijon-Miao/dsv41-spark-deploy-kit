#!/usr/bin/env node
// gen-api-docs.js — generate docs/api-reference.md and docs/openapi.json from the server's single sources of truth.
// Paths are fixed relative to this tool's install location (no path arguments are accepted):
//   <workspace>/.probe/route-a/patched/zig/src (or /root/upgrade-1214/route-a/tensorfold/zig/src on a build host)
//   <deploy>/docs/api-reference.md, <deploy>/docs/openapi.json
// Sources: routes.zig (endpoints), cli.zig (flags/env), anthropic.zig/tokens.zig/responses.zig (route paths),
// build.zig.zon (version), families/dsv41/text.zig (effort values), README.md and the 1214 handbook (flag audit).
//
// Usage:
//   node tools/gen-api-docs.js            write the two docs files (backs up a changed file first)
//   node tools/gen-api-docs.js --check    read-only gate: PASS 0 / WARN 1 / FAIL 2
//   node tools/gen-api-docs.js --self-test  in-memory checks of the injected flag/route/README audit primitives
'use strict';

const fs = require('fs');
const path = require('path');

const EXIT_PASS = 0;
const EXIT_WARN = 1;
const EXIT_FAIL = 2;

const SCRIPT_DIR = __dirname;
const STAGING_DIR = path.dirname(SCRIPT_DIR);
const WORKSPACE_DIR = path.dirname(path.dirname(path.dirname(STAGING_DIR)));
const DOCS_DIR = path.join(STAGING_DIR, 'docs');
const MD_TARGET = path.join(DOCS_DIR, 'api-reference.md');
const OPENAPI_TARGET = path.join(DOCS_DIR, 'openapi.json');
const README_TARGET = path.join(STAGING_DIR, 'README.md');
const HANDBOOK_TARGET = path.join(WORKSPACE_DIR, '1214-nvfp4-work', '1214-NVFP4-4xSpark-从转换到上线-新手手册.md');
const SRC_CANDIDATES = Object.freeze([
  path.join(path.dirname(path.dirname(SCRIPT_DIR)), 'patched', 'zig', 'src'),
  path.join(path.dirname(path.dirname(path.dirname(SCRIPT_DIR))), 'tensorfold', 'zig', 'src'),
  '/root/upgrade-1214/route-a/tensorfold/zig/src',
  '/root/upgrade-1214/route-a/release/tensorfold/zig/src',
]);

function insideRoot(root, target) {
  return target === root || target.startsWith(root + path.sep);
}

function dirExists(p) {
  try { return fs.statSync(p).isDirectory(); } catch (_) { return false; }
}

function fileExists(p) {
  try { return fs.statSync(p).isFile(); } catch (_) { return false; }
}

function readText(p) {
  return fs.readFileSync(p, 'utf8').replace(/\r\n/g, '\n');
}

function findSrc() {
  for (const c of SRC_CANDIDATES) if (dirExists(c) && fileExists(path.join(c, 'server', 'routes.zig'))) return c;
  return '';
}

function sourceFile(srcDir, relative) {
  const root = path.resolve(srcDir);
  const target = path.resolve(root, relative);
  if (!insideRoot(root, target)) throw new Error(`refusing source path outside the zig src directory: ${relative}`);
  return readText(target);
}

/// Evaluate the simple integer expressions used by the server/deploy constants (digits, +, *).
function parseSimpleInt(expr, label) {
  const clean = String(expr).trim();
  if (/^[0-9]+$/.test(clean)) return Number(clean);
  if (/^[0-9]+(\s*\*\s*[0-9]+)+$/.test(clean)) {
    return clean.split('*').reduce((acc, part) => acc * Number(part.trim()), 1);
  }
  throw new Error(`${label}: unsupported integer constant expression '${clean}'`);
}

function matchInt(text, re, label) {
  const m = text.match(re);
  if (!m) throw new Error(`${label}: constant not found in source`);
  return parseSimpleInt(m[1], label);
}

/// Parse capability constants and the auth.gated path tables from the server sources (and deploy config
/// defaults for the preflight matrix) so documentation drift fails when a source constant changes.
function parseCapabilityConstants(srcDir) {
  const body = sourceFile(srcDir, 'server/http_body.zig');
  const responses = sourceFile(srcDir, 'server/responses.zig');
  const auth = sourceFile(srcDir, 'server/auth.zig');
  const configPath = path.join(STAGING_DIR, 'scripts', 'config.sh');
  if (!fileExists(configPath)) throw new Error('scripts/config.sh not found for the preflight matrix constants');
  const config = readText(configPath);
  const cfg = (name) => matchInt(config, new RegExp(`readonly\\s+${name}=(\\d+)`), `scripts/config.sh ${name}`);
  const start = auth.indexOf('pub fn gated');
  const end = auth.indexOf('pub fn routePath', start + 1);
  if (start < 0 || end < 0) throw new Error('auth.zig: pub fn gated/routePath not found');
  const block = auth.slice(start, end);
  const tables = [...block.matchAll(/\[_\]\[\]const u8\{([^}]*)\}/g)].map((m) =>
    [...m[1].matchAll(/"([^"]+)"/g)].map((x) => x[1]),
  );
  if (tables.length < 2 || tables[0].length === 0 || tables[1].length === 0) {
    throw new Error('auth.zig: gated path tables not found');
  }
  return {
    bodyLimit: matchInt(body, /pub const limit = ([^;]+);/, 'http_body.zig limit'),
    responsesEntries: matchInt(responses, /limit: usize = ([^,;]+),/, 'responses.zig limit'),
    responsesMaxBytes: matchInt(responses, /max_bytes: usize = ([^,;]+),/, 'responses.zig max_bytes'),
    matrix: {
      window: cfg('DEFAULT_CONTEXT'),
      pool: cfg('DEFAULT_POOL'),
      lanes: cfg('DEFAULT_PARALLEL'),
      defaultMax: cfg('DEFAULT_MAX_TOKENS'),
    },
    gatedPaths: tables[0],
    gatedSuffixes: tables[1],
  };
}

function usage() {
  const lines = readText(__filename).split(/\r?\n/);
  const out = [];
  for (let i = 1; i < lines.length && lines[i].startsWith('//'); i += 1) out.push(lines[i].replace(/^\/\/ ?/, ''));
  console.log(out.join('\n'));
}

function parseArgs(argv) {
  const opts = { check: false, selfTest: false };
  for (const a of argv) {
    if (a === '--check') opts.check = true;
    else if (a === '--self-test') opts.selfTest = true;
    else if (a === '-h' || a === '--help') { usage(); process.exit(EXIT_PASS); }
    else throw new Error(`unknown argument: ${a} (paths are fixed relative to the tool)`);
  }
  return opts;
}

/// In-memory checks that the audit primitives reject injected flags, routes and README flags (no files written).
function selfTest() {
  const srcDir = findSrc();
  if (!srcDir) { console.log('FAIL gen-api-docs self-test: zig src not found'); return EXIT_FAIL; }
  const flags = parseFlags(srcDir);
  const endpoints = parseRoutes(srcDir);
  const tablePaths = new Set();
  for (const e of endpoints) { tablePaths.add(e.path); if (e.alias) tablePaths.add(e.alias); }
  const failures = [];
  const ghostReadme = scanServeFlagsInDoc('README.md', '## Serve flags\n\n- `--ghost-flag`\n', flags);
  if (!(ghostReadme.length === 1 && ghostReadme[0].flag === '--ghost-flag')) failures.push('README scanner did not flag --ghost-flag');
  const missingFlag = auditFlagsInDocs([{ name: '--only-native', native: true, choices: [], nativeValues: null }], 'docs without the flag');
  if (missingFlag.fails.length !== 1) failures.push('native flag audit did not fail on an undocumented flag');
  const ghostRoutes = bindRoutePaths('pub fn route(path: []const u8) bool {\n    for ([_][]const u8{ "/v1/messages", "/v1/ghost-route" }) |r| if (std.mem.eql(u8, p, r)) return true;\n    return false;\n}\n');
  if (!ghostRoutes.includes('/v1/ghost-route')) failures.push('route scanner did not find /v1/ghost-route');
  for (const p of ghostRoutes) if (p === '/v1/ghost-route' && tablePaths.has(p)) failures.push('endpoint table unexpectedly contains /v1/ghost-route');
  if (tablePaths.has('/v1/ghost-route')) failures.push('endpoint table unexpectedly contains /v1/ghost-route');
  const capLine = scanServeFlagsInDoc('README.md', '## 能力发现\n\n`tensorfold-native capabilities --json`\n', flags);
  if (capLine.length !== 0) failures.push('capabilities --json was reported as an unknown serve flag');
  for (const f of failures) console.log(`FAIL gen-api-docs self-test: ${f}`);
  if (failures.length > 0) return EXIT_FAIL;
  console.log('PASS gen-api-docs self-test: injected flag, route and README flag are all rejected by the audit primitives');
  return EXIT_PASS;
}

function parseIds(srcDir) {
  const text = sourceFile(srcDir, 'server/routes.zig');
  const start = text.indexOf('pub const Id = enum {');
  if (start < 0) throw new Error('routes.zig: pub const Id enum not found');
  const end = text.indexOf('};', start);
  if (end < 0) throw new Error('routes.zig: Id enum is not terminated');
  const block = text.slice(start, end);
  const ids = [];
  for (const m of block.matchAll(/^\s*([a-z_]+)\s*,?\s*$/gm)) if (!ids.includes(m[1])) ids.push(m[1]);
  if (ids.length === 0) throw new Error('routes.zig: Id enum is empty');
  return ids;
}

function parseRoutes(srcDir) {
  const text = sourceFile(srcDir, 'server/routes.zig');
  const start = text.indexOf('pub const endpoints = [_]Endpoint{');
  if (start < 0) throw new Error('routes.zig: pub const endpoints table not found');
  const end = text.indexOf('\n};', start);
  if (end < 0) throw new Error('routes.zig: endpoints table is not terminated');
  const block = text.slice(start, end);
  const endpoints = [];
  for (const rawLine of block.split('\n')) {
    const line = rawLine.trim();
    if (!line.startsWith('.{')) continue;
    const id = (line.match(/\.id\s*=\s*\.([a-z_]+)/) || [])[1];
    const method = (line.match(/\.method\s*=\s*\.([A-Z]+)/) || [])[1];
    const p = (line.match(/\.path\s*=\s*"([^"]*)"/) || [])[1];
    if (!id || !method || !p) throw new Error(`routes.zig: cannot parse endpoint line: ${line.slice(0, 120)}`);
    endpoints.push({
      id,
      method,
      path: p,
      alias: (line.match(/\.alias\s*=\s*"([^"]*)"/) || [])[1] || '',
      match: (line.match(/\.match\s*=\s*\.([a-z_]+)/) || [])[1] || 'exact',
      fragment: (line.match(/\.fragment\s*=\s*"([^"]*)"/) || [])[1] || '',
      description: ((line.match(/\.description\s*=\s*"((?:[^"\\]|\\.)*)"/) || [])[1] || '').replace(/\\(.)/g, '$1'),
      inference: /\.inference\s*=\s*true/.test(line),
      streaming: /\.streaming\s*=\s*true/.test(line),
    });
  }
  if (endpoints.length === 0) throw new Error('routes.zig: endpoints table is empty');
  return endpoints;
}

function parseStringArray(fragment) {
  const out = [];
  for (const m of fragment.matchAll(/"([^"]*)"/g)) if (!out.includes(m[1])) out.push(m[1]);
  return out;
}

function parseFlags(srcDir) {
  const text = sourceFile(srcDir, 'server/cli.zig');
  const start = text.indexOf('pub const flags = [_]Flag{');
  if (start < 0) throw new Error('cli.zig: pub const flags table not found');
  const end = text.indexOf('\n};', start);
  if (end < 0) throw new Error('cli.zig: flags table is not terminated');
  const block = text.slice(start, end);
  const bv = text.match(/const backend_values:[^=]*=\s*if\s*\([^)]*\)\s*&\.\{([^}]*)\}\s*else\s*&\.\{([^}]*)\}/);
  const backendValues = bv ? parseStringArray(`${bv[1]},${bv[2]}`) : [];
  const flags = [];
  for (const rawLine of block.split('\n')) {
    const line = rawLine.trim();
    if (line.startsWith('//') || !line.startsWith('.{')) continue;
    const name = (line.match(/\.name\s*=\s*"([^"]+)"/) || [])[1];
    if (!name) throw new Error(`cli.zig: cannot parse flag line: ${line.slice(0, 120)}`);
    const kind = (line.match(/\.kind\s*=\s*\.([a-z_]+)/) || [])[1] || 'value';
    const nativeLiteral = /\.native\s*=\s*true/.test(line);
    const nativeBuild = /\.native\s*=\s*cuda_build/.test(line);
    let choices = [];
    const ch = line.match(/\.choices\s*=\s*&\.\{([^}]*)\}/);
    if (ch) choices = parseStringArray(ch[1]);
    let nativeValues = null;
    const nv = line.match(/\.native_values\s*=\s*&\.\{([^}]*)\}/);
    if (nv) nativeValues = parseStringArray(nv[1]);
    else if (/\.native_values\s*=\s*backend_values/.test(line)) nativeValues = backendValues;
    flags.push({ name, kind, native: nativeLiteral || nativeBuild, buildDependent: nativeBuild, choices, nativeValues });
  }
  if (flags.length === 0) throw new Error('cli.zig: flags table is empty');
  return flags;
}

function parseEnv(srcDir) {
  const text = sourceFile(srcDir, 'server/cli.zig');
  const start = text.indexOf('pub const env = [_][]const u8{');
  if (start < 0) throw new Error('cli.zig: pub const env list not found');
  const end = text.indexOf('pub const Args', start);
  const block = text.slice(start, end < 0 ? text.length : end);
  const names = [];
  for (const m of block.matchAll(/"([A-Z][A-Z0-9_]+)"/g)) if (!names.includes(m[1])) names.push(m[1]);
  return names;
}

function parseVersion(srcDir) {
  const zon = path.resolve(srcDir, '../../build.zig.zon');
  if (!fileExists(zon)) return 'unknown';
  const m = readText(zon).match(/\.version\s*=\s*"([^"]+)"/);
  return m ? m[1] : 'unknown';
}

function parseEfforts(srcDir) {
  const fallback = [
    { name: 'minimal', value: 25 }, { name: 'low', value: 50 }, { name: 'medium', value: 62 },
    { name: 'high', value: 75 }, { name: 'xhigh', value: 88 }, { name: 'max', value: 100 },
  ];
  let text;
  try { text = sourceFile(srcDir, 'families/dsv41/text.zig'); } catch (_) { return fallback; }
  const start = text.indexOf('pub const efforts = [_]Effort{');
  if (start < 0) return fallback;
  const end = text.indexOf('};', start);
  const block = text.slice(start, end < 0 ? text.length : end);
  const out = [];
  for (const m of block.matchAll(/\.\{\s*\.name\s*=\s*"([^"]+)"\s*,\s*\.value\s*=\s*(-?\d+)\s*\}/g)) out.push({ name: m[1], value: Number(m[2]) });
  return out.length > 0 ? out : fallback;
}

const ALIGN_TOKENS = 2048;
const RESERVE_TOKENS = 50;

function alignForward(n, align) {
  if (align <= 1) return n;
  const rem = n % align;
  return rem === 0 ? n : n + (align - rem);
}

function preflight(window, pool, lanes, defaultMax, count) {
  const cap = alignForward(window, ALIGN_TOKENS);
  const budget = Math.max(0, cap - count - RESERVE_TOKENS);
  const recommended = Math.min(defaultMax, budget);
  const extent = alignForward(count + recommended + RESERVE_TOKENS, ALIGN_TOKENS);
  const streams = extent === 0 ? lanes : Math.min(lanes, Math.floor(pool / extent));
  return { budget, recommended, extent, streams };
}

// Same auth.gated() rules as zig/src/server/auth.zig, parsed from its source tables by parseCapabilityConstants.
function gatedPath(rawPath, cap) {
  const path = rawPath.split('?')[0].replace(/\/+$/, '');
  if (path === '/v1' || path.startsWith('/v1/')) return true;
  for (const gated of cap.gatedPaths) if (path === gated) return true;
  if (path.startsWith('/responses/')) return true;
  for (const end of cap.gatedSuffixes) if (path.endsWith(end)) return true;
  return false;
}

function openapiPathsFrom(endpoints, cap) {
  const paths = {};
  const withPath = (p, method, op) => {
    if (!paths[p]) paths[p] = {};
    paths[p][method.toLowerCase()] = op;
  };
  for (const e of endpoints) {
    const gated = gatedPath(e.path, cap);
    const sec = gated ? [{ bearerAuth: [] }, { apiKeyAuth: [] }] : [];
    const params = [];
    if (e.path.includes('{response_id}')) params.push({ name: 'response_id', in: 'path', required: true, schema: { type: 'string' } });
    const responses = { '200': { description: 'Success' } };
    if (gated) responses['401'] = { description: 'Missing or invalid API key' };
    if (e.inference) responses['503'] = { description: 'Server is draining; retry after Retry-After seconds', headers: { 'Retry-After': { schema: { type: 'integer', example: 5 } } } };
    const op = { operationId: e.id, summary: e.description, tags: [e.path.startsWith('/v1') ? 'v1' : 'ops'], security: sec, responses };
    if (params.length > 0) op.parameters = params;
    if (e.inference) op.description = `${e.description} Refused with 503 (error.code="draining") while the server drains (SIGUSR1 or SIGTERM).`;
    withPath(e.path, e.method, op);
    if (e.alias && e.alias.includes('{response_id}')) {
      withPath(e.alias, e.method, { ...op, parameters: [{ name: 'response_id', in: 'path', required: true, schema: { type: 'string' } }] });
    } else if (e.alias) {
      withPath(e.alias, e.method, { ...op, parameters: params.length ? params : undefined });
    }
  }
  return paths;
}

function generate(srcDir) {
  const endpoints = parseRoutes(srcDir);
  const flags = parseFlags(srcDir);
  const env = parseEnv(srcDir);
  const version = parseVersion(srcDir);
  const efforts = parseEfforts(srcDir);
  const cap = parseCapabilityConstants(srcDir);

  const matrixParams = cap.matrix;
  const matrixRows = [5, 98254, 98255, 131072, 262150, 319246, 524288, 1046991].map((count) => {
    const pf = preflight(matrixParams.window, matrixParams.pool, matrixParams.lanes, matrixParams.defaultMax, count);
    return { count, ...pf };
  });

  const md = [];
  md.push('<!-- Generated by tools/gen-api-docs.js from zig/src/server/{routes.zig,cli.zig,anthropic.zig,tokens.zig,responses.zig}. Do not edit by hand; run `node tools/gen-api-docs.js`. -->');
  md.push('');
  md.push('# TensorFold native engine API reference (route-a)');
  md.push('');
  md.push(`Engine version: \`${version}\` (schema 1). This document is generated from the same tables the server dispatches with, so routes, limits and serve flags cannot drift silently.`);
  md.push('');
  md.push('## Capability discovery');
  md.push('');
  md.push(`- \`GET /v1/models\` returns the OpenAI-style model list with additive fields: \`context_length\`, \`max_output_tokens\`, \`input_modalities\` (\`["text"]\`, or \`["text","image","video"]\` with vision), \`output_modalities\` (\`["text"]\`), \`reasoning\` (\`supported\`, \`default_thinking\`, \`default_enable_thinking\`, \`default_effort\`, \`efforts\` name/value pairs, \`accepts_integer_effort\`, \`thinking_budget_supported\`, \`loop_guard\`, \`messages_default_thinking\`) and \`limits\` (\`max_body_bytes\` = ${cap.bodyLimit}). The original \`id\`/\`object\`/\`created\`/\`owned_by\` fields are unchanged.`);
  md.push('- `GET /v1/capabilities` is the machine-readable source of truth (auth-gated like every `/v1/*` route: send `Authorization: Bearer <key>` or `x-api-key`; missing key is 401). It reports `schema`, `engine` (`name`, `version`, `chip`, `backends`, `families`), `model` (`served_name`, `ids`, `context_window`, `context_pool`, `default_max_tokens`, `parallel`), `modalities`, `reasoning` (`default_enable_thinking`, `default_effort`, `efforts`, `accepts_integer_effort`, `thinking_budget_supported`, `loop_guard`, `messages_default_thinking`), `endpoints`, `limits` (`max_body_bytes`, `responses_store`), `lifecycle` (`graceful_drain`, `shutdown_drain_seconds_default`) and `serve` (`flags`, `env` — names only, never values, key paths or host paths).');
  md.push('');
  md.push('```bash');
  md.push('# both endpoints need the API key (read it into a variable; never echo it)');
  md.push('curl -s -H "Authorization: Bearer $TF_KEY" http://127.0.0.1:8888/v1/models');
  md.push('curl -s -H "Authorization: Bearer $TF_KEY" http://127.0.0.1:8888/v1/capabilities');
  md.push('```');
  md.push('');
  md.push('## Endpoints');
  md.push('');
  md.push('| Method | Path | Alias | Match | Inference | Streaming | Description |');
  md.push('| --- | --- | --- | --- | --- | --- | --- |');
  for (const e of endpoints) {
    md.push(`| ${e.method} | \`${e.path}\` | ${e.alias ? `\`${e.alias}\`` : ''} | ${e.match} | ${e.inference ? 'yes' : 'no'} | ${e.streaming ? 'yes' : 'no'} | ${e.description.replace(/\|/g, '\\|')} |`);
  }
  md.push('');
  md.push('Suffix-matched routes accept any path ending with the documented suffix (for example `/alternative/chat/completions`); `/v1/responses/{response_id}` matches one id segment.');
  md.push('');
  md.push('## Thinking control and reasoning effort');
  md.push('');
  md.push('- All three protocols accept `reasoning_effort` as an integer from 1 to 100 (JSON int or integral numeric string) or as a name. Integers pass through unrounded to the chat template (`33` renders `Reasoning Effort: 33`); names resolve to the engine family\'s number.');
  md.push('- Chat (`/v1/chat/completions`) and Responses (`/v1/responses`, `reasoning.effort`) default to the serve flags (`--thinking`, `--reasoning-effort`; route-a runs `--thinking --reasoning-effort max`). Anthropic Messages (`/v1/messages`) defaults to thinking disabled when `thinking` is omitted (`messages_default_thinking: false`); use `thinking: {"type":"enabled","budget_tokens":N}` with `N < max_tokens`, or `output_config.effort` (name or integer 1..100).');
  md.push('- `thinking_budget` is a top-level request field on chat/responses; Anthropic uses `thinking.budget_tokens`. A budget only takes effect when the chat template closes reasoning with `</think>` (`thinking_budget_supported`). `--thinking-budget` sets a server default and `--loop-guard` stops a short exact cycle while the think block is open.');
  md.push('');
  md.push('| Effort name | Template value |');
  md.push('| --- | --- |');
  for (const e of efforts) md.push(`| \`${e.name}\` | ${e.value} |`);
  md.push('');
  md.push('## Long-context budget preflight (`POST /v1/tokenize`)');
  md.push('');
  md.push('`/v1/tokenize` keeps `count`, `max_model_len`, `tokens` (and optional `token_strs`) and adds: `default_max_tokens`, `reply_budget_tokens` = max(0, align2048(context_window) - count - 50), optional body `max_tokens` as `requested_max_tokens` (0 or omitted means the default; invalid values are 400), `requested_max_tokens_fits`, `recommended_max_tokens` = min(default_max_tokens, reply_budget_tokens), `context_pool_tokens` (runtime `TF_DS_WINDOW`; null when unknown), `extent_tokens` = align2048(count + recommended_max_tokens + 50), `max_concurrent_streams_for_prompt` = min(parallel, floor(pool / extent)) (null when pool unknown), `limits_exceeded` (true when the prompt leaves no room or the requested reply exceeds the window; still HTTP 200 so clients can adjust), `align_tokens` = 2048 and `reserve_tokens` = 50. `POST /v1/messages/count_tokens` adds only `input_tokens`, `reply_budget_tokens` and `max_concurrent_streams_for_prompt`.');
  md.push('');
  md.push('The formula matches the engine placement (`families/dsv41/lanes.zig:startFill`: `alignForward(prompt + max_new + round_rows + 2, 2048)`, with `round_rows = 48` in the four-node lane). Reference deployment matrix (`context_window` 1,048,576, `context_pool` 2,097,152, `parallel` 16, default max_tokens 32,768):');
  md.push('');
  md.push('| Prompt tokens | reply_budget_tokens | recommended_max_tokens | extent_tokens | max_concurrent_streams_for_prompt |');
  md.push('| ---: | ---: | ---: | ---: | ---: |');
  for (const r of matrixRows) md.push(`| ${r.count} | ${r.budget} | ${r.recommended} | ${r.extent} | ${r.streams} |`);
  md.push('');
  md.push('`TF_DS_WINDOW` is a runtime deployment setting; always trust the values returned by `/v1/tokenize` or `/v1/capabilities` over this table.');
  md.push('');
  md.push('## Lifecycle and graceful drain');
  md.push('');
  md.push('- `SIGUSR1` enters draining only: the listener stays up, `/health` reports `"status": "draining"`, new inference POSTs (`/v1/chat/completions`, `/v1/completions`, `/v1/responses`, `/v1/messages`) are refused immediately with HTTP 503, JSON `error.code = "draining"` and `Retry-After: 5`, while in-flight requests continue and `/metrics`, `/v1/tokenize` and `/v1/messages/count_tokens` keep working.');
  md.push('- `SIGTERM`/`SIGINT` enter draining and stop accepting; the process waits up to `TF_SHUTDOWN_DRAIN_SECONDS` (default 2, 0 allowed, maximum 3600; invalid values fall back to 2 with a warning) for open connections before exiting. `/v1/capabilities` advertises `lifecycle.graceful_drain = true` and `shutdown_drain_seconds_default = 2`.');
  md.push('');
  md.push('## Limits');
  md.push('');
  md.push(`- \`max_body_bytes\`: ${cap.bodyLimit} (${Math.round(cap.bodyLimit / (1024 * 1024))} MiB).`);
  md.push(`- Responses store: ${cap.responsesEntries} entries, ${cap.responsesMaxBytes} bytes (${Math.round(cap.responsesMaxBytes / (1024 * 1024))} MiB).`);
  md.push('');
  md.push('## Serve flags (`cli.zig`)');
  md.push('');
  md.push('Names and value choices only; `/v1/capabilities` lists the native flag names in `serve.flags` and the honoured environment variable names in `serve.env`.');
  md.push('');
  md.push('| Flag | Kind | Native | Values | Build |');
  md.push('| --- | --- | --- | --- | --- |');
  for (const f of flags) {
    const values = f.nativeValues || f.choices || [];
    const vals = values.length ? values.map((v) => `\`${v}\``).join(', ') : '';
    const build = f.buildDependent ? 'CUDA build' : 'all';
    md.push(`| \`${f.name}\` | ${f.kind} | ${f.native ? 'yes' : 'no (Python only)'} | ${vals} | ${build} |`);
  }
  md.push('');
  md.push('## Environment variables (names only)');
  md.push('');
  md.push(env.map((n) => `\`${n}\``).join(', '));
  md.push('');
  md.push('## Error codes');
  md.push('');
  md.push('- `401 invalid_api_key`: missing or wrong key on a gated route (all `/v1/*`, `/tokenize`, `/detokenize`, `/models`, `/messages`, `/responses`, `/decisions`, `/dashboard`, `/stats`, and `/metrics` unless `--metrics-open`).');
  md.push('- `400 invalid_request_error`: malformed body or field, including `reasoning_effort` outside 1..100 or a fractional value, and `max_tokens` that is not a non-negative integer.');
  md.push('- `400 context_length_exceeded`: the rendered prompt leaves no reply room or an explicit `max_tokens` exceeds the aligned window budget (`room = max(0, floor(window/2048)*2048 - prompt - 50)`); omitted `max_tokens` is clamped to the room. Responses streaming failures carry `error.code = "context_length_exceeded"`.');
  md.push('- `503` with `error.code = "draining"` and `Retry-After: 5`: the server is draining; retry after the indicated delay.');
  md.push('- `503` engine busy: Chat/Completions return 503 `"the engine is busy; retry shortly"` (streaming emits an error event with `type = "server_error"`, `code = "overloaded"`); Anthropic returns `overloaded_error`; tokenize/count_tokens capacity refusals return 503.');
  md.push('');
  const mdBody = md.join('\n');

  const openapi = {
    openapi: '3.1.0',
    info: {
      title: 'TensorFold native engine API (route-a)',
      version,
      description: 'Generated by tools/gen-api-docs.js from the server endpoint and flag tables. GET /v1/capabilities is the machine-readable capability document; GET /v1/models carries additive model metadata. Inference routes answer 503 with error.code="draining" and Retry-After: 5 while draining.',
    },
    paths: openapiPathsFrom(endpoints, cap),
    components: {
      securitySchemes: {
        bearerAuth: { type: 'http', scheme: 'bearer' },
        apiKeyAuth: { type: 'apiKey', in: 'header', name: 'x-api-key' },
      },
      schemas: {
        Error: {
          type: 'object',
          properties: { error: { type: 'object', properties: { message: { type: 'string' }, type: { type: 'string' }, param: { type: ['string', 'null'] }, code: { type: ['string', 'null'] } } } },
        },
        DrainingError: {
          type: 'object',
          properties: { error: { type: 'object', properties: { message: { type: 'string' }, type: { type: 'string', example: 'server_error' }, param: { type: 'null' }, code: { type: 'string', example: 'draining' } } } },
        },
        Effort: { type: 'object', properties: { name: { type: 'string' }, value: { type: 'integer' } } },
        Model: {
          type: 'object',
          properties: {
            id: { type: 'string' }, object: { type: 'string', example: 'model' }, created: { type: 'integer' }, owned_by: { type: 'string', example: 'tensorfold' },
            context_length: { type: 'integer' }, max_output_tokens: { type: 'integer' },
            input_modalities: { type: 'array', items: { type: 'string' } }, output_modalities: { type: 'array', items: { type: 'string' } },
            reasoning: { type: 'object', properties: { supported: { type: 'boolean' }, default_thinking: { type: 'boolean' }, default_enable_thinking: { type: 'boolean' }, default_effort: { type: ['string', 'null'] }, efforts: { type: 'array', items: { $ref: '#/components/schemas/Effort' } }, accepts_integer_effort: { type: 'boolean' }, thinking_budget_supported: { type: 'boolean' }, loop_guard: { type: 'boolean' }, messages_default_thinking: { type: 'boolean' } } },
            limits: { type: 'object', properties: { max_body_bytes: { type: 'integer', example: cap.bodyLimit } } },
          },
        },
        ModelList: { type: 'object', properties: { object: { type: 'string', example: 'list' }, data: { type: 'array', items: { $ref: '#/components/schemas/Model' } } } },
        Capabilities: {
          type: 'object',
          properties: {
            schema: { type: 'integer', example: 1 },
            engine: { type: 'object', properties: { name: { type: 'string' }, version: { type: 'string' }, chip: { type: ['string', 'null'] }, backends: { type: 'array', items: { type: 'string' } }, families: { type: 'object', additionalProperties: { type: 'array', items: { type: 'string' } } } } },
            model: { type: 'object', properties: { served_name: { type: 'string' }, ids: { type: 'array', items: { type: 'string' } }, context_window: { type: 'integer' }, context_pool: { type: ['integer', 'null'] }, default_max_tokens: { type: 'integer' }, parallel: { type: 'integer' } } },
            modalities: { type: 'object', properties: { input: { type: 'array', items: { type: 'string' } }, output: { type: 'array', items: { type: 'string' } } } },
            reasoning: { type: 'object', properties: { default_enable_thinking: { type: 'boolean' }, default_effort: { type: ['string', 'null'] }, efforts: { type: 'array', items: { $ref: '#/components/schemas/Effort' } }, accepts_integer_effort: { type: 'boolean' }, thinking_budget_supported: { type: 'boolean' }, loop_guard: { type: 'boolean' }, messages_default_thinking: { type: 'boolean' } } },
            endpoints: { type: 'array', items: { type: 'object', properties: { method: { type: 'string' }, path: { type: 'string' }, alias: { type: 'string' }, match: { type: 'string' }, description: { type: 'string' }, inference: { type: 'boolean' }, streaming: { type: 'boolean' } } } },
            limits: { type: 'object', properties: { max_body_bytes: { type: 'integer', example: cap.bodyLimit }, responses_store: { type: 'object', properties: { entries: { type: 'integer', example: cap.responsesEntries }, max_bytes: { type: 'integer', example: cap.responsesMaxBytes } } } } },
            lifecycle: { type: 'object', properties: { graceful_drain: { type: 'boolean' }, shutdown_drain_seconds_default: { type: 'integer' } } },
            serve: { type: 'object', properties: { flags: { type: 'array', items: { type: 'string' } }, env: { type: 'array', items: { type: 'string' } } } },
          },
        },
        TokenizeResponse: {
          type: 'object',
          properties: {
            count: { type: 'integer' }, max_model_len: { type: ['integer', 'null'] }, tokens: { type: 'array', items: { type: 'integer' } }, token_strs: { type: 'array', items: { type: 'string' } },
            default_max_tokens: { type: 'integer' }, reply_budget_tokens: { type: 'integer' }, requested_max_tokens: { type: 'integer' }, requested_max_tokens_fits: { type: 'boolean' },
            recommended_max_tokens: { type: 'integer' }, context_pool_tokens: { type: ['integer', 'null'] }, extent_tokens: { type: 'integer' },
            max_concurrent_streams_for_prompt: { type: ['integer', 'null'] }, limits_exceeded: { type: 'boolean' }, align_tokens: { type: 'integer', example: 2048 }, reserve_tokens: { type: 'integer', example: 50 },
          },
        },
      },
    },
  };

  return {
    endpoints, flags, env, version, efforts,
    md: mdBody,
    openapi: `${JSON.stringify(openapi, null, 2)}\n`,
  };
}

function bindRoutePaths(text) {
  const paths = [];
  const open = text.match(/pub fn route\(path: \[\]const u8\) bool \{[\s\S]*?\n\}/);
  if (open) for (const m of open[0].matchAll(/"(\/[^"]*)"/g)) if (!paths.includes(m[1])) paths.push(m[1]);
  return paths;
}

function tokensPaths(text) {
  const m = text.match(/pub const paths = \[_\]\[\]const u8\{([^}]*)\}/);
  return m ? parseStringArray(m[1]) : [];
}

function responsesPaths(text) {
  const block = text.match(/pub fn route\(path: \[\]const u8\) \?\[\]const u8 \{[\s\S]*?\n\}/);
  const prefixes = [];
  if (block) for (const m of block[0].matchAll(/"\/(?:v1\/)?responses"/g)) {
    const p = m[0].slice(1, -1);
    if (!prefixes.includes(p)) prefixes.push(p);
  }
  const out = [];
  for (const p of prefixes) {
    out.push(p);
    out.push(`${p}/{response_id}`);
  }
  return out;
}

function auditRoutes(srcDir, endpoints, md, openapiPaths) {
  const fails = [];
  const passes = [];
  const enumIds = parseIds(srcDir);
  const tableIds = new Set(endpoints.map((e) => e.id));
  for (const id of enumIds) if (!tableIds.has(id)) fails.push(`dispatch id ${id} (routes.zig Id enum) is missing from the routes.zig endpoint table`);
  for (const e of endpoints) if (!enumIds.includes(e.id)) fails.push(`endpoint ${e.method} ${e.path} uses id ${e.id}, which is not in routes.zig's Id enum`);
  if (enumIds.every((id) => tableIds.has(id))) passes.push(`all ${enumIds.length} routes.zig dispatch ids have an endpoint table entry`);
  const discovered = new Map();
  const add = (file, p) => { if (!discovered.has(p)) discovered.set(p, []); if (!discovered.get(p).includes(file)) discovered.get(p).push(file); };

  for (const p of bindRoutePaths(sourceFile(srcDir, 'server/anthropic.zig'))) add('anthropic.zig', p);
  for (const p of tokensPaths(sourceFile(srcDir, 'server/tokens.zig'))) add('tokens.zig', p);
  for (const p of responsesPaths(sourceFile(srcDir, 'server/responses.zig'))) add('responses.zig', p);

  const tablePaths = new Set();
  for (const e of endpoints) {
    tablePaths.add(e.path);
    if (e.alias) tablePaths.add(e.alias);
    if (md.indexOf(`\`${e.path}\``) < 0) fails.push(`endpoint ${e.method} ${e.path} is missing from generated docs/api-reference.md`);
    if (!Object.prototype.hasOwnProperty.call(openapiPaths, e.path)) fails.push(`endpoint ${e.method} ${e.path} is missing from generated docs/openapi.json`);
  }
  // Dispatch must route only through the endpoint table: no route literal may appear in routes.zig outside it.
  const routesSrc = sourceFile(srcDir, 'server/routes.zig');
  const start = routesSrc.indexOf('pub const endpoints = [_]Endpoint{');
  const end = routesSrc.indexOf('\n};', start);
  const testAt = routesSrc.indexOf('\ntest "');
  const code = testAt > 0 ? routesSrc.slice(0, testAt) : routesSrc;
  const outsideTable = (start >= 0 && end > start ? code.slice(0, start) + code.slice(end) : code)
    .split('\n').filter((l) => !l.trim().startsWith('//')).join('\n');
  for (const m of outsideTable.matchAll(/"(\/[a-z0-9_/{}-]+)"/g)) {
    fails.push(`routes.zig hardcodes ${m[1]} outside the endpoint table (dispatch must use the shared table)`);
  }
  for (const [p, files] of discovered) {
    if (!tablePaths.has(p)) fails.push(`route ${p} dispatched in ${files.join(', ')} is missing from routes.zig endpoints`);
    if (md.indexOf(`\`${p}\``) < 0) fails.push(`route ${p} (${files.join(', ')}) is missing from generated docs/api-reference.md`);
    if (!Object.prototype.hasOwnProperty.call(openapiPaths, p)) fails.push(`route ${p} (${files.join(', ')}) is missing from generated docs/openapi.json`);
  }
  if (fails.length === 0) passes.push(`dispatch routes (${discovered.size} paths from anthropic/tokens/responses) all appear in the endpoint table and generated docs`);
  return { fails, passes };
}

function auditFlagsInDocs(flags, md) {
  const fails = [];
  const native = flags.filter((f) => f.native);
  for (const f of flags) {
    if (md.indexOf(`\`${f.name}\``) < 0) {
      fails.push(`cli.zig flag ${f.name}${f.native ? ' (capabilities --json serve.flags)' : ' (Python-only)'} is missing from generated docs/api-reference.md`);
    }
  }
  const passes = [];
  if (fails.length === 0) passes.push(`all ${flags.length} cli.zig flags (${native.length} native, the capabilities --json serve.flags set) appear in generated docs/api-reference.md`);
  return { fails, passes };
}

// CLI subcommand options that are not `serve` flags (e.g. `tensorfold-native capabilities --json`).
const NON_SERVE_FLAGS = new Set(['--json', '--help']);

function scanServeFlagsInDoc(fileLabel, text, knownFlags) {
  const known = new Set(knownFlags.map((f) => f.name));
  const unknown = [];
  const isKnown = (flag) => known.has(flag) || NON_SERVE_FLAGS.has(flag);
  const lines = text.split(/\r?\n/);
  let inFence = false;
  let fenceServe = false;
  let sectionHeading = '';
  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i];
    if (/^\s*```/.test(line)) {
      if (!inFence) { inFence = true; fenceServe = false; } else { inFence = false; fenceServe = false; }
      continue;
    }
    if (inFence) {
      if (/\btensorfold(?:-native)?\s+serve\b/.test(line)) fenceServe = true;
      if (fenceServe) for (const m of line.matchAll(/(--[a-z][a-z0-9-]*)/g)) if (!isKnown(m[1])) unknown.push({ file: fileLabel, line: i + 1, flag: m[1] });
      continue;
    }
    const heading = line.match(/^\s*#{1,6}\s+(.*)$/);
    if (heading) { sectionHeading = heading[1]; continue; }
    const inlineServe = /\btensorfold(?:-native)?\s+serve\b/.test(line);
    const flagSection = /serve flags|cli flags|capacity discovery|thinking control|budget preflight|能力发现|思考控制|预算预检|服务端参数/i.test(sectionHeading);
    if (inlineServe || flagSection) for (const m of line.matchAll(/(--[a-z][a-z0-9-]*)/g)) if (!isKnown(m[1])) unknown.push({ file: fileLabel, line: i + 1, flag: m[1] });
  }
  return unknown;
}

function auditDocsFlags(flags) {
  const fails = [];
  const warns = [];
  const passes = [];
  const files = [README_TARGET, HANDBOOK_TARGET].filter((p) => insideRoot(WORKSPACE_DIR, p));
  const present = [];
  for (const file of files) {
    if (!fileExists(file)) continue;
    present.push(file);
    const unknown = scanServeFlagsInDoc(path.basename(file), readText(file), flags);
    const seen = new Set();
    for (const u of unknown) {
      if (seen.has(u.flag)) continue;
      seen.add(u.flag);
      fails.push(`${u.file}:${u.line} mentions ${u.flag}, which is not in cli.zig's flag table`);
    }
  }
  if (present.length === 0) warns.push('no README or 1214 handbook found to audit serve flags against');
  if (fails.length === 0 && present.length > 0) passes.push(`every serve --flag mentioned in ${present.map((f) => path.basename(f)).join(', ')} exists in cli.zig's flag table`);
  return { fails, warns, passes };
}

function firstDiffLine(a, b) {
  const al = a.split('\n');
  const bl = b.split('\n');
  const n = Math.max(al.length, bl.length);
  for (let i = 0; i < n; i += 1) {
    if (al[i] !== bl[i]) return i + 1;
  }
  return 0;
}

function backupAndWrite(docsRoot, target, body) {
  if (!insideRoot(docsRoot, target)) throw new Error('refusing to write outside the docs directory');
  let backup = '';
  if (fileExists(target)) {
    const old = readText(target);
    if (old !== body) {
      backup = target + `.bak.${new Date().toISOString().replace(/[:.]/g, '-')}`;
      if (!insideRoot(docsRoot, backup)) throw new Error('refusing to back up outside the docs directory');
      fs.copyFileSync(target, backup);
      console.log(`PASS gen-api-docs: backed up ${path.basename(target)} -> ${path.basename(backup)}`);
    }
  }
  try {
    fs.writeFileSync(target, body, 'utf8');
  } catch (e) {
    if (backup) fs.copyFileSync(backup, target);
    throw e;
  }
  console.log(`PASS gen-api-docs: wrote ${target.slice(STAGING_DIR.length + 1)} (${body.length} bytes)`);
}

function main() {
  let opts;
  try { opts = parseArgs(process.argv.slice(2)); } catch (e) { console.log(`FAIL gen-api-docs: ${e.message}`); process.exit(EXIT_FAIL); }
  if (opts.selfTest) process.exit(selfTest());
  const srcDir = findSrc();
  if (!srcDir) {
    console.log('FAIL gen-api-docs: zig src not found (expected .probe/route-a/patched/zig/src or /root/upgrade-1214/route-a/tensorfold/zig/src)');
    process.exit(EXIT_FAIL);
  }
  let generated;
  try { generated = generate(srcDir); } catch (e) { console.log(`FAIL gen-api-docs: ${e.message}`); process.exit(EXIT_FAIL); }

  if (!opts.check) {
    try {
      fs.mkdirSync(DOCS_DIR, { recursive: true });
      const docsRoot = path.resolve(DOCS_DIR);
      backupAndWrite(docsRoot, MD_TARGET, generated.md);
      backupAndWrite(docsRoot, OPENAPI_TARGET, generated.openapi);
      console.log(`PASS gen-api-docs: ${generated.endpoints.length} endpoints, ${generated.flags.length} flags, version ${generated.version}`);
      process.exit(EXIT_PASS);
    } catch (e) {
      console.log(`FAIL gen-api-docs: write failed: ${e.message}`);
      process.exit(EXIT_FAIL);
    }
  }

  let fails = [];
  let warns = [];
  const passes = [];
  const docsRoot = path.resolve(DOCS_DIR);
  const openapiPaths = JSON.parse(generated.openapi).paths;

  for (const pair of [[MD_TARGET, generated.md, 'api-reference.md'], [OPENAPI_TARGET, generated.openapi, 'openapi.json']]) {
    const target = pair[0];
    const expected = pair[1];
    const label = pair[2];
    if (!insideRoot(docsRoot, path.resolve(target))) {
      fails.push(`docs/${label} resolves outside the docs directory`);
      continue;
    }
    if (!fileExists(target)) {
      fails.push(`docs/${label} is missing (run node tools/gen-api-docs.js)`);
      continue;
    }
    const actual = readText(target);
    if (actual !== expected) {
      fails.push(`docs/${label} is stale at line ${firstDiffLine(expected, actual)} (run node tools/gen-api-docs.js)`);
    } else {
      passes.push(`docs/${label} matches the generated content`);
    }
  }

  const routesAudit = auditRoutes(srcDir, generated.endpoints, generated.md, openapiPaths);
  const capAudit = parseCapabilityConstants(srcDir);
  const gatedProbe = [['/dashboard', true], ['/stats', true], ['/v1/models', true], ['/health', false], ['/metrics', true]];
  const gatedBad = gatedProbe.filter(([p, want]) => gatedPath(p, capAudit) !== want).map(([p]) => p);
  if (gatedBad.length > 0) fails.push(`generated auth.gated table disagrees with auth.zig for: ${gatedBad.join(', ')}`);
  routesAudit.passes.push(`server constants parsed (body_limit=${capAudit.bodyLimit}, responses_store=${capAudit.responsesEntries}/${capAudit.responsesMaxBytes}, matrix=${capAudit.matrix.window}/${capAudit.matrix.pool}/${capAudit.matrix.lanes}/${capAudit.matrix.defaultMax}, gated paths=${capAudit.gatedPaths.length})`);
  fails = fails.concat(routesAudit.fails);
  passes.push(...routesAudit.passes);

  const flagsAudit = auditFlagsInDocs(generated.flags, generated.md);
  fails = fails.concat(flagsAudit.fails);
  passes.push(...flagsAudit.passes);

  const docsFlags = auditDocsFlags(generated.flags);
  fails = fails.concat(docsFlags.fails);
  warns = warns.concat(docsFlags.warns);
  passes.push(...docsFlags.passes);

  const clientDoc = path.join(DOCS_DIR, 'client-integration.md');
  if (!fileExists(clientDoc)) {
    fails.push('docs/client-integration.md is missing');
  } else {
    const clientText = readText(clientDoc);
    const missingPaths = generated.endpoints.map((e) => e.path).filter((p) => !clientText.includes(p));
    if (missingPaths.length > 0) {
      fails.push(`docs/client-integration.md is missing endpoint paths: ${missingPaths.slice(0, 6).join(', ')}`);
    } else {
      passes.push(`docs/client-integration.md mentions all ${generated.endpoints.length} endpoint paths`);
    }
  }

  for (const p of passes) console.log(`PASS gen-api-docs: ${p}`);
  for (const w of warns) console.log(`WARN gen-api-docs: ${w}`);
  for (const f of fails) console.log(`FAIL gen-api-docs: ${f}`);
  if (fails.length > 0) {
    console.log(`FAIL gen-api-docs: ${fails.length} failure(s), ${warns.length} warning(s)`);
    process.exit(EXIT_FAIL);
  }
  if (warns.length > 0) {
    console.log(`WARN gen-api-docs: ${warns.length} warning(s), 0 failures`);
    process.exit(EXIT_WARN);
  }
  console.log(`PASS gen-api-docs: ${passes.length} checks passed (docs fresh, routes covered, flags documented)`);
  process.exit(EXIT_PASS);
}

main();
