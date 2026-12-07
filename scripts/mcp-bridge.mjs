#!/usr/bin/env node
// wecom-bot-bridge MCP stdio 桥（零依赖）。
//
// 给每个 Orca Bot 注册一次：
//   orca bot tools add "node ~/.orca-wecom-bot-bridge/mcp-bridge.mjs" --name wecom-bridge --bot <BotName>
//
// 每次工具调用都会重新读取 ~/.orca-wecom-bot-bridge/runtime.json（可用 ORCA_WECOM_BRIDGE_RUNTIME 覆盖），
// 因此插件 worker 重启、端口变化、插件升级换目录，Bot 侧配置都不用改。
//
// 工具：
//   wecom_bridge_report_progress(request_id, text, stage?)  → POST /callback/progress
//   wecom_bridge_complete(request_id, answer)               → POST /callback/complete
//   wecom_bridge_fail(request_id, error)                    → POST /callback/fail

import { readFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';

const VERSION = '0.1.0';
const RUNTIME_PATH =
  process.env.ORCA_WECOM_BRIDGE_RUNTIME ||
  join(process.env.HOME || homedir(), '.orca-wecom-bot-bridge', 'runtime.json');

const REQUEST_ID_DESC =
  '来自企业微信桥接插件事件负载里的不透明 request_id（回传凭据，原样传回，不要修改）。';

const TOOLS = [
  {
    name: 'wecom_bridge_report_progress',
    description:
      '把处理进度回传到企业微信（阶段标签可选）。同一请求最多每 20 秒推一条；未开启 pushProgress 时只记录在 Orca 面板日志里。',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        text: { type: 'string', description: '简短进度说明，会以「⏳ <text>」推送到企微。' },
        stage: { type: 'string', description: '可选阶段标签，例如「分析中」「跑测试」。' },
      },
      required: ['request_id', 'text'],
    },
  },
  {
    name: 'wecom_bridge_complete',
    description:
      '把最终 Markdown 答复发回企业微信里发起这条请求的会话。每条请求必须调用一次；超长内容会自动分段。',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        answer: { type: 'string', description: '最终答案（Markdown）。' },
      },
      required: ['request_id', 'answer'],
    },
  },
  {
    name: 'wecom_bridge_fail',
    description: '把失败原因回传到企业微信（「❌ 处理失败：<error>」），并结束这条请求。',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        error: { type: 'string', description: '给用户看的失败原因（不要包含密钥或内部路径）。' },
      },
      required: ['request_id', 'error'],
    },
  },
];

const ROUTE_BY_TOOL = {
  wecom_bridge_report_progress: '/callback/progress',
  wecom_bridge_complete: '/callback/complete',
  wecom_bridge_fail: '/callback/fail',
};

function writeResponse(message) {
  process.stdout.write(`${JSON.stringify(message)}\n`);
}

function errText(err) {
  if (err && typeof err === 'object') {
    const cause = err.cause && err.cause.code ? ` (${err.cause.code})` : '';
    return `${err.message || err.code || 'unknown error'}${cause}`;
  }
  return String(err);
}

async function loadRuntime() {
  let raw;
  try {
    raw = await readFile(RUNTIME_PATH, 'utf8');
  } catch (err) {
    throw new Error(
      `Orca 插件 wecom-bot-bridge 的 worker 未运行，或运行时文件不存在（${RUNTIME_PATH}）。` +
        '请先在 Orca 里启用/重启该插件，再重试。原因：' + errText(err),
    );
  }
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error(`运行时文件格式异常（${RUNTIME_PATH}），请重启插件 worker 以重新生成。`);
  }
  if (!parsed || typeof parsed.callbackUrl !== 'string' || typeof parsed.token !== 'string') {
    throw new Error(`运行时文件缺少 callbackUrl 或 token（${RUNTIME_PATH}），请重启插件 worker。`);
  }
  return parsed;
}

function toolResult(text, isError = false) {
  return { isError, content: [{ type: 'text', text }] };
}

async function handleToolCall(toolName, args) {
  const route = ROUTE_BY_TOOL[toolName];
  if (!route) return toolResult(JSON.stringify({ ok: false, error: `Unknown tool: ${toolName}` }), true);
  const input = args && typeof args === 'object' ? args : {};
  if (typeof input.request_id !== 'string' || !input.request_id.trim()) {
    return toolResult(JSON.stringify({ ok: false, error: 'request_id is required' }), true);
  }

  let runtime;
  try {
    runtime = await loadRuntime();
  } catch (err) {
    return toolResult(JSON.stringify({ ok: false, error: errText(err) }), true);
  }

  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 20000);
  try {
    const res = await fetch(`${runtime.callbackUrl}${route}`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${runtime.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(input),
      signal: ctrl.signal,
    });
    const text = await res.text().catch(() => '');
    if (res.status === 404) {
      return toolResult(
        JSON.stringify({
          ok: false,
          error:
            'request_id 未知或已过期（可能已超时、已被回复，或插件重启过）。不要重试；如果还需要答复，请在 Orca 里继续处理。',
        }),
        true,
      );
    }
    if (res.status === 401) {
      return toolResult(
        JSON.stringify({ ok: false, error: '本地回调鉴权失败，请重启 Orca 插件 worker 后重试。' }),
        true,
      );
    }
    return toolResult(text || JSON.stringify({ ok: res.ok }), !res.ok);
  } catch (err) {
    const aborted = err && err.name === 'AbortError';
    return toolResult(
      JSON.stringify({
        ok: false,
        error: aborted
          ? '回调超时（20 秒），请稍后重试。'
          : `回调失败：${errText(err)}。请确认 Orca 插件 worker 正在运行。`,
      }),
      true,
    );
  } finally {
    clearTimeout(timer);
  }
}

async function handleMessage(msg) {
  if (!msg || typeof msg !== 'object') return;
  const { id, method, params } = msg;
  if (id === undefined) return; // notification，不需要回应

  if (method === 'initialize') {
    const requested = params && typeof params.protocolVersion === 'string' ? params.protocolVersion : '2024-11-05';
    writeResponse({
      jsonrpc: '2.0',
      id,
      result: {
        protocolVersion: requested,
        capabilities: { tools: {} },
        serverInfo: { name: 'orca-wecom-bot-bridge-stdio', version: VERSION },
      },
    });
    return;
  }
  if (method === 'ping') {
    writeResponse({ jsonrpc: '2.0', id, result: {} });
    return;
  }
  if (method === 'tools/list') {
    writeResponse({ jsonrpc: '2.0', id, result: { tools: TOOLS } });
    return;
  }
  if (method === 'tools/call') {
    const toolName = params && typeof params.name === 'string' ? params.name : '';
    const toolArgs = params && typeof params.arguments === 'object' && params.arguments ? params.arguments : {};
    const result = await handleToolCall(toolName, toolArgs);
    writeResponse({ jsonrpc: '2.0', id, result });
    return;
  }
  writeResponse({ jsonrpc: '2.0', id, error: { code: -32601, message: `Method not found: ${String(method)}` } });
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on('line', (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  let parsed;
  try { parsed = JSON.parse(trimmed); } catch { return; }
  Promise.resolve(handleMessage(parsed)).catch((err) => {
    if (parsed && parsed.id !== undefined) {
      writeResponse({ jsonrpc: '2.0', id: parsed.id, error: { code: -32603, message: errText(err) } });
    }
  });
});
