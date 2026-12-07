#!/usr/bin/env node
// 自测：不联网、不依赖 Orca、不用真实凭证。
// 跑法：node tools/selftest.mjs
//
// 覆盖：
//   1) FIFO 队列与在途并发=1      2) 队列位置回执文案
//   3) request_id 路由与幂等 complete   4) 超时出队
//   5) webhook 重试分类           6) 群 aibotid 防串线
//   7) 文本截断/分段              8) QR 响应解析
//   9) 消息去重                   10) 面板/日志脱敏
// 另含：MCP stdio 协议、本地回调鉴权、连接鉴权帧、插件重启恢复、QR 生成器结构。

import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { promises as fs } from 'node:fs';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.dirname(__dirname);

// 沙盒 HOME：绝不碰真实 ~/.orca-wecom-bot-bridge
const SANDBOX = await fs.mkdtemp(path.join(os.tmpdir(), 'wecom-bot-bridge-selftest-'));
process.env.ORCA_WECOM_BRIDGE_HOME = SANDBOX;

const main = await import('../main.mjs');
const util = await import('../lib/util.mjs');
const queueMod = await import('../lib/queue.mjs');
const webhookMod = await import('../lib/webhook.mjs');
const qrMod = await import('../lib/qr.mjs');
const qrcodeMod = await import('../lib/qrcode.mjs');
const connMod = await import('../lib/connections.mjs');
const runtimeMod = await import('../lib/runtime.mjs');
const logMod = await import('../lib/log.mjs');
const cbMod = await import('../lib/callback-server.mjs');

let pass = 0;
let fail = 0;
const failures = [];

function eq(name, actual, expected) {
  const a = JSON.stringify(actual);
  const e = JSON.stringify(expected);
  if (a === e) { pass++; console.log(`  ok   ${name}`); }
  else { fail++; failures.push(name); console.log(`  FAIL ${name}\n       got  ${a}\n       want ${e}`); }
}
function ok(name, cond, detail = '') {
  if (cond) { pass++; console.log(`  ok   ${name}`); }
  else { fail++; failures.push(name); console.log(`  FAIL ${name}${detail ? `\n       ${detail}` : ''}`); }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 3000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() - t0 > timeoutMs) return null;
    await sleep(10);
  }
}

// ---------------------------------------------------------------------------
// 假宿主：storage / secrets / settings / panels / commands / log
// ---------------------------------------------------------------------------

function fakeOrca(settings = {}) {
  const store = new Map();
  const secrets = new Map();
  const posted = [];
  const handles = new Map();
  const commands = new Map();
  const hostCalls = [];
  return {
    store, secrets, posted, handles, commands, hostCalls,
    orca: {
      log() {},
      api: { major: 1, minor: 4 },
      storage: {
        async get(k) { return store.has(k) ? JSON.parse(store.get(k)) : null; },
        async set(k, v) { store.set(k, JSON.stringify(v)); },
        async delete(k) { store.delete(k); },
      },
      secrets: {
        async get(k) { return secrets.has(k) ? secrets.get(k) : null; },
        async set(k, v) { secrets.set(k, String(v)); },
        async delete(k) { secrets.delete(k); },
        async protection() { return 'os-keyring'; },
      },
      settings: {
        async get(k) {
          if (k === undefined) return { ...settings };
          return settings[k];
        },
        async set(k, v) { settings[k] = v; },
      },
      panels: {
        handle(name, fn) { handles.set(name, fn); },
        post(event, payload) { posted.push({ event, payload }); },
      },
      commands: { register(id, fn) { commands.set(id, fn); } },
      host: {
        has: () => true,
        async call(method, params) { hostCalls.push({ method, params }); return {}; },
      },
    },
  };
}

// 假 WS：记录发出的帧，可注入服务端推送
class FakeSocket {
  static instances = [];
  constructor() {
    this.sent = [];
    this.readyState = 1;
    this.onopen = null; this.onmessage = null; this.onclose = null; this.onerror = null;
    FakeSocket.instances.push(this);
    setTimeout(() => this.open(), 0);
  }
  open() { this.onopen && this.onopen({}); }
  send(data) { this.sent.push(JSON.parse(data)); }
  close(code = 1000) { this.readyState = 3; this.onclose && this.onclose({ code }); }
  serverPush(frame) { this.onmessage && this.onmessage({ data: JSON.stringify(frame) }); }
  /** 模拟认证成功：回一条无 cmd、req_id 前缀 aibot_subscribe 的帧 */
  ackAuth(errcode = 0, errmsg = 'ok') {
    const sub = this.sent.find((f) => f.cmd === 'aibot_subscribe');
    if (!sub) return false;
    this.serverPush({ headers: { req_id: sub.headers.req_id }, errcode, errmsg });
    return true;
  }
  /** 模拟某条请求的回执（无 cmd） */
  ackReqId(reqId, errcode = 0) {
    this.serverPush({ headers: { req_id: reqId }, errcode, errmsg: 'ok' });
  }
}

function fakeTimers() {
  const intervals = new Set();
  return {
    setTimeout: (fn, ms) => { const t = setTimeout(fn, ms); return t; },
    clearTimeout: (t) => clearTimeout(t),
    setInterval: (fn, ms) => { const t = setInterval(fn, ms); intervals.add(t); return t; },
    clearInterval: (t) => { intervals.delete(t); clearInterval(t); },
  };
}

/** 构造一个测试用 Bridge：一个连接（meta 已就绪），假 WS、假 fetch。 */
async function makeBridge({ settings = {}, fetchImpl, responseDelay = 0, slow = false } = {}) {
  FakeSocket.instances.length = 0; // 每个用例从干净的假 WS 池开始
  const host = fakeOrca(settings);
  const fetches = [];
  const defaultFetch = async (url, init) => {
    fetches.push({ url, init, body: init && init.body ? JSON.parse(init.body) : null });
    if (responseDelay) await sleep(responseDelay);
    return { status: 200, ok: true, async text() { return 'ok'; } };
  };
  const bridge = new main.Bridge({
    orca: host.orca,
    fetchImpl: fetchImpl ?? defaultFetch,
    SocketImpl: FakeSocket,
    timers: fakeTimers(),
    qr: {
      requestQrCode: async () => ({ ok: true, scode: 'sc_test', authUrl: 'https://work.weixin.qq.com/ai/qc/gen?source=wecom_cli_external&scode=sc_test' }),
      pollQrCode: async () => ({ status: 'init', kind: 'init' }),
    },
  });
  const realStart = bridge.start.bind(bridge);
  bridge.start = async () => {
    // slow=true 时先不要自动连接，让用例自己控制 socket 生命周期
    if (slow) return;
    return realStart();
  };
  await bridge.start();
  const { meta, secret, webhookUrl } = main.normalizeConnectionMeta({
    name: '研发助手', botId: 'bot-AAAA-1111-2222', botName: 'Coder', secret: 'S3CRET-demo-value-0001', webhookUrl: 'https://orca.example.test/hooks/abc/def',
  }, { isNew: true });
  const r = await bridge.createConnection({ name: '研发助手', botId: 'bot-AAAA-1111-2222', botName: 'Coder', secret: 'S3CRET-demo-value-0001', webhookUrl: 'https://orca.example.test/hooks/abc/def' });
  return { bridge, host, fetches, id: r.id, meta };
}

/** 从 FakeSocket 池里挑出属于某个连接的 socket（按 aibot_subscribe 的 bot_id 认领）。 */
async function findSocketFor(bridge, id) {
  const rt = bridge.conns.get(id);
  return waitFor(() => FakeSocket.instances.find((s) => {
    const sub = s.sent.find((f) => f.cmd === 'aibot_subscribe');
    return sub && sub.body.bot_id === rt?.meta?.botId && s.owner !== 'taken';
  }), 3000);
}

/** 完成鉴权并等连接进入 online。 */
async function connectSocket(bridge, id) {
  await bridge.connect(id);
  const sock = await findSocketFor(bridge, id);
  if (!sock) throw new Error('no socket');
  sock.owner = 'taken';
  sock.ackAuth(0);
  const online = await waitFor(() => bridge.conns.get(id)?.conn?.online, 2000);
  if (!online) throw new Error('connection did not become online');
  return sock;
}

function msgFrame({ msgid, chattype = 'single', chatid = '', userid = 'zhangsan', text = '你好', aibotid = '', reqId, msgtype = 'text' }) {
  const body = { msgid, msgtype, from: { userid, name: '张三' }, text: { content: text } };
  if (chattype === 'group') { body.chattype = 'group'; body.chatid = chatid || 'chat-1'; }
  if (aibotid) body.aibotid = aibotid;
  return { cmd: 'aibot_msg_callback', headers: { req_id: reqId || `cb_${msgid}` }, body };
}

const replies = (sock) => sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').map((f) => f.body.stream.content);
const pushes = (sock) => sock.sent.filter((f) => f.cmd === 'aibot_send_msg').map((f) => f.body.markdown.content);
/** 让假 WS 对客户端发出的每个请求自动回执（模拟服务端）。 */
function autoAck(sock) {
  const orig = sock.send.bind(sock);
  sock.send = (data) => {
    orig(data);
    const frame = JSON.parse(data);
    if (frame.cmd && frame.cmd !== 'aibot_subscribe' && frame.cmd !== 'ping' && frame.cmd !== 'pong') {
      setTimeout(() => sock.ackReqId(frame.headers.req_id), 0);
    }
  };
  return sock;
}

// ===========================================================================
// 1) FIFO 队列与在途并发 = 1
// ===========================================================================
console.log('\n[1] FIFO 队列与在途并发');
{
  let n = 0;
  const q = new queueMod.Queue({ connectionId: 'c1', concurrency: 1, newId: () => `req_${++n}` });
  const base = { chatKey: 'single:u1', chatType: 'single', senderId: 'u1', senderName: '张三', text: 'x' };
  const a = q.enqueue({ ...base, text: 'A' });
  const b = q.enqueue({ ...base, text: 'B' });
  const c = q.enqueue({ ...base, text: 'C' });
  eq('入队顺序 request_id', q.items.map((i) => i.request_id), ['req_1', 'req_2', 'req_3']);
  eq('首条入队时队列空、可立即派发', a.hasRoom, true);
  eq('第二、三条 hasRoom=false', [b.hasRoom, c.hasRoom], [false, false]);
  const take1 = q.takeDispatchable();
  eq('并发=1 时只取一条', take1.map((i) => i.text), ['A']);
  q.markDispatching('req_1');
  eq('在途=1 时不再派发', q.takeDispatchable().length, 0);
  q.markDispatched('req_1');
  eq('dispatched 仍算在途', q.inflightCount, 1);
  q.remove('req_1');
  eq('完成一条后取下一条（FIFO B）', q.takeDispatchable().map((i) => i.text), ['B']);
  const q2 = new queueMod.Queue({ connectionId: 'c2', concurrency: 2, newId: () => `x_${++n}` });
  q2.enqueue({ ...base, text: 'A' }); q2.enqueue({ ...base, text: 'B' }); q2.enqueue({ ...base, text: 'C' });
  eq('并发=2 时取两条', q2.takeDispatchable().map((i) => i.text), ['A', 'B']);
}

// ===========================================================================
// 2) 队列位置回执文案
// ===========================================================================
console.log('\n[2] 回执文案');
eq('队列空 → 正在处理', main.receiptText(0), '已收到，正在处理…');
eq('前面 2 条 → 排队文案', main.receiptText(2), '已收到，正在排队（前面还有 2 条）…');
{
  const { bridge, id } = await makeBridge({
    fetchImpl: async () => { await sleep(60); return { status: 200, ok: true, async text() { return 'ok'; } }; },
    slow: true,
  });
  const sock = await connectSocket(bridge, id);
  sock.serverPush(msgFrame({ msgid: 'm1', text: '第一条' }));
  sock.serverPush(msgFrame({ msgid: 'm2', text: '第二条' }));
  await waitFor(() => replies(sock).length >= 2);
  const r = replies(sock);
  eq('第一条立即回「正在处理」', r[0], '已收到，正在处理…');
  eq('第二条回「排队 1 条」', r[1], '已收到，正在排队（前面还有 1 条）…');
  await bridge.stop();
}

// ===========================================================================
// 3) request_id 路由与幂等 complete
// ===========================================================================
console.log('\n[3] request_id 路由 + 幂等 complete');
{
  const { bridge, fetches, id } = await makeBridge();
  const sock = await connectSocket(bridge, id);
  sock.serverPush(msgFrame({ msgid: 'r1', text: '算一下 1+1' }));
  const item = await waitFor(() => bridge.conns.get(id).queue.items.find((i) => i.state === 'dispatched'), 5000);
  ok('派发后进入 dispatched', Boolean(item), JSON.stringify(bridge.conns.get(id).queue.items));
  await waitFor(() => fetches.length > 0);
  const payload = fetches[0].body;
  eq('webhook payload 字段齐全', Object.keys(payload).sort(), ['bot_label', 'chat_key', 'chat_type', 'connection_id', 'received_at', 'request_id', 'sender_id', 'sender_name', 'text']);
  eq('payload.request_id 与队列一致', payload.request_id, item.request_id);
  ok('request_id 形如 req_<uuid>', /^req_[0-9a-f-]{36}$/.test(payload.request_id), payload.request_id);
  eq('Content-Type=json', fetches[0].init.headers['Content-Type'], 'application/json');

  const r1 = await bridge.onComplete({ request_id: item.request_id, answer: '答案是 **2**' });
  eq('complete 返回 ok', r1.ok, true);
  const sent = pushes(sock);
  ok('结果回传到原会话（chatid=userid）', sock.sent.some((f) => f.cmd === 'aibot_send_msg' && f.body.chatid === 'zhangsan'));
  eq('回传内容', sent[0], '答案是 **2**');
  const r2 = await bridge.onComplete({ request_id: item.request_id, answer: '答案是 **2**' });
  eq('重复 complete 幂等返回 ok', r2.ok, true);
  eq('重复 complete 不再发消息', pushes(sock).length, 1);
  eq('队列已清空', bridge.conns.get(id).queue.items.length, 0);

  const unknown = await bridge.onComplete({ request_id: 'req_unknown', answer: 'x' });
  eq('未知 request_id 返回 ok+duplicate（HTTP 层仍 200）', [unknown.ok, unknown.extra && unknown.extra.duplicate], [true, true]);
  const unknownProgress = await bridge.onProgress({ request_id: 'req_unknown', text: 'x' });
  eq('未知 request_id 的 progress → 404 语义', [unknownProgress.ok, unknownProgress.status, unknownProgress.error], [false, 404, 'unknown or expired request_id']);
  await bridge.stop();
}

// ===========================================================================
// 4) 超时出队
// ===========================================================================
console.log('\n[4] 超时出队');
{
  const nowRef = { t: 1_000_000 };
  const q = new queueMod.Queue({ connectionId: 'c', concurrency: 1, now: () => nowRef.t });
  const rid = q.enqueue({ chatKey: 'single:u', chatType: 'single', text: 'x' }).item.request_id;
  q.markDispatching(rid);
  q.markDispatched(rid);
  eq('未超时', q.expired(900_000).length, 0);
  nowRef.t += 900_001;
  eq('超时命中', q.expired(900_000).map((i) => i.request_id), [rid]);

  const { bridge, id } = await makeBridge({ settings: { requestTimeoutSec: 60 } });
  const sock = await connectSocket(bridge, id);
  sock.serverPush(msgFrame({ msgid: 't1', text: '慢任务' }));
  await waitFor(() => bridge.conns.get(id).queue.items.find((i) => i.state === 'dispatched'));
  // 把派发时间推到过去
  const it = bridge.conns.get(id).queue.items.find((i) => i.state === 'dispatched');
  it.dispatched_at = Date.now() - 61_000;
  await bridge.sweep();
  await waitFor(() => pushes(sock).length >= 1);
  eq('超时回「⏱️ 处理超时，请重试」', pushes(sock)[0], '⏱️ 处理超时，请重试');
  eq('超时后出队', bridge.conns.get(id).queue.items.length, 0);
  const late = await bridge.onComplete({ request_id: it.request_id, answer: '迟到的答案' });
  eq('超时后的 complete 不会重复发', [late.ok, pushes(sock).length], [true, 1]);
  await bridge.stop();
}

// ===========================================================================
// 5) webhook 重试分类
// ===========================================================================
console.log('\n[5] webhook 重试分类');
eq('408 可重试', webhookMod.isRetryableStatus(408), true);
eq('429 可重试', webhookMod.isRetryableStatus(429), true);
eq('503 可重试', webhookMod.isRetryableStatus(503), true);
eq('404 不重试', webhookMod.isRetryableStatus(404), false);
eq('200 不算错误', webhookMod.isRetryableStatus(200), false);
{
  let calls = 0;
  const r = await webhookMod.postToBotWebhook('https://x.test/hook', { a: 1 }, {
    retryDelays: [0, 0, 0],
    fetchImpl: async () => { calls++; return { status: 503, ok: false, async text() { return 'busy'; } }; },
  });
  eq('5xx 重试 3 次后失败', [calls, r.ok, r.retryable, r.attempts], [3, false, true, 3]);
  calls = 0;
  const r2 = await webhookMod.postToBotWebhook('https://x.test/hook', {}, {
    retryDelays: [0, 0, 0],
    fetchImpl: async () => { calls++; return { status: 404, ok: false, async text() { return 'no automation'; } }; },
  });
  eq('404 只尝试 1 次', [calls, r2.ok, r2.retryable], [1, false, false]);
  calls = 0;
  const r3 = await webhookMod.postToBotWebhook('https://x.test/hook', {}, {
    retryDelays: [0, 0, 0],
    fetchImpl: async () => { calls++; if (calls < 3) throw Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' }); return { status: 200, ok: true, async text() { return 'ok'; } }; },
  });
  eq('网络错误重试后成功', [calls, r3.ok], [3, true]);
  eq('错误文案脱敏（无 URL）', /x\.test/.test(JSON.stringify(r3)), false);
  const r4 = await webhookMod.postToBotWebhook('', {}, { fetchImpl: async () => ({ status: 200 }) });
  eq('空 URL 直接失败且不重试', [r4.ok, r4.attempts], [false, 0]);
  const r5 = await webhookMod.postToBotWebhook('https://x.test/hook', {}, {
    retryDelays: [0],
    fetchImpl: async () => { const e = new Error('The operation was aborted'); e.name = 'AbortError'; throw e; },
  });
  eq('超时归为可重试异步错误', [r5.retryable, /超时/.test(r5.error)], [true, true]);
}
{
  const { bridge, id } = await makeBridge({
    fetchImpl: async () => ({ status: 502, ok: false, async text() { return 'bad gateway'; } }),
  });
  const sock = await connectSocket(bridge, id);
  sock.serverPush(msgFrame({ msgid: 'w1', text: 'hi' }));
  await waitFor(() => pushes(sock).length >= 1, 8000);
  ok('三次失败后回「⚠️ 无法把消息交给 Orca Bot」', String(pushes(sock)[0] || '').startsWith('⚠️ 无法把消息交给 Orca Bot：'), pushes(sock)[0]);
  eq('失败项出队', bridge.conns.get(id).queue.items.length, 0);
  await bridge.stop();
}

// ===========================================================================
// 6) 群 aibotid 防串线
// ===========================================================================
console.log('\n[6] 群 aibotid 防串线');
eq('单聊恒为 ok', main.checkGroupOwnership({ chatKey: 'single:u1', body: { aibotid: 'other' }, botId: 'mine' }), 'ok');
eq('群 chatid 一致 → ok', main.checkGroupOwnership({ chatKey: 'group:g1', body: { aibotid: 'mine' }, botId: 'mine' }), 'ok');
eq('群 chatid 不一致 → mismatch', main.checkGroupOwnership({ chatKey: 'group:g1', body: { aibotid: 'other' }, botId: 'mine' }), 'mismatch');
eq('群缺 aibotid → missing（兼容放行）', main.checkGroupOwnership({ chatKey: 'group:g1', body: {}, botId: 'mine' }), 'missing');
eq('chatKey 单聊', main.chatKeyOf({ chattype: 'single', from: { userid: 'zhangsan' } }), 'single:zhangsan');
eq('chatKey 群聊', main.chatKeyOf({ chattype: 'group', chatid: 'chat-9' }), 'group:chat-9');
eq('chatIdOf', [main.chatIdOf('group:chat-9'), main.chatIdOf('single:zhangsan')], ['chat-9', 'zhangsan']);
{
  const { bridge, fetches, id } = await makeBridge();
  const sock = await connectSocket(bridge, id);
  sock.serverPush(msgFrame({ msgid: 'g1', chattype: 'group', chatid: 'chat-1', userid: 'lisi', text: '串线测试', aibotid: 'bot-SOMEONE-ELSE' }));
  await sleep(80);
  eq('aibotid 不一致：不派发、不回执', [fetches.length, replies(sock).length], [0, 0]);
  sock.serverPush(msgFrame({ msgid: 'g2', chattype: 'group', chatid: 'chat-1', userid: 'lisi', text: '本群正常消息', aibotid: 'bot-AAAA-1111-2222' }));
  await waitFor(() => fetches.length >= 1);
  eq('aibotid 一致：正常派发', fetches[0].body.chat_type, 'group');
  eq('群聊 chat_key', fetches[0].body.chat_key, 'group:chat-1');
  await bridge.stop();
}

// ===========================================================================
// 7) 文本截断/分段
// ===========================================================================
console.log('\n[7] 文本分段');
eq('空文本 → 空数组', util.splitText('   '), []);
eq('短文本原样', util.splitText('hello'), ['hello']);
{
  const long = Array.from({ length: 400 }, (_, i) => `第${i}行内容`).join('\n'); // ~3000 字符
  eq('3000 字符不分段', util.splitText(long).length, 1);
  const huge = Array.from({ length: 3000 }, (_, i) => `line-${i}-${'x'.repeat(40)}`).join('\n');
  const segs = util.splitText(huge);
  ok('超长文本分段 ≤5 段', segs.length <= 5 && segs.length > 1, `segs=${segs.length}`);
  ok('每段 ≤4000 字符', segs.every((s) => s.length <= 4000), JSON.stringify(segs.map((s) => s.length)));
  ok('每段含 (i/n) 标记', segs.every((s, i) => s.includes(`(${i + 1}/${segs.length})`)), segs.map((s) => s.slice(-16)).join(' | '));
  ok('末尾提示已截断', /内容过长已截断/.test(segs[segs.length - 1]));
  ok('每段仍 ≤4000', segs.every((s) => s.length <= 4000), JSON.stringify(segs.map((s) => s.length)));
  const single = util.splitText('a'.repeat(9000), { maxLen: 4000, maxSegments: 5 });
  eq('无换行硬切也是 5 段', single.length, 3);
}
{
  const { bridge, id } = await makeBridge();
  const sock = autoAck(await connectSocket(bridge, id));
  sock.serverPush(msgFrame({ msgid: 's1', text: '要长答案' }));
  const item = await waitFor(() => bridge.conns.get(id).queue.items.find((i) => i.state === 'dispatched'), 5000);
  const answer = Array.from({ length: 2000 }, (_, i) => `- 第 ${i} 条结论`).join('\n');
  await bridge.onComplete({ request_id: item.request_id, answer });
  const sent = pushes(sock);
  ok('长答案分成多条顺序发送', sent.length > 1, `n=${sent.length}`);
  ok('每条 ≤4000', sent.every((s) => s.length <= 4000), JSON.stringify(sent.map((s) => s.length)));
  ok('每条都以 (i/n) 结尾（最后一条再附截断提示）', sent.every((t, i) => {
    const idx = t.indexOf(`(${i + 1}/${sent.length})`);
    return idx >= 0 && (i === sent.length - 1 ? true : t.slice(idx + `(${i + 1}/${sent.length})`.length).trim() === '');
  }), JSON.stringify(sent.map((s) => s.slice(-24))));
  ok('首段按原文顺序', sent[0].includes('第 0 条结论'), sent[0].slice(0, 30));
  await bridge.stop();
}

// ===========================================================================
// 8) QR 响应解析
// ===========================================================================
console.log('\n[8] QR 响应解析');
eq('platCode darwin=1', qrMod.platCode('darwin'), 1);
eq('platCode win32=2', qrMod.platCode('win32'), 2);
eq('platCode linux=3', qrMod.platCode('linux'), 3);
eq('generate URL 参数', qrMod.generateUrl('darwin').includes('source=wecom_cli_external&plat=1'), true);
eq('generate 解析', qrMod.parseGenerateResponse({ data: { scode: 'sc1', auth_url: 'https://a/b' } }), { ok: true, scode: 'sc1', authUrl: 'https://a/b' });
eq('generate 结构异常', qrMod.parseGenerateResponse({ data: {} }).ok, false);
eq('query init', qrMod.parseQueryResponse({ data: { status: 'init' } }).kind, 'init');
eq('query success（大写）', qrMod.parseQueryResponse({ data: { status: 'SUCCESS', bot_info: { botid: 'b1', secret: 's1' } } }), { status: 'success', kind: 'success', botId: 'b1', secret: 's1' });
eq('query success 缺 secret', qrMod.parseQueryResponse({ data: { status: 'success', bot_info: { botid: 'b1' } } }).kind, 'error');
eq('query expire', qrMod.parseQueryResponse({ data: { status: 'Expire' } }).kind, 'expired');
eq('query cancel', qrMod.parseQueryResponse({ data: { status: 'cancel' } }).kind, 'cancel');
eq('query fail', qrMod.parseQueryResponse({ data: { status: 'fail' } }).kind, 'fail');
eq('query 未知状态当 init 继续轮询', qrMod.parseQueryResponse({ data: { status: 'waiting' } }).kind, 'init');
eq('query 空 data', qrMod.parseQueryResponse({}).kind, 'error');
{
  const svg = qrcodeMod.qrToSvg('https://work.weixin.qq.com/ai/qc/gen?source=wecom_cli_external&scode=abc');
  ok('本地生成 SVG 二维码', svg.startsWith('<svg') && svg.includes('<path'));
  const m = qrcodeMod.qrMatrix('https://work.weixin.qq.com/ai/qc/gen?source=wecom_cli_external&scode=abc');
  const n = m.length;
  let finderOk = true;
  for (let r = 0; r < 7; r++) for (let c = 0; c < 7; c++) {
    const want = (r === 0 || r === 6 || c === 0 || c === 6 || (r >= 2 && r <= 4 && c >= 2 && c <= 4)) ? 1 : 0;
    if (m[r][c] !== want) finderOk = false;
  }
  ok('二维码定位图案正确', finderOk);
  ok('矩阵尺寸是合法版本（21+4k）', (n - 21) % 4 === 0 && n >= 21, `n=${n}`);
  ok('不同内容矩阵不同', JSON.stringify(qrcodeMod.qrMatrix('x')) !== JSON.stringify(qrcodeMod.qrMatrix('y')));
  // 与上游 qrcode-generator（MIT）生成的基准矩阵逐位比对，确认编码/RSC/掩码正确
  const ref = JSON.parse(await fs.readFile(path.join(ROOT, 'tools', 'fixtures', 'qr-reference.json'), 'utf8'));
  const mine = qrcodeMod.qrMatrix(ref.url, ref.ecLevel);
  // fixture 是「每格一个字符 '0'/'1'」的直接矩阵
  const refMatrix = ref.rows.map((bits) => bits.split('').map(Number));
  eq('与上游基准矩阵完全一致', JSON.stringify(mine), JSON.stringify(refMatrix));
}

// ===========================================================================
// 9) 消息去重
// ===========================================================================
console.log('\n[9] 消息去重');
{
  const hostD = fakeOrca({});
  const d = new queueMod.Deduper(1000, () => 0);
  eq('首见放行', d.seenOnce('m1'), true);
  eq('重复拦截', d.seenOnce('m1'), false);
  eq('空 msgid 放行', d.seenOnce(''), true);
  const { bridge, host, fetches, id } = await makeBridge();
  const sock = await connectSocket(bridge, id);
  sock.serverPush(msgFrame({ msgid: 'dup-1' }));
  sock.serverPush(msgFrame({ msgid: 'dup-1' }));
  await waitFor(() => fetches.length >= 1);
  await sleep(60);
  eq('同 msgid 只派发一次', fetches.length, 1);
  const dedupeRows = (await bridge.orca.storage.get(`wecom.dedupe.${id}`)) || [];
  ok('去重表已持久化', dedupeRows.some((r) => r[0] === 'dup-1'), JSON.stringify(dedupeRows));
  await bridge.stop();

  // 重启后仍去重：用同一份 storage/secrets 重新构造 Bridge
  const host2 = fakeOrca({});
  // 断开旧 Bridge 的 socket，避免新 socket 按 bot_id 认领时拿错
  for (const s of FakeSocket.instances) s.owner = 'taken';
  for (const [k, v] of host.store) host2.store.set(k, v);
  for (const [k, v] of host.secrets) host2.secrets.set(k, v);
  const fetches2 = [];
  const mk = () => new main.Bridge({
    orca: host2.orca,
    SocketImpl: FakeSocket,
    timers: fakeTimers(),
    fetchImpl: async (url, init) => { fetches2.push(JSON.parse(init.body)); return { status: 200, ok: true, async text() { return ''; } }; },
  });
  const b3 = mk();
  const beforeSockCount = FakeSocket.instances.length;
  await b3.start();
  void beforeSockCount;
  const rtB = b3.conns.get(id);
  ok('重启后连接从 storage 恢复', Boolean(rtB), JSON.stringify([...b3.conns.keys()]));
  if (rtB) {
    // 让已经入队的项停在 dispatched，避免影响去重断言
    for (const it of rtB.queue.items) { rtB.queue.markDispatching(it.request_id); rtB.queue.markDispatched(it.request_id); }
    await sleep(40);
    await b3.loadDedupe(rtB); // 等启动时的去重表读完（socket 也要就绪，否则回执会等 10s 超时）
    await b3.onCallback(rtB, 'message', { msgid: 'dup-1', msgtype: 'text', from: { userid: 'zhangsan' }, text: { content: '重复' } }, { req_id: 'cb_dup' });
    await sleep(40);
    eq('重启后同一 msgid 仍被去重', fetches2.length, 0);
    await b3.onCallback(rtB, 'message', { msgid: 'dup-2', msgtype: 'text', from: { userid: 'zhangsan' }, text: { content: '新的' } }, { req_id: 'cb_new' });
    await waitFor(() => b3.conns.get(id).queue.items.length >= 1);
    eq('新 msgid 正常入队', b3.conns.get(id).queue.items.length, 1);
  }
  await b3.stop();
}

// ===========================================================================
// 10) 面板/日志脱敏
// ===========================================================================
console.log('\n[10] 脱敏');
eq('botId 脱敏', util.maskId('bot-AAAA-1111-2222'), 'bot-…222');
eq('短 id 脱敏', util.maskId('abc'), 'a***');
eq('webhook 只留主机', util.maskUrl('https://orca.example.test/hooks/abc/def?token=1'), 'https://orca.example.test/…');
eq('redact 抹掉 URL', util.redact('post https://orca.example.test/hooks/s3cr3t failed'), 'post https://orca.example.test/… failed');
eq('redact 抹掉 key=xxx', util.redact('secret=abcdef123456'), 'secret=[redacted]');
eq('redact 抹掉已知 secret', util.redact('token S3CRET-demo-value-0001 出现', ['S3CRET-demo-value-0001']), 'token [redacted-secret] 出现');
ok('redact 抹掉长随机串', !/abcdefghijklmnopqrstuvwxyz012345/.test(util.redact('x abcdefghijklmnopqrstuvwxyz012345 y')));
{
  const ring = new logMod.LogRing({ extraSecrets: () => ['S3CRET-demo-value-0001'] });
  ring.info('连接 https://orca.example.test/hooks/long-secret-token 成功');
  ring.error('secret=S3CRET-demo-value-0001 不可用');
  const rows = ring.recent(50);
  ok('日志不含完整 webhook', !JSON.stringify(rows).includes('long-secret-token'), JSON.stringify(rows));
  ok('日志不含 secret', !JSON.stringify(rows).includes('S3CRET-demo-value-0001'), JSON.stringify(rows));
  for (let i = 0; i < 300; i++) ring.info(`line ${i}`);
  eq('环形缓冲最多 200 条', ring.items.length, 200);
}
{
  const { bridge, id } = await makeBridge();
  const snap = await bridge.snapshot();
  const json = JSON.stringify(snap);
  ok('面板快照不含完整 BotID', !json.includes('bot-AAAA-1111-2222'), json.slice(0, 200));
  ok('面板快照不含完整 Webhook', !json.includes('/hooks/abc/def'), json.slice(0, 200));
  eq('面板快照用脱敏 BotID', snap.connections[0].botIdMasked, 'bot-…222');
  eq('面板拿到 MCP 稳定路径', snap.runtimePath, path.join(SANDBOX, '.orca-wecom-bot-bridge', 'mcp-bridge.mjs'));
  await bridge.stop();
}

// ===========================================================================
// 11) 插件重启恢复
// ===========================================================================
console.log('\n[11] 插件重启恢复');
{
  const host = fakeOrca({});
  const fetches = [];
  const fetchImpl = async (url, init) => { fetches.push(JSON.parse(init.body)); return { status: 200, ok: true, async text() { return 'ok'; } }; };
  const b1 = new main.Bridge({ orca: host.orca, fetchImpl, SocketImpl: FakeSocket, timers: fakeTimers() });
  await b1.start();
  const { meta } = main.normalizeConnectionMeta({ name: 'n', botId: 'b1', botName: 'B', secret: 'sec-123456', webhookUrl: 'https://h.test/x' }, { isNew: true });
  await host.orca.storage.set(main.K.CONNECTIONS, [{ ...meta, hasSecret: true, hasWebhook: true }]);
  await host.orca.secrets.set(main.K.SECRET_PREFIX + meta.id, 'sec-123456');
  await host.orca.secrets.set(main.K.WEBHOOK_PREFIX + meta.id, 'https://h.test/x');
  await host.orca.storage.set(main.K.QUEUE_PREFIX + meta.id, [
    { request_id: 'req_pending', connection_id: meta.id, chat_key: 'single:u1', chat_type: 'single', sender_id: 'u1', sender_name: '张三', text: '未派发', state: 'pending', enqueued_at: Date.now() },
    { request_id: 'req_inflight', connection_id: meta.id, chat_key: 'single:u1', chat_type: 'single', sender_id: 'u1', sender_name: '张三', text: '已派发未回传', state: 'dispatched', enqueued_at: Date.now(), dispatched_at: Date.now() },
  ]);
  await b1.stop();

  const b2 = new main.Bridge({ orca: host.orca, fetchImpl, SocketImpl: FakeSocket, timers: fakeTimers() });
  await b2.start();
  const rt = b2.conns.get(meta.id);
  eq('pending 项恢复', rt.queue.items.map((i) => [i.request_id, i.state]), [['req_pending', 'pending']]);
  ok('dispatched 项被丢弃（避免重复执行）', !rt.queue.items.some((i) => i.request_id === 'req_inflight'));
  ok('日志说明重启丢弃', b2.log.items.some((l) => /插件重启/.test(l.text) && /丢弃/.test(l.text)));
  // 恢复后 autoConnect 会为新连接建 socket；按 botId 找到它并完成鉴权
  const b2bot = b2.conns.get(meta.id)?.meta?.botId;
  const sock = await waitFor(() => FakeSocket.instances.filter((x) => x.owner !== 'taken2' && x.sent.some((f) => f.cmd === 'aibot_subscribe' && f.body.bot_id === b2bot)).pop());
  sock.owner = 'taken2';
  sock.serverPush({ headers: { req_id: sock.sent.find((f) => f.cmd === 'aibot_subscribe').headers.req_id }, errcode: 0 });
  await waitFor(() => pushes(sock).some((t) => /插件重启，任务中断，请重发/.test(t)));
  ok('派发中断的会话收到「请重发」', pushes(sock).some((t) => /插件重启，任务中断，请重发/.test(t)), JSON.stringify(pushes(sock)));
  await waitFor(() => fetches.some((f) => f.request_id === 'req_pending'));
  ok('pending 项重新派发', fetches.some((f) => f.request_id === 'req_pending'));
  await b2.stop();
}

// ===========================================================================
// 12) 非文本 / 白名单 / 事件欢迎语
// ===========================================================================
console.log('\n[12] 非文本、白名单、欢迎语');
{
  const { bridge, fetches, host, id } = await makeBridge({ settings: { groupWelcome: '你好，我是 Coder。' } });
  bridge.settings.groupWelcome = '你好，我是 Coder。';
  await waitFor(() => FakeSocket.instances.length > 0);
  const sock = await connectSocket(bridge, id);
  sock.serverPush(msgFrame({ msgid: 'img-1', msgtype: 'image', text: '' }));
  await waitFor(() => replies(sock).length >= 1);
  eq('图片消息回「当前仅支持文本消息」', replies(sock)[0], main.TEXT_ONLY_REPLY);
  eq('图片消息不派发', fetches.length, 0);
  sock.serverPush({ cmd: 'aibot_event_callback', headers: { req_id: 'ev_1' }, body: { msgid: 'ev_1', chattype: 'group', chatid: 'chat-1', aibotid: 'bot-AAAA-1111-2222', event: { eventtype: 'enter_chat' } } });
  await waitFor(() => sock.sent.some((f) => f.cmd === 'aibot_respond_welcome_msg'));
  const welcome = sock.sent.find((f) => f.cmd === 'aibot_respond_welcome_msg');
  ok('enter_chat 用 aibot_respond_welcome_msg 且复用事件 req_id', welcome && welcome.headers.req_id === 'ev_1' && welcome.body.text.content.includes('Coder'), JSON.stringify(welcome));

  bridge.settings.allowedUsers = 'lisi';
  sock.serverPush(msgFrame({ msgid: 'wl-1', userid: 'wangwu', text: 'hi' }));
  await waitFor(() => replies(sock).length >= 2);
  ok('白名单外用户被拒', /不在本机器人允许使用的用户名单/.test(replies(sock)[1]), replies(sock)[1]);
  sock.serverPush(msgFrame({ msgid: 'wl-2', userid: 'lisi', text: 'hi' }));
  await waitFor(() => fetches.length >= 1);
  eq('白名单内用户正常派发', fetches.length, 1);
  await bridge.stop();
  void host;
}

// ===========================================================================
// 13) 连接鉴权帧 / 心跳 / 认证失败
// ===========================================================================
console.log('\n[13] 企微长连接协议');
{
  FakeSocket.instances.length = 0;
  const statuses = [];
  const conn = new connMod.WeComConn({
    connectionId: 'c', botId: 'bot-x', secret: 'sec-123456', label: 't',
    onCallback: async () => {}, onStatus: (s) => statuses.push(s), log: { info() {}, warn() {}, error() {} },
    SocketImpl: FakeSocket, timers: fakeTimers(),
  });
  conn.start();
  const sock = await waitFor(() => FakeSocket.instances[0]);
  await waitFor(() => sock.sent.length > 0);
  const sub = sock.sent[0];
  eq('首帧是 aibot_subscribe', sub.cmd, 'aibot_subscribe');
  ok('req_id 前缀为 aibot_subscribe', sub.headers.req_id.startsWith('aibot_subscribe'), sub.headers.req_id);
  eq('body 带 bot_id/secret', Object.keys(sub.body).sort(), ['bot_id', 'secret']);
  sock.ackAuth(0);
  eq('认证成功后 status=online', conn.status, 'online');
  // 服务端 ping → 客户端 pong
  sock.serverPush({ cmd: 'ping', headers: { req_id: 'srv-ping-1' } });
  ok('服务端 ping 回 pong', sock.sent.some((f) => f.cmd === 'pong'));
  // respond
  const p = conn.respond('cb_req_1', '已收到');
  ok('aibot_respond_msg 透传回调 req_id', sock.sent.some((f) => f.cmd === 'aibot_respond_msg' && f.headers.req_id === 'cb_req_1'));
  sock.ackReqId('cb_req_1');
  eq('respond 回执 resolve', (await p).ok, true);
  conn.stop();

  const bad = new connMod.WeComConn({
    connectionId: 'c2', botId: 'b', secret: 's', label: 'bad',
    onCallback: async () => {}, onStatus: () => {}, log: { info() {}, warn() {}, error() {} },
    SocketImpl: FakeSocket, timers: fakeTimers(),
  });
  bad.start();
  const s2 = FakeSocket.instances[FakeSocket.instances.length - 1];
  await waitFor(() => s2.sent.length > 0);
  s2.ackAuth(40001, 'invalid secret');
  eq('认证失败 → auth_failed', bad.status, 'auth_failed');
  bad.stop();
}

// ===========================================================================
// 14) 本地回调服务：鉴权 / 404 / 幂等
// ===========================================================================
console.log('\n[14] 本地回调服务');
{
  const calls = [];
  const srv = await cbMod.startCallbackServer({
    port: 0,
    token: 'tok_test_123',
    handler: {
      complete: async (p) => { calls.push(p); return { ok: true }; },
      progress: async () => ({ ok: false, status: 404, error: 'unknown or expired request_id' }),
      fail: async () => ({ ok: true }),
    },
  });
  eq('绑定 127.0.0.1', srv.url.startsWith('http://127.0.0.1:'), true);
  const post = (p, body, token = 'tok_test_123') => fetch(`http://127.0.0.1:${srv.port}${p}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...(token ? { Authorization: `Bearer ${token}` } : {}) },
    body: JSON.stringify(body),
  });
  const r401 = await post('/callback/complete', { request_id: 'x' }, null);
  eq('未授权 401', r401.status, 401);
  const r401b = await post('/callback/complete', { request_id: 'x' }, 'wrong');
  eq('错误 token 401', r401b.status, 401);
  const r404 = await post('/callback/progress', { request_id: 'x', text: 't' });
  eq('未知 request_id → 404 + 文案', [r404.status, (await r404.json()).error], [404, 'unknown or expired request_id']);
  const r200 = await post('/callback/complete', { request_id: 'req_1', answer: 'a' });
  eq('成功 200 {ok:true}', [r200.status, (await r200.json()).ok], [200, true]);
  const r400 = await post('/callback/complete', { answer: 'a' });
  eq('缺 request_id → 400', r400.status, 400);
  const rNF = await post('/callback/nope', {});
  eq('未知路径 404', rNF.status, 404);
  await srv.close();
}

// ===========================================================================
// 15) runtime.json + MCP 稳定副本
// ===========================================================================
console.log('\n[15] runtime.json 与 MCP 副本');
{
  const file = await runtimeMod.writeRuntimeDescriptor({ callbackUrl: 'http://127.0.0.1:9', token: 'tk', version: '0.1.0' });
  const st = await fs.stat(file);
  eq('runtime.json 权限 0600', (st.mode & 0o777).toString(8), '600');
  const parsed = await runtimeMod.readRuntimeDescriptor();
  eq('runtime.json 内容', [parsed.callbackUrl, parsed.token, parsed.version], ['http://127.0.0.1:9', 'tk', '0.1.0']);
  const src = path.join(ROOT, 'scripts', 'mcp-bridge.mjs');
  await fs.rm(runtimeMod.mcpBridgePath(), { force: true });
  const r1 = await runtimeMod.installMcpBridge(src);
  eq('首次写入 MCP 副本', r1.written, true);
  const st2 = await fs.stat(r1.path);
  eq('MCP 副本权限 0644', (st2.mode & 0o777).toString(8), '644');
  const r2 = await runtimeMod.installMcpBridge(src);
  eq('内容相同不重写', r2.written, false);
  ok('MCP 副本在 ~/.orca-wecom-bot-bridge/ 下', r1.path === path.join(SANDBOX, '.orca-wecom-bot-bridge', 'mcp-bridge.mjs'), r1.path);
  await runtimeMod.removeRuntimeDescriptor();
  eq('停止后 runtime.json 被删除', await runtimeMod.readRuntimeDescriptor(), null);
}

// ===========================================================================
// 16) MCP stdio 协议
// ===========================================================================
console.log('\n[16] MCP stdio');
{
  const runtimeFile = runtimeMod.runtimePath();
  await runtimeMod.writeRuntimeDescriptor({ callbackUrl: 'http://127.0.0.1:9', token: 'tk', version: '0.1.0' });
  const script = path.join(SANDBOX, '.orca-wecom-bot-bridge', 'mcp-bridge.mjs');
  const child = spawn(process.execPath, [script], {
    stdio: ['pipe', 'pipe', 'pipe'],
    env: { ...process.env, ORCA_WECOM_BRIDGE_RUNTIME: runtimeFile },
  });
  let out = '';
  child.stdout.on('data', (d) => { out += d.toString(); });
  const lines = async () => out.split('\n').filter(Boolean).map((l) => JSON.parse(l));
  child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'initialize', params: { protocolVersion: '2024-11-05' } }) + '\n');
  child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: 2, method: 'tools/list' }) + '\n');
  await waitFor(async () => (await lines()).length >= 2, 5000);
  const msgs = await lines();
  eq('initialize 返回 serverInfo', msgs[0].result.serverInfo.name, 'orca-wecom-bot-bridge-stdio');
  eq('三个工具', msgs[1].result.tools.map((t) => t.name).sort(), ['wecom_bridge_complete', 'wecom_bridge_fail', 'wecom_bridge_report_progress']);
  child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: 3, method: 'tools/call', params: { name: 'wecom_bridge_complete', arguments: { request_id: 'req_1', answer: 'x' } } }) + '\n');
  await waitFor(async () => (await lines()).length >= 3, 8000);
  const call = (await lines())[2];
  ok('worker 未运行时工具返回明确错误（不静默）', call.result && call.result.isError === true && /worker|回调/.test(call.result.content[0].text), JSON.stringify(call));
  child.kill();
  await runtimeMod.removeRuntimeDescriptor();
}

// ===========================================================================
// 17) 并发=2 / 进度限速 / pushProgress
// ===========================================================================
console.log('\n[17] 并发与进度限速');
{
  const { bridge, id } = await makeBridge({ settings: { queueConcurrency: 2, pushProgress: true } });
  const autoSock = autoAck(await connectSocket(bridge, id));
  autoSock.serverPush(msgFrame({ msgid: 'p1', text: '并发一' }));
  autoSock.serverPush(msgFrame({ msgid: 'p2', text: '并发二' }));
  await waitFor(() => bridge.conns.get(id).queue.inflightCount === 2, 6000);
  eq('并发=2 时两条同时在途', bridge.conns.get(id).queue.inflightCount, 2);
  const [a, b] = bridge.conns.get(id).queue.items;
  const r1 = await bridge.onProgress({ request_id: a.request_id, text: '第一步', stage: '分析' });
  const r2 = await bridge.onProgress({ request_id: a.request_id, text: '第二步' });
  eq('首次进度推送到企微', [r1.ok, r1.extra.pushed], [true, true]);
  eq('20 秒内第二次进度被限速', [r2.ok, r2.extra.pushed, r2.extra.throttled], [true, false, true]);
  const sent = pushes(autoSock).filter((t) => t.startsWith('⏳'));
  eq('限速后只发了一条 ⏳', sent.length, 1);
  ok('进度带 stage 标签', sent[0].includes('[分析]'), sent[0]);
  await bridge.onComplete({ request_id: a.request_id, answer: '好的' });
  await bridge.onFail({ request_id: b.request_id, error: '跑不动了 https://internal.example/x' });
  ok('fail 回「❌ 处理失败」并脱敏', pushes(autoSock).some((t) => t.startsWith('❌ 处理失败：跑不动了') && !t.includes('/x') && !/https?:\/\/[^\s]*\/[^\s]{2,}/.test(t)), JSON.stringify(pushes(autoSock)));
  await bridge.stop();

  const { bridge: b2, id: id2 } = await makeBridge({ settings: { pushProgress: false } });
  const s2 = autoAck(await connectSocket(b2, id2));
  s2.serverPush(msgFrame({ msgid: 'q1', text: 'hi' }));
  const it = await waitFor(() => b2.conns.get(id2).queue.items[0], 5000);
  const r = await b2.onProgress({ request_id: it.request_id, text: '悄悄进度' });
  eq('pushProgress=false 时不推企微', [r.ok, r.extra.pushed], [true, false]);
  eq('pushProgress=false 时企微无 ⏳', pushes(s2).filter((t) => t.startsWith('⏳')).length, 0);
  ok('进度仍记入面板日志', b2.log.items.some((l) => l.text.includes('悄悄进度')));
  await b2.stop();
}

// ===========================================================================
// 18) 面板 manifest 与脱敏一致性
// ===========================================================================
console.log('\n[18] 清单/面板一致性');
{
  const manifest = JSON.parse(await fs.readFile(path.join(ROOT, 'orca-plugin.json'), 'utf8'));
  eq('manifest id', manifest.id, 'wecom-bot-bridge');
  eq('manifest version', manifest.version, '0.1.0');
  eq('execution', manifest.execution, 'trusted-worker');
  eq('capabilities 最小集', manifest.capabilities.map((c) => c.kind).sort(), ['notifications:show', 'secrets:own', 'settings:own', 'storage:own']);
  const panel = await fs.readFile(path.join(ROOT, 'panel', 'index.html'), 'utf8');
  ok('面板 UTF-8 BOM', panel.charCodeAt(0) === 0xFEFF || panel.startsWith('ï»¿'));
  ok('面板含 charset meta', /<meta charset="utf-8">/i.test(panel));
  ok('面板不直接 fetch（不能联网）', !/\bfetch\s*\(/.test(panel));
  ok('面板用 api.plugin.request', /bridge\.request\(/.test(panel));
  ok('面板含自动化 prompt 原文', panel.includes('你正在处理一条来自企业微信桥接插件的用户请求。'));
  ok('面板含 MCP 注册命令模板', panel.includes('orca bot tools add "node '));
  ok('面板含 automation 创建命令模板', panel.includes('--on "webhook.call subject-from=body.request_id pick=body.request_id,body.connection_id,body.chat_key,body.sender_name,body.text"'));
  const names = [...panel.matchAll(/req\('([^']+)'/g)].map((m) => m[1]);
  ok('面板请求名合法', names.every((n) => /^[A-Za-z0-9_.:-]{1,128}$/.test(n)), JSON.stringify([...new Set(names)]));
  const manifestSettings = manifest.contributes.settings.map((s) => s.key).sort();
  eq('设置项齐全', manifestSettings, ['allowedUsers', 'autoConnect', 'callbackPort', 'groupWelcome', 'pushProgress', 'queueConcurrency', 'requestTimeoutSec']);
}

// ---------------------------------------------------------------------------
await fs.rm(SANDBOX, { recursive: true, force: true }).catch(() => {});
console.log(`\n${pass}/${pass + fail} passed`);
if (fail > 0) {
  console.log(`失败项：${failures.join('；')}`);
  process.exit(1);
}
process.exit(0);
