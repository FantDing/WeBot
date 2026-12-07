// 本地回调服务：只绑 127.0.0.1，供 MCP（scripts/mcp-bridge.mjs）把 Bot 的结果回传给 worker。
//
//   POST /callback/progress  {request_id, text, stage?}
//   POST /callback/complete  {request_id, answer}
//   POST /callback/fail      {request_id, error}
//
// 鉴权：Authorization: Bearer <token>（token 随机、每次启动重新生成）。
// 错误：401 未授权；404 未知/过期 request_id（{ok:false,error:"unknown or expired request_id"}）；200 {ok:true}

import http from 'node:http';
import { randomBytes, timingSafeEqual } from 'node:crypto';

export const CALLBACK_HOST = '127.0.0.1';
export const ROUTES = Object.freeze({
  '/callback/progress': 'progress',
  '/callback/complete': 'complete',
  '/callback/fail': 'fail',
});
const BODY_LIMIT = 256 * 1024;

export function newToken() {
  return randomBytes(32).toString('base64url');
}

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

function tokenMatches(given, expected) {
  const a = Buffer.from(String(given ?? ''));
  const b = Buffer.from(String(expected ?? ''));
  if (a.length !== b.length || b.length === 0) return false;
  return timingSafeEqual(a, b);
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (c) => {
      size += c.length;
      if (size > BODY_LIMIT) { reject(new Error('body too large')); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

/**
 * 启动回调服务。handler 形如 { progress(payload), complete(payload), fail(payload) }，
 * 每个返回 { ok:true } 或 { ok:false, status:number, error:string }。
 * @returns {Promise<{port:number, token:string, url:string, close: () => Promise<void>}>}
 */
export async function startCallbackServer({ port = 0, token = newToken(), handler, log = { warn() {} } }) {
  const server = http.createServer(async (req, res) => {
    const pathname = String(req.url ?? '').split('?')[0];
    const route = ROUTES[pathname];
    if (!route) { sendJson(res, 404, { ok: false, error: 'not found' }); return; }
    if (req.method !== 'POST') { sendJson(res, 405, { ok: false, error: 'method not allowed' }); return; }

    const auth = String(req.headers.authorization ?? '');
    const m = /^Bearer\s+(.+)$/i.exec(auth);
    if (!m || !tokenMatches(m[1].trim(), token)) {
      sendJson(res, 401, { ok: false, error: 'unauthorized' });
      return;
    }

    let raw;
    try { raw = await readBody(req); } catch (err) {
      sendJson(res, 413, { ok: false, error: 'payload too large' });
      return;
    }
    let payload;
    try { payload = JSON.parse(raw || '{}'); } catch {
      sendJson(res, 400, { ok: false, error: 'invalid JSON' });
      return;
    }
    if (!payload || typeof payload !== 'object' || typeof payload.request_id !== 'string' || !payload.request_id) {
      sendJson(res, 400, { ok: false, error: 'request_id is required' });
      return;
    }

    let out;
    try {
      out = await handler[route](payload);
    } catch (err) {
      log.warn(`[callback] ${route} 处理异常：${err?.message ?? err}`);
      out = { ok: false, status: 500, error: 'internal error' };
    }
    if (out?.ok) { sendJson(res, 200, { ok: true, ...(out.extra ?? {}) }); return; }
    sendJson(res, out?.status ?? 500, { ok: false, error: out?.error ?? 'internal error' });
  });

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, CALLBACK_HOST, () => { server.removeListener('error', reject); resolve(); });
  });

  const actualPort = server.address().port;
  return {
    port: actualPort,
    token,
    url: `http://${CALLBACK_HOST}:${actualPort}`,
    close: () => new Promise((resolve) => {
      server.closeAllConnections?.();
      server.close(() => resolve());
    }),
  };
}
