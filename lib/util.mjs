// 通用工具：脱敏、ID、时间、文本分段、错误格式。零依赖。

import { randomUUID } from 'node:crypto';

// ---------------------------------------------------------------------------
// 脱敏
// ---------------------------------------------------------------------------

/** 只保留首尾少量字符：botId 这类标识在面板上可见但不全量。 */
export function maskId(id, head = 4, tail = 3) {
  const s = String(id ?? '');
  if (!s) return '';
  if (s.length <= head + tail + 2) return `${s.slice(0, 1)}***`;
  return `${s.slice(0, head)}…${s.slice(-tail)}`;
}

/** URL 只保留协议与主机，路径/查询串（webhook 的 secret 部分）一律打掉。 */
export function maskUrl(url) {
  const s = String(url ?? '').trim();
  if (!s) return '';
  try {
    const u = new URL(s);
    return `${u.protocol}//${u.host}/…`;
  } catch {
    return '[invalid-url]';
  }
}

/**
 * 一句话脱敏：任何位置的 http(s) URL、长得像密钥的 token、bot 凭证都替换掉。
 * 日志、面板、错误提示统一过这个函数。
 */
export function redact(text, extraSecrets = []) {
  let s = String(text ?? '');
  for (const secret of extraSecrets) {
    if (typeof secret === 'string' && secret.length >= 6) {
      s = s.split(secret).join('[redacted-secret]');
    }
  }
  s = s.replace(/https?:\/\/[^\s"'<>）)]+/gi, (m) => maskUrl(m));
  // JWT / 长随机串 / 明显的 key=xxx
  s = s.replace(/\b(?:sk-|ak-|bot_|secret[_-]?)[A-Za-z0-9_-]{12,}\b/gi, '[redacted-secret]');
  s = s.replace(/\b[A-Za-z0-9_-]{32,}\b/g, '[redacted-token]');
  s = s.replace(/\b(secret|token|password|passwd|webhook[_a-z]*)\s*[=:]\s*["']?[^"'\s,;]+/gi, '$1=[redacted]');
  return s;
}

/**
 * 错误文本：把 err.cause 里的 code（ECONNRESET 等）带出来，同时打掉 URL。
 * 与 lark-bot-bridge 的 formatErrorWithCause 同思路，简化版。
 */
export function formatError(err, extraSecrets = []) {
  if (!err) return 'unknown error';
  const parts = [];
  let cur = err;
  const seen = new Set();
  for (let d = 0; d < 4 && cur; d++) {
    if (seen.has(cur)) break;
    seen.add(cur);
    if (typeof cur === 'object') {
      const bits = [];
      if (cur.name === 'AbortError' || cur.name === 'TimeoutError') bits.push('timeout');
      if (typeof cur.code === 'string' && cur.code) bits.push(`code=${cur.code}`);
      if (typeof cur.message === 'string' && cur.message.trim()) bits.push(redact(cur.message.trim(), extraSecrets));
      const label = bits.join(' ');
      if (label && !parts.includes(label)) parts.push(d === 0 ? label : `cause: ${label}`);
      cur = cur.cause;
    } else {
      parts.push(redact(String(cur), extraSecrets));
      break;
    }
  }
  return parts.join(' | ') || 'unknown error';
}

// ---------------------------------------------------------------------------
// ID / 时间
// ---------------------------------------------------------------------------

export function newConnectionId() {
  return `c_${randomUUID()}`;
}

export function newRequestId() {
  return `req_${randomUUID()}`;
}

export function isoNow(now = Date.now()) {
  return new Date(now).toISOString();
}

/** 面板展示用：HH:mm:ss（本地时区）。 */
export function clockText(ts) {
  if (!ts) return '—';
  const d = new Date(ts);
  const p = (n) => String(n).padStart(2, '0');
  return `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

// ---------------------------------------------------------------------------
// 文本分段（企微 markdown 单条上限 4000 字符）
// ---------------------------------------------------------------------------

export const WECOM_TEXT_MAX = 4000;
/** 已经带有分段标记的文本不再二次切分（幂等）。 */
const SEGMENT_MARK = /\((\d{1,2})\/(\d{1,2})\)\s*$/;
export const WECOM_TEXT_MAX_SEGMENTS = 5;

/**
 * 按换行切成最多 maxSegments 段，每段 ≤ maxLen（字符）。
 * 单行超长时硬切；超过段数上限时丢弃尾部并在最后一段注明已截断。
 * 多于一段时每段末尾独占一行标 `(i/n)`（在截断提示之前）。返回字符串数组；空文本返回 []。
 */
export function splitText(raw, { maxLen = WECOM_TEXT_MAX, maxSegments = WECOM_TEXT_MAX_SEGMENTS } = {}) {
  const text = String(raw ?? '');
  if (!text || !text.trim()) return [];
  if (text.length <= maxLen && SEGMENT_MARK.test(text.trimEnd())) return [text];
  // 预留 "\n(1/5)" 与 "\n…（内容过长已截断）" 的长度
  const markerLen = 8;
  const tailLen = 12;
  const budget = Math.max(64, maxLen - markerLen - tailLen);
  const lines = text.split(/\r?\n/);
  const chunks = [];
  let cur = '';
  let truncated = false;

  const push = () => { if (cur) { chunks.push(cur); cur = ''; } };
  outer: for (const line of lines) {
    let rest = line;
    do {
      const piece = rest.length > budget ? rest.slice(0, budget) : rest;
      rest = rest.slice(piece.length);
      const candidate = cur ? `${cur}\n${piece}` : piece;
      if (candidate.length <= budget) { cur = candidate; continue; }
      push();
      cur = piece;
      if (chunks.length >= maxSegments) { truncated = true; break outer; }
    } while (rest.length > 0);
  }
  push();
  if (chunks.length > maxSegments) { chunks.length = maxSegments; truncated = true; }

  const total = chunks.length;
  return chunks.map((s, i) => {
    const parts = [s];
    if (total > 1) parts.push(`(${i + 1}/${total})`);
    if (truncated && i === total - 1) parts.push('…（内容过长已截断）');
    let out = parts.join('\n');
    // 极端情况下（(i/n) 本身就超长）再做一次硬截断
    if (out.length > maxLen) out = out.slice(0, maxLen);
    return out;
  });
}

// ---------------------------------------------------------------------------
// 小工具
// ---------------------------------------------------------------------------

/** 宿主只接受纯 JSON：去掉 undefined/函数，并防止循环引用。 */
export function jsonSafe(value) {
  try {
    return JSON.parse(JSON.stringify(value ?? null));
  } catch {
    return null;
  }
}

export function splitList(raw) {
  return String(raw ?? '')
    .split(/[,\n，;；]+/)
    .map((s) => s.trim())
    .filter(Boolean);
}

export function clampInt(v, min, max, fallback) {
  const n = Number(v);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, Math.trunc(n)));
}
