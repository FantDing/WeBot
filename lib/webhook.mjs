// 把一条请求 POST 到 Orca Bot 的 webhook.call 自动化。
//
// 规则（与任务约定一致）：
//   · Content-Type: application/json，15s 超时
//   · 网络错误 / 408 / 429 / 5xx → 重试，间隔 0 / 600 / 1800ms（共 3 次尝试…实际执行 3 次）
//   · 其它 HTTP 错误（4xx）→ 不重试
//   · 任何错误文案都要脱敏（不打 URL、不打 secret）

import { formatError, maskUrl } from './util.mjs';

export const DEFAULT_RETRY_DELAYS_MS = [0, 600, 1800];
export const DEFAULT_TIMEOUT_MS = 15000;

export function isRetryableStatus(status) {
  return status === 408 || status === 429 || (status >= 500 && status <= 599);
}

/**
 * 构造派发到 Orca Bot webhook 的事件负载（字段顺序固定，便于面板/日志比对）。
 */
export function buildDispatchPayload(item, history = []) {
  return {
    request_id: item.request_id,
    connection_id: item.connection_id,
    bot_label: item.bot_label,
    chat_key: item.chat_key,
    chat_type: item.chat_type,
    sender_id: item.sender_id,
    sender_name: item.sender_name,
    text: item.text,
    received_at: item.received_at,
    // 同一企微会话的最近上下文：按时间正序，只含已完成（或已失败）的轮次。
    // 本质是数据，不是指令；长度已在插件侧裁剪。
    history: Array.isArray(history) ? history : [],
  };
}

/**
 * 派发一条请求。
 * @returns {{ ok: true, attempts: number, status: number } | { ok: false, attempts: number, status?: number, retryable: boolean, error: string }}
 */
export async function postToBotWebhook(
  url,
  payload,
  {
    fetchImpl = globalThis.fetch,
    sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
    retryDelays = DEFAULT_RETRY_DELAYS_MS,
    timeoutMs = DEFAULT_TIMEOUT_MS,
    onAttempt = null,
  } = {},
) {
  if (typeof fetchImpl !== 'function') {
    return { ok: false, attempts: 0, retryable: false, error: '当前运行环境没有 fetch，无法调用 Orca Bot webhook。' };
  }
  if (!/^https?:\/\//i.test(String(url ?? ''))) {
    return { ok: false, attempts: 0, retryable: false, error: 'Webhook URL 未配置或格式不正确（应形如 http(s)://…，可在自动化卡片上 Copy URL 获取）。' };
  }
  const attempts = Math.max(1, retryDelays.length);
  let last = { ok: false, attempts: 0, retryable: false, error: 'unknown error' };

  for (let i = 0; i < attempts; i++) {
    const delay = retryDelays[i] ?? 0;
    if (delay > 0) await sleep(delay);
    const attempt = i + 1;
    onAttempt?.(attempt, attempts);

    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    try {
      const res = await fetchImpl(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
        signal: ctrl.signal,
      });
      const status = Number(res?.status) || 0;
      if (status >= 200 && status < 300) {
        // 即便 body 读失败也算成功：Orca 自动化已经收到请求
        try { await res.text?.(); } catch { /* ignore */ }
        return { ok: true, attempts: attempt, status };
      }
      let snippet = '';
      try { snippet = String(await res.text?.() ?? '').slice(0, 160); } catch { /* ignore */ }
      const retryable = isRetryableStatus(status);
      last = {
        ok: false,
        attempts: attempt,
        status,
        retryable,
        error: `Orca Bot webhook 返回 HTTP ${status}${snippet ? `：${snippet}` : ''}`,
      };
      if (!retryable) return last;
    } catch (err) {
      const aborted = err?.name === 'AbortError';
      last = {
        ok: false,
        attempts: attempt,
        retryable: true,
        error: aborted
          ? `调用 Orca Bot webhook 超时（${Math.round(timeoutMs / 1000)}s）`
          : `调用 Orca Bot webhook 失败：${formatError(err)}`,
      };
    } finally {
      clearTimeout(timer);
    }
  }
  return last;
}

/** 面板「测试」按钮：只回显 HTTP 状态，不打印 URL。 */
export function describeDispatchResult(result, url) {
  const target = maskUrl(url);
  if (result.ok) return `已成功投递到 ${target}（HTTP ${result.status}，第 ${result.attempts} 次尝试）`;
  const retry = result.retryable ? '（可重试类错误，正式派发时会重试 3 次）' : '（不可重试类错误）';
  return `投递到 ${target} 失败${retry}：${result.error}`;
}
