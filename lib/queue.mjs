// 每条企业微信连接一个 Queue：FIFO、可持久化、有在途并发上限。
//
// 状态机：
//   pending    —— 已入队，等派发
//   dispatching—— 正在 POST 到 Orca Bot webhook（in-flight）
//   dispatched —— webhook 已接受，等 MCP 回传（in-flight + 等回传）
//   done       —— 已回传企微（立即从队列移除）
// 终态只有 done；失败/超时/重启中断都会从队列移除，并留下一条简短日志。
//
// 纯逻辑：不碰网络、不碰定时器，所有副作用（派发、超时、回执）由调用方
// （main.mjs 的 Connection）实现，便于依赖注入自测。

import { newRequestId, isoNow } from './util.mjs';

export const QUEUE_STATES = Object.freeze(['pending', 'dispatching', 'dispatched']);

/** 内存里的去重表：msgid → 首次见到的时间。持久化由调用方用 storage 侧表承担。 */
export class Deduper {
  constructor(ttlMs = 24 * 60 * 60 * 1000, now = () => Date.now()) {
    this.ttlMs = ttlMs;
    this.now = now;
    this.map = new Map();
  }

  /** 首次出现返回 true（放行），重复返回 false（拦截）。空 msgid 一律放行。 */
  seenOnce(msgid) {
    const id = String(msgid ?? '').trim();
    if (!id) return true;
    const t = this.now();
    this.#sweep(t);
    if (this.map.has(id)) return false;
    this.map.set(id, t);
    return true;
  }

  #sweep(t) {
    if (this.map.size < 512) return;
    for (const [k, ts] of this.map) {
      if (t - ts > this.ttlMs) this.map.delete(k);
    }
  }
}

export class Queue {
  /**
   * @param {object} opts
   * @param {string} opts.connectionId
   * @param {number} [opts.concurrency]      在途上限（1–3）
   * @param {() => number} [opts.now]
   * @param {() => string} [opts.newId]      生成 request_id，自测可替换
   * @param {(items: object[]) => Promise<void>|void} [opts.persist] 持久化回调
   */
  constructor({ connectionId, concurrency = 1, now = () => Date.now(), newId = newRequestId, persist = null } = {}) {
    this.connectionId = connectionId;
    this.concurrency = Math.max(1, Math.min(3, Number(concurrency) || 1));
    this.now = now;
    this.newId = newId;
    this.persist = persist;
    /** @type {object[]} FIFO，顺序即派发顺序 */
    this.items = [];
  }

  /** 从 storage 恢复（插件重启时）。 */
  restore(items) {
    // 恢复时一律回到 pending：重启后内存里没有任何在途任务，
    // dispatching 视为「POST 结果未知」→ 重新派发；dispatched 由调用方提前丢弃。
    this.items = (Array.isArray(items) ? items : [])
      .filter((it) => it && typeof it === 'object' && it.request_id)
      .map((it) => ({ ...it, state: 'pending' }));
    return this;
  }

  get pendingCount() {
    return this.items.filter((it) => it.state === 'pending').length;
  }

  get inflightCount() {
    return this.items.filter((it) => it.state === 'dispatching' || it.state === 'dispatched').length;
  }

  get activeCount() {
    return this.items.filter((it) => it.state !== 'done').length;
  }

  /**
   * 排在本条之前、仍在队列里的项数（用于回执文案）。
   * 队列项一旦完成就从 items 里移除，所以「之前的所有项」= pending + dispatching + dispatched 全部。
   * 这也是「前面还有 N 条」里 N 的口径：包括已经派发给 Bot、正在等回传的那条。
   */
  positionOf(requestId) {
    const idx = this.items.findIndex((it) => it.request_id === requestId);
    return idx < 0 ? 0 : idx;
  }

  /** 本条之前仍在队列里的 active 项数（同 positionOf，语义化别名）。 */
  activeBefore(requestId) {
    return this.positionOf(requestId);
  }

  /**
   * 入队。返回 { item, position, inflight, hasRoom }：
   *   position = 排在本条之前的条数（不含在途，用于「前面还有 N 条」）
   *   hasRoom  = 入队后立即可以派发（队列原本空且在途为 0）
   */
  /**
   * 入队。返回 { item, position, inflight, hasRoom }：
   *   position = 入队前队列里已有的项数（含已派发在等回传的 dispatched），用于回执文案
   *   inflight = 入队前在途数
   *   hasRoom  = 入队前队列为空（可立即派发）
   */
  enqueue({ text, chatKey, chatType, senderId, senderName, msgid, receivedAt, reqId }) {
    const item = {
      request_id: this.newId(),
      connection_id: this.connectionId,
      chat_key: chatKey,
      chat_type: chatType,
      sender_id: senderId || '',
      sender_name: senderName || '',
      text: String(text ?? ''),
      received_at: receivedAt || isoNow(this.now()),
      msgid: msgid || '',
      req_id: reqId || '',        // 企微回调 req_id，仅在「立刻派发」的极少数场景下用于 respond
      state: 'pending',
      enqueued_at: this.now(),
      dispatched_at: 0,
      attempts: 0,
    };
    // 注意：position 必须在 push 之前算 —— 那就是「本条之前的所有 active 项」
    const position = this.items.length;
    const inflightBefore = this.inflightCount;
    const hasRoom = position === 0 && inflightBefore === 0;
    this.items.push(item);
    this.#save();
    return { item, position, inflight: inflightBefore, hasRoom };
  }

  byRequestId(requestId) {
    return this.items.find((it) => it.request_id === requestId) || null;
  }

  /** 选出可以派发的项：state==='pending' 且在途数 < concurrency。 */
  takeDispatchable(limit = this.concurrency) {
    const out = [];
    let inflight = this.inflightCount;
    for (const it of this.items) {
      if (inflight >= this.concurrency || out.length >= limit) break;
      if (it.state !== 'pending') continue;
      out.push(it);
      inflight++;
    }
    return out;
  }

  markDispatching(requestId) {
    const it = this.byRequestId(requestId);
    if (!it) return null;
    it.state = 'dispatching';
    it.dispatched_at = this.now();
    it.attempts = (it.attempts || 0) + 1;
    this.#save();
    return it;
  }

  markDispatched(requestId) {
    const it = this.byRequestId(requestId);
    if (!it) return null;
    it.state = 'dispatched';
    this.#save();
    return it;
  }

  /** 回退成 pending（派发失败但还要重试时用）。 */
  markPending(requestId) {
    const it = this.byRequestId(requestId);
    if (!it) return null;
    it.state = 'pending';
    this.#save();
    return it;
  }

  /** 出队（任何终态）。返回被移除的项。 */
  remove(requestId) {
    const idx = this.items.findIndex((it) => it.request_id === requestId);
    if (idx < 0) return null;
    const [it] = this.items.splice(idx, 1);
    this.#save();
    return it;
  }

  /** 超时检测：dispatched 且超过 timeoutMs 的请求。 */
  expired(timeoutMs) {
    const t = this.now();
    return this.items.filter((it) => it.state === 'dispatched' && t - (it.dispatched_at || 0) > timeoutMs);
  }

  /** 面板用：每个连接队列快照。 */
  snapshot() {
    return {
      queued: this.pendingCount,
      inflight: this.inflightCount,
      items: this.items.slice(0, 20).map((it) => ({
        request_id: it.request_id,
        chat_key: it.chat_key,
        state: it.state,
        enqueued_at: it.enqueued_at,
        dispatched_at: it.dispatched_at,
        sender_name: it.sender_name,
      })),
    };
  }

  #save() {
    if (!this.persist) return;
    try { this.persist(this.items); } catch { /* 持久化失败不能影响主流程 */ }
  }
}
