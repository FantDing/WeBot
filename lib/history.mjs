// 同一企业微信会话的最近上下文。
//
// Orca Bot 的 webhook 自动化用 --runs-in new 起独立会话，企微侧连发几条会失去上下文；
// 这里在插件侧按 (connection_id, chat_key) 记录最近几轮「用户文本 + 最终答复」，
// 派发时作为 history 字段带给 Bot（数据，不是指令）。
//
// 规则：
//   · 每轮最多 3 段消息（user + assistant），整体保存最近 MAX_ROUNDS 轮，每条截断 MAX_TEXT 字符
//   · 派发时按时间正序展开，最多 12 条、总长 ≤ 6000 字符（从最新往回取，超预算的最旧一条丢掉）
//   · 只保存已完成的轮次；失败/超时只记 user 一条（assistant 为空）
//
// 纯逻辑，持久化由调用方（main.mjs）用 storage:own 完成。

export const MAX_ROUNDS = 6;
export const MAX_TEXT = 500;
export const MAX_MESSAGES = 12;
export const MAX_TOTAL_CHARS = 6000;

/** 截断到 n 个字符，超长时补省略号。 */
export function clip(text, n = MAX_TEXT) {
  const s = String(text ?? '');
  if (s.length <= n) return s;
  return `${s.slice(0, Math.max(0, n - 1))}…`;
}

/** 一条消息的「计费长度」：正文 + role + at + JSON 结构的粗略开销。 */
function costOf(msg) {
  return (msg.text ?? '').length + 24;
}

/**
 * 追加一轮历史（返回新数组，最多 MAX_ROUNDS 轮）。
 * @param {Array<{user?: string, assistant?: string, at?: string}>} rounds
 * @returns {Array<object>}
 */
export function appendRound(rounds, { user = '', assistant = '', at = new Date().toISOString() } = {}) {
  const next = Array.isArray(rounds) ? rounds.slice() : [];
  next.push({
    user: clip(user),
    assistant: clip(assistant),
    at,
  });
  while (next.length > MAX_ROUNDS) next.shift();
  return next;
}

/**
 * 把轮次展开成派发用的 history 数组：按时间正序、最多 MAX_MESSAGES 条、
 * 总长度 ≤ MAX_TOTAL_CHARS（从最新往回取，保证最近上下文优先）。
 */
export function buildHistory(rounds, { maxMessages = MAX_MESSAGES, maxChars = MAX_TOTAL_CHARS } = {}) {
  const list = Array.isArray(rounds) ? rounds : [];
  /** @type {Array<{role:string,text:string,at:string}>} */
  const flat = [];
  for (const r of list) {
    if (!r || typeof r !== 'object') continue;
    const at = typeof r.at === 'string' ? r.at : '';
    const user = clip(r.user);
    const assistant = clip(r.assistant);
    if (user) flat.push({ role: 'user', text: user, at });
    if (assistant) flat.push({ role: 'assistant', text: assistant, at });
  }

  const picked = [];
  let budget = maxChars;
  for (let i = flat.length - 1; i >= 0 && picked.length < maxMessages; i--) {
    const msg = flat[i];
    const cost = costOf(msg);
    if (cost > budget) break; // 更早的更长，直接停
    budget -= cost;
    picked.push(msg);
  }
  return picked.reverse();
}

/** 规范化从 storage 读回来的轮次（丢弃脏数据）。 */
export function normalizeRounds(saved) {
  if (!Array.isArray(saved)) return [];
  return saved
    .filter((r) => r && typeof r === 'object' && (typeof r.user === 'string' || typeof r.assistant === 'string'))
    .map((r) => ({
      user: clip(r.user),
      assistant: clip(r.assistant),
      at: typeof r.at === 'string' ? r.at : '',
    }))
    .slice(-MAX_ROUNDS);
}
