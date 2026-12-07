// 企微「扫码创建 API 模式智能机器人」协议客户端。
//
// 协议来自官方 MIT 项目 WeComTeam/wecom-cli（src/auth/qrcode.rs）：
//   GET https://work.weixin.qq.com/ai/qc/generate?source=wecom_cli_external&plat=<1|2|3>
//       → { data: { scode, auth_url } }
//   GET https://work.weixin.qq.com/ai/qc/query_result?scode=<scode>
//       → { data: { status, bot_info: { botid, secret } } }   status: init|success|expire|cancel|fail
// 每 3 秒轮询，最长 5 分钟。二维码内容是 auth_url，由 worker 本地生成 SVG，
// 不经过任何第三方二维码服务。
//
// 本文件只做「纯解析 + 一次网络请求」，轮询节拍由 main.mjs 的 QrSessions 控制。

import { redact } from './util.mjs';

export const QR_SOURCE = 'wecom_cli_external';
export const QR_GENERATE_URL = 'https://work.weixin.qq.com/ai/qc/generate';
export const QR_QUERY_URL = 'https://work.weixin.qq.com/ai/qc/query_result';
export const QR_POLL_INTERVAL_MS = 3000;
export const QR_TTL_MS = 5 * 60 * 1000;

/** plat: 1=macOS 2=Windows 3=Linux，其余 0。 */
export function platCode(platform = process.platform) {
  if (platform === 'darwin') return 1;
  if (platform === 'win32') return 2;
  if (platform === 'linux') return 3;
  return 0;
}

export function generateUrl(platform = process.platform) {
  return `${QR_GENERATE_URL}?source=${QR_SOURCE}&plat=${platCode(platform)}`;
}

export function queryUrl(scode) {
  return `${QR_QUERY_URL}?scode=${encodeURIComponent(String(scode ?? ''))}`;
}

/**
 * 解析 generate 响应。成功返回 { ok:true, scode, authUrl }；失败给出中文可操作原因。
 */
export function parseGenerateResponse(json) {
  const d = json && typeof json === 'object' ? json.data : null;
  const scode = d && typeof d.scode === 'string' ? d.scode.trim() : '';
  const authUrl = d && typeof d.auth_url === 'string' ? d.auth_url.trim() : '';
  if (!scode || !authUrl) {
    return { ok: false, error: '企微返回的二维码数据结构异常（缺少 scode 或 auth_url），请稍后重试。' };
  }
  return { ok: true, scode, authUrl };
}

/**
 * 解析 query_result 响应。
 * 返回 { status, kind, botId?, secret?, error? }：
 *   kind: 'init'   —— 继续轮询
 *         'success'—— 扫码成功（botId/secret 就绪）
 *         'pending' —— 用户已扫码但还差确认（continue）
 *         'expired' —— 二维码过期（expire/expired）
 *         'cancel'  —— 用户取消
 *         'fail'    —— 失败
 *         'error'   —— 数据结构异常
 * status 原样返回（小写化），便于面板展示。
 */
export function parseQueryResponse(json) {
  const d = json && typeof json === 'object' ? json.data : null;
  const raw = d && typeof d.status === 'string' ? d.status.trim() : '';
  const status = raw.toLowerCase();
  if (!status) return { status: '', kind: 'error', error: '企微返回的扫码状态为空。' };

  if (status === 'success') {
    const info = d.bot_info && typeof d.bot_info === 'object' ? d.bot_info : {};
    const botId = typeof info.botid === 'string' ? info.botid.trim() : '';
    const secret = typeof info.secret === 'string' ? info.secret.trim() : '';
    if (!botId || !secret) {
      return { status, kind: 'error', error: '扫码成功但企微未返回 Bot 信息，请重新生成二维码。' };
    }
    return { status, kind: 'success', botId, secret };
  }
  if (/expire/.test(status)) return { status, kind: 'expired', error: '二维码已过期，请重新生成。' };
  if (/cancel/.test(status)) return { status, kind: 'cancel', error: '你已取消扫码，请重新生成二维码。' };
  if (/fail|error/.test(status)) return { status, kind: 'fail', error: '企微返回扫码失败，请重新生成二维码。' };
  if (/continue|scanned|scan/.test(status)) return { status, kind: 'pending' };
  return { status, kind: 'init' };
}

/** 一次 GET + JSON 解析。fetchImpl 可注入。 */
export async function getJson(url, { fetchImpl = globalThis.fetch, timeoutMs = 15000 } = {}) {
  if (typeof fetchImpl !== 'function') throw new Error('当前运行环境没有 fetch，无法访问企微接口。');
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetchImpl(url, { method: 'GET', signal: ctrl.signal });
    const body = await res.text();
    if (!res.ok) {
      throw new Error(`企微接口 HTTP ${res.status}：${redact(body.slice(0, 160))}`);
    }
    try { return JSON.parse(body); } catch { throw new Error('企微接口返回的不是 JSON，请检查网络或代理。'); }
  } finally {
    clearTimeout(timer);
  }
}

/** 申请一个扫码会话。 */
export async function requestQrCode({ fetchImpl, platform } = {}) {
  const json = await getJson(generateUrl(platform), { fetchImpl });
  return parseGenerateResponse(json);
}

/** 查询一次扫码状态。 */
export async function pollQrCode(scode, { fetchImpl } = {}) {
  const json = await getJson(queryUrl(scode), { fetchImpl });
  return parseQueryResponse(json);
}
