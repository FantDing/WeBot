// 稳定运行时目录 ~/.orca-wecom-bot-bridge：
//   runtime.json     {callbackUrl, token, version}，0600，原子写入
//   mcp-bridge.mjs   MCP stdio 桥的稳定副本，0644，内容变化才写
//
// 插件升级后安装目录 hash 会变，所以 Orca Bot 里注册的 MCP 命令必须指向这里。
// 环境变量 ORCA_WECOM_BRIDGE_RUNTIME 可覆盖 runtime.json 路径（自测/多实例）。

import os from 'node:os';
import path from 'node:path';
import { promises as fs } from 'node:fs';

export const RUNTIME_DIR_NAME = '.orca-wecom-bot-bridge';
export const RUNTIME_FILE_NAME = 'runtime.json';
export const MCP_FILE_NAME = 'mcp-bridge.mjs';

export function defaultHome(env = process.env) {
  return env.ORCA_WECOM_BRIDGE_HOME || env.HOME || env.USERPROFILE || os.homedir();
}

export function runtimeDir(env = process.env) {
  return path.join(defaultHome(env), RUNTIME_DIR_NAME);
}

export function runtimePath(env = process.env) {
  return env.ORCA_WECOM_BRIDGE_RUNTIME || path.join(runtimeDir(env), RUNTIME_FILE_NAME);
}

export function mcpBridgePath(env = process.env) {
  return path.join(runtimeDir(env), MCP_FILE_NAME);
}

/** 原子写：先写 .tmp 再 rename，避免读了半个文件。 */
async function writeAtomic(file, content, mode) {
  await fs.mkdir(path.dirname(file), { recursive: true, mode: 0o700 });
  const tmp = `${file}.${process.pid}.tmp`;
  await fs.writeFile(tmp, content, { mode });
  await fs.chmod(tmp, mode);
  await fs.rename(tmp, file);
}

export async function writeRuntimeDescriptor({ callbackUrl, token, version }, env = process.env) {
  const file = runtimePath(env);
  const body = JSON.stringify({ callbackUrl, token, version }, null, 2);
  await writeAtomic(file, body, 0o600);
  return file;
}

export async function readRuntimeDescriptor(env = process.env) {
  try {
    const raw = await fs.readFile(runtimePath(env), 'utf8');
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed.callbackUrl !== 'string' || typeof parsed.token !== 'string') return null;
    return parsed;
  } catch {
    return null;
  }
}

/** worker 退出时删除 runtime.json，MCP 会因此报「worker 未运行」。 */
export async function removeRuntimeDescriptor(env = process.env) {
  try { await fs.unlink(runtimePath(env)); } catch { /* 不存在就算了 */ }
}

/** 把 scripts/mcp-bridge.mjs 复制到稳定路径；内容相同则跳过。 */
export async function installMcpBridge(sourceFile, env = process.env) {
  const target = mcpBridgePath(env);
  const content = await fs.readFile(sourceFile, 'utf8');
  let existing = null;
  try { existing = await fs.readFile(target, 'utf8'); } catch { /* 首次安装 */ }
  if (existing !== content) {
    await writeAtomic(target, content, 0o644);
    return { path: target, written: true };
  }
  try { await fs.chmod(target, 0o644); } catch { /* ignore */ }
  return { path: target, written: false };
}
