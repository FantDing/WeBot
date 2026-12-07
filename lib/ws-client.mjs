// 最小 RFC6455 WebSocket 客户端（零依赖，基于 node:https 的 Upgrade）。
//
// 为什么要自己写：Node 24 内置的全局 WebSocket（undici）连 wss://openws.work.weixin.qq.com
// 会直接失败（"Received network error or non-101 status code"），而用 node:https 发同样的
// 握手请求能稳定拿到 101 Switching Protocols（已在本机实测，代理与直连均如此）。
// 为了让插件在任何 Node/Electron 版本下都能连上企微网关，这里只用 Node 内置模块实现：
//   · 握手：GET + Upgrade: websocket + Sec-WebSocket-Key，ALPN 固定 http/1.1
//   · 帧：FIN/opcode/掩码/长度（7/16/64 位），客户端发送必须掩码
//   · 接收：增量缓冲、分片重组、ping→pong、close 处理
//   · 对外接口与原生 WebSocket 的常用子集一致：onopen / onmessage / onerror / onclose、
//     send / close / readyState / 静态 OPEN
//
// 只支持 ws(s) 文本与二进制帧，不做 permessage-deflate（企微不使用）。

import https from 'node:https';
import http from 'node:http';
import crypto from 'node:crypto';

const CONNECTING = 0;
const OPEN = 1;
const CLOSING = 2;
const CLOSED = 3;

const OP_CONT = 0x0;
const OP_TEXT = 0x1;
const OP_BIN = 0x2;
const OP_CLOSE = 0x8;
const OP_PING = 0x9;
const OP_PONG = 0xa;

export class MiniWebSocket {
  static CONNECTING = CONNECTING;
  static OPEN = OPEN;
  static CLOSING = CLOSING;
  static CLOSED = CLOSED;

  constructor(url, options = {}) {
    this.url = String(url);
    this.readyState = CONNECTING;
    this.onopen = null;
    this.onmessage = null;
    this.onerror = null;
    this.onclose = null;

    this.#buf = Buffer.alloc(0);
    this.#fragments = [];
    this.#fragmentOp = 0;
    this.#closed = false;
    this.#timeoutMs = options.handshakeTimeoutMs ?? 15000;

    this.#connect();
  }

  #buf;
  #fragments;
  #fragmentOp;
  #socket = null;
  #closed;
  #timeoutMs;
  #timer = null;

  #connect() {
    let u;
    try { u = new URL(this.url); } catch { this.#fail(new Error(`invalid url: ${this.url}`)); return; }
    const secure = u.protocol === 'wss:';
    const key = crypto.randomBytes(16).toString('base64');

    const req = (secure ? https : http).request({
      host: u.hostname,
      port: u.port || (secure ? 443 : 80),
      path: `${u.pathname || '/'}${u.search || ''}`,
      method: 'GET',
      headers: {
        Host: u.host,
        Connection: 'Upgrade',
        Upgrade: 'websocket',
        'Sec-WebSocket-Version': '13',
        'Sec-WebSocket-Key': key,
      },
      // 关键：不要让 TLS 协商到 h2，WebSocket 升级只在 http/1.1 上成立
      ...(secure ? { servername: u.hostname, ALPNProtocols: ['http/1.1'] } : {}),
    });

    this.#timer = setTimeout(() => {
      try { req.destroy(); } catch { /* ignore */ }
      this.#fail(new Error('handshake timeout'));
    }, this.#timeoutMs);

    req.on('upgrade', (res, socket, head) => {
      clearTimeout(this.#timer);
      const accept = res.headers['sec-websocket-accept'];
      if (res.statusCode !== 101 || accept !== acceptForKey(key)) {
        socket.destroy();
        this.#fail(new Error(`bad handshake: ${res.statusCode}`));
        return;
      }
      this.#socket = socket;
      this.readyState = OPEN;
      socket.setNoDelay?.(true);
      socket.on('data', (chunk) => this.#onData(chunk));
      socket.on('close', () => this.#onSocketClose());
      socket.on('error', (err) => this.#fail(err));
      if (head && head.length) this.#onData(head);
      this.#emit('onopen', {});
    });

    req.on('response', (res) => {
      clearTimeout(this.#timer);
      res.resume();
      this.#fail(new Error(`handshake rejected: HTTP ${res.statusCode}`));
    });

    req.on('error', (err) => {
      clearTimeout(this.#timer);
      this.#fail(err);
    });

    req.end();
  }

  // ---------------------------------------------------------------- 发送

  send(data) {
    if (this.readyState !== OPEN) return false;
    const payload = Buffer.isBuffer(data) ? data : Buffer.from(String(data), 'utf8');
    const opcode = Buffer.isBuffer(data) ? OP_BIN : OP_TEXT;
    try { this.#writeFrame(opcode, payload); return true; } catch { return false; }
  }

  close(code = 1000, reason = '') {
    if (this.readyState === CLOSED) return;
    const wasOpen = this.readyState === OPEN;
    this.readyState = CLOSING;
    if (wasOpen && this.#socket) {
      const r = Buffer.from(String(reason ?? ''), 'utf8').subarray(0, 120);
      const payload = Buffer.alloc(2 + r.length);
      payload.writeUInt16BE(code, 0);
      r.copy(payload, 2);
      try { this.#writeFrame(OP_CLOSE, payload); } catch { /* ignore */ }
    }
    const finish = () => {
      try { this.#socket?.end(); } catch { /* ignore */ }
      try { this.#socket?.destroy(); } catch { /* ignore */ }
      this.#finishClose(code, reason);
    };
    // 给对端一点时间收 close 帧
    setTimeout(finish, 60);
  }

  // ---------------------------------------------------------------- 接收

  #onData(chunk) {
    this.#buf = this.#buf.length ? Buffer.concat([this.#buf, chunk]) : chunk;
    for (;;) {
      if (this.#buf.length < 2) return;
      const b0 = this.#buf[0];
      const b1 = this.#buf[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let off = 2;

      if (len === 126) {
        if (this.#buf.length < off + 2) return;
        len = this.#buf.readUInt16BE(off);
        off += 2;
      } else if (len === 127) {
        if (this.#buf.length < off + 8) return;
        const big = this.#buf.readBigUInt64BE(off);
        if (big > 16n * 1024n * 1024n) { this.#fail(new Error('frame too large')); return; }
        len = Number(big);
        off += 8;
      }

      let maskKey = null;
      if (masked) {
        if (this.#buf.length < off + 4) return;
        maskKey = this.#buf.subarray(off, off + 4);
        off += 4;
      }
      if (this.#buf.length < off + len) return;

      let payload = this.#buf.subarray(off, off + len);
      this.#buf = this.#buf.subarray(off + len);
      if (masked) {
        payload = Buffer.from(payload);
        for (let i = 0; i < payload.length; i++) payload[i] ^= maskKey[i & 3];
      }
      this.#onFrame(fin, opcode, payload);
      if (this.readyState === CLOSED) return;
    }
  }

  #onFrame(fin, opcode, payload) {
    if (opcode === OP_CLOSE) {
      const code = payload.length >= 2 ? payload.readUInt16BE(0) : 1005;
      const reason = payload.length > 2 ? payload.subarray(2).toString('utf8') : '';
      if (this.readyState === OPEN) {
        try { this.#writeFrame(OP_CLOSE, payload.subarray(0, 2)); } catch { /* ignore */ }
      }
      try { this.#socket?.end(); } catch { /* ignore */ }
      this.#finishClose(code, reason);
      return;
    }
    if (opcode === OP_PING) {
      try { this.#writeFrame(OP_PONG, payload); } catch { /* ignore */ }
      return;
    }
    if (opcode === OP_PONG) { this.#emit('onpong', { data: payload }); return; }

    if (opcode === OP_CONT) {
      this.#fragments.push(payload);
    } else {
      this.#fragments = [payload];
      this.#fragmentOp = opcode;
    }
    if (!fin) return;

    const whole = this.#fragments.length === 1 ? this.#fragments[0] : Buffer.concat(this.#fragments);
    const op = this.#fragmentOp;
    this.#fragments = [];
    this.#fragmentOp = 0;

    if (op === OP_TEXT) this.#emit('onmessage', { data: whole.toString('utf8') });
    else if (op === OP_BIN) this.#emit('onmessage', { data: whole });
  }

  // ---------------------------------------------------------------- 内部

  #writeFrame(opcode, payload) {
    const len = payload.length;
    const mask = crypto.randomBytes(4);
    let header;
    if (len < 126) {
      header = Buffer.alloc(6);
      header[1] = 0x80 | len;
    } else if (len < 65536) {
      header = Buffer.alloc(8);
      header[1] = 0x80 | 126;
      header.writeUInt16BE(len, 2);
    } else {
      header = Buffer.alloc(14);
      header[1] = 0x80 | 127;
      header.writeBigUInt64BE(BigInt(len), 2);
    }
    header[0] = 0x80 | opcode;
    mask.copy(header, header.length - 4);

    const masked = Buffer.allocUnsafe(len);
    for (let i = 0; i < len; i++) masked[i] = payload[i] ^ mask[i & 3];
    this.#socket.write(Buffer.concat([header, masked]));
  }

  #emit(name, ev) {
    const fn = this[name];
    if (typeof fn !== 'function') return;
    try { fn(ev); } catch { /* 用户回调异常不影响收帧 */ }
  }

  #onSocketClose() {
    if (this.readyState === CLOSED) return;
    // 没有收到 close 帧就断了 —— 与浏览器一致，报 1006
    this.#finishClose(1006, '');
  }

  #fail(err) {
    if (this.readyState === CLOSED) return;
    this.#emit('onerror', { error: err, message: err?.message ?? String(err) });
    try { this.#socket?.destroy(); } catch { /* ignore */ }
    this.#finishClose(1006, err?.message ?? '');
  }

  #finishClose(code, reason) {
    if (this.readyState === CLOSED) return;
    this.readyState = CLOSED;
    this.#closed = true;
    this.#emit('onclose', { code, reason, wasClean: code === 1000 });
  }
}

export function acceptForKey(key) {
  return crypto
    .createHash('sha1')
    .update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
    .digest('base64');
}
