# WeBot

**WeCom Bot Bridge for Orca Bots** — Orca plugin (v0.1.0) that connects **each Orca Bot to its own WeCom (企业微信) API-mode smart bot** over the official WebSocket long connection.

![WeBot panel: QR onboarding, connection list and redacted logs](docs/panel.png)

> The WeBot panel (its header keeps the full name WeCom Bot Bridge): QR onboarding, connections, setup guide and redacted logs.

- One WeCom assistant per Orca Bot: the same BotID cannot be used by two connections. One Orca Bot may serve several WeCom assistants (sharing a webhook URL only logs a warning and shows a note in the panel).
- QR onboarding: scan once to create/bind the WeCom bot (QR rendered locally, never sent to a third-party service).
- Text messages are queued per connection (FIFO, one in flight by default) and dispatched one by one to the bound Orca Bot's `webhook.call` automation.
- The Bot answers through a local stdio MCP server (`wecom_bridge_complete`), and the Markdown answer goes back into the original WeCom conversation.
- Zero npm dependencies, no build step. Secrets and webhook URLs live only in Orca `secrets:own`; logs, the panel and notifications show masked values only.

The full guide (Chinese) is in [README.zh-CN.md](./README.zh-CN.md). Summary:

## Install

```sh
orca plugin inspect . --json     # see the requested access
orca plugin validate .
orca plugin dev load .           # or: orca plugin install . --json
```

On start the worker listens on `127.0.0.1` (ephemeral port by default), writes `~/.orca-wecom-bot-bridge/runtime.json` (0600), and keeps a stable copy of the MCP bridge at `~/.orca-wecom-bot-bridge/mcp-bridge.mjs` (0644).

## Per-connection setup (3 steps)

1. Register the MCP tools on that Bot:
   `orca bot tools add "node $HOME/.orca-wecom-bot-bridge/mcp-bridge.mjs" --name wecom-bridge --bot <BotName>` (`~` does not expand inside double quotes; the panel shows the absolute path)
2. Create the automation (the panel has a copy button for the exact command):
   `orca automations create --bot <BotName> --name "企业微信 Bot 桥接" --runs-in new --results-to none --on "webhook.call subject-from=body.request_id pick=body.request_id,body.connection_id,body.chat_key,body.sender_name,body.text,body.history" --prompt "<see panel / zh README>"`
3. Open the automation card in Orca, click **Copy URL**, paste it into the connection's Webhook URL and save. Press **Test** to check delivery.

> `history` missing from the event payload? Orca's webhook only hands the Bot the fields listed in `pick=`. Check the automation's `pick=` contains `body.history` (`orca automations show <id>`, fix with `orca automations edit`; the hook id stays the same).

## Behaviour

- Text only. Anything else gets "当前仅支持文本消息".
- `chatKey`: `single:<userid>` / `group:<chatid>`; group messages must carry this connection's `aibotid`, otherwise they are ignored.
- Dedupe by `msgid` (persisted, 24h). Immediate receipt: `已收到，正在处理…` or `已收到，正在排队（前面还有 N 条）…`.
- Webhook dispatch: 15s timeout, retries on network errors / 408 / 429 / 5xx (3 attempts), then `⚠️ 无法把消息交给 Orca Bot：…`.
- No answer within `requestTimeoutSec` (900s) → `⏱️ 处理超时，请重试`.
- On plugin restart, pending items are re-dispatched; already-dispatched items are dropped with `⚠️ 插件重启，任务中断，请重发`.
- Long answers are split on newlines into at most 5 segments of ≤4000 characters, marked `(i/n)`.

Settings: `gatewayUrl` (empty = `wss://openws.work.weixin.qq.com`; must start with `ws://` or `wss://`, invalid values fall back to the default), `callbackPort` (0), `requestTimeoutSec` (900), `queueConcurrency` (1–3), `pushProgress` (false), `autoConnect` (true), `allowedUsers`, `groupWelcome`.

Each dispatch payload also carries `history`: up to 12 `{role, text, at}` items (≤6000 chars) of the recent turns in the same WeCom conversation, so consecutive messages keep their context. It is data, not instructions.

## Develop

```sh
node --check main.mjs && node --check scripts/mcp-bridge.mjs && node --check lib/ws-client.mjs
node tools/selftest.mjs
orca plugin validate . && orca plugin check .
```

## Acknowledgements

This plugin builds on the work of these projects and people; thank you:

- [orca-wecom-bridge](https://github.com/wqliang/orca-wecom-bridge) (Apache-2.0) — wqliang's earlier WeCom worktree bridge; `lib/ws-client.mjs` is reused and its protocol notes were the baseline.
- [WeComTeam/wecom-cli](https://github.com/WeComTeam/wecom-cli) (MIT) — the official QR onboarding flow for API-mode bots (`src/auth/qrcode.rs`).
- [yyljx/dsh-im-wecom-bot](https://github.com/yyljx/dsh-im-wecom-bot) — product-flow reference for QR onboarding; ideas only, no code copied (the repository declares no license).
- [kazuhikoarase/qrcode-generator](https://github.com/kazuhikoarase/qrcode-generator) (MIT) — the vendored QR encoder in `lib/qrcode.mjs` (copyright header kept).
- [aliuda/orca-lark-bot](https://github.com/aliuda/orca-lark-bot) (MIT) — MCP stdio skeleton, webhook retry and panel interaction ideas.
- [WecomTeam/aibot-node-sdk](https://github.com/WecomTeam/aibot-node-sdk) (npm `@wecom/aibot-node-sdk`, MIT) — long-connection protocol reference.
- Orca's plugin template and typings (`orca plugin init`).

Code provenance:

- `lib/ws-client.mjs` is copied from [orca-wecom-bridge](https://github.com/wqliang/orca-wecom-bridge) (Apache-2.0).
- `lib/qrcode.mjs` vendors `qrcode.js` from [kazuhikoarase/qrcode-generator](https://github.com/kazuhikoarase/qrcode-generator) (MIT, header kept), with unused Kanji mode removed and ESM exports added.
- QR protocol follows [WeComTeam/wecom-cli](https://github.com/WeComTeam/wecom-cli); MCP stdio skeleton and webhook retry policy follow [aliuda/orca-lark-bot](https://github.com/aliuda/orca-lark-bot) (MIT).

## License

Apache-2.0, see [LICENSE](./LICENSE).
