# WeCom Bot Bridge

Orca plugin that connects each Orca Bot to its own WeCom (企业微信) API-mode
smart bot over the official WebSocket long connection.

- One WeCom assistant per Orca Bot, never shared.
- QR onboarding: scan once to create/bind the WeCom bot.
- Queued inbound messages: every message is answered in order.
- Answers stream back into the original WeCom conversation through a local MCP tool.

Status: work in progress. See `README.zh-CN.md` once the first build lands.
