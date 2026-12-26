---
name: mcp-pulse
description: >-
  Event-driven MCP bus and upstream protocol bridge for Antigravity (App, IDE,
  and CLI). Use when subscribing a session or subagent to events, publishing
  events between agents, waiting for or draining events in CLI/App, opening the
  Event Bus side pane, inspecting Antigravity MCP servers' Prompts or
  Resources, or connecting legacy SSE / local webhook event sources.
---

# MCP Pulse

`mcp-pulse` provides per-session event subscriptions, Hook + MCP App message
injection, blocking/non-blocking CLI event consumption, and upstream MCP
protocol bridging (Prompts, Resources, Resource watching, Notifications, and
legacy SSE) over the same `mcp_config.json` paths that Antigravity uses.

## Surface Support (App / IDE & CLI `agy`)

- **All surfaces (App, IDE, CLI)**:
  - `PreToolUse` automatically binds the caller's `conversationId` and
    `rootConversationId` so parent agents and subagents stay strictly isolated.
  - `PreInvocation` / `PostInvocation` hooks atomically drain pending matched
    events and inject them via `injectSteps` (`systemMessage`).
  - Every tool returns complete plain-text output for terminal/CLI usage.
- **CLI-friendly real-time wait**:
  - Call `pulse_wait_event(topicPattern?, timeoutSeconds?)` when running inside
    `agy` CLI (which has no HTML side pane) to block cleanly until a matching
    event arrives or timeout expires.
- **App / IDE side pane (`open_mcp_pulse`)**:
  - Opens the interactive `aux_pane` / `global` MCP App dashboard. When
    **Auto-Wake** is enabled, newly arrived events claim atomically and call
    `app.sendMessage()` to wake an idle conversation without double-delivery.

## Core Tools

- `pulse_subscribe` (supports `minPriority: "urgent"`, `coalesce: true`, `once: true`, `handlerCommand`) / `pulse_unsubscribe` / `pulse_list_subscriptions`

## Custom Event Handler Hooks (`handlerCommand`)

For upstreams that need custom extraction, cursor tracking (`after=<cursor>`), or filtering (e.g., reading only new inbox posts), attach a `handlerCommand` to `pulse_subscribe`:

- **stdin**: JSON `{ deliveryId, eventId, topic, source, priority, scope, sessionId, rootSessionId, subscriptionId, coalescedCount, createdAt, payload, ingressUrl }`
- **env**: `MCP_PULSE_INGRESS_URL` (call `POST $MCP_PULSE_INGRESS_URL/resource/read` with `{"upstream","uri"}`), `MCP_PULSE_DATA_DIR`, `MCP_PULSE_SESSION_ID`, `MCP_PULSE_ROOT_SESSION_ID`, `MCP_PULSE_WORKSPACE`
- **stdout**: empty or `{"drop":true}` drops the event; `{"message":"...","priority?":"urgent"|"normal"}` or plain text becomes the exact message delivered across Auto-Wake, Hooks, and CLI poll/wait.
- `pulse_publish` / `pulse_poll_events` / `pulse_wait_event`
- `pulse_upstreams` / `pulse_upstream_connect` / `pulse_upstream_disconnect`
- `pulse_prompts_list` / `pulse_prompt_get`
- `pulse_resources_list` / `pulse_resource_read` / `pulse_resource_watch`
- `pulse_upstream_call_tool` / `open_mcp_pulse`
