# agy-mcp-pulse (`mcp-pulse`)

Event-driven MCP bus, per-session message injection, and upstream MCP protocol bridge for **Google Antigravity** (App, IDE, and CLI `agy`).

## Features

1. **Per-Session Event Bus (App / IDE + CLI)**
   - **Auto-bound session isolation & fine-grained filters**: Native `PreToolUse` hook automatically injects `conversationId` and `rootConversationId` into `mcp-pulse` calls so parent conversations and subagents stay strictly isolated. Subscriptions support `minPriority` (`normal`/`urgent`), `coalesce` (fold burst duplicates with `[xN]`), `once` (atomic auto-disable on first match), and **`handlerCommand`** (custom per-subscription extractor hook!).
   - **Custom Event Handler Hook (`handlerCommand`)**: Attach any shell command/script per subscription (via `pulse_subscribe` or the **Subscriptions** tab). On every delivery (Auto-Wake, Hook, CLI poll/wait), `mcp-pulse` passes event JSON on `stdin` with `MCP_PULSE_INGRESS_URL` (supporting loopback `POST /resource/read` for cursor-based fetches like `after=<cursor>`), `MCP_PULSE_DATA_DIR`, `MCP_PULSE_SESSION_ID`, `MCP_PULSE_ROOT_SESSION_ID`, and `MCP_PULSE_WORKSPACE` in env:
     - Empty stdout or `{"drop": true}` → drops the event (never enters agent context)
     - `{"message": "...", "priority"?: "urgent"|"normal"}` or plain-text stdout → delivered verbatim to the agent
     - Non-zero exit / timeout (10s) → logged to stderr, skipped instead of injecting bare JSON noise
   - **Channel A — Lifecycle Hooks (`PreInvocation` / `PostInvocation` / `Stop`)**: Atomically claims pending matched events in SQLite WAL (`~/.mcp-pulse/pulse.db`) and injects `systemMessage` via `injectSteps` (with `force_continue` / `Stop` continuation for `urgent` events). Works identically across **Antigravity App**, **IDE**, and **CLI (`agy`)**.
   - **Channel B — Interactive Side Pane (`open_mcp_pulse`, MCP Apps `ui://`)**: Opens an `aux_pane` / `global` UI with 0-token polling (`visibility: ["app"]`) and per-session **Auto-Wake** (`app.sendMessage()`), claiming deliveries atomically to avoid duplicate hook injection. Both **Auto-Wake** and **Hooks** automatically fetch live resource values on bare `resource.updated` notifications (hooks via loopback `POST /resource/read`), format messages with an explicit **MCP notification header + body**, and suppress empty/unchanged/unreadable updates so useless bare messages never enter agent context.
   - **Resource Value Mode (`includeContent`)**: `pulse_resource_watch` defaults to `includeContent: false` (URI-only payloads in shared `~/.mcp-pulse/pulse.db`, keeping `codex-pulse` / `onlyne` privacy contracts intact). Pass `includeContent: true` (or toggle **Embed value** in the Upstreams tab) to embed fetched values and suppress unchanged/empty updates for Hook/CLI consumers too.
   - **CLI Blocking Wait (`pulse_wait_event`)**: Lets terminal `agy` agents and subagents wait cleanly for matching incoming events without busy-wait sleep loops.

2. **Antigravity MCP Config Discovery & Protocol Bridge**
   - Reads the exact same MCP config paths that Antigravity uses:
     - Global: `~/.gemini/config/mcp_config.json`
     - Workspace: `<workspace>/.agents/mcp_config.json` (fallback `.agent/mcp_config.json`)
     - Custom extra sources (e.g., legacy HTTP+SSE endpoints): `~/.mcp-pulse/sources.json`
   - Redacts all `env`, `headers`, and OAuth details from tool responses, UI state, and SQLite.
   - Bridges upstream MCP capabilities on demand (with persisted `autoConnect`):
     - **Transports**: `stdio`, `Streamable HTTP`, and legacy **`SSE`**
     - **Prompts**: `pulse_prompts_list`, `pulse_prompt_get`
     - **Resources & Templates**: `pulse_resources_list`, `pulse_resource_read`, `pulse_resource_watch` (using `resources/subscribe` when supported and SHA-256 diff polling otherwise)
     - **Upstream Notifications**: `resources/updated`, `resources/list_changed`, `tools/list_changed`, `prompts/list_changed`, `logging/message`, `progress`, and `elicitation/create` capture
     - **`PostToolUse` MCP Call Capture**: Captures `call_mcp_tool` / `mcp_*` completions & failures into `mcp.tool.completed` / `mcp.tool.failed` events (including Antigravity's already-authenticated Marketplace MCP tools) when subscribed.

3. **Local HTTP Event Ingress**
   - Listens on `127.0.0.1` (runtime URL written to `~/.mcp-pulse/runtime.json`) and accepts `POST /events` JSON payloads from local scripts, background watchers, or webhooks.

## Installation

### Install directly from GitHub via Antigravity CLI

```bash
agy plugin install https://github.com/dbydd/agy-mcp-pulse
```

### Or build & install from local source

```bash
git clone https://github.com/dbydd/agy-mcp-pulse.git
cd agy-mcp-pulse
npm install   # or bun install
npm run build
npm test
agy plugin validate --strict .
agy plugin install .
```

After installation, click `[MCP Pulse](customization://mcp-pulse)` in Antigravity or run `agy plugin list` / `/mcp` in CLI.
