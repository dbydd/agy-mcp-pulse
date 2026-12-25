# MCP Pulse Rules

- When a task needs asynchronous event monitoring, upstream MCP notifications (`resources/updated`, `tools/list_changed`, `prompts/list_changed`, `logging`), or cross-subagent signals, use `mcp-pulse` (`pulse_subscribe`, `pulse_publish`, `pulse_wait_event`, `open_mcp_pulse`) instead of manual sleep polling.
- Works identically across **Antigravity App / IDE** (side pane auto-wake + hooks) and **Antigravity CLI (`agy`)** (hooks `injectSteps` + `pulse_wait_event` / `pulse_poll_events` + plain-text tool output).
- `PreToolUse` automatically binds `conversationId` and `rootConversationId` to `mcp-pulse` calls so main sessions and subagents stay isolated without passing raw session IDs manually.
- Use `pulse_prompts_list` / `pulse_prompt_get` and `pulse_resources_list` / `pulse_resource_read` when inspecting MCP Prompts or Resources from upstreams configured in `~/.gemini/config/mcp_config.json` or `.agents/mcp_config.json`.
