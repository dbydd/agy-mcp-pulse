import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import {
  registerAppResource,
  registerAppTool,
  RESOURCE_MIME_TYPE,
} from "@modelcontextprotocol/ext-apps/server";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { z } from "zod/v4";
import { removePulseSource, upsertPulseSource } from "./configDiscovery.ts";
import { formatDeliveryMessage } from "./format.ts";
import { matchPattern } from "./glob.ts";
import { processDeliveries } from "./handler.ts";
import { LocalEventIngress } from "./ingress.ts";
import { resolveWorkspaceRoot } from "./paths.ts";
import { PulseStore } from "./store.ts";
import type { DeliveryMode, EventPriority, EventScope, PulseUiState } from "./types.ts";
import { UpstreamManager } from "./upstreamManager.ts";

const SERVER_NAME = "mcp-pulse";
const SERVER_VERSION = "0.1.0";
const APP_URI = "ui://mcp-pulse/app.html";
const DEFAULT_FALLBACK_SESSION = "default";

const logErr = (msg: string): void => {
  process.stderr.write(`[mcp-pulse] ${msg}\n`);
};

function errMsg(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

type JsonObject = Record<string, unknown>;

interface ToolResult {
  [key: string]: unknown;
  content: Array<{ type: "text"; text: string }>;
  structuredContent?: JsonObject;
  isError?: boolean;
}

function ok(text: string, structured?: object): ToolResult {
  if (!structured) return { content: [{ type: "text", text }] };
  const structuredContent = JSON.parse(JSON.stringify(structured)) as JsonObject;
  return { content: [{ type: "text", text }], structuredContent };
}

function fail(text: string): ToolResult {
  return { content: [{ type: "text", text }], isError: true };
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function createPulseServer() {
  const initialWorkspace = resolveWorkspaceRoot();
  const store = new PulseStore();
  const upstreams = new UpstreamManager(store, initialWorkspace);
  const ingress = new LocalEventIngress(store, upstreams);

  await ingress.start().catch((err) => {
    logErr(`HTTP ingress disabled: ${errMsg(err)}`);
  });
  await upstreams.connectAutoEnabled().catch((err) => {
    logErr(`auto-connect warning: ${errMsg(err)}`);
  });
  upstreams.startWatcherLoop();

  let lastKnownSessionId: string | null = null;
  let lastKnownRootId: string | null = null;

  function resolveCallContext(args: {
    _sessionId?: string;
    _rootSessionId?: string;
    _workspacePath?: string;
    sessionId?: string;
  }): { sessionId: string; rootSessionId: string; workspacePath: string } {
    const ws = args._workspacePath?.trim()
      ? resolveWorkspaceRoot(args._workspacePath)
      : resolveWorkspaceRoot();
    upstreams.setWorkspacePath(ws);

    const sessionId =
      args._sessionId?.trim() ||
      args.sessionId?.trim() ||
      process.env.ANTIGRAVITY_CONVERSATION_ID?.trim() ||
      lastKnownSessionId ||
      DEFAULT_FALLBACK_SESSION;
    const rootSessionId =
      args._rootSessionId?.trim() ||
      lastKnownRootId ||
      sessionId;

    lastKnownSessionId = sessionId;
    lastKnownRootId = rootSessionId;
    store.upsertSession({ sessionId, rootSessionId, workspacePath: ws });

    return { sessionId, rootSessionId, workspacePath: ws };
  }

  function buildUiState(options?: {
    sessionId?: string | null;
    rootSessionId?: string | null;
    workspace?: string;
    recentLimit?: number;
  }): PulseUiState {
    const ws = options?.workspace?.trim()
      ? resolveWorkspaceRoot(options.workspace)
      : resolveWorkspaceRoot();
    const { configPaths } = upstreams.getDiscovery(ws);
    const ingressInfo = ingress.getInfo();

    return {
      generatedAt: new Date().toISOString(),
      dataDir: store.dataDir,
      workspacePath: ws,
      currentSessionId: options?.sessionId ?? lastKnownSessionId,
      currentRootSessionId: options?.rootSessionId ?? lastKnownRootId,
      ingressUrl: ingressInfo.httpUrl,
      tokenRequired: ingressInfo.tokenRequired,
      sessions: store.listSessions(40),
      subscriptions: store.listSubscriptions({ includeDisabled: true }),
      recentEvents: store.listRecentEvents(options?.recentLimit ?? 60),
      deliveries: store.listDeliveries({ limit: 100 }),
      upstreams: upstreams.listUpstreams(ws),
      watchedResources: store.listWatchedResources(),
      configPaths,
    };
  }

  function formatCliDashboardText(state: PulseUiState): string {
    const pendingCount = state.deliveries.filter((d) => d.status === "pending").length;
    const connectedCount = state.upstreams.filter((u) => u.status === "connected").length;
    const lines: string[] = [
      `MCP Pulse (${state.workspacePath})`,
      `HTTP Ingress: ${state.ingressUrl ? `${state.ingressUrl}/events` : "disabled"}`,
      `Active Session: ${state.currentSessionId ?? "(none)"} | Sessions: ${state.sessions.length} | Subscriptions: ${state.subscriptions.filter((s) => s.enabled).length} | Pending Deliveries: ${pendingCount}`,
      `Upstreams (${connectedCount}/${state.upstreams.length} connected):`,
    ];

    for (const u of state.upstreams) {
      const caps = [
        u.capabilities.tools ? "tools" : "",
        u.capabilities.resources ? "resources" : "",
        u.capabilities.prompts ? "prompts" : "",
        u.capabilities.logging ? "logging" : "",
      ]
        .filter(Boolean)
        .join(",");
      lines.push(
        `  - ${u.name} [${u.origin}] (${u.transport}) -> ${u.status}${caps ? ` [${caps}]` : ""}`,
      );
    }

    if (state.recentEvents.length > 0) {
      lines.push("Recent Events:");
      for (const e of state.recentEvents.slice(0, 8)) {
        lines.push(`  - #${e.id} [${e.priority}] ${e.topic} (from ${e.source}, scope=${e.scope})`);
      }
    }
    return lines.join("\n");
  }

  const server = new McpServer({ name: SERVER_NAME, version: SERVER_VERSION });

  const appHtmlPath = (): string =>
    process.env.MCP_PULSE_HTML ||
    path.join(path.dirname(fileURLToPath(import.meta.url)), "app.html");

  const resourceConfig = {
    description:
      "MCP Pulse Event Bus & Upstream MCP Bridge UI: session subscriptions, live event stream, auto-wake, and Prompts/Resources explorer.",
    _meta: { ui: { prefersBorder: false } },
  };

  registerAppResource(server, "MCP Pulse View", APP_URI, resourceConfig, async () => {
    const html = await readFile(appHtmlPath(), "utf8");
    return {
      contents: [
        {
          uri: APP_URI,
          mimeType: RESOURCE_MIME_TYPE,
          text: html,
          _meta: { ui: { prefersBorder: false } },
        },
      ],
    };
  });

  const PANE_META = {
    ui: { resourceUri: APP_URI },
    "com.google.antigravity/ui": {
      entrypoints: [
        { type: "aux_pane", title: "MCP Pulse" },
        { type: "global", title: "MCP Pulse" },
      ],
    },
  };
  const APP_ONLY_META = { ui: { visibility: ["app" as const] } };

  type Shape = Record<string, z.ZodType>;
  interface AppToolConfig<S extends Shape> {
    title: string;
    description: string;
    inputSchema: S;
    annotations?: { readOnlyHint?: boolean; openWorldHint?: boolean };
    _meta?: Record<string, unknown>;
  }

  function appTool<S extends Shape>(
    name: string,
    config: AppToolConfig<S>,
    handler: (args: z.infer<z.ZodObject<S>>) => Promise<ToolResult>,
  ): void {
    if (config._meta?.ui) {
      registerAppTool(server, name, config as never, handler as never);
    } else {
      server.registerTool(name, config as never, handler as never);
    }
  }

  const hiddenContextSchema = {
    _sessionId: z.string().optional().describe("Auto-injected by PreToolUse hook."),
    _rootSessionId: z.string().optional().describe("Auto-injected by PreToolUse hook."),
    _workspacePath: z.string().optional().describe("Auto-injected by PreToolUse hook."),
  };

  // -------------------------------------------------------------------------
  // Entrypoint UI + CLI Overview

  appTool(
    "open_mcp_pulse",
    {
      title: "Open MCP Pulse",
      description:
        "Open the MCP Pulse Event Bus & Upstream MCP Bridge panel (App/IDE side pane & global view) and return a full plain-text status summary (CLI compatible).",
      inputSchema: {
        workspace: z.string().optional().describe("Optional workspace path."),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: true, openWorldHint: false },
      _meta: PANE_META,
    },
    async (args) => {
      try {
        const ctx = resolveCallContext({
          _sessionId: args._sessionId,
          _rootSessionId: args._rootSessionId,
          _workspacePath: args._workspacePath ?? args.workspace,
        });
        const state = buildUiState({
          sessionId: ctx.sessionId,
          rootSessionId: ctx.rootSessionId,
          workspace: args.workspace ?? ctx.workspacePath,
        });
        return ok(formatCliDashboardText(state), state);
      } catch (err) {
        return fail(`open_mcp_pulse failed: ${errMsg(err)}`);
      }
    },
  );

  // -------------------------------------------------------------------------
  // Agent Event Bus Tools (App, IDE, CLI, and Subagents)

  appTool(
    "pulse_subscribe",
    {
      title: "Subscribe to MCP Pulse events",
      description:
        "Subscribe the current agent or subagent session to matching events (glob patterns like 'upstream.*.resource.*', 'mcp.tool.*', 'webhook.*', 'agent.*', or '**'). Session ID is automatically bound via PreToolUse hook.",
      inputSchema: {
        topicPattern: z.string().describe("Topic glob pattern, e.g. 'upstream.*.resource.*', 'mcp.tool.*', or '**'."),
        sourceFilter: z.string().optional().describe("Optional source glob filter, e.g. 'upstream:github' or 'webhook'."),
        scopeFilter: z.enum(["all", "root_only"]).optional().describe("'all' receives global/root/targeted events; 'root_only' restricts global events to the same root conversation tree."),
        deliveryMode: z.enum(["both", "hook", "wake"]).optional().describe("How events are delivered: 'both' (hook inject + UI wake), 'hook' (hooks/CLI only), or 'wake' (UI sendMessage only)."),
        minPriority: z.enum(["normal", "urgent"]).optional().describe("Set 'urgent' to drop normal-priority events before queueing."),
        coalesce: z.boolean().optional().describe("Fold pending bursts with the same (topic, source) into the latest event with [xN] count on delivery."),
        once: z.boolean().optional().describe("Auto-disable this subscription atomically on the first matching event."),
        handlerCommand: z.string().optional().describe("Optional shell command executed per delivery (event JSON on stdin; stdout becomes the message; empty stdout or {\"drop\":true} drops the event). Env provides MCP_PULSE_INGRESS_URL for POST /resource/read."),
        maxBatch: z.number().int().min(1).max(50).optional().describe("Max events per injection batch."),
        sessionId: z.string().optional().describe("Optional fallback session ID when hooks are inactive."),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: false, openWorldHint: false },
    },
    async (args) => {
      try {
        const ctx = resolveCallContext(args);
        const sub = store.subscribe({
          sessionId: ctx.sessionId,
          rootSessionId: ctx.rootSessionId,
          topicPattern: args.topicPattern,
          sourceFilter: args.sourceFilter,
          scopeFilter: args.scopeFilter,
          deliveryMode: args.deliveryMode as DeliveryMode | undefined,
          minPriority: args.minPriority as EventPriority | undefined,
          coalesce: args.coalesce,
          once: args.once,
          handlerCommand: args.handlerCommand,
          maxBatch: args.maxBatch,
        });
        const flags = [
          `mode=${sub.deliveryMode}`,
          `scope=${sub.scopeFilter}`,
          sub.minPriority === "urgent" ? "minPriority=urgent" : "",
          sub.coalesce ? "coalesce=true" : "",
          sub.once ? "once=true" : "",
          sub.handlerCommand ? `handler=${sub.handlerCommand}` : "",
        ]
          .filter(Boolean)
          .join(", ");
        return ok(
          `Subscribed ${sub.id} for session ${sub.sessionId} (root=${sub.rootSessionId}) to "${sub.topicPattern}" [${flags}].`,
          { subscription: sub },
        );
      } catch (err) {
        return fail(`pulse_subscribe failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_unsubscribe",
    {
      title: "Unsubscribe from MCP Pulse events",
      description: "Remove a subscription owned by the current session (or its root session).",
      inputSchema: {
        subscriptionId: z.string().describe("Subscription ID returned by pulse_subscribe."),
        sessionId: z.string().optional(),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: false, openWorldHint: false },
    },
    async (args) => {
      try {
        const ctx = resolveCallContext(args);
        const removed = store.unsubscribe(args.subscriptionId, ctx.sessionId);
        if (!removed) {
          return fail(
            `Subscription "${args.subscriptionId}" not found or not owned by session ${ctx.sessionId}.`,
          );
        }
        return ok(`Removed subscription ${args.subscriptionId}.`, {
          removed: true,
          subscriptionId: args.subscriptionId,
        });
      } catch (err) {
        return fail(`pulse_unsubscribe failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_list_subscriptions",
    {
      title: "List MCP Pulse subscriptions",
      description: "List active subscriptions for the current session, root tree, or all sessions.",
      inputSchema: {
        scope: z.enum(["session", "root", "all"]).optional().describe("Filter scope (defaults to 'session')."),
        includeDisabled: z.boolean().optional(),
        sessionId: z.string().optional(),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: true, openWorldHint: false },
    },
    async (args) => {
      try {
        const ctx = resolveCallContext(args);
        const scope = args.scope ?? "session";
        const subs = store.listSubscriptions({
          sessionId: scope === "session" ? ctx.sessionId : undefined,
          rootSessionId: scope === "root" ? ctx.rootSessionId : undefined,
          includeDisabled: args.includeDisabled ?? false,
        });
        const lines = subs.length
          ? subs.map((s) => {
              const extra = [
                s.minPriority === "urgent" ? "urgent-only" : "",
                s.coalesce ? "coalesce" : "",
                s.once ? "once" : "",
                s.handlerCommand ? `handler="${s.handlerCommand}"` : "",
              ]
                .filter(Boolean)
                .join(",");
              return `- ${s.id}: topic="${s.topicPattern}" mode=${s.deliveryMode}${extra ? ` [${extra}]` : ""} enabled=${s.enabled} session=${s.sessionId}`;
            })
          : ["(no subscriptions)"];
        return ok(lines.join("\n"), {
          sessionId: ctx.sessionId,
          rootSessionId: ctx.rootSessionId,
          subscriptions: subs,
        });
      } catch (err) {
        return fail(`pulse_list_subscriptions failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_publish",
    {
      title: "Publish event to MCP Pulse",
      description:
        "Publish a structured event into MCP Pulse so subscribed sessions (or a specific session/root tree) receive it via hooks, CLI wait, or UI auto-wake.",
      inputSchema: {
        topic: z.string().describe("Event topic, e.g. 'agent.build.done' or 'custom.alert'."),
        payload: z.record(z.string(), z.unknown()).optional().describe("JSON payload object."),
        source: z.string().optional().describe("Event source label (defaults to 'agent')."),
        scope: z.enum(["global", "root", "session"]).optional().describe("Delivery visibility: 'global', 'root' (same conversation tree), or 'session' (targeted)."),
        targetSessionId: z.string().optional().describe("Required when scope='session'."),
        priority: z.enum(["normal", "urgent"]).optional().describe("'urgent' enables force_continue / Stop continuation."),
        dedupeKey: z.string().optional().describe("Optional 5-second deduplication key."),
        sessionId: z.string().optional(),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: false, openWorldHint: false },
    },
    async (args) => {
      try {
        const ctx = resolveCallContext(args);
        const scope = (args.scope ?? "global") as EventScope;
        if (scope === "session" && !args.targetSessionId?.trim()) {
          return fail("targetSessionId is required when scope is 'session'.");
        }
        const res = store.publishEvent({
          topic: args.topic,
          source: args.source ?? "agent",
          priority: (args.priority ?? "normal") as EventPriority,
          scope,
          targetSessionId: args.targetSessionId,
          rootSessionId: ctx.rootSessionId,
          sourceSessionId: ctx.sessionId,
          payload: args.payload ?? {},
          dedupeKey: args.dedupeKey,
        });
        return ok(
          `Published event #${res.event.id} (${res.event.topic}, deduped=${res.deduped}) -> matched ${res.matchedSessionIds.length} session(s).`,
          res,
        );
      } catch (err) {
        return fail(`pulse_publish failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_poll_events",
    {
      title: "Poll / drain session events",
      description:
        "Check or atomically drain pending subscribed events for the current session. Useful in CLI or manual inspections.",
      inputSchema: {
        drain: z.boolean().optional().describe("When true (default), marks pending events as delivered so hooks will not duplicate them."),
        limit: z.number().int().min(1).max(50).optional(),
        sessionId: z.string().optional(),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: false, openWorldHint: false },
    },
    async (args) => {
      try {
        const ctx = resolveCallContext(args);
        const drain = args.drain ?? true;
        const deliveries = store.claimPendingDeliveries({
          sessionId: ctx.sessionId,
          deliveryModes: ["hook", "wake", "both"],
          channel: "mcp_poll",
          limit: args.limit ?? 15,
          peekOnly: !drain,
        });
        if (deliveries.length === 0) {
          return ok(`No pending events for session ${ctx.sessionId}.`, {
            sessionId: ctx.sessionId,
            drained: drain,
            deliveries,
          });
        }
        if (drain) {
          const processed = await processDeliveries(deliveries, {
            store,
            ingressUrl: ingress.getInfo().httpUrl,
            readResource: async (u, uri) => (await upstreams.readResource(u, uri)).contents ?? [],
          });
          const text = processed.items.length
            ? processed.items.map((i) => i.message).join("\n\n")
            : `No actionable events after handler filtering (${processed.skipped} skipped).`;
          return ok(text, {
            sessionId: ctx.sessionId,
            drained: drain,
            deliveries,
            items: processed.items,
            skipped: processed.skipped,
            errors: processed.errors,
          });
        }
        const text = deliveries.map((d) => formatDeliveryMessage(d)).join("\n\n");
        return ok(text, { sessionId: ctx.sessionId, drained: drain, deliveries });
      } catch (err) {
        return fail(`pulse_poll_events failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_wait_event",
    {
      title: "Wait for next matching event (CLI & async friendly)",
      description:
        "Wait up to timeoutSeconds for a subscribed event matching the current session (and optional topicPattern). Designed for Antigravity CLI (`agy`) and subagents when no side pane UI is open.",
      inputSchema: {
        topicPattern: z.string().optional().describe("Optional topic filter. If provided and session has no matching subscription yet, automatically subscribes the session."),
        timeoutSeconds: z.number().int().min(1).max(120).optional().describe("Wait timeout in seconds (1-120, default 30)."),
        autoSubscribe: z.boolean().optional().describe("Auto-subscribe to topicPattern if not already subscribed (default true)."),
        sessionId: z.string().optional(),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: false, openWorldHint: false },
    },
    async (args) => {
      try {
        const ctx = resolveCallContext(args);
        const pattern = args.topicPattern?.trim();
        if (pattern && (args.autoSubscribe ?? true)) {
          const existing = store.listSubscriptions({ sessionId: ctx.sessionId, includeDisabled: false });
          const covered = existing.some((s) => s.topicPattern === pattern || s.topicPattern === "**");
          if (!covered) {
            store.subscribe({
              sessionId: ctx.sessionId,
              rootSessionId: ctx.rootSessionId,
              topicPattern: pattern,
              deliveryMode: "both",
            });
          }
        }

        const timeoutMs = (args.timeoutSeconds ?? 30) * 1000;
        const deadline = Date.now() + timeoutMs;

        while (true) {
          const matched = store.claimPendingDeliveries({
            sessionId: ctx.sessionId,
            deliveryModes: ["hook", "wake", "both"],
            channel: "mcp_wait",
            limit: 10,
            topicPattern: pattern || undefined,
          });
          if (matched.length > 0) {
            const processed = await processDeliveries(matched, {
              store,
              ingressUrl: ingress.getInfo().httpUrl,
              readResource: async (u, uri) => (await upstreams.readResource(u, uri)).contents ?? [],
            });
            if (processed.items.length > 0) {
              const text = processed.items.map((i) => i.message).join("\n\n");
              return ok(`Received ${processed.items.length} event(s):\n\n${text}`, {
                timedOut: false,
                sessionId: ctx.sessionId,
                deliveries: matched,
                items: processed.items,
                skipped: processed.skipped,
                errors: processed.errors,
              });
            }
          }

          const remaining = deadline - Date.now();
          if (remaining <= 0) {
            return ok(
              `Timed out after ${args.timeoutSeconds ?? 30}s waiting for events on session ${ctx.sessionId}.`,
              { timedOut: true, sessionId: ctx.sessionId, deliveries: [] },
            );
          }
          await sleep(Math.min(250, remaining));
        }
      } catch (err) {
        return fail(`pulse_wait_event failed: ${errMsg(err)}`);
      }
    },
  );

  // -------------------------------------------------------------------------
  // Upstream MCP Discovery & Protocol Bridge Tools

  appTool(
    "pulse_upstreams",
    {
      title: "List discovered upstream MCP servers",
      description:
        "Discover MCP servers configured in ~/.gemini/config/mcp_config.json, <workspace>/.agents/mcp_config.json, and ~/.mcp-pulse/sources.json (secrets redacted), along with connection status and supported capabilities.",
      inputSchema: {
        workspace: z.string().optional(),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: true, openWorldHint: false },
    },
    async (args) => {
      try {
        const ctx = resolveCallContext({ ...args, _workspacePath: args._workspacePath ?? args.workspace });
        const list = upstreams.listUpstreams(args.workspace ?? ctx.workspacePath);
        const lines = list.length
          ? list.map(
              (u) =>
                `- ${u.name} [${u.origin}] (${u.transport}) status=${u.status} autoConnect=${u.autoConnect} target=${u.targetPreview}`,
            )
          : ["No upstream MCP servers discovered."];
        return ok(lines.join("\n"), { upstreams: list });
      } catch (err) {
        return fail(`pulse_upstreams failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_upstream_connect",
    {
      title: "Connect upstream MCP server",
      description:
        "Connect to an upstream MCP server from Antigravity's mcp_config.json or sources.json to bridge its Prompts, Resources, legacy SSE transport, and live notifications.",
      inputSchema: {
        name: z.string().describe("Server name from pulse_upstreams."),
        autoConnect: z.boolean().optional().describe("Persist auto-connect on future MCP Pulse startups."),
        workspace: z.string().optional(),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: false, openWorldHint: true },
    },
    async (args) => {
      try {
        resolveCallContext({ ...args, _workspacePath: args._workspacePath ?? args.workspace });
        const info = await upstreams.connect(args.name, { autoConnect: args.autoConnect });
        return ok(
          `Connected to upstream "${info.name}" (${info.transport}). Capabilities: tools=${info.capabilities.tools}, resources=${info.capabilities.resources}, prompts=${info.capabilities.prompts}, logging=${info.capabilities.logging}.`,
          { upstream: info },
        );
      } catch (err) {
        return fail(`pulse_upstream_connect failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_upstream_disconnect",
    {
      title: "Disconnect upstream MCP server",
      description: "Disconnect from a connected upstream MCP server.",
      inputSchema: {
        name: z.string(),
        autoConnect: z.boolean().optional(),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: false, openWorldHint: false },
    },
    async (args) => {
      try {
        if (args.autoConnect !== undefined) {
          store.setUpstreamPref(args.name, { autoConnect: args.autoConnect });
        }
        await upstreams.disconnect(args.name);
        return ok(`Disconnected upstream "${args.name}".`, { disconnected: args.name });
      } catch (err) {
        return fail(`pulse_upstream_disconnect failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_prompts_list",
    {
      title: "List upstream MCP prompts",
      description: "List MCP Prompts exposed by connected upstream servers (or a named upstream, connecting on demand).",
      inputSchema: {
        upstream: z.string().optional().describe("Optional upstream server name."),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: true, openWorldHint: true },
    },
    async (args) => {
      try {
        resolveCallContext(args);
        const prompts = await upstreams.listPrompts(args.upstream);
        const text = prompts.length
          ? prompts
              .map(
                (p) =>
                  `- [${p.upstream}] ${p.name}${p.description ? `: ${p.description}` : ""}`,
              )
              .join("\n")
          : "No prompts found on target upstream(s).";
        return ok(text, { prompts });
      } catch (err) {
        return fail(`pulse_prompts_list failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_prompt_get",
    {
      title: "Get rendered upstream MCP prompt",
      description: "Fetch and render an MCP Prompt from an upstream server with optional arguments.",
      inputSchema: {
        upstream: z.string(),
        name: z.string(),
        arguments: z.record(z.string(), z.string()).optional(),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: true, openWorldHint: true },
    },
    async (args) => {
      try {
        resolveCallContext(args);
        const prompt = await upstreams.getPrompt(args.upstream, args.name, args.arguments);
        const text = prompt.messages
          .map((m) => {
            const c = m.content;
            const body =
              c.type === "text"
                ? c.text
                : c.type === "resource"
                  ? `[resource ${c.resource.uri}] ${"text" in c.resource ? c.resource.text : "(binary)"}`
                  : `[${c.type}]`;
            return `[${m.role}] ${body}`;
          })
          .join("\n\n");
        return ok(text || "(empty prompt)", prompt);
      } catch (err) {
        return fail(`pulse_prompt_get failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_resources_list",
    {
      title: "List upstream MCP resources",
      description: "List MCP Resources and ResourceTemplates from connected upstream servers (or a named upstream).",
      inputSchema: {
        upstream: z.string().optional(),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: true, openWorldHint: true },
    },
    async (args) => {
      try {
        resolveCallContext(args);
        const res = await upstreams.listResources(args.upstream);
        const lines: string[] = [];
        for (const r of res.resources) {
          lines.push(`- [${r.upstream}] ${r.uri} (${r.name}${r.mimeType ? `, ${r.mimeType}` : ""})`);
        }
        for (const t of res.templates) {
          lines.push(`- [${t.upstream}] template ${t.uriTemplate} (${t.name})`);
        }
        return ok(lines.length ? lines.join("\n") : "No resources found.", res);
      } catch (err) {
        return fail(`pulse_resources_list failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_resource_read",
    {
      title: "Read upstream MCP resource",
      description: "Read an MCP Resource by URI from an upstream server.",
      inputSchema: {
        upstream: z.string(),
        uri: z.string(),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: true, openWorldHint: true },
    },
    async (args) => {
      try {
        resolveCallContext(args);
        const res = await upstreams.readResource(args.upstream, args.uri);
        const text = res.contents
          .map((item) =>
            "text" in item && typeof item.text === "string"
              ? item.text
              : `[binary ${item.mimeType ?? "application/octet-stream"}: ${item.uri}]`,
          )
          .join("\n\n");
        return ok(text || "(empty resource)", res);
      } catch (err) {
        return fail(`pulse_resource_read failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_resource_watch",
    {
      title: "Watch upstream MCP resource for changes",
      description:
        "Subscribe to and/or periodically diff an upstream MCP resource URI, emitting 'upstream.<name>.resource.updated' / 'upstream.<name>.resource.changed' events when updated. Defaults to URI-only notifications for cross-client privacy compatibility; pass includeContent=true to fetch and embed the resource value directly in the event payload.",
      inputSchema: {
        upstream: z.string(),
        uri: z.string(),
        mode: z.enum(["auto", "subscribe", "poll"]).optional(),
        intervalSec: z.number().int().min(3).max(3600).optional(),
        includeContent: z.boolean().optional().describe("When true, fetch and attach the resource value on update notifications and suppress unchanged/empty updates. Defaults to false for cursor-only compatibility (e.g. codex-pulse / onlyne)."),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: false, openWorldHint: true },
    },
    async (args) => {
      try {
        resolveCallContext(args);
        const watch = await upstreams.watchResource(args);
        return ok(
          `Watching ${watch.upstream} -> ${watch.uri} (mode=${watch.mode}, interval=${watch.intervalSec}s, includeContent=${watch.includeContent}).`,
          { watch },
        );
      } catch (err) {
        return fail(`pulse_resource_watch failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "pulse_upstream_call_tool",
    {
      title: "Call tool on bridged upstream MCP server",
      description:
        "Invoke a tool on a bridged upstream MCP server (useful for legacy SSE servers or extra sources in ~/.mcp-pulse/sources.json).",
      inputSchema: {
        upstream: z.string(),
        tool: z.string(),
        arguments: z.record(z.string(), z.unknown()).optional(),
        ...hiddenContextSchema,
      },
      annotations: { readOnlyHint: false, openWorldHint: true },
    },
    async (args) => {
      try {
        resolveCallContext(args);
        const res = await upstreams.callTool(args.upstream, args.tool, args.arguments);
        const text = Array.isArray(res.content)
          ? res.content
              .map((c: unknown) =>
                c && typeof c === "object" && "text" in c ? String((c as { text: unknown }).text) : JSON.stringify(c),
              )
              .join("\n")
          : JSON.stringify(res);
        return {
          content: [{ type: "text", text: text || "(empty tool output)" }],
          structuredContent: JSON.parse(JSON.stringify(res)) as JsonObject,
          isError: Boolean(res.isError),
        };
      } catch (err) {
        return fail(`pulse_upstream_call_tool failed: ${errMsg(err)}`);
      }
    },
  );

  // -------------------------------------------------------------------------
  // App-Only Tools (0-Token UI Operations)

  appTool(
    "app_get_state",
    {
      title: "App-only: get pulse UI state",
      description: "App-only: fetch full Event Bus, subscriptions, sessions, and upstreams state.",
      inputSchema: {
        sessionId: z.string().optional(),
        workspace: z.string().optional(),
        recentLimit: z.number().int().min(5).max(200).optional(),
      },
      _meta: APP_ONLY_META,
    },
    async (args) => {
      try {
        const state = buildUiState({
          sessionId: args.sessionId ?? lastKnownSessionId,
          workspace: args.workspace,
          recentLimit: args.recentLimit,
        });
        return ok(`state: ${state.recentEvents.length} events`, state);
      } catch (err) {
        return fail(`app_get_state failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "app_claim_wake_events",
    {
      title: "App-only: claim pending wake events",
      description:
        "App-only: atomically claim pending wake-eligible deliveries for a session before calling app.sendMessage() so hooks do not duplicate them.",
      inputSchema: {
        sessionId: z.string(),
        limit: z.number().int().min(1).max(20).optional(),
      },
      _meta: APP_ONLY_META,
    },
    async (args) => {
      try {
        const claimed = store.claimPendingDeliveries({
          sessionId: args.sessionId,
          deliveryModes: ["wake", "both"],
          channel: "app_wake",
          limit: args.limit ?? 5,
        });
        if (claimed.length === 0) {
          return ok("claimed 0", { claimed, items: [], skipped: 0, errors: [] });
        }
        const processed = await processDeliveries(claimed, {
          store,
          ingressUrl: ingress.getInfo().httpUrl,
          readResource: async (u, uri) => (await upstreams.readResource(u, uri)).contents ?? [],
        });
        return ok(`claimed ${claimed.length}, rendered ${processed.items.length}`, {
          claimed,
          items: processed.items,
          skipped: processed.skipped,
          errors: processed.errors,
        });
      } catch (err) {
        return fail(`app_claim_wake_events failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "app_toggle_session_wake",
    {
      title: "App-only: toggle auto-wake for session",
      description: "App-only: enable or disable UI auto-wake for a session.",
      inputSchema: {
        sessionId: z.string(),
        autoWake: z.boolean(),
      },
      _meta: APP_ONLY_META,
    },
    async (args) => {
      try {
        store.upsertSession({ sessionId: args.sessionId, autoWake: args.autoWake });
        const session = store.setSessionAutoWake(args.sessionId, args.autoWake);
        return ok(`autoWake=${args.autoWake}`, { session });
      } catch (err) {
        return fail(`app_toggle_session_wake failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "app_manage_subscription",
    {
      title: "App-only: manage subscriptions",
      description: "App-only: create, toggle, or delete a subscription from the UI.",
      inputSchema: {
        action: z.enum(["create", "toggle", "delete", "set_handler"]),
        id: z.string().optional(),
        sessionId: z.string().optional(),
        rootSessionId: z.string().optional(),
        topicPattern: z.string().optional(),
        sourceFilter: z.string().optional(),
        scopeFilter: z.enum(["all", "root_only"]).optional(),
        deliveryMode: z.enum(["both", "hook", "wake"]).optional(),
        minPriority: z.enum(["normal", "urgent"]).optional(),
        coalesce: z.boolean().optional(),
        once: z.boolean().optional(),
        handlerCommand: z.string().nullable().optional(),
        enabled: z.boolean().optional(),
      },
      _meta: APP_ONLY_META,
    },
    async (args) => {
      try {
        if (args.action === "create") {
          const sid = args.sessionId?.trim() || lastKnownSessionId || DEFAULT_FALLBACK_SESSION;
          const pattern = args.topicPattern?.trim();
          if (!pattern) return fail("topicPattern is required");
          const sub = store.subscribe({
            sessionId: sid,
            rootSessionId: args.rootSessionId ?? sid,
            topicPattern: pattern,
            sourceFilter: args.sourceFilter,
            scopeFilter: args.scopeFilter,
            deliveryMode: args.deliveryMode as DeliveryMode | undefined,
            minPriority: args.minPriority as EventPriority | undefined,
            coalesce: args.coalesce,
            once: args.once,
            handlerCommand: args.handlerCommand,
          });
          return ok(`created ${sub.id}`, { subscription: sub });
        }
        if (args.action === "set_handler") {
          if (!args.id) return fail("id is required");
          const sub = store.setSubscriptionHandler(args.id, args.handlerCommand ?? null);
          return ok(`updated handler for ${args.id}`, { subscription: sub });
        }
        if (args.action === "toggle") {
          if (!args.id) return fail("id is required");
          const sub = store.setSubscriptionEnabled(args.id, Boolean(args.enabled));
          return ok(`toggled ${args.id}`, { subscription: sub });
        }
        if (!args.id) return fail("id is required");
        const removed = store.unsubscribe(args.id);
        return ok(`deleted ${args.id}: ${removed}`, { removed });
      } catch (err) {
        return fail(`app_manage_subscription failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "app_ack_events",
    {
      title: "App-only: acknowledge events",
      description: "App-only: mark deliveries as acked.",
      inputSchema: {
        deliveryIds: z.array(z.number().int()).optional(),
        sessionId: z.string().optional(),
      },
      _meta: APP_ONLY_META,
    },
    async (args) => {
      try {
        const count = store.ackDeliveries(args.deliveryIds, args.sessionId);
        return ok(`acked ${count}`, { ackedCount: count });
      } catch (err) {
        return fail(`app_ack_events failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "app_publish_event",
    {
      title: "App-only: publish event from UI",
      description: "App-only: publish a manual/test event from the UI.",
      inputSchema: {
        topic: z.string(),
        source: z.string().optional(),
        scope: z.enum(["global", "root", "session"]).optional(),
        targetSessionId: z.string().optional(),
        priority: z.enum(["normal", "urgent"]).optional(),
        payload: z.record(z.string(), z.unknown()).optional(),
      },
      _meta: APP_ONLY_META,
    },
    async (args) => {
      try {
        const res = store.publishEvent({
          topic: args.topic,
          source: args.source ?? "ui",
          scope: args.scope,
          targetSessionId: args.targetSessionId,
          rootSessionId: lastKnownRootId,
          sourceSessionId: lastKnownSessionId,
          priority: args.priority,
          payload: args.payload ?? {},
        });
        return ok(`published #${res.event.id}`, res);
      } catch (err) {
        return fail(`app_publish_event failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "app_manage_upstream",
    {
      title: "App-only: manage upstreams",
      description: "App-only: connect, disconnect, configure autoConnect, or manage extra sources in ~/.mcp-pulse/sources.json.",
      inputSchema: {
        action: z.enum(["connect", "disconnect", "set_auto_connect", "add_source", "remove_source", "refresh"]),
        name: z.string().optional(),
        autoConnect: z.boolean().optional(),
        transport: z.enum(["stdio", "streamable-http", "sse"]).optional(),
        url: z.string().optional(),
        command: z.string().optional(),
        args: z.array(z.string()).optional(),
        workspace: z.string().optional(),
      },
      _meta: APP_ONLY_META,
    },
    async (args) => {
      try {
        if (args.action === "connect") {
          if (!args.name) return fail("name is required");
          const info = await upstreams.connect(args.name, { autoConnect: args.autoConnect });
          return ok(`connected ${info.name}`, { upstream: info });
        }
        if (args.action === "disconnect") {
          if (!args.name) return fail("name is required");
          await upstreams.disconnect(args.name);
          return ok(`disconnected ${args.name}`, { name: args.name });
        }
        if (args.action === "set_auto_connect") {
          if (!args.name) return fail("name is required");
          store.setUpstreamPref(args.name, { autoConnect: Boolean(args.autoConnect) });
          return ok(`autoConnect=${Boolean(args.autoConnect)}`, { name: args.name });
        }
        if (args.action === "add_source") {
          const name = args.name?.trim();
          if (!name) return fail("name is required");
          const entry: Record<string, unknown> = {};
          if (args.transport === "stdio") {
            if (!args.command?.trim()) return fail("command is required for stdio");
            entry.command = args.command.trim();
            if (args.args?.length) entry.args = args.args;
          } else {
            if (!args.url?.trim()) return fail("url is required for remote source");
            entry.url = args.url.trim();
            if (args.transport === "sse") entry.transport = "sse";
          }
          const savedPath = upsertPulseSource(name, entry, store.dataDir);
          return ok(`saved ${name} to ${savedPath}`, { savedPath, upstreams: upstreams.listUpstreams(args.workspace) });
        }
        if (args.action === "remove_source") {
          if (!args.name) return fail("name is required");
          const removed = removePulseSource(args.name, store.dataDir);
          await upstreams.disconnect(args.name);
          return ok(`removed ${args.name}: ${removed}`, { removed });
        }
        return ok("refreshed", { upstreams: upstreams.listUpstreams(args.workspace) });
      } catch (err) {
        return fail(`app_manage_upstream failed: ${errMsg(err)}`);
      }
    },
  );

  appTool(
    "app_browse_upstream",
    {
      title: "App-only: browse upstream prompts and resources",
      description: "App-only: list/get prompts or list/read/watch resources from an upstream for preview and context attachment.",
      inputSchema: {
        upstream: z.string(),
        action: z.enum(["prompts", "get_prompt", "resources", "read_resource", "watch_resource", "set_watch_include_content"]),
        name: z.string().optional(),
        uri: z.string().optional(),
        watchId: z.string().optional(),
        includeContent: z.boolean().optional(),
        arguments: z.record(z.string(), z.string()).optional(),
        intervalSec: z.number().int().min(3).max(3600).optional(),
      },
      _meta: APP_ONLY_META,
    },
    async (args) => {
      try {
        if (args.action === "set_watch_include_content") {
          if (!args.watchId) return fail("watchId is required");
          const watch = store.setWatchedResourceIncludeContent(
            args.watchId,
            Boolean(args.includeContent),
          );
          if (!watch) return fail(`watch not found: ${args.watchId}`);
          return ok(`includeContent=${watch.includeContent}`, { watch });
        }
        if (args.action === "prompts") {
          const prompts = await upstreams.listPrompts(args.upstream);
          return ok(`${prompts.length} prompts`, { prompts });
        }
        if (args.action === "get_prompt") {
          if (!args.name) return fail("name is required");
          const prompt = await upstreams.getPrompt(args.upstream, args.name, args.arguments);
          return ok(`prompt ${args.name}`, prompt);
        }
        if (args.action === "resources") {
          const res = await upstreams.listResources(args.upstream);
          return ok(`${res.resources.length} resources`, res);
        }
        if (args.action === "read_resource") {
          if (!args.uri) return fail("uri is required");
          const res = await upstreams.readResource(args.upstream, args.uri);
          return ok(`read ${args.uri}`, res);
        }
        if (!args.uri) return fail("uri is required");
        const watch = await upstreams.watchResource({
          upstream: args.upstream,
          uri: args.uri,
          intervalSec: args.intervalSec ?? 15,
          includeContent: args.includeContent,
        });
        return ok(`watching ${args.uri}`, { watch });
      } catch (err) {
        return fail(`app_browse_upstream failed: ${errMsg(err)}`);
      }
    },
  );

  async function closeAll(): Promise<void> {
    await upstreams.shutdown();
    await ingress.stop();
    store.close();
  }

  return { server, store, upstreams, ingress, closeAll };
}

const isMain =
  typeof process !== "undefined" &&
  Array.isArray(process.argv) &&
  process.argv[1]?.endsWith("server.mjs");

if (isMain) {
  process.on("uncaughtException", (err) => logErr(`uncaught: ${err.stack ?? errMsg(err)}`));
  process.on("unhandledRejection", (err) => logErr(`unhandled rejection: ${errMsg(err)}`));

  const runtime = await createPulseServer();
  const transport = new StdioServerTransport();
  await runtime.server.connect(transport);
  logErr(`${SERVER_NAME} ${SERVER_VERSION} ready on stdio`);

  const shutdown = async () => {
    await runtime.closeAll();
    process.exit(0);
  };
  process.on("SIGINT", () => void shutdown());
  process.on("SIGTERM", () => void shutdown());
}
