import { existsSync, readFileSync } from "node:fs";
import {
  formatDeliveryMessage,
  inspectResourceContents,
  isBareResourceUpdate,
} from "./format.ts";
import { matchPattern } from "./glob.ts";
import { resolveRuntimePath } from "./paths.ts";
import { PulseStore } from "./store.ts";
import type { DeliveryView, RuntimeInfo } from "./types.ts";

interface HookToolCall {
  id?: string;
  name?: string;
  args?: Record<string, unknown>;
}

interface HookPayload {
  hookEventName?: string;
  conversationId?: string;
  rootConversationId?: string;
  workspacePaths?: string[];
  cwd?: string;
  invocationNum?: number;
  executionNum?: number;
  terminationReason?: string;
  fullyIdle?: boolean;
  continuationActive?: boolean;
  toolCall?: HookToolCall;
  result?: string;
  error?: string;
}

const PULSE_TOOL_PREFIXES = ["pulse_", "app_", "open_mcp_pulse"];
const MAX_FORCE_CONTINUE_INVOCATIONS = 20;

function isRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value && typeof value === "object" && !Array.isArray(value));
}

function isPulseServerName(serverName: string | undefined): boolean {
  if (!serverName) return false;
  const normalized = serverName.trim().toLowerCase();
  return (
    normalized === "mcp-pulse" ||
    normalized === "mcp-pulse_mcp-pulse" ||
    normalized.endsWith("_mcp-pulse")
  );
}

function isPulseToolName(toolName: string | undefined): boolean {
  if (!toolName) return false;
  return PULSE_TOOL_PREFIXES.some((prefix) => toolName.startsWith(prefix));
}

function resolveMcpInvocation(toolCall: HookToolCall | undefined): {
  kind: "lazy" | "eager" | "other";
  serverName?: string;
  toolName?: string;
  toolArgs?: Record<string, unknown>;
} {
  const name = toolCall?.name ?? "";
  const args = isRecord(toolCall?.args) ? toolCall!.args : {};

  if (name === "call_mcp_tool") {
    const serverName = typeof args.ServerName === "string" ? args.ServerName : undefined;
    const toolName = typeof args.ToolName === "string" ? args.ToolName : undefined;
    const innerArgs = isRecord(args.Arguments) ? args.Arguments : {};
    return { kind: "lazy", serverName, toolName, toolArgs: innerArgs };
  }

  if (name.startsWith("mcp_")) {
    // Eager MCP tools use `mcp_<serverName>_<toolName>` (plugin servers may also prefix `<plugin>_`).
    const rest = name.slice(4);
    const pulseMarker = "mcp-pulse_";
    if (rest.startsWith(pulseMarker)) {
      let inner = rest.slice(pulseMarker.length);
      if (inner.startsWith(pulseMarker)) {
        inner = inner.slice(pulseMarker.length);
      }
      return { kind: "eager", serverName: "mcp-pulse", toolName: inner, toolArgs: args };
    }
    const sep = rest.indexOf("_");
    if (sep > 0) {
      return {
        kind: "eager",
        serverName: rest.slice(0, sep),
        toolName: rest.slice(sep + 1),
        toolArgs: args,
      };
    }
  }

  return { kind: "other" };
}

function primaryWorkspace(payload: HookPayload): string {
  const first = payload.workspacePaths?.find((p) => typeof p === "string" && p.trim());
  return first?.trim() || payload.cwd?.trim() || "";
}

function formatDeliveriesBlock(
  deliveries: DeliveryView[],
  renderedItems?: string[],
): string {
  const blocks =
    renderedItems ?? deliveries.map((item) => formatDeliveryMessage(item));
  const sid = deliveries[0]!.sessionId;
  return `[MCP Pulse] ${blocks.length} event(s) for session ${sid}\n\n${blocks.join("\n\n")}`;
}

async function readResourceViaIngress(
  dataDir: string,
  upstream: string,
  uri: string,
): Promise<Array<{ uri?: string; text?: string; blob?: string; mimeType?: string }> | null> {
  const runtimePath = resolveRuntimePath(dataDir);
  if (!existsSync(runtimePath)) return null;
  let info: RuntimeInfo;
  try {
    info = JSON.parse(readFileSync(runtimePath, "utf8")) as RuntimeInfo;
  } catch {
    return null;
  }
  if (!info.httpUrl) return null;

  const headers: Record<string, string> = { "Content-Type": "application/json" };
  const token = process.env.MCP_PULSE_HTTP_TOKEN?.trim();
  if (token) headers.Authorization = `Bearer ${token}`;

  const res = await fetch(`${info.httpUrl}/resource/read`, {
    method: "POST",
    headers,
    body: JSON.stringify({ upstream, uri }),
    signal: AbortSignal.timeout(3_000),
  });
  if (!res.ok) return null;
  const body = (await res.json()) as {
    contents?: Array<{ uri?: string; text?: string; blob?: string; mimeType?: string }>;
  };
  return Array.isArray(body.contents) ? body.contents : [];
}

async function enrichBareDeliveries(
  deliveries: DeliveryView[],
  dataDir: string,
): Promise<{ kept: DeliveryView[]; blocks: string[] }> {
  const kept: DeliveryView[] = [];
  const blocks: string[] = [];

  for (const item of deliveries) {
    if (!isBareResourceUpdate(item)) {
      kept.push(item);
      blocks.push(formatDeliveryMessage(item));
      continue;
    }
    const upstream = String(item.payload.upstream);
    const uri = String(item.payload.uri);
    try {
      const contents = await readResourceViaIngress(dataDir, upstream, uri);
      if (!contents) {
        process.stderr.write(
          `[mcp-pulse hook] skipped bare resource update (${upstream} ${uri}): ingress unavailable\n`,
        );
        continue;
      }
      const inspected = inspectResourceContents(contents);
      if (inspected.empty) {
        continue;
      }
      kept.push(item);
      blocks.push(
        formatDeliveryMessage(item, {
          text: inspected.text,
          mimeType: inspected.mimeType,
          bytes: inspected.bytes,
        }),
      );
    } catch (err) {
      process.stderr.write(
        `[mcp-pulse hook] skipped bare resource update (${upstream} ${uri}): ${err instanceof Error ? err.message : String(err)}\n`,
      );
    }
  }

  return { kept, blocks };
}

async function readStdinText(): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of process.stdin) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(chunks).toString("utf8");
}

export function processHookPayload(
  payload: HookPayload,
  store: PulseStore,
): Record<string, unknown> {
  const eventName = payload.hookEventName ?? "";
  const sessionId = payload.conversationId?.trim() || "";
  const rootSessionId = payload.rootConversationId?.trim() || sessionId;
  const workspace = primaryWorkspace(payload);

  if (sessionId && (eventName === "SessionStart" || eventName === "PreInvocation" || eventName === "PostInvocation" || eventName === "PreToolUse")) {
    store.upsertSession({
      sessionId,
      rootSessionId,
      workspacePath: workspace,
    });
  }

  if (eventName === "PreToolUse") {
    const resolved = resolveMcpInvocation(payload.toolCall);
    const isSelf =
      isPulseServerName(resolved.serverName) ||
      (resolved.kind === "eager" && isPulseToolName(resolved.toolName));

    if (!isSelf || !sessionId) {
      return { decision: "allow" };
    }

    if (resolved.kind === "lazy") {
      const existingArgs = isRecord(payload.toolCall?.args) ? payload.toolCall!.args : {};
      const existingInner = isRecord(existingArgs.Arguments) ? existingArgs.Arguments : {};
      return {
        decision: "allow",
        overwrite: {
          Arguments: {
            ...existingInner,
            _sessionId: sessionId,
            _rootSessionId: rootSessionId,
            _workspacePath: workspace,
          },
        },
      };
    }

    if (resolved.kind === "eager") {
      return {
        decision: "allow",
        overwrite: {
          _sessionId: sessionId,
          _rootSessionId: rootSessionId,
          _workspacePath: workspace,
        },
      };
    }

    return { decision: "allow" };
  }

  if (eventName === "PostToolUse") {
    const resolved = resolveMcpInvocation(payload.toolCall);
    if (resolved.kind === "other") return {};
    if (isPulseServerName(resolved.serverName) || isPulseToolName(resolved.toolName)) {
      return {};
    }

    const failed = Boolean(payload.error && payload.error.trim());
    const topic = failed ? "mcp.tool.failed" : "mcp.tool.completed";
    const source = `hook:${resolved.serverName ?? "mcp"}`;

    // Only record MCP tool calls when at least one active subscription cares about them,
    // avoiding noisy writes during ordinary sessions.
    const activeSubs = store.listSubscriptions({ includeDisabled: false });
    const anyoneInterested = activeSubs.some(
      (sub) =>
        (sub.minPriority !== "urgent" || failed) &&
        matchPattern(sub.topicPattern, topic) &&
        (!sub.sourceFilter || matchPattern(sub.sourceFilter, source)),
    );
    if (!anyoneInterested) return {};

    const resultPreview =
      typeof payload.result === "string" && payload.result.length > 1000
        ? `${payload.result.slice(0, 1000)}…`
        : payload.result ?? "";

    store.publishEvent({
      topic,
      source,
      priority: failed ? "urgent" : "normal",
      scope: "root",
      rootSessionId: rootSessionId || null,
      sourceSessionId: sessionId || null,
      payload: {
        serverName: resolved.serverName ?? null,
        toolName: resolved.toolName ?? payload.toolCall?.name ?? null,
        args: resolved.toolArgs ?? {},
        error: failed ? payload.error : null,
        resultPreview,
      },
    });
    return {};
  }

  if (eventName === "PreInvocation" || eventName === "PostInvocation") {
    if (!sessionId) return { injectSteps: [] };
    const channel =
      eventName === "PreInvocation" ? "hook_pre_invocation" : "hook_post_invocation";
    const claimed = store.claimPendingDeliveries({
      sessionId,
      deliveryModes: ["hook", "both"],
      channel,
      limit: 8,
    });
    if (claimed.length === 0) {
      return { injectSteps: [] };
    }

    const message = formatDeliveriesBlock(claimed);
    const out: Record<string, unknown> = {
      injectSteps: [
        {
          systemMessage: {
            systemMessage: message,
            metadata: {
              source: "mcp-pulse",
              eventIds: claimed.map((d) => d.eventId),
              sessionId,
            },
          },
        },
      ],
    };

    const hasUrgent = claimed.some((d) => d.priority === "urgent");
    const invocationNum = typeof payload.invocationNum === "number" ? payload.invocationNum : 0;
    if (
      eventName === "PostInvocation" &&
      hasUrgent &&
      invocationNum < MAX_FORCE_CONTINUE_INVOCATIONS
    ) {
      out.terminationBehavior = "force_continue";
    }
    return out;
  }

  if (eventName === "Stop") {
    if (sessionId && payload.fullyIdle && !payload.continuationActive) {
      const urgent = store.claimPendingDeliveries({
        sessionId,
        deliveryModes: ["hook", "both"],
        channel: "hook_stop",
        limit: 5,
        urgentOnly: true,
      });
      if (urgent.length > 0) {
        return {
          decision: "continue",
          reason: formatDeliveriesBlock(urgent),
        };
      }
    }
    return { decision: "allow" };
  }

  return {};
}

async function main(): Promise<void> {
  const raw = await readStdinText();
  if (!raw.trim()) {
    process.stdout.write("{}\n");
    return;
  }

  let payload: HookPayload;
  try {
    payload = JSON.parse(raw) as HookPayload;
  } catch {
    process.stdout.write("{}\n");
    return;
  }

  const store = new PulseStore();
  try {
    const eventName = payload.hookEventName ?? "";
    const sessionId = payload.conversationId?.trim() || "";
    const rootSessionId = payload.rootConversationId?.trim() || sessionId;
    const workspace = primaryWorkspace(payload);

    if (
      eventName === "PreInvocation" ||
      eventName === "PostInvocation"
    ) {
      if (!sessionId) {
        process.stdout.write(`${JSON.stringify({ injectSteps: [] })}\n`);
        return;
      }
      store.upsertSession({ sessionId, rootSessionId, workspacePath: workspace });
      const channel =
        eventName === "PreInvocation" ? "hook_pre_invocation" : "hook_post_invocation";
      const claimed = store.claimPendingDeliveries({
        sessionId,
        deliveryModes: ["hook", "both"],
        channel,
        limit: 8,
      });
      if (claimed.length === 0) {
        process.stdout.write(`${JSON.stringify({ injectSteps: [] })}\n`);
        return;
      }
      const { kept, blocks } = await enrichBareDeliveries(claimed, store.dataDir);
      if (kept.length === 0) {
        process.stdout.write(`${JSON.stringify({ injectSteps: [] })}\n`);
        return;
      }
      const out: Record<string, unknown> = {
        injectSteps: [
          {
            systemMessage: {
              systemMessage: formatDeliveriesBlock(kept, blocks),
              metadata: {
                source: "mcp-pulse",
                eventIds: kept.map((d) => d.eventId),
                sessionId,
              },
            },
          },
        ],
      };
      const hasUrgent = kept.some((d) => d.priority === "urgent");
      const invocationNum = typeof payload.invocationNum === "number" ? payload.invocationNum : 0;
      if (
        eventName === "PostInvocation" &&
        hasUrgent &&
        invocationNum < MAX_FORCE_CONTINUE_INVOCATIONS
      ) {
        out.terminationBehavior = "force_continue";
      }
      process.stdout.write(`${JSON.stringify(out)}\n`);
      return;
    }

    if (eventName === "Stop") {
      if (sessionId && payload.fullyIdle && !payload.continuationActive) {
        const urgent = store.claimPendingDeliveries({
          sessionId,
          deliveryModes: ["hook", "both"],
          channel: "hook_stop",
          limit: 5,
          urgentOnly: true,
        });
        if (urgent.length > 0) {
          const { kept, blocks } = await enrichBareDeliveries(urgent, store.dataDir);
          if (kept.length > 0) {
            process.stdout.write(
              `${JSON.stringify({
                decision: "continue",
                reason: formatDeliveriesBlock(kept, blocks),
              })}\n`,
            );
            return;
          }
        }
      }
      process.stdout.write(`${JSON.stringify({ decision: "allow" })}\n`);
      return;
    }

    const out = processHookPayload(payload, store);
    process.stdout.write(`${JSON.stringify(out)}\n`);
  } finally {
    store.close();
  }
}

const isMain =
  typeof process !== "undefined" &&
  Array.isArray(process.argv) &&
  process.argv[1]?.endsWith("hook.mjs");

if (isMain) {
  main().catch((err) => {
    process.stderr.write(
      `[mcp-pulse hook] ${err instanceof Error ? err.message : String(err)}\n`,
    );
    // Fail open cleanly so hook errors never disrupt Antigravity turns.
    process.stdout.write("{}\n");
  });
}
