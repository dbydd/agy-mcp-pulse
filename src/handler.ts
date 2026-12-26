import { spawn } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import {
  formatDeliveryMessage,
  inspectResourceContents,
  isBareResourceUpdate,
} from "./format.ts";
import { resolveRuntimePath } from "./paths.ts";
import type { PulseStore } from "./store.ts";
import type { DeliveryView, EventPriority, RuntimeInfo } from "./types.ts";

const HANDLER_TIMEOUT_MS = 10_000;
const HANDLER_MAX_STDOUT_BYTES = 128 * 1024;
const MAX_MESSAGE_CHARS = 4_000;

export interface HandlerContentItem {
  uri?: string;
  text?: string;
  blob?: string;
  mimeType?: string;
}

export interface ProcessDeliveriesOptions {
  store: PulseStore;
  ingressUrl?: string | null;
  readResource?: (upstream: string, uri: string) => Promise<HandlerContentItem[] | null>;
}

export interface RenderedDeliveryItem {
  deliveryId: number;
  eventId: number;
  topic: string;
  priority: EventPriority;
  message: string;
  usedHandler: boolean;
}

export interface ProcessDeliveriesResult {
  items: RenderedDeliveryItem[];
  skipped: number;
  errors: string[];
}

function readRuntimeUrl(dataDir: string): string | null {
  const runtimePath = resolveRuntimePath(dataDir);
  if (!existsSync(runtimePath)) return null;
  try {
    const info = JSON.parse(readFileSync(runtimePath, "utf8")) as RuntimeInfo;
    return info.httpUrl ?? null;
  } catch {
    return null;
  }
}

function runShellHandler(
  command: string,
  stdinJson: string,
  env: NodeJS.ProcessEnv,
  cwd: string,
): Promise<{ stdout: string; stderr: string; exitCode: number | null; timedOut: boolean }> {
  return new Promise((resolve) => {
    const child = spawn("/bin/sh", ["-c", command], {
      cwd: cwd && existsSync(cwd) ? cwd : process.cwd(),
      env,
      stdio: ["pipe", "pipe", "pipe"],
    });

    let stdout = "";
    let stderr = "";
    let stdoutBytes = 0;
    let settled = false;
    let timedOut = false;

    const finish = (exitCode: number | null) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({ stdout, stderr, exitCode, timedOut });
    };

    const timer = setTimeout(() => {
      timedOut = true;
      try {
        child.kill("SIGKILL");
      } catch {
        // Already exited.
      }
      finish(null);
    }, HANDLER_TIMEOUT_MS);

    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => {
      stdoutBytes += Buffer.byteLength(chunk, "utf8");
      if (stdoutBytes <= HANDLER_MAX_STDOUT_BYTES) {
        stdout += chunk;
      }
    });
    child.stderr.on("data", (chunk: string) => {
      if (stderr.length < 2000) stderr += chunk;
    });
    child.on("error", (err) => {
      stderr += err.message;
      finish(-1);
    });
    child.on("close", (code) => finish(code));

    child.stdin.on("error", () => {
      // Ignore EPIPE when handler exits early without reading stdin.
    });
    child.stdin.end(stdinJson, "utf8");
  });
}

function parseHandlerStdout(
  stdout: string,
  defaultPriority: EventPriority,
): { drop: boolean; message?: string; priority: EventPriority } {
  const trimmed = stdout.trim();
  if (!trimmed) {
    return { drop: true, priority: defaultPriority };
  }

  if (trimmed.startsWith("{")) {
    try {
      const parsed = JSON.parse(trimmed) as Record<string, unknown>;
      if (parsed.drop === true || parsed.skip === true) {
        return { drop: true, priority: defaultPriority };
      }
      if (typeof parsed.message === "string") {
        const msg = parsed.message.trim();
        if (!msg) return { drop: true, priority: defaultPriority };
        const priority: EventPriority =
          parsed.priority === "urgent"
            ? "urgent"
            : parsed.priority === "normal"
              ? "normal"
              : defaultPriority;
        return { drop: false, message: msg, priority };
      }
    } catch {
      // Plain text starting with `{`; pass through verbatim.
    }
  }

  return { drop: false, message: trimmed, priority: defaultPriority };
}

function clipMessage(text: string): string {
  return text.length > MAX_MESSAGE_CHARS
    ? `${text.slice(0, MAX_MESSAGE_CHARS)}\n…(truncated)`
    : text;
}

/**
 * Transform claimed deliveries into agent-ready messages across all delivery
 * channels (App Auto-Wake, native Hooks, and CLI poll/wait).
 *
 * - If a subscription defines `handlerCommand`, that script owns extraction,
 *   cursor tracking, filtering (empty stdout or `{"drop":true}` drops), and
 *   final message formatting.
 * - Otherwise falls back to the built-in MCP header + body formatter (fetching
 *   live resource values for bare `resource.updated` events and dropping empty
 *   or unreadable ones).
 */
export async function processDeliveries(
  deliveries: DeliveryView[],
  options: ProcessDeliveriesOptions,
): Promise<ProcessDeliveriesResult> {
  const { store, readResource } = options;
  const ingressUrl = options.ingressUrl ?? readRuntimeUrl(store.dataDir);
  const items: RenderedDeliveryItem[] = [];
  const errors: string[] = [];
  let skipped = 0;

  for (const delivery of deliveries) {
    const sub = store.getSubscription(delivery.subscriptionId);
    const handlerCommand = sub?.handlerCommand?.trim() || "";

    if (handlerCommand) {
      const session = store.getSession(delivery.sessionId);
      const workspace = session?.workspacePath || process.cwd();
      const inputPayload = {
        deliveryId: delivery.deliveryId,
        eventId: delivery.eventId,
        topic: delivery.topic,
        source: delivery.source,
        priority: delivery.priority,
        scope: delivery.scope,
        sessionId: delivery.sessionId,
        rootSessionId: sub?.rootSessionId ?? session?.rootSessionId ?? delivery.sessionId,
        subscriptionId: delivery.subscriptionId,
        coalescedCount: delivery.coalescedCount ?? 1,
        createdAt: delivery.createdAt,
        payload: delivery.payload,
        ingressUrl,
      };
      const env: NodeJS.ProcessEnv = {
        ...process.env,
        MCP_PULSE_DATA_DIR: store.dataDir,
        MCP_PULSE_SESSION_ID: delivery.sessionId,
        MCP_PULSE_ROOT_SESSION_ID:
          sub?.rootSessionId ?? session?.rootSessionId ?? delivery.sessionId,
        MCP_PULSE_WORKSPACE: workspace,
        ...(ingressUrl ? { MCP_PULSE_INGRESS_URL: ingressUrl } : {}),
      };

      const res = await runShellHandler(
        handlerCommand,
        `${JSON.stringify(inputPayload)}\n`,
        env,
        workspace,
      );
      if (res.timedOut) {
        const msg = `handler timed out (${HANDLER_TIMEOUT_MS}ms) for sub ${delivery.subscriptionId}`;
        process.stderr.write(`[mcp-pulse handler] ${msg}\n`);
        errors.push(msg);
        skipped += 1;
        continue;
      }
      if (res.exitCode !== 0) {
        const detail = res.stderr.trim() || `exit ${res.exitCode}`;
        const msg = `handler failed for sub ${delivery.subscriptionId}: ${detail}`;
        process.stderr.write(`[mcp-pulse handler] ${msg}\n`);
        errors.push(msg);
        skipped += 1;
        continue;
      }

      const parsed = parseHandlerStdout(res.stdout, delivery.priority);
      if (parsed.drop || !parsed.message) {
        skipped += 1;
        continue;
      }

      items.push({
        deliveryId: delivery.deliveryId,
        eventId: delivery.eventId,
        topic: delivery.topic,
        priority: parsed.priority,
        message: clipMessage(parsed.message),
        usedHandler: true,
      });
      continue;
    }

    // Default fallback when no custom handlerCommand is configured.
    if (isBareResourceUpdate(delivery)) {
      const upstream = String(delivery.payload.upstream);
      const uri = String(delivery.payload.uri);
      if (!readResource) {
        skipped += 1;
        continue;
      }
      try {
        const contents = await readResource(upstream, uri);
        if (!contents) {
          errors.push(`skipped bare resource update (${upstream} ${uri}): reader unavailable`);
          skipped += 1;
          continue;
        }
        const inspected = inspectResourceContents(contents);
        if (inspected.empty) {
          skipped += 1;
          continue;
        }
        items.push({
          deliveryId: delivery.deliveryId,
          eventId: delivery.eventId,
          topic: delivery.topic,
          priority: delivery.priority,
          message: formatDeliveryMessage(delivery, {
            text: inspected.text,
            mimeType: inspected.mimeType,
            bytes: inspected.bytes,
          }),
          usedHandler: false,
        });
      } catch (err) {
        const msg = `skipped bare update (${uri}): ${err instanceof Error ? err.message : String(err)}`;
        process.stderr.write(`[mcp-pulse] ${msg}\n`);
        errors.push(msg);
        skipped += 1;
      }
      continue;
    }

    items.push({
      deliveryId: delivery.deliveryId,
      eventId: delivery.eventId,
      topic: delivery.topic,
      priority: delivery.priority,
      message: formatDeliveryMessage(delivery),
      usedHandler: false,
    });
  }

  return { items, skipped, errors };
}
