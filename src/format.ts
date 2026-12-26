import type { DeliveryView } from "./types.ts";

const MAX_BODY_CHARS = 2500;

export interface FetchedResourceText {
  text: string;
  mimeType?: string;
  bytes?: number;
}

export interface InspectedContents {
  text: string;
  mimeType?: string;
  bytes: number;
  empty: boolean;
}

export function mcpMethodForTopic(topic: string): string {
  if (/^upstream\.[^.]+\.resource\.updated$/.test(topic)) return "notifications/resources/updated";
  if (/^upstream\.[^.]+\.resource\.changed$/.test(topic)) return "notifications/resources/updated (poll)";
  if (/^upstream\.[^.]+\.resources\.changed$/.test(topic)) return "notifications/resources/list_changed";
  if (/^upstream\.[^.]+\.tools\.changed$/.test(topic)) return "notifications/tools/list_changed";
  if (/^upstream\.[^.]+\.prompts\.changed$/.test(topic)) return "notifications/prompts/list_changed";
  const logMatch = /^upstream\.[^.]+\.log\.(.+)$/.exec(topic);
  if (logMatch) return `notifications/message (${logMatch[1]})`;
  if (/^upstream\.[^.]+\.progress$/.test(topic)) return "notifications/progress";
  if (/^upstream\.[^.]+\.elicitation\.requested$/.test(topic)) return "elicitation/create";
  if (topic === "mcp.tool.completed" || topic === "mcp.tool.failed") return "tools/call";
  return topic;
}

export function isBareResourceUpdate(d: DeliveryView): boolean {
  return (
    (d.topic.endsWith(".resource.updated") || d.topic.endsWith(".resource.changed")) &&
    typeof d.payload.upstream === "string" &&
    typeof d.payload.uri === "string" &&
    d.payload.value === undefined &&
    d.payload.preview === undefined
  );
}

export function inspectResourceContents(
  contents: Array<{ uri?: string; text?: string; blob?: string; mimeType?: string }> | undefined,
): InspectedContents {
  let bytes = 0;
  let mimeType: string | undefined;
  const parts: string[] = [];

  for (const c of contents ?? []) {
    mimeType ??= c.mimeType;
    if (typeof c.text === "string") {
      bytes += new TextEncoder().encode(c.text).length;
      parts.push(c.text);
    } else if (typeof c.blob === "string") {
      const approx = Math.floor((c.blob.length * 3) / 4);
      bytes += approx;
      parts.push(`[binary ${c.mimeType ?? "application/octet-stream"} · ${approx} bytes]`);
    }
  }

  const raw = parts.join("\n\n").trim();
  if (!raw) return { text: "", mimeType, bytes, empty: true };

  if (raw.startsWith("{") || raw.startsWith("[")) {
    try {
      const parsed = JSON.parse(raw) as unknown;
      if (Array.isArray(parsed) && parsed.length === 0) {
        return { text: raw, mimeType, bytes, empty: true };
      }
      if (
        parsed &&
        typeof parsed === "object" &&
        !Array.isArray(parsed) &&
        Array.isArray((parsed as { items?: unknown }).items) &&
        (parsed as { items: unknown[] }).items.length === 0
      ) {
        return { text: raw, mimeType, bytes, empty: true };
      }
      return { text: JSON.stringify(parsed, null, 2), mimeType, bytes, empty: false };
    } catch {
      // Plain text starting with `{` or `[`.
    }
  }

  return { text: raw, mimeType, bytes, empty: false };
}

function clipBody(text: string): string {
  return text.length > MAX_BODY_CHARS ? `${text.slice(0, MAX_BODY_CHARS)}\n…(truncated)` : text;
}

function formatEmbeddedBody(d: DeliveryView, fetched?: FetchedResourceText): {
  body: string;
  mimeType?: string;
  bytes?: number;
} {
  if (fetched) {
    return {
      body: clipBody(fetched.text),
      mimeType: fetched.mimeType,
      bytes: fetched.bytes,
    };
  }
  if (d.payload.value !== undefined) {
    const rendered =
      typeof d.payload.value === "string"
        ? d.payload.value
        : JSON.stringify(d.payload.value, null, 2);
    return {
      body: clipBody(rendered),
      mimeType: typeof d.payload.mimeType === "string" ? d.payload.mimeType : undefined,
      bytes: typeof d.payload.bytes === "number" ? d.payload.bytes : undefined,
    };
  }
  if (typeof d.payload.preview === "string") {
    return {
      body: clipBody(d.payload.preview),
      mimeType: typeof d.payload.mimeType === "string" ? d.payload.mimeType : undefined,
      bytes: typeof d.payload.bytes === "number" ? d.payload.bytes : undefined,
    };
  }
  return { body: clipBody(JSON.stringify(d.payload, null, 2)) };
}

/**
 * Render an event delivery as an explicit MCP notification header + body for the agent.
 */
export function formatDeliveryMessage(
  d: DeliveryView,
  fetched?: FetchedResourceText,
): string {
  const method = mcpMethodForTopic(d.topic);
  const { body, mimeType, bytes } = formatEmbeddedBody(d, fetched);

  const metaParts = [
    `event: #${d.eventId}`,
    `priority: ${d.priority}`,
    d.coalescedCount && d.coalescedCount > 1 ? `coalesced: x${d.coalescedCount}` : "",
    typeof d.payload.upstream === "string" ? `upstream: ${d.payload.upstream}` : "",
    `source: ${d.source}`,
    `scope: ${d.scope}`,
  ].filter(Boolean);

  const resourceParts = [
    typeof d.payload.uri === "string" ? `resource: ${d.payload.uri}` : "",
    mimeType ? `mime: ${mimeType}` : "",
    bytes !== undefined ? `bytes: ${bytes}` : "",
  ].filter(Boolean);

  const headerLines = [
    `[MCP Pulse · ${method}]`,
    metaParts.join(" | "),
    ...(resourceParts.length > 0 ? [resourceParts.join(" | ")] : []),
  ];

  return `${headerLines.join("\n")}\n---\n${body}`;
}
